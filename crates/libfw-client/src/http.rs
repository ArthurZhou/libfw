//! Thin `web-sys` fetch wrapper plus response-body streaming helpers.
//!
//! Everything here runs on the browser's `fetch`/`ReadableStream` APIs so
//! the WASM engine never allocates more than a bounded read buffer per
//! transfer.

use std::cell::{Cell, RefCell};
use std::rc::Rc;

use js_sys::Reflect;
use wasm_bindgen::JsCast;
use wasm_bindgen::JsValue;
use wasm_bindgen::closure::Closure;
use wasm_bindgen_futures::JsFuture;
use web_sys::{AbortController, Headers, Request, RequestInit, Response, XmlHttpRequest, XmlHttpRequestEventTarget};

use crate::config::{parse_retry_after_ms, ClientConfig};
use crate::error::{js_value_string, LibfwError};
use crate::state::{AbortGuard, TaskControl};
use crate::tune::now_ms;

/// Sleep for `ms` milliseconds on the JS event loop.
///
/// Resolves immediately if `ms == 0` or if `window` is unavailable (e.g. a
/// non-browser host or Web Worker without `window`).
pub async fn sleep_ms(ms: u32) {
    if ms == 0 {
        return;
    }
    // `setTimeout` takes an i32; a larger delay would cast negative and fire
    // immediately (turning retry backoff into a busy loop).
    let ms = ms.min(i32::MAX as u32);
    let promise = js_sys::Promise::new(&mut |resolve, _reject| {
        let Some(window) = web_sys::window() else {
            let _ = resolve.call0(&JsValue::UNDEFINED);
            return;
        };
        let f: &js_sys::Function = resolve.unchecked_ref();
        if window
            .set_timeout_with_callback_and_timeout_and_arguments_0(f, ms as i32)
            .is_err()
        {
            let _ = resolve.call0(&JsValue::UNDEFINED);
        }
    });
    let _ = JsFuture::from(promise).await;
}

/// Register an [`AbortController`] with `control` so [`TaskControl::cancel`]
/// aborts the in-flight request immediately.
pub fn register_abort(control: &TaskControl, ctrl: &AbortController) -> AbortGuard {
    let ctrl = ctrl.clone();
    control.register_abort(move || {
        ctrl.abort();
    })
}

/// Whether the browser currently reports a usable network connection.
///
/// Assumed `true` when there is no `navigator` (Web Worker, native host): the
/// check is an optimisation for the offline case, not a gate.
pub fn is_online() -> bool {
    web_sys::window()
        .map(|w| w.navigator().on_line())
        .unwrap_or(true)
}

/// How long a retry waits for connectivity to come back before giving up and
/// consuming a normal retry attempt (5 minutes).
///
/// Without this, the whole retry budget (`max_retries` × jittered backoff,
/// ~3.5s by default) is spent inside a single Wi-Fi switch or VPN flap, and a
/// resumable transfer fails for no reason.
const ONLINE_WAIT_MAX_MS: u32 = 5 * 60 * 1000;

/// Sleep before a retry, first waiting out an outage.
///
/// If the browser says it is offline, poll until it is online again (up to
/// [`ONLINE_WAIT_MAX_MS`]) *before* the backoff sleep, so a dropped link pauses
/// the transfer instead of burning its retry budget. Resume state makes the
/// eventual retry cheap.
pub async fn wait_before_retry(delay_ms: u32) {
    if !is_online() {
        let mut waited = 0u32;
        while !is_online() && waited < ONLINE_WAIT_MAX_MS {
            sleep_ms(1000).await;
            waited += 1000;
        }
    }
    sleep_ms(delay_ms).await;
}

/// Parse an HTTP `Retry-After` header from a fetch `Response`, if present.
pub fn response_retry_after_ms(resp: &Response) -> Option<u32> {
    resp.headers()
        .get("retry-after")
        .ok()
        .flatten()
        .and_then(|v| parse_retry_after_ms(&v))
}

/// Build a `Request` for `url` with the given method, headers and body.
///
/// Returns the request together with its `AbortController`: pass it back to
/// [`fetch`]/[`read_all`]/[`stream_body`] so a timeout aborts the underlying
/// transfer instead of leaving the request (and its connection buffers)
/// running in the background.
pub fn request(
    url: &str,
    method: &str,
    headers: &Headers,
    body: Option<&JsValue>,
) -> Result<(Request, AbortController), LibfwError> {
    let init = RequestInit::new();
    init.set_method(method);
    if let Some(body) = body {
        init.set_body(body);
    }
    init.set_headers(headers);
    let ctrl = AbortController::new()
        .map_err(|e| LibfwError::Js(format!("AbortController unavailable: {e:?}")))?;
    init.set_signal(Some(&ctrl.signal()));
    let req = Request::new_with_str_and_init(url, &init)
        .map_err(|e| LibfwError::Network(format!("failed to build request for `{url}`: {e:?}")));
    req.map(|r| (r, ctrl))
}

/// Perform a `fetch` and return the `Response`, aborting after `timeout_ms`.
pub async fn fetch(
    request: &Request,
    timeout_ms: u32,
    ctrl: &AbortController,
) -> Result<Response, LibfwError> {
    let window = web_sys::window()
        .ok_or_else(|| LibfwError::Js("no window available".into()))?;
    let promise = window.fetch_with_request(request);
    let value = JsFuture::from(with_timeout(promise, timeout_ms, Some(ctrl)))
        .await
        .map_err(|e| LibfwError::Network(format!("fetch failed: {}", js_value_string(&e))))?;
    Ok(value.unchecked_into())
}

/// Wrap a JS promise with a deadline.
///
/// The timeout is enforced by aborting the request's `AbortController` only
/// when the deadline actually fires. If the underlying promise resolves or
/// rejects before that time, the timer is cleared. All `Closure`s are dropped
/// asynchronously via `setTimeout(0)` so a live callback is never freed while
/// still on the JS call stack.
fn with_timeout(
    promise: js_sys::Promise,
    ms: u32,
    abort: Option<&AbortController>,
) -> js_sys::Promise {
    if ms == 0 {
        return promise;
    }
    // See `sleep_ms`: never hand `setTimeout` a value that casts negative.
    let ms = ms.min(i32::MAX as u32);
    let Some(window) = web_sys::window() else {
        return promise;
    };

    let holders: Rc<RefCell<Vec<Closure<dyn FnMut(JsValue)>>>> = Rc::new(RefCell::new(Vec::new()));
    let timeout_holder: Rc<RefCell<Option<Closure<dyn FnMut()>>>> = Rc::new(RefCell::new(None));
    let scheduled = Rc::new(Cell::new(None::<i32>));
    let finished = Rc::new(Cell::new(false));

    let defer_drop = {
        let window = window.clone();
        let holders = holders.clone();
        let timeout_holder = timeout_holder.clone();
        Rc::new(move || {
            let holders = holders.clone();
            let timeout_holder = timeout_holder.clone();
            let drop_cb = Closure::once_into_js(move || {
                holders.borrow_mut().clear();
                timeout_holder.borrow_mut().take();
            });
            let cb: &js_sys::Function = drop_cb.unchecked_ref();
            let _ = window.set_timeout_with_callback_and_timeout_and_arguments_0(cb, 0);
        })
    };

    js_sys::Promise::new(&mut |resolve, reject| {
        let resolve_fn = js_sys::Function::from(resolve.clone());
        let reject_fn = js_sys::Function::from(reject.clone());

        let on_ok = {
            let window = window.clone();
            let scheduled = scheduled.clone();
            let finished = finished.clone();
            let defer_drop = defer_drop.clone();
            Closure::wrap(Box::new(move |value: JsValue| {
                if finished.replace(true) {
                    return;
                }
                if let Some(id) = scheduled.take() {
                    window.clear_timeout_with_handle(id);
                }
                defer_drop();
                let _ = resolve_fn.call1(&JsValue::UNDEFINED, &value);
            }) as Box<dyn FnMut(JsValue)>)
        };

        let on_err = {
            let window = window.clone();
            let scheduled = scheduled.clone();
            let finished = finished.clone();
            let defer_drop = defer_drop.clone();
            Closure::wrap(Box::new(move |err: JsValue| {
                if finished.replace(true) {
                    return;
                }
                if let Some(id) = scheduled.take() {
                    window.clear_timeout_with_handle(id);
                }
                defer_drop();
                let _ = reject_fn.call1(&JsValue::UNDEFINED, &err);
            }) as Box<dyn FnMut(JsValue)>)
        };

        let _ = promise.then2(&on_ok, &on_err);
        holders.borrow_mut().push(on_ok);
        holders.borrow_mut().push(on_err);

        let timeout_abort = abort.cloned();
        let timeout_reject = reject.clone();
        let timeout_finished = finished.clone();
        let timeout_scheduled = scheduled.clone();
        let timeout_defer = defer_drop.clone();
        let timeout_cb = Closure::wrap(Box::new(move || {
            if timeout_finished.replace(true) {
                return;
            }
            timeout_scheduled.take();
            if let Some(ctrl) = timeout_abort.as_ref() {
                ctrl.abort();
            }
            timeout_defer();
            let err = js_sys::Error::new(&format!("libfw request timed out after {ms}ms"));
            let _ = timeout_reject.call1(&JsValue::UNDEFINED, &err.into());
        }) as Box<dyn FnMut()>);

        if let Ok(timer_id) = window.set_timeout_with_callback_and_timeout_and_arguments_0(
            timeout_cb.as_ref().unchecked_ref(),
            ms as i32,
        ) {
            scheduled.set(Some(timer_id));
            timeout_holder.borrow_mut().replace(timeout_cb);
        }
    })
}

/// Read the entire response body into memory (used for small JSON payloads
/// like directory listings).
pub async fn read_all(
    resp: &Response,
    timeout_ms: u32,
    ctrl: &AbortController,
) -> Result<Vec<u8>, LibfwError> {
    let promise = resp.array_buffer().map_err(|e| {
        LibfwError::Network(format!("arrayBuffer() failed: {}", js_value_string(&e)))
    })?;
    let value = JsFuture::from(with_timeout(promise, timeout_ms, Some(ctrl)))
        .await
        .map_err(|e| LibfwError::Network(format!("body read failed: {}", js_value_string(&e))))?;
    let buf: js_sys::ArrayBuffer = value.unchecked_into();
    Ok(js_sys::Uint8Array::new(&buf).to_vec())
}

/// Stream a response body chunk by chunk, invoking `on_chunk` for each
/// `Uint8Array` slice. Memory stays bounded: chunks are handed to the
/// caller and dropped immediately.
///
/// The callback is async so transfers can pause/resume/cancel between
/// chunks while yielding to the JS event loop.
pub async fn stream_body<F, Fut>(
    resp: &Response,
    timeout_ms: u32,
    ctrl: &AbortController,
    mut on_chunk: F,
) -> Result<(), LibfwError>
where
    F: FnMut(Vec<u8>) -> Fut,
    Fut: std::future::Future<Output = Result<(), LibfwError>>,
{
    let body = resp
        .body()
        .ok_or_else(|| LibfwError::Network("response has no body stream".into()))?;
    let reader: web_sys::ReadableStreamDefaultReader = body.get_reader().unchecked_into();
    loop {
        // A stalled body (peer stops sending) must also time out, not just
        // the initial connection. The controller abort cancels the whole
        // response body, which is exactly what we want here.
        let value = JsFuture::from(with_timeout(reader.read(), timeout_ms, Some(ctrl)))
            .await
            .map_err(|e| {
                LibfwError::Network(format!("body read failed: {}", js_value_string(&e)))
            })?;
        let obj: js_sys::Object = value.unchecked_into();
        let done = Reflect::get(&obj, &JsValue::from_str("done"))
            .map_err(|e| LibfwError::Network(format!("bad stream chunk: {e:?}")))?
            .as_bool()
            .unwrap_or(false);
        if done {
            break;
        }
        let value = Reflect::get(&obj, &JsValue::from_str("value"))
            .map_err(|e| LibfwError::Network(format!("bad stream chunk: {e:?}")))?;
        let bytes = crate::js::u8_vec_from_js(&value)?;
        if !bytes.is_empty() {
            on_chunk(bytes).await?;
        }
    }
    Ok(())
}

/// The body of an upload request.
///
/// Compressed chunks live in WASM memory and are handed to `xhr.send` as a
/// typed array (one copy into the JS heap); uncompressed chunks are passed as a
/// `File.slice` `Blob` view so the browser streams directly from disk without
/// copying into JS or WASM memory.
pub enum XhrBody<'a> {
    /// Bytes living in WASM linear memory (compressed payloads, empty bodies).
    Bytes(&'a [u8]),
    /// A JS `Blob` (typically a `File.slice`) streamed directly by the browser.
    Blob(&'a web_sys::Blob),
}

/// Send `body` once the request is set up, accepting either representation.
fn xhr_send(xhr: &XmlHttpRequest, body: &XhrBody<'_>) -> Result<(), JsValue> {
    match body {
        // `send` accepts a typed array directly; wrapping it in a `Blob` first
        // copies the whole compressed chunk a second time for no benefit.
        XhrBody::Bytes(bytes) => xhr.send_with_opt_u8_array(Some(bytes)),
        XhrBody::Blob(blob) => xhr.send_with_opt_blob(Some(blob)),
    }
}

/// Result of an `XMLHttpRequest` POST: HTTP status code and optional
/// `Retry-After` delay parsed from response headers.
pub struct XhrResponse {
    pub status: u16,
    pub retry_after_ms: Option<u32>,
}

/// `XMLHttpRequest`-based POST that only fails after `timeout_ms` without
/// progress (when `timeout_ms > 0`). Registers with `control` so
/// [`TaskControl::cancel`] aborts the request immediately.
pub async fn xhr_post(
    url: &str,
    header_pairs: &[(String, String)],
    body: XhrBody<'_>,
    timeout_ms: u32,
    control: &TaskControl,
    on_progress: Option<Rc<dyn Fn(u64, u64)>>,
) -> Result<XhrResponse, LibfwError> {
    control.check()?;
    let xhr = XmlHttpRequest::new()
        .map_err(|e| LibfwError::Js(format!("XmlHttpRequest::new failed: {e:?}")))?;
    xhr.open_with_async("POST", url, true)
        .map_err(|e| LibfwError::Js(format!("xhr open failed: {e:?}")))?;
    for (name, value) in header_pairs {
        xhr.set_request_header(name, value)
            .map_err(|e| LibfwError::Js(format!("xhr set_request_header failed: {e:?}")))?;
    }
    let window = web_sys::window()
        .ok_or_else(|| LibfwError::Js("no window available".into()))?;
    let upload = xhr
        .upload()
        .map_err(|e| LibfwError::Js(format!("xhr.upload() failed: {e:?}")))?;

    let _abort_guard = {
        let xhr = xhr.clone();
        control.register_abort(move || {
            let _ = xhr.abort();
        })
    };

    // Rolling monotonic deadline (ms). Any upload/response progress refreshes it.
    let deadline: Rc<Cell<f64>> = Rc::new(Cell::new(now_ms()));
    let finished: Rc<Cell<bool>> = Rc::new(Cell::new(false));
    let watchdog_id: Rc<Cell<Option<i32>>> = Rc::new(Cell::new(None));
    let holders: Rc<RefCell<Vec<Closure<dyn FnMut()>>>> = Rc::new(RefCell::new(Vec::new()));
    let progress_holder: Rc<RefCell<Option<Closure<dyn FnMut(web_sys::ProgressEvent)>>>> =
        Rc::new(RefCell::new(None));

    // Detach all handlers immediately and defer closure drops via setTimeout(0)
    // so a live closure is never freed while still on the JS call stack.
    let release: Rc<dyn Fn()> = {
        let xhr = xhr.clone();
        let upload = upload.clone();
        let window = window.clone();
        let holders = holders.clone();
        let progress_holder = progress_holder.clone();
        let watchdog_id = watchdog_id.clone();
        Rc::new(move || {
            if let Some(id) = watchdog_id.take() {
                window.clear_interval_with_handle(id);
            }
            xhr.set_onreadystatechange(None);
            let target: &XmlHttpRequestEventTarget = xhr.unchecked_ref();
            target.set_onerror(None);
            target.set_onabort(None);
            let up: &XmlHttpRequestEventTarget = upload.unchecked_ref();
            up.set_onprogress(None);
            let holders = holders.clone();
            let progress_holder = progress_holder.clone();
            let drop_handlers = Closure::once_into_js(move || {
                holders.borrow_mut().clear();
                progress_holder.borrow_mut().take();
            });
            let cb: &js_sys::Function = drop_handlers.unchecked_ref();
            let _ = window.set_timeout_with_callback_and_timeout_and_arguments_0(cb, 0);
        })
    };

    let promise = js_sys::Promise::new(&mut |resolve, reject| {
        let xhr = xhr.clone();
        let window = window.clone();
        let deadline = deadline.clone();
        let finished = finished.clone();
        let watchdog_id = watchdog_id.clone();
        let holders = holders.clone();
        let progress_holder = progress_holder.clone();
        let on_progress = on_progress.clone();
        let resolve = resolve.clone();
        let reject = reject.clone();

        // No-progress watchdog: only armed when `timeout_ms > 0`.
        if timeout_ms > 0 {
            let watchdog = {
                let xhr = xhr.clone();
                let deadline = deadline.clone();
                let finished = finished.clone();
                let reject = reject.clone();
                let release = release.clone();
                Closure::wrap(Box::new(move || {
                    if finished.get() {
                        return;
                    }
                    if now_ms() - deadline.get() > timeout_ms as f64 {
                        finished.set(true);
                        release();
                        let _ = xhr.abort();
                        let _ = reject.call1(
                            &JsValue::NULL,
                            &JsValue::from_str(&format!(
                                "libfw upload stalled for {timeout_ms}ms (no progress)"
                            )),
                        );
                    }
                }) as Box<dyn FnMut()>)
            };
            match window.set_interval_with_callback_and_timeout_and_arguments_0(
                watchdog.as_ref().unchecked_ref(),
                500,
            ) {
                Ok(id) => {
                    watchdog_id.set(Some(id));
                    holders.borrow_mut().push(watchdog);
                }
                Err(e) => {
                    finished.set(true);
                    let _ = reject.call1(
                        &JsValue::NULL,
                        &JsValue::from_str(&format!("libfw setInterval failed: {e:?}")),
                    );
                    return;
                }
            }
        }

        let on_upload_progress = {
            let deadline = deadline.clone();
            let on_progress = on_progress.clone();
            Closure::wrap(Box::new(move |ev: web_sys::ProgressEvent| {
                deadline.set(now_ms());
                if let Some(cb) = &on_progress {
                    cb(ev.loaded() as u64, ev.total() as u64);
                }
            }) as Box<dyn FnMut(web_sys::ProgressEvent)>)
        };
        let upload_target: &XmlHttpRequestEventTarget = upload.unchecked_ref();
        upload_target.set_onprogress(Some(on_upload_progress.as_ref().unchecked_ref()));
        *progress_holder.borrow_mut() = Some(on_upload_progress);

        let on_readystatechange = {
            let xhr = xhr.clone();
            let deadline = deadline.clone();
            let finished = finished.clone();
            let resolve = resolve.clone();
            let reject = reject.clone();
            let release = release.clone();
            Closure::wrap(Box::new(move || {
                if finished.get() {
                    return;
                }
                let state = xhr.ready_state();
                if state >= 2 {
                    deadline.set(now_ms());
                }
                if state == 4 {
                    finished.set(true);
                    release();
                    let status = xhr.status().unwrap_or(0);
                    if status > 0 {
                        let _ = resolve.call1(&JsValue::NULL, &JsValue::from_f64(status as f64));
                    } else {
                        let _ = reject.call1(
                            &JsValue::NULL,
                            &JsValue::from_str("libfw upload network error (empty status)"),
                        );
                    }
                }
            }) as Box<dyn FnMut()>)
        };
        xhr.set_onreadystatechange(Some(on_readystatechange.as_ref().unchecked_ref()));
        holders.borrow_mut().push(on_readystatechange);

        let on_error = {
            let finished = finished.clone();
            let reject = reject.clone();
            let release = release.clone();
            Closure::wrap(Box::new(move || {
                if finished.get() {
                    return;
                }
                finished.set(true);
                release();
                let _ = reject.call1(&JsValue::NULL, &JsValue::from_str("libfw upload network error"));
            }) as Box<dyn FnMut()>)
        };
        let xhr_target: &XmlHttpRequestEventTarget = xhr.unchecked_ref();
        xhr_target.set_onerror(Some(on_error.as_ref().unchecked_ref()));
        holders.borrow_mut().push(on_error);

        let on_abort = {
            let finished = finished.clone();
            let reject = reject.clone();
            let release = release.clone();
            Closure::wrap(Box::new(move || {
                if finished.get() {
                    return;
                }
                finished.set(true);
                release();
                let _ = reject.call1(&JsValue::NULL, &JsValue::from_str("libfw upload aborted"));
            }) as Box<dyn FnMut()>)
        };
        xhr_target.set_onabort(Some(on_abort.as_ref().unchecked_ref()));
        holders.borrow_mut().push(on_abort);

        if let Err(e) = xhr_send(&xhr, &body) {
            finished.set(true);
            release();
            let _ = reject.call1(
                &JsValue::NULL,
                &JsValue::from_str(&format!("libfw xhr.send failed: {e:?}")),
            );
        }
    });

    let status = JsFuture::from(promise)
        .await
        .map_err(|e| {
            if control.is_cancelled() {
                LibfwError::Cancelled
            } else {
                LibfwError::Network(format!("upload request failed: {}", js_value_string(&e)))
            }
        })?
        .as_f64()
        .unwrap_or(0.0) as u16;
    let retry_after_ms = xhr
        .get_response_header("retry-after")
        .ok()
        .flatten()
        .and_then(|v| parse_retry_after_ms(&v));
    Ok(XhrResponse {
        status,
        retry_after_ms,
    })
}

/// Header map helper: `Authorization: Bearer <token>` plus the protocol
/// handshake and optional `x-libfw-accept-compress` / zrip level.
///
/// Uses `x-libfw-accept-compress: zrip` rather than `Accept-Encoding` because
/// browsers silently strip `Accept-Encoding` as a Fetch-forbidden header.
/// `level` is only sent when `accept_zrip` is true.
pub fn auth_headers(token: &str, accept_zrip: bool, level: Option<i32>) -> Result<Headers, LibfwError> {
    let headers = Headers::new()
        .map_err(|e| LibfwError::Js(format!("Headers::new failed: {e:?}")))?;
    headers
        .set("Authorization", &format!("Bearer {token}"))
        .map_err(|e| LibfwError::Js(format!("set Authorization failed: {e:?}")))?;
    // Advertise the wire protocol so the server can verify client/server
    // builds are matched (it replies 426 on a mismatch).
    headers
        .set(
            libfw_core::HEADER_PROTOCOL,
            libfw_core::protocol_header_value(),
        )
        .map_err(|e| LibfwError::Js(format!("set protocol header failed: {e:?}")))?;
    if accept_zrip {
        headers
            .set(libfw_core::HEADER_ACCEPT_COMPRESS, "zrip")
            .map_err(|e| LibfwError::Js(format!("set accept-compress header failed: {e:?}")))?;
        if let Some(l) = level {
            headers
                .set(libfw_core::HEADER_COMPRESS_LEVEL, &l.to_string())
                .map_err(|e| LibfwError::Js(format!("set compress-level header failed: {e:?}")))?;
        }
    }
    Ok(headers)
}

/// Fetch the server's capability advertisement (`GET /capabilities`) with
/// retries on transient failures.
///
/// The endpoint is public (no credentials needed). A `404` means the server
/// does not serve the route; the caller decides how to fall back.
pub async fn fetch_capabilities(
    base_url: &str,
    config: &ClientConfig,
    control: &TaskControl,
) -> Result<libfw_core::Capabilities, LibfwError> {
    let url = format!("{}/capabilities", base_url.trim_end_matches('/'));
    let mut attempts = 0u32;
    loop {
        control.wait_ready().await?;
        control.check()?;
        let headers = Headers::new()
            .map_err(|e| LibfwError::Js(format!("Headers::new failed: {e:?}")))?;
        let (req, ctrl) = request(&url, "GET", &headers, None)?;
        let _guard = register_abort(control, &ctrl);
        let res = async {
            let resp = fetch(&req, config.timeout_ms, &ctrl)
                .await
                .map_err(|e| (e, None))?;
            let status = resp.status();
            if status != 200 {
                let ra = response_retry_after_ms(&resp);
                return Err((LibfwError::Http { status, url: url.clone() }, ra));
            }
            let body = read_all(&resp, config.timeout_ms, &ctrl)
                .await
                .map_err(|e| (e, None))?;
            serde_json::from_slice(&body)
                .map_err(|e| (LibfwError::Protocol(format!("bad /capabilities JSON: {e}")), None))
        }
        .await;
        match res {
            Ok(caps) => return Ok(caps),
            Err((e, retry_after)) => {
                if control.is_cancelled() {
                    return Err(LibfwError::Cancelled);
                }
                if !e.is_retryable() || attempts >= config.max_retries {
                    return Err(e);
                }
                let delay = config.retry_delay_ms(attempts, retry_after);
                attempts += 1;
                wait_before_retry(delay).await;
            }
        }
    }
}

/// Percent-encode a virtual path for use in a URL, preserving `/`.
pub fn encode_path(path: &str) -> String {
    path.split('/')
        .map(|seg| {
            js_sys::encode_uri_component(seg)
                .as_string()
                .unwrap_or_else(|| seg.to_string())
        })
        .collect::<Vec<_>>()
        .join("/")
}

/// Build the full URL for a resource.
pub fn file_url(base_url: &str, path: &str) -> String {
    let base = base_url.trim_end_matches('/');
    format!("{base}/file/{}", encode_path(path))
}

/// Build the full URL for a directory listing.
pub fn dir_url(base_url: &str, path: &str) -> String {
    let base = base_url.trim_end_matches('/');
    if path.is_empty() {
        format!("{base}/dir")
    } else {
        format!("{base}/dir/{}", encode_path(path))
    }
}

#[cfg(test)]
mod tests {
    #[test]
    #[cfg(target_arch = "wasm32")]
    fn url_encoding_preserves_slashes() {
        use super::encode_path;
        assert_eq!(encode_path("a b/c d.txt"), "a%20b/c%20d.txt");
        assert_eq!(encode_path("simple/file.txt"), "simple/file.txt");
    }

    #[test]
    #[cfg(target_arch = "wasm32")]
    fn url_builders() {
        use super::{dir_url, file_url};
        assert_eq!(file_url("http://h:8080/", "a/b"), "http://h:8080/file/a/b");
        assert_eq!(dir_url("http://h/", ""), "http://h/dir");
        assert_eq!(dir_url("http://h", "sub"), "http://h/dir/sub");
    }
}
