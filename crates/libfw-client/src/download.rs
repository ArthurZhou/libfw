//! Download scheduler: recursive folder listing, per-file streaming
//! downloads with Range/If-Range resume, exponential-backoff retries and
//! bounded-memory zrip decompression.

use std::cell::{Cell, RefCell};
use std::collections::BTreeMap;
use std::rc::Rc;

use js_sys::Reflect;
use wasm_bindgen::JsValue;
use web_sys::Response;

use futures::stream::FuturesUnordered;
use futures::StreamExt;
use libfw_core::compress::{decompressor, CompressionFormat};
use libfw_core::storage::DirEntry;
use libfw_core::{HEADER_COMPRESS, MIN_PARALLEL_DOWNLOAD_BYTES};

use crate::config::ClientConfig;
use crate::error::LibfwError;
use crate::http::{
    auth_headers, dir_url, fetch, file_url, read_all, register_abort, request,
    response_retry_after_ms, stream_body, wait_before_retry,
};
use crate::js::Callbacks;
use crate::plan::{total_bytes, FileEntry};
use crate::state::{Semaphore, TaskControl};
use crate::tune::{now_ms, TuneHandle};
use crate::upload::tune_tick;

/// Maximum number of full-file restarts (from `416` or unexpected `200`)
/// before falling back to sequential streaming or surfacing the error.
const MAX_RESTARTS: u32 = 3;

/// A single file download outcome, used for resume-state bookkeeping.
struct DownloadOutcome {
    /// Final absolute size/offset observed from the server.
    size: u64,
}

/// Persist download progress roughly every this many bytes so an
/// interrupted transfer can resume from a recent offset instead of
/// restarting from byte 0.
const RESUME_SAVE_EVERY: u64 = 4 * 1024 * 1024;

/// List the immediate children of a virtual directory via `GET /dir/..`,
/// retrying transient failures with jittered backoff.
async fn list_dir(
    base_url: &str,
    token: &str,
    path: &str,
    control: &TaskControl,
    config: &ClientConfig,
) -> Result<Vec<DirEntry>, LibfwError> {
    let url = dir_url(base_url, path);
    let mut attempts = 0u32;
    loop {
        control.wait_ready().await?;
        control.check()?;
        let headers = auth_headers(token, false, None)?;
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
            serde_json::from_slice::<Vec<DirEntry>>(&body)
                .map_err(|e| (LibfwError::Protocol(format!("bad listing JSON: {e}")), None))
        }
        .await;
        match res {
            Ok(entries) => return Ok(entries),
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

/// Recursively collect every file under `path` (server-side walk).
///
/// Iterative with an explicit stack so deep directory trees neither blow
/// the compiler recursion limit nor the WASM call stack.
///
/// The paths come from the server and are therefore untrusted: they are
/// validated with the same syntax rules the server enforces (no absolute
/// paths, `..`, backslashes, control characters) before they may be used as a
/// local write target, and a directory is only expanded once so a malicious
/// listing that repeats a parent entry cannot loop forever.
async fn collect_files(
    base_url: &str,
    token: &str,
    path: &str,
    control: &TaskControl,
    config: &ClientConfig,
) -> Result<Vec<FileEntry>, LibfwError> {
    let mut out = Vec::new();
    let mut visited: std::collections::HashSet<String> = std::collections::HashSet::new();
    let mut stack = vec![path.to_string()];
    visited.insert(path.to_string());
    while let Some(dir) = stack.pop() {
        control.check()?;
        for entry in list_dir(base_url, token, &dir, control, config).await? {
            if entry.path.starts_with('/')
                || libfw_core::auth::has_unsafe_path_syntax(&entry.path)
            {
                return Err(LibfwError::Protocol(format!(
                    "server listed an unsafe path: `{}`",
                    entry.path
                )));
            }
            if entry.is_dir {
                if visited.insert(entry.path.clone()) {
                    stack.push(entry.path);
                }
            } else if visited.insert(entry.path.clone()) {
                out.push(FileEntry {
                    path: entry.path,
                    size: entry.size,
                    mtime: entry.mtime,
                });
            }
        }
    }
    out.sort_by(|a, b| a.path.cmp(&b.path));
    Ok(out)
}

/// Download one file with resume + retry.
///
/// Routing (tus-style): a file with many remaining bytes uses the **parallel**
/// path — `download_window` concurrent byte-range GETs, so a single file's
/// throughput is bounded by bandwidth instead of one connection's
/// `chunk_size / RTT`. Small files and the tail of a large file stay on the
/// sequential single-connection path. Both paths resume from the persisted
/// contiguous offset and re-validate it against the server (which is the
/// source of truth for what exists).
// The tuning plumbing (tune handle + negotiated level) makes this past the
// 7-arg lint; grouping it would churn every call site for no gain.
#[allow(clippy::too_many_arguments)]
async fn download_file(
    base_url: &str,
    token: &str,
    file: &FileEntry,
    known_size: Option<u64>,
    known_etag: Option<&str>,
    callbacks: &Callbacks,
    control: &TaskControl,
    config: &ClientConfig,
    tune: &TuneHandle,
    level: i32,
) -> Result<DownloadOutcome, LibfwError> {
    callbacks.on_file_start(&file.path, known_size.unwrap_or(file.size))?;

    // 1. Load persisted resume state: { etag, offset }.
    let mut resume: Option<(String, u64)> = None;
    if let Some(state) = callbacks.load_state("download", &file.path).await? {
        let etag = Reflect::get(&state, &JsValue::from_str("etag"))
            .ok()
            .and_then(|v| v.as_string())
            .unwrap_or_default();
        let offset = crate::js::safe_u64(
            &Reflect::get(&state, &JsValue::from_str("offset")).unwrap_or(JsValue::UNDEFINED),
            "offset",
        )?;
        if !etag.is_empty() && offset > 0 {
            resume = Some((etag, offset));
        }
    }

    let mut offset = resume.as_ref().map(|(_, o)| *o).unwrap_or(0);
    let mut etag = resume.as_ref().map(|(e, _)| e.clone()).unwrap_or_default();
    let mut attempts = 0u32;
    let mut restarts = 0u32;
    let mut force_sequential = known_size.is_none();
    let mut credited = false;

    if let Some(size) = known_size {
        match classify_download(size, offset) {
            DownloadDisposition::Restart => {
                offset = 0;
                etag = String::new();
            }
            DownloadDisposition::AlreadyDone => {
                if size == 0 {
                    return finish_download(file, callbacks, etag, DownloadOutcome { size: 0 })
                        .await;
                }
                // Validate persisted ETag against the authoritative server ETag
                // before trusting `AlreadyDone` (remote content of identical
                // length may have changed).
                let server_etag = match known_etag {
                    Some(e) if !e.is_empty() => e.to_string(),
                    _ => {
                        let (e, _) = fetch_meta(base_url, token, &file.path, control, config).await?;
                        e
                    }
                };
                if !etag.is_empty() && !server_etag.is_empty() && etag == server_etag {
                    control.add_progress(offset);
                    control.report_progress_if(callbacks)?;
                    return finish_download(file, callbacks, etag, DownloadOutcome { size })
                        .await;
                }
                // ETag mismatch (or missing) → restart from byte 0.
                offset = 0;
                etag = String::new();
            }
            DownloadDisposition::Transfer => {}
        }
    }

    loop {
        control.wait_ready().await?;
        control.check()?;

        // 2. Chunked path for large remaining transfers (unless sequential
        //    fallback was forced by missing Content-Length or Range stripping).
        let file_size = known_size.unwrap_or(file.size);
        if !force_sequential && should_chunked(file_size, offset) {
            match download_file_parallel(
                base_url,
                token,
                file,
                &etag,
                &mut offset,
                &mut credited,
                callbacks,
                control,
                config,
                tune,
                level,
            )
            .await
            {
                Ok((meta_etag, outcome)) => {
                    etag = meta_etag;
                    return finish_download(file, callbacks, etag, outcome).await;
                }
                Err(LibfwError::Http { status: 200, .. }) => {
                    // Server or intermediary returned 200 to a Range GET.
                    // If Range was stripped on a fresh start or we've hit the
                    // restart cap, fall back to sequential 200 streaming.
                    restarts += 1;
                    if offset == 0 || restarts >= MAX_RESTARTS {
                        force_sequential = true;
                    }
                    offset = 0;
                    etag.clear();
                    attempts = 0;
                    continue;
                }
                Err(LibfwError::Http { status: 416, url }) => {
                    restarts += 1;
                    if restarts > MAX_RESTARTS {
                        return Err(LibfwError::Http { status: 416, url });
                    }
                    offset = 0;
                    etag.clear();
                    attempts = 0;
                    continue;
                }
                Err(e) => {
                    if control.is_cancelled() {
                        return Err(LibfwError::Cancelled);
                    }
                    if !e.is_retryable() || attempts >= config.max_retries {
                        return Err(e);
                    }
                    let delay = config.retry_delay_ms(attempts, None);
                    attempts += 1;
                    callbacks.log(&format!(
                        "retrying `{}` (attempt {attempts}): {e}",
                        file.path
                    ));
                    if tune.borrow().enabled() {
                        tune_tick(tune, control, control.done_bytes(), None, true);
                    }
                    wait_before_retry(delay).await;
                }
            }
            continue;
        }

        // 3. Sequential single-connection path (small files, tails, or fallback).
        let headers = auth_headers(token, config.compress, Some(level))?;
        if !force_sequential || offset > 0 {
            headers
                .set("Range", &format!("bytes={offset}-"))
                .map_err(|e| LibfwError::Js(format!("set Range failed: {e:?}")))?;
        }
        if offset > 0 && !etag.is_empty() {
            headers
                .set("If-Range", &etag)
                .map_err(|e| LibfwError::Js(format!("set If-Range failed: {e:?}")))?;
        }
        let url = file_url(base_url, &file.path);
        let (req, ctrl) = request(&url, "GET", &headers, None)?;
        let _guard = register_abort(control, &ctrl);

        let t0 = now_ms();
        let attempt_res: Result<DownloadOutcome, (LibfwError, Option<u32>)> = async {
            let resp = fetch(&req, config.timeout_ms, &ctrl)
                .await
                .map_err(|e| (e, None))?;
            let rtt = now_ms() - t0;
            match resp.status() {
                200 => {
                    etag = response_etag(&resp).unwrap_or_else(|| std::mem::take(&mut etag));
                    let outcome = stream_download(
                        &resp,
                        file,
                        callbacks,
                        control,
                        tune,
                        0,
                        &mut offset,
                        &mut credited,
                        &etag,
                        config.timeout_ms,
                        &ctrl,
                    )
                    .await
                    .map_err(|e| (e, None))?;
                    if tune.borrow().enabled() {
                        tune_tick(tune, control, control.done_bytes(), Some(rtt), false);
                    }
                    Ok(outcome)
                }
                206 => {
                    if etag.is_empty() {
                        etag = response_etag(&resp).unwrap_or_default();
                    }
                    let start = content_range_start(&resp).unwrap_or(offset);
                    let outcome = stream_download(
                        &resp,
                        file,
                        callbacks,
                        control,
                        tune,
                        start,
                        &mut offset,
                        &mut credited,
                        &etag,
                        config.timeout_ms,
                        &ctrl,
                    )
                    .await
                    .map_err(|e| (e, None))?;
                    if tune.borrow().enabled() {
                        tune_tick(tune, control, control.done_bytes(), Some(rtt), false);
                    }
                    Ok(outcome)
                }
                code => {
                    let ra = response_retry_after_ms(&resp);
                    Err((LibfwError::Http { status: code, url: url.clone() }, ra))
                }
            }
        }
        .await;

        match attempt_res {
            Ok(outcome) => return finish_download(file, callbacks, etag, outcome).await,
            Err((LibfwError::Http { status: 416, url }, _)) => {
                restarts += 1;
                if restarts > MAX_RESTARTS {
                    return Err(LibfwError::Http { status: 416, url });
                }
                offset = 0;
                etag.clear();
                attempts = 0;
                continue;
            }
            Err((e, retry_after)) => {
                if control.is_cancelled() {
                    return Err(LibfwError::Cancelled);
                }
                if !e.is_retryable() || attempts >= config.max_retries {
                    return Err(e);
                }
                let delay = config.retry_delay_ms(attempts, retry_after);
                attempts += 1;
                callbacks.log(&format!(
                    "retrying `{}` (attempt {attempts}): {e}",
                    file.path
                ));
                if tune.borrow().enabled() {
                    tune_tick(tune, control, control.done_bytes(), None, true);
                }
                wait_before_retry(delay).await;
            }
        }
    }
}

/// Whether `file` should use the chunked byte-range download path.
///
/// Any transfer with enough remaining bytes to amortise the per-request
/// overhead uses it, even when the (tuned) window is 1: the loop re-reads
/// `download_window`/`chunk_size` before every batch, so a ramp that grows
/// them mid-file takes effect immediately. Small files and short tails stay
/// on the plain sequential path, where one request wins.
fn should_chunked(size: u64, resume_offset: u64) -> bool {
    size >= MIN_PARALLEL_DOWNLOAD_BYTES
        && size.saturating_sub(resume_offset) >= MIN_PARALLEL_DOWNLOAD_BYTES
}

/// A download error that means "the remote file changed / shrank — restart
/// from byte 0" (the parallel path surfaces it as a 416, or a full-body 200
/// despite `If-Range`).
fn is_restart_err(e: &LibfwError) -> bool {
    matches!(e, LibfwError::Http { status: 416 | 200, .. })
}

/// What a persisted resume offset means for a `size`-byte file.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum DownloadDisposition {
    /// The offset is beyond EOF — the remote file shrank; restart from byte 0.
    Restart,
    /// The offset equals the file size — empty file, or already fully on disk.
    AlreadyDone,
    /// There are bytes left to fetch.
    Transfer,
}

/// Classify `offset` against a `size`-byte file.
fn classify_download(size: u64, offset: u64) -> DownloadDisposition {
    if offset > size {
        DownloadDisposition::Restart
    } else if offset == size {
        DownloadDisposition::AlreadyDone
    } else {
        DownloadDisposition::Transfer
    }
}

/// Fetch a file's authoritative `(etag, Option<size>)` via `HEAD` with
/// retries on transient failures.
///
/// Missing `Content-Length` is returned as `None` (rather than `0`) so the
/// caller falls back to a sequential `GET` instead of treating the file as
/// empty.
async fn fetch_meta(
    base_url: &str,
    token: &str,
    path: &str,
    control: &TaskControl,
    config: &ClientConfig,
) -> Result<(String, Option<u64>), LibfwError> {
    let url = file_url(base_url, path);
    let mut attempts = 0u32;
    loop {
        control.wait_ready().await?;
        control.check()?;
        let headers = auth_headers(token, false, None)?;
        let (req, ctrl) = request(&url, "HEAD", &headers, None)?;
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
            let etag = response_etag(&resp).unwrap_or_default();
            let size = content_length(&resp);
            Ok((etag, size))
        }
        .await;
        match res {
            Ok(meta) => return Ok(meta),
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

/// Fetch one byte range `[start, end)` as a single (decompressed) chunk,
/// with per-chunk jittered exponential-backoff retries on transient errors.
async fn download_chunk_with_retry(
    base_url: &str,
    token: &str,
    path: &str,
    etag: &str,
    start: u64,
    end: u64,
    callbacks: &Callbacks,
    control: &TaskControl,
    config: &ClientConfig,
    level: i32,
) -> Result<(Vec<u8>, f64), LibfwError> {
    let mut attempts = 0u32;
    loop {
        control.wait_ready().await?;
        control.check()?;
        let counted = std::rc::Rc::new(std::cell::Cell::new(0u64));
        match download_chunk_once(
            base_url,
            token,
            path,
            etag,
            start,
            end,
            config.compress,
            Some(level),
            config.timeout_ms,
            control.semaphore(),
            control,
            callbacks,
            &counted,
        )
        .await
        {
            Ok((data, rtt)) => {
                if data.len() as u64 != end - start {
                    return Err(LibfwError::Protocol(format!(
                        "chunk {start}..{end} of `{path}` yielded {} bytes, expected {}",
                        data.len(),
                        end - start
                    )));
                }
                let reported = counted.get();
                let len = data.len() as u64;
                if reported < len {
                    control.add_progress(len - reported);
                    control.report_progress_if(callbacks)?;
                }
                return Ok((data, rtt));
            }
            Err((e, _)) if is_restart_err(&e) => {
                let rollback = counted.get();
                if rollback > 0 {
                    control.subtract_progress(rollback);
                }
                return Err(e);
            }
            Err((e, retry_after)) => {
                let rollback = counted.get();
                if rollback > 0 {
                    control.subtract_progress(rollback);
                }
                if control.is_cancelled() {
                    return Err(LibfwError::Cancelled);
                }
                if !e.is_retryable() || attempts >= config.max_retries {
                    return Err(e);
                }
                let delay = config.retry_delay_ms(attempts, retry_after);
                attempts += 1;
                callbacks.log(&format!(
                    "retrying chunk {start}..{end} of `{path}` (attempt {attempts}): {e}"
                ));
                wait_before_retry(delay).await;
            }
        }
    }
}

/// A single `GET` with `Range: bytes=start-(end-1)`, decompressing the
/// response body into one `Vec<u8>`. Returns the chunk plus its TTFB (ms).
#[allow(clippy::too_many_arguments)]
async fn download_chunk_once(
    base_url: &str,
    token: &str,
    path: &str,
    etag: &str,
    start: u64,
    end: u64,
    compress: bool,
    level: Option<i32>,
    timeout_ms: u32,
    semaphore: &Semaphore,
    control: &TaskControl,
    callbacks: &Callbacks,
    counted: &std::rc::Rc<std::cell::Cell<u64>>,
) -> Result<(Vec<u8>, f64), (LibfwError, Option<u32>)> {
    let headers = auth_headers(token, compress, level).map_err(|e| (e, None))?;
    let last = end.saturating_sub(1);
    headers
        .set("Range", &format!("bytes={start}-{last}"))
        .map_err(|e| (LibfwError::Js(format!("set Range failed: {e:?}")), None))?;
    if !etag.is_empty() {
        headers
            .set("If-Range", etag)
            .map_err(|e| (LibfwError::Js(format!("set If-Range failed: {e:?}")), None))?;
    }
    let url = file_url(base_url, path);
    let (req, ctrl) = request(&url, "GET", &headers, None).map_err(|e| (e, None))?;
    let _guard = register_abort(control, &ctrl);
    // Hold the permit for the whole request so the global cap is respected.
    let _permit = semaphore.acquire().await;
    let t0 = now_ms();
    let resp = fetch(&req, timeout_ms, &ctrl).await.map_err(|e| (e, None))?;
    let rtt = now_ms() - t0;
    match resp.status() {
        206 => Ok((
            collect_chunk(&resp, timeout_ms, &ctrl, control, callbacks, counted)
                .await
                .map_err(|e| (e, None))?,
            rtt,
        )),
        code => {
            let ra = response_retry_after_ms(&resp);
            Err((LibfwError::Http { status: code, url }, ra))
        }
    }
}

/// Stream a `206` response body into one decompressed `Vec<u8>`, reporting
/// progress **as the body arrives** (one event per decompressed slice).
///
/// Reporting per received slice — instead of only once the whole range has
/// been buffered — is what makes the bar move while a fetch is still in
/// flight: a single range GET can be many MiB, and on a slow link a bar that
/// only moves at the end reads as frozen. `counted` accumulates the
/// bytes this attempt reported so a failed attempt can roll them back.
async fn collect_chunk(
    resp: &Response,
    timeout_ms: u32,
    ctrl: &web_sys::AbortController,
    control: &TaskControl,
    callbacks: &Callbacks,
    counted: &std::rc::Rc<std::cell::Cell<u64>>,
) -> Result<Vec<u8>, LibfwError> {
    // Decide the wire format from the response header (robust against a
    // server that did not honour our Accept-Encoding).
    let format = resp
        .headers()
        .get(HEADER_COMPRESS)
        .ok()
        .flatten()
        .and_then(|v| CompressionFormat::parse_header(&v))
        .unwrap_or(CompressionFormat::None);

    let decomp = Rc::new(RefCell::new(decompressor(format)));
    let collected = Rc::new(RefCell::new(Vec::new()));

    stream_body(
        resp,
        timeout_ms,
        ctrl,
        {
            let decomp = decomp.clone();
            let collected = collected.clone();
            let control = control.clone();
            let callbacks = callbacks.clone();
            let counted = counted.clone();
            move |chunk| {
                let decomp = decomp.clone();
                let collected = collected.clone();
                let control = control.clone();
                let callbacks = callbacks.clone();
                let counted = counted.clone();
                async move {
                    // Decompress straight into the collector — no intermediate
                    // buffer or extra copy per chunk.
                    let before = collected.borrow().len() as u64;
                    decomp
                        .borrow_mut()
                        .decompress(&chunk, &mut collected.borrow_mut())
                        .map_err(|e| LibfwError::Decompress(e.to_string()))?;
                    // Report the *decompressed* growth so the counter matches
                    // what lands on disk (a compressed body would otherwise
                    // scale progress by the compression ratio).
                    let delta = (collected.borrow().len() as u64).saturating_sub(before);
                    if delta > 0 {
                        counted.set(counted.get().saturating_add(delta));
                        control.add_progress(delta);
                        control.report_progress_if(&callbacks)?;
                    }
                    Ok(())
                }
            }
        },
    )
    .await?;

    // Flush any final decompressed frames.
    decomp
        .borrow_mut()
        .finish(&mut collected.borrow_mut())
        .map_err(|e| LibfwError::Decompress(e.to_string()))?;
    Ok(std::mem::take(&mut *collected.borrow_mut()))
}

/// Download a large file with the tus-style parallel path: `download_window`
/// concurrent byte-range GETs, reordered in memory and emitted to the SDK
/// **strictly in order** (so the SDK's append-mode writable stays correct and
/// never churns a `.crswap` swap file).
///
/// - **Server-authoritative**: starts with a `HEAD` to learn the real size
///   and ETag, validates the persisted resume offset against that ETag, and
///   only fetches the chunks after the contiguous resume point.
/// - **High-latency**: the concurrent window fills the bandwidth-delay
///   product, so a single file's throughput is bounded by bandwidth instead
///   of one connection's `chunk_size / RTT`.
/// - **Retransmission**: each chunk is retried independently (only the lost
///   part is re-fetched); a permanent failure fails the file but the
///   contiguous resume state stays persisted, so a later attempt continues
///   from where the disk actually ends.
#[allow(clippy::too_many_arguments)]
async fn download_file_parallel(
    base_url: &str,
    token: &str,
    file: &FileEntry,
    resume_etag: &str,
    offset: &mut u64,
    credited: &mut bool,
    callbacks: &Callbacks,
    control: &TaskControl,
    config: &ClientConfig,
    tune: &TuneHandle,
    level: i32,
) -> Result<(String, DownloadOutcome), LibfwError> {
    let (meta_etag, maybe_size) =
        fetch_meta(base_url, token, &file.path, control, config).await?;
    let Some(size) = maybe_size else {
        return Err(LibfwError::Http {
            status: 200,
            url: file_url(base_url, &file.path),
        });
    };
    if size == 0 {
        return Err(LibfwError::Protocol(format!(
            "remote size of `{}` is 0; cannot plan parallel chunks",
            file.path
        )));
    }
    // Revalidate the persisted offset against the server's ETag: a changed
    // file restarts from byte 0.
    let start = if !resume_etag.is_empty() && resume_etag != meta_etag {
        *offset = 0;
        0
    } else {
        (*offset).min(size)
    };

    if control.total_bytes() == 0 {
        control.set_total(size);
    }
    if start > 0 && !*credited {
        // Seed progress once with the contiguous bytes already on disk so a
        // mid-file retry never double-counts previously written bytes.
        control.add_progress(start);
        control.report_progress_if(callbacks)?;
        *credited = true;
    }

    let mut contiguous = start;
    let mut last_saved = start;

    while contiguous < size {
        control.wait_ready().await?;
        control.check()?;
        let window = tune.borrow().params().download_window.max(1);
        let chunk_size = tune.borrow().params().chunk_size.max(1);
        let batch: Vec<(u64, u64)> = chunk_batch(contiguous, size, chunk_size, window);

        let results: Vec<Result<(u64, Vec<u8>, f64), LibfwError>> = {
            let etag = meta_etag.clone();
            let path = file.path.clone();
            futures::stream::iter(batch.iter().map(|&(s, e)| {
                let base_url = base_url.to_string();
                let token = token.to_string();
                let path = path.clone();
                let etag = etag.clone();
                let callbacks = callbacks.clone();
                let control = control.clone();
                let config = config.clone();
                async move {
                    let (data, rtt) = download_chunk_with_retry(
                        &base_url, &token, &path, &etag, s, e, &callbacks, &control, &config, level,
                    )
                    .await?;
                    Ok::<_, LibfwError>((s, data, rtt))
                }
            }))
            .buffer_unordered(window)
            .collect()
            .await
        };

        let mut ordered: BTreeMap<u64, (Vec<u8>, f64)> = BTreeMap::new();
        for result in results {
            match result {
                Ok((s, data, rtt)) => {
                    ordered.insert(s, (data, rtt));
                }
                Err(e) => {
                    if tune.borrow().enabled() {
                        tune_tick(tune, control, control.done_bytes(), None, true);
                    }
                    return Err(e);
                }
            }
        }

        // Emit strictly in order (append-safe for the SDK's writable).
        for (chunk_start, (data, rtt)) in ordered {
            if chunk_start != contiguous {
                return Err(LibfwError::Protocol(format!(
                    "download of `{}` lost its contiguous offset ({contiguous} != {chunk_start})",
                    file.path
                )));
            }
            callbacks.on_write_chunk(&file.path, contiguous, &data).await?;
            let len = data.len() as u64;
            contiguous = contiguous.saturating_add(len);
            *offset = contiguous;
            *credited = true;
            if contiguous >= last_saved.saturating_add(RESUME_SAVE_EVERY) {
                last_saved = contiguous;
                let _ = callbacks
                    .save_state("download", &file.path, &resume_state_obj(&meta_etag, contiguous))
                    .await;
            }
            if tune.borrow().enabled() {
                tune_tick(tune, control, control.done_bytes(), Some(rtt), false);
            }
        }
    }

    if contiguous != size {
        return Err(LibfwError::Protocol(format!(
            "download of `{}` stopped at {contiguous} bytes, expected {size}",
            file.path
        )));
    }
    Ok((meta_etag, DownloadOutcome { size: contiguous }))
}

/// At most `window` consecutive `[start, end)` chunks covering `[from, size)`.
///
/// Computed on demand rather than planned up front so a long download can
/// re-read the tuned chunk size between batches, and so a 10 GiB file never
/// materialises its whole chunk list.
fn chunk_batch(from: u64, size: u64, chunk_size: u64, window: usize) -> Vec<(u64, u64)> {
    // Defensive: a 0 chunk size (which config parsing prevents) falls back to
    // the protocol default rather than degenerating into 1-byte chunks.
    let chunk_size = if chunk_size == 0 {
        libfw_core::CHUNK_SIZE
    } else {
        chunk_size
    };
    let mut out = Vec::with_capacity(window.min(1024));
    let mut offset = from.min(size);
    for _ in 0..window {
        if offset >= size {
            break;
        }
        let end = (offset + chunk_size).min(size);
        out.push((offset, end));
        offset = end;
    }
    out
}

/// The contiguous `[start, end)` chunks covering `[from, size)` at
/// `chunk_size`, starting at `from` (a resume offset).
fn parallel_chunks(from: u64, size: u64, chunk_size: u64) -> Vec<(u64, u64)> {
    chunk_batch(from, size, chunk_size, usize::MAX)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn chunk_batch_stops_at_the_window() {
        // At most `window` chunks, always starting exactly at `from`.
        assert_eq!(chunk_batch(0, 100, 10, 3), vec![(0, 10), (10, 20), (20, 30)]);
        // The last chunk of the file is clamped to `size`.
        assert_eq!(chunk_batch(95, 100, 10, 3), vec![(95, 100)]);
        // Starting at EOF yields nothing (no empty chunk).
        assert!(chunk_batch(100, 100, 10, 3).is_empty());
        // A window of 1 is the sequential case.
        assert_eq!(chunk_batch(0, 100, 10, 1), vec![(0, 10)]);
    }

    #[test]
    fn parallel_chunks_cover_file_from_resume() {
        assert_eq!(parallel_chunks(0, 10, 4), vec![(0, 4), (4, 8), (8, 10)]);
        assert_eq!(parallel_chunks(4, 10, 4), vec![(4, 8), (8, 10)]);
        // Resume at EOF → nothing left to fetch.
        assert!(parallel_chunks(10, 10, 4).is_empty());
        // Chunk size larger than the remainder is clamped.
        assert_eq!(parallel_chunks(8, 10, 4), vec![(8, 10)]);
    }

    #[test]
    fn parallel_chunks_zero_chunk_size_uses_one() {
        assert_eq!(parallel_chunks(0, 5, 0), vec![(0, 5)]);
    }

    #[test]
    fn should_chunked_needs_a_large_remaining_transfer() {
        // A large file uses the chunked path even when the tuned window is 1:
        // the loop re-reads the window/chunk size before every batch, so the
        // ramp can widen it mid-file.
        assert!(should_chunked(10 * 1024 * 1024, 0));
        // Small file → one plain sequential request wins.
        assert!(!should_chunked(64 * 1024, 0));
        // Large file, only a tiny tail left → sequential (avoid per-request
        // overhead on the last few bytes).
        assert!(!should_chunked(10 * 1024 * 1024, 10 * 1024 * 1024 - 1024));
    }

    #[test]
    fn classify_download_disposition() {
        // Empty file: nothing to fetch.
        assert_eq!(classify_download(0, 0), DownloadDisposition::AlreadyDone);
        // Fresh download of a non-empty file.
        assert_eq!(classify_download(10, 0), DownloadDisposition::Transfer);
        // Mid-file resume.
        assert_eq!(classify_download(10, 4), DownloadDisposition::Transfer);
        // Fully downloaded: nothing left.
        assert_eq!(classify_download(10, 10), DownloadDisposition::AlreadyDone);
        // Stale offset beyond EOF (file shrank): restart.
        assert_eq!(classify_download(10, 11), DownloadDisposition::Restart);
    }
}

/// Stream a `200`/`206` response body, decompressing on the fly and
/// pushing chunks to JS. `start` is the byte offset the body begins at.
///
/// Progress is persisted to the resume store every [`RESUME_SAVE_EVERY`]
/// bytes (best-effort) so an interrupted transfer can resume from a recent
/// offset; `finish_download` persists the final state on success.
#[allow(clippy::too_many_arguments)]
async fn stream_download(
    resp: &Response,
    file: &FileEntry,
    callbacks: &Callbacks,
    control: &TaskControl,
    tune: &TuneHandle,
    start: u64,
    offset_out: &mut u64,
    credited: &mut bool,
    etag: &str,
    timeout_ms: u32,
    ctrl: &web_sys::AbortController,
) -> Result<DownloadOutcome, LibfwError> {
    let format = resp
        .headers()
        .get(HEADER_COMPRESS)
        .ok()
        .flatten()
        .and_then(|v| CompressionFormat::parse_header(&v))
        .unwrap_or(CompressionFormat::None);

    if control.total_bytes() == 0 {
        if let Some(total) = content_range_total(resp).or_else(|| content_length(resp)) {
            control.set_total(total.max(file.size));
        }
    }

    if start > 0 && !*credited {
        control.add_progress(start);
        control.report_progress_if(callbacks)?;
        *credited = true;
    }

    let decomp = Rc::new(RefCell::new(decompressor(format)));
    let out = Rc::new(RefCell::new(Vec::new()));
    let file_offset = Rc::new(Cell::new(start));
    let last_saved = Rc::new(Cell::new(start));
    let callbacks = callbacks.clone();
    let control = control.clone();
    let tune = tune.clone();
    let path = file.path.clone();
    let etag = etag.to_string();
    let final_size = file.size;

    let stream_res = stream_body(
        resp,
        timeout_ms,
        ctrl,
        |chunk| {
            let decomp = decomp.clone();
            let out = out.clone();
            let file_offset = file_offset.clone();
            let last_saved = last_saved.clone();
            let callbacks = callbacks.clone();
            let control = control.clone();
            let tune = tune.clone();
            let path = path.clone();
            let etag = etag.clone();
            async move {
                control.wait_ready().await?;
                control.check()?;
                decomp
                    .borrow_mut()
                    .decompress(&chunk, &mut out.borrow_mut())
                    .map_err(|e| LibfwError::Decompress(e.to_string()))?;
                let data = std::mem::take(&mut *out.borrow_mut());
                if !data.is_empty() {
                    let offset = file_offset.get();
                    callbacks.on_write_chunk(&path, offset, &data).await?;
                    file_offset.set(offset.saturating_add(data.len() as u64));
                    control.add_progress(data.len() as u64);
                    control.report_progress_if(&callbacks)?;

                    if tune.borrow().enabled() {
                        tune_tick(&tune, &control, control.done_bytes(), None, false);
                    }

                    let done = file_offset.get();
                    if done >= last_saved.get().saturating_add(RESUME_SAVE_EVERY) {
                        last_saved.set(done);
                        let _ = callbacks
                            .save_state("download", &path, &resume_state_obj(&etag, done))
                            .await;
                    }
                }
                Ok(())
            }
        },
    )
    .await;

    *offset_out = file_offset.get();
    if file_offset.get() > 0 {
        *credited = true;
    }
    stream_res?;

    // Flush any final decompressed frames.
    decomp
        .borrow_mut()
        .finish(&mut out.borrow_mut())
        .map_err(|e| LibfwError::Decompress(e.to_string()))?;
    let tail = std::mem::take(&mut *out.borrow_mut());
    if !tail.is_empty() {
        let offset = file_offset.get();
        callbacks.on_write_chunk(&path, offset, &tail).await?;
        file_offset.set(offset.saturating_add(tail.len() as u64));
        *offset_out = file_offset.get();
        control.add_progress(tail.len() as u64);
        control.report_progress_if(&callbacks)?;
    }

    // A body stream can end "cleanly" before the last byte (an intermediary
    // closing an idle HTTP/1.1 connection surfaces as `done: true`, not as an
    // error). Without this check the short file is reported as a success and
    // `finish_download` persists `offset = size`, so every later run classifies
    // it as already complete — a permanent, silent corruption. The parallel
    // path has always validated its contiguous coverage; this is the
    // sequential path's equivalent.
    let received = file_offset.get();
    if received != final_size {
        return Err(LibfwError::Protocol(format!(
            "download of `{}` ended at {received} bytes, expected {final_size}",
            file.path
        )));
    }

    Ok(DownloadOutcome {
        size: received,
    })
}

/// Build a resume-state object for JS persistence.
fn resume_state_obj(etag: &str, offset: u64) -> JsValue {
    let state = js_sys::Object::new();
    let _ = js_sys::Reflect::set(
        &state,
        &JsValue::from_str("etag"),
        &JsValue::from_str(etag),
    );
    let _ = js_sys::Reflect::set(
        &state,
        &JsValue::from_str("offset"),
        &JsValue::from_f64(offset as f64),
    );
    let _ = js_sys::Reflect::set(
        &state,
        &JsValue::from_str("size"),
        &JsValue::from_f64(offset as f64),
    );
    state.into()
}

/// Persist resume state (via the JS IndexedDB layer) and notify JS.
async fn finish_download(
    file: &FileEntry,
    callbacks: &Callbacks,
    etag: String,
    outcome: DownloadOutcome,
) -> Result<DownloadOutcome, LibfwError> {
    // Persist the ABSOLUTE end offset (`size`), not the per-request delta,
    // so a later resume re-requests the correct byte range.
    let offset = outcome.size;
    let size = outcome.size;
    let state = js_sys::Object::new();
    js_sys::Reflect::set(&state, &JsValue::from_str("etag"), &JsValue::from_str(&etag))
        .map_err(|e| LibfwError::Js(format!("state etag: {e:?}")))?;
    js_sys::Reflect::set(&state, &JsValue::from_str("offset"), &JsValue::from_f64(offset as f64))
        .map_err(|e| LibfwError::Js(format!("state offset: {e:?}")))?;
    js_sys::Reflect::set(&state, &JsValue::from_str("size"), &JsValue::from_f64(size as f64))
        .map_err(|e| LibfwError::Js(format!("state size: {e:?}")))?;
    callbacks.save_state("download", &file.path, &state).await?;
    callbacks.on_file_completed(&file.path).await?;
    Ok(outcome)
}

/// Download an entire folder (or the root when `path` is empty).
// The tuning plumbing (tune handle + negotiated level) makes this past the
// 7-arg lint; grouping it would churn every call site for no gain.
#[allow(clippy::too_many_arguments)]
pub async fn download_folder(
    base_url: &str,
    token: &str,
    path: &str,
    callbacks: &Callbacks,
    control: &TaskControl,
    config: &ClientConfig,
    tune: &TuneHandle,
    level: i32,
) -> Result<u64, LibfwError> {
    let files = collect_files(base_url, token, path, control, config).await?;
    let total = total_bytes(&files);
    control.set_total(total);
    callbacks.on_progress(0, total)?;

    // Dynamic pump: re-reads `tune.borrow().params().concurrency` on every
    // iteration so mid-transfer concurrency ramps take effect immediately.
    let mut pending = files.into_iter();
    let mut in_flight = FuturesUnordered::new();

    loop {
        let limit = tune.borrow().params().concurrency.max(1);
        while in_flight.len() < limit {
            let Some(file) = pending.next() else { break };
            let base_url = base_url.to_string();
            let token = token.to_string();
            let callbacks = callbacks.clone();
            let control = control.clone();
            let config = config.clone();
            let tune = tune.clone();
            in_flight.push(async move {
                let known_size = Some(file.size);
                download_file(
                    &base_url, &token, &file, known_size, None, &callbacks, &control, &config,
                    &tune, level,
                )
                .await
            });
        }
        let Some(result) = in_flight.next().await else {
            break;
        };
        match result {
            Ok(_) => {}
            Err(e) => {
                if tune.borrow().enabled() {
                    tune_tick(tune, control, control.done_bytes(), None, true);
                }
                return Err(e);
            }
        }
        callbacks.on_progress(control.done_bytes(), control.total_bytes())?;
    }
    Ok(control.done_bytes())
}

/// Download a single file at `path` (size/etag discovered from the server).
#[allow(clippy::too_many_arguments)]
pub async fn download_single(
    base_url: &str,
    token: &str,
    path: &str,
    callbacks: &Callbacks,
    control: &TaskControl,
    config: &ClientConfig,
    tune: &TuneHandle,
    level: i32,
) -> Result<u64, LibfwError> {
    let (etag, size) = fetch_meta(base_url, token, path, control, config).await?;
    if let Some(s) = size {
        control.set_total(s);
    }
    let file = FileEntry {
        path: path.to_string(),
        size: size.unwrap_or(0),
        mtime: 0,
    };
    let etag_ref = (!etag.is_empty()).then_some(etag.as_str());
    let outcome = download_file(
        base_url, token, &file, size, etag_ref, callbacks, control, config, tune, level,
    )
    .await?;
    Ok(outcome.size)
}

/// Read the ETag response header.
fn response_etag(resp: &Response) -> Option<String> {
    resp.headers().get("etag").ok().flatten()
}

/// Parse `Content-Range: bytes start-end/total` → `start`.
fn content_range_start(resp: &Response) -> Option<u64> {
    let value = resp.headers().get("content-range").ok().flatten()?;
    let after = value.split_whitespace().nth(1)?; // "start-end/total"
    let start = after.split('-').next()?;
    start.parse().ok()
}

/// Parse `Content-Range: bytes start-end/total` → `total` (the overall size).
fn content_range_total(resp: &Response) -> Option<u64> {
    let value = resp.headers().get("content-range").ok().flatten()?;
    let after = value.split_whitespace().nth(1)?; // "start-end/total"
    let total = after.split('/').nth(1)?;
    total.parse().ok()
}

/// Parse the `Content-Length` header.
fn content_length(resp: &Response) -> Option<u64> {
    resp.headers().get("content-length").ok().flatten()?.parse().ok()
}
