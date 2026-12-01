//! WASM-specific glue layer for the browser client.
//!
//! This module intentionally keeps the JS/browser bindings separate from the
//! reusable client logic in the rest of the crate. The business logic lives in
//! the library modules (`config`, `download`, `upload`, `plan`, `state`, `tune`)
//! while this file only handles `wasm-bindgen` exposure and browser callbacks.

use js_sys::Reflect;
use wasm_bindgen::prelude::*;

use crate::config::ClientConfig;
use crate::error::LibfwError;
use crate::js::Callbacks;
use crate::state::{TaskControl, TaskState};
use crate::tune::{TuningEngine, TuneHandle, TuneParams, TransferKind, now_ms};

/// Install the browser console panic hook when the WASM module is loaded.
#[wasm_bindgen(start)]
pub fn start() {
    console_error_panic_hook::set_once();
}

/// A [`TuneStore`](crate::tune::TuneStore) backed by `window.localStorage`.
///
/// Every failure (no window, storage disabled by policy, quota exceeded,
/// private-mode restrictions) is swallowed on purpose: a stale or missing
/// cache entry only costs one extra ramp, and a storage exception must never
/// break a transfer.
struct LocalStore;

impl LocalStore {
    fn storage() -> Option<web_sys::Storage> {
        web_sys::window()?.local_storage().ok().flatten()
    }
}

impl crate::tune::TuneStore for LocalStore {
    fn get(&self, key: &str) -> Option<String> {
        Self::storage().and_then(|s| s.get_item(key).ok().flatten())
    }

    fn set(&self, key: &str, value: &str) {
        if let Some(s) = Self::storage() {
            let _ = s.set_item(key, value);
        }
    }

    fn remove(&self, key: &str) {
        if let Some(s) = Self::storage() {
            let _ = s.remove_item(key);
        }
    }
}

/// WASM engine facade. Construct via `new LibfwClient(options)`.
#[wasm_bindgen]
pub struct LibfwClient {
    config: ClientConfig,
    callbacks: Callbacks,
    control: TaskControl,
    tune: TuneHandle,
}

#[wasm_bindgen]
impl LibfwClient {
    /// Create an engine. `options` may include:
    /// `{ concurrency, uploadWindow, downloadWindow, compress,
    /// compressLevel, chunkSize, maxRetries, baseRetryDelayMs,
    /// maxRetryDelayMs, timeoutMs, autoTune, tuneTtlMs }`.
    #[wasm_bindgen(constructor)]
    pub fn new(opts: JsValue) -> LibfwClient {
        let config = ClientConfig::from_js(&opts);
        let tune: TuneHandle = std::rc::Rc::new(std::cell::RefCell::new(TuningEngine::new(
            config.auto_tune,
            config.compress_level,
        )));
        // In the browser a settled result outlives the page: it is kept in
        // `localStorage` per origin + direction, and expires after
        // `tuneTtlMs` so a link measured long ago is re-ramped.
        tune.borrow_mut()
            .set_cache(std::rc::Rc::new(LocalStore), config.tune_ttl_ms);
        LibfwClient {
            config: config.clone(),
            callbacks: Callbacks::new(),
            // The global in-flight HTTP pool is sized by `concurrency`, so it
            // bounds total network parallelism (not just concurrent files).
            control: TaskControl::with_max_parallel(config.request_budget()),
            tune,
        }
    }

    /// Install the JS callbacks object (required before any transfer).
    pub fn set_callbacks(&self, callbacks: JsValue) {
        self.callbacks.set(callbacks);
    }

    /// Install an `onTuning(phase, params, stats)` callback, invoked on
    /// every tuning state change (phase transitions and window evaluations).
    pub fn set_tune_callback(&self, cb: JsValue) {
        let f = cb.dyn_ref::<js_sys::Function>().cloned();
        self.tune.borrow_mut().set_on_tuning(f);
    }

    /// Snapshot the tuning engine: `{ phase, params, stats, capsHash }`.
    pub fn tune_state(&self) -> JsValue {
        self.tune.borrow().state_js()
    }

    /// Download every file under the virtual `dirPath` (empty = root).
    pub fn download_folder(&self, base_url: &str, token: &str, dir_path: &str) -> js_sys::Promise {
        let base_url = base_url.to_string();
        let token = token.to_string();
        let dir_path = dir_path.to_string();
        let config = self.config.clone();
        let callbacks = self.callbacks.clone();
        let control = self.control.clone();
        let tune = self.tune.clone();

        wasm_bindgen_futures::future_to_promise(async move {
            control.reset();
            control.begin(TaskState::Downloading);
            let level = match prepare_transfer(
                &base_url, &config, &tune, &control, TransferKind::Download,
            )
            .await
            {
                Ok(l) => l,
                Err(e) => {
                    control.fail();
                    return Err(e.to_js());
                }
            };
            match crate::download::download_folder(
                &base_url,
                &token,
                &dir_path,
                &callbacks,
                &control,
                &config,
                &tune,
                level,
            )
            .await
            {
                Ok(total) => {
                    tune.borrow_mut().transfer_end(true);
                    control.complete();
                    Ok(JsValue::from_f64(total as f64))
                }
                Err(e) => {
                    tune.borrow_mut().transfer_end(false);
                    control.fail();
                    Err(e.to_js())
                }
            }
        })
    }

    /// Download a single file at `file_path` into the chosen local directory.
    pub fn download_file(&self, base_url: &str, token: &str, file_path: &str) -> js_sys::Promise {
        let base_url = base_url.to_string();
        let token = token.to_string();
        let file_path = file_path.to_string();
        let config = self.config.clone();
        let callbacks = self.callbacks.clone();
        let control = self.control.clone();
        let tune = self.tune.clone();

        wasm_bindgen_futures::future_to_promise(async move {
            control.reset();
            control.begin(TaskState::Downloading);
            let level = match prepare_transfer(
                &base_url, &config, &tune, &control, TransferKind::Download,
            )
            .await
            {
                Ok(l) => l,
                Err(e) => {
                    control.fail();
                    return Err(e.to_js());
                }
            };
            match crate::download::download_single(
                &base_url,
                &token,
                &file_path,
                &callbacks,
                &control,
                &config,
                &tune,
                level,
            )
            .await
            {
                Ok(total) => {
                    tune.borrow_mut().transfer_end(true);
                    control.complete();
                    Ok(JsValue::from_f64(total as f64))
                }
                Err(e) => {
                    tune.borrow_mut().transfer_end(false);
                    control.fail();
                    Err(e.to_js())
                }
            }
        })
    }

    /// Upload the files reported by the JS `getFileList` callback.
    pub fn upload(&self, base_url: &str, token: &str) -> js_sys::Promise {
        let base_url = base_url.to_string();
        let token = token.to_string();
        let config = self.config.clone();
        let callbacks = self.callbacks.clone();
        let control = self.control.clone();
        let tune = self.tune.clone();

        wasm_bindgen_futures::future_to_promise(async move {
            control.reset();
            control.begin(TaskState::Uploading);
            let _level = match prepare_transfer(
                &base_url, &config, &tune, &control, TransferKind::Upload,
            )
            .await
            {
                Ok(l) => l,
                Err(e) => {
                    control.fail();
                    return Err(e.to_js());
                }
            };
            match crate::upload::upload(&base_url, &token, &callbacks, &control, &config, &tune).await {
                Ok(total) => {
                    tune.borrow_mut().transfer_end(true);
                    control.complete();
                    Ok(JsValue::from_f64(total as f64))
                }
                Err(e) => {
                    tune.borrow_mut().transfer_end(false);
                    control.fail();
                    Err(e.to_js())
                }
            }
        })
    }

    /// Pause the active transfer (state → `paused`).
    pub fn pause(&self) {
        self.control.pause();
    }

    /// Resume a paused transfer and reset the active tuning window clock so
    /// pause duration does not distort throughput measurements.
    pub fn resume(&self) {
        self.control.resume();
        self.tune.borrow_mut().on_resume(now_ms(), self.control.done_bytes());
    }

    /// Cancel the active transfer (state → `failed`).
    pub fn cancel(&self) {
        self.control.cancel();
    }

    /// Current state: `idle | downloading | uploading | paused | completed |
    /// failed`.
    pub fn state(&self) -> String {
        self.control.state().as_str().to_string()
    }

    /// Progress in `[0, 1]`.
    pub fn progress(&self) -> f64 {
        self.control.progress()
    }

    /// Bytes transferred so far.
    pub fn done_bytes(&self) -> f64 {
        self.control.done_bytes() as f64
    }

    /// Total bytes to transfer.
    pub fn total_bytes(&self) -> f64 {
        self.control.total_bytes() as f64
    }

    /// Whether callbacks have been installed.
    pub fn has_callbacks(&self) -> bool {
        self.callbacks.is_set()
    }
}

/// Read an optional string field from a JS object (helper for the SDK).
#[wasm_bindgen]
pub fn js_option_string(obj: &JsValue, key: &str) -> Option<String> {
    Reflect::get(obj, &JsValue::from_str(key))
        .ok()
        .and_then(|v| v.as_string())
}

/// Shared transfer preamble.
async fn prepare_transfer(
    base_url: &str,
    config: &ClientConfig,
    tune: &TuneHandle,
    control: &TaskControl,
    direction: TransferKind,
) -> Result<i32, LibfwError> {
    let caps = if config.auto_tune {
        match crate::http::fetch_capabilities(base_url, config, control).await {
            Ok(c) => c,
            Err(LibfwError::Http { status: 404, .. }) => {
                tune.borrow_mut().set_enabled(false);
                libfw_core::Capabilities::default()
            }
            Err(e) => return Err(e),
        }
    } else {
        libfw_core::Capabilities::default()
    };

    let level = crate::tune::resolve_level(config.compress_level, &caps);
    let static_params = TuneParams::from_config(
        config.concurrency,
        config.upload_window,
        config.download_window,
        config.chunk_size,
        level,
        &caps,
    );
    let params = {
        let mut t = tune.borrow_mut();
        t.set_direction(direction);
        // Scope the persisted settle to this server: different origins have
        // different links, so they must not share a tuning result.
        t.set_origin(base_url);
        t.begin_transfer_at(&caps, now_ms(), crate::tune::wall_clock_ms(), &static_params)
    };
    control.set_max_parallel(params.request_budget());
    Ok(params.compress_level)
}

#[cfg(test)]
mod tests {
    #[test]
    #[cfg(target_arch = "wasm32")]
    fn engine_default_state_is_idle() {
        let engine = super::LibfwClient::new(wasm_bindgen::JsValue::NULL);
        assert_eq!(engine.state(), "idle");
        assert!(!engine.has_callbacks());
    }

    #[test]
    #[cfg(target_arch = "wasm32")]
    fn engine_options_parse() {
        let opts = js_sys::Object::new();
        js_sys::Reflect::set(&opts, &wasm_bindgen::JsValue::from_str("concurrency"), &wasm_bindgen::JsValue::from_f64(2.0))
            .unwrap();
        js_sys::Reflect::set(&opts, &wasm_bindgen::JsValue::from_str("compress"), &wasm_bindgen::JsValue::FALSE).unwrap();
        let engine = super::LibfwClient::new(opts.into());
        assert_eq!(engine.config.concurrency, 2);
        assert!(!engine.config.compress);
    }

    #[test]
    #[cfg(target_arch = "wasm32")]
    fn state_transitions_via_public_api() {
        use crate::state::TaskState;
        let engine = super::LibfwClient::new(wasm_bindgen::JsValue::NULL);
        engine.control.begin(TaskState::Downloading);
        engine.pause();
        assert_eq!(engine.state(), "paused");
        engine.resume();
        assert_eq!(engine.state(), "downloading");
        engine.cancel();
        assert_eq!(engine.state(), "failed");
    }
}
