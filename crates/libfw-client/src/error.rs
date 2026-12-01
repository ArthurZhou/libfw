//! Unified error type surfaced by the WASM engine.
//!
//! Every network, storage and protocol failure is converted into a
//! [`LibfwError`] and finally into a JS `Error` (via
//! [`LibfwError::to_js`]) so the JS SDK can wrap it in `LibfwError`.

use wasm_bindgen::JsValue;

/// Errors produced by the WASM engine.
#[derive(Debug, thiserror::Error)]
pub enum LibfwError {
    /// The server answered with an unexpected status code.
    #[error("http {status} for `{url}`")]
    Http { status: u16, url: String },
    /// A network-level failure (fetch rejected, body stream broke, …).
    #[error("network error: {0}")]
    Network(String),
    /// The server's body could not be decompressed.
    #[error("decompression error: {0}")]
    Decompress(String),
    /// An upload chunk could not be compressed.
    #[error("compression error: {0}")]
    Compress(String),
    /// The transfer protocol contract was violated.
    #[error("protocol error: {0}")]
    Protocol(String),
    /// A JS callback returned a non-`Promise`/rejected value.
    #[error("js error: {0}")]
    Js(String),
    /// The task was cancelled by the user.
    #[error("transfer cancelled")]
    Cancelled,
    /// An upload file is missing or unreadable.
    #[error("storage error: {0}")]
    Storage(String),
}

impl LibfwError {
    /// Machine-readable error category matching `LibfwErrorCode` in the JS SDK.
    pub fn code(&self) -> &'static str {
        match self {
            LibfwError::Http { .. } => "http",
            LibfwError::Network(_) => "network",
            LibfwError::Decompress(_) => "decompress",
            LibfwError::Compress(_) => "compress",
            LibfwError::Protocol(_) => "protocol",
            LibfwError::Js(_) => "wasm",
            LibfwError::Cancelled => "cancelled",
            LibfwError::Storage(_) => "storage",
        }
    }

    /// HTTP status code when this is a [`LibfwError::Http`] error.
    pub fn status(&self) -> Option<u16> {
        match self {
            LibfwError::Http { status, .. } => Some(*status),
            _ => None,
        }
    }

    /// Whether this error is transient and safe to retry with backoff.
    ///
    /// Retries network failures and transient HTTP status codes
    /// (`408`, `429`, `500`, `502`, `503`, `504`). Fatal `4xx` errors
    /// (`400`, `401`, `403`, `404`, `413`, `416`, `426`), codec errors,
    /// storage errors, and user cancellation are never retried.
    pub fn is_retryable(&self) -> bool {
        match self {
            LibfwError::Network(_) => true,
            LibfwError::Http { status, .. } => {
                matches!(status, 408 | 429 | 500 | 502 | 503 | 504)
            }
            _ => false,
        }
    }

    /// Convert into a JS `Error`-compatible `JsValue` carrying `isLibfwError`,
    /// `code`, and (for HTTP errors) `status`.
    pub fn to_js(&self) -> JsValue {
        let msg = self.to_string();
        let err = js_sys::Error::new(&msg);
        // Tag it so the JS SDK can distinguish `LibfwError`s and preserve code/status.
        let _ = js_sys::Reflect::set(
            &err,
            &JsValue::from_str("isLibfwError"),
            &JsValue::TRUE,
        );
        let _ = js_sys::Reflect::set(
            &err,
            &JsValue::from_str("code"),
            &JsValue::from_str(self.code()),
        );
        if let Some(status) = self.status() {
            let _ = js_sys::Reflect::set(
                &err,
                &JsValue::from_str("status"),
                &JsValue::from_f64(status as f64),
            );
        }
        err.into()
    }
}

impl From<JsValue> for LibfwError {
    fn from(value: JsValue) -> Self {
        LibfwError::Js(
            value
                .as_string()
                .unwrap_or_else(|| format!("{value:?}")),
        )
    }
}

impl From<libfw_core::error::DecompressError> for LibfwError {
    fn from(e: libfw_core::error::DecompressError) -> Self {
        LibfwError::Decompress(e.to_string())
    }
}

impl From<libfw_core::error::CompressError> for LibfwError {
    fn from(e: libfw_core::error::CompressError) -> Self {
        LibfwError::Compress(e.to_string())
    }
}

/// Human-readable form of an arbitrary `JsValue` (for error messages).
pub fn js_value_string(v: &JsValue) -> String {
    v.as_string().unwrap_or_else(|| format!("{v:?}"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn error_messages_are_stable() {
        assert_eq!(
            LibfwError::Http {
                status: 404,
                url: "/f".into()
            }
            .to_string(),
            "http 404 for `/f`"
        );
        assert_eq!(LibfwError::Cancelled.to_string(), "transfer cancelled");
    }

    #[test]
    fn retry_classification_and_codes() {
        assert!(LibfwError::Network("reset".into()).is_retryable());
        for s in [408, 429, 500, 502, 503, 504] {
            let e = LibfwError::Http { status: s, url: "/x".into() };
            assert!(e.is_retryable(), "HTTP {s} should be retryable");
            assert_eq!(e.code(), "http");
            assert_eq!(e.status(), Some(s));
        }
        for s in [400, 401, 403, 404, 413, 416, 426] {
            let e = LibfwError::Http { status: s, url: "/x".into() };
            assert!(!e.is_retryable(), "HTTP {s} must not be retryable");
        }
        assert!(!LibfwError::Cancelled.is_retryable());
        assert!(!LibfwError::Decompress("bad".into()).is_retryable());
        assert_eq!(LibfwError::Cancelled.code(), "cancelled");
        assert_eq!(LibfwError::Cancelled.status(), None);
    }

    #[test]
    #[cfg(target_arch = "wasm32")]
    fn js_errors_carry_tag() {
        let js = LibfwError::Cancelled.to_js();
        let err = js_sys::Error::from(js);
        let tag = js_sys::Reflect::get(&err, &JsValue::from_str("isLibfwError"))
            .ok()
            .and_then(|v| v.as_bool())
            .unwrap_or(false);
        assert!(tag);
    }
}
