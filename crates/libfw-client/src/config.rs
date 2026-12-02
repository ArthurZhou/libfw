//! Client configuration, parsed from the JS-side options object.
//!
//! All knobs are optional; defaults follow the protocol constants from
//! `libfw-core` (2 MiB chunks, 4 concurrent connections, 3 retries).

use js_sys::Reflect;
use wasm_bindgen::prelude::*;

use libfw_core::{
    CHUNK_SIZE, DEFAULT_CONCURRENCY, DEFAULT_DOWNLOAD_WINDOW, DEFAULT_UPLOAD_WINDOW, MAX_RETRIES,
};

use crate::tune::CompressLevel;

/// Default delay before the first retry (milliseconds).
pub const DEFAULT_BASE_RETRY_MS: u32 = 500;
/// Upper bound for exponential backoff (milliseconds).
pub const DEFAULT_MAX_RETRY_MS: u32 = 30_000;
/// Default per-request timeout (milliseconds).
pub const DEFAULT_TIMEOUT_MS: u32 = 60_000;

/// Runtime configuration of the WASM engine.
#[derive(Debug, Clone)]
pub struct ClientConfig {
    /// Maximum number of files transferred concurrently (default 4).
    ///
    /// The global in-flight HTTP request budget is
    /// `concurrency × max(upload_window, download_window)` (see
    /// [`ClientConfig::request_budget`]), so each active file can fill its own
    /// per-file chunk/range window without starving peer files.
    pub concurrency: usize,
    /// In-flight chunk window for a single file's upload (default 8).
    ///
    /// Independent of `concurrency`: one file keeps up to `upload_window`
    /// chunks in flight, so a high-latency link stays saturated (throughput
    /// is bounded by bandwidth, not `chunk_size / RTT`).
    pub upload_window: usize,
    /// In-flight byte-range window for a single file's **download** (default
    /// 4).
    ///
    /// A large file is downloaded as `download_window` concurrent `Range`
    /// GETs so its throughput is bounded by bandwidth instead of one
    /// connection's `chunk_size / RTT` (tus-style parallel transfer). Set to
    /// `1` to fall back to the sequential single-connection path.
    pub download_window: usize,
    /// Request `zrip` compression from the server / compress uploads.
    pub compress: bool,
    /// Fixed chunk size used to slice files and byte-range downloads (default 2 MiB).
    ///
    /// The same value is used for both upload chunking and parallel download
    /// range splits, so a single config option represents the budget for both
    /// paths (larger = fewer, bigger transfers; bounded by the server's upload
    /// limit, memory, and the per-file window budget).
    pub chunk_size: u64,
    /// Maximum retries per chunk/file (default 3).
    pub max_retries: u32,
    /// Initial backoff delay in ms (default 500).
    pub base_retry_delay_ms: u32,
    /// Backoff ceiling in ms (default 30s).
    pub max_retry_delay_ms: u32,
    /// Per-request timeout in ms (default 60s).
    pub timeout_ms: u32,
    /// Adaptive tuning (TCP-style ramp over real transfers), off by default.
    ///
    /// Opting in is what makes the engine measure the link: without it the
    /// knobs below are used exactly as configured.
    ///
    /// In the browser a settled result is persisted in `localStorage` (per
    /// origin + direction) for up to `tune_ttl_ms`, so a page refresh does not
    /// re-ramp; the native client keeps it in memory only.
    pub auto_tune: bool,
    /// How long a cached tuning result stays usable (milliseconds, default
    /// 1 hour). `0` disables the cache entirely — every transfer re-ramps.
    pub tune_ttl_ms: u64,
    /// Client-side compression level policy, defaulting to
    /// [`CompressLevel::Balanced`].
    ///
    /// Absent config resolves to whatever the server advertises as its own
    /// default level, so a client that never sets the field negotiates the
    /// server's choice. `compress: false` still forces identity regardless of
    /// this field.
    pub compress_level: CompressLevel,
}

impl Default for ClientConfig {
    fn default() -> Self {
        ClientConfig {
            concurrency: DEFAULT_CONCURRENCY,
            upload_window: DEFAULT_UPLOAD_WINDOW,
            download_window: DEFAULT_DOWNLOAD_WINDOW,
            compress: true,
            chunk_size: CHUNK_SIZE,
            max_retries: MAX_RETRIES,
            base_retry_delay_ms: DEFAULT_BASE_RETRY_MS,
            max_retry_delay_ms: DEFAULT_MAX_RETRY_MS,
            timeout_ms: DEFAULT_TIMEOUT_MS,
            auto_tune: false,
            tune_ttl_ms: crate::tune::DEFAULT_TUNE_TTL_MS,
            compress_level: CompressLevel::Balanced,
        }
    }
}

impl ClientConfig {
    /// Concurrent HTTP requests the client may keep in flight:
    /// `concurrency` files × the widest per-file window.
    ///
    /// The pool is a *bound*, not the parallelism knob: sized to
    /// `concurrency` alone it would clamp every file to one request and make
    /// the per-file window ineffective (see `tune::request_budget`).
    pub fn request_budget(&self) -> usize {
        crate::tune::request_budget(
            self.concurrency,
            self.upload_window.max(self.download_window),
        )
    }
}

/// Read an optional `u64`/`number` field from a JS object, rejecting
/// non-finite or negative values.
fn opt_u64(obj: &JsValue, key: &str) -> Option<u64> {
    Reflect::get(obj, &JsValue::from_str(key))
        .ok()
        .and_then(|v| v.as_f64())
        .filter(|&f| f.is_finite() && f >= 0.0)
        .map(|f| f as u64)
}

/// Read an optional `usize` field from a JS object, rejecting non-finite or
/// negative values.
fn opt_usize(obj: &JsValue, key: &str) -> Option<usize> {
    Reflect::get(obj, &JsValue::from_str(key))
        .ok()
        .and_then(|v| v.as_f64())
        .filter(|&f| f.is_finite() && f >= 0.0)
        .map(|f| f as usize)
}

/// Read an optional `u32` field from a JS object, rejecting non-finite or
/// negative values.
fn opt_u32(obj: &JsValue, key: &str) -> Option<u32> {
    Reflect::get(obj, &JsValue::from_str(key))
        .ok()
        .and_then(|v| v.as_f64())
        .filter(|&f| f.is_finite() && f >= 0.0)
        .map(|f| f.min(u32::MAX as f64) as u32)
}

/// Read an optional boolean field from a JS object.
fn opt_bool(obj: &JsValue, key: &str) -> Option<bool> {
    Reflect::get(obj, &JsValue::from_str(key))
        .ok()
        .and_then(|v| v.as_bool())
}

/// Read an optional `compressLevel` field: a string name
/// (`auto|fast|balanced|max`) or a finite numeric level. Unknown strings
/// default to [`CompressLevel::Balanced`].
fn opt_compress_level(obj: &JsValue) -> Option<CompressLevel> {
    let v = Reflect::get(obj, &JsValue::from_str("compressLevel")).ok()?;
    if let Some(s) = v.as_string() {
        return Some(match s.to_ascii_lowercase().as_str() {
            "auto" => CompressLevel::Auto,
            "fast" => CompressLevel::Fast,
            "balanced" => CompressLevel::Balanced,
            "max" => CompressLevel::Max,
            _ => CompressLevel::Balanced,
        });
    }
    v.as_f64()
        .filter(|f| f.is_finite())
        .map(|f| CompressLevel::Fixed(f as i32))
}

impl ClientConfig {
    /// Parse configuration from a JS object literal, e.g.
    /// `{ concurrency: 4, compress: true, chunkSize: 2097152 }`.
    ///
    /// Safe to call with `null`/`undefined` (returns defaults) — this also
    /// keeps native (non-wasm) unit tests runnable.
    pub fn from_js(opts: &JsValue) -> ClientConfig {
        let mut cfg = ClientConfig::default();
        if !opts.is_object() {
            return cfg;
        }
        // With no `compressLevel` in the options, the `compress: bool` flag
        // picks the policy: `compress: true` maps to Balanced (the server's
        // advertised default level) and `compress: false` maps to identity
        // (the level is then unused anyway). An explicit `compressLevel`
        // wins.
        if let Some(level) = opt_compress_level(opts) {
            cfg.compress_level = level;
        } else if let Some(compress) = opt_bool(opts, "compress") {
            cfg.compress = compress;
            if compress {
                cfg.compress_level = CompressLevel::Balanced;
            }
        }
        if let Some(v) = opt_usize(opts, "concurrency") {
            if v > 0 {
                cfg.concurrency = v;
            }
        }
        if let Some(v) = opt_usize(opts, "uploadWindow") {
            if v > 0 {
                cfg.upload_window = v;
            }
        }
        if let Some(v) = opt_usize(opts, "downloadWindow") {
            if v > 0 {
                cfg.download_window = v;
            }
        }
        if let Some(v) = opt_bool(opts, "compress") {
            cfg.compress = v;
        }
        if let Some(v) = opt_u64(opts, "chunkSize") {
            if v > 0 {
                cfg.chunk_size = v;
            }
        }
        if let Some(v) = opt_u32(opts, "maxRetries") {
            cfg.max_retries = v;
        }
        if let Some(v) = opt_u32(opts, "baseRetryDelayMs") {
            cfg.base_retry_delay_ms = v;
        }
        if let Some(v) = opt_u32(opts, "maxRetryDelayMs") {
            cfg.max_retry_delay_ms = v;
        }
        if let Some(v) = opt_u32(opts, "timeoutMs") {
            // Clamp to what `setTimeout` accepts: a value above `i32::MAX`
            // casts negative in JS, which fires the timer *immediately* and
            // aborts every request with a spurious timeout.
            cfg.timeout_ms = v.min(i32::MAX as u32);
        }
        if let Some(v) = opt_bool(opts, "autoTune") {
            cfg.auto_tune = v;
        }
        if let Some(v) = opt_u64(opts, "tuneTtlMs") {
            cfg.tune_ttl_ms = v;
        }
        cfg
    }

    /// Exponential backoff delay for a failed attempt (0-based).
    ///
    /// `2^attempt * base`, clamped to `max`. Bounded so a hung peer cannot
    /// grow the delay without limit.
    pub fn backoff_ms(&self, attempt: u32) -> u32 {
        backoff_ms(attempt, self.base_retry_delay_ms, self.max_retry_delay_ms)
    }

    /// Equal-jittered exponential backoff for a 0-based retry attempt, in
    /// `[backoff / 2, backoff]`, preventing synchronized retry storms.
    pub fn jittered_backoff_ms(&self, attempt: u32) -> u32 {
        let cap = self.backoff_ms(attempt);
        if cap <= 1 {
            return cap;
        }
        let half = cap / 2;
        let span = cap - half;
        half + (jitter_unit() * span as f64) as u32
    }

    /// Compute the delay before retry `attempt` (0-based), honoring a server
    /// `Retry-After` hint when present (clamped to `max(max_retry_delay_ms, 60s)`).
    pub fn retry_delay_ms(&self, attempt: u32, retry_after_ms: Option<u32>) -> u32 {
        if let Some(ra) = retry_after_ms {
            return ra.min(self.max_retry_delay_ms.max(60_000));
        }
        self.jittered_backoff_ms(attempt)
    }
}

/// Pure exponential backoff: `min(max, base << attempt)` with saturation.
pub fn backoff_ms(attempt: u32, base: u32, max: u32) -> u32 {
    if attempt == 0 {
        return base.min(max);
    }
    let shift = attempt.min(31);
    let doubled = (base as u64) << shift;
    doubled.min(max as u64) as u32
}

/// Uniform pseudo-random float in `[0.0, 1.0)` for retry jitter.
fn jitter_unit() -> f64 {
    #[cfg(target_arch = "wasm32")]
    {
        js_sys::Math::random().clamp(0.0, 0.999_999_999)
    }
    #[cfg(not(target_arch = "wasm32"))]
    {
        use std::collections::hash_map::RandomState;
        use std::hash::{BuildHasher, Hasher};
        use std::sync::atomic::{AtomicU64, Ordering};
        static SEQ: AtomicU64 = AtomicU64::new(0);
        let n = SEQ.fetch_add(1, Ordering::Relaxed);
        let mut h = RandomState::new().build_hasher();
        h.write_u64(n);
        let bits = h.finish() >> 11; // 53 bits of mantissa
        (bits as f64) / ((1u64 << 53) as f64)
    }
}

/// Parse an HTTP `Retry-After` header value (delta-seconds or IMF-fixdate)
/// into milliseconds relative to `now_epoch_ms`.
pub(crate) fn parse_retry_after_ms_at(header: &str, now_epoch_ms: f64) -> Option<u32> {
    let trimmed = header.trim();
    if trimmed.is_empty() {
        return None;
    }
    if let Ok(secs) = trimmed.parse::<u64>() {
        return Some(secs.saturating_mul(1000).min(u32::MAX as u64) as u32);
    }
    let target_secs = parse_http_date_secs(trimmed)?;
    let now_secs = (now_epoch_ms / 1000.0).floor() as i64;
    let delta_secs = (target_secs - now_secs).max(0) as u64;
    Some(delta_secs.saturating_mul(1000).min(u32::MAX as u64) as u32)
}

/// Parse an HTTP `Retry-After` header value using the current wall clock.
pub(crate) fn parse_retry_after_ms(header: &str) -> Option<u32> {
    parse_retry_after_ms_at(header, crate::tune::wall_clock_ms())
}

/// Parse an RFC 9110 IMF-fixdate (e.g. `Wed, 21 Oct 2015 07:28:00 GMT`) into
/// Unix epoch seconds.
fn parse_http_date_secs(s: &str) -> Option<i64> {
    // Strip optional weekday prefix ("Wed, ").
    let rest = match s.split_once(',') {
        Some((_, after)) => after.trim(),
        None => s.trim(),
    };
    let parts: Vec<&str> = rest.split_whitespace().collect();
    if parts.len() < 5 || !parts[4].eq_ignore_ascii_case("GMT") {
        return None;
    }
    let day: i64 = parts[0].parse().ok()?;
    let month: i64 = match parts[1].to_ascii_lowercase().as_str() {
        "jan" => 1,
        "feb" => 2,
        "mar" => 3,
        "apr" => 4,
        "may" => 5,
        "jun" => 6,
        "jul" => 7,
        "aug" => 8,
        "sep" => 9,
        "oct" => 10,
        "nov" => 11,
        "dec" => 12,
        _ => return None,
    };
    let year: i64 = parts[2].parse().ok()?;
    let hms: Vec<&str> = parts[3].split(':').collect();
    if hms.len() != 3 {
        return None;
    }
    let hour: i64 = hms[0].parse().ok()?;
    let min: i64 = hms[1].parse().ok()?;
    let sec: i64 = hms[2].parse().ok()?;
    if !(1..=31).contains(&day)
        || !(0..=23).contains(&hour)
        || !(0..=59).contains(&min)
        || !(0..=60).contains(&sec)
    {
        return None;
    }
    // Howard Hinnant's civil-from-date days since 1970-01-01.
    let y = if month <= 2 { year - 1 } else { year };
    let era = y.div_euclid(400);
    let yoe = y.rem_euclid(400);
    let m = month;
    let doy = (153 * (m + if m > 2 { -3 } else { 9 }) + 2) / 5 + day - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    let days = era * 146_097 + doe - 719_468;
    Some(days * 86_400 + hour * 3_600 + min * 60 + sec)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn defaults_are_sane() {
        let cfg = ClientConfig::default();
        assert_eq!(cfg.concurrency, 4);
        assert_eq!(cfg.upload_window, DEFAULT_UPLOAD_WINDOW);
        assert_eq!(cfg.download_window, DEFAULT_DOWNLOAD_WINDOW);
        assert_eq!(cfg.chunk_size, CHUNK_SIZE);
        assert_eq!(cfg.max_retries, MAX_RETRIES);
        assert!(cfg.compress);
    }

    #[test]
    fn backoff_grows_exponentially_then_clamps() {
        let cfg = ClientConfig {
            base_retry_delay_ms: 100,
            max_retry_delay_ms: 1000,
            ..ClientConfig::default()
        };
        assert_eq!(cfg.backoff_ms(0), 100);
        assert_eq!(cfg.backoff_ms(1), 200);
        assert_eq!(cfg.backoff_ms(2), 400);
        assert_eq!(cfg.backoff_ms(3), 800);
        assert_eq!(cfg.backoff_ms(4), 1000); // clamped
        assert_eq!(cfg.backoff_ms(99), 1000);
    }

    #[test]
    fn pure_backoff_saturates() {
        assert_eq!(backoff_ms(0, 500, 30_000), 500);
        assert_eq!(backoff_ms(6, 500, 30_000), 30_000);
    }

    #[test]
    fn parses_retry_after_seconds_and_http_date() {
        assert_eq!(parse_retry_after_ms_at("5", 0.0), Some(5_000));
        assert_eq!(parse_retry_after_ms_at(" 0 ", 0.0), Some(0));
        // 2015-10-21T07:28:00Z = 1445412480s
        let now_ms = 1_445_412_470_000.0; // 10s before target
        assert_eq!(
            parse_retry_after_ms_at("Wed, 21 Oct 2015 07:28:00 GMT", now_ms),
            Some(10_000)
        );
        assert_eq!(parse_retry_after_ms_at("invalid", now_ms), None);
    }

    #[test]
    #[cfg(target_arch = "wasm32")]
    fn parses_js_options() {
        let obj = js_sys::Object::new();
        js_sys::Reflect::set(&obj, &JsValue::from_str("concurrency"), &JsValue::from_f64(8.0))
            .unwrap();
        js_sys::Reflect::set(
            &obj,
            &JsValue::from_str("uploadWindow"),
            &JsValue::from_f64(16.0),
        )
        .unwrap();
        js_sys::Reflect::set(
            &obj,
            &JsValue::from_str("downloadWindow"),
            &JsValue::from_f64(6.0),
        )
        .unwrap();
        js_sys::Reflect::set(&obj, &JsValue::from_str("compress"), &JsValue::FALSE).unwrap();
        js_sys::Reflect::set(
            &obj,
            &JsValue::from_str("chunkSize"),
            &JsValue::from_f64(1024.0),
        )
        .unwrap();
        let cfg = ClientConfig::from_js(&obj);
        assert_eq!(cfg.concurrency, 8);
        assert_eq!(cfg.upload_window, 16);
        assert_eq!(cfg.download_window, 6);
        assert!(!cfg.compress);
        assert_eq!(cfg.chunk_size, 1024);
    }

    #[test]
    #[cfg(target_arch = "wasm32")]
    fn ignores_non_object_options() {
        let cfg = ClientConfig::from_js(&JsValue::NULL);
        assert_eq!(cfg.concurrency, DEFAULT_CONCURRENCY);
        let cfg = ClientConfig::from_js(&JsValue::UNDEFINED);
        assert_eq!(cfg.chunk_size, CHUNK_SIZE);
    }

    #[test]
    #[cfg(target_arch = "wasm32")]
    fn parses_compress_level_policy() {
        let with = |key: &str, value: &JsValue| {
            let obj = js_sys::Object::new();
            js_sys::Reflect::set(&obj, &JsValue::from_str(key), value).unwrap();
            ClientConfig::from_js(&obj)
        };
        // Named policies map to the matching enum arm.
        assert_eq!(
            with("compressLevel", &JsValue::from_str("max")).compress_level,
            CompressLevel::Max
        );
        assert_eq!(
            with("compressLevel", &JsValue::from_str("FAST")).compress_level,
            CompressLevel::Fast
        );
        assert_eq!(
            with("compressLevel", &JsValue::from_str("auto")).compress_level,
            CompressLevel::Auto
        );
        // A number is an explicit level.
        assert_eq!(
            with("compressLevel", &JsValue::from_f64(3.0)).compress_level,
            CompressLevel::Fixed(3)
        );
        // `null` (the SDK's default when the option is unset) falls back to
        // the `compress` flag → Balanced.
        assert_eq!(
            with("compressLevel", &JsValue::NULL).compress_level,
            CompressLevel::Balanced
        );
    }
}
