//! Embeddable `libfw` server: axum routing, bearer-token authorization,
//! HTTP range handling and streaming upload/download.
//!
//! # Example
//!
//! ```no_run
//! use std::sync::Arc;
//! use axum::Router;
//! use libfw_core::auth::{Action, PathValidator, TokenVerifier, Validator};
//! use libfw_core::claims::{Permission, TokenClaims};
//! use libfw_server::{router, ServerState};
//!
//! // 1. Token verifier: parse & verify bearer tokens into claims.
//! #[derive(Clone)]
//! struct MyVerifier;
//! impl TokenVerifier for MyVerifier {
//!     fn verify(&self, token: &str) -> Result<TokenClaims, libfw_core::auth::AuthError> {
//!         Ok(TokenClaims {
//!             sub: token.to_string(),
//!             exp: None,
//!             permissions: vec![Permission::Read, Permission::Write],
//!             allowed_paths: vec!["/".to_string()],
//!         })
//!     }
//! }
//!
//! # fn main() -> Result<(), Box<dyn std::error::Error>> {
//! let state = Arc::new(ServerState::builder()
//!     .storage(libfw_server::FsStorage::new("/srv/files"))
//!     .verifier(MyVerifier)
//!     .validator(PathValidator::new())
//!     .build());
//!
//! let app: Router = router(state);
//! // ... serve `app` with your preferred hyper/tokio setup
//! # Ok(())
//! # }
//! ```

mod auth;
mod handlers;
mod http;
mod storage;

pub use auth::{AuthRejection, BearerClaims};
pub use http::{
    content_range_none_value, content_range_value, etag_matches_if_none_match, if_range_matches,
    parse_range_header, ParsedRange, RangeParseError,
};
pub use storage::{FsStorage, FsSink};

use std::sync::Arc;

use axum::extract::Request;
use axum::http::StatusCode;
use axum::middleware::Next;
use axum::response::{IntoResponse, Response};
use axum::Router;
use libfw_core::auth::{AuthError, TokenVerifier, Validator};
use libfw_core::capabilities::{Capabilities, Limits, ZripLevels};
use libfw_core::claims::TokenClaims;
use libfw_core::compress::CompressionFormat;
use libfw_core::pathmap::{IdentityPathCodec, PathCodec, PathCodecError};
use libfw_core::storage::StorageBackend;
pub use libfw_core::pathmap::MountPathCodec;
#[cfg(feature = "path-encrypt")]
pub use libfw_core::pathmap::EncryptedPathCodec;
use libfw_core::{protocol_compatible, protocol_header_value, DEFAULT_MAX_UPLOAD_SIZE, HEADER_PROTOCOL};
pub use libfw_core::{
    HEADER_ACCEPT_COMPRESS, HEADER_COMPRESS, HEADER_COMPRESS_LEVEL, HEADER_FILE_META, HEADER_FINAL,
    HEADER_OFFSET, HEADER_SESSION, HEADER_SESSION_STATUS,
};

/// Error resolving a client-supplied (shadow) path to a real storage path.
///
/// Returned by [`ServerState::resolve_client_path`]; map it to HTTP as:
/// - [`Invalid`](PathResolveError::Invalid) / [`Codec`](PathResolveError::Codec)
///   → `400 Bad Request` (malformed or tampered shadow path),
/// - [`Auth`](PathResolveError::Auth) → `401` / `403` as usual.
#[derive(Debug, thiserror::Error)]
pub enum PathResolveError {
    /// The shadow path failed basic shape validation (absolute, `..`,
    /// NUL byte, empty segments).
    #[error("invalid path: {0}")]
    Invalid(&'static str),
    /// The codec could not decode the shadow (unknown version, bad
    /// base64, tampered ciphertext, unmapped namespace).
    #[error("cannot decode path: {0}")]
    Codec(#[from] PathCodecError),
    /// The decoded real path is not authorized for this token.
    #[error(transparent)]
    Auth(#[from] AuthError),
}

/// Immutable server configuration shared by all handlers.
pub struct ServerState {
    /// The storage backend serving file content.
    pub storage: Arc<dyn StorageBackend>,
    /// Turns bearer tokens into claims.
    pub verifier: Arc<dyn TokenVerifier>,
    /// Decides whether claims may access a path.
    pub validator: Arc<dyn Validator>,
    /// Real storage paths ↔ client-visible shadow paths.
    ///
    /// Defaults to [`IdentityPathCodec`] (no translation).
    pub path_codec: Arc<dyn PathCodec>,
    /// Compression applied to downloads when the client asks for it.
    pub compression: CompressionFormat,
    /// Upper bound for a single upload body.
    pub max_upload_size: u64,
    /// Advertised tuning-parameter ranges; `None` exports the libfw
    /// built-in defaults (and enforces nothing beyond existing hard caps).
    pub limits: Option<Limits>,
    /// Advertised zrip level range; `None` ignores the level header, so
    /// every zrip download uses
    /// [`ZRIP_DEFAULT_LEVEL`](libfw_core::ZRIP_DEFAULT_LEVEL).
    pub zrip_levels: Option<ZripLevels>,
    /// Sweep period of the stale session-temp cleaner (tus `Expiration`),
    /// see [`ServerState::spawn_stale_session_cleanup`].
    ///
    /// Defaults to 1 hour; `Duration::ZERO` disables the sweeper.
    pub cleanup_interval: std::time::Duration,
    /// Max age of an abandoned session upload temp before it is removed.
    ///
    /// Defaults to [`DEFAULT_SESSION_TTL`](libfw_core::DEFAULT_SESSION_TTL)
    /// (24 hours).
    pub session_ttl: std::time::Duration,
}

impl ServerState {
    /// Start building a server state.
    pub fn builder() -> ServerStateBuilder {
        ServerStateBuilder::default()
    }

    /// Check whether `claims` may perform `action` on `path`.
    pub fn authorize(
        &self,
        claims: &libfw_core::claims::TokenClaims,
        path: &str,
        action: libfw_core::auth::Action,
    ) -> Result<(), AuthError> {
        self.validator.validate(claims, path, action)
    }
}

impl ServerState {
    /// Resolve a client-supplied (shadow) path to the canonical real path.
    ///
    /// Pipeline: shape-validate the shadow → [`PathCodec::decode`] →
    /// shape-validate the decoded real path (defense in depth) →
    /// authorize `action` **against the real path**, so
    /// `allowed_paths` keeps its exact pre-translation semantics.
    ///
    /// **Hierarchical composition:** when the whole string is not a valid
    /// shadow (e.g. a directory shadow with literal child segments
    /// appended, `{dirShadow}/sub/file.txt`), the *longest* decodable
    /// segment prefix is decoded and the remaining segments are appended
    /// verbatim to the decoded real path before authorization. A directory
    /// shadow therefore covers its whole subtree — uploads into
    /// not-yet-listed children, downloads of freshly created files — with
    /// no per-path shadow minting. The fallback only ever succeeds on a
    /// prefix the codec itself accepts, so tampered or unknown shadows
    /// still surface the original codec error (→ `400`); authorization
    /// still runs on the combined **real** path, so `allowed_paths`
    /// prefix semantics are unchanged.
    ///
    /// The returned real path is safe to hand to the storage backend;
    /// it must never be echoed back to the client — responses go through
    /// [`ServerState::expose_path`].
    pub fn resolve_client_path(
        &self,
        claims: &TokenClaims,
        shadow: &str,
        action: libfw_core::auth::Action,
    ) -> Result<String, PathResolveError> {
        let shadow = validate_rel_path(shadow).map_err(PathResolveError::Invalid)?;
        // The canonical root (``) is not a shadow: it maps to itself
        // (the root handler `GET /dir` passes it directly). Everything
        // else must round-trip through the codec.
        let real = if shadow.is_empty() {
            shadow
        } else {
            match self.path_codec.decode(&shadow) {
                Ok(real) => real,
                // Whole-string decode failed → try hierarchical
                // composition (`{dirShadow}/{literal…}`); keep the
                // original error when no prefix decodes.
                Err(err) => match decode_compound(&*self.path_codec, &shadow) {
                    Some(real) => real,
                    None => return Err(PathResolveError::Codec(err)),
                },
            }
        };
        let real = validate_rel_path(&real).map_err(PathResolveError::Invalid)?;
        self.authorize(claims, &real, action)?;
        Ok(real)
    }

    /// Translate a real storage path for client consumption (shadow).
    pub fn expose_path(&self, real: &str) -> String {
        self.path_codec.encode(real)
    }
}

/// Decode the **longest** decodable segment prefix of `shadow` and append
/// the trailing literal segments to the decoded real path.
///
/// This is what gives shadow paths hierarchical composition: a shadow for
/// `docs` used as `{shadow}/a.txt` resolves to `docs/a.txt`, so a single
/// directory shadow covers its whole subtree. The search is
/// longest-prefix-first (`a/b/c` tries `a/b`, then `a`), so a path mixing
/// several shadow-like prefixes still picks the most specific one, and a
/// full shadow — which the caller already tried as a whole — is never
/// re-touched here. Returns `None` when no prefix decodes (tampered or
/// unknown shadows; the caller keeps the original error).
///
/// The prefix must end on a segment boundary: composition splits at `/`
/// only, so a decoded root can never swallow part of a literal segment.
fn decode_compound(codec: &dyn PathCodec, shadow: &str) -> Option<String> {
    let mut end = shadow.len();
    while let Some(slash) = shadow[..end].rfind('/') {
        end = slash;
        let prefix = &shadow[..slash];
        if let Ok(real) = codec.decode(prefix) {
            let rest = &shadow[slash + 1..];
            return Some(if real.is_empty() {
                rest.to_string()
            } else {
                format!("{real}/{rest}")
            });
        }
    }
    None
}

/// Builder for [`ServerState`].
pub struct ServerStateBuilder {
    storage: Option<Arc<dyn StorageBackend>>,
    verifier: Option<Arc<dyn TokenVerifier>>,
    validator: Option<Arc<dyn Validator>>,
    path_codec: Option<Arc<dyn PathCodec>>,
    compression: CompressionFormat,
    max_upload_size: u64,
    limits: Option<Limits>,
    zrip_levels: Option<ZripLevels>,
    cleanup_interval: std::time::Duration,
    session_ttl: std::time::Duration,
}

impl Default for ServerStateBuilder {
    fn default() -> Self {
        ServerStateBuilder {
            storage: None,
            verifier: None,
            validator: None,
            path_codec: None,
            compression: CompressionFormat::Zrip,
            max_upload_size: DEFAULT_MAX_UPLOAD_SIZE,
            limits: None,
            zrip_levels: None,
            cleanup_interval: std::time::Duration::from_secs(3600),
            session_ttl: libfw_core::DEFAULT_SESSION_TTL,
        }
    }
}

impl ServerStateBuilder {
    /// Required: the storage backend.
    pub fn storage(mut self, storage: impl StorageBackend) -> Self {
        self.storage = Some(Arc::new(storage));
        self
    }

    /// Required: the token verifier.
    pub fn verifier(mut self, verifier: impl TokenVerifier) -> Self {
        self.verifier = Some(Arc::new(verifier));
        self
    }

    /// Required: the path/permission validator.
    pub fn validator(mut self, validator: impl Validator) -> Self {
        self.validator = Some(Arc::new(validator));
        self
    }

    /// Path translator between real storage paths and client-visible
    /// shadow paths (default: identity — no translation).
    ///
    /// Handlers resolve inbound shadow paths through
    /// [`ServerState::resolve_client_path`] (which also authorizes the
    /// real path) and encode outbound paths via
    /// [`ServerState::expose_path`]. See [`MountPathCodec`] for readable
    /// aliases and `EncryptedPathCodec` for opaque encrypted paths
    /// (`libfw-core/path-encrypt` feature).
    pub fn path_codec(mut self, codec: impl PathCodec) -> Self {
        self.path_codec = Some(Arc::new(codec));
        self
    }

    /// Compression for downloads (default: `Zrip`).
    pub fn compression(mut self, format: CompressionFormat) -> Self {
        self.compression = format;
        self
    }

    /// Maximum upload size in bytes (default: 100 GiB).
    pub fn max_upload_size(mut self, size: u64) -> Self {
        self.max_upload_size = size;
        self
    }

    /// Tuning-parameter ranges advertised at `GET /capabilities`.
    ///
    /// `None` (default) exports the libfw built-in defaults. The server
    /// never hard-enforces these beyond existing caps (frame size, upload
    /// body limit); they are an advisory contract for adaptive clients.
    pub fn limits(mut self, limits: Limits) -> Self {
        self.limits = Some(limits);
        self
    }

    /// Zrip level range for downloads: validates/clamps the
    /// `x-libfw-compress-level` request header and echoes the actual level.
    ///
    /// Out-of-range bounds are clamped to `ZRIP_MIN_LEVEL..=ZRIP_MAX_LEVEL`.
    /// `None` (default) ignores the header, so every zrip download uses
    /// [`ZRIP_DEFAULT_LEVEL`](libfw_core::ZRIP_DEFAULT_LEVEL).
    pub fn zrip_levels(mut self, mut levels: ZripLevels) -> Self {
        levels.min = levels
            .min
            .clamp(libfw_core::ZRIP_MIN_LEVEL, libfw_core::ZRIP_MAX_LEVEL);
        levels.max = levels
            .max
            .clamp(libfw_core::ZRIP_MIN_LEVEL, libfw_core::ZRIP_MAX_LEVEL);
        if levels.min > levels.max {
            levels.min = libfw_core::ZRIP_MIN_LEVEL;
            levels.max = libfw_core::ZRIP_MAX_LEVEL;
        }
        levels.default = levels.default.clamp(levels.min, levels.max);
        self.zrip_levels = Some(levels);
        self
    }

    /// Sweep period of the stale session-temp cleaner (default: 1 hour;
    /// `Duration::ZERO` disables the sweeper).
    pub fn cleanup_interval(mut self, interval: std::time::Duration) -> Self {
        self.cleanup_interval = interval;
        self
    }

    /// Max age of an abandoned session upload temp before removal
    /// (default: 24 hours, [`DEFAULT_SESSION_TTL`](libfw_core::DEFAULT_SESSION_TTL)).
    pub fn session_ttl(mut self, ttl: std::time::Duration) -> Self {
        self.session_ttl = ttl;
        self
    }

    /// Build the state, panicking if required fields are missing.
    pub fn build(self) -> ServerState {
        ServerState {
            storage: self.storage.expect("storage is required"),
            verifier: self.verifier.expect("verifier is required"),
            validator: self.validator.expect("validator is required"),
            path_codec: self.path_codec.unwrap_or_else(|| Arc::new(IdentityPathCodec)),
            compression: self.compression,
            max_upload_size: self.max_upload_size,
            limits: self.limits,
            zrip_levels: self.zrip_levels,
            cleanup_interval: self.cleanup_interval,
            session_ttl: self.session_ttl,
        }
    }
}

impl ServerState {
    /// The capability advertisement served at `GET /capabilities`.
    ///
    /// Filters the compression formats by the configured download
    /// compression and overlays the optional builder overrides; unset
    /// dimensions fall back to the libfw built-in defaults.
    pub fn capabilities(&self) -> Capabilities {
        let mut caps = Capabilities::default();
        if let Some(limits) = &self.limits {
            caps.limits = limits.clone();
        }
        // The advertised upload cap must never exceed what this server
        // actually enforces: a client schedules/chunks uploads by it, so
        // overstating it turns every large transfer into a 413 loop. The
        // enforced limit (which includes `ServerStateBuilder::max_upload_size`)
        // therefore always wins when it is the smaller of the two.
        caps.limits.max_upload_size = caps.limits.max_upload_size.min(self.max_upload_size);
        if let Some(levels) = &self.zrip_levels {
            caps.compression.zrip_levels = *levels;
        }
        caps.compression.formats = match self.compression {
            CompressionFormat::Zrip => {
                vec![CompressionFormat::None, CompressionFormat::Zrip]
            }
            CompressionFormat::None => vec![CompressionFormat::None],
        };
        caps
    }

    /// Spawn the stale session-temp cleaner as a background task.
    ///
    /// Every [`cleanup_interval`](ServerState::cleanup_interval) it sweeps
    /// the storage for abandoned session-upload temps and removes the ones
    /// whose last write is older than [`session_ttl`](ServerState::session_ttl)
    /// (tus `Expiration`; a client that vanished mid-upload never leaves its
    /// `.libfw-sess-*` temp / `.blocks` sidecar behind forever).
    ///
    /// A zero `cleanup_interval` disables the sweeper: the returned handle
    /// completes immediately. Backends that keep no long-lived session temps
    /// (the [`StorageBackend`] trait default) simply report `0` removals.
    pub fn spawn_stale_session_cleanup(
        self: &Arc<Self>,
    ) -> tokio::task::JoinHandle<()> {
        let interval = self.cleanup_interval;
        if interval.is_zero() {
            return tokio::spawn(async {});
        }
        let storage = self.storage.clone();
        let ttl = self.session_ttl;
        let mut tick = tokio::time::interval(interval);
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        tokio::spawn(async move {
            loop {
                tick.tick().await;
                match storage.cleanup_stale_sessions(ttl).await {
                    Ok(n) if n > 0 => {
                        tracing::info!("cleaned {n} stale upload session temp(s)")
                    }
                    _ => {}
                }
            }
        })
    }
}

/// Reject requests that explicitly advertise an incompatible protocol
/// version with `426 Upgrade Required`.
///
/// Requests *without* the handshake header are allowed, so raw HTTP clients
/// (curl, hand-written scripts) work without one; the WASM/SDK client always
/// sends the header so it is guaranteed to be matched with this server.
async fn validate_protocol(req: Request, next: Next) -> Response {
    if let Some(value) = req
        .headers()
        .get(HEADER_PROTOCOL)
        .and_then(|v| v.to_str().ok())
    {
        if !protocol_compatible(value) {
            return (
                StatusCode::UPGRADE_REQUIRED,
                format!(
                    "unsupported protocol `{value}`; expected `{}`",
                    protocol_header_value()
                ),
            )
                .into_response();
        }
    }
    next.run(req).await
}

/// Build the axum router with the libfw routes mounted.
///
/// Routes:
/// - `GET  /file/{*path}` — download with Range / ETag / compression
/// - `HEAD /file/{*path}` — metadata only
/// - `POST /file/{*path}` — streaming upload (headers: `x-libfw-file-meta`,
///   optional `x-libfw-offset`, optional `x-libfw-compress`)
/// - `GET  /dir/{*path}`  — directory listing (JSON)
/// - `GET  /capabilities` — capability advertisement (JSON, **public**:
///   no auth — the payload is a non-sensitive contract for adaptive clients)
///
/// All routes first pass through the protocol-version middleware, which
/// enforces the `x-libfw-protocol` handshake shared with the WASM client.
pub fn router(state: Arc<ServerState>) -> Router {
    use axum::routing::{get, post};

    Router::new()
        .route("/file/{*path}", get(handlers::download).head(handlers::head_file))
        .route("/file/{*path}", post(handlers::upload))
        .route("/dir", get(handlers::list_dir_root))
        .route("/dir/{*path}", get(handlers::list_dir))
        .route("/capabilities", get(handlers::capabilities))
        .layer(axum::middleware::from_fn(validate_protocol))
        .with_state(state)
}

/// Normalize and validate a virtual path from the URL.
///
/// Rejects absolute paths, `..` segments, NUL bytes, control characters,
/// backslashes, Windows drive prefixes (e.g. `C:`), empty segments, and — on
/// Windows — alternate-data-stream colons and reserved device names
/// (`CON`, `NUL`, `COM1`, …), all of which would otherwise let an upload land
/// somewhere other than the file the client named.
pub fn validate_rel_path(path: &str) -> Result<String, &'static str> {
    if path.contains('\0') {
        return Err("path contains NUL byte");
    }
    if path.contains('\\') {
        return Err("path must not contain backslashes");
    }
    if path.chars().any(|c| c.is_control()) {
        return Err("path contains control characters");
    }
    if path.starts_with('/') {
        return Err("path must be relative");
    }
    let mut out = String::with_capacity(path.len());
    for segment in path.split('/') {
        match segment {
            "" | "." => {}
            ".." => return Err("path escapes the mount root"),
            seg => {
                let bytes = seg.as_bytes();
                if bytes.len() >= 2 && bytes[0].is_ascii_alphabetic() && bytes[1] == b':' {
                    return Err("path must not contain drive prefixes");
                }
                #[cfg(windows)]
                if seg.contains(':') {
                    // `name:stream` creates an alternate data stream on NTFS:
                    // invisible to normal tooling and a containment bypass.
                    return Err("path must not contain alternate data stream separators");
                }
                #[cfg(windows)]
                if is_windows_reserved_name(seg) {
                    return Err("path uses a reserved Windows device name");
                }
                if !out.is_empty() {
                    out.push('/');
                }
                out.push_str(seg);
            }
        }
    }
    Ok(out)
}

/// Whether `segment` is a Windows reserved device name (`CON`, `NUL`, `NUL.txt`,
/// `COM1`, …) or ends in a dot/space, which Windows silently strips — both let
/// two different virtual paths collapse onto one real file.
#[cfg(windows)]
fn is_windows_reserved_name(segment: &str) -> bool {
    if segment.ends_with('.') || segment.ends_with(' ') {
        return true;
    }
    let stem = segment.split('.').next().unwrap_or(segment);
    let upper = stem.to_ascii_uppercase();
    matches!(upper.as_str(), "CON" | "PRN" | "AUX" | "NUL")
        || ((upper.starts_with("COM") || upper.starts_with("LPT"))
            && upper.len() == 4
            && upper.as_bytes()[3].is_ascii_digit())
}

#[cfg(test)]
mod path_tests {
    use super::decode_compound;
    use libfw_core::pathmap::{PathCodec, PathCodecError};

    /// A codec that only ever accepts the literal string `"docs"` — a
    /// stand-in for a whole-string codec like `EncryptedPathCodec`, which
    /// cannot decode compound paths as a whole.
    struct DocsOnly;
    impl PathCodec for DocsOnly {
        fn encode(&self, real: &str) -> String {
            real.to_string()
        }
        fn decode(&self, shadow: &str) -> Result<String, PathCodecError> {
            if shadow == "docs" {
                Ok("real/docs".to_string())
            } else {
                Err(PathCodecError::Unmapped(shadow.to_string()))
            }
        }
    }

    /// A codec that never decodes anything.
    struct Never;
    impl PathCodec for Never {
        fn encode(&self, real: &str) -> String {
            real.to_string()
        }
        fn decode(&self, _shadow: &str) -> Result<String, PathCodecError> {
            Err(PathCodecError::InvalidShadow("nope".to_string()))
        }
    }

    #[test]
    fn compound_decodes_dir_shadow_plus_literal_suffix() {
        let real = decode_compound(&DocsOnly, "docs/sub/deep/file.txt").unwrap();
        assert_eq!(real, "real/docs/sub/deep/file.txt");
    }

    #[test]
    fn compound_prefers_longest_decodable_prefix() {
        // Shorter prefix "docs" also decodes, but the longer "docs/sub"
        // must win when the codec accepts it.
        struct TwoLevel;
        impl PathCodec for TwoLevel {
            fn encode(&self, real: &str) -> String {
                real.to_string()
            }
            fn decode(&self, shadow: &str) -> Result<String, PathCodecError> {
                match shadow {
                    "docs" => Ok("real/docs".to_string()),
                    "docs/sub" => Ok("real/docs/sub".to_string()),
                    _ => Err(PathCodecError::Unmapped(shadow.to_string())),
                }
            }
        }
        let real = decode_compound(&TwoLevel, "docs/sub/deep/file.txt").unwrap();
        assert_eq!(real, "real/docs/sub/deep/file.txt");
    }

    #[test]
    fn compound_is_none_when_no_prefix_decodes() {
        assert!(decode_compound(&Never, "abc").is_none());
        assert!(decode_compound(&Never, "a/b/c").is_none());
        // No '/' at all → nothing to split, even for a decodable prefix.
        assert!(decode_compound(&DocsOnly, "docs").is_none());
    }

    #[test]
    fn compound_decodes_identity_prefix_to_literal_rest() {
        // A codec mapping a prefix to the root (""): the literal suffix
        // becomes the whole result.
        struct RootCodec;
        impl PathCodec for RootCodec {
            fn encode(&self, real: &str) -> String {
                real.to_string()
            }
            fn decode(&self, shadow: &str) -> Result<String, PathCodecError> {
                if shadow == "mnt" {
                    Ok(String::new())
                } else {
                    Err(PathCodecError::Unmapped(shadow.to_string()))
                }
            }
        }
        let real = decode_compound(&RootCodec, "mnt/file.txt").unwrap();
        assert_eq!(real, "file.txt");
    }

    #[test]
    fn validate_rel_path_rejects_backslash_and_drive_prefix() {
        assert!(crate::validate_rel_path("docs/..\\secret.txt").is_err());
        assert!(crate::validate_rel_path("docs\\a.txt").is_err());
        assert!(crate::validate_rel_path("C:/secret.txt").is_err());
        assert!(crate::validate_rel_path("docs/D:/secret.txt").is_err());
        assert_eq!(crate::validate_rel_path("docs/a.txt").unwrap(), "docs/a.txt");
    }

    #[test]
    fn validate_rel_path_rejects_control_characters() {
        // A newline/CR in a filename can split or smuggle log lines and header
        // values; neither is ever a legitimate virtual path.
        assert!(crate::validate_rel_path("docs/a\nb.txt").is_err());
        assert!(crate::validate_rel_path("docs/a\rb.txt").is_err());
        assert!(crate::validate_rel_path("docs/a\u{7f}b.txt").is_err());
        assert!(crate::validate_rel_path("docs/正常.txt").is_ok());
    }

    #[cfg(windows)]
    #[test]
    fn validate_rel_path_rejects_windows_ads_and_device_names() {
        // `file.txt:$DATA` is an alternate data stream, not the named file.
        assert!(crate::validate_rel_path("docs/file.txt:$DATA").is_err());
        assert!(crate::validate_rel_path("docs/file.txt:stream").is_err());
        // Reserved device names and silently-stripped trailing characters
        // collapse two virtual paths onto one real file.
        assert!(crate::validate_rel_path("docs/CON").is_err());
        assert!(crate::validate_rel_path("docs/NUL.txt").is_err());
        assert!(crate::validate_rel_path("docs/COM1").is_err());
        assert!(crate::validate_rel_path("docs/a.").is_err());
        assert!(crate::validate_rel_path("docs/a ").is_err());
        assert!(crate::validate_rel_path("docs/a.txt").is_ok());
    }

    #[test]
    fn unsafe_path_syntax_is_shared_with_clients() {
        // The client reuses this to reject server-listed paths before writing
        // them to disk (zip-slip), so it must stay public and strict.
        use libfw_core::auth::has_unsafe_path_syntax;
        assert!(has_unsafe_path_syntax("../etc/passwd"));
        assert!(has_unsafe_path_syntax("docs/../x"));
        assert!(has_unsafe_path_syntax("docs\\x"));
        assert!(!has_unsafe_path_syntax("docs/a.txt"));
    }
}
