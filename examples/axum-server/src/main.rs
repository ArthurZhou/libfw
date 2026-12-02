//! libfw integration example — axum file server with a built-in web UI.
//!
//! Serves the full libfw HTTP API (via `libfw_server::router`) plus an
//! embedded, dependency-free file-manager frontend at `/` — upload/download
//! files & folders, browse and navigate the storage tree, live progress with
//! pause/resume/cancel — all driven by the libfw browser SDK.
//!
//! Run: `cargo run -p axum-server -- <storage-dir> [port]`
//! Then open http://127.0.0.1:8080/ (token: `dev-token`).
//!
//! The frontend imports the SDK from `/sdk/index.js`, which the server
//! serves straight from the repository's `sdk/` directory, so the WASM
//! engine must be built first (once):
//!
//! ```bash
//! wasm-pack build crates/libfw-client --target web --out-dir ../../sdk/pkg --release
//! ```
//!
//! Without `sdk/pkg` the page still renders and explains what to run; the
//! REST API itself works regardless.
//!
//! API routes (all require `Authorization: Bearer <token>`, and validate the
//! `x-libfw-protocol` handshake shared with the WASM client):
//!   GET  /file/{*path}   download with Range/ETag/compression
//!   HEAD /file/{*path}   metadata only
//!   POST /file/{*path}   streaming upload
//!   GET  /dir/{*path}    directory listing (JSON)
//!   GET  /capabilities   capability advertisement (public)
//!
//! Extra routes:
//!   GET  /           embedded web UI (no auth)
//!   GET  /health     JSON service info (no auth)
//!   GET  /sdk/*      the browser SDK + pkg (no auth, dev convenience)

use std::path::PathBuf;
use std::sync::Arc;

use axum::http::header::{
    ACCEPT_RANGES, AUTHORIZATION, CACHE_CONTROL, CONTENT_LENGTH, CONTENT_RANGE, CONTENT_TYPE, ETAG,
    IF_NONE_MATCH, IF_RANGE, RANGE, VARY,
};
use axum::http::{HeaderName, HeaderValue, Method};
use axum::response::Html;
use axum::routing::get;
use axum::Json;
use libfw_core::auth::{AuthError, PathValidator, TokenVerifier};
use libfw_core::claims::{Permission, TokenClaims};
use libfw_server::{
    router, EncryptedPathCodec, FsStorage, ServerState, HEADER_ACCEPT_COMPRESS, HEADER_COMPRESS,
    HEADER_COMPRESS_LEVEL, HEADER_FILE_META, HEADER_FINAL, HEADER_OFFSET, HEADER_SESSION,
    HEADER_SESSION_STATUS,
};
use tower_http::cors::{Any, CorsLayer};
use tower_http::set_header::SetResponseHeaderLayer;
use tower_http::services::ServeDir;

/// A permissive token verifier for local development / demos.
///
/// In production, replace this with a JWT verifier or an external
/// validation service. libfw itself never issues tokens.
#[derive(Clone, Debug)]
struct DevTokenVerifier;

impl TokenVerifier for DevTokenVerifier {
    fn verify(&self, token: &str) -> Result<TokenClaims, AuthError> {
        if token == "dev-token" {
            Ok(TokenClaims {
                sub: "dev-user".into(),
                exp: None,
                permissions: vec![Permission::Read, Permission::Write],
                allowed_paths: vec!["/".to_string()],
            })
        } else {
            Err(AuthError::Invalid("unknown token".into()))
        }
    }
}

/// The embedded web UI (see `index.html`).
async fn index() -> Html<&'static str> {
    Html(include_str!("../index.html"))
}

/// Parse a duration from plain seconds (`300`) or a suffixed form
/// (`30s`, `15m`, `2h`, `1d`). Returns `None` on garbage input.
fn parse_duration(s: &str) -> Option<std::time::Duration> {
    let s = s.trim();
    let (digits, mult) = match s.chars().last()? {
        's' => (&s[..s.len() - 1], 1u64),
        'm' => (&s[..s.len() - 1], 60),
        'h' => (&s[..s.len() - 1], 3600),
        'd' => (&s[..s.len() - 1], 86_400),
        '0'..='9' => (s, 1),
        _ => return None,
    };
    digits
        .parse::<u64>()
        .ok()
        .map(|n| std::time::Duration::from_secs(n.saturating_mul(mult)))
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "axum_server=info,tower_http=info".into()),
        )
        .init();

    // Parse: <root> [port]  (both optional).
    let args: Vec<String> = std::env::args().collect();
    let mut root = PathBuf::from("./data");
    let mut port: u16 = 8080;
    for arg in args.iter().skip(1) {
        if let Ok(p) = arg.parse::<u16>() {
            port = p;
        } else {
            root = PathBuf::from(arg);
        }
    }

    std::fs::create_dir_all(&root)?;
    let root = root.canonicalize().unwrap_or(root);

    // tus-style expiry tuning (env-overridable).
    //   LIBFW_CLEANUP_INTERVAL — how often the sweeper runs (default 3600s)
    //   LIBFW_SESSION_TTL     — max age of an abandoned `.libfw-sess-*` temp
    //                           before it is removed (default 24h)
    // Both accept plain seconds ("300") or a suffix ("5m", "2h", "1d").
    let cleanup_interval = std::env::var("LIBFW_CLEANUP_INTERVAL")
        .ok()
        .and_then(|v| parse_duration(&v))
        .unwrap_or(std::time::Duration::from_secs(3600));
    let session_ttl = std::env::var("LIBFW_SESSION_TTL")
        .ok()
        .and_then(|v| parse_duration(&v))
        .unwrap_or(libfw_core::DEFAULT_SESSION_TTL);

    let state = Arc::new({
        let mut storage = FsStorage::new(&root);
        //   LIBFW_TEMP_DIR — keep in-flight upload temps out of the served
        //                    tree (e.g. when the root is rsynced or scanned).
        if let Some(dir) = std::env::var_os("LIBFW_TEMP_DIR") {
            let dir = PathBuf::from(dir);
            std::fs::create_dir_all(&dir)?;
            let dir = dir.canonicalize().unwrap_or(dir);
            tracing::info!("upload temps: {} (outside the served tree)", dir.display());
            storage = storage.with_temp_dir(dir);
        }
        let mut builder = ServerState::builder()
            .storage(storage)
            .verifier(DevTokenVerifier)
            .validator(PathValidator::new())
            .cleanup_interval(cleanup_interval)
            .session_ttl(session_ttl);
        if let Ok(key_hex) = std::env::var("LIBFW_PATH_KEY") {
            let codec = EncryptedPathCodec::from_hex(&key_hex)
                .map_err(|err| format!("invalid LIBFW_PATH_KEY: {err}"))?;
            builder = builder.path_codec(codec);
            tracing::info!("shadow paths: encrypted (LIBFW_PATH_KEY set)");
        }
        builder.build()
    });

    // tus-style expiry: sweep abandoned session-upload temps so a
    // client that vanished mid-upload never leaves its `.libfw-sess-*` temp
    // (or `.blocks` sidecar) behind forever. Interval and max age were set
    // on the instance above (env-overridable).
    tracing::info!(
        "session-temp cleanup: interval={cleanup_interval:?} ttl={session_ttl:?}"
    );
    state.spawn_stale_session_cleanup();

    // `GET /health` — service info (no auth required; omits server paths).
    let health_route = || async {
        Json(serde_json::json!({
            "service": "libfw-axum-server",
            "status": "ok",
            "version": env!("CARGO_PKG_VERSION"),
            "protocol": libfw_core::protocol_header_value(),
        }))
    };

    // Explicit CORS header lists: Fetch spec does not match `Authorization`
    // against `Access-Control-Allow-Headers: *`, so allowed and exposed
    // headers must be enumerated explicitly for cross-origin browser clients.
    let cors = CorsLayer::new()
        .allow_origin(Any)
        .allow_methods([Method::GET, Method::HEAD, Method::POST, Method::OPTIONS])
        .allow_headers([
            AUTHORIZATION,
            CONTENT_TYPE,
            RANGE,
            IF_RANGE,
            IF_NONE_MATCH,
            HeaderName::from_static(libfw_core::HEADER_PROTOCOL),
            HeaderName::from_static(HEADER_COMPRESS),
            HeaderName::from_static(HEADER_ACCEPT_COMPRESS),
            HeaderName::from_static(HEADER_COMPRESS_LEVEL),
            HeaderName::from_static(HEADER_FILE_META),
            HeaderName::from_static(HEADER_OFFSET),
            HeaderName::from_static(HEADER_FINAL),
            HeaderName::from_static(HEADER_SESSION),
            HeaderName::from_static(HEADER_SESSION_STATUS),
        ])
        .expose_headers([
            ETAG,
            CONTENT_RANGE,
            CONTENT_LENGTH,
            ACCEPT_RANGES,
            VARY,
            HeaderName::from_static(HEADER_COMPRESS),
            HeaderName::from_static(HEADER_COMPRESS_LEVEL),
        ]);

    let app = router(state)
        .route("/", get(index))
        .route("/health", get(health_route))
        .nest_service(
            "/sdk",
            ServeDir::new(concat!(env!("CARGO_MANIFEST_DIR"), "/../../sdk")),
        )
        .layer(cors)
        .layer(SetResponseHeaderLayer::if_not_present(
            CACHE_CONTROL,
            HeaderValue::from_static("no-store, max-age=0"),
        ))
        .layer(tower_http::trace::TraceLayer::new_for_http());

    let addr = std::net::SocketAddr::from(([127, 0, 0, 1], port));
    tracing::info!("libfw axum server listening on {addr}");
    tracing::info!("  storage root : {}", root.display());
    tracing::info!("  dev token    : `dev-token`");
    tracing::info!("  protocol     : {}", libfw_core::protocol_header_value());
    tracing::info!("  web UI       : http://{addr}/");
    tracing::info!("  health       : http://{addr}/health");
    tracing::info!("  transport    : HTTP (SDK/engine; parallel Range + chunked uploads)");
    tracing::info!("  download     : GET/HEAD http://{addr}/file/{{*path}}");
    tracing::info!("  upload       : POST http://{addr}/file/{{*path}}");
    tracing::info!("  listing      : GET http://{addr}/dir/{{*path}}");
    if !std::path::Path::new(concat!(env!("CARGO_MANIFEST_DIR"), "/../../sdk/pkg/libfw_client.js")).exists() {
        tracing::warn!("sdk/pkg missing — build the WASM engine with:");
        tracing::warn!("  wasm-pack build crates/libfw-client --target web --out-dir ../../sdk/pkg --release");
    }

    let listener = tokio::net::TcpListener::bind(addr).await?;
    // Graceful shutdown: stop accepting, let in-flight transfers finish (a
    // half-uploaded multi-GB file would otherwise be cut mid-body), then exit.
    axum::serve(listener, app)
        .with_graceful_shutdown(shutdown_signal())
        .await?;
    Ok(())
}

/// Resolve when the process receives Ctrl-C or SIGTERM (container stop).
async fn shutdown_signal() {
    let ctrl_c = async {
        let _ = tokio::signal::ctrl_c().await;
    };
    #[cfg(unix)]
    let terminate = async {
        match tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()) {
            Ok(mut sig) => {
                sig.recv().await;
            }
            Err(_) => std::future::pending::<()>().await,
        }
    };
    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();

    tokio::select! {
        _ = ctrl_c => {}
        _ = terminate => {}
    }
    tracing::info!("shutdown signal received; draining in-flight transfers");
}
#[cfg(test)]
mod tests {
    use super::parse_duration;
    use std::time::Duration;

    #[test]
    fn parses_plain_seconds() {
        assert_eq!(parse_duration("300"), Some(Duration::from_secs(300)));
        assert_eq!(parse_duration("0"), Some(Duration::from_secs(0)));
    }

    #[test]
    fn parses_suffixed_durations() {
        assert_eq!(parse_duration("30s"), Some(Duration::from_secs(30)));
        assert_eq!(parse_duration("15m"), Some(Duration::from_secs(900)));
        assert_eq!(parse_duration("2h"), Some(Duration::from_secs(7200)));
        assert_eq!(parse_duration("1d"), Some(Duration::from_secs(86_400)));
        assert_eq!(parse_duration(" 5m "), Some(Duration::from_secs(300)));
    }

    #[test]
    fn rejects_garbage() {
        assert_eq!(parse_duration(""), None);
        assert_eq!(parse_duration("abc"), None);
        assert_eq!(parse_duration("5x"), None);
        assert_eq!(parse_duration("-1"), None);
        assert_eq!(parse_duration("1.5h"), None);
    }
}
