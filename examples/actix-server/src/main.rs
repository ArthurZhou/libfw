//! libfw integration example — actix-web file server (minimal).
//!
//! Shows how to call libfw's framework-agnostic contracts from actix-web:
//! `ServerState` (storage + auth + path codec), `FsStorage`, the
//! `TokenVerifier` / `Validator` traits and the HTTP transfer routes. No
//! frontend, no extra routes — just the API surface, so it stays a focused
//! "how to integrate" reference. The axum example (`examples/axum-server`) is
//! the full-featured server with an embedded web UI.
//!
//! Run: `cargo run -p libfw-actix-server -- <storage-dir> [port]`
//! The dev verifier accepts the literal token "dev-token".
//!
//! Routes:
//!   GET  /file/{path}   download with Range/ETag/compression
//!   HEAD /file/{path}   metadata only
//!   POST /file/{path}   streaming upload (sequential or session-chunked)
//!   GET  /dir           root listing (JSON)
//!   GET  /dir/{path}    directory listing (JSON)
//!   GET  /capabilities  capability advertisement (JSON, public)

use std::io::Read;
use std::sync::Arc;

use actix_web::http::StatusCode;
use actix_web::http::header::{self, HeaderMap};
use actix_web::web::{self, Bytes};
use actix_web::{App, HttpRequest, HttpResponse, HttpServer};
use futures::stream::{BoxStream, StreamExt};
use libfw_core::auth::{Action, AuthError, PathValidator, TokenVerifier};
use libfw_core::claims::{Permission, TokenClaims};
use libfw_core::compress::{
    CompressionFormat, Decompressor, MAX_PENDING_FRAME, ZRIP_DEFAULT_LEVEL, compressor_with_level,
    decompressor,
};
use libfw_core::metadata::{FileMeta, decode_file_meta_header};
use libfw_core::storage::WriteMode;
use libfw_core::{
    HEADER_PROTOCOL, RangeSpec, STREAM_BUF_SIZE, StorageError, protocol_compatible,
    protocol_header_value,
};
use libfw_server::{
    FsStorage, HEADER_ACCEPT_COMPRESS, HEADER_COMPRESS, HEADER_FILE_META, HEADER_FINAL,
    HEADER_OFFSET, HEADER_SESSION, HEADER_SESSION_STATUS, ParsedRange, PathResolveError,
    ServerState, content_range_none_value, content_range_value, etag_matches_if_none_match,
    if_range_matches, parse_range_header, validate_rel_path,
};
use tokio::sync::mpsc;
use tokio_stream::wrappers::ReceiverStream;

const MAX_SESSION_ID_LEN: usize = 128;
const WRITE_COALESCE_BYTES: usize = 1024 * 1024;
/// Per-chunk body idle deadline (see the upload loops).
const BODY_IDLE_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(120);
const DOWNLOAD_VARY: &str = "Accept-Encoding, x-libfw-accept-compress";

/// A permissive token verifier for local development / demos.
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

// ---------------------------------------------------------------------------
// Protocol, Auth & Path resolution
// ---------------------------------------------------------------------------

fn check_protocol(req: &HttpRequest) -> Result<(), HttpResponse> {
    if let Some(value) = req
        .headers()
        .get(HEADER_PROTOCOL)
        .and_then(|v| v.to_str().ok())
    {
        if !protocol_compatible(value) {
            return Err(HttpResponse::build(StatusCode::UPGRADE_REQUIRED).body(format!(
                "unsupported protocol `{value}`; expected `{}`",
                protocol_header_value()
            )));
        }
    }
    Ok(())
}

fn unauthorized(msg: impl Into<String>) -> HttpResponse {
    HttpResponse::Unauthorized()
        .insert_header((header::WWW_AUTHENTICATE, "Bearer"))
        .json(serde_json::json!({"error": msg.into()}))
}

/// Extract and verify the bearer token (case-insensitive `Bearer` scheme,
/// non-empty token).
fn extract_claims(req: &HttpRequest, state: &ServerState) -> Result<TokenClaims, HttpResponse> {
    let header_value = req
        .headers()
        .get(header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        .ok_or_else(|| unauthorized("missing bearer token"))?;
    let mut parts = header_value
        .trim()
        .splitn(2, |c: char| c.is_ascii_whitespace());
    let scheme = parts.next().unwrap_or("");
    let token = parts.next().unwrap_or("").trim();
    if !scheme.eq_ignore_ascii_case("bearer") || token.is_empty() {
        return Err(unauthorized("malformed authorization header"));
    }
    state
        .verifier
        .verify(token)
        .map_err(|e| unauthorized(e.to_string()))
}

/// Validate, decode via `ServerState::path_codec`, and authorize `shadow`.
fn resolve_and_authorize(
    req: &HttpRequest,
    state: &ServerState,
    shadow: &str,
    action: Action,
) -> Result<(TokenClaims, String), HttpResponse> {
    check_protocol(req)?;
    let claims = extract_claims(req, state)?;
    let _ = validate_rel_path(shadow)
        .map_err(|msg| HttpResponse::BadRequest().json(serde_json::json!({"error": msg})))?;
    let real = state
        .resolve_client_path(&claims, shadow, action)
        .map_err(|err| match err {
            PathResolveError::Invalid(msg) => {
                HttpResponse::BadRequest().json(serde_json::json!({"error": msg}))
            }
            PathResolveError::Codec(e) => {
                HttpResponse::BadRequest().json(serde_json::json!({"error": e.to_string()}))
            }
            PathResolveError::Auth(AuthError::Forbidden { action, .. }) => {
                HttpResponse::Forbidden().json(serde_json::json!({
                    "error": format!("permission denied: {action} on `{shadow}`")
                }))
            }
            PathResolveError::Auth(other) => unauthorized(other.to_string()),
        })?;
    Ok((claims, real))
}

// ---------------------------------------------------------------------------
// Download
// ---------------------------------------------------------------------------

/// Whether a comma-separated encoding header explicitly lists `zrip` with `q > 0`.
fn header_accepts_zrip(value: &str) -> bool {
    value.split(',').any(|e| {
        let mut parts = e.trim().split(';');
        if !parts.next().unwrap_or("").trim().eq_ignore_ascii_case("zrip") {
            return false;
        }
        !parts.any(|p| {
            let p = p.trim();
            p.len() > 2
                && p[..2].eq_ignore_ascii_case("q=")
                && p[2..].trim().parse::<f64>().map(|q| q <= 0.0).unwrap_or(false)
        })
    })
}

fn negotiate_download_format(state: &ServerState, headers: &HeaderMap) -> CompressionFormat {
    if state.compression != CompressionFormat::Zrip {
        return CompressionFormat::None;
    }
    let wants_zrip = if let Some(v) = headers
        .get(HEADER_ACCEPT_COMPRESS)
        .and_then(|v| v.to_str().ok())
    {
        header_accepts_zrip(v)
    } else {
        headers
            .get(header::ACCEPT_ENCODING)
            .and_then(|v| v.to_str().ok())
            .map(header_accepts_zrip)
            .unwrap_or(false)
    };
    if wants_zrip {
        CompressionFormat::Zrip
    } else {
        CompressionFormat::None
    }
}

/// Turn a blocking reader into an async byte stream, running both file reads
/// and optional zstd compression inside `spawn_blocking`.
fn body_stream(
    reader: Box<dyn Read + Send>,
    format: CompressionFormat,
) -> Result<BoxStream<'static, Result<Bytes, std::io::Error>>, HttpResponse> {
    let compressor = match format {
        CompressionFormat::None => None,
        CompressionFormat::Zrip => Some(
            compressor_with_level(CompressionFormat::Zrip, ZRIP_DEFAULT_LEVEL)
                .map_err(|_| HttpResponse::InternalServerError().finish())?,
        ),
    };
    let (tx, rx) = mpsc::channel::<Result<Bytes, std::io::Error>>(4);
    tokio::task::spawn_blocking(move || {
        let mut reader = reader;
        let mut compressor = compressor;
        loop {
            let mut buf = vec![0u8; STREAM_BUF_SIZE];
            match reader.read(&mut buf) {
                Ok(0) => {
                    if let Some(comp) = compressor.as_mut() {
                        let mut tail = Vec::new();
                        match comp.finish(&mut tail) {
                            Ok(()) => {
                                if !tail.is_empty() {
                                    let _ = tx.blocking_send(Ok(Bytes::from(tail)));
                                }
                            }
                            Err(e) => {
                                let _ = tx.blocking_send(Err(std::io::Error::new(
                                    std::io::ErrorKind::InvalidData,
                                    e,
                                )));
                            }
                        }
                    }
                    break;
                }
                Ok(n) => {
                    buf.truncate(n);
                    let chunk = if let Some(comp) = compressor.as_mut() {
                        let mut out = Vec::new();
                        match comp.compress(&buf, &mut out) {
                            Ok(()) => {
                                if out.is_empty() {
                                    continue;
                                }
                                Bytes::from(out)
                            }
                            Err(e) => {
                                let _ = tx.blocking_send(Err(std::io::Error::new(
                                    std::io::ErrorKind::InvalidData,
                                    e,
                                )));
                                break;
                            }
                        }
                    } else {
                        Bytes::from(buf)
                    };
                    if tx.blocking_send(Ok(chunk)).is_err() {
                        break;
                    }
                }
                Err(e) => {
                    let _ = tx.blocking_send(Err(e));
                    break;
                }
            }
        }
    });
    Ok(ReceiverStream::new(rx).boxed())
}

/// `GET /file/{path}` and `HEAD /file/{path}`.
async fn file_download(
    req: HttpRequest,
    state: web::Data<Arc<ServerState>>,
    path: web::Path<String>,
) -> HttpResponse {
    let (_claims, path) = match resolve_and_authorize(&req, &state, path.as_str(), Action::Read) {
        Ok(v) => v,
        Err(resp) => return resp,
    };

    let meta = match state.storage.file_meta(&path).await {
        Ok(Some(m)) => m,
        Ok(None) => return HttpResponse::NotFound().body("file not found"),
        Err(StorageError::Unsupported(msg)) => return HttpResponse::BadRequest().body(msg),
        Err(_) => return HttpResponse::InternalServerError().finish(),
    };

    // If-None-Match → 304 (RFC 9110 §15.4.5: include ETag and Vary).
    if let Some(v) = req
        .headers()
        .get(header::IF_NONE_MATCH)
        .and_then(|v| v.to_str().ok())
    {
        if etag_matches_if_none_match(v, &meta.etag) {
            return HttpResponse::NotModified()
                .insert_header((header::ETAG, meta.etag))
                .insert_header((header::VARY, DOWNLOAD_VARY))
                .finish();
        }
    }

    // Range negotiation.
    let mut range = None;
    if let Some(raw) = req
        .headers()
        .get(header::RANGE)
        .and_then(|v| v.to_str().ok())
    {
        match parse_range_header(raw) {
            Ok(r) => range = r,
            Err(_) => return HttpResponse::BadRequest().body("malformed range header"),
        }
    }
    if let Some(if_range) = req
        .headers()
        .get(header::IF_RANGE)
        .and_then(|v| v.to_str().ok())
    {
        if !if_range_matches(if_range, &meta.etag) {
            range = None;
        }
    }

    let is_partial = range.is_some();
    let spec = match range {
        Some(ParsedRange::Bytes(r)) => match r.clamp(meta.size) {
            Some(s) => s,
            None => {
                let mut resp = HttpResponse::RangeNotSatisfiable().finish();
                resp.headers_mut().insert(
                    header::CONTENT_RANGE,
                    content_range_none_value(meta.size).parse().expect("header"),
                );
                return resp;
            }
        },
        Some(ParsedRange::Suffix(n)) => {
            if n == 0 || meta.size == 0 {
                let mut resp = HttpResponse::RangeNotSatisfiable().finish();
                resp.headers_mut().insert(
                    header::CONTENT_RANGE,
                    content_range_none_value(meta.size).parse().expect("header"),
                );
                return resp;
            }
            RangeSpec {
                start: meta.size.saturating_sub(n),
                end: meta.size,
            }
        }
        None => RangeSpec::full(meta.size),
    };

    let format = negotiate_download_format(&state, req.headers());

    let mut builder = if is_partial {
        HttpResponse::PartialContent()
    } else {
        HttpResponse::Ok()
    };
    builder
        .insert_header((header::ACCEPT_RANGES, "bytes"))
        .insert_header((header::CONTENT_TYPE, "application/octet-stream"))
        .insert_header((header::ETAG, meta.etag.clone()))
        .insert_header((header::VARY, DOWNLOAD_VARY))
        .insert_header((HEADER_COMPRESS, format.as_str()));
    if format == CompressionFormat::Zrip {
        builder.insert_header((header::CACHE_CONTROL, "no-transform"));
    }
    if is_partial {
        builder.insert_header((header::CONTENT_RANGE, content_range_value(&spec, meta.size)));
    }
    if format == CompressionFormat::None {
        builder.insert_header((header::CONTENT_LENGTH, spec.len().to_string()));
    }

    if req.method() == actix_web::http::Method::HEAD {
        return builder.finish();
    }

    let reader = match state.storage.read_stream(&path, spec).await {
        Ok(r) => r,
        Err(_) => return HttpResponse::InternalServerError().finish(),
    };
    match body_stream(reader, format) {
        Ok(stream) => builder.streaming(stream),
        Err(resp) => resp,
    }
}

// ---------------------------------------------------------------------------
// Upload
// ---------------------------------------------------------------------------

async fn decompress_step(
    decomp_slot: &mut Option<Box<dyn Decompressor>>,
    slice: Option<Bytes>,
) -> Result<(Vec<u8>, bool), HttpResponse> {
    let Some(mut decomp) = decomp_slot.take() else {
        return Err(HttpResponse::InternalServerError().finish());
    };
    let (returned_decomp, decoded, has_more) = tokio::task::spawn_blocking(move || {
        if let Some(s) = slice {
            if let Err(e) = decomp.push(&s) {
                return (decomp, Err(e), false);
            }
        }
        let mut out = Vec::new();
        let mut more = false;
        loop {
            match decomp.next_frame(&mut out) {
                Ok(true) => {
                    if out.len() >= WRITE_COALESCE_BYTES {
                        more = true;
                        break;
                    }
                }
                Ok(false) => break,
                Err(e) => return (decomp, Err(e), false),
            }
        }
        (decomp, Ok(out), more)
    })
    .await
    .map_err(|_| HttpResponse::InternalServerError().finish())?;
    *decomp_slot = Some(returned_decomp);
    let out = decoded.map_err(|e| {
        HttpResponse::BadRequest().body(format!("compressed stream invalid: {e}"))
    })?;
    Ok((out, has_more))
}

async fn finish_decompressor(
    decomp_slot: &mut Option<Box<dyn Decompressor>>,
) -> Result<(), HttpResponse> {
    let Some(mut decomp) = decomp_slot.take() else {
        return Ok(());
    };
    let res = tokio::task::spawn_blocking(move || decomp.finish_frames())
        .await
        .map_err(|_| HttpResponse::InternalServerError().finish())?;
    res.map_err(|e| HttpResponse::BadRequest().body(format!("compressed stream truncated: {e}")))
}

/// `POST /file/{path}` — streaming upload with offset resume + compression.
async fn file_upload(
    req: HttpRequest,
    state: web::Data<Arc<ServerState>>,
    path: web::Path<String>,
    body: web::Payload,
) -> HttpResponse {
    let (claims, path) = match resolve_and_authorize(&req, &state, path.as_str(), Action::Write) {
        Ok(v) => v,
        Err(resp) => return resp,
    };

    let headers: &HeaderMap = req.headers();
    let meta_header = match headers.get(HEADER_FILE_META).and_then(|v| v.to_str().ok()) {
        Some(h) => h,
        None => {
            return HttpResponse::BadRequest().body(format!("missing `{HEADER_FILE_META}` header"))
        }
    };
    let meta: FileMeta = match decode_file_meta_header(meta_header) {
        Ok(m) => m,
        Err(_) => return HttpResponse::BadRequest().body("invalid file meta"),
    };
    if meta.size > state.max_upload_size {
        return HttpResponse::PayloadTooLarge().body("upload too large");
    }

    let format = headers
        .get(HEADER_COMPRESS)
        .and_then(|v| v.to_str().ok())
        .and_then(CompressionFormat::parse_header)
        .unwrap_or(CompressionFormat::None);

    let final_chunk = headers
        .get(HEADER_FINAL)
        .and_then(|v| v.to_str().ok())
        .map(|v| v.trim() == "1" || v.trim().eq_ignore_ascii_case("true"))
        .unwrap_or(false);

    if let Some(session) = headers
        .get(HEADER_SESSION)
        .and_then(|v| v.to_str().ok())
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
    {
        if session.len() > MAX_SESSION_ID_LEN {
            return HttpResponse::BadRequest().body(format!(
                "`{HEADER_SESSION}` exceeds maximum length of {MAX_SESSION_ID_LEN} bytes"
            ));
        }
        let owner: String = {
            use sha2::Digest;
            let digest = sha2::Sha256::digest(claims.sub.as_bytes());
            const HEX: &[u8; 16] = b"0123456789abcdef";
            let mut s = String::with_capacity(16);
            for &b in digest.iter().take(8) {
                s.push(HEX[(b >> 4) as usize] as char);
                s.push(HEX[(b & 0x0f) as usize] as char);
            }
            s
        };
        return upload_session_actix(
            &state,
            &path,
            &session,
            &owner,
            &meta,
            format,
            final_chunk,
            headers,
            body,
        )
        .await;
    }

    let mode = match headers.get(HEADER_OFFSET).and_then(|v| v.to_str().ok()) {
        None => WriteMode::Create,
        Some(off) if off.trim().parse::<u64>().map(|n| n == 0).unwrap_or(false) => {
            WriteMode::Overwrite
        }
        Some(off) => match off.trim().parse::<u64>() {
            Ok(n) => WriteMode::Resume { offset: n },
            Err(_) => return HttpResponse::BadRequest().body("invalid x-libfw-offset"),
        },
    };
    let resume_offset = match mode {
        WriteMode::Resume { offset } => offset,
        _ => 0,
    };

    let mut sink = match state.storage.write_stream(&path, mode).await {
        Ok(s) => s,
        Err(StorageError::AlreadyExists(_)) => return HttpResponse::Conflict().body("exists"),
        Err(StorageError::WriteFailed { .. }) => {
            return HttpResponse::PreconditionFailed().body("resume offset mismatch");
        }
        Err(StorageError::Unsupported(msg)) => return HttpResponse::BadRequest().body(msg),
        Err(_) => return HttpResponse::InternalServerError().finish(),
    };

    let mut decomp = (format != CompressionFormat::None).then(|| decompressor(format));
    let mut appended = 0u64;
    let mut stream = body;

    let write_res: Result<(), HttpResponse> = async {
        loop {
            // Per-chunk idle deadline: a slowloris body is cut off instead of
            // pinning the handler (and, for `Resume`, its target) forever.
            let chunk = match tokio::time::timeout(BODY_IDLE_TIMEOUT, stream.next()).await {
                Err(_) => return Err(HttpResponse::RequestTimeout().finish()),
                Ok(None) => break,
                Ok(Some(Ok(chunk))) => chunk,
                Ok(Some(Err(_))) => {
                    return Err(HttpResponse::BadRequest().body("body stream error"));
                }
            };
            if decomp.is_some() {
                let mut offset = 0usize;
                while offset < chunk.len() {
                    let end = (offset + MAX_PENDING_FRAME).min(chunk.len());
                    let mut next_slice = Some(chunk.slice(offset..end));
                    offset = end;
                    loop {
                        let (data, has_more) = decompress_step(&mut decomp, next_slice.take()).await?;
                        if !data.is_empty() {
                            appended = appended.saturating_add(data.len() as u64);
                            let total = resume_offset.saturating_add(appended);
                            if total > state.max_upload_size {
                                return Err(
                                    HttpResponse::PayloadTooLarge().body("upload too large")
                                );
                            }
                            if total > meta.size {
                                return Err(HttpResponse::BadRequest()
                                    .body("uploaded bytes exceed declared size"));
                            }
                            sink.write(&data)
                                .await
                                .map_err(|_| HttpResponse::InternalServerError().finish())?;
                        }
                        if !has_more {
                            break;
                        }
                    }
                }
            } else if !chunk.is_empty() {
                appended = appended.saturating_add(chunk.len() as u64);
                let total = resume_offset.saturating_add(appended);
                if total > state.max_upload_size {
                    return Err(HttpResponse::PayloadTooLarge().body("upload too large"));
                }
                if total > meta.size {
                    return Err(
                        HttpResponse::BadRequest().body("uploaded bytes exceed declared size")
                    );
                }
                sink.write(&chunk)
                    .await
                    .map_err(|_| HttpResponse::InternalServerError().finish())?;
            }
        }
        finish_decompressor(&mut decomp).await?;
        Ok(())
    }
    .await;

    if let Err(resp) = write_res {
        let _ = sink.abort().await;
        return resp;
    }

    let final_size = resume_offset.saturating_add(appended);
    if final_chunk && final_size != meta.size {
        let _ = sink.abort().await;
        return HttpResponse::BadRequest().body("final chunk size mismatch");
    }

    match sink.commit().await {
        Ok(mut committed) => {
            committed.path = state.expose_path(&committed.path);
            HttpResponse::Created().json(serde_json::json!({ "file": committed }))
        }
        Err(StorageError::AlreadyExists(_)) => HttpResponse::Conflict().body("exists"),
        Err(_) => HttpResponse::InternalServerError().finish(),
    }
}

/// Handle one request of the concurrent "session" upload protocol.
#[allow(clippy::too_many_arguments)]
async fn upload_session_actix(
    state: &ServerState,
    path: &str,
    session: &str,
    owner: &str,
    meta: &FileMeta,
    format: CompressionFormat,
    final_chunk: bool,
    headers: &HeaderMap,
    mut body: web::Payload,
) -> HttpResponse {
    let offset_hdr = headers.get(HEADER_OFFSET).and_then(|v| v.to_str().ok());
    let base_offset = match offset_hdr {
        None => 0u64,
        Some(off) => match off.trim().parse::<u64>() {
            Ok(n) => n,
            Err(_) => return HttpResponse::BadRequest().body("invalid x-libfw-offset"),
        },
    };
    let create_mode = if offset_hdr.is_none() {
        WriteMode::Create
    } else {
        WriteMode::Overwrite
    };

    let mut sink = match state
        .storage
        .write_stream_session(path, session, owner, create_mode)
        .await
    {
        Ok(s) => s,
        Err(StorageError::AlreadyExists(_)) => return HttpResponse::Conflict().body("exists"),
        Err(StorageError::TooManySessions) => {
            return HttpResponse::TooManyRequests().body("too many concurrent upload sessions");
        }
        Err(StorageError::Unsupported(msg)) => return HttpResponse::BadRequest().body(msg),
        Err(_) => return HttpResponse::InternalServerError().finish(),
    };

    let status_probe = headers
        .get(HEADER_SESSION_STATUS)
        .and_then(|v| v.to_str().ok())
        .map(|v| {
            let v = v.trim();
            v == "1" || v.eq_ignore_ascii_case("true") || v.eq_ignore_ascii_case("probe")
        })
        .unwrap_or(false);
    if status_probe {
        let ranges = match sink.received_ranges().await {
            Ok(r) => r,
            Err(_) => return HttpResponse::InternalServerError().finish(),
        };
        drop(sink);
        let ranges: Vec<[u64; 2]> = ranges.into_iter().map(|r| [r.start, r.end]).collect();
        return HttpResponse::Ok().json(serde_json::json!({ "ranges": ranges }));
    }

    let mut decomp = (format != CompressionFormat::None).then(|| decompressor(format));
    let mut written = 0u64;
    let mut disconnected = false;
    let mut pending = Vec::with_capacity(WRITE_COALESCE_BYTES);

    let write_res: Result<(), HttpResponse> = async {
        loop {
            let chunk = match tokio::time::timeout(BODY_IDLE_TIMEOUT, body.next()).await {
                Err(_) => {
                    // A stalled body is a transport event like a dropped
                    // connection: keep the shared temp so resume still works.
                    disconnected = true;
                    return Err(HttpResponse::RequestTimeout().finish());
                }
                Ok(None) => break,
                Ok(Some(Ok(c))) => c,
                Ok(Some(Err(_))) => {
                    disconnected = true;
                    return Err(HttpResponse::BadRequest().body("body stream error"));
                }
            };
            if decomp.is_some() {
                let mut offset = 0usize;
                while offset < chunk.len() {
                    let end = (offset + MAX_PENDING_FRAME).min(chunk.len());
                    let mut next_slice = Some(chunk.slice(offset..end));
                    offset = end;
                    loop {
                        let (data, has_more) = decompress_step(&mut decomp, next_slice.take()).await?;
                        if !data.is_empty() {
                            pending.extend_from_slice(&data);
                            if pending.len() >= WRITE_COALESCE_BYTES {
                                let abs = base_offset.saturating_add(written);
                                let end = abs.saturating_add(pending.len() as u64);
                                if end > state.max_upload_size {
                                    return Err(
                                        HttpResponse::PayloadTooLarge().body("upload too large")
                                    );
                                }
                                if end > meta.size {
                                    return Err(HttpResponse::BadRequest()
                                        .body("uploaded bytes exceed declared size"));
                                }
                                sink.write_at(abs, &pending)
                                    .await
                                    .map_err(|_| HttpResponse::InternalServerError().finish())?;
                                written = written.saturating_add(pending.len() as u64);
                                pending.clear();
                            }
                        }
                        if !has_more {
                            break;
                        }
                    }
                }
            } else if !chunk.is_empty() {
                pending.extend_from_slice(&chunk);
                if pending.len() >= WRITE_COALESCE_BYTES {
                    let abs = base_offset.saturating_add(written);
                    let end = abs.saturating_add(pending.len() as u64);
                    if end > state.max_upload_size {
                        return Err(HttpResponse::PayloadTooLarge().body("upload too large"));
                    }
                    if end > meta.size {
                        return Err(
                            HttpResponse::BadRequest().body("uploaded bytes exceed declared size")
                        );
                    }
                    sink.write_at(abs, &pending)
                        .await
                        .map_err(|_| HttpResponse::InternalServerError().finish())?;
                    written = written.saturating_add(pending.len() as u64);
                    pending.clear();
                }
            }
        }
        finish_decompressor(&mut decomp).await?;
        if !pending.is_empty() {
            let abs = base_offset.saturating_add(written);
            let end = abs.saturating_add(pending.len() as u64);
            if end > state.max_upload_size {
                return Err(HttpResponse::PayloadTooLarge().body("upload too large"));
            }
            if end > meta.size {
                return Err(
                    HttpResponse::BadRequest().body("uploaded bytes exceed declared size")
                );
            }
            sink.write_at(abs, &pending)
                .await
                .map_err(|_| HttpResponse::InternalServerError().finish())?;
            pending.clear();
        }
        Ok(())
    }
    .await;

    if let Err(resp) = write_res {
        if disconnected {
            // Preserve the shared session temp and sidecar on disconnect for resume.
            drop(sink);
            return resp;
        }
        let _ = sink.abort().await;
        return resp;
    }

    if final_chunk {
        match sink.len().await {
            Ok(len) if len == meta.size => {}
            _ => {
                let _ = sink.abort().await;
                return HttpResponse::BadRequest().body("commit size mismatch");
            }
        }
        let received = match sink.received_ranges().await {
            Ok(r) => r,
            Err(_) => {
                let _ = sink.abort().await;
                return HttpResponse::InternalServerError().finish();
            }
        };
        if !received.is_empty() {
            let covered: u64 = received.iter().map(|r| r.end.saturating_sub(r.start)).sum();
            if covered != meta.size {
                let _ = sink.abort().await;
                return HttpResponse::BadRequest().body("commit missing blocks");
            }
        }
        match sink.commit().await {
            Ok(mut committed) => {
                committed.path = state.expose_path(&committed.path);
                return HttpResponse::Created().json(serde_json::json!({ "file": committed }));
            }
            Err(StorageError::AlreadyExists(_)) => {
                return HttpResponse::Conflict().body("exists");
            }
            Err(_) => return HttpResponse::InternalServerError().finish(),
        }
    }
    HttpResponse::Created().json(serde_json::json!({ "file": meta }))
}

// ---------------------------------------------------------------------------
// Directory listing & capabilities
// ---------------------------------------------------------------------------

async fn dir_list_inner(
    req: &HttpRequest,
    state: &web::Data<Arc<ServerState>>,
    shadow: &str,
) -> HttpResponse {
    let (_claims, path) = match resolve_and_authorize(req, state, shadow, Action::Read) {
        Ok(v) => v,
        Err(resp) => return resp,
    };
    match state.storage.list_dir(&path).await {
        Ok(mut entries) => {
            for entry in &mut entries {
                entry.path = state.expose_path(&entry.path);
            }
            HttpResponse::Ok().json(entries)
        }
        Err(StorageError::NotFound(_)) => HttpResponse::NotFound().body("file not found"),
        Err(StorageError::Unsupported(msg)) => HttpResponse::BadRequest().body(msg),
        Err(_) => HttpResponse::InternalServerError().finish(),
    }
}

/// `GET /dir/{path}` — JSON listing of immediate children.
async fn dir_list(
    req: HttpRequest,
    state: web::Data<Arc<ServerState>>,
    path: web::Path<String>,
) -> HttpResponse {
    dir_list_inner(&req, &state, path.as_str()).await
}

/// `GET /dir` — root listing (actix's `{path:.*}` does not match an empty
/// tail, so the root needs its own route).
async fn dir_list_root(req: HttpRequest, state: web::Data<Arc<ServerState>>) -> HttpResponse {
    dir_list_inner(&req, &state, "").await
}

/// `GET /capabilities` — public capability advertisement.
async fn capabilities(state: web::Data<Arc<ServerState>>) -> HttpResponse {
    HttpResponse::Ok().json(state.capabilities())
}

// ---------------------------------------------------------------------------
// Main
// ---------------------------------------------------------------------------

#[actix_web::main]
async fn main() -> std::io::Result<()> {
    let args: Vec<String> = std::env::args().collect();
    let root = args.get(1).cloned().unwrap_or_else(|| "./data".to_string());
    let port: u16 = args.get(2).and_then(|s| s.parse().ok()).unwrap_or(8081);
    std::fs::create_dir_all(&root)?;

    // `LIBFW_TEMP_DIR` keeps in-flight upload temps out of the served tree.
    let mut storage = FsStorage::new(&root);
    if let Some(dir) = std::env::var_os("LIBFW_TEMP_DIR") {
        let dir = std::path::PathBuf::from(dir);
        std::fs::create_dir_all(&dir)?;
        let dir = dir.canonicalize().unwrap_or(dir);
        println!("upload temps: {} (outside the served tree)", dir.display());
        storage = storage.with_temp_dir(dir);
    }

    let state = Arc::new(
        ServerState::builder()
            .storage(storage)
            .verifier(DevTokenVerifier)
            .validator(PathValidator::new())
            .build(),
    );
    state.spawn_stale_session_cleanup();

    let addr = format!("127.0.0.1:{port}");
    println!("libfw actix-web server listening on {addr}, storage root: {root}");
    println!("dev token: `dev-token`");

    HttpServer::new(move || {
        App::new()
            .app_data(web::Data::new(state.clone()))
            .route("/file/{path:.*}", web::get().to(file_download))
            .route("/file/{path:.*}", web::head().to(file_download))
            .route("/file/{path:.*}", web::post().to(file_upload))
            .route("/dir", web::get().to(dir_list_root))
            .route("/dir/{path:.*}", web::get().to(dir_list))
            .route("/capabilities", web::get().to(capabilities))
    })
    .bind(addr)?
    .run()
    .await
}
