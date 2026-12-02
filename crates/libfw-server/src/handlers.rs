//! HTTP handlers: download (Range/ETag/compression), upload, listing.

use std::io::{self, Read};
use std::sync::Arc;

use axum::Json;
use axum::body::{Body, Bytes};
use axum::extract::{Path, State};
use axum::http::{HeaderMap, StatusCode, header};
use axum::response::{IntoResponse, Response};
use futures::stream::{BoxStream, Stream, StreamExt};
use libfw_core::auth::{Action, AuthError};
use libfw_core::capabilities::Capabilities;
use libfw_core::claims::TokenClaims;
use libfw_core::compress::{
    CompressionFormat, Decompressor, MAX_PENDING_FRAME, ZRIP_DEFAULT_LEVEL, ZRIP_MAX_LEVEL,
    ZRIP_MIN_LEVEL, compressor_with_level, decompressor, negotiate_level,
};
use libfw_core::metadata::{FileMeta, decode_file_meta_header};
use libfw_core::storage::{UploadSink, WriteMode};
use libfw_core::{RangeSpec, STREAM_BUF_SIZE, StorageError};
use serde::Serialize;
use tokio::sync::mpsc;
use tokio_stream::wrappers::ReceiverStream;

use crate::auth::{AuthRejection, BearerClaims};
use crate::http::{
    ParsedRange, content_range_none_value, content_range_value, etag_matches_if_none_match,
    if_range_matches, parse_range_header,
};
use crate::{
    HEADER_ACCEPT_COMPRESS, HEADER_COMPRESS, HEADER_COMPRESS_LEVEL, HEADER_FILE_META,
    HEADER_FINAL, HEADER_OFFSET, HEADER_SESSION, HEADER_SESSION_STATUS, PathResolveError,
    ServerState, validate_rel_path,
};

/// Errors surfaced by handlers, mapped to HTTP responses.
#[derive(Debug, thiserror::Error)]
pub(crate) enum ApiError {
    #[error("bad request: {0}")]
    BadRequest(String),
    #[error("not found: {0}")]
    NotFound(String),
    #[error("conflict: {0}")]
    #[allow(dead_code)] // part of the error API surface, mapped to 409
    Conflict(String),
    #[error("upload exceeds limit of {0} bytes")]
    PayloadTooLarge(u64),
    #[error("malformed range header")]
    RangeMalformed,
    #[error("range not satisfiable")]
    RangeUnsatisfiable(u64),
    #[error("not modified")]
    NotModified { etag: String, vary: &'static str },
    #[error("authentication failed")]
    Auth(#[from] AuthRejection),
    #[error("storage error")]
    Storage(#[from] StorageError),
    #[error("io error: {0}")]
    Io(#[from] io::Error),
}

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        match self {
            // Delegate to AuthRejection's own 401/403 conversion.
            ApiError::Auth(rej) => return rej.into_response(),
            // 416 must carry a `Content-Range: bytes */<total>` header and no body.
            ApiError::RangeUnsatisfiable(total) => {
                let mut r = Response::new(Body::empty());
                *r.status_mut() = StatusCode::RANGE_NOT_SATISFIABLE;
                r.headers_mut().insert(
                    header::CONTENT_RANGE,
                    content_range_none_value(total).parse().unwrap(),
                );
                return r;
            }
            // 304 must not carry a body, and RFC 9110 §15.4.5 requires ETag and Vary.
            ApiError::NotModified { etag, vary } => {
                let mut r = Response::new(Body::empty());
                *r.status_mut() = StatusCode::NOT_MODIFIED;
                if let Ok(v) = etag.parse() {
                    r.headers_mut().insert(header::ETAG, v);
                }
                if let Ok(v) = vary.parse() {
                    r.headers_mut().insert(header::VARY, v);
                }
                return r;
            }
            ApiError::Storage(StorageError::NotFound(_)) => {
                // Never echo the server-resolved path back: with a
                // translating codec (Mount/Encrypted) the storage path is
                // exactly what the server must hide, and even the identity
                // codec leaks server-side layout. The client already knows
                // the shadow path it requested.
                return (StatusCode::NOT_FOUND, "file not found".to_string()).into_response();
            }
            ApiError::Storage(StorageError::AlreadyExists(_)) => {
                return (
                    StatusCode::CONFLICT,
                    "a file already exists at this path".to_string(),
                )
                    .into_response();
            }
            ApiError::Storage(StorageError::TooManySessions) => {
                let mut resp = (
                    StatusCode::TOO_MANY_REQUESTS,
                    "too many concurrent upload sessions; finish or wait for the sweeper"
                        .to_string(),
                )
                    .into_response();
                // Tell well-behaved clients when to come back instead of
                // letting them hot-loop against the quota.
                resp.headers_mut().insert(
                    header::RETRY_AFTER,
                    axum::http::HeaderValue::from_static("60"),
                );
                return resp;
            }
            ApiError::Storage(StorageError::TooLarge(_)) => {
                return (
                    StatusCode::PAYLOAD_TOO_LARGE,
                    "upload exceeds configured limit".to_string(),
                )
                    .into_response();
            }
            // A resume offset that disagrees with the on-disk size tells the
            // client to reset its local progress (RFC 7232 / libfw protocol).
            ApiError::Storage(StorageError::WriteFailed { .. }) => {
                return (
                    StatusCode::PRECONDITION_FAILED,
                    "resume offset mismatch; reset client state".to_string(),
                )
                    .into_response();
            }
            ApiError::Storage(StorageError::Unsupported(msg)) => {
                return (StatusCode::BAD_REQUEST, msg.to_string()).into_response();
            }
            ApiError::BadRequest(msg) => (StatusCode::BAD_REQUEST, msg),
            ApiError::NotFound(msg) => (StatusCode::NOT_FOUND, msg),
            ApiError::Conflict(msg) => (StatusCode::CONFLICT, msg),
            ApiError::PayloadTooLarge(limit) => (
                StatusCode::PAYLOAD_TOO_LARGE,
                format!("upload exceeds limit of {limit} bytes"),
            ),
            ApiError::RangeMalformed => (
                StatusCode::BAD_REQUEST,
                "malformed range header".to_string(),
            ),
            ApiError::Storage(_) => {
                // Deliberately generic: the error's text may embed a
                // server-side filesystem path (io::Error messages do).
                (StatusCode::INTERNAL_SERVER_ERROR, "internal storage error".to_string())
            }
            ApiError::Io(_) => (
                StatusCode::INTERNAL_SERVER_ERROR,
                "internal server error".to_string(),
            ),
        }
        .into_response()
    }
}

// ---------------------------------------------------------------------------
// Download
// ---------------------------------------------------------------------------

/// Everything needed to build the download response.
struct DownloadPlan {
    status: StatusCode,
    headers: Vec<(&'static str, String)>,
    format: CompressionFormat,
    /// Zrip level the body is (or would be) compressed with.
    level: i32,
    reader: Option<Box<dyn Read + Send>>,
}

// ---------------------------------------------------------------------------
// Capabilities (public, no auth)
// ---------------------------------------------------------------------------

/// `GET /capabilities` — the server's capability advertisement.
///
/// Deliberately **public**: the payload contains no secrets and adaptive
/// clients need it before any authentication. Requests without credentials
/// (or without the protocol handshake) are served identically.
pub(crate) async fn capabilities(
    State(state): State<Arc<ServerState>>,
) -> Json<Capabilities> {
    Json(state.capabilities())
}

/// Map a [`PathResolveError`] to HTTP: malformed/tampered shadows are
/// `400`, authorization failures keep their usual `401`/`403` shape.
///
/// `shadow` is the client-supplied path. Authorization failures are
/// reported **in terms of the shadow**, never the decoded real path: the
/// real path is exactly what a translating codec hides, and an
/// unauthorized client must not learn it from a 403 body.
fn resolve_error(err: PathResolveError, shadow: &str) -> ApiError {
    match err {
        PathResolveError::Invalid(msg) => ApiError::BadRequest(msg.to_string()),
        PathResolveError::Codec(e) => ApiError::BadRequest(e.to_string()),
        PathResolveError::Auth(auth) => authorize_request_error(auth, shadow),
    }
}

fn authorize_request_error(err: AuthError, shadow: &str) -> ApiError {
    match err {
        AuthError::Forbidden { action, .. } => ApiError::Auth(AuthRejection::Forbidden {
            path: shadow.to_string(),
            action: action.to_string(),
        }),
        other => ApiError::Auth(AuthRejection::Unauthorized(other.to_string())),
    }
}

fn download_vary_header(state: &ServerState) -> &'static str {
    if state.zrip_levels.is_some() {
        "Accept-Encoding, x-libfw-accept-compress, x-libfw-compress-level"
    } else {
        "Accept-Encoding, x-libfw-accept-compress"
    }
}

async fn plan_download(
    state: &ServerState,
    path: &str,
    req_headers: &HeaderMap,
    with_reader: bool,
) -> Result<DownloadPlan, ApiError> {
    let path = validate_rel_path(path).map_err(|e| ApiError::BadRequest(e.to_string()))?;
    let meta = state
        .storage
        .file_meta(&path)
        .await?
        .ok_or_else(|| ApiError::NotFound("file not found".to_string()))?;
    let vary = download_vary_header(state);

    // If-None-Match → 304 (RFC 9110 §15.4.5: include ETag and Vary).
    if let Some(v) = req_headers
        .get(header::IF_NONE_MATCH)
        .and_then(|v| v.to_str().ok())
    {
        if etag_matches_if_none_match(v, &meta.etag) {
            return Err(ApiError::NotModified {
                etag: meta.etag,
                vary,
            });
        }
    }

    // Range negotiation.
    let mut range = None;
    if let Some(raw) = req_headers.get(header::RANGE).and_then(|v| v.to_str().ok()) {
        range = parse_range_header(raw).map_err(|_| ApiError::RangeMalformed)?;
    }
    if let Some(if_range) = req_headers
        .get(header::IF_RANGE)
        .and_then(|v| v.to_str().ok())
    {
        if !if_range_matches(if_range, &meta.etag) {
            range = None; // ignore Range → full body
        }
    }

    let is_partial = range.is_some();
    let spec = match range {
        Some(ParsedRange::Bytes(r)) => r
            .clamp(meta.size)
            .ok_or(ApiError::RangeUnsatisfiable(meta.size))?,
        Some(ParsedRange::Suffix(n)) => {
            if n == 0 || meta.size == 0 {
                return Err(ApiError::RangeUnsatisfiable(meta.size));
            }
            RangeSpec {
                start: meta.size.saturating_sub(n),
                end: meta.size,
            }
        }
        None => RangeSpec::full(meta.size),
    };

    let format = negotiate_download_format(state, req_headers);
    let (level, echo_level) = negotiate_download_level(state, format, req_headers);
    let reader = if with_reader {
        Some(state.storage.read_stream(&path, spec).await?)
    } else {
        None
    };

    let mut headers = vec![
        (header::ACCEPT_RANGES.as_str(), "bytes".to_string()),
        (
            header::CONTENT_TYPE.as_str(),
            "application/octet-stream".to_string(),
        ),
        (header::ETAG.as_str(), meta.etag),
        (header::VARY.as_str(), vary.to_string()),
        (HEADER_COMPRESS, format.as_str().to_string()),
    ];
    if format == CompressionFormat::Zrip {
        headers.push((header::CACHE_CONTROL.as_str(), "no-transform".to_string()));
    }
    if echo_level {
        headers.push((HEADER_COMPRESS_LEVEL, level.to_string()));
    }
    if is_partial {
        headers.push((
            header::CONTENT_RANGE.as_str(),
            content_range_value(&spec, meta.size),
        ));
    }
    if format == CompressionFormat::None {
        headers.push((header::CONTENT_LENGTH.as_str(), spec.len().to_string()));
    }

    Ok(DownloadPlan {
        status: if is_partial {
            StatusCode::PARTIAL_CONTENT
        } else {
            StatusCode::OK
        },
        headers,
        format,
        level,
        reader,
    })
}

/// Whether a comma-separated encoding header value explicitly lists `zrip`
/// with a positive quality factor (`q > 0`).
fn header_accepts_zrip(value: &str) -> bool {
    value.split(',').any(|e| {
        let mut parts = e.trim().split(';');
        if !parts.next().unwrap_or("").trim().eq_ignore_ascii_case("zrip") {
            return false;
        }
        // Honour `;q=0` — RFC 9110 treats qvalue 0 as "not acceptable".
        !parts.any(|p| {
            let p = p.trim();
            p.len() > 2
                && p[..2].eq_ignore_ascii_case("q=")
                && p[2..].trim().parse::<f64>().map(|q| q <= 0.0).unwrap_or(false)
        })
    })
}

fn negotiate_download_format(state: &ServerState, req_headers: &HeaderMap) -> CompressionFormat {
    if state.compression != CompressionFormat::Zrip {
        return CompressionFormat::None;
    }
    // Prefer `x-libfw-accept-compress` (usable by browser Fetch clients where
    // `Accept-Encoding` is forbidden), falling back to explicit `zrip` with
    // `q > 0` in `Accept-Encoding`.
    let wants_zrip = if let Some(v) = req_headers
        .get(HEADER_ACCEPT_COMPRESS)
        .and_then(|v| v.to_str().ok())
    {
        header_accepts_zrip(v)
    } else {
        req_headers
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

/// Resolve the zrip level for a download from the `x-libfw-compress-level`
/// request header, clamping it into the server's advertised range and
/// `ZRIP_MIN_LEVEL..=ZRIP_MAX_LEVEL`.
fn negotiate_download_level(
    state: &ServerState,
    format: CompressionFormat,
    req_headers: &HeaderMap,
) -> (i32, bool) {
    let Some(levels) = state.zrip_levels else {
        return (ZRIP_DEFAULT_LEVEL, false);
    };
    if format != CompressionFormat::Zrip {
        return (ZRIP_DEFAULT_LEVEL, false);
    }
    let min = levels.min.clamp(ZRIP_MIN_LEVEL, ZRIP_MAX_LEVEL);
    let max = levels.max.clamp(ZRIP_MIN_LEVEL, ZRIP_MAX_LEVEL);
    let default = levels.default.clamp(ZRIP_MIN_LEVEL, ZRIP_MAX_LEVEL);
    let requested = req_headers
        .get(HEADER_COMPRESS_LEVEL)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.trim().parse::<i32>().ok());
    let level = negotiate_level(requested, min, max, default).clamp(ZRIP_MIN_LEVEL, ZRIP_MAX_LEVEL);
    (level, true)
}

pub(crate) async fn download(
    State(state): State<Arc<ServerState>>,
    Path(path): Path<String>,
    BearerClaims(claims): BearerClaims,
    req_headers: HeaderMap,
) -> Result<Response, ApiError> {
    let path = state
        .resolve_client_path(&claims, &path, Action::Read)
        .map_err(|e| resolve_error(e, &path))?;
    let plan = plan_download(&state, &path, &req_headers, true).await?;

    let reader = plan.reader.expect("reader requested");
    let stream = body_stream(reader, plan.format, plan.level)?;
    let mut builder = Response::builder().status(plan.status);
    for (name, value) in plan.headers {
        builder = builder.header(name, value);
    }
    Ok(builder
        .body(Body::from_stream(stream))
        .expect("valid response"))
}

pub(crate) async fn head_file(
    State(state): State<Arc<ServerState>>,
    Path(path): Path<String>,
    BearerClaims(claims): BearerClaims,
    req_headers: HeaderMap,
) -> Result<Response, ApiError> {
    let path = state
        .resolve_client_path(&claims, &path, Action::Read)
        .map_err(|e| resolve_error(e, &path))?;
    let plan = plan_download(&state, &path, &req_headers, false).await?;
    let mut builder = Response::builder().status(plan.status);
    for (name, value) in plan.headers {
        builder = builder.header(name, value);
    }
    Ok(builder.body(Body::empty()).expect("valid response"))
}

// ---------------------------------------------------------------------------
// Upload
// ---------------------------------------------------------------------------

#[derive(Serialize)]
struct UploadOk {
    file: FileMeta,
}

/// Response body for a session status probe: the byte ranges already
/// received on the server, so the client can re-send only the missing gaps.
///
/// Serialized as `{"ranges": [[start, end], ...]}` with each range as a pair
/// of arrays (not objects) to keep the wire format compact and aligned with
/// the WASM client's parser.
#[derive(Serialize)]
struct SessionStatus {
    ranges: Vec<[u64; 2]>,
}

/// Write one decompressed batch to the sink, enforcing the server's
/// upload-size cap AND the client-declared `meta.size` bound.
///
/// The bound is computed as `resume_offset + appended_this_request` so a
/// malicious client can never grow a file beyond what it declared (which is
/// itself capped at `max_upload_size`). Counting *decompressed* bytes (not
/// compressed) is what actually protects disk usage.
async fn write_batch(
    sink: &mut Box<dyn UploadSink>,
    state: &ServerState,
    resume_offset: u64,
    meta_size: u64,
    appended: &mut u64,
    data: &[u8],
) -> Result<(), ApiError> {
    *appended = appended.saturating_add(data.len() as u64);
    let total = resume_offset.saturating_add(*appended);
    if total > state.max_upload_size {
        return Err(ApiError::PayloadTooLarge(state.max_upload_size));
    }
    if total > meta_size {
        return Err(ApiError::BadRequest(
            "uploaded bytes exceed the declared file size".into(),
        ));
    }
    sink.write(data).await?;
    Ok(())
}

/// Positional variant of [`write_batch`] for the concurrent session path:
/// `data` is written at its absolute offset (`base_offset + written`), so
/// chunks may arrive out of order and still land in the right place.
async fn write_at_batch(
    sink: &mut Box<dyn UploadSink>,
    state: &ServerState,
    base_offset: u64,
    meta_size: u64,
    written: &mut u64,
    data: &[u8],
) -> Result<(), ApiError> {
    let abs = base_offset.saturating_add(*written);
    let end = abs.saturating_add(data.len() as u64);
    if end > state.max_upload_size {
        return Err(ApiError::PayloadTooLarge(state.max_upload_size));
    }
    if end > meta_size {
        return Err(ApiError::BadRequest(
            "uploaded bytes exceed the declared file size".into(),
        ));
    }
    sink.write_at(abs, data).await?;
    *written = written.saturating_add(data.len() as u64);
    Ok(())
}

/// Target batch size for coalescing decoded upload frames before flushing to
/// the storage sink (reduces syscalls and `.blocks` sidecar writes while
/// keeping peak memory O(1)).
const WRITE_COALESCE_BYTES: usize = 1024 * 1024;

/// How long a request body may stay silent before the upload is abandoned.
///
/// This is a **per-chunk** idle deadline, not an overall request deadline: a
/// 50 GiB upload over a slow link is unaffected as long as bytes keep
/// arriving, while a slowloris client that trickles one byte per minute is cut
/// off. Without it a single request can pin a handler, a temp file and (for
/// `Resume`) a per-target lock forever.
const BODY_IDLE_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(120);

/// Await the next body chunk, failing after [`BODY_IDLE_TIMEOUT`] of silence.
///
/// `Ok(None)` is a clean end-of-body; a stalled or broken stream is an error.
async fn next_body_chunk<S, E>(stream: &mut S) -> Result<Option<Bytes>, ApiError>
where
    S: Stream<Item = Result<Bytes, E>> + Unpin,
    E: std::fmt::Display,
{
    match tokio::time::timeout(BODY_IDLE_TIMEOUT, stream.next()).await {
        Ok(None) => Ok(None),
        Ok(Some(Ok(chunk))) => Ok(Some(chunk)),
        Ok(Some(Err(e))) => Err(ApiError::Io(io::Error::other(e.to_string()))),
        Err(_) => Err(ApiError::Io(io::Error::new(
            io::ErrorKind::TimedOut,
            "request body stalled: no data received within the idle timeout",
        ))),
    }
}

/// Offload one step of streaming decompression to `spawn_blocking`, decoding
/// complete frames up to `WRITE_COALESCE_BYTES` per batch so peak memory stays
/// O(1) even for highly compressible multi-frame chunks (> 16 MiB) and Tokio
/// worker threads are never blocked on zstd.
async fn decompress_step(
    decomp_slot: &mut Option<Box<dyn Decompressor>>,
    slice: Option<Bytes>,
) -> Result<(Vec<u8>, bool), ApiError> {
    let Some(mut decomp) = decomp_slot.take() else {
        return Err(ApiError::Io(io::Error::other("decompressor unavailable")));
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
    .map_err(|e| ApiError::Io(io::Error::other(e)))?;
    *decomp_slot = Some(returned_decomp);
    let out = decoded.map_err(|e| ApiError::BadRequest(format!("compressed stream invalid: {e}")))?;
    Ok((out, has_more))
}

/// Finalize the streaming decompressor on `spawn_blocking`, verifying no
/// truncated trailing compressed bytes remain.
async fn finish_decompressor(
    decomp_slot: &mut Option<Box<dyn Decompressor>>,
) -> Result<(), ApiError> {
    let Some(mut decomp) = decomp_slot.take() else {
        return Ok(());
    };
    let res = tokio::task::spawn_blocking(move || decomp.finish_frames())
        .await
        .map_err(|e| ApiError::Io(io::Error::other(e)))?;
    res.map_err(|e| ApiError::BadRequest(format!("compressed stream truncated: {e}")))
}

/// Derive a short, stable owner tag from a token subject.
///
/// The tag is embedded in the session temp filename so that sessions belonging
/// to different authenticated principals never collide — even if a client
/// sends a session id it guessed or observed from another user. We use the
/// first 16 hex chars of the SHA-256 of `sub` (64 bits of collision
/// resistance, sufficient for this discrimination role).
fn owner_tag(sub: &str) -> String {
    use sha2::Digest;
    let digest = sha2::Sha256::digest(sub.as_bytes());
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut out = String::with_capacity(16);
    for &b in digest.iter().take(8) {
        out.push(HEX[(b >> 4) as usize] as char);
        out.push(HEX[(b & 0x0f) as usize] as char);
    }
    out
}

/// Handle one request of the concurrent "session" upload protocol.
///
/// Data-chunk requests write their body at the ABSOLUTE `x-libfw-offset`
/// into a shared per-session temp file and do not finalize; the
/// `x-libfw-final` (commit) request verifies the temp holds exactly
/// `meta.size` bytes, then atomically renames it into place.
async fn upload_session(
    state: &ServerState,
    path: &str,
    session: &str,
    claims: &TokenClaims,
    meta: &FileMeta,
    format: CompressionFormat,
    final_chunk: bool,
    headers: HeaderMap,
    body: Body,
) -> Result<Response, ApiError> {
    // The first chunk (offset 0, or a Create chunk with no offset header)
    // creates the shared temp and selects Create/Overwrite; later chunks
    // reuse it and only supply their absolute offset.
    let offset_hdr = headers.get(HEADER_OFFSET).and_then(|v| v.to_str().ok());
    let base_offset = match offset_hdr {
        None => 0u64,
        Some(off) => off
            .trim()
            .parse::<u64>()
            .map_err(|_| ApiError::BadRequest(format!("invalid `{HEADER_OFFSET}`")))?,
    };
    let create_mode = if offset_hdr.is_none() {
        WriteMode::Create
    } else {
        WriteMode::Overwrite
    };

    let owner = owner_tag(&claims.sub);
    let mut sink = state
        .storage
        .write_stream_session(path, session, &owner, create_mode)
        .await?;

    // A status probe (`x-libfw-session-status`) asks "which byte ranges of
    // this session are already on disk?" without writing anything. The
    // client uses this after an interruption to re-send only the missing
    // blocks (BitTorrent-style resume). We drop the sink WITHOUT abort so
    // the shared temp and its sidecar stay intact for the following chunks.
    let status_probe = headers
        .get(HEADER_SESSION_STATUS)
        .and_then(|v| v.to_str().ok())
        .map(|v| {
            let v = v.trim();
            v == "1" || v.eq_ignore_ascii_case("true") || v.eq_ignore_ascii_case("probe")
        })
        .unwrap_or(false);
    if status_probe {
        let ranges = sink.received_ranges().await?;
        drop(sink);
        let ranges = ranges
            .into_iter()
            .map(|r| [r.start, r.end])
            .collect::<Vec<[u64; 2]>>();
        return Ok((StatusCode::OK, Json(SessionStatus { ranges })).into_response());
    }

    let mut decomp = (format != CompressionFormat::None).then(|| decompressor(format));
    let mut written = 0u64;
    let mut stream = body.into_data_stream();
    // Set when the *request body* itself fails. That is a transport event —
    // the client went away (tab refresh, crash, dropped connection) — not
    // invalid data, so it must NOT discard the shared session temp (see the
    // error handling below).
    let mut disconnected = false;

    // Coalesce small writes into ~1 MiB batches to amortize positional writes
    // and `.blocks` sidecar updates. A disconnect drops whatever is still
    // buffered: those bytes were never written or recorded, so the client
    // safely re-sends them on resume.
    let mut pending: Vec<u8> = Vec::with_capacity(WRITE_COALESCE_BYTES);

    let write_result: Result<(), ApiError> = async {
        loop {
            let chunk = match next_body_chunk(&mut stream).await {
                Ok(Some(chunk)) => chunk,
                Ok(None) => break,
                // A stalled body is a transport event exactly like a dropped
                // connection: keep the shared temp so the client can resume.
                Err(e) => {
                    disconnected = true;
                    return Err(e);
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
                                write_at_batch(
                                    &mut sink,
                                    state,
                                    base_offset,
                                    meta.size,
                                    &mut written,
                                    &pending,
                                )
                                .await?;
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
                    write_at_batch(&mut sink, state, base_offset, meta.size, &mut written, &pending)
                        .await?;
                    pending.clear();
                }
            }
        }
        finish_decompressor(&mut decomp).await?;
        if !pending.is_empty() {
            write_at_batch(&mut sink, state, base_offset, meta.size, &mut written, &pending).await?;
            pending.clear();
        }
        Ok(())
    }
    .await;

    if let Err(e) = write_result {
        if disconnected {
            // The client vanished mid-chunk. Dropping the sink (without
            // `abort`) releases the per-target lock and keeps the shared temp
            // AND its sidecar: the partially received blocks are exactly what
            // makes the next attempt resumable, so a page refresh must not
            // wipe them. The ranges recorded so far only cover fully written
            // slices, and positional writes are idempotent, so re-sending the
            // interrupted block is always safe.
            drop(sink);
            return Err(e);
        }
        // Any other failure (bad compression, size limits, disk errors) means
        // the partial may not be trustworthy: discard it.
        let _ = sink.abort().await;
        return Err(e);
    }

    // Only the commit request finalizes: verify the shared temp holds the
    // exact declared size (all chunks present, no truncation), then rename.
    if final_chunk {
        let len = sink.len().await?;
        if len != meta.size {
            let _ = sink.abort().await;
            return Err(ApiError::BadRequest(format!(
                "commit yields {} bytes but the declared file size is {}",
                len, meta.size
            )));
        }
        // `len() == meta.size` is NOT enough: positional writes make a
        // missing MIDDLE chunk extend the temp to `meta.size` with a
        // zero-filled gap, which must never be committed as a complete file.
        // Reject a commit whose received ranges don't fully cover the file.
        // Sinks that don't track ranges return an empty list; for those the
        // length-only check above is the strongest available invariant.
        let received = sink.received_ranges().await?;
        if !received.is_empty() {
            let covered: u64 = received.iter().map(|r| r.end.saturating_sub(r.start)).sum();
            if covered != meta.size {
                let _ = sink.abort().await;
                return Err(ApiError::BadRequest(format!(
                    "commit covers {covered} bytes but the declared file size is {}; \
                     some blocks are missing",
                    meta.size
                )));
            }
        }
        let mut committed = sink.commit().await?;
        // Outbound: never leak the real path in the committed meta.
        committed.path = state.expose_path(&committed.path);
        return Ok((StatusCode::CREATED, Json(UploadOk { file: committed })).into_response());
    }

    // Data chunk: keep the shared temp for subsequent requests.
    Ok((StatusCode::CREATED, Json(UploadOk { file: meta.clone() })).into_response())
}

pub(crate) async fn upload(
    State(state): State<Arc<ServerState>>,
    Path(path): Path<String>,
    BearerClaims(claims): BearerClaims,
    headers: HeaderMap,
    body: Body,
) -> Result<Response, ApiError> {
    // Shadow → real, with authorization against the real path.
    let path = state
        .resolve_client_path(&claims, &path, Action::Write)
        .map_err(|e| resolve_error(e, &path))?;

    let meta_header = headers
        .get(HEADER_FILE_META)
        .and_then(|v| v.to_str().ok())
        .ok_or_else(|| ApiError::BadRequest(format!("missing `{HEADER_FILE_META}` header")))?;
    let meta: FileMeta = decode_file_meta_header(meta_header)
        .map_err(|e| ApiError::BadRequest(format!("invalid file meta: {e}")))?;
    if meta.size > state.max_upload_size {
        return Err(ApiError::PayloadTooLarge(state.max_upload_size));
    }

    let format = headers
        .get(HEADER_COMPRESS)
        .and_then(|v| v.to_str().ok())
        .and_then(CompressionFormat::parse_header)
        .unwrap_or(CompressionFormat::None);

    // `x-libfw-final` marks the request as the file's last chunk; only then
    // can the server verify the committed size matches `meta.size`.
    let final_chunk = headers
        .get(HEADER_FINAL)
        .and_then(|v| v.to_str().ok())
        .map(|v| v.trim() == "1" || v.trim().eq_ignore_ascii_case("true"))
        .unwrap_or(false);

    // Optional per-upload session id. When present the client pipelines many
    // chunks in flight, each carrying its ABSOLUTE `x-libfw-offset` and
    // written into a shared per-session temp file (positional writes); only
    // the `x-libfw-final` request commits. Absent → sequential per-request
    // upload (Create/Overwrite/Resume).
    if let Some(session) = headers
        .get(HEADER_SESSION)
        .and_then(|v| v.to_str().ok())
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
    {
        if session.len() > crate::storage::MAX_SESSION_ID_LEN {
            return Err(ApiError::BadRequest(format!(
                "`{HEADER_SESSION}` exceeds maximum length of {} bytes",
                crate::storage::MAX_SESSION_ID_LEN
            )));
        }
        return upload_session(
            &state,
            &path,
            &session,
            &claims,
            &meta,
            format,
            final_chunk,
            headers,
            body,
        )
        .await;
    }

    // Absent offset → Create (409 if exists); `0` → Overwrite; `N>0` → Resume.
    let mode = match headers.get(HEADER_OFFSET).and_then(|v| v.to_str().ok()) {
        None => WriteMode::Create,
        Some(off) if off.trim().parse::<u64>().map(|n| n == 0).unwrap_or(false) => {
            WriteMode::Overwrite
        }
        Some(off) => {
            let offset = off
                .trim()
                .parse::<u64>()
                .map_err(|_| ApiError::BadRequest(format!("invalid `{HEADER_OFFSET}`")))?;
            WriteMode::Resume { offset }
        }
    };
    let resume_offset = match mode {
        WriteMode::Resume { offset } => offset,
        _ => 0,
    };

    let mut sink = state.storage.write_stream(&path, mode).await?;
    let mut decomp = (format != CompressionFormat::None).then(|| decompressor(format));
    let mut appended = 0u64;
    let mut stream = body.into_data_stream();
    // Coalesce network-sized chunks into ~1 MiB writes. Hyper delivers 16–64
    // KiB chunks, so writing each one straight through costs a `write_all` +
    // `flush` (plus a range record, for sessions) per chunk — ~300k syscalls
    // for a 10 GiB body.
    let mut pending: Vec<u8> = Vec::with_capacity(WRITE_COALESCE_BYTES);

    // Run the streaming writes; on any failure abort the (temp) sink so no
    // partial target or orphan temp file is left behind.
    let write_result: Result<(), ApiError> = async {
        loop {
            let chunk = match next_body_chunk(&mut stream).await? {
                Some(chunk) => chunk,
                None => break,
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
                                write_batch(
                                    &mut sink,
                                    &state,
                                    resume_offset,
                                    meta.size,
                                    &mut appended,
                                    &pending,
                                )
                                .await?;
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
                    write_batch(
                        &mut sink,
                        &state,
                        resume_offset,
                        meta.size,
                        &mut appended,
                        &pending,
                    )
                    .await?;
                    pending.clear();
                }
            }
        }
        finish_decompressor(&mut decomp).await?;
        if !pending.is_empty() {
            write_batch(
                &mut sink,
                &state,
                resume_offset,
                meta.size,
                &mut appended,
                &pending,
            )
            .await?;
            pending.clear();
        }
        Ok(())
    }
    .await;

    if let Err(e) = write_result {
        let _ = sink.abort().await;
        return Err(e);
    }

    // On the final chunk, the committed size must EXACTLY match the
    // client-declared `meta.size` (write_batch already rejects overruns;
    // this rejects undersized/truncated final bodies so a partial file can
    // never be committed as a complete one). Omitting `x-libfw-final` skips
    // this check: the declared size is then only an upper bound.
    let final_size = resume_offset.saturating_add(appended);
    if final_chunk && final_size != meta.size {
        let _ = sink.abort().await;
        return Err(ApiError::BadRequest(format!(
            "final chunk yields {} bytes but the declared file size is {}",
            final_size, meta.size
        )));
    }

    let mut committed = sink.commit().await?;
    // Outbound: never leak the real path in the committed meta.
    committed.path = state.expose_path(&committed.path);
    Ok((StatusCode::CREATED, Json(UploadOk { file: committed })).into_response())
}

// ---------------------------------------------------------------------------
// Directory listing
// ---------------------------------------------------------------------------

pub(crate) async fn list_dir(
    State(state): State<Arc<ServerState>>,
    Path(path): Path<String>,
    BearerClaims(claims): BearerClaims,
) -> Result<Response, ApiError> {
    list_dir_impl(&state, &claims, &path).await
}

/// `GET /dir` — list the mount root (the wildcard route `/dir/{*path}`
/// does not match the bare `/dir`, so it needs its own handler).
pub(crate) async fn list_dir_root(
    State(state): State<Arc<ServerState>>,
    BearerClaims(claims): BearerClaims,
) -> Result<Response, ApiError> {
    list_dir_impl(&state, &claims, "").await
}

async fn list_dir_impl(
    state: &ServerState,
    claims: &TokenClaims,
    path: &str,
) -> Result<Response, ApiError> {
    // Shadow → real, with authorization against the real path.
    let path = state
        .resolve_client_path(claims, path, Action::Read)
        .map_err(|e| resolve_error(e, path))?;
    let mut entries = state.storage.list_dir(&path).await?;
    // Outbound: every entry path must be a shadow path the client can use
    // directly in a follow-up download/upload URL.
    for entry in &mut entries {
        entry.path = state.expose_path(&entry.path);
    }
    Ok(Json(entries).into_response())
}

// ---------------------------------------------------------------------------
// Body stream helpers
// ---------------------------------------------------------------------------

/// How long a download pump waits for the consumer (the socket) to drain one
/// chunk before giving up on the response.
///
/// The channel holds 4 × 64 KiB, so this bounds the minimum sustainable
/// throughput at ~2 KiB/s while making sure a stalled client cannot pin a
/// blocking-pool thread — and, through pool exhaustion, block upload
/// decompression — indefinitely.
const STREAM_SEND_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(120);

/// Push one chunk into the download channel, waiting at most
/// [`STREAM_SEND_TIMEOUT`] for space. Returns `false` when the consumer is gone
/// or too slow, which ends the pump.
fn send_chunk(
    tx: &mpsc::Sender<Result<Bytes, io::Error>>,
    item: Result<Bytes, io::Error>,
) -> bool {
    match tx.try_send(item) {
        Ok(()) => true,
        Err(mpsc::error::TrySendError::Full(item)) => tokio::runtime::Handle::current()
            .block_on(async { tokio::time::timeout(STREAM_SEND_TIMEOUT, tx.send(item)).await })
            .map(|sent| sent.is_ok())
            .unwrap_or(false),
        Err(mpsc::error::TrySendError::Closed(_)) => false,
    }
}

/// Turn a blocking reader into an async byte stream, running both file reads
/// and optional zstd compression inside `spawn_blocking` so Tokio worker
/// threads are never blocked on disk I/O or CPU-bound compression.
fn body_stream(
    reader: Box<dyn Read + Send>,
    format: CompressionFormat,
    level: i32,
) -> Result<BoxStream<'static, Result<Bytes, io::Error>>, ApiError> {
    let compressor = match format {
        CompressionFormat::None => None,
        CompressionFormat::Zrip => Some(
            compressor_with_level(CompressionFormat::Zrip, level)
                .map_err(|e| ApiError::Io(io::Error::other(e)))?,
        ),
    };
    let (tx, rx) = mpsc::channel::<Result<Bytes, io::Error>>(4);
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
                                    let _ = send_chunk(&tx, Ok(Bytes::from(tail)));
                                }
                            }
                            Err(e) => {
                                let _ = send_chunk(
                                    &tx,
                                    Err(io::Error::new(io::ErrorKind::InvalidData, e)),
                                );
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
                                let _ = send_chunk(
                                    &tx,
                                    Err(io::Error::new(io::ErrorKind::InvalidData, e)),
                                );
                                break;
                            }
                        }
                    } else {
                        Bytes::from(buf)
                    };
                    if !send_chunk(&tx, Ok(chunk)) {
                        break; // consumer dropped or stalled
                    }
                }
                Err(e) => {
                    let _ = send_chunk(&tx, Err(e));
                    break;
                }
            }
        }
    });
    Ok(ReceiverStream::new(rx).boxed())
}
