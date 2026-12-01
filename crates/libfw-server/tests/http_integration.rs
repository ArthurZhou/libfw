//! End-to-end HTTP integration tests for the axum router: upload/download,
//! Range/ETag resume, conditional requests, compression, auth and listing.

use std::sync::Arc;

use axum::body::Body;
use axum::http::header::{self, HeaderMap, HeaderValue};
use axum::http::{Request, StatusCode};
use http_body_util::BodyExt;
use libfw_core::auth::{AuthError, PathValidator, TokenVerifier};
use libfw_core::claims::{Permission, TokenClaims};
use libfw_core::compress::{compressor, decompressor, CompressionFormat};
use libfw_core::metadata::encode_file_meta_header;
use libfw_server::{
    router, FsStorage, ServerState, HEADER_COMPRESS, HEADER_FILE_META, HEADER_FINAL, HEADER_OFFSET,
    HEADER_SESSION, HEADER_SESSION_STATUS,
};
use tower::ServiceExt;

/// A verifier that maps the token to a subject with full permissions.
#[derive(Clone)]
struct DevVerifier;
impl TokenVerifier for DevVerifier {
    fn verify(&self, token: &str) -> Result<TokenClaims, AuthError> {
        Ok(TokenClaims {
            sub: token.to_string(),
            exp: None,
            permissions: vec![Permission::Read, Permission::Write],
            allowed_paths: vec!["/".to_string()],
        })
    }
}

/// A verifier that only allows reads on `/public/`.
#[derive(Clone)]
struct RestrictedVerifier;
impl TokenVerifier for RestrictedVerifier {
    fn verify(&self, token: &str) -> Result<TokenClaims, AuthError> {
        Ok(TokenClaims {
            sub: token.to_string(),
            exp: None,
            permissions: vec![Permission::Read],
            allowed_paths: vec!["/public/".to_string()],
        })
    }
}

fn app(verifier: impl TokenVerifier) -> axum::Router {
    let state = Arc::new(
        ServerState::builder()
            .storage(FsStorage::new(tempfile::tempdir().unwrap().path()))
            .verifier(verifier)
            .validator(PathValidator::new())
            .build(),
    );
    router(state)
}

fn auth_header(token: &str) -> HeaderMap {
    let mut headers = HeaderMap::new();
    headers.insert(
        header::AUTHORIZATION,
        HeaderValue::from_str(&format!("Bearer {token}")).unwrap(),
    );
    headers
}

/// Build a `Request<Body>` from a `HeaderMap`.
fn request(method: &str, uri: &str, headers: HeaderMap, body: Body) -> Request<Body> {
    let mut builder = Request::builder().method(method).uri(uri);
    for (name, value) in headers.iter() {
        builder = builder.header(name, value);
    }
    builder.body(body).unwrap()
}

async fn body_string(response: axum::response::Response) -> String {
    let bytes = response.into_body().collect().await.unwrap().to_bytes();
    String::from_utf8(bytes.to_vec()).unwrap()
}

#[tokio::test]
async fn upload_then_download_roundtrip() {
    let app = app(DevVerifier);
    let data = b"hello libfw streaming transfer".repeat(100);

    // Upload (Create mode: no x-libfw-offset).
    let meta = libfw_core::metadata::FileMeta::new("a/b.txt", data.len() as u64, 1_700_000_000);
    let mut headers = auth_header("tok");
    headers.insert(HEADER_FILE_META, HeaderValue::from_str(&encode_file_meta_header(&meta)).unwrap());
    let resp = app
        .clone()
        .oneshot(request("POST", "/file/a/b.txt", headers, Body::from(data.to_vec())))
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::CREATED, "body: {}", body_string(resp).await);

    // Download it back.
    let resp = app
        .oneshot(request("GET", "/file/a/b.txt", auth_header("tok"), Body::empty()))
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let got = body_string(resp).await.into_bytes();
    assert_eq!(got, data);
}

#[tokio::test]
async fn session_upload_writes_chunks_out_of_order_then_commits() {
    let app = app(DevVerifier);
    let data = b"0123456789".to_vec();
    let meta = libfw_core::metadata::FileMeta::new("sess.bin", data.len() as u64, 0);
    let session = "test-sess-1";

    async fn post_chunk(
        app: axum::Router,
        session: &str,
        offset: u64,
        chunk: &[u8],
        final_chunk: bool,
        meta: &libfw_core::metadata::FileMeta,
    ) -> StatusCode {
        let mut headers = auth_header("tok");
        headers
            .insert(HEADER_FILE_META, HeaderValue::from_str(&encode_file_meta_header(meta)).unwrap());
        headers.insert(HEADER_SESSION, HeaderValue::from_str(session).unwrap());
        headers
            .insert(HEADER_OFFSET, HeaderValue::from_str(&offset.to_string()).unwrap());
        if final_chunk {
            headers.insert(HEADER_FINAL, HeaderValue::from_static("1"));
        }
        let resp = app
            .oneshot(request("POST", "/file/sess.bin", headers, Body::from(chunk.to_vec())))
            .await
            .unwrap();
        resp.status()
    }

    // Chunk 0..4 (creates the shared temp).
    assert_eq!(
        post_chunk(app.clone(), session, 0, &data[0..4], false, &meta).await,
        StatusCode::CREATED
    );
    // Chunk 8..10 arrives BEFORE 4..8 → must still land at offset 8.
    assert_eq!(
        post_chunk(app.clone(), session, 8, &data[8..10], false, &meta).await,
        StatusCode::CREATED
    );
    // Chunk 4..8 fills the gap.
    assert_eq!(
        post_chunk(app.clone(), session, 4, &data[4..8], false, &meta).await,
        StatusCode::CREATED
    );
    // Commit: verifies temp size == declared size, then renames into place.
    assert_eq!(
        post_chunk(app.clone(), session, data.len() as u64, &[], true, &meta).await,
        StatusCode::CREATED
    );

    let resp = app
        .oneshot(request("GET", "/file/sess.bin", auth_header("tok"), Body::empty()))
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let got = body_string(resp).await.into_bytes();
    assert_eq!(got, data);
}

#[tokio::test]
async fn session_upload_probe_reports_received_ranges_and_resumes() {
    let app = app(DevVerifier);
    let data = b"0123456789abcdefghij".to_vec(); // 20 bytes
    let meta = libfw_core::metadata::FileMeta::new("resume.bin", data.len() as u64, 0);
    let session = "resume-sess-1";

    // Helper to send a session data chunk.
    async fn post_chunk(
        app: axum::Router,
        session: &str,
        offset: u64,
        chunk: &[u8],
        final_chunk: bool,
        meta: &libfw_core::metadata::FileMeta,
    ) -> StatusCode {
        let mut headers = auth_header("tok");
        headers
            .insert(HEADER_FILE_META, HeaderValue::from_str(&encode_file_meta_header(meta)).unwrap());
        headers.insert(HEADER_SESSION, HeaderValue::from_str(session).unwrap());
        headers
            .insert(HEADER_OFFSET, HeaderValue::from_str(&offset.to_string()).unwrap());
        if final_chunk {
            headers.insert(HEADER_FINAL, HeaderValue::from_static("1"));
        }
        app.oneshot(request("POST", "/file/resume.bin", headers, Body::from(chunk.to_vec())))
            .await
            .unwrap()
            .status()
    }

    // Helper to send a session status probe and return the received ranges.
    async fn probe(
        app: axum::Router,
        session: &str,
        meta: &libfw_core::metadata::FileMeta,
    ) -> Vec<[u64; 2]> {
        let mut headers = auth_header("tok");
        headers
            .insert(HEADER_FILE_META, HeaderValue::from_str(&encode_file_meta_header(meta)).unwrap());
        headers.insert(HEADER_SESSION, HeaderValue::from_str(session).unwrap());
        headers.insert(HEADER_SESSION_STATUS, HeaderValue::from_static("1"));
        let resp = app
            .oneshot(request("POST", "/file/resume.bin", headers, Body::empty()))
            .await
            .unwrap();
        let body = resp.into_body().collect().await.unwrap().to_bytes();
        let v: serde_json::Value = serde_json::from_slice(&body).unwrap();
        v["ranges"]
            .as_array()
            .unwrap()
            .iter()
            .map(|r| {
                let a = r.as_array().unwrap();
                [a[0].as_u64().unwrap(), a[1].as_u64().unwrap()]
            })
            .collect()
    }

    // Fresh session: probe reports nothing received.
    assert!(probe(app.clone(), session, &meta).await.is_empty());

    // Send block 0..8 first.
    assert_eq!(
        post_chunk(app.clone(), session, 0, &data[0..8], false, &meta).await,
        StatusCode::CREATED
    );
    // Send a later block so the file has a gap at [8, 16).
    assert_eq!(
        post_chunk(app.clone(), session, 16, &data[16..20], false, &meta).await,
        StatusCode::CREATED
    );

    // Probe now reports [0,8) and [16,20) — the two received extents.
    let ranges = probe(app.clone(), session, &meta).await;
    assert_eq!(ranges, vec![[0, 8], [16, 20]]);

    // "Resume": fill the missing gap [8,16) with the SAME session id.
    assert_eq!(
        post_chunk(app.clone(), session, 8, &data[8..16], false, &meta).await,
        StatusCode::CREATED
    );

    // Commit; the merged file must be exactly the original data.
    assert_eq!(
        post_chunk(app.clone(), session, data.len() as u64, &[], true, &meta).await,
        StatusCode::CREATED
    );
    let resp = app
        .oneshot(request("GET", "/file/resume.bin", auth_header("tok"), Body::empty()))
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let got = body_string(resp).await.into_bytes();
    assert_eq!(got, data);
}

#[tokio::test]
async fn a_disconnected_session_chunk_keeps_the_partial_for_a_resume() {
    // A page refresh (or a dropped connection / crashed tab) kills the body of
    // an in-flight chunk request. That is a transport event, not invalid data:
    // the blocks already received must survive so the next attempt resumes
    // instead of re-sending the whole file.
    let dir = tempfile::tempdir().unwrap();
    let state = Arc::new(
        ServerState::builder()
            .storage(FsStorage::new(dir.path()))
            .verifier(DevVerifier)
            .validator(PathValidator::new())
            .build(),
    );
    let app = router(state);

    let data = b"0123456789abcdefghij".to_vec(); // 20 bytes
    let meta = libfw_core::metadata::FileMeta::new("kill.bin", data.len() as u64, 0);
    let session = "kill-sess-1";

    fn chunk_headers(
        session: &str,
        offset: u64,
        meta: &libfw_core::metadata::FileMeta,
    ) -> HeaderMap {
        let mut headers = auth_header("tok");
        headers
            .insert(HEADER_FILE_META, HeaderValue::from_str(&encode_file_meta_header(meta)).unwrap());
        headers.insert(HEADER_SESSION, HeaderValue::from_str(session).unwrap());
        headers
            .insert(HEADER_OFFSET, HeaderValue::from_str(&offset.to_string()).unwrap());
        headers
    }

    // Block [0,8) is delivered and acked.
    let resp = app
        .clone()
        .oneshot(request(
            "POST",
            "/file/kill.bin",
            chunk_headers(session, 0, &meta),
            Body::from(data[0..8].to_vec()),
        ))
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::CREATED);

    // The next chunk's body dies mid-transfer (the page went away).
    let body = Body::from_stream(futures::stream::iter(vec![
        Ok::<_, std::io::Error>(bytes::Bytes::copy_from_slice(&data[8..12])),
        Err(std::io::Error::other("client went away")),
    ]));
    let resp = app
        .clone()
        .oneshot(request(
            "POST",
            "/file/kill.bin",
            chunk_headers(session, 8, &meta),
            body,
        ))
        .await
        .unwrap();
    assert!(
        resp.status() == StatusCode::BAD_REQUEST || resp.status().is_server_error(),
        "a truncated body must fail, got {}",
        resp.status()
    );

    // The session temp + sidecar are still there, still reporting block 0..8.
    let temps: Vec<String> = std::fs::read_dir(dir.path())
        .unwrap()
        .filter_map(|e| e.ok())
        .map(|e| e.file_name().to_string_lossy().to_string())
        .filter(|n| n.starts_with(".libfw-sess-"))
        .collect();
    assert!(
        temps.iter().any(|n| n.ends_with("kill.bin")) && temps.iter().any(|n| n.ends_with(".blocks")),
        "the session temp and its sidecar must survive a disconnect: {temps:?}"
    );

    let mut probe_headers = auth_header("tok");
    probe_headers.insert(
        HEADER_FILE_META,
        HeaderValue::from_str(&encode_file_meta_header(&meta)).unwrap(),
    );
    probe_headers.insert(HEADER_SESSION, HeaderValue::from_str(session).unwrap());
    probe_headers.insert(HEADER_SESSION_STATUS, HeaderValue::from_static("1"));
    let resp = app
        .clone()
        .oneshot(request("POST", "/file/kill.bin", probe_headers, Body::empty()))
        .await
        .unwrap();
    let body = resp.into_body().collect().await.unwrap().to_bytes();
    let v: serde_json::Value = serde_json::from_slice(&body).unwrap();
    let ranges: Vec<[u64; 2]> = v["ranges"]
        .as_array()
        .unwrap()
        .iter()
        .map(|r| {
            let a = r.as_array().unwrap();
            [a[0].as_u64().unwrap(), a[1].as_u64().unwrap()]
        })
        .collect();
    assert!(
        ranges.iter().any(|r| r[0] == 0 && r[1] >= 8),
        "probe must still report the acked block (0..8): {ranges:?}"
    );
    assert!(
        ranges.iter().all(|r| r[1] <= data.len() as u64),
        "the reported coverage must stay inside the file: {ranges:?}"
    );

    // …and the resumed upload finishes byte-identically (the tail is re-sent).
    let resp = app
        .clone()
        .oneshot(request(
            "POST",
            "/file/kill.bin",
            chunk_headers(session, 8, &meta),
            Body::from(data[8..].to_vec()),
        ))
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::CREATED);

    let mut final_headers = chunk_headers(session, data.len() as u64, &meta);
    final_headers.insert(HEADER_FINAL, HeaderValue::from_static("1"));
    let resp = app
        .clone()
        .oneshot(request("POST", "/file/kill.bin", final_headers, Body::empty()))
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::CREATED);

    let resp = app
        .oneshot(request("GET", "/file/kill.bin", auth_header("tok"), Body::empty()))
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    assert_eq!(body_string(resp).await.into_bytes(), data);
}

#[tokio::test]
async fn session_upload_rejects_commit_with_wrong_size() {
    let app = app(DevVerifier);
    let data = b"0123456789".to_vec();
    // Declared size is 10 but we only upload 4 bytes.
    let meta = libfw_core::metadata::FileMeta::new("sess2.bin", 10, 0);
    let session = "test-sess-2";

    let mut headers = auth_header("tok");
    headers
        .insert(HEADER_FILE_META, HeaderValue::from_str(&encode_file_meta_header(&meta)).unwrap());
    headers.insert(HEADER_SESSION, HeaderValue::from_str(session).unwrap());
    headers.insert(HEADER_OFFSET, HeaderValue::from_static("0"));
    let resp = app
        .clone()
        .oneshot(request("POST", "/file/sess2.bin", headers, Body::from(data[0..4].to_vec())))
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::CREATED);

    // Commit with declared size 10 but only 4 bytes present → rejected.
    let mut headers = auth_header("tok");
    headers
        .insert(HEADER_FILE_META, HeaderValue::from_str(&encode_file_meta_header(&meta)).unwrap());
    headers.insert(HEADER_SESSION, HeaderValue::from_str(session).unwrap());
    headers.insert(HEADER_OFFSET, HeaderValue::from_static("10"));
    headers.insert(HEADER_FINAL, HeaderValue::from_static("1"));
    let resp = app
        .clone()
        .oneshot(request("POST", "/file/sess2.bin", headers, Body::empty()))
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::BAD_REQUEST);

    // The file must not exist (aborted commit leaves nothing committed).
    let resp = app
        .oneshot(request("GET", "/file/sess2.bin", auth_header("tok"), Body::empty()))
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn session_commit_rejects_sparse_hole_in_middle() {
    let app = app(DevVerifier);
    let data = b"0123456789".to_vec(); // 10 bytes
    let meta = libfw_core::metadata::FileMeta::new("sess-hole.bin", 10, 0);
    let session = "sess-hole";

    // Send [0,4) and [8,10), leaving a zero-filled gap at [4,8). The temp
    // file's length is 10 (the 8..10 write extends it), so a length-only
    // commit check would wrongly accept the gap — the coverage check must
    // reject it.
    let mut headers = auth_header("tok");
    headers
        .insert(HEADER_FILE_META, HeaderValue::from_str(&encode_file_meta_header(&meta)).unwrap());
    headers.insert(HEADER_SESSION, HeaderValue::from_str(session).unwrap());
    headers.insert(HEADER_OFFSET, HeaderValue::from_static("0"));
    let resp = app
        .clone()
        .oneshot(request("POST", "/file/sess-hole.bin", headers, Body::from(data[0..4].to_vec())))
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::CREATED);

    let mut headers = auth_header("tok");
    headers
        .insert(HEADER_FILE_META, HeaderValue::from_str(&encode_file_meta_header(&meta)).unwrap());
    headers.insert(HEADER_SESSION, HeaderValue::from_str(session).unwrap());
    headers.insert(HEADER_OFFSET, HeaderValue::from_static("8"));
    let resp = app
        .clone()
        .oneshot(request("POST", "/file/sess-hole.bin", headers, Body::from(data[8..10].to_vec())))
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::CREATED);

    // Commit: only 6 of 10 bytes are covered → rejected.
    let mut headers = auth_header("tok");
    headers
        .insert(HEADER_FILE_META, HeaderValue::from_str(&encode_file_meta_header(&meta)).unwrap());
    headers.insert(HEADER_SESSION, HeaderValue::from_str(session).unwrap());
    headers.insert(HEADER_OFFSET, HeaderValue::from_static("10"));
    headers.insert(HEADER_FINAL, HeaderValue::from_static("1"));
    let resp = app
        .clone()
        .oneshot(request("POST", "/file/sess-hole.bin", headers, Body::empty()))
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::BAD_REQUEST);

    // Nothing may be committed.
    let resp = app
        .oneshot(request("GET", "/file/sess-hole.bin", auth_header("tok"), Body::empty()))
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn session_probe_overwrites_existing_target() {
    let app = app(DevVerifier);
    let data = b"0123456789".to_vec();
    let meta = libfw_core::metadata::FileMeta::new("sess3.bin", data.len() as u64, 0);
    let session = "probe-overwrite-sess";

    // First commit an initial version of the file.
    let mut headers = auth_header("tok");
    headers
        .insert(HEADER_FILE_META, HeaderValue::from_str(&encode_file_meta_header(&meta)).unwrap());
    headers.insert(HEADER_SESSION, HeaderValue::from_str(session).unwrap());
    headers.insert(HEADER_OFFSET, HeaderValue::from_static("0"));
    headers.insert(HEADER_FINAL, HeaderValue::from_static("1"));
    let resp = app
        .clone()
        .oneshot(request("POST", "/file/sess3.bin", headers, Body::from(data.clone())))
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::CREATED);

    // A probe for a NEW session over the SAME target must not 409 (probe uses
    // Overwrite mode, so it opens a fresh temp rather than rejecting on the
    // existing committed file).
    let mut headers = auth_header("tok");
    headers
        .insert(HEADER_FILE_META, HeaderValue::from_str(&encode_file_meta_header(&meta)).unwrap());
    headers.insert(HEADER_SESSION, HeaderValue::from_str("probe-overwrite-sess-2").unwrap());
    headers.insert(HEADER_SESSION_STATUS, HeaderValue::from_static("1"));
    headers.insert(HEADER_OFFSET, HeaderValue::from_static("0"));
    let resp = app
        .oneshot(request("POST", "/file/sess3.bin", headers, Body::empty()))
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let body = resp.into_body().collect().await.unwrap().to_bytes();
    assert_eq!(String::from_utf8_lossy(&body), r#"{"ranges":[]}"#);
}

#[tokio::test]
async fn range_requests_return_206() {
    let app = app(DevVerifier);
    let data = b"0123456789".to_vec();
    let meta = libfw_core::metadata::FileMeta::new("r.bin", 10, 0);
    let mut headers = auth_header("tok");
    headers.insert(HEADER_FILE_META, HeaderValue::from_str(&encode_file_meta_header(&meta)).unwrap());
    app.clone()
        .oneshot(request("POST", "/file/r.bin", headers, Body::from(data.clone())))
        .await
        .unwrap();

    let mut headers = auth_header("tok");
    headers.insert(header::RANGE, HeaderValue::from_static("bytes=2-5"));
    let resp = app
        .oneshot(request("GET", "/file/r.bin", headers, Body::empty()))
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::PARTIAL_CONTENT);
    assert_eq!(resp.headers().get(header::CONTENT_RANGE).unwrap(), "bytes 2-5/10");
    assert_eq!(resp.headers().get(header::ACCEPT_RANGES).unwrap(), "bytes");
    let got = body_string(resp).await.into_bytes();
    assert_eq!(got, b"2345");
}

#[tokio::test]
async fn head_returns_etag_and_content_length() {
    let app = app(DevVerifier);
    let data = b"head metadata payload".to_vec();
    let meta = libfw_core::metadata::FileMeta::new("h.bin", data.len() as u64, 0);
    let mut headers = auth_header("tok");
    headers
        .insert(HEADER_FILE_META, HeaderValue::from_str(&encode_file_meta_header(&meta)).unwrap());
    app.clone()
        .oneshot(request("POST", "/file/h.bin", headers, Body::from(data.clone())))
        .await
        .unwrap();

    // HEAD is the tus-style metadata probe the client relies on to plan
    // parallel range downloads and to validate the persisted resume offset:
    // it must expose the authoritative size + etag and carry no body.
    let resp = app
        .clone()
        .oneshot(request("HEAD", "/file/h.bin", auth_header("tok"), Body::empty()))
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    assert_eq!(
        resp.headers().get(header::CONTENT_LENGTH).unwrap(),
        data.len().to_string().as_str()
    );
    assert!(resp.headers().get(header::ETAG).is_some());
    assert_eq!(resp.headers().get(header::ACCEPT_RANGES).unwrap(), "bytes");
    let body = resp.into_body().collect().await.unwrap().to_bytes();
    assert!(body.is_empty());

    // HEAD on a missing file → 404 (client surfaces it as an error).
    let resp = app
        .oneshot(request("HEAD", "/file/missing.bin", auth_header("tok"), Body::empty()))
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn if_none_match_returns_304() {
    let app = app(DevVerifier);
    let meta = libfw_core::metadata::FileMeta::new("e.txt", 3, 0);
    let mut headers = auth_header("tok");
    headers.insert(HEADER_FILE_META, HeaderValue::from_str(&encode_file_meta_header(&meta)).unwrap());
    let upload = app
        .clone()
        .oneshot(request("POST", "/file/e.txt", headers, Body::from(b"abc".to_vec())))
        .await
        .unwrap();
    assert_eq!(upload.status(), StatusCode::CREATED);

    // The server computes its own ETag from the real file (size + mtime);
    // use that for the conditional request.
    let upload_json: serde_json::Value =
        serde_json::from_str(&body_string(upload).await).expect("upload response is JSON");
    let etag = upload_json["file"]["etag"].as_str().expect("etag present").to_string();

    let mut headers = auth_header("tok");
    headers.insert(header::IF_NONE_MATCH, HeaderValue::from_str(&etag).unwrap());
    let resp = app
        .oneshot(request("GET", "/file/e.txt", headers, Body::empty()))
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::NOT_MODIFIED);
}

#[tokio::test]
async fn missing_token_is_401() {
    let app = app(DevVerifier);
    let resp = app
        .oneshot(request("GET", "/file/x.txt", HeaderMap::new(), Body::empty()))
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::UNAUTHORIZED);
}

#[tokio::test]
async fn restricted_path_is_403() {
    let app = app(RestrictedVerifier);
    // Read allowed under /public/, denied elsewhere.
    let resp = app
        .clone()
        .oneshot(request("GET", "/file/private/secret.txt", auth_header("tok"), Body::empty()))
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::FORBIDDEN);

    // Write always denied (Read-only token).
    let resp = app
        .oneshot(request("POST", "/file/public/x.txt", auth_header("tok"), Body::from(b"x".to_vec())))
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::FORBIDDEN);
}

#[tokio::test]
async fn upload_then_list_dir() {
    let app = app(DevVerifier);
    let meta = libfw_core::metadata::FileMeta::new("sub/f.txt", 2, 0);
    let mut headers = auth_header("tok");
    headers.insert(HEADER_FILE_META, HeaderValue::from_str(&encode_file_meta_header(&meta)).unwrap());
    app.clone()
        .oneshot(request("POST", "/file/sub/f.txt", headers, Body::from(b"hi".to_vec())))
        .await
        .unwrap();

    let resp = app
        .oneshot(request("GET", "/dir/sub", auth_header("tok"), Body::empty()))
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let body = body_string(resp).await;
    assert!(body.contains("f.txt"), "listing: {body}");
}

#[tokio::test]
async fn compressed_upload_and_download_roundtrip() {
    let app = app(DevVerifier);
    let data: Vec<u8> = (0..200_000u32).map(|i| (i % 251) as u8).collect();

    // Upload compressed: one zstd frame for the whole body.
    let mut enc = compressor(CompressionFormat::Zrip).unwrap();
    let mut payload = Vec::new();
    enc.compress(&data, &mut payload).unwrap();
    enc.finish(&mut payload).unwrap();

    let meta = libfw_core::metadata::FileMeta::new("c.bin", data.len() as u64, 0);
    let mut headers = auth_header("tok");
    headers.insert(HEADER_FILE_META, HeaderValue::from_str(&encode_file_meta_header(&meta)).unwrap());
    headers.insert(HEADER_COMPRESS, HeaderValue::from_static("zrip"));
    let resp = app
        .clone()
        .oneshot(request("POST", "/file/c.bin", headers, Body::from(payload)))
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::CREATED);

    // Download with Accept-Encoding: zrip and decompress the response.
    let mut headers = auth_header("tok");
    headers.insert(header::ACCEPT_ENCODING, HeaderValue::from_static("zrip"));
    let resp = app
        .oneshot(request("GET", "/file/c.bin", headers, Body::empty()))
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    assert_eq!(resp.headers().get(HEADER_COMPRESS).unwrap(), "zrip");
    let compressed = resp.into_body().collect().await.unwrap().to_bytes();
    let mut dec = decompressor(CompressionFormat::Zrip);
    let mut plain = Vec::new();
    dec.decompress(&compressed, &mut plain).unwrap();
    dec.finish(&mut plain).unwrap();
    assert_eq!(plain, data);
}

#[tokio::test]
async fn browser_zstd_accept_encoding_does_not_trigger_zrip() {
    // A browser offers `Accept-Encoding: gzip, deflate, br, zstd`
    // automatically, and none of those tokens ask for libfw's private zrip
    // wire format — the response must stay identity, which a plain browser
    // `fetch` reads verbatim.
    let app = app(DevVerifier);
    let data = b"plain text body".to_vec();
    let meta = libfw_core::metadata::FileMeta::new("z.bin", data.len() as u64, 0);
    let mut headers = auth_header("tok");
    headers.insert(HEADER_FILE_META, HeaderValue::from_str(&encode_file_meta_header(&meta)).unwrap());
    app.clone()
        .oneshot(request("POST", "/file/z.bin", headers, Body::from(data.clone())))
        .await
        .unwrap();

    let mut headers = auth_header("tok");
    headers.insert(
        header::ACCEPT_ENCODING,
        HeaderValue::from_static("gzip, deflate, br, zstd"),
    );
    let resp = app
        .oneshot(request("GET", "/file/z.bin", headers, Body::empty()))
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    // No zrip — a plain consumer can read the body verbatim.
    assert_eq!(resp.headers().get(HEADER_COMPRESS).unwrap(), "identity");
    let got = body_string(resp).await.into_bytes();
    assert_eq!(got, data);
}

#[tokio::test]
async fn resume_upload_at_offset() {
    let app = app(DevVerifier);
    let meta = libfw_core::metadata::FileMeta::new("res.txt", 6, 0);

    // First chunk: offset 0 → overwrite mode.
    let mut headers = auth_header("tok");
    headers.insert(HEADER_FILE_META, HeaderValue::from_str(&encode_file_meta_header(&meta)).unwrap());
    headers.insert(HEADER_OFFSET, HeaderValue::from_static("0"));
    app.clone()
        .oneshot(request("POST", "/file/res.txt", headers.clone(), Body::from(b"ABCD".to_vec())))
        .await
        .unwrap();

    // Second chunk: offset 4 → resume mode appends.
    headers.insert(HEADER_OFFSET, HeaderValue::from_static("4"));
    let resp = app
        .clone()
        .oneshot(request("POST", "/file/res.txt", headers, Body::from(b"EF".to_vec())))
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::CREATED);

    let resp = app
        .oneshot(request("GET", "/file/res.txt", auth_header("tok"), Body::empty()))
        .await
        .unwrap();
    assert_eq!(body_string(resp).await, "ABCDEF");
}

#[tokio::test]
async fn final_chunk_mismatched_size_is_rejected() {
    let app = app(DevVerifier);

    // Declare a 4-byte file but send a 3-byte body marked as the FINAL
    // chunk → the size check on the final request must reject (400) and
    // nothing may be committed.
    let meta = libfw_core::metadata::FileMeta::new("final.txt", 4, 0);
    let mut headers = auth_header("tok");
    headers.insert(
        HEADER_FILE_META,
        HeaderValue::from_str(&encode_file_meta_header(&meta)).unwrap(),
    );
    headers.insert(HEADER_OFFSET, HeaderValue::from_static("0"));
    headers.insert(HEADER_FINAL, HeaderValue::from_static("1"));
    let resp = app
        .clone()
        .oneshot(request(
            "POST",
            "/file/final.txt",
            headers,
            Body::from(b"abc".to_vec()),
        ))
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::BAD_REQUEST);

    let resp = app
        .oneshot(request("GET", "/file/final.txt", auth_header("tok"), Body::empty()))
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn final_chunk_matching_size_is_accepted() {
    let app = app(DevVerifier);
    let meta = libfw_core::metadata::FileMeta::new("ok.txt", 4, 0);
    let mut headers = auth_header("tok");
    headers.insert(
        HEADER_FILE_META,
        HeaderValue::from_str(&encode_file_meta_header(&meta)).unwrap(),
    );
    headers.insert(HEADER_OFFSET, HeaderValue::from_static("0"));
    headers.insert(HEADER_FINAL, HeaderValue::from_static("1"));
    let resp = app
        .clone()
        .oneshot(request("POST", "/file/ok.txt", headers, Body::from(b"abcd".to_vec())))
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::CREATED);

    let resp = app
        .oneshot(request("GET", "/file/ok.txt", auth_header("tok"), Body::empty()))
        .await
        .unwrap();
    assert_eq!(body_string(resp).await, "abcd");
}

#[tokio::test]
async fn bad_resume_offset_is_412() {
    let app = app(DevVerifier);
    let meta = libfw_core::metadata::FileMeta::new("bad.txt", 4, 0);
    let mut headers = auth_header("tok");
    headers.insert(HEADER_FILE_META, HeaderValue::from_str(&encode_file_meta_header(&meta)).unwrap());
    app.clone()
        .oneshot(request("POST", "/file/bad.txt", headers.clone(), Body::from(b"ABCD".to_vec())))
        .await
        .unwrap();

    // Resume at a wrong offset must fail with 412 so the client resets.
    headers.insert(HEADER_OFFSET, HeaderValue::from_static("9"));
    let resp = app
        .oneshot(request("POST", "/file/bad.txt", headers, Body::from(b"X".to_vec())))
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::PRECONDITION_FAILED);
}

#[tokio::test]
async fn unsatisfiable_range_is_416() {
    let app = app(DevVerifier);
    let meta = libfw_core::metadata::FileMeta::new("s.bin", 5, 0);
    let mut headers = auth_header("tok");
    headers.insert(HEADER_FILE_META, HeaderValue::from_str(&encode_file_meta_header(&meta)).unwrap());
    app.clone()
        .oneshot(request("POST", "/file/s.bin", headers, Body::from(b"12345".to_vec())))
        .await
        .unwrap();

    let mut headers = auth_header("tok");
    headers.insert(header::RANGE, HeaderValue::from_static("bytes=100-"));
    let resp = app
        .oneshot(request("GET", "/file/s.bin", headers, Body::empty()))
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::RANGE_NOT_SATISFIABLE);
    assert_eq!(resp.headers().get(header::CONTENT_RANGE).unwrap(), "bytes */5");
}

#[tokio::test]
async fn path_traversal_is_rejected() {
    let app = app(DevVerifier);
    let resp = app
        .oneshot(request("GET", "/file/../secret", auth_header("tok"), Body::empty()))
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::BAD_REQUEST);
}

#[tokio::test]
async fn duplicate_upload_without_offset_conflicts() {
    let app = app(DevVerifier);
    let meta = libfw_core::metadata::FileMeta::new("dup.txt", 1, 0);
    let mut headers = auth_header("tok");
    headers.insert(HEADER_FILE_META, HeaderValue::from_str(&encode_file_meta_header(&meta)).unwrap());
    app.clone()
        .oneshot(request("POST", "/file/dup.txt", headers.clone(), Body::from(b"a".to_vec())))
        .await
        .unwrap();

    // Second Create-mode upload (no offset) → 409 Conflict.
    let resp = app
        .oneshot(request("POST", "/file/dup.txt", headers, Body::from(b"b".to_vec())))
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::CONFLICT);
}

#[tokio::test]
async fn upload_exceeding_declared_size_is_rejected_and_not_committed() {
    let app = app(DevVerifier);
    // Declare a 2-byte file but send 5 bytes → must be rejected (400) and
    // leave no partial target on disk.
    let meta = libfw_core::metadata::FileMeta::new("oversize.txt", 2, 0);
    let mut headers = auth_header("tok");
    headers.insert(HEADER_FILE_META, HeaderValue::from_str(&encode_file_meta_header(&meta)).unwrap());
    let resp = app
        .clone()
        .oneshot(request("POST", "/file/oversize.txt", headers, Body::from(b"12345".to_vec())))
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::BAD_REQUEST);

    let resp = app
        .oneshot(request("GET", "/file/oversize.txt", auth_header("tok"), Body::empty()))
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn wrong_protocol_version_is_426() {
    let app = app(DevVerifier);
    let mut headers = auth_header("tok");
    headers.insert(
        libfw_core::HEADER_PROTOCOL,
        HeaderValue::from_static("libfw/999"),
    );
    let resp = app
        .oneshot(request("GET", "/file/x.txt", headers, Body::empty()))
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::UPGRADE_REQUIRED);
}

#[tokio::test]
async fn matching_protocol_version_is_accepted() {
    let app = app(DevVerifier);
    let mut headers = auth_header("tok");
    headers.insert(
        libfw_core::HEADER_PROTOCOL,
        HeaderValue::from_static("libfw/1"),
    );
    // Auth + protocol pass; a missing file then yields 404 (not 426/401/403).
    let resp = app
        .oneshot(request("GET", "/file/missing.txt", headers, Body::empty()))
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn absent_protocol_header_is_tolerated() {
    let app = app(DevVerifier);
    // Raw clients that don't advertise a version still work.
    let resp = app
        .oneshot(request("GET", "/file/missing.txt", auth_header("tok"), Body::empty()))
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn root_listing_is_reachable_via_dir() {
    let app = app(DevVerifier);
    let meta = libfw_core::metadata::FileMeta::new("root.txt", 2, 0);
    let mut headers = auth_header("tok");
    headers.insert(HEADER_FILE_META, HeaderValue::from_str(&encode_file_meta_header(&meta)).unwrap());
    app.clone()
        .oneshot(request("POST", "/file/root.txt", headers, Body::from(b"hi".to_vec())))
        .await
        .unwrap();

    // The wildcard route `/dir/{*path}` does not match bare `/dir`, so the
    // root listing must be served explicitly (the WASM client uses `/dir`).
    let resp = app
        .oneshot(request("GET", "/dir", auth_header("tok"), Body::empty()))
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let body = body_string(resp).await;
    assert!(body.contains("root.txt"), "root listing: {body}");
}

#[tokio::test]
async fn listing_missing_dir_is_404_not_500() {
    let app = app(DevVerifier);
    let resp = app
        .oneshot(request("GET", "/dir/does-not-exist", auth_header("tok"), Body::empty()))
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn bearer_auth_is_case_insensitive_and_401_includes_www_authenticate() {
    let app = app(DevVerifier);

    // Lowercase `bearer` scheme succeeds.
    let mut headers = HeaderMap::new();
    headers.insert(header::AUTHORIZATION, HeaderValue::from_static("bearer tok"));
    let resp = app
        .clone()
        .oneshot(request("GET", "/file/missing.txt", headers, Body::empty()))
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::NOT_FOUND);

    // Empty token after `Bearer ` → 401 with `WWW-Authenticate: Bearer`.
    let mut empty_headers = HeaderMap::new();
    empty_headers.insert(header::AUTHORIZATION, HeaderValue::from_static("Bearer   "));
    let resp = app
        .oneshot(request("GET", "/file/missing.txt", empty_headers, Body::empty()))
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::UNAUTHORIZED);
    assert_eq!(
        resp.headers().get(header::WWW_AUTHENTICATE).unwrap(),
        "Bearer"
    );
}

#[tokio::test]
async fn download_negotiates_x_libfw_accept_compress_and_sets_vary_and_cache_control() {
    let app = app(DevVerifier);
    let payload = b"hello proxy-safe compression ".repeat(100);
    let meta = libfw_core::metadata::FileMeta::new("proxy.bin", payload.len() as u64, 0);
    let mut up_headers = auth_header("tok");
    up_headers.insert(
        HEADER_FILE_META,
        HeaderValue::from_str(&encode_file_meta_header(&meta)).unwrap(),
    );
    let resp = app
        .clone()
        .oneshot(request("POST", "/file/proxy.bin", up_headers, Body::from(payload.clone())))
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::CREATED);

    // Request with `x-libfw-accept-compress: zrip` (without Accept-Encoding).
    let mut dl_headers = auth_header("tok");
    dl_headers.insert(
        libfw_server::HEADER_ACCEPT_COMPRESS,
        HeaderValue::from_static("zrip"),
    );
    let resp = app
        .clone()
        .oneshot(request("GET", "/file/proxy.bin", dl_headers, Body::empty()))
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    assert_eq!(resp.headers().get(HEADER_COMPRESS).unwrap(), "zrip");
    assert_eq!(
        resp.headers().get(header::CACHE_CONTROL).unwrap(),
        "no-transform"
    );
    let vary = resp.headers().get(header::VARY).unwrap().to_str().unwrap();
    assert!(vary.contains("Accept-Encoding") && vary.contains("x-libfw-accept-compress"));
    let etag = resp.headers().get(header::ETAG).unwrap().to_str().unwrap().to_string();

    // 304 Not Modified must include ETag and Vary (RFC 9110 §15.4.5).
    let mut inm_headers = auth_header("tok");
    inm_headers.insert(header::IF_NONE_MATCH, HeaderValue::from_str(&etag).unwrap());
    let resp304 = app
        .oneshot(request("GET", "/file/proxy.bin", inm_headers, Body::empty()))
        .await
        .unwrap();
    assert_eq!(resp304.status(), StatusCode::NOT_MODIFIED);
    assert_eq!(resp304.headers().get(header::ETAG).unwrap(), &etag);
    assert!(resp304.headers().get(header::VARY).is_some());
}

#[tokio::test]
async fn oversized_session_id_returns_400() {
    let app = app(DevVerifier);
    let meta = libfw_core::metadata::FileMeta::new("s.txt", 4, 0);
    let mut headers = auth_header("tok");
    headers.insert(
        HEADER_FILE_META,
        HeaderValue::from_str(&encode_file_meta_header(&meta)).unwrap(),
    );
    headers.insert(
        HEADER_SESSION,
        HeaderValue::from_str(&"x".repeat(129)).unwrap(),
    );
    let resp = app
        .oneshot(request("POST", "/file/s.txt", headers, Body::from(b"1234".to_vec())))
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::BAD_REQUEST);
}

#[tokio::test]
async fn highly_compressible_20mib_upload_succeeds_without_per_call_limit_rejection() {
    use libfw_core::compress::{CompressionFormat, MAX_FRAME_OUTPUT, compressor};

    let app = app(DevVerifier);
    // 20 MiB of zeros (10 x 2 MiB frames) compresses to a few KiB in one HTTP chunk.
    let total_size = 10 * MAX_FRAME_OUTPUT;
    let zeros = vec![0u8; MAX_FRAME_OUTPUT];
    let mut compressed = Vec::new();
    for _ in 0..10 {
        let mut c = compressor(CompressionFormat::Zrip).unwrap();
        c.compress(&zeros, &mut compressed).unwrap();
        c.finish(&mut compressed).unwrap();
    }
    assert!(compressed.len() < 64 * 1024);

    let meta = libfw_core::metadata::FileMeta::new("zeros20m.bin", total_size as u64, 0);
    let mut headers = auth_header("tok");
    headers.insert(
        HEADER_FILE_META,
        HeaderValue::from_str(&encode_file_meta_header(&meta)).unwrap(),
    );
    headers.insert(HEADER_COMPRESS, HeaderValue::from_static("zrip"));
    headers.insert(HEADER_FINAL, HeaderValue::from_static("1"));

    let resp = app
        .oneshot(request("POST", "/file/zeros20m.bin", headers, Body::from(compressed)))
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::CREATED);
}
