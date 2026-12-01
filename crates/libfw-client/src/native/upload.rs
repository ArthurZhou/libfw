//! Native single-file upload: the tus-style *session* protocol with
//! probe-based resume, pipelined chunks and zrip compression.
//!
//! Mirrors the browser engine's `upload.rs`: the server is the source of
//! truth (a probe reports which byte ranges it already holds), only the
//! missing blocks are re-sent, each block is a positional write into a shared
//! per-session temp, and a final commit validates coverage before atomically
//! renaming it into place.

use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, UNIX_EPOCH};

use futures::StreamExt;
use libfw_core::metadata::{encode_file_meta_header, FileMeta};
use libfw_core::{
    HEADER_COMPRESS, HEADER_FILE_META, HEADER_FINAL, HEADER_OFFSET, HEADER_SESSION,
    HEADER_SESSION_STATUS,
};
use reqwest::StatusCode;
use serde::Deserialize;
use tokio::io::{AsyncReadExt, AsyncSeekExt};

use super::{
    compress_chunk, response_retry_after_ms, session_id_for, validate_relative, NativeClient,
    NativeEvent,
};
use crate::plan::{is_fully_covered, FileEntry};
use crate::tune::{CompressLevel, TransferKind, LEVEL_SAMPLE_SIZE};
use crate::upload::{covered_bytes, next_missing_blocks};
use crate::LibfwError;

/// File metadata for a local file being uploaded as `remote`.
async fn local_meta(local: &Path, remote: &str) -> Result<FileMeta, LibfwError> {
    let meta = tokio::fs::metadata(local)
        .await
        .map_err(|e| LibfwError::Storage(format!("stat {}: {e}", local.display())))?;
    if !meta.is_file() {
        return Err(LibfwError::Storage(format!(
            "{} is not a regular file",
            local.display()
        )));
    }
    let mtime = meta
        .modified()
        .ok()
        .and_then(|t| t.duration_since(UNIX_EPOCH).ok())
        .map(|d| d.as_secs())
        .unwrap_or(0);
    Ok(FileMeta::new(remote, meta.len(), mtime))
}

/// Read `len` bytes at `start` from `path` (each concurrent block opens its
/// own handle so reads never interleave).
async fn read_slice(path: &Path, start: u64, len: u64) -> Result<Vec<u8>, LibfwError> {
    let mut file = tokio::fs::File::open(path)
        .await
        .map_err(|e| LibfwError::Storage(format!("open {}: {e}", path.display())))?;
    file.seek(std::io::SeekFrom::Start(start))
        .await
        .map_err(|e| LibfwError::Storage(format!("seek: {e}")))?;
    let mut buf = vec![0u8; len as usize];
    file.read_exact(&mut buf)
        .await
        .map_err(|e| LibfwError::Storage(format!("read {} bytes at {start}: {e}", len)))?;
    Ok(buf)
}

impl NativeClient {
    /// Upload `local` to the virtual path `remote`.
    ///
    /// Returns the uncompressed file bytes sent **by this run** (0 when the
    /// server already held the whole file). Resumes automatically from the
    /// server's received-range report.
    pub async fn upload_file(&self, local: &Path, remote: &str) -> Result<u64, LibfwError> {
        validate_relative(remote)?;
        let _ = self.prepare_transfer(TransferKind::Upload).await?;
        let counter = AtomicU64::new(0);
        let outcome = self
            .upload_file_with_counter(local, remote, &counter, None)
            .await;
        self.finish_transfer(outcome.is_ok());
        outcome
    }

    /// Upload one file using a caller-supplied cumulative byte counter
    /// (shared across concurrent files in `upload_files`).
    pub(super) async fn upload_file_with_counter(
        &self,
        local: &Path,
        remote: &str,
        shared_done: &AtomicU64,
        folder_total: Option<u64>,
    ) -> Result<u64, LibfwError> {
        validate_relative(remote)?;
        let meta = local_meta(local, remote).await?;
        let entry = FileEntry {
            path: remote.to_string(),
            size: meta.size,
            mtime: meta.mtime,
        };
        let session = session_id_for(&meta);
        let compress = self.config().compress;

        self.emit(NativeEvent::FileStart {
            path: remote.to_string(),
            size: meta.size,
        });

        let caps = self.capabilities().unwrap_or_default();
        let sample = if compress && self.config().compress_level == CompressLevel::Auto {
            let len = meta.size.min(LEVEL_SAMPLE_SIZE as u64);
            if len == 0 {
                None
            } else {
                read_slice(local, 0, len).await.ok()
            }
        } else {
            None
        };
        let mbps = self.with_tune(|t| t.stats().mbps).unwrap_or(0.0);
        let level = self.upload_level(&caps, sample.as_deref(), mbps);

        let sent = self
            .upload_session(
                local,
                &entry,
                &meta,
                &session,
                compress,
                level,
                shared_done,
                folder_total,
            )
            .await?;

        self.emit(NativeEvent::FileDone {
            path: remote.to_string(),
            bytes: sent,
        });
        Ok(sent)
    }

    /// Drive one file's session upload to completion.
    #[allow(clippy::too_many_arguments)]
    async fn upload_session(
        &self,
        local: &Path,
        entry: &FileEntry,
        meta: &FileMeta,
        session: &str,
        compress: bool,
        level: i32,
        shared_done: &AtomicU64,
        folder_total: Option<u64>,
    ) -> Result<u64, LibfwError> {
        let size = meta.size;
        let total = folder_total.unwrap_or(size);
        let mut sent = 0u64;
        let mut rounds = 0u32;
        let mut first_error: Option<LibfwError> = None;

        let mut received = self.probe_session(meta, session).await?;
        let covered = covered_bytes(&received).min(size);
        if covered > 0 {
            self.log(format!(
                "upload `{}`: server already holds {covered} of {size} bytes; resuming",
                entry.path
            ));
            let cumulative = shared_done
                .fetch_add(covered, Ordering::Relaxed)
                .saturating_add(covered);
            self.emit(NativeEvent::Progress {
                done: if total > 0 {
                    cumulative.min(total)
                } else {
                    cumulative
                },
                total,
            });
        }

        loop {
            if rounds > 0 {
                received = self.probe_session(meta, session).await?;
            }

            if is_fully_covered(size, &received) {
                match self.commit(meta, session).await {
                    Ok(()) => {
                        self.tune_tick(shared_done.load(Ordering::Relaxed), None, false);
                        return Ok(sent);
                    }
                    Err(e) => {
                        if matches!(
                            e,
                            LibfwError::Http {
                                status: 401 | 403 | 404 | 413 | 426,
                                ..
                            }
                        ) || rounds >= self.config().max_retries
                        {
                            return Err(e);
                        }
                        rounds += 1;
                        self.log(format!(
                            "commit failed for `{}`; re-verifying server state: {e}",
                            entry.path
                        ));
                        first_error.get_or_insert(e);
                        continue;
                    }
                }
            }

            let mut cursor = 0u64;
            let mut round_errors = 0u32;
            while cursor < size {
                let window = self
                    .with_tune(|t| t.params().upload_window.max(1))
                    .unwrap_or(self.config().upload_window.max(1));
                let chunk_now = self
                    .with_tune(|t| t.params().chunk_size.max(1))
                    .unwrap_or(self.config().chunk_size.max(1));
                let batch = next_missing_blocks(entry, chunk_now, &received, &mut cursor, window);
                if batch.is_empty() {
                    continue;
                }

                let local_owned = local.to_path_buf();
                let meta_owned = meta.clone();
                let session_owned = session.to_string();
                let mut stream = futures::stream::iter(batch.into_iter().map(|(start, end)| {
                    let local = local_owned.clone();
                    let meta = meta_owned.clone();
                    let session = session_owned.clone();
                    async move {
                        (
                            start,
                            self.post_block(&local, &meta, &session, start, end, compress, level)
                                .await,
                        )
                    }
                }))
                .buffer_unordered(window);

                while let Some((start, result)) = stream.next().await {
                    match result {
                        Ok(uncompressed_len) => {
                            sent = sent.saturating_add(uncompressed_len);
                            let cumulative = shared_done
                                .fetch_add(uncompressed_len, Ordering::Relaxed)
                                .saturating_add(uncompressed_len);
                            self.emit(NativeEvent::Progress {
                                done: if total > 0 {
                                    cumulative.min(total)
                                } else {
                                    cumulative
                                },
                                total,
                            });
                            self.tune_tick(cumulative, None, false);
                        }
                        Err(e) => {
                            round_errors += 1;
                            self.log(format!("block at {start} of `{}` failed: {e}", entry.path));
                            first_error.get_or_insert(e);
                        }
                    }
                }
            }

            match self.commit(meta, session).await {
                Ok(()) => {
                    self.tune_tick(
                        shared_done.load(Ordering::Relaxed),
                        None,
                        round_errors > 0,
                    );
                    return Ok(sent);
                }
                Err(e) => {
                    if matches!(
                        e,
                        LibfwError::Http {
                            status: 401 | 403 | 404 | 413 | 426,
                            ..
                        }
                    ) {
                        return Err(e);
                    }
                    rounds += 1;
                    if rounds > self.config().max_retries {
                        let received = self.probe_session(meta, session).await?;
                        if is_fully_covered(size, &received) {
                            self.commit(meta, session).await?;
                            return Ok(sent);
                        }
                        return Err(first_error.unwrap_or_else(|| {
                            LibfwError::Protocol(format!(
                                "upload of `{}` did not converge after {rounds} rounds",
                                entry.path
                            ))
                        }));
                    }
                    self.log(format!(
                        "commit failed for `{}`; re-verifying server state: {e}",
                        entry.path
                    ));
                    first_error.get_or_insert(e);
                }
            }

            self.tune_tick(
                shared_done.load(Ordering::Relaxed),
                None,
                round_errors > 0,
            );
        }
    }

    /// Probe the server for the ranges a session already holds, retrying
    /// transient failures with jittered backoff.
    async fn probe_session(
        &self,
        meta: &FileMeta,
        session: &str,
    ) -> Result<Vec<(u64, u64)>, LibfwError> {
        let url = self.file_url(&meta.path);
        let mut attempt = 0u32;
        loop {
            let res = async {
                let resp = self
                    .http()
                    .post(&url)
                    .headers(self.headers(false, None))
                    .header(HEADER_OFFSET, "0")
                    .header(HEADER_FILE_META, encode_file_meta_header(meta))
                    .header(HEADER_SESSION, session)
                    .header(HEADER_SESSION_STATUS, "1")
                    .send()
                    .await
                    .map_err(|e| (LibfwError::Network(e.to_string()), None))?;
                let status = resp.status().as_u16();
                if status != 200 && status != 201 {
                    let ra = response_retry_after_ms(&resp);
                    return Err((LibfwError::Http { status, url: url.clone() }, ra));
                }
                let body = resp
                    .bytes()
                    .await
                    .map_err(|e| (LibfwError::Network(e.to_string()), None))?;
                #[derive(Deserialize)]
                struct Ranges {
                    #[serde(default)]
                    ranges: Vec<[u64; 2]>,
                }
                let parsed: Ranges = serde_json::from_slice(&body)
                    .map_err(|e| (LibfwError::Protocol(format!("bad session-status JSON: {e}")), None))?;
                Ok(parsed
                    .ranges
                    .into_iter()
                    .map(|[s, e]| (s, e.max(s)))
                    .collect())
            }
            .await;
            match res {
                Ok(ranges) => return Ok(ranges),
                Err((e, retry_after)) => {
                    if !e.is_retryable() || attempt >= self.config().max_retries {
                        return Err(e);
                    }
                    let delay = self.retry_delay(attempt, retry_after);
                    attempt += 1;
                    tokio::time::sleep(delay).await;
                }
            }
        }
    }

    /// POST one block (with retries on transient errors), returning the
    /// uncompressed byte length (`end - start`) for accurate progress tracking.
    #[allow(clippy::too_many_arguments)]
    async fn post_block(
        &self,
        local: &Path,
        meta: &FileMeta,
        session: &str,
        start: u64,
        end: u64,
        compress: bool,
        level: i32,
    ) -> Result<u64, LibfwError> {
        let uncompressed_len = end.saturating_sub(start);
        let raw = read_slice(local, start, uncompressed_len).await?;
        let payload = if compress {
            tokio::task::spawn_blocking(move || compress_chunk(&raw, level))
                .await
                .map_err(|e| LibfwError::Compress(format!("compress join error: {e}")))??
        } else {
            raw
        };
        let url = self.file_url(&meta.path);
        let timeout_ms = self.config().timeout_ms;
        let mut attempt = 0u32;
        loop {
            let mut request = self
                .http()
                .post(&url)
                .headers(self.headers(false, None))
                .header(HEADER_OFFSET, start.to_string())
                .header(HEADER_FILE_META, encode_file_meta_header(meta))
                .header(HEADER_SESSION, session)
                .body(payload.clone());
            if compress {
                request = request.header(HEADER_COMPRESS, "zrip");
            }
            let send_fut = request.send();
            let send_res = if timeout_ms > 0 {
                match tokio::time::timeout(Duration::from_millis(timeout_ms as u64), send_fut).await
                {
                    Ok(r) => r.map_err(|e| LibfwError::Network(e.to_string())),
                    Err(_) => Err(LibfwError::Network(format!(
                        "upload block {start}..{end} timed out after {timeout_ms}ms"
                    ))),
                }
            } else {
                send_fut
                    .await
                    .map_err(|e| LibfwError::Network(e.to_string()))
            };
            match send_res {
                Ok(resp) if resp.status() == StatusCode::CREATED => return Ok(uncompressed_len),
                Ok(resp) => {
                    let status = resp.status().as_u16();
                    let ra = response_retry_after_ms(&resp);
                    let err = LibfwError::Http {
                        status,
                        url: url.clone(),
                    };
                    if !err.is_retryable() || attempt >= self.config().max_retries {
                        return Err(err);
                    }
                    let delay = self.retry_delay(attempt, ra);
                    attempt += 1;
                    self.log(format!(
                        "retrying block {start}..{end} of `{}` (attempt {attempt}): {err}",
                        meta.path
                    ));
                    tokio::time::sleep(delay).await;
                }
                Err(err) => {
                    if !err.is_retryable() || attempt >= self.config().max_retries {
                        return Err(err);
                    }
                    let delay = self.retry_delay(attempt, None);
                    attempt += 1;
                    self.log(format!(
                        "retrying block {start}..{end} of `{}` (attempt {attempt}): {err}",
                        meta.path
                    ));
                    tokio::time::sleep(delay).await;
                }
            }
        }
    }

    /// Commit the session (validates coverage, then renames into place),
    /// retrying transient failures with jittered backoff.
    async fn commit(&self, meta: &FileMeta, session: &str) -> Result<(), LibfwError> {
        let url = self.file_url(&meta.path);
        let mut attempt = 0u32;
        loop {
            let res = self
                .http()
                .post(&url)
                .headers(self.headers(false, None))
                .header(HEADER_OFFSET, meta.size.to_string())
                .header(HEADER_FILE_META, encode_file_meta_header(meta))
                .header(HEADER_SESSION, session)
                .header(HEADER_FINAL, "1")
                .send()
                .await
                .map_err(|e| LibfwError::Network(e.to_string()));
            match res {
                Ok(resp) if resp.status() == StatusCode::CREATED => return Ok(()),
                Ok(resp) => {
                    let ra = response_retry_after_ms(&resp);
                    let err = LibfwError::Http {
                        status: resp.status().as_u16(),
                        url: url.clone(),
                    };
                    if !err.is_retryable() || attempt >= self.config().max_retries {
                        return Err(err);
                    }
                    let delay = self.retry_delay(attempt, ra);
                    attempt += 1;
                    tokio::time::sleep(delay).await;
                }
                Err(err) => {
                    if !err.is_retryable() || attempt >= self.config().max_retries {
                        return Err(err);
                    }
                    let delay = self.retry_delay(attempt, None);
                    attempt += 1;
                    tokio::time::sleep(delay).await;
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn local_meta_rejects_missing_files() {
        let dir = tempfile::tempdir().unwrap();
        let missing = dir.path().join("nope.bin");
        assert!(local_meta(&missing, "nope.bin").await.is_err());
    }

    #[tokio::test]
    async fn local_meta_computes_a_stable_session_etag() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("f.bin");
        std::fs::write(&path, b"hello").unwrap();
        let meta = local_meta(&path, "f.bin").await.unwrap();
        assert_eq!(meta.size, 5);
        assert_eq!(meta.path, "f.bin");
        let again = local_meta(&path, "f.bin").await.unwrap();
        assert_eq!(session_id_for(&meta), session_id_for(&again));
        assert!(!session_id_for(&meta).is_empty());
    }

    #[tokio::test]
    async fn read_slice_reads_the_requested_window() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("f.bin");
        std::fs::write(&path, b"0123456789").unwrap();
        assert_eq!(read_slice(&path, 2, 4).await.unwrap(), b"2345");
        // Reading past EOF is an error, not silent truncation.
        assert!(read_slice(&path, 8, 4).await.is_err());
    }
}
