//! Native single-file download: resumable `Range` GETs, optional parallel
//! range window, zrip decompression and stall-based retries.
//!
//! Mirrors the browser engine's `download.rs` behaviour (`HEAD` metadata,
//! per-chunk `Range` + `If-Range`, in-order writes, restart when the remote
//! file changed) but writes to a local path with `tokio::fs`.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

use futures::StreamExt;
use libfw_core::compress::{decompressor, CompressionFormat};
use libfw_core::{HEADER_COMPRESS, MIN_PARALLEL_DOWNLOAD_BYTES};
use reqwest::header::{CONTENT_LENGTH, ETAG, IF_RANGE, RANGE};
use reqwest::StatusCode;
use serde::{Deserialize, Serialize};
use tokio::io::{AsyncSeekExt, AsyncWriteExt};

use super::{response_retry_after_ms, validate_relative, NativeClient, NativeEvent};
use crate::tune::{now_ms, TransferKind};
use crate::LibfwError;

/// Maximum number of full-file restarts (from `416` or unexpected `200`).
const MAX_RESTARTS: u32 = 3;

/// Persisted resume state for one destination file.
#[derive(Debug, Clone, Serialize, Deserialize)]
struct ResumeState {
    etag: String,
    offset: u64,
}

/// Sidecar path for `dest` (`<dest>.libfw-resume.json`).
fn resume_path(dest: &Path) -> PathBuf {
    let mut name = dest.as_os_str().to_owned();
    name.push(".libfw-resume.json");
    PathBuf::from(name)
}

/// Temporary staging path for atomic sidecar writes.
fn resume_tmp_path(dest: &Path) -> PathBuf {
    let mut name = dest.as_os_str().to_owned();
    name.push(".libfw-resume.json.tmp");
    PathBuf::from(name)
}

async fn load_resume(dest: &Path) -> Option<ResumeState> {
    let text = tokio::fs::read_to_string(resume_path(dest)).await.ok()?;
    serde_json::from_str(&text).ok()
}

async fn save_resume(dest: &Path, etag: &str, offset: u64) -> Result<(), LibfwError> {
    let state = ResumeState {
        etag: etag.to_string(),
        offset,
    };
    let text = serde_json::to_string(&state)
        .map_err(|e| LibfwError::Storage(format!("resume state: {e}")))?;
    if let Some(parent) = dest.parent() {
        if !parent.as_os_str().is_empty() {
            tokio::fs::create_dir_all(parent)
                .await
                .map_err(|e| LibfwError::Storage(format!("create dir {}: {e}", parent.display())))?;
        }
    }
    let tmp = resume_tmp_path(dest);
    let final_path = resume_path(dest);
    if let Err(e) = tokio::fs::write(&tmp, text).await {
        let _ = tokio::fs::remove_file(&tmp).await;
        return Err(LibfwError::Storage(format!("write resume state: {e}")));
    }
    tokio::fs::rename(&tmp, &final_path).await.map_err(|e| {
        LibfwError::Storage(format!("rename resume state: {e}"))
    })
}

/// Save the resume offset at most once per this many bytes (matches the
/// browser engine's periodic persistence).
const RESUME_SAVE_EVERY: u64 = 4 * 1024 * 1024;

/// The contiguous `[start, end)` ranges covering `[from, size)`.
fn parallel_chunks(from: u64, size: u64, chunk_size: u64) -> Vec<(u64, u64)> {
    let chunk_size = if chunk_size == 0 {
        libfw_core::CHUNK_SIZE
    } else {
        chunk_size
    };
    let mut chunks = Vec::new();
    let mut offset = from.min(size);
    while offset < size {
        let end = (offset + chunk_size).min(size);
        chunks.push((offset, end));
        offset = end;
    }
    chunks
}

/// Whether the chunked byte-range path should be used for this file.
///
/// Window-independent (mirrors the browser engine): any transfer with enough
/// remaining bytes to amortise the per-request overhead is chunked, *even at
/// window 1*, because the batch loop re-reads the live parameters between
/// batches — so a ramp that grows the window/chunk size mid-file takes effect
/// on the current download instead of only on the next one. Small files and
/// short tails stay on the streaming path, where one request wins.
fn should_chunked(size: u64, resume_offset: u64) -> bool {
    size >= MIN_PARALLEL_DOWNLOAD_BYTES
        && size.saturating_sub(resume_offset) >= MIN_PARALLEL_DOWNLOAD_BYTES
}

/// Bytes one batch may fetch: `window` chunks, never past the end.
fn batch_span(remaining: u64, chunk_size: u64, window: usize) -> u64 {
    let chunk_size = chunk_size.max(1);
    let window = window.max(1) as u64;
    chunk_size
        .saturating_mul(window)
        .max(chunk_size)
        .min(remaining.max(1))
}

impl NativeClient {
    /// Download `remote` into `dest`, resuming a previous partial download
    /// when the server's ETag still matches.
    ///
    /// Returns the number of bytes written **by this run** (0 when the file
    /// was already complete), so callers can tell a resume from a full fetch.
    /// Emits [`NativeEvent::FileStart`], [`NativeEvent::Progress`] (per file),
    /// [`NativeEvent::FileDone`] and — with adaptive tuning on —
    /// [`NativeEvent::Tuning`].
    pub async fn download_file(
        &self,
        remote: &str,
        dest: impl AsRef<Path>,
    ) -> Result<u64, LibfwError> {
        validate_relative(remote)?;
        let dest = dest.as_ref();
        let params = self.prepare_transfer(TransferKind::Download).await?;
        let counter = AtomicU64::new(0);
        let outcome = self
            .download_file_with_counter(remote, dest, params.compress_level, &counter, None)
            .await;
        self.finish_transfer(outcome.is_ok());
        outcome
    }

    /// Download one file using a caller-supplied cumulative byte counter
    /// (shared across concurrent files in `download_folder`).
    pub(super) async fn download_file_with_counter(
        &self,
        remote: &str,
        dest: &Path,
        level: i32,
        shared_done: &AtomicU64,
        folder_total: Option<u64>,
    ) -> Result<u64, LibfwError> {
        validate_relative(remote)?;
        let mut restarts = 0u32;
        let mut force_restart = false;
        let mut force_sequential = false;
        loop {
            match self
                .download_once(
                    remote,
                    dest,
                    level,
                    force_restart,
                    force_sequential,
                    shared_done,
                    folder_total,
                )
                .await
            {
                Ok(moved) => return Ok(moved),
                Err(LibfwError::Http { status: 200, .. }) => {
                    restarts += 1;
                    if restarts >= MAX_RESTARTS {
                        force_sequential = true;
                    }
                    force_restart = true;
                    self.log(format!(
                        "`{remote}` returned 200 to a Range GET; restarting from byte 0"
                    ));
                }
                Err(LibfwError::Http { status: 416, url }) => {
                    restarts += 1;
                    if restarts > MAX_RESTARTS {
                        return Err(LibfwError::Http { status: 416, url });
                    }
                    force_restart = true;
                    self.log(format!(
                        "`{remote}` shrank on the server (416); restarting from byte 0"
                    ));
                }
                Err(e) => return Err(e),
            }
        }
    }

    /// One download pass. `force_restart` ignores any persisted resume offset.
    #[allow(clippy::too_many_arguments)]
    async fn download_once(
        &self,
        remote: &str,
        dest: &Path,
        level: i32,
        force_restart: bool,
        force_sequential: bool,
        shared_done: &AtomicU64,
        folder_total: Option<u64>,
    ) -> Result<u64, LibfwError> {
        let (etag, maybe_size) = self.fetch_meta(remote).await?;
        let known_size = maybe_size;

        // Resume only when the remote is the same version as the partial we
        // hold (matching non-empty ETag).
        let resume = load_resume(dest)
            .await
            .filter(|r| !force_restart && !etag.is_empty() && r.etag == etag);
        let local_len = tokio::fs::metadata(dest).await.map(|m| m.len()).unwrap_or(0);
        let start = match (resume, known_size) {
            (Some(state), Some(size)) if state.offset <= size && local_len >= state.offset => {
                state.offset
            }
            (Some(state), None) if local_len >= state.offset => state.offset,
            _ => 0,
        };
        if start > 0 {
            self.log(format!(
                "resuming `{remote}` at byte {start} of {}",
                known_size.unwrap_or(0)
            ));
        }

        self.emit(NativeEvent::FileStart {
            path: remote.to_string(),
            size: known_size.unwrap_or(0),
        });

        if let Some(size) = known_size {
            if start == size {
                // Create/truncate 0-byte files on disk so they actually exist.
                if size == 0 {
                    if let Some(parent) = dest.parent() {
                        if !parent.as_os_str().is_empty() {
                            tokio::fs::create_dir_all(parent).await.map_err(|e| {
                                LibfwError::Storage(format!("create dir {}: {e}", parent.display()))
                            })?;
                        }
                    }
                    tokio::fs::File::create(dest).await.map_err(|e| {
                        LibfwError::Storage(format!("create {}: {e}", dest.display()))
                    })?;
                    let _ = save_resume(dest, &etag, 0).await;
                } else {
                    let done = shared_done
                        .fetch_add(start, Ordering::Relaxed)
                        .saturating_add(start);
                    let total = folder_total.unwrap_or(size);
                    self.emit(NativeEvent::Progress {
                        done: done.min(total),
                        total,
                    });
                }
                self.emit(NativeEvent::FileDone {
                    path: remote.to_string(),
                    bytes: 0,
                });
                return Ok(0);
            }
        }

        if start > 0 {
            let done = shared_done
                .fetch_add(start, Ordering::Relaxed)
                .saturating_add(start);
            let total = folder_total.unwrap_or_else(|| known_size.unwrap_or(0));
            self.emit(NativeEvent::Progress {
                done: if total > 0 { done.min(total) } else { done },
                total,
            });
        }

        if let Some(parent) = dest.parent() {
            if !parent.as_os_str().is_empty() {
                tokio::fs::create_dir_all(parent).await.map_err(|e| {
                    LibfwError::Storage(format!("create dir {}: {e}", parent.display()))
                })?;
            }
        }
        let mut file = tokio::fs::OpenOptions::new()
            .create(true)
            .read(true)
            .write(true)
            .truncate(false)
            .open(dest)
            .await
            .map_err(|e| LibfwError::Storage(format!("open {}: {e}", dest.display())))?;

        let (moved, final_size) = match known_size {
            Some(size) if !force_sequential && should_chunked(size, start) => {
                let mut cursor = start;
                let mut moved = 0u64;
                while cursor < size {
                    let window = self
                        .with_tune(|t| t.params().download_window.max(1))
                        .unwrap_or(self.config().download_window.max(1));
                    let chunk_size = self
                        .with_tune(|t| t.params().chunk_size.max(1))
                        .unwrap_or(self.config().chunk_size.max(1));
                    let end = cursor.saturating_add(batch_span(size - cursor, chunk_size, window));
                    let got = self
                        .download_batch(
                            remote,
                            &etag,
                            &mut file,
                            cursor,
                            end,
                            folder_total.unwrap_or(size),
                            window,
                            chunk_size,
                            level,
                            dest,
                            shared_done,
                        )
                        .await?;
                    if got == 0 {
                        break;
                    }
                    cursor = cursor.saturating_add(got);
                    moved = moved.saturating_add(got);
                    let _ = save_resume(dest, &etag, cursor).await;
                }
                (moved, size)
            }
            _ => {
                self.download_sequential(
                    remote,
                    &etag,
                    &mut file,
                    start,
                    known_size,
                    folder_total,
                    level,
                    dest,
                    shared_done,
                )
                .await?
            }
        };

        file.set_len(final_size)
            .await
            .map_err(|e| LibfwError::Storage(format!("truncate {}: {e}", dest.display())))?;
        file.flush()
            .await
            .map_err(|e| LibfwError::Storage(format!("flush {}: {e}", dest.display())))?;

        if let Some(size) = known_size {
            let computed = start.saturating_add(moved);
            if computed != size && final_size != size {
                return Err(LibfwError::Protocol(format!(
                    "download of `{remote}` stopped at {computed} bytes, expected {size}"
                )));
            }
        }
        let _ = save_resume(dest, &etag, final_size).await;
        self.emit(NativeEvent::FileDone {
            path: remote.to_string(),
            bytes: moved,
        });
        Ok(moved)
    }

    /// `HEAD /file/<path>` → `(etag, Option<size>)`, retrying transient
    /// failures with jittered backoff.
    pub(super) async fn fetch_meta(&self, remote: &str) -> Result<(String, Option<u64>), LibfwError> {
        let url = self.file_url(remote);
        let mut attempt = 0u32;
        loop {
            let res = async {
                let resp = self
                    .http()
                    .head(&url)
                    .headers(self.headers(false, None))
                    .send()
                    .await
                    .map_err(|e| (LibfwError::Network(e.to_string()), None))?;
                let status = resp.status().as_u16();
                if status != 200 {
                    let ra = response_retry_after_ms(&resp);
                    return Err((LibfwError::Http { status, url: url.clone() }, ra));
                }
                let etag = header_str(&resp, ETAG.as_str());
                let size = header_str(&resp, CONTENT_LENGTH.as_str())
                    .parse::<u64>()
                    .ok();
                Ok((etag, size))
            }
            .await;
            match res {
                Ok(meta) => return Ok(meta),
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

    /// One batch: `window` concurrent range GETs over `[from, to)`, written in
    /// order so the download can resume from a contiguous offset.
    #[allow(clippy::too_many_arguments)]
    async fn download_batch(
        &self,
        remote: &str,
        etag: &str,
        file: &mut tokio::fs::File,
        from: u64,
        to: u64,
        total: u64,
        window: usize,
        chunk_size: u64,
        level: i32,
        dest: &Path,
        shared_done: &AtomicU64,
    ) -> Result<u64, LibfwError> {
        let chunks = parallel_chunks(from, to, chunk_size);
        let remote_owned = remote.to_string();
        let etag_owned = etag.to_string();
        let mut stream = futures::stream::iter(chunks.into_iter().map(|(s, e)| {
            let remote = remote_owned.clone();
            let etag = etag_owned.clone();
            async move {
                let (data, rtt) = self
                    .get_range_with_retry(&remote, &etag, s, e, level)
                    .await?;
                Ok::<_, LibfwError>((s, data, rtt))
            }
        }))
        .buffer_unordered(window);

        let mut pending: BTreeMap<u64, Vec<u8>> = BTreeMap::new();
        let mut cursor = from;
        let mut moved = 0u64;
        let mut last_saved = from;

        while let Some(result) = stream.next().await {
            let (chunk_start, data, rtt) = match result {
                Ok(part) => part,
                Err(e) => {
                    self.tune_tick(shared_done.load(Ordering::Relaxed), None, true);
                    return Err(e);
                }
            };
            pending.insert(chunk_start, data);
            while let Some(data) = pending.remove(&cursor) {
                file.seek(std::io::SeekFrom::Start(cursor))
                    .await
                    .map_err(|e| LibfwError::Storage(format!("seek: {e}")))?;
                file.write_all(&data)
                    .await
                    .map_err(|e| LibfwError::Storage(format!("write: {e}")))?;
                let len = data.len() as u64;
                cursor = cursor.saturating_add(len);
                moved = moved.saturating_add(len);
                let cumulative = shared_done
                    .fetch_add(len, Ordering::Relaxed)
                    .saturating_add(len);
                self.emit(NativeEvent::Progress {
                    done: if total > 0 {
                        cumulative.min(total)
                    } else {
                        cumulative
                    },
                    total,
                });
                if cursor >= last_saved.saturating_add(RESUME_SAVE_EVERY) {
                    last_saved = cursor;
                    let _ = save_resume(dest, etag, cursor).await;
                }
                self.tune_tick(cumulative, Some(rtt), false);
            }
        }
        Ok(moved)
    }

    /// Single-connection download of `[start, size)`, streamed and
    /// decompressed incrementally with retries on transient errors and
    /// transparent fallback when a proxy/server returns `200 OK`.
    #[allow(clippy::too_many_arguments)]
    async fn download_sequential(
        &self,
        remote: &str,
        etag: &str,
        file: &mut tokio::fs::File,
        start: u64,
        known_size: Option<u64>,
        folder_total: Option<u64>,
        level: i32,
        dest: &Path,
        shared_done: &AtomicU64,
    ) -> Result<(u64, u64), LibfwError> {
        let mut cursor = start;
        let mut moved = 0u64;
        let mut last_saved = start;
        let mut attempt = 0u32;
        let url = self.file_url(remote);

        loop {
            let mut request = self
                .http()
                .get(&url)
                .headers(self.headers(self.config().compress, Some(level)));
            if let Some(size) = known_size {
                let last = size.saturating_sub(1);
                request = request.header(RANGE, format!("bytes={cursor}-{last}"));
                if cursor > 0 && !etag.is_empty() {
                    request = request.header(IF_RANGE, etag);
                }
            } else if cursor > 0 {
                request = request.header(RANGE, format!("bytes={cursor}-"));
                if !etag.is_empty() {
                    request = request.header(IF_RANGE, etag);
                }
            }

            let t0 = now_ms();
            let resp = match request.send().await {
                Ok(r) => r,
                Err(e) => {
                    let err = LibfwError::Network(e.to_string());
                    if attempt >= self.config().max_retries {
                        return Err(err);
                    }
                    let delay = self.retry_delay(attempt, None);
                    attempt += 1;
                    self.log(format!(
                        "retrying `{remote}` (attempt {attempt}): {err}"
                    ));
                    self.tune_tick(shared_done.load(Ordering::Relaxed), None, true);
                    tokio::time::sleep(delay).await;
                    continue;
                }
            };
            let rtt = now_ms() - t0;
            let status = resp.status();
            match status {
                StatusCode::OK => {
                    // Server or intermediary returned full body; restart write at 0.
                    cursor = 0;
                    moved = 0;
                }
                StatusCode::PARTIAL_CONTENT => {}
                other => {
                    let ra = response_retry_after_ms(&resp);
                    let err = LibfwError::Http {
                        status: other.as_u16(),
                        url: url.clone(),
                    };
                    if !err.is_retryable() || attempt >= self.config().max_retries {
                        return Err(err);
                    }
                    let delay = self.retry_delay(attempt, ra);
                    attempt += 1;
                    self.log(format!(
                        "retrying `{remote}` (attempt {attempt}): {err}"
                    ));
                    self.tune_tick(shared_done.load(Ordering::Relaxed), None, true);
                    tokio::time::sleep(delay).await;
                    continue;
                }
            }

            let format = compression_format(&resp);
            let mut dec = decompressor(format);
            let mut body = resp.bytes_stream();
            let mut out = Vec::new();
            let total = folder_total.unwrap_or_else(|| known_size.unwrap_or(0));
            let mut stream_err: Option<LibfwError> = None;

            while let Some(chunk) = body.next().await {
                let chunk = match chunk {
                    Ok(c) => c,
                    Err(e) => {
                        stream_err = Some(LibfwError::Network(e.to_string()));
                        break;
                    }
                };
                out.clear();
                dec.decompress(&chunk, &mut out)
                    .map_err(|e| LibfwError::Decompress(e.to_string()))?;
                if out.is_empty() {
                    continue;
                }
                file.seek(std::io::SeekFrom::Start(cursor))
                    .await
                    .map_err(|e| LibfwError::Storage(format!("seek: {e}")))?;
                file.write_all(&out)
                    .await
                    .map_err(|e| LibfwError::Storage(format!("write: {e}")))?;
                let len = out.len() as u64;
                cursor = cursor.saturating_add(len);
                moved = moved.saturating_add(len);
                if cursor >= last_saved.saturating_add(RESUME_SAVE_EVERY) {
                    last_saved = cursor;
                    let _ = save_resume(dest, etag, cursor).await;
                }
                let cumulative = shared_done
                    .fetch_add(len, Ordering::Relaxed)
                    .saturating_add(len);
                self.emit(NativeEvent::Progress {
                    done: if total > 0 {
                        cumulative.min(total)
                    } else {
                        cumulative
                    },
                    total,
                });
                self.tune_tick(cumulative, Some(rtt), false);
            }

            if let Some(err) = stream_err {
                if attempt >= self.config().max_retries {
                    return Err(err);
                }
                let delay = self.retry_delay(attempt, None);
                attempt += 1;
                self.log(format!(
                    "retrying `{remote}` from offset {cursor} (attempt {attempt}): {err}"
                ));
                self.tune_tick(shared_done.load(Ordering::Relaxed), None, true);
                tokio::time::sleep(delay).await;
                continue;
            }

            out.clear();
            dec.finish(&mut out)
                .map_err(|e| LibfwError::Decompress(e.to_string()))?;
            if !out.is_empty() {
                file.seek(std::io::SeekFrom::Start(cursor))
                    .await
                    .map_err(|e| LibfwError::Storage(format!("seek: {e}")))?;
                file.write_all(&out)
                    .await
                    .map_err(|e| LibfwError::Storage(format!("write: {e}")))?;
                let len = out.len() as u64;
                cursor = cursor.saturating_add(len);
                moved = moved.saturating_add(len);
                let cumulative = shared_done
                    .fetch_add(len, Ordering::Relaxed)
                    .saturating_add(len);
                self.emit(NativeEvent::Progress {
                    done: if total > 0 {
                        cumulative.min(total)
                    } else {
                        cumulative
                    },
                    total,
                });
            }
            return Ok((moved, known_size.unwrap_or(cursor)));
        }
    }

    /// One range GET with per-chunk jittered backoff retries on transient errors.
    async fn get_range_with_retry(
        &self,
        remote: &str,
        etag: &str,
        start: u64,
        end: u64,
        level: i32,
    ) -> Result<(Vec<u8>, f64), LibfwError> {
        let mut attempt = 0u32;
        loop {
            match self.range_to_vec(remote, etag, start, end, level).await {
                Ok((data, rtt)) => {
                    if data.len() as u64 != end - start {
                        return Err(LibfwError::Protocol(format!(
                            "chunk {start}..{end} of `{remote}` yielded {} bytes, expected {}",
                            data.len(),
                            end - start
                        )));
                    }
                    return Ok((data, rtt));
                }
                Err((e, _)) if super::is_restart_err(&e) => return Err(e),
                Err((e, retry_after)) => {
                    if !e.is_retryable() || attempt >= self.config().max_retries {
                        return Err(e);
                    }
                    let delay = self.retry_delay(attempt, retry_after);
                    attempt += 1;
                    self.log(format!(
                        "retrying chunk {start}..{end} of `{remote}` (attempt {attempt}): {e}"
                    ));
                    tokio::time::sleep(delay).await;
                }
            }
        }
    }

    /// `GET` one range and collect it into memory (parallel path).
    async fn range_to_vec(
        &self,
        remote: &str,
        etag: &str,
        start: u64,
        end: u64,
        level: i32,
    ) -> Result<(Vec<u8>, f64), (LibfwError, Option<u32>)> {
        let (resp, rtt) = self.range_request(remote, etag, start, end, level).await?;
        let format = compression_format(&resp);
        let mut dec = decompressor(format);
        let body = resp
            .bytes()
            .await
            .map_err(|e| (LibfwError::Network(e.to_string()), None))?;
        let mut out = Vec::new();
        dec.decompress(&body, &mut out)
            .map_err(|e| (LibfwError::Decompress(e.to_string()), None))?;
        dec.finish(&mut out)
            .map_err(|e| (LibfwError::Decompress(e.to_string()), None))?;
        Ok((out, rtt))
    }

    /// Issue a `Range` GET, returning the response (206 only) plus its TTFB.
    async fn range_request(
        &self,
        remote: &str,
        etag: &str,
        start: u64,
        end: u64,
        level: i32,
    ) -> Result<(reqwest::Response, f64), (LibfwError, Option<u32>)> {
        let url = self.file_url(remote);
        let last = end.saturating_sub(1);
        let mut request = self
            .http()
            .get(&url)
            .headers(self.headers(self.config().compress, Some(level)))
            .header(RANGE, format!("bytes={start}-{last}"));
        if !etag.is_empty() {
            request = request.header(IF_RANGE, etag);
        }
        let t0 = now_ms();
        let resp = request
            .send()
            .await
            .map_err(|e| (LibfwError::Network(e.to_string()), None))?;
        let rtt = now_ms() - t0;
        match resp.status() {
            StatusCode::PARTIAL_CONTENT => Ok((resp, rtt)),
            other => {
                let ra = response_retry_after_ms(&resp);
                Err((
                    LibfwError::Http {
                        status: other.as_u16(),
                        url,
                    },
                    ra,
                ))
            }
        }
    }
}

/// The wire compression format of a response.
fn compression_format(resp: &reqwest::Response) -> CompressionFormat {
    resp.headers()
        .get(HEADER_COMPRESS)
        .and_then(|v| v.to_str().ok())
        .and_then(CompressionFormat::parse_header)
        .unwrap_or(CompressionFormat::None)
}

/// Read a response header as a `String` (empty when absent/not ASCII).
fn header_str(resp: &reqwest::Response, name: &str) -> String {
    resp.headers()
        .get(name)
        .and_then(|v| v.to_str().ok())
        .unwrap_or_default()
        .to_string()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parallel_chunks_cover_the_tail_exactly() {
        assert_eq!(
            parallel_chunks(0, 10, 4),
            vec![(0, 4), (4, 8), (8, 10)]
        );
        assert_eq!(parallel_chunks(5, 10, 4), vec![(5, 9), (9, 10)]);
        assert!(parallel_chunks(10, 10, 4).is_empty());
        // A zero chunk size falls back to the protocol default.
        let chunks = parallel_chunks(0, 10, 0);
        assert_eq!(chunks, vec![(0, 10)]);
    }

    #[test]
    fn should_chunked_is_window_independent_and_ignores_small_tails() {
        let big = MIN_PARALLEL_DOWNLOAD_BYTES * 2;
        assert!(should_chunked(big, 0));
        // Window 1 is not known here on purpose: the batch loop re-reads the
        // live window per batch, so a minimal start still fetches bounded
        // chunks — never one whole-file 206 that could not be tuned.
        assert!(!should_chunked(1024, 0), "small files stay sequential");
        assert!(
            !should_chunked(MIN_PARALLEL_DOWNLOAD_BYTES, MIN_PARALLEL_DOWNLOAD_BYTES - 1),
            "the remaining tail must also be large"
        );
    }

    #[test]
    fn batch_span_is_bounded_and_never_zero() {
        // window × chunk, clamped to what is left.
        assert_eq!(batch_span(10 * 1024 * 1024, 256 * 1024, 4), 1024 * 1024);
        assert_eq!(batch_span(300 * 1024, 256 * 1024, 4), 300 * 1024);
        // Junk (window 0 / chunk 0) must still make progress.
        assert_eq!(batch_span(1024, 0, 0), 1);
    }

    #[tokio::test]
    async fn resume_sidecar_round_trips() {
        let dir = tempfile::tempdir().unwrap();
        let dest = dir.path().join("file.bin");
        assert!(load_resume(&dest).await.is_none());
        save_resume(&dest, "\"abc\"", 1234).await.unwrap();
        let state = load_resume(&dest).await.unwrap();
        assert_eq!(state.etag, "\"abc\"");
        assert_eq!(state.offset, 1234);
        assert!(resume_path(&dest).exists());
        assert!(!resume_tmp_path(&dest).exists());
    }
}
