/**
 * Type definitions for `libfw-client` — the browser SDK.
 */

/** Machine-readable error categories. */
export type LibfwErrorCode =
  | 'unknown'
  | 'wasm'
  | 'abort'
  | 'unsupported'
  | 'path'
  | 'storage'
  | 'idb'
  | 'http'
  | 'network'
  | 'decompress'
  | 'compress'
  | 'protocol'
  | 'cancelled'
  | 'too-large';

/** Uniform error type thrown by every SDK operation. */
export declare class LibfwError extends Error {
  readonly name: 'LibfwError';
  readonly code: LibfwErrorCode;
  readonly status?: number;
  constructor(message: string, code?: LibfwErrorCode, status?: number);
}

/** A file scheduled for upload. */
export interface UploadEntry {
  /** Virtual path (POSIX separators), e.g. `dir/sub/file.txt`. */
  path: string;
  /** Size in bytes. */
  size: number;
  /** Last-modified unix seconds. */
  mtime: number;
}

/**
 * A `File` together with a caller-provided virtual path override. Passed
 * verbatim to `options.resolveUploadPath`; when no resolver is configured,
 * `relPath` itself is used as the upload path.
 */
export interface UploadFileEntry {
  file: File;
  /** Virtual path (POSIX separators) to upload the file as. */
  relPath?: string;
}

/** Adaptive-tuning parameters the engine is currently tuned to. */
export interface TuningParams {
  /** Cross-file transfer concurrency. */
  concurrency: number;
  /** In-flight chunks per single-file upload. */
  uploadWindow: number;
  /** In-flight byte-range GETs per single-file download. */
  downloadWindow: number;
  /** Shared chunk size in bytes for uploads and parallel downloads. */
  chunkSize: number;
  /** zrip compression level (negative = faster, positive = smaller). */
  compressLevel: number;
}

/** Last-window transfer statistics reported by the tuning engine. */
export interface TuningStats {
  /** EWMA request round-trip time in milliseconds. */
  rttMs: number;
  /** Last-window throughput in megabits per second. */
  mbps: number;
}

/** Live adaptive-tuning status (see {@link LibfwClient.tuneStatus}). */
export interface TuneStatus {
  /** `uninitialized` until the first measurement window completes. */
  phase: 'uninitialized' | 'ramping' | 'settled' | 'degraded';
  params: TuningParams;
  stats: TuningStats;
  /** Hash of the server `/capabilities` payload the tuning is based on. */
  capsHash: string;
}

/** Progress / lifecycle event delivered via `options.onEvent`. */
export interface LibfwEvent {
  /** `fileStart`, `fileCompleted`, `progress`. */
  type: 'fileStart' | 'fileCompleted' | 'progress';
  /** Virtual path of the file involved (file events only). */
  path?: string;
  /** Bytes done (progress events). */
  done?: number;
  /** Total bytes (progress events). */
  total?: number;
}

/** Tuning event delivered via `options.onEvent` when `autoTune` is enabled. */
export interface LibfwTuningEvent {
  type: 'tuning';
  phase: TuneStatus['phase'];
  params: TuningParams;
  stats: TuningStats;
}

/** Options accepted by the {@link LibfwClient} constructor. */
export interface LibfwClientOptions {
  /**
   * Base URL the libfw server is served from (same-origin when empty). The
   * engine drives all control commands and data transfer over plain HTTP
   * (parallel `Range` downloads, tus-style chunked uploads) — no WebSocket
   * is used. Default `''`.
   */
  baseUrl?: string;
  /** Max concurrently-transferring files. Default `4`. */
  concurrency?: number;
  /**
   * In-flight chunk window for a single file's upload, independent of
   * `concurrency`. The missing chunks are POSTed concurrently (out of
   * order) into a shared per-session temp on the server; a higher value
   * keeps high-latency links saturated. Default `8`.
   */
  uploadWindow?: number;
  /**
   * In-flight byte-range window for a single file's download. Large files
   * are fetched as `downloadWindow` concurrent `Range` GETs (tus-style
   * parallel transfer), so a single file's throughput is bounded by
   * bandwidth instead of one connection's `chunkSize / RTT`. `1` disables
   * parallelism (sequential downloads). Default `4`.
   */
  downloadWindow?: number;
  /**
   * Negotiate zrip compression. Default `true`.
   *
   * Compression runs in WASM, trading CPU for reduced wire size. On fast links
   * (LAN/loopback), disabling compression avoids WASM encoding overhead and
   * enables the zero-copy `Blob` upload path where the browser streams file
   * slices directly.
   */
  compress?: boolean;
  /**
   * zrip level policy when `compress` is on. `'fast'` = advertised minimum
   * (least CPU), `'balanced'` (default) = advertised default, `'max'` =
   * advertised maximum (best ratio); a number is that level clamped into the
   * advertised range.
   *
   * `'auto'` additionally micro-benchmarks the advertised range against a
   * real sample of the first uploaded file while `autoTune` is enabled,
   * choosing the level with the best bytes-saved-vs-CPU-time trade-off.
   * Downloads request the resolved level from the server.
   */
  compressLevel?: number | 'auto' | 'fast' | 'balanced' | 'max';
  /**
   * Shared chunk size in bytes for uploads and parallel downloads. Default
   * 2 MiB.
   *
   * This is the unit of per-request overhead: raising it is what reduces the
   * request count, so on a fast link (or behind a proxy that charges a round
   * trip per request) a larger value is materially faster than many small
   * ones. It is also the starting point of an `autoTune` ramp — the tuner then
   * tracks the measured link from there, inside the server's advertised range
   * (up to 32 MiB by default). Peak memory per transfer is
   * `concurrency × window × chunkSize`, bounded by the engine; when the product
   * does not fit, the in-flight window shrinks, not the chunk.
   */
  chunkSize?: number;
  /** Retries per chunk/file before failing. Default `3`. */
  maxRetries?: number;
  /** Initial exponential-backoff delay (ms). Default `500`. */
  baseRetryDelayMs?: number;
  /** Backoff ceiling (ms). Default `30000`. */
  maxRetryDelayMs?: number;
  /** Per-read timeout (ms). Default `60000`. */
  timeoutMs?: number;
  /**
   * Explicit URL of `libfw_client_bg.wasm`. When omitted it is resolved
   * automatically for both ESM and classic-`<script>`/UMD consumers.
   */
  wasmUrl?: string;
  /**
   * How downloads reach the user's disk.
   *
   * - `'fs'` — File System Access API (`showDirectoryPicker`), streaming to disk.
   * - `'browser'` — buffer each file, then trigger a traditional browser
   *   download; folders are packed into a `.zip` archive.
   * - `'auto'` (default) — `'fs'` when the API exists, else `'browser'`.
   */
  downloadMode?: 'auto' | 'fs' | 'browser';
  /**
   * Publish a durable prefix of an in-progress `'fs'` download, so a hard
   * refresh / crash can resume instead of restarting.
   *
   * Off by default. A checkpoint closes the writable and reopens it with
   * `keepExistingData: true`, and Chromium implements that as a full copy of
   * the file written so far (crbug.com/40255657), so on a fast link it costs
   * more than it saves: e.g. a 2 GiB download at ~75 MiB/s pays ~8 s of stall
   * at the 3/4 mark. Turn it on when crash-resume matters more than throughput
   * (very large files on an unreliable link). Cancelling a transfer still
   * resumes, with or without this option — the graceful path always persists
   * the on-disk offset.
   */
  checkpointDownloads?: boolean;
  /**
   * Memory cap (bytes) for the in-memory `'browser'` download fallback.
   * File sizes are pre-checked against it before buffering; a download that
   * would exceed it is rejected with a `too-large` error. `0` disables the
   * limit. Default `536870912` (512 MiB).
   */
  maxFallbackBytes?: number;
  /**
   * Enable the adaptive tuning engine: probes `/capabilities` and ramps
   * per-file window and cross-file concurrency from the advertised minimums
   * using real transfer stats, while sizing chunks from measured throughput
   * and latency. The zrip level follows `compressLevel` and is never ramped.
   *
   * Settled parameters are kept in memory for this client instance and cached
   * in `localStorage` per origin and direction for `tuneTtlMs`. Default `false`.
   */
  autoTune?: boolean;
  /**
   * How long a cached tuning result stays usable, in milliseconds. Default
   * `3600000` (1 hour); `0` disables the cache so every transfer re-ramps.
   *
   * The cache is browser-only (the Rust native client keeps its settle in
   * memory) and is keyed by origin + direction. The TTL counts from the moment
   * the ramp settled, and an entry is discarded early when the server's
   * `/capabilities` change or a transfer fails. Ignored unless `autoTune` is
   * enabled.
   */
  tuneTtlMs?: number;
  /** Optional progress/state listener. Tuning updates arrive as `{ type: 'tuning', phase, params, stats }`. */
  onEvent?: (event: LibfwEvent | LibfwTuningEvent) => void;
  /**
   * Pre-selected directory handle (or a resolver returning one) used instead
   * of `showDirectoryPicker()` for every fs-mode download/upload.
   */
  directoryHandle?:
    | FileSystemDirectoryHandle
    | (() => FileSystemDirectoryHandle | Promise<FileSystemDirectoryHandle>);
  /**
   * Map a virtual server path to the display name used for fs-mode on-disk
   * paths (directories/files created in the picked download folder),
   * browser downloads, `.zip` entry names and the `.zip` archive name. May
   * be async; returned values are still validated against zip-slip.
   */
  resolveDisplayName?: (path: string) => string | Promise<string>;
  /**
   * Map an upload entry to its virtual path on the server. `entry` is the
   * original item passed to `upload()` (a bare `File` or an
   * `UploadFileEntry` wrapper). `defaultPath` is
   * `entry.relPath || file.webkitRelativePath || file.name`. May be async.
   */
  resolveUploadPath?: (
    entry: File | UploadFileEntry,
    defaultPath: string
  ) => string | Promise<string>;
}

/**
 * The high-level libfw client.
 *
 * @example
 * import { LibfwClient } from 'libfw-client';
 *
 * const client = new LibfwClient({ baseUrl: '/api', concurrency: 4, compress: true });
 * await client.downloadFolder('your_token_here');
 * await client.upload('your_token_here', fileInput.files);
 */
export declare class LibfwClient {
  constructor(options?: LibfwClientOptions);

  /**
   * Download a folder from the server into a user-selected local directory.
   *
   * Uses `window.showDirectoryPicker()`; nested directories are recreated
   * and bytes are streamed through `createWritable`.
   *
   * @param token bearer token
   * @param dirPath virtual server path to download (empty = root)
   * @returns total bytes written
   */
  downloadFolder(token: string, dirPath?: string): Promise<number>;

  /**
   * Download a single file from the server at `filePath` into a user-selected
   * local directory.
   *
   * @param token bearer token
   * @param filePath virtual server path of the file to download
   * @param opts optional overrides; `fileName` is the local name the file is
   *        saved as (leaf name only — parent directories of `filePath` still
   *        apply in fs mode).
   * @returns total bytes written
   */
  downloadFile(token: string, filePath: string, opts?: { fileName?: string }): Promise<number>;

  /**
   * Upload files to the server.
   *
   * `files` may be a `FileList`, `File[]`, `UploadFileEntry[]`, or
   * `UploadEntry[]`. When omitted, a local directory is selected with
   * `showDirectoryPicker()`.
   *
   * @param token bearer token
   * @param files files (or plan entries) to upload
   * @returns total bytes uploaded
   */
  upload(
    token: string,
    files?: FileList | File[] | UploadFileEntry[] | UploadEntry[],
  ): Promise<number>;

  /** Pause the active transfer. */
  pause(): void;

  /** Resume a paused transfer. */
  resume(): void;

  /** Cancel the active transfer. */
  cancel(): void;

  /**
   * Current engine state.
   */
  state(): 'idle' | 'downloading' | 'uploading' | 'paused' | 'completed' | 'failed';

  /** Progress in `[0, 1]`. */
  progress(): number;

  /** Bytes transferred so far. */
  doneBytes(): number;

  /** Total bytes to transfer. */
  totalBytes(): number;

  /**
   * Live adaptive-tuning status.
   *
   * @returns `{ phase, params, stats, capsHash }` — `phase` is
   *   `uninitialized | ramping | settled | degraded`; `params` holds the
   *   tuned `concurrency` / `uploadWindow` / `downloadWindow` / `chunkSize`
   *   / `compressLevel`; `stats` is
   *   `{ rttMs, mbps }` (EWMA request RTT, last-window throughput).
   *   `null` until the WASM engine is initialised (or when `autoTune` is
   *   disabled, `phase` stays `uninitialized`).
   */
  tuneStatus(): TuneStatus | null;

  /**
   * Delete persisted resume state (IndexedDB).
   *
   * Pass a direction to wipe only that transfer's state (`'download'` or
   * `'upload'`); omit it to clear the whole store.
   *
   * @param direction restrict the wipe to one transfer direction
   * @returns number of records removed
   */
  clearResumeStore(direction?: 'upload' | 'download'): Promise<number>;
}

export default LibfwClient;
