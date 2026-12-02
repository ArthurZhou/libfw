/**
 * libfw-client — browser SDK.
 *
 * A thin, dependency-free wrapper around the libfw WASM engine that owns:
 *  - WASM instantiation (via the wasm-bindgen `web` glue),
 *  - the File System Access API (`showDirectoryPicker`, `getFileHandle`,
 *    `createWritable`) for streaming downloads,
 *  - a traditional browser-download fallback when the File System Access API
 *    is unavailable: single files download directly, folders are packed into
 *    a `.zip` archive (see `downloadMode`),
 *  - IndexedDB resume-state persistence,
 *  - converting engine callbacks (`onWriteChunk`, `getFileList`, …) into
 *    real file I/O.
 *
 * Every method returns a `Promise`; no `WebAssembly` or raw memory APIs are
 * ever exposed to the caller.
 *
 * @module libfw-client
 */

import init, { LibfwClient as WasmEngine } from './pkg/libfw_client.js';
import { createZip, crc32Final, crc32Update } from './zip.js';

/** Database / store names used by the IndexedDB resume-state layer. */
const IDB_NAME = 'libfw';
const IDB_STORE = 'resume';

/**
 * Download checkpoint cadence.
 *
 * A checkpoint publishes the bytes written so far by closing the destination
 * writable and reopening it with `keepExistingData: true` — and Chromium
 * implements that by COPYING the whole existing file into a new swap file
 * (crbug.com/40255657), so the cost of one checkpoint equals the size already
 * on disk. Following the engine's fixed 4 MiB save cadence therefore made the
 * total copy work quadratic in the file size (a 4 GiB download copied
 * terabytes, with the stalls growing as it went).
 *
 * The gap is instead a fraction of the file: `CHECKPOINT_FRACTION` of the
 * total, floored at `CHECKPOINT_MIN_BYTES` (so small files still resume) and
 * capped at `CHECKPOINT_MAX_BYTES` (so a pathologically large file — or an
 * unknown size — cannot stall for minutes). Over a whole transfer that is
 * ~1.5x the file size in copies, at every size, while a crash loses at most
 * the current gap (a quarter of the file, 4 GiB at most).
 */
const CHECKPOINT_FRACTION = 4; // one checkpoint per 25% of the file
const CHECKPOINT_MIN_BYTES = 4 * 1024 * 1024;
const CHECKPOINT_MAX_BYTES = 4 * 1024 * 1024 * 1024;

/**
 * Uniform error type thrown by every SDK operation.
 *
 * @example
 * try {
 *   await client.downloadFolder('token');
 * } catch (err) {
 *   console.error(err.code, err.message); // e.g. "http", "http 404 for `/file/x`"
 * }
 */
export class LibfwError extends Error {
  /**
   * @param {string} message human-readable description
   * @param {string} [code] machine-readable category
   * @param {number} [status] optional HTTP status code
   */
  constructor(message, code = 'unknown', status = undefined) {
    super(message);
    this.name = 'LibfwError';
    this.code = code;
    if (status !== undefined) {
      this.status = status;
    }
  }
}

/** Map an arbitrary rejection to a {@link LibfwError}. */
function toLibfwError(err) {
  if (err instanceof LibfwError) return err;
  if (err && typeof err === 'object' && err.isLibfwError) {
    const code = typeof err.code === 'string' && err.code ? err.code : 'wasm';
    const status = typeof err.status === 'number' ? err.status : undefined;
    return new LibfwError(String(err.message || err), code, status);
  }
  if (err && typeof err === 'object' && err.message) {
    return new LibfwError(String(err.message), err.name === 'AbortError' ? 'abort' : 'unknown');
  }
  return new LibfwError(String(err));
}

/**
 * IndexedDB-backed resume state (per virtual path).
 * Caches a single `IDBDatabase` connection promise to avoid leaking handles.
 */
const Idb = {
  /** @type {Promise<IDBDatabase>|null} */
  _dbPromise: null,

  /** @returns {Promise<IDBDatabase>} */
  open() {
    if (!this._dbPromise) {
      this._dbPromise = new Promise((resolve, reject) => {
        if (typeof indexedDB === 'undefined') {
          reject(new LibfwError('indexedDB is unavailable', 'idb'));
          return;
        }
        const req = indexedDB.open(IDB_NAME, 1);
        req.onupgradeneeded = () => {
          if (!req.result.objectStoreNames.contains(IDB_STORE)) {
            req.result.createObjectStore(IDB_STORE);
          }
        };
        req.onsuccess = () => {
          const db = req.result;
          db.onversionchange = () => {
            db.close();
            this._dbPromise = null;
          };
          db.onclose = () => {
            this._dbPromise = null;
          };
          resolve(db);
        };
        req.onerror = () => {
          this._dbPromise = null;
          reject(new LibfwError(`indexeddb open: ${req.error}`, 'idb'));
        };
      });
    }
    return this._dbPromise;
  },

  /**
   * @param {string} path virtual file path
   * @returns {Promise<object|null>} `{ etag, offset, size }` or `null`
   */
  async loadState(path) {
    try {
      const db = await Idb.open();
      return await new Promise((resolve, reject) => {
        const tx = db.transaction(IDB_STORE, 'readonly');
        const req = tx.objectStore(IDB_STORE).get(path);
        req.onsuccess = () => resolve(req.result ?? null);
        req.onerror = () => reject(new LibfwError(`idb get: ${req.error}`, 'idb'));
      });
    } catch {
      return null; // resume is best-effort
    }
  },

  /**
   * Persist resume state (best-effort: IndexedDB failures in private browsing
   * or quota-exhausted origins are logged and never fail a transfer).
   * @param {string} path virtual file path
   * @param {object} state `{ etag, offset, size }`
   * @returns {Promise<void>}
   */
  async saveState(path, state) {
    try {
      const db = await Idb.open();
      await new Promise((resolve, reject) => {
        const tx = db.transaction(IDB_STORE, 'readwrite');
        tx.objectStore(IDB_STORE).put(state, path);
        tx.oncomplete = () => resolve();
        tx.onerror = () => reject(new LibfwError(`idb put: ${tx.error}`, 'idb'));
      });
    } catch (err) {
      if (typeof console !== 'undefined') {
        console.debug(`[libfw] resume state not saved (${path}): ${err?.message ?? err}`);
      }
    }
  },

  /**
   * Delete every key whose `direction:` prefix matches (e.g. all
   * `download:*` keys) while leaving the other direction intact.
   * @param {string} direction `'upload'` | `'download'`
   * @returns {Promise<number>} number of records removed
   */
  async clearDirection(direction) {
    const db = await Idb.open();
    const prefix = `${direction}:`;
    const keys = await new Promise((resolve, reject) => {
      const tx = db.transaction(IDB_STORE, 'readonly');
      const req = tx.objectStore(IDB_STORE).getAllKeys();
      req.onsuccess = () => resolve(req.result);
      req.onerror = () => reject(new LibfwError(`idb keys: ${req.error}`, 'idb'));
    });
    const matches = keys.filter((key) => String(key).startsWith(prefix));
    if (matches.length === 0) return 0;
    await new Promise((resolve, reject) => {
      const tx = db.transaction(IDB_STORE, 'readwrite');
      const store = tx.objectStore(IDB_STORE);
      for (const key of matches) store.delete(key);
      tx.oncomplete = () => resolve();
      tx.onerror = () => reject(new LibfwError(`idb clear direction: ${tx.error}`, 'idb'));
    });
    return matches.length;
  },

  /**
   * Wipe the whole resume store and return the number of deleted records.
   * @returns {Promise<number>}
   */
  async clear() {
    const db = await Idb.open();
    const count = await new Promise((resolve, reject) => {
      const tx = db.transaction(IDB_STORE, 'readonly');
      const req = tx.objectStore(IDB_STORE).count();
      req.onsuccess = () => resolve(Number(req.result) || 0);
      req.onerror = () => reject(new LibfwError(`idb count: ${req.error}`, 'idb'));
    });
    if (count === 0) return 0;
    await new Promise((resolve, reject) => {
      const tx = db.transaction(IDB_STORE, 'readwrite');
      tx.objectStore(IDB_STORE).clear();
      tx.oncomplete = () => resolve();
      tx.onerror = () => reject(new LibfwError(`idb clear: ${tx.error}`, 'idb'));
    });
    return count;
  },
};

/** Split a POSIX virtual path into segments. */
function splitPath(path) {
  return String(path).split('/').filter((s) => s.length > 0);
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

/**
 * `<script src>` of the bundle that is currently evaluating this module.
 *
 * `document.currentScript` is only non-null during a classic script's
 * synchronous evaluation, so it is captured here once, at load time, rather
 * than read later from an async callback (where it would already be `null`).
 * In ESM this is `null` (modules never set `currentScript`), which is
 * correct — the ESM path resolves the `.wasm` via `import.meta.url` instead.
 * @type {string|null}
 */
const BUNDLE_SCRIPT_SRC =
  typeof document !== 'undefined' && document.currentScript && document.currentScript.src
    ? document.currentScript.src
    : null;

export class LibfwClient {
  /**
   * @param {object} [options]
   * @param {string} [options.baseUrl=''] base URL the server is served from
   *        (same-origin when empty). The engine drives all control commands
   *        and data transfer over plain HTTP (parallel `Range` downloads,
   *        tus-style chunked uploads) — no WebSocket is used.
   * @param {number} [options.concurrency=4] maximum number of files
   *        transferred concurrently. The global in-flight HTTP request budget
   *        is `concurrency × max(uploadWindow, downloadWindow)`.
   * @param {number} [options.uploadWindow=8] in-flight chunk window for a
   *        single file's upload, keeping high-latency links saturated.
   * @param {number} [options.downloadWindow=4] in-flight byte-range window
   *        for a single file's download. Large files are fetched as
   *        `downloadWindow` concurrent `Range` GETs (tus-style parallel
   *        transfer), so a single file's throughput is bounded by bandwidth
   *        instead of one connection's `chunkSize / RTT` on high-latency
   *        links. `1` disables parallelism (sequential downloads).
   * @param {boolean} [options.compress=true] negotiate zrip compression.
   *        Master switch: `false` sends every body as identity, regardless of
   *        `compressLevel`.
   * @param {number|'auto'|'fast'|'balanced'|'max'} [options.compressLevel='balanced']
   *        zrip level policy when `compress` is on. `'fast'` = advertised
   *        minimum (least CPU, worst ratio), `'balanced'`/`'auto'`-without-a-
   *        sample = advertised default, `'max'` = advertised maximum (best
   *        ratio), a number = that level clamped into the advertised range.
   *        `'auto'` additionally micro-benchmarks the advertised range against
   *        a real sample of the first uploaded file (only while `autoTune` is
   *        enabled) and picks the level with the best
   *        bytes-saved-vs-CPU-time trade-off for the measured link speed.
   *        Downloads request the resolved level from the server (no sample is
   *        available before the transfer starts).
   * @param {number} [options.chunkSize=2097152] shared chunk size in bytes for
   *        both upload chunks and parallel download ranges. The same value is
   *        used on both paths, and any value works as long as the server and
   *        memory budget permit it (larger = fewer, bigger requests — the
   *        per-request overhead is what makes a small chunk slow on a fast
   *        link, so raise this on a LAN/fast link or behind a proxy that
   *        charges a round trip per request). It is also the starting point of
   *        an `autoTune` ramp.
   * @param {number} [options.maxRetries=3] retries per chunk/file before failing
   * @param {number} [options.baseRetryDelayMs=500] initial backoff (ms)
   * @param {number} [options.maxRetryDelayMs=30000] backoff ceiling (ms)
   * @param {number} [options.timeoutMs=60000] per-read timeout (ms)
   * @param {string} [options.wasmUrl] explicit URL of `libfw_client_bg.wasm`;
   *        when omitted it is resolved automatically for both ESM and
   *        classic-`<script>`/UMD consumers (see {@link LibfwClient#_wasmUrl})
   * @param {'auto'|'fs'|'browser'} [options.downloadMode='auto'] how downloads
   *        reach the user's disk: `'fs'` uses the File System Access API
   *        (`showDirectoryPicker`); `'browser'` buffers each file and triggers
   *        a traditional browser download (folders are packed into a `.zip`);
   *        `'auto'` picks `'fs'` when the API exists, otherwise `'browser'`.
   * @param {number} [options.maxFallbackBytes=536870912] memory cap (bytes)
   *        for the in-memory `'browser'` download fallback. Each file's size
   *        (and the cumulative buffered total) is pre-checked against it
   *        before any bytes are buffered; a download that would exceed it is
   *        rejected with a `too-large` error instead of risking an OOM.
   *        `0` disables the limit.
   * @param {boolean} [options.autoTune=false] enable the adaptive tuning
   *        engine: the engine probes the server's `/capabilities` limits and
   *        TCP-style ramps the per-file window and cross-file concurrency from
   *        the advertised minimums using real transfer stats; the chunk size
   *        follows the measured throughput (~400 ms of it, clamped into the
   *        advertised range) starting from the configured `chunkSize`, and the
   *        zrip level is a client policy from
   *        `compressLevel`, never ramped. When disabled the configured static
   *        values are used as-is. A settled result is kept in memory for this
   *        client instance (reused by later transfers, dropped on failure)
   *        **and** cached in `localStorage` per origin + direction, so a page
   *        reload does not re-ramp; see `tuneTtlMs` for how long that cache
   *        lives.
   * @param {number} [options.tuneTtlMs=3600000] how long a cached tuning
   *        result (browser only — the Rust native client keeps it in memory)
   *        stays usable, in milliseconds. The TTL counts from the moment the
   *        ramp settled, is scoped to one origin + direction, and is
   *        invalidated early if the server's `/capabilities` change or a
   *        transfer fails. `0` disables the cache entirely, so every transfer
   *        (and every page load) re-ramps. Ignored unless `autoTune` is on.
   * @param {(event: {type: string, done: number, total: number, path?: string, error?: string}) => void} [options.onEvent]
   *        optional progress/state listener. Tuning updates arrive as
   *        `{ type: 'tuning', phase, params, stats }` events.
   * @param {FileSystemDirectoryHandle|(() => FileSystemDirectoryHandle|Promise<FileSystemDirectoryHandle>)} [options.directoryHandle]
   *        pre-selected directory handle (or a resolver returning one) used
   *        instead of popping `showDirectoryPicker()` for every fs-mode
   *        download/upload. Callers that already hold a handle (e.g. from a
   *        picker of their own, or a persisted handle) can inject it here.
   * @param {(path: string) => string|Promise<string>} [options.resolveDisplayName]
   *        optional mapping from a virtual server path to the display name
   *        used for fs-mode on-disk paths (`_ensureFileHandle` — the
   *        directories/files actually created in the picked folder), browser
   *        downloads (`_downloadName`), `.zip` entry names (fallback folder
   *        downloads) and the `.zip` archive name. The resolver may be sync
   *        or async (return a `Promise`); returned values are still validated
   *        against zip-slip/path traversal.
   * @param {(entry: File|{file: File, relPath?: string}, defaultPath: string) => string|Promise<string>} [options.resolveUploadPath]
   *        optional mapping from an upload entry to its virtual path on the
   *        server. `entry` is the ORIGINAL item passed to `upload()` — either
   *        a bare `File` or a caller wrapper such as `{ file, relPath }` — so
   *        custom metadata survives into the resolver. `defaultPath` is
   *        `entry.relPath || file.webkitRelativePath || file.name`. The
   *        resolver may be sync or async (return a `Promise`).
   */
  constructor(options = {}) {
    this._options = {
      baseUrl: '',
      concurrency: 4,
      uploadWindow: 8,
      downloadWindow: 4,
      compress: true,
      compressLevel: null,
      chunkSize: 2 * 1024 * 1024,
      maxRetries: 3,
      baseRetryDelayMs: 500,
      maxRetryDelayMs: 30000,
      timeoutMs: 60000,
      wasmUrl: null,
      downloadMode: 'auto',
      checkpointDownloads: false,
      maxFallbackBytes: 512 * 1024 * 1024,
      autoTune: false,
      tuneTtlMs: 60 * 60 * 1000,
      onEvent: null,
      directoryHandle: null,
      resolveDisplayName: null,
      resolveUploadPath: null,
      ...options,
    };
    /** @type {WasmEngine|null} */
    this._engine = null;
    /** @type {Promise<WasmEngine>|null} */
    this._readyPromise = null;
    /** Whether a transfer is currently active on this client instance. */
    this._activeTransfer = false;
    /**
     * Per-path download ETag observed during the active run. The graceful end
     * of a transfer persists `{ etag, offset }` from here, so a cancelled or
     * failed download resumes at the bytes actually on disk even when no
     * checkpoint was taken.
     * @type {Map<string, string>}
     */
    this._downloadEtags = new Map();
    /** @type {FileSystemDirectoryHandle|null} selected download directory */
    this._dirHandle = null;
    /** @type {Map<string, FileSystemFileHandle>} path → file handle */
    this._fileHandles = new Map();
    /** @type {Map<string, FileSystemWritableFileStream>} path → open writable stream */
    this._writables = new Map();
    /** @type {Map<string, File>} path → File (upload) */
    this._uploadFiles = new Map();
    /** @type {Array<{path:string,size:number,mtime:number}>} upload plan */
    this._uploadPlan = [];
    /**
     * Active browser-download fallback state, or `null`.
     * @type {{isFolder:boolean, buffers:Map<string,{chunks:Uint8Array[],len:number,crc:number}>, order:string[], sizes:Map<string,number>, total:number, buffered:number}|null}
     */
    this._fallback = null;
    /** Leaf-name override for the current single-file download, or `null`. */
    this._singleFileName = null;
    /**
     * Per-path download checkpoint plan: when the next durable prefix is due
     * and the gap size to use after it.
     * @type {Map<string, {next:number, step:number}>}
     */
    this._checkpointPlan = new Map();
    /**
     * Per-path total size announced by the engine (`onFileStart`), used to
     * size the download checkpoint gap.
     * @type {Map<string, number>}
     */
    this._fileSizes = new Map();
  }

  // ------------------------------------------------------------------ setup

  /**
   * Lazily initialise the WASM engine (idempotent, concurrent-safe).
   * @returns {Promise<WasmEngine>}
   * @private
   */
  _ready() {
    if (this._engine) return Promise.resolve(this._engine);
    if (!this._readyPromise) {
      this._readyPromise = init({ module_or_path: this._wasmUrl() })
        .then(() => {
          const engine = new WasmEngine({
            concurrency: this._options.concurrency,
            uploadWindow: this._options.uploadWindow,
            downloadWindow: this._options.downloadWindow,
            compress: this._options.compress,
            compressLevel: this._options.compressLevel,
            chunkSize: this._options.chunkSize,
            maxRetries: this._options.maxRetries,
            baseRetryDelayMs: this._options.baseRetryDelayMs,
            maxRetryDelayMs: this._options.maxRetryDelayMs,
            timeoutMs: this._options.timeoutMs,
            autoTune: this._options.autoTune,
            tuneTtlMs: this._options.tuneTtlMs,
          });
          engine.set_callbacks(this._makeCallbacks());
          engine.set_tune_callback((phase, params, stats) => {
            this._emit({ type: 'tuning', phase, params, stats });
          });
          this._engine = engine;
          return engine;
        })
        .catch((err) => {
          this._readyPromise = null;
          throw toLibfwError(err);
        });
    }
    return this._readyPromise;
  }

  /**
   * Guard against concurrent transfers on the same `LibfwClient` instance.
   * @template T
   * @param {() => Promise<T>} fn
   * @returns {Promise<T>}
   * @private
   */
  async _withTransferLock(fn) {
    if (this._activeTransfer) {
      throw new LibfwError(
        'another transfer is already in progress on this LibfwClient instance',
        'protocol'
      );
    }
    this._activeTransfer = true;
    try {
      return await fn();
    } finally {
      this._activeTransfer = false;
    }
  }

  /**
   * Resolve the `.wasm` file URL without relying on `import.meta` (which is
   * ESM-only and a parse error in a classic `<script>`).
   *
   * Order: explicit `wasmUrl` option → classic-script `document.currentScript`
   * → ESM `import.meta.url`. The `wasmUrl` option is the escape hatch for
   * deployments where neither auto-detection applies.
   * @returns {string|URL}
   * @private
   */
  _wasmUrl() {
    if (this._options.wasmUrl) return this._options.wasmUrl;
    // Classic <script> / UMD: the bundle's own <script src> (captured at load
    // time in BUNDLE_SCRIPT_SRC) tells us where the sibling `.wasm` lives.
    if (BUNDLE_SCRIPT_SRC) {
      return new URL('libfw_client_bg.wasm', BUNDLE_SCRIPT_SRC);
    }
    // ESM: relative to this module.
    if (typeof import.meta !== 'undefined' && import.meta.url) {
      return new URL('./pkg/libfw_client_bg.wasm', import.meta.url);
    }
    // Last resort: same-origin relative path.
    return 'libfw_client_bg.wasm';
  }

  /**
   * Build the callbacks object handed to the WASM engine.
   * @returns {object}
   * @private
   */
  _makeCallbacks() {
    return {
      onFileStart: (path, size) => {
        // Remember the authoritative total: the resume state's `size` field is
        // an offset, not the file size, and `_checkpointDue` sizes the gap from
        // the total (see CHECKPOINT_FRACTION).
        this._fileSizes.set(path, size);
        if (this._fallback) {
          this._fallback.sizes.set(path, size);
          // Pre-check the in-memory cap BEFORE any bytes are buffered so an
          // oversized download is rejected instead of exhausting memory.
          const max = this._maxFallbackBytes();
          if (max > 0) {
            if (size > max) {
              throw new LibfwError(
                `file too large for browser download (${size} > ${max} bytes): ${path}`,
                'too-large'
              );
            }
            this._fallback.total += size;
            if (this._fallback.total > max) {
              throw new LibfwError(
                `browser download would buffer more than the ${max}-byte in-memory limit`,
                'too-large'
              );
            }
          }
        }
        this._emit({ type: 'fileStart', path, done: 0, total: size });
      },
      onWriteChunk: (path, offset, data) => this._onWriteChunk(path, offset, data),
      onFileCompleted: (path) => this._onFileCompleted(path),
      onProgress: (done, total) => this._emit({ type: 'progress', done, total }),
      loadState: (direction, path) => this._loadResumeState(direction, path),
      saveState: (direction, path, state) => {
        if (direction === 'download') {
          if (this._fallback) return Promise.resolve();
          // Remember this run's ETag: the graceful end-of-transfer path uses it
          // to persist the resume record even when no checkpoint (hence no
          // IndexedDB write) ever happened.
          if (state && typeof state.etag === 'string' && state.etag) {
            this._downloadEtags.set(path, state.etag);
          }
          // Checkpointing is opt-in: it publishes a durable prefix by closing
          // the writable and reopening it with `keepExistingData`, which
          // Chromium implements as a full copy of the file so far — see
          // `_checkpointDue`. Skipping it keeps the write path at full speed;
          // the cost is that a hard crash restarts the file from 0.
          if (!this._options.checkpointDownloads) return Promise.resolve();
          const offset = Number(state?.offset) || 0;
          if (!this._checkpointDue(path, offset)) return Promise.resolve();
          return Idb.saveState(`${direction}:${path}`, state).then(() =>
            this._checkpointDownload(path, offset),
          );
        }
        return Idb.saveState(`${direction}:${path}`, state);
      },
      getFileList: () => this._getFileList(),
      readFile: (path, offset, length) => this._readFile(path, offset, length),
      readFileBlob: (path, offset, length) => this._readFileBlob(path, offset, length),
      log: (msg) => {
        if (typeof console !== 'undefined') console.debug(`[libfw] ${msg}`);
      },
    };
  }

  /** @private */
  _emit(event) {
    if (typeof this._options.onEvent === 'function') {
      try {
        this._options.onEvent(event);
      } catch {
        /* listener errors must not break transfers */
      }
    }
  }

  /**
   * Whether the File System Access API is available in this browser.
   * @returns {boolean}
   * @private
   */
  _supportsFsAccess() {
    return (
      typeof window !== 'undefined' &&
      typeof window.showDirectoryPicker === 'function' &&
      typeof FileSystemFileHandle !== 'undefined' &&
      typeof FileSystemDirectoryHandle !== 'undefined'
    );
  }

  /**
   * Obtain the destination directory handle for fs-mode transfers: the
   * injected `directoryHandle` option (a handle or a resolver function)
   * wins; otherwise `showDirectoryPicker()` is popped.
   * @returns {Promise<FileSystemDirectoryHandle>}
   * @private
   */
  async _pickDirectory() {
    const provided = this._options.directoryHandle;
    if (provided) {
      const handle = typeof provided === 'function' ? await provided() : provided;
      if (handle) return handle;
    }
    return window.showDirectoryPicker();
  }

  /**
   * Resolve the effective download mode from the `downloadMode` option:
   * an explicit `'fs'`/`'browser'` wins; `'auto'` falls back to the browser
   * download when the File System Access API is missing.
   * @returns {'fs'|'browser'}
   * @private
   */
  _effectiveMode() {
    const mode = this._options.downloadMode || 'auto';
    if (mode === 'fs' || mode === 'browser') return mode;
    return this._supportsFsAccess() ? 'fs' : 'browser';
  }

  // ------------------------------------------------------------ downloads

  /**
   * Download a whole folder from the server.
   *
   * With the File System Access API available the folder is streamed into a
   * user-selected local directory (`showDirectoryPicker`), preserving the
   * structure through one `createWritable()` per file. Without FS API (or
   * with `downloadMode: 'browser'`) the folder is buffered in memory, packed
   * into a `.zip` and saved via a traditional browser download — no manual
   * feature detection needed by the caller.
   *
   * @param {string} token bearer token
   * @param {string} [dirPath=''] virtual server path to download (root by default)
   * @returns {Promise<number>} total bytes transferred
   * @throws {LibfwError}
   */
  async downloadFolder(token, dirPath = '') {
    return this._withTransferLock(async () => {
      const engine = await this._ready();
      if (this._effectiveMode() === 'browser') {
        return this._downloadViaBrowser(engine, token, dirPath, true);
      }
      this._dirHandle = await this._pickDirectory();
      this._fileHandles.clear();
      this._downloadEtags.clear();
      try {
        return await engine.download_folder(this._options.baseUrl, token, dirPath);
      } catch (err) {
        throw toLibfwError(err);
      } finally {
        await this._flushWritables();
        await this._syncResumeOffsets();
        this._checkpointPlan.clear();
        this._fileSizes.clear();
      }
    });
  }

  /**
   * Download a single file from the server at `filePath`.
   *
   * With the File System Access API available the file is streamed into the
   * directory chosen via `showDirectoryPicker()`. Without FS API (or with
   * `downloadMode: 'browser'`) the file is buffered and saved through a
   * traditional browser download.
   *
   * @param {string} token bearer token
   * @param {string} filePath virtual server path of the file to download
   * @param {{fileName?: string}} [opts] optional overrides; `fileName` is the
   *        local name the file is saved as (leaf name only — parent
   *        directories of `filePath` still apply in fs mode).
   * @returns {Promise<number>} total bytes transferred
   * @throws {LibfwError}
   */
  async downloadFile(token, filePath, opts = {}) {
    return this._withTransferLock(async () => {
      const engine = await this._ready();
      if (!filePath) throw new LibfwError('downloadFile requires a file path', 'path');
      if (opts.fileName !== undefined) {
        const name = String(opts.fileName);
        if (!name || name === '.' || name === '..' || /[/\\]/.test(name)) {
          throw new LibfwError(`invalid fileName: ${name}`, 'path');
        }
      }
      this._singleFileName = opts.fileName ? String(opts.fileName) : null;
      this._downloadEtags.clear();
      try {
        if (this._effectiveMode() === 'browser') {
          return await this._downloadViaBrowser(engine, token, filePath, false);
        }
        this._dirHandle = await this._pickDirectory();
        this._fileHandles.clear();
        return await engine.download_file(this._options.baseUrl, token, filePath);
      } catch (err) {
        throw toLibfwError(err);
      } finally {
        this._singleFileName = null;
        await this._flushWritables();
        await this._syncResumeOffsets();
        this._checkpointPlan.clear();
        this._fileSizes.clear();
      }
    });
  }

  /**
   * Buffer-chunk fallback download used when the File System Access API is
   * unavailable (or `downloadMode: 'browser'`).
   *
   * `onWriteChunk` chunks are collected per path in memory (the engine keeps
   * calling them in order). When the transfer finishes: a single file is
   * emitted as a `Blob` and saved via a normal browser download; a folder is
   * packed into a `.zip` (STORE method) and downloaded. Progress/state events
   * keep flowing as usual. Note this buffers the whole transfer in memory —
   * the cost of not having FS API to stream to disk.
   *
   * @param {WasmEngine} engine
   * @param {string} token
   * @param {string} path virtual path
   * @param {boolean} isFolder
   * @returns {Promise<number>} total bytes transferred
   * @private
   */
  async _downloadViaBrowser(engine, token, path, isFolder) {
    this._fallback = { isFolder, buffers: new Map(), order: [], sizes: new Map(), total: 0, buffered: 0 };
    try {
      const total = isFolder
        ? await engine.download_folder(this._options.baseUrl, token, path)
        : await engine.download_file(this._options.baseUrl, token, path);
      const { buffers, order, sizes } = this._fallback;
      if (isFolder) {
        const entries = [];
        const names = new Set();
        const pushEntry = (name, entry) => {
          if (names.has(name)) {
            throw new LibfwError(`duplicate download entry name: ${name}`, 'path');
          }
          names.add(name);
          entries.push({ name, ...entry });
        };
        for (const p of order) {
          const buf = buffers.get(p);
          pushEntry(await this._safeEntryName(p), {
            chunks: buf ? buf.chunks : [],
            size: buf ? buf.len : 0,
            crc: buf ? crc32Final(buf.crc) : 0,
          });
        }
        // Include files that were announced but produced no bytes (empty).
        for (const p of sizes.keys()) {
          if (!buffers.has(p)) {
            pushEntry(await this._safeEntryName(p), {
              chunks: [],
              size: 0,
              crc: 0,
            });
          }
        }
        this._triggerBrowserDownload(createZip(entries), await this._archiveName(path));
      } else {
        const chunks = buffers.get(path)?.chunks || [];
        this._triggerBrowserDownload(
          new Blob(chunks, { type: 'application/octet-stream' }),
          this._singleFileName || (await this._downloadName(path))
        );
      }
      return total;
    } catch (err) {
      throw toLibfwError(err);
    } finally {
      this._fallback = null;
    }
  }

  /**
   * Strip a leading `/` so an entry path is archive/OS/disk friendly,
   * applying the `resolveDisplayName` option when configured. The resolver
   * may be sync or async (return a `Promise`); both fs-mode on-disk paths
   * (`_ensureFileHandle`) and browser-fallback archive/file names go
   * through here, so a display-name mapping applies uniformly to every
   * download destination.
   * @param {string} path
   * @returns {Promise<string>}
   * @private
   */
  async _cleanPath(path) {
    const resolve = this._options.resolveDisplayName;
    let resolved = null;
    if (typeof resolve === 'function') {
      resolved = await resolve(String(path));
    }
    return String(resolved != null ? resolved : path).replace(/^\/+/, '');
  }

  /**
   * Validate a virtual path for use as a ZIP entry name or an on-disk
   * fs-mode path, rejecting any traversal (`..`), absolute/drive-letter
   * prefixes or Windows-style separators that could escape the archive on
   * extraction (zip-slip) or the picked download directory.
   * @param {string} path
   * @returns {Promise<string>}
   * @private
   */
  async _safeEntryName(path) {
    const cleaned = await this._cleanPath(path);
    const segs = String(cleaned).split('/');
    if (segs.some((seg) => seg === '..' || seg.includes('\\') || /^[a-zA-Z]:/.test(seg))) {
      throw new LibfwError(`unsafe path in download: ${path}`, 'path');
    }
    return cleaned;
  }

  /**
   * The configured in-memory cap for the browser-download fallback.
   * @returns {number} 0 disables the limit.
   * @private
   */
  _maxFallbackBytes() {
    const max = Number(this._options.maxFallbackBytes);
    return Number.isFinite(max) && max > 0 ? max : 0;
  }

  /**
   * Derive a safe file name from a virtual path.
   * @param {string} path
   * @returns {Promise<string>}
   * @private
   */
  async _downloadName(path) {
    const name = (await this._cleanPath(path)).split('/').pop();
    return name || 'download';
  }

  /**
   * Derive the `.zip` archive name for a folder download.
   * @param {string} path
   * @returns {Promise<string>}
   * @private
   */
  async _archiveName(path) {
    const base = (await this._cleanPath(path)).split('/').pop() || 'download';
    // Strip only genuinely illegal filesystem characters. `\w` must NOT be
    // used as a whitelist here: it is ASCII-only, so every non-ASCII name
    // (中文, кириллица, accents, …) collapsed to `_` and the archive came out
    // as `_.zip`. Path traversal is already rejected by `_safeEntryName`.
    // eslint-disable-next-line no-control-regex
    const safe = base.replace(/[\u0000-\u001f<>:"/\\|?*]+/g, '_').trim();
    return `${safe || 'download'}.zip`;
  }

  /**
   * Trigger a traditional browser download via a temporary `<a download>`.
   * @param {Blob} blob
   * @param {string} filename
   * @returns {void}
   * @private
   */
  _triggerBrowserDownload(blob, filename) {
    const url = URL.createObjectURL(blob);
    const a = document.createElement('a');
    a.href = url;
    a.download = filename;
    document.body.appendChild(a);
    a.click();
    a.remove();
    // Revoke once the download has had a chance to start.
    setTimeout(() => URL.revokeObjectURL(url), 60000);
  }

  /**
   * Stream a decompressed chunk to disk, keeping memory bounded regardless
   * of file size (no whole-file buffering).
   *
   * The destination writable is opened exactly once per file and written in
   * **append mode** (`writable.write(data)` without an explicit `position`).
   * The engine awaits this callback, so chunks for a file arrive strictly in
   * order, making append writes correct for both fresh and resumed
   * downloads. Crucially, this avoids per-write
   * `{ type: 'write', position }` calls, which in Chromium can spawn a fresh
   * `.crswap` swap file per write and leave the target file empty on close —
   * the single `createWritable()` + sequential writes + one `close()` below
   * commits the swap file atomically.
   * @param {string} path virtual path
   * @param {number} offset byte offset (informational; writes append)
   * @param {Uint8Array} data decompressed chunk
   * @returns {Promise<void>}
   * @private
   */
  async _onWriteChunk(path, offset, data) {
    if (this._fallback) {
      let buf = this._fallback.buffers.get(path);
      if (!buf) {
        buf = { chunks: [], len: 0, crc: 0xffffffff };
        this._fallback.buffers.set(path, buf);
        this._fallback.order.push(path);
      }
      if (offset < buf.len) {
        this._fallback.buffered = Math.max(0, this._fallback.buffered - buf.len);
        buf.chunks = [];
        buf.len = 0;
        buf.crc = 0xffffffff;
      }
      buf.chunks.push(data);
      buf.len += data.length;
      if (this._fallback.isFolder) {
        buf.crc = crc32Update(buf.crc, data);
      }
      this._fallback.buffered += data.length;
      const max = this._maxFallbackBytes();
      if (max > 0 && this._fallback.buffered > max) {
        throw new LibfwError(
          `browser download buffered more than the ${max}-byte in-memory limit`,
          'too-large'
        );
      }
      return;
    }
    let entry = this._writables.get(path);
    if (entry && offset <= entry.lastOffset) {
      // The engine restarted this file (a network/protocol error triggered
      // an internal retry that re-delivers the same byte range). Abort the
      // still-open writable — discarding its uncommitted swap file — and
      // reopen fresh, otherwise the re-delivered prefix would be appended a
      // second time and the committed file silently corrupted.
      this._writables.delete(path);
      try {
        await entry.writable.abort();
      } catch {
        /* best-effort discard */
      }
      entry = undefined;
    }
    if (!entry) {
      const { dir, name, handle } = await this._ensureFileHandle(path);
      this._fileHandles.set(path, handle);
      // A true resume (first chunk at offset > 0) keeps the existing prefix
      // on disk; a fresh download opens a truncating writable.
      const isResume = offset > 0;
      if (!isResume) {
        // Remove any orphaned `.crswap` left behind by a crashed/aborted run
        // so a stale swap file can never shadow the new write.
        await this._removeSwapFile(dir, name);
      }
      const writable = await handle.createWritable(
        isResume ? { keepExistingData: true } : undefined
      );
      if (isResume) {
        // `createWritable({ keepExistingData: true })` KEEPS the existing
        // bytes but still positions the stream at 0 — it is not an append. A
        // resumed tail written without seeking would overwrite the prefix and
        // then close, leaving a file that is only the tail (measured: a
        // 20 MiB download resumed at 6.8 MiB produced a 14.1 MiB, corrupt
        // file). Seek past what is already on disk so the tail really
        // appends; `_loadResumeState` clamped `offset` to the on-disk length.
        const existing = (await handle.getFile()).size;
        if (existing < offset) {
          // The prefix we are asked to resume past is not on disk: appending
          // would leave a hole. Fail loudly instead of committing a corrupt
          // file (the caller can retry, which restarts cleanly).
          await this._discardWritable(path, writable);
          throw new LibfwError(
            `cannot resume \`${path}\`: only ${existing} of ${offset} bytes are on disk`,
            'storage'
          );
        }
        try {
          await writable.seek(offset);
        } catch (err) {
          await this._discardWritable(path, writable);
          throw new LibfwError(
            `cannot resume \`${path}\`: the destination cannot be seeked (${err?.message ?? err})`,
            'storage'
          );
        }
      }
      entry = { writable, dir, name, lastOffset: offset };
      this._writables.set(path, entry);
    }
    entry.lastOffset = offset;
    await entry.writable.write(data);
  }

  /**
   * Whether a download checkpoint (a durable prefix on disk) is due, and
   * advance the per-path plan when it is.
   *
   * Called from the `saveState` callback, which the engine invokes every
   * `RESUME_SAVE_EVERY` (4 MiB) bytes. Returning `false` is cheap and keeps
   * both the IndexedDB write and the `close()`/reopen cycle — the expensive
   * part — off the hot path. See `CHECKPOINT_*` for why the cadence is tied to
   * the file size instead of the engine's fixed interval.
   *
   * @param {string} path virtual path
   * @param {number} offset durable offset reported by the engine
   * @returns {boolean} whether to checkpoint now
   * @private
   */
  _checkpointDue(path, offset) {
    const size = this._fileSizes.get(path) || 0;
    let plan = this._checkpointPlan.get(path);
    if (!plan) {
      const step = size > 0
        ? Math.min(Math.max(Math.floor(size / CHECKPOINT_FRACTION), CHECKPOINT_MIN_BYTES), CHECKPOINT_MAX_BYTES)
        : CHECKPOINT_MIN_BYTES;
      // The first publish is always cheap (tiny prefix), and it is what makes a
      // very early crash resumable. Later ones follow the plan's gap.
      plan = { next: offset + Math.min(step, CHECKPOINT_MIN_BYTES), step };
      this._checkpointPlan.set(path, plan);
      return true;
    }
    if (offset < plan.next) return false;
    plan.next = offset + plan.step;
    return true;
  }

  /**
   * Commit the bytes received so far for a download to disk.
   *
   * `createWritable()` only publishes the file on `close()` — everything else
   * lives in a Chromium swap file (`.name.crswap`) that is DISCARDED when the
   * page dies. A hard refresh mid-download would therefore find a 0-byte (or
   * stale) target and restart from byte 0. This closes the writable
   * (publishing the prefix) and immediately reopens it with
   * `keepExistingData` + `seek`, leaving a resumable partial on disk at the
   * cost of one close/reopen per checkpoint (so: rarely — see
   * `_checkpointDue`).
   *
   * Called from the `saveState` callback, which the engine awaits between
   * chunks — no write for this path is in flight here.
   * @param {string} path
   * @param {number} offset durable offset reported by the engine
   * @returns {Promise<void>}
   * @private
   */
  async _checkpointDownload(path, offset) {
    const entry = this._writables.get(path);
    const handle = this._fileHandles.get(path);
    if (!entry || !handle || offset <= 0) return;
    let onDisk = 0;
    try {
      onDisk = (await handle.getFile()).size;
    } catch {
      return; // handle gone: nothing safe to commit
    }
    // Nothing new to publish (an earlier checkpoint already covers it), or
    // the engine is behind the bytes we committed: leave the stream alone.
    if (onDisk >= offset) return;
    try {
      await entry.writable.close();
    } catch {
      return; // keep the (still open) stream; the next chunk continues on it
    }
    try {
      const writable = await handle.createWritable({ keepExistingData: true });
      // The committed file now holds everything written so far; `close()`
      // published exactly `lastOffset` bytes, so appending resumes there.
      await writable.seek((await handle.getFile()).size);
      entry.writable = writable;
    } catch {
      // Reopening failed: forget the stream so the next chunk re-opens it
      // through the normal resume path (which re-validates the prefix).
      this._writables.delete(path);
    }
  }

  /**
   * Drop an open writable (and its uncommitted swap file) without failing the
   * caller. Used when a resume cannot be honoured so no partial/corrupt file
   * is committed.
   * @param {string} path
   * @param {FileSystemWritableFileStream} writable
   * @returns {Promise<void>}
   * @private
   */
  async _discardWritable(path, writable) {
    this._writables.delete(path);
    try {
      await writable.abort();
    } catch {
      /* best-effort discard */
    }
  }

  /**
   * Close the destination writable once a file's transfer completes.
   * @param {string} path virtual path
   * @returns {Promise<void>}
   * @private
   */
  async _onFileCompleted(path) {
    this._checkpointPlan.delete(path);
    this._fileSizes.delete(path);
    if (this._fallback) {
      // Nothing is open to flush in browser-download mode.
      this._emit({ type: 'fileCompleted', path });
      return;
    }
    if (this._writables.has(path)) {
      await this._closeWritable(path);
    } else {
      // No bytes were written this run — either a zero-byte file or a file
      // already fully on disk from a resume. Materialize the target so an
      // empty file still appears on disk. `getFileHandle({ create: true })`
      // only creates a missing file, so an already-complete (resumed) file
      // is never truncated here.
      try {
        await this._ensureFileHandle(path);
      } catch {
        /* best-effort: never fail the transfer on materialization errors */
      }
    }
    this._emit({ type: 'fileCompleted', path });
  }

  /**
   * Close (and forget) a file's writable, atomically committing the swap
   * file to its final name. Errors are propagated on normal completion so
   * disk-full or rename failures are never silently swallowed.
   * @param {string} path virtual path
   * @returns {Promise<void>}
   * @private
   */
  async _closeWritable(path) {
    const entry = this._writables.get(path);
    if (entry) {
      this._writables.delete(path);
      try {
        await entry.writable.close();
      } catch (err) {
        throw new LibfwError(
          `failed to finalize \`${path}\`: ${err?.message ?? err}`,
          'storage'
        );
      }
    }
  }

  /**
   * Resolve (and create, if needed) the file handle for a virtual path,
   * creating any parent directories along the way.
   * @param {string} path
   * @returns {Promise<{dir: FileSystemDirectoryHandle, name: string, handle: FileSystemFileHandle}>}
   * @private
   */
  async _ensureFileHandle(path) {
    // Map through the display-name resolver (sync or async) so fs-mode
    // streaming lands under the same names the browser fallback would use.
    const segments = splitPath(await this._safeEntryName(path));
    if (segments.length === 0) {
      throw new LibfwError(`invalid download path: ${path}`, 'path');
    }
    let dir = this._dirHandle;
    for (let i = 0; i < segments.length - 1; i += 1) {
      dir = await dir.getDirectoryHandle(segments[i], { create: true });
    }
    const name = this._singleFileName || segments[segments.length - 1];
    const handle = await dir.getFileHandle(name, { create: true });
    return { dir, name, handle };
  }

  /**
   * Delete a leftover Chromium swap file (`.<name>.crswap`) next to a file,
   * ignoring any error (no swap file, or permission denied).
   * @param {FileSystemDirectoryHandle} dir parent directory
   * @param {string} name target file name
   * @returns {Promise<void>}
   * @private
   */
  async _removeSwapFile(dir, name) {
    try {
      await dir.removeEntry(`.${name}.crswap`, { recursive: false });
    } catch {
      /* nothing to clean up */
    }
  }

  /**
   * Resolve a file handle for a virtual path WITHOUT creating it, so a
   * missing file returns `null` instead of throwing.
   * @param {string} path
   * @returns {Promise<FileSystemFileHandle|null>}
   * @private
   */
  async _resolveFileHandle(path) {
    if (!this._dirHandle) return null;
    try {
      // Same display-name mapping as `_ensureFileHandle` so a resume finds
      // the file already written under its resolved (display) name.
      const segments = splitPath(await this._safeEntryName(path));
      if (segments.length === 0) return null;
      let dir = this._dirHandle;
      for (let i = 0; i < segments.length - 1; i += 1) {
        dir = await dir.getDirectoryHandle(segments[i], { create: false });
      }
      const name = this._singleFileName || segments[segments.length - 1];
      return await dir.getFileHandle(name, { create: false });
    } catch {
      return null; // missing dir or file, or no FS API
    }
  }

  /**
   * Load a persisted resume-state `{etag, offset}`, clamping the download
   * `offset` down to the ACTUAL number of bytes committed on disk.
   *
   * `createWritable()` only commits to the real file on `close()`, so a
   * download interrupted by a hard page kill leaves the persisted offset
   * AHEAD of the bytes actually on disk. Resuming from that stale offset
   * with `keepExistingData` would write past a prefix that isn't there,
   * leaving a silent gap in the file. Clamping to the real on-disk length
   * makes the resume pick up exactly where the file really ends.
   * @param {string} direction
   * @param {string} path
   * @returns {Promise<object|null>}
   * @private
   */
  async _loadResumeState(direction, path) {
    const state = await Idb.loadState(`${direction}:${path}`);
    if (!state) return null;
    // Only downloads that will append onto an on-disk file need the clamp;
    // uploads drive resume from the server's own received ranges.
    if (direction !== 'download') return state;
    const offset = Number(state.offset) || 0;
    if (offset <= 0) return state;
    const handle = await this._resolveFileHandle(path);
    if (!handle) {
      // No on-disk file to resume from: whatever offset was persisted has
      // nothing behind it. Restart from 0 instead of trusting a stale offset
      // that would make the engine skip the download entirely (producing an
      // empty/missing file while reporting "complete").
      return { ...state, offset: 0, size: 0 };
    }
    let diskLen = 0;
    try {
      diskLen = (await handle.getFile()).size;
    } catch {
      return state;
    }
    // Clamp to the bytes actually on disk. If nothing was committed (hard
    // kill before any close), resume from 0 so the whole file is fetched
    // again rather than leaving a gap.
    const clamped = Math.min(offset, diskLen);
    return { ...state, offset: clamped, size: clamped };
  }

  /**
   * Close all still-open writable streams (flush to disk). Called on
   * success, failure or cancellation of a transfer.
   * @returns {Promise<void>}
   * @private
   */
  async _flushWritables() {
    const pending = [...this._writables.entries()].map(async ([path, entry]) => {
      this._writables.delete(path);
      try {
        await entry.writable.close();
      } catch {
        /* best-effort flush */
      }
    });
    await Promise.allSettled(pending);
  }

  /**
   * Reconcile persisted download resume offsets with the bytes actually
   * committed to disk.
   *
   * `createWritable()` only commits to the real file on `close()`, so an
   * interrupted download's on-disk length can be ahead of (or behind) the
   * engine's periodically-saved offset. Overwriting each file's stored
   * offset with its real size keeps the append-based resume consistent:
   * the next transfer resumes exactly where the file on disk ends.
   * @returns {Promise<void>}
   * @private
   */
  async _syncResumeOffsets() {
    for (const [path, handle] of this._fileHandles) {
      const etag = this._downloadEtags.get(path);
      if (!etag) {
        // Do not stamp a fresh download's partial bytes onto a stale ETag
        // from an earlier version before the server's new ETag was seen.
        continue;
      }
      try {
        const file = await handle.getFile();
        const size = file.size;
        // The record may not exist yet: with checkpointing off nothing wrote
        // one. Persist it here so a cancel/failure still resumes from the bytes
        // that `_flushWritables` just committed.
        await Idb.saveState(`download:${path}`, { etag, offset: size, size });
      } catch {
        /* best-effort */
      }
    }
    this._fileHandles.clear();
    this._downloadEtags.clear();
  }

  // -------------------------------------------------------------- uploads

  /**
   * Upload files to the server.
   *
   * If `files` is omitted, `showDirectoryPicker()` is used to select a
   * local folder whose structure is mirrored on the server. Otherwise
   * `files` may be a `FileList`, an array of `File`s, an array of
   * `{ file, relPath }` wrappers (custom per-file virtual paths, passed
   * verbatim to `resolveUploadPath`), or an array of
   * `{ path, size, mtime }` plan entries (when you want to drive reading
   * yourself).
   *
   * @param {string} token bearer token
   * @param {FileList|File[]|Array<{file:File,relPath?:string}>|Array<{path:string,size:number,mtime:number}>} [files]
   * @returns {Promise<number>} total bytes uploaded
   * @throws {LibfwError}
   */
  async upload(token, files) {
    // Snapshot the FileList synchronously before any await so clearing
    // `input.value` after the change event cannot empty it.
    if (
      files !== undefined &&
      files !== null &&
      !Array.isArray(files) &&
      typeof files[Symbol.iterator] === 'function'
    ) {
      files = Array.from(files);
    }
    return this._withTransferLock(async () => {
      const engine = await this._ready();
      this._uploadFiles.clear();
      this._uploadPlan = [];

      if (files === undefined || files === null) {
        if (typeof window === 'undefined' || typeof window.showDirectoryPicker !== 'function') {
          throw new LibfwError('File System Access API is not available in this browser', 'unsupported');
        }
        const dir = await this._pickDirectory();
        this._dirHandle = dir;
        this._uploadPlan = await this._collectDirectoryFiles(dir, '', new Set());
      } else {
        this._uploadPlan = await this._collectProvidedFiles(files);
      }

      try {
        return await engine.upload(this._options.baseUrl, token);
      } catch (err) {
        throw toLibfwError(err);
      }
    });
  }

  /**
   * Walk a directory handle and build the upload plan, applying
   * `options.resolveUploadPath` when configured.
   * @param {FileSystemDirectoryHandle} dir
   * @param {string} prefix virtual path prefix
   * @param {Set<string>} [seen] duplicate-path guard
   * @returns {Promise<Array<{path:string,size:number,mtime:number}>>}
   * @private
   */
  async _collectDirectoryFiles(dir, prefix, seen = new Set()) {
    const plan = [];
    const resolve = this._options.resolveUploadPath;
    for await (const [name, handle] of dir.entries()) {
      const defaultPath = prefix ? `${prefix}/${name}` : name;
      if (handle.kind === 'directory') {
        plan.push(...(await this._collectDirectoryFiles(handle, defaultPath, seen)));
      } else {
        const file = await handle.getFile();
        let path = defaultPath;
        if (typeof resolve === 'function') {
          const mapped = await resolve(file, defaultPath);
          if (mapped != null) path = String(mapped);
        }
        if (seen.has(path)) {
          throw new LibfwError(`duplicate upload path: ${path}`, 'path');
        }
        seen.add(path);
        this._uploadFiles.set(path, file);
        plan.push({ path, size: file.size, mtime: Math.floor(file.lastModified / 1000) });
      }
    }
    plan.sort((a, b) => (a.path < b.path ? -1 : a.path > b.path ? 1 : 0));
    return plan;
  }

  /**
   * Build the upload plan from a FileList / File[] / plan array.
   * @param {FileList|File[]|Array} files
   * @returns {Promise<Array<{path:string,size:number,mtime:number}>>}
   * @private
   */
  async _collectProvidedFiles(files) {
    if (Array.isArray(files) && files.length > 0 && typeof files[0] === 'object' && files[0] !== null && 'path' in files[0] && !(files[0] instanceof File)) {
      // Caller-supplied plan (no File objects → they must provide readFile).
      return files.map((f) => ({
        path: String(f.path),
        size: Number(f.size) || 0,
        mtime: Number(f.mtime) || 0,
      }));
    }
    const list = Array.from(files || []);
    const plan = [];
    const resolve = this._options.resolveUploadPath;
    const seen = new Set();
    for (const entry of list) {
      // Accept bare `File`s as well as wrappers like `{ file, relPath }`;
      // the resolver receives the ORIGINAL entry so caller-side metadata
      // (e.g. a custom `relPath`) is visible without WeakMap workarounds.
      const file = entry instanceof File ? entry : entry && entry.file instanceof File ? entry.file : null;
      if (!file) continue;
      // A wrapper-provided `relPath` is the most specific default; fall
      // back to the browser-provided relative path, then the file name.
      const defaultPath =
        (entry && typeof entry === 'object' && typeof entry.relPath === 'string' && entry.relPath
          ? entry.relPath
          : null) ||
        file.webkitRelativePath ||
        file.name;
      // The resolver may be async; a `null`/`undefined` mapping falls back
      // to the default path (same leniency as `resolveDisplayName`).
      let path = defaultPath;
      if (typeof resolve === 'function') {
        const mapped = await resolve(entry, defaultPath);
        if (mapped != null) path = String(mapped);
      }
      // A mapping that collides would silently shadow one File with another
      // (_uploadFiles keeps only the last) and upload the same path twice.
      if (seen.has(path)) {
        throw new LibfwError(`duplicate upload path: ${path}`, 'path');
      }
      seen.add(path);
      this._uploadFiles.set(path, file);
      plan.push({ path, size: file.size, mtime: Math.floor(file.lastModified / 1000) });
    }
    plan.sort((a, b) => (a.path < b.path ? -1 : a.path > b.path ? 1 : 0));
    return plan;
  }

  /**
   * Engine callback: current upload plan.
   * @returns {Promise<Array<{path:string,size:number,mtime:number}>>}
   * @private
   */
  async _getFileList() {
    return this._uploadPlan;
  }

  /**
   * Engine callback: read `length` bytes of an upload file at `offset`.
   * @param {string} path
   * @param {number} offset
   * @param {number} length
   * @returns {Promise<Uint8Array>}
   * @private
   */
  async _readFile(path, offset, length) {
    const file = this._uploadFiles.get(path);
    if (!file) {
      throw new LibfwError(`upload source not found: ${path}`, 'storage');
    }
    const blob = file.slice(offset, offset + length);
    const buffer = await blob.arrayBuffer();
    return new Uint8Array(buffer);
  }

  /**
   * Engine callback: a `Blob` view of `length` bytes of an upload file.
   *
   * Used by the pass-through path (`compress: false`): the engine hands this
   * `Blob` straight to `XMLHttpRequest`, so the browser streams the range out
   * of the file and no byte is read into JS or copied into WASM. Keeps the
   * promise shape of {@link LibfwClient#_readFile} because the engine awaits
   * every file callback.
   * @param {string} path
   * @param {number} offset
   * @param {number} length
   * @returns {Promise<Blob>}
   * @private
   */
  async _readFileBlob(path, offset, length) {
    const file = this._uploadFiles.get(path);
    if (!file) {
      throw new LibfwError(`upload source not found: ${path}`, 'storage');
    }
    return file.slice(offset, offset + length);
  }

  // ------------------------------------------------------------- controls

  /** Pause the active transfer (state → `paused`). */
  pause() {
    if (this._engine) this._engine.pause();
  }

  /** Resume a paused transfer. */
  resume() {
    if (this._engine) this._engine.resume();
  }

  /** Cancel the active transfer (state → `failed`). */
  cancel() {
    if (this._engine) this._engine.cancel();
  }

  /**
   * Current engine state: `idle | downloading | uploading | paused |
   * completed | failed`.
   * @returns {string}
   */
  state() {
    return this._engine ? this._engine.state() : 'idle';
  }

  /**
   * Progress in `[0, 1]`.
   * @returns {number}
   */
  progress() {
    return this._engine ? this._engine.progress() : 0;
  }

  /**
   * Bytes transferred so far.
   * @returns {number}
   */
  doneBytes() {
    return this._engine ? this._engine.done_bytes() : 0;
  }

  /**
   * Total bytes to transfer.
   * @returns {number}
   */
  totalBytes() {
    return this._engine ? this._engine.total_bytes() : 0;
  }

  /**
   * Live adaptive-tuning status: `{ phase, params, stats, capsHash }`.
   *
   * - `phase`: `uninitialized | ramping | settled | degraded`
   * - `params`: `{ concurrency, uploadWindow, downloadWindow, chunkSize,
   *   compressLevel }` — the parameters the engine is currently tuned to
   * - `stats`: `{ rttMs, mbps }` — EWMA request RTT and last-window
   *   throughput of the most recent transfer
   *
   * `null` until the WASM engine is initialised.
   * @returns {object|null}
   */
  tuneStatus() {
    return this._engine ? this._engine.tune_state() : null;
  }

  // ------------------------------------------------------------- resume store

  /**
   * Delete persisted resume state (IndexedDB).
   *
   * Pass a direction to wipe only that transfer's state, leaving the other
   * direction intact — the targeted replacement for clearing the whole store
   * before every transfer:
   *
   * - `await client.clearResumeStore('download')` — drop all download state.
   * - `await client.clearResumeStore('upload')` — drop all upload state.
   * - `await client.clearResumeStore()` — wipe everything (whole-store clear).
   *
   * @param {'upload'|'download'} [direction] restrict to one direction
   * @returns {Promise<number>} number of records removed
   */
  async clearResumeStore(direction) {
    if (direction !== undefined && direction !== 'upload' && direction !== 'download') {
      throw new LibfwError(
        `clearResumeStore: expected 'upload' | 'download' | undefined, got ${JSON.stringify(direction)}`,
        'path'
      );
    }
    if (direction === undefined) {
      return Idb.clear();
    }
    return Idb.clearDirection(direction);
  }
}

export default LibfwClient;
