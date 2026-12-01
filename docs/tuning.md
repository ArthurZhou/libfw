# Adaptive tuning and concurrency

Both the native Rust client and the browser SDK share the same request-budget
model and adaptive tuning engine.

## Concurrency and memory budget

Three knobs control parallelism:

- `concurrency` — maximum number of files transferred in parallel (default `4`).
- `upload_window` / `uploadWindow` — in-flight chunk POSTs per file (default `8`).
- `download_window` / `downloadWindow` — in-flight `Range` GETs per file (default `4`).

The shared in-flight HTTP request budget is:

```text
request_budget = concurrency × max(upload_window, download_window)
```

Increasing a per-file window raises total network parallelism without requiring
a higher file-level `concurrency`.

On downloads, in-flight chunks are buffered for in-order writes, so peak memory
scales with `download_window × chunk_size`. When
`concurrency × window × chunk_size` exceeds the engine's memory cap, the
effective per-file window shrinks first (down to 2 requests per file) before
reducing `chunk_size`.

## How adaptive tuning works

When `auto_tune` / `autoTune` is enabled, the client fetches `GET /capabilities`
before starting transfers. If the server does not expose `/capabilities` (404),
tuning is disabled and the client uses its static configuration.

When `/capabilities` is available, the engine negotiates against the
advertised `min..=max` ranges:

1. **Seed** — Starts at the advertised minimums for `window` and `concurrency`,
   and seeds `chunk_size` from the client's configured value (clamped into the
   advertised range).
2. **Sample** — Measures RTT and throughput over 1-second EWMA windows using
   real transfer traffic.
3. **Ramp** — Increases the per-file window first, then cross-file concurrency,
   stopping once throughput plateaus or RTT rises sharply (`ramping → settled`).
4. **Chunk sizing** — `chunk_size` is derived from measured throughput rather
   than stepped in the ramp: it targets ~400 ms of transfer time per chunk,
   rounded down to a 64 KiB boundary and clamped to the advertised range and
   client memory cap. Both upload and download loops re-read the active window
   and chunk size before each batch, so mid-file updates apply immediately.
5. **Degradation and recovery** — Request errors halve the active window and
   concurrency (`degraded`). Parameters hold for two consecutive clean windows
   before settling again.

Very short transfers may finish before the first 1-second window closes,
leaving the phase in `ramping` at the initial values.

### Compression level policy

`compress_level` / `compressLevel` is a client policy, not a ramp dimension.
The client resolves `fast`, `balanced`, `max`, or a numeric level against the
server's advertised `zripLevels` range. With `auto`, the client benchmarks a
sample of the first uploaded file across the advertised range and selects the
level with the best bytes-saved-per-CPU trade-off.

## State lifetime and caching

| Runtime | Reuse | Persistence |
| --- | --- | --- |
| Native Rust (`NativeClient`) | Shared in memory across all transfers on the same client instance; reset on transfer failure | None (`tune_ttl_ms` is ignored); a new process re-measures the link |
| Browser SDK (`LibfwClient`) | Shared in memory and cached in `localStorage` | Keyed by `libfw.tune.v1.<upload\|download>.<origin>` |

Browser `localStorage` cache rules:

- Tagged with `Capabilities::caps_hash()` (`sha256-<hex>`). Any change in the
  server's `/capabilities` payload invalidates the cached entry.
- Expires `tuneTtlMs` (default 1 hour) after the ramp originally settled, not
  after last reuse.
- Discarded on transfer failure.
- Storage errors (private browsing, quota exceeded) are ignored and never fail
  a transfer.
- Set `tuneTtlMs: 0` to disable persistence and re-ramp on every session.

## Inspecting live state

- **Native Rust**: `client.tune_status()` returns `Option<NativeTuneStatus>`
  (`phase`, `params`, `stats`, `caps_hash`), and `NativeEvent::Tuning` fires on
  phase or parameter changes.
- **Browser SDK**: `client.tuneStatus()` returns `{ phase, params, stats,
  capsHash } | null`, and `onEvent` receives `{ type: 'tuning', phase, params,
  stats }`.
