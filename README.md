# libfw

Resumable, parallel HTTP file and folder transfer for Rust — with concurrent
`Range` downloads, out-of-order chunked uploads, per-block zstd (`zrip`)
compression, adaptive tuning, and official native Rust and browser (WASM)
clients.

```text
            ┌──────────────── libfw-core (contracts) ─────────────────┐
            │ claims · verifier · validator · storage · ranges · codec │
            └───────────────┬───────────────────────┬─────────────────┘
                            │                       │
        ┌───────────────────▼──────────┐  ┌─────────▼──────────────────┐
        │ libfw-server (axum router)   │  │ libfw-client               │
        │ FsStorage · Range/ETag · zrip│  │ native (reqwest) + wasm    │
        └──────────────────────────────┘  └─────────┬──────────────────┘
                                                    │
                                          sdk/ (npm, ESM + WASM)
```

- **Resumable in both directions.** Downloads resume against a validated
  `ETag`/offset (always after a cancel/failure; after a hard crash when
  `checkpointDownloads` is on); uploads resume from a server-side session
  temp, sending only missing byte ranges.
- **Request-level parallelism.** Downloads issue concurrent `Range` GETs and
  uploads issue concurrent chunk POSTs, so a single stalled request does not
  block the rest.
- **Bounded memory.** Streaming 64 KiB I/O buffers and bounded in-flight
  windows on both sides; uploads commit via atomic rename.
- **Negotiated compression.** Optional `zrip` (zstd) framing per transfer,
  enabled by default, with server-clamped levels echoed on responses.
- **Pluggable auth and storage.** Implement `TokenVerifier` + `Validator` for
  your own auth system (libfw never issues tokens) and `StorageBackend` +
  `UploadSink` for custom storage (`FsStorage` is built in).
- **Optional path privacy.** `PathCodec` hides real directory layouts behind
  readable aliases (`MountPathCodec`) or AES-256-GCM shadows
  (`EncryptedPathCodec`).
- **Adaptive tuning.** Measures RTT and throughput over real transfers against
  a public `/capabilities` contract.

**Requirements:** Rust 1.85+ (2024 edition). In browsers, direct folder access
and resumable downloads use the File System Access API (Chromium-based
browsers); browsers without it automatically fall back to buffering in memory
and downloading folders as a `.zip` archive.

## Documentation

| Guide | English | 中文 |
| --- | --- | --- |
| Overview & quick start | this file | [README.zh-CN.md](./README.zh-CN.md) |
| Authorization & `TokenVerifier` | [docs/authorization.md](./docs/authorization.md) | [docs/authorization.zh-CN.md](./docs/authorization.zh-CN.md) |
| Server integration | [docs/server-integration.md](./docs/server-integration.md) | [docs/server-integration.zh-CN.md](./docs/server-integration.zh-CN.md) |
| HTTP protocol reference | [docs/protocol.md](./docs/protocol.md) | [docs/protocol.zh-CN.md](./docs/protocol.zh-CN.md) |
| Native Rust client | [docs/native-client.md](./docs/native-client.md) | [docs/native-client.zh-CN.md](./docs/native-client.zh-CN.md) |
| Adaptive tuning & concurrency | [docs/tuning.md](./docs/tuning.md) | [docs/tuning.zh-CN.md](./docs/tuning.zh-CN.md) |
| Browser SDK | [sdk/README.md](./sdk/README.md) | — |
| axum demo server | [examples/axum-server/README.md](./examples/axum-server/README.md) | [中文](./examples/axum-server/README.zh-CN.md) |
| actix-web example server | [examples/actix-server/README.md](./examples/actix-server/README.md) | [中文](./examples/actix-server/README.zh-CN.md) |
| Rust client CLI | [examples/rust-client/README.md](./examples/rust-client/README.md) | [中文](./examples/rust-client/README.zh-CN.md) |
| API reference | [docs.rs/libfw-core](https://docs.rs/libfw-core) · [libfw-server](https://docs.rs/libfw-server) · [libfw-client](https://docs.rs/libfw-client) | — |

See [docs/README.md](./docs/README.md) for the full documentation index.

## Workspace layout

```text
crates/
  libfw-core/      claims, auth & storage traits, compression, ranges, codecs, capabilities
  libfw-server/    axum router & handlers, FsStorage, session temp management
  libfw-client/    transfer engine: native (reqwest) + wasm (wasm-bindgen)
examples/
  axum-server/     full demo: HTTP API + embedded web UI at `/`
  actix-server/    minimal actix-web integration (API only)
  rust-client/     native CLI: ls / download / upload / capabilities
sdk/               libfw-client npm package (ESM + TS types + WASM)
docs/              architecture, protocol, auth, integration, tuning guides
tests/             Playwright e2e suites + Node unit tests
```

## Quick start

```bash
# 1. (optional, for the web UI) build the WASM engine once
wasm-pack build crates/libfw-client --target web --out-dir ../../sdk/pkg --release

# 2. run the demo server (storage: ./data, port: 8080, token: dev-token)
cargo run -p axum-server -- data 8080
```

Open <http://127.0.0.1:8080/> for the web UI, or call the HTTP API directly:

```bash
BASE=http://127.0.0.1:8080
TOKEN=dev-token

curl -s "$BASE/capabilities"

META=$(printf '{"path":"dir/a.txt","size":11}' | base64 -w0)
curl -X POST "$BASE/file/dir/a.txt" \
  -H "Authorization: Bearer $TOKEN" \
  -H "x-libfw-file-meta: $META" \
  --data-binary "hello world"

curl -H "Authorization: Bearer $TOKEN" -H 'Range: bytes=0-4' "$BASE/file/dir/a.txt"
curl -H "Authorization: Bearer $TOKEN" "$BASE/dir/dir"
```

## Server

```rust
use std::sync::Arc;
use libfw_core::auth::{AuthError, PathValidator, TokenVerifier};
use libfw_core::claims::{Permission, TokenClaims};
use libfw_server::{router, FsStorage, ServerState};

#[derive(Clone)]
struct MyVerifier;

impl TokenVerifier for MyVerifier {
    fn verify(&self, token: &str) -> Result<TokenClaims, AuthError> {
        // Replace with JWT / HMAC / introspection — see docs/authorization.md
        if token.is_empty() {
            return Err(AuthError::MissingToken);
        }
        Ok(TokenClaims {
            sub: token.to_string(),
            exp: None,
            permissions: vec![Permission::Read, Permission::Write],
            allowed_paths: vec!["/".into()],
        })
    }
}

let state = Arc::new(
    ServerState::builder()
        .storage(FsStorage::new("/srv/files"))
        .verifier(MyVerifier)
        .validator(PathValidator::new())
        .build(),
);

// GET|HEAD|POST /file/{*path}, GET /dir[/{*path}], GET /capabilities
let app = router(state);
```

Mount under a prefix with `.nest("/api", router(state))`. See
[docs/server-integration.md](./docs/server-integration.md) for `ServerState`
options, custom `StorageBackend`s, `PathCodec`s, and non-axum integration, and
[docs/authorization.md](./docs/authorization.md) for production verifiers and
validators.

## Native Rust client

```rust
use libfw_client::{ClientConfig, native::NativeClient};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let config = ClientConfig { auto_tune: true, ..ClientConfig::default() };
    let client = NativeClient::new("http://127.0.0.1:8080", "dev-token", config);

    let bytes = client.download_file("docs/plan.pdf", "./plan.pdf").await?;
    println!("downloaded {bytes} bytes (0 = already complete)");

    client.upload_file("./plan.pdf".as_ref(), "archive/plan.pdf").await?;
    Ok(())
}
```

Share a single `Arc<NativeClient>` across tasks to reuse its connection pool
and in-memory tuning state. See [docs/native-client.md](./docs/native-client.md)
and [docs/tuning.md](./docs/tuning.md).

## Browser SDK

```js
import { LibfwClient } from 'libfw-client';

const client = new LibfwClient({
  baseUrl: '/',
  autoTune: true,
  onEvent: (e) => {
    if (e.type === 'progress') console.log(e.done, '/', e.total);
  },
});

await client.downloadFolder(token);
await client.upload(token, fileInput.files);
```

See [sdk/README.md](./sdk/README.md) for installation, options, IndexedDB
resume, ZIP fallback, and events.

## Building and testing

```bash
cargo build --workspace                  # native workspace
cargo test --workspace                   # unit + integration tests
cargo doc --no-deps --workspace --open   # rustdoc
npm run test:unit                        # Node unit tests (ZIP writer)

# WASM engine + optional UMD bundle
wasm-pack build crates/libfw-client --target web --out-dir ../../sdk/pkg --release
npm --prefix sdk run build:umd
```

Playwright end-to-end suites live in `tests/e2e/` (`e2e:matrix`, `e2e:resume`,
`e2e:resume-fs`, `e2e:download`, `e2e:tune`, `e2e:tune-cache`, `e2e:refresh`)
and run against a live `axum-server` instance (`BASE`, `TOKEN`, `LIBFW_DATA`,
`LIBFW_TMP`, `CHROME` / `BROWSER_CHANNEL`).

Feature flags: `libfw-core/path-encrypt` (re-exported by
`libfw-server/path-encrypt`) enables `EncryptedPathCodec`.

## License

MIT
