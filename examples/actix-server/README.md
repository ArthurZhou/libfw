# libfw actix-web example server

A minimal **API-only** integration showing how to wire `libfw-core` contracts
and `libfw-server` helpers (`ServerState`, `FsStorage`, range/ETag parsing,
and zrip compression) into `actix-web`.

For a full demo with an embedded web UI and `/capabilities`, see
[examples/axum-server](../axum-server/README.md).

## Run

```bash
cargo run -p libfw-actix-server -- <storage-dir> [port]
# defaults: storage ./data, port 8081, token dev-token
```

## Routes

| Method | Route | Auth | Purpose |
| --- | --- | --- | --- |
| `GET` / `HEAD` | `/file/{*path}` | yes | download (`Range`, `ETag`, `If-Range`, `If-None-Match`, zrip) / metadata |
| `POST` | `/file/{*path}` | yes | streaming upload (sequential or resumable session chunks) |
| `GET` | `/dir` | yes | root directory listing (JSON) |
| `GET` | `/dir/{*path}` | yes | directory listing (JSON) |

All routes require `Authorization: Bearer dev-token`. This example omits
`/capabilities`, so clients with `autoTune` / `auto_tune` enabled fall back to
their static configuration. See [docs/protocol.md](../../docs/protocol.md) for
the full wire contract.

## Configuration

| Argument / variable | Default | Meaning |
| --- | --- | --- |
| `<storage-dir>` (argv) | `./data` | storage root (created if missing) |
| `<port>` (argv) | `8081` | listen port on `127.0.0.1` |
| `LIBFW_TEMP_DIR` | unset | directory for in-flight upload temps outside the storage root |

```bash
LIBFW_TEMP_DIR=/var/tmp/libfw-staging cargo run -p libfw-actix-server -- data 8081
```

## Try the API

```bash
BASE=http://127.0.0.1:8081
TOKEN=dev-token

META=$(printf '{"path":"dir/a.txt","size":11}' | base64 -w0)
curl -X POST "$BASE/file/dir/a.txt" \
  -H "Authorization: Bearer $TOKEN" \
  -H "x-libfw-file-meta: $META" \
  --data-binary "hello world"

curl -H "Authorization: Bearer $TOKEN" -H 'Range: bytes=0-4' "$BASE/file/dir/a.txt"
curl -H "Authorization: Bearer $TOKEN" "$BASE/dir/dir"
```

## Notes

- The dev verifier accepts the literal token `dev-token` with full read/write
  access. Replace it with a real `TokenVerifier` before exposing the server —
  see [docs/authorization.md](../../docs/authorization.md).
- Stale upload session temps are swept in the background using `ServerState`'s
  default cleanup interval and TTL.
