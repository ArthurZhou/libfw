# libfw documentation

Start with the [project README](../README.md) for an overview and quick start,
then jump to the guide that matches your task.

| Guide | English | 中文 | Covers |
| --- | --- | --- | --- |
| Authorization | [authorization.md](./authorization.md) | [authorization.zh-CN.md](./authorization.zh-CN.md) | `TokenVerifier` (static, HMAC, JWT, JWKS, introspection), custom `Validator`, testing, production checklist |
| Server integration | [server-integration.md](./server-integration.md) | [server-integration.zh-CN.md](./server-integration.zh-CN.md) | axum and other frameworks, `ServerState`, storage backends, shadow paths, session cleanup, deployment |
| Protocol | [protocol.md](./protocol.md) | [protocol.zh-CN.md](./protocol.zh-CN.md) | routes, headers, download/upload algorithms, capabilities JSON, status codes, curl walkthrough |
| Native Rust client | [native-client.md](./native-client.md) | [native-client.zh-CN.md](./native-client.zh-CN.md) | `NativeClient` API, configuration, events, resume, cancellation, errors |
| Adaptive tuning | [tuning.md](./tuning.md) | [tuning.zh-CN.md](./tuning.zh-CN.md) | concurrency budget, memory caps, ramp algorithm, compression policy, caching |

Also see:

- [Browser SDK README](../sdk/README.md) — `LibfwClient` options and API,
  File System Access API behavior, ZIP fallback, events, errors.
- [axum example server](../examples/axum-server/README.md) ([中文](../examples/axum-server/README.zh-CN.md)) — demo server with embedded web UI.
- [actix-web example server](../examples/actix-server/README.md) ([中文](../examples/actix-server/README.zh-CN.md)) — minimal API-only integration.
- [Rust client CLI example](../examples/rust-client/README.md) ([中文](../examples/rust-client/README.zh-CN.md)) — runnable native CLI.
- API reference on docs.rs: [`libfw-core`](https://docs.rs/libfw-core),
  [`libfw-server`](https://docs.rs/libfw-server),
  [`libfw-client`](https://docs.rs/libfw-client).

## Reading order by goal

| Goal | Read |
| --- | --- |
| Serve files from a Rust app | [server-integration](./server-integration.md) → [authorization](./authorization.md) |
| Integrate custom token auth | [authorization](./authorization.md) |
| Implement or debug the wire protocol | [protocol](./protocol.md) |
| Embed the native Rust client | [native-client](./native-client.md) |
| Build a browser upload/download UI | [sdk/README.md](../sdk/README.md) |
| Tune throughput and concurrency | [tuning](./tuning.md) + [protocol (capabilities)](./protocol.md#capabilities) |
| Run the demo end to end | [README quick start](../README.md#quick-start) |
