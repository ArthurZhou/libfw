# libfw

面向 Rust 的流式文件与目录传输库：提供可续传的 HTTP 传输、并行 `Range` 下载、
并发乱序分块上传、分块 zstd（`zrip`）压缩、自适应调优，以及官方原生 Rust 与
浏览器（WASM）客户端。

```text
            ┌──────────────── libfw-core（契约层）───────────────────┐
            │ claims · verifier · validator · storage · ranges · codec│
            └───────────────┬───────────────────────┬────────────────┘
                            │                       │
        ┌───────────────────▼──────────┐  ┌─────────▼──────────────────┐
        │ libfw-server（axum 路由）    │  │ libfw-client               │
        │ FsStorage · Range/ETag · zrip│  │ native(reqwest) + wasm     │
        └──────────────────────────────┘  └─────────┬──────────────────┘
                                                    │
                                          sdk/（npm，ESM + WASM）
```

- **双向可续传。** 下载基于校验过的 `ETag`/偏移续传（取消/失败后必然续传；硬崩溃
  需开启 `checkpointDownloads`）；上传从服务端会话临时文件续传，仅补发缺失字节区间。
- **请求级并行。** 下载使用并发 `Range` GET，上传使用并发分块 POST，单个请求
  停滞不会阻塞其余传输。
- **有界内存。** 两端均使用 64 KiB 流式缓冲与有界在途窗口；上传通过原子重命名
  提交。
- **协商压缩。** 默认开启 `zrip`（zstd）分块压缩，服务端对压缩级别夹取并在响应
  中回显实际级别。
- **可插拔鉴权与存储。** 通过 `TokenVerifier` + `Validator` 接入自有鉴权体系
  （libfw 不签发 token），通过 `StorageBackend` + `UploadSink` 接入自定义存储
  （内置 `FsStorage`）。
- **可选路径隐私。** `PathCodec` 支持可读别名（`MountPathCodec`）或
  AES-256-GCM 影子路径（`EncryptedPathCodec`）以隐藏真实目录结构。
- **自适应调优。** 基于真实传输流量与公开的 `/capabilities` 契约动态调整并发与
  分块大小。

**运行要求：** Rust 1.85+（2024 edition）。浏览器中直接读写本地目录与下载续传
依赖 File System Access API（Chromium 内核浏览器）；不支持该 API 的浏览器会
自动回退为内存缓冲下载，并将目录打包为 `.zip` 文件保存。

## 文档

| 指南 | 中文 | English |
| --- | --- | --- |
| 概览与快速开始 | 本文件 | [README.md](./README.md) |
| 鉴权与 `TokenVerifier` | [docs/authorization.zh-CN.md](./docs/authorization.zh-CN.md) | [docs/authorization.md](./docs/authorization.md) |
| 服务端集成 | [docs/server-integration.zh-CN.md](./docs/server-integration.zh-CN.md) | [docs/server-integration.md](./docs/server-integration.md) |
| HTTP 协议参考 | [docs/protocol.zh-CN.md](./docs/protocol.zh-CN.md) | [docs/protocol.md](./docs/protocol.md) |
| 原生 Rust 客户端 | [docs/native-client.zh-CN.md](./docs/native-client.zh-CN.md) | [docs/native-client.md](./docs/native-client.md) |
| 自适应调优与并发模型 | [docs/tuning.zh-CN.md](./docs/tuning.zh-CN.md) | [docs/tuning.md](./docs/tuning.md) |
| 浏览器 SDK | [sdk/README.md](./sdk/README.md) | — |
| axum 示例服务 | [examples/axum-server/README.zh-CN.md](./examples/axum-server/README.zh-CN.md) | [English](./examples/axum-server/README.md) |
| actix-web 示例服务 | [examples/actix-server/README.zh-CN.md](./examples/actix-server/README.zh-CN.md) | [English](./examples/actix-server/README.md) |
| Rust 客户端 CLI | [examples/rust-client/README.zh-CN.md](./examples/rust-client/README.zh-CN.md) | [English](./examples/rust-client/README.md) |
| API 参考 | [docs.rs/libfw-core](https://docs.rs/libfw-core) · [libfw-server](https://docs.rs/libfw-server) · [libfw-client](https://docs.rs/libfw-client) | — |

完整文档索引见 [docs/README.md](./docs/README.md)。

## 仓库结构

```text
crates/
  libfw-core/      claims、鉴权与存储 trait、压缩、区间、路径 codec、能力声明
  libfw-server/    axum 路由与 handler、FsStorage、会话临时文件管理
  libfw-client/    传输引擎：native（reqwest）+ wasm（wasm-bindgen）
examples/
  axum-server/     完整示例：HTTP API + 内嵌 Web UI（`/`）
  actix-server/    最小 actix-web 集成（仅 API）
  rust-client/     原生 CLI：ls / download / upload / capabilities
sdk/               libfw-client npm 包（ESM + TS 类型 + WASM）
docs/              架构、协议、鉴权、集成、调优指南
tests/             Playwright 端到端用例 + Node 单测
```

## 快速开始

```bash
# 1.（可选，Web UI 需要）构建一次 WASM 引擎
wasm-pack build crates/libfw-client --target web --out-dir ../../sdk/pkg --release

# 2. 启动示例服务（存储目录：./data，端口：8080，token：dev-token）
cargo run -p axum-server -- data 8080
```

打开 <http://127.0.0.1:8080/> 使用 Web UI，或直接调用 HTTP API：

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

## 服务端

```rust
use std::sync::Arc;
use libfw_core::auth::{AuthError, PathValidator, TokenVerifier};
use libfw_core::claims::{Permission, TokenClaims};
use libfw_server::{router, FsStorage, ServerState};

#[derive(Clone)]
struct MyVerifier;

impl TokenVerifier for MyVerifier {
    fn verify(&self, token: &str) -> Result<TokenClaims, AuthError> {
        // 生产环境替换为 JWT / HMAC / 内省 — 见 docs/authorization.zh-CN.md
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

// GET|HEAD|POST /file/{*path}、GET /dir[/{*path}]、GET /capabilities
let app = router(state);
```

使用 `.nest("/api", router(state))` 挂载到子路径。完整配置项、自定义
`StorageBackend`、`PathCodec` 及非 axum 集成见
[docs/server-integration.zh-CN.md](./docs/server-integration.zh-CN.md)，生产级
验证器与授权器实现见 [docs/authorization.zh-CN.md](./docs/authorization.zh-CN.md)。

## 原生 Rust 客户端

```rust
use libfw_client::{ClientConfig, native::NativeClient};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let config = ClientConfig { auto_tune: true, ..ClientConfig::default() };
    let client = NativeClient::new("http://127.0.0.1:8080", "dev-token", config);

    let bytes = client.download_file("docs/plan.pdf", "./plan.pdf").await?;
    println!("已下载 {bytes} 字节（0 表示本地已是最新）");

    client.upload_file("./plan.pdf".as_ref(), "archive/plan.pdf").await?;
    Ok(())
}
```

在多任务间通过 `Arc<NativeClient>` 共享实例，以复用连接池与内存中的调优状态。
详见 [docs/native-client.zh-CN.md](./docs/native-client.zh-CN.md) 与
[docs/tuning.zh-CN.md](./docs/tuning.zh-CN.md)。

## 浏览器 SDK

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

安装方式、配置选项、IndexedDB 续传、ZIP 兜底与事件列表见
[sdk/README.md](./sdk/README.md)。

## 构建与测试

```bash
cargo build --workspace                  # 原生工作区构建
cargo test --workspace                   # 单测 + 集成测试
cargo doc --no-deps --workspace --open   # rustdoc
npm run test:unit                        # Node 单测（ZIP 写入器）

# WASM 引擎与可选 UMD 打包
wasm-pack build crates/libfw-client --target web --out-dir ../../sdk/pkg --release
npm --prefix sdk run build:umd
```

Playwright 端到端测试位于 `tests/e2e/`（`e2e:matrix`、`e2e:resume`、
`e2e:resume-fs`、`e2e:download`、`e2e:tune`、`e2e:tune-cache`、`e2e:refresh`），
针对运行中的 `axum-server` 执行（环境变量：`BASE`、`TOKEN`、`LIBFW_DATA`、
`LIBFW_TMP`、`CHROME` / `BROWSER_CHANNEL`）。

Feature 开关：`libfw-core/path-encrypt`（由 `libfw-server/path-encrypt` 转发）
启用 `EncryptedPathCodec`。

## 许可证

MIT
