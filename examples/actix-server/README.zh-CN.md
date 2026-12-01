# libfw actix-web 示例服务

一个最小化的**纯 API** 集成示例，演示如何在 `actix-web` 中复用 `libfw-core`
契约与 `libfw-server` 辅助函数（`ServerState`、`FsStorage`、区间/ETag 解析与
zrip 压缩）。

需要内嵌 Web UI 与 `/capabilities` 的完整示例见
[examples/axum-server](../axum-server/README.zh-CN.md)。

## 运行

```bash
cargo run -p libfw-actix-server -- <存储目录> [端口]
# 默认：存储 ./data，端口 8081，token dev-token
```

## 路由

| 方法 | 路由 | 鉴权 | 用途 |
| --- | --- | --- | --- |
| `GET` / `HEAD` | `/file/{*path}` | 是 | 下载（`Range`、`ETag`、`If-Range`、`If-None-Match`、zrip）/ 元数据 |
| `POST` | `/file/{*path}` | 是 | 流式上传（顺序上传或可续传会话分块） |
| `GET` | `/dir` | 是 | 根目录列表（JSON） |
| `GET` | `/dir/{*path}` | 是 | 目录列表（JSON） |

所有路由均要求 `Authorization: Bearer dev-token`。本示例有意不提供
`/capabilities`，开启 `autoTune` / `auto_tune` 的客户端连接时会自动退回静态
配置。完整线路协议见 [docs/protocol.zh-CN.md](../../docs/protocol.zh-CN.md)。

## 配置

| 参数 / 变量 | 默认值 | 含义 |
| --- | --- | --- |
| `<存储目录>`（argv） | `./data` | 存储根目录（不存在则创建） |
| `<端口>`（argv） | `8081` | 监听 `127.0.0.1` 的端口 |
| `LIBFW_TEMP_DIR` | 未设置 | 存放上传中临时文件的目录（与存储根目录分离） |

```bash
LIBFW_TEMP_DIR=/var/tmp/libfw-staging cargo run -p libfw-actix-server -- data 8081
```

## 试试 API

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

## 说明

- 开发用验证器只接受字面量 `dev-token` 并授予全部读写权限。对外暴露前请替换
  为真实的 `TokenVerifier`，见
  [docs/authorization.zh-CN.md](../../docs/authorization.zh-CN.md)。
- 后台任务会按 `ServerState` 的默认周期与 TTL 清理过期的上传会话临时文件。
