# 自适应调优与并发模型

原生 Rust 客户端与浏览器 SDK 共用同一套请求预算模型和自适应调优引擎。

## 并发与内存预算

并行度由三个参数控制：

- `concurrency` —— 同时传输的最大文件数（默认 `4`）。
- `upload_window` / `uploadWindow` —— 单文件上传的在途分块 POST 数（默认 `8`）。
- `download_window` / `downloadWindow` —— 单文件下载的在途 `Range` GET 数（默认 `4`）。

共享的在途 HTTP 请求总预算为：

```text
request_budget = concurrency × max(upload_window, download_window)
```

提高单文件窗口即可增加总网络并行度，无需同时调高文件级 `concurrency`。

下载路径需要缓冲在途分块以便按序写入，峰值内存约与
`download_window × chunk_size` 成正比。当
`concurrency × window × chunk_size` 超过引擎内存上限时，引擎会优先收缩单文件
窗口（最低降至每文件 2 个请求），而不是缩小 `chunk_size`。

## 自适应调优机制

开启 `auto_tune` / `autoTune` 后，客户端在传输前先请求 `GET /capabilities`。
如果服务端未提供 `/capabilities`（404），调优会自动关闭并退回静态配置。

获取 `/capabilities` 后，引擎在服务端声明的 `min..=max` 区间内运行：

1. **起步** —— 单文件窗口与跨文件并发从声明的最小值起步；`chunk_size` 以客户端
   配置的值为起点（夹取进声明区间）。
2. **采样** —— 基于真实传输流量，按 1 秒 EWMA 窗口统计 RTT 与吞吐。
3. **爬坡** —— 先抬升单文件窗口，再抬升跨文件并发；当吞吐趋平或 RTT 明显上升时
   停止（`ramping → settled`）。
4. **分块大小** —— `chunk_size` 不作为爬坡维度，而是跟随实测吞吐计算：目标为每块
   约 400 ms 的传输量，向下对齐到 64 KiB，并夹取在声明区间与客户端内存上限之内。
   上传和下载循环在每批开始前都会重新读取当前窗口与分块大小，传输途中的调整会
   立即生效。
5. **降级与恢复** —— 遇到请求错误时将当前窗口与并发减半（`degraded`），连续保持
   两个无错窗口后重新收敛。

极短的传输可能在首个 1 秒窗口结束前完成，此时阶段保持在 `ramping` 且参数停在
初始值，属于正常现象。

### 压缩级别策略

`compress_level` / `compressLevel` 是客户端策略，不参与爬坡。客户端会将
`fast`、`balanced`、`max` 或具体数值夹取到服务端声明的 `zripLevels` 区间内。
设为 `auto` 时，客户端会对首个上传文件的样本在声明区间内做微基准测试，选取
"节省字节 / CPU 开销"最优的级别。

## 状态生命周期与缓存

| 运行环境 | 复用方式 | 持久化 |
| --- | --- | --- |
| 原生 Rust（`NativeClient`） | 在同一客户端实例的内存中跨传输复用；传输失败时重置 | 无（忽略 `tune_ttl_ms`），新进程会重新测量链路 |
| 浏览器 SDK（`LibfwClient`） | 内存中复用，并缓存到 `localStorage` | 键名 `libfw.tune.v1.<upload\|download>.<origin>` |

浏览器 `localStorage` 缓存规则：

- 附带 `Capabilities::caps_hash()`（`sha256-<hex>`）；服务端 `/capabilities`
  变化时缓存自动失效。
- 有效期为自收敛时刻起 `tuneTtlMs`（默认 1 小时），而非自上次复用起算。
- 传输失败时丢弃缓存。
- 存储写入失败（隐私模式、配额不足）会被静默忽略，不会导致传输失败。
- 将 `tuneTtlMs` 设为 `0` 可禁用持久化，每次会话重新爬坡。

## 查看实时状态

- **原生 Rust**：`client.tune_status()` 返回 `Option<NativeTuneStatus>`
  （`phase`、`params`、`stats`、`caps_hash`）；阶段或参数变化时触发
  `NativeEvent::Tuning`。
- **浏览器 SDK**：`client.tuneStatus()` 返回 `{ phase, params, stats,
  capsHash } | null`；`onEvent` 接收 `{ type: 'tuning', phase, params, stats }`。
