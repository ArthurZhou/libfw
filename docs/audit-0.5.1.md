# libfw 0.5.1 审计与修复记录（性能 / 网络适配 / 安全）

> 本文件记录 0.5.0 全量审计（约 20,300 行 Rust + JS）的结论与 0.5.1 的处理结果。
> 「已修」= 0.5.1 中已落地并有测试覆盖；「保留」= 经复核属架构级改动或会破坏既有不变量，
> 有意留到后续版本，理由见条目内。

## 0.5.1 处理状态

已修：
1. WASM 顺序下载校验实际字节数（截断 → 报错而不是伪造成功 + 污染 resume 状态）。
2. `ZripCompressor::compress` 对超过 `CHUNK_SIZE` 的输入切帧（压缩器/解压器限制对称）。
3. `UploadSink::write_at` 默认实现不再静默 append：offset ≠ 当前长度直接 `Unsupported`。
4. `decode_file_meta_header` 非法 UTF-8 报错（不再 lossy 改写上传目标路径）。
5. `EncryptedPathCodec::from_hex` 非 ASCII 不再 panic。
6. 服务端上传每块 120s idle 超时（axum handler + actix 示例），slowloris 不再无限占用 handler/lock。
7. 下载 pump 的有界发送（120s），慢客户端不再无限钉死 blocking 线程池。
8. 非会话上传接入 1 MiB 写合并（原来每个网络块一次 write+flush）。
9. `429` 增加 `Retry-After: 60`。
10. Windows：段内 `:`（ADS）、保留设备名、尾部点/空格一律拒绝；控制字符全局拒绝。
11. 客户端断网感知重试：离线时最多等 5 分钟再消耗重试次数（原预算约 3.5s）。
12. `timeoutMs` clamp 到 `i32::MAX`（`setTimeout` 负数会立即伪超时）。
13. `xhr_send` 去除多余 Blob 拷贝；`collect_files` 校验服务端路径并做环检测。
14. `RangeSpec` 之外的整数溢出点（`TransferPlan::total_bytes`）改饱和求和。
15. axum 示例支持优雅停机（SIGINT/SIGTERM 后 drain 在途传输）。

保留（有意，非漏修）：
- ETag 仍为 `sha256(size‖mtime)` 截断：内容摘要属协议变更（双端 + 断点续传语义），留待 0.6。
- 非会话上传的磁盘配额：需要 `ServerState` 新配置项（破坏性 API 变更），0.5.x 不做。
- WASM 每字节两次边界拷贝 / 并行路径 256 MiB 峰值：属流式架构重写。
- `.blocks` sidecar 每批全量重写：现有测试要求 sidecar 永不滞后于 temp 文件，节流会破坏该不变量。
- 每块重复编码 file-meta header：实测开销 ~1µs/chunk，改动需穿透多个调用点，收益可忽略。

---

审计范围：`crates/libfw-core`、`crates/libfw-server`、`crates/libfw-client`（WASM）、`sdk/`（JS/TS 绑定）、`examples/`、`tests/`，共约 20,300 行 Rust + JS。

---

## 一、总体结论

代码质量整体较高：下载全程流式（mpsc 背压、O(1) 内存）、上传 temp+原子 rename 提交、多层路径校验 + symlink 防御纵深、解压炸弹多层防护、能力协商 + 断点续传设计完善、SDK 无 XSS/原型污染。**但存在 4 个会导致静默数据损坏或可用性风险的 P1 级问题，需要优先修复。**

## 二、P1 级问题（必须修）

### 安全 / 正确性

1. **WASM 顺序下载路径：截断的文件被报告为成功**
   - `crates/libfw-client/src/download.rs:1051-1053`：`stream_download` 返回 `Ok` 前不校验实际收到的字节数是否等于预期大小（代理提前断流时 `ReadableStream` 会"干净"结束）。
   - 后果链：`finish_download` 持久化 resume 状态 → 下次运行判为 `AlreadyDone` → 校验 ETag 后直接返回成功 → **永久静默数据损坏**（并行路径和 native 路径都有校验，唯独 WASM 顺序路径没有；`compress:false` 时无任何兜底）。
   - 修复：在返回 `Ok` 前比较 `file_offset` 与 `Content-Range`/`Content-Length` 总长；测试套件里的 sha256 外部校验（`tests/e2e/download-check.cjs:32`）应下沉进 SDK。

2. **全链路无内容级完整性校验**
   - ETag 仅 `sha256(size‖mtime)` 截断 64 位（`libfw-core/src/metadata.rs:131-143`），同尺寸同秒 mtime 的文件重写后可静默续传成损坏文件。zrip 帧级 xxhash32 只保证传输完整性，不保证文件完整性。建议增加端到端内容摘要（sha2 已是依赖）。

3. **`UploadSink::write_at` 默认实现忽略 offset 直接 append**（`libfw-core/src/storage.rs:58-60`）：乱序会话上传会被静默打乱；又因 `HEADER_FINAL` 大小校验是可选的（`constants.rs:84-90`），损坏文件可能成功提交。默认应返回 `Unsupported` 而非静默错位。

4. **压缩器/解压器限制不对称**（`libfw-core/src/compress.rs:316-333`）：`compress()` 接受任意大小输入，>2 MiB 块产生的帧会被对端解压器以 `TooLarge`/`Invalid` 硬拒绝——错误只在接收端暴露。缺一行输入长度守卫。

### DoS / 可用性

5. **服务端无任何请求/读超时**（`libfw-server`）：slowloris 式 `POST /file` 永久占用 handler；Resume 模式下 per-target tokio mutex 在 sink 整个生命周期内持有（`src/storage.rs:549-588`），可无限期阻塞同目标的其他上传。缓慢清空 sweeper 也收不回（mtime 保持新鲜）。

6. **慢客户端下载耗尽 blocking 线程池**（`handlers.rs:995-1053`）：每个下载占用一个 blocking 线程阻塞在 `tx.blocking_send`；默认 512 线程 → ~512 个慢/恶意下载即拖垮所有 `spawn_blocking`（含上传解压）。改用异步读管线或 send 超时。

7. **非会话上传无数量/总量上限**：仅会话上传有 64/owner 上限；`POST /file` 一把梭上传可 N × 100 GiB 提交临时文件直到磁盘耗尽。需按 owner 计数/计字节。

8. **客户端弱网韧性不足**：3 次重试 + 500ms→30s 退避 ≈ 只容忍 ~3.5 秒断网；无 `online` 事件重连感知；文件夹传输首个文件失败即整体失败；失败路径不中止仍在飞的兄弟请求。断点续传机制本身很完善，但需"自动重连续传"。

## 三、P2 级问题（择要）

### 性能

- **服务端 `.blocks` 边车每批重写**（`storage.rs:96-103, 1399-1411`）：小体乱序 chunk 下 O(n²) I/O，且锁跨文件 I/O 串行化所有并发写者。建议防抖/按需持久化。
- **`count_owner_sessions` 每次冷启动全树递归扫描**（`storage.rs:234-269`）：客户端轮换 session ID 即可反复触发 O(全部文件) 扫描。
- **非会话非压缩上传无写合并**：每个网络 chunk 一次 `write_all`+`flush`（`WRITE_COALESCE_BYTES` 机制已存在但只接了会话路径）。
- **解压路径双份分配+拷贝**：`zrip::decompress_with_limit` 返回新 `Vec` 又 `extend_from_slice`；zrip 有 `decompress_into` 可直接追加。压缩侧同理（`compress.rs:327-328, 401-415`）。
- **WASM 边界每字节两次完整拷贝**（`js.rs:216-229` / `js.rs:92-103`）+ 下载每 read 一次 `with_timeout` 闭包/timer 风暴（`http.rs:256`）——改用每 body 一个滚动 watchdog（XHR 路径已有现成实现）。并行路径整 range 缓冲 + `BTreeMap` 重排，峰值 256 MiB 线性内存且永不释放。
- **每个上传 chunk 重复编码 file-meta header**（`upload.rs:104`，native 在重试循环内更糟）：hash+JSON+base64 × 数千 chunk。
- `xhr_send` Blob 包装造成第二份拷贝（XHR 可直接发 typed array）；`collect_chunk` 无容量预分配。

### 网络适配

- 60s 固定超时对 ~500 kbps 链路上的 2 MiB chunk 会误杀健康传输（`capabilities.rs:176`）；`TransferPlan::new` 硬编码 `CHUNK_SIZE`，核心侧不做 RTT/带宽自适应（客户端 tuner 有自适应，服务端没有）。
- `MAX_RETRIES=3` 无指数退避契约，高丢包路径热重试放大负载。
- 两个默认上传上限不一致：`DEFAULT_MAX_UPLOAD_SIZE`=100 GiB vs `Limits::default()`=20 GiB。
- 协议握手只接受 `libfw/1`，无次版本协商路径。
- 无连接数/请求速率限制、429 无 `Retry-After`、示例无优雅停机（`with_graceful_shutdown` 缺失，in-flight 传输被拦腰斩断）、仅 HTTP/1.1（会话 pipelined chunks 场景 h2 多路复用收益大，完全留给部署）。
- `timeoutMs > i32::MAX` 时 `setTimeout(负数)` 立即触发伪超时（`http.rs:205`），解析期应 clamp。
- WASM 引擎主线程专用（依赖 `window`），Web Worker 下所有请求直接失败；`Date.now()` 回退非单调。

### 安全（其余）

- **Windows 路径硬化不完整**（`libfw-server/src/lib.rs:509-521`）：`file.txt:$DATA` 式 ADS 通过校验（冒号只查段首）；`CON`/`NUL`/尾点尾空格未处理。建议拒绝段内任何 `:` + `cfg(windows)` 保留名检查。
- `EncryptedPathCodec::from_hex` 非 ASCII 输入可 panic（`pathmap.rs:381-383`，用 `as_bytes()` 修复）；RNG 失败 `.expect` panic 应返回 `Result`。
- AES-GCM 随机 nonce 无 2^32 上限计数/轮换（`pathmap.rs:270-283`）。
- 客户端 `collect_files` 无校验、无环检测地信任服务端 listing 路径（`download.rs:100-124`），可被恶意服务端无限循环/无限增长内存。
- 客户端自带的路径遍历检查（`has_unsafe_path_syntax`）是私有函数，下载端 zip-slip 防御无法复用核心实现。
- 无认证速率限制；示例的常量 `dev-token` 与 `/sdk` 未认证静态服务（`examples/axum-server/main.rs:220-223`）绝不可上生产；axum 示例 CORS `allow_origin(Any)`（bearer 认证下可接受）。
- `from_utf8_lossy` 静默改写非法 UTF-8 文件名；`RangeSpec` `saturating_add` 溢出变巨型 range；`TransferPlan::total_bytes` 求和溢出。
- IndexedDB resume 存储无上限增长（`sdk/index.js:135-149`）。

## 四、做得好的（保持）

- 流式架构（下载 mpsc 背压、上传 O(1) 内存、解压 offload 到 `spawn_blocking`、≤1 MiB 批合并）。
- 上传 temp + 原子 rename + 提交时尺寸+区间全覆盖校验，防零填充空隙。
- 路径安全三层校验 + symlink 纵深防御（`O_NOFOLLOW` + canonicalize + `(dev,ino)` 探测 + 提交时复查）。
- 解压炸弹防御（`MAX_FRAME_OUTPUT`/`MAX_PENDING_FRAME`/预算预检 + 测试覆盖）。
- 会话 owner 隔离（SHA-256 sub 标签）、错误信息不回显真实路径。
- 客户端 ETag/If-Range/416 重启逻辑、`/capabilities` 敌意输入钳制、XHR 无进度 watchdog（对慢链路正确）、readFileBlob 零拷贝上传路径。

## 五、建议修复顺序

1. WASM 顺序下载截断校验（P1 数据损坏，一行级修复）。
2. 服务端请求超时 + Resume 锁生命周期限制 + 下载 pump 去 blocking 线程化。
3. `write_at` 默认改 `Unsupported`；compressor 输入长度守卫。
4. 非会话上传按 owner 限额（扩展 64-session 记账到一次性 temp）。
5. 客户端重连感知重试（`online` 事件 + 扩大退避预算 + 文件级错误隔离）。
6. Windows 段内冒号/保留名；`from_hex` panic；超时 clamp。
7. 性能项：边车防抖、计数缓存、写合并接入、WASM watchdog 重构、meta header 提升到文件级。
