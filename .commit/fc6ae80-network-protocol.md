# 给 FurnaceDB 增加安全的 TCP 网络连接协议

> 提交：`fc6ae80` —— 新增 `furnacedb-net` crate（公开 `Server`/`ServerConfig`/`ServerHandle`/`Client`/`ClientConfig`/`ScanPage` 等），CLI 增加 `serve` 动词。支持 KV get/put/delete/scan 与 SQL exec/query/script，每连接独立 SQL 事务会话；默认有界帧、连接上限、超时与鉴权。工作区测试 530 → **542 passed**。

## 1. 为什么做

FurnaceDB 之前只有嵌入式库、CLI 与 Raft 节点之间的专用 TCP 传输；外部进程无法安全地远程访问同一个数据库实例，也无法让多个 SQL 客户端各自持有独立事务。Raft 的 TCP 帧协议面向节点间通信，不适合直接暴露给数据库客户端（操作集、值类型、SQL 会话与鉴权模型都不同）。如果直接把 `DB` 或 `SQL` 包一层裸 TCP，恶意长度、半包、超长结果、无认证公网绑定和跨连接事务串扰都会成为风险。

这次目标是补上**当前数据库的通用网络入口**：协议明确版本与边界，默认 fail-closed，KV 与 SQL 共用一条连接，并且不破坏既有公开路径/API。

## 2. 方案是怎么选出来的

- **独立 crate `furnacedb-net`（采用）**：依赖 `furnacedb-kv` + `furnacedb-sql`，CLI 只负责 `serve` 装配；可独立测试配置/协议/客户端，依赖方向保持单向。
- **把协议塞进 `furnacedb-sql` 或 `furnacedb-kv`（否决）**：网络层会反向污染存储/SQL 职责，且 KV 访问不应强迫依赖 SQL。
- **复用 Raft TCP 传输协议（否决）**：Raft 帧语义绑定请求路由/集群节点，缺 SQL 会话、typed ResultSet、KV 操作与面向客户端的鉴权模型。
- **长度前缀+可扩展 tag 的自描述帧（否决）**：解析路径更多、攻击面更大；固定 20B 帧头 + 严格枚举 codec 更易审计，版本升级直接靠 `version` 字节拒绝旧/未知帧。
- **无状态 HTTP/JSON（否决）**：仓库没有 HTTP/JSON 依赖，值与二进制 KV 需要 base64 等额外膨胀；SQL 事务状态仍需连接粘性。保持纯标准库 + 二进制窄协议。
- **仅本地 Unix socket（否决）**：需求明确是网络连接协议；仍然默认只绑 loopback，把跨主机访问变成显式配置。

## 3. 关键机制

**比喻**：`furnacedb-net` 像图书馆的收发室：固定尺寸的运书箱（20B 帧头）写明箱子编号（request_id）和货物长度（body_len），超过尺寸的箱子在开箱前拒收；每个访客有一张独立阅览证（token）和一张自己的借书登记表（SQL 会话），离开时未完成的借阅自动撤销（事务回滚）。

- **帧传输** `crates/furnacedb-net/src/wire.rs:write_frame/read_frame`：帧头 `magic[4] FDBQ/FDBR | version u8 | code u8 | flags u16 (=0) | request_id u64 LE | body_len u32 LE`。先校验 magic/version/flags/length，再 `try_reserve_exact` 分配并读负载；首字节前干净 EOF 返回 `Ok(None)`，截断/坏头/超长直接报错关闭连接。写侧在发送前检查 `max_body`。
- **协议与边界** `crates/furnacedb-net/src/protocol.rs`：`Op`/`Status` 强枚举；uvarint 长度先校验剩余负载再切片；所有 payload 解码要求恰好消费（`Reader::finish`）；`encode_scan_page`/`encode_result_set`/`encode_error_body_limited` 逐步按 `max_frame_bytes` 检查容量，超限返回 `FrameTooLarge`/`TooLarge` 不写半截响应。ResultSet 支持 SQL 的 Null/Integer/Real/Text/Blob/Vec（向量解码调用 `furnacedb_sql::render_vec` 校验规范编码）。
- **配置与秘密** `crates/furnacedb-net/src/config.rs`：`ServerConfig::validate` 强制非 loopback 必须有非空 token（<=4096B）、帧上限 1..=64 MiB、连接数 1..=4096、超时为正；`ClientConfig` 同样校验并支持连接/读写超时。两个配置的 `Debug` 都只输出 `<redacted>`。
- **服务端** `crates/furnacedb-net/src/server.rs`：`Server::bind` 先验证再 bind 并切非阻塞 accept（`ServerHandle::shutdown` 置位后退出 join）；每连接 worker 独立线程，`try_acquire_connection` 用 CAS 原子上限，`ActiveGuard` RAII 归还计数，spawn 失败手工回滚。socket 设置 `TCP_NODELAY` 与读写超时，恢复 blocking 模式（防平台继承非阻塞）。鉴权失败用常量时间比较，累计 5 次关闭连接。`handle_request` 按 `Op` 分发：KV 直接映射 `DB`/`IterOptions` 错误；SQL 每连接构造一个 `ConnState { db, sql: SQL::new(db) }`，`BEGIN/COMMIT/ROLLBACK/SAVEPOINT` 自然跨请求保留，连接销毁时 `SQL` Drop 回滚未提交事务。响应统一裁剪到 `max_frame_bytes`。
- **客户端** `crates/furnacedb-net/src/client.rs`：`connect` 解析地址逐项 `connect_timeout`，配置 token 时自动 `AUTH`；每次请求递增 `request_id` 并严格校验响应 id；任何 I/O、帧或协议错误立即 shutdown 并清空 stream，避免半包状态复用。`scan` 返回 `ScanPage { entries, has_more }`（协议无游标，单页有界）。
- **CLI** `crates/furnacedb-cli/src/commands/serve.rs`：`furnacedb serve <dir> [addr] [token]` 默认 `127.0.0.1:7070`，token 参数优先，其次 `FURNACEDB_NET_TOKEN` 环境变量；输出实际 `listening on <addr>` 后阻塞 serve；启动前走统一配置校验。

## 4. 过程中抓到的 bug

1. **scan 分页多推进一个 key**：初版在 `entries.len() == limit` 时先 `it.next()` 再判断 `valid()`；填满 limit 后当前游标已经指向最后一个已收 key，再前进会跳过下一页首 key。改为满页时直接取 `has_more = it.valid()` 并 break，保证下一页从紧邻的未返回 key 继续（回归在 `crates/furnacedb-net/src/tests.rs:kv_roundtrip_scan_and_binary_values` 的 `limit=2` 分页 + 后续全量顺序断言）。
2. **ResultSet 解码可被恶意计数放大内存**：初版只检查 `row_count <= body.len()` 并按 `row_count` 直接 `Vec::with_capacity`；攻击者用小负载中的大计数可诱导巨大预分配，且 `col_count == 0` 时跳过了容量交叉校验。改为列数同时受 `MAX_RESULT_COLS` 与“每列至少 2 字节”限制；行数受 `MAX_RESULT_ROWS` 限制、要求 `row_count * col_count <= remaining`（checked mul），零列禁止非零行，行容器从空开始按解码增长；协议单测覆盖 `[1]`/`[0,1,0]`/`[1,0,0,1]` 与超行数上限。
3. **极小帧上限下错误响应写不出**：`max_frame_bytes` 可配置到很小，固定 2048B 错误本体会超过帧上限导致 `write_frame` 失败直接断线。新增 `encode_error_body_limited`，错误与 `TooLarge` 响应都按当前上限在 UTF-8 边界裁剪，至少能返回可解析的错误状态。
4. **accept 非阻塞模式可能被继承**：部分平台接受 socket 会继承 listener 的非阻塞属性，导致 worker 读请求立即 `WouldBlock` 退出。accept 后在拿连接名额前显式 `set_nonblocking(false)`。
5. **客户端复用失步连接**：初版出错后只是返回错误，下次请求仍写同一 stream，前一次超时/半包会让流永久错位；现在所有请求错误都关闭连接并清空 stream，测试用超限 put 触发后验证下一次 ping 报协议错误、重连后可用。
6. **连接计数与线程失败泄漏**：连接名额在 spawn 失败时显式 `fetch_sub`，成功路径由 `ActiveGuard` 在 worker 返回/panic 时归还；并用 CAS 而非 `fetch_update` 避免无谓闭包分配/竞态歧义。
7. **文档/代码环境变量不一致**：实现和 `serve.rs` 用 `FURNACEDB_NET_TOKEN`，初版文档误写为 `FURNACE_NET_TOKEN`，已统一，避免按文档部署时至非 loopback 地址无 token 被 `validate` 拒绝。

## 5. 验证矩阵

- `cargo fmt --all -- --check`：通过
- `CARGO_TARGET_DIR=/home/tang/.cache/furnacedb-target cargo clippy --workspace --all-targets -- -D warnings`：通过
- `CARGO_TARGET_DIR=/home/tang/.cache/furnacedb-target cargo test --workspace --quiet`：**542 passed / 0 failed**（debug；530 → 542，新增 10 个 net 单测/集成测试 + 1 个 CLI `serve` 解析单测 + 1 个 CLI 子进程端到端测试）
- `CARGO_TARGET_DIR=/home/tang/.cache/furnacedb-target cargo test --workspace --release --quiet`：**542 passed / 0 failed**
- `RUSTDOCFLAGS="-D warnings" CARGO_TARGET_DIR=/home/tang/.cache/furnacedb-target cargo doc --workspace --no-deps`：通过

测试内容：wire 帧 roundtrip/各字节截断/坏 magic/version/flags/超长；payload 与 ResultSet 全类型 roundtrip、截断、尾随字节、未知 tag、恶意计数上限；KV 二进制/空值/前缀分页；SQL DDL/DML/事务隔离/错误分类/Blob+Vector 往返；鉴权必需/错误 token/AuthRequired；原始恶意帧/畸形负载后服务器存活；8 客户端并发；连接上限；CLI `serve` 参数与子进程真实 TCP 往返。

## 6. 诚实声明

- **没有 TLS**：协议明文传输，token 与数据裸奔；跨主机必须走可信网络/VPN 或反向代理 TLS，并设置强 token。
- **鉴权粒度粗**：连接级预共享 token，没有用户/权限/租户隔离、速率限制、审计日志、在线轮换；持有 token 即拥有全部 KV/SQL 权限。
- **同步单连接串行**：每连接一个线程顺序处理，无服务端推送、异步流水线、请求取消、游标分页；scan 只返回一页并用 `has_more` 标示，需调用方自行缩小前缀或选更大 limit（上限 4096 条）。
- **shutdown 不强制断开活跃连接**：`ServerHandle::shutdown` 只停止 accept 并 join accept 线程，既有 worker 为 detached 线程，依赖读写超时（默认 30s）或客户端关闭；没有全连接广播关闭。
- **CLI 无信号优雅退出**：`serve` 进程终止退出，不显式执行 DB `close`/flush；依赖底层 WAL/事务提交语义与下次打开恢复。
- **SQL 执行内存不等于帧上限**：`max_frame_bytes` 只限制传输编码，SQL 查询结果在编码前仍由既有引擎物化；`TooLarge` 是编码阶段返回，不阻止查询先消耗引擎内存。
- **未覆盖的其他协议能力**：无 `TLS`、无压缩、无批量事务 RPC、无认证失败全局限速（仅单连接 5 次后关闭）、无服务端流控/背压；连接上限 4096 为硬上限，每连接线程成本随并发线性增长。
