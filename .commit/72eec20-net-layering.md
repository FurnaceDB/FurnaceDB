# 网络协议分层整理：单一上限源、门面稳定、子模块各守一件事

> 提交：`72eec20` —— 在 `fc6ae80` 的 `furnacedb-net` 之上做分层与可读性收口：把单体 `protocol/server/client/config/wire` 拆成“公开门面 + 职责子模块 + 独立测试文件”，并将版本、默认值与硬上限集中到 `limits.rs`。线格式与公开 API 不变；新增 1 个客户端畸形回复断连回归，工作区测试 542 → **543 passed**。

## 1. 为什么做

`fc6ae80` 用 7 个文件和约 2100 行代码把协议跑通了，但几个文件同时承担了太多角色：

- `protocol.rs` 同时放常量、Op/Status、Reader/uvarint、KV 编解码、ResultSet/Value 编解码和测试；
- `server.rs` 同时放生命周期、accept 循环、连接计数、socket 配置、鉴权、请求分发、错误映射、scan 和测试；
- `config.rs` 同时放两种配置、共享校验、脱敏；
- `client.rs` 同时放公开 API、TCP 建连、request_id、帧交换、回复解码与错误转换；
- `lib.rs` 又手写了一份 `PROTOCOL_VERSION`/帧上限/token 上限常量，与内部常量重复，后续改上限极易漂移；
- 集成测试全部堆在 `src/tests.rs`，配置测试还真的去 `bind(0.0.0.0:7070)`，既占用固定端口又把纯配置校验和网络资源耦合在一起。

“能跑”不等于“三个月后还能安全地改”。这次目标是把每层的输入输出、失败方式和测试归属摆清楚，同时顺手修掉拆分过程中暴露的边界问题。

## 2. 方案是怎么选出来的

- **保留 7 个文件、只补文档注释（否决）**：读代码时仍要在 600 行里跳转，职责边界只存在于注释里，改一个编码规则仍可能牵动不相关代码。
- **按“网络栈”拆成独立 crate（否决）**：`furnacedb-net` 已经是独立 crate；再拆 transport/protocol/server crate 会让公开 API 与常量重导出碎成多层，对当前规模过度设计。
- **扁平化到处 `pub(crate)`（否决）**：为了测试和跨文件调用把所有实现细节暴露成 crate 级，模块边界名存实亡；这次只在门面重导出必要项，内部子模块保持 `pub(super)`。
- **门面 + 职责子模块 + `<module>/tests.rs`（采用）**：与仓库 `locks/`、`parse/`、`raft/net/` 的现有风格一致；公共路径只由 `lib.rs` 重导出，每个文件只负责一类变化原因，测试跟随被测模块。
- **把 `limits.rs` 单独作为唯一上限源（采用）**：版本、默认值、帧/扫描/token/结果集/连接/超时上限只写一次，wire/config/protocol/server/client 都从这里取，消除 `lib.rs` 与 `protocol.rs` 的双份常量。

## 3. 关键机制

**比喻**：原来是一间开放式仓库，收发室、装箱台、账本和门卫挤在一起；现在保留四个“对外窗口”（crate 根的公开类型与常量），窗口后面按工序分房间：`limits` 是墙上唯一的刻度尺，`protocol` 的四个抽屉按数据类型分装，`server` 按“批准进门 → 收帧 → 分派 → 裁剪回信 → 关门”流水线拆开，`client` 把“建立连接/发帧”与“解释回信”分开。

**模块关系**（文件 → 只允许依赖的方向）：

```text
lib.rs
 ├─ limits.rs   ← wire / protocol / config / server / client 都只读它
 ├─ error.rs    ← 所有人共享公开错误类型
 ├─ wire.rs     (wire/tests.rs) 固定 20B 帧头 + 有界读写
 ├─ protocol.rs
 │   ├─ op.rs     Op / Status
 │   ├─ codec.rs  Reader / uvarint / 容量检查 / 错误/UTF-8/u64
 │   ├─ kv.rs     put + scan 页 codec
 │   └─ sql.rs    ResultSet / Value codec   (protocol/tests.rs)
 ├─ config.rs
 │   ├─ server.rs   ServerConfig
 │   ├─ client.rs   ClientConfig
 │   └─ validate.rs 共享校验 + 脱敏   (config/tests.rs)
 ├─ server.rs   Server / ServerHandle 生命周期门面
 │   ├─ accept.rs     accept 循环 + ConnectionLimiter/ActiveGuard + worker 启动
 │   ├─ connection.rs 每连接 socket 配置 + 帧循环 + fit_limit + 关闭条件
 │   ├─ dispatch.rs   ConnectionState + 鉴权门 + KV/SQL 路由
 │   ├─ auth.rs       AuthState + 常量时间比较 + 失败上限
 │   ├─ response.rs   Response + KV 错误映射 + fit_limit
 │   └─ scan.rs       有界 scan 页组装        (server/tests.rs)
 └─ client.rs   Client / ScanPage 公开操作
     ├─ transport.rs TCP 建连/超时 + request_id + 帧交换 + 失败关闭
     └─ response.rs  状态检查 + 远端错误解码  (client/tests.rs)
```

关键落点（以 `crate/路径:符号` 为准）：

- **单一上限源** `crates/furnacedb-net/src/limits.rs`：`PROTOCOL_VERSION`、`DEFAULT_MAX_FRAME_BYTES`、`MAX_FRAME_BYTES_LIMIT`、`MAX_SCAN_LIMIT`、`MAX_TOKEN_BYTES`、`MAX_RESULT_COLS/ROWS`、`MAX_AUTH_ATTEMPTS`、`MAX_CONNECTIONS_LIMIT`、`DEFAULT_IO_TIMEOUT`、`DEFAULT_CONNECT_TIMEOUT` 全部只定义一次；`lib.rs` 通过 `pub use limits::{...}` 导出公开项，`wire::parse_header` 直接使用同一个 `PROTOCOL_VERSION`。
- **wire 解析拆分** `wire.rs:encode_header/parse_header/read_frame/write_frame`：固定头偏移集中在一处，flags 两字节都校验，长度检查发生在分配之前；测试挪到 `wire/tests.rs`。
- **配置门面** `config.rs` 只重导出 `ServerConfig`/`ClientConfig`；`config/validate.rs` 把 token/帧/超时/连接校验与 `redacted` 拆成小函数，服务端与客户端共用同一套规则；`config/tests.rs` 直接调用 `validate()` 覆盖所有边界，不再为纯配置测试打开数据库和固定端口监听。
- **协议抽屉** `protocol/op.rs` 只管枚举与映射；`protocol/codec.rs` 提供 `Reader`、uvarint、容量检查与错误/UTF-8/u64 body；`protocol/kv.rs` 负责 put 与 scan page；`protocol/sql.rs` 负责 ResultSet/Value；`protocol.rs` 只做模块装配与 crate 内重导出，服务端和客户端引用同一组函数。
- **服务端流水线** `server.rs` 保留 `Server::bind/serve/spawn` 与 `ServerHandle`；`server/accept.rs:run/spawn_worker/ConnectionLimiter/ActiveGuard` 负责准入；`server/connection.rs:serve` 执行 socket 配置、读帧、`response::fit_limit`、写帧与关闭判定；`server/dispatch.rs:ConnectionState::handle` 只做鉴权门与路由；`server/auth.rs:AuthState` 独立管理失败次数与常量时间比较；`server/scan.rs:handle` 独立组装分页；`server/response.rs:Response/fit_limit` 统一错误构造与超限裁剪。
- **客户端传输/解释分离** `client.rs:Client` 只保留公开操作与 `request` 包装；`client/transport.rs:Transport` 负责 TCP 地址尝试、超时、request_id、帧交换及任何错误后立即 `close_now`；`client/response.rs` 负责 `require_ok`/`expect_ok_empty`/`decode_count_reply`/`remote_error`。
- **CLI 退出收口** `crates/furnacedb-cli/src/commands/serve.rs` 将配置构造抽成 `server_config`，`server.serve()` 返回后调用 `session.finish()` 同步并关闭 DB，而不是只依赖 `Drop` 静默关闭。

## 4. 过程中抓到的 bug

1. **错误消息可能突破 2048 协议上限**：原 `encode_error_body_limited(message, max)` 只按调用方 `max` 截断；如果 `max_frame_bytes` 配得比 2048 大且消息很长，可能编码出超过 `decode_error_body` 允许的 2048B 错误体，被客户端降级为“malformed server error payload”。现在该函数内部固定 `.min(MAX_ERROR_MESSAGE_BYTES)`，无论调用方传多大都保证协议上限。
2. **scan 页编码存在 count/iterator 不一致隐患**：原 `encode_scan_page(entries, count, ...)` 把数量与迭代器分开传，未来调用方传入不一致 count 会写出与头部计数不符的坏帧。改为 `encode_scan_page(&[Kv], has_more, max_body)` 从切片长度取计数；同时 `decode_scan_page` 将 `max_entries` 再夹到协议硬上限 `MAX_SCAN_LIMIT`，并用“每条至少 2 字节（两个长度 varint）”校验剩余负载，避免异常参数下按大计数预分配。
3. **服务端 SQL 分支存在 `unreachable!` panic 路径**：原实现把 `SqlExec`/`SqlQuery`/`SqlScript` 合并匹配后再内层 `match op`，末尾 `_ => unreachable!()`。虽然正常输入走不到，但“no panic”不该靠不可达假设；现在三个 Op 各自直接路由到独立 handler（`sql_exec/sql_query/sql_script`），错误分支只返回 `Response`。
4. **客户端解码失败后仍复用连接**：原客户端只在 `exchange` 阶段错误时关闭连接；若帧完整但回复 body 畸形（如 ResultSet 截断、空响应却带 payload），`decode_result_set`/`expect_ok_empty` 返回 `Error::Protocol` 后连接仍保持打开。现在 `Client::request` 统一包装“交换 + 解码”，一旦解码返回 `Protocol`/`FrameTooLarge` 就 `transport.close_now()`；新增 `client/tests.rs:malformed_response_payload_closes_connection` 用假服务器发送截断 ResultSet 并断言客户端关闭连接。
5. **`ServerHandle` Drop 泄漏 accept 线程**：原 `Drop` 只置 stop 标志不 join，句柄被直接 drop 时线程会短暂留在后台轮询；现在 `Drop` 置位并 `join`，`shutdown(mut self)` 复用同一 `join_accept` 逻辑，重复调用安全（`join` 为 `Option`）。连接 worker 仍按契约 detached，靠超时/EOF 退出。
6. **worker spawn 失败归还计数依赖手工 `fetch_sub`**：原实现 `spawn` 失败后手动减计数，容易与后续改动失配。现在 `ConnectionLimiter::try_acquire` 返回 RAII `ActiveGuard`，把 guard 移入 worker 闭包；标准库在 spawn 失败时丢弃闭包，guard 自动释放计数，accept 循环里不再出现手工计数分支。
7. **非规范 varint 被接受**：`Reader::varint` 原允许 `[0x80, 0x00]` 这类 overlong 编码。线上格式应唯一表示，现增加“多字节 varint 末字节不得为 0”的检查，并在 `protocol/tests.rs` 增加拒绝断言。
8. **accept 瞬态错误直接终止服务**：原 accept 循环只忽略 `Interrupted`/`WouldBlock`，`ConnectionAborted`/`ConnectionReset` 会作为致命错误退出。现在把这两类瞬态错误视为 `continue`，仅其他错误返回 `Err`。
9. **配置测试占用固定公网端口**：原测试 `Server::bind(0.0.0.0:7070)` 验证“公网+token 可绑定”，并行测试可能因端口占用失败，还创建临时 DB。现在移到 `config/tests.rs` 直接断言 `validate()` 成功/失败，覆盖更多非法边界而不碰网络资源。
10. **CLI `serve` 退出未调用 `DbSession::finish`**：原实现依赖 `Drop` 静默 `close`，正常/错误退出都不传播 `sync_all` 错误。现在 `server.serve()` 后调用 `session.finish()`，并用 `served.and(finished)` 优先返回服务端错误。

## 5. 验证矩阵

- `cargo fmt --all -- --check`：通过
- `CARGO_TARGET_DIR=/home/tang/.cache/furnacedb-target cargo clippy --workspace --all-targets -- -D warnings`：通过
- `CARGO_TARGET_DIR=/home/tang/.cache/furnacedb-target cargo test --workspace --quiet`：**543 passed / 0 failed**（debug；542 → 543，新增客户端畸形回复断连测试；原 10 个 net 测试全部保留并重新归位，其余新增断言折叠在既有测试内）
- `CARGO_TARGET_DIR=/home/tang/.cache/furnacedb-target cargo test --workspace --release --quiet`：**543 passed / 0 failed**
- `RUSTDOCFLAGS="-D warnings" CARGO_TARGET_DIR=/home/tang/.cache/furnacedb-target cargo doc --workspace --no-deps`：通过

补充测试覆盖：wire 帧 roundtrip/全截断/坏 magic/version/flags/超长；协议 overlong varint、ResultSet 全类型与恶意列/行计数、scan page 上限与坏 flag、错误消息双重上限；配置所有非法边界与脱敏；服务端 KV/SQL/事务隔离/鉴权 5 次失败断连/恶意原始帧与畸形负载后存活/极小帧上限裁剪/并发 8 客户端/连接上限与关闭后名额释放；客户端畸形回复后断连；CLI `serve` 子进程端到端 TCP 往返。

## 6. 诚实声明

- **线格式与公开 API 不变**：帧头、操作码、状态码、负载编码、公开类型与常量均与 `fc6ae80` 兼容；这是内部模块与错误路径收口，不新增协议操作。
- **未引入 TLS/权限模型/推送/流水线/游标**：原有安全边界保持不变，详见 [网络连接协议](../docs/27-网络连接协议.md) §5；跨主机仍应放在可信网络/VPN 或 TLS 反代后。
- **worker 仍为 detached**：`ServerHandle::shutdown`/Drop 只 join accept 线程，不等待在途连接 worker；它们依赖读写超时（默认 30s）或客户端断开，期间仍持有 `DB` clone。若未来需要严格 drain，需增加连接登记表与广播关闭。
- **连接计数为进程内原子计数**：没有跨进程/多实例连接配额、速率限制或单连接请求速率限制；每连接一线程的成本随并发线性增长（连接硬上限 4096）。
- **SQL 执行内存仍由引擎求值器决定**：`max_frame_bytes` 只在编码/传输阶段限制输出，不能阻止查询先物化大结果；`Response::fit_limit` 是传输兜底而非执行预算。
- **配置校验错误文案未完全沿用旧版本**：共享校验 helper 产生的部分错误字符串更具体/略有差异，但错误类型仍为 `Error::InvalidConfig`。
