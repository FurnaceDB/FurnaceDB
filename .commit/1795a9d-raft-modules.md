# 给 Raft 分舱：状态机按角色拆、网络按线程职责拆

> 提交：`1795a9d` —— `furnacedb-raft` 从“node.rs 3671 行 + net.rs 2791 行”拆成聚焦模块：`node.rs` 只保留公开类型/指标/状态定义（366 行），行为分入 `node/{driver,election,replication,membership,client,follower,leader,snapshot}.rs`；`net.rs` 只保留公共常量/共享辅助与重导出（115 行），实现分入 `net/{wire,queue,transport,node,client,cluster}.rs`；`codec.rs` 的底层 wire 编解码移入 `codec/wire.rs`；所有 Raft 文件的 `#[cfg(test)] mod tests` 统一移到同目录 `tests.rs`。公开 API、wire 格式与行为不变。

## 为什么做

Raft 是仓库里剩余最大的子系统：`node.rs` 3671 行同时定义配置、指标/角色状态、选举、复制、成员变更、快照、客户端去重/转发、日志复制持久化编排与 1548 行测试；`net.rs` 2791 行把帧编码、地址校验、socket 线程、发送队列、拨号器、`NetNode`、`Client`、`NetCluster` 和 900 多行测试混在一起。读代码时难以判断“改一个函数会影响哪些锁/线程边界”，review 时也容易让网络协议改动和集群测试改动互相淹没。

目标不是重构 Raft 算法，而是让每个文件的职责可以用一句话说清，并把测试从生产代码中物理分离：
- 状态机：按“生命周期/选举/复制/成员/客户端/各角色消息/快照”分房间，`node.rs` 只留类型契约和共享状态定义；
- 网络：按“帧/地址（wire）—队列与停止令牌（queue）—peer 线程与共享状态（transport）—节点门面（node）—客户端（client）—集群导演（cluster）”分层；
- 编解码：`codec.rs` 只留公开常量、分块/重组与 envelope 入口，底层游标/记录编码进 `codec/wire.rs`；
- 其余模块的测试统一外置为 `tests.rs`，生产文件只含实现。

## 方案是怎么选出来的

- **采用：保留 `node.rs`/`net.rs`/`codec.rs` 作为公开门面，行为放进同名子目录 `node/`、`net/`、`codec/`**。Rust 允许同名文件 + 子目录，`furnacedb_raft::Node`、`furnacedb_raft::net::NetNode` 等公开路径不变；`impl Node` 可分散在子模块中，子模块直接访问父模块的私有 `Node` 状态，不需要把内部字段改成 `pub(crate)`。
  - 备选一：把 `Node` 类型本身搬到 `node/state.rs`。否决：外部路径变为重导出，文档锚点与 rustdoc 归属迁移；保留类型在 `node.rs` 更稳。
  - 备选二：只拆出测试，实现保持单文件。否决：生产文件仍超过 2000 行，职责没有边界；测试外置只解决一半问题。
  - 备选三：把 `Node` 改成 trait + 子状态对象组合（Election/Replication 对象）。否决：Raft 状态机大量跨状态字段（term、voted_for、log、role、metrics）需要原子地联合变更，拆对象会引入借用冲突与转发样板，且容易改变微妙时序；按方法职责分文件是低风险收益最大的做法。

- **网络拆分的边界选择**：
  - `wire.rs` 只做纯字节/协议：客户端端口帧、地址解析、响应编解码、客户端错误码；不碰线程/socket 生命周期。
  - `queue.rs` 只做并发原语：`StopToken`、`SendQueue`（FIFO、按条数/字节淘汰最旧、关闭排空）。
  - `transport.rs` 拥有 peer/worker 线程与共享状态（`Peer`、`NetShared`、`sender_loop`、`read_loop`、`accept_loop`、`dial_loop`），是唯一 spawn/join 传输线程的地方。
  - `node.rs` 定义 `NetNode` 生命周期（start/stop/close/pump、成员同步、client port pump），不直接写帧格式。
  - `client.rs` 与 `cluster.rs` 分别是客户端会话和集群测试导演；`cluster.rs` 组合 `NetNode`/`Client`，不侵入 `Node` 状态机。

- **测试外置**：每个模块保持同名 `tests.rs`，模块路径（如 `furnacedb_raft::cluster::tests::...`）不变；`use super::*` 继续访问私有辅助函数，测试覆盖与行数不变。

## 关键机制

- **节点行为模块**：
  - `driver.rs`：`open/close`、只读访问器（voters/role/leader/majority）、`outbox/responses/inbox`、`tick/on_message` 入口、`step_down/abort_pending`。
  - `election.rs`：随机数/选举超时、`start_election/check_election_won/become_leader`、candidate 消息。
  - `replication.rs`：`append_and_replicate`、心跳广播、`replicate_to`（含快照重试、字节预算）、`advance_commit`、`apply_committed`、`advance_reads`。
  - `membership.rs`：`apply_conf_change`（单调性、持久化 voter、leader/候选修正）与 `propose_conf_change`（参数/单步变更校验）。
  - `client.rs`：`dedup_begin/finish/cancel`、`complete_client/respond`、`propose/client_read/client_status`、`on_client_request` 按角色服务/转发/中止。
  - `follower.rs` / `leader.rs`：各自角色的消息状态转换；`snapshot.rs` 自动快照；`driver.rs` 只做角色分发。
- **网络模块**：
  - `NetShared` 仍是唯一跨线程共享状态（peers、inbox、tracker、client 状态、地址拒绝/分块丢弃计数）；`transport.rs` 的 worker 通过它通信，`NetNode` 只在 pump 侧触碰 `Node`。
  - `net/wire.rs` 保持 `CLIENT_HEADER_LEN`、64 MiB 帧上限与严格长度/tag/kind 检查；`net/node.rs` 与 `net/client.rs` 通过 `read_frame/write_frame` 使用同一套帧边界。
- **编解码模块**：`codec/wire.rs` 的 `WireReader`/`wire_put_*`/`encode_message_wire`/`decode_message_wire` 归内部；`codec.rs` 保留 `chunk_encode`、`Assembler`、`encode_envelope/decode_envelope` 和公开的 `encode_conf_change/decode_conf_change_payload`。
- **可见性**：子模块内跨模块调用的方法用 `pub(super)`（仅 `node` 或 `net` 子树可见），不扩大 crate 公开 API；测试所需的 `wire_put_bytes`、`client_request_frame_with_kind` 仅在同 crate 模块可见。

## 过程中抓到的 bug

**没有发现行为性 bug**——这是纯结构重组，Raft 的 92 个工作区测试在拆分前后全部通过；拆分过程中修正的是机械迁移问题（例如从 `impl Node` 切片时重复带入 impl 开头、`PendingClient` 重复 `pub(super)`、wire 测试缺少 `append_uvarint` 导入等），都在编译期即被发现。

保留并明确了以下既有约束（不在本次改动中改变）：
- `Node` 仍为单线程状态机：网络线程只写入 `NetShared` 的 inbox/队列，只有 pump 侧调用 `Node::on_message/pump`。
- 候选/被移除节点规则、快照重试、客户端去重窗口、`kv::KvStore` 持久化顺序全部原样保留。

## 验证矩阵

- `cargo fmt --all -- --check`
- `cargo clippy -p furnacedb-raft --all-targets -- -D warnings`：通过。
- `cargo test -p furnacedb-raft --lib --quiet`：**92 passed / 0 failed**（拆分前后一致；node 34、cluster/codec/persist/store/log/message/types/net 其余全部通过）。
- 工作区测试总数保持 470（测试只是从生产文件移到 `tests.rs`，未新增/删除断言）。
- 文档：更新 `docs/26-架构分层与职责边界.md` §5 的 Raft 模块表。

## 诚实声明

- 本提交是布局与可见性重构，不改变任何 Raft 协议消息、wire 格式、持久化键/格式、超时/重试策略或线上行为。
- 破坏性 API 变化为零：`Node`/`NetNode`/`Client`/`NetCluster`/`Config`/`RaftMetrics` 等公开路径与签名保持不变；`node/*` 与 `net/*` 子模块私有，仅 `pub(super)` 缩短内部路径。
- `net/transport.rs` 仍约 500 行、`cluster.rs` 实现约 420 行、`codec/wire.rs` 约 500 行，属于单一职责下的合理规模；后续若继续增长，可在不改公开门面的前提下再按子协议拆分。
- 本次未做 Raft 算法层 bug 审计与修复（已有 92 个测试 + 混沌/真实 TCP 覆盖）；若后续发现问题应另开聚焦 PR，避免把行为变更混进结构重构。
