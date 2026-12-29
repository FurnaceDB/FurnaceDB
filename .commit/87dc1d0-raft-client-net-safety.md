# Raft 网络与恢复的边界收口：连接/inbox/重组限额、读超时、成员地址热更新与恢复校验

> 提交：`87dc1d0` —— 在 `fix/raft-safety-hardening`（#29）之后继续处理 Raft 审计剩余项：网络连接/线程/inbox/重组缺少资源上限、读无超时、`read_frame` 按声明长度直接分配、`Assembler` 错误不释放状态；`sync_membership` 按 voters_index 早退跳过地址更新；`join_node` 覆盖已有磁盘节点；pump/NetCluster 失败静默丢弃状态；`Client::open` 初始 id 可能碰撞且 invalid 响应被当 Corruption 重试；`client_status`/`propose_conf_change` 绕过 dedup；`Node::open` 不校验恢复索引且不用快照内嵌 voters。工作区测试 515 → **519**。

## 为什么做

1. **网络资源 DoS 面**：accept 线程无限接受连接、每连接一个线程且完成句柄永不回收；`read_loop` 阻塞读无超时；`read_frame` 按 frame header 声明长度立刻 `vec![0; length]`（最大 64 MiB/连接）；inbox `Vec` 无上限；`Assembler` 允许 1 GiB 且某些错误路径不 `abort()`，残留缓冲区可继续占用。
2. **成员同步早退**：`sync_membership` 只在 `voters_index` 变化时进入；同一 index 下选民地址变化或快照带回新地址不会更新现有 `Peer.addr`，后续心跳继续拨旧地址。
3. **恢复与成员边界**：
   - `join_node` 对已 kill 的节点（`dbs` 无句柄但磁盘目录/持久选民仍在）再次调用时会重新 `seed_voters` 覆盖持久成员表，绕过 `restart` 语义。
   - `Node::open` 只检查日志连续/term/commit<=last；不检查 `voters_index <= last`、commit term 一致性、commit >= snapshot base、FSM applied 落在 `[base, commit]`，也不采纳快照内嵌 voters（`load_voters` 缺失时退回静态参数）。
4. **客户端/去重**：
   - `Client::open` 用 `id_base.wrapping_mul(GOLDEN) | 1`，`|1` 把相差 1 的两个乘积合并到同一初始 id（如存在偶数 b 使 b*GOLDEN = a*GOLDEN-1）；多会话可能撞号。
   - 服务端对已在途的同 RequestId 回 `ERR_CODE_INVALID`，但客户端 `decode_client_response` 只认 ABORT/NOT_LEADER，把 INVALID 当 Corruption 反复重试至 `ClientExhausted`。
   - `client_status` 不经过 dedup：同 id 先 Write 再 Status 会绕过 RequestIdReused 检查；`propose_conf_change` 无幂等，重试同 id 会重复成员变更。
5. **失败清理**：`NetNode::pump` 在 `tick`/`sync_membership` 出错时提前返回，不 flush 已生成 outbox 与已完成 client responses；`NetCluster::start_pumps` 线程遇任意错误静默退出。

## 方案是怎么选出来的

- **资源上限（Config 新字段）**：`max_connections = 256`、`max_inbox_messages = 4096`、`max_reassembly_bytes = 256 MiB`，全部 `validate()` 要求 >0。`spawn_connection` 在 tracker 锁内检查当前 conn 数，超限直接 shutdown 新连接并返回 false；同时 `handles.retain(|h| !h.is_finished())` 回收已完成线程句柄。`push_inbox` 满时丢弃新 envelope 并累计 `rx_inbox_drops`；`NetShared::send` 找不到 peer 时累计 `send_drops`（不再完全静默）。
- **超时与读帧**：peer `read_loop` 设置读超时 `max(client_timeout_ms*4, 5000ms)`，client 连接设置 `max(client_timeout_ms,1000ms)`；超时/部分帧直接关闭连接，由拨号/客户端重试恢复。`read_frame` 先只保留 64 KiB 容量，按 64 KiB 块读取到实际收到的 payload 再增长，避免 header-only 攻击立即分配 64 MiB。
- **Assembler 收紧**：`MAX_REASSEMBLY_BYTES` 降到 `256 << 20`，并新增 `feed_with_limit(frame, max_total)` 供网络层读取 `Config::max_reassembly_bytes`（还取全局常量最小值）；所有错误分支（短帧、坏 tag、total 超限、非 active offset\[!=0][, total 变化, gap, overlap, payload 越界）都调用 `abort()` 清空缓冲，下一条合法 offset=0 分片可立即开始。
- **成员同步**：移除按 `voters_index` 早退，每次 pump 在 `peers.try_write()` 成功后直接对账 `node.voter_addrs`：解析失败计 `addr_rejects` 跳过；新 voter 建 `Peer`；已有 peer 地址不同则摘出旧 peer、插入新 peer，锁外 `shutdown_peer + join`；移除的 voter 摘出并关闭。`synced_voters` 仍记录最近同步 index 供后续扩展，但不再作为早退条件。
- **join_node 防覆盖**：`Cluster::join_node` 与 `NetCluster::join_node` 在 `nodes`/`dirs` 含该 id 或目录已存在时返回 `AlreadyUp`；失败清理时删除新建目录（仅本次创建的）。`restart` 才是已存在磁盘节点的入口。
- **pump 清理与错误可见**：`NetNode::pump` 无论 `node.tick`/`sync_membership` 是否出错，都继续 `take_outbox → shared.send` 与 `deliver_client_responses`，最后按 tick 错误优先返回。`NetClusterInner` 增加 `pump_error: Mutex<Option<String>>`，`start_pumps` 启动清空、线程遇错记录错误后退出，暴露 `NetCluster::pump_error()`。
- **Client ID/错误映射**：`Client::open` 初始 id 改为 `id_base.wrapping_mul(GOLDEN)`（奇数乘为双射，移除 `|1` 合并），每次请求 `wrapping_add(2)`（奇偶不同的会话永不重叠）。`decode_client_response` 对 `ERR_CODE_INVALID` 返回 `Error::RequestIdReused`；`Client::request` 立即返回该错误（不消耗 attempts）。
- **dedup 完整性**：`client_status` 走 `dedup_begin/complete_client`，缓存类型必须为 `ResponseKind::Status`；`propose_conf_change` 在参数/在途校验后 `dedup_begin`，Done Write 解析索引并回包、Err 重放错误、其他类型 `RequestIdReused`；追加/commit 失败清理 pending write 并 `dedup_cancel`。`serve_client_request` 的 Status 分支改叫 `client_status`，admission 错误统一回 Abort。
- **Node::open 校验**：先加载快照与 voters；快照内嵌 voters 必须按 id 严格递增且非 0；无持久 `voters` key 或快照 `voters_index` 更大时采纳快照选民，同 index 不一致返回 `Corruption`。日志加载后校验 `voters_index <= log.last_index`、commit index/term 同 0 或同非 0、`base_index <= commit.index <= last_index`、`base_index <= sm_applied <= commit.index`。`sm_applied` 不再被静默抬高到 base。
- **SnapshotResponse 索引未改**：给 `SnapshotResponseMessage` 加 index 需要改公开结构体/wire 编码与所有测试，并影响旧节点兼容；继续在诚实声明保留该已知窗口，留待协议版本升级 PR。同样未改 Node dedup 的进程级 `(RequestId)` 命名空间（需 wire 加 client session id）。

## 关键机制与改动点

- `node.rs`：Config 三字段、默认值、validate。
- `codec.rs`：`MAX_REASSEMBLY_BYTES=256MiB`、`Assembler::feed_with_limit`、全错误分支 `abort()`。
- `net/wire.rs`：`read_frame` 分块按实际到达增长；invalid 响应码映射 `RequestIdReused`。
- `net/transport.rs`：`NetShared` 新计数器、`spawn_connection` 连接上限+句柄回收、`push_inbox` 上限、`send` 无 peer 计数、`read_loop`/`client_connection` 读超时、`read_loop` 使用 `feed_with_limit`。
- `net/node.rs`：计数器初始化/访问器、`sync_membership` 全量对账与地址替换、`pump` 始终 flush。
- `net/client.rs`：ID 生成、RequestIdReused 直接返回。
- `net/cluster.rs`：`pump_error` 字段/方法、join_node 拒绝已有节点并清目录。
- `cluster.rs`：join_node 拒绝已存在路径/节点并清理。
- `node/client.rs`：`client_status` dedup、Status admission 错误转 Abort。
- `node/membership.rs`：`propose_conf_change` dedup 与失败清理。
- `node/driver.rs`：`Node::open` 快照选民、voters/commit/sm 索引校验。
- 测试新增/更新：`node_open_validates_restored_indices_and_snapshot_voters`、`assembler_aborts_on_error_and_honors_limit`、`client_invalid_response_surfaces_request_id_reused`、`net_membership_sync_updates_existing_peer_addr_and_drops_removed`；扩展现有 config 校验、join_node 已 kill 拒绝断言；修正两个合成恢复测试（补 log/commit/snapshot FSM image）。

## 过程中抓到的 bug / 测试修正

1. 合成测试 `open_node_prefers_persisted_voters_over_args` 写 `voters_index=3` 但没有日志；新校验后需补 1..=3 noop 日志与 commit3（也顺带验证 reopen 重放 noop）。
2. 合成快照测试 `leader_sends_snapshot...` 只 save_snapshot 没安装 FSM image/commit；补 `FurnaceStateMachine::install_snapshot(&img)` 与 `save_commit(10,2)`，否则新校验正确拒绝 sm_applied<base / commit<base。
3. `net_membership_sync...` 测试用 `lock` 读 `RwLock` 编译失败，改 `read_lock`。
4. 初版 Config 补丁多了一个 `}`，编译报 unexpected closing delimiter，修正。

## 验证矩阵

- `cargo fmt --all -- --check`
- `cargo clippy --workspace --all-targets -- -D warnings`
- `cargo test --workspace --quiet`：**519 passed / 0 failed**（debug；原 515 + 4 新增，含真实 TCP 测试）。
- 文档同步：`docs/26` Raft 护栏段、`.algorithms/{tcp-codec,raft,raft-aux}.md`、`.data-structures/raft-persist.md`、各 README/地图计数。

## 诚实声明

- **Snapshots >256 MiB / 配置更大值**：全局常量与网络默认上限 256 MiB；需要更大的合法快照须显式提高 `Config::max_reassembly_bytes`，但仍受全局 `MAX_REASSEMBLY_BYTES` 封顶，后续若需 GB 级快照应改为流式落盘而非整包重组。
- **无 wire session id**：Node dedup 仍以 `RequestId` 为全局键；`Client::open` 只降低正常使用下的撞号概率（初始双射、步长 2 按奇偶分流），不阻止恶意/错误配置的相同 `id_base` 或客户端伪造他人 RequestId。彻底隔离需要给客户端请求帧与 ClientRequest/Response 消息加 session id。
- **SnapshotResponse 关联索引未修**：延迟的旧 snapshot ack 仍可能被算到新快照上（wire 结构限制，见 #29 手记）。
- **读超时策略是关闭连接**：peer 空闲超过 `max(4*client_timeout_ms,5s)` 会断开并由拨号重连；不区分“读超时发生在帧中途”而是整连接关闭，避免丢字节后错位。
- **inbox/连接上限为进程内固定配置**：超限丢弃新 envelope/新连接并计数，不向对端发拒绝帧；恶意选民仍可耗尽自己的连接槽/发送队列，需操作系统/网络隔离配合。
- **`Node::open` 对崩溃窗口 fail-closed**：若卸载快照/提交顺序异常导致 `sm_applied` 与 Raft 元数据不一致会直接 `Corruption`，不做自动回滚/修复；需要人工恢复或未来单事务快照元数据方案。
- **`cluster_status`/`propose_conf_change` dedup 与 wire RequestKind 未扩展**：conf change 仍只能经本地/harness API 发起，网络客户端端口不暴露该 kind。
