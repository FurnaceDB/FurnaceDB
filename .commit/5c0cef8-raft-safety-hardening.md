# 给 Raft 补上安全护栏：一票一选民、当前任期读、原子落盘

> 提交：`5c0cef8` —— 修复全量代码审计中确认的 Raft 高危问题：非选民伪造选票/领袖声明；ReadIndex 在新领袖未提交本任期条目时提前放行；follower 多报/leader 轻信伪造 `match_index`；日志截断与 snapshot 安装的非原子持久化；成员变更持久化失败后的内存脏状态；`FurnaceStateMachine` 拒绝已提交命令却不推进 applied；客户端转发丢失原始 `reply_to`、缓存响应类型错配、远程坏请求导致 `tick` 失败；harness `read_on_leader` 抢走无关响应。新增 11 个回归测试。

## 为什么做

架构拆分（#28）后所有 Raft 源码都被逐行审计，发现一批“结构清晰但协议/崩溃边界不严”的问题。它们共同的特征是：正常测试通过，但在恶意 peer、崩溃注入或并发客户端场景下会破坏 Raft 的核心安全属性（每任期一票、Leader Completeness、状态机与日志/快照一致、持久化失败不污染内存）：

- `CampaignResponse` 不检查发送者是否在当前选民集合，一个连接可以伪造 `from=1,2,3` 把候选者选成领袖；
- `ReadResponse` 只比较 `quorum` 序列，`advance_reads` 在 `commit_index == base_index`（快照后）把旧快照的提交冒充当前任期提交，且新领袖在 noop 提交前也能服务读；
- follower Append 回复 `match_index = self.log.last_index()`（包含未被本 RPC 验证的旧后缀），leader 接受任意大的 `match_index`/`heartbeat` ack；伪造 ack 可让 leader 提交只存在于自己和伪 peer 的日志；
- Append 尾巴截断分两次 `KvStore::apply`（写新条目 + 删旧尾巴），snapshot 安装分 5 次独立写入且先改内存；崩溃窗口会留下幽灵日志/丢失 membership/状态机缺数据；
- `apply_conf_change` 先改内存再 `save_voters`，失败后重试被 `index <= voters_index` 单调守卫直接跳过；
- `FurnaceStateMachine::apply` 对保留前缀/非法命令返回错误却不持久化 applied index，与 trait 文档和 Node 的“错误也已应用”处理矛盾，重启会重放并重复 apply 后续条目；
- 客户端转发用 `forwarded: HashMap<RequestId, i64>` 丢了原始 `reply_to`，abort 永远发给 `LOCAL_CLIENT`；`ClientResponse` 不校验来源领袖；`client_read` 命中缓存的 Write 响应直接回包；远程 `ClientRequest` 的准入错误冒泡成 `Node::tick` 致命错误；
- `Cluster::read_on_leader` / `NetCluster::read_on_leader` 每轮把节点的全部 `responses` 取走并丢弃非本请求的响应，可能饿死并发客户端。

## 方案是怎么选出来的

- **采用：在现有单线程状态机 + 同步 `KvStore::apply` 上做“验证—原子落盘—再改内存”的收口**，不引入 Raft 算法重写或新存储事务层。
  - 选民/领袖校验放在 `on_message`（入口统一过滤）与 `on_candidate_message`（投票计数）两处；client 消息仍绕过 term 检查但 `ClientResponse` 校验来源领袖。
  - ReadIndex 严格按 Raft §6.4：只有 `commit_index` 指向当前任期条目（或 base 任期等于当前任期）且已 apply 才回包。
  - ack 校验双向收紧：follower 只回本次 Append 的 `base_index + entries.len()`；leader 把 `AppendResponse.match_index` 夹到 `min(sent_limit, log.last_index())`、`HeartbeatResponse.match_index` 夹到 `log.last_index()`。
  - 持久化批处理：`persist::replace_log_suffix` 把新日志行与旧尾巴墓碑合成一个 `apply`；`persist::save_snapshot_state` 把 snapshot/commit/voters/日志清理合成一个 `apply`。snapshot 安装先调用 `sm.install_snapshot`（FurnaceStateMachine 自身先完整校验再原子安装），再写 Raft 元数据，最后才改内存 log/term/voters/applied。
  - 成员变更先构造新 map + 排序 voters，再 `save_voters`，成功后才替换内存；conf 应用失败时把先前取出的 `PendingWrite` 放回。
  - 状态机 `apply` 包一层：内部校验/执行失败时仍调用单调 `set_applied(entry.index)`（若 index 未推进），返回原错误；`apply` 成功则拒绝重复/倒退 index。更新原有 store hostile 测试断言为“拒绝的已提交条目 applied=1，下一条 index=2 正常应用”。
  - 客户端：`ForwardedRequest { sent_ms, reply_to }` 保留目标、按窗口过期清理；`ClientResponse` 仅接受当前 `leader == env.from`；`client_read` 缓存命中只接受 `Read` 类型、否则 `RequestIdReused`；`read_seq` 溢出先 `dedup_cancel`；`propose` 在 `advance_commit` 失败时移除已登记的 pending write；`serve_client_request` 把 `RequestInFlight/RequestIdReused/CommandTooLarge/ReservedCommand/TooManyPendingRequests` 转成 `ClientError::Abort` 回包，不再让 `tick` 失败。
  - harness：新增 `Node::take_response_for(id)` 只移除目标请求的响应，`read_on_leader` 不再清空其他响应。
- **备选一：把选举/ack 校验做成可插拔认证层（每连接绑定 NodeID/TLS）**。否决（本 PR）：需要改 wire/握手与部署模型；先在协议状态机拒绝非选民伪造消息，真实身份认证留给网络层后续 PR。
- **备选二：给 `KvStore` 增加跨 `StateMachine` 的事务句柄以做到 snapshot 图像与 raft 元数据完全单事务**。否决（本 PR）：需要改 `KvStore`/`StateMachine` trait 与所有后端；当前先保证每个组件内部原子 + 先验证后写 + 元数据单批，剩余崩溃窗口记录在诚实声明。
- **备选三：直接丢弃非法的远程 `ClientRequest` 而不回包**。否决：客户端会等到超时；回 `Abort`（可重试语义）且清理 dedup slot 更符合客户端状态机。

## 关键机制与改动点

- `node/driver.rs:on_message`：`Campaign/CampaignResponse/Heartbeat/Append/Snapshot` 的发送者必须在当前 `voter_addrs` 中（自己除外）；`ClientResponse` 在 `node/follower.rs` 仅接受 `env.from == leader`。
- `node/election.rs:on_candidate_message`：只有 voter 的 `vote=true` 才插入 `c.votes`；重复票由 `HashSet` 去重。
- `node/replication.rs:advance_reads`：`commit_index == base_index` 用 `base_term`，否则取 `log.get(commit_index).term`，不再回退到 `self.term`；新增测试验证新领袖必须先提交当前任期 noop。
- `node/follower.rs` Append：先算 `matched = (base_index + entries.len()).min(last_index)` 回显；`replace_log_suffix` 单批写新后缀 + 删旧尾巴。Snapshot 安装改为验证 → `sm.install_snapshot` → `save_snapshot_state` 单批元数据 → 改内存；同时把 adopted voters 写入 snapshot 自身（与 voters key 一致）。
- `node/leader.rs`：Heartbeat/Append ack 夹紧到已发送/本地日志上界；`advance_commit` 仍只提交当前任期条目。
- `node.rs:Config::validate`：拒绝 `election_timeout_min_ms==0`、`heartbeat_interval_ms==0`、`tick_ms==0`、`max_append_entries==0`、send queue 容量 0；`Node::open` 拒绝 id 0 / peers 含 0。
- `log.rs`：`splice` 对同 term/index 必须 payload/conf 完全相等，否则未提交尾巴被覆盖、已提交冲突报 `Corruption`；`compact` 要求 `last_index <= commit_index` 且 `last_term` 与对应条目/base 匹配，不再偷偷抬高 commit。
- `store.rs`：`apply` 失败也单调持久化 applied index；`apply_checked` 拒绝倒退/重复 index；保留错误返回给 Node 触发 abort。
- `node/membership.rs`：`apply_conf_change` 先持久化新 voter 列表，成功后才替换内存 map/index/leader progress；`node/replication.rs:apply_committed` 在 conf 持久化失败时恢复 pending write。
- `node/client.rs`：保留原始 `reply_to`、过期转发清理、缓存类型检查、read_seq 溢出清理、pending write 回滚、准入错误 → `Abort` 回包。
- harness：`Node::take_response_for` + 两处 `read_on_leader` 改为只取自己 id 的响应；更新单节点测试确认提案响应不再被读操作偷走。

## 过程中抓到的 bug / 测试修正

1. **现有单测依赖了不安全行为，修正测试前提**：
   - `node_read_index_waits_for_quorum_and_serves_read` 原来在 `commit_index == 0` 时就让新领袖服务 ReadIndex；按修复后的协议必须先提交本任期 noop。测试改为 `append_and_replicate(None) + commit(1) + apply_committed` 后再发 `ReadResponse`，并核对 FSM applied=1。
   - `append_base_index_zero_rejected_on_compacted_follower` 原来以“单节点配置”接收来自节点 1 的 Append（非选民伪造），修复后先被入口丢弃；测试改为 3 节点配置 `peers=[1,3]` 才能验证 base=0 拒绝逻辑。
   - snapshot 安装测试原来断言保存的 snapshot 内 voters 为空（旧实现把 voters 只放独立 key）；现在 snapshot 内也带一致的 adopted voters，断言同步更新。
2. **Store trait 契约与实现冲突**：`StateMachine::apply` 文档说错误条目仍算 applied，Node 也按此推进 `applied_index`，但 `FurnaceStateMachine::apply` 提前返回导致 applied 不自增、重启重放。已修为错误路径也持久化 applied index；原有 hostile 测试断言随之改为 applied=1，并新增“下一条 index=2 正常应用”。
3. **`replace_log_suffix`/`save_snapshot_state` 的删除扫描**：为了避免“新增/删除分两次 apply”，删除范围通过扫描 `log/` 前缀生成墓碑并与新写入合并到一个 `KvStore::apply`；`save_snapshot_state` 同时把 voters 写进 snapshot 与独立 key，崩溃后不再出现二者不一致。
4. **远程客户端坏请求曾让 `Node::tick` 返回 `CommandTooLarge`**：在 Cluster 中会中止整轮 tick，在 NetCluster 中会让 pump 线程退出；改为回 `Abort` 并清理 dedup slot。

## 验证矩阵

- `cargo fmt --all -- --check`
- `cargo clippy -p furnacedb-raft --all-targets -- -D warnings`
- `cargo test -p furnacedb-raft --lib --quiet`：**103 passed / 0 failed**（原 92 + 新增 11 个回归：非选民领袖/选票被忽略、新领袖 ReadIndex 等待本任期提交、follower 只确认前缀、leader 夹紧伪造 ack、配置/节点 id 校验、client 缓存类型错配、远程请求准入错误回 Abort、follower 转发 abort 回原始 reply_to、同 term 未提交日志覆盖、compact 任期/提交校验、hard state 非法 flag/零投票）。
- 既有全部 node/net/cluster/codec/persist/store/log/message/types 测试保持通过（含真实 TCP 集群与混沌测试）。
- 工作区基线：470 → **481** 个测试（本 PR 只新增 Raft 11 个）。
- 文档：更新 `docs/26-架构分层与职责边界.md` Raft 安全不变量、README/各手册测试计数。

## 诚实声明

- **未完成/明确保留的风险**：
  1. peer 端口仍无 TLS/节点身份认证；本次只在状态机拒绝非选民发送者，不能阻止能连上端口的攻击者伪造 `env.from` 为某个选民。真实部署仍需网络隔离/认证层。
  2. `SnapshotResponseMessage` 仍只有 `ok: bool`，极端“旧 snapshot 响应在重发覆盖后迟到”的匹配问题需要改 wire 格式（含版本）才能彻底解决；本 PR 未改 wire 格式。
  3. snapshot 图像（FSM 写入）与 Raft 元数据仍是两次 `KvStore::apply`；已改为先完整校验/安装 FSM 再原子写元数据并延后内存变更，但跨二者的单事务需要扩展 `StateMachine`/`KvStore` trait，未在本 PR 混入。
  4. 未改 peer 连接/线程上限、帧读取超时、client 会话 ID 碰撞、dedup in-flight 超时回收、`read_on_leader` 并发 pump 互斥等网络/资源类问题；它们需要独立的网络层加固 PR。
  5. `persist` 中旧日志编码无法区分 `Noop(None)` 与 `Some(vec![])` 的兼容约束仍未改（改盘格式需兼容方案）。
- 所有行为修复都保持 Raft wire 格式、磁盘记录格式（除正确性校验外）与公开 API 签名不变；测试计数从 470 增至 481。
