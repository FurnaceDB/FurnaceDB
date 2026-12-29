# 给复制协议补上失败路径：写前追平、隔离/回滚、failover 预检与 hint 代际护栏

> 提交：`17945f4` —— 修复全量审计确认的复制协议/共享底座/hint 安全问题：部分传播后 journal 与副本脱节导致永久 `OutOfOrder`；`reconfigure`/`failover` 在判定失败前就换代；`All` 忽略失败 rejoin 无句柄；`Majority` 只剩主时已写 journal/主后才报 `NoQuorum`；`failover` 不重放 lagging 活备份；`applied_index` 吞坏元数据；`replay` 接受超前 store；保留键仅隐藏 `APPLIED_PREFIX`、高层读接口不拒绝；`wait_synced(max_rounds=0)` 误报超时；hint 旧代覆盖新代、容量 check-then-write 竞争、归还先应用后遇坏项留下半状态或注入控制键；重开已有持久副本状态静默失效。新增 9 个回归测试（replication 74 → 83；工作区基线 491 → 500）。

## 为什么做

审计发现协议主路径测试很扎实，但失败/恶意输入路径有多处真实缺陷：

1. **部分传播后永久卡死**：`write` 先 `journal.append` 再逐副本 `apply_op`。如果中间副本失败，前面的副本已应用、后面的没应用，journal 留有 op；下一次写追加 `seq+1`，落后副本仍期待 `seq`，直接 `OutOfOrder`。旧实现既不回滚也不隔离/追平。
2. **确定性拒绝留下脏状态**：
   - `ChainCluster::reconfigure(new_epoch)` 先 `bump_epoch` 并给活节点 `write_epoch`，之后才发现过滤后 `order` 为空并返回 `EmptyChain`；失败已把代际推进。
   - `PBCluster::failover` 先换代并 fence 全部活节点，之后才发现没有候选返回 `NoCandidate`。
   - `PBCluster::check_policy` 的 `All` 只看 `down` 不看 `dbs`；一次失败的 rejoin 已经 `down.remove(id)` 且没有 DB 句柄，于是 `All` 写被放行，主+另一备份已应用后才发现 ack 不够。
   - `Majority` 只剩主时也先追加 journal 并应用主，再返回 `NoQuorum`，与“策略门拒绝无痕”矛盾。
3. **failover 可能提拔落后副本**：`failover` 不重放 journal 后缀就按 `applied_index` 选候选；且 `applied_index` 用 `unwrap_or(0)` 把损坏元数据伪装成“最少应用”，可能选错或掩盖 `Corruption`。同时旧代际 op 在换代后才重放会触发 `StaleEpoch`。
4. **共享底座/Raft 门面**：
   - `apply_op`/`write_epoch` 都是“读 applied/epoch -> 写新值”，共享同一 `KvStore` 的并发调用会互相覆盖元数据。
   - `replay` 对 `from_seq > journal.last_seq()` 直接返回 `Ok`，掩盖持久位置超前于 journal。
   - `read_local` 只隐藏 `APPLIED_PREFIX`，会泄漏 `HINT_PREFIX` 等其它控制键（首字节 0）；`ChainCluster`/`PBCluster`/`Replication` 的 `read/read_stale` 不拒绝保留键，而写入口拒绝。
   - `Replication::wait_synced(id,index,0)` 在已同步时也返回 `Timeout`；每轮先查再 `tick` 导致最后一轮 tick 的结果无法被观察到。
5. **hints 安全**：
   - `stash_hint` 对同 `(dest,key)` 无条件覆盖，延迟的旧 epoch hint 可以盖掉新代 hint；scan->write 无锁，并发 stash 可突破 `max_per_dest`；同 key 旧记录损坏会被静默覆盖。
   - `handback_hints` 逐条 `put_one/del_one`，若第 k 条 payload 损坏，前 k-1 条已写目标才报错；手工塞入首字节 0 的 user key 还能经归还写入控制空间。
6. **重开静默失效**：`ChainCluster::open`/`PBCluster::open` 总是新建空 journal；若目录已有持久 applied/epoch，首次写 seq 1 才 `OutOfOrder`。

## 方案是怎么选出来的

- **写前追平 + 隔离 + 首副本回滚（采用）**
  - 新增 `repl_core::catch_up(store, journal)`：读取 `applied` 与 `stored_epoch`，`applied > journal.last_seq()` 报 `Corruption`、`stored_epoch > journal.epoch` 报 `EpochRegression`，落后则 `replay` 补齐。
  - Chain `write/delete` 在 `check_live` 后新增 `ensure_all_caught_up`，PB 在 `check_policy` 后新增 `ensure_live_caught_up`；这样任何上次部分失败遗留的落后活节点都在新 op 追加前补齐，避免序号空洞触发 `OutOfOrder`。
  - `propagate`/`replicate` 中 apply 失败会把该成员隔离（关闭并移除 DB 句柄 + 记入 `down`）。若 0 个副副本应用（首个/主节点就失败），用 `Journal::pop_if_last(seq)` 回滚末条，实现无痕拒绝；若已有副本应用则保留 journal，后续由 `catch_up`/rejoin 补齐。
  - PB Majority 的 `replicate` 不再在第一个备份失败处停止：继续尝试剩余活备份，失败者隔离；ack 数达门槛则成功，否则返回首个应用错误（无则 `NoQuorum`）。
- **确定性预检前移（采用）**
  - PB `check_policy`：`All` 要求每个 id 都不 `down` 且 `dbs.contains_key`；`Majority` 在 journal 前检查 `1 + live_backups().len() >= 2`，不足直接 `NoQuorum` 不记账。
  - Chain `reconfigure`：先校验 `new_epoch > journal.epoch`（含拒绝 0），计算 `kept = order ∩ !down ∩ dbs存在`；若空则清空 `order` 并 `EmptyChain`，**不** `bump_epoch`/`write_epoch`；对 kept 先 `catch_up`（旧代 op 必须在 fence 前重放），全部成功后才 `bump_epoch` 与 `write_epoch`。
  - PB `failover`：先校验 epoch、候选非空（无候选 `NoCandidate` 不碰状态）、所有活节点磁盘代际不超前 journal；再对全部活节点 `catch_up`（不仅候选，避免活旧主落后旧代 op 被新代 fence）；随后按严格 `applied_index_checked` 选最高（并列取小 id），仍无候选报 `NoCandidate`；最后才 `bump_epoch` + `write_epoch` + 切 primary。
  - 重放后对齐代际：`rejoin_replay` 在 `replay` 成功后 `write_epoch(&store, journal.epoch)`，让无新写时重连节点也到达当前代际。
- **共享底座与读面统一（采用）**
  - `repl_core` 增加进程内 `STORE_OPS_LOCK`，`apply_op`/`write_epoch`（以及 hints 的读改写）统一持锁；共享 `KvStore` 的并发调用不会互相覆盖 applied/epoch，单条 op 仍是一个原子 `KvStore::apply` 批。
  - `replay` 先检查 `from_seq <= journal.last_seq()`，超前报 `Corruption`；`read_local` 改为对任意 `is_reserved_key` 返回 `None`。
  - `Replication::read/read_stale`、`ChainCluster::read/read_stale`、`PBCluster::read/read_stale` 均在查询前拒绝控制键（`ReservedKey`）。
  - `wait_synced` 先检查当前 applied（允许 `max_rounds=0` 已同步直接成功），每轮 `tick` 后再查，避免最后一轮白等。
- **hints 加固（采用）**
  - `stash_hint` 整段在 `STORE_OPS_LOCK` 内执行；发现同 `(dest,key)` 记录先 `decode_hint`：损坏 `Corruption`，`epoch < existing_epoch` 返回 `StaleEpoch`，同代/更新代才覆盖；无同 key 且满则 `HintsFull`。
  - `handback_hints` 也持同一锁；先完整解码并校验前 `limit` 条（stale 消耗 limit）：任一条坏 payload 返回 `Corruption`、user key 首字节 0 返回 `ReservedKey`，此时**尚未写目标**；匹配项收集成单个 `dest_store.apply` 批（set/tombstone delete 混合），成功后再用单个 `stash.apply` 批删除已应用键；空批跳过 apply。 `discard_hints` 也加锁并在空时跳过 apply。
- **重开 fail-loud（采用）**：`ChainCluster`/`PBCluster::add_node` 打开 DB 后读 applied/epoch；任一非 0（或读取报错）则关闭句柄并返回新错误 `Error::UnsupportedReopen`（读错误保留原错误）。不尝试半吊子恢复。
- **备选：给 `KvStore` 增加跨 store 事务/持久 journal**。本 PR 不做：需要改 trait 和磁盘格式，影响面大；先用 `catch_up`/隔离/回滚消除永久卡死，并诚实记录重开暂不支持持久 journal。跨 store hints 原子性同理只能做到两阶段尽量收窄，残留崩溃窗口在诚实声明列出。

## 关键机制与改动点

- `repl_core.rs`：`store_ops_lock`；`Journal::pop_if_last`；`apply_op`/`write_epoch` 内部 locked 版本；`replay` 超前检测；`catch_up`；`read_local` 全保留键隐藏。
- `chain.rs`：open 检测持久状态；`ensure_all_caught_up`；`quarantine`；`propagate(&mut self)` 失败隔离与 `applied` 计数；写/删 0 应用时回滚 journal 末条；`read/read_stale` 拒保留键；`reconfigure` 预检/空链不换代/catch_up；`rejoin_replay` 成功后写当前 epoch。
- `primary_backup.rs`：open 检测；`applied_index_checked`/`live_nodes`/`need_acks`；`check_policy` `All` 查句柄、`Majority` 预检人数；`ensure_live_caught_up`；`replicate` 主失败返回 applied=0、备份全尝试并隔离失败者；`failover` 预检/追平/选中后再换代；`read/read_stale` 拒保留键；`rejoin_replay` 写当前 epoch。
- `replication.rs`：`read/read_stale` 拒保留键；`wait_synced` 初检 + tick 后检查。
- `hints.rs`：锁内 stash 代际检查、锁内 handback 全量预解码 -> 目标单批 -> stash 单批、discard 加锁/空跳过。
- `error.rs`：新增 `Error::UnsupportedReopen`；此前 `#32` 已加 `SameStore`。
- 测试更新/新增（replication 74 → 83）：
  - 更新 `test_pb_majority_write_without_backup_leaves_no_quorum_receipt` 为无痕拒绝（applied 0/journal 0/read None）。
  - `test_chain_lagging_live_replica_catches_up_before_next_write`：手动造 journal seq1 仅节点1应用，下一写自动追平 2/3 后 seq2 成功。
  - `test_chain_reopen_existing_state_fails_loud`、`test_pb_reopen_existing_state_fails_loud`。
  - `test_pb_all_rejoin_failure_missing_handle_blocks_writes_atomically`：失败 rejoin 后 `All` 写 `NodeDown` 且无 journal/applied 变更。
  - `test_pb_failover_replays_journal_before_promotion`：主已应用、备份落后的 journal op 在 failover 前补齐，新主可读且下一写 seq 连续。
  - 扩展 `test_chain_hostile_rejoin_and_empty_chain` 验证 EmptyChain 不推进 journal epoch；扩展 `test_pb_hostile_no_primary_no_candidate_no_quorum` 验证 NoCandidate 不换代；扩展 reserved 读用例、`wait_synced(...,0)`。
  - `test_hint_stash_rejects_older_epoch_and_corrupt_existing_hint`、`test_hint_handback_corrupt_later_hint_does_not_apply_prefix`、`test_hint_handback_rejects_reserved_user_key_in_stash`、`test_replay_rejects_store_ahead_of_journal`。

## 过程中抓到的 bug / 测试修正

1. **既有测试固化了“无痕拒绝”反例**：`test_pb_majority_write_without_backup_leaves_no_quorum_receipt` 原来明确断言只剩主时 `NoQuorum` 后主 applied=1/journal=1；审计指出这与 policy gate 文档冲突。现在预检人数放在记账前，测试改为断言全 0 与读 None。
2. **`ChainCluster::reconfigure` 空链兼容**：旧代码先 `order = kept` 再返回 `EmptyChain`，既有 hostile 测试断言 head/tail 为 0 且后续 `read/write` 报 `EmptyChain`。修复保留“空链清空 `order` 返回 `EmptyChain`”的视图，但把 `bump_epoch`/`write_epoch` 放到校验与 `catch_up` 之后，因此既有错误码兼容且不再误换代。
3. **failover 追平对象**：初版只对候选 `live_backups` 做 `catch_up`；review 时发现若旧 primary 仍活着且落后，随后给它写新 epoch 会让它之后补放旧代 op 时 `StaleEpoch`。改为对所有 `live_nodes` 先追平再换代。
4. **`PBCluster::failover` 代际预检**：初版只检查 `stored > new_epoch`；修正为 `stored > journal.epoch`，防止磁盘代际已超前于当前账本的坏节点被 epoch 更大的调用掩盖。
5. **clippy `needless_question_mark`**：`applied_index_checked` 直接返回 `read_applied(&store)`。

## 验证矩阵

- `cargo fmt --all -- --check`
- `cargo clippy -p furnacedb-replication --all-targets -- -D warnings`
- `cargo test -p furnacedb-replication --lib --quiet`：**83 passed / 0 failed**（原 74 + 9 新增）。
- 工作区测试基线：491 → **500**（仅本 PR 新增 9 个复制回归）。
- 文档同步：`docs/26-架构分层与职责边界.md` 复制协议安全不变量、`.algorithms/replication-protocols.md`、`.data-structures/replication.md`、`.algorithms/ring-vnode.md`/`.data-structures/ring.md` 的 hint 语义、各 README/地图计数。

## 诚实声明

- **持久 journal 未实现**：`ChainCluster`/`PBCluster` 的 journal 仍是内存态；本 PR 将“重开已有持久 applied/epoch 的副本目录”从静默失败改为明确 `Error::UnsupportedReopen`。跨进程重启恢复需要在后续 PR 设计 journal 落盘格式与恢复流程。
- **跨 store hints 原子性仍有窗口**：`handback_hints` 先把所有选中项单批写入目标，再单批从 stash 删除；若目标成功而 stash 删除失败/崩溃，重试会再次应用同一批 hint（set 幂等，但 tombstone delete 若目标在其间被新写覆盖则可能误删）。跨两个 `KvStore` 无事务，本 PR 只消除“解码失败导致的前缀半应用”和控制键注入，无法消除崩溃窗口；需要目标侧版本/代际条件写或共享事务才能彻底解决。
- **`STORE_OPS_LOCK` 是进程内全局锁**：能防止同一进程共享 `KvStore` 的并发 RMW 竞争，不提供跨进程锁；不同 store 也被短暂串行化，复制元数据操作频率低，可接受。
- **`pop_if_last` 仅用于首个副本失败且无人应用**：若备份中途失败，已应用副本与 journal 保留 op，之后追平/rejoin 会补齐并使该未确认写最终生效（模糊失败）；确定性预检拒绝才保证无痕。
- **`ChainCluster::rejoin` 失败仍按既有 Zig 语义移除 down 标记但保留无句柄状态**：链式 `check_live` 与 PB `All` 都已检查句柄存在，因此不会误放行写；`reconfigure` 过滤掉无句柄成员。若未来希望失败 rejoin 自动回到 down，可单独调整（会改变现有测试契约）。
- **`PBCluster::failover`/`ChainCluster::reconfigure` 在“检查全过后写 epoch 阶段发生 I/O 失败”时仍可能只写成功部分节点**：确定性错误（epoch 回退、无候选、空链、磁盘代际超前、追平失败）都在任何状态变更前返回；写 epoch 的底层 I/O 失败后 journal 已换代，后续新 op 会在 apply 时把旧代节点原子采用到新代，不会卡死，但该次调用返回错误且可能已部分 fence。要彻底原子需跨节点事务。
- 未改变 Raft 门面 `ClusterStatus`/`Receipt` 等公开签名；新增错误变体 `UnsupportedReopen`（下游穷举匹配需补分支）。`Protocol::parse` 的 fail-open 回 Raft 行为按既有测试保留（用 `try_parse` 严格解析）。
