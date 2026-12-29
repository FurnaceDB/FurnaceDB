# 同城鲜奶的三条配送线：主备门面、链式接力、共享账本与代际工牌

> 一句话：Raft 之外还有三种复制选择——Raft 之上的主备门面（分级读 + lag + 回执保证）、头写尾读的链式复制、以及共享 journal 上的 all/majority 同步主备；所有协议共用 `crates/furnacedb-replication/src/repl_core.rs` 的顺序账本与 epoch 围栏，入口见 `replication.rs`、`chain.rs`、`primary_backup.rs`。符号名为准。

## 1 生活比喻

同城三家鲜奶站要保证“订出去的奶不能凭空变味”，有三条路线，外加一张防串班的工牌：

- **主备门面（`Replication`，骑在 Raft 上）**：总店（primary）接单，发票（`Receipt`）只开给“已提交且触达可达节点”的单子；分店（secondary）可抄黑板。要最新鲜问总店（`read` 走 ReadIndex），赶时间看分店（`read_stale`，接受滞后但用 `lag(id)` 标出落后几单）。总店倒了，`failover` 杀旧主、让 Raft 选新主并等沉降；拿过发票的奶一单不丢。
- **链式接力（`ChainCluster`，自有磁盘副本）**：订单从队头（head）一路传到队尾（tail），每家都落一笔，**尾店盖章才算收据**；读最新直接问尾店，因为尾店见过全序。中间任何一家掉线，整条链停写（`NodeDown`），直到 `reconfigure` 摘掉坏节点并换新代际；坏节点修好 `rejoin` 回尾店补课。
- **共享账本上的同步主备（`PBCluster`，自有 3 个副本）**：主店先验策略/把活节点追平公共账本，再把单子记进账本并自己应用，随后同步抄给活着的分店；`AckPolicy::All` 要三份全到且三个句柄都在，`AckPolicy::Majority` 要 2/3 且预检至少有主+1 活备份。主店倒了，`failover` 先预检代际与候选、追平所有活节点、再换代围栏并选 `applied` 最高的分店接班；应用失败的分店会被隔离，后续写前先按 journal 追平。
- **代际工牌（epoch）**：每张订单在进账本时盖上当前代际章（`Op.epoch`），每个副本把自己的代际落盘。旧代际的僵尸骑手（分区愈合后回来的旧主）送来同序号但低代际的单子一律拒收（`StaleEpoch`），绝不静默合并分叉；新一代际的订单则和写入原子采纳。换代只能操作员显式给更大数，重复或回退直接报 `EpochRegression`——这是复制层的“工牌”，不是 Raft 的 term。

## 2 为什么需要它

| 不做 | 后果 | 对应提交 / 实现 |
|---|---|---|
| 只有 Raft | 小集群/弱一致场景付出不必要的选举与多数派代价 | `680e19e` Raft 门面；`998307f` 链式与同步主备 |
| 不分级读 | 所有读都走多数派，或分店黑板的旧值冒充最新 | `Replication::read/read_stale/lag` |
| 回执不诚实 | 故障后客户端以为写成功，实际丢失 | `aab5739` 混沌断言 + `Receipt` 只在提交并应用后签发 |
| 先记账后验活 | 失败写留下序号空洞，后续 `OutOfOrder` | `998307f` 前移存活门；`17945f4` 加策略/代际预检、写前 `catch_up`、部分失败隔离与首副本失败回滚，避免永久卡死 |
| 无代际围栏 | 僵尸旧主同 seq 分叉写静默覆盖已确认值 | `dd23013`：`Op.epoch` + `apply_op` 校验 + `StaleEpoch` |
| 控制键可写/可读 | 用户 key 覆盖元数据，或读接口泄漏控制状态 | Rust 全路径 `is_reserved_key`：写入口拒绝，`read_local` 隐藏，高层读入口返回 `ReservedKey`，`apply_op` 再兜底 |
| rejoin 顺序重复 | 节点杀后未 reconfigure 即重连，`order` 出现两次导致二次 apply | Rust `ChainCluster::rejoin` 先移除旧位置再挂尾 |
| failover 先杀后查 | 缺状态接口时先杀了主才发现无法等沉降 | Rust `Replication::failover` 先做 status 预检 |

## 3 怎么做

```text
共享层 repl_core::apply_op(store, op):
  1. is_reserved_key(op.key) -> ReservedKey（首字节 0 一律控制键）
  2. read_applied(store) + 1 != op.seq -> OutOfOrder
  3. read_epoch(store): op.epoch < 当前 -> StaleEpoch（拒绝、不 fork）
                        op.epoch > 当前 -> 同批原子写入新 epoch（跨代 rejoin 收敛）
  4. 与 applied seq 同一 apply batch 写用户键/墓碑 + epoch（如需）

主备门面: write 验 reserved -> propose(encode_set) -> wait_committed -> wait_applied -> Receipt
          read/read_stale 拒绝 reserved；read_stale 先判存在再 read_local
          wait_synced 先看当前 applied（max_rounds=0 也可成功），每 tick 后再看一次
          failover -> 先查 status 可用 -> kill(old) -> run_until_leader -> tick_n -> wait_applied

链式: check_live(全链活) -> ensure_all_caught_up(journal) -> journal.append(stamp epoch)
      -> 逐跳 apply_op（失败隔离该节点；0 个副本应用则 pop 末条）-> tail 确认 -> Receipt
      read 去 tail；read_stale 去任一活节点；kill 保留磁盘；读保留键返回 ReservedKey
      reconfigure(new_epoch) -> 校验 epoch/kept 非空 -> catch_up kept -> bump epoch -> write_epoch
      rejoin 挂尾并 replay 后缀 + 对齐当前 journal epoch；reopen 持久副本状态报 UnsupportedReopen

同步主备: check_policy(主活；All 要求 3 个句柄都在；Majority 要求主+>=1 活备份)
          -> ensure_live_caught_up -> journal.append -> 主 apply -> 活备份按 id 升序 apply
          acked >= need(All=3, Majority=2) 才返回 BackupReceipt；失败节点隔离
          read 读 live primary；read_stale 任意活节点；两者拒绝保留键
          failover(new_epoch) -> 预检 epoch/候选/活节点代际 -> catch_up 全活节点
          -> 选 applied 最大活备份 -> bump epoch + fence 活节点；失败不改状态
```

| 协议 | 写代价 | 读 | 故障转移 | 适用边界 |
|---|---|---|---|---|
| Raft 门面 `Replication` | 多数派提交 + 等待可达节点全部 apply | 主 ReadIndex / 分店 stale + `lag` | 自动选主 + 预检 + 沉降 | 需要分区容忍与强一致 |
| 链式 `ChainCluster` | O(链长) 次 apply + 写前追平，尾确认 | 尾读最新 / 任意 stale | `reconfigure(new_epoch)` 摘除；`rejoin` 挂尾追平；失败重开报错 | 顺序流水线、fail-stop |
| 同步主备 `PBCluster` | 预检/追平后主 + 活备份应用；All 三份 / Majority 两份 | 主读 / 任意 stale | `failover(new_epoch)` 先追平再选 applied 最高备份 | 固定 3 副本、无分区模型；重开报错 |
| 共享账本 | `Journal` 内存全序 + 持久 applied/epoch 元数据 | 按 applied 位点局部读 | 靠重放 suffix 收敛 | 三种协议共用的底座 |

## 4 源码实现

所有模块都遵循“调用前先验活/验键，失败不留痕”的 Result 风格；`ChainCluster` 与 `PBCluster` 各自拥有 `HashMap<NodeId, kv::DB>` 和磁盘目录，`Drop` 自动关闭所有 DB，`Replication` 按值拥有 `raft::Cluster`（`into_cluster` 可取回），状态查询通过 `ClusterStatus` trait 或测试 override 注入，不缓存角色。

```rust
// repl_core.rs
pub fn apply_op(store: &dyn kv::KvStore, op: &Op) -> Result<()>;
pub fn write_epoch(store: &dyn kv::KvStore, epoch: u64) -> Result<()>;
// replication.rs
pub fn write(&mut self, key: &[u8], value: &[u8]) -> Result<Receipt>;
pub fn failover(&mut self, max_rounds: usize) -> Result<NodeId>;
// chain.rs / primary_backup.rs
pub fn write(&mut self, key: &[u8], value: &[u8]) -> Result<ChainReceipt>;
pub fn reconfigure(&mut self, new_epoch: u64) -> Result<()>;
pub fn failover(&mut self, new_epoch: u64) -> Result<NodeId>;
```

- **`crates/furnacedb-replication/src/repl_core.rs` 底座**：`APPLIED_PREFIX = b"\x00__repl__/"`，`is_reserved_key` 判断首字节为 0；`Journal { ops: Vec<Op>, epoch }` 从 1 起步，`append_set/append_del` 深拷贝 key/value 并盖当前 epoch；`OpKind` 用 `#[repr(transparent)] struct OpKind(pub u8)` 保留未知字节，`apply_op` 遇到未知 kind 返回 `Corruption`。`write_epoch(0)` 报 `InvalidEpoch`，小于已存值报 `EpochRegression`，相等是 no-op；`read_applied/read_epoch` 对长度非 8 字节的元数据报 `Corruption`。`apply_op`/`write_epoch` 的读-改-写由进程内 `store_ops_lock` 串行化，共享同一 `KvStore` 的并发写不会互相覆盖 applied/epoch；逻辑写仍各自单批 `KvStore::apply`。`replay(store,journal,from)` 先检查 `from <= journal.last_seq()`（否则 `Corruption`）再逐条 `apply_op`；`catch_up` 额外校验磁盘代际不高于 journal 并补齐到尾部；内部 `pop_if_last` 只在首副本失败且无人应用时回滚末条。`read_local` 对任意 `is_reserved_key`（首字节 0）返回 `None`，不只是 `APPLIED_PREFIX`。`Protocol::parse` 对未知名字 fail-open 回 Raft，`try_parse` 才严格。
- **Raft 门面 `crates/furnacedb-replication/src/replication.rs:Replication`**：`Replication { cluster, status_override: Option<Arc<dyn ClusterStatus>>, disable_status }`，`status()` 返回 `None` 时 `lag` 返回 `None`、`wait_synced` 返回 `StatusUnavailable`，绝不假装同步。`write/delete` 先拒绝控制键，再调 `Cluster::propose`（`NoLeader/Timeout` 经 `map_cluster_err` 映射），等待 `wait_committed` 与 `wait_applied`（`WRITE_WAIT_ROUNDS = 200`）；`Receipt { index, primary }` 只在两步完成后签发。`read`/`read_stale` 同样先拒绝控制键，避免通过 Raft 读探针观察控制空间。`wait_synced` 先检查当前 applied（`max_rounds=0` 已同步也能成功），每轮 `tick` 后再检查，不白耗最后一轮。`failover` 的顺序是：取当前 leader -> **检查 `status().is_some()`**（不满足返回 `StatusUnavailable` 且不杀任何人）-> `kill(old)` -> `run_until_leader` -> 再 tick 若干轮 -> 对 `max_applied_index` `wait_applied`。回归测试 `test_failover_requires_status_before_killing_primary` 用 `without_status()` 证明原 leader 还在。
- **链式 `crates/furnacedb-replication/src/chain.rs:ChainCluster`**：`ChainCluster::open(n)` 先确认打开的副本没有持久 applied/epoch 状态（journal 不持久化，检测到则 `UnsupportedReopen`，而不是之后首写才 `OutOfOrder`）。`write/delete` 先 `is_reserved_key`，再 `check_live`（空链 `EmptyChain`，任何成员 down/缺句柄 `NodeDown`），再 `ensure_all_caught_up` 把可能因上次部分失败落后的活节点按 journal 补齐（`applied > last_seq` 报 `Corruption`、磁盘代际超前报 `EpochRegression`），之后才 `journal.append_*` 并按 `order` `apply_op`。`propagate` 中任何节点 apply 失败会隔离该节点（关句柄+记 `down`）并返回错误；若 0 个节点已应用则用 `Journal::pop_if_last` 回滚末条（无痕拒绝），已有节点应用时保留 journal 供后续 `catch_up`/`rejoin` 重放，避免序号空洞永久卡死。`read/read_stale` 拒绝保留键。`reconfigure(new_epoch)` 先校验 epoch 严格递增、过滤出 `!down && dbs 存在` 的 kept（空则清空 `order` 并返回 `EmptyChain`，**不 bump epoch/write_epoch**），对 kept `catch_up` 后才 `bump_epoch` 并写代际；`rejoin(id)` 打开旧目录、`rejoin_replay` 检查磁盘代际不高于当前 journal（否则 `EpochRegression` 并关闭移除句柄），`replay` 补齐后写当前 journal epoch，再**先过滤 `order` 中旧位置再把 id 推到尾部**。失败 rejoin 仍移除 DB 句柄且保持“非 down”（与 Zig 参考实现一致；下游存活检查看句柄存在）。
- **同步主备 `crates/furnacedb-replication/src/primary_backup.rs:PBCluster`**：固定 3 副本（1..=3，初始 `primary = 1`），`AckPolicy` 默认 `All`。`check_policy` 先确认 `live_primary() != 0`；`All` 还要求 3 个节点都不在 `down` 且 `dbs` 句柄都在（否则 `NodeDown`，覆盖失败 rejoin 留下的无句柄状态），`Majority` 预检主+活备份至少 2 个（否则直接 `NoQuorum`，**不记账、不改主**）。`write/delete` 在策略通过后先 `ensure_live_caught_up`，再追加 journal 并 `replicate`：主 DB 先 `apply_op`，再按 id 升序把 op 提交给所有活备份（某个备份失败不提前中止），统计 `acked`（All=3 / Majority=2）；失败节点被隔离（关句柄+down），`acked` 不足返回首个应用错误或 `NoQuorum`。主 apply 失败且尚无任何副本应用时回滚末条 journal；已有副本应用则保留 journal 供 `catch_up`/`rejoin` 收敛。`failover(new_epoch)` 顺序改为：校验 epoch 严格递增 -> 收集非 primary 的活备份候选（无则 `NoCandidate`，**状态不变**）-> 预检所有活节点磁盘代际不超前 journal -> 对所有活节点 `catch_up` 到 journal 尾 -> 再选 applied 最大候选（并列最小 id）-> `bump_epoch` 并给活节点 `write_epoch` -> 切 primary。`rejoin` 重放后缀后把节点代际对齐当前 journal epoch。测试 `test_pb_majority_write_without_backup_leaves_no_quorum_receipt` 锁住“只剩主时预检拒绝且无痕”，`test_pb_failover_replays_journal_before_promotion` 锁住追平后接班。
- **控制键与恢复安全**：`fix_tests.rs` 覆盖了 `apply_op` 在写入任何键之前拒绝控制键（包括 `epoch`、`applied`、hint 前缀）且不改 applied/epoch；chain/PB/门面写入口在进 journal 前拒绝控制键；门面与链式/PB 读入口也拒绝控制键（`ReservedKey`），`read_local` 对所有首字节 0 的键返回 `None`。`chain.rs`/`primary_backup.rs` 均有 `kill` 保留磁盘、`rejoin` 重放缺失后缀、拒绝未来代际盘的测试；`17945f4` 新增部分传播追平、失败重开 `UnsupportedReopen`、隔离与 failover 预检/追平、All 缺句柄阻断等回归。

## 5 在本仓库的演进

- **Zig 参考实现**：`680e19e` 在 Raft 上加主备门面、分级读、lag 与 failover；`998307f` 抽出 `repl_core` 共享 journal，落链式与同步主备并修复“先记账后失败留空洞”的 `OutOfOrder`；`aab5739` 用 seeded 混沌把“回执/角色/lag 始终诚实”变成逐轮断言；`dd23013` 加入 `Op.epoch`、持久代际、`StaleEpoch/EpochRegression` 与跨代 rejoin。
- **Go 移植复查与 Rust 移植 `fbaf754`**：Rust 完整吸收 Go 复查修复并原样移植回归测试 `crates/furnacedb-replication/src/tests/fix_tests.rs`：控制键在 `apply_op` 与协议入口前拒绝、chain 无 reconfigure 的 kill→rejoin 不重复 `order`、`Replication::failover` 先做 status 预检再 kill。所有协议改为真实磁盘 `kv::DB`、typed `Error`/`Result`、`Drop` 关闭句柄。
- **相关后续**：Ring 控制面（见 `ring-vnode.md`）直接消费 Raft 已确认选民，不改变本文件的三种协议；`c2c5a15`补 KV 懒迭代器与旧 SST 重开，与复制层无直接改动，但同样遵循“失败大声、资源 RAII”的 Rust 移植收口。

## 6 动手玩

```sh
# 共享账本顺序、epoch 围栏、预留键拒绝
cargo test -p furnacedb-replication test_apply_op_strictly_in_order_with_atomic_applied_index
cargo test -p furnacedb-replication test_apply_op_rejects_reserved_keys_atomically
cargo test -p furnacedb-replication test_epoch_generations_only_move_forward
cargo test -p furnacedb-replication test_stale_generation_ops_are_rejected_never_merged
# Raft 门面：角色/分级读/回执与 failover 预检
cargo test -p furnacedb-replication test_replication_primary_writes_secondaries_converge
cargo test -p furnacedb-replication test_replication_stale_lags_linearizable_does_not
cargo test -p furnacedb-replication test_replication_failover_keeps_committed_writes
cargo test -p furnacedb-replication test_failover_requires_status_before_killing_primary
# 链式与同步主备
cargo test -p furnacedb-replication test_chain_basic_head_writes_tail_reads_prefix_invariant
cargo test -p furnacedb-replication test_chain_rejoin_converges_across_generations
cargo test -p furnacedb-replication test_chain_kill_rejoin_without_reconfigure_keeps_unique_order
cargo test -p furnacedb-replication test_pb_majority_survives_one_failure_failover_keeps_acked_writes
cargo test -p furnacedb-replication test_pb_failover_fences_generation_forward
```

小实验（Rust 测试片段）：不建集群，直接在 `MemStore` 上验 epoch 围栏——旧代际的“同 seq 分叉单”被拒且状态不动：

```rust
use furnacedb_kv::{KvStore, MemStore};
use furnacedb_replication::{apply_op, read_applied, read_epoch, read_local, Journal, Op, OpKind};

let store = MemStore::new();
let mut j = Journal::new();
let a = j.append_set(b"k", b"v1");
apply_op(&store, &a).unwrap();
j.bump_epoch(2).unwrap();
let b = j.append_set(b"k", b"v2");
apply_op(&store, &b).unwrap();

let zombie = Op { seq: 3, kind: OpKind::SET, key: b"k".to_vec(), value: b"evil".to_vec(), epoch: 1 };
assert!(apply_op(&store, &zombie).is_err()); // StaleEpoch
assert_eq!(read_local(&store, b"k").unwrap().as_deref(), Some(&b"v2"[..]));
assert_eq!(read_applied(&store).unwrap(), 2);
assert_eq!(read_epoch(&store).unwrap(), 2);
```

## 7 自测 3 问

<details><summary>1. `read_stale` 能读到最新值吗？为什么需要 `lag(id)`？</summary>不能保证。它绕过 quorum 直接读某个节点的本地状态机，节点可能被隔离或仍在追赶。`lag(id) = max_commit_index - applied_index`（饱和减）把“旧了多少条”变成可观测数字；失去多数/主节点未知时线性读 `read` 会返回 `NoLeader`/`Aborted`，不会拿旧值冒充。</details>
<details><summary>2. 为什么 failover 后拿过 `Receipt` 的写不会丢？</summary>Raft 门面的 `write` 只在 `wait_committed` 且 `wait_applied` 完成后返回回执，后者要求当前配置的多数派（其中包含新主候选的日志交集）已应用；新 leader 必然包含所有已提交条目。未拿回执的提案可能仍留在旧主日志里，换主时可能被合法截断。</details>
<details><summary>3. 代际围栏能阻止僵尸主在本地继续服务读/写吗？</summary>不能。它只阻止僵尸主把自己的旧代际 op **污染其他副本**：`apply_op` 对低代际返回 `StaleEpoch`，不合并分叉。要阻止分区旧主本地对外服务需要 lease/租约或直接杀掉；分区脑裂的完整解法是把这类场景交给 Raft（term 由共识推进），复制层明确声明只处理 fail-stop。</details>

## 8 误区与扩展

- **误解“主备 = 最终一致，所以确认过的写也能丢”**：错。回执是承诺：只要返回 `Receipt`，failover 后必须可读。允许丢的只有“未确认、可能已提交也可能未提交”的模糊写，客户端应带同一 id 重试。
- **误解“链式节点越多越可靠”**：错。链长增加写延迟与任一环节故障面；链式靠显式 `reconfigure`/`rejoin` 恢复，不靠拉长链提高可用性。
- **误解“epoch 就是 Raft term”**：错。term 由共识层自动推进并驱动选举；epoch 是复制协议里**操作员显式指定**的世代号，用于围栏僵尸旧主，不参与选主。跨代 rejoin 靠 `apply_op` 原子采纳更高 epoch 收敛，而不是靠协商。
- **误解“PBCluster 写失败就完全没发生”**：不要一概而论。确定性拒绝（只剩主时的 `NoQuorum`、All 有节点 down/缺句柄的 `NodeDown`、预检失败）现在发生在记账前，确实无痕；但若主已 apply、复制到部分备份后某个备份应用失败而 ack 不足，journal 会保留该 op 并把失败节点隔离，之后 rejoin/追平会把它补齐。没有 `BackupReceipt` 只表示未达确认门槛；遇到 I/O 类不确定失败时客户端仍不能假定键绝未被写过。
- 继续读：Ring 控制面 `ring-vnode.md`；结构侧 `../.data-structures/replication.md`、`../.data-structures/ring.md`；用户故事 `../docs/18-主从复制-一主多从.md`、`../docs/19-多种复制算法-怎么选.md`；手记 `../.commit/680e19e-primary-backup.md`、`../.commit/998307f-multi-protocols.md`、`../.commit/aab5739-replication-chaos.md`、`../.commit/dd23013-repl-epoch-fencing.md`、`../.commit/fbaf754-rust-port.md`。
