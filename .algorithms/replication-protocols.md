# 同城鲜奶的三条配送线：主备门面、链式接力、共享账本与代际工牌

> 一句话：Raft 之外还有三种复制选择——Raft 之上的主备门面（分级读 + lag + 回执保证）、头写尾读的链式复制、以及共享 journal 上的 all/majority 同步主备；所有协议共用 `crates/furnacedb-replication/src/repl_core.rs` 的顺序账本与 epoch 围栏，入口见 `replication.rs`、`chain.rs`、`primary_backup.rs`。符号名为准。

## 1 生活比喻

同城三家鲜奶站要保证“订出去的奶不能凭空变味”，有三条路线，外加一张防串班的工牌：

- **主备门面（`Replication`，骑在 Raft 上）**：总店（primary）接单，发票（`Receipt`）只开给“已提交且触达可达节点”的单子；分店（secondary）可抄黑板。要最新鲜问总店（`read` 走 ReadIndex），赶时间看分店（`read_stale`，接受滞后但用 `lag(id)` 标出落后几单）。总店倒了，`failover` 杀旧主、让 Raft 选新主并等沉降；拿过发票的奶一单不丢。
- **链式接力（`ChainCluster`，自有磁盘副本）**：订单从队头（head）一路传到队尾（tail），每家都落一笔，**尾店盖章才算收据**；读最新直接问尾店，因为尾店见过全序。中间任何一家掉线，整条链停写（`NodeDown`），直到 `reconfigure` 摘掉坏节点并换新代际；坏节点修好 `rejoin` 回尾店补课。
- **共享账本上的同步主备（`PBCluster`，自有 3 个副本）**：主店先把单子记进公共账本并自己应用，再同步抄给活着的分店；`AckPolicy::All` 要三份全到，`AckPolicy::Majority` 要 2/3。主店倒了，`failover` 先换工牌代际，再选 `applied` 最高的分店接班。
- **代际工牌（epoch）**：每张订单在进账本时盖上当前代际章（`Op.epoch`），每个副本把自己的代际落盘。旧代际的僵尸骑手（分区愈合后回来的旧主）送来同序号但低代际的单子一律拒收（`StaleEpoch`），绝不静默合并分叉；新一代际的订单则和写入原子采纳。换代只能操作员显式给更大数，重复或回退直接报 `EpochRegression`——这是复制层的“工牌”，不是 Raft 的 term。

## 2 为什么需要它

| 不做 | 后果 | 对应提交 / 实现 |
|---|---|---|
| 只有 Raft | 小集群/弱一致场景付出不必要的选举与多数派代价 | `680e19e` Raft 门面；`998307f` 链式与同步主备 |
| 不分级读 | 所有读都走多数派，或分店黑板的旧值冒充最新 | `Replication::read/read_stale/lag` |
| 回执不诚实 | 故障后客户端以为写成功，实际丢失 | `aab5739` 混沌断言 + `Receipt` 只在提交并应用后签发 |
| 先记账后验活 | 失败写留下序号空洞，后续 `OutOfOrder` | `998307f`：chain `check_live` / PB `check_policy` 前移到 journal 之前 |
| 无代际围栏 | 僵尸旧主同 seq 分叉写静默覆盖已确认值 | `dd23013`：`Op.epoch` + `apply_op` 校验 + `StaleEpoch` |
| 控制键可写 | 用户 key 覆盖 `epoch/applied` 元数据 | Rust 全路径 `is_reserved_key` 拒绝，`apply_op` 再兜底 |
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
          read  -> ReadIndex 问主 -> decode 0/1+uvarint+value；read_stale 直接本地读
          failover -> 先查 status 可用 -> kill(old) -> run_until_leader -> tick_n -> wait_applied

链式: check_live(全链活) -> journal.append(stamp epoch) -> 逐跳 apply_op -> tail 确认 -> Receipt
      read 读 tail；read_stale 读任一活节点
      kill 保留磁盘；reconfigure(new_epoch) 换代+剔除 down；rejoin 挂尾并 replay 后缀

同步主备: check_policy(主活；All 还要求无 down) -> journal.append -> 主 apply -> 活备份按 id 升序 apply
          acked >= need(All=3, Majority=2) 才返回 BackupReceipt
          failover(new_epoch) -> 换代+fence 活节点 -> 选 applied 最大的活备份
```

| 协议 | 写代价 | 读 | 故障转移 | 适用边界 |
|---|---|---|---|---|
| Raft 门面 `Replication` | 多数派提交 + 等待可达节点全部 apply | 主 ReadIndex / 分店 stale + `lag` | 自动选主 + 预检 + 沉降 | 需要分区容忍与强一致 |
| 链式 `ChainCluster` | O(链长) 次 apply，尾确认 | 尾读最新 / 任意 stale | `reconfigure(new_epoch)` 摘除；`rejoin` 挂尾 | 顺序流水线、fail-stop |
| 同步主备 `PBCluster` | 主 + 活备份应用；All 等三份 / Majority 等两份 | 主读 / 任意 stale | `failover(new_epoch)` 选 applied 最高备份 | 固定 3 副本、无分区模型 |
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

- **`crates/furnacedb-replication/src/repl_core.rs` 底座**：`APPLIED_PREFIX = b"\x00__repl__/"`，`is_reserved_key` 判断首字节为 0；`Journal { ops: Vec<Op>, epoch }` 从 1 起步，`append_set/append_del` 深拷贝 key/value 并盖当前 epoch；`OpKind` 用 `#[repr(transparent)] struct OpKind(pub u8)` 保留未知字节，`apply_op` 遇到未知 kind 返回 `Corruption`。`write_epoch(0)` 报 `InvalidEpoch`，小于已存值报 `EpochRegression`，相等是 no-op；`read_applied/read_epoch` 对长度非 8 字节的元数据报 `Corruption`。`replay` 从 `from_seq+1` 按序调用 `apply_op`；`read_local` 对 `APPLIED_PREFIX` 下的键返回 `None`。`Protocol::parse` 对未知名字 fail-open 回 Raft，`try_parse` 才严格。
- **Raft 门面 `crates/furnacedb-replication/src/replication.rs:Replication`**：`Replication { cluster, status_override: Option<Arc<dyn ClusterStatus>>, disable_status }`，`status()` 返回 `None` 时 `lag` 返回 `None`、`wait_synced` 返回 `StatusUnavailable`，绝不假装同步。`write/delete` 先拒绝控制键，再调 `Cluster::propose`（`NoLeader/Timeout` 经 `map_cluster_err` 映射），等待 `wait_committed` 与 `wait_applied`（`WRITE_WAIT_ROUNDS = 200`）；`Receipt { index, primary }` 只在两步完成后签发。`failover` 的顺序是：取当前 leader -> **检查 `status().is_some()`**（不满足返回 `StatusUnavailable` 且不杀任何人）-> `kill(old)` -> `run_until_leader` -> 再 tick 若干轮 -> 对 `max_applied_index` `wait_applied`。回归测试 `test_failover_requires_status_before_killing_primary` 用 `without_status()` 证明原 leader 还在。
- **链式 `crates/furnacedb-replication/src/chain.rs:ChainCluster`**：`ChainCluster::open(n)` 建 `n` 个真实 `kv::DB`，`order` 为活链；`write/delete` 先 `is_reserved_key` 再 `check_live`（空链 `EmptyChain`，任何成员 down `NodeDown`），然后 `journal.append_*`，最后按 `order` 对每个 DB `apply_op`，成功才返回 `ChainReceipt { seq, tail }`。顺序保证不变量：沿链 `applied_index` 非增、尾节点 `applied == journal.last_seq()`。`reconfigure(new_epoch)` 先 `journal.bump_epoch`，再对活节点 `write_epoch`，最后把 down 成员从 `order` 摘掉（空链报 `EmptyChain`）；`rejoin(id)` 打开旧目录、`rejoin_replay` 检查磁盘代际不高于当前 journal（否则 `EpochRegression` 并关闭移除句柄），`replay` 后**先过滤 `order` 中旧位置再把 id 推到尾部**，避免重复节点对后续 op 二次 apply 触发 `OutOfOrder`。失败 rejoin 会移除 DB 句柄但保留“非 down”语义（与 Zig 参考实现一致）。
- **同步主备 `crates/furnacedb-replication/src/primary_backup.rs:PBCluster`**：固定 3 副本（1..=3，初始 `primary = 1`），`AckPolicy` 默认 `All`。`check_policy` 先确认 `live_primary() != 0`，`All` 下任何 down 成员都返回 `NodeDown`；`write/delete` 在 journal 追加后 `replicate`：主 DB 先 `apply_op`，再按 id 升序对 `live_backups()` 应用，统计 `acked` 与 `need`（All=3 / Majority=2），不足返回 `NoQuorum`。`failover(new_epoch)` 先换代并 fence 全部活节点，再在非当前 primary 的活备份里选 `applied_index` 最大者（并列取最小 id），无候选返回 `NoCandidate`；`rejoin` 与 chain 同理检查未来代际盘并重放。注意 majority 只剩主时写会返回 `NoQuorum`，但主已记录并应用该 op，后续备份 rejoin 会重放收敛——测试 `test_pb_majority_write_without_backup_leaves_no_quorum_receipt` 明确锁住这一诚实行为。
- **控制键与恢复安全**：`fix_tests.rs` 覆盖了 `apply_op` 在写入任何键之前拒绝控制键（包括 `epoch`、`applied`、hint 前缀）且不改 applied/epoch；chain 与 PB 在进 journal 前拒绝控制键（`journal.last_seq()` 不变）；门面 `Replication::write/delete` 同样拒绝。`chain.rs`/`primary_backup.rs` 均有 `kill` 保留磁盘、`rejoin` 重放缺失后缀、拒绝未来代际盘的测试。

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
- **误解“PBCluster Majority 写失败就完全没发生”**：错。当只剩主活时主可能已应用且进了 journal 才返回 `NoQuorum`，之后备份 rejoin 会通过 replay 收敛；没有 `BackupReceipt` 只表示未达确认门槛，客户端不能据此假定键未被写过。
- 继续读：Ring 控制面 `ring-vnode.md`；结构侧 `../.data-structures/replication.md`、`../.data-structures/ring.md`；用户故事 `../docs/18-主从复制-一主多从.md`、`../docs/19-多种复制算法-怎么选.md`；手记 `../.commit/680e19e-primary-backup.md`、`../.commit/998307f-multi-protocols.md`、`../.commit/aab5739-replication-chaos.md`、`../.commit/dd23013-repl-epoch-fencing.md`、`../.commit/fbaf754-rust-port.md`。
