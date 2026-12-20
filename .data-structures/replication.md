# 值班表、糖葫芦与签收单：复制协议三套队形

> 一句话：它在 Raft 与共享日志之上回答“谁对外负责、读走哪档、写到什么算数、故障后谁接班”，并给跨代写入加围栏；Rust 源码在 `crates/furnacedb-replication/src/replication.rs`（`Replication/Role/Receipt/ClusterStatus`）、`repl_core.rs`（`Journal/Op/OpKind/apply_op/replay/write_epoch/read_epoch/Protocol`）、`chain.rs`（`ChainCluster/ChainReceipt`）与 `primary_backup.rs`（`PBCluster/BackupReceipt/AckPolicy`），Raft 成员与集群在 `crates/furnacedb-raft/src/{cluster,node,types}.rs`，行号漂移，以符号名为准。

## 1 生活比喻

连锁咖啡店三家分店约好队形。**主从门面版**（`Replication`，架在 Raft `Cluster` 上）：每天只认一个值班店长（primary = live leader，`role()`/`primary()` 每次现查、绝不缓存“我曾是店长”）；点单只找店长下（`write` 通过 Raft `propose`），拿到的签收条 `Receipt{index, primary}` 表示该 index 已提交并等到所有可达节点应用。查菜单分两档：赶时间的看本店小黑板（`read_stale(id, key)` 读本地状态机，可能落后 `lag(id)`）；较真的走线性读（`read(key)` 经主 ReadIndex）。店长失联后 `failover` 先检查有没有状态面、再杀旧主、等新主出现并追平已应用位点。

**链式版**（`ChainCluster`）：三店排成糖葫芦 `head=1 -> 2 -> ... -> tail=n`；写从 head 进入，沿 `order` 逐个节点 `apply_op`，尾店也贴上才返回 `ChainReceipt{seq, tail}`；线性读去尾店（肯定看到所有已确认写），`read_stale` 可问任意活成员。任何一环挂了写会被 `NodeDown` 挡住（先验活再记账，日志不留序号空洞）；运维用 `reconfigure(new_epoch)` 摘掉坏环并换代，`rejoin` 从磁盘重开并补放错过的 journal 后缀、挂回队尾。

**同步主备版**（`PBCluster`）：三副本 ids `1..=3`，写由 primary 先贴、再按升序贴给活备份；`AckPolicy::All` 要 3 份全贴，`AckPolicy::Majority` 要 2 份；不够就报错不回假回执。`failover(new_epoch)` 先换代围栏，再提拔 applied seq 最高的活备份；`read` 读活 primary，`read_stale` 读任意活节点。

三者共用一条**代际围栏**：每张单子盖“工牌代际”章（`Op.epoch`，append 时盖章、在途不改），每个副本把已应用 seq 与已采用代际和业务写放进同一个原子 `apply` 批次。副本遇到旧代际 op 直接 `StaleEpoch` 拒收（绝不静默合并分叉），遇到新代际 op 则在同一批里原子采用新代际——前店长复活后拿旧工牌回来也污染不了现行账本。

## 2 为什么需要它

Raft 只保证日志过半一致，不替调用方回答：现在谁是主？读会不会读到旧值？写完多久算确认？主挂了谁接班？超时到底算不算提交？复制层把这些问题收进明确 API 与错误枚举：

- **角色**：`Role::{Primary,Secondary}`，down/未知返回 `None`（`Replication::role`）；`primary()` 无单一 leader 返回 `0`，调用方须当正常状态处理而不是 panic。
- **读分级**：线性读 `read` 走 quorum/ReadIndex；`read_stale` 便宜但可能旧，用 `lag(id) = max_commit_index - applied_index`（饱和减）观测。
- **写确认**：`Replication::write/delete` 返回 `Receipt` 前等待 commit 与 apply；`Timeout` 不代表没提交（可能稍后提交），同 key+value 重试收敛，只有全可达应用后才给回执。
- **复制协议取舍**：链式/同步主备在 fail-stop 模型下确定性高、依赖显式成员；分区不是它们的模型（分区归 Raft 管）。`repl_core` 抽出共享 `Journal/apply_op/replay/epoch`，避免每种协议各写一套位点与分叉逻辑。
- **保留键安全**：所有写路径在记账前用 `is_reserved_key`（首字节为 0 的控制空间键）拒绝，防止用户数据覆盖 `\x00__repl__/applied`、`epoch` 等元数据（测试 `test_apply_op_rejects_reserved_keys_atomically`、`test_chain_and_primary_backup_reject_reserved_keys_before_journaling`、`test_replication_facade_rejects_reserved_keys`）。

## 3 长什么样

```text
主从门面（crates/furnacedb-replication/src/replication.rs）：
  write(k,v) ─► is_reserved_key? ─► cluster.propose(encode_set)
              ─► wait_committed(index, WRITE_WAIT_ROUNDS=200)
              ─► wait_applied(index, 200) ─► Receipt{index, primary}
  read(k)        ─► cluster.read_on_leader(encode_get)   // 线性一致
  read_stale(id) ─► cluster.read_local(id, encode_get)   // 本地、可能落后
  role(id): Primary | Secondary | None                    // live，不缓存
  lag(id) = max_commit_index - applied_index（None=down/未知/无状态面）

链式：head(1) ─► 2 ─► ... ─► tail(n)     写全链传播，尾店回执；读尾店
同步主备：[1 primary] ─► 备份 2,3        按 AckPolicy(All=3 / Majority=2) 回执

共享底层（repl_core.rs）：
  Journal{ ops: Vec<Op>, epoch }            Op{seq 1-based, kind SET|DEL, key, value, epoch}
  store keys（保留前缀 \x00__repl__/）：
    applied ─► seq u64LE（0=未应用）
    epoch   ─► u64LE（0=从未围栏）
  apply_op(store, op)：reserved? → next seq? → epoch 比较 → 单批写 user + applied (+epoch)
```

| 协议 / 组件 | 写路径与回执 | 读 | 失败与围栏 |
|---|---|---|---|
| `Replication`（Raft 门面） | `propose` → `wait_committed` → `wait_applied`；`Receipt{index,primary}` | `read` 线性（ReadIndex） / `read_stale` 本地 | 无主 `NoLeader`；超时 `Timeout`；无状态面 `StatusUnavailable` |
| `ChainCluster` | 检查全链活 → `journal.append_set/delete` → 按 `order` 全员 `apply_op`；`ChainReceipt{seq,tail}` | `read` 读尾 / `read_stale` 任意活成员 | 任一成员 down → `NodeDown`；`reconfigure(new_epoch)` / `rejoin` |
| `PBCluster` | 策略门 → 写 journal → primary+活备份应用；`BackupReceipt{seq,primary}` | `read` 活 primary / `read_stale` 任意活节点 | All 缺备份 `NodeDown`；Majority 不足 `NoQuorum`；`failover(new_epoch)` |
| `repl_core` | `Journal` 全序 seq；`Op.epoch` | `read_local` 跳过 `APPLIED_PREFIX` 元数据 | 乱序 `OutOfOrder`；旧代 `StaleEpoch`；回退 `EpochRegression`；0 代 `InvalidEpoch`；保留键 `ReservedKey` |
| `Protocol` | `parse`/`try_parse` | — | 未知名字 `parse` 回落 Raft，`try_parse` 严格 `None` |

不变量：journal 的 seq 从 1 连续递增，每协议只在策略/存活门通过后才 append；`apply_op` 严格只接受 `current + 1`，且业务写、applied、必要时的 epoch 采用在同一 `KvStore::apply` 批次；每节点持久 epoch 只增不减；用户写不能使用首字节 0 的保留键；`Replication` 不缓存角色；`ChainCluster` 的 `order` 只含活成员且不重复，`rejoin` 总挂尾部。

## 4 源码实现

- **共享日志与围栏**（`crates/furnacedb-replication/src/repl_core.rs:NodeId/Seq/OpKind/Op/Journal/APPLIED_PREFIX/is_reserved_key`）：`NodeId = raft::NodeId`，`Seq = u64`；`OpKind(pub u8)` 是 newtype 而非闭枚举，未知字节可从磁盘/线缆读出并在 `apply_op` 返回 `Error::Corruption`，不会因构造失败丢失错误定位；`Op { seq, kind, key, value, epoch }` 全 owned。`Journal::new` 空日志 epoch=1；`append_set/append_del` 赋 `seq = ops.len()+1` 并盖当前 `self.epoch`，返回克隆 `Op`；`bump_epoch(next)` 要求 `next > self.epoch` 否则 `EpochRegression`；`get(seq)` 1-based，越界/0 返回 `None`。
- **持久元数据与 apply**（`repl_core.rs:read_epoch/write_epoch/read_applied/apply_op/replay/read_local`）：`applied_key`/`epoch_key` 都是 `APPLIED_PREFIX` 下的 8 字节小端值；`decode_meta_u64` 缺省返回 0，长度非 8 返回 `Corruption`。`write_epoch` 拒绝 0（`InvalidEpoch`）、拒绝小于当前（`EpochRegression`）、等于当前 no-op、大于当前才写盘。`apply_op(store,&Op)`：先拒保留键（`ReservedKey`），再查 `current = read_applied(store)`，`current.checked_add(1) != Some(op.seq)` 返回 `OutOfOrder`；再查 `current_epoch = read_epoch(store)`，`op.epoch < current_epoch` 返回 `StaleEpoch`，`op.epoch > current_epoch` 记 `adopt = true`；未知 kind 返回 `Corruption`；组装 `writes`：用户 SET/DEL + `applied` +（adopt 时）`epoch`，一次 `store.apply(&writes)?` 原子落盘。`replay(store,journal,from_seq)` 从 `from_seq+1` 起循环 `apply_op` 直到 journal 尾（`from_seq == Seq::MAX` 直接返回）；`read_local` 对 `APPLIED_PREFIX` 前缀返回 `Ok(None)`，其余透传 `store.get`（`Some(empty)` 仍表示存在空值）。
- **主从门面**（`crates/furnacedb-replication/src/replication.rs:Role/Receipt/ClusterStatus/WRITE_WAIT_ROUNDS/Replication`）：`Replication` **按值拥有** `Cluster`（无借用生命周期，`into_cluster(self)` 可取回），`cluster()/cluster_mut()` 借出；`status_override: Option<Arc<dyn ClusterStatus>>` 与 `disable_status` 是测试 seam，`with_status_override`/`without_status` 配置，`status()` 返回 `Option<&dyn ClusterStatus>`。`ClusterStatus` trait 提供 `node_up/node_applied_index/max_commit_index/max_applied_index`，`Cluster` 实现之；`node_exists` 优先状态面，否则用 `read_local` 探针（unknown/down 返回错误）。`primary` 每次调 `cluster.leader().unwrap_or(0)`；`role(id)` 先判存在，再比较 live leader 返回 `Primary` 或 `Secondary`，否则 `None`。`write/delete`：先 `is_reserved_key`（`ReservedKey`），`raft::encode_set/del`，`cluster.propose` 得 `proposal{index,leader}`，`wait_committed(WRITE_WAIT_ROUNDS)`、`wait_applied(WRITE_WAIT_ROUNDS)`（`map_cluster_err` 映射 `NoLeader/Timeout/UnknownNode/AlreadyUp` 等），返回 `Receipt{index,primary:proposal.leader}`。`read` 调 `cluster.read_on_leader` + `decode_read`（首字节 0=不存在，1+uvarint len+bytes=存在，其他 `Corruption`）；`read_stale` 先判 `node_exists` 再 `read_local`。`lag(id)` 对 down/未知或无状态面返回 `None`，否则 `max_commit_index.saturating_sub(node_applied_index)`。`wait_synced(id,index,max_rounds)` 校验节点与状态面，循环 `tick` 至 applied >= index，超时 `Timeout`。`failover(max_rounds)` 先 `leader().ok_or(NoLeader)`，再检查 `status().is_none()` 返回 `StatusUnavailable`（**在 kill 之前**，不留破坏，测试 `test_failover_requires_status_before_killing_primary`），然后 `kill(old)`→`run_until_leader(max_rounds)`→若等于 old 报 `Corruption`→`tick_n(min(max_rounds,10))`→`wait_applied(max_applied,max_rounds)`。
- **链式集群**（`crates/furnacedb-replication/src/chain.rs:ChainReceipt/ChainCluster/open_chain_cluster`）：`ChainCluster` 拥有 `base_dir`、`order: Vec<NodeId>`、`dbs: HashMap<NodeId, kv::DB>`、`dirs`、`down: HashSet`、`journal: Journal`；`open(base,n)` 拒绝 `n==0`（`EmptyChain`），建目录并为 `1..=n` 打开真实 `kv::DB`（`Options::for_tests()`）。`write/delete` 先拒保留键，再 `check_live()` 遍历 `order` 确保每个成员非 down 且 db 存在（否则 `NodeDown`），**之后**才 `journal.append_set/del` 并 `propagate` 对 `order` 每个 id `apply_op`；失败写不会留下 journal 空洞。`head()/tail()` 取首尾（空为 0）；`read` 要求 tail 活着并 `read_local`；`read_stale` 要求 `is_member(id)`；`kill(id)` 关闭并从 `dbs` 移除、记入 `down`（保留 `dirs`）；`reconfigure(new_epoch)` `bump_epoch` 后给所有活 DB `write_epoch`，再过滤 `order` 去掉 down 成员（空则 `EmptyChain`）；`rejoin(id)` 拒绝已打开（`AlreadyUp`），从 `dirs` 重开 DB，`rejoin_replay` 读取 `from=read_applied` 与 `stored_epoch`，若 `stored_epoch > journal.epoch` 返回 `EpochRegression`，否则 `replay(&store,&journal,from)`；成功后将 id 从原 `order` 移除再 push 到尾部，避免重复节点导致同一 op 被应用两次触发 `OutOfOrder`（测试 `test_chain_kill_rejoin_without_reconfigure_keeps_unique_order`）；`Drop for ChainCluster` 关闭全部 DB（保留磁盘目录）。
- **同步主备**（`crates/furnacedb-replication/src/primary_backup.rs:AckPolicy/BackupReceipt/PBCluster/open_pb_cluster`）：`PBCluster::open(base,policy)` 固定 3 副本 `1..=3`、`primary=1`，每个副本打开真实 `DB`；`live_primary()` 返回 primary 若存在且不在 down，否则 0；`check_policy()` 无主 `NoPrimary`，`All` 档任一节点 down 即 `NodeDown`；`replicate(op,primary)` 先对 primary 再对按 id 升序的 `live_backups()` `apply_op`，统计 acked，`All` 需 3、`Majority` 需 2，不足返回 `NoQuorum`（注意失败路径中前序节点可能已应用该 op，因此 `write` 先 journal 后失败可能留下部分应用状态，测试 `test_pb_majority_write_without_backup_leaves_no_quorum_receipt` 只断言不返回假回执；回执只发给策略满足的写）。`read` 读 `live_primary`；`read_stale` 读任意非 down 节点；`kill` 关库保留目录；`failover(new_epoch)` `bump_epoch`、给所有活 DB `write_epoch`、在排除旧 primary 的活备份中挑 applied seq 最大者（`NoCandidate` 若无）；`rejoin` 重开并 `rejoin_replay`（拒绝磁盘 epoch 高于 journal 的 `EpochRegression`）；`Drop` 关闭全部 DB。
- **与 Raft 成员变更和存储缝的关系**：`crates/furnacedb-raft/src/types.rs:ConfChange/Voter` 表达单步成员变更与选民；`Node::on_message`（`crates/furnacedb-raft/src/node.rs`）当前对不在本地 `voter_addrs` 的 `Message::Campaign` 在 term 处理前直接忽略，`on_follower_message` 的投票逻辑再检查 `candidate_is_voter`，因此被移除节点的高 term 过期竞选无法逼合法 leader 下台（提交 `807fb27`，测试 `voter_ignores_campaign_from_removed_node` 与网络测试 `net_conf_change_removes_voter_tears_down_transport`）。复制层持久化存储通过 `crate::support::store_of(db) -> kv::DbStore` 走 `KvStore` trait，核心算法对 `&dyn KvStore` 泛化，因此 `repl_core` 单测可用 `MemStore` 零落盘运行；所有错误统一为 `crates/furnacedb-replication/src/error.rs:Error` 的 typed 枚举（`ReservedKey/StaleEpoch/EpochRegression/OutOfOrder/NoPrimary/NoQuorum/Timeout/StatusUnavailable/...`）。

## 5 在本仓库的演进

- **原 Zig 阶段**：`.commit/680e19e-primary-backup.md` 记录 Raft 之上主从门面（live roles、线性/stale 读、lag、failover、有界等待）；`.commit/aab5739-replication-chaos.md` 记录故障/分区混沌下回执与角色诚实性；`.commit/998307f-multi-protocols.md` 抽出 `repl_core` 共享 journal，落地 chain 与 sync primary-backup；`.commit/dd23013-repl-epoch-fencing.md` 引入 `Op.epoch`、持久化代际、`StaleEpoch/EpochRegression` 与跨代 rejoin（提交 `dd23013` 在当前 git 历史中可查，其余旧 Zig 提交不在当前浅历史，手记保留在 `.commit/`）。
- **Rust 完整移植 `fbaf754`**：对应实现 `crates/furnacedb-replication/src/{replication,repl_core,chain,primary_backup,hints,ring,error}.rs`，`Replication` 改为按值拥有 `Cluster` 并提供 `ClusterStatus` trait/测试覆盖；`ChainCluster/PBCluster` 拥有真实磁盘 `kv::DB` 与共享 `Journal`，以 typed `Error` + `Result`、`Drop` 关闭句柄取代手工释放；`apply_op` 将用户写+applied+epoch 用一个 `KvStore::apply` 批次落盘；所有写入口统一拒绝保留键（Rust 继承 Go 审阅的修复，见 `.commit/fbaf754-rust-port.md` 验证矩阵与 `crates/furnacedb-replication/src/tests/fix_tests.rs`）。`c2c5a15` 的 PR #1 Rust parity 主要补 kv 懒迭代器/安全 reopen，不改变本 crate 协议。
- **近期 Raft 成员安全修复 `807fb27`**：`Node::on_message` 忽略非本地 voter 发来的 Campaign（在 term 比较/step_down 之前），`on_follower_message` 投票再校验候选人属于本地 voter 集，修复“已移除节点用更高 term 竞选把合法 leader 赶下台”的缺陷；网络测试 `net_conf_change_removes_voter_tears_down_transport` 改为重试写入并在 kill 后用 `run_until_leader(30000)` 等待合法 leader，`scripts/crash-loop.sh` 在 verify 前等待被 SIGKILL 的整个进程组退出。设计动机与诚实边界见 `.commit/807fb27-raft-removal-and-crash-wait.md`；`6a0ad94` 修复了 loopback 墙钟测试时序（`.commit/6a0ad94-net-test-timing.md`）。

## 6 动手玩

```sh
cargo test -p furnacedb-replication --lib test_replication_primary_writes_secondaries_converge
cargo test -p furnacedb-replication --lib test_replication_stale_lags_linearizable_does_not
cargo test -p furnacedb-replication --lib test_replication_failover_keeps_committed_writes
cargo test -p furnacedb-replication --lib test_replication_chaos_keeps_receipts_roles_and_lag_honest
cargo test -p furnacedb-replication --lib test_chain_basic_head_writes_tail_reads_prefix_invariant
cargo test -p furnacedb-replication --lib test_chain_reconfigure_fences_stale_generation_zombie_op
cargo test -p furnacedb-replication --lib test_pb_majority_survives_one_failure_failover_keeps_acked_writes
cargo test -p furnacedb-replication --lib test_pb_all_blocks_on_down_backup_until_rejoin
cargo test -p furnacedb-replication --lib test_stale_generation_ops_are_rejected_never_merged
cargo test -p furnacedb-replication --lib test_apply_op_rejects_reserved_keys_atomically
cargo test -p furnacedb-replication --lib test_failover_requires_status_before_killing_primary
cargo test -p furnacedb-raft --lib voter_ignores_campaign_from_removed_node
```

小实验：在 `MemStore` 上演示顺序 apply 与 epoch 围栏拒绝旧代 op：

```rust
use furnacedb_kv::{KvStore, MemStore};
use furnacedb_replication::{apply_op, read_applied, write_epoch, Error, Journal};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mem = MemStore::new();
    let store: &dyn KvStore = &mem;
    let mut journal = Journal::new();

    let op1 = journal.append_set(b"k", b"v");
    apply_op(store, &op1)?;
    assert_eq!(read_applied(store)?, 1);

    journal.bump_epoch(2)?;
    write_epoch(store, 2)?;
    let mut stale = op1.clone();
    stale.seq = 2; // 仍是 epoch=1，但 store 已采用 epoch=2
    assert_eq!(apply_op(store, &stale), Err(Error::StaleEpoch));

    let op2 = journal.append_set(b"k", b"v2"); // 新 op 盖 epoch=2
    apply_op(store, &op2)?;
    assert_eq!(read_applied(store)?, 2);
    Ok(())
}
```

再跑 `cargo test -p furnacedb-replication --lib test_chain_rejoin_converges_across_generations` 与 `cargo test -p furnacedb-replication --lib test_pb_chaos_receipts_survive_faults_under_majority` 查看三协议差异；链式/同步主备会在临时目录创建真实 `n1/n2/n3` FurnaceDB 副本，可用 `ls` 观察关闭后目录保留。

## 7 自测 3 问

1. `Timeout` 意味着写没提交吗？同 key+value 重试安全吗？`Receipt` 到底保证什么？
   <details><summary>答案</summary>`Timeout` 只表示在 `WRITE_WAIT_ROUNDS` 轮内没等到 commit 或所有可达节点 apply，提案仍可能稍后提交；重试同 key+value 是幂等收敛的（Raft 最终应用的值一致），但只有 `Replication::write` 等到 commit 且 `wait_applied` 成功才返回 `Receipt`。`Receipt{index, primary}` 保证该日志 index 已提交且在返回那一刻所有可达节点都应用了它，不保证不可达节点立即追上（它们之后需靠 journal/snapshot 追平）；failover 保证已获回执的写在新主可读（Raft commit 规则），未获回执的提案允许丢。</details>

2. `role()` 对挂掉或未知节点为什么返回 `None` 而不是 `Secondary`？为什么角色不缓存？
   <details><summary>答案</summary>`Role::Secondary` 明确定义为“节点存活但不是 leader”；不存在/已宕节点返回 `None`。把 down 当 Secondary 会错配读流量、掩盖故障。`role(id)` 每次都查 `node_exists`（状态面或本地探针）并比较 `cluster.leader()` 的实时结果，不缓存“我曾是 primary”，否则分区/重选后会出现两个自认为主导致脑裂写；`primary()` 无单一 leader 时返回 0 也是正常可观测状态。</details>

3. 代际围栏（epoch）解决什么问题、不解决什么？`apply_op` 为什么把 applied 与 epoch 和业务写放同一批？
   <details><summary>答案</summary>它阻止被取代的 ex-primary（僵尸主）在分区愈合后拿旧代 op 覆盖/合并现行写：`Journal.append` 给 op 盖当前 epoch，副本持久化已采用 epoch，`apply_op` 遇到 `op.epoch < current` 返回 `StaleEpoch`、遇到更高 epoch 在同一批采用；`reconfigure/failover` 必须显式传入严格更大的 `new_epoch`（重复/回退 `EpochRegression`，0 `InvalidEpoch`），rejoin 也拒绝磁盘 epoch 高于 journal 的节点。它**不**阻止僵尸主在本地继续对外服务旧读写（那要靠杀进程/lease，分区场景归 Raft），也不自动分配 epoch 号。把 applied、用户写、可选 epoch 放同一 `store.apply` 批次，保证崩溃后不会出现“业务写了但 applied 没推进”或“epoch 采用了但数据没写”的半状态；apply_op 先校验保留键与序号/代际再落盘，失败不改状态。</details>

## 8 误区与扩展

- **误区 1：“有 Receipt 就永不丢，或者 `Replication::write` 返回 0 才正常”** → 纠正：`Receipt` 保证返回时刻已提交且所有可达节点已 apply；不可达节点回来要追 journal/快照。`primary()` 返回 0 表示当前无单一 leader（选举中/失多数），调用方必须把它当正常状态；`Timeout` 不代表未提交，重试同 key+value 安全，但只有完成 apply 等待才给回执。sync PB `Majority` 在双故障下可能丢已确认写（诚实模型；要更强用 All 档或 Raft），链式/PB 的故障模型是 fail-stop + 显式成员，不防真分区脑裂（分区交给 Raft）。
- **误区 2：“`ChainCluster` 的写失败也先记 journal，之后补洞就行”** → 纠正：实现刻意把 `check_live()` / `check_policy()` 放在 journal 之前，失败写不占 seq、不留空洞；`apply_op` 严格 `seq == current + 1`，若有空洞后续重放会 `OutOfOrder`。链式 `reconfigure` 和主备 `failover` 都要求显式 `new_epoch` 严格递增，rejoin 只补放 journal 后缀，不能把不同代的分叉按 seq 合并。
- **误区 3：“角色/分区靠复制层自己检测，ring 和 Raft 两套成员表各自为政”** → 纠正：`Replication` 的角色完全取自 Raft live `leader()`，无缓存；ring 的成员权威来自 `build_ring_from_voters(&[raft::Voter])`（`Voter.id`，地址 opaque）。Raft 当前对非本地 voter 的 Campaign 直接忽略且投票检查候选人成员身份（`807fb27`），避免被移除节点扰动集群；被移除节点若继续运行仍可能周期发无人理会的竞选，完整 pre-vote/learner 降级不在本次范围。`Replication` 自己只拥有 `Cluster` 值，通过 `ClusterStatus` trait 解耦状态查询以便测试替换。
- **误区 4：“`Op.epoch` 可以省掉或用 0 表示未初始化”** → 纠正：`Journal::new` 起始 epoch=1，`Op` 无默认 epoch，append 必须盖章；`write_epoch` 拒绝 0（`InvalidEpoch`），重复/回退返回 `EpochRegression`；跨代 rejoin 不预置当前 epoch 到新盘，否则旧代前缀 op 会被误判 `StaleEpoch` 而无法重放收敛（见 `.commit/dd23013-repl-epoch-fencing.md`）。
- **下一步读**：[ring.md](./ring.md)（ring 放置、分页 handoff 与 hinted handoff）→ [raft-log.md](./raft-log.md) 与 [raft-persist.md](./raft-persist.md)（Raft 日志、去重、成员变更与持久化）→ [storage-seam.md](./storage-seam.md)（`KvStore`/`DbStore` 缝）→ [.algorithms/replication-protocols.md](../.algorithms/replication-protocols.md) → [docs/18-主从复制-一主多从.md](../docs/18-主从复制-一主多从.md) → [docs/19-多种复制算法-怎么选.md](../docs/19-多种复制算法-怎么选.md) → [.commit/dd23013-repl-epoch-fencing.md](../.commit/dd23013-repl-epoch-fencing.md) → [.commit/fbaf754-rust-port.md](../.commit/fbaf754-rust-port.md)。
