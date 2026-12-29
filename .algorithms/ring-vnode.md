# 藏书楼的格口与代班便签：一致性哈希环、稳定认领、分页搬家与 hinted handoff

> 一句话：给每个 key 找固定格口和主馆员（vnode），按偏好列表复制 N 份，用 R+W>N 保证读写相交；换成员时尽量不动老格口、先预览再搬家，分页搬完再删源；主馆员出差时邻居代收并贴代际便签，回来按代际归还。实现见 `crates/furnacedb-replication/src/ring.rs`（公开门面）+ `ring/{placement,quorum,handoff,anti_entropy,scan}.rs` 与 `hints.rs`，分页契约来自 `crates/furnacedb-kv/src/kvstore.rs:KvStore::scan_page`（`DbStore` 与 `MemStore` 各自实现）。符号名为准。

## 1 生活比喻

一座藏书楼把藏书位分成 P 个小格（partition），每位馆员（node）认领若干格，格子的归属表就是环（`Ring.owners`）：

- **找格口**：每本书（key）先按 `Wyhash(key) % P` 算出格号，再看格主的名字——同一本书永远落在同一格，和今天谁值班无关。建环冷启动时用 `Wyhash(格号) % 选民数` 定初始格主；这是确定性的，但加人时如果每次重算，会搬动大半格。
- **重要书要 N 份**：从格号出发顺环往前走，找 N 个**不同**馆员组成偏好列表（`preference_list`）；有人请假（`down`）就跳过，饿死就报 `NotEnoughReplicas`，绝不拿同一个人凑两份。写要 W 人签收、读要 R 人点头，配置必须满足 R+W>N，否则读可能永远错过最新写。
- **稳定认领与两阶段调岗**：来一位新馆员，先保住所有仍在职的老馆员手里的格（零搬迁优先），孤儿格按格号升序补给“最闲且未达标”的馆员，再把超标者的格匀给欠标者，平局一律按馆员 id/格号升序，全网算出同一张表。`stage_membership` 只把新表和搬家单（`StagedPlan`）拿给你看，不碰活环；`commit_plan` 才换表并剪掉离场者的请假条。
- **分批搬家**：格子太大一页搬不完，就按 `PageLimit { max_keys, max_bytes }` 分页：每页先收集（`collect_handoff_keys_paged`），再拷贝（`apply_handoff_keys`）、逐键对账（`verify_handoff_keys`）、最后原子删除源（`delete_handoff_keys`）。游标指向“本页最后**拿走**的 key”，没拿的下一轮再看，保证不重不漏；崩在中间从游标续搬，已完成页是已验证副本。
- **查水表**：给每格算一个与顺序无关的指纹（`partition_digest`：所有 live 键的 `Wyhash(key) ^ Wyhash(value)` 异或），两边一对 `divergent_partitions` 就列出分歧格；修复只做“按格收集 + 拷贝 + 对账”，**不删源**。
- **代班便签（hinted handoff）**：格主出差时，写先交给 fallback 邻居；邻居在保留前缀 `\x00__ring__/hint/` 下落盘一张便签（目标节点 + 用户 key → 代际 + 墓碑标志 + 值），同键仅允许同代或更新代覆盖（旧代迟到报 `StaleEpoch`）。人回来后 `handback_hints` 只归还代际匹配的，代际不对的留着并计 `stale`，满了大声报 `HintsFull`，清理必须走显式的 `discard_hints`。
- **按前缀的 quorum 与 dijkstra 式巡检**：`QuorumPolicy` 给热 key 配高 quorum、冷数据用默认，最长前缀优先；`Coverage`/`fold_ring` 能从任意格出发恰好走遍全环一次。

## 2 为什么需要它

| 不做 | 后果 | 对应提交 / 实现 |
|---|---|---|
| 无 placement 层 | key 路由靠广播或写死映射，加节点全量搬家 | `c6d50a5`：`Ring`、`plan_handoff`、preflist |
| preflist 可重复主人 | 同一节点算两份副本，挂一台丢两份，quorum 失真 | `fill_preference_list` 去重 + `require_alive_targets` |
| 弱 quorum 上线 | R+W≤N，读集合与写集合可能不相交，永远读旧值 | `new_quorum` 构造期报 `WeakQuorum` |
| 只按哈希重分 | 多一个节点搬动大半格，运维成本不可控 | `fb06d06`：稳定认领 + 两阶段 + 反熵摘要 |
| 搬家一步到位 | 拷贝中途崩，数据两边都有/都没 | copy → verify → delete 三段式 |
| 全量物化搬一格 | 热格一次 scan 爆内存，没有续搬语义 | `db978fd`：`scan_page` + 分页游标 + 驱动循环 |
| 游标指“最后看过” | limit 在页中截断后，未收集的匹配 key 被永久跳过 | `db978fd` 修复：游标指最后拿走的 key |
| 代班写没归还路径 | 主人回归后数据留在邻居手里，或旧代际复活覆盖新值 | `hints.rs` 落盘暂存、按 epoch 归还、stale 留置 |
| 控制键被当用户数据搬走 | Raft/repl 元数据被迁移或摘要污染 | `is_reserved_key` 跳过并计 `skipped_reserved` |

## 3 怎么做

```text
key ──Wyhash(key) % P──> partition p ──owners[p]──> 格主 vnode
preflist: 从 p 顺环走，收集不重复主人；alive 版本跳过 down 成员
quorum:   new_quorum(n, r, w) 校验 r+w>n；acks_met(acks, need) 且 need==0 视为未满足
搬家:     plan_handoff(old, new) 只列 from!=to 的格；同形才允许比较
成员变:   stage_membership(voters) -> StagedPlan{owners, moves}
          └─ 留存老主人 -> 孤儿格给最闲者 -> 超标/欠标对倒 -> 同输入必得同表
          commit_plan(plan) -> 换 owners + 剪离场 down 标记 -> 返回 moves
分页:     collect_handoff_keys_paged(source, ring, new_owner, prefix, start_after, limit)
          -> PagedBatch { batch, next: Option<key> }；next=None 才表示流到头
          migrate_handoff_paged: 循环 collect -> apply -> verify -> delete 直到 next=None
反熵:     partition_digest = XOR(Wyhash(key) ^ Wyhash(value))
          divergent_partitions -> 对每格 collect_partition_keys + apply + verify（不删源）
hint:     stash_hint -> handback_hints(dest_store, stash, dest, expected_epoch, limit)
          -> HandbackStats { applied, stale }；不匹配 epoch 留原地；discard_hints 显式清
```

| 操作 | 复杂度 / 代价 | 说明 |
|---|---|---|
| 建环 `Ring::build` | O(P log n)（选民排序一次） | P 上限 `MAX_PARTITIONS = 4096`，默认 64 |
| 查格主 / preflist | 最坏 O(P)（顺环找不同主人） | P 有界；`require_*` 缺人即报错 |
| `stage_membership` / `sync_membership` | O(P·n) 最坏 | 每步再均衡总偏差减 2，必终止；确定性平局 |
| 查 quorum / `for_key` | O(1) / O(overrides) | 最长前缀匹配，默认 quorum 兜底 |
| 全量搬家一页 | 一次 `scan_page` + 一次原子 apply + verify | 源删除再走一次原子 batch |
| 反熵摘要 | 每 store O(keys) 单遍 + O(P) 摘要数组 | 通过有界 `scan_page` 流式累计，不再每分区全量扫描 |

## 4 源码实现

`ring.rs` 是公开门面，行为拆入 `ring/{placement,quorum,handoff,anti_entropy,scan}.rs`；它们与 `hints.rs` 都是纯值 + `KvStore` 窄接口：输入校验失败返回 typed `Error`（`BadPartitionCount`、`DuplicateNode`、`WeakQuorum`、`RingMismatch`、`SameStore`、`ReservedKey`、`NotReplicated`、`Mismatch`、`HintsFull` 等），不 panic；`Ring` 拥有 `owners: Vec<NodeId>` 与 `down: HashSet<NodeId>`，`HandoffBatch` 拥有收集到的 `Vec<kv::Kv>`，`PagedBatch` 拥有本页与游标，返回给调用方后生命周期独立。`DbStore::scan_page` 用 `DB::new_iter` + `seek_ge` 跳过 `start_after` 本身，`limit == 0` 报 `BadLimit`；`MemStore::scan_page` 在有序扫描结果上做同义截取，行为一致（`DbStore` 的迭代器仍可能在内部物化文件，分页保证的是返回批次与 apply/delete 批大小，而非 transient 内存严格有界）。

```rust
// ring.rs（门面；行为在 ring/{placement,quorum,handoff,anti_entropy}.rs）
pub fn build_ring(partitions: u32, voters: &[NodeId]) -> Result<Ring>;
pub fn partition_for_key(key: &[u8], partitions: u32) -> Partition;
impl Ring {
    pub fn stage_membership(&self, voters: &[NodeId]) -> Result<StagedPlan>;
    pub fn commit_plan(&mut self, plan: StagedPlan) -> Result<Vec<Move>>;
    pub fn preference_list(&self, key: &[u8], out: &mut [NodeId]) -> Result<usize>;
}
pub fn collect_handoff_keys_paged(
    source: &dyn kv::KvStore, ring: &Ring, new_owner: NodeId, prefix: &[u8],
    start_after: Option<&[u8]>, limit: PageLimit,
) -> Result<PagedBatch>;
// hints.rs
pub fn stash_hint(stash: &dyn kv::KvStore, key: &[u8], value: Option<&[u8]>,
                  dest: NodeId, epoch: u64, max_per_dest: usize) -> Result<()>;
pub fn handback_hints(dest_store: &dyn kv::KvStore, stash: &dyn kv::KvStore,
                      dest: NodeId, expected_epoch: u64, limit: usize) -> Result<HandbackStats>;
```

- **放置与偏好列表**：`partition_for_key` 直接用 `kv::wyhash(key) % partitions`（`partitions==0` 返回 0 防崩）；`Ring::build` 用 `hash_partition(p) = kv::wyhash(&p.to_le_bytes()) % n` 从排序选民选格主；`build_from_voters` 只取 `Voter.id`，地址对放置层透明。`require_preference_list` 与 `require_alive_targets` 分层报错：`BadQuorum`（n=0）、`SmallBuffer`、`NotEnoughOwners`/`NotEnoughReplicas`。`mark_down/mark_up` 对不在环里的 id 报 `UnknownNode`。`Coverage::new(partitions, start)` 拒绝 0 环或越界起点，`next()` 走完恰好一圈。
- **稳定认领细节**：`claim_owners` 先把不在新成员集里的 owner 标成内部哨兵 0；目标配额 `targets[i] = P/n + (i < P%n ? 1 : 0)`（按成员 id 升序，前余数个多一格）；孤儿格按格号升序交给 `counts[j] < targets[j]` 且当前计数最小的成员（平局最小 id）；然后循环找超标最多与欠标最多的成员，把 donor 编号最小的格改给 recipient，每步总偏差减 2。`stage_membership` 失败不碰活环（测试 `test_stage_previews_without_touching_commit_adopts`）；`commit_plan` 还要求 `owners` 无 0（否则 `BadNodeId`），并从当前 live 表重算“逐分区 from→to”的 implied moves 与 plan.moves 完全相等（伪造、篡改或并发生效后的过期计划返回 `RingMismatch`），全部通过后才换表并只保留仍为 owner 的 down 标记。
- **分页搬家的游标与严格预算**：`collect_handoff_keys_paged` 循环 `scan_page(prefix, after, scan_limit)`，`scan_limit = max_keys.max(64)`；跳过控制键（计入 `skipped_reserved`）与非新主人的键；`stats.scanned` 只统计实际检查到的条目（达标提前 break 时不把整页算进去）。`max_bytes > 0` 时新条目必须满足 `total_bytes + key.len() + value.len() <= max_bytes`；若当前页还是空的而首条匹配键就超预算，直接报 `BadLimit`（绝不超发也无死循环），否则停止并把 `next` 设为 `last_taken`（若本页一条没拿则用页尾键推进）。每页都校验游标严格前进，防坏后端原地循环。达到限制返回 `Some(cursor)`（调用方需再取一页确认耗尽，`next == None` 才到头），下一页从严格大于游标的键开始。测试 `test_paged_handoff_empty_key_cursor_is_non_nil` 钉住空 key 游标；`test_paged_migration_byte_budget_and_resume_cursors` 与 `test_paged_handoff_byte_budget_edges_and_scanned_stats` 验证严格预算、单项超限与 scanned 统计。
- **三段式与反熵**：`apply/verify/delete_handoff_keys` 都先校验批次不含控制键（否则 `ReservedKey` 且不触碰存储）；`verify_handoff_keys` 缺键报 `NotReplicated`，值不等报 `Mismatch`；`delete_handoff_keys` 是单次 `apply` 批删，源在 verify 通过前不被触碰。`migrate_handoff_paged` 先拒绝同一 store 引用（`SameStore`），再每页 `apply → verify → delete`，`MigrateStats { pages, keys, bytes }` 累计；验证失败直接返回，失败页源数据仍在。反熵的 `collect_partition_keys` 只按 `partition_for_key` 过滤不按 owner，`apply` 到目标再 `verify`，不删源；`partition_digest`/`ring_fingerprint`/`divergent_partitions` 通过 `ring/scan.rs` 的有界 `scan_page` 单遍流式累计（每 store 一次扫描，摘要数组 O(P)），不再对每个分区调用全量 `scan`；`fold_ring` 回调返回错误立即中止。
- **hints 格式与语义**：`HINT_PREFIX = b"\x00__ring__/hint/"`，键为 `prefix ++ dest(u64LE) ++ key`，值为 `epoch(u64LE) ++ tombstone(u8, 0/1) ++ value`；`decode_hint` 拒绝长度不足、epoch=0、tombstone 非 0/1、墓碑带多余字节。`stash_hint` 要求 dest≠0、epoch≠0、key 非控制键、`max_per_dest > 0`，整段扫描/覆盖在 `store_ops_lock` 下执行（并发 stash 不会突破容量）；扫到的同 key 记录先 `decode_hint`：损坏则 `Corruption` fail-closed，`epoch < existing_epoch` 返回 `StaleEpoch`（迟到旧代不能覆盖新代），同代/更新代才覆盖（即使已满）；无同 key 且 `existing.len() >= max_per_dest` 返回 `HintsFull`。`handback_hints` 按 `scan` 的键序检查最多 `limit` 条（stale 也消耗 limit），先在内存里解码/校验全部选中项（损坏 payload `Corruption`、user key 为控制键 `ReservedKey`），任一失败都不触碰目标/暂存；stale 只计数并保留；匹配项汇总成 `dest_store.apply` 的单个原子批次（set 或 tombstone delete），全部成功后再用单个 `stash.apply` 批次删除已应用键。目标应用与暂存删除仍是两个 store 的两批（跨 store 无事务），崩溃窗口由诚实声明记录。
- **策略与夹具**：`QuorumPolicy::set` 拒绝空前缀、同前缀替换而非重复追加；`QuorumPolicy::for_key` 只在更长前缀匹配时替换默认值。`build_ring_from_voters` 与 `test_ring_build_from_voters_mirrors_raft_membership` 保证消费 Raft 确认后的选民表；`plan_handoff` 对 shape 不同（partition 数或 owners 长度）直接 `RingMismatch`。

## 5 在本仓库的演进

- **Zig 参考实现**：`c6d50a5` 首轮落地 `Ring`、preflist、`Quorum` 校验、`Coverage`、copy/verify/delete 搬家与命名空间收集，明确“只取 riak_core 的放置/协调思想，不做 gossip/后台线程”；`fb06d06` 第二轮加入 `claim_owners` 稳定认领、`StagedPlan` 两阶段成员变更、分格 XOR 摘要与按格修复；`db978fd` 第三轮加 `scan_page` 缝、分页 handoff（修复“游标指最后看过导致漏 key”真 bug）、`hints.rs` 落盘暂存/归还/stale/清理、`QuorumPolicy` 前缀 quorum 与 `fold_ring`/`ring_fingerprint`。
- **Rust 移植 `fbaf754`**：`Ring`/`StagedPlan`/`HandoffBatch`/`PagedBatch`/`HandbackStats` 全部改为拥有 `Vec` 的 Rust 结构体，函数签名从错误码/allocator 改为 `Result<T>` + `KvStore` trait；`MemStore` 与真实 `DbStore` 共享 `scan_page` 契约，`Drop` 清理临时目录的测试工具替代手工释放。
- **相关后续**：`c2c5a15`补齐 KV 懒迭代器与旧 SST 重开，不改变 ring/hints API，但 `DbStore::scan_page` 正建立在 `DB::new_iter`/`seek_ge` 之上；`3359513` 把 ring/vector 手册合并进 `.algorithms/.data-structures` 体系。本轮没有引入 gossip、后台 AAE 线程或向量时钟，成员权威始终是 Raft 选民表。

## 6 动手玩

```sh
# 建环确定性、preflist 前走、存活列表跳过 down
cargo test -p furnacedb-replication test_placement_is_deterministic_and_preflists_walk_forward
cargo test -p furnacedb-replication test_alive_preflists_skip_down_members_and_fail_loudly_when_short
# 稳定认领与两阶段预览
cargo test -p furnacedb-replication test_sync_membership_is_stable_balanced_complete_and_prunes
cargo test -p furnacedb-replication test_stage_previews_without_touching_commit_adopts
# 分页搬家、字节预算、空 key 游标
cargo test -p furnacedb-replication test_paged_migration_moves_namespace_in_bounded_chunks_with_resume
cargo test -p furnacedb-replication test_paged_migration_byte_budget_and_resume_cursors
cargo test -p furnacedb-replication test_paged_handoff_empty_key_cursor_is_non_nil
# 副本三段式、反熵、quorum 策略
cargo test -p furnacedb-replication test_ownership_handoff_copies_verifies_then_deletes_one_namespace
cargo test -p furnacedb-replication test_anti_entropy_finds_exactly_divergent_partitions_and_repairs_them
cargo test -p furnacedb-replication test_quorum_parameters_reject_weak_and_malformed_settings
cargo test -p furnacedb-replication test_quorum_policy_matches_longest_prefix_else_default
# hint 暂存/归还/stale/满表/损坏
cargo test -p furnacedb-replication test_hint_stash_handback_and_stale_generations
cargo test -p furnacedb-replication test_hint_handback_limit_and_tombstone_and_empty_value
```

小实验（Rust 测试片段）：在 `MemStore` 上给节点 2 暂存一张代际 5 的 hint，再用代际 7 归还应被留置：

```rust
use furnacedb_kv::{KvStore, MemStore};
use furnacedb_replication::{handback_hints, hint_count, stash_hint};

let stash = MemStore::new();
let dest = MemStore::new();
stash_hint(&stash, b"u/a", Some(b"v"), 2, 5, 1024).unwrap();
let bad = handback_hints(&dest, &stash, 2, 7, 100).unwrap();
assert_eq!((bad.applied, bad.stale), (0, 1));
assert_eq!(hint_count(&stash, 2).unwrap(), 1);
assert_eq!(dest.get(b"u/a").unwrap(), None);
let ok = handback_hints(&dest, &stash, 2, 5, 100).unwrap();
assert_eq!((ok.applied, ok.stale), (1, 0));
assert_eq!(dest.get(b"u/a").unwrap(), Some(b"v".to_vec()));
```

## 7 自测 3 问

<details><summary>1. 为什么 preflist 必须找 N 个不同主人，且 R+W>N？</summary>`N` 是副本数，如果同一个节点在列表里出现两次，它宕机等于一次丢两份副本，quorum 计数也失去意义。`R+W>N` 保证任意读集合与任意写集合至少有一个共同副本，否则存在一组读节点永远看不到最新写，数学上无法保证读到新值；本仓在 `new_quorum` 构造期就拒绝 `WeakQuorum`。</details>
<details><summary>2. 稳定认领与“每次按哈希重建”差在哪？stage/commit 解决什么问题？</summary>重建按哈希重算，加一个节点可能搬动大半格；稳定认领保留所有仍在成员集里的老 owner，只把离场者的孤儿格和超出配额的格按确定性规则重新分配，搬家量最小且所有节点算出同一结果。stage 把“算方案”与“生效”拆开，运维可先看 `StagedPlan.moves` 评估影响面；commit 只做形状校验、换 `owners`、剪 down 标记并返回 moves，本身不搬数据。</details>
<details><summary>3. 分页游标为什么必须指“最后拿走的 key”，而 `None` 与空页是什么关系？</summary>若游标指“最后检查过的 key”，当页中达到 `limit` 截断收集时，同页后面尚未收集的匹配 key 会被下一页的“严格大于游标”跳过，造成静默漏迁；指最后拿走的 key，未拿的会被下一轮重看（若整页没拿到才推进到页尾）。`next == None` 才表示流已耗尽；空批次也可能有非空游标（例如空字节 key），所以停机条件必须是 `next == None`，而不是 `batch.keys.is_empty()`。</details>

## 8 误区与扩展

- **误解“一致性哈希就是 `hash % N`”**：错。取模只是 key→格；一致性还包括格→主人的确定性映射、preflist 去重前走、成员变更只动必须动的格子、以及 quorum 配置校验。本仓把冷启动 `build`（哈希分配）和稳态 `sync_membership`（稳定认领）分成两套哲学，不混用。
- **误解“ring 应该自己发现成员变化”**：错。成员权威属于 Raft conf 日志，ring 只消费确认后的 `Voter` 列表（`build_from_voters`/`sync_membership`）；另起 gossip 会和 Raft 打架。`down` 也只是调用方显式传入的健康标记，不是 ring 猜出来的。
- **误解“hint 代际对不上就自动清掉或直接覆盖”**：错。直接应用会复活旧值，自动清理等于静默丢数据；本仓选择留置 + `stale` 计数 + `discard_hints` 显式清理，把决定权留给运维，代价是需要监控和人工收尾。
- **误解“分页 = 真流式、内存有界”**：错。`scan_page` 界定的是返回批次与 apply/delete batch 的大小；`DbStore::scan_page` 仍通过 `DB::new_iter` 创建迭代器，底层可能物化文件/块，transient 内存并不由分页 API 严格封顶，真实内存控制要靠窄前缀与多分区。签名已为未来更懒的迭代器预留。
- 继续读：复制协议 `replication-protocols.md`；结构侧 `../.data-structures/ring.md`、`../.data-structures/replication.md`；用户故事 `../docs/19-多种复制算法-怎么选.md`；手记 `../.commit/c6d50a5-riak-ring.md`、`../.commit/fb06d06-ring-round-two.md`、`../.commit/db978fd-ring-round-three.md`、`../.commit/dd23013-repl-epoch-fencing.md`、`../.commit/fbaf754-rust-port.md`。
