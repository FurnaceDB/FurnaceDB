# 信箱墙、搬家单与前台小本：一致性哈希环 Ring

> 一句话：它是一张“格号 → 主人”的定长表加上偏好列表、quorum 策略、稳定认领的两阶段成员变更、分页 handoff、反熵摘要与 hinted handoff；Rust 源码在 `crates/furnacedb-replication/src/ring.rs`（公开门面，原 `ring::*` 路径不变；行为拆入 `ring/placement.rs`、`ring/quorum.rs`、`ring/handoff.rs`、`ring/anti_entropy.rs`，内部 `ring/scan.rs` 提供有界分页遍历；公开类型 `Ring/StagedPlan/Move/HandoffBatch/HandoffStats/PagedBatch/PageLimit/MigrateStats/Coverage/Quorum/QuorumPolicy`）与 `hints.rs`（`HINT_PREFIX/stash_hint/handback_hints/discard_hints`），底层走 `crates/furnacedb-kv/src/kvstore.rs` 的 `KvStore/scan_page`，行号漂移，以符号名为准。

## 1 生活比喻

小区信箱墙有 `partitions` 个格子（`owners[p]` 下标就是分区号），每个格子写着主人节点 id；门口另贴一张小纸条写着“谁出差了”（`down: HashSet<NodeId>`）。vnode 就是“某格子的管家身份”——格子不动，管家随成员花名册变化。查某个 key 时先用 Wyhash 算出格号 `p = wyhash(key) % partitions`，再看 `owners[p]` 找主人；要多个副本就从该格沿墙往后走，收集不同主人组成 `preflist`（严格版缺人报错，存活版跳过 down 标记的成员）。

成员变化时发布一张“搬家单”（`StagedPlan{partitions, owners, moves}`）：`stage_membership` 只算不动，先把影响面（`Vec<Move{partition, from, to}>`）给你看；`commit_plan` 才把新表换上并剪掉离场者的 down 标记。搬家包裹（`HandoffBatch`）是一组 owned `Kv` 拷贝，附一张点货单 `HandoffStats{scanned, collected, skipped_reserved}`；固定三步“拷到新家 → 逐键等值校验 → 从旧家整批删”，页面化版本用 `PagedBatch{batch, next: Option<Vec<u8>>}` 做书签续搬。若主人暂时出差，前台小本（hints）先把写按目标节点记录下来：键是 `\x00__ring__/hint/ ++ dest u64LE ++ user_key`，值是 `epoch u64LE ++ tombstone u8 ++ body`；主人回来归还时只认代际匹配的记录，旧代际留置并计数（`HandbackStats{applied, stale}`），清理必须由运维显式 `discard_hints` 签字。

## 2 为什么需要它

没有这张表，key 该找谁要么全广播（O(n) 流量），要么把映射写死在配置里（加节点全量重算）。有了 ring 控制面：查格 O(1) 下标、`preflist` 顺墙走、换成员先 preview 再 commit、搬家可分页、副本分叉可用 XOR 摘要定位。与此同时坚持三条仓库纪律：

- **成员权威归 Raft**：`Ring::build_from_voters` 直接吃 Raft 已确认的 `raft::Voter`（`Voter.id` 参与放置，地址对放置层 opaque），不引入 gossip 或后台反熵线程；
- **显式存活标记**：`down` 只由 `mark_down/mark_up` 显式维护，不做故障检测猜测；未知节点标记/清除都报 `UnknownNode`；
- **控制面零线程、纯确定性**：相同输入产生相同 owners/moves/digest，方便单测与种子复现；预留 `\x00` 首字节的控制键在任何 handoff/hint 路径都不准迁移或覆盖。

## 3 长什么样

```text
Ring { partitions: u32, owners: Vec<NodeId>(len == partitions), down: HashSet<NodeId> }
Move { partition, from, to }                    // 只列真易主，构造时保证 from != to
StagedPlan { partitions, owners, moves }        // 预览产物；commit 后消费（Rust Drop 自动释放）

分区与放置：
  build: sorted_voters -> 对每格 p: owner = sorted[ wyhash(p.to_le_bytes()) % n ]
  key 路由: partition = wyhash(key) % partitions -> owners[partition]
  preflist(key, N): 从 key 所在格向后绕环，按不同 owner 去重收集 N 个（alive 版跳过 down）

搬家：
  HandoffBatch{ keys: Vec<kv::Kv>(owned), stats: HandoffStats }
  PagedBatch{ batch: HandoffBatch, next: Option<Vec<u8>> }  // None=耗尽；Some(vec![]) 表示空 key 之后继续
  PageLimit{ max_keys: usize(>0), max_bytes: usize(0=不限) }
  MigrateStats{ pages, keys, bytes }

hinted handoff：
  hint key   = \x00__ring__/hint/ ++ dest u64LE ++ user_key
  hint value = epoch u64LE ++ tombstone u8(0/1) ++ body(仅 tombstone=0)
  归还：只应用 epoch == expected_epoch 的 hint，应用后整批删除；stale 留置并计数
```

| 符号 / 方法 | 语义 | 不变量 / 错误 |
|---|---|---|
| `Ring::build/build_from_voters` | 按排序选民与 Wyhash 建环 | 分区数 `1..=MAX_PARTITIONS(4096)`；选民非空、非 0、无重复 |
| `partition_for_key/Ring::owner/owner_for_key` | 查分区/查主人 | `owner(p)` 越界 `BadPartition`；坏环 `owner_for_key` 返回 0 |
| `Ring::stage_membership/commit_plan/sync_membership` | 稳定认领、两阶段生效 | stage 只读；commit 校验 shape/0 owner/implied moves 否则 `RingMismatch`/`BadNodeId`；`sync` = stage + commit |
| `Ring::preference_list/alive_preference_list/require_*` | 偏好列表 | 输出缓冲空 `EmptyPreference`；严格版缺人 `NotEnoughOwners/NotEnoughReplicas`/`SmallBuffer` |
| `Ring::mark_down/mark_up/is_up/partitions_owned_by` | liveness 与归属查询 | 未知 owner `UnknownNode/UnknownOwner` |
| `Coverage::new/next`、`fold_ring` | 全环恰好遍历一次 | 越界 `BadPartition`/`BadPartitionCount`；回调错误立即中止 |
| `new_quorum/acks_met/QuorumPolicy::set/for_key` | N/R/W 参数校验与最长前缀策略 | `n 1..=32`、`r,w∈1..=n`、`r+w>n` 否则 `WeakQuorum`；空前缀 `BadPrefix`；`need==0` 视为未满足 |
| `collect_handoff_keys/apply/verify/delete_handoff_keys` | 整批/前缀搬家四段 | 跳过 `is_reserved_key` 并计入 `skipped_reserved`；apply/verify/delete 拒绝含保留键的批次（`ReservedKey`）；verify 缺失 `NotReplicated`、值异 `Mismatch` |
| `collect_handoff_keys_paged/migrate_handoff_paged` | 分页收集与驱动 | `max_keys=0` 或单项超过 `max_bytes` → `BadLimit`；严格不超字节预算；游标只向前（坏后端报 `Corruption`），指上页最后拿走的 key；同 store 迁移 → `SameStore` |
| `collect_partition_keys/partition_digest/divergent_partitions/ring_fingerprint` | 反熵检测与修复收集 | 有界 `scan_page` 单遍流式摘要（每 store 一次扫描）；XOR 顺序无关；保留键不参与 digest；摘要相同只说明大概率一致 |
| `stash_hint/hint_count/handback_hints/discard_hints` | hint 暂存/归还/清理 | dest/epoch 非 0、key 非保留键、limit/max 非 0；同 `(dest,key)` 同代/更新代覆盖，旧代 `StaleEpoch`；超过容量 `HintsFull`；坏 hint `Corruption`；归还拒绝控制 user key（`ReservedKey`） |

不变量：`owners.len() == partitions`；`down` 只包含当前 owner，`commit_plan` 会剪掉离场者；`StagedPlan` 与 `Ring` shape 不一致时 commit 拒绝且不改活环；handoff 不搬首字节 0 的控制键；分页迁移每页先 copy 再 verify 最后 delete，失败时当前页源端数据保留；hint 的 `(dest,key)` 单条覆盖，归还按 `expected_epoch` 过滤且已应用项与删除在同一批。

## 4 源码实现

- **建环与查询**（`crates/furnacedb-replication/src/ring.rs:sorted_voters/hash_partition/partition_for_key/Ring::build/build_from_voters/owner/owner_for_key/contains_owner/distinct_owners/partitions_owned_by`）：`sorted_voters` 拒绝空成员（`EmptyMembership`）、包含 0（`BadNodeId`）、排序后相邻重复（`DuplicateNode`）；`hash_partition(p) = kv::wyhash(&p.to_le_bytes())`，`partition_for_key(key, partitions)` 在 `partitions==0` 时返回 0 防 panic，否则 `(wyhash(key) % partitions) as u32`。`Ring::build` 先校验 `1..=MAX_PARTITIONS`，按排序后选民逐个分区哈希取模；`build_from_voters` 把 `raft::Voter.id` 抽出并拒绝 0 后委托 `build`；`owner(p)` 先边界检查返回 `Result<NodeId>`，`owner_for_key` 用 `owners.get(p).copied().unwrap_or(0)` 容忍坏环。`Ring::build` 的初始布局是“均匀导向的哈希”，而后续 `sync_membership` 走稳定认领，两套哲学在注释中明确区分。
- **稳定认领与两阶段**（`ring.rs:Move/StagedPlan/Ring::stage_membership/commit_plan/sync_membership/claim_owners`）：`claim_owners(partitions, old_owners, members)` 先把离场 owner 标记为内部哨兵 0（NodeId 永不合法为 0），统计留存 owner 数量 `counts` 与目标 `targets`（前 `partitions % n` 个成员多一格）；孤儿分区按分区号升序分配给当前低于 target 的最闲成员（平局选最小成员 id）；再循环找 `counts > targets` 的最大超标者作 donor、`counts < targets` 的最大欠标者作 recipient，把 donor 编号最小的分区转给 recipient，直到全部平衡；每步校验 `owners.len()==partitions`，异常返回 `RingMismatch`。`stage_membership(&self,voters)` 调 `claim_owners` 生成新 owners 并对比旧表得到按分区升序的 `moves`，返回 owned `StagedPlan` 不修改 `self`；`commit_plan(&mut self, plan)` 解构 plan，校验 `partitions == self.partitions && self.owners.len() == partitions && owners.len() == partitions`（否则 `RingMismatch`），拒绝任何 0 owner（`BadNodeId`），并从当前 live 表重算 implied moves 与 `plan.moves` 完全相等（伪造/篡改/过期计划均 `RingMismatch`）；全部通过后才替换 `self.owners`，用 `BTreeSet` 收集新 owner 集合并 `self.down.retain(|id| owner_set.contains(id))` 剪掉离场标记，返回 moves；`sync_membership` 是 `stage + commit` 的一步包装。
- **偏好列表与 liveness**（`ring.rs:Ring::preference_list/alive_preference_list/fill_preference_list/require_preference_list/require_alive_targets/mark_down/mark_up/is_up`）：`fill_preference_list` 从 `partition_for_key` 得到的格子开始走 `next_partition` 环绕，跳过 `alive_only && down.contains(owner)`，用 `out[..count].contains(&owner)` 去重，最多绕一圈，返回实际填入数量；`preference_list/alive_preference_list` 拒绝空输出缓冲（`EmptyPreference`）。`require_preference_list(key,n,out)` 与 `require_alive_targets` 先拒绝 `n==0`（`BadQuorum`）、`out.len()<n`（`SmallBuffer`），请求不满足分别报 `NotEnoughOwners`/`NotEnoughReplicas`。`mark_down/mark_up` 要求 `contains_owner(id)` 否则 `UnknownNode`，只操作 `down` 集合不改 owners；`is_up(id)=contains_owner(id) && !down.contains(id)`。
- **Quorum 与策略**（`ring.rs:Quorum/new_quorum/acks_met/QuorumOverride/QuorumPolicy/new_quorum_policy`）：`new_quorum(n,r,w)` 校验 `n==0 || n>MAX_REPLICAS(32)`、`r==0||r>n||w==0||w>n` 为 `BadQuorum`，`u16(r)+u16(w) <= u16(n)` 为 `WeakQuorum`（读写集合必须相交）；`acks_met(acks,need)` 在 `need==0` 时返回 false（调用方 bug 不当成功），否则 `acks >= need`；`QuorumPolicy::new(default)` 空 overrides；`set(prefix, quorum)` 拒绝空前缀（`BadPrefix`），同前缀替换否则 push；`for_key(key)` 遍历 overrides 找最长匹配前缀，否则返回 default（空 key 也安全）。
- **全环遍历与反熵**（`ring.rs:Coverage/new_coverage/fold_ring/partition_digest/divergent_partitions/ring_fingerprint/collect_partition_keys`）：`Coverage::new(partitions,start)` 校验分区数非 0 与 `start<partitions`，`next()` 返回当前游标并前进环绕，共返回 `partitions` 次后 `None`；`fold_ring` 校验 start 后线程化累加器调用 `f(acc, partition, owner)`，回调 `Err` 立即中断并返回。`partition_digest(store, ring, partition, prefix)` 先通过 `validate_ring_shape` 校验环（之前由 `partition >= ring.partitions` 拦下越界），再用 `ring/scan.rs:for_each_scanned` 的 1024 条有界 `scan_page` 循环流式扫描，跳过 `is_reserved_key` 与非本分区 key，对 `wyhash(key) ^ wyhash(value)` 做 XOR；每页校验游标严格前进（否则 `Corruption`）；`divergent_partitions(a,b,ring,prefix)` 各对每个 store 做一次单遍扫描得 `Vec<u64>` 摘要数组（O(P)），按分区升序返回不同者；`ring_fingerprint` 同样单遍扫描后 XOR 全部摘要；`collect_partition_keys` 与 `collect_handoff_keys` 使用同样保留键过滤，但按分区收集（供反熵修复 copy+verify、不删源）。
- **handoff 三段式**（`ring.rs:HandoffStats/HandoffBatch/collect_handoff_keys/apply_handoff_keys/verify_handoff_keys/delete_handoff_keys`）：`collect_handoff_keys(source,ring,new_owner,prefix)` 先确认 `new_owner` 是当前 owner（否则 `UnknownOwner`），通过有界 `scan_page` 流式遍历 `prefix`，每检查一条 `scanned += 1`；跳过 `is_reserved_key`（`skipped_reserved += 1`）与非本 owner 的键，保留条目进 owned `HandoffBatch`。`apply_handoff_keys`/`verify_handoff_keys`/`delete_handoff_keys` 都先调用 `validate_batch_keys`，发现任意控制键立即 `ReservedKey` 且不写入/不删除/不读取目标；通过后 apply 映射成 `value: Some(..)` 一次 `dest.apply` 原子写，verify 逐键 `dest.get`（缺 `NotReplicated`、值异 `Mismatch`），delete 映射成 `value: None` 一次 `source.apply` 原子删。API 形状仍由调用方按 apply→verify→delete 组合。
- **分页收集与驱动**（`ring.rs:PageLimit/PagedBatch/MigrateStats/collect_handoff_keys_paged/migrate_handoff_paged`）：`PageLimit::validate` 拒绝 `max_keys == 0`（`BadLimit`），`max_bytes==0` 表示不限额。`collect_handoff_keys_paged(source,ring,new_owner,prefix,start_after,limit)` 复刻 owner/保留键过滤，每次 `source.scan_page(prefix, after, scan_limit)`（`scan_limit = max(max_keys,64)`）；`stats.scanned` 只累计本次实际检查的条目（达标提前 break 后不把整页算进去）。`max_bytes > 0` 时仅在 `total_bytes + key.len() + value.len() <= max_bytes` 时才收下条目；若当前页还为空且首条匹配项就超预算返回 `BadLimit`（既不超发也不死循环）；达到 `max_keys`/`max_bytes` 时停止并把 `after`（最后真正拿走的 key；若本页一条都没拿走则用页尾 key 推进）放进 `next = Some(after)`；每页比较新旧游标，非前进即 `Corruption`。`next=None` 才表示流耗尽，空 key 游标 `Some(vec![])` 与 `None` 语义不同（测试 `test_paged_handoff_empty_key_cursor_is_non_nil`）。`migrate_handoff_paged` 先拒绝 `dest` 与 `source` 是同一 store 引用（`SameStore`），再循环 `collect -> apply -> verify -> delete`，累计 `MigrateStats{pages,keys,bytes}`；`verify` 失败直接返回，当前页尚未 delete，前页是已验证副本。这个驱动是单进程循环，跨进程崩溃恢复需调用方保存 `PagedBatch.next` 再用分页 API 续搬。
- **hinted handoff**（`crates/furnacedb-replication/src/hints.rs:HINT_PREFIX/DEFAULT_MAX_HINTS_PER_DEST/stash_hint/hint_count/handback_hints/discard_hints`）：`hint_key(dest,key) = hint_dest_prefix(dest) ++ key`，前缀固定 `b"\x00__ring__/hint/" ++ dest.to_le_bytes()`；记录值由 `encode_hint(epoch, value: Option<&[u8]>)` 生成，`tombstone = value.is_none() as u8`，delete hint 体为空。`decode_hint` 拒绝长度 `<9`、epoch==0、tombstone 非 0/1、tombstone=1 却带体（均 `Corruption`）。`stash_hint(stash,key,value,dest,epoch,max_per_dest)` 校验 dest!=0（`BadNode`）、epoch!=0（`BadEpoch`）、非保留键（`ReservedKey`）、max!=0（`BadLimit`），在 `store_ops_lock` 内扫描 `hint_dest_prefix(dest)`；同 `(dest,key)` 已存在时先 `decode_hint`：损坏 `Corruption`、`epoch < existing_epoch` 返回 `StaleEpoch`，同代/更新代允许覆盖（即使满）；否则已有数量 `>= max_per_dest` 返回 `HintsFull`；单条 `store.apply` 写入。`handback_hints(dest_store,stash,dest,expected_epoch,limit)` 校验参数后扫前缀，只检查前 `min(limit, all.len())` 条（stale 也消耗 limit），**先完整解码并校验选中项**：user key 首字节 0 返回 `ReservedKey`，坏 payload `Corruption`，此前不执行任何写；`epoch != expected_epoch` 记 `stale += 1` 并留置；匹配项收集成 `kv::Write` 列表后对 `dest_store` 单批 apply（set 或 tombstone delete），成功后再把已应用 stash 键单批删除，返回 `HandbackStats{applied,stale}`。`discard_hints(stash,dest)` 在锁内扫描前缀并整批删除（空则跳过），返回丢弃数量，是显式运维出口。
- **所有权、错误与底层存储**：`Ring/StagedPlan/HandoffBatch/PagedBatch/QuorumPolicy` 全部拥有自己的 `Vec/HashSet`，Rust `Drop` 自动释放，没有手工 `deinit` 或悬垂引用；函数参数用 `&dyn kv::KvStore`，生产传 `DbStore`（真实 DB），测试传 `MemStore`，所有失败都是 `crates/furnacedb-replication/src/error.rs:Error` 的 typed 变体（`UnknownOwner/RingMismatch/BadPartition/BadLimit/NotReplicated/Mismatch/HintsFull/...`）；保留键判定 `repl_core::is_reserved_key`（首字节 0）与 `replication.md` 的保留键协议共用。Raft 成员侧当前行为（`807fb27`）：`Node::on_message` 对不在本地 voter 集的 `Campaign` 在 term 处理前忽略且投票再验候选人身份，`Ring::build_from_voters` 消费的 `Voter` 列表仍以 Raft 已确认配置为准（测试 `test_ring_build_from_voters_mirrors_raft_membership`）。

## 5 在本仓库的演进

- **原 Zig 阶段三轮**：`.commit/c6d50a5-riak-ring.md`（对应提交 `c6d50a5`，git 历史可查）落地 ring 放置、preflist、quorum 参数、Coverage、copy/verify/delete 三段式 handoff；`.commit/fb06d06-ring-round-two.md`（`fb06d06` 可查）加入稳定认领、两阶段 `stage/commit` 与分区 XOR 反熵摘要；`.commit/db978fd-ring-round-three.md`（`db978fd` 可查）加入 `scanPage` 分页收集/驱动、持久化 hint 暂存归还、按前缀 `QuorumPolicy`、覆盖折叠与全环指纹。设计始终刻意不引入 gossip/后台线程，成员与存活由 Raft 配置与显式输入提供。
- **Rust 完整移植 `fbaf754`**：重写为 `crates/furnacedb-replication/src/ring.rs`（`9a89179` 起拆为门面 + `ring/{placement,quorum,handoff,anti_entropy,scan}.rs`）与 `hints.rs`，底层 `scan_page` 通过 `crates/furnacedb-kv/src/kvstore.rs:KvStore`（`DbStore` 用 `DB::new_iter` + `seek_ge` 实现，`limit==0` 返回 `BadLimit`）；`StagedPlan`/`HandoffBatch` 用 owned 数据与 `Drop` 自动释放替代手工 deinit；错误统一为 typed `enum Error`；保留键统一用 `repl_core::is_reserved_key` 并在 write/facade/chain/PB/ring/hints 全路径拒绝（`.commit/fbaf754-rust-port.md` 验证矩阵）。Rust 测试从 Go 移植并扩充：`test_ring_rejects_hostile_shapes`、`test_placement_is_deterministic_and_preflists_walk_forward`、`test_sync_membership_is_stable_balanced_complete_and_prunes`、`test_stage_previews_without_touching_commit_adopts`、`test_paged_migration_moves_namespace_in_bounded_chunks_with_resume`、`test_paged_handoff_empty_key_cursor_is_non_nil`、`test_anti_entropy_finds_exactly_divergent_partitions_and_repairs_them`、`test_hint_stash_handback_and_stale_generations`、`test_quorum_policy_matches_longest_prefix_else_default` 等；`9a89179` 新增 `test_handoff_batch_rejects_reserved_keys_atomically`、`test_commit_plan_rejects_forged_stale_and_zero_owner_plans`、`test_migrate_handoff_rejects_same_store`、`test_paged_handoff_byte_budget_edges_and_scanned_stats`、`test_anti_entropy_is_single_pass_streaming_not_per_partition_scan`。
- **相关后续**：`dd23013`（epoch fencing）的保留键/代际语义为 hint 的 `epoch` 作用域与 handoff 跨代安全提供上下文；PR #1 Rust 补齐 `c2c5a15` 加强 `TableReader::reopen` 与懒迭代器（`DB::new_iter` 底层路径），不改变 ring 控制面算法但让分页扫描的旧快照读取更稳；`807fb27`/`6a0ad94` 的 Raft 成员安全与网络测试修复保障 `build_from_voters` 所依赖的成员权威一致（见 `.commit/807fb27-raft-removal-and-crash-wait.md`）。

## 6 动手玩

```sh
cargo test -p furnacedb-replication --lib test_placement_is_deterministic_and_preflists_walk_forward
cargo test -p furnacedb-replication --lib test_sync_membership_is_stable_balanced_complete_and_prunes
cargo test -p furnacedb-replication --lib test_stage_previews_without_touching_commit_adopts
cargo test -p furnacedb-replication --lib test_alive_preflists_skip_down_members_and_fail_loudly_when_short
cargo test -p furnacedb-replication --lib test_ownership_handoff_copies_verifies_then_deletes_one_namespace
cargo test -p furnacedb-replication --lib test_handoff_verify_and_reserved_counting
cargo test -p furnacedb-replication --lib test_paged_migration_moves_namespace_in_bounded_chunks_with_resume
cargo test -p furnacedb-replication --lib test_paged_migration_byte_budget_and_resume_cursors
cargo test -p furnacedb-replication --lib test_paged_handoff_empty_key_cursor_is_non_nil
cargo test -p furnacedb-replication --lib test_hint_stash_handback_and_stale_generations
cargo test -p furnacedb-replication --lib test_hint_handback_stale_consumes_limit
cargo test -p furnacedb-replication --lib test_quorum_parameters_reject_weak_and_malformed_settings
cargo test -p furnacedb-replication --lib test_quorum_policy_matches_longest_prefix_else_default
cargo test -p furnacedb-replication --lib test_anti_entropy_finds_exactly_divergent_partitions_and_repairs_them
```

小实验：预览成员变更、提交计划、用 `MemStore` 分页搬家并验证 hint 代际留置：

```rust
use furnacedb_kv::{KvStore, MemStore};
use furnacedb_replication::{
    handback_hints, migrate_handoff_paged, stash_hint, PageLimit, Ring,
};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut ring = Ring::build(16, &[1, 2, 3])?;
    let plan = ring.stage_membership(&[1, 2, 3, 4])?; // 预览：不碰活环
    assert_eq!(plan.owners.len(), 16);
    let moves = ring.commit_plan(plan)?;              // 生效并返回搬家单
    println!("moves to handoff: {}", moves.len());

    let src = MemStore::new();
    let dst = MemStore::new();
    let s: &dyn KvStore = &src;
    let d: &dyn KvStore = &dst;
    s.apply(&[furnacedb_kv::Write::set(b"u/k1", b"v1")])?;
    let owner = ring.owner_for_key(b"u/k1");
    let stats = migrate_handoff_paged(d, s, &ring, owner, b"u/", PageLimit { max_keys: 1, max_bytes: 0 })?;
    println!("pages={} keys={} bytes={}", stats.pages, stats.keys, stats.bytes);
    assert_eq!(stats.keys, 1);
    assert_eq!(s.get(b"u/k1")?, None); // 已迁走并校验后从源端删除

    let stash = MemStore::new();
    let target = MemStore::new();
    let ss: &dyn KvStore = &stash;
    let ts: &dyn KvStore = &target;
    stash_hint(ss, b"u/k", Some(b"old".as_slice()), 1, 7, 16)?;
    let hb = handback_hints(ts, ss, 1, 8, 16)?; // epoch 不匹配：留置
    assert_eq!((hb.applied, hb.stale), (0, 1));
    let ok = handback_hints(ts, ss, 1, 7, 16)?; // 匹配：应用并删除
    assert_eq!(ok.applied, 1);
    assert_eq!(ts.get(b"u/k")?, Some(b"old".to_vec()));
    Ok(())
}
```

把 `s` 换成真实 DB 包的 `DbStore` 即可在磁盘副本间执行同一搬家流程；`HandoffStats` 的 `scanned/collected/skipped_reserved` 可用来核对保留键与非本 owner 键的过滤数量。

## 7 自测 3 问

1. `owners` 和 `down` 为什么要分开存？`commit_plan` 对 `down` 做了什么？
   <details><summary>答案</summary>`owners` 是放置真相（每个分区归谁），只在建环或成员变更时更换；`down` 是临时运维标记（谁暂时不可用），`mark_down/mark_up` 只改它、不改归属。两者分开是因为变化节奏不同：换成员重建 owners 需要 handoff，故障标记只影响 `alive_preference_list` 与 fallback。`commit_plan` 采用新 owners 后会把 `down` 中不再是当前 owner 的离场节点剪掉（`self.down.retain(|id| owner_set.contains(id))`），避免幽灵 down 标记污染存活 preflist。</details>

2. `stage_membership` 与 `sync_membership` 是什么关系？`StagedPlan` 能否被并发环境里长期搁置后提交？
   <details><summary>答案</summary>`sync_membership` 就是 `stage_membership` 后立即 `commit_plan`；需要人工先看影响面时先 stage（只读 `&self`，返回 owned 新 owners 与 `Vec<Move>`），确认后再 commit。`commit_plan` 只校验 `partitions` 与 `owners.len()` 是否匹配当前环，不检查环期间是否被别的操作改过（无版本号/并发保护）：如果 stage 后成员又变了，直接 commit 仍会用旧计划覆盖式采用。当前假设调用方是单线程 harness 或运维串行操作；并发 plan 需要代际号或重算校验，这属于明确未实现边界。</details>

3. 分页搬家的游标为什么指“最后拿走的 key”，而不是“看过的最后一个 key”？hint 代际不匹配时为什么留置并计数，而不是应用或丢弃？
   <details><summary>答案</summary>分页有 `max_keys/max_bytes` 预算，扫描的一页里可能包含非目标 owner 或保留键而被过滤；如果游标指向“看过的最后一个 key”，本页因预算截断而没拿走的后续匹配 key 会被永久跳过（静默漏迁）。实现改成记录 `last_taken`（本页最后真正收集的 key），只有本页一个都没拿走时才用页尾 key 推进，保证指针单调向前、不重不漏；`Some(vec![])` 与 `None` 分别表示空 key 之后继续和流耗尽。hint 的 `epoch != expected_epoch` 若应用会复活旧代写入，若丢弃是静默丢数据；所以 `handback_hints` 只应用匹配代际的记录、把 stale 留在 stash 并计入 `HandbackStats.stale`，由运维审计后显式 `discard_hints` 签字清理。</details>

## 8 误区与扩展

- **误区 1：“哈希取模就是一致性哈希，加节点全部重算也无所谓”** → 纠正：`partition_for_key` 只是 key→格；完整控制面还包括格→owner、preflist、quorum、稳定认领与 handoff。`Ring::build` 的初始哈希映射确实不保证最小搬迁，但 `sync_membership`/`stage_membership` 用 `claim_owners` 保留存活 owner、优先只迁孤儿分区，再均衡到规范分布（前 `P%n` 个成员多一格），稳定认领的搬迁量远小于全量重算。
- **误区 2：“down 标记可以靠超时/连接失败自动猜，或者用 gossip 同步成员”** → 纠正：本模块故意不做故障检测与 gossip，`down` 只由显式 `mark_down/mark_up` 维护，标记未知节点会 `UnknownNode`；成员权威来自 Raft 已确认选民（`build_from_voters(&[raft::Voter])`，测试 `test_ring_build_from_voters_mirrors_raft_membership`），ring 不另起一套成员表，也没有后台反熵线程——`divergent_partitions`/`migrate_handoff_paged` 是调用方驱动的纯工具。
- **误区 3：“handoff 把控制键也一起搬走更彻底，hint 坏了直接删更省事”** → 纠正：任何首字节为 0 的保留键（`\x00__repl__/`、`\x00__ring__/hint/`、`\x00__vec__/`、`\x00__sql__/` 等控制面）都不属于用户数据，`collect_handoff_keys`/`collect_handoff_keys_paged`/`collect_partition_keys` 会跳过并记入 `skipped_reserved`；控制状态跟着自己的协议/代际走。损坏 hint 载荷 `decode_hint` 返回 `Corruption`（fail closed），stale hint 留置计数，`discard_hints` 是唯一显式丢弃出口，绝不会静默覆盖新值或悄悄丢数据；归还时旧代/损坏批次也不会先写一半目标。
- **误区 4：“反熵 XOR 摘要相同就等于两边完全一致；分页迁移崩溃会自动从断点续跑”** → 纠正：`partition_digest` 用 `wyhash(key)^wyhash(value)` 的 XOR 折叠，重合/碰撞或两个不同集合异或相同理论上可能，它只是高概率分歧检测器，发现分歧后仍用 `collect_partition_keys` 拷贝+校验修复（不删源）；要全环预检用 `ring_fingerprint`，细查仍按 `divergent_partitions`。`migrate_handoff_paged` 是单进程页循环，每页 copy→verify→delete，崩溃时已完成页是已验证副本、当前页源端未删；跨进程续跑需要调用方保存 `PagedBatch.next` 再以 `collect_handoff_keys_paged` 的 `start_after` 恢复，函数自身不持久化游标。
- **下一步读**：[replication.md](./replication.md)（epoch 围栏、链式/主备协议与保留键）→ [storage-seam.md](./storage-seam.md)（`KvStore::scan_page` 分页缝）→ [.algorithms/ring-vnode.md](../.algorithms/ring-vnode.md)（放置/认领/反熵流程图与取舍）→ [.algorithms/replication-protocols.md](../.algorithms/replication-protocols.md) → [docs/18-主从复制-一主多从.md](../docs/18-主从复制-一主多从.md) → [docs/19-多种复制算法-怎么选.md](../docs/19-多种复制算法-怎么选.md) → [.commit/c6d50a5-riak-ring.md](../.commit/c6d50a5-riak-ring.md) → [.commit/fb06d06-ring-round-two.md](../.commit/fb06d06-ring-round-two.md) → [.commit/db978fd-ring-round-three.md](../.commit/db978fd-ring-round-three.md) → [.commit/fbaf754-rust-port.md](../.commit/fbaf754-rust-port.md)。
