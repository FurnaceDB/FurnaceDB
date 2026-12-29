# Ring 拆成四个房间，并补上搬家与反熵的安全边界

> 提交：`9a89179` —— 将 `furnacedb-replication/src/ring.rs`（994 行）拆为公开门面 + `ring/{placement,quorum,handoff,anti_entropy,scan}.rs`，原 `ring::*` / crate 根重导出路径不变。同时修复全量审计确认的 ring/handoff/anti-entropy 问题：`commit_plan` 信任伪造/过期 moves 与 0 owner；`apply/verify/delete_handoff_keys` 接受含控制键的自造批次；分页 handoff 字节预算可超发、`scanned` 把未检查尾巴算进去；`migrate_handoff_paged` 同库迁移会先写后删丢数据；反熵按分区全量扫描（O(P×keys) 且每次 `scan` 物化全库）。新增 5 个回归测试（replication 69 → 74；工作区基线 486 → 491）。

## 为什么做

`ring.rs` 一个文件同时承担四种变化原因，审计时还发现了多处“正常路径通过、恶意/边界输入出错”的问题：

1. **职责混装**：放置/成员变更、quorum 策略、存储搬家、反熵摘要全部堆在 994 行里；`handoff` 直接读 `&dyn KvStore` 并做多轮扫描，和控制面算法没有清晰边界。
2. **`commit_plan` 信任调用方**：只校验 `partitions` 和 `owners.len()`，不检查 `moves` 是否真的对应 `owners`，也不拒绝 `owner == 0`。手工构造/过期的 `StagedPlan` 可以跳过搬家单直接替换活环，或把失效 owner 写进环。
3. **迁移批次可携带控制键**：`collect_*` 会过滤首字节 0 的控制键，但公开的 `apply_handoff_keys`/`delete_handoff_keys` 接受任意 `HandoffBatch`。调用方自造 batch 就能把 Raft/repl/hints 控制键写到目标或从源删除；`verify_handoff_keys` 也会读取控制键形成 oracle。
4. **分页字节预算不严格**：旧实现只判断“加入前累计是否已经达到 `max_bytes`”，然后无条件加入当前条目；7 字节 key + 6 字节 value、`max_bytes=20` 时会收下两条共 26 字节。现有测试甚至断言了这种超发行为。同时 `stats.scanned = all.len()` 把提前 break 后没检查的整页条目都算进去。
5. **同库迁移数据丢失**：`migrate_handoff_paged(&store, &store, ...)` 每页先 `apply`（同值写回）→ `verify` 通过 → `delete`，直接把源数据删掉。
6. **反熵扫描放大**：`partition_digest` 每次 `store.scan(prefix)` 物化全部键；`ring_fingerprint` 对 P 个分区调用 P 次，`divergent_partitions` 对两个 store 共 2P 次。4096 分区配大前缀是明显 CPU/内存放大点。
7. **坏后端可无限循环**：分页收集与全量扫描若遇到不遵守 `start_after` 的后端，旧循环没有前进性校验，可能反复拿同一页。

## 方案是怎么选出来的

- **采用：按稳定边界拆文件，保留 `ring.rs` 门面**
  - `ring/placement.rs`：`Partition`/常量、`sorted_voters`、建环、`Ring` 全方法、`Coverage`/`new_coverage`/`fold_ring`、`plan_handoff`、`claim_owners`、`validate_ring_shape`；所有 placement 类型/函数从此导出。
  - `ring/quorum.rs`：`MAX_REPLICAS`、`Quorum`、`new_quorum`、`acks_met`、`QuorumOverride`、`QuorumPolicy`、`new_quorum_policy`。
  - `ring/handoff.rs`：`HandoffStats/Batch`、`collect_*`、`apply/verify/delete`、`PageLimit/PagedBatch/MigrateStats`、`collect_handoff_keys_paged`、`migrate_handoff_paged`。
  - `ring/anti_entropy.rs`：`partition_digest`、`divergent_partitions`、`ring_fingerprint` 与单遍摘要。
  - `ring/scan.rs`（内部）：`for_each_scanned` 固定 1024 条 `scan_page` 分页遍历，校验游标严格前进，坏后端报 `Corruption`。
  - `ring.rs` 只留文档、模块声明与 `pub use`，原 `furnacedb_replication::ring::*` 和 crate 根重导出完全不变；`hash_partition` 仅测试通过 `crate::ring` 导入，用 `#[cfg(test)] pub(crate) use` 保留。
- **`commit_plan` 防伪**：先校验 `self.owners.len() == partitions`、`owners.len() == partitions`，拒绝 `owners.contains(&0)`（`BadNodeId`）；再基于当前 `self.owners` 与计划 `owners` 重算按分区升序的 implied `Vec<Move>`，要求与传入 `moves` 完全相等（`RingMismatch`）。所有校验在替换 `self.owners`/剪 `down` 之前完成，失败时活环完全不动。这样伪造空 moves、篡改 from/to、以及先 stage 后环被其他成员变更推进的过期计划都会被拒绝。
- **handoff 批次与同库保护**：`validate_batch_keys` 在 `apply/verify/delete` 入口检查全部 key 的 `is_reserved_key`，任一命中立即 `Error::ReservedKey`，在任何 `KvStore` 调用之前返回，保证批次原子性（不会部分写/删）；新增 `Error::SameStore`，`migrate_handoff_paged` 用 `std::ptr::addr_eq(dest, source)` 拒绝同一 trait object 引用。
- **严格字节预算**：`collect_handoff_keys_paged` 在收下每条前计算 `entry_bytes = key.len()+value.len()`，仅当 `max_bytes==0 || total_bytes + entry_bytes <= max_bytes` 才收；若当前页 `out` 为空且首条匹配项就放不下，返回 `Error::BadLimit`（而不是超发、静默跳过或死循环）。达到 `max_keys` / 恰好 `max_bytes` 或下一条放不下时停止并返回 `next = last_taken`；每页 `stats.scanned` 只在循环真正迭代条目时 `+= 1`，提前 break 后不再把整页算满。游标更新后检查严格大于旧 `after`，否则 `Corruption`。
- **反熵单遍流式**：新增 `for_each_scanned` 以 1024 条为页调用 `scan_page`（不调用会物化全库的 `scan`），`partition_digests` 在一次遍历里按 `partition_for_key` 把 `wyhash(key)^wyhash(value)` XOR 到 `Vec<u64>` 对应槽；`ring_fingerprint` 对数组求 XOR；`divergent_partitions` 每个 store 只做一遍。`partition_digest` 也改成流式单分区累计。所有入口先 `validate_ring_shape`，拒绝 0/超限 partitions 或 owners 长度不符，避免 `Vec` 按恶意分区数分配。
- **审计中的模块划分建议 vs 实际**：建议把 `coverage/fold` 放 placement，本实现照此执行；另外新增很小的 `scan.rs` 给 handoff 与 anti_entropy 共用前进性校验，避免两处重复实现分页循环。没有引入后台 AAE/gossip 或异步任务。

## 关键机制与改动点

- 新文件：`ring/{placement,quorum,handoff,anti_entropy,scan}.rs`；`ring.rs` 994 → 约 48 行门面。
- `error.rs`：新增 `Error::SameStore`（Display: “source and destination are the same store”）。
- `ring/placement.rs:commit_plan`：shape/0-owner/implied-moves 校验后再替换状态。
- `ring/handoff.rs`：
  - `validate_batch_keys` 供 `apply/verify/delete` 共用；
  - `collect_handoff_keys` / `collect_partition_keys` 改用 `for_each_scanned` 流式扫描；
  - `collect_handoff_keys_paged` 严格 `max_bytes` + 提前停止的 `scanned` + 游标前进校验；
  - `migrate_handoff_paged` 拒绝 `addr_eq(dest, source)`。
- `ring/anti_entropy.rs`：单遍 `partition_digests` 替换逐分区 `store.scan`；`partition_digest`/`divergent_partitions`/`ring_fingerprint` 全部流式。
- 测试更新/新增（`tests/ring_tests.rs`）：
  - 更新 `test_paged_migration_byte_budget_and_resume_cursors`：13 字节条目在 20 字节预算下每页只收 1 条，迁移 12 条 = 12 页、总 156 字节；
  - `test_paged_handoff_byte_budget_edges_and_scanned_stats`：单项超预算返回 `BadLimit`；`max_keys=1` 时 `scanned==1` 而非整页；
  - `test_handoff_batch_rejects_reserved_keys_atomically`：混合批次的 apply/verify/delete 全部拒绝且无部分写入/删除；
  - `test_commit_plan_rejects_forged_stale_and_zero_owner_plans`：空 moves、0 owner、篡改 move、过期计划均拒绝且环不变；
  - `test_migrate_handoff_rejects_same_store`；
  - `test_anti_entropy_is_single_pass_streaming_not_per_partition_scan`：自定义 `PagedOnlyStore` 禁止 `scan`、限制页大小并计数 `scan_page`，验证 8 分区 5 条数据的 fingerprint 只用 2 次分页调用（一页数据 + 一页终止），`divergent_partitions` 每 store 再各 2 次。

## 过程中抓到的 bug / 取舍

1. **现有测试固化了超预算行为**：`test_paged_migration_byte_budget_and_resume_cursors` 原来断言 `max_bytes=20` 收 2 条 13 字节条目；与文档“at most max_bytes”矛盾。按严格语义改为 1 条并断言 12 页。
2. **单条超大项的语义选择**：严格预算下无法收下任何条目。选 `BadLimit` 而不是“至少放一条超限”或跳过（跳过会丢数据）；失败时本页源/目标都未动，调用方可调大预算重试。
3. **`hash_partition` 的可见性**：`ring.rs` 门面若无条件 `pub(crate) use` 会在非 test 构建触发 unused import；用 `#[cfg(test)]` 只在测试编译导出，原测试 `use crate::ring::hash_partition` 不受影响，placement 内部仍直接调用该函数。
4. **同库检测的边界**：`std::ptr::addr_eq` 能拒绝典型的 `migrate(&store, &store)`，但若调用方把同一个底层共享存储包成两个不同地址的 `&dyn KvStore` 适配器，trait 本身没有身份接口可识别；已在诚实声明记录，后续若 `KvStore` 增加稳定 `store_id()` 可彻底收口。

## 验证矩阵

- `cargo fmt --all -- --check`
- `cargo clippy -p furnacedb-replication --all-targets -- -D warnings`
- `cargo test -p furnacedb-replication --lib --quiet`：**74 passed / 0 failed**（原 69 + 5 新增）。
- 工作区测试基线：486 → **491**（仅本 PR 新增 5 个 ring 回归；其他 crate 未改行为）。
- 文档同步：`docs/26-架构分层与职责边界.md` replication 模块表与安全不变量、`.algorithms/ring-vnode.md`、`.data-structures/ring.md`、`.data-structures/storage-seam.md`、`docs/25` 路径、各 README/地图计数。

## 诚实声明

- `ring` 的公开 API 签名与原 `ring::*` / crate 根重导出保持兼容；新增 `Error::SameStore` 变体（匹配 `Error` 的下游若穷举需要补分支）。
- 字节预算按单个条目的 `key.len() + value.len()` 计算，不包含 `KvWrite`/批处理框架开销；单项超限直接 `BadLimit` 是本 PR 明确的新语义。
- 反熵摘要只降低扫描次数与峰值内存（分页），但 `Vec<u64>` 仍 O(partitions)，`partition_digest` 单分区仍只做一遍流式扫描；没有引入并行或增量摘要缓存。
- 同库检测仅覆盖同一 trait object 引用，无法识别不同地址但共享底层存储的适配器包装；调用方仍应保证源/目标不同。
- 本 PR 只处理 ring/handoff/anti-entropy 与分层；`chain`/`primary_backup`/`replication`/`hints` 的审计问题（journal 先记后应用、failover 重放、reconfigure 部分生效、hints 并发/代际/归还原子性、restart 恢复等）留待独立的复制协议安全 PR。
