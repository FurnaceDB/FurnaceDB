# 先结先胜：冲突检测与版本回收补上

> 提交：`a355461` —— `src/db.zig` 增冲突索引+快照感知 GC（265 行），`src/txn.zig` 改 LWW 为 FCW（129 行），`src/options.zig` 增两 metrics。
> 对应需求：docs/22 的 P0 缺口——此前“后结覆盖先结”，并发写丢更新静默发生。

## 为什么做

`ab7f6f0` 把隔离语义诚实写成 last-writer-wins：两事务同改一键都成功，后提交静默覆盖。这在计数器、余额、编排状态机上是丢更新事故。同时 compaction 的版本折叠完全不看快照：`has_snaps` 分支是“一刀切全留”，长事务的读可能被回收撕裂，短事务又长期付全量保留的空间税。不做这轮，事务只是“好用的草稿”，不敢承接任何并发写。

## 方案是怎么选出来的

冲突检测三选一，毙二留一：

1. **提交时全表扫版本链比对（毙）**——对写集每个键重放版本链找 `seq > begin`，正确但每次提交都翻 SST，点查的账刚在 `c64527f` 算清，不能再倒回去。
2. **逐 key 加写锁阻塞（毙，本轮不做）**——2PL 能防冲突但引入等待与死锁，首版要的是 fail-fast 而非阻塞。锁留给 `8b69c1e` 的 `SELECT FOR UPDATE` 按需显式拿，本轮提交只做乐观校验。
3. **内存冲突索引+提交点校验（采用）**——`recent_writes: key→last-commit-seq` 只记有活跃事务期间的提交，`hasConflict` 一次哈希即判；区间写另立保守 fence（`last_range_seq`），不做区间索引。

版本 GC 二选一：**继续全留（毙，空间税）** vs **按最老快照精确 GC（采用）**——快照线以上全留、快照处可见链全留、其下被遮蔽历史才收，`oldestSnapshot()` 终于有了第一个调用方。

## 关键机制

- **比喻**：结账先对小票。收银员（commit）翻你的篮子（写集），逐件问“有人在你进门后动过这件货吗”（`hasConflict(begin,key)`）；区间大甩卖广播过一次（`rangeConflicted`）则整单作废。只买空气（只读事务）免检直行。
- **索引记账**：`src/db.zig:1456` 的 `recordCommit` 在 `apply` 持久化后记点操作精确 seq、区间操作抬 fence；无活跃事务时直接返回，autocommit 快路径零开销。`src/db.zig:1430` 的 `pruneRecentWrites` 按最老 begin 清过期条目，索引大小只与并发写量相关。
- **提交校验**：`src/txn.zig:405` 的 `commit` 先逐键 `hasConflict`、再 `rangeConflicted`（空写集跳过），冲突即 `noteWriteConflict` 计数并经 `errdefer abortActive` 自动回滚（`src/txn.zig:366` 把 unregister+归还快照+置状态三步收拢，rollback/deinit/失败提交同 funnel）。
- **版本回收**：`src/db.zig:1701` 的 `gcGroupWithSnap` 对 newest-first 链“线以上全留+可见链全留（含 merge 链不断、tombstone 语义与无快照路一致）+其下丢弃”，纯函数核 `src/db.zig:2622` 可单测不建库。
- **可观测**：`Metrics.write_conflicts/pinned_snapshots`（`src/options.zig`），后者复用快照表长度，读者与事务共用一套 pin 视图。

## 过程中抓到的 bug

1. **三条回滚路各清各的**：早期 `commit` 成功路调 `unregister+release`，`rollback` 只 `release` 不 `unregister`，失败提交直接返回——`active_txn_begins` 越积越多，`prune` 地板被拉住，索引只增不减。修法：`abortActive` 统一三步，所有退出 funnel 化；复现：连开连关只读事务若干，`pinned/active` 应归零、`recent_writes` 应被清空。
2. **merge 链被 GC 拦腰截断**：初版“只留快照处终结符”把终结符之上的 merge 操作数当遮蔽历史丢掉，快照读 `base,m1` 变 `base`。修法：可见链整体保留（merge 全程 `continue` 到终结符 inclusive），单测 `MERGE@12,MERGE@8,SET@5` 全留锁死。
3. **tombstone 下历史误留/误删**：`DEL@9` 下的 `SET@5` 去留取决于新读是否仍需它遮蔽低层。修法：tombstone 终结即只留 tombstone 本身（与 `gcGroupNoSnaps` 的遮蔽语义对齐），由 `db snapshot reads survive compaction gc` 端到端覆盖。

## 验证矩阵

- `txn` 三新测：写写冲突败者 `WriteConflict`+自动关闭（再写报 `TxnClosed`）、不交键双提交+只读永不冲突零计数、区间写对不交点事务仍保守冲突（fence 生效、基值存活）。
- `db` 端到端：`snapshot reads survive compaction gc`（history→pin→overwrite+tombstone→flush+compact→快照读旧世界+最新读新世界+`pinned_snapshots==1`）；`gcGroupWithSnapFree` 八格纯单测（丢弃/全留/边界 `seq==oldest` 可见/merge-only 全留）。
- `sql` 层：双句柄同行 UPDATE，先 COMMIT 胜、后者 `COMMIT` 报 `WriteConflict` 且 `write_conflicts==1`，胜者值 `11` 可见。

## 诚实声明

- 仍是快照隔离非串行化：有 FCW 但无 SSI/2PL，写偏序仍可能；区间 fence 是保守误杀（不交区间也冲突），区间索引以后再说。
- `active_txn_begins` 是 seq 多重集：同 seq 起双事务时 `unregister(seq)` 按值删可能错删实例归属（结构问题留给 `8b69c1e` 的 `ActiveTxn{id,begin}` 重构）。
- 长事务仍放大空间：GC 下限被最老快照钉住，`pinned_snapshots` 只暴露数量不暴露持有者，查“谁过夜”还得加日志。
