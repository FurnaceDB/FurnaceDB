# 进门拍照：快照隔离事务的第一块基石

> 提交：`ab7f6f0` —— `src/txn.zig` 新增（438 行），`src/sql_exec.zig` 接入 `BEGIN/COMMIT/ROLLBACK`，`src/db.zig` 仅增只读 `merger()` 访问器。
> 对应需求：SQL 层从 autocommit 走向事务（docs/22 新建，不做则长事务、可重复读、后继冲突检测全无挂载点）。

## 为什么做

SQL 层在 `496680d` 落地时只有 autocommit：每条 `INSERT/UPDATE/DELETE` 自建 `Batch` 直接 `apply`，读永远看最新已提交态。这带来三个硬伤：第一，应用拼不出“多语句要么全有要么全无”（转账、建表+灌数）；第二，读没有可重复性，长查询中途就被并发写撕裂；第三，`sql_catalog` 和行数据分两次写，中间态对外可见。不做事务，后面所有隔离、冲突、锁都无从谈起。本提交只做最小闭环：快照隔离的读+缓冲写+原子提交，冲突检测故意留给下一篇，把“先能用”与“再严格”解耦。

## 方案是怎么选出来的

摆在桌上有四条路，毙了三条：

1. **DB 内建事务（把锁/版本塞进 `db.zig`，毙）**——`db.zig` 已是版本链、compaction、WAL 的大杂烩，再塞事务状态机，review 半径爆炸。本轮 DB 侧只加一个只读 `merger()` 访问器（`src/db.zig:1241`），事务全活在新文件，可删可审。
2. **写直达+undo 日志回滚（毙）**——写直接进 memtable，ROLLBACK 靠 undo 逐条抹。回滚要处理 merge 折叠、墓碑遮蔽、WAL 截断三件套，任一漏网即脏数据。缓冲写（Batch+镜像）把回滚变成“扔掉篮子”，复杂度差一档。
3. **可串行化/2PL 一步到位（毙）**——谓词锁、死锁检测、SSI 异常表全上，首版必然延期。先做快照隔离+文档写死 `last-writer-wins`，让上层先跑起来，冲突检测单独立项（即 `a355461`）。
4. **Txn 覆盖公开 API + SQL Sink 分流（采用）**——`Txn` 只调 `getAt/newIter/apply` 等公开接口；SQL 侧 `Sink` 在事务内走 `t.set/delete`、事务外走本地 `Batch` 立刻 `apply`，全部 DML 共用一条流。

## 关键机制

- **比喻**：办张借书卡进图书馆。进门先拍全馆目录（BEGIN pin 快照），挑书只放暂存篮（Batch+镜像索引），馆内新书与你无关（可重复读），结账整篮一次性上架（COMMIT 原子 apply），离店不结篮子倒掉（deinit 自动 ROLLBACK）。
- **进门拍照**：`src/txn.zig:143` 的 `Txn.begin` 调 `db.newSnapshot()` 固定 `snap.seq`；`deinit` 若仍 `active` 则归还快照，忘调 `rollback` 也不泄漏 pin。
- **篮子两份账**：`Batch` 管提交时的原子持久化，`mirror: StringHashMap(MirrorOp)` 管事务内立即可见（`src/txn.zig:220` 的 `set/delete/merge` 双写）。点查先看篮子（`src/txn.zig:280` 的 `get`），merge-only 条目回查快照基再经 DB 自己的 `merger().assemble` 折叠（`src/txn.zig:259` 的 `materialize`，注意 newest-first 反转）。
- **扫描叠层**：`src/txn.zig:297` 的 `scanPrefix` 先装快照行、再叠镜像（set 替换、tombstone 换位删除并回指尾部索引、新键有序追加），catalog 与行数据同走此路，故事务内建表立即可见。
- **SQL 分流**：`src/sql_exec.zig:678` 的 `Sink`（事务内 `apply` 是空操作，COMMIT 才持久化），`src/sql_exec.zig:786` 的 `sGet` 与 `:793` 的 `sScan` 是全部读路径的快照感知总入口；词法/语法只加 `BEGIN/COMMIT/ROLLBACK` 三关键字（`src/sql_lex.zig:56`，`src/sql_parse.zig:230`）。

## 过程中抓到的 bug

1. **扫描删行索引悬空**：`scanPrefix` 用 `swapRemove` 隐藏快照行时，被搬到空位的尾行在 `index` 表里仍指旧下标，后续镜像叠加会写错槽。修法：删后若尾部前移，立即 `getOrPut` 把移动行的索引回指新位置（今日 `src/txn.zig:297` 附近仍可见该回指逻辑）。
2. **merge 折叠顺序反了结果错**：`merger.assemble` 要 newest-first，镜像存的是 call-order（oldest-first），直传会把 `base,m1,m2` 折成错序。修法：`materialize` 内建临时 `rev` 反转后再调（`src/txn.zig:273`）。
3. **唯一性检查绕过篮子**：`execInsert` 若直查 `db.get`，事务内重复 PK 查不见自己刚插的行，并发自冲突漏网。修法：判重、DDL、DROP 全改走 `sGet/sScan`（`src/sql_exec.zig:1373`、`src/sql_exec.zig:1281`），复现：BEGIN 后插同 PK 两次，第二句必须 `DuplicateKey`。

## 验证矩阵

- 新增 `txn.zig` 内单测：read-your-writes 与提交前对外不可见、ROLLBACK 丢弃、merge 折叠快照基、LWW 语义锁定（后被 `a355461` 改写为 FCW，见下篇）。
- 新增 `sql_test.zig` 三件套：commit/rollback 可见性、`AlreadyInTransaction/NoTransaction` 误用、双句柄隔离（s2 看不见 s1 未提交）与可重复读、`execScript` 整串事务。
- 全量：`zig build test` 双工具链（0.16/0.17-dev）绿，`fmt --check` 绿；docs/22 口诀四问可逐条当验收用例手跑。

## 诚实声明

- 冲突检测无：并发写同键是 last-writer-wins，不是串行化，写偏序类异常全可能，文档写死不藏（P0 由 `a355461` 补上 first-committer-wins）。
- 区间删除/merge-range 进事务无：类型上根本传不进去，比运行时报错更彻底；嵌套事务、保存点无；只读库上 BEGIN 可读、COMMIT 报库自己的 `ReadOnly`。
- 长事务 pin 快照会挡 compaction 回收，本版无 `pinned_snapshots` 暴露与 oldest-snapshot GC，事务过夜等于空间泄漏，见下篇补完。
