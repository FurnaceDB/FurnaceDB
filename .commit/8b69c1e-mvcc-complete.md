# MVCC 收官：锁、schema、保存点三件补齐

> 提交：`8b69c1e` —— `src/txn.zig` 增 savepoint/行锁/schema 校验（399 行），`src/db.zig` 增 `ActiveTxn`+锁表+blob GC fail-closed（110 行），SQL 接 `SELECT FOR UPDATE`/savepoint 语法。
> 对应需求：docs/22 的收官——并发 DDL 静默投毒、读写等到提交才吵架、语句失败拖全事务陪葬、blob GC 误伤活文件。

## 为什么做

P0 之后还剩四个洞：第一，某事务按 v1 建表写行，并发 DDL 把列改了，提交时 key 级 FCW 恰好不撞（catalog 键与行键本就不同），毒行悄悄落地；第二，读写冲突全延到 commit，`SELECT` 到 `UPDATE` 之间被改只能事后 `WriteConflict`，高争用下重试风暴；第三，事务内一句写错，按 Postgres 语义该只毒化本语句、可 `ROLLBACK TO` 自救，本仓此前无 poison、无 savepoint，一错全盘重来；第四，blob GC 的 mark 扫表遇坏表 `catch continue` 跳过，mark 不全还照删，瞬时 IO 抖动即永久丢活文件。不收这四口，MVCC 不敢叫 complete。

## 方案是怎么选出来的

- **schema 冲突：提交重放 DDL 日志（毙）** vs **首次所见 committed 字节快照对比（采用）**——前者要记完整 DDL 序列并处理删后重建同名，状态量大；后者 `noteSchema` 只记首见 committed 值，提交比一次字节相等，删、改、重建同名全归约为“不等即冲突”，自家 DDL 因读己所写天然不自杀。
- **行锁：阻塞等待+死锁检测（毙）** vs **NOWAIT 快败（采用）**——等待要计时器、等待图、超时语义三件套；快败把 `SELECT FOR UPDATE/lock` 做成“占位声明”，撞锁立刻 `LockConflict`，重试策略交还应用层，与 FCW 的乐观底色一致。
- **保存点：Postgres 同名 shadowing（毙）** vs **重名即错+深拷贝镜像（采用）**——shadowing 的“回滚到旧同名点销毁新点”语义烧脑且易错；重名报错、batch 长度+mirror 深拷贝，回滚即截断 batch 尾+换回克隆，锁与 schema 笔记故意保留（超集 fail-safe：多锁大声吵，少锁静默错）。
- **blob GC：坏表跳过继续扫（毙）** vs **fail-closed 直接抛错（采用）**——跳过等于“用不全的 mark 删文件”，活文件进删集；抛错等于“扫不全就不删”，最坏只是垃圾晚走，與 `catch continue` 一字之差，生死之别。

## 关键机制

- **比喻**：开庭三件套——开庭先拍照存档（`noteSchema` 记首见），休庭 anyone 动卷宗即休庭无效（提交比对）；想独占证人先举牌（`lock`），有人举过你就别等直接退庭（NOWAIT）；庭上说错话可撤回一段（savepoint），但举过的牌不收回（锁保留）；证物销毁前名单有一页看不清就全案暂缓（fail-closed）。
- **schema 校验**：`src/txn.zig:377` 的 `noteSchema`（首见 wins）+ `noteRowWrite` 记写过哪些表，`src/txn.zig:405` 的 `commit` 对每张行写表重读 catalog 比字节；SQL 侧 `src/sql_exec.zig:1180` 的 `loadSchema` 每次读 committed 一份存档（读己所写走 `sGet`，存档走 `db.get`，两条路别混）。
- **行锁**：`src/db.zig:1329` 的 `tryLock`（他人活锁即 `LockConflict`，自锁重入，stale 视为 free 但按构造不可能出现）+ `src/txn.zig:208` 的 `lock` 与写前 `checkWriteLock`；锁随 `unregisterTxn` 全放（`src/db.zig:1292`，两阶段收键再删，OOM 也“能放多少放多少”）。`SELECT FOR UPDATE` 只许单表无聚合去重（`src/sql_exec.zig:2184`），WHERE 后行逐行 pre-LIMIT 加锁，宁可多锁不错锁。
- **保存点**：`src/txn.zig:454` 建点（batch 长+`cloneMirror` 深拷贝，重名报错），`src/txn.zig:490` 回滚（截断 batch 尾、换回克隆、点位保留可重滚），SQL `SAVEPOINT/ROLLBACK TO/RELEASE`（`src/sql_parse.zig:233`）。
- **blob GC**：`src/db.zig:2156` 附近 mark 循环 `catch continue` 改 `try`，memtable 不扫（分离只在 flush 发生，未刷值无外部引用）注释锁死。

## 过程中抓到的 bug

1. **自家 DDL 自杀**：初版提交比对 catalog 时把“自己建的表”也当并发 DDL，一建表就 `WriteConflict`。修法：存档记的是 committed 首见（自建表首见 null），提交比的是 committed 终态与首见——自家提交前终态仍 null（未提交不可见），不自杀；他人并发建同名表则终态非 null 即冲突。复现见 `txn own ddl does not self-conflict`。
2. **行写无 schema 存档导致误放行**：只在 DML 入口 `noteRowWrite`、DDL/读路径 `noteSchema`，若某表只写不经 `loadSchema`（旁路写）则提交 `SchemaUntracked` 大声失败，而非静默放行——loud 胜过 hole。
3. **`FOR UPDATE` 在聚合/连接上锁错行**：连接行的“主键”已非单表身份，按行锁等于锁错对象。修法：解析层 flag（`src/sql_parse.zig:175`）+执行层形状白名单，不合形状即 `ForUpdateUnsupported`；事务外 `FOR UPDATE` 直接 `NoTransaction`（无处持锁）。

## 验证矩阵

- `txn` 五新测：并发改 schema 判 `WriteConflict` 且行未落、自家 DDL 双建表先胜后败、行锁快败三写（set/delete/merge）+自锁放行+提交放锁+回滚放锁、savepoint 段回滚。
- `sql` 层：savepoint 语句解析（`SAVEPOINT/ROLLBACK TO/RELEASE SAVEPOINT`）、`FOR UPDATE` 形状拒绝矩阵、`loadSchema` 存档路径。
- 全量回归：`zig build test` 双链绿；blob GC 语义由 `4db914b` 的 rerun 三连测接力锁死。

## 诚实声明

- 锁是行级 NOWAIT，无等待、无死锁检测、无升级：高争用=高 `LockConflict`，调用方自己退避重试；`SELECT FOR UPDATE` 的 pre-LIMIT 超集加锁会多锁，吞吐换正确。
- poison 语义（语句失败毒化事务、仅 `ROLLBACK/ROLLBACK TO` 可愈）本轮地基已在 `9308f35` 才完整落定，本提交只备了锁与 schema 两块料，别跨篇验收。
- blob GC fail-closed 的代价是可用性换安全：瞬时坏表导致整轮 GC 失败，监控要看 GC 零进展告警，否则垃圾堆积静默。
