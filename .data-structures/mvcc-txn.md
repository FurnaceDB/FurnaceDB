# MVCC 事务与 UNIQUE 索引：时光机里的第一优胜者

> 一句话：它是“BEGIN 拍照、写进草稿、COMMIT 比谁先交卷”的快照隔离事务 + 唯一二级索引，像考场交卷与点名册，源码在 `src/txn/txn.zig`（`Txn/KV/Savepoint/SeenSchema`），最早见 `ab7f6f0`，冲突/GC/索引见 `a355461/8b69c1e/9308f35`。（行号漂移，以符号名为准）

## 1 生活比喻

考场规则：开考先发一张“时间冻结照”（BEGIN pin snapshot：之后出题（别人提交）再多，你的卷面还是开考那版——可重复读）；答题先写草稿纸（mirror 镜像 + Batch：点读先看草稿有无（读己之写），扫读把草稿叠在快照上）；交卷时监考员查两件事（first-committer-wins）：你的草稿题有没有人在你开考后交过新答案（写集 vs 提交后集，点精确 + 区间 fence 保守），有→你的卷作废重考（`WriteConflict`，Postgres 同款），无→草稿 Batch 原子贴进正式卷（COMMIT）；不交卷走人按弃考（RAII rollback：`deinit` 未提交自动回滚，快照不泄）。点名册（UNIQUE 索引）另有一本：学号唯一，写新行先占名额（pending claims），交卷才落定，撞号即冲突；查“学号=007”走点名册直达，不用翻全卷（前缀 planner + EXPLAIN 告诉你走了哪条路）。

## 2 为什么需要它

没有它，多语句要么各管各（中途崩留半截），要么互相覆盖（lost update），DDL 改表与并发写互踩（schema conflict），大表查全扫（无索引）。MVCC+事务解决：原子提交、快照隔离读、写写冲突检测、读己之写；UNIQUE 索引解决：唯一性 + 点查加速。对应 commit：`ab7f6f0` 建 txn（快照事务 + SQL BEGIN/COMMIT/ROLLBACK）；`a355461` 加 first-committer-wins + oldest-snapshot GC + metrics；`8b69c1e` 加 schema 冲突 + fail-closed blob GC + SELECT FOR UPDATE + savepoints；`9308f35` 加 UNIQUE 二级索引（DDL/维护/planner/EXPLAIN/pending claims）。

## 3 长什么样

```
Txn{ db, id, snap(seq), batch, mirror（草稿折叠）, savepoints, schema_seen, rows_written, state }
MirrorOp{ base(SET), deleted, merges[] }：同 key 多次写在草稿里先折叠
Savepoint{ name, batch_len, mirror clone }：部分回滚（锁与 schema notes 不回滚，超集 fail-safe）
SeenSchema{ catkey, bytes }：首次见到的表结构，提交时比对（schema first-wins）
UNIQUE：索引表（uniqKey→pk）+ pending claims（本 txn 占位）+ 前缀 planner
```

| 操作 | 语义 | 代价 |
|---|---|---|
| BEGIN | pin snapshot + 注册 txn | O(1) |
| 读写 | 草稿优先 + 快照底 | O(log n) |
| SAVEPOINT/ROLLBACK TO | 草稿深拷贝点 | O(草稿) |
| COMMIT | 冲突检→Batch 原子 apply | O(写集 × log n) |
| GC | oldest-snapshot 之前旧版可清 | O(版本链) 后台 |

隔离级别：快照隔离（SI），不保证串行化（`docs/22`“四件套+不保证”）。

## 4 源码实现

- `src/txn/txn.zig: MirrorOp/KV/State/Savepoint/SeenSchema/Txn`：草稿折叠、KV 拥有语义、状态机（active/committed/rolledback）、savepoint 深拷贝（`cloneMirror`）、schema 观测。
- `src/txn/txn.zig: Txn.begin/deinit/commit`：`begin` 取 `newSnapshot + registerTxn`；`deinit` active 自动 `abortActive`（RAII）；`commit` 先冲突检（点精确走 DB 冲突索引 + 区间 fence），冲突自滚返 `WriteConflict`，只读永不冲突，通过则 Batch apply。
- 只读优化：read-only txn 跳过冲突检；`SELECT FOR UPDATE`（`8b69c1e`）显式加锁读。
- UNIQUE（`9308f35`，`sql_exec/txn` 配合）：DDL 建索引表、写时维护 + pending claims 占位、读走前缀 planner（等值直达）、`EXPLAIN` 展示路径。
- 配套 DB 侧（以符号名为准）：`registerTxn/nextTxnId/oldest-snapshot GC/metrics`（`a355461` 加 `src/kv/db.zig 265 行`）。
- 以符号名为准：搜 `Txn.begin`、`Txn.commit`、`WriteConflict`、`Savepoint`、`pending claims` 即到。

## 5 在本仓库的演进

- `ab7f6f0` snapshot-isolated txn：`src/txn/txn.zig 438 行` + SQL 动词（BEGIN/COMMIT/ROLLBACK），零改 `src/kv/db.zig` 核心读路径（只加只读 merger 取 accessor）。
- `a355461` P0：`src/txn/txn.zig 129 + src/kv/db.zig 265 行`，first-committer-wins + oldest-snapshot version GC + metrics。
- `8b69c1e` complete MVCC：`src/txn/txn.zig 399 行`，schema conflicts + fail-closed blob GC + SELECT FOR UPDATE + savepoints。
- `9308f35` UNIQUE：`sql_exec 1218 行`大改 + planner/EXPLAIN + pending claims（索引与事务会师）。
- `4db914b` 附带：列名修正等一致性小改（crash 实证周期的整理）。
- 以 git 为准：`git show ab7f6f0 --stat` 看 txn 出生清单；`git show 9308f35 --stat` 看索引落点。

## 6 动手玩

实验 1——双句柄隔离（`docs/22` 动手题）：

```zig
var t1 = try Txn.begin(db, gpa); // snap=10
// 别处提交 seq=11 改 k
try t1.put("k", "t1v");
const v = try t1.get("k"); // 读到 t1v（读己之写），别人的 11 看不见
```

实验 2——先交卷赢：t1/t2 同 snapshot 都改 k，t1 先 commit 成功，t2 commit 得 `WriteConflict`。只读 txn 改都不改，commit 永不冲突。

实验 3——索引直达：建 UNIQUE 表，`EXPLAIN SELECT ... WHERE uniq=...` 看走索引；故意插重复值看冲突；`SAVEPOINT sp; ...; ROLLBACK TO sp;` 看部分回滚后锁还在（超集语义）。

## 7 自测3问

1. first-committer-wins 检什么？读多写少占便宜吗？
   <details><summary>答案</summary>检写集 vs begin 后提交集（点精确+区间 fence）。只读无写集永不冲突——读多确实占便宜。</details>

2. RAII rollback 保证什么？
   <details><summary>答案</summary>active 的 Txn drop 即回滚，快照释放、草稿丢弃，不泄漏 pin 住的旧版（旧版 pin 住会胀空间）。</details>

3. pending claims 是干嘛的？
   <details><summary>答案</summary>本 txn 对唯一键的临时占位：同 txn 内重复可检，提交才落定，并发冲突在 COMMIT 时按 first-wins 判。</details>

## 8 误区与扩展

- 误区 1：“快照隔离=串行化”→ 纠正：SI 有写偏（write skew）反例，不保证串行化（`docs/22` 明说“不保证”）。
- 误区 2：“SAVEPOINT 回滚一切”→ 纠正：锁与 schema notes 不回滚（超集 fail-safe：宁可多锁 loud abort，不放过真冲突）。
- 误区 3：“索引与基表总一致”→ 纠正：一致靠“事务内同批维护 + 提交原子”保证，崩溃恢复靠 WAL 重放同一 Batch。
- 下一步：读 `docs/22-事务.md` + `docs/21-SQL.md`（索引/planner 节）→ `.commit/ab7f6f0-snapshot-txn.md` → `.commit/a355461-first-committer-wins.md` → `.commit/9308f35-unique-index.md`。
