# 二级索引：点名册与占位条

> 一句话：它是“学号查人不用翻全卷”的等值直达表 + 事务内唯一占位，像点名册先 pencil 占位、交卷才 ink 落定，源码在 `src/sql/sql_value.zig`（`IndexDef`）+ `src/sql/sql_exec.zig`（`claimUnique/checkUniquePending/planIndexUse`）+ `src/kv/db.zig`（`claimUnique/checkUniquePending`），落地见 `9308f35`。（行号漂移，以符号名为准）

## 1 生活比喻

全卷按学号主键排好（主键序即存储序），但老师常问“手机号=138…的是谁”——翻全卷太慢。点名册另起一本：`uniqKey→pk`，查手机号先翻点名册得学号，再按学号取卷（回表）。并发交卷时撞号怎么办：写新行先在草稿里 pencil 写“此号我占了”（pending claims），交卷时监考员看有没有人先 ink 落定，有→`WriteConflict` 退回，无→原子落定。`EXPLAIN` 就是告诉你“这次走了点名册还是翻了全卷”。

## 2 为什么需要它

没有它，每个 `WHERE uniq=…` 都是全表扫 O(n)；没有占位，两个事务同插同号要到 COMMIT 才发现，中间读还会读到幻影。对应 commit：`9308f35` 一次贯通 DDL/维护/planner/EXPLAIN/pending claims——顺序是先有 MVCC（`ab7f6f0/a355461`），再有索引会师。

## 3 长什么样

```
IndexDef{ name, table, cols[], unique }        // 目录：哪个表的哪几列
uniqKey = indexPrefix + 编码(uniq cols)         // 前缀即可定位
pk = 主键编码                                   // 值：回表钥匙
pending claims: Txn 内 HashSet<uniqKey>        // 本事务占位
```

| 操作 | 路径 | 代价 |
|---|---|---|
| 等值点查 | 点名册 seek → 回表 | O(log n + 命中) |
| 前缀扫 | 前缀 seek + 顺序扫 | O(log n + m) |
| 写维护 | 基表 + 每个索引各写一条 | O(索引数 × log n) |
| 冲突判 | 提交时比对已落定 + pending | O(写集) |

不变量：索引与基表同 Batch 原子提交；崩溃重放同一 Batch，故永不分叉。

## 4 源码实现

- `src/sql/sql_value.zig: IndexDef/TableSchema`：目录定义，`sql_parse.zig` 负责 `CREATE [UNIQUE] INDEX` 解析。
- `src/sql/sql_exec.zig: claimUnique/checkUniquePending/planIndexUse`：写时 pencil 占位、读走前缀 planner（等值前缀命中才走索引，否则全扫兜底）、`EXPLAIN` 展示 `Index …` 行。
- `src/kv/db.zig: claimUnique/checkUniquePending`：DB 侧唯一性后盾，与事务冲突索引（`hasConflict`）同源。
- `src/txn/txn.zig: pending claims`：事务草稿内的占位集，同事务重复可检，`SAVEPOINT` 回滚不丢锁（超集 fail-safe）。
- 以符号名为准：搜 `claimUnique`、`IndexDef`、`planIndexUse` 即到。

## 5 在本仓库的演进

- `496680d` SQL 出生：无索引，全扫兜底。
- `ab7f6f0/a355461/8b69c1e` MVCC 三连：快照 + first-wins + schema 冲突，索引会师前先把冲突地基打好。
- `9308f35` UNIQUE 会师：DDL/维护/planner/EXPLAIN/pending 一次落地，`sql_exec 1218 行`大改。
- `489cb5d/1277582` 拆分：value/eval/scope 叶子化，索引定义随 value 走，执行器只管用。
- 以 git 为准：`git show 9308f35 --stat` 看索引落点。

## 6 动手玩

实验 1——走索引 vs 全扫：

```sh
./zig-out/bin/furnacedb sql /tmp/s1 "CREATE TABLE t(id INTEGER PRIMARY KEY, phone TEXT UNIQUE);"
./zig-out/bin/furnacedb sql /tmp/s1 "EXPLAIN SELECT * FROM t WHERE phone='138';"
# 应见 Index 行；删索引重跑即全扫
```

实验 2——撞号冲突：开双事务同插同号，先交卷赢，后交卷得 `WriteConflict`。

实验 3——源码定位：`grep -rn claimUnique src/` 看写路径三处会师。

## 7 自测3问

1. 索引与基表一致性靠什么？
   <details><summary>答案</summary>同 Batch 原子提交 + WAL 前缀重放：同一 Batch 要么全落，要么全没落，崩溃不分叉。</details>

2. pending claims 为什么是 pencil 不是 ink？
   <details><summary>答案</summary>事务未提交前别人不可见：先占位防本事务内重复，提交时才与已落定比对判冲突，并发语义即 first-wins。</details>

3. 前缀 planner 何时回退全扫？
   <details><summary>答案</summary>WHERE 前缀未命中索引/主键前缀时。`EXPLAIN` 无 Index 行即全扫，`EXPLAIN ANALYZE` 再看实跑行数。</details>

## 8 误区与扩展

- 误区 1：“索引免费”→ 纠正：每次写多 O(索引数) 维护 + 冲突 abort 代价，读加速是拿写放大换的。
- 误区 2：“SAVEPOINT 回滚一切”→ 纠正：锁与占位不回滚（超集 fail-safe，宁多锁 loud abort）。
- 误区 3：“索引与 MVCC 无关”→ 纠正：唯一性冲突即写写冲突的一种，走同一套 first-wins。
- 下一步：读 `.data-structures/mvcc-txn.md`（事务侧）→ `.algorithms/sql.md`（执行侧）→ `docs/21-SQL-迷你数据库.md` → `.commit/9308f35-unique-index.md`。
