# SQL 执行三段式：词法 → 语法 → 执行（迷你数据库）

> 一句话：解决“让人说人话、库干脏活”——像餐馆：迎宾断句（lex）→厨师看单（parse）→炒菜上桌（exec，另配值/求值/作用域三个帮厨）；源码 `src/sql/sql_lex.zig/sql_parse.zig/sql_exec.zig/sql_value.zig/sql_eval.zig/sql_scope.zig` + `src/vec/vec_codec.zig/vec_index.zig` + `src/sql/sql_test.zig`，落地见 `496680d`，索引见 `9308f35`，向量见 `d3e9d10/55a3dbe/9b26bae/53bc324/58cf3b0`。
> 行号漂移，以符号名为准。

## 1 生活比喻（故事化开场）

你开小餐馆，客人说 `SELECT v FROM t WHERE id=7`：

- **迎宾（lex）**：把长句切成小纸条：`SELECT` / `v` / `FROM` / `t` / `WHERE` / `id` / `=` / `7`，字符串引号、 backtick/bracket 另算。
- **厨师长（parse）**：把纸条拼成菜谱卡：查哪桌（FROM）、要哪盘（投影）、火候（WHERE 过滤）、拼桌（JOIN）、装盘分组（GROUP BY）、排序去重。
- **炒菜（exec）**：按菜谱去库房（DB/Txn）拿料：主键直取、二级索引前缀定位、全表扫+过滤；JOIN 用嵌套循环，GROUP BY 用 hash 聚合；上菜前过三值逻辑筛子（TRUE/FALSE/NULL）。值/类型转换在 `sql_value`、表达式求值在 `sql_eval`、名字解析在 `sql_scope` 三个帮厨手里。
- **向量档口（vec）**：`VECTOR(n)` 列 + `ORDER BY 距离 LIMIT k` 走 KNN；先精确算（小表），建了 IVF 索引则先按聚类桶窄化候选再精算；`REINDEX` 训练/重建，`QUANTIZE sq8` 压质心；向量布局与距离在 `vec_codec/vec_index`。

另有 `EXPLAIN`：只给你看菜谱不炒菜；`EXPLAIN ANALYZE`：炒完告诉你实际行数与向量候选数；前缀 planner：能走索引绝不全扫。

## 2 为什么需要它（不做会怎样，对应 commit）

| 不做 | 后果 | commit |
|---|---|---|
| 无 SQL | 用户手拼 Batch/迭代器，门槛高 | `496680d` lex+parse+exec+CLI verb+hostile |
| 无 JOIN/GROUP BY | 只能点查，分析查询全回客户端 | `496680d` JOIN/GROUP BY 落地 |
| 无索引/planner | 全表扫，数据稍大即崩 | `9308f35` UNIQUE 二级索引 + 前缀 planner + EXPLAIN + pending claims |
| 无三值逻辑 | NULL 比较出错，语义与 SQL 脱节 | `496680d` 三值逻辑 + 脏水电池 |
| 无向量类型/近邻 | 相似检索只能全表拉回客户端 | `d3e9d10/55a3dbe` VECTOR + 距离 + 精确 KNN |
| 无向量索引 | 大数据量 KNN 全扫太慢 | `9b26bae` IVF 训练/维护/规划 + `53bc324` REINDEX/SQ8 |
| 无 ANALYZE | 计划与实跑对不上，向量候选黑盒 | `58cf3b0` EXPLAIN ANALYZE（行数 + 向量统计） |
| IVF 漏 NULL 向量 | 索引路径静默丢行（与精确路径结果不一致） | `506addb` NULL 桶 `null_list` 对齐 + 回归测试 |

## 3 怎么做（步骤 + 图 + 代价表）

```
SQL串 → lex(tokens) → parse(AST: Stmt/Create/Insert/Select/Join/GroupBy)
  → plan(选索引: 主键? 唯一前缀? 全扫?) → exec(Iterator over DB/Txn)
  → 输出行（含 NULL 标记）
```

- DDL：`CREATE TABLE/INDEX` 写 schema（schema 冲突即错，见 txn 篇）。
- DML：`INSERT/UPDATE/DELETE` 走 Batch/Txn，原子提交（crash 前缀性由 WAL 保）。
- DQL：`SELECT … JOIN … WHERE … GROUP BY … ORDER BY`，三值逻辑：`NULL=anything→UNKNOWN`，WHERE 只留 TRUE。
- 索引：UNIQUE 二级索引维护 + `claimUnique` 预占，提交时兑现，冲突即 abort。

| 算子 | 复杂度 | 说明 |
|---|---|---|
| 主键点查 | O(log n) | 最快 |
| 前缀索引扫 | O(log n + m) | m=命中行 |
| 全表扫+过滤 | O(n) | 兜底 |
| NESTED LOOP JOIN | O(n×m) | 小表适用，大表靠索引 |
| HASH GROUP BY | O(n) 均摊 | 内存聚，超大需外排（本仓未做，诚实声明） |
| 精确 KNN | O(n×d) | 逐行算距离 + Top-K 堆 |
| IVF KNN | 训练 O(n×d)；查询 O(nlist×d + cand×d) | `nprobe` 桶窄化候选；候选不够回退精确（诚实的召回取舍） |

## 4 源码实现（以符号名为准）

- `src/sql/sql_lex.zig`（约 438 行）：分词器，关键字/标识/字面量/引号（`"…"/`…`/[...]`）。
- `src/sql/sql_parse.zig`（约 1134 行）：建 AST，DDL/DML/JOIN/GROUP BY/事务语句/EXPLAIN。
- `src/sql/sql_exec.zig`（约 3784 行）：执行器，schema(`colIndex`)、行编解码(`pos` 边界全 `Corruption`)、索引维护、planner、聚合、三值逻辑、KNN 规划与 IVF 维护。
- `src/sql/sql_value.zig`（约 877 行，`489cb5d` 拆出）：值类型/转换/比较（`Value.vec`）。
- `src/sql/sql_eval.zig`（约 447 行）+ `src/sql/sql_scope.zig`（约 106 行，`1277582` 拆出）：表达式求值 / 名字与作用域解析。
- `src/vec/vec_codec.zig`（约 405 行，`d3e9d10`）：规范字节、距离函数、SQ8 编解码；`src/vec/vec_index.zig`（约 592 行，`9b26bae`）：IVF 布局/训练/null_list/`vec_index_scans/vec_candidates` 统计。
- `src/sql/sql_test.zig`（约 1214 行）+ `src/hostile_test.zig` 脏 SQL；CLI：`src/main.zig sql` 与 `vecbench` 动词；`src/kv/db.zig:claimUnique/checkUniquePending` 与事务协同。

## 5 在本仓库的演进（git show 核实）

- `496680d` SQL layer…：lexer/parser/executor + JOIN/GROUP BY + CLI + hostile。
- `ab7f6f0` snapshot-isolated transactions…：SQL 接 BEGIN/COMMIT/ROLLBACK。
- `8b69c1e` complete MVCC…：SELECT FOR UPDATE + savepoints + 列名补齐前置。
- `4db914b` crash evidence…：列名 + blob GC 重跑 + crash loop 跑 SQL。
- `9308f35` UNIQUE secondary indexes…：DDL/维护/前缀 planner/EXPLAIN/pending claims。
- `5e1dbca` zstd…：SQL 大行可走压缩/SST（间接）。
- `489cb5d/1277582` refactor…：从 exec 拆出 value 叶子 / eval 与 scope（别名化保持 API）。
- `d3e9d10` vec codec…：规范字节 + 距离函数（严格校验）。
- `55a3dbe` VECTOR type…：类型/强制转换/精确 KNN；`9b26bae` IVF 端到端（训练/维护/规划）；`779f1ce` Top-K 堆 + 向量计数；`53bc324` REINDEX + SQ8；`58cf3b0` EXPLAIN ANALYZE；`506addb` NULL 对齐 + OOM/UAF 修正 + 诚实指标。

## 6 动手玩（3 个实验）

1. CLI 一条龙：
```sh
zig build
./zig-out/bin/furnacedb sql /tmp/s1 "CREATE TABLE t (id INTEGER PRIMARY KEY, v INTEGER);"
./zig-out/bin/furnacedb sql /tmp/s1 "INSERT INTO t VALUES (1,7),(2,14);"
./zig-out/bin/furnacedb sql /tmp/s1 "SELECT * FROM t ORDER BY id;"
```

2. JOIN/GROUP BY + EXPLAIN：
```sh
./zig-out/bin/furnacedb sql /tmp/s1 "SELECT a.id, b.v FROM t a JOIN t b ON a.id=b.id ORDER BY a.id;"
./zig-out/bin/furnacedb sql /tmp/s1 "EXPLAIN SELECT * FROM t WHERE id=1;"
```

3. 脏 SQL 不 panic：
```sh
zig test src/sql/sql_test.zig
zig test src/hostile_test.zig
```

## 7 自测 3 问（含答案）

1. 问：`WHERE v=NULL` 为什么查不到行？
答：三值逻辑下 `=NULL` 结果是 UNKNOWN 不是 TRUE，WHERE 只留 TRUE。要用 `IS NULL`。

2. 问：前缀 planner 何时生效？
答：WHERE 前缀命中 UNIQUE/主键前缀时走索引定位；否则全扫。`EXPLAIN` 可验证；`EXPLAIN ANALYZE` 再看实跑行数与向量候选数。

3. 问：`INSERT` 一半 crash 会半张表吗？
答：不会。单条多行 INSERT 是一个 Batch/WAL 原子提交，恢复具前缀性（见 crash-loop.sh 断言）。

## 8 误区与扩展（4 误解纠正 + 读什么）

- 误解“SQL 层保证可串行化”：错。底层是 SI（见 txn 篇），写偏需应用防。
- 误解“EXPLAIN 会执行”：错。只计划不执行（`EXPLAIN ANALYZE` 才执行并报实数）。
- 误解“IVF 结果应该和精确 KNN 一模一样”：错。IVF 只做候选**窄化**，召回取决于 `vnprobe`；但 NULL 向量必须两边一致（`506addb` 修过一个静默丢行的不一致）。
- 误解“拆文件只是搬家”：`sql_value/sql_eval/sql_scope` 的拆分让依赖成树（value 是叶子），改值语义不再牵动执行器全文编译。
- 误解“二级索引免费”：错。每次写要维护索引并预占唯一性，写放大+冲突 abort 都是代价。
- 读什么：`docs/21-SQL-迷你数据库.md`、`docs/22-事务-快照隔离.md`、`.commit/496680d-sql-layer.md`、`.commit/9308f35-unique-index.md`、SQLite 查询计划文档。
