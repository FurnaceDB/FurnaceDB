# SQL：迷你关系层

> 源码：`src/sql/sql_lex.zig`（词法），`src/sql/sql_parse.zig`（AST+递归下降），
> `src/sql/sql_exec.zig`（catalog+求值+执行），测试 `src/sql/sql_test.zig` + 脏水。
> 学习目标：讲清存储布局、三值逻辑、严格类型线、聚合管线。

## 开场：KV 上的翻译官

> furnace 是房管所，只认门牌号（key）取房本（value）。SQL 是翻译官：
> 你说“要 18 岁以上姓 A 的名字”，它翻成“扫 B 栋、比年龄、拼名字”。
> 翻译分三步：切词（lexer）→ 搭积木（parser，Arena 一次释放）→ 跑腿
> （executor，catalog 查房型、表达式逐行算、写操作打包一个 Batch 原子落盘）。
>
> 人话一句话：**SQL 是 KV 的普通话，每句写操作都是一个 Batch。**

## 支持清单（打勾的才有）

- DDL：`CREATE TABLE [IF NOT EXISTS]`（单列 PK 必填、`NOT NULL`、`DEFAULT` 字面量）、`DROP TABLE [IF EXISTS]`
- DML：`INSERT VALUES` 多行 / `INSERT..SELECT`、`UPDATE`（含改 PK 搬家）、`DELETE`，全部单语句原子
- 查询：`WHERE`、`ORDER BY`（输出列/别名/序号；聚合查询限输出引用）、`LIMIT/OFFSET`（含 `LIMIT m, n`）、`DISTINCT`、`JOIN..ON`（内连接，可链）、逗号交叉、`GROUP BY`（列/序号）+`HAVING`（见别名）、聚合 `COUNT/SUM/MIN/MAX/AVG`、`INSERT..SELECT`
- 表达式：比较/算术/`AND/OR/NOT`/`IS NULL`/`LIKE`（`%_`）/`IN`/`BETWEEN`/`||`、标量函数 `coalesce/length/upper/lower/abs`、`SELECT 1+1` 无表查询
- 内省：只读视图 `sql_catalog(name, sql)`、`sql_indexes(name, tbl, is_unique, cols[, kind, vmetric, vlists, vnprobe, vquant])`（向量索引见 24 号文档）、`EXPLAIN [ANALYZE] SELECT`
- 索引：`CREATE [UNIQUE] INDEX [IF NOT EXISTS] i ON t (a, b)`、`DROP INDEX`（见下节）
- 事务：`BEGIN [TRANSACTION]/COMMIT/ROLLBACK`、`BEGIN [TRANSACTION] SERIALIZABLE`（读集验证，opt-in）、`SAVEPOINT/ROLLBACK TO/RELEASE`、`SELECT..FOR UPDATE`（单表，见 22 号文档）
- 工具：`execScript` 分号脚本、`furnacedb sql <dir> <语句...>`（SELECT 打表，其余报 affected）

**明确不做**：外键/TRIGGER/ALTER、LEFT/RIGHT JOIN、子查询/CASE/UNION、预编译参数、非等值索引扫描（范围查询走全表扫+过滤，保证对）。

## 存储：一房两证

```
\x00__sql__/c/<表名>        → 表结构（列名/类型/NOT NULL/PK/DEFAULT）
\x00__sql__/d/<表名>/<pk>   → 一行（按表结构顺序的值）
```

- 主键字节序 = 值序（整数翻符号位大端、浮点标准 trick、文本长度前缀），前缀扫描即主键有序。
- 行内值自描述（tag+载荷），表结构坏了报 `Corruption` 不硬扛。
- 浮点 `NaN/Inf` 拒绝入库（`NonFinite`），否则排序和 PK 全乱。

## 三条铁律（bug 高发区，测试重点覆盖）

1. **三值逻辑**：`NULL = NULL` 不是真，是未知——WHERE 只留真。`2 IN (1, NULL)` 是未知不是假；`NOT (a=b)` 遇 NULL 整行消失。`sql_test` 有整套 Kleene 表用例。
2. **严格类型线**：跨类型比较直接 `TypeMismatch`（只放行 int↔real 数值比）；文本条件、`1+'a'`、零除、整数上溢全是错，不静默。`SUM` 恒返 REAL（文档化取舍）。
3. **回执式聚合**：无 `GROUP BY` 的裸列必 `NotGrouped`；`ORDER BY` 聚合查询只认输出（序号/别名/原文匹配）；空表聚合仍出一行（`COUNT(*)=0` 其余 NULL）。

## 索引：给热列修电梯

> 全表扫是爬楼梯，索引是电梯——但电梯要人维护（写时同步更新），
> 还要防两个人同时挤（UNIQUE 冲突）。
>
> - 定义跟表走：索引定义折进表结构编码，并发建索引 vs 写行在提交时按字节比对，
>   撞了就 abort——索引永远不会静默不全。
> - UNIQUE 是 Postgres 口径：含 NULL 的行不占条目、永不冲突；其余值全局唯一，
>   检查看已提交 + 本语句 + 并发事务的 pending（NOWAIT，当场报错不排队）。
> - planner 只认“单表 + 顶层 AND 的 `列 = 非常量` 前缀”（最长匹配，不中就全表扫），
>   且 WHERE 过滤永远再跑一遍——planner 只能加速，不能改答案。`EXPLAIN` 看到
>   的就是执行的（同一函数），`Seq Scan`/`Index Seek` 一目了然。
> - 代价：写放大（每行多 N 个条目）、`DROP TABLE` 连带清、复合索引只认前缀
>   （`WHERE b=?` 用不上 `(a,b)` 索引，老老实实全表扫）。

## 严格可串行化（opt-in）

默认 `BEGIN` 是快照隔离（SI），写偏斜仍可能发生；需要严格可串行化时写
`BEGIN [TRANSACTION] SERIALIZABLE`。事务内 SQL 的 `s_get`/`s_scan` 自动把
读键与读前缀（含缺失键/空扫描）记进 `read_keys`/`read_prefixes`，`COMMIT` 在
同一把 DB 锁内验证并发点写与区间操作；任一读依赖被改则返回 `WriteConflict`
并整事务回滚（应用重试）。只读严格事务同样受保护；前缀/范围检查偏保守，
可能对无关并发写误报。详见 22 号文档与 `../.algorithms/strict-serializability.md`。

## 中毒模型（一句话）

> 事务里任何 DML/DDL/带锁查询报错，事务即中毒：后续语句（除事务控制语句，如
> `ROLLBACK`/`ROLLBACK TO`）原样重放首错，`COMMIT` 回滚并报根因。这是对“半截缓冲”
> 的根治——宁可逼你重开，不让脏状态混进提交。

## 记忆口诀 + 自测

> 口诀：**词法切词语法搭，执行先查房型图；空值三态要记牢，类型跨线就报错；
> 索引电梯勤维护，并发撞车当场报；语句一错即中毒，回滚重来最干净。**

- [ ] `WHERE a = NULL` 能查到行吗？（答：永不，用 `IS NULL`）
- [ ] `SUM(int列)` 返回整数还是浮点？（答：恒 REAL，文档化取舍）
- [ ] `UPDATE` 改主键撞车会怎样？（答：`DuplicateKey`，整句回滚）
- [ ] `SELECT a, COUNT(*) FROM t` 为啥报错？（答：`NotGrouped`，裸列须进分组键）
