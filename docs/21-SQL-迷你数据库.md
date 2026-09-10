# SQL：迷你关系层

> 源码：`src/sql_lex.zig`（词法），`src/sql_parse.zig`（AST+递归下降），
> `src/sql_exec.zig`（catalog+求值+执行），测试 `src/sql_test.zig` + 脏水。
> 学习目标：讲清存储布局、三值逻辑、严格类型线、聚合管线。

## 开场：KV 上的翻译官

> pebble 是房管所，只认门牌号（key）取房本（value）。SQL 是翻译官：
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
- 内省：只读视图 `sql_catalog(name, sql)`
- 事务：`BEGIN [TRANSACTION]/COMMIT/ROLLBACK`、`SAVEPOINT/ROLLBACK TO/RELEASE`、`SELECT..FOR UPDATE`（单表，见 22 号文档）
- 工具：`execScript` 分号脚本、`pebble-zig sql <dir> <语句...>`（SELECT 打表，其余报 affected）

**明确不做**：多语句事务（autocommit）、视图/索引/外键/TRIGGER/ALTER、LEFT/RIGHT JOIN、子查询/CASE/UNION、预编译参数。autocommit 意味着长事务、读写快照隔离一律没有——要上生产先补事务。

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

## 记忆口诀 + 自测

> 口诀：**词法切词语法搭，执行先查房型图；空值三态要记牢，类型跨线就报错。**

- [ ] `WHERE a = NULL` 能查到行吗？（答：永不，用 `IS NULL`）
- [ ] `SUM(int列)` 返回整数还是浮点？（答：恒 REAL，文档化取舍）
- [ ] `UPDATE` 改主键撞车会怎样？（答：`DuplicateKey`，整句回滚）
- [ ] `SELECT a, COUNT(*) FROM t` 为啥报错？（答：`NotGrouped`，裸列须进分组键）
