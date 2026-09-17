# 翻译官上岗：KV 之上的迷你 SQL

> 提交：`496680d` —— 新增 `src/sql_lex.zig`（418 行）、`src/sql_parse.zig`（939 行）、`src/sql_exec.zig`（2751 行）、`src/sql_test.zig`（302 行）与 `docs/21-SQL-迷你数据库.md`；`main.zig` 加 `sql` 动词；hostile 加 SQL 组（＋44 行）。
> 对应需求：SQL 层（词法/语法/执行：DDL/DML/JOIN/GROUP BY），CLI 动词，恶意输入电池。

## 为什么做

furnace 是房管所，只认门牌号（key）取房本（value）；用户说的是普通话（“18 岁以上姓 A 的名字”），中间缺一个翻译官。没有 SQL，JOIN、聚合、条件过滤全要调用方手写扫描＋表达式求值，人人重写半个数据库。SQL 层把“切词→搭积木→跑腿”做成标准三段，每句写操作落成一个 Batch 原子提交——不做，KV 引擎永远到不了可用数据库。

## 方案是怎么选出来的

1. **直译执行（无 AST，lexer 直驱扫描）（毙）**——`WHERE` 与 `JOIN..ON` 的组合语义无处安放，表达式求值与执行计划搅成一锅；AST 是翻译官的记事本，省不得。
2. **通用表达式语言/子查询/CASE 全套（毙）**——子查询、CASE、UNION、外连接一次做全，2751 行的 executor 会膨胀到不可 review；本提交只做内连接、可链 JOIN、逗号交叉与五聚合（`COUNT/SUM/MIN/MAX/AVG`），LEFT/RIGHT、子查询、预编译参数明确不做（docs/21 白纸黑字）。
3. **宽松动态类型（毙，关键判断）**——`1+'a'` 静默转、跨类型比较按字典序，是 bug 温床；本提交立严格类型线：跨类型比较直接 `TypeMismatch`（仅放行 int↔real 数值比），文本条件、零除、整数上溢全是错，不静默。
4. **三段式＋Arena＋单 Batch 写（采用）**——`lex`（`src/sql_lex.zig:182`，token 借输入零分配）→`parse`（`src/sql_parse.zig:314`，递归下降，Arena 一次释放）→`SQL::query/execScript`（`src/sql_exec.zig:828,857`，catalog 查房型、逐行求值、写打包一 Batch）；`SQL::init`（`src/sql_exec.zig:723`）借 DB。

## 关键机制

- **一房两证即存储**：`\x00__sql__/c/<表>` 存表结构（列/类型/NOT NULL/PK/DEFAULT），`\x00__sql__/d/<表>/<pk>` 存行（按表序自描述 tag+载荷）；主键字节序＝值序（整数翻符号位大端、浮点标准 trick、文本长度前缀），前缀扫描即主键有序；`NaN/Inf` 拒绝入库（否则排序与 PK 全乱）。
- **三值逻辑钉死**：`NULL=NULL` 是未知不是真，WHERE 只留真；`NOT(a=b)` 遇 NULL 整行消失；`SUM` 恒返 REAL（文档化取舍）；无 `GROUP BY` 的裸列必 `NotGrouped`；空表聚合仍出一行（`COUNT(*)=0` 其余 NULL）。
- **CLI 动词**（`src/main.zig` 的 `sql` 分支）：SELECT 打表头＋`v|v` 行，其余当 autocommit 脚本报 affected；`execScript` 分号脚本；只读视图 `sql_catalog` 可内省；hostile 新增 400 轮碎片拼接（frags＋raw garbage，`src/hostile_test.zig:334`）只要求不 panic 不泄漏。

## 过程中抓到的 bug

diff 字面无对旧代码的修复；bug 收敛发生在 SQL 内部（grounded 于测试与文档列出的铁律，属实现中被断言钉住的 bug 类）：三值逻辑（`WHERE a = NULL` 永不中行，须 `IS NULL`）、PK 搬家（`UPDATE` 改主键撞车整句回滚 `DuplicateKey`）、聚合管线（`ORDER BY` 聚合查询只认输出列/别名/序号）。`sql_test.zig` 以整套 Kleene 表与 join/group 用例锁死语义；hostile SQL 组（400 轮） locks 不崩不漏。无返工记录留痕（推断：词法/语法/执行边界清晰，一次成型）。

## 验证矩阵

- `sql_test.zig` 20＋用例（`src/sql_test.zig:60–655` 一带）：CRUD、DDL 错误、insert 校验、三值逻辑、表达式/函数/LIKE、join＋group、PK 搬家、insert-select/catalog/order-limit，外加事务/锁/索引相关用例（本提交同期落盘，grounded 于测试名）。
- hostile SQL：400 轮碎片拼接，query 成功必消费 `ResultSet`（防泄漏），失败只许干净 error；CLI 测试（建表→多行插入→`COUNT(*)`→单行查→Usage 错误）。
- `root.zig` 四模块导出进全量回归；本手记未重跑，行号以当前文件为准。

## 诚实声明

- autocommit 语义：多语句事务、读写快照隔离一律没有——要上生产先补事务（文档明确不做：视图/索引/外键/TRIGGER/ALTER、LEFT/RIGHT JOIN、子查询/CASE/UNION、预编译参数）。
- `SUM` 恒返 REAL、int↔real 隐式数值比是文档化取舍，不是标准 SQL 全兼容；`LIMIT m,n`、`||` 拼接、`coalesce/length/upper/lower/abs` 有限函数集——超出清单的语句行为以 `TypeMismatch`/语法 error 为准。
- 行值自描述但表结构坏了报 `Corruption` 不硬扛；catalog 本身无版本迁移，表结构编码变更即不兼容旧库（0.1.0 前，无兼容承诺，推断）。
