# EXPLAIN ANALYZE：plan 之外再看 actual

> 对应分支 `feat/vector` 提交 `58cf3b0`。一句话：调 nprobe/recall，
> 终于有“实际跑了多少”的数字了。

## 为什么做

`EXPLAIN` 只有 plan，没有 actual；向量调优缺一只眼（扫了几个候选？
几个 scans？）。PG 语法 `EXPLAIN ANALYZE`，上下文关键字零 lexer 改动。

## 方案是怎么选出来的

- AST `Explain{sel, analyze}`（6 处用点全改）；先执行（错即无 plan，
  不掺半截输出——错误穿透有单测），再 plan 行，再
  `Execution: N rows in Mus` + 有向量扫描才有的 `Vector: C candidates
  in S scans`（metrics 差值，DDL 回填不计数故无污染）。
- 时钟走 `DB.nowNs` 窄访问器：0.16 无 `std.time.nanoTimestamp`，
  上层也不该碰 Io 句柄。FOR UPDATE 在事务内照常加锁（文档写明，
  和普通 SELECT 一致）。

## 关键机制

生活上像菜谱之外再附一张小票：以前只写打算怎么做（计划行），现在真下锅跑一遍再写实际做了几盘、用了几微秒，向量查询还多一行翻了几堆、看了几个候选；菜炒糊了就只报错不上菜，绝不端半盘计划充数，计时器也只许透过前台小窗看，不许进后厨摸钟。

代码上分三处：`src/sql/sql_parse.zig:Explain` 把语句目标扩为计划加是否执行，解析层把 `ANALYZE` 当上下文关键字吃掉而不动词法器；`src/sql/sql_exec.zig:execExplain` 先真执行取行数与指标差值，再拼计划行与执行行，有向量扫描才追加向量行，错误直接穿透；`src/kv/db.zig:nowNs` 提供窄时钟访问，`src/kv/db.zig:getMetrics` 提供前后两拍的扫描计数，外部只读差值不受回填污染。

## 过程中抓到的 bug

- 前缀切片数错 4 个字符（17 vs 21）——改 startsWith + 尾部 `"<int>us"`
  解析断言（顺手把格式也钉死了）。

## 验证矩阵

- 实际数/向量行/错误穿透单测 + 全量 + `fmt` 全过。

## 诚实声明

- ANALYZE 真执行（只读语法保证不了“无副作用”：FOR UPDATE 加锁）。
  PG 同理，不算债，算常识，写下来而已。
