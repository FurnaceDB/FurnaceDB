# 拆 eval/scope：执行器再瘦 500 行，转接卡只留类型

> 对应分支 `feat/vector` 提交 `1277582`。一句话：`sql_exec` 3613 行，
> 求值与 scope 搬走，20+ 函数别名逐个摘掉，只剩类型别名（记名不记行为）。

## 为什么做

P2 路线图点的名。`sql_exec` 是全库最大文件；求值器（纯函数！）本可以无 DB
单测，却只能跑全 SQL 集成。拆完 `sql_eval` 只依赖
std+parse+scope+value+vec——`and3/or3/toBool/标量函数/LIKE` 终于有了毫秒级单测。

## 方案是怎么选出来的

- **切缝**：沿依赖切（`eval → scope → value` 无环），不沿功能切。
  聚合/重写/planner 留守（它们要 DB/Scope 交织，下一轮）。
- **手搬 vs 脚本**：断言钉 3 段边界的脚本（行号偏 1 就拒绝动手），
  搬完编译器当审稿人：漏 qualify 一个就报错——最后只漏 3+9 处，
  全是名单之外的内部调用（`toBool/vecDistanceFunc/and3...`），逐个补齐。
- **别名去留**：函数别名全摘（`value_mod.encodeValue` 等 20+，调用点正则
  限定、注释行跳过、diff 抽查零污染）；类型别名保留（`Value/Scope` 写
  100 遍 `value_mod.Value` 是噪音不是清晰，且对外 API 要稳）。

## 关键机制

像给三千行大厨房动刀：切配炒全挤一灶，想尝咸淡也得开火。现在备菜间只管切配（纯求值），配菜台只管桌号对菜（作用域），主灶只留菜名牌（类型别名）。灶台瘦了，咸淡能单尝，不必每次开席。

代码上：`src/sql/sql_eval.zig:evalExpr` 与 `src/sql/sql_eval.zig:evalWhere` 承接求值，`src/sql/sql_eval.zig:toBool`、`src/sql/sql_eval.zig:and3` 管三值逻辑，标量与向量函数也在此；`src/sql/sql_scope.zig:Scope`、`src/sql/sql_scope.zig:resolveCol` 只做绑定合并；`src/sql/sql_exec.zig:Value` 只剩类型别名，二十余处调用改限定，漏一处编译即报错。

## 过程中抓到的 bug

- `Value.null` 取到的是 tag 值不是 union 值（`.deinit` 不存在）——Zig 经典坑，
  测试里亲手踩到，改 `var n: Value = .null`。
- 脚本里一行手滑的乱码（`&.{} defined_trick_never`）， Business as usual：
  编译器秒拦，删掉。

## 验证矩阵

- `check`（两轮补 qualify）/ `test`（含新真值表/标量/LIKE 单测）/ `fmt` 全过。

## 诚实声明

- `sql_exec` 仍 3600+ 行：聚合、重写器、planner、DML 全在里面——下轮继续。
- 别名块还剩类型行：终态是“类型别名永久保留”（有意为之，不是过渡态）。
