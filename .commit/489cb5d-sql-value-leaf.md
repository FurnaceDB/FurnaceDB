# 拆 sql_exec：Value/模式/编解码逐字搬入 sql_value 叶子

> 对应提交 `489cb5d`。一句话：3977 行的执行器瘦身到 ~3400 行，
> 626 行纯叶子搬入 `sql_value.zig`，零逻辑改动，对外 API 一字不变。

## 1. 为什么做

`sql_exec.zig` 是全库最大文件（3975 行），值模型、编解码、执行器、优化器全
塞一起。改一次聚合语义要通读整个文件；且值编解码（order-preserving PK、
index entry、catalog 行）是纯函数，本可以独立单测，却只能跑全 SQL 集成测试
才能覆盖到。拆出叶子后，`sql_value` 只依赖 `std + sql_parse + kv/util`，
可独立测试、可独立 review。

## 2. 方案是怎么选出来的

- **切哪块？** 备选 A：按“读路径/写路径”横切——两边都要 DB，无解。备选 B
  （采用）：按“碰不碰 DB/txn/迭代器”纵切，27–446 行与 479–671 行（Value、
  schema 类型、全套编解码）是纯的，唯独夹在中间的 `checkUnique` 用了
  `*SQL`（sScan + txn + db），原地留守。毙掉 A 的理由：切缝必须沿依赖走，
  不能沿功能走。
- **手搬 vs 脚本搬**：备选手搬 650 行—— چشم花必错。备选 B（采用）：`/tmp`
  一次性脚本，断言钉死 8 处边界（起始注释、结束 brace、checkUnique 首尾、
  facade 标记），不满足就拒绝动手。搬运中途断言炸了 3 次（行号各偏 1），
  全是脚本边界算错，源码未动——断言先行证明了自己的价值。
- **可见性**：搬过去的顶层 decl 全加 `pub`（`sql_exec` 跨文件引用必须），
  但 `root.zig` 不导出 `sql_value`，对外 API 面不变；`sql_exec` 里对搬走的
  名字建别名（`Value/ResultSet/TableSchema/ColSchema` 用 `pub` 保兼容，
  其余私有别名保编译）。备选 `usingnamespace` 被毙：名字来源不透明，
  维护性不如显式别名。

## 3. 关键机制

比喻：把执行器办公室里“只用纸笔”的 29 个人（`Value`、`encodeValue`…`decodeSchema`）
请到隔壁 `sql_value` 房间，原座位留 29 张转接卡（别名），对外电话号码
（`furnace.sql_exec.SQL/ResultSet`）不变。

- 新文件 `src/sql/sql_value.zig`（626 行）：搬运中发现它还用了 `util` 的
  varint（搬运前 awk 只查了 db/txn/lex/parse，漏了 util），补
  `@import("../kv/util.zig")`——util 也是叶子，无环。
- 新增 2 个独立单测：Value 全变体编解码 roundtrip、PK 保序编码的序一致性。
- `root.zig` 测试块加 `sql_value`（跑它的单测），不加 `pub` 导出（锁 API 面）。

## 4. 过程中抓到的 bug

- **Zig for 捕获语法**：`for (cases) |*c|` 对值数组非法，两处单测各错一次，
  按编译器提示改 `for (&cases) |*c|`。小事，但说明新文件单测是真跑了。
- **无逻辑 bug**：符合预期——逐字搬运 + 别名，`zig build test` 一次过即证明。

## 5. 验证矩阵

- `zig build check`：通过（中途因缺 util 导入错一次，加回即过）。
- `zig build test`：全通过（含 2 个新叶子单测）。
- `zig fmt --check`：干净。

## 6. 诚实声明

- `sql_exec` 仍 ~3400 行，执行器/优化器/重写器还在里面——下一次拆的是
  表达式求值（三值逻辑）或 scope/binding，下下次才是执行语句。路要一步步走。
- 别名是过渡态：理想终态是执行器内逐步改用 `value_mod.X` 显式前缀，29 张
  转接卡再一张张摘掉。本次不动调用点是刻意为之（diff 已 696 行，再大没法
  review）。
