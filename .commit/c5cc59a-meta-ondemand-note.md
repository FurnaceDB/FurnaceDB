# 补卡：给按需读块补一张卡片

> 提交：`c5cc59a` —— `.commit/c64527f-ondemand-block-reads.md` 单文件 69 行。
> 对应需求：`c64527f` 落码时按旧习惯没留文，按 `f66dee1` 新规矩回头补卡。

## 为什么做

`c64527f` 是读路径的关键手术：`open` 只验 footer/filter/index，点查经块索引二分、最多解两块进两槽 scratch 环，`Iterator`/压缩/校验走 `ensureEntries` 一次解完。不补卡，三个月后只看 diff 会误以为“加了个缓存”，看不出“点查不再为整表买单”这个账本变化——bloom 拦掉的表白花钱解码、大表点查吃整表内存，这两笔账只在手记里算过。

## 方案是怎么选出来的

1. **不补（毙）**——省半小时，丢的是“为什么毙掉解码块缓存、为什么字段改名当编译器用”两段决策；后人想加块缓存时无据可查，必重踩。
2. **往 `docs/04` 里加一节（毙）**——`docs/04-SSTable-压缩饼干.md` 是用户视角的“表长什么样”，设计视角的“全量流式为什么毙、两槽环为什么是两槽”塞进去会撑破它。
3. **按新规矩在 `.commit/` 补独立一篇（采用）**——码是 `c64527f` 的，卡是 `c5cc59a` 的，头部首行即声明对应关系（`.commit/c64527f-ondemand-block-reads.md:1`），查账时两分钟对上。

## 关键机制

- **卡片即快照**：比喻是补办出生证——人（代码）已出生，证（手记）后补，但出生时间写人那天（`c64527f`），办证时间写证那天（`c5cc59a`），不混淆。
- **内容三锚点**：块索引即路标（`src/sstable.zig` 的 index 条目“块末键→句柄”）、借用契约不变（`Chain` 同步消费）、`entries`→`all_entries` 改名当编译器用——三处都是 `c64527f` diff 里逐行可对的。
- **对等性测试是文眼**：双 reader（强制 eager 当 oracle）× 9 快照 × 12 探针键，`getChain` + `isShadowed` 逐项相等；点查前后 `entries_loaded` 为假——行为零变化是整篇的定盘星。

## 过程中抓到的 bug

补卡过程零代码改动，无新 bug。记录的是 `c64527f` 当时抓到的五只（卡片原文第 4 节）：scratch 驱逐双重释放、`terminated` 后死代码、`toOwnedSlice` 后双 errdefer、测试数据违序（40 版本 seq 升序被 `assert(有序)` 拍死）、旧单测断言 open 即全解——补卡时逐条核对 diff，未增删。

## 验证矩阵

- 文件存在性：`.commit/c64527f-ondemand-block-reads.md` 69 行，六节齐全，头部 `> 提交：c64527f`。
- 内容可对账：卡片所列 `ensureEntries` 十处路由、`stats()` 改 fallible、`Iterator` 改 fallible，均可在 `git show c64527f --stat` 的 5 文件（`README`、`docs/04`、`db.zig`、`hostile_test.zig`、`sstable.zig`）中对上。
- 全量回归：本提交不碰代码，`build test` 结论沿用 `c64527f` 的 234 pass + 双链绿 + ReleaseSafe 绿。

## 诚实声明

- 补卡非亲历记录：决策细节来自 `c64527f` diff 反推，部分“当时怎么想”只能写准大方向，逐字心理活动已不可考——卡中凡推断处应读作重建而非笔录。
- 解码块不缓存的债仍在：热点 key 重复点查重复解块，`BlockCache` 改键 `(file, offset)` 是下一步，补卡不解决，只负责把“没做”写清楚。
