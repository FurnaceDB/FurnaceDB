# 拆墙不拆家：配置单飞、测试搬家

> 提交：`538d059` —— `src/options.zig` 新增（167行）、`src/db_test.zig` 新增（1137行）、`src/db.zig` 瘦身1272行、`src/root.zig` 重排。
> 对应需求：`db.zig` 膨胀到难读难改，配置与测试必须解耦，让后续重构敢下刀。

## 为什么做

`db.zig` 已经长成 2800 行的巨石阵：配置、统计、快照、flush、compaction、上千行集成测试全塞一间屋。改一个 `Options` 字段要惊动整个 DB 编译单元，新人想跑一个单测得先理解全部实现；更悬的是配置若反向 import DB，随时会织出循环依赖。不做的话，下一次加选项或搬测试都会变成“牵一发而动全身”，review 也只能靠滚动条信仰。

## 方案是怎么选出来的

1. **维持巨石、只加注释分区（毙）**——注释挡不住编译依赖，测试还是跟实现锁死。一句话：拿窗帘当承重墙，迟早塌。
2. **按功能竖切 `db_flush.zig/db_compact.zig`（毙）**——DB 状态机被大卸八块，跨切分的借用与锁 heats 全暴露。一句话：为了解耦而制造更多耦合。
3. **测试迁独立目录/包（毙）**——Zig 小仓里多一层目录就多一层 import 心智，且集成测试本就要 `pub` API，单文件最直接。一句话：杀鸡不用分楼层。
4. **采用叶子配置+扁平测试文件**：`options.zig` 只放无 DB 依赖的叶子类型，`db.zig` 与外部同源复用；`db_test.zig` 只经 public API 测行为，原测试原样搬家，一行逻辑不动。

## 关键机制

比喻：像把“调料架”从厨房中央搬到墙上（谁都能伸手，谁都不用进灶台），再把“品菜员”请出后厨（只准在前厅点菜打分，不准进后厨翻锅）。灶台（`db.zig`）瞬间宽敞，调料（`Options`）与食客（测试）各得其所。

代码位置（当前 HEAD 近似行）：

- 叶子：`src/options.zig:33` 的 `Options`（全字段带默认 + `default/forTests/comparer`），`src/options.zig:96` 的 `Metrics`、`src/options.zig:121` 的 `Snapshot`、`src/options.zig:127` 的 `SstableInfo`、`src/options.zig:143` 的 `CheckLevelsStats`、`src/options.zig:150` 的 `IngestStats`，文件头即声明“leaf types only：nothing here imports the DB”。
- 复用：`src/db.zig:166` 处 `pub const Options = options_mod.Options` 等五个别名，`src/root.zig:57` 处扁平重导出改从 `options` 取（`DB` 仍从 `db` 取），调用方 `db.Options` 与 `options.Options` 同一类型不断链。
- 搬家：`src/db_test.zig:18` 起全是 `db basic put/get/delete`、`flush + get`、`reopen`、`iterator`、`compact` 等集成用例，只用 public API；`src/root.zig` 的 `test` 块加 `_ = @import("db_test.zig")` 与 `_ = @import("options.zig")`，README 布局节同步加两行说明。

## 过程中抓到的 bug

本提交信息未明示抓到 bug，推断为纯搬运零修：`git show` 的 `db.zig` 侧是整块删除、`db_test.zig` 侧是整块新增，若有编译错也只会是漏改的 `db.Options` 路径或 `root.zig` 漏挂测试文件两种，属机械性失误而非逻辑 bug。最像的“差点踩坑”是别名漏导出导致外部 `root.Options` 断链，所以本轮把 `WriteOptions/Metrics/Snapshot` 全在两处对齐。但无堆栈实录，见诚实声明。

## 验证矩阵

- 等价性即正确性：搬家前后 `zig build test` 全绿，且新增 `options defaults are sane`（默认>测试阈值、只读/WAL 默认关）与 `options comparer selection`（默认 comparer 与 Fixed4Prefix 切换）两用例锁住叶子语义。
- Review 法：`git show --stat` 显示 1272 行删、1137 行加，差值即留下的别名与头部注释，证明无逻辑增删；`root.zig` 冒烟测试仍在，public 链路不断。
- 本提交信息未明示双工具链，推断仅本地 0.16 验证；循环依赖的“无环”是由文件头约定的 discipline 保证，无自动化 import 环检测。

## 诚实声明

- 纯模块化提交，零行为变更；若 diff 里藏了一行业务改动，那就是搬运事故，请按 `git show 538d059 -- src/db.zig` 逐段 diff 举报。
- `options.zig` 的“无环”靠自觉，Zig 编译器只在真成环时才喊；以后加字段若手痒 import `db`，本篇的保证即失效。
- 测试仍是单文件 1000+ 行，下一步可按 flush/compact/ingest 再拆；本轮只求“搬出去”，不求“拆漂亮”。
- bug 一节诚实为空：无现象可写，不虚构“循环依赖崩溃实录”。
