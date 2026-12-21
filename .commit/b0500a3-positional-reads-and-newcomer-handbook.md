# 给新人的一张完整地图，以及把旧文档里的“光标时代”改掉

> 提交：`b0500a3` —— 新增 `docs/25-新人图解-数据结构与算法全景.md`（707 行）；
> 更新 `docs/README.md`、根 `README.md`、`.algorithms/README.md`、
> `.algorithms/ondemand-read.md`、`.data-structures/README.md`、
> `.data-structures/sstable.md`。

## 为什么做

用户希望后续优化通过 PR 提交，并带上“生动形象、方便新人理解、非常详细完整的数据
结构和算法说明”。前一轮已经把 `.algorithms/`（18 篇 + 地图）和
`.data-structures/`（22 篇 + 地图）整体翻译成 Rust 版，但新人第一次进门仍会撞到三堵墙：

1. **入口太散**：42 篇精讲各自独立可读，却缺少一条“15 分钟先看懂全局、2 小时上手、
   一周顺着源码读”的统一导览；新读者不知道该从 `keys.rs` 还是 `raft` 开始。
2. **旧 `docs/` 是历史 Zig 课程**：里面是 `zig build`/`src/kv/*.zig` 的案例，虽然作为
   故事/设计背景很有价值，但直接照抄命令会跑不起来，也没明确告诉新读者“现代 Rust 版
   入口在哪里”。
3. **根 README 与刚完成的 pread 优化不同步**：特性表仍写“两槽 scratch 环”，范围说明
   仍写“内存 reader 最多解两块”，而真实 Rust 实现是按需解码 + 位置读且没有 scratch
   环；`.algorithms/ondemand-read.md` 与 `.data-structures/sstable.md` 也还写着
   `Mutex<File>` 内 seek+read。

所以本次 PR 除了新增“新人图解”大手册，还把当前实现说明全链路对齐，避免新人读完
又被旧描述带偏。

## 方案是怎么选出来的

1. **只改旧 `docs/00–24` 逐篇替换命令（弃）** —— 会把历史故事改得半新半旧，且丢掉
   “指回原 Zig 设计手记”的溯源价值；旧课程的字 Zig 路径是刻意保留的历史。
2. **把 42 篇新文档合并成一篇超长文（弃）** —— 会失去按需查阅的章节入口和 `.algorithms`
   / `.data-structures` 的检索结构；新人需要的是“先读全景、再按需跳转”，而不是一个
   无法定位的巨型文件。
3. **在 docs 下新增编号 25 的独立新人图解，并给旧 docs/README 加清晰分流（采用）** ——
   `docs/25-...` 作为当前 Rust 版全局导览；`00–24` 保留为历史 Zig 故事与设计背景；
   `.algorithms/.data-structures` 仍负责逐篇深挖；`docs/README.md` 顶部说明三者关系。
4. **同步重写根 README 及相关两篇文档的 pread/scratch 描述（采用）** —— 文档必须说
   真话，不能让“两槽 scratch 环”继续流传。

## 关键机制

- **`docs/25-新人图解-数据结构与算法全景.md`（707 行）** 分八部分：
  1. §0 七层图书馆比喻 + 七 crate 岗位表 + 总装 ASCII 图；
  2. §1 “一条数据的一生”七个小故事：写入、读取、flush/compaction、崩溃恢复、
     快照隔离事务、向量检索、Raft 选主/复制/读/快照；
  3. §2 **22 个数据结构逐个拆**（内部键、keyspan、blockprop、跳表、红黑树、MemTable、
     Batch、WAL、SSTable、Bloom、缓存、Manifest、Blob、存储缝合层、合并迭代器、压缩
     FileRoller、二级索引、MVCC 事务、向量索引、Raft 日志、Raft 持久化、复制与 Ring）：
     每个都有生活原型、格式/图/表、Rust 源码锚点、复杂度、易错点与精讲链接；
  4. §3 **18 条算法/机制速查卡** + 8 个必须能白板讲清的核心算法伪代码/流程（LSM、
     WAL 恢复、CRC、前缀编码、流式归并 GC、Raft 提交读、SI 提交、Top-K/IVF）；
  5. §4 五天源码阅读路线、10 个 Rust 术语小抄、排障五步法；
  6. §5 可直接复制的完整实验：构建/测试、CLI KV 一生、crash-loop、SQL/事务/向量、
     种子矩阵；
  7. §6 12 道带 `<details>` 折叠答案的自测题；
  8. §7 新人十大误区 + §8 按场景分类的延伸阅读索引（全部相对链接可点）。
- **当前实现同步**：
  - 根 `README.md` 把“两槽 scratch 环”改为“按需解码 + file-backed 位置读
    `read_at`/`seek_read` + `BlockIterator`”，范围说明同步为位置读不共享光标、
    `BlockCache` 缓存原始镜像而非解码块；并加入 `docs/25` 新手指南入口与 439 个测试。
  - `.algorithms/ondemand-read.md` 更新 `TableReaderInner.file: Option<File>`、
    `read_file_range` 的 Unix/Windows/其他平台三路实现、短读/`Interrupted`/EOF 处理和
    并发测试 `file_reader_concurrent_positional_reads_are_independent`。
  - `.data-structures/sstable.md` 同步 reader 字段、位置读与 `/proc/self/fd` 重新打开
    说明（位置读后共享偏移不再构成竞态，但保留独立 open file description 路径）。
  - `.algorithms/README.md` 与 `.data-structures/README.md` 测试基线 438 → 439，
    并在顶部引导新读者先看 `docs/25`。
  - `docs/README.md` 改为“当前 Rust 新人全景 1 篇 + 历史课程/手记 30 篇”，明确旧
    `00–24` 保留 Zig 历史路径、现代路径以 `25` 和新地图为准。
- **链接与事实审计**：`docs/*.md`、`.algorithms/*.md`、`.data-structures/*.md` 与根
  README 的所有相对 `.md` 链接 0 死链；测试/命令/符号均对照源码核对（例如 Rust
  `TableReader` 无 scratch 环、`DbStore` 位于 `db.rs` 而非 `kvstore.rs`、WAL 帧头顺序
  `[masked_crc][len][type]`、SQL/向量与 Raft 新成员安全行为）。

## 过程中抓到的 bug / 文档漂移

- **根 README 的“两槽 scratch 环”与真实源码冲突**：Rust `TableReader` 从 `fbaf754` 起
  就没有 scratch 字段；旧描述会让新人误以为点查靠两槽缓存。已改根 README 与两篇相关
  精讲，并在新人指南中明确“BlockCache 缓存原始镜像、点查按需解码现块”。
- **pread 优化后的文档过期**：`ondemand-read.md`/`sstable.md` 原写 `Mutex<File>` +
  `seek+read_exact`；已改成 `Option<File>` + `read_at`/`seek_read` + 并发回归测试。
- **新人指南初稿误写“HTTP 都是标准库实现”/`DbStore` 在 `kvstore.rs`**：本仓库没有
  HTTP，且 `DbStore` 定义在 `db.rs`；已在提交前修正并复查全篇。
- **旧 docs 入口未分流**：`docs/README.md` 原本只列 Zig 课程；现已把 Rust 新人指南、
  `.algorithms/.data-structures` 地图、历史旧课分开说明，避免新人照抄旧命令。

## 验证矩阵

- 文档链接审计：根 README + docs/*.md + .algorithms/*.md + .data-structures/*.md 全部
  相对 `.md` 链接解析成功（0 死链）。
- 新人指南体量：707 行；覆盖 22 个数据结构与 18 条算法/机制索引，含 ASCII 总装图、
  七个小故事流程图、表格与 12 道折叠答案自测。
- 无代码逻辑变更；承接上一条 `94fed00` 验证：`cargo test --workspace` debug/release
  439 passed、0 failed；`FURNACE_SEED=1..6` 各 439/439；crash-loop 10/10；
  `cargo fmt`/`clippy --all-targets`/`cargo doc`（-D warnings）通过。
- 跨语言互操作脚本 `rs_interop_full.sh` 全通过（DB/SQL/SQ8/checkpoint/四种压缩）。

## 诚实声明

- `docs/00–24` 及历史 `.commit` 笔记仍保留 Zig 时代路径与命令，这是有意保留的历史
  资料；现代 Rust 入口统一为 `docs/25` 与 `.algorithms/.data-structures` 两套地图，
  `docs/README.md` 已明示。
- 新人指南是教学导览，不是形式化规范；细节以 Rust 源码与测试为准，正文不写行号，
  统一用 `crate/路径:符号` 定位。文中命令在本地验证过测试名与基本输出；如果未来测试
  重命名，需要同步更新对应命令。
- 指南提到“439 个测试”等数字是当前主线的快照，后续增删测试会自然过时；各 README 的
  数字同样如此。
- 本次没有新增第三方依赖、图片或二进制素材；所有“图”均为 Markdown 文本/ASCII 图。
