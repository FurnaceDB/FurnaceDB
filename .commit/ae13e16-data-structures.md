# 结构手册：14 种数据结构一房一卡

> 提交：`ae13e16` —— `.data-structures/` 新增 15 篇（14 种结构 + `README.md` 地图）。
> 对应需求：35 个 commit 的精华结构散在 `src/` 与 `.commit/` 里，新人缺一张“学什么、按什么顺序学”的地图。

## 为什么做

`.commit/` 回答“每次为什么这么改”，`docs/` 回答“系统怎么用”，但没有一篇回答“跳表、内部键、SSTable、布隆、WAL、Manifest、合并迭代器、Blob、Raft 日志、MVCC 这些结构本身是什么”。学生读者要的是第三种：能独立读、不依赖提交顺序的数据结构讲义——14 种结构每种一篇，外加 `README.md` 给三条路线（应试/进阶/分布式）。

## 方案是怎么选出来的

1. **塞进 `docs/` 加编号（毙）**——`docs/` 已有 20+ 篇课程表（`00`–`23`），再加 14 篇会冲掉现有编号体系，且 docs 是“系统视角”，本手册是“结构视角”，混排两边都难查。
2. **一篇大文档全收（毙）**——14 种结构体量差十倍（跳表 300 行 vs SSTable 1200 行），大文档必头重脚轻，且无法独立可读、无法按需取阅。
3. **独立隐藏目录 + 一结构一篇 + 索引（采用）**——`.data-structures/` 与 `.commit/` 同为点前缀隐藏目录，根目录不脏；文件名英文 slug（`skiplist.md`…），内容中文；`README.md` 只做地图表和路线，不复述正文。

## 关键机制

- **8 节锁格式**：比喻 → 为什么 → 长相（字段表/ASCII 图/复杂度）→ 源码（`src/xx.zig:符号名`，grep 核实）→ commit 演进链（hash+一句话，`git show` 核实）→ 动手玩 → 自测 3 问 → 误区扩展——与 `docs/README.md` 约定（比喻与代码冲突删比喻）对齐。
- **14 种全覆盖 commit 主线**：跳表/内部键/内存表（`68f5aed`）、SSTable/布隆/缓存（`e4c6e03`、`870ba01`、`c64527f`、`5e1dbca`）、WAL/Manifest（`f74f507`、`ab92fea`）、迭代器/Batch/Blob（`c8c1320`、`014ab8d`）、Raft 日志/复制/MVCC（`6dddbe5`、`680e19e`、`998307f`、`ab7f6f0`、`9308f35`）。
- **行号策略**：历史漂移一律写符号名（如 `skiplist.zig: max_height/Node/SkipList`），`filter_bytes/filter_probes`、`restart_interval=16`、`max_height=12` 等常量经 grep 复核原文。

## 过程中抓到的 bug

无代码 bug。写作核对时确认三处引用真实存在：`util.BlockCache`（`db.zig:188` 装配）、`filecache.zig: FileCache`、`util.zig: BloomFilter`（`initForKeys`）——手册里凡写“源码在”的，都有 grep 命中；`Receipt`/`Journal` 在 `chain.zig`/`primary_backup.zig`/`repl_core.zig` 三处一致。

## 验证矩阵

- 数量：15 文件（14+1），`grep -c "^## "` 正文每篇 8 节，索引 3 节。
- 链接：`README.md` 地图表 14 行，每行“篇/复杂度/源码/commit/先读”五列可点达对应文件。
- 零代码触及：纯文档提交，无需重跑 `build test`；抽查 `skiplist.md` 自测答案与 `src/skiplist.zig: randHeight`（xorshift，`p=1/4`）一致。

## 诚实声明

- 本手册是学习重述，不是源码复刻：复杂度多为期望/量级（如跳表期望 O(log n)），精确常数以源码为准。
- commit 演进链只列关键 3–8 个提交，非穷举；想查全的用 `git log --oneline -- src/xx.zig`。
- 本篇即 `ae13e16` 的卡；英文目录名是应要求从中文改来，内容未动。
