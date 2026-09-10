# 算法手册：14 种算法一法一卡

> 提交：`90abf60` —— `.algorithms/` 新增 15 篇（14 种算法/机制 + `README.md` 地图）。
> 对应需求：结构手册（`ae13e16`）回答“是什么”，本手册回答“怎么做”——读写路径、压缩、Raft、混沌、事务 14 条机制各立一篇。

## 为什么做

只讲结构不讲算法，学生还是动不了手：知道 SSTable 长什么样，不等于会点查（块索引二分+两槽 scratch 环）；知道 Raft 日志字段，不等于会推选主复制。35 个 commit 里真正的算法增量（并行子压缩、按需读块、dlopen zstd、quorum 修、混沌三阶段、first-committer-wins、TCP 编解码）需要按“输入→步骤→代价→源码→演进→实验”重讲一遍——这正是本手册的 14 篇。

## 方案是怎么选出来的

1. **与结构手册合一篇（毙）**——结构 14 + 算法 14 共 28 篇塞一目录，`README` 地图会变成 28 行大表，应试/进阶/分布式三条路线没法画；且“是什么”和“怎么做”混排，读者定位慢一倍。
2. **按 commit 顺序写算法史（毙）**——那是 `.commit/` 已经做完的事；算法学习要按依赖排序（先 LSM 路径，再 WAL/CRC/编码，最后 Raft/复制/事务），不是按时间排序。
3. **独立 `.algorithms/` + 输入输出表头（采用）**——与 `.data-structures/` 对仗；`README.md` 地图表以“输入→输出/复杂度/源码/commit”五列组织，另标 8 道必会面试题（LSM 路径、压缩、编码、CRC、Raft、混沌、SI、WAL 恢复）。

## 关键机制

- **8 节锁格式**：比喻 → 为什么（不做会怎样+commit）→ 怎么做（步骤+ASCII 流程图+代价表）→ 源码（符号名，grep 核实）→ 演进（3–8 个 commit）→ 动手玩（`zig test`/`TEST_SEED`/CLI 三选）→ 自测 → 误区扩展。
- **14 法对 commit 主线**：`lsm-path`（`68f5aed`）、`compaction`（`e4c6e03`+`723bf33`）、`wal-recovery`（`f74f507`+`4db914b`+`crash-loop.sh`）、`ondemand-read`（`c64527f` 9 快照×12 探针对等）、`prefix-coding`（`104d6f2` varint 修）、`compression`（`5e1dbca` 五函数 dlopen+1GB 封顶）、`crc`（三铁律）、`raft`/`chaos`/`hostile`（`6dddbe5`/`d5c22dd`/`104d6f2`）、`replication-protocols`（`680e19e`/`998307f` 先验活再记账）、`tcp-codec`（`1caac21` 64MB 封顶+自拨号唤醒）、`txn-si`（`ab7f6f0`/`a355461`/`8b69c1e`）、`sql`（`496680d` 三段式+`9308f35` 前缀 planner）。
- **实验可跑**：每篇动手玩引用真实入口（`src/raft_cluster.zig`、`hostile_test.zig`、`crash-loop.sh`、`TEST_SEED=1..6`），不编造命令。

## 过程中抓到的 bug

无代码 bug。核对时发现一处易错引用并已在正文中纠正：布隆实现在 `util.zig: BloomFilter`（`initForKeys`），而读取侧 `mayContain`/`mayContainPrefix` 在 `sstable.zig:660/888`——手册按“建”和“用”分开引用，避免读者搜错文件。

## 验证矩阵

- 数量：15 文件，正文每篇 8 节；`README.md` 14 行地图 + 三条路线（单机/分布式/质量）+ ★面试题 8 个。
- 抽查：`raft.md` 演进链 6 个 hash 与 `git log` 一致；`tcp-codec.md` 的 64MB 封顶、自拨号唤醒与 `.commit/1caac21` 卡片一致；`txn-si.md` 与 `a355461` 卡片（冲突索引+GC）一致。
- 零代码触及：纯文档提交，不跑 `build test`。

## 诚实声明

- 算法代价多为量级（如压缩“Snappy 快/Zstd 瘪”），精确数字以 `Lab3` 实测为准；混沌耗时“秒~分钟”取决于种子与机器。
- 演进链非穷举，全史用 `git log --oneline -- <文件>` 自查。
- 本篇即 `90abf60` 的卡；目录英文命名与结构手册同理。
