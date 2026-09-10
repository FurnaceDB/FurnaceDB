# 白手起家：一次性摆出 LSM 整桌宴席

> 提交：`68f5aed` —— `src/db.zig`（2811行）、`src/sstable.zig`、`src/wal.zig`、`src/memtable.zig`、`src/skiplist.zig` 等28文件8628行全栈新增。
> 对应需求：从零立住 Pebble 移植基座，先有能跑、能测、能崩后恢复的完整引擎，再谈优化。

## 为什么做

没有基座，后面一切无从谈起。这个仓库要的是“真 LSM”，不是 KV demo：内存有版本链、磁盘有分层、中间有 WAL 和 manifest 串起来，崩了能从日志爬回来。如果只先写个 HashMap 顶着，后续 compaction、快照、range-del 都会因为 key 编码假设不同而推倒重来。所以第一锤就把 `batch/blob/comparer/compression/db/events/filecache/filenames/iterator/keys/keyspan/lz4/manifest/memtable/metamorphic/skiplist/snappy/sstable/util/vfs/wal` 全摆上来，宁可一次写大，也要把 internal-key、seq、文件命名、目录布局这些全局契约先焊死。不做的话，每个后续提交都会在“我以为 key 是这样存的”上反复横跳。

## 方案是怎么选出来的

1. **先搭最小 KV 再渐进长成 LSM（毙）**——看起来步子小，但 internal-key 的 trailer、seq 可见性、墓碑语义一旦定错，memtable、SST、iterator 三处全得返工。一句话：地基错了，装修越漂亮拆得越贵。
2. **复用 RocksDB/Pebble 文件格式求互通（毙）**——要兼容它们的 SST/WAL/MANIFEST 编码，等于把 Go/C++ 的历史包袱全背过来，Zig 侧还要写两套解析。一句话：互通是伪需求，先保证自家闭环正确。
3. **只移植存储，不管测试和 CLI（毙）**——没有 `metamorphic.zig` 的确定性种子对抗和 `main.zig` 的 put/get/scan 手感，正确性只能靠肉眼。一句话：没有裁判的球场，进球不算数。
4. **全栈一次落盘（采用）**——自研格式、Zig-modern 风格（显式 allocator、unmanaged 集合、`std.Io`）、库+CLI+变异测试一次配齐。贵在首 commit 巨大，便宜在契约从第一天就统一。

## 关键机制

比喻：这像开餐馆第一天就把“前厅、后厨、仓库、账本、消防通道”全画好。客人（`DB`）只管点菜，点菜单（`Batch`）进后厨先抄一份进小黑板（WAL），再上磁吸墙（memtable/skiplist），墙满了就装箱进冷库（flush 成 SST），冷库管理员（manifest/version）记账，服务员（iterator）按快照上菜。

代码位置（当前 HEAD 近似行）：

- 写链入口 `src/db.zig:222` 的 `DB.open` 负责建目录、载 manifest、重放 WAL；`src/db.zig:648` 的 `applyWithOptions` 是 batch 提交唯一漏斗，分配 seq、写 WAL、进 memtable 三步走。
- 内存层 `src/skiplist.zig:100` 的 `put` 存 internal 全序版本，`src/memtable.zig:56` 的 `put` 按 kind 决定 tombstone 是否带值，`src/memtable.zig:100` 的 `getChain` 组装版本链。
- 日志层 `src/wal.zig:67` 的 `addRecord` 做 32KB 分块 CRC 帧，`src/batch.zig:259`/`src/batch.zig:334` 的 `encode`/`decode` 是 WAL 里 batch 的序列化。
- 表层 `src/sstable.zig:271` 的 `TableBuilder.add` 要求 internal 有序追加，`src/sstable.zig:336` 的 `finish` 封 filter/index/footer，`src/sstable.zig:476` 的 `TableReader.open` 接管文件字节并解码。
- 读链 `src/db.zig:909` 的 `getAt` 走 mem→SST 合并并解 merge 链，`src/db.zig:1118` 的 `newIter` 构造 detached 快照迭代器，对抗模型在 `src/metamorphic.zig:254` 的 `runSeed`。

## 过程中抓到的 bug

本提交信息未明示具体 bug，推断为主：首 commit 的 `git show` 只有“first commit”一句话，没有记录试错过程。从代码形状反推，最可能踩过的三类坑是 internal 序（同 user 要 seq 降序，builder 里 `assert` 极易被升序测试数据触发）、WAL 截断容忍（`readFileRecords` 必须 `catch continue` 跳过 torn tail 而不是全库报错）、以及 `toOwnedSlice` 后双 `errdefer` 的 Zig 经典所有权坑。但这只是按本仓后续提交常见形状的推断，见诚实声明。

## 验证矩阵

- 提交内自带证据：README 写明 `zig build test # unit tests (99 tests, leak-checked)`，即首轮就有近百用例且跑 allocator 泄漏检查。
- `src/root.zig` 聚合所有模块的 `test` 块 + `public API smoke`（open→set→get），保证“库能被引用且基本链路是通的”。
- `src/metamorphic.zig` 的种子 runner（后来看是 12345/999 等）从第一天就提供“模型 vs 真库”对抗，这是后续所有重构敢动手的安全网。
- 本提交信息未明示双工具链/ReleaseSafe/脏水轮数，推断当时只在本地 Zig 0.16 跑通 `build test`，未做后来的种子扫荡矩阵。

## 诚实声明

- 文件格式是原创的（SST magic/footer、WAL batch 编码、MANIFEST 快照），与 Pebble/RocksDB 文件**不互通**，README 后来专门立了“honest deltas”强调这点。
- 单线程同步引擎：无并发 compaction、无异步 flush、无按需读块（首版 SST 是 eager 全解），`BlockCache` 首版语义也只是缓存原始表字节。
- 合并语义是固定的逗号拼接，没有可插拔 `Merger`；`main.zig` 只是薄 CLI。
- bug 一节多为推断：首 commit 没有留下试错记录，若要补实，需有人重放当时构建日志；本篇不虚构具体堆栈。
