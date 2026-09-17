# 并行 Subcompaction：设计与编码手记

> 对应改动：`src/kv/db.zig`（`BuiltFile`＋`buildChunkFiles`＋`publishBuiltFiles`
> 三权分立，`PartitionSlot`＋`buildPartitionJob`＋`emitParallel`）、
> `src/kv/options.zig`（`subcompaction_concurrency` 语义修正）。
> 验证：161/161，含与 leveled 的等价测试、多 worker×多文件规模测试、
> metamorphic 777 种子（universal＋并行压缩对照模型）。

## 设计者视角：先有边界，再有并行

Pebble 的 subcompaction 之所以能并行，是因为它先解决了一个更难的问题：
**输出文件必须互不交叠**。我们的实现把这句话翻译成一条铁律——分块只许
切在 user 边界上（`chunkBounds` 遇到同 user 就向前滑），于是每个 chunk
天然是一座孤岛：独立的 builder、独立的滚动、独立的文件。孤岛之间没有
共享状态，并行才是安全的；否则就是给数据竞争搭舞台。

第二条铁律是**发表必须串行有序**。文件号分配、落盘、fsync、Verify、
`version.addFile` 全留在主线程按 chunk 顺序执行。并行只发生在最纯的
CPU 部分（压缩＋编码＋CRC），I/O 与元数据依旧单线程排队。这意味着：
同样的输入，无论多少线程、无论谁先谁后，落盘的文件集合与版本号分配
完全一致——**输出与串行路径字节等价**，等价测试才有意义。

第三条是**分配器即线程边界**。每个 worker 自带一个
`ArenaAllocator(page_allocator)`，所有临时内存死在里面；主线程只认
`publish` 时 dup 出来的三份小数据（bounds、字节已落盘）。两个分配器
永不交叉——这是本轮最关键的不变量，下文细说。

## 编码者视角：三个坑都是分配器归属问题

**1. `publishBuiltFiles` 的释放器参数化。** 串行路径的 buffer 属于主分配
器，并行路径的属于 arena。第一次合龙时我让 publish 一律用主分配器释放，
SafeAllocator 当场 panic：`free of invalid memory`——它恰恰证明了
fail-fast 分配器的价值。修法是把“用谁释放”变成参数：串行传主分配器，
并行传 null（arena 在函数级 `defer` 里统一回收，FileMeta 早已 dupe，
字节早已落盘）。

**2. 单一 owner 原则。** 中间版本里 worker `defer arena.deinit()`、主线程
又逐个 `deinit`，double-free  pre-destined。最终定稿：arena 的生杀只在
一处——`emitParallel` 尾部的函数级 `defer`，覆盖成功、worker 报错、
publish 中途失败全部路径。worker 只管把活干完、把错记在 `slot.err`。

**3. 指针稳定性。** 任务参数是指向 slot 的指针，而 slots 存在
`ArrayList` 里——spawn 过程中一旦扩容，指针全废。所以先
`ensureTotalCapacity` 再逐个 `appendAssumeCapacity`，最后统一 spawn。
`std.debug.assert(slots.items.len == nchunks)` 留作哨兵。

## 遗留与后续

- 错误语义与串行一致：worker 报错先于任何发表返回，version 不动；
  publish 中途失败则保留已发表文件（与旧 inline 行为相同）。
- `subcompaction_concurrency` 默认仍为 1（行为零变化），`compact()` 与
  `compactLevelRange` 按配置自动选择并行；metamorphic 777 种子常开 4 路。
- 真正的 NUMA/线程池调优（worker 数上限、与前台读写抢线程）是下一步，
  不在本轮。
