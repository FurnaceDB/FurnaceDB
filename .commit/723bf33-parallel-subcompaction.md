# 孤岛并行、有序发表：压缩终于用上多核

> 提交：`723bf33` —— `src/db.zig` 拆 `buildChunkFiles`/`publishBuiltFiles`/
> `emitParallel`（`Io.Group` 工人池），`RaftMetrics` 计数器+
> `Cluster.raftMetrics`，新增 `docs/parallel-subcompaction.md`，
> metamorphic 增 777 种子。
> 对应需求：大压缩单线程封顶（CPU 编码是瓶颈），以及 Raft 运行态“黑盒”
> （此前无任何计数器，README 称 single-threaded 处同步改述）。

## 为什么做

压缩是“读全量、算全量、写全量”的重活，其中编码+压缩+CRC 纯 CPU，
却被单线程串行拖着；机器多核全闲，延迟只跟主频走。另一头，Raft 跑起来
后只能看 log 猜：选了几次主、发了多少心跳、apply 卡在哪，全靠 printf
考古。不做会怎样：大表压缩长期独占主线程（前台读写一起抖），Raft 断言
只能写“最终状态对”，写不出“过程健康”。

## 方案是怎么选出来的

1. **compaction 全流程多线程（含 I/O 与版本编辑）（毙）**——文件号分配、
   落盘顺序、版本安装全是共享可变状态，并行即数据竞争，一句话：把最不
   该并行的部分并行了。
2. **rayon 式全局线程池（毙）**——引入外部池与 Zig `Io` 模型打架，NUMA
   调优更无从谈起，一句话：生态不对付，用 `std.Io.Group` 就地取材。
3. **只并行纯 CPU 段、发表串行有序（采用）**——chunk 构建（builder+滚动+
   CRC）无共享可并行；文件号/I/O/fsync/Verify/`addFile` 留主线程按 chunk
   序发表。同输入无论几线程输出字节等价，等价测试才有意义。
4. **metrics 另起轻量计数器（采用）**——`RaftMetrics` 九个 u64 累加，
   `addInto` 聚合活节点（killed 节点份额带走，断言只用下界），不碰持久化。

## 关键机制

比喻：印书作坊。以前一个师傅从排版干到装订（串行）；现在ified：切纸只许
沿章节边界切（`chunkBounds` 遇同 user 向前滑，孤岛无共享），四个徒弟各领
一叠只管印刷（arena 分配器，老死不相往来），师傅最后按页码装订
（`publishBuiltFiles` 有序发表）。谁先印完不影响成品页序。

代码位置：`BuiltFile`+`buildChunkFiles`（`src/db.zig:55`，纯 CPU，
无文件号/I/O/版本编辑）；`chunkBounds`（`:139`，user 边界吸附）；
`publishBuiltFiles`（`:1896`，`free_gpa` 参数化释放器归属）；
`emitParallel`（`:1996`，先 `ensureTotalCapacity` 稳指针、单点 `defer`
收 arena、`Group.async/await`、worker 错先进 `slot.err`、发表前先查错）；
`RaftMetrics`（`src/raft_node.zig`，elections/heartbeats/appends/
snapshots/applied/reads/aborts 九项，落点分散各状态变迁）；
`Cluster.raftMetrics`（`src/raft_cluster.zig:221`，只聚活节点）；
`subcompaction_concurrency` 语义修正（`src/options.zig:63`，默认仍 1，
行为零变化）。

## 过程中抓到的 bug

1. **publish 用错释放器 panic**：串行 buffer 属主分配器、并行属 arena，
   合龙时一律用主分配器 free，SafeAllocator 当场 `free of invalid
   memory`。修法——`publishBuiltFiles` 释放器参数化，并行传 null，
   arena 由 `emitParallel` 尾部统一回收（FileMeta 早已 dupe、字节已落盘）。
2. **arena 双 owner double-free**：中间版本 worker `defer` 收、主线程又
   逐个收。修法——单一 owner：arena 生杀只在 `emitParallel` 尾部函数级
   `defer`，覆盖成功/worker 错/publish 错全路径；worker 只写 `slot.err`。
3. **slots 扩容致任务指针悬空**：任务参数是 slot 指针，spawn 中途
   `ArrayList` 扩容即全废。修法——先 `ensureTotalCapacity` 再
   `appendAssumeCapacity`，`assert(len==nchunks)` 作哨兵（详见
   `docs/parallel-subcompaction.md`）。
4. （推断）`subcompaction_concurrency` 旧注释写“sequential exec”，名实不
   符的文档 bug，本轮把注释改成“concurrently on Io workers”。

## 验证矩阵

- 新增用例（事实）：`db parallel subcompaction at scale`（2000 键混合
  set/merge/del、4 路双层压、1800 键完整+结构校验）、raftMetrics 断言
  （单节点：1 次胜选、apply≥2、read=1、心跳流动）、metamorphic 777 种子
  （universal+4 路并行对照模型，600 步）。
- 全量 161/161（据 `docs/parallel-subcompaction.md`；写作时未重跑，转引）。
- 确定性论证：发表有序+构建纯，输出与串行字节等价——等价测试是本篇的
  核心证据（推断：未亲手跑串并 diff）。

## 诚实声明

- 没做：NUMA/池上限/与前台抢线程的调优；publish 中途失败保留已发表文件
  （与旧 inline 语义相同，非原子）；worker 报错先于发表返回、version 不动。
- 妥协：metrics 重启清零（只有 term/vote/log/commit/snapshot 持久化），
  killed 节点计数带走——断言必须用下界，文档与 `raftMetrics` 注释均写明。
- 留给以后：`subcompaction_concurrency` 默认 1，线上开几路无数据支撑；
  真广域网/慢对端下的背压仍缺（raft_net 篇亦然）。
