# 十万个为什么：术语表与 FAQ

## 开场：考前小抄

> 30词一句话版+10问，背完能跟人吹牛，理解完能排查。先背再理解，理解完回来再背一遍。

## 术语表（一句话版）

| 词 | 一句话 | 源码 |
|---|---|---|
| LSM | 写先记小黑板、攒多装订进书库的结构 | `src/kv/db.zig` |
| 内部键 | 用户key + 8字节邮戳(seq+kind) | `src/kv/keys.zig:59-63` |
| seq | 56位递增版本号，越大越新 | `src/kv/keys.zig:8-14` |
| kind | SET/MERGE/DEL/RANGEDEL... 信件种类 | `src/kv/keys.zig:17-29` |
| 快照 | pin 住的 seq，只看 `<=seq` 的世界 | `src/kv/options.zig:119-122` |
| MemTable | 有序黑板（默认跳表，可换红黑树），当日订单 | `src/kv/memtable.zig` |
| MemtableBackend | MemTable 索引后端（skiplist/rbtree） | `src/kv/options.zig` |
| WAL | 小票黑匣子，先记后上菜 | `src/kv/wal.zig` |
| SSTable | 装订藏书，不可变有序 | `src/kv/sstable.zig` |
| Manifest | 楼层总图 + CURRENT 纸条 | `src/kv/manifest.zig` |
| flush | 黑板装订成 L0 新书 | `src/kv/db.zig` |
| compaction | 旧城改造，归并下沉 | `src/kv/db.zig` |
| subcompaction | 按 user 边界切孤岛并行建书 | `docs/parallel-subcompaction.md` |
| Batch | 原子打包盒 | `src/kv/batch.zig:55-72` |
| 迭代器 | 拍立得导游，detached 快照 | `src/kv/iterator.zig` |
| Merger | 配料菜谱，读时煮 | `src/kv/merger.zig:16-23` |
| Comparer | 字典，怎么排 | `src/kv/comparer.zig:7-25` |
| RangeDel | 片区拆迁令 `[start,end)` | `src/kv/keyspan.zig:11-30` |
| RangeKey | 区间键值 triple | `src/kv/keyspan.zig:36-59` |
| Blob | 大值托运，SST 只留 44B 提取牌 | `src/kv/blob.zig:10-42` |
| Raft | 三馆选馆长抄书协议 | `raft_*.zig` |
| term/index | 任期/流水号 | `src/raft/raft_types.zig` |
| commit/apply | 过半抄好/各自上架 | `src/raft/raft_log.zig:72-77` |
| ReadIndex | 问馆长“你还是馆长吗”再读 | `src/raft/raft_node.zig` |
| VFS | 文件替身（磁盘/内存） | `src/kv/vfs.zig` |
| metamorphic | 种子工作负载 vs 参考模型质检员 | `src/kv/metamorphic.zig` |

## FAQ

**Q: 和 Pebble 文件通用吗？**
A: 不通用。SST footer/magic、WAL 编码、MANIFEST 全是自创格式（README 诚实声明）。换来的是简单可读，代价是别拿 Pebble 的数据目录直接打开。

**Q: DEL 是真删吗？**
A: 不是。DEL 是盖销户章（tombstone），真删等 compaction 发现“没有快照需要它、没有更旧版要遮”才扔。`DeleteSized` 同理，多带的 size 只记 WAL advisory。

**Q: MERGE 什么时候煮？**
A: 永远读时煮（`assemble`），compaction 只搬配料。所以换 merger 立刻对历史生效。代价是热点 Merge key 每次读都煮一次 —— 太烫就手动 compact 或读缓存。

**Q: 迭代器为啥看不到新数据？**
A: 拍照语义。`newIter` 即快门，之后写入与它无关。想要新的就重拍。`setBounds` 只能收紧同理。

**Q: WAL 关了会怎样？**
A: `disable_wal` = 不要小票。重启丢未 flush 的，flush 过的不受影响。压测/可重放场景开，钱（数据）重要就别开。

**Q: 七层必须七层吗？**
A: `num_levels=7` 是 Pebble 祖传数。L0 暂存（可重叠）+ L1-6 整齐书架。改层数牵一发动全身（compaction 选文件、计分、`checkLevels`），别动。

**Q: 并行 subcompaction 安全吗？**
A: 条件安全：切在 user 边界（孤岛无共享）+ 发表串行有序（输出与串行字节等价）+ arena 隔离。默认关闭（concurrency=1），开了跑 777 种子 metamorphic 验证。

**Q: Raft 能上生产吗？**
A: 沙盘级：tick 时间 + in-process 搬运，无真网、无成员变更、无 pre-vote/租约、快照无分片。学 Raft/测状态机绝佳，直连生产先补 transport + 时钟 + 快照分片。

**Q: zig-modern 到底指啥？**
A: 显式分配器（谁分配谁释放）+ unmanaged 集合（`.empty` + 显式 alloc）+ `std.Io` 传参（可测/可替）+ Juicy Main + 无全局状态。`zig build test` 泄漏即失败是门禁。

**Q: 从哪开始读代码？**
A: 新人：`root.zig` → `keys` → `skiplist/rbtree/memtable` → `wal` → `sstable` → `manifest` → `batch/iterator` → `db`（对照 00 号总览图）。
调 compaction：`src/kv/db.zig:buildChunkFiles/publishBuiltFiles/emitParallel` + 并行文档。
调 Raft：`src/raft/raft_node.zig` 头注释 → `raft_log` 单测 → `raft_cluster` 剧本。
