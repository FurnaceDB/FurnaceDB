# 数据结构地图：22 种结构的索引与路线

> 给学数据结构 / 数据库的学生：每篇独立可读，中文写作，ASCII 图 + 表格。行号漂移时以符号名为准，不编造（核实方式：`git show <hash> --stat` + 搜符号名）。

## 地图总表

| # | 篇 | 解决什么 | 复杂度 | 源码 | 对应 commit | 先读哪篇 |
|---|---|---|---|---|---|---|
| 1 | [跳表](skiplist.md) | 内存有序+多版本+范围扫 | 期望 O(log n) | `src/kv/skiplist.zig: max_height/Node/SkipList`（默认后端；可选 rbtree） | `68f5aed, 7a4bcbe` | 第 1 批 |
| 2 | [内部键](internal-key.md) | 全序+MVCC 可见性 | O(key) 比较 | `src/kv/keys.zig: SequenceNum/Kind/InternalKey/Chain` | `68f5aed, f74f507` | 第 1 批（最先） |
| 3 | [内存表](memtable.md) | 攒写+版本链折叠 | 写 O(log n) | `src/kv/memtable.zig: MemTable/getChain`（store 可选后端 rbtree） | `68f5aed, 014ab8d, 1626c68` | 第 1 批 |
| 4 | [红黑树](rbtree.md) | 内存有序的最坏 O(log n) 备选 | 最坏 O(log n) | `src/kv/rbtree.zig: RBTree/put/checkInvariants` | `1626c68` | 随内存表 |
| 5 | [SSTable](sstable.md) | 有序持久+压缩+目录 | 点查 O(log 块) | `src/kv/sstable.zig: TableBuilder/TableReader/BlockHandle` | `68f5aed, 104d6f2, c64527f, 5e1dbca` | 第 2 批 |
| 6 | [布隆过滤器](bloom-filter.md) | 跳过整文件 | O(7) | `src/kv/sstable.zig: filter_bytes/filter_probes` + `src/kv/util.zig: BloomFilter` | `870ba01, c64527f` | 随 SSTable |
| 7 | [块缓存+文件缓存](block-cache.md) | 拿空间换 I/O | 命中 O(1) | `src/kv/util.zig: BlockCache` + `src/kv/filecache.zig: FileCache` | `e4c6e03, 870ba01, c64527f` | 随 SSTable |
| 8 | [WAL](wal.md) | 掉电重放 | 写 O(payload) | `src/kv/wal.zig: WalWriter/readRecords` | `68f5aed, 870ba01, 4db914b, f74f507` | 第 2 批 |
| 9 | [Manifest](manifest.md) | 7 层版本集+原子换图 | 定位 O(文件数) | `src/kv/manifest.zig: FileMeta/Version` | `ab92fea, f74f507` | 第 2 批 |
| 10 | [合并迭代器](merging-iterator.md) | 多路归并+快照+煮锅 | 构造 O(n log n) | `src/kv/iterator.zig: DBIterator/IterOptions` + `src/kv/merger.zig: Merger` | `e4c6e03, 870ba01, c8c1320, 9130462, 014ab8d` | 第 3 批 |
| 11 | [写批](batch.md) | 原子提交组 | O(ops log n) | `src/kv/batch.zig: Batch` + `DB.apply` | `e4c6e03, ab92fea` | 第 3 批 |
| 12 | [Blob](blob.md) | 大值分离+GC | 读写 O(val) | `src/kv/blob.zig: BlobHandle/handle_len=44` | `e4c6e03, 870ba01, 8b69c1e, 4db914b` | 第 3 批 |
| 13 | [Raft 日志](raft-log.md) | 选主复制提交 + 成员变更 + 客户端去重 | 消息 O(n)；conf 条目 O(1)；去重查表 O(1) | `src/raft/raft_log.zig: RaftLog` + `src/raft/raft_node.zig: Node` | `6dddbe5, dcdba66, f74f507, fba38b9, 62ab5c5, 3b8f473, ca2d80d` | 第 4 批 |
| 14 | [复制状态](replication.md) | 角色回执延迟故障转移 + 代际围栏 | 写 O(n) 消息；围栏 O(1) | `src/replication/replication.zig: Replication/Receipt` + `chain/primary_backup/repl_core`（`Op.epoch`） | `680e19e, aab5739, 998307f, dd23013` | 随 Raft |
| 15 | [MVCC 事务](mvcc-txn.md) | 快照隔离+UNIQUE 索引 | 提交 O(写集 log n) | `src/txn/txn.zig: Txn/Savepoint/SeenSchema` | `ab7f6f0, a355461, 8b69c1e, 9308f35` | 第 4 批 |
| 16 | [一致性哈希环](ring.md) | 格号→主人；搬家三段式 | 查格 O(1)；搬家 O(P) | `src/replication/ring.zig:Ring/Move/HandoffBatch` + `hints.zig:Hint` | `c6d50a5, fb06d06, db978fd` | 随 Raft |
| 17 | [向量索引](vector-index.md) | 指纹分堆+近似查找 | 查询 O(候选×dims) | `src/vec/vec_codec.zig: encode/Decoded/Metric` + `src/vec/vec_index.zig: train/nearestLists` | `d3e9d10, 55a3dbe, 9b26bae, 53bc324` | 第 5 批 |
| 18 | [二级索引](secondary-index.md) | 等值直达+唯一占位 | 点查 O(log n)；维护 O(索引数) | `src/sql/sql_exec.zig: claimUnique/checkUniquePending` + `src/sql/sql_value.zig: IndexDef` | `9308f35` | 第 4 批 |
| 19 | [区间跨度](keyspan.md) | 区间删+区间键 | 覆盖查 O(n)；提交 O(span) | `src/kv/keyspan.zig: RangeDel/RangeKey/RangeDelStore` + `src/kv/batch.zig: RangeDelOp` | `e4c6e03` | 第 3 批 |
| 20 | [块属性与比较器](blockprop.md) | 整表剪枝+可插拔键序 | 剪枝 O(1)；比较 O(key) | `src/kv/blockprop.zig: TableProperties/PrefixFilter` + `src/kv/comparer.zig: Comparer` | `e4c6e03, 870ba01` | 第 2 批 |
| 21 | [Raft 持久化](raft-persist.md) | 任期投票+日志快照+去重表+发送队列 | 写 O(payload)；去重 O(1)；队列 O(1) | `src/raft/raft_persist.zig: HardState/Snapshot` + `src/raft/raft_node.zig: dedupBegin` + `src/raft/raft_net.zig: SendQueue` | `6dddbe5, fba38b9, 984b230, ca2d80d` | 随 Raft |
| 22 | [存储缝合层](storage-seam.md) | VFS+文件名+配置事件+窄接口分页 | 分页 O(页)；查表 O(1) | `src/kv/vfs.zig: VFS` + `src/kv/filenames.zig: FileType` + `src/kv/options.zig: Options` + `src/kv/kv.zig: KvStore/scanPage` | `68f5aed, 5e6ecd3, c6d50a5` | 第 1 批 |

## 3 条学习路线

**路线 A——应试速通（2 小时）**：内部键 → 跳表 → 内存表（红黑树选读）→ SSTable → WAL。每篇只看 §1/§3/§7，做 §7 自测；最后跑 `docs/17 Lab1+Lab2`。产出：能画 put/get 全路径、能背复杂度表。

**路线 B——数据库进阶（1 周）**：A + Manifest → 合并迭代器 → 写批 → Blob → 布隆/缓存 → 区间跨度 → 块属性与比较器 → 二级索引 → 存储缝合层。每篇加看 §4 源码 + §6 实验；对照 `docs/01–08` 故事版；跑 `Lab3` 量压缩比与缓存命中。产出：能讲清 flush/compaction/GC/剪枝，能调 `block_cache_capacity`，能画索引维护与区间覆盖路径。

**路线 C——分布式扩展（2 周）**：B + Raft 日志 → Raft 持久化 → 复制状态 → 一致性哈希环 → MVCC 事务 → 向量索引。每篇重点 §2（不用会怎样）+ §5 演进链；跑 `Lab4`（杀主/分区/重选）+ 双句柄隔离实验 + `vecbench` 召回矩阵；读 `docs/09/13/18/19/22/24`。产出：能手推 failover，能解释 commit/apply、Receipt、WriteConflict，能讲清 IVF 只丢召回不丢正确。

## 阅读约定

- 引用格式 `src/xx.zig: 符号名`，行号仅作路标，漂移后以符号名为准。
- 比喻与代码冲突时删比喻（`docs/README` 约定）。
- 每篇 8 节固定结构：比喻 → 为什么 → 长相 → 源码 → 演进 → 动手 → 自测 → 误区。
- 核实命令：`git show <hash> --stat` 看改了哪几个文件；搜符号名定位实现；`zig test src/root.zig --test-filter "<词>"` 跑对应单测。
