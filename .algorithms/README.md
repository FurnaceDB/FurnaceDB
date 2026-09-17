# 算法地图：14 种算法/机制索引（初学者友好）

> 中文，比喻开场、技术收尾，每篇独立可读。行号漂移时一律以符号名为准。
> 风格对齐 `docs/README.md`、`docs/00-总览-七层图书馆.md`、`.commit/README.md`。

## 地图总表（输入→输出 / 复杂度 / 源码 / 对应 commit）

| # | 篇（★=必会面试题） | 解决什么（输入→输出） | 复杂度/代价 | 核心源码（符号为准） | 关键 commit |
|---|---|---|---|---|---|
| 1 | ★ `lsm-path.md` 城市大脑 | put/get→持久有序KV；crash→前缀恢复 | 写 O(log n)+WAL；读 O(层×log)；恢复 O(WAL) | `src/kv/db.zig:DB.open/get/flush/checkLevels/buildChunkFiles/publish` + `src/kv/rbtree.zig:RBTree`（可选后端） | `68f5aed, b7ec730, e4c6e03` |
| 2 | ★ `compaction.md` 理架 | 乱层→有序层；区间→小手术 | 归并 O(n log n)；range 只付区间 | `src/kv/db.zig:compact/compactLevelRange/emitParallel/publishBuiltFiles` | `e4c6e03, 723bf33` |
| 3 | ★ `wal-recovery.md` 黑匣子 | 操作→帧+CRC；kill-9→前缀重放 | 恢复 O(WAL)；sync 一次 fsync | `src/kv/wal.zig:WalWriter.addRecord/sync/readRecords` | `f74f507, 4db914b` + `scripts/crash-loop.sh` |
| 4 | `ondemand-read.md` 懒开书 | key→块内二分；扫→ensure快道 | 点查 O(log块+log内)；内存 O(2块) | `src/kv/sstable.zig:TableReader.open/ensureEntries/scratch` | `c64527f` |
| 5 | ★ `prefix-coding.md` 省纸术 | 有序key→shared/varint | 查 O(logR+16)；`restart=16` | `src/kv/sstable.zig:restart_interval` + `src/kv/util.zig:encodeUvarint/decodeUvarint` | `104d6f2, f74f507` |
| 6 | `compression.md` 打包术 | 块→更小块 | Snappy快/LZ4中/Zstd最瘪；1GB封顶 | `src/kv/compression.zig` + `snappy/lz4/zstd.zig:encode/decode/dlopen` | `870ba01, 5e1dbca, 104d6f2` |
| 7 | ★ `crc.md` 火漆印 | 数据→masked_crc；脏→Corruption | O(n) hash，可忽略 | `src/kv/util.zig:crc32c/maskCrc/checkedSlice` | `f74f507, 1caac21` |
| 8 | ★ `raft.md` 选馆长抄书 | 命令→多数复制提交 | 写 1RTT多数派；读 ReadIndex | `src/raft/raft_node.zig:Node.tick/propose` + `src/raft/raft_cluster.zig:Cluster.tick` | `6dddbe5, dcdba66, f74f507, d5c22dd` |
| 9 | ★ `chaos.md` 导演排练 | seed+故障→收敛+metrics | 秒~分钟；seed1..6矩阵 | `src/kv/util.zig:testSeed` + `Cluster.tick/tickN` | `d5c22dd, aab5739, 104d6f2` |
| 10 | `hostile.md` 脏水 | 脏输入→Corruption（不panic） | 毫秒~秒；300轮变异 | `src/hostile_test.zig` + `decodeUvarint/open` | `104d6f2, 496680d` |
| 11 | `replication-protocols.md` 送货选型 | 写→Receipt；读分级 | 主备1主/链O(链长)/同步双确认 | `src/replication/repl_core.zig:Journal` + `chain/replication/primary_backup` | `680e19e, 998307f` + `docs/18,19` |
| 12 | `tcp-codec.md` 信封礼仪 | Envelope→u32 len+载荷 | 编解码 O(n)；64MB封顶 | `src/raft/raft_codec.zig:encode/decode` + `src/raft/raft_net.zig:NetCluster` | `1caac21, fd1e46e` |
| 13 | ★ `txn-si.md` 快照隔离 | 读写集→原子提交/abort | 冲突检查 O(写集) | `src/txn/txn.zig:Txn/savepoint` + `src/kv/db.zig:hasConflict/tryLock` | `ab7f6f0, a355461, 8b69c1e` |
| 14 | `sql.md` 三段式 | SQL串→行 | 点查 O(log n)；JOIN O(n×m) | `src/sql_lex/parse/exec.zig` | `496680d, 9308f35` + `docs/21` |

★ 必会面试题（8 个）：LSM 全路径、compaction、前缀编码、CRC、Raft、混沌方法论、SI 事务、WAL 恢复。

## 三条路线

### A. 单机引擎（第 1–2 周：数据结构+OS）

```
lsm-path → wal-recovery → crc → prefix-coding → ondemand-read → compression → compaction
```

- 产出：能画 put/get 全路径，能讲 flush/compaction 区别，能算读写放大。
- 实验：`zig build test` + `put/get/verify/compact` + `crash-loop.sh 3`。
- 对应 `docs/00,03,04,05,07,08` + Lab2/3。

### B. 分布式（第 4 周：分布式系统）

```
raft → tcp-codec → replication-protocols → chaos → wal-recovery（前缀性回看）
```

- 产出：能讲多数派/任期/ReadIndex，能选主备vs链式，能用 seed 复现分区。
- 实验：`zig test src/raft/raft_cluster.zig src/raft/raft_net.zig src/replication/chain.zig` + `TEST_SEED=1..6` 矩阵。
- 对应 `docs/09,13,18,19,23` + Lab4。

### C. 测试质量（全程：工程素养）

```
crc → hostile → chaos → wal-recovery（crash-loop）→ compaction（checkLevels）
```

- 产出：能写全偏移截断电池，能讲“未知即腐败/尾多一字节即腐败”，能用 metrics 断言收敛。
- 实验：`zig test src/hostile_test.zig src/kv/util.zig src/kv/wal.zig` + 脏包手搓。
- 对应 `docs/20,17` + 全 Lab。

## 怎么用

- 每篇 8 节固定结构：比喻→为什么→怎么做（图+表）→源码→演进→动手玩→自测→误区扩展。
- 引用格式 `src/xx.zig:符号名`，行号仅参考，漂移后以符号名检索为准；比喻与代码冲突时删比喻。
- 先走总表找“输入输出”，再按路线读 3–4 篇，最后做每篇“动手玩”与“自测 3 问”。
