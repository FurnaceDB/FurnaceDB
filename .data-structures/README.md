# 数据结构地图：23 件零件，搭起一座七层图书馆

> 新读者可先读 [`../docs/25-新人图解-数据结构与算法全景.md`](../docs/25-新人图解-数据结构与算法全景.md)，
> 再回来按下面总表查零件。这里不是“名词解释词典”，而是一张**零件装配图**：每个结构先给一个生活原型，
> 再告诉你它解决哪条瓶颈、在 Rust 源码里长什么样、怎么复现实验。建议先读本页的
> 全景图与学习路线，再按批次挑篇精读。

## 0. 三十秒全景图

```
               ┌──────────── 写入路径 ────────────┐
   key/value → │ Batch（原子包裹） → WAL（黑匣子） │ → MemTable（黑板）
               └──────────────────────────────────┘      │ 有序：跳表 / 红黑树
                                                           ▼ flush
                                     SSTable（压缩饼干书）+ Bloom + 块缓存
                                                           │
                           Manifest（七层楼层图）←── compaction（流式 FileRoller）
                                                           │
               ┌──────────── 查询路径 ────────────┐        ▼
   SQL / Vec → │ Txn（快照隔离/可选严格可串行化）→ 二级索引/区间键 │ → DBIterator（eager/lazy 双后端）
               │ 向量编码 + IVF/SQ8              │ → Merger 现场折叠 Merge 链
               └──────────────────────────────────┘
   分布式：RaftLog/Raft 持久化/复制协议/Ring（格主、搬家、hints）
   支撑件：FileCache/BlockCache、Keyspan、Blob、BlockProp、VFS、KvStore 窄接口
```

## 地图总表（23 篇：解决什么 / 复杂度 / Rust 源码 / 生活原型）

| # | 篇 | 解决什么（生活原型） | 复杂度 | 核心 Rust 源码（符号为准） | 建议批次 |
|---|---|---|---|---|---|
| 1 | [内部键](internal-key.md) | 全序 + MVCC 时间邮戳（信封邮戳） | O(key) 字节比较 | `crates/furnacedb-kv/src/keys.rs:InternalKey/SequenceNum/Kind/Chain` | 第 1 批（最先） |
| 2 | [跳表](skiplist.md) | 内存有序 + 多版本 + 范围扫描（多层点单架） | 期望 O(log n) | `crates/furnacedb-kv/src/skiplist.rs:SkipList`（默认 MemTable 后端） | 第 1 批 |
| 3 | [内存表](memtable.md) | 攒写 + 版本链折叠（前台小黑板） | 写 O(log n)；读 O(组大小) | `crates/furnacedb-kv/src/memtable.rs:MemTable`（跳表/红黑树双后端） | 第 1 批 |
| 4 | [红黑树](rbtree.md) | 内存有序的最坏 O(log n) 备选（严格调平的书架） | 最坏 O(log n) | `crates/furnacedb-kv/src/rbtree.rs:RBTree` | 随内存表 |
| 5 | [SSTable](sstable.md) | 有序只读持久文件（压缩饼干书） | 点查 O(log 块)；扫描 O(k) | `crates/furnacedb-kv/src/sstable.rs:TableBuilder`、`table_reader.rs:TableReader/BlockIterator` | 第 2 批 |
| 6 | [布隆过滤器](bloom-filter.md) | 跳过整文件（门口速查试纸） | O(探针数≈7) | `crates/furnacedb-kv/src/util.rs:BloomFilter`、`sstable.rs`/`table_reader.rs` | 随 SSTable |
| 7 | [块缓存 + 文件缓存](block-cache.md) | 空间换 I/O（手边常用书与书架抽屉） | 命中 O(1)；容量有界 | `crates/furnacedb-kv/src/util.rs:BlockCache`、`filecache.rs:FileCache` | 随 SSTable |
| 8 | [WAL](wal.md) | 掉电重放（黑匣子小票） | 写 O(payload)；恢复 O(WAL) | `crates/furnacedb-kv/src/wal.rs:WalWriter/read_records` | 第 2 批 |
| 9 | [Manifest](manifest.md) | 七层版本集 + 原子换图（楼层总图） | 定位 O(文件数) | `crates/furnacedb-kv/src/manifest.rs:Version/FileMeta/load_version` | 第 2 批 |
| 10 | [合并迭代器](merging-iterator.md) | 多路归并 + 快照 + 现场煮 Merge（传送带） | 堆调整 O(log k)；逐项 O(k log k) 构造 | `crates/furnacedb-kv/src/merge_iter.rs:MergeIter`、`lazy_iter.rs:LazyIterator`、`iterator.rs:DbIterator` | 第 3 批 |
| 11 | [写批](batch.md) | 原子提交组（打包箱） | 编码 O(ops)；应用 O(ops log n) | `crates/furnacedb-kv/src/batch.rs:Batch`、`db.rs:DB::apply` | 第 3 批 |
| 12 | [Blob](blob.md) | 大值分离 + GC（大件行李托运） | 读写 O(value) | `crates/furnacedb-kv/src/blob.rs:BlobHandle/read_blob_record_from_data` | 第 3 批 |
| 13 | [区间跨度](keyspan.md) | 区间删除 + 区间键（片区拆迁令） | 覆盖查 O(spans)；提交 O(span) | `crates/furnacedb-kv/src/keyspan.rs:RangeDelStore/RangeKeyStore` | 第 3 批 |
| 14 | [块属性与比较器](blockprop.md) | 整表剪枝 + 可插拔键序（表目录标签） | 剪枝 O(1)；比较 O(key) | `crates/furnacedb-kv/src/blockprop.rs:TableProperties/Filter/PrefixFilter`、`comparer.rs:Comparer` | 第 2 批 |
| 15 | [存储缝合层](storage-seam.md) | VFS + 文件名 + 配置事件 + 窄接口分页 | 分页 O(页)；查表 O(1) | `vfs.rs:Vfs/MemFs`、`filenames.rs:FileType`、`options.rs:Options`、`kvstore.rs:KvStore/MemStore`、`db/store.rs:DbStore` | 第 1 批 |
| 16 | [二级索引](secondary-index.md) | 等值直达 + 唯一占位（图书馆检索卡） | 点查 O(log n)；维护 O(索引数) | `crates/furnacedb-sql/src/value.rs:IndexDef`、`exec/{ddl,dml,row}.rs` 唯一索引逻辑 | 第 4 批 |
| 17 | [MVCC 事务](mvcc-txn.md) | 快照隔离 + first-committer-wins + 严格可串行化读集（平行时空账本） | 提交 O(写集/读集/前缀×活跃写/范围)；回滚 O(写集) | `crates/furnacedb-txn/src/lib.rs:Txn::note_read_prefix`、`crates/furnacedb-kv/src/db.rs:DB::commit_txn`、`crates/furnacedb-sql/src/exec.rs:SQL::s_get/s_scan` | 第 4 批 |
| 18 | [向量索引](vector-index.md) | 向量编码 + 距离 + IVF/SQ8（指纹分堆） | 精确 O(n×dims)；IVF O(候选×dims) | `crates/furnacedb-vec/src/codec.rs`、`index.rs:train/assign/nearest_lists` | 第 5 批 |
| 19 | [Raft 日志](raft-log.md) | 选主复制提交 + 成员变更 + 去重（三馆共抄目录） | 追加/读 O(1)；复制 O(节点数) | `crates/furnacedb-raft/src/log.rs:RaftLog`、`node.rs:Node` | 第 4 批 |
| 20 | [Raft 持久化](raft-persist.md) | 任期投票/日志/快照/选民表/发送队列（防失忆档案） | 写 O(payload)；查询 O(1) | `crates/furnacedb-raft/src/persist.rs:HardState/Snapshot/save_*/load_*`、`net.rs:SendQueue` | 随 Raft |
| 21 | [复制状态](replication.md) | 主备/链式/同步回执 + 代际围栏（多仓库送货单） | 写 O(节点数) 消息；围栏 O(1) | `crates/furnacedb-replication/src/{repl_core,chain,primary_backup,replication}.rs` | 随 Raft |
| 22 | [一致性哈希环](ring.md) | 格号→格主/偏好列表；搬家三段式；hinted handoff | 查格 O(1)；搬家 O(P)；quorum O(1) | `crates/furnacedb-replication/src/ring.rs`（门面）+ `ring/{placement,quorum,handoff,anti_entropy}.rs:Ring/Move/Quorum`、`hints.rs` | 随 Raft |
| 23 | [锁管理器](lock-manager.md) | 锁模式表 + FIFO 等待队列 + wait-for 死锁图（阅览室桌牌与小票） | 立即获取 O(holders+waiters)；死锁检查 O(V+E) | `crates/furnacedb-kv/src/locks.rs:LockManager/LockMode/LockResource`、`db/txn.rs:DB::acquire_resource_lock`、`crates/furnacedb-txn/src/lib.rs:Txn::lock_mode/lock_table_row/lock_metadata/lock_table_range` | 随事务 |

## 三条学习路线

### 路线 A：应试速通（2 小时，先会讲故事再抠细节）

`内部键 → 跳表 → 内存表 → SSTable → WAL → Manifest`

只看每篇的 §1/§3/§7，能回答：为什么 seq 要降序？跳表和红黑树怎么选？restart 点干什么？WAL 和 Manifest 谁管“数据”、谁管“地图”？最后运行：

```sh
cargo test -p furnacedb-kv --lib
```

### 路线 B：数据库内核进阶（1 周）

在 A 上加入：`合并迭代器 → 写批 → Blob → 布隆过滤器 → 块缓存 → 区间跨度 → 块属性与比较器 → 二级索引 → 存储缝合层`。重点读每篇 §4 源码与 §5 演进，跑 `cargo test -p furnacedb-kv --lib` 和 CLI 实验；原理解释对照 `../docs/01-内部键-时间邮戳.md` 到 `../docs/08-压缩与Blob-行李托运.md`。目标：能白板推演 flush/compaction/GC/谓词剪枝。

### 路线 C：分布式与查询扩展（2 周）

在 B 上加入：`MVCC 事务 → Raft 日志 → Raft 持久化 → 复制状态 → 一致性哈希环 → 向量索引`。重点看 §2 的不做会怎样、§5 的演进以及 `../.algorithms/raft.md`、`../.algorithms/txn-si.md`、`../.algorithms/vector-search.md`。动手：

```sh
cargo test -p furnacedb-txn --lib
cargo test -p furnacedb-raft --lib
cargo test -p furnacedb-replication --lib
FURNACE_SEED=1..6 cargo test --workspace
```

## 每篇怎么读（固定 8 节）

1. **生活比喻**：先抓住直觉，再谈术语。
2. **为什么需要它**：不做会怎样、对应哪条瓶颈。
3. **长什么样**：ASCII 图 + 字段/格式表 + 复杂度表。
4. **源码实现**：`crate/路径:符号`、签名、所有权/错误不变量、Rust 惯用法。
5. **在本仓库的演进**：真实提交/PR/设计手记，解释为什么变成今天这样。
6. **动手玩**：真实可运行的 Cargo/CLI 命令或小实验。
7. **自测 3 问**：折叠答案，先自己答再展开。
8. **误区与扩展**：常见误解、纠正与下一步阅读路线。

## Rust 阅读约定与常用命令

- **源码路径**：统一写 `crates/furnacedb-<crate>/src/<file>.rs:<符号>`。行号会漂移，搜符号名即可；旧文档中的 `src/**/*.zig` 只是历史对照，当前实现以 Rust 为准。
- **测试命令**：`cargo test --workspace`（debug/release）、`cargo test -p furnacedb-kv --lib`、`FURNACE_SEED=1..6 cargo test --workspace`、`BIN=./target/release/furnacedb ./scripts/crash-loop.sh 10`。
- **CLI 冒烟**：
  ```sh
  cargo build --release --workspace
  ./target/release/furnacedb put /tmp/ds-demo hello world
  ./target/release/furnacedb get /tmp/ds-demo hello
  ./target/release/furnacedb scan /tmp/ds-demo
  ./target/release/furnacedb verify /tmp/ds-demo
  ```
- **质量门**：`cargo fmt --all -- --check`、`cargo clippy --workspace --all-targets`、`RUSTDOCFLAGS="-D warnings" cargo doc --workspace --no-deps`；当前工作区共 500 个单元/集成测试全绿。
- **设计手记**：`../.commit/` 记录从 Zig 到 Rust 的设计取舍、格式兼容修复与各功能点验证；阅读源码时以当前 Rust 符号为准。

继续读：[算法地图](../.algorithms/README.md) · [源码总览与运行指南](../README.md) · [设计手记索引](../.commit/README.md)
