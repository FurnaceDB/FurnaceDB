# 算法地图：20 种机制，一张 FurnaceDB 城市交通图

> 把“数据库怎么跑起来”拆成 20 条可以单独步行参观的路线：每篇先用生活比喻带路，
> 再落到 **Rust 源码**、数据结构图、复杂度与可复现实验。第一次来建议先读 §地图总表
> 和 §三条路线；每篇结尾都有自测与误区，读完能讲给别人听才算真的读过。

## 0. 先认识这座城市（Rust 工作区速览）

FurnaceDB 是一个 Cargo workspace，八座“功能区”各管一段流水线：

| crate | 城市里的角色 | 核心入口（以源码符号为准） |
|---|---|---|
| `furnacedb-kv` | 地基仓库：LSM、WAL、SST、manifest、blob、keyspan、迭代器 | `DB::open/apply/get/new_iter/flush/compact`、`TableReader`、`LazyIterator` |
| `furnacedb-vec` | 向量度量与 IVF/SQ8 工具箱 | `encode/decode_view`、`Metric`、`train/assign/nearest_lists` |
| `furnacedb-txn` | 快照隔离、严格可串行化与锁协调 | `Txn::begin/get/set/commit/rollback`、`savepoint`、`note_read_key/note_read_prefix`、`lock_mode` |
| `furnacedb-sql` | SQL 翻译官 + 执行器 + 查询计划 | `SQL::new/exec/query/exec_script`、`Value`、`ResultSet` |
| `furnacedb-raft` | 分馆选馆长与抄书网络 | `Node`、`RaftLog`、`Cluster`、`NetNode`、`Client` |
| `furnacedb-replication` | 多种送货协议与一致性哈希环 | `ChainCluster`、`PBCluster`、`Replication`、`Ring`、`hints` |
| `furnacedb-net` | 有界 TCP 协议与每连接 SQL 会话 | `Server`/`ServerConfig`、`Client`/`ClientConfig`、`ServerHandle` |
| `furnacedb-cli` | 14 个动词的终端驾驶舱 | `furnacedb put/get/delete/scan/compact/checkpoint/ingest/verify/dump/bench/vecbench/check/sql/serve` |

> 新读者也可先读 [`../docs/25-新人图解-数据结构与算法全景.md`](../docs/25-新人图解-数据结构与算法全景.md)
> 与 [`../docs/26-架构分层与职责边界.md`](../docs/26-架构分层与职责边界.md)（crate 依赖与 `src/db/` 模块地图）
> 建立全局直觉，再回来按本目录地图逐篇深入。
>
> 本目录文章的主源码路径统一写成 `crate/...:符号`（例如
> `crates/furnacedb-kv/src/db.rs:DB::new_iter`）。**行号会漂移，符号名和路径才是
> 地图坐标**；如果某段比喻与代码冲突，以代码为准并顺手修文档。

## 地图总表（输入→输出 / 复杂度 / Rust 源码 / 关键设计演进）

| # | 篇（★ = 面试/排障高频） | 一句话（输入→输出） | 复杂度或代价 | 核心 Rust 源码（符号为准） | 关键演进 / 提交 |
|---|---|---|---|---|---|
| 1 | ★ [lsm-path.md](lsm-path.md) 城市大脑 | put/get→持久有序 KV；kill-9→前缀恢复 | 写 O(log n)+WAL；读 O(层×log块)；恢复 O(WAL) | `crates/furnacedb-kv/src/db/open.rs:DB::open、db/write.rs:DB::apply、db/read.rs:DB::get、db/flush.rs:DB::flush`、`memtable.rs`、`wal.rs`、`compact` | 原 Zig `68f5aed`；Rust 移植 `fbaf754`；无 panic 与关闭语义收紧 |
| 2 | ★ [compaction.md](compaction.md) 闭馆理架 | L0 乱书→L1–L6 有序书；range/universal/FIFO/并行子压缩 | 归并 O(n log n)；流式 FileRoller 控制峰值内存 | `compaction.rs:FileRoller/BuildOptions/build_chunk_files`、`db/compact.rs:scan_compaction_survivors/compact_level_streaming_locked` | 原 Zig `e4c6e03/723bf33`；Rust 流式扫描+失败清暂存 `fbaf754` |
| 3 | ★ [wal-recovery.md](wal-recovery.md) 黑匣子 | 写操作→32KB 分块 CRC 帧；崩溃→只重放完整前缀 | 恢复 O(WAL 大小)；每次 sync 一次 fsync | `crates/furnacedb-kv/src/wal.rs:WalWriter/read_records/read_file_records`、`db.rs:DB::open` | 原 Zig `f74f507`；Rust `fbaf754` + `scripts/crash-loop.sh` 10/10 |
| 4 | [ondemand-read.md](ondemand-read.md) 按页抽书 | 点查→footer/filter/index 定位，只解当前块；懒扫描按块归并 | 点查 O(log块+log块内)；内存 O(当前块) | `table_reader.rs:TableReader/BlockIterator`、`lazy_iter.rs:LazyIterator`、`merge_iter.rs:MergeIter` | 原 Zig `c64527f` + PR #1；Rust 移植 `fbaf754`；/proc/self/fd 重开 `c2c5a15` |
| 5 | ★ [prefix-coding.md](prefix-coding.md) 省纸术 | 有序 key→shared/non_shared/varint 前缀压缩 | 顺序解码 O(块字节)；块内对解码 keys 二分 O(log m)（restart 表保留格式兼容，不直接跳读） | `crates/furnacedb-kv/src/sstable.rs:TableBuilder/decode_block`、`util.rs:append_uvarint/decode_uvarint` | 原 Zig `104d6f2/f74f507`；Rust 数学边界防溢出、hostile 拒绝 |
| 6 | [compression.md](compression.md) 打包术 | 块/大值→更小字节块 | Snappy 快、LZ4 均衡、Zstd 更瘪；解压封顶 64MiB | `compression.rs`、`snappy.rs`、`lz4.rs`、`zstd.rs` | 原 Zig `5e1dbca`；Rust 用 `zstd` crate（标准 frame）+ 纯 Rust 其余；`fbaf754`；`6286c5d` 解压上限收紧到 64MiB |
| 7 | ★ [crc.md](crc.md) 火漆印 | 字节→masked CRC32C；篡改→`Corruption` | O(n) 位运算，常数小 | `crates/furnacedb-kv/src/util.rs:crc32c/mask_crc/checked_slice`、`wal.rs`、`sstable.rs` | 原 Zig `f74f507`；Rust `get_*_le` 越界返回 `None` |
| 8 | ★ [raft.md](raft.md) 选馆长抄书 | 命令→多数派任期日志提交；单步成员变更；ReadIndex 线性读 | 写 1 个多数派往返；读 ReadIndex；心跳 30ms（测试可调） | `raft/node.rs:Node`、`log.rs:RaftLog`、`cluster.rs:Cluster`、`net.rs:NetNode/NetCluster` | 原 Zig `6dddbe5`→`ca2d80d`；Rust `fbaf754`；快照后缀清理、移除节点 Campaign 忽略 `807fb27` |
| 9 | ★ [chaos.md](chaos.md) 导演排练 | seed+kill/isolate/heal→确定性收敛+metrics | 秒级到分钟级；种子矩阵 1..6 | `crates/furnacedb-raft/src/cluster.rs:cluster_chaos_converges_with_metrics`、`crates/furnacedb-kv/src/util.rs:test_seed` | 原 Zig `d5c22dd`；Rust 种子矩阵修正 harness `fbaf754`；`FURNACE_SEED=1..6` |
| 10 | [hostile.md](hostile.md) 脏水测试 | 截断/位翻转/垃圾字节→`Corruption`，绝不 panic | 毫秒到秒；全偏移截断电池 | `crates/furnacedb-kv/src/{wal,sstable,manifest,blob,table_reader}.rs` 的 hostile 单测 | 原 Zig `104d6f2`；Rust 清理非测试 unwrap/expect + 属性测试 `fbaf754` |
| 11 | [replication-protocols.md](replication-protocols.md) 送货选型 | 写→回执；读分级；旧主→代际围栏拒绝 | 主备 1 主多从；链式按链长；围栏查代际 O(1) | `repl_core.rs:Journal/Op/Protocol`、`chain.rs:ChainCluster`、`primary_backup.rs:PBCluster`、`replication.rs:Replication` | 原 Zig `680e19e/998307f/dd23013`；Rust 真实 DB 落盘、reserved key 拒绝 `fbaf754` |
| 12 | [tcp-codec.md](tcp-codec.md) 信封礼仪 | 消息→u32 长度帧；大包分块；客户端转发去重 | 编解码 O(n)；64MB 帧上限；发送队列有界 | `crates/furnacedb-raft/src/codec.rs:encode_envelope/decode_envelope/chunk_encode/Assembler`、`net.rs:SendQueue/Client` | 原 Zig `1caac21/984b230`；Rust `fbaf754` + 墙钟测试稳定 `6a0ad94` |
| 13 | ★ [txn-si.md](txn-si.md) 快照隔离 | 读写集→原子提交或冲突 abort；savepoint 局部回滚 | 冲突检查 O(写集/范围扫描) | `crates/furnacedb-txn/src/lib.rs:Txn`、`crates/furnacedb-kv/src/db.rs:DB::commit_txn` | 原 Zig `ab7f6f0/a355461`；Rust `commit(self)`+RAII Drop、原子校验 `fbaf754` |
| 14 | [sql.md](sql.md) 三段式翻译官 | SQL 串→词法/语法/作用域/求值/执行；向量 KNN | 点查 O(log n)；JOIN O(n×m)；KNN O(n×d) 或 IVF 候选 | `crates/furnacedb-sql/src/{lex,parse,scope,eval,exec,select,value}.rs` + `parse/parser.rs`、`exec/*`、`select/*` | 原 Zig `496680d/9308f35/53bc324`；Rust AST 枚举化、signed-zero/SQ8 修复 `fbaf754`；SQL 分层与嵌套上限 `06bab90` |
| 15 | [ring-vnode.md](ring-vnode.md) 信箱墙与管家 | key→格主/preflist；成员变更→分页搬家；失败→hints | 查格 O(1)；搬家 O(P)；quorum O(1) | `crates/furnacedb-replication/src/ring.rs`（门面）+ `ring/{placement,quorum,handoff,anti_entropy,scan}.rs`、`hints.rs` | 原 Zig `c6d50a5/fb06d06/db978fd`；Rust 稳定 claim/分页 handoff `fbaf754` |
| 16 | [vector-search.md](vector-search.md) 近似检索 | 表+距离 ORDER+LIMIT→Top-K；IVF/SQ8 候选窄化 | 精确 O(n×dims)；IVF O(候选×dims) | `crates/furnacedb-vec/src/{codec,index}.rs`、`crates/furnacedb-sql/src/select.rs` | 原 Zig `9b26bae/779f1ce`；Rust 位级对拍、SQ8 解码质心回填 `fbaf754` |
| 17 | [topk-select.md](topk-select.md) 有界堆 | n 行+ORDER BY+LIMIT k→前 k 有序 | O(n log k) 时间、O(k) 堆 | `crates/furnacedb-sql/src/select.rs:top_k_select/less_idx`、`order_compare` | 原 Zig `779f1ce/58cf3b0`；Rust 稳定排序与 NULL/类型序一致 `fbaf754` |
| 18 | [raft-aux.md](raft-aux.md) 去重准入背压 | 重试→去重应答；超大命令→拒绝；满队→丢旧保新 | 去重/队列查表 O(1)；命令 O(n) 校验 | `crates/furnacedb-raft/src/node.rs:Node::propose/propose_conf_change/dedup`、`net.rs:SendQueue` | 原 Zig `fba38b9/ca2d80d`；Rust 防御式解析 + 有界队列 `fbaf754` |
| 19 | [strict-serializability.md](strict-serializability.md) 严格可串行化 | `BEGIN SERIALIZABLE`→读键/读前缀登记→提交 OCC 验证 | 登记均摊 O(1)；提交 O(R + P×W + S) | `crates/furnacedb-txn/src/lib.rs:Txn::note_read_prefix/build_commit_request`、`crates/furnacedb-kv/src/db.rs:TxnCommitRequest/commit_txn_locked`、`crates/furnacedb-sql/src/{parse,exec}.rs:Stmt::BeginSerializable/SQL::s_get/s_scan` | Rust 版新增 `1474731` |
| 20 | [lock-manager.md](lock-manager.md) 锁管理器 | 资源+事务→锁模式授予/等待/超时/死锁检测 | 立即获取 O(holders+waiters)；等待 O(V+E) 图检测 | `crates/furnacedb-kv/src/locks.rs` + `locks/{mode,resource,conflict,manager}.rs`、`db/txn/{locks,wait,tracker}.rs`、`crates/furnacedb-txn/src/locks/{row,table}.rs` | Rust 锁核心 `e0e82de`；SQL 锁子句 `84e7d5c`；表/元数据锁 `8f91474`；范围/间隙锁 `4bc87dc`；事务簿记 `85366eb`；锁层级重构与并发收口 `947bb76` |

★ 面试与排障高频 8 篇：LSM 全路径、compaction、前缀编码、CRC、Raft、混沌方法、SI 事务、WAL 恢复。

## 三条学习路线（按目标挑路，不必从第 1 篇硬啃）

### 路线 A：单机引擎（第 1 周：数据结构 + OS）

```
lsm-path → wal-recovery → crc → prefix-coding → ondemand-read → compression → compaction → topk-select → sql
```

- **产出**：能白板画 `put/get/flush/compact/recover` 全路径；能解释读写放大与块缓存。
- **动手**：`cargo test -p furnacedb-kv --lib`、`./target/release/furnacedb put/get/verify/compact`、崩溃循环。
- **配套故事**：`../docs/00-总览-七层图书馆.md`、`../docs/03-WAL-黑匣子.md`、`../docs/04-SSTable-压缩饼干.md`、`../docs/07-DB-城市大脑.md`、`../docs/17-实验手册-四个Lab.md`。

### 路线 B：分布式（第 2 周：共识 + 复制 + 工程）

```
raft → raft-aux → tcp-codec → replication-protocols → ring-vnode → chaos → wal-recovery（前缀性回看）
```

- **产出**：能讲清 term/log/commit/apply、ReadIndex、成员变更；能比较主备/链式/同步；能画 key→环上格主→preflist。
- **动手**：`cargo test -p furnacedb-raft --lib`、`cargo test -p furnacedb-replication --lib`、`FURNACE_SEED=1..6 cargo test --workspace`。
- **配套故事**：`../docs/09-Raft-选馆长抄书.md`、`../docs/13-Raft深水区-日志与沙盘.md`、`../docs/18-主从复制-一主多从.md`、`../docs/19-多种复制算法-怎么选.md`。

### 路线 C：正确性与测试工程（贯穿全程）

```
crc → hostile → chaos → wal-recovery（crash-loop）→ compaction（verify/check）
```

- **产出**：会给解码器写“未知即腐败、尾多字节即腐败”的 hostile 电池；会用种子和 metrics 断言收敛；能用 kill -9 验证原子批前缀性质。
- **动手**：`cargo test --workspace`（debug + release）、`FURNACE_SEED=1..6 cargo test --workspace`、`BIN=./target/release/furnacedb ./scripts/crash-loop.sh 10`。

## 源码与文档怎么对照

- **Rust 源码是唯一事实来源**：每篇 §4 用 `crate/路径:符号` 标出类型/方法/不变量，行号不写入正文（避免漂移）。
- **每篇固定 8 节**：生活比喻 → 为什么 → 怎么做（图/表/代价）→ 源码实现 → 演进 → 动手玩 → 自测（折叠答案）→ 误区与扩展。
- **证据链**：设计取舍与历史原因查 `../.commit/`（文件名是 `<短hash>-slug.md`）；原始 Zig 故事保留在 `../docs/`，命令以本 README 的 Cargo/CLI 命令为准。
- **当前验证基线**：全工作区 543 个单元/集成测试（debug/release 均 0 failed），`FURNACE_SEED=1..6` 全绿，crash-loop 10/10；`cargo fmt --all -- --check`、`cargo clippy --workspace --all-targets`、`RUSTDOCFLAGS="-D warnings" cargo doc --workspace --no-deps` 通过。
- **写文档的约定**：比喻服务于理解，不替代代码；发现文档与符号不符时，以 Rust 源码为准并更新文档。

## 一页纸速查：把 FurnaceDB 当一个“七层图书馆”

```
 写入 → WAL(小票) → MemTable(黑板，默认跳表/可选红黑树) → flush → L0(乱书架)
                                                             ↓ compact（流式归并 / FileRoller）
 读取 ← MemTable → L0 → L1..L6（每层二分；Bloom/缓存剪枝） ← Manifest(七层地图)
 恢复 ← CURRENT/MANIFEST + WAL 前缀重放 → 重建黑板 → 继续服务
 分布式 ← Raft(选馆长/抄日志/ReadIndex/快照) + 复制协议(主备/链式/同步) + Ring(格主/搬家/hints)
 查询 ← SQL(词法→解析→作用域→求值→执行) + 向量 IVF/SQ8 + 快照隔离/可选严格可串行化事务
```

继续读：[数据结构地图](../.data-structures/README.md) · [七层图书馆总览](../docs/00-总览-七层图书馆.md) · [设计手记索引](../.commit/README.md)
