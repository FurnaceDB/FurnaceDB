# 文档地图：计算机学习者课程表

> 共 32 项：**当前 Rust 版导读 2 篇（全景 + 架构）** + 旧版课程/手记 30 篇（3 篇课前必读
> `00导学/16地基/17实验` + 11 篇基础 `00总览-10工具箱` + 3 篇深水补完
> `11边角/12内脏/13深水` + 2 篇工具 `14急诊/15FAQ` + 7 篇扩展
> `18主从/19选型/20种子/21SQL/22事务/23网络/24向量` + 3 篇手记
> `cli-stdout-ipc/parallel-subcompaction/pluggable-merger` + 3 篇早期设计手记）。

## 新人先读（当前 Rust 版）

| 篇 | 解决什么 | 怎么读 |
|---|---|---|
| [`27-网络连接协议.md`](27-网络连接协议.md) | 有界 TCP 帧协议、KV/SQL 操作、鉴权/超时/连接上限与安全边界 |
| [`26-架构分层与职责边界.md`](26-架构分层与职责边界.md) | 八个 crate 的单向依赖图、KV `src/db/` 模块职责、事务/锁/侧车/checkpoint 的边界与不变量、SQL 前后端职责链 | 先读 §1–§2 建立地图；改代码前看 §6 检查清单 |
| [`25-新人图解-数据结构与算法全景.md`](25-新人图解-数据结构与算法全景.md) | 一座七层图书馆全景、一条数据的一生、23 个数据结构、20 条算法/机制、Rust 源码阅读路线、可复制实验与 12 道折叠答案自测 | 15 分钟看 §0–§1/§3；2 小时加 §2/§5；一周按 §4 跳转精讲 |
| `../.algorithms/README.md` / `../.data-structures/README.md` | 当前 Rust 版 20 篇算法 + 23 篇数据结构精讲地图（每篇 8 节结构，全部 Rust 符号与 `cargo` 实验） | 按三条学习路线逐篇读，与旧故事版交叉对照 |
| `./00-总览-七层图书馆.md` ~ `./24-向量检索-IVF索引.md` | 原 Zig 时代中文课程故事（历史资料，保留比喻与手记） | 读故事可用；源码路径/命令以 `25` 与两个新地图为准 |

> 快速命令：`cargo test --workspace`（当前 543 测试）、`BIN=./target/release/furnacedb ./scripts/crash-loop.sh 10`、
> `FURNACE_SEED=1..6 cargo test --workspace`。详细速查见 `25` 号新人图解。

## L0 旧版课程开学（30 分钟，历史 Zig 版）

| 篇 | 解决什么 | 产出自测 |
|---|---|---|
| `00-课程导学-计算机学习者必读.md` | 学什么、顺序、每步产出、Zig 最小集、论文地图 | 能说出四周路线 |
| `16-概念地基-CS视角.md` | 序/MVCC/RUM/布隆公式/ crash 模型/共识多数派 | 5 道自测全对 |
| `00-总览-七层图书馆.md` | 建筑蓝图 + 数据的一生 | 能画 put/get 全路径 |

## L1 单机读写（第 1 周，对应数据结构 + 数据库入门）

| 篇 | 核心概念 | 关键源码 | 实验 |
|---|---|---|---|
| `01-内部键-时间邮戳.md` | 全序、MVCC 可见性 `seq≤snapshot` | `src/kv/keys.zig:108-133` | Lab1 前半 |
| `02-跳表与内存表-小黑板.md` | 跳表 `O(log n)`、后端可插拔、版本链折叠 | `src/kv/skiplist.zig:65-79` `src/kv/rbtree.zig: RBTree` `src/kv/options.zig: MemtableBackend` `src/kv/memtable.zig: MemTable.getChain` | Lab1 后半 |
| `06-Batch与Iterator-打包员与导游.md` | 原子性、快照隔离、区间语义 | `src/kv/batch.zig:55-72` `src/kv/iterator.zig:13-22` | Lab1 |

## L2 持久化（第 2 周，对应操作系统）

| 篇 | 核心概念 | 关键源码 | 实验 |
|---|---|---|---|
| `03-WAL-黑匣子.md` | 帧化、CRC、撕裂截断、fsync | `src/kv/wal.zig:67-121,132-204` | Lab2 |
| `04-SSTable-压缩饼干.md` | 前缀压缩、restart、Bloom、trailer | `src/kv/sstable.zig:30-88` | Lab2 |
| `05-Manifest-楼层管理员.md` | L0 可重叠/L1+ 有序、原子换图 | `src/kv/manifest.zig:12,43-79` | Lab2 |
| `07-DB-城市大脑.md`（前半） | flush、恢复三步、Metrics | `src/kv/db.zig` flush/恢复 | Lab2 |

## L3 演进与代价（第 3 周，对应数据库进阶）

| 篇 | 核心概念 | 关键源码 | 实验 |
|---|---|---|---|
| `07-DB-城市大脑.md`（后半） | compaction 三权分立、三种风格 | `src/kv/db.zig:buildChunkFiles/publish` | Lab3 |
| `08-压缩与Blob-行李托运.md` + `12-压缩双子星-内脏.md` | 熵、字典编码、分离式存储/GC | `compression/snappy/lz4/blob.zig` | Lab3 |
| `11-边角关键-印章耳朵与缓存.md` | 文件分类、监听器、VFS、前缀过滤、LRU | `filenames/events/vfs/blockprop/filecache` | Lab3 |
| 手记 `pluggable-merger` + `parallel-subcompaction` | 读时装配、arena 隔离、有序发表 | `src/kv/merger.zig` `src/kv/db.zig:emitParallel` | Lab3 |

## L4 分布式（第 4 周，对应分布式系统）

| 篇 | 核心概念 | 关键源码 | 实验 |
|---|---|---|---|
| `09-Raft-选馆长抄书.md` | 选主/复制/提交/ReadIndex | `src/raft/raft_node.zig:1-49` | Lab4 |
| `18-主从复制-一主多从.md` | 角色/读写分级/延迟/故障转移 | `src/replication/replication.zig` | Lab4 |
| `23-真网络-TCP传输.md` | 线格式/连接模型/teardown 四仗 | `raft_codec/net.zig` | 动手：回环三节点 |
| `19-多种复制算法-怎么选.md` | Raft/链式/主备选型+双铁律 | `repl_core/chain/primary_backup.zig` | Lab4 |
| `20-种子与恶意输入.md` | 多种子矩阵+脏水电池+两战果 | `util.testSeed/hostile_test.zig` | 全 Lab |
| `21-SQL-迷你数据库.md` | 词法/语法/执行+三铁律 | `sql_lex/parse/exec/test.zig` | 动手：CLI sql 动词 |
| `22-事务-快照隔离.md` | 四件套+读合并+不保证 | `src/txn/txn.zig` + SQL 事务语句 | 动手：双句柄隔离实验 |
| `24-向量检索-IVF索引.md` | 指纹列/距离函数/候选集窄化+六条边界 | `src/vec/` + SQL 向量语句 | 动手：vecbench recall 矩阵 |
| `13-Raft深水区-日志与沙盘.md` | splice/compact、持久化、沙盘剧本 | `src/raft/raft_log.zig:83-131` `src/raft/raft_cluster.zig` | Lab4 |
| `10-工具箱-旋钮与质检员.md` + 手记 `cli-stdout-ipc` | 配置、CLI、metamorphic 参考模型 | `options/main/metamorphic` | 全 Lab |

## 工具篇（随时查）

- `14-急诊手册-排查与调优.md`：症状表 → 四步法 → 旋钮表 → 内存清单
- `15-术语表与FAQ.md`：30 词术语 + 10 问
- `17-实验手册-四个Lab.md`：Lab1-4 步骤 + 预期 + 思考 + 自测卷

## 约定

- 引用格式 `src/xx.zig:行`，行号漂移后以符号名（函数/结构体）为准。
- 定义/不变量/复杂度以源码 + 单测为准，比喻与代码冲突时删比喻。
- 每章结构统一为：目标 → 前置 → 直觉 → 形式化 → 实现 → 实验 → 自测 → 扩展（老文档按此渐进改造）。
