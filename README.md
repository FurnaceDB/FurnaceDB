# FurnaceDB (`furnacedb`) — Rust 版

FurnaceDB 是一个用 **Rust** 编写的嵌入式 LSM-tree 键值存储，内置 SQL、MVCC 事务、IVF 向量检索、Raft 共识与多副本复制协议。

本项目是原 Zig 版 FurnaceDB 的完整 Rust 移植，同时吸收 Go 移植分支的格式与一致性修复；WAL、SSTable、MANIFEST、Blob、SQL 行与向量键编码均与原实现保持兼容。

## 特性

- **存储内核**：内部键（`user ++ trailer(seq + kind)`）、MemTable（默认跳表，可切红黑树）、32 KiB 分块 CRC WAL、SSTable（前缀压缩、Bloom filter、块 CRC、Snappy/LZ4/Zstd 压缩、按需块读取）、7 层 Manifest、原子 Batch、eager/lazy 归并迭代器、快照、flush 与多策略 compaction（leveled / range / universal / FIFO、流式与并行子压缩）。
- **可插拔策略**：Comparer、Merger（默认逗号追加，测试可换分隔符）、块压缩、BlockCache/FileCache、前缀与表属性过滤、Blob 大值分离与 GC、`DeleteSized`。
- **SQL**：DDL/DML、`JOIN ... ON`、`GROUP BY`/`HAVING`、聚合、`ORDER BY`/`LIMIT`/`OFFSET`、`DISTINCT`、`EXPLAIN [ANALYZE]`、`UNIQUE` 二级索引、`BEGIN`/`COMMIT`/`ROLLBACK`、`SAVEPOINT`、`SELECT ... FOR UPDATE`、`BEGIN [TRANSACTION] SERIALIZABLE`；解析/求值/别名替换有显式嵌套与展开上限（`Error::NestingTooDeep`）。
- **事务**：基于快照隔离（SI）的 MVCC 与 first-committer-wins 冲突检测、行锁、schema 冲突检测、savepoint 回滚、最老快照版本 GC；SQL 可显式开启严格可串行化（读键 / 读前缀 / 区间删除验证）。
- **锁**：数据库级锁管理器，支持 S/U/X/IS/IX/SIX 模式兼容矩阵、`LockWait::{NoWait,Timeout,Forever}`、FIFO 等待队列、`Condvar` 唤醒、wait-for 死锁检测、锁升级与 `lock_stats` 指标；旧 NOWAIT 行锁语义兼容保留。
- **SQL 锁子句**：`SELECT ... FOR SHARE|UPDATE [NOWAIT | SKIP LOCKED | WAIT <ms> | WAIT FOREVER]`；共享锁可共存，写入自动升级 X，`SKIP LOCKED` 跳过被锁行，冲突/超时/死锁映射为 SQL 错误。
- **表/元数据锁**：`LOCK TABLE ... IN SHARE|EXCLUSIVE MODE [等待策略]`；`TableRow{table,key}` 自动表 IS/IX，显式事务 DML 自动表 IX，DDL 自动表 X + Metadata X；普通 MVCC 快照读不被表锁阻塞。
- **范围/间隙锁**：二级索引等值 `SELECT ... FOR SHARE|UPDATE` 自动加索引前缀 `TableRange` 共享范围锁，并发插入或 UPDATE 搬迁索引键落入前缀返回 `LockConflict`，阻止幻影行。
- **向量检索**：`VECTOR(n)` 列、`l2_distance` / `cosine_distance` / `inner_product`、精确 KNN、IVF 向量索引（`LISTS` / `NPROBE` / `METRIC`）、SQ8 质心量化与 `REINDEX`。
- **网络协议**：`furnacedb-net` 提供有界 TCP 请求/响应服务与同步客户端，支持 KV（get/put/delete/scan）与 SQL（exec/query/script）及每连接事务会话；默认 8 MiB 帧上限、连接/超时/鉴权（非 loopback 强制 token）与 fail-closed 解析；CLI 增加 `serve` 动词。
- **分布式**：Raft（选举、日志复制、提交/apply、ReadIndex、快照、单步成员变更、请求去重与转发、准入控制、TCP 传输与确定性模拟器）；主备 / 链式 / 同步复制、epoch fencing、一致性哈希 Ring、稳定认领、分页 handoff 与 hinted handoff。
- **验证**：种子化 metamorphic 测试、恶意输入测试、`kill -9` crash-loop、固定真值向量与 Zig 数据库/SQL/CLI 夹具互操作测试。

## 工作区

| Crate | 职责 |
|---|---|
| `furnacedb-kv` | LSM 存储内核、WAL、SSTable、Manifest、Blob、迭代器、事务提交与冲突索引（`DB` 实现按职责拆在 `src/db/`） |
| `furnacedb-vec` | 向量编码、距离度量、SQ8 量化与 IVF 索引算法 |
| `furnacedb-txn` | 快照隔离事务与严格可串行化读集（`Txn` 行为拆在 `src/{lifecycle,locks,write,read,deps,savepoint,error}.rs`） |
| `furnacedb-sql` | SQL 词法、语法、求值、执行、查询计划与目录/索引维护 |
| `furnacedb-raft` | Raft 日志、节点状态机、持久化、集群模拟器与 TCP 网络 |
| `furnacedb-replication` | 主备/链式/同步复制、一致性哈希 Ring 与 hinted handoff |
| `furnacedb-net` | 有界 TCP 数据库协议服务端/客户端（`Server`/`Client`，可选 token 鉴权） |
| `furnacedb-cli` | `furnacedb` 命令行工具（含 `serve`） |
| `testdata/` | Zig 真值向量与数据库/CLI 互操作夹具 |

各 crate 的 `src/lib.rs` 提供包级文档；模块顶部标注对应的原 Zig / Go 文件，公开项带 rustdoc 注释。

## 构建与测试

要求稳定版 Rust（edition 2021）。唯一第三方依赖是 `zstd`（用于标准 zstd frame 编解码）；其余编解码、压缩、SQL、事务与 Raft 均为纯 Rust 实现。

```sh
cargo build --release --workspace
cargo test --workspace
cargo test --workspace --release
cargo fmt --all -- --check
cargo clippy --workspace --all-targets
BIN=./target/release/furnacedb ./scripts/crash-loop.sh 10
```

- `FURNACE_SEED=N` 可覆盖 metamorphic、hostile 与 Raft 混沌测试的随机种子。
- 当前工作区共 **543 个单元/集成测试**；debug 与 release 均为 0 failed，`FURNACE_SEED=1..6` 种子矩阵、crash-loop 以及 `RUSTDOCFLAGS="-D warnings" cargo doc --workspace --no-deps` 均通过。

## 命令行

```sh
furnacedb put <dir> <key> <value>
furnacedb get <dir> <key>
furnacedb delete <dir> <key>
furnacedb scan <dir> [prefix]
furnacedb compact <dir> [start] [end]
furnacedb checkpoint <dir> <dst>
furnacedb ingest <dir> <file> [file...]
furnacedb verify <dir>
furnacedb dump <dir>
furnacedb bench <dir> [n]
furnacedb vecbench <dir> [n]
furnacedb check <dir>
furnacedb sql <dir> <statement...>
furnacedb serve <dir> [addr] [token]
```

网络协议细节、安全边界与客户端示例见 [`docs/27-网络连接协议.md`](docs/27-网络连接协议.md)。

## SQL 示例

```sh
./target/release/furnacedb sql /tmp/sqldb "CREATE TABLE t (id INTEGER PRIMARY KEY, v INTEGER);"
./target/release/furnacedb sql /tmp/sqldb "INSERT INTO t VALUES (1, 7), (2, 14);"
./target/release/furnacedb sql /tmp/sqldb "SELECT * FROM t WHERE v > 10 ORDER BY id;"
./target/release/furnacedb sql /tmp/sqldb "BEGIN; UPDATE t SET v = 21 WHERE id = 1; COMMIT;"
./target/release/furnacedb sql /tmp/sqldb "EXPLAIN SELECT * FROM t;"
```

支持 `JOIN ... ON`、`GROUP BY`、`UNIQUE` 索引、savepoint、`SELECT ... FOR UPDATE`、`EXPLAIN [ANALYZE]` 与严格可串行化事务。当前不支持子查询、LEFT/RIGHT JOIN、UNION、CASE 和预编译参数。

### 事务与隔离级别

默认 `BEGIN` 使用快照隔离（SI）+ first-committer-wins：事务固定 `begin_seq` 快照，写操作先进入私有镜像与 batch，`COMMIT` 在单次 DB 锁内完成写集、范围、行栅栏、显式读依赖与 schema 冲突检查后原子应用批次；失败或回滚自动释放快照。默认 SI 下写偏斜（write skew）仍可能发生。

需要严格可串行化时显式开启：

```sql
BEGIN SERIALIZABLE;   -- 或 BEGIN TRANSACTION SERIALIZABLE
SELECT balance FROM accounts WHERE id = 2;
UPDATE accounts SET balance = balance - 10 WHERE id = 1;
COMMIT;               -- 读依赖被并发修改时返回 WriteConflict 并回滚
```

严格事务在读路径自动登记读键与读前缀（包括缺失键和空扫描）；提交时在同一把 DB 锁内验证并发点写、前缀下的插入/删除/更新、区间删除与 schema。冲突返回 `WriteConflict` 并回滚整个事务，应用可重试；只读事务同样受保护。前缀与范围检测采用保守 OCC，可能对无关并发写误报，但不会漏报；默认 `BEGIN` 的语义与性能保持不变。

### 向量检索

```sh
./target/release/furnacedb sql /tmp/vdb "CREATE TABLE docs (id INTEGER PRIMARY KEY, emb VECTOR(2));"
./target/release/furnacedb sql /tmp/vdb "INSERT INTO docs VALUES (1, '[0, 0]'), (2, '[3, 0]');"
./target/release/furnacedb sql /tmp/vdb "SELECT id FROM docs ORDER BY l2_distance(emb, '[0,0]') LIMIT 2;"
./target/release/furnacedb sql /tmp/vdb "CREATE VECTOR INDEX iv ON docs (emb) LISTS 2 METRIC l2 NPROBE 1;"
./target/release/furnacedb sql /tmp/vdb "EXPLAIN SELECT id FROM docs ORDER BY l2_distance(emb, '[0,0]') LIMIT 2;"
```

向量列使用 `dims u16 LE ++ dims × f32 LE` 规范编码，仅接受有限值。IVF posting 存放在保留前缀 `\x00__vec__/` 下，与普通 SQL/SST 数据隔离；`REINDEX INDEX` 在数据分布漂移后重训质心，`QUANTIZE sq8` 压缩质心表示，行级向量仍为 f32。

## Raft 与复制

- `furnacedb-raft` 提供确定性的 `tick` 驱动状态机、集群模拟器、真实回环 TCP 传输、客户端协议、per-peer 发送队列、成员变更、快照与持久化；模拟器和网络集群节点各自落盘到独立 `kv::DB`，支持关闭/重启恢复。
- `furnacedb-replication` 提供共享 journal、复制核心、链式复制、主备复制、epoch 围栏、Ring 控制面与 hinted handoff。

## 兼容性与实现差异

- **格式兼容**：WAL、SSTable、MANIFEST、Blob、SQL 行与向量键编码与原 Zig/Go 实现兼容；`testdata/` 中保存真值向量和 Zig 生成的数据库/CLI 夹具。SST footer/magic 与 WAL batch 为 FurnaceDB 自定义格式，不与 Pebble/RocksDB 互换。
- **压缩**：Snappy/LZ4 编码与原实现逐字节一致；Zstd 使用 Rust `zstd` crate 的标准 frame，不与 libzstd 保证逐字节相同，但可双向解码。
- **Rust 惯用法**：RAII / `Drop` 管理快照、事务和文件句柄；`Result<T>` 与 typed `Error` 取代错误包装；切片和返回值使用 owned `Vec<u8>`；`DB` 是 `Arc<Mutex<_>>` 的廉价克隆句柄；`Txn::commit(self)` / `rollback(self)` 为消费式状态转换。
- **并发与网络**：使用标准库线程、`Mutex`/`Condvar` 与有界 Nonblocking 发送队列，不依赖 goroutine 或 async 运行时。
- **设计记录**：移植过程中的边界修复、设计取舍与验证记录保留在 `.commit/`。

## 范围与限制

- SQL 与向量索引是单进程引擎内的教学/嵌入级实现，尚非生产级分布式 SQL。
- 严格可串行化仅通过显式 `BEGIN [TRANSACTION] SERIALIZABLE` 开启；默认 `BEGIN` / `Txn::begin` 仍为 SI。读前缀与范围验证是保守 OCC，不是零误报的谓词锁或 SSI/2PL；直接使用底层 `Txn` 时需自行调用 `note_read_key` / `note_read_prefix`。
- `BlockCache` 缓存原始 SST/Blob 镜像而非解码后的数据块；点查按需解码目标块，跨块版本链才继续读取后续块。
- `subcompaction_concurrency > 1` 使用确定性并行分块构建，发布顺序保持确定。

## 文档

- [架构分层与职责边界](docs/26-架构分层与职责边界.md)
- [新人图解：数据结构与算法全景](docs/25-新人图解-数据结构与算法全景.md)
- [算法地图](.algorithms/README.md) · [数据结构地图](.data-structures/README.md)
- [文档索引](docs/README.md) · [设计手记索引](.commit/README.md)
- `docs/00`–`docs/24` 保留原 Zig 版课程故事；当前 Rust 实现以上述地图与源码符号为准。
