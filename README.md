# FurnaceDB (`furnacedb`) — Rust 版

FurnaceDB 是一个用 **Rust** 编写的 LSM-tree 键值存储，带 SQL、快照隔离/可选严格可串行化事务、
Raft 共识、三种复制协议（主备 / 链式 / 同步）与 IVF 向量检索。

> 本仓库是原 Zig 版 FurnaceDB（`src/*.zig`、手工 allocator、`std.Io`）的
> **完整 Rust 移植**（同时吸收了 Go 移植分支上的格式与一致性修复）。文件格式与
> 协议格式保持兼容：WAL / SSTable / MANIFEST / blob 记录 / SQL 行编码与向量键
> 编码均可与原 Zig 实现双向读写（见「互操作验证」）。当前 Rust 版结构/算法说明
> 见 `.algorithms/`、`.data-structures/` 与
> [`docs/25-新人图解-数据结构与算法全景.md`](docs/25-新人图解-数据结构与算法全景.md)；
> `docs/` 其余课程与 `.commit/` 历史手记保留原貌（其中 Zig 路径对应原参考实现）。

## 特性地图

- **KV 内核**：内部键（`user ++ trailer(seq+kind)`）、MemTable（默认跳表，
  `Options::memtable_backend` 可切红黑树）、32KB 块 CRC 帧 WAL、SSTable
  （前缀压缩、Bloom filter、块 CRC、按需块读取、file-backed reader 位置读 +
  `BlockIterator` 块游标）、7 层版本化 manifest、原子 batch、
  eager/lazy k 路归并迭代器 + 快照、flush/压缩（leveled/range/universal/FIFO、
  流式压缩、`subcompaction_concurrency` 并行子压缩）。
- **可插拔策略**：Comparer、Merger（默认逗号追加 / 分号测试符）、块压缩
  （None / Snappy / LZ4 / Zstd）、Block/File cache、前缀与表属性过滤、
  blob 大值分离 + GC、`DeleteSized`。
- **SQL**：词法/语法/执行器，DDL/DML、`JOIN..ON`、`GROUP BY`/`HAVING`、
  聚合、`ORDER BY`/`LIMIT`/`OFFSET`、`DISTINCT`、`EXPLAIN [ANALYZE]`、
  `UNIQUE` 二级索引、`BEGIN`/`COMMIT`/`ROLLBACK`/savepoint、
  `BEGIN [TRANSACTION] SERIALIZABLE` 严格可串行化、`SELECT … FOR UPDATE`。
- **事务**：基于快照隔离的 MVCC，first-committer-wins 冲突检测、行锁、
  schema 冲突检测、savepoint 部分回滚、最老快照版本 GC，以及原子提交、
  DDL 行栅栏与读依赖冲突检测。SQL `BEGIN [TRANSACTION] SERIALIZABLE` 可 opt-in
  读键/读前缀/范围验证严格可串行化（默认 `BEGIN` 仍为 SI）。
- **向量检索**：`VECTOR(n)` 列、`l2_distance` / `cosine_distance` /
  `inner_product`、`CREATE VECTOR INDEX … LISTS … NPROBE … METRIC … [QUANTIZE sq8]`、
  `REINDEX INDEX`、IVF posting、SQ8 质心量化、精确 KNN 回退。
- **分布式**：Raft（选举、日志复制、提交/apply、ReadIndex、快照、单步成员变更、
  请求去重/转发、准入控制、TCP 真实传输 + 确定性模拟器）以及主备 / 链式 /
  同步复制、epoch fencing、Riak 风格 ring 控制面（稳定 claim、两阶段成员变更、
  偏好列表、quorum 策略、分页 handoff、hinted handoff、反熵摘要）。
- **工程验证**：种子化 metamorphic 模型对拍、恶意输入电池、`kill -9`
  crash-loop、固定真值向量与 Zig 数据库互操作测试。

## 工作区布局

```
Cargo.toml                     Cargo workspace（Rust 2021）
crates/furnacedb-kv/           crate furnacedb_kv        LSM 核心（原 src/kv/*.zig）
crates/furnacedb-vec/          crate furnacedb_vec       向量编码/距离/SQ8/IVF（原 src/vec/*.zig）
crates/furnacedb-txn/          crate furnacedb_txn       快照隔离事务（原 src/txn/txn.zig）
crates/furnacedb-sql/          crate furnacedb_sql       SQL 前端与执行器（原 src/sql/*.zig）
crates/furnacedb-raft/         crate furnacedb_raft      Raft 类型/日志/节点/持久化/模拟器/TCP 网络
crates/furnacedb-replication/  crate furnacedb_replication 多副本协议/ring/hints
crates/furnacedb-cli/          crate furnacedb-cli       CLI 二进制 `furnacedb`（原 src/main.zig）
testdata/                      Zig 真值向量与数据库/SQL/CLI 夹具（跨语言互操作测试）
```

每个 crate 的 `src/lib.rs` 有包级文档；各模块顶部注明 `对应 Zig: <原文件>` /
`对应 Go: <原文件>`，导出项带 rustdoc 注释。

## 构建与测试

要求稳定版 Rust 工具链（edition 2021；开发环境 Rust 1.99）。唯一第三方依赖是
`zstd`（标准 zstd frame 编解码，使用其随附 C 源码离线编译；Snappy/LZ4/Wyhash/
CRC32C/SQL/事务/Raft 均为纯 Rust 实现）。

```sh
cargo build --release --workspace
cargo test --workspace
cargo test --workspace --release
cargo fmt --all -- --check
cargo clippy --workspace --all-targets
BIN=./target/release/furnacedb ./scripts/crash-loop.sh 10
```

`FURNACE_SEED=N` 可覆盖 metamorphic / hostile / Raft 混沌测试的随机种子。
第一次读源码？建议从 [`docs/25-新人图解-数据结构与算法全景.md`](docs/25-新人图解-数据结构与算法全景.md)
开始，再按 `.algorithms/README.md` / `.data-structures/README.md` 的地图深入。

当前工作区共 **444 个单元/集成测试**（debug 与 release 均 0 失败、0 ignored）；
`FURNACE_SEED=1..6` 全工作区种子矩阵与 `scripts/crash-loop.sh 10` 均通过，
`cargo fmt --all -- --check`、`cargo clippy --workspace --all-targets`、
`RUSTDOCFLAGS="-D warnings" cargo doc --workspace --no-deps` 均无警告。

## CLI（13 个动词）

```sh
./target/release/furnacedb put <dir> <key> <value>
./target/release/furnacedb get <dir> <key>
./target/release/furnacedb delete <dir> <key>
./target/release/furnacedb scan <dir> [prefix]
./target/release/furnacedb compact <dir> [start] [end]
./target/release/furnacedb checkpoint <dir> <dst>
./target/release/furnacedb ingest <dir> <file> [file...]
./target/release/furnacedb verify <dir>
./target/release/furnacedb dump <dir>
./target/release/furnacedb bench <dir> [n]
./target/release/furnacedb vecbench <dir> [n]
./target/release/furnacedb check <dir>
./target/release/furnacedb sql <dir> <statement...>
```

## SQL 快速上手

```sh
./target/release/furnacedb sql /tmp/sqldb "CREATE TABLE t (id INTEGER PRIMARY KEY, v INTEGER);"
./target/release/furnacedb sql /tmp/sqldb "INSERT INTO t VALUES (1, 7), (2, 14);"
./target/release/furnacedb sql /tmp/sqldb "SELECT * FROM t WHERE v > 10 ORDER BY id;"
./target/release/furnacedb sql /tmp/sqldb "BEGIN; UPDATE t SET v = 21 WHERE id = 1; COMMIT;"
./target/release/furnacedb sql /tmp/sqldb "EXPLAIN SELECT * FROM t;"
```

支持 `JOIN … ON`、`GROUP BY`、`UNIQUE` 索引、savepoints、
`SELECT … FOR UPDATE`、`EXPLAIN [ANALYZE]`。当前 SQL 子集不支持子查询、
LEFT/RIGHT JOIN、UNION、CASE、预编译参数等（与原版范围一致）。

## 事务

默认 `BEGIN` 固定快照，写操作先缓冲在事务镜像与 batch 中；`COMMIT` 在单次 DB 锁内
完成 first-committer-wins / 范围 / DDL 行栅栏 / 读依赖 / schema 冲突检查并原子
提交批次。提交失败/回滚自动释放快照；旧版本在无快照可见后由压缩 GC。默认
`BEGIN` 仍是快照隔离（SI），写偏斜（write skew）可能发生。

需要严格可串行化时显式开启：

```sql
BEGIN SERIALIZABLE;   -- 或 BEGIN TRANSACTION SERIALIZABLE
SELECT balance FROM accounts WHERE id = 2;
UPDATE accounts SET balance = balance - 10 WHERE id = 1;
COMMIT;               -- 若读键/读前缀/范围被并发改变 -> WriteConflict 并回滚
```

开启后 `s_get`/`s_scan` 自动登记精确读键、扫描前缀（行/索引/目录/向量 posting）
及缺失键读取，提交时在同一把 DB 锁内验证并发点写与区间删除；只读事务同样受
保护。冲突返回 `WriteConflict` 并回滚整个事务（乐观并发控制，应用可重试）。
前缀与范围检查偏保守，可能对无关并发写误报；默认 `BEGIN` 保持原 SI 语义与性能。

## 向量检索

```sh
./target/release/furnacedb sql /tmp/vdb "CREATE TABLE docs (id INTEGER PRIMARY KEY, emb VECTOR(2));"
./target/release/furnacedb sql /tmp/vdb "INSERT INTO docs VALUES (1, '[0, 0]'), (2, '[3, 0]');"
./target/release/furnacedb sql /tmp/vdb "SELECT id FROM docs ORDER BY l2_distance(emb, '[0,0]') LIMIT 2;"
./target/release/furnacedb sql /tmp/vdb "CREATE VECTOR INDEX iv ON docs (emb) LISTS 2 METRIC l2 NPROBE 1;"
./target/release/furnacedb sql /tmp/vdb "EXPLAIN SELECT id FROM docs ORDER BY l2_distance(emb, '[0,0]') LIMIT 2;"
```

向量编码为 `dims u16 LE ++ dims × f32 LE`（仅有限值）；IVF posting 使用保留前缀
`\x00__vec__/`，与普通 SQL/SST 数据隔离。`REINDEX INDEX` 重新训练质心（质心
不可变，数据漂移后需重训）；支持质心 SQ8 量化（行级量化仍是后续工作）。

## Raft 与复制

- Raft（`crates/furnacedb-raft`）：确定性的 `tick` 驱动状态机 + 集群模拟器，
  以及真实回环 TCP 传输、客户端协议、per-peer 发送队列、成员变更、快照与持久化；
  模拟器与网络集群节点均落盘到独立 `kv::DB`，支持关闭/重启恢复；64MB 帧上限、
  严格编解码校验、请求去重与客户端超时。
- 复制（`crates/furnacedb-replication`）：共享 journal、repl_core、chain、
  primary_backup、代际围栏（epoch）、ring 控制面与 hinted handoff。

## 互操作验证（与原 Zig 版）

- `crates/furnacedb-kv` 测试对照 Zig 生成的 `testdata/zigvec/*.bin`，逐字节
  比对 Wyhash、Bloom、Snappy、LZ4、WAL、Batch、Manifest、SSTable
  （none/snappy/lz4）编码与解码，并直接打开 Zig 生成的数据库夹具
  `testdata/zigdb`（SST + blob + range del + manifest）。
- CLI 集成测试还会读取 Zig 生成的 `testdata/cli-db`（WAL 重放）、`testdata/sql-db`
  （SQL/向量索引元数据）与 `testdata/zigdb`（SST/blob/rangedel/manifest），核对
  get/scan/check/dump/verify/SQL 输出；与原 Zig CLI 的双向实测见 PR 说明。

## 与原 Zig / Go 版的差异（诚实声明）

- **所有权与资源管理**：Rust RAII/Drop 取代手工 allocator 与 `Deinit`；
  `DB` 是 `Arc<Mutex<_>>` 的廉价克隆句柄，快照与事务 Drop 时自动释放；
  切片/返回值使用 owned `Vec<u8>`，避免悬垂/借用生命周期问题。
- **错误模型**：各 crate 使用 typed `Error` 枚举 + `Result<T>`（实现 `Display`
  与 `std::error::Error`）；缺失键在点读 API 返回 `Error::NotFound`，内部
  `KvStore` trait 用 `Option` 表达“不存在”；SQL 错误保持原有语义分类。
- **API 惯用化**：`Options::default()` / `Options::for_tests()`；
  `WriteOptions { sync }` 默认 `sync=true`；`IterOptions::snapshot: Option<SequenceNum>`
  用 `None` 表示最新（显式空快照用 `Some(0)`），取代 Go 的 `SnapshotSet`；
  `Txn::commit(self)` / `rollback(self)` 消费式状态转换；迭代器移动返回 `Result`。
- **并发**：`DB` 内部互斥锁保护状态，事件回调在解锁后同步派发；Raft/复制网络
  使用标准库线程、`Mutex`/`Condvar`、Nonblocking 发送队列，无 goroutine/async
  运行时依赖。
- **Zstd**：使用 Rust `zstd` crate（标准 zstd frame + 原版 varint 长度前缀，
  捆绑 C 实现离线编译）；压缩字节流不保证与 libzstd/Go 逐字节一致，但标准
  frame 可双向解码；Snappy/LZ4 编码逐字节与原版一致。另：原 Zig 的 blob 读取端
  白名单漏了 codec 2（zstd），Rust 版支持读写 zstd blob（旧 Zig 二进制不能读
  这种记录）。
- **修复的对齐项**：沿用 Go 移植复查中修复的 WAL 旧日志清理、无效 range-key
  预校验、空区间 DeleteRange、同批 `Set`+`DeleteRange` 物化、空 key 懒迭代、
  eager 默认快照、关闭后安全错误、`BlockCache(0)`、zstd level 0、Raft 日志/
  提交恢复、控制键拒绝、TCP dial 锁/客户端 deadline、Chain rejoin 去重、集群
  落盘、SQL `-0.0/+0.0` 索引、索引零命中残余谓词、SQ8 解码质心、DDL 行栅栏
  与原子提交；CLI `sql` 多语句脚本同样回退 `exec_script`。Rust 种子矩阵还额外
  暴露并修复了 Raft `InstallSnapshot` 只删除 `old_base+1..last_index`、遗留
  `last_index` 之上旧持久化日志后缀导致重启报 `Corruption`（或复活幽灵条目）
  的问题，并将混沌测试固定为等待合法任期 leader、按“已尝试版本”校验重写键；
  file-backed SST reader 的 `reopen` 在旧表已被压缩删除路径后（Linux）回退
  `/proc/self/fd/<fd>` 重开独立句柄，使旧快照迭代器克隆仍可读；Raft 节点忽略
  不在本地 voter 配置中的发送者（被移除节点的过期竞选/更高任期不再扰动集群），
  crash-loop 在 verify 前等待被杀进程组完全退出以避免 SIGKILL 异步残留竞争。
- **文档**：原中文学习手册/设计手记保留原貌（历史 Zig 引用），本 README 描述
  Rust 仓库。

## 范围说明

- SST footer/magic、WAL batch 编码、MANIFEST 快照为 FurnaceDB 自定义格式
  （与原 Zig/Go 一致，不与 Pebble/RocksDB 文件互换）。
- 点查按需解码所需数据块（跨块版本链才继续读下一块）；file-backed `TableReader`
  共享 `File` 用位置读（Unix `read_at` / Windows `seek_read`），不共享 seek 光标、
  不靠文件互斥锁串行；扫描/压缩走 `BlockIterator` 逐块解码；解码块缓存尚未实现
  （`BlockCache` 缓存原始 SST/blob 镜像，与参考实现范围一致）。
- `subcompaction_concurrency > 1` 使用确定性并行分块构建；发布顺序保持确定。
- SQL 与向量索引当前为单进程引擎内的教学/嵌入级实现，尚非生产级分布式 SQL。
- 严格可串行化仅通过显式 `BEGIN [TRANSACTION] SERIALIZABLE` 开启；默认 `BEGIN`/
  `Txn::begin` 仍是 SI。读前缀/范围验证是保守 OCC（可能误报），不是谓词锁/SSI/
  2PL 的零误报实现；底层 `Txn` 调用方需自行 `note_read_key`/`note_read_prefix`。
  该特性不改任何 SQL/向量/存储键编码，只增加可选读集验证。
