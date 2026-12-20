# FurnaceDB (`furnacedb`) — Go 版

FurnaceDB 是一个用 **Go** 编写的 LSM-tree 键值存储，带 SQL、快照隔离事务、
Raft 共识、三种复制协议（主备 / 链式 / 同步）与 IVF 向量检索。

> 本仓库是原 Zig 版 FurnaceDB（原生 `std.Io`、手工 allocator、`src/kv/*.zig` 等）
> 的 Go 完整移植。文件格式与协议格式保持兼容：WAL / SSTable / MANIFEST /
> blob 记录 / SQL 行编码与向量键编码均可与原 Zig 实现双向读写（见「互操作验证」）。
> `docs/`、`.algorithms/`、`.data-structures/` 与 `.commit/` 保留了原始设计手记
> 与中文课程手册（历史内容中引用的 Zig 路径对应原参考实现）。

## 特性地图

- **KV 内核**：内部键（`user ++ trailer(seq+kind)`）、MemTable（默认跳表，
  `Options.MemtableBackend` 可切红黑树）、32KB 块 CRC 帧 WAL、SSTable
  （前缀压缩、Bloom filter、块 CRC、按需块读取 + 两槽 scratch 环、文件背衬
  reader / `BlockIterator` 块游标）、7 层版本化 manifest、原子 batch、
  eager/lazy k 路归并迭代器 + 快照、flush/压缩（leveled/range/universal/FIFO、
  流式压缩、`subcompaction_concurrency` 并行子压缩）。
- **可插拔策略**：Comparer、Merger（默认逗号追加 / 分号测试符）、块压缩
  （None / Snappy / LZ4 / Zstd）、Block/File cache、前缀与表属性过滤、
  blob 大值分离 + GC、`DeleteSized`。
- **SQL**：词法/语法/执行器，DDL/DML、`JOIN..ON`、`GROUP BY`/`HAVING`、
  聚合、`ORDER BY`/`LIMIT`/`OFFSET`、`DISTINCT`、`EXPLAIN [ANALYZE]`、
  `UNIQUE` 二索引、`BEGIN`/`COMMIT`/`ROLLBACK`/savepoint、`SELECT … FOR UPDATE`。
- **事务**：基于快照隔离的 MVCC，first-committer-wins 冲突检测、行锁、
  schema 冲突检测、savepoint 部分回滚、最老快照版本 GC。
- **向量检索**：`VECTOR(n)` 列、`l2_distance` / `cosine_distance` /
  `inner_product`、`CREATE VECTOR INDEX … LISTS … NPROBE … METRIC … [QUANTIZE sq8]`、
  `REINDEX INDEX`、IVF posting、SQ8 质心量化、精确 KNN 回退。
- **分布式**：Raft（选举、日志复制、提交/apply、ReadIndex、快照、单步成员变更、
  请求去重/转发、准入控制、TCP 真实传输 + 确定性模拟器）以及主备 / 链式 /
  同步复制、epoch fencing、Riak 风格 ring 控制面（稳定 claim、两阶段成员变更、
  偏好列表、quorum 策略、分页 handoff、hinted handoff、反熵摘要）。
- **工程验证**：种子化 metamorphic 模型对拍、恶意输入电池、`kill -9`
  crash-loop、固定真值向量与 Zig 数据库互操作测试。

## 目录布局

```
kv/              package kv           LSM 核心（原 src/kv/*.zig 全部）
vec/             package vec          向量编码/距离/SQ8/IVF（原 src/vec/*.zig）
txn/             package txn          快照隔离事务（原 src/txn/txn.zig）
sql/             package sql          SQL 词法/语法/值/表达式/执行器（原 src/sql/*.zig）
raft/            package raft         Raft 类型/日志/状态机/持久化/模拟器/TCP 网络
replication/     package replication  多副本协议/ring/hints（原 src/replication/*.zig）
cmd/furnacedb/   package main         CLI（13 个动词，原 src/main.zig）
kv/testdata/     Zig 真值向量与 Zig 生成的数据库夹具（跨语言互操作测试）
```

各包都有包文档（核心包在 `doc.go`，CLI 在 `main.go`），导出类型与主要 API
带 godoc 注释；各文件顶部注明 `对应 Zig: <原文件>`，便于与历史设计文档双向对照。

## 构建与测试

要求 Go 1.25+（开发环境 Go 1.27）。唯一第三方依赖是
`github.com/klauspost/compress`（纯 Go Zstd 编解码）。

```sh
go build -o furnacedb ./cmd/furnacedb
go test -count=1 ./...
go test -race -count=1 ./...
go vet ./...
gofmt -l .                              # 必须无输出
./scripts/crash-loop.sh 10              # 需要先构建 ./furnacedb
```

`FURNACE_SEED=N` 可覆盖 metamorphic / hostile 测试的随机种子（CI 扫 1..6）。

## CLI（13 个动词）

```sh
./furnacedb put <dir> <key> <value>
./furnacedb get <dir> <key>
./furnacedb delete <dir> <key>
./furnacedb scan <dir> [prefix]
./furnacedb compact <dir> [start] [end]
./furnacedb checkpoint <dir> <dst>
./furnacedb ingest <dir> <file> [file...]
./furnacedb verify <dir>
./furnacedb dump <dir>
./furnacedb bench <dir> [n]
./furnacedb vecbench <dir> [n]
./furnacedb check <dir>
./furnacedb sql <dir> <statement...>
```

## SQL 快速上手

```sh
./furnacedb sql /tmp/sqldb "CREATE TABLE t (id INTEGER PRIMARY KEY, v INTEGER);"
./furnacedb sql /tmp/sqldb "INSERT INTO t VALUES (1, 7), (2, 14);"
./furnacedb sql /tmp/sqldb "SELECT * FROM t WHERE v > 10 ORDER BY id;"
./furnacedb sql /tmp/sqldb "BEGIN; UPDATE t SET v = 21 WHERE id = 1; COMMIT;"
./furnacedb sql /tmp/sqldb "EXPLAIN SELECT * FROM t;"
```

支持 `JOIN … ON`、`GROUP BY`、`UNIQUE` 索引、savepoints、
`SELECT … FOR UPDATE`、`EXPLAIN [ANALYZE]`。当前 SQL 子集不支持子查询、
LEFT/RIGHT JOIN、UNION、CASE、预编译参数等（与原版范围一致）。

## 事务

`BEGIN` 固定快照，写操作先缓冲在事务镜像与 batch 中；`COMMIT` 对快照之后
已提交的键做 first-committer-wins 冲突检查。提交失败/回滚自动释放快照；
旧版本在无快照可见后由压缩 GC。写偏斜（write skew）在 SI 下仍可能发生。

## 向量检索

```sh
./furnacedb sql /tmp/vdb "CREATE TABLE docs (id INTEGER PRIMARY KEY, emb VECTOR(2));"
./furnacedb sql /tmp/vdb "INSERT INTO docs VALUES (1, '[0, 0]'), (2, '[3, 0]');"
./furnacedb sql /tmp/vdb "SELECT id FROM docs ORDER BY l2_distance(emb, '[0,0]') LIMIT 2;"
./furnacedb sql /tmp/vdb "CREATE VECTOR INDEX iv ON docs (emb) LISTS 2 METRIC l2 NPROBE 1;"
./furnacedb sql /tmp/vdb "EXPLAIN SELECT id FROM docs ORDER BY l2_distance(emb, '[0,0]') LIMIT 2;"
```

向量编码为 `dims u16 LE ++ dims × f32 LE`（仅有限值）；IVF posting 使用保留前缀
`\x00__vec__/`，与普通 SQL/SST 数据隔离。`REINDEX INDEX` 重新训练质心（质心
不可变，数据漂移后需重训）；支持质心 SQ8 量化（行级量化仍是后续工作）。

## Raft 与复制

- Raft 节点实现（`raft/`）：确定性的 `tick` 驱动状态机 + 集群模拟器，以及真实
  回环 TCP 传输（`raft_net.go`）、客户端协议、per-peer 发送队列、成员变更、
  快照与持久化；提供 64MB 帧上限、连接重建等。
- 复制协议（`replication/`）：共享 journal、repl_core、chain、primary_backup、
  代际围栏（epoch）、ring 控制面与 hinted handoff。

## 互操作验证（与原 Zig 版）

Go 实现与原 Zig 实现共享文件格式，并通过固定真值与数据库夹具验证：

- `kv/reference_vectors_test.go`：对照 Zig 生成的 `kv/testdata/zigvec/*.bin`，
  逐字节比对 Wyhash、Bloom、Snappy、LZ4、WAL、Batch、Manifest、
  SSTable（none/snappy/lz4）编码与解码。
- `kv/zig_interop_test.go`：直接打开 Zig 生成的数据库夹具
  `kv/testdata/zigdb`（SST + blob + range del + manifest），校验 `Get` /
  迭代 / `CheckLevels`。
- CLI 双向实测：Go CLI 建库写 SQL/向量索引/压缩，Zig CLI
  `verify/scan/get/sql` 可读；反之亦然。

## 与原 Zig 版的差异（诚实声明）

- **内存管理**：Go GC 取代手工 allocator/deinit；所有切片/字符串由 Go 管理。
- **错误模型**：zig error 集合映射为 Go `error` + 哨兵（`errors.Is`）；
  缺失键返回 `kv.ErrNotFound`；`DB.Close() error` 返回持久化错误。
- **API 惯用化**：`Options.Default()`/`ForTests()` → `DefaultOptions()`/`TestOptions()`；
  `WriteOptions{}` 零值为 `Sync=false`，便捷方法（`Set` 等）默认同步落盘；
  `IterOptions{}` 零值快照表示最新（需要显式快照 0 时设 `SnapshotSet=true`）。
- **并发**：`DB` 用互斥锁保护内部状态，事件回调在解锁后同步派发，避免回调重入死锁。
- **Zstd**：用纯 Go 实现（标准 zstd frame + 原版 varint 长度前缀），与系统
  libzstd 的压缩字节不保证逐字节一致，但标准 frame 已验证可双向解码；Snappy/LZ4
  编码逐字节与原版一致。无 libzstd 环境也可用。另：原 Zig 的 blob 读取端白名单
  漏了 codec 2（zstd），Go 版已修复从而读写都支持 zstd blob；旧 Zig 二进制不能读
  这种 blob 记录，其余格式（含 zstd 压缩的 SST block）双向兼容。
- **少量增强 / 修复**：`GCBlobs` 还会按目录扫描清理任意编号的孤儿 blob；
  `TableReader` 支持文件背衬与块游标；懒合并迭代器/流式压缩为本仓库
  先前的优化方向（在 Go 版一并实现）；CLI `sql` 遇到多语句脚本
  （如 `BEGIN; … COMMIT;`）会回退 `ExecScript`（原 Zig CLI 在这里会报
  parse error）；Zstd 单条 blob 记录读取端补上 codec 2 支持。
  另外修复了原实现若干一致性/健壮性问题：WAL 重放后的旧日志在 flush 时
  一并清理（不再被后续重启重复重放）、无效 range-key 写入在落 WAL 前拒绝、
  空区间 `DeleteRange` 不越界扫描、同批 `Set` + `DeleteRange` 正确遮蔽、
  空 key 的懒迭代 `Prev`/`SeekLT(nil)`、eager 默认快照、关闭后 API 不再 panic、
  raft 覆盖写持久化/恢复 `CommitIndex`/快照 base 校验、控制前缀键拒绝、
  复制协议 reserved key 拒绝、TCP dial 不再持锁阻塞心跳、客户端超时、
  Chain kill+rejoin 去重、Raft 模拟器/TCP 集群节点真正落盘等。
  SQL/事务侧还修复了：`-0.0/+0.0` 的索引/PK 编码统一、索引 seek 零行时回退
  全表求值残余谓词、SQ8 向量索引回填与维护统一使用解码后的质心、DDL 行栅栏/
  向量质心读依赖冲突检测，以及事务提交在同一把 DB 锁内完成冲突检查与批次应用。
- **文档**：原中文学习手册/设计手记保留原貌（历史 Zig 引用），本 README
  描述 Go 仓库。

## 范围说明

- SST footer/magic、WAL batch 编码、MANIFEST 快照为 FurnaceDB 自定义格式
  （与原 Zig 版一致，不与 Pebble/RocksDB 文件互换）。
- 点查在内存 reader 上最多解两块（两槽 scratch 环）；扫描/压缩走
  `BlockIterator` 逐块解码；解码块缓存尚未实现（与参考实现范围一致）。
- `subcompaction_concurrency > 1` 使用确定性并行分块构建；发布顺序保持确定。
- SQL 与向量索引当前为单进程引擎内的教学/嵌入级实现，尚非生产级分布式 SQL。
