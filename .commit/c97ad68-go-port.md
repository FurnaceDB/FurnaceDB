# 完整 Go 移植：把整个 FurnaceDB 换引擎，而不是包一层壳

> 提交：`c97ad68` —— 删除 `src/**/*.zig`、`build.zig`、`build.zig.zon`，新增
> `kv/`（原 `src/kv/*.zig`）、`vec/`、`txn/`、`sql/`、`raft/`、`replication/`、
> `cmd/furnacedb/` 与 `go.mod`/`go.sum`；更新 `README.md`、CI 与 crash-loop。

## 为什么做

需求是“把 FurnaceDB 完整转化成 Go”，并且“仔细完善、避免 bug”。原仓库是
Zig 0.16 实现（约 3 万行），包含 LSM 存储、SQL、快照隔离事务、IVF 向量检索、
Raft 模拟器 + 真实 TCP 传输、三种复制协议与 CLI。仅仅能编译通过不够：需要
保持磁盘/协议格式、错误语义、快照与事务不变量，并用原 Zig 实现当“真值”
做跨语言对拍。PR #1 的懒合并迭代器与流式压缩属于目标仓库当前实现的一部分，
也一起移植。

## 方案是怎么选出来的

1. **用 cgo 调 Zig 库 / 做一层薄包装（毙）**——没有完成“转化成 Go”，还需要
   Zig 工具链；事务锁与迭代器生命周期跨 FFI 只会更容易出 bug。
2. **保留 Zig 源码与构建，并排加一份 Go 代码（毙）**——两套实现会分叉；
   需求是转换仓库，Go 版应成为唯一可构建实现（历史设计文档保留）。
3. **直接换成 Pebble/RocksDB 等现成 Go 引擎（毙）**——磁盘格式、WAL、SST、
   manifest、向量键布局与 SQL 行编码都会变，无法和原 Zig 数据库双向互读，
   也会丢掉原项目教学/协议级细节（Raft/复制/自定义格式）。
4. **逐行机械直译 Zig（弃）**——Go 没有手工 allocator/defer deinit，错误是值；
   采用 Go 惯用法：导出包 API、error + 哨兵 `errors.Is`、`go test` 表驱动测试，
   同时用固定真值向量锁住字节级行为。少数兼容辅助（如 `Deinit`/`FreeKVs`）
   留成 no-op 或资源释放钩子。
5. **只移植 main 分支、跳过 OPEN 的 PR #1（毙）**——PR #1 的懒合并迭代器、
   `BlockIterator`、`FileRoller` 与流式压缩是仓库现有代码/测试的一部分；
   跳过会缺功能与测试，因此在 Go 版一并实现。

包按原 `src/` 模块一一对应：`kv`、`vec`、`txn`、`sql`、`raft`、`replication`、
`cmd/furnacedb`；每个文件顶部保留 `对应 Zig: <原文件>` 便于对照历史手记。

## 关键机制

- **KV 内核**：内部键与 trailer 编码、跳表/红黑树 MemTable、WAL 32KB 分片 +
  CRC 帧、SST（前缀编码、Bloom、块 CRC、按需块读取 + 两槽 scratch 环、
  file-backed reader + `BlockIterator`）、7 层 version/manifest、原子 batch、
  eager/lazy 双后端迭代器、leveled/range/universal/FIFO 压缩、流式与并行
  子压缩、blob 大值分离与 GC、checkpoint/ingest/excise、只读/禁 WAL/WALDir、
  format 棘轮与事件监听。`DB` 用一把互斥锁串行化内部状态，事件回调先入队、
  解锁后同步派发，避免回调重入死锁。
- **事务**：`txn` 实现快照隔离 + first-committer-wins：点/ranged 冲突跟踪、
  schema 冲突、行锁、唯一索引 pending 前缀、savepoint 部分回滚与快照 pin
  释放；`sql` 与 `txn` 仅依赖 `kv.DB` 的窄事务钩子。
- **SQL 与向量**：完整前端（词法/语法/值/作用域/求值）+ 执行器（DDL/DML、
  JOIN/GROUP/HAVING、聚合、DISTINCT、ORDER/LIMIT/OFFSET、EXPLAIN [ANALYZE]、
  UNIQUE 二级索引、事务/savepoint/FOR UPDATE、SQL 目录视图、持久化）；
  `vec` 保持规范编码（dims u16 LE + f32 LE）、距离/量化/IVF key 布局与确定性
  训练/分配；`sql` 维护向量 posting 与 REINDEX。
- **Raft 与复制**：`raft` 保留确定性 tick 集群模拟器、严格 wire codec（64MB
  帧上限、拒绝未知 tag/version/尾部垃圾）、日志/快照/成员变更/去重/ReadIndex/
  准入控制、真实回环 TCP 传输 + per-peer 发送队列 + 客户端端口，并补齐
  replication 需要的 `NodeUp/NodeAppliedIndex/MaxCommitIndex/MaxAppliedIndex`
  状态接口。`replication` 保留共享 journal/epoch fencing、chain、
  primary-backup、Raft 门面与 Riak 风格 ring（claim/staged/preflist/quorum/
  handoff/迁移/反熵）、hinted handoff。
- **格式互操作**：Zstd 用纯 Go `klauspost/compress`（保留 varint 未压缩长度
  前缀 + 标准 zstd frame，不再依赖运行时 `dlopen(libzstd)`）；Snappy/LZ4 逐字节
  对齐 Zig；`kv/testdata/zigvec` 与 `zigdb` 固定真值和数据库夹具用于跨语言测试。
- **CLI 与工程化**：13 个动词原样迁移；CI 改为 Go fmt/vet/test/race、crash
  loop 与种子矩阵；新增跨语言修复与 Go 惯用 API（`Open`/`DefaultOptions`/
  `TestOptions`/`SnapshotSet` 等）。

## 过程中抓到的 bug

- **懒迭代器的 SET blob 解析漏了**：`collectGroup` 对 `.set` 直接用原始
  `Value`，blob handle 会原样漏给调用方；改为与 merge 分支一样走
  `resolveValue`，并以 `lazy_iter` 回归测试覆盖。
- **空 SET 值与不存在混淆**：Go 的 `nil` 切片 vs 空切片必须区分；克隆/拼接
  路径统一用 `presentBytes`/`cloneBytesPresent`，保持“存在且为空”返回非 nil
  空切片。
- **快照 seq=0 被当成“未指定”**：`IterOptions{}` 零值语义与显式空库快照冲突；
  增加 `SnapshotSet`，`txn`/内部快照迭代器显式设置，空快照读不到后来写入。
- **Zig blob 读取端白名单漏 zstd**：原实现写入允许 codec 2，读取却只放行
  0/1/3，并在错误路径重复释放 key（Double free）；Go 版读取接受 0..3 并正确
  解压 zstd blob（旧的 Zig 二进制仍读不了这种记录，属参考实现缺陷）。
- **CLI `sql` 多语句脚本被 `Query` 先拒**：`BEGIN; UPDATE…; COMMIT;` 在
  原 CLI 直接报 parse error；Go 版在 `ErrNotAQuery`/`ErrBadSQL` 时回退
  `ExecScript`，并加 CLI 回归测试。
- **Go 测试对拍修复**：hostile WAL 测试原先用切片地址比较控制组（可能 panic），
  改为显式标记；懒迭代/流式压缩坏块测试精确断言部分输出 + `ErrCorruption`。
- **独立审查 + 差分又抓出一批硬伤（最终提交前已修并加回归测试）**：
  - *KV*：懒迭代 `Prev`/`SeekLT(nil)` 把空 key 规范化成 nil 上界导致跳到末尾；
    eager 迭代器默认 `IterOptions{}` 的 Snapshot=0 过滤掉全部条目；MemTable
    `ApproxSize` 漏算节点开销使 flush 时机偏晚；Zstd `DecodeAll` 在长度校验前
    展开整帧（改用 `WithDecodeAllCapLimit` 以声明长度封顶）；空区间
    `DeleteRange`/`ExciseSpan` 上界为空串时扫描无界；Close 后若干方法触碰已清空
    的 map/cache 会 panic（补 `checkOpen`/安全零值）；`BlockCache(0)` 不淘汰导致
    无界增长；compaction 把 `ZstdLevel=0` 映射成 3 而 flush 按 1 压缩；
    无效 range-key 先写 WAL 后校验失败导致重启拒绝打开（改为先校验、重放容忍
    旧脏记录）；Open 重放旧 WAL 后新开日志号，flush 只删新日志导致旧 WAL 被
    重复重放（改为 flush 时一并清理该 memtable 的全部旧 WAL，并保证新日志号
    不撞旧文件）；同一 batch 内 `Set` + `DeleteRange` 时 materialize 只看旧
    快照漏删本批新键（改为用批次后的 lastSeq 迭代物化）。
  - *Raft*：follower 覆盖分歧后缀时只持久化 `> oldLast` 的条目，覆盖区间没有
    落盘；恢复时 `commit` 只写进 `Node.CommitIndex` 而活路径读
    `Log.CommitIndex`（现在同步并在打开时重放已提交未应用条目）；压缩过
    日志的 follower 收到 `BaseIndex=0` Append 会切片下溢 panic（拒绝并回
    `BaseIndex+1` 提示）；`InstallSnapshot` 校验不拒绝 raft 控制前缀键。
  - *网络/复制*：dialer 持有 `peersMu` 做阻塞拨号会让 Pump/HasPeer 卡 500ms
    （改为短锁快照候选、锁外拨号，关闭/移除后的迟到连接直接丢弃）；客户端
    `Request` 读写无 deadline（每次尝试加 deadline，测试可注入）；Chain
    `Kill` 后不 `Reconfigure` 直接 `Rejoin` 会把同一节点追加两次 `Order`，
    写入重复 apply 并 ErrOutOfOrder；`ApplyOp`/Chain/PB/facade 未拒绝控制
    前缀 key（会覆盖 `applied`/`epoch`，重设 fencing）；facade Failover 在
    无状态接口时静默跳过 settle（改为动手前返回 ErrStatusUnavailable）；
    Cluster/NetCluster 曾用进程内 MemStore，Close 后重开丢状态（改为每节点
    真正 `kv.DB` 落盘，重开从磁盘恢复，并覆写持久化回归测试）。

## 验证矩阵

- `gofmt -l .` 无输出；`go vet ./...`；`go build ./...`；`GOOS=linux
  GOARCH=arm64/386 go build ./...` 均通过。
- `go test -count=1 ./...`、`go test -race -count=1 ./...`、`-count=3`、
  `-shuffle=on -count=2`、`-cpu=1,4` 全通过；`FURNACE_SEED=1..6` 种子矩阵
  全通过；`scripts/crash-loop.sh 10` 10 轮全通过。
- 测试数量：339 个顶层测试（kv 95、sql 71、raft 66、replication 68、vec 22、
  txn 12、CLI 5，无 skip）；覆盖固定 Zig 向量（wyhash/bloom/snappy/lz4/wal/
  batch/sst×3/manifest）、Zig 生成的数据库夹具、恶意输入电池与上述回归用例。
- 互操作实测：Go CLI 读 Zig 夹具（cli/sql/sst 库）；Zig CLI 读并 `verify`
  Go 建库、SQL、向量索引（含 SQ8）、checkpoint；none/snappy/lz4/zstd 压缩
  SST 均由 Zig 读取，Zig 写的 zstd SST 也由 Go 读取；zstd frame 与系统
  libzstd 双向解压；120 条 SQL 差分脚本 + 65 条随机 SQL 序列除修复的 CLI
  多语句脚本外退出码与成功输出一致。
- 文档：`README.md` 说明 Go 布局/API 差异与互操作边界；原 `docs/`、
  `.algorithms/`、`.data-structures/`、`.commit/` 历史手记原样保留。

## 诚实声明

- 历史中文课程/设计手记中的 Zig 命令和路径保留原貌，不再能直接在本仓库运行；
  Go 使用说明以 `README.md` 为准。
- Zstd 压缩字流不保证与 libzstd 逐字节一致（标准 frame 可互解）；Zig 参考实现
  的 blob 读取端不认识 codec 2（Go 版已修）；CLI `sql` 多语句回退是对原 CLI
  缺陷的主动修复。
- SQL 与向量索引仍是单进程、教学/嵌入级范围（无子查询/UNION/LEFT JOIN/
  预编译参数/行级量化等，与原实现边界一致）；写偏斜在 SI 下仍可能发生。
- Go 版用 GC 取代手工 allocator，不再验证锁/内存泄漏（用 race/goroutine
  生命周期与压力测试替代）；`Deinit`/`FreeKVs` 仅作兼容壳。
