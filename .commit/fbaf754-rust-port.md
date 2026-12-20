# 完整 Rust 移植：把 FurnaceDB 装进所有权与类型系统

> 提交：`fbaf754` —— 删除 `src/**/*.zig`、`build.zig`、`build.zig.zon`；新增 Cargo
> workspace `crates/furnacedb-{kv,vec,txn,sql,raft,replication,cli}`、`testdata/`
> 真值夹具；更新 `README.md`、CI 与 `scripts/crash-loop.sh`。

## 为什么做

需求是把 FurnaceDB 完整转化为 Rust，符合 Rust 风格，仔细完善并避免 bug。原仓库
是 Zig 0.16 实现（约 3 万行）：LSM 存储、SQL、快照隔离事务、IVF 向量检索、Raft
模拟器 + 真实 TCP 传输、三种复制协议与 CLI。此前的 Go 移植（PR #2）已经把全部
格式与语义跑通并修掉一批原实现隐患，因此本轮把 Go 实现 + Zig 真值向量作为行为
参考，但数据结构、资源生命周期、错误处理与并发模型全部按 Rust 习惯重新设计。

## 方案是怎么选出来的

1. **单个 crate 平铺全部源码（弃）** —— 子系统边界只能靠目录约定；采用 Cargo
   workspace 按原模块拆成 7 个 crate，依赖方向严格单向：
   `kv/vec` 叶子 → `txn`（kv）→ `sql`（kv,vec,txn）；`raft`（kv）→ `replication`
   （kv,raft）；`cli`（kv,sql）。每个 crate 可独立测试，CLI 二进制名保持
   `furnacedb`，用法与 Zig 版一致。
2. **机械照搬 Go 接口（弃）** —— Go 的 `(T, error)` + 哨兵 `errors.Is`、
   `SnapshotSet` 布尔、`Deinit`/`FreeKVs` 空壳、返回借用切片靠调用方复制等不是
   Rust 习惯；Rust 版采用 typed `Error` 枚举 + `Result<T>`（实现 `Display` 与
   `std::error::Error`）、`Option<SequenceNum>` 快照、RAII `Drop` 释放快照/事务/
   连接、owned `Vec<u8>`、`Value` 等枚举、`&self` + `Arc<Mutex<DbInner>>` 的
   可克隆 `DB` 句柄。
3. **继续 `dlopen(libzstd)` / 手写 FFI（弃）** —— 采用 `zstd` crate（标准 frame
   编解码，随附 C 源离线编译），只保留原版 `varint(uncompressed_len) ++ frame`
   分帧与块 trailer；Snappy/LZ4/Wyhash/CRC32C/混合编码仍按原格式纯 Rust 实现，
   保证与 Zig 真值向量逐字节一致。
4. **在 Go 分支或 PR #1 上直接改（弃）** —— PR #1（懒合并/流式压缩）与 PR #2
   （Go 移植）保持独立；Rust 从 `main` 新建 `feat/rust-port`，同样实现 PR #1
   的 `BlockIterator`/FileRoller/懒合并/流式压缩，并继承 Go 复审中修复的所有
   正确性问题。

## 关键机制

- **`furnacedb-kv`（LSM 核心）**：`DB { inner: Arc<Mutex<DbInner>> }` 提供廉价
  克隆与线程安全；`TableReader` 以 `Arc` 共享内存/文件背衬，`BlockIterator` 只解
  当前块，`MergeIterator`/`LazyIterator`/eager 迭代器组成双后端。文件格式与
  Zig/Go 逐字节兼容：内部键 trailer、batch/WAL 32KB 分块 CRC 帧、SST
  前缀编码/Bloom/块 CRC/footer、7 层 manifest、blob handle/record、keyspan
  sidecar。压缩实现 leveled/range/universal/FIFO、流式 `FileRoller` 与并行分块；
  失败时清理暂存文件且不改版本。事件监听回调用 `Arc<dyn Fn + Send + Sync>`，
  持锁入队、解锁后同步派发，避免回调重入死锁。快照是 RAII guard，事务与其
  Drop 自动释放 pin；已关闭句柄返回 `ErrClosed` 而非 panic。
- **`furnacedb-vec`（向量）**：规范编码（dims u16 LE + f32 LE）、严格有限值
  检查、三种距离、SQ8 编解码、IVF key 布局、确定性 SplitMix64 训练/分配与
  tie 排序；`decode` 与 Zig 一样允许结构合法但含 NaN payload 的字节，`encode`/
  `parse_text`/SQ8 拒绝非有限值。
- **`furnacedb-txn` + `furnacedb-sql`**：`Txn` 缓冲镜像与 batch，`commit(self)`
  消费式提交，经 `DB::commit_txn` 在单次 DB 锁内原子检查点写冲突、范围冲突、
  读依赖、DDL 行栅栏与 schema 字节后应用批次；Drop 自动回滚。SQL 具有完整
  词法/语法/值/作用域/求值/执行器，保持 Go/Zig 的 SQL 目录/行/索引/向量键
  字节编码（含 REAL 顺序键 `-0.0` 归一化），事务错误映射、savepoint、
  `FOR UPDATE`、UNIQUE 与 IVF/SQ8 posting 维护、EXPLAIN/ANALYZE 一致。
- **`furnacedb-raft` + `furnacedb-replication`**：确定性 tick 模拟器与真实
  回环 TCP 传输共享同一套 `Node`/wire codec；每节点打开真实目录下 `kv::DB` 并
  在关闭后重开恢复。TCP 使用标准库线程 + 互斥锁/条件变量：每 peer 有界 FIFO
  发送队列、独立 sender、accept/dial 循环、分块大帧、dial 不持 peers 锁、
  客户端请求拥有 per-attempt deadline、Stop/Close join 全部线程与套接字。
  复制协议在真实 DB 上实现共享 journal/epoch fencing、chain、primary-backup、
  Raft facade 与 ring（稳定 claim/staged plan/preflist/quorum/分页 handoff/
  hinted handoff/反熵），reserved key 写入在任何路径都拒绝。
- **`furnacedb-cli`**：13 个动词用标准库实现；退出码、输出格式、`scan` 的
  stderr 统计、`sql` 的 `|` 表格输出与多语句脚本 `exec_script` 回退均对齐参考
  实现；`vecbench` 用固定种子生成簇向量并输出召回/延迟矩阵。

## 过程中抓到/修复的 bug

- **Raft 快照安装遗留持久化日志后缀（真实 bug，原 Zig/Go 同样存在）**：种子
  混沌测试在 `FURNACE_SEED=10` 触发 follower `restart` 返回 `Corruption`。定位到
  `Message::Snapshot` 清空内存日志后只删除 `old_base+1..snapshot.last_index` 的
  旧日志行；若 follower 此前有位于新 `snapshot.last_index` 之上的未提交日志后缀，
  这些行会留在磁盘。随后以新 base 追加较短日志再重启，`Node::open` 会把残留行
  当幽灵条目加载（或在其任期低于快照任期时报 `Corruption`）。修复：
  安装快照前记录 `old_last = log.last_index()`，删除 `old_base+1..max(old_last,
  snapshot.last_index)` 全部旧后缀，再安装快照；新增回归测试
  `snapshot_install_discards_stale_persisted_suffix` 验证磁盘无残留且重启后
  `base=5`、日志为空。
- **混沌测试自身的种子漂移**：`heal` 后立刻 `leader()` 可能返回尚未收到更高任期
  消息的旧少数派 leader，drill 提案写入它后在新多数派选举时被截断，`wait_committed`
  超时（Go 参考实现在 seed 2/3/4/6 同样失败）。新增 `settle_leader`，要求 live
  非隔离节点的最大任期不超过 leader 任期才视为稳定；阶段 2 复用键的值校验改为
  “最终值必须属于该键已成功 `propose` 的版本集合，且不低于最后一次 `wait_applied`
  成功的版本”（超时未确认的写仍可能合法提交）；`restart` 错误不再吞掉而是直接
  让测试失败。修复后 seed 0/1..10/99/100/777/12345 全通过。
- **库代码零 panic 收口**：把非测试路径的固定长度小端读取统一为
  `get_u16_le/get_u32_le/get_u64_le`（越界返回 `None`），删除所有
  `.unwrap()/.expect()/panic!`（SQL parser 名为 `expect` 的返回 `Result` 方法除外），
  覆盖块/句柄/日志/wire 解码与 `Option` 比较；同步清掉全部 clippy 警告与
  rustdoc 断链（`cargo doc` 在 `-D warnings` 下通过）。

## 验证矩阵

- `cargo fmt --all -- --check`、`cargo clippy --workspace --all-targets`、
  `RUSTDOCFLAGS="-D warnings" cargo doc --workspace --no-deps`、
  `cargo test --workspace`（debug/release）、`cargo build --release --workspace`。
- `FURNACE_SEED=1..6` 全工作区种子矩阵全部 435/435 通过；
  `BIN=./target/release/furnacedb ./scripts/crash-loop.sh 10` 通过 10/10。
- 固定 Zig 向量（wyhash/bloom/snappy/lz4/wal/batch/sst×3/manifest）逐字节；
  Zig 生成的 `testdata/zigdb`、`testdata/sql-db`、`testdata/cli-db` 夹具与
  `testdata/zigvec` 可开可读可校验。
- 与原 Zig CLI 双向实测：KV 读写与 checkpoint、SQL/向量索引（含 SQ8）建表/
  插入/查询/更新/REINDEX；Zig 生成的 none/snappy/lz4/zstd SST 与 blob 数据库
  （除原 Zig zstd blob 读取端 codec 2 白名单缺陷外）均可被 Zig `verify/get/scan`；
  Go 生成的 `zgen-*` 四类压缩库（含 zstd）均可被 Rust 打开读取。
- SQL 差分：固定 120 语句仅有意保留的 CLI 多语句脚本（及后续事务行）差异；
  65 条随机语句仅 1 条多语句脚本差异；向量 SQL 随机序列 Rust vs Go 46/301/801
  条语句均 0 差异；`vec` 独立探针对 30 向量/3 metric/训练/SQ8/距离 bit 与 Go
  逐字节逐 bit 一致。
- 测试统计：**435 个测试通过、0 失败、0 ignored** ——
  `furnacedb-kv` 140、`furnacedb-raft` 91、`furnacedb-sql` 76、
  `furnacedb-replication` 69、`furnacedb-vec` 23、`furnacedb-txn` 22、
  `furnacedb-cli` 3 单元 + 11 集成 = 14；doc-test 0。

## 诚实声明

- 历史中文课程/设计手记保留原貌，其中的 Zig 命令/路径不再能在本仓库直接运行；
  Rust 使用说明以 `README.md` 为准。
- Zstd 使用 `zstd` crate（标准 frame）；压缩字节流不保证与 libzstd 逐字节一致
  但可双向解码。原 Zig blob 读取端不支持 codec 2，Rust 版读端支持。
- SQL/向量仍是单进程、教学/嵌入级实现（无子查询/UNION/LEFT JOIN/预编译参数/
  行级量化等）；写偏斜在 SI 下仍可能发生。SQL 索引 seek 零命中时回退顺序扫描
  以保留残余谓词错误；`-0.0` 与 `+0.0` 在顺序键中规范化为同一值。
- 与参考实现一样，解码块缓存、生产级分布式 SQL 等不在本次范围内。
