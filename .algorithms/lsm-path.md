# LSM 读写全路径：餐厅后厨的接单、黑板与冷库（put/get/flush/恢复）

> 一句话：解决“写得快、读得对、崩溃不丢”——像 24 小时餐厅：点单先撕小票（WAL）、写小黑板（MemTable）、黑板满了拍照装订（flush 到 L0）、理架员搬进分层冷库（compaction）；源码锚点 `crates/furnacedb-kv/src/db.rs:DB::{open,apply,get,flush,compact,check_levels}` 及同目录 `wal.rs`、`memtable.rs`、`sstable.rs`、`manifest.rs`。行号会漂移，一律以符号名为准。

## 1 生活比喻

后厨只有一块小黑板（MemTable）和一座七层冷库（LSM 的 L0–L6）：前台每接到一张点单 `put(k,v)`，先在小票本上记一笔（WAL，持久凭据），再抄到小黑板的内存有序表里，立刻回复“收到”。

黑板写满（默认 `memtable_size_bytes = 4 MiB`；测试配置 `Options::for_tests()` 是 32 KiB），伙计把它拍成一张不可再改的快照（immutable MemTable），装订成一本冷库册子（SSTable）放到 L0 暂存筐；L0 册子太多（默认 `l0_compaction_threshold = 4`），理架员把 L0 与下层合并到 L1–L6，每层最多只留互不重叠的若干册子。

读者来查 `get("hello")` 时，伙计从最新到最旧翻：先看小黑板与快照，再倒序看 L0，然后从 L1 到 L6 按各册子的最小/最大键跳过不可能命中的楼层，找到最新可见版本（并现场合算 Merge 操作数）。重启时，小票本按顺序重放，把黑板上还没来得及装订的账补回来。

## 2 为什么需要它

| 偷懒做法 | 会出什么事 | 仓库里的对应历史 |
|---|---|---|
| 只写内存 | 进程被 kill-9，已确认的写全丢 | `68f5aed` 一次立住 WAL+MemTable+SSTable 三件套 |
| 黑板无限增长 | 内存不断涨，重启回放漫长 | flush 冻结活跃表、轮转新 WAL；Rust 见 `DB::flush` / `rotate_memtable_locked` |
| L0 只进不出 | 点查要翻越来越多样表，读放大失控 | `e4c6e03` 引入区间 compaction 与缓存；Rust 见 `compact_level_inner_locked` |
| 层间重叠不校验 | 旧版本遮住新版本，静默读错还不知情 | `b7ec730` 加 `checkLevels` 自检；Rust 见 `DB::check_levels` |
| 合并语义写死在读路径 | 改分隔符要改多处，flush 前后读值可能不一致 | `014ab8d` 收拢为可插拔 `Merger`；Rust 见 `merger.rs:Merger` |

## 3 怎么做

写路径（`DB::apply` → `DbInner::apply_locked`）：

```
put(k,v) / Batch
  → [1 校验 range-key，分配连续 seq：base..base+len)
  → [2 Batch::encode，整批作为一个 WAL 记录 add_record]
  → [3 WriteOptions { sync: true } 时 sync_wal_locked → WalWriter::sync]
  → [4 MemTable::apply_batch（默认 SkipList，可切 RBTree，按内部键排序）]
  → [5 range_del/range_key 追加并物化点删]
  → [6 maybe_rotate_and_flush_locked：黑板满则冻结 → flush_immutables_locked]
  → [7 按阈值触发 maybe_auto_compact_locked]
```

读路径（`DB::get`/`get_at` → `DbInner::get_at_locked`）：

```
get(k, snapshot)
  → MemTable::get_chain
  → immutable MemTables（从新到旧）
  → L0 各表（从新到旧，表间可重叠，全部要问）
  → L1..L6：按 FileMeta.smallest/largest 判断 key 是否落在区间，命中才查表
  → 每层结果用 Chain{merges, base, deleted, terminated} 累积
  → fold_level_chain_locked 在终止/有基值时用 Merger::assemble 合算
  → 没有终止符但有 Merge 操作数则继续向下找基值；最终 NotFound 或 owned Vec<u8>
```

打开/恢复（`DB::open`）：

```
opts.validate() → 读 MANIFEST（缺失则按 create_if_missing 决定）
  → 扫描 [1, next_file+4) 的 WAL 文件 → read_file_records 拆帧校验
  → Batch::decode 重放有效批次到 replay MemTable，记录 range_del spans
  → 回放结束按原 seq 物化 range_del；持久化新 MANIFEST 与 WAL 编号
  → 无有效日志则建新的空 MemTable + 新 WAL 编号
```

| 操作 | 复杂度 | 代价与放大 |
|---|---|---|
| MemTable 写入/查询 | 期望 O(log n)（跳表），红黑树最坏 O(log n) | 纯内存；节点含固定开销，`approx_size` 用于触发轮转 |
| flush | O(n) 顺序写块并编码 | 写放大约 1，顺序 I/O 最划算；同时写 blob（若配置阈值） |
| 点查 `get` | O(层数 × log 块数) + 块内解码 | 读放大随层数增加；Bloom 过滤与 L1+ 区间剪枝降低开销 |
| compaction | O(n log k) 多路归并 | 写放大主来源；用 range/leveled/并行摊薄 |
| 崩溃恢复 | O(WAL 字节数) | WAL 越长恢复越慢，靠 flush 后删除旧 WAL 截断 |

不变量：内部键按 `user asc, seq desc, kind desc` 排序（`crates/furnacedb-kv/src/keys.rs`）；快照读只看 `seq <= snapshot`；L0 表可重叠，L1+ 层内按最小用户键排序且区间不重叠；`check_levels` 同时检查文件内键序、首尾键与 `FileMeta.smallest_enc/largest_enc` 一致、L1+ 相邻表首尾严格不重叠。

## 4 源码实现

- `crates/furnacedb-kv/src/db.rs`：`DB { inner: Arc<Mutex<DbInner>>, lock_cv: Arc<Condvar> }` 是廉价可克隆、线程安全的句柄；`db.rs` 保留类型/装配/调度，`DbInner` 持有 `mem`、`immutables`、`version: Version`、`next_file`、`last_seq`、`wal_num`、`log: WalWriter`、`snapshots`、范围删除/范围键、`file_cache`、`block_cache`、`txns: TxnTracker` 等，具体方法按职责分在 `src/db/{open,write,read,txn,keyspans,flush,compact,maintenance}.rs`（完整职责表见 [架构分层与职责边界](../docs/26-架构分层与职责边界.md) §2）。`TxnTracker`（`db/txn.rs`）统一持有活跃事务、`recent_writes`、`last_range_seq`、`pending_unique` 与 `LockManager`。`lock_inner` 对 poisoned mutex 取回内部值；`run`/`run_plain` 在持锁时把事件经 `db/events.rs` 塞进 `pending_events`，解锁后再同步派发，避免监听回调重入死锁。
- 写入：`apply_locked` 先校验 `range_keys` 的 kind 与 `[start,end)` 非空（否则 `EmptyRange`/`Corruption`），`b.seq = base`，写 WAL；`sync` 失败会返回 `Error::Io`，此时尚未改 MemTable，调用方可决定重试。`MemTable::apply_batch` 把点操作按 `base + i` 写入；`range_dels` 逐个分配 `rseq`，`materialize_range_del` 用懒迭代器把区间内旧键写成 `DEL`，保证重启重放后不“复活”。
- 读取：`get_at_locked` 从 MemTable、逆序 immutables、逆序 L0、再 L1..L6 收集 `Chain`。`fold_level_chain_locked` 对 blob handle 通过 `resolve_value_locked` 解析；遇到 `DEL/SINGLE_DEL/DELETE_SIZED` 立即终止；遇到 `SET` 作为 base 并调用 `opts.merger()`；`finish_found` 把 `None` 映射成 `Error::NotFound`。
- 打开与生命周期：`DB::open` 校验配置、重建 `Version` 与序列号水位，重放日志；`close` 幂等，`dirty` 时依次 `sync_wal_locked`、`persist_manifest_locked`、`persist_keyspans_locked` 并暴露错误；`Snapshot` 用 RAII `Drop` 回调释放 pin；`DB::new_iter` 构造 detached 懒迭代器，构造时固定 `last_seq`（`IterOptions::snapshot: Option<SequenceNum>`，`None` 表示最新、`Some(0)` 表示空快照）。
- `flush_immutables_locked`（`db/flush.rs`）把每个不可变表经 `TableBuilder::with_level` 编码成 SST，写盘、`fsync_path`、可选 `paranoid_checks` 回读校验，加入 L0；删除对应 WAL 前先调用 `persist_keyspans_if_dirty_locked` 把 `RANGEDELS/RANGEKEYS` 侧车原子落稳（否则只存在于 WAL 的区间键会随 WAL 消失），最后调用 `maybe_auto_compact_locked`。
- 协作模块：`memtable.rs:MemTable`（`SkipList`/`RBTree` 双后端）、`wal.rs:WalWriter`、`manifest.rs:Version::{encode_with_format,persist,load_version}`、`table_reader.rs:TableReader`、`lazy_iter.rs`/`iterator.rs`、`errors.rs:Error`。Rust 版所有值用 owned `Vec<u8>`，错误用 `Result<T>`，无手工 allocator/free。

## 5 在本仓库的演进

- 历史 Zig 阶段：`68f5aed` 首提交一次摆出 WAL、MemTable、SSTable、manifest 与 CLI；`e4c6e03` 补 `DeleteSized`、区间压缩与缓存接线；`b7ec730` 加只读保护与 `checkLevels` 自检；`870ba01` 加表统计缓存、迭代器剪枝与增量 WAL 追加；`c64527f` 做按需块读；`723bf33` 并行子压缩；`014ab8d` 把合并语义收成可插拔 `Merger`。这些设计记录在 `../.commit/` 对应手记里。
- Rust 完整移植 `fbaf754`（当前分支祖先）：删除 Zig 源码与构建脚本，建立 7 个 crate 的 Cargo workspace；`DB` 改成 `Arc<Mutex<DbInner>>`，`Snapshot` 用 `Drop` 自动释放，错误统一为 typed `Error` 枚举；保留 Zig/Go 字节兼容格式，带入 lazy `BlockIterator`/`MergeIter` 与流式 `FileRoller`。设计详见 `../.commit/fbaf754-rust-port.md`。
- 后续修复 `c2c5a15`：补 PR #1 的 Rust 懒迭代器端到端 parity 测试，并修复旧 SST 被压缩删除后 `TableReader::reopen()` 在 Linux 走 `/proc/self/fd/<fd>` 重新打开独立句柄，否则快照迭代器克隆会 `NotFound`。
- 架构分层 `85366eb`：`db.rs` 按职责拆为 `db/` 子模块，事务簿记收拢进 `TxnTracker`；同时修复侧车落盘顺序（flush 删 WAL 前）与 checkpoint 静默跳过缺失活 Blob 的问题。
- 相邻稳定性修复：`6a0ad94` 稳定回环 TCP 墙钟测试；`807fb27` 修被移除 Raft 节点继续竞选以及 crash-loop 在 SIGKILL 后等待整个进程组退出。它们不改变 LSM 主路径语义，但让全工作区回归与崩溃断言可重复。

## 6 动手玩

1. 分层冒烟与自检（都是 Rust 单测）：

```sh
cargo test -p furnacedb-kv --lib db_basic_put_get_delete_reopen_wal
cargo test -p furnacedb-kv --lib db_batch_atomic_and_flush_sst
cargo test -p furnacedb-kv --lib db_snapshot_isolation_and_compaction_gc
cargo test -p furnacedb-kv --lib db_sstables_check_levels_checkpoint
```

2. 编译 CLI 走一遍 `put/get/scan/verify`：

```sh
cargo build --release --workspace
./target/release/furnacedb put /tmp/demo hello world
./target/release/furnacedb get /tmp/demo hello
./target/release/furnacedb scan /tmp/demo
./target/release/furnacedb verify /tmp/demo
```

预期：`get` 输出 `world`；`scan` 在 stdout 打 `hello\tworld`、stderr 打扫描计数；`verify` 输出 `ok: ... levels, ... files, ... entries`。

3. 真 kill-9 前缀断言：

```sh
BIN=./target/release/furnacedb DIR=/tmp/crashdb ./scripts/crash-loop.sh 3
```

预期：每轮 `iter N ok`，最后 `ALL 3 ITERS PASSED`；每批 50 行 INSERT 要么整批在、要么整批不在。

4. 小 Rust 实验（快照读 + flush/compact/迭代）：

```rust
use furnacedb_kv::{Batch, DB, IterOptions, Options};

fn main() -> furnacedb_kv::Result<()> {
    let db = DB::open("/tmp/lsm-demo", Options::for_tests())?;
    db.set(b"a", b"1")?;
    let snap = db.new_snapshot()?;
    db.set(b"a", b"2")?;
    assert_eq!(db.get_at(b"a", snap.seq())?, b"1"); // 旧快照
    assert_eq!(db.get(b"a")?, b"2");                 // 最新

    let mut b = Batch::new();
    b.set(b"svc/user-0001", b"alice").delete(b"svc/user-0002");
    db.apply(&mut b)?;
    db.flush()?;
    db.compact(None, None)?;
    let stats = db.check_levels()?;
    println!("checked {} files / {} entries", stats.files_checked, stats.entries_checked);

    let mut it = db.new_iter(IterOptions::default())?;
    it.seek_to_first()?;
    while it.valid() {
        println!("{:?} = {:?}", it.key(), it.value());
        it.next()?;
    }
    if let Some(e) = it.err() { return Err(e.clone()); }
    Ok(())
}
```

## 7 自测 3 问

1. **问：为什么必须先写 WAL 再写 MemTable？反过来行吗？**
   <details><summary>答案</summary>反过来不行：WAL 是崩溃后的凭据。先写 WAL 并 sync 成功后再改 MemTable，crash 后能重放；若先改内存，进程在确认写之前死掉就丢账。`apply_locked` 里 WAL `sync` 报错时 MemTable 尚未更新。</details>

2. **问：`get` 为什么不能“翻到第一本有 key 的表就返回”？**
   <details><summary>答案</summary>因为表越靠上不一定包含最新可见版本：L0 表各自覆盖不同写入，层间也可能有更新的墓碑或 `MERGE` 操作数。必须按 MemTable→immutable→L0（倒序）→L1..L6 累积 `Chain`，最后用 `Merger::assemble` 结算，并遵守 `seq <= snapshot`。</details>

3. **问：`check_levels` 到底检查什么？它保证磁盘数据没丢吗？**
   <details><summary>答案</summary>它检查现存版本的结构自洽：每张表能完整解码、表内内部键有序、首尾键与 manifest 元数据一致、L1+ 相邻表按用户键严格不重叠。它不保证未 fsync 的尾巴还在，也不替代副本/备份；`verify` 通过只说明“现存数据自洽且前缀合法”。</details>

## 8 误区与扩展

- **误解“flush 就是 compaction”。** 纠正：flush 是把内存黑板装订成 L0 新表（纵向落盘）；compaction 是把 L0 与下层按 key 归并、做快照 GC 后重排到更深层（横向理架）。
- **误解“compaction 会把 Merge 操作数合成值”。** 纠正：本仓 compaction 只搬操作数并做版本 GC，读时由配置的 `Merger` 装配；这样换算子才能追溯历史数据。见 `../docs/pluggable-merger.md` 与 `../.commit/014ab8d-pluggable-merger.md`。
- **误解“迭代器能看到构造之后的写入”。** 纠正：`DB::new_iter` 在构造时固定 `snapshot = last_seq`（显式 `Some(0)` 则看不到任何数据）；后续写入只在旧快照 GC 前保留版本，迭代器不会“偷看未来”。
- **误解“点查每次都从磁盘读整张 SST”。** 纠正：数据面有 `FileCache`/`BlockCache` 缓存与按块解码；但缓存的是 SST 文件镜像字节而非解码块，热点 key 仍会重复解块。详见 `ondemand-read.md`。

延伸阅读：[城市大脑](../docs/07-DB-城市大脑.md)、[存储分层缝](../.data-structures/storage-seam.md)、[MemTable](../.data-structures/memtable.md)、[SSTable](../.data-structures/sstable.md)、[LSM 地基手记](../.commit/68f5aed-lsm-foundation.md)、[Rust 移植手记](../.commit/fbaf754-rust-port.md)、[WAL 恢复](wal-recovery.md)、[压缩理架](compaction.md)。
