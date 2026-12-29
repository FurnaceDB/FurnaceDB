# 万能插座、档案袋与三孔插头：存储缝合层

> 一句话：它把“换盘不换脑”的文件抽象（`Vfs/MemFs`）、见名知义的文件名分类（`filenames`）、全库旋钮与事件表（`Options/EventListener`）和上层只认四个动作的窄接口（`KvStore{get,apply,scan,scan_page}`）缝在一起；Rust 源码分布在 `crates/furnacedb-kv/src/{vfs,filenames,options,events,backend,kvstore}.rs`，DB 适配在 `crates/furnacedb-kv/src/db/store.rs:DbStore`（由 `db.rs` 重新导出），行号漂移，以符号名为准。

## 1 生活比喻

装修队同时在工地（真实磁盘）和样板间（内存）干活：电钻只认万能插座（`Vfs`），不问电从哪来；档案袋印着 `MANIFEST/CURRENT/OPTIONS/0007.log/42.sst` 标签（`filenames::parse_filename`），见名知用途；总闸贴满旋钮（`Options`：memtable 后端、压缩风格、缓存容量、Blob 阈值、WAL 开关、只读模式），旁边站着质检员（`EventListener` 的 flush/compaction/WAL/manifest 回调）；楼上的复制、Raft、SQL 部门只认三孔插头（`KvStore`：`get/apply/scan/scan_page`），不管插的是真实数据库 `DbStore` 还是内存假实现 `MemStore`。

“分页取”是插座上最有用的一孔：`scan_page(prefix, start_after, limit)` 像一次拿一页、拿完把书签（上页最后拿到的 key）交给下次；`limit == 0` 是调用方 bug，必须返回 `Error::BadLimit` 而不是猜一个默认值。需要诚实说明接线范围：Rust 版里 `KvStore` 缝（`DbStore` + `MemStore`）确实被复制层、Raft 与 ring 分页搬家消费；`Vfs/MemFs` 作为独立抽象和单测工具保留并导出，但 `DB::open` 核心目前仍直接使用 `std::fs` 与内部 `sst_path/wal_path/blob_path` 辅助函数，尚未把每次磁盘 I/O 都改走 `Vfs`；`filenames::format_sst/format_log` 被 `manifest` 使用，而 `parse_filename` 是纯函数分类工具。

## 2 为什么需要它

- **测试不落盘**：`KvStore` 让复制协议和 Raft 状态机可以在 `MemStore` 上跑确定性单测，同时生产用 `DbStore` 包一层真实 `DB`，上层代码不改；
- **文件名即路由**：恢复、GC、目录扫描靠 `FileType` 分类；分类函数永不失败，未知名字归 `Unknown`，但数字编号必须严格是 ASCII 数字，避免把 `.log`、超长数字误当有效文件；
- **配置集中且先验人品**：`Options::validate` 在 `DB::open` 第一行拦截拼错的 merger/comparer、非法压缩和零尺寸参数，避免跑起来才发现配置没生效；
- **事件不重入死锁**：`DB` 持锁时只把回调装入 `pending_events`，解锁后由 `DB::run` 统一派发，回调里再调 DB 也不会自锁；
- **分页边界清晰**：`scan_page` 用 `start_after` 排他游标提供稳定续扫，ring 的分页 handoff 以此驱动（见 `ring.md`）。

## 3 长什么样

```text
     上层 crate：replication / raft / txn / sql / cli
                        │  trait KvStore (Send + Sync)
          ┌─────────────┴──────────────┐
   DbStore(DB: Arc<Mutex<DbInner>>)   MemStore(Arc<Mutex<HashMap>>)
          │
          ├─ DB 核心：内部路径辅助 + std::fs（当前实现）
          └─ 可复用抽象：Vfs{Disk | Mem(MemFs)}、filenames::parse_filename

配置与事件：
  Options ──validate()──► 错误（UnknownComparer/UnknownMerger/UnsupportedCompression/InvalidOptions）
          └─memtable_options/compaction_options/blob_options/wal_options/cache_options
  EventListener{on_flush_begin,end; on_compaction_begin,end; on_wal_created; on_manifest_created}
          └─ DB 持锁入队 pending_events ──► 解锁后逐个调用
```

| 符号 / 方法 | 语义 | 所有权 / 错误契约 |
|---|---|---|
| `Vfs::{disk,mem,mkdir_all,write_file,read_file,delete_file,delete_tree}` | 磁盘或 `MemFs` 的统一文件操作 | `read_file` 恒返回 owned `Vec<u8>`（拷贝）；缺失返回 `Error::Io { kind: NotFound }`；`delete_tree` 用 `path/` 边界防误删 `db2` |
| `MemFs` | `Arc<Mutex<HashMap<String,Vec<u8>> + HashSet<String>>>` | 可克隆共享；`write_file` 覆盖、`read_file` 拷贝 |
| `parse_filename` | `ParsedFile{file_type: FileType, file_num}` | 纯函数永不失败；`MANIFEST/CURRENT/OPTIONS` 与 `<digits>.log/.sst`，其余 `Unknown(0)` |
| `format_sst/format_log` | 生成 `<num>.sst` / `<num>.log` | 供 manifest/测试使用 |
| `Options` + 五个投影视角 | 配置与校验 | `Default`/`for_tests`；`validate` fail-loud；`WriteOptions { sync: true }` 默认 |
| `EventListener` | Arc 回调束，全部 `Option` | 未设即 no-op；`DB` 解锁后派发；不可在回调里假设持锁 |
| `KvStore` trait | `get -> Result<Option<Vec<u8>>>`、`apply(&[Write])`、`scan`、`scan_page` | `None`/`Some(empty)` 区分不存在与空值；`apply` 一次原子批；`scan*` 按 key 升序返回 owned `Kv` |
| `Write { key, value: Option<Vec<u8>> }` | `Some(v)` 写入（含空）、`None` 删除 | `Write::set/delete` 构造器；`apply` 全部生效或返回错误 |
| `MemStore` / `DbStore` | `KvStore` 的内存与真实库适配 | `DbStore::from_db(&DB)` 克隆句柄；`apply` 组装单个 `Batch`；`scan_page` 用 `IterOptions` + `seek_ge` 跳过 `after` |
| `MemtableBackend::{SkipList,RbTree}` | memtable 有序后端叶子枚举 | `Options.memtable_backend`；`MemTable::new(log_num, backend)` 二选一 |
| `Snapshot` | RAII 快照 guard | 持 `seq` 与 `release_hook`；`release_early`/`Drop` 幂等只触发一次 |

不变量：`delete_tree` 绝不能把前缀相似的兄弟目录一起删；`read_file` 不得把内部可变引用借给调用方；`scan_page` 的 `start_after` 是排他上界，`limit == 0` 必报 `BadLimit`；`KvStore` 必须 `Send + Sync` 以便跨线程共享；`Options.validate` 是 `DB::open` 的第一道门；事件回调只在锁外执行。

## 4 源码实现

- **VFS 抽象**（`crates/furnacedb-kv/src/vfs.rs:Vfs/VfsKind/MemFs`）：`Vfs` 持有 `kind` 与可选 `MemFs`，`Vfs::disk()`/`Vfs::mem(fs)` 构造，`Default` 是磁盘；`mkdir_all`/`write_file`/`read_file`/`delete_file`/`delete_tree` 对两种后端分派。`MemFs` 用 `Arc<Mutex<MemFsInner>>` 共享，`read_file` 用 `.clone()` 返回 owned；`delete_tree` 只删 `root` 与 `format!("{root}/")` 前缀，避免 `db` 误删 `db2`（测试 `vfs_tree_boundary`、`disk_vfs_roundtrip`）。`write_file` 在磁盘后端自动建父目录；I/O 错误统一映射成保留 `ErrorKind` 的 `Error::Io`。
- **文件名分类**（`crates/furnacedb-kv/src/filenames.rs:FileType/ParsedFile/parse_filename/format_sst/format_log`）：`FileType` 枚举 `Manifest/Current/Options/WalLog/Sstable/Unknown`；`parse_filename` 先精确匹配三个固定名，再按 `.log`/`.sst` 后缀检查 stem 非空且全 ASCII 数字且能解析为 `u64`，否则返回 `Unknown`，永不 panic；`manifest.rs` 用 `format_sst/format_log` 拼路径，`DB` 核心仍是自己的 `sst_path/wal_path/blob_path` 辅助函数（同一命名规范但未统一调用 `filenames`）。
- **配置与校验**（`crates/furnacedb-kv/src/options.rs:Options/WriteOptions/CompactionStyle/Snapshot`）：`Options::default()` 是生产默认（4MB memtable、4KB block、L0 阈值 4、8MB 块缓存、comparer 默认字节序、merger 默认逗号追加、`disable_wal=false`、`blob_threshold_bytes=0` 等）；`Options::for_tests()` 缩小 memtable/block/target file 用于快速确定性测试。`validate` 检查 merger/comparer 是否可解析、`compression`/`blob_compression` 是否受支持，以及 `memtable_size_bytes/block_size/target_file_size/subcompaction_concurrency` 非零；`DB::open` 入口 `opts.validate()?`。`WriteOptions::default().sync == true`；`CompactionStyle` 有 `Leveled/Universal/Fifo`；`Snapshot::new`/`with_release` 配 `release_early` 与 `Drop`，用 `closed` 标志保证释放钩子只跑一次（测试 `snapshot_hook_runs_once_on_early_release_and_drop`）。各 `*_options()` 返回窄视图结构，减少调用点依赖整张 `Options`。
- **事件回调**（`crates/furnacedb-kv/src/events.rs:EventListener/FlushInfo/CompactionInfo/WalInfo`）：回调类型 `Arc<dyn Fn(&Info) + Send + Sync>`，`EventListener::flush_begin/flush_end/compaction_begin/compaction_end/wal_created/manifest_created` 在 `Option` 为 `Some` 时调用；`Debug` 只显示各槽位是否配置。`DbInner` 的 `queue_*` 在持锁时把 `Box<dyn FnOnce() + Send>` 推进 `pending_events`，`DB::run/run_plain` 在释放 `MutexGuard` 后遍历执行，因此回调里再调 `DB` 不会死锁（测试 `listener_dispatches_configured_callbacks`、`db_listener_can_reenter_without_deadlock`）。
- **窄接口**（`crates/furnacedb-kv/src/kvstore.rs:KvStore/Write/Kv/MemStore` 与 `db/store.rs:DbStore/from_db`）：`KvStore: Send + Sync` 只有四个方法；`get` 用 `Result<Option<Vec<u8>>>` 把“不存在”和“存在但空值”分开；`apply` 接收 `&[Write]` 并保证原子多写；`scan` 前缀过滤后按 key 升序返回 owned `Vec<Kv>`；`scan_page` 先用 `limit == 0` 返回 `Error::BadLimit`，再按前缀过滤并按 `start_after` 排他续扫，最多 `limit` 条。`MemStore` 用 `Arc<Mutex<HashMap>>`，`scan_page` 先物化排序全量再切片（测试 `memstore_roundtrip_and_paging`、`memstore_is_shareable`）；`DbStore` 包 `DB` 克隆，`apply` 组装一个 `Batch` 调 `DB::apply`，`scan` 走 `new_iter(IterOptions{prefix})`，`scan_page` 走 `new_iter` + `seek_ge(after)` 并在等于 `after` 时 `next()`，返回 owned `Kv`，迭代器 `err()` 通过 `?` 冒泡。`DbStore` 测试 `db_store_adapter_roundtrip` 验证了两种后端行为一致。
- **后端叶子**（`crates/furnacedb-kv/src/backend.rs:MemtableBackend`）：只有 `SkipList`/`RbTree` 两个 `Copy` 枚举值，不依赖 `Options` 或 `DB`，切断循环依赖；`MemTable::new` 按它初始化 `skip` 或 `rb`，`Options::memtable_backend` 与 `memtable_options()` 暴露旋钮。**当前边界**：`Vfs` 没有被 `DB` 核心的 `fs::read/write` 调用链替换，`filenames::parse_filename` 也未成为 `DB` 的唯一路径解析入口；若扩展 VFS 为全库 I/O 底座，需要把 `db/`、`manifest.rs/table_reader.rs/sstable.rs` 的 `std::fs` 调用统一迁到 `Vfs` 并补并发/错误映射测试。

## 5 在本仓库的演进

- **原 Zig 阶段**：`.commit/68f5aed-lsm-foundation.md` 记录初版就同时落下 `vfs/filenames/options/events` 等地基模块；`.commit/f74f507-security-hardening.md` 修复 MemFS `deleteTree` 前缀误删与 `readFile` 返回内部引用（改 owned copy）；`.commit/5e6ecd3-decouple-storage-layers.md` 抽出 `KvStore` 窄接口（复制层只认 `get + 原子 apply`）、`MemtableBackend` 叶子、`Options.validate` fail-loud、五个配置投影视角与 `compaction` 纯函数抽取；`.commit/db978fd-ring-round-three.md` 为 ring 分页搬家加 `scanPage` 存储缝。
- **Rust 完全移植 `fbaf754`**：对应重写为 `crates/furnacedb-kv/src/vfs.rs`、`filenames.rs`、`options.rs`、`events.rs`、`backend.rs`、`kvstore.rs` 与 `db/store.rs:DbStore`；`KvStore` 方法改为 `&self + Result`，用 `Write.value: Option<Vec<u8>>` 表达 set/delete，`Kv`/`Write` 全 owned；`EventListener` 用 `Arc<dyn Fn + Send + Sync>` 并在解锁后派发（避免重入死锁）；`Snapshot` 用 RAII hook 自动释放。`.commit/fbaf754-rust-port.md` 记录了 435 测试的移植验证矩阵、`testdata/zigdb` 夹具互操作与 `Options::validate` 首行校验。
- **后续**：`5e6ecd3`、`6d28f21`（git 历史可查）之后，PR #1 的 Rust 补齐 `c2c5a15` 为 `TableReader::reopen` 增加 Linux `/proc/self/fd/<fd>` 回退，让旧快照迭代器在 SST 路径被压缩删除后克隆仍可读，并补了 `lazy_iterator_forward_backward_seek_clone_parity`；`db978fd` 的 `scanPage` 缝被 `crates/furnacedb-replication/src/ring/handoff.rs` 的分页 handoff 消费（`KvStore::scan_page` 在 `KvStore` trait 中）。Zig 历史提交不在当前浅历史中，手记文件保留在 `.commit/`。

## 6 动手玩

```sh
cargo test -p furnacedb-kv --lib vfs_tree_boundary
cargo test -p furnacedb-kv --lib disk_vfs_roundtrip
cargo test -p furnacedb-kv --lib filename_parse_and_format
cargo test -p furnacedb-kv --lib defaults_and_test_options
cargo test -p furnacedb-kv --lib validate_rejects_bad_config
cargo test -p furnacedb-kv --lib listener_dispatches_configured_callbacks
cargo test -p furnacedb-kv --lib db_listener_can_reenter_without_deadlock
cargo test -p furnacedb-kv --lib memstore_roundtrip_and_paging
cargo test -p furnacedb-kv --lib db_store_adapter_roundtrip
```

小实验：用 `MemFs` 验证边界，用 `MemStore` 走 `KvStore` 分页接口，并看文件名分类：

```rust
use furnacedb_kv::{
    parse_filename, store_put, FileType, KvStore, MemFs, MemStore, Vfs,
};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let fs = MemFs::new();
    let v = Vfs::mem(fs.clone());
    v.write_file("db/a", b"1")?;
    v.write_file("db2/b", b"2")?;
    v.delete_tree("db")?;
    assert!(!fs.exists("db/a"));
    assert!(fs.exists("db2/b"));
    assert_eq!(v.read_file("db2/b")?, b"2".as_slice());

    assert_eq!(parse_filename("42.sst").file_type, FileType::Sstable);
    assert_eq!(parse_filename("x.log").file_type, FileType::Unknown);

    let mem = MemStore::new();
    let store: &dyn KvStore = &mem;
    store_put(store, b"b/1", b"v1")?;
    store_put(store, b"b/2", b"v2")?;
    store_put(store, b"b/3", b"v3")?;
    let p1 = store.scan_page(b"b/", None, 2)?;
    assert_eq!(p1.len(), 2);
    let p2 = store.scan_page(b"b/", Some(&p1[1].key), 2)?;
    assert_eq!(p2.len(), 1);
    assert!(matches!(store.scan_page(b"b/", None, 0), Err(furnacedb_kv::Error::BadLimit)));
    Ok(())
}
```

## 7 自测 3 问

1. `KvStore::get` 为什么返回 `Result<Option<Vec<u8>>>`，而 `DB::get` 返回 `Result<Vec<u8>>`？
   <details><summary>答案</summary>`DB::get` 把“不存在”当成 `Error::NotFound`，符合点读 API 的错误风格；`KvStore` 是给复制/Raft 等上层用的窄接口，需要把“键不存在”（`Ok(None)`）与“存在但值是空字节”（`Ok(Some(Vec::new()))`）明确区分，语义上更像状态机读取，而不是错误。`DbStore::get` 负责把 `DB::get` 的 `NotFound` 映射成 `Ok(None)`。</details>

2. `scan_page` 的 `start_after` 是包含还是不包含？`limit == 0` 和空结果分别代表什么？
   <details><summary>答案</summary>`start_after` 是排他游标：只返回 key 严格大于它的条目，这样调用方把上页最后一个 key 传回来就能无缝续扫且不重复。`limit == 0` 是调用方非法参数，`MemStore` 与 `DbStore` 均返回 `Error::BadLimit`。对 `KvStore::scan_page` 本身，返回空表示该前缀在游标后没有更多条目；但更高层的 ring 分页收集因为有所有权/保留键过滤，用 `PagedBatch.next: Option<Vec<u8>>` 区分“空页但还需继续扫”和 `None` 真正耗尽（见 `ring.md`）。</details>

3. `EventListener` 为什么不在持锁期间直接调用回调？`Options::validate` 和 `resolve_comparer` 为什么策略不同？
   <details><summary>答案</summary>回调由用户提供，可能再次调用 `DB` 的 `get/set/flush` 或打日志；若持锁调用会同一线程重入 `Mutex` 死锁。`DbInner` 因此把事件包装成 `FnOnce` 放进 `pending_events`，`DB::run` 释放锁后执行。`resolve_comparer` 是读兼容路径，未知名字回退默认值（fail-open）；`Options::validate` 在 `DB::open` 首行用严格解析阻止新库带错配置启动（fail-loud）。</details>

## 8 误区与扩展

- **误区 1：“有了 `Vfs`，Rust 版所有文件 I/O 都已走统一 VFS”** → 纠正：`Vfs/MemFs` 是独立可用的缝与单测工具，但当前 `DB::open`、Manifest、SST/WAL/Blob 读写仍直接调用 `std::fs` 与内部路径函数；真正贯穿复制/Raft 的窄接口是 `KvStore`（`DbStore`/`MemStore`）。不要把 `Vfs` 单元测试通过误认为全库 I/O 已被 mock。
- **误区 2：“文件名随便取，反正靠目录扫描”** → 纠正：`parse_filename` 严格区分 `MANIFEST/CURRENT/OPTIONS` 与纯数字 `.log/.sst`，非法名字归 `Unknown`；manifest 路径构造依赖 `format_sst/format_log`。文件名是恢复、GC、清理的路由依据，错名可能导致文件被当成未知而留下垃圾或误判。
- **误区 3：“`scan_page` 空结果就是结束”** → 纠正：`KvStore::scan_page` 的空结果在简单后端表示没有更多匹配；但 ring 的 `collect_handoff_keys_paged` 会跳过非本 owner 与 `0x00` 保留键，它返回的 `PagedBatch` 用 `next` 显式表达“是否还有下一页”，即使 `keys` 为空也可能需要继续。停止条件是 `next == None`，不是 `keys.is_empty()`。
- **误区 4：“`MemFs::read_file` 返回借用切片，改它不会影响存储”** → 纠正：`Vfs::read_file` 返回 owned `Vec<u8>` 拷贝，调用方修改返回值不会污染 `MemFs` 内部状态；这也是避免分配器错配/悬垂引用的刻意设计（测试 `vfs_tree_boundary` 验证读回与删除）。
- **下一步读**：[manifest.md](./manifest.md)（文件名与版本集消费侧）→ [wal.md](./wal.md)（WAL 同步与恢复）→ [ring.md](./ring.md)（`scan_page` 最大客户）→ [.algorithms/ring-vnode.md](../.algorithms/ring-vnode.md)（分页 handoff 与游标）→ [docs/10-工具箱-旋钮与质检员.md](../docs/10-工具箱-旋钮与质检员.md) → [.commit/5e6ecd3-decouple-storage-layers.md](../.commit/5e6ecd3-decouple-storage-layers.md) → [.commit/fbaf754-rust-port.md](../.commit/fbaf754-rust-port.md)。
