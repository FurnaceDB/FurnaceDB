# 压缩理架：三权分立、流式滚动与孤岛并行（compaction）

> 一句话：解决“L0 越堆越乱、读放大爆炸、大归并占满前台”——像闭馆理架：选书员挑范围、搬书队用流式滚动只开一册工作台、登记员按序原子换目录；源码锚点 `crates/furnacedb-kv/src/compaction.rs:FileRoller/chunk_bounds/gc_group_with_snap` 与 `crates/furnacedb-kv/src/db.rs:DB::compact/compact_level_inner_locked/compact_level_streaming_locked/emit_parallel_locked/DB::check_levels`。行号会漂移，以符号名为准。

## 1 生活比喻

闭馆后图书馆要理架，三拨人分工且互不抢活：

- **选书员**：看 L0 册子是否超过阈值（默认 4 本）、L1+ 某层体积是否超过 `target_file_size << level`，决定这次从哪层搬到下一层、是否只搬 `[start,end)` 区间。
- **搬书队**：不是把整层先倒进大厅，而是只开一张工作台（一个 `TableBuilder`），按用户键顺序读旧册子、做版本 GC、把幸存条目流式写进新册子；写满 `target_file_size` 就封册交给登记员，再开下一册。
- **登记员**：新册子先落盘、fsync、可选回读校验，再按顺序登记进 `Version`（manifest 用临时文件+fsync+rename 原子替换），最后才从版本图摘掉旧册子并删文件。读者看不到“半新半旧”的目录。
- **并行分馆**（subcompaction）：若配置多路并发，选书员先把用户键区间切成互不交叠的子区间，各 worker 在 `std::thread::scope` 里独立建册；登记仍由主线程按序发表，保证结果确定且层内有序。

## 2 为什么需要它

| 不做或做歪 | 后果 | 仓库里的对应历史 |
|---|---|---|
| 无 compaction | L0 无限重叠，点查要翻全部册子，读放大爆炸 | `68f5aed` 起就有 flush/compaction 闭环 |
| 只做全量压缩 | 小范围热点也被拖去搬全层，写放大浪费 | `e4c6e03` 引入 `compactLevelRange` 区间压缩 |
| 一次性把输入全收进内存 | 大表压缩内存峰值高、GC 停顿长 | 原 Zig PR #1 的流式压缩 + 懒合并方向（Rust 用 `FileRoller`，安全补齐见 `c2c5a15`） |
| 单线程搬书 | CPU 编码成瓶颈，多核闲置 | `723bf33` 并行子压缩与有序发表（Rust 用 `std::thread::scope`） |
| 发表无序或目录非原子 | 并发读看到半截版本图，快照可见性错乱 | `b7ec730` 加 `check_levels` 自检；Rust `persist_manifest_locked` 原子替换 |
| GC 不看快照 | 删掉仍被旧快照需要的版本，或留下永不清理的墓碑 | `3851c7a` 把 GC 策略收进 compaction 模块；Rust `gc_group_with_snap` |

## 3 怎么做

主流程（`compact_level_streaming_locked`）：

```
pick: 触发条件检查（L0 数量 / 层体积 / 手动 compact / range）
  → scan_compaction_survivors:
       打开源层重叠表 + 目标层重叠表 → MergeIter 多路归并
       按 user key 分组 → gc_group_with_snap / gc_group_no_snaps 算幸存下标
  → emit(enc_key, value): FileRoller::add
       当前 TableBuilder 累积到 target_file_size → roll_file → emit BuiltFile
  → emit 回调：分配文件号、写 SST、fsync、paranoid 回读、加入 pending FileMeta
  → 扫描结束：roller.finish() → 把所有 pending 表加入目标层
  → remove_file 源/目标输入表 + 清缓存 + 删旧 SST 文件
  → persist_manifest_locked（tmp + fsync + rename）→ metrics.compactions += 1
  → queue_compaction_end 事件（解锁后派发）
```

并行子压缩（`emit_parallel_locked`）：

```
chunk_bounds(owned, kept, parts)  // 切点遇同 user key 向前滑，绝不切散版本组
  → chunks → thread::scope 并行 build_chunk_files(opts, owned, chunk)
  → join 每个线程：panic 映射为 Error::Io，任一 Err 立即返回且不上版本图
  → 主线程按 chunk 顺序 publish_built_files_locked（写盘/fsync/校验/add_file）
```

| 风格/路径 | 何时用 | 代价与边界 |
|---|---|---|
| Leveled（默认） | 通用读写均衡 | L0 达阈值压 L0→L1；L1+ 单层超 `target_file_size << level` 再压下一层；L1+ 无重叠 |
| Range compaction | 手动修热点区间 `[start,end)` | 只碰与区间重叠的表，最省 I/O；见 `DB::compact_level_range` |
| Universal | 兜底清理、层间散乱 | `compact_universal` 逐层向下合并，最终只剩少量深层表；触发阈值见 `maybe_universal_compact_locked` |
| FIFO | 只保留最新 N 文件/字节（测试/缓存场景） | 按 `file_num` 删最老表，不归并；`maybe_fifo_compact_locked` |
| 并行 subcompaction | 大层归并 + 多核 | `subcompaction_concurrency` 默认 1；切分与线程调度有成本，小压缩反而不划算 |

版本 GC 规则（`compaction.rs:gc_group_with_snap`）：同一 user key 的版本按 seq 降序排成一组。所有 `seq > oldest_snapshot` 的版本必须保留；`oldest` 以下只保留最新终止符（`SET` 或墓碑）及其必要历史；`MERGE` 操作数绝不在此处合算成值，墓碑遇到链时按语义截断更老版本。无快照时走 `gc_group_no_snaps`。快照水位来自 `DbInner.snapshots` 的最小值（`Snapshot` Drop 时自动释放）。

## 4 源码实现

- `crates/furnacedb-kv/src/compaction.rs`：`Entry { enc, val }`、`BuiltFile { bytes, smallest, largest, sseq, lseq }`、`BuildOptions { block_size, compression, zstd_level, target_file_size }`；`FileRoller { opts, emit: Option<EmitFunc>, builder: Option<TableBuilder>, cur_size, first_in_file, file_small, file_large, file_sseq, file_lseq }`。`FileRoller::add` 每次调用才按需建 `TableBuilder::with_level`，累计原始键值字节，到阈值调用 `roll_file` finish 并把 `BuiltFile` 交给 `EmitFunc`（回调返回 `Err` 立即中止）；`finish` 只封最后一册。`build_chunk_files` 用 `Rc<RefCell<Vec<BuiltFile>>>` 收集滚动结果；`chunk_bounds` 用 `decode_internal_parts` + `compare_user` 把分块点吸附到用户键边界。
- `crates/furnacedb-kv/src/db.rs`：
  - `scan_compaction_survivors` 用 `TableReader::open_file` 打开输入表并加入 `MergeIter`，对每个表按 `file_in_range`/`overlaps` 剪枝；逐 user-key 组调用 `emit_compaction_group`，维护 `input_nums/input_levels` 供提交后删除。
  - `compact_level_streaming_locked` 用 `Rc<Cell<u64>>` 共享 `next_file`、`Rc<RefCell<Vec<FileMeta>>>` 收集待发表文件；`emit_file` 回调写盘失败会删掉当前文件并返回 `Err`，扫描失败且尚未提交时会把已写但未转移的 pending 文件删掉（对应测试 `streaming_compaction_failure_leaves_version_and_disk_clean`）。成功才 `version.add_file`、删输入、`persist_manifest_locked`。
  - `compact_level_inner_locked` 检查 `level < NUM_LEVELS - 1`、目标压缩可用（`is_supported`）、调用 begin 事件；`parts <= 1` 走流式，否则把幸存条目收进 `owned: Vec<Entry>` 再 `emit_partitioned_locked`/`emit_parallel_locked`。`emit_parallel_locked` 用 `std::thread::scope` 捕获借用并在 join 后把 panic 转成 `Error::Io`；`publish_built_files_locked` 串行分配文件号、写入、`fsync_path`、`paranoid_verify_table_locked`、失败删文件、`version.add_file`。
  - 自动策略在 `maybe_auto_compact_locked`：`CompactionStyle::{Leveled,Universal,Fifo}`；Leveled 检查 L0 阈值与 L1+ 体积阈值；`DB::compact` 对所有非空层逐层压实，`DB::compact_level_subcompacted(level, parts)` 指定层与并发度。
  - 校验 `check_levels_locked`：逐表 `read_all_entries` 后检查表内顺序、首尾键匹配 `FileMeta`、L1+ 相邻表最小用户键严格递增；缺失表映射为 `Error::Corruption`。
- 错误与所有权：输出 `Vec<u8>` 经 `FileRoller` 传成 `BuiltFile`，发布后写盘再按 `FileMeta` owned 拷贝入 `Version`；失败路径显式 `fs::remove_file` 清理（Rust 无 `errdefer`，靠函数内 `Result` 显式分支）。选项校验 `Options::validate` 拒绝零 `target_file_size`/零并发度；`CompactionInfo` 事件在持锁时入队，解锁后触发回调。
- 与读路径的连接：`FileCache`/`BlockCache` 按 `file_num` 缓存表/镜像，删除输入前 `evict_caches_locked`；流式迭代器读的是 `TableReader::open_file` 的独立句柄，旧文件被删后已打开句柄仍可读，克隆则走 `TableReader::reopen` 的 Linux `/proc/self/fd` 回退。
- **崩溃残留自愈**：flush/compaction 在 manifest `next_file` 之上分配 `<n>.sst` 并在成功后才发布新 manifest；若进程在写文件与换图之间被 kill，会留下编号 `>= manifest next_file` 且不在 Version 的数值 `.sst` 与 `MANIFEST.tmp`。`DB::open` 在非只读且已有 manifest 时调用 `cleanup_orphan_staged_files` 清理这些文件，保留低编号、非数字与 live 文件；`read_only` 打开不改目录。

## 5 在本仓库的演进

- 历史 Zig 阶段：`68f5aed` 首次闭环 flush/compaction；`e4c6e03` 加区间压缩与缓存；`b7ec730` 加 `checkLevels` 自检；`870ba01` 加表统计缓存/剪枝减少无用搬书；`014ab8d` 确立“compaction 永不煮 Merge、读时装配”的契约；`723bf33` 引入并行子压缩（`Io.Group` + arena 隔离 + 有序发表）；`3851c7a` 把 GC 策略从执行器搬到 compaction 模块；后续 PR #1 设计引入懒合并与流式压缩（见 `../.commit/723bf33-parallel-subcompaction.md`、`../.commit/014ab8d-pluggable-merger.md`、`../docs/parallel-subcompaction.md`）。
- Rust 完整移植 `fbaf754`：用 `FileRoller` 重写流式压缩，用 `std::thread::scope` 重写并行子压缩，输入/输出都用 owned `Vec<u8>` 和 `Result`，published 顺序与文件号分配保持确定性；复用 `TableBuilder`/`MergeIter`/`gc_group_with_snap`，且把并行失败/清理路径写成显式删除逻辑。
- 后续修复 `c2c5a15`：补齐 PR #1 的 Rust 端到端 parity 测试（多阶段写入+压缩+快照+克隆迭代器），修复压缩删掉旧 SST 路径后克隆迭代器 `reopen` 失败的问题（Linux `/proc/self/fd/<fd>` 独立句柄）。`6a0ad94`/`807fb27` 是同一分支上的网络与 crash-loop 稳定性修复，不改变压缩语义。

## 6 动手玩

1. 压缩 GC 与流式滚动单测：

```sh
cargo test -p furnacedb-kv --lib compaction_gc_functions
cargo test -p furnacedb-kv --lib build_chunk_files_and_chunk_bounds
cargo test -p furnacedb-kv --lib streaming_compaction_failure_leaves_version_and_disk_clean
```

2. 并行/区间/风格对照：

```sh
cargo test -p furnacedb-kv --lib db_subcompacted_matches_leveled
cargo test -p furnacedb-kv --lib db_parallel_subcompaction_at_scale
cargo test -p furnacedb-kv --lib db_range_compact_touches_only_overlap
cargo test -p furnacedb-kv --lib db_universal_and_fifo_compaction
```

3. CLI 手动区间压缩与自检：

```sh
cargo build --release --workspace
./target/release/furnacedb put /tmp/c1 a 1
./target/release/furnacedb put /tmp/c1 b 2
./target/release/furnacedb compact /tmp/c1
./target/release/furnacedb compact /tmp/c1 a z
./target/release/furnacedb verify /tmp/c1
./target/release/furnacedb dump /tmp/c1
```

预期：`compact` 输出 `ok`，`verify` 退出 0 并打印检查的层/文件/条目数。

4. 小 Rust 实验（打开 4 路并行，观察层变化）：

```rust
use furnacedb_kv::{Options, DB};

fn main() -> furnacedb_kv::Result<()> {
    let mut opts = Options::for_tests();
    opts.subcompaction_concurrency = 4;
    let db = DB::open("/tmp/compact-demo", opts)?;
    for i in 0..500u64 {
        db.set(format!("key-{:05}", i).as_bytes(), b"value-padding")?;
    }
    db.flush()?;
    db.flush()?; // 多次 flush 制造 L0 多文件
    println!("before: {:?}", db.levels());
    db.compact_level_subcompacted(0, 4)?;
    println!("after:  {:?}", db.levels());
    let st = db.check_levels()?;
    println!("verified {} entries", st.entries_checked);
    Ok(())
}
```

## 7 自测 3 问

1. **问：为什么发表必须串行且目录原子替换？**
   <details><summary>答案</summary>层内要求按用户键有序且 L1+ 不重叠；如果并发读看到“新表已加、旧表未删”或反过来，就会读到重复/缺失版本。Rust 先落盘并 fsync 新表，全部成功后才 `version.add_file` 替换，manifest 用 `MANIFEST.tmp` + fsync + rename；输入表在版本切换成功后才摘除和删文件。</details>

2. **问：并行 subcompaction 为什么不会把同一个 user key 的版本切散？**
   <details><summary>答案</summary>`chunk_bounds` 按幸存条目均分切点，若切点前后用户键相同就向前滑到下一个用户键边界，确保空岛之间不共享 user key；各 worker 只做纯构建，不碰文件号/版本/共享表，主线程最后按 chunk 顺序 `publish_built_files_locked`，所以输出与串行路径一致。</details>

3. **问：压缩会立刻把所有墓碑和旧版本都扔掉吗？快照起什么作用？**
   <details><summary>答案</summary>不会。`gc_group_with_snap` 保留所有 `seq > oldest_snapshot` 的版本，避免仍存活的旧快照读不到；`oldest` 以下才按合并链语义做清理，且墓碑作为终止符在需要时仍保留，防止深层旧值复活。只有没有快照时 `gc_group_no_snaps` 才能收得更狠。</details>

## 8 误区与扩展

- **误解“compaction 越勤越好”。** 纠正：compaction 是写放大的主要来源，太勤会烧盘并抢前台 CPU；本仓用 L0 阈值、层体积阈值和显式 `compact`/`range` 控制频率。
- **误解“并行 parts 越多越快”。** 纠正：`chunk_bounds` 切分、线程创建、独立 builder 与小文件都会增加调度和读放大；默认 `subcompaction_concurrency = 1`，开多路需结合数据量与压测。
- **误解“compaction 期间会把 Merge 操作数合并成最终值”。** 纠正：本仓只在读路径由 `Merger::assemble` 装配；compaction 只保留操作数原文与必要 GC，使自定义合并算子能追溯历史数据。
- **误解“压缩失败会把版本图弄坏”。** 纠正：流式路径在 `committed` 之前失败会删掉未发表的暂存 SST 且不动 `Version`；`publish_built_files_locked` 某文件失败也会删当前文件并返回错误。注意 manifest 持久化本身没有目录 fsync（见 WAL 篇诚实声明）。

延伸阅读：[并行子压缩](../docs/parallel-subcompaction.md)、[可插拔合并器](../docs/pluggable-merger.md)、[归并迭代器](../.data-structures/merging-iterator.md)、[Manifest](../.data-structures/manifest.md)、[并行子压缩手记](../.commit/723bf33-parallel-subcompaction.md)、[合并器手记](../.commit/014ab8d-pluggable-merger.md)、[PR #1 Rust 补齐](../.commit/c2c5a15-pr1-rust-parity.md)、[LSM 全路径](lsm-path.md)。
