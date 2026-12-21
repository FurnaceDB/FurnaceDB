# 滑雪板托运处：大值分离 Blob

> 一句话：它是“大 value 搬出 SST、只留 44 字节存根”的分离存储，像机场超规行李托运；Rust 源码在 `crates/furnacedb-kv/src/blob.rs`（`BlobHandle/append_blob_record/read_blob_record/read_blob_record_from_path/read_blob_record_from_data/BLOB_HANDLE_LEN=44`），读写与 GC 接线在 `crates/furnacedb-kv/src/db.rs`（`DB::apply` 后的 flush、`resolve_value_locked/gc_blobs_locked`），行号漂移，以符号名为准。

## 1 生活比喻

坐飞机时，行李架（SST block，默认 4KB）塞不下你的滑雪板（一个 100KB 的 value）。机场做法是：滑雪板送去托运处（`BLOB-<num>.blob` 文件），给你一张 44 字节托运牌——`magic(16B) + file_num(8B) + offset(8B) + len(8B) + masked_crc32(4B)`。SST 里只留这张牌子，取件时凭牌去托运处按 `(file_num, offset)` 读记录并解压。托运处只追加不原地改：新行李永远写到文件尾并 `sync_all`，只有显式 GC 才会按“还有没有活 SST 引用这个文件号”删除无人认领的整份文件。

牌子本身不是“猜出来的”：`decode_blob_handle` 严格检查长度、16 字节 magic 和 CRC，合法牌子一定返回 `Some`；但如果牌子合法却指到丢失文件、CRC 错、key 不符或长度不符，读取会大声返回 `Error::Corruption`，而不是悄悄把 44 字节当普通值返回。只有“不是合法 handle 的字节”才按 inline 普通 value 处理——这就是 Rust 版当前的读侧契约。

## 2 为什么需要它

不用 Blob 会怎样？大 value 混在 SST 里：块膨胀、前缀压缩失效、读小 key 也拖大块、compaction 搬运大象、缓存挤占。分离后 SST 里只有固定 44 字节存根，点查/扫描/压缩只处理小存根，真正的大值按需从 `BLOB` 文件取。

对应可调旋钮在 `crates/furnacedb-kv/src/options.rs:Options`：

- `blob_threshold_bytes`：默认 0 表示关闭分离；设为 N 后，flush 时长度 `>= N` 的 `SET` 值会被托运；
- `blob_compression`：`None/Snappy/Lz4/Zstd`，只影响 blob 记录内的 stored 负载，不影响 handle 的 `len`（记录未压缩长度）；
- `zstd_level`：zstd 级别（默认 3）。

触发点只有 flush：memtable 里还是原值，`flush_immutables_locked` 遍历有序内部键时，遇到满足阈值且 `Kind::SET` 的值才调用 `append_blob_record`，并在 SST 中写入 `h.encode_bytes()`；MERGE 操作数与墓碑不走分离。

## 3 长什么样

```text
SST 内（大 SET 的 value 位置）：
  [ 00 5f 5f 66 75 72 6e 61 63 65 5f 62 6c 6f 62 31 ][file 8][off 8][len 8][crc32c 4]
    magic = b"\x00__furnace_blob1" (16B)                         合计 44B

BLOB-<file_num>.blob（追加记录，offset 指向记录起点）：
  key_len uvarint ++ key ++ seq u64LE ++ codec u8
  ++ stored_len uvarint ++ stored(压缩后) ++ masked_crc32c u32LE
  len 存的是未压缩长度；读取时校验记录 CRC、解压后核对 key/len
```

| 操作 / 符号 | 语义 | 代价与错误 |
|---|---|---|
| `BlobHandle::encode` | 生成固定 `[u8; 44]` | CRC 覆盖前 40 字节；`encode_bytes` 返回 owned `Vec` |
| `decode_blob_handle` | 校验长度/magic/CRC | 任一不符返回 `None`（调用方视作 inline 值） |
| `blob_path` | `<dir>/BLOB-<num>.blob` | 纯字符串路径构造 |
| `append_blob_record` | 编码记录、seek 到文件尾、写、`sync_all` | O(val)；每次 fsync，保证被 SST handle 指向前已落稳 |
| `read_blob_record_from_path` / `read_blob_record` / `read_blob_record_from_data` | 按 offset 流式读单条记录（或解析内存镜像）、校验 CRC、解压 | 流式只读目标记录；DB 仅对 `file_len <= block_cache_capacity` 的小文件缓存整镜像，大文件直接流式解析 |
| `DB::gc_blobs` | 标记所有活 SST 引用的 `file_num`，删除无引用 `BLOB-*.blob` | 文件号粒度；显式调用；任何坏表读取错误都会中止本轮 GC |
| `DB::checkpoint` | 复制 SST、被引用 `.blob`、keyspan sidecar、MANIFEST | 保证备份里 handle 不悬空 |

不变量：`BLOB_HANDLE_LEN == 44`；handle 里 `len` 是解压后长度；blob 记录 CRC 覆盖 `keylen..stored`；只有 `Kind::SET` 且值长度达到阈值才分离；活 SST 中任一 handle 引用的 `file_num` 整份文件不得删除。

## 4 源码实现

- **常量与 handle**（`crates/furnacedb-kv/src/blob.rs:BLOB_MAGIC/BLOB_HANDLE_LEN/BlobHandle`）：`BLOB_MAGIC = b"\x00__furnace_blob1"`，`BLOB_HANDLE_LEN = 16 + 8 + 8 + 8 + 4`；`BlobHandle { file_num, offset, len }` 是 `Clone + Copy` 的纯值类型，`encode` 返回栈上固定数组，`decode` 委托 `decode_blob_handle`，用 `get_u32_le/get_u64_le` 做边界安全读取。
- **记录编码**（`blob.rs:encode_blob_record`，私有）：`key_len uvarint ++ key ++ seq u64LE ++ codec u8 ++ stored_len uvarint ++ stored ++ masked_crc32c u32LE`；`stored` 由 `compression::compress_level(comp, value, zstd_level)` 生成；codec 为 `Compression::to_u8()`（Rust 读端支持 0..=3，包含 zstd，这是对原 Zig 读端白名单遗漏 codec 2 的修正）。
- **追加写**（`blob.rs:append_blob_record(dirname, file_num, key, seq, value, comp, zstd_level) -> Result<u64>`）：先完整编码到内存，`OpenOptions::create(true).write(true).truncate(false)` 打开文件，`seek(SeekFrom::End(0))` 拿偏移，`write_all` 后立刻 `sync_all()`；返回的 offset 由调用方塞进 handle。注意没有“读改写”，也没有跨进程文件锁；并发写由 `DB` 的 `DbInner` 互斥锁串行化。
- **读取校验**（`blob.rs:read_blob_record_from_path/read_blob_record/read_blob_record_from_data`）：`read_blob_record_from_path` 用 `File::open` + `metadata` + `BufReader::seek(offset)` 后逐个字段读取：uvarint 解析复用同一套 10 字节边界规则（超长/第 10 字节 >1/截断都按 `Corruption`），Key/stored 长度先与剩余字节比较再分配，CRC 用 `crc32c(chunk, prev)` 增量计算，`codec > 3`、边界越界、CRC 不匹配或解压失败都返回 `Error::Corruption`；`offset >= file_len` 直接拒绝，记录后的尾随字节不影响读取。`read_blob_record_from_data` 保留同语义的内存镜像解析。测试 `blob_hostile_offsets` 覆盖恶意内存偏移，`blob_record_stream_reads_selected_record_and_rejects_truncation` 覆盖一文件多条记录、翻转字节、截断/offset=EOF。
- **DB 解析路径**（`db.rs:DbInner::resolve_value_locked/resolve_from_blob_image_locked/resolve_from_blob_record_locked`）：先 `decode_blob_handle(value)`，`None` 即普通 inline 字节原样返回 owned `Vec`；命中 handle 时若开启 `block_cache_capacity` 先以 `blob-<file_num>` 查 `BlockCache`，命中记 `block_cache_hits` 并从镜像解析。未中记 `block_cache_misses` 后读文件 metadata：仅当 `file_len <= block_cache_capacity` 时整份 `fs::read` 并插入 `BlockCache`（小文件保持整镜像缓存收益）；超过预算的大文件走 `read_blob_record` 流式解析，只读目标记录。两条路最终都校验 `rec.value.len() == h.len` 与 `rec.key == key`，错则 `Error::Corruption`，文件不存在也映射为 `Error::Corruption`（其他 I/O 错误保留 `FromIo`）。`materialize_range_del` 的 resolver 同样走流式 `read_blob_record`。点读 `get_at_locked` 与迭代器都走这个解析；`LazyIterator` 通过 `DB::make_external_resolver` 注入闭包按需解析，错误经迭代器 `err()` 冒泡。测试 `db_blob_separation_roundtrip_and_gc` 覆盖小镜像/缓存路径，`db_large_blob_reads_stream_when_larger_than_block_cache` 用 64B 缓存预算 + 512B/200B/300B 大值验证超预算流式读取。
- **Flush 接线**（`db.rs:flush_immutables_locked`）：每个 flush 第一次遇到大 SET 时 `alloc_file_num()` 得到一个 blob 文件号，之后同一 memtable 的大值都追加到该文件；`append_blob_record` 成功后 `FileMeta` 记录的 SST 里写 handle；若中途失败则 flush 返回错误，SST 尚未发布到 `Version`。
- **GC 与快照**（`db.rs:gc_blobs_locked`）：先 `check_writable()`；遍历 `version.levels` 所有 SST，用缓存 reader 调 `read_all_entries` 全量解码，任何错误直接 `?` 冒泡（fail-closed：宁可这轮不删，不用残缺 mark 误删活文件）；对每个值试 `decode_blob_handle`，收集 live `file_num`。候选集合来自目录中的 `BLOB-<n>.blob` 以及 `1..next_file+4` 的历史编号；不在 live 且存在的文件删除并清 `blob-<n>` 缓存，返回删除文件数。聚类在 `DB::gc_blobs`（`&self`）经 `self.run` 持锁执行，增量只按文件号粒度，不重写仍存活文件。快照测试 `db_snapshot_pin_and_blob_gc` 表明：快照 pin 住旧版本时 compaction 不回收相关 SST，因此 GC 不会删掉快照仍可能读到的 blob。
- **检查点**（`db.rs:checkpoint_locked`）：flush 后复制所有 SST，并重新扫描 SST 中解出的 handle 集合，只复制被引用的 `BLOB-*.blob`（读取失败时 `continue`，不把坏文件当活引用），连同 `RANGEDELS/RANGEKEYS/MANIFEST/CURRENT` 写入目标目录。

## 5 在本仓库的演进

- **原 Zig 阶段**：`.commit/68f5aed-lsm-foundation.md` 记录 blob handle/record 随 LSM 地基诞生；`.commit/e4c6e03-delete-sized-caches.md` 记录 `blob_compression` 与块缓存接线；`.commit/870ba01-perf-caches-pruning.md` 记录 blob 增量尾写、整镜像缓存与 GC 清缓存；`.commit/e4c6e03-delete-sized-caches.md`/`.commit/f74f507-security-hardening.md` 记录悬空 handle 从静默回退收紧为 `Corruption`；`.commit/8b69c1e-mvcc-complete.md` 记录 GC 坏表从跳过改为 fail-closed；`.commit/4db914b-crash-evidence.md` 记录 GC rerun 收敛与 kill-9 循环。
- **Rust 端口 `fbaf754`**：重写为 `crates/furnacedb-kv/src/blob.rs`，错误统一为 `furnacedb_kv::Error`，`read_blob_record_from_data` 全用边界检查；修复原 Zig 读端 codec 白名单遗漏 zstd（codec 2）的问题，Rust 可读写四种压缩的 blob 记录（见 `db_compression_and_blob_compression_roundtrip`）；`DB::gc_blobs` 与 `DB::checkpoint` 成为公开方法。
- **后续**：PR #1 的 Rust 补齐 `c2c5a15` 加强懒迭代器与安全 reopen，使包含 blob 的 detached snapshot 迭代在旧 SST 被压缩删除后仍可读（测试 `lazy_iterator_forward_backward_seek_clone_parity`）；`c2eccf0` 将 `BlockCache` 缩回 Blob 镜像专用；`47354dd` 增加 `read_blob_record_from_path` 流式解析，DB 只对不超过块缓存预算的小 blob 保留整镜像缓存，大 blob 不再整文件读入内存。

## 6 动手玩

```sh
cargo test -p furnacedb-kv --lib blob_record_roundtrip_all_codecs
cargo test -p furnacedb-kv --lib blob_hostile_offsets
cargo test -p furnacedb-kv --lib blob_record_stream_reads_selected_record_and_rejects_truncation
cargo test -p furnacedb-kv --lib db_blob_separation_roundtrip_and_gc
cargo test -p furnacedb-kv --lib db_blob_large_values_roundtrip_across_reopen
cargo test -p furnacedb-kv --lib db_blob_gc_removes_orphans_keeps_live
cargo test -p furnacedb-kv --lib db_large_blob_reads_stream_when_larger_than_block_cache
cargo test -p furnacedb-kv --lib db_gc_blobs_converges
cargo test -p furnacedb-kv --lib db_external_iter_resolves_blobs
cargo test -p furnacedb-kv --lib db_snapshot_pin_and_blob_gc
```

小实验：开启 64 字节阈值，写一个大值，flush 后看目录里同时出现 `.sst` 和 `BLOB-*.blob`，再手工放一个孤儿 blob 文件观察 GC：

```rust
use furnacedb_kv::{Compression, Options, DB};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let dir = std::env::temp_dir().join("furnacedb-ds-blob-demo");
    let mut opts = Options::for_tests();
    opts.blob_threshold_bytes = 64;
    opts.blob_compression = Compression::Snappy;

    let db = DB::open(&dir, opts)?;
    let big = vec![b'x'; 256];
    db.set(b"big", &big)?;
    db.set(b"small", b"s")?;
    db.flush()?;

    assert_eq!(db.get(b"big")?, big);
    let removed = db.gc_blobs()?;
    println!("removed orphan blob files: {removed}");
    assert_eq!(db.get(b"big")?, big); // 活 handle 的文件不会被删
    db.close()?;
    Ok(())
}
```

再用 `cargo run --release -p furnacedb-cli -- dump <dir>` 查看 SST 条目字节数是否瘦身；把 `BLOB-*.blob` 临时移走再 `get`，应得到 `Corruption` 而不是静默错误值。

## 7 自测 3 问

1. 44 字节 handle 由哪 5 段组成？`len` 是压缩前还是压缩后？
   <details><summary>答案</summary>magic 16B（`\x00__furnace_blob1`）+ `file_num` 8B LE + `offset` 8B LE + `len` 8B LE + masked CRC32C 4B，CRC 覆盖前 40 字节。`len` 是**未压缩** value 长度；压缩后长度在 blob 记录内部用 uvarint 另存。</details>

2. handle 解码失败与 handle 合法但 blob 读取失败分别怎么处理？
   <details><summary>答案</summary>解码失败（长度不是 44、magic 不对或 CRC 不对）返回 `None`，调用方把原值当 inline 普通字节处理；解码成功说明它确实像 handle，此时文件不存在、记录 CRC 错、解压失败、key/len 不符都会返回 `Corruption`，不会静默退回 inline（防止把 44 字节托运牌当成真实业务值）。</details>

3. 为什么 `append_blob_record` 每次写完都要 `sync_all`？为什么 GC 在坏表时要 fail-closed？
   <details><summary>答案</summary>SST 里的 handle 是对 blob 记录的引用，必须先让 blob 记录 durable，之后 SST/manifest 发布出的 handle 才不会悬空。GC 先用全部活 SST 构造 live 文件号集合，再删不在集合里的文件；任何一张表读坏都会让 mark 不完整，若跳过坏表继续删就可能删掉活文件，所以直接返回错误、宁可留下垃圾。当前 GC 是文件号粒度，被引用的文件整份保留。</details>

## 8 误区与扩展

- **误区 1：“所有大值都会在 `set` 时就送托运”** → 纠正：分离发生在 flush 时（`flush_immutables_locked`），memtable 阶段仍是完整值；且只对 `Kind::SET` 且 `len >= blob_threshold_bytes` 生效，MERGE 操作数不分离。阈值默认 0 即关闭。
- **误区 2：“GC 会重写 blob 文件、逐条清 dead 记录”** → 纠正：当前 Rust 版 `gc_blobs_locked` 以 `file_num` 为单位：扫描全部活 SST 收集被引用的 blob 文件号，删除没有被任何 SST 引用的整份 `BLOB-*.blob`；它不原地改文件、不逐记录整理，且只能由 `DB::gc_blobs()` 显式触发，不会在 compaction 中自动执行。
- **误区 3：“handle 损坏会读到错误数据或崩”** → 纠正：magic/长度/CRC 三检防止误判；合法 handle 走严格 fail-closed，非法 handle 才按普通值返回；记录解析有 `checked_slice` 与 CRC 校验，恶意 offset 不会 panic（见 `blob_hostile_offsets`）。
- **误区 4：“blob 记录必须和 SST 一起删”** → 纠正：SST 压缩时只是把 handle 当作普通 value 搬运到新 SST；旧 SST 删除后只要新 SST 还带 handle，活文件集合仍然包含该 `file_num`。只有最后一个引用也消失或被快照/compaction GC 掉，才会在下一轮 `gc_blobs` 成为垃圾。
- **误区 5：“读一个 blob 大值一定会把整份 blob 文件读进内存”** → 纠正：只有 `file_len <= block_cache_capacity` 的小文件才会整镜像读取/缓存；更大的文件走 `read_blob_record_from_path` 从 `offset` 流式解析单条记录，内存只占记录自身（key/stored/value）与 `BufReader` 缓冲。
- **下一步读**：[sstable.md](./sstable.md)（flush 与块布局）→ [.algorithms/compaction.md](../.algorithms/compaction.md)（压缩与版本保留）→ [docs/08-压缩与Blob-行李托运.md](../docs/08-压缩与Blob-行李托运.md) → [.commit/fbaf754-rust-port.md](../.commit/fbaf754-rust-port.md) → [.commit/4db914b-crash-evidence.md](../.commit/4db914b-crash-evidence.md)。
