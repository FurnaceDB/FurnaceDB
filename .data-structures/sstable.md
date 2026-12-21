# 装订好的压缩饼干：SSTable 的块格式、按需读取与安全重开

> 一句话：`crates/furnacedb-kv/src/sstable.rs` 的 `TableBuilder` 把有序内部键装订成只读 SSTable（前缀压缩、restart 点、Bloom filter、块 CRC、40B footer、压缩 tag 0–3），`crates/furnacedb-kv/src/table_reader.rs` 的 `TableReader`/`BlockIterator`/`TableIterator` 负责按需解块读取与重开；压缩门面在 `crates/furnacedb-kv/src/compression.rs`。（符号以源码为准）

## 1 生活比喻

黑板（MemTable）写满后要装订成册搬进仓库，但仓库寸土寸金，装订师傅用了三招：

1. **前缀压缩**：相邻两行键常常共享开头——“apple、application、apply”只写一遍 `appl`，后面记“共享 4 字节 + 剩余后缀”。每 16 行盖一枚“快速定位章”（restart 点），这一行写全键，方便二分时从锚点重放。
2. **按块打包并贴封条**：每块目标 4KB，块数据按配置压缩（None/Snappy/Zstd/LZ4）后，末尾贴 5 字节封条：1 字节压缩类型 + 4 字节 masked CRC32C，撕过或改过就能验出来。
3. **书末附录**：先放 Bloom 试纸块（1KB 位图 + 探针数），再放索引块（每块最后一键 + `BlockHandle`），最后是 40 字节封底（footer）：index 偏移/长度、filter 偏移/长度、magic 防伪码。

书一旦装订**绝不涂改**（immutable）：要删改只能写新书、旧书由 compaction 整体淘汰。读者打开书时只读封底、试纸和目录（`parse_header`），真正查某个人名时才翻开对应的一页数据块（`decode_data_block`）——这就是按需读块。

## 2 为什么需要它

没有 SSTable，flush 下来的有序内存只是一堆散数据，无法廉价持久化和随机查找。它解决四件事：

- **持久化与不可变**：flush 一次写成完整文件并 `fsync`，之后只读；崩溃恢复只依赖完整文件，不需要原地修补；
- **读放大可控**：点查走 Bloom → 索引二分定位首块 → 只解目标块，不用整表解码；共享有界 `DecodedBlockCache` 让热块再次访问免读盘/解压；`BlockIterator` 按访问到的块逐块解码，服务懒合并与流式压缩；
- **空间可控**：块内前缀压缩 + 整块压缩（含 filter/index 块），zstd 级别可调（`Options::zstd_level`，默认 3）；
- **可校验与防恶意输入**：每块 CRC32C 封条与 footer magic 校验；所有 varint/长度/restart 数都做上界检查，坏输入返回 `Error::Corruption`/`UnsupportedCompression` 而不是 panic。

文件格式与 Zig/Go 参考实现逐字节兼容（`none`/`snappy`/`lz4` 由 `testdata/zigvec/sst_*.bin` 真值向量锁定）；zstd 使用 `zstd` crate，帧格式互通但压缩字节流不保证与 libzstd 逐字节相同。原始格式在 `68f5aed` 建立，`c64527f` 做按需读，`5e1dbca` 加 zstd，`168b876` 加级别旋钮。

## 3 长什么样

```
文件布局（从偏移 0 到文件尾）：
┌────────────────┬──────────────────┬──────────────┬──────────────┐
│ data block 0   │ data block 1 ... │ filter block │ index block  │ footer 40B │
└────────────────┴──────────────────┴──────────────┴──────────────┴────────────┘
每个块： [块负载（可能已压缩）] [ctype 1B] [masked CRC32C 4B LE]
          CRC 覆盖：块负载 ++ ctype（`write_block_with_trailer_compressed`）

数据块/索引块内部（restart 前缀压缩）：
[shared uvarint][non_shared uvarint][val_len uvarint][key 后缀][value] ...
[restart_off_0 u32 LE] ... [restart_count u32 LE]
（每 RESTART_INTERVAL=16 条强制 shared=0 并记录一个 restart 偏移）

footer 40B（全小端 u64）：
[0..8]  index_offset   [8..16]  index_size
[16..24] filter_offset [24..32] filter_size
[32..40] SST_MAGIC = 0x5a47454c42424550（"ZGELBBEP" 风格自创 magic）

filter 块解码后：bits_len u32 LE | bits[1024] | probes u8(=7)
index 块条目：last_key（该数据块最后一个内部键） + BlockHandle{offset,size}（uvarint 对）
```

| 常量/符号 | 值 | 含义 |
|---|---|---|
| `DEFAULT_BLOCK_SIZE` | `4096` | 未指定或传 0 时的目标块大小 |
| `RESTART_INTERVAL` | `16` | 数据块与索引块里每 16 条一个 restart 锚点 |
| `FOOTER_LEN` | `40` | 5 个 u64：index offset/size、filter offset/size、magic |
| `SST_MAGIC` | `0x5a47454c42424550` | 自创格式标识，不追求 Pebble/RocksDB 互通 |
| `COMPRESSION_*_TAG` | `NONE=0, SNAPPY=1, ZSTD=2, LZ4=3` | 块封条首字节；未知 tag 报 `UnsupportedCompression` |
| `FILTER_BYTES` / `FILTER_PROBES` | `1024` / `7` | 内嵌 Bloom 位图字节数 / 探针数 |
| `BlockHandle` | `{ offset: u64, size: u64 }` | `size` 不含 5 字节封条；`encode_into` 写两个 uvarint |
| `TableBuilder` | `{ file, block_buf, restarts, index_keys/values, filter_bits, ... }` | 有序追加并最终 `finish() -> Result<Vec<u8>>` |
| `DecodedBlock` | `{ keys: Vec<Vec<u8>>, values: Vec<Vec<u8>> }` | 单块解码结果，全部 owned |
| `TableReader` | `{ inner: Arc<TableReaderInner> }` | 廉价克隆共享；`data`（内存）或 `File`（文件，位置读并发）背衬；`decoded_cache: Option<(DecodedBlockCache, file_num)>` 共享已验证解码块 |
| `DecodedBlockCache` | `Arc<Mutex<{map, order, capacity_bytes, used_bytes, hits, misses}>>` | 按 `(file_num, block_index)` 有界缓存 `Arc<DecodedBlock>`，FIFO 字节预算淘汰 |
| `BlockIterator` | `{ reader, block_idx, block: Option<Arc<DecodedBlock>>, pos, valid_flag }` | 只持当前块引用的懒游标；加载可命中共享解码缓存 |
| `TableIterator` | `{ entries: Vec<TableEntry>, pos, valid }` | `ensure_entries` 后全量解码的急切游标 |
| `Stats` | `{ num_entries, data_bytes, file_bytes, smallest_user, largest_user }` | `ensure_entries` 后返回 |

复杂度：

| 操作 | 复杂度 | 说明 |
|---|---|---|
| `TableBuilder::add` | O(key + value) 均摊 | 前缀压缩 + 每块压缩 + CRC；`finish` 再封 filter/index/footer |
| `decode_block` / `verify_block` | O(解压后块大小) | CRC 校验 + 解压 + 逐条前缀还原，全部带上界检查 |
| `TableReader::get_chain` | O(7 探针 + log 块数 + 命中块大小 + 跨块版本数与解块数) | Bloom 未中零块读取；只按需读取/解码命中块及跨块后续块；`DecodedBlockCache` 命中块省去读盘/CRC/解压/解码 |
| `BlockIterator` 定位/推进 | 每访问一块 O(命中块加载或块解码)，块内 O(log 块条目) 二分定位 | `seek_ge/seek_lt/seek_to_first/seek_to_last/next/prev` 均返回 `Result<()>`；命中共享缓存时为 `Arc` 克隆 |
| `ensure_entries` / `stats()` | O(表大小) 一次，结果缓存在 `EntriesState` | 失败会回滚已追加条目与计数，`entries_loaded` 保持 false |

## 4 源码实现

构造端签名（`crates/furnacedb-kv/src/sstable.rs`）：

```rust
pub struct TableBuilder { pub block_size: usize, pub compression: Compression,
    pub zstd_level: i32, /* file/block_buf/restarts/index/filter/... 私有 */ }
impl TableBuilder {
    pub fn new(block_size: usize) -> Self;
    pub fn with_compression(block_size: usize, comp: Compression) -> Self; // zstd 默认级别 3
    pub fn with_level(block_size: usize, comp: Compression, zstd_level: i32) -> Self;
    pub fn add(&mut self, enc_key: &[u8], value: &[u8]) -> Result<()>;
    pub fn finish(&mut self) -> Result<Vec<u8>>;
    pub fn smallest(&self) -> Option<&[u8]>;
    pub fn largest(&self) -> Option<&[u8]>;
}
```

- **有序约束与生命周期**：`add` 先检查 `finished`（已完成再写返回 `Corruption`），再用 `compare_encoded(last_added, enc_key).is_gt()` 拒绝乱序并返回 `Error::InvalidOrder`。首条记录写 `smallest`，每条更新 `largest/last_added/block_last`；`encode_entry` 在 `block_entries % RESTART_INTERVAL == 0` 时向 `restarts` 压入当前块偏移并令 `shared=0`，否则计算 `shared_prefix(last_key, enc_key)`，随后追加 `shared/non_shared/val_len` 三个 uvarint、键后缀与值。对每条 entry 调 `decode_internal_parts(enc_key)?` 取**用户键**喂给 `filter_add`（失败直接 `Corruption`）；块缓冲达到 `block_size` 就 `flush_block()`，把 restart 数组（u32 LE）与 restart 数（u32 LE）追加到块尾，再压缩并贴封条、记录 index 的 `(last_key, BlockHandle)`。
- **封口与编码细节**：`finish` 先 flush 当前数据块，再把 `FILTER_BYTES u32 LE ++ filter_bits ++ FILTER_PROBES` 作为 filter 块压缩落盘，然后把所有 index 条目用同一套 restart/前缀压缩规则写成 index 块（也压缩），最后写 40 字节 footer 并 `std::mem::take(&mut self.file)` 返回完整文件镜像。`write_block_with_trailer_compressed` 记录 `offset = file.len()`，`compress_level(comp, block_data, zstd_level)?` 后写入 payload、1 字节 tag、`mask_crc(crc32c(payload, crc32c(&[tag], 0)))` 的 LE 4 字节，`BlockHandle.size` 只记压缩后负载长度（不含 5 字节封条）。
- **解码与校验**：`verify_block` 要求至少 5 字节，取末 5 字节的 tag 与期望 CRC，按同样方式重算并比较（不等即 `Corruption`），先显式核对 tag 属于 0..=3（否则 `UnsupportedCompression`），再 `decompress(Compression::from_u8(tag), payload)`。`decode_block` 先读尾部 `num_restarts`，用 `u64` 乘法检查 `restarts_bytes + 4 <= len` 防溢出；循环解析每条记录时对三个 varint 与 `shared <= last_key.len()`、以及 `non_shared/vlen` 是否超出剩余字节逐项检查，任何越界都转 `Corruption`。
- **压缩门面**（`compression.rs`）：`Compression { None, Snappy, Zstd, Lz4 }`，`to_u8/from_u8/name/is_supported`；`compress_level` 对 None 直通、Snappy/Lz4 调 `crates/furnacedb-kv/src/snappy.rs` 与 `lz4.rs` 的纯 Rust 实现（与 Zig 向量逐字节兼容），Zstd 调 `zstd.rs:zstd_encode_level`。zstd 帧格式是 `varint(未压缩长度) ++ 标准 zstd frame`，级别 `clamp(1, 22)`（0 会变 1），空输入只写 varint 0；`zstd_decode` 将声明长度上限卡在 `ZSTD_MAX_DECODE_BYTES = 1 GiB`，输出长度必须与声明一致，否则 `Corruption`。`Compression::from_u8` 对未知值 fail-open 映射成 `None`，所以调用方必须先验原始字节——`verify_block` 已经这么做了。
- **Reader 打开与所有权**（`table_reader.rs`）：`TableReader { inner: Arc<TableReaderInner> }`，`open_table_reader(data)` 复制传入字节为 owned 内存镜像；`open_table_reader_file(path)` 打开 `File` 后交给 `open_table_reader_handle(file, path, None)`；DB 路径用 `TableReader::open_file_cached(path, file_num, cache)` 把共享 `DecodedBlockCache` 与 `file_num` 装进 reader。`parse_header` 只读 footer、校验 magic、按范围读取并解压 filter 与 index 块，把 `filter_bits/filter_probes/index` 存进 `TableReaderInner`。`TableReaderInner` 里有 `data: Option<Vec<u8>>`、`file: Option<File>`、`file_size`、`path: Option<PathBuf>`、`entries: Mutex<EntriesState>`、`decoded_cache: Option<(DecodedBlockCache, u64)>`；文件读用 `read_range_copy` → `read_file_range`：Unix `FileExt::read_at`、Windows `seek_read` 循环读满（`Interrupted` 重试、短读/UnexpectedEof → `Corruption`），其他平台 `try_clone` 后独立 `seek+read_exact`。位置读不移动共享文件游标、无需文件互斥锁，多个线程可并发点查/扫块；`entries` 仍由 `Mutex` 保护并用 `unwrap_or_else(|e| e.into_inner())` 从锁中毒恢复。`DecodedBlockCache` 用内部 `Arc<Mutex<...>>` 把 `(file_num, block_index) → Arc<DecodedBlock>` 共享给同一 DB 的所有 reader，容量按估算解码字节封顶（`capacity=0` 完全关闭），插入前按队列头淘汰，`invalidate_file(file_num)` 在删表/压缩时清掉该表全部块。`decode_data_block` 先查缓存；未中才做范围检查、`verify_block`（CRC+解压）、`decode_block` 并插入，坏块不会进缓存；缓存命中不重复 CRC/解压。`From<Arc<TableReader>>` 与 `From<&TableReader>` 让调用方直接传 `Arc` 或引用。
- **按需点查与 `Result` 语义**：`get_chain` 先 `may_contain`（Bloom 未中直接返回 `Ok(None)`，不碰数据块），再 `find_start_block` 在 index 的 `last_key` 上二分（比较用户键）找到首块，然后逐块 `decode_data_block` 并在块内按用户键二分；同 user 版本可能跨块，若命中块的最后一条仍属于目标键就置 `spill=true` 继续下一块；`SET` 终结、`MERGE` 收配料并 `cur_seq = seq - 1`、点墓碑置 `deleted` 终结，未知 kind 收窄时间窗继续。`get` 用 `assemble_default` 折叠，`deleted` 或 `None` 返回 `Error::NotFound`；`is_shadowed` 是同构的遮蔽检查。`ensure_entries` 串行解码所有数据块进 `EntriesState.all_entries`，任一步失败都会把 `all_entries` 截断回起点、恢复 `cached_data_bytes`、`num_entries=0`，成功才置 `entries_loaded=true`，并缓存首尾用户键与字节数供 `stats()` 使用（所以 `num_entries()` 在 ensure 前返回 0）。`entries()` 返回 owned 克隆；`new_iterator()` 先 ensure 再克隆整表条目成 `TableIterator`。
- **`BlockIterator` 懒游标**：`BlockIterator { reader, block_idx, block: Option<Arc<DecodedBlock>>, pos, valid_flag }`，初始 `valid_flag=false`。`seek_to_first/seek_to_last/seek_ge/seek_lt/next/prev` 都返回 `Result<()>`；`seek_ge` 先按 `index.last_key` 用 `compare_encoded_strict` 二分找候选块（坏键直接 `Corruption`），再在块内 `lower_bound_in_block` 二分；命中块尾仍无结果就继续向后找下一块。`seek_lt` 对称：若目标落在块首之前则回退前一块取最后一条；`next/prev` 只在需要跨块时调 `load_block`，游标自身只保留当前块 `Arc`，块解码可命中共享 `DecodedBlockCache`（受预算限制保留历史热块）。`load_block` 失败时先清空旧块并保持无效状态，不会留下半成品。
- **`reopen` 与 Linux `/proc/self/fd` 回退**：迭代器克隆需要独立的 reader。`TableReader::reopen()` 对内存 reader 直接 `open_table_reader(data.clone())`；对文件 reader 先按 `path` 重新 `open_table_reader_file`（保留原 `decoded_cache` 与 `file_num`，共享缓存不丢），若路径已不存在（压缩删除旧 SST 后，被快照钉住的迭代器克隆）则在 `#[cfg(target_os = "linux")]` 下直接取 `File` 当前 raw fd，打开 `/proc/self/fd/<fd>` 得到**独立 open file description**，再经统一的 `open_table_reader_handle(handle, None, decoded_cache)` 解析 header；新 reader 的 `path` 记为 `None`（不把可能失效的 procfd 路径存下来），其他平台返回 `Err(Error::NotFound)`。读取已改为位置读后共享偏移不再构成竞态，保留独立 procfd 路径是为了与参考实现一致并避免克隆共享同一 open file description 的生命周期耦合。
- **与旧实现的关键差异**：Zig 时代 `TableReader` 以 eager 解码 + 两槽 scratch 环为主，zstd 走运行时 `dlopen`；Rust 版把 codec/Builder 与 Reader/Iterator 拆成 `sstable.rs` 与 `table_reader.rs` 两个模块，`TableReader` 是 `Arc` 共享句柄，文件背衬按块位置读 `read_at`/`seek_read`（无文件锁、可并发），内存背衬共用同一套解析逻辑；`zstd` 由 crate 离线编译提供，`zstd_available()` 恒为 true；不再有 scratch 槽复用，改用共享有界 `DecodedBlockCache`（按 `(file_num, block_index)` 缓存已验证块，受 `block_cache_capacity` 约束；见 [块缓存](block-cache.md)）。

## 5 在本仓库的演进

- **原始设计 `68f5aed`**：Zig 首提交一次性定下 SST 格式、`TableBuilder`、读者、块 CRC、Bloom 与单测，magic/footer/重启间隔等常量沿用至今。
- **`e4c6e03`**：配合缓存接线与 DeleteSized，SST 侧小改；**`870ba01`**：`TableReader.stats()` 改为解析期缓存字节数/首尾键，去掉每次全表重算，栈上编解码大表改堆分配。
- **`104d6f2`**：恶意输入电池抓到两个真 bug——打开失败路径的所有权/泄漏约定（成功 reader 全拥有、失败不泄漏）与 varint 溢出 fail-closed；新增全偏移截断/翻转/垃圾输入“不崩不漏”测试。
- **`c64527f`**：按需读块大改，`open` 只解析 footer/filter/index，点查经块索引定位、最多解两块；当时把“解码块不缓存”写成诚实边界。
- **Rust 读路径后续**：`94fed00` 改为位置读并发；`5496bbf` 加有界共享 `DecodedBlockCache`，点查 reader 改文件背衬并按 `(file_num, block_index)` 复用解码块。
- **`5e1dbca` / `168b876`**：Zig 版引入 zstd（tag=2，`varint(len) ++ frame`）与 `Options.zstd_level`；Rust 移植改用 `zstd` crate，保留相同分帧与封条 tag。
- **`723bf33`**：并行子压缩（`compaction.rs:FileRoller`/`build_chunk_files`/`chunk_bounds`）把编码+压缩放到多个工作线程，写出字节等价性靠 `subcompaction_concurrency` 测试守住。
- **Rust 移植 `fbaf754`**：拆出 `sstable.rs`（`TableBuilder`/`BlockHandle`/`decode_block`/`verify_block`）与 `table_reader.rs`（`TableReader`/`BlockIterator`/`TableIterator`/`Stats`）；`TableReader` 改为 `Arc` 共享、内存/文件双背衬、按需解块；加入 `ensure_entries` 失败回滚与 `BlockIterator` 双向定位。
- **`c2c5a15`（PR #1 Rust 补齐）**：为 `TableReader::reopen()` 增加 Linux `/proc/self/fd/<fd>` 回退并抽出 `open_table_reader_handle`，修复“旧 SST 被压缩删除后克隆快照迭代器 NotFound”，新增回归测试 `table_reader_reopen_survives_unlink_on_linux`；随后 `80484c8` 合并 PR #1。

## 6 动手玩

实验 1——Builder / Reader / 压缩全链路：

```sh
cargo test -p furnacedb-kv --lib sstable::tests::sst_matches_zig_vectors
cargo test -p furnacedb-kv --lib sstable::tests::hostile_restart_count_and_order
cargo test -p furnacedb-kv --lib table_reader::tests::sstable_builder_reader_all_codecs
cargo test -p furnacedb-kv --lib table_reader::tests::sstable_block_iterator_memory_and_file
```

第一条把 `none/snappy/lz4` 三份构建结果与 `testdata/zigvec/sst_*.bin` 逐字节比对；`sstable_block_iterator_memory_and_file` 验证内存/文件两种背衬的 `BlockIterator` 前后向/seek 一致，且块扫描后 `entries_loaded()` 仍为 false。

实验 2——重开与坏输入：

```sh
cargo test -p furnacedb-kv --lib table_reader::tests::sstable_hostile_inputs_never_panic
cargo test -p furnacedb-kv --lib table_reader::tests::zig_vector_sstables_readable
cargo test -p furnacedb-kv --lib table_reader::tests::table_reader_reopen_survives_unlink_on_linux
```

最后一条仅在 Linux 编译；它在删除 `.sst` 路径后对同一个 reader 连续 reopen 两次并验证 `get` 与 `BlockIterator` 仍可读，走的正是 `/proc/self/fd` 回退。`sstable_chain_merge_and_shadow` 还覆盖了 merge 跨版本、墓碑遮蔽与空值 SET。

实验 3——CLI 装订一本书并查看楼层：

```sh
cargo build --release --workspace
rm -rf /tmp/ds-sst && ./target/release/furnacedb put /tmp/ds-sst a 1
./target/release/furnacedb put /tmp/ds-sst b 2
./target/release/furnacedb compact /tmp/ds-sst   # 触发 flush/压缩，落出 .sst
./target/release/furnacedb dump /tmp/ds-sst      # 列出 L? #file entries bytes [smallest..largest]
./target/release/furnacedb verify /tmp/ds-sst    # check_levels 自检
```

小 Rust 实验（故意乱序 add 并观察懒加载）：

```rust
use furnacedb_kv::{encode_key, Error, Kind, TableBuilder, TableReader};
let mut b = TableBuilder::new(64);
b.add(&encode_key(b"a", 1, Kind::SET), b"1").unwrap();
// 内部键要求 user 升序、同 user seq 降序：a@2 不能排在 a@1 之后
assert_eq!(b.add(&encode_key(b"a", 2, Kind::SET), b"2"), Err(Error::InvalidOrder));
let bytes = b.finish().unwrap();
let r = TableReader::open(&bytes).unwrap();
assert!(!r.entries_loaded()); // open 只解析 footer/filter/index
assert_eq!(r.get(b"a", u64::MAX).unwrap(), b"1".to_vec());
assert!(!r.entries_loaded()); // 点查按需解块，不触发全表解码
```

思考：把 `RESTART_INTERVAL` 改小/改大，前缀压缩率和块内二分/扫描成本怎么变？为什么 filter 块和 index 块也用同一压缩 codec？

## 7 自测 4 问

1. footer 40 字节里装了哪 5 个 u64？
   <details><summary>答案</summary>`index_offset`、`index_size`、`filter_offset`、`filter_size`、`SST_MAGIC`。`TableReader::parse_header` 只靠 footer 就能定位 filter 与 index 块并校验 magic，损坏即 `Error::Corruption`。</details>

2. 块内的 restart 点是干什么的？每几条一个？块封条 5 字节分别是什么？
   <details><summary>答案</summary>restart 点是前缀压缩块内的全键锚点（该条 `shared=0`），供块内二分/顺序重放起点使用；本仓库 `RESTART_INTERVAL=16`。每个块末尾 5 字节封条是 1 字节压缩类型 tag（0 none / 1 snappy / 2 zstd / 3 lz4）加 4 字节 masked CRC32C（小端），CRC 覆盖压缩负载与 tag，`BlockHandle.size` 不含这 5 字节。</details>

3. `TableReader::open` 会解码数据块吗？点查前 Bloom 未中会发生什么？
   <details><summary>答案</summary>不会。`open` 只读 footer/filter/index 元数据并把它们解码到内存；数据块由 `decode_data_block` 按需解码。`get_chain` 先查 `may_contain`，未中直接返回 `Ok(None)`，不碰任何数据块；`stats()`/`new_iterator()` 才会 `ensure_entries` 解完整张表。</details>

4. `TableReader::reopen` 为什么需要 `/proc/self/fd`？为什么不用 `File::try_clone()`？
   <details><summary>答案</summary>快照迭代器可能在被压缩删除旧 SST 后仍需克隆，此时按原路径打开会 `NotFound`；Linux 下打开 `/proc/self/fd/<fd>` 会创建独立的 open file description，能继续读已 unlink 的 inode。当前块读取改成了位置读 `read_at`/`seek_read`（不依赖共享 seek 光标），但 `reopen` 仍保留 procfd 路径：它产生独立 open file description、与参考实现一致且不记录易失效的 procfd 路径；若退化回 `seek+read_exact`，共享偏移的 `dup` 才会重新成为问题。</details>

## 8 误区与扩展

- **误区 1：“SSTable 可以原地修改/覆盖写”** → 纠正：它是 immutable 只读文件；flush 与 compaction 永远写新文件号，成功后改 manifest 换引用，再把旧文件交给 `evict_caches_locked` 和 `fs::remove_file`。
- **误区 2：“本仓库格式与 Pebble/RocksDB 通用”** → 纠正：magic、footer、filter 布局与块 trailer 都是自研的，只保证 Rust 与 Zig/Go 参考实现互通；不要把 `.sst` 直接喂给 RocksDB。
- **误区 3：“`TableReader::open` 或 DB 点查会把整张 SST 读进内存”** → 纠正：文件背衬 reader 只保存 `File` 句柄与 header 解析结果，块按需位置读 `read_at`/`seek_read` 解码；DB `get_cached_reader_locked` 现在也打开文件背衬 reader 并接上共享有界解码块缓存，不再把整表镜像塞进 `BlockCache`。只有显式内存背衬 `TableReader::open(data)` 才把整表字节放在内存里，且 `entries_loaded` 仍要等 `ensure_entries`/`stats`/`new_iterator`。
- **误区 4：“zstd 压缩结果与 Zig/Go 逐字节一致”** → 纠正：Rust 版使用 `zstd` crate（libzstd 帧格式），与 Zig 的原生 libzstd 或 Go 的纯 Go 编码器压缩字节不保证相同，但双方都能按 `varint(length) ++ frame` 分帧互解；对 `none/snappy/lz4` 才做逐字节真值断言。
- **下一步**：读 [布隆过滤器](bloom-filter.md) 与 [块缓存](block-cache.md) → [Manifest](manifest.md) 看表如何被版本管理 → [合并迭代器](merging-iterator.md) 看 `BlockIterator` 如何参与 k 路归并；扩展阅读 `../docs/04-SSTable-压缩饼干.md`、`../.algorithms/ondemand-read.md`、`../.algorithms/prefix-coding.md`、`../.algorithms/compression.md`、`../.commit/c64527f-ondemand-block-reads.md`、`../.commit/104d6f2-hostile-battery.md`、`../.commit/c2c5a15-pr1-rust-parity.md`。
