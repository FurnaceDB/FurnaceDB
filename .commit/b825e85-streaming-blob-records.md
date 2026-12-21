# 取一件行李不必搬空整个托运处：Blob 记录按 offset 流式读取

> 提交：`b825e85` —— `crates/furnacedb-kv/src/blob.rs` 新增
> `read_blob_record_from_path` 流式字段解析与增量 CRC，
> `read_blob_record` 改走流式路径；`crates/furnacedb-kv/src/db.rs` 的
> `resolve_value_locked` 仅对 `file_len <= block_cache_capacity` 的小 blob 整镜像缓存，
> 超预算大 blob 流式解析单条记录；`materialize_range_del` resolver 同步改流式；
> 新增 `blob_record_stream_reads_selected_record_and_rejects_truncation` 与
> `db_large_blob_reads_stream_when_larger_than_block_cache` 回归。

## 为什么做

主线读 Blob 的路径是：`BlockCache("blob-{n}")` 命中则解析整份镜像；未中则
`fs::read(BLOB-n.blob)` **把整个文件读进内存**，再尝试 `BlockCache.insert`（超过
`block_cache_capacity` 时被拒绝）并解析。`BlockCache` 预算只能限制“缓存留下什么”，
阻止不了“读取整份文件”的内存峰值：一个 Blob 文件只追加不拆分，取其中一个 100KB
值可能先读入几十 MB 整文件；`materialize_range_del` 的 resolver 也一样。

## 方案选择

- **继续整文件读、靠 BlockCache 拒绝超预算值（弃）**：拒绝在读取之后，峰值与
  无用 I/O 仍在。
- **`mmap` 切片（弃）**：跨平台、截断 SIGBUS、生命周期与 `unsafe`/依赖代价高；
  项目坚持 `#![forbid(unsafe_code)]` 与 fail-closed `Result`。
- **流式逐字段解析（采用）**：`read_blob_record_from_path(path, offset)`：
  `File::open` → `metadata().len()` 做上界（`offset >= file_len` 直接 `Corruption`）
  → `BufReader::seek(Start(offset))` → 按记录格式读字段并增量更新
  `crc = crc32c(chunk, crc)`：
  - uvarint 复用 10 字节/第 10 字节 `<=1` 的边界规则；截断/超长都 `Corruption`；
  - key_len/stored_len 先与 `remaining` 及 `usize::MAX` 比较再分配，防恶意巨大分配；
  - 读取 `key`/`seq u64LE`/`codec u8`/`stored`，`codec > 3` 在 CRC 前直接
    `Corruption`；读 4 字节 masked CRC 与 `mask_crc(crc)` 比较后 `decompress`。
- **DB 仅小文件走整镜像缓存（采用）**：未命中后先 `fs::metadata`；仅
  `file_len <= block_cache_capacity` 时 `fs::read` 整份 → `BlockCache.insert`；
  大文件走 `read_blob_record(&self.dirname, h.file_num, h.offset)` 流式读取。
  两条路都经 `resolve_from_blob_record_locked` 校验 `rec.key == key` 与
  `rec.value.len() == h.len`，错则 `Corruption`；文件 NotFound 仍映射 `Corruption`。
- `materialize_range_del` 的 resolver 同样改 `read_blob_record` 流式并做相同校验。

## 关键机制 / 测试

- `read_exact_limited` 在 `buf.len() > remaining` 时直接 `Corruption`（等价原
  `checked_slice` 的越界判断），`UnexpectedEof` 也映射 `Corruption`，其他 I/O 错保留。
- 保留 `read_blob_record_from_data` 给缓存镜像解析与 hostile 内存镜像测试。
- `blob_record_stream_reads_selected_record_and_rejects_truncation`：同一文件追加两条
  记录（None + Snappy），分别按 offset 读取正确；翻转字节/截断末尾/offset=EOF 都
  `Corruption`，尾随记录不干扰第一条。
- `db_large_blob_reads_stream_when_larger_than_block_cache`：`block_cache_capacity = 64`
  + `blob_threshold_bytes = 32`，512B 值与同文件 200B/300B 多值 flush/读取正常。

## 诚实声明

- 小 Blob 文件仍整镜像缓存（按文件长度是否 <= 预算），没有做记录级缓存；
  `BlockCache` 仍是通用字节缓存。流式读取用 `lseek` 到 offset 后读目标记录，靠后
  offset 仍是一次 seek + 读记录字节。
- 非 EOF I/O 错误保留 `Error::Io`，文件不存在在 DB 解析层仍按契约映射
  `Corruption`。未改 Blob 记录/句柄格式、压缩、GC 与否；无 `unsafe`。
- 本 PR 只含 Blob 流式读取，不含解码块缓存、reader 池、孤儿清理、SQL/向量优化或
  Raft 测试修复；全局测试计数保持主线基线以免拆分 PR 冲突。

## 验证

- `cargo test -p furnacedb-kv --lib blob_record_stream_reads_selected_record_and_rejects_truncation`：1/1
- `cargo test -p furnacedb-kv --lib db_large_blob_reads_stream_when_larger_than_block_cache`：1/1
- `cargo test --workspace --offline`：441 passed / 0 failed
- `cargo fmt --all -- --check`、`cargo clippy --workspace --all-targets --all-features --offline` 通过。
