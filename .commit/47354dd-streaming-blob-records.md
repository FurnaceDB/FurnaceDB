# 取一件行李不必搬空整个托运处：Blob 记录按 offset 流式读取

> 提交：`47354dd` —— `crates/furnacedb-kv/src/blob.rs` 新增
> `read_blob_record_from_path` / 流式字段解析与增量 CRC，`read_blob_record`
> 改走流式路径；`crates/furnacedb-kv/src/db.rs` 的 `resolve_value_locked`
> 仅对 `file_len <= block_cache_capacity` 的小 blob 整镜像缓存，大 blob 流式
> 解析单条记录；`materialize_range_del` 的 resolver 同步改流式；新增
> `blob_record_stream_reads_selected_record_and_rejects_truncation` 与
> `db_large_blob_reads_stream_when_larger_than_block_cache` 回归。

## 为什么做

上一轮把 `BlockCache` 从 SST 整表镜像缩回 Blob 原始镜像专用，但 read 路径仍是：

```text
BlobHandle(file_num, offset, len)
  → BlockCache.lookup("blob-{n}") 命中 → 解析整份镜像
  → 未中 → fs::read(BLOB-n.blob)（整文件！）→ insert（超预算时被 BlockCache 拒绝）→ 解析
```

`BlockCache` 的 `insert` 对超过 `block_cache_capacity` 的单值直接拒绝，但拒绝发生
在**已经 `fs::read` 完整个文件之后**。一个 Blob 文件只追加不拆分，可能同时装着
很多大值：取其中一个 100KB 值却要先读入几十 MB 的整个 `BLOB-*.blob`，内存峰值
与无用 I/O 都随文件总大小而非目标记录大小增长；`materialize_range_del` 的
resolver 也同样整文件读。给 blob 文件加一个有界整镜像缓存本来只该加速小文件，
却在“大文件未命中”路径上放大了成本。

## 方案是怎么选出来的

1. **继续整文件读 + 靠 BlockCache 拒绝超预算值（弃）** —— 拒绝在读取之后，省不了
   内存峰值与 I/O；缓存预算只能限制“留下什么”，不能限制“读进来什么”。
2. **`mmap` 后切片解析（弃）** —— 平台差异、映射生命周期/截断 SIGBUS 风险、
   需要 `unsafe`/外部依赖；本项目坚持 `#![forbid(unsafe_code)]` 与纯 `Result`
   错误面。
3. **一次 `fs::read` 读固定大前缀再增量补齐（部分可行但更绕）** —— 记录头
   `key_len` 可变且 key 任意长，固定前缀不够时仍要补读；直接用
   `BufReader<File>` + `seek(offset)` + 逐字段 `read_exact` 更清晰，边界由
   元数据文件长度 + 剩余字节计数器控制。
4. **流式逐字段解析 + 增量 CRC（采用）** —— `read_blob_record_from_path(path, offset)`：
   - `File::open` → `metadata().len()`；`offset >= file_len` 直接 `Corruption`；
   - `BufReader::seek(Start(offset))`，用 `remaining = file_len - offset` 做上界；
   - `key_len`/`stored_len` 用与 `decode_uvarint` 相同的 10 字节/第 10 字节
     `<=1` 规则从流里读，任何截断/溢出都映射 `Corruption`；长度先与 `remaining`
     和 `usize::MAX` 比较再分配，防止恶意 varint 引发巨分配；
   - `key`/`seq u64LE`/`codec u8`/`stored_len`/`stored` 逐段读取并同步更新
     `crc = crc32c(chunk, crc)`（同一 `crc32c` 链式语义与一次性 CRC 等价，测试
     覆盖全部 codec 与损坏翻转）；
   - 读 4 字节 `masked_crc32c` 后比较 `mask_crc(crc)`；`codec > 3` 在 CRC 前
     即按原顺序返回 `Corruption`；最后 `decompress` 得到 owned `BlobRecord`。
5. **DB 对所有 blob 都流式、不再用 `BlockCache`（弃）** —— 小 blob 文件（例如
   单个阈值附近的小值）重复读取时整镜像缓存的收益仍成立，且 `BlockCache`/
   指标文档与既有路径要保持；因此只在文件长度超过 `block_cache_capacity` 时
   切流式，小文件仍整镜像 `fs::read` + `insert`。
6. **大文件流式读取时顺便缓存整镜像（弃）** —— 会重新引入大内存占用；超预算
   文件明确不写 `BlockCache`，每次只读目标记录。

## 关键机制

- **`blob.rs` 流式实现**
  - `read_exact_limited(reader, &mut remaining, buf)`：`buf.len() as u64 > remaining`
    立即 `Corruption`（等价于原先 `pos + len > data.len()`），`read_exact`
    的 `UnexpectedEof` 也映射 `Corruption`，其他 I/O 错保留 `FromIo`，成功扣减
    `remaining`。
  - `read_uvarint_stream(reader, &mut remaining, &mut crc)`：最多 10 字节；第 9 字节
    （10 字节编码）只允许 0/1；与 `decode_uvarint` 的 `Overflow`/`Truncated`
    最终在 blob 层都映射为 `Corruption` 的语义一致；每读 1 字节都更新 CRC。
  - `read_blob_record_from_path(path, offset)`：按字段读 `key_len/key/seq/codec/
    stored_len/stored/crc`，返回 `BlobRecord { key, seq, value }`；记录后的尾随
    数据不读取也不影响结果（与 `read_blob_record_from_data` 一致）。
  - `read_blob_record(dirname, file_num, offset)` 改为调用
    `read_blob_record_from_path(blob_path(dirname, file_num), offset)`；
    `read_blob_record_from_data` 保留供内存镜像缓存路径与 hostile 单测使用。
- **`db.rs` 读取决策**
  - `resolve_value_locked`：`decode_blob_handle` → 若启用缓存先查
    `BlockCache("blob-{n}")`，命中走 `resolve_from_blob_image_locked`；
  - 未中后 `fs::metadata(path)`（NotFound → `Corruption`，其他 I/O 原样）；
    `cache_whole = use_cache && file_len <= opts.block_cache_capacity as u64`：
    - 小文件：`fs::read` 整份 → `block_cache.insert` → 从镜像解析；
    - 大文件（或容量 0）：`read_blob_record(&self.dirname, h.file_num, h.offset)`
      流式解析单条记录（NotFound 仍映射 `Corruption`）。
  - 两条路最终都走 `resolve_from_blob_record_locked(key, h, rec)` 校验
    `rec.value.len() as u64 == h.len` 与 `rec.key == key`，错则 `Corruption`；
    `resolve_from_blob_image_locked` 只是先 `read_blob_record_from_data` 再复用
    该校验，避免两套逻辑漂移。
  - `materialize_range_del` 的 resolver 闭包改调 `read_blob_record(&dir,...)`
    并做同样 key/len 校验，不再 `fs::read` 整个 blob 文件。
- **测试**
  - `blob_record_stream_reads_selected_record_and_rejects_truncation`：同一 blob
    文件追加两条记录（无压缩 + Snappy），`read_blob_record` 分别按 offset 取到
    正确 key/seq/value（证明尾随第二条记录不干扰）；翻转第二记录字节触发
    CRC `Corruption`；截掉文件末尾 1 字节后第二记录 `Corruption`；`offset ==
    file_len` 也 `Corruption`。
  - `db_large_blob_reads_stream_when_larger_than_block_cache`：设
    `block_cache_capacity = 64`、`blob_threshold_bytes = 32`，写 512B 值 flush
    后读取并校验（走流式），删除/再插入 200B+300B 多值同文件读取，覆盖超预算
    路径与小文件路径切换。
  - 既有 `blob_record_roundtrip_all_codecs`（`read_blob_record` 全部四种 codec）、
    `blob_hostile_offsets`、`db_blob_separation_roundtrip_and_gc`、
    `db_blob_large_values_roundtrip_across_reopen` 等全部保持通过。

## 过程中抓到的 bug / 边界

- **CRC 链式等价性**：必须保证 `crc32c` 的 `prev` 语义与一次性覆盖整段字节
  完全一致；实现按字段顺序更新 `crc = crc32c(chunk, crc)`，最终比较
  `mask_crc(crc)`；新增测试对整条记录翻转字节能稳定抓到。
- **先分配再判断长度的风险**：恶意 `key_len`/`stored_len` 可以声明极大值；
  流式读取在读 `key`/`stored` 前先校验 `len <= remaining && len <= usize::MAX`，
  与内存版 `checked_slice` 的边界错误同样返回 `Corruption`，不产生巨大分配。
- **偏移/截断边界**：`offset >= file_len` 明确拒绝；字段跨过文件尾由
  `read_exact_limited` 提前检查并返回 `Corruption`；`offset` 后的尾随记录不会
  影响 CRC（CRC 只覆盖 `keylen..stored`，与格式定义一致）。
- **小文件缓存行为不回退**：不能因为改成流式就把原先 <= 缓存预算的 blob 整镜像
  命中收益丢掉；因此 metadata 判定后仍保留整镜像缓存分支，且只在超预算时才
  流式读取。`db_blob_separation_roundtrip_and_gc` 等小文件路径继续通过。

## 验证矩阵

- `cargo fmt --all -- --check`（通过）
- `cargo clippy --workspace --all-targets --all-features --offline`（0 警告）
- `RUSTDOCFLAGS="-D warnings" cargo doc --workspace --no-deps --offline`（通过）
- `cargo test --workspace --offline` 与 `--release`：**450 passed、0 failed、0 ignored**
- `FURNACE_SEED=1..6 cargo test --workspace --offline`：各 **450/450**
- `BIN=./target/release/furnacedb ./scripts/crash-loop.sh 10`：10/10
- 跨语言互操作脚本：DB / SQL / SQ8 向量索引 / checkpoint / 四种压缩全通过
- 文档相对 `.md` 链接审计：0 死链

## 诚实声明

- 流式读取仍需从文件头 `seek` 到 `offset`（`BufReader::seek` 在 `File` 上实际是
  `lseek` 系统调用，不顺序读前面字节）；随机访问 offset 很靠后的记录仍是
  一次 seek + 读记录本身。非 `File` 流不支持，仅针对真实 blob 路径。
- 小 blob 文件仍按整文件长度是否 `<= block_cache_capacity` 决定是否整镜像
  缓存；若一个文件略小于预算但里面记录很多，缓存的是整文件（保持既有设计），
  并不会按记录级缓存。`BlockCache` 仍是通用字节缓存，未做 Blob 记录级缓存。
- 流式解析在 `File::open`/`metadata`/`read_exact` 遇到非 EOF I/O 错误时保留
  `Error::Io`；原 `fs::read` 路径同样如此；文件不存在在 DB 解析层仍映射为
  `Error::Corruption`（与契约一致）。旧内存版 `read_blob_record_from_data`
  保留，用于缓存镜像解析与 hostile 测试。
- 未改变 Blob 记录/句柄格式、压缩、GC 语义或 SQL/向量格式；无 `unsafe`、
  无新依赖。
