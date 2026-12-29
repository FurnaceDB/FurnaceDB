# 压缩三剑客：Snappy / LZ4 / Zstd 的行李打包术（compression）

> 一句话：解决“块太大、IO 太贵”——像托运行李选压缩袋：Snappy 快、LZ4 更均衡、Zstd 最狠但走标准帧；源码锚点 `crates/furnacedb-kv/src/compression.rs:Compression/compress_level/decompress`、`snappy.rs:snappy_encode/snappy_decode`、`lz4.rs:lz4_encode/lz4_decode`、`zstd.rs:zstd_encode_level/zstd_decode`、`sstable.rs:verify_block`。行号会漂移，以符号名为准。

## 1 生活比喻

SSTable 的每个数据块/索引块/过滤块出门前都要打包：

- **None**：不打包，原样上行李带，最快但最大。
- **Snappy**：按压式真空袋，按一下就走，速度快、压缩比中等；本仓是逐字节兼容参考实现的纯 Rust 编码/严格解码。
- **LZ4**：手摇抽气泵，哈希表找重复串、多花一点步骤换更高压缩比；同样是纯 Rust 实现。
- **Zstd**：工业压缩机，压缩比最高；Rust 版直接依赖 `zstd` crate（`zstd = "=0.13.3"`，随附 C 源离线编译），但保留本仓自己的“行李牌”：先把未压缩长度编成 uvarint，后面接标准 zstd frame。字节流不保证与 libzstd 编码逐字节相同，但标准帧可双向解码。

收件时（读块）先看 5 字节 trailer：`[ctype:u8][masked_crc32c:u32 LE]`。CRC 覆盖“压缩后的载荷 + ctype”，所以既验数据完整性，也防“Snappy 包被贴成 Zstd 标签”。验封通过才按 ctype 解压，并且解压输出长度有 64 MiB 安全上限（`6286c5d` 由 1 GiB 收紧）。

## 2 为什么需要它

| 不做或做歪 | 后果 | 仓库里的对应历史 |
|---|---|---|
| 不压缩 | SST 大数倍，磁盘占用与读放大上升 | `68f5aed` 初始 SST 已预留压缩钩子与 None/Snappy/LZ4 |
| 编码表放栈上或每次重建 | 大表压缩 CPU 浪费、深线程栈可能溢出 | `870ba01` 历史 Zig 改堆表/统计缓存；Rust `snappy.rs`/`lz4.rs` 用堆 `Vec` 表 |
| 恶意长度 preamble 直接分配 | 脏输入声称数 GB 即可触发 OOM | `f74f507` 与 `5e1dbca` 历史加固补 64 MiB 上限；Rust `snappy/lz4/zstd` 均设上限 |
| 编译期强依赖系统 libzstd | 没装库的机器编不过/跑不起 | 历史 Zig 用运行时 `dlopen`（`5e1dbca`）；Rust `fbaf754` 改为 `zstd` crate 标准帧 |
| zstd 级别写死 | 冷数据想压更狠、热数据想更快都没旋钮 | `168b876` 增加 `Options.zstd_level`；Rust `compress_level` 钳制 `[1,22]`，0 映射 1 |

## 3 怎么做

写块（`write_block_with_trailer_compressed`）：

```
block_data
  → payload = compress_level(codec, block_data, zstd_level)?
  → ctype = codec.to_u8()   // None=0, Snappy=1, Zstd=2, Lz4=3
  → crc = crc32c(payload, 0); crc = crc32c(&[ctype], crc)
  → file += payload ++ [ctype] ++ mask_crc(crc).to_le_bytes()
  → BlockHandle{ offset = payload 起点, size = payload.len() }
```

读块（`verify_block`）：

```
raw = file[offset .. offset+size+5]
  len < 5 → Corruption
  stored = raw[..len-5]; ctype = raw[len-5]; want = u32 LE at raw[len-4..]
  crc = mask_crc(crc32c(&[ctype], crc32c(stored, 0)))
  crc != want → Corruption
  ctype ∉ {0,1,2,3} → UnsupportedCompression
  → decompress(Compression::from_u8(ctype), stored) → Result<Vec<u8>>
```

各 codec 帧格式：

```
Snappy: uvarint(uncompressed_len) ++ raw snappy block (literal/copy tags)
LZ4:    uvarint(uncompressed_len) ++ raw LZ4 block sequence
Zstd:   uvarint(uncompressed_len) ++ standard zstd frame
None:   原样字节
```

| codec | tag | 速度/压缩比 | 实现 | 解码失败行为与上限 |
|---|---|---|---|---|
| None | 0 | 最快 / 1.0 | 恒等拷贝 | 只验 CRC；无解压 |
| Snappy | 1 | 快 / 中 | 纯 Rust `snappy.rs`，14 位哈希表 | 声明输出 `>64 MiB` → `TooLarge`；坏流/截断/越界 → `Corruption` |
| LZ4 | 3 | 较快 / 中高 | 纯 Rust `lz4.rs`，14 位哈希表、末 5 字节 literal | 声明输出 `>64 MiB` → `Corruption`；坏序列/越界 → `Corruption` |
| Zstd | 2 | 较慢 / 最高 | `zstd` crate 标准帧 + uvarint 长前缀 | 声明 `>64 MiB`、截断、varint 溢出、解出长度≠声明 → `Corruption`；编码失败 → `CompressionFailed` |

选项与装配：`Options.compression` 默认 `Compression::None`，`Options.zstd_level` 默认 3；`compress_level` 仅对 Zstd 使用级别并 `clamp(1, 22)`（0 变 1）；`Compression::is_supported()` 对 None/Snappy/Lz4 恒真，对 Zstd 调 `zstd_available()`（当前恒 `true`）。`Options::validate` 在打开库时检查 `compression` 与 `blob_compression` 可用性。blob 记录同样带 1 字节 codec 与 `compress_level`/`decompress`，大值分离阈值由 `blob_threshold_bytes` 控制。

## 4 源码实现

- `crates/furnacedb-kv/src/compression.rs`：`#[derive(Default)] enum Compression { #[default] None, Snappy, Zstd, Lz4 }`，`name()` 返回 `"NoCompression"/"Snappy"/"Zstd"/"LZ4"`；`is_supported()`；`to_u8()`/`from_u8()`（`from_u8` 对未知值回落 `None`，调用方必须先校验原始 tag，例如 `verify_block` 先判 0..=3 再 `from_u8`）；`compress`/`compress_level`/`decompress` 是门面，按枚举分派到 `snappy_*`/`lz4_*`/`zstd_*`；`unsupported_compression()` 保留兼容错误。
- `crates/furnacedb-kv/src/snappy.rs`：`SNAPPY_MAX_DECODE_BYTES = 64<<20`、`SNAPPY_MAX_HASH_TABLE_BITS = 14`、`SNAPPY_INPUT_MARGIN = 15`；`snappy_encode(input) -> Vec<u8>` 是参考编码器逐行移植（不返回 `Result`），先写 `uvarint(len)`，短输入直接 literal；哈希表 `vec![0u16; 1<<14]` 在堆上；literal/copy（1/2/4 字节 offset）标签编码；`snappy_decode(input) -> Result<Vec<u8>>` 校验 varint 前缀（最多 5 字节左右、超 `64<<20` 返回 `TooLarge`），先分配输出缓冲但不超上限，逐 tag 检查 extra-length 字节、offset≠0 且 `offset <= written`、写指针不超 `out.len()`，结束时 `written == out.len()` 否则 `Corruption`。
- `crates/furnacedb-kv/src/lz4.rs`：`LZ4_HASH_BITS=14`、`LZ4_LAST_LITERALS=5`、`LZ4_MIN_MATCH=4`、`LZ4_MAX_DECODE_SIZE=64<<20`；`lz4_encode` 同样 `uvarint(len) ++ raw block`，堆上 `Vec<usize>` 哈希表与 `Vec<bool>` 标记，保留末尾 5 字节 literal；`lz4_decode` 读 varint 时若 `shift >= 35` 返回 `Corruption`，`uncompressed_len > 64 MiB` 返回 `Corruption`（不是 `TooLarge`），所有长度累加用 `checked_add`，检查 literals 不越输入/输出、offset≠0 且 `offset <= written`、match_len 不越输出，末尾严格校验 `written == out.len()`。
- `crates/furnacedb-kv/src/zstd.rs`：`ZSTD_MAX_DECODE_BYTES = 64<<20`；`zstd_available() -> bool { true }`（因为依赖 crate 在编译期链接）；`zstd_encode_level(input, level)` 先 `append_uvarint(len)`，空输入返回仅 `varint(0)`，否则 `level.clamp(1,22)` 后 `zstd::bulk::compress(input, level)`，失败映射 `CompressionFailed`；`zstd_encode` 固定 level 3；`zstd_decode` 手动解析 uvarint 长度前缀（最多 10 字节、shift>56 拒绝），`want == 0` 直接返回空，`want > 64 MiB` 或尾部缺失返回 `Corruption`，调用 `zstd::bulk::decompress(&input[pos..], want_usize)` 并校验输出长度精确等于 `want`。
- `crates/furnacedb-kv/src/sstable.rs`：`TableBuilder` 持有 `compression` 与 `zstd_level`；`write_block_with_trailer_compressed` 对数据块、filter 块、index 块统一走上述 trailer；`verify_block` 验 CRC、白名单 ctype 再 `decompress`；`decode_block` 只处理解压后的前缀编码块。`sst_matches_zig_vectors` 对照 `testdata/zigvec/sst_{none,snappy,lz4}.bin` 逐字节；`zig_vector_snappy_text`/`lz4_text` 对照纯文本向量。
- `crates/furnacedb-kv/src/blob.rs`：blob 记录布局 `[keylen uvarint][key][seq u64LE][codec u8][stored_len uvarint][stored][masked_crc u32LE]`；`append_blob_record` 在进程锁 + O_APPEND 下追加并 `sync_all`；`read_blob_record` 按 offset 流式读取单条记录；`read_blob_record_from_data` 校验 `offset < data.len()`、uvarint 与切片边界、`codec <= 3`（否则 `Corruption`）、记录 CRC，再 `decompress(comp, stored)`。`blob_record_roundtrip_all_codecs` 对四种 codec 做往返与坏 CRC 测试。
- Rust 所有权/错误：编解码输入输出都是 `&[u8]`/owned `Vec<u8>`，错误统一 `crate::errors::Error`（`TooLarge`/`Corruption`/`CompressionFailed`/`UnsupportedCompression`），编码器返回纯 `Vec<u8>` 的路径（Snappy/LZ4）不会中途失败，Zstd 编码返回 `Result`。

## 5 在本仓库的演进

- 历史 Zig 阶段：`68f5aed` 首版有 None/Snappy/LZ4 与压缩钩子；`870ba01` 把大哈希表从栈挪到堆；`f74f507` 给 Snappy/LZ4 加 `Corruption` 分支与 64 MiB 上限；`5e1dbca` 以运行时 `dlopen` 方式接入系统 libzstd（五函数绑定、版本线、64 MiB 封顶）；`168b876` 增加可调 `zstd_level`（钳制 1–22）；`f66dee1` 补手记规范。历史细节见 `../.commit/5e1dbca-zstd-via-dlopen.md`、`../.commit/168b876-zstd-level.md`。
- Rust 完整移植 `fbaf754`：明确放弃 `dlopen`/手写 FFI，改用 Cargo 依赖 `zstd = "=0.13.3"`（标准帧，随附 C 源离线编译），只保留本仓 `varint(uncompressed_len) ++ frame` 分帧与 SST/blob trailer；Snappy/LZ4/Wyhash/CRC32C 继续纯 Rust 实现以保证与 Zig 真值向量逐字节一致。`zstd_available()` 因此恒为真、`Compression::Zstd.is_supported()` 恒真；README 声明 zstd 压缩字节流不保证逐字节等同 libzstd/Go，但可双向解码，且 Rust 读取端支持历史 Zig blob 漏掉的 codec 2。
- 后续 `c2c5a15`：补齐懒迭代器/旧表删除后 reopen 的 parity 测试，不改变压缩编码；`6a0ad94`/`807fb27` 是 Raft 回环测试与 crash-loop 进程组等待修复，让全工作区回归更稳定。

## 6 动手玩

1. 四 codec 往返与新 zstd 行为：

```sh
cargo test -p furnacedb-kv --lib all_codecs_roundtrip
cargo test -p furnacedb-kv --lib codec_tags_and_names
cargo test -p furnacedb-kv --lib zstd_roundtrip_and_empty
cargo test -p furnacedb-kv --lib zstd_level_zero_clamps_to_one
cargo test -p furnacedb-kv --lib zstd_decode_rejects_output_beyond_declared_length
```

2. 纯 Rust Snappy/LZ4 与 SST 字节向量：

```sh
cargo test -p furnacedb-kv --lib snappy_known_literal_vector_and_hostile
cargo test -p furnacedb-kv --lib lz4_hostile
cargo test -p furnacedb-kv --lib sst_matches_zig_vectors
cargo test -p furnacedb-kv --lib db_compression_and_blob_compression_roundtrip
```

3. CLI 体验基准与校验（压缩通过 Rust Options 配置；CLI 本身用默认 Options）：

```sh
cargo build --release --workspace
./target/release/furnacedb bench /tmp/z1 2000
./target/release/furnacedb verify /tmp/z1
```

4. 小 Rust 实验（直接压/解与在 DB 上启用 Zstd）：

```rust
use furnacedb_kv::{compress_level, decompress, Compression, Options, DB};

fn main() -> furnacedb_kv::Result<()> {
    let data = b"room-reservation-2026-".repeat(200);
    let z = compress_level(Compression::Zstd, &data, 3)?;
    assert_eq!(decompress(Compression::Zstd, &z)?, data);
    assert_eq!(Compression::Zstd.to_u8(), 2);

    let opts = Options {
        compression: Compression::Zstd,
        zstd_level: 3,
        ..Options::for_tests()
    };
    let db = DB::open("/tmp/zstd-db", opts)?;
    db.set(b"k", &data)?;
    db.flush()?;
    assert_eq!(db.get(b"k")?, data);
    println!("zstd block stored {} -> {} bytes", data.len(), z.len());
    Ok(())
}
```

## 7 自测 3 问

1. **问：为什么压缩块的 CRC 要把 `ctype` 也算进去？**
   <details><summary>答案</summary>为了防“包配错钥匙”：压缩载荷本身可能完好，但若 ctype 字节被篡改（例如 Snappy 被标成 Zstd），解压器会走错分支。CRC 覆盖 `payload` 后再接 `ctype`，任何一方变化都会让 `verify_block` 在解压前返回 `Corruption`。未知 ctype（即使 CRC 对得上）则返回 `UnsupportedCompression`。</details>

2. **问：Zstd 的 `varint(uncompressed_len) ++ frame` 有什么好处？**
   <details><summary>答案</summary>和 LZ4/Snappy 保持同一种“先声明输出长度”的门面：解码器可以在调用解压前就检查长度是否超过 64 MiB，并给输出缓冲设上界，脏帧不能声称 4 GiB 骗分配器 OOM。对 Zstd 来说 frame 本身带内容大小，但仍保留这个本仓自有的长度前缀以确保与旧格式一致和上限检查统一；空输入则只写 `varint(0)`。</details>

3. **问：为什么 Rust 版 Zstd `available()` 恒真，不再像历史 Zig 那样可能降级？**
   <details><summary>答案</summary>历史 Zig 通过运行时 `dlopen` 借系统 libzstd，缺库时 `available()==false` 并拒绝选 Zstd；Rust 版把 `zstd` crate 作为唯一第三方依赖编进二进制（crate 自带 C 源离线构建），不存在运行时找不到库的分支，所以 `zstd_available()` 返回 `true`。若未来更换依赖或裁剪构建，必须同步改 `Compression::Zstd::is_supported()` 与 `Options::validate`。</details>

## 8 误区与扩展

- **误解“压缩比越高越好”。** 纠正：要看 CPU+IO 总账。热数据频繁点查时解压/再压缩成本可能超过省下的 IO；Snappy/LZ4 往往更合适，Zstd 更适合冷数据/归档或块较大场景，且可用 `zstd_level` 调 1–22。
- **误解“压缩能替代前缀编码”。** 纠正：两者正交。前缀编码吃有序 key 的公共前缀红利，压缩吃字节序列的熵冗余；SST 块先做前缀编码再整块压缩，可以叠加收益。
- **误解“`Compression::from_u8(200)` 返回 `None` 就代表容错”。** 纠正：`from_u8` 只是门面映射，未知 tag 的拒绝由调用方完成：`verify_block` 先检查 `ctype` 白名单失败返回 `UnsupportedCompression`，blob 解码检查 `codec > 3` 返回 `Corruption`；直接调用 `decompress` 前必须确认 tag 合法，否则会静默按 None 当原始数据。
- **误解“LZ4 和 Zstd 超限都报 `TooLarge`”。** 纠正：当前实现中 Snappy 声明输出超 64 MiB 返回 `Error::TooLarge`；LZ4 与 Zstd 超限返回 `Error::Corruption`。这是各 codec 移植时保留的既有差异，测试按此断言。

延伸阅读：[压缩与 Blob](../docs/08-压缩与Blob-行李托运.md)、[压缩双子星](../docs/12-压缩双子星-内脏.md)、[SSTable 结构](../.data-structures/sstable.md)、[Bloom filter](../.data-structures/bloom-filter.md)、[Zstd dlopen 历史手记](../.commit/5e1dbca-zstd-via-dlopen.md)、[zstd level 手记](../.commit/168b876-zstd-level.md)、[前缀编码](prefix-coding.md)、[CRC 校验](crc.md)。
