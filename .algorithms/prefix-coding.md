# 前缀压缩与 varint：给有序 key 记“省纸花名册”（prefix coding）

> 一句话：解决“有序 key 存全名太浪费、变长长度字段又怕恶意溢出”——像记班级名单只写与上行的不同处，每 16 行重抄全名做书签，所有长度用有上限的 varint；源码锚点 `crates/furnacedb-kv/src/sstable.rs:TableBuilder::encode_entry/decode_block/RESTART_INTERVAL` 与 `crates/furnacedb-kv/src/util.rs:append_uvarint/decode_uvarint/checked_slice`、`keys.rs:InternalKey`。行号会漂移，以符号名为准。

## 1 生活比喻

班级花名册全是 `student-2026-0001`、`student-2026-0002`……笨办法每行抄一遍全名，纸很快写满。新办法每行只记三件事：

1. “和上一行开头相同几个字”（`shared`）；
2. “后面不同的后缀有几个字”（`non_shared`）；
3. “值有多长”（`value_len`）；

然后跟上后缀和值。每 16 行（`RESTART_INTERVAL = 16`）强制把 `shared` 归零重写一行全名，并在块尾记下这一行的偏移量（restart 点）。这样顺序扫描时，最多沿着一组前缀链重建 16 条就能重新对齐；随机读时块级 index 先定位块，再在解码出的块内二分。

但“省纸”有两个前提：所有长度都用无符号 LEB128 varint 表示，且解码器面对任何坏字节都必须像海关一样拒绝，而不是越界读或 panic。

## 2 为什么需要它

| 不做或做歪 | 后果 | 仓库里的对应历史 |
|---|---|---|
| 每条都存完整内部 key | SST 体积膨胀，读放大和缓存都吃亏 | `68f5aed` 首版 SST 即带前缀压缩与 restart 表 |
| 没有 restart 点 | 若将来做块内跳跃查询/校验，只能从块头顺解且无法快速重置前缀 | 固定 `RESTART_INTERVAL=16` 折中空间与可重建性 |
| varint 无 10 字节上限 | 10 字节延续或超大移位可导致 panic/回绕 | `104d6f2` 修“十字节延续 panic”，测试抓出真实漏洞 |
| `shared/non_shared/value_len` 不查边界 | 脏块可让解码器读出块外，甚至分配巨内存 | `f74f507` 全链 `checkedSlice`/溢出安全；Rust `decode_block` 全 `Corruption` |
| 忽略尾部重启数 | `num_restarts = u32::MAX` 让偏移计算回绕或越界 | Rust `hostile_restart_count_and_order` 断言 `Corruption` |

## 3 怎么做

数据块/索引块里的条目编码：

```
entry := shared:uvarint | non_shared:uvarint | value_len:uvarint
         | key_suffix[non_shared] | value[value_len]

block := entry*                     // 最后一条结束后
         | restart_offset:u32 LE * num_restarts
         | num_restarts:u32 LE

block_on_disk := compress(block) | ctype:u8 | masked_crc32c:u32 LE
```

构造（`TableBuilder`）：

```
add(enc_key, value):
  校验 finished=false 且 compare_encoded(last_added, enc_key) 不为 Greater（否则 InvalidOrder）
  若 block_entries % 16 == 0:
      restarts.push(block_buf.len() as u32)
      shared = 0
   否则 shared = shared_prefix(last_key, enc_key)
  non_shared = enc_key.len() - shared
  append_uvarint(shared), append_uvarint(non_shared), append_uvarint(value.len())
  写 enc_key[shared..] 与 value；更新 last_key；block_entries += 1
  块缓冲达到 block_size → flush_block（追加 restart 表、压缩、写 5B trailer）
```

索引块也按 `RESTART_INTERVAL = 16` 做同样的前缀压缩；每个索引值是 `BlockHandle{offset,size}` 的两个 uvarint。文件末尾固定 40B footer 存 index/filter 的 `(offset,size)` 与 `SST_MAGIC`；Bloom filter 块为 1024 字节位图 + 7 次探测，同样带压缩 trailer。

读取（`decode_block`）：

```
if block_data.len() < 4 → Corruption
num_restarts = get_u32_le(block_data, len-4)
restarts_bytes = num_restarts as u64 * 4
if restarts_bytes + 4 > len as u64 → Corruption
restarts_off = len - 4 - restarts_bytes
pos = 0; last_key = []
while pos < restarts_off:
  依次 decode_uvarint(shared, non_shared, value_len)（任何错映射为 Corruption）
  每次读取后若 pos > restarts_off → Corruption
  if shared > last_key.len() → Corruption
  remaining = restarts_off - pos
  if non_shared > remaining || value_len > remaining - non_shared → Corruption
  key = last_key[..shared] ++ suffix；value = 下一段
  out.keys.push(key)；last_key = key
```

注意当前 Rust 实现的实情：`decode_block` 只读取 `num_restarts` 来定位条目区结尾，**并不按照 restart offset 跳读**；`TableReader` 与 `BlockIterator` 在 `decode_block` 得到完整 `DecodedBlock` 后，再对 `keys` 二分查找。restart 表写入与数量校验保持了格式兼容并为未来块内 seek 留位置，但不要误以为当前点查是“按 restart 跳表”。

| 项 | 取值/复杂度 | 说明 |
|---|---|---|
| `RESTART_INTERVAL` | 16 | 每 16 条强制写完整 key；前缀链越长、有序 key 越省 |
| varint 编码 | 1–10 字节，无符号 LEB128 | 每字节 7 位有效载荷；`u64` 最多 `ceil(64/7)=10` 字节 |
| 恶意 varint | `Error::Truncated` / `Error::Overflow` | 第 10 字节仅允许 bit 0（值 0 或 1），否则 `Overflow`；第 11 字节必 `Overflow` |
| 块解码 | 顺序 O(条目数 + 条目总字节) | 每块一次 CRC 校验与解压；`shared > last_key.len()` 等立即 `Corruption` |
| 块内点查 | 解整块 + 对解码 keys 二分 O(log m) | 寻块 O(log 块数) 来自 index 二分；restart 表当前不用于直接跳转 |
| 压缩收益 | 有序长公共前缀收益大；随机 key 几乎不省 | 与 Snappy/LZ4/Zstd 正交，可叠加使用 |

固定长度字段不走 varint：内部键尾部 `trailer` 固定 8 字节小端 `(seq << 8) | kind`，因为它是最高频、定长且需要严格排序语义的部分（`keys.rs:TRAILER_LEN = 8`）；`Kind` 保留未知字节值以便诊断/兼容，但写入 MemTable 时墓碑 kind 强制空值。

## 4 源码实现

- `crates/furnacedb-kv/src/sstable.rs`：
  - 常量 `DEFAULT_BLOCK_SIZE=4096`、`RESTART_INTERVAL=16`、`FOOTER_LEN=40`、`SST_MAGIC`、压缩 tag、`FILTER_BYTES=1024`、`FILTER_PROBES=7`。
  - `shared_prefix(a,b)` 线性比较公共字节；`BlockHandle { offset, size }` 提供 `encode/encode_into`（两个 uvarint），`decode_block_handle` 返回 `(BlockHandle, consumed)`，越界/截断返回 `Corruption`/`Truncated`。
  - `TableBuilder { block_size, compression, zstd_level, file, block_buf, restarts, block_entries, last_key, block_last, index_keys, index_vals, filter_bits, num_entries, smallest, largest, last_added, finished }`：`with_level` 构造；`add` 校验单调顺序、写重启点/前缀条目、更新 Bloom 并可能 `flush_block`；`flush_block` 写 restart 偏移数组与数量，经 `write_block_with_trailer_compressed` 压成 `[payload][ctype][masked_crc]`，记录 `index_keys` 为该块最后一条内部键、`index_vals` 为 handle；`finish` 封数据块、写 filter 块、写前缀压缩 index 块，最后固定 40 字节 footer 并 `std::mem::take` 返回文件字节；重复 `finish` 或 `finish` 后 `add` 返回 `Corruption`。
  - `decode_block` 见第 3 节：全部 varint 错误经 `map_err(|_| Error::Corruption)` 归一为 Corruption；长度先读成 `u64` 再检查 `usize::MAX` 与剩余字节；`DecodedBlock { keys: Vec<Vec<u8>>, values: Vec<Vec<u8>> }`。`verify_block` 先查 len≥5、CRC、合法 ctype（0..=3）再 `decompress`；`decode_block` 不检查 restart 偏移数组内容本身是否有序，只校验其数量能塞进块尾（测试 `hostile_restart_count_and_order` 覆盖超大 restart 数）。
- `crates/furnacedb-kv/src/util.rs` 与 `util/encoding.rs`（门面保留平铺导出）：
  - `append_uvarint(dst: &mut Vec<u8>, v: u64)` 逐 7 位写入；`varint_len(v) -> usize` 计算字节数；`decode_uvarint(buf) -> Result<(u64, usize)>` 用 `i` 索引限制最多 10 字节，`i == 9` 时若 `b >= 0x80` 或 `b > 1` 返回 `Overflow`，无数据或中途结束返回 `Truncated`，成功返回 `(value, consumed)`。
  - `checked_slice(data, pos, length: u64) -> Result<&[u8]>`：`pos > len` 或 `length > remaining as u64` 返回 `Corruption`，否则返回借用切片；`get_u16_le/get_u32_le/get_u64_le` 用 `checked_add` + `data.get(..)` 返回 `Option`，避免库代码 panic。
  - 单测 `varint_roundtrip` 覆盖 0/127/128/255/300/16384/u32::MAX/u64::MAX、截断 `[0x80]` 为 `Truncated`、十个 `0x80` 为 `Overflow`；`checked_slice_bounds` 覆盖边界与 `Corruption`。
- `crates/furnacedb-kv/src/keys.rs`：`InternalKey { user_key, seq, kind }`；`pack_trailer/unpack_trailer` 用 56 位 seq（`MAX_SEQUENCE_NUM = (1<<56)-1`）与低 8 位 kind；`encode_key` 返回 `user_key ++ trailer`；`decode_internal_parts` 借用返回 `(&[u8], seq, Kind)`；`compare_encoded` 宽松比较（坏键排前）而 `compare_encoded_strict` 返回 `Result<Ordering>`，迭代器/构建器内部按需选用，确保下游解坏键不会 panic。
- `crates/furnacedb-kv/src/table_reader.rs`（`parse_header` 在 `table_reader/header.rs`，`BlockIterator` 在 `table_reader/iter.rs`）：`parse_header`/`decode_data_block`/`BlockIterator` 使用 `decode_block` 与严格比较；`may_contain` 用 `wyhash_with_seed(0, user_key)` 的双哈希 Bloom，固定 1024B/7 probes，无假阴性。

## 5 在本仓库的演进

- 历史 Zig 阶段：`68f5aed` 首版 SST 就带前缀压缩、restart 点与 varint；`7a4bcbe` 做 Zig 0.16 风格整理；`f74f507` 安全硬化把块解析改成溢出检查并收拢到 `checkedSlice`；`104d6f2` 的脏水电池抓到一个真实 bug：`decodeUvarint` 在 10 字节延续时移位计数溢出导致 panic，修复为第 10 字节延续即 `Overflow`，同时加了 `sstable corrupt restart count is Corruption not panic` 测试；`c64527f` 懒读仍复用同一块解码器；`e4c6e03` 补 `DeleteSized` 等新 kind 编码兼容。对应手记：`../.commit/104d6f2-hostile-battery.md`、`../.commit/f74f507-security-hardening.md`。
- Rust 完整移植 `fbaf754`：用 `Vec<u8>`/`Result` 重写 `encode_block`/`decode_block` 与 `append_uvarint`/`decode_uvarint`/`checked_slice`；Rust 的 `decode_uvarint` 显式处理第 10 字节（仅允许 bit 0）与第 11 字节 `Overflow`，历史上 Zig 的“移位溢出 panic”在 Rust 类型/边界检查下无对应入口；`testdata/zigvec/{sst_none,sst_snappy,sst_lz4,batch,manifest,wal}.bin` 验证编码逐字节兼容；`sstable.rs` 与 `table_reader.rs` 的所有解析失败统一成 typed `Error`，库代码非测试路径不使用 `unwrap/expect/panic!`。
- 架构分层 `500e450`：`util.rs` 拆为 `util/{encoding,hash,bloom,cache,misc,tests}.rs`，`table_reader.rs` 拆为 `table_reader/{header,iter,tests}.rs`，门面重导出保持不变，编码/解析语义未改。
- 后续修复 `c2c5a15`：补齐 PR #1 的懒迭代器/克隆 parity 测试并修 `reopen` 在旧表被删后的 Linux 回退；与编码格式无变化，但再次验证了 `BlockIterator` 的解块与边界逻辑与 eager 路径一致。`6a0ad94`/`807fb27` 为分支上网络与 crash-loop 测试稳定性修复。

## 6 动手玩

1. varint 边界与字节向量：

```sh
cargo test -p furnacedb-kv --lib varint_roundtrip
cargo test -p furnacedb-kv --lib checked_slice_bounds
cargo test -p furnacedb-kv --lib sst_matches_zig_vectors
```

2. 脏 restart/顺序/压缩块：

```sh
cargo test -p furnacedb-kv --lib hostile_restart_count_and_order
cargo test -p furnacedb-kv --lib sstable_builder_reader_all_codecs
cargo test -p furnacedb-kv --lib sstable_hostile_inputs_never_panic
```

3. 小 Rust 实验（varint 编码 + 亲手构建带前缀压缩的 SST 块）：

```rust
use furnacedb_kv::{append_uvarint, decode_uvarint, encode_key, Kind, TableBuilder};

fn main() -> furnacedb_kv::Result<()> {
    let mut buf = Vec::new();
    append_uvarint(&mut buf, 300);
    assert_eq!(decode_uvarint(&buf), Ok((300, 2)));
    assert!(decode_uvarint(&[0x80; 11]).is_err());

    let mut tb = TableBuilder::new(4096);
    for i in 0..40u64 {
        let key = format!("student-2026-{i:04}");
        // 每条是不同 user key；同一 user key 的多版本须按 seq 降序追加
        tb.add(&encode_key(key.as_bytes(), 1, Kind::SET), b"value")?;
    }
    let image = tb.finish()?;
    println!("sst bytes = {}, entries = {}", image.len(), 40);
    Ok(())
}
```

可把 `RESTART_INTERVAL` 临时改小/改大做对比实验（只改实验分支）：有序长前缀 key 越多，压缩收益越明显；随机 key 则几乎看不出差别。

## 7 自测 3 问

1. **问：restart 点越密或越稀会怎样？**
   <details><summary>答案</summary>越密（如每 4 条）则重启行多、空间更大，但按 restart 重建前缀的步数更少，未来若按 restart 跳表查找更快；越稀（如每 64 条）则更省空间，但重启行之间的前缀链更长，块内重建/校验成本更高。当前 Rust 解码总是顺序解完整块，所以 `16` 主要影响空间与格式兼容，而不是点查步数。</details>

2. **问：为什么 varint 最多 10 字节？第 11 字节会怎样？**
   <details><summary>答案</summary>`u64` 只有 64 位，每字节 7 位有效载荷，`ceil(64/7)=10`。第 10 字节最多只能携带第 64 位（值 0 或 1）；若第 10 字节仍带延续位或取值大于 1，或出现第 11 字节，`decode_uvarint` 返回 `Error::Overflow`，绝不继续移位。</details>

3. **问：`shared > 上一条 key 长度` 或 `non_shared` 超出块边界会怎样？**
   <details><summary>答案</summary>`decode_block` 直接返回 `Error::Corruption`，不会 clamp 到上一条长度，也不会切片越界。任何“容忍一点脏数据”的处理都会把损坏块解码成看似合法的错误 key/value，最终污染查询或压缩结果。</details>

## 8 误区与扩展

- **误解“前缀压缩是通用压缩”。** 纠正：它只利用有序键之间的公共前缀，随机 key 几乎不省；通用熵压缩要靠 Snappy/LZ4/Zstd，两者可以叠加（SST 块先做前缀编码，再整块压缩）。
- **误解“restart 表就是文件级索引，点查直接按它跳”。** 纠正：文件级索引是 `TableReader.index`（块末键→`BlockHandle`），位于文件尾部；restart 表只在块内尾部，用于标记每 16 条的全量 key 位置。当前 Rust 甚至只顺序解完整块后二分，不按 restart offset 直接跳读。
- **误解“varint 永远比定长小”。** 纠正：小整数省空间，大数可能比定长更占字节；内部键的 seq+kind trailer 固定 8 字节、footer 的 handle 固定 u64、CRC/长度头固定宽度，都是为了确定性编码和快速解析。
- **误解“库代码用 `Result` 就不需要边界检查”。** 纠正：`Result` 只表达失败，不自动阻止切片越界；每个解析点仍要显式做 `checked_slice`、`get_u*_le`、`u64→usize` 检查与 `shared <= last_key.len()` 断言，这些都由 hostile 测试锁死。

延伸阅读：[SSTable 压缩饼干](../docs/04-SSTable-压缩饼干.md)、[内部键](../.data-structures/internal-key.md)、[SSTable 结构](../.data-structures/sstable.md)、[hostile 电池手记](../.commit/104d6f2-hostile-battery.md)、[安全硬化手记](../.commit/f74f507-security-hardening.md)、[块压缩](compression.md)、[按需读块](ondemand-read.md)。
