# CRC32C 与 fail-closed 校验：给每一层封口盖火漆（crc）

> 一句话：解决“脏数据是该忍、该修还是该扔”——像信封火漆：对不上就拒收，WAL 只认前缀、SST/manifest/协议整份报错，绝不猜；源码锚点 `crates/furnacedb-kv/src/util.rs:crc32c/mask_crc/unmask_crc/checked_slice/decode_uvarint`、`sstable.rs:verify_block`、`wal.rs:read_records`、`manifest.rs:decode_version`、`errors.rs:Error`、`crates/furnacedb-raft/src/codec.rs:decode_envelope`。行号会漂移，以符号名为准。

## 1 生活比喻

每一封出门的信（WAL 帧、SST 块、manifest 快照、blob 记录、blob handle）封口都盖一枚火漆印（masked CRC32C）。验封员按三条铁律工作：

1. **火漆对不上就拒收**：CRC 不符、长度越界、非法 kind/ctype/version——返回明确错误，不“将就着解析”。WAL 是流式日志，损坏点之后全丢（前缀语义）；SST/manifest/RAFT 帧是整份对象，坏了整份 `Corruption`。
2. **未知版本/标签不猜语义**：manifest 的未知格式版本被保留为 `FormatMajorVersion::Unknown` 但不擅自当新格式解释；RAFT wire 版本/消息 tag/枚举未知一律 `Corruption`；SST 未知压缩 tag 先验 CRC 再 `UnsupportedCompression`。旧的 `Batch` 解码器保留“老前缀 + 可忽略扩展段”的兼容策略，这不是放松校验，而是显式格式演化设计。
3. **只检错，不纠错**：火漆只能验真，不能复原烧掉的信；坏了 WAL 截断到最后一个完整记录，坏了 SST/manifest 报错让上层换副本或从备份恢复，raft 坏帧断连。

Rust 版把“错误”做成真正的类型：`Error::Corruption`、`Error::Truncated`、`Error::Overflow`、`Error::TooLarge`、`Error::UnsupportedCompression`、`Error::CompressionFailed`，调用方按枚举分支处理，不靠字符串猜。

## 2 为什么需要它

| 放松哪一条 | 后果 | 仓库里的对应历史 |
|---|---|---|
| 不验 CRC / 把 CRC 错当可跳过 | 撕裂帧、位翻转被静默读成合法数据 | `68f5aed` 首版即有 CRC32C；`f74f507` 全链 `checkedSlice` 收口 |
| 未知版本/枚举宽容解析 | 脏水伪装新版本，解码器走入未定义分支 | `f74f507` 未知即 `Corruption`；`1caac21` 历史 TCP codec 加严格长度与 64 MiB 上限 |
| 长度/计数不查边界 | 恶意 `u32::MAX` 计数或超大 varint 让解析 panic/OOM | `104d6f2` 十字节延续 panic 与泄漏两个真 bug；Rust `checked_slice`/`get_u*_le`/1 GiB 上限 |
| 尾多字节不检查 | manifest/网络帧拼接脏尾被当有效对象 | 历史 `f74f507` 与 `1caac21` 严格尾长；Rust `decode_version`/`decode_envelope` 显式 `pos == end` |
| 不验证失败语义 | 各解析器有的截断、有的忽略、有的 panic，恢复不可预测 | `4db914b` 全偏移截断 sweep + `scripts/crash-loop.sh` 固化前缀；Rust `fbaf754` 统一 typed `Error` |

## 3 怎么做

算法与 mask（`crates/furnacedb-kv/src/util/encoding.rs`；`util.rs` 保留门面重导出）：

```
Castagnoli 多项式 0x82F63B78
CRC32C_TABLE[256] 在编译期 const 块生成（按字节查表）
crc32c(data, prev):
    c = !prev
    for b in data: c = TABLE[(c as u8) ^ b] ^ (c >> 8)
    return !c

mask_crc(c)   = c.rotate_right(15).wrapping_add(0xA282_EAD8)
unmask_crc(m) = m.wrapping_sub(0xA282_EAD8).rotate_left(15)  // 逆变换，测试向量用
```

写入/读取的封口位置：

```
写：payload / block / snapshot
      → c = crc32c(...)（按层指定覆盖内容）→ mask_crc(c) → 存 4 字节 LE 或块尾
读：重新计算同样覆盖范围 → 比较 mask_crc 结果
      不一致 → 该层策略：WAL break 丢尾 / SST+manifest+wire 返回 Corruption / 压缩层按白名单拒绝
```

| 覆盖面 | 校验内容（按顺序续算） | 存储位置 | 失败动作 |
|---|---|---|---|
| WAL 帧 | `RecordType` 单字节 → payload | 帧头前 4B masked CRC | `read_records` 立即 `break`，返回此前完整记录（前缀语义） |
| SST 数据/索引/过滤块 | 压缩后的 `stored` → `ctype` 单字节 | 块尾 `[ctype u8][CRC u32 LE]`（5B trailer） | `verify_block` 返回 `Corruption`；未知 ctype 且 CRC 正确 → `UnsupportedCompression` |
| SST footer/header | 校验 magic、40B 长度、各 handle 范围（含 5B trailer），index/filter 走 `verify_block` | footer 最后 40B，magic 固定 | `parse_header` 返回 `Corruption`，`open` 失败 |
| Manifest 快照 | 整个版本快照字节（`next_file/last_seq/fmt/magic/各层文件表`） | 文件末尾 4B masked CRC | `decode_version` 先比 CRC 再解布局、最后 `pos == end`，否则 `Corruption` |
| Blob handle | 16B magic + `file_num/offset/len` 共 40B | 44B handle 最后 4B | `decode_blob_handle` 返回 `None`（按内联值处理）；真正的 blob 记录损坏才 `Corruption` |
| Blob 记录 | 从记录起点到 `stored` 结尾（key/seq/codec/len/压缩值） | 记录末尾 4B masked CRC | `read_blob_record_from_data` 返回 `Corruption`；先验 codec≤3 |
| Raft wire 帧 | 无 CRC，靠严格格式（版本=2、tag 1..12、长度前缀 uvarint、尾字节必须耗尽） | 帧头/帧体 | `decode_envelope` 返回 `Corruption`/`Truncated`/`Overflow`；chunk 重组上限 256 MiB（`Config::max_reassembly_bytes` 可再收紧） |

代价：CRC32C 是 O(n) 字节查表，相对磁盘/网络 IO 几乎可忽略；换来的是“坏数据绝不被静默当成好数据”的确定性。

## 4 源码实现

- `crates/furnacedb-kv/src/util.rs` 与 `util/encoding.rs`（门面保留平铺导出）：
  - `CRC32C_POLY = 0x82F6_3B78`；`const CRC32C_TABLE: [u32; 256]` 用 `const` 块生成；`crc32c(data, prev)` 支持分段续算；`mask_crc`/`unmask_crc` 如第 3 节。单测 `crc32c_known_vector_and_mask` 断言 `crc32c(b"123456789", 0) == 0xE306_9283` 及 mask/unmask 互逆。
  - `checked_slice(data, pos, length: u64)` 把长度先按 `u64` 比较剩余字节，避免 `pos + length` 溢出，越界返回 `Error::Corruption`；`get_u16_le/get_u32_le/get_u64_le` 用 `checked_add` + `data.get(off..end)?` 返回 `Option`，从根源上替代库代码里的裸切片。
  - `decode_uvarint` 最多 10 字节：截断返回 `Truncated`，第 10 字节仍延续或大于 1、或第 11 字节出现返回 `Overflow`；`varint_roundtrip` 覆盖 `u64::MAX` 与十连 `0x80`。
- `crates/furnacedb-kv/src/errors.rs`：`enum Error` 覆盖 `NotFound/Corruption/UnsupportedCompression/InvalidOptions/ReadOnly/Closed/TooLarge/Truncated/Overflow/CompressionFailed/BadLimit/LockConflict/UniqueConflict/TxnClosed/Unsupported/UnknownMerger/UnknownComparer/EmptyRange/TxnConflict/RbInvariant/InvalidOrder/NotIndexed/AlreadyExists/InvalidDowngrade/Io{kind,message}`；实现 `Display`、`std::error::Error`、`From<std::io::Error>` 与 `is_not_found`，`pub type Result<T> = std::result::Result<T, Error>`。
- `crates/furnacedb-kv/src/wal.rs`：`WalWriter::emit` 先 `crc32c(&[typ as u8], 0)` 再 `crc32c(payload, crc)`，写 `[masked u32 LE][len u16 LE][type u8]`；`read_records` 每次帧头用 `get_u32_le/get_u16_le`、检查 `data.len()-off < 7+length`、重算 CRC 不一致即 `break`；`typ_int == 0 && length == 0` 跳至下一块边界；未知 type>4 仅按长度跳过；`hostile_wal_every_truncation_prefix` 对每个切口断言输出是原记录前缀。
- `crates/furnacedb-kv/src/sstable.rs`：`write_block_with_trailer_compressed` 计算 `crc32c(payload)` 后接 `crc32c(&[ctype], crc)`，写 `mask_crc(c).to_le_bytes()`；`verify_block` 切分 `stored/ctype/want`、先验 CRC、再白名单 `0..=3`、再 `decompress`；`TableBuilder::finish` 的 footer 固定 40B；`hostile_restart_count_and_order` 验证短块/未知 ctype/超大 restart 计数都干净返回错误。
- `crates/furnacedb-kv/src/manifest.rs`：`Version::encode_into` 在完整快照后追加 `mask_crc(crc32c(dst, 0))`；`decode_version` 先要求 `len >= 28`、用末尾 4B 校验 `data[..len-4]` 的 CRC，再严格解析 `next_file/last_seq/fmt/magic/各层 u32 文件数 + 文件记录`，每步 `checked_slice`/`decode_uvarint` 映射为 `Corruption`，最后 `pos != end` 也 `Corruption`；`manifest_hostile_inputs` 覆盖每个前缀截断与尾部追加。
- `crates/furnacedb-kv/src/blob.rs`：`BlobHandle::encode` 前 40B 为 magic+三字段，末尾 4B 为 masked CRC；`decode_blob_handle_strict` 对非 magic 前缀判 inline，命中 `BLOB_MAGIC` 但长度不符或 CRC 错返回 `Corruption`（`decode_blob_handle` 兼容旧 `Option` 接口仍返回 `None`）；`read_blob_record_from_data` 对 offset 越界、长度越界、codec>3、CRC 不符返回 `Corruption`，再由 `decompress` 做 codec 级检查。
- `crates/furnacedb-raft/src/codec.rs`：wire v1 版本字节 `WIRE_VERSION = 2`，`decode_envelope` 校验版本、逐字段边界（`WireReader` 的 u8/u64/uvarint/bytes 全 fail-closed），解析后 `r.pos != buf.len()` 即 `Corruption`；`chunk_encode`/`Assembler::feed` 对 `MAX_FRAME_BYTES=64MiB`、`MAX_REASSEMBLY_BYTES=256MiB`、offset 连续性、重复/空洞/超长做严格拒绝，错误即 abort 清零；测试 `codec_rejects_hostile_inputs` 覆盖全前缀截断、改版本/tag/kind、尾赃、超限计数。
- Rust 特有：没有 Zig 错误联合/手工 errdefer，所有资源为 RAII（`Vec`/`Arc`/`MutexGuard`）；`fbaf754` 清理了非测试路径的 `.unwrap()/.expect()/panic!`，固定宽度小端读取统一走 `get_u*_le`，库调用坏数据只返回 `Err`。

## 5 在本仓库的演进

- 架构分层 `500e450`：`util.rs` 的编码/CRC 移入 `util/encoding.rs`（门面重导出不变），`table_reader.rs` 解析移入 `table_reader/header.rs`，无校验语义变化。
- 历史 Zig 阶段：`68f5aed` 首版就有 CRC 与 mask；`7a4bcbe` 做 Zig 0.16 风格收窄错误；`f74f507` 安全大扫除把边界检查收敛到 `checkedSlice`、补 Snappy/LZ4 1 GiB 上限与原子 manifest，并修 quorum/范围删除同批问题；`1caac21` 落地真实 TCP codec，严格长度并设 64 MiB 帧上限；`104d6f2` hostile 电池验证“未知即坏/越界即错”并修两个真 bug（varint 十字节 panic、TableReader open 失败泄漏）；`4db914b` 固定全偏移截断 sweep 与 `crash-loop.sh`。见 `../.commit/f74f507-security-hardening.md`、`../.commit/104d6f2-hostile-battery.md`、`../.commit/4db914b-crash-evidence.md`。
- Rust 完整移植 `fbaf754`：纯 Rust 重写 CRC32C、mask、varint、`checked_slice`、`Reader` 边界助手与所有文件/网络解码，保持 `testdata/zigvec/*` 真值向量一致；把错误从 Zig error set 改为 `crates/furnacedb-kv/src/errors.rs:Error` + `Result`，并让 WAL 前缀截断、SST CRC、manifest 全文件 CRC 与 Raft 严格尾长各自保持原有失败语义；同步清理库代码所有 panic。
- 后续 `c2c5a15` 补懒迭代/旧表删除后 reopen parity（不改 CRC 格式）；`6a0ad94` 稳定真网络墙钟测试；`807fb27` 修被移除 Raft 节点仍拉票与 crash-loop 等待进程组，避免测试脚本误报。历史手记里大量旧 Zig 行号/路径已过期，以当前符号为准。

## 6 动手玩

1. CRC 向量、mask 与切片边界：

```sh
cargo test -p furnacedb-kv --lib crc32c_known_vector_and_mask
cargo test -p furnacedb-kv --lib varint_roundtrip
cargo test -p furnacedb-kv --lib checked_slice_bounds
```

2. 截断/坏 CRC/坏 manifest/坏 wire：

```sh
cargo test -p furnacedb-kv --lib hostile_wal_every_truncation_prefix
cargo test -p furnacedb-kv --lib sstable_hostile_inputs_never_panic
cargo test -p furnacedb-kv --lib manifest_hostile_inputs
cargo test -p furnacedb-kv --lib db_corrupt_manifest_rejected
cargo test -p furnacedb-kv --lib db_corrupt_wal_tail_and_corrupt_sst_do_not_panic
cargo test -p furnacedb-raft --lib codec_rejects_hostile_inputs
```

3. 小 Rust 实验（已知向量、mask 可逆、手改一字节触发校验失败）：

```rust
use furnacedb_kv::{crc32c, mask_crc, read_records, unmask_crc, WalWriter};

fn main() {
    assert_eq!(crc32c(b"123456789", 0), 0xE306_9283);
    let c = crc32c(b"important-payload", 0);
    assert_eq!(unmask_crc(mask_crc(c)), c);

    let mut w = WalWriter::new();
    w.add_record(b"alpha");
    w.add_record(b"beta");
    let mut bad = w.buf.clone();
    let last = bad.len() - 1;
    bad[last] ^= 0x01; // 翻坏第二帧载荷
    let recs = read_records(&bad);
    assert_eq!(recs, vec![b"alpha".to_vec()]); // 坏帧之后全部丢弃，只留前缀
    println!("corruption truncated to {} record(s)", recs.len());
}
```

（若想看真实磁盘损坏：对临时库 `put` 后把某个 `*.sst` 数据块字节翻转，再运行 `./target/release/furnacedb verify <dir>`，应返回非 0 与 `furnacedb: corruption`，而不是 panic；测试环境可在 `/tmp` 操作。）

## 7 自测 3 问

1. **问：为什么 CRC 要 mask？mask 能防恶意伪造吗？**
   <details><summary>答案</summary>mask 是 LevelDB/RocksDB 传统做法，把 CRC 做循环移位再加常数，避免 CRC 线性结构在特定位置出现整段零/固定模式时与空数据混淆，也减少“巧合碰撞看起来像合法 0”的误解。它不是加密或 MAC，不能防能主动重算 CRC 的攻击者；本仓用它做数据损坏/脏输入检测，不把它当安全认证。</details>

2. **问：为什么 WAL 坏帧是截断丢尾，而 SST 坏块是返回错误？**
   <details><summary>答案</summary>WAL 是追加日志，语义上只有前缀是已确认的历史，末尾可能是尚未完成或被掉电撕裂的写入，丢弃损坏点之后的内容仍保持前缀一致性。SST 是 manifest 引用的已提交表文件，缺一块就意味着已确认数据损坏，不能假装它不存在或跳过；必须报 `Corruption` 让上层用副本/备份修复。</details>

3. **问：为什么 manifest/RAFT 帧“尾多一字节即坏”，而 `Batch::decode` 看起来能兼容旧前缀？**
   <details><summary>答案</summary>manifest 是定长完整对象、RAFT 帧由传输层负责分帧，多出的字节说明对象边界被破坏或拼接了脏数据，必须拒绝。`Batch::decode` 是随功能演化扩展的格式：先解核心点操作，再按 `pos < data.len()` 可选读取 `log_datas`、`range_dels`、`range_keys` 扩展段，以兼容旧前缀并忽略未来未知扩展；但它对已读段内的 kind、varint、切片边界与计数仍严格 fail-closed。</details>

## 8 误区与扩展

- **误解“CRC 能纠错”。** 纠正：CRC 只能检错；本仓没有任何 Reed-Solomon/纠删码，WAL 坏了只截断，SST/manifest 坏了报错，修复靠副本、重放或备份。
- **误解“`Error::Corruption` 重试同一读就能好”。** 纠正：同一字节重试只会再次失败；正确做法是 WAL 截断/忽略坏批次、table 校验失败换副本、网络帧断开重传。只有 `Error::Io` 中瞬态错误才值得重试。
- **误解“跳过坏帧继续读更高效/恢复更多”。** 纠正：坏帧后偏移不可信，继续读可能把随机垃圾解析成合法 key/value 污染 MemTable；前缀语义是唯一可证明安全的策略。
- **误解“mask 是加密，能防篡改”。** 纠正：mask 是公开可逆变换（`unmask_crc` 就在代码里），无密钥，只用于 CRC 表示与错误检测；安全传输需要 TLS/认证，本仓 raft 网络本身不是安全协议。

延伸阅读：[WAL 黑匣子](../docs/03-WAL-黑匣子.md)、[种子与恶意输入](../docs/20-种子与恶意输入.md)、[真网络 TCP 传输](../docs/23-真网络-TCP传输.md)、[WAL 数据结构](../.data-structures/wal.md)、[SSTable 结构](../.data-structures/sstable.md)、[安全硬化手记](../.commit/f74f507-security-hardening.md)、[hostile 电池手记](../.commit/104d6f2-hostile-battery.md)、[WAL 恢复](wal-recovery.md)、[hostile 测试](hostile.md)。
