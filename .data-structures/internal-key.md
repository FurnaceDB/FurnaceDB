# 邮戳信封：内部键如何把键、版本与墓碑焊成一体

> 一句话：`crates/furnacedb-kv/src/keys.rs` 把用户键与 8 字节 trailer（56 位 seq + 8 位 kind）拼成可按字节排序的**内部键**，配套 `Chain` 描述单层里抓到的版本链段；`skiplist.rs`、`rbtree.rs`、`memtable.rs`、`sstable.rs` 全都按这套序存、找、归并。（符号以源码为准）

## 1 生活比喻

邮局有个怪规矩：同一个收件人（用户键 `foo`）会收到很多封信，每封盖着不同时间（`seq`）的邮戳，还贴着不同颜色的印章：蓝色 `SET` 是正常信，红色 `DEL` 是销户通知，绿色 `MERGE` 是配料包，紫色 `SINGLE_DEL`/`DELETE_SIZED` 是补充销户章，另有保留的 `RANGE_DEL` 记号。分拣员整理时只认两条：先按收件人名字 A→Z 排；同名信按**邮戳从新到旧**排，最新那封永远站在最前面。查信的人举着一张定格照片（快照 `snapshot`），只收邮戳 ≤ 照片时间的信；第一封符合的信就是你要的版本。内部键就是这只“名字 + 邮戳 + 印章”焊死的信封——它让“最新版本”“历史快照”“删除标记”“合并配料”全都能塞进同一个有序结构里，不必另开索引。

## 2 为什么需要它

如果键里只有用户键，后写会盖掉先写，下面四件事立刻做不成：

- **MVCC 快照**：事务/迭代器需要“只看 `seq <= snapshot` 的版本”，没有 seq 就没有时光机；
- **延迟删除**：`DEL` 必须先作为带 kind 的记录存下来，等读到它的人知道“这里被销户”，再由 compaction 物理清理；
- **Merge 链**：`MERGE` 操作数在 compaction 时原样保留，读到时才按新到旧交给 `Merger` 折叠，不靠内部键的 kind 区分就没法留在同一条版本序列里；
- **全局有序**：MemTable、SSTable、多路归并都必须共享同一套严格全序，否则同一条记录在不同层的相对位置会漂移，归并结果不确定。

本仓库把 `seq` 限制在 56 位（`MAX_SEQUENCE_NUM = (1u64 << 56) - 1`），低 8 位留给 kind，于是 `(seq, kind)` 恰好塞进 8 字节 trailer；`MAX_VISIBLE_SEQ` 与 `MAX_SEQUENCE_NUM` 相等，作为“看见一切”的默认快照上界。原始设计在 `68f5aed` 一次立住编码与排序，`f74f507` 用内部键的 seq 语义修掉了 range-del 重启重放的复活问题。

## 3 长什么样

```
编码：user_key 字节 ++ trailer(8B LE)
trailer = (seq << 8) | kind      // seq 占高 56 位，kind 占低 8 位

例：user="foo", seq=10, kind=SET(1)
+-------+------------------------------+
| "foo" | trailer: (10<<8)|1 = 0x0A01  |
+-------+------------------------------+

排序：user 升序 → seq 降序 → kind 降序
foo@12 SET  <  foo@10 MERGE  <  foo@10 SET  <  foo@9 SET  <  foobar@1 SET
  最新在前，同一 seq 下 kind 数值大者在前；定位 "foo" 最新版时从最左开始扫
```

| 符号 | Rust 定义/值 | 含义 |
|---|---|---|
| `SequenceNum` | `pub type SequenceNum = u64` | 逻辑时间戳（有效 56 位） |
| `MAX_SEQUENCE_NUM` | `(1u64 << 56) - 1` | 最大可分配 seq；快照上界 |
| `ZERO_SEQUENCE_NUM` / `MAX_VISIBLE_SEQ` | `0` / `MAX_SEQUENCE_NUM` | 零哨兵 / “看见一切”哨兵 |
| `TRAILER_LEN` | `8` | trailer 固定长度 |
| `Kind` | `pub struct Kind(pub u8)`，常量 `SET=1, MERGE=2, DEL=4, SINGLE_DEL=5, RANGE_DEL=6, DELETE_SIZED=7` | 非穷举；`from_u8` 保留未知值，`is_tombstone()` 判 `DEL/SINGLE_DEL/DELETE_SIZED` |
| `InternalKey` | `{ user_key: Vec<u8>, seq, kind }` | 解码后的 owned 三件套；`encode/decode/compare/visible` |
| `VersionHit` | `{ enc_key, value, seq, kind }` | 单层点查命中一个版本，全部 owned |
| `Chain` | `{ merges: Vec<Vec<u8>>, base: Vec<u8>, has_base: bool, deleted: bool, terminated: bool }` | 单层版本链段；`merges` 新→旧 |

复杂度：`pack_trailer`/`unpack_trailer`/`visible` 为 O(1)；`compare_internal_key` 为 O(key) 字节比较；`decode_internal_parts` 只借用切片、不分配；`Chain` 折叠成本与链长线性相关。

## 4 源码实现

`crates/furnacedb-kv/src/keys.rs` 的公开接口（节选签名）：

```rust
pub fn pack_trailer(seq: SequenceNum, kind: Kind) -> u64 {
    ((seq & ((1u64 << 56) - 1)) << 8) | u64::from(kind.0)
}
pub fn unpack_trailer(trailer: u64) -> (SequenceNum, Kind) {
    (trailer >> 8, Kind(trailer as u8))
}
pub fn decode_internal_parts(enc: &[u8]) -> Result<(&[u8], SequenceNum, Kind)>;
pub fn compare_encoded(a_enc: &[u8], b_enc: &[u8]) -> Ordering;
pub fn compare_encoded_strict(a_enc: &[u8], b_enc: &[u8]) -> Result<Ordering>;
```

- **编码与解码**：`pack_trailer` 先对 seq 做 56 位掩码再左移 8 位，`unpack_trailer` 右移取回 seq、低 8 位强制转回 `Kind(u8)`，所以**未知 kind 不会被吞掉**。`encode_trailer` 把 trailer 写成小端 8 字节；`InternalKey::encode` 输出 `user_key ++ trailer`，`decode` 复制出 owned 结构，`decode_internal_parts` 则直接借用输入切片（`decode_internal_borrowed` 在 `db.rs` 另有同类快捷版）。输入短于 8 字节返回 `Err(Error::Corruption)`，`get_u64_le` 越界也转成 `Corruption`，库路径不 panic。
- **两种比较**：`compare_internal_key` 与 `compare_encoded_strict` 按“user 升序、seq 降序、kind 数值降序”返回 `Ordering`；`compare_encoded` 是**宽容版**——任一侧解码失败时按固定方向排（坏键排在任何合法键前，两个坏键按原始字节比较，保持全序/反对称）；`6286c5d` 修正了两个坏键互相都返回 `Less` 的问题。需要判定输入是否合法的位置（`MergeIter` 堆比较、`BlockIterator` 二分、SSTable builder 排序检查）用 `compare_encoded_strict`，坏键会得到 `Err(Error::Corruption)`。
- **可见性**：`InternalKey::visible(&self, snapshot) -> bool` 就是 `self.seq <= snapshot`；快照是 plain `u64`，`IterOptions::snapshot: Option<SequenceNum>` 里 `None` 表示“取最新”（DB 构建懒迭代器时解析成 `last_seq`，eager 迭代器解析成 `MAX_SEQUENCE_NUM`；`Some(0)` 是合法的固定快照）。
- **`Chain` 的所有权与语义**：Rust 版 `Chain` 把 `merges`、`base` 都存成 owned `Vec<u8>`，`MemTable::get_chain`/`TableReader::get_chain` 返回 `Result<Option<Chain>>`。`has_base` 单独存在，用来区分“没见到 SET”与“见到一个空值 SET”（空值也是有效值）。`merges` 按新→旧追加；`deleted=true` 表示遇到点墓碑终结；`terminated=false` 表示只攒到配料、尚未见到 SET/DEL，调用方必须继续向更旧层找。`Default` 全空即“本层无贡献”。
- **与 tombstone 的边界**：`Kind::is_tombstone()` 只覆盖 `DEL | SINGLE_DEL | DELETE_SIZED`；`RANGE_DEL` 是 kind 空间中的保留值，实际区间删除走 `Batch::range_dels` + `crates/furnacedb-kv/src/keyspan.rs:RangeDelStore`，不在点查链里当普通墓碑。`MemTable::put` 对含 `RANGE_DEL` 在内的墓碑 kind 强制把值清空，读链遇到未知/非终结 kind 会继续下探并用 `seq - 1` 收窄时间窗口。
- **历史对照**：Zig 原版在 `src/kv/keys.zig` 里用切片借用表示 `Chain`；Rust 版改为 owned `Vec` 并把 `VersionHit` 的 `enc_key/value` 一并拥有，避免跨层生命周期纠缠，代价是每次命中多一次拷贝。

## 5 在本仓库的演进

- **原始设计 `68f5aed`**（Zig 首提交）：`src/kv/keys.zig` 定下 8 字节 trailer、`user asc / seq desc` 全序与 `kMaxSequenceNum` 56 位上限，LSM 各层的契约从第一天统一。
- **`e4c6e03`**：补 `DeleteSized`（kind=7，`Batch` 里带 advisory 大小），`keys.zig` 只做少量配合；`7a4bcbe` 风格化补全文档与显式 kind 分支。
- **`f74f507`**：安全/reset 大扫除，rangedel 重启重放按原 seq 补偿、解析统一走 `checkedSlice`，内部键的 seq 语义成为判定基准。
- **`ab92fea`**：统一 batch 编码的墓碑判定并修 `point_len()` 与 range seq 起算口径，避免混合 batch 的快照线错位。
- **Rust 移植 `fbaf754`**：落地 `crates/furnacedb-kv/src/keys.rs`，`Kind` 改为 `struct Kind(pub u8)` 非穷举常量 + `from_u8` 保留未知 kind；`Chain` 增加 `has_base`；新增 `decode_internal_parts` 借用解码、`compare_encoded_strict` 返回 `Result`；`VersionHit` 供 skip list / rbtree / memtable 共用。
- **`c2c5a15`（PR #1 Rust 补齐）**：端到端懒迭代器测试覆盖多版本、墓碑、merge、blob 与快照克隆，内部键的降序与可见性语义在这些路径上被逐项对拍；后续合并 `80484c8` 收拢 PR #1。

## 6 动手玩

实验 1——排序与编解码（单测已备好，默认 `<1s`）：

```sh
cargo test -p furnacedb-kv --lib keys::tests::internal_key_order_and_strict_compare
cargo test -p furnacedb-kv --lib keys::tests::trailer_roundtrip_preserves_unknown_kind
```

看第一条测试里 `foo@3 < foo@1 < bar?` 的断言：同 user 时 `seq=3` 排在 `seq=1` 前面；`compare_encoded(b"short", &b)` 宽容排前（两个坏键按原始字节定序），而 `compare_encoded_strict` 报 `Corruption`。

实验 2——可见性与版本链：

```sh
cargo test -p furnacedb-kv --lib memtable::tests::memtable_semantics
```

对照 `set(1)` + `delete(3)`：`get(a, 99)` 是 `Err(NotFound)`，`get(a, 2)` 是旧值 `"1"`；再读 `memtable.rs:MemTable::get_chain`，看 `cur_seq = e.seq - 1` 如何一步步收窄时间窗。

实验 3——CLI 感受有序扫描：

```sh
cargo build --release --workspace
rm -rf /tmp/ds-key
./target/release/furnacedb put /tmp/ds-key b 2
./target/release/furnacedb put /tmp/ds-key a 1
./target/release/furnacedb put /tmp/ds-key c 3
./target/release/furnacedb scan /tmp/ds-key
# 预期按 a、b、c 输出（用户键升序即内部序的主序）
```

小练习（可放进 `crates/furnacedb-kv/tests` 或临时 `cargo test` 里）：

```rust
use furnacedb_kv::{compare_encoded, decode_internal_parts, encode_key, Kind, MAX_SEQUENCE_NUM};
let k1 = encode_key(b"foo", 9, Kind::SET);
let k2 = encode_key(b"foo", 10, Kind::DEL);
assert_eq!(compare_encoded(&k2, &k1), std::cmp::Ordering::Less); // 新版本更靠前
let (user, seq, kind) = decode_internal_parts(&k2).unwrap();
assert_eq!((user, seq, kind), (&b"foo"[..], 10, Kind::DEL));
let _ = MAX_SEQUENCE_NUM; // 拿到“看见一切”的快照上界
```

思考：如果把 `compare_encoded` 的宽容失败方向反过来，哪些旧测试会红？为什么严格版要把坏键变成 `Corruption` 而不是继续排？

## 7 自测 3 问

1. 同一个用户键的多个版本谁排前面？同一 `seq` 下 kind 谁在前？
   <details><summary>答案</summary>seq 大的排前面（降序）；同 seq 时 kind 数值大的排前面（也是降序）。这样从左向右扫同 user 区段时，天生就是“最新→最旧”，快照过滤只需跳过 `seq > snapshot`。</details>

2. `DEL` 在值里存了什么？`SINGLE_DEL` 和 `DELETE_SIZED` 呢？
   <details><summary>答案</summary>都不靠值表达语义，kind 在内部键 trailer 里；`MemTable::put` 对点墓碑强制空值，读链按 kind 终止。`DELETE_SIZED` 携带的“值大小提示”只保存在 `Batch` 的 `Op.extra`（WAL 编码）里，不进入内部键。</details>

3. `Chain` 的 `has_base=false` 与 `base=空 Vec` 有什么区别？`terminated=false` 调用方要做什么？
   <details><summary>答案</summary>`base` 空可能是“根本没见到 SET”，也可能是“SET 的值就是空”；`has_base` 为 false 时不能把空值误当成有效基值。`terminated=false` 说明本层只有 MERGE 配料、没有 SET/DEL 终结，调用方必须继续向更旧的层找，最后由 `Merger` 在读到 SET 或全链结束时折叠。</details>

4. `compare_encoded` 和 `compare_encoded_strict` 该怎么选？
   <details><summary>答案</summary>需要容忍历史坏键的排序兼容路径用宽容版；新代码里凡是解码外部字节、堆比较、块内二分、builder 有序检查，都应使用返回 `Result` 的严格版，坏输入立即变成 `Error::Corruption`，不参与排序。</details>

## 8 误区与扩展

- **误区 1：“seq 是墙钟时间”** → 纠正：它是 DB 在写路径分配的逻辑递增序号，与系统时间无关；`SequenceNum` 只是 `u64`，56 位有效。
- **误区 2：“kind 数值小的排前面”** → 纠正：user 内部是 seq 降序、kind 也**降序**；`compare_internal_key` 最后一行是 `b.kind.0.cmp(&a.kind.0)`。
- **误区 3：“`Chain` 可以直接长期持有索引内部切片”** → 纠正：Rust 版 `Chain` 已经拥有 `Vec<u8>` 数据，但 `MemTableIterator`/`SkipListIterator` 仍然借用索引本体，迭代期间不能改表；不要用旧 Zig 的借用心智理解 Rust 的所有权边界。
- **误区 4：“未知 kind 会直接报错”** → 纠正：`Kind(u8)` 与 `from_u8` 保留未知字节，方便前向兼容；但 `compare_encoded_strict`、`TableBuilder::add`、`MergeIter` 等在需要严格排序的位置会让坏/未知输入走显式错误路径，读链则把未知 kind 当作“继续下探”。
- **下一步**：读 [内存表](memtable.md) 看 `Chain` 如何被折叠 → [跳表](skiplist.md) → [Manifest](manifest.md) 的边界键同样由内部键编码；扩展阅读 `../docs/01-内部键-时间邮戳.md`、`../docs/16-概念地基-CS视角.md`、`../.commit/f74f507-security-hardening.md`。
