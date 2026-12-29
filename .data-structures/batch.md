# 拼单小票与原子盖章：写批 Batch

> 一句话：它是“多个读写打包成一次原子提交”的暂存单，像饭馆的拼单小票；Rust 源码在 `crates/furnacedb-kv/src/batch.rs`（`Batch/Op/RangeDelOp/RangeKeyOp`），提交入口在 `crates/furnacedb-kv/src/db/write.rs`（`DB::apply/DB::apply_with_options/DB::apply_locked`），行号漂移，以符号名为准。

## 1 生活比喻

四个人拼单：A 点宫保鸡丁（`set`）、B 点麻婆豆腐（`set`）、C 撤掉上次点的可乐（`delete`）、D 加一句“多放辣”的备注（`log_data`）。服务员不一道道往厨房喊，而是写在一张小票（`Batch`）上一起拍进后厨：要么整张单一起上，要么后厨失火整张撤单——绝不出现“上了两道、另两道消失”。小票还可以先给客人核对（`new_indexed` 后 `iter`/`get_in_batch` 可读可迭代），结账时服务员按顺序喊菜（点操作按 `ops` 顺序赋连续 `seq`），每道菜盖连续邮戳。WAL 小本抄的是整张小票的编码，撕了重放也不拆散；菜谱写进 `RangeDelOp`/`RangeKeyOp` 时，小票末尾再附两段区间备注。

比喻的边界也很清楚：小票本身只是“装操作 + 序列化”的容器，不是事务；真正的原子性由 `DB` 的互斥锁、WAL 记录和 memtable 落笔共同兑现。

## 2 为什么需要它

不用 Batch 会怎样？多次 `put` 各自提交：中途崩溃会留下半截（A 上了、B 没了），并发交错会破坏“这一组操作是一个意思”（如转账：扣 A + 加 B 必须同生共死）。Batch 给出三个基础保证：

- **原子性**：整批在一个 `DB` 锁内编码、写 WAL、进 memtable；空批直接空转；
- **顺序性**：提交时统一赋 `seq`，点操作与区间操作都拿到连续邮戳；
- **可自检**：indexed batch 能在提交前把自己的点操作叠成临时迭代器（读己将写）。

批量还承担“格式兼容”的职责：`Batch::encode` 与 `Batch::decode` 是 WAL 记录里的核心载荷，Rust 版必须与 `testdata/zigvec/batch.bin` 逐字节一致（见测试 `batch_matches_zig_vector`）。

## 3 长什么样

```text
Batch {
  ops:        Vec<Op{kind, key, value, extra}>      // SET/DEL/SINGLE_DEL/DELETE_SIZED/MERGE
  log_datas:  Vec<Vec<u8>>                           // 只进 WAL，不进键空间
  range_dels: Vec<RangeDelOp{start, end}>            // [start, end) 区间墓碑
  range_keys: Vec<RangeKeyOp{kind 1|2|3, start, end, suffix, value}>
  seq:        SequenceNum                            // 0 = 未赋；apply 时填 base
  indexed:    bool                                   // 是否允许 iter()
}

WAL 编码：
  ops_count u32LE ++ seq u64LE
  ++ ops...（kind u8 ++ key_len uvarint ++ key ++ value/extra）
  ++ log_datas_len ++ log_datas...
  ++ range_dels_len ++ range_dels...
  ++ range_keys_len ++ range_keys...
```

| 符号 / 方法 | 语义 | 细节 |
|---|---|---|
| `Op::is_tombstone` | 判断点墓碑 | `DEL`、`SINGLE_DEL`、`DELETE_SIZED` 为真；墓碑不写 value |
| `Batch::new/new_indexed/new_indexed_with_size` | 构造空批 | `indexed=true` 才可 `iter`/`get_in_batch` 自查 |
| `set/delete/single_delete/delete_sized/merge` | 攒点操作 | 返回 `&mut Self` 可链式；不赋 seq |
| `log_data` | 只写 WAL 的负载 | 参与 `is_empty`，但不算 `len()` |
| `delete_range/range_key_set/unset/delete` | 攒区间操作 | 与点操作同批编码，区间键 `kind=1` 才带 value |
| `len/is_empty/point_len/reset` | 计数与复用 | `reset` 清空内容但保留 `indexed` 标志与容量 |
| `encode/encoded_len/decode` | WAL 编解码 | `decode` 对恶意计数/截断 fail-closed；旧前缀可读 |

复杂度：组装 O(ops)；编码 O(总字节)；提交 O(point × log n + 区间物化扫描)；自查迭代 O(ops log ops)。

## 4 源码实现

- **数据模型**（`crates/furnacedb-kv/src/batch.rs:Op/RangeDelOp/RangeKeyOp/Batch`）：全部字段拥自有 `Vec<u8>`，无外部分配器参数；`RangeKeyOp.kind` 约定 `1=set`、`2=unset`、`3=delete`；`Batch::len` 统计点 + 区间墓碑 + 区间键，`point_len` 只数点操作。
- **链式 builder**（`batch.rs:Batch::set/delete/single_delete/delete_sized/merge/log_data/delete_range/range_key_set/range_key_unset/range_key_delete`）：只把操作 push 进 `ops/range_dels/range_keys`，此刻 `seq` 仍为 0；`DELETE_SIZED` 把 advisory 大小放进 `Op.extra`，编码时用 uvarint 写在 key 后面。
- **编码与解码**（`batch.rs:Batch::encode/encoded_len/Batch::decode`、`decode_batch`）：先 `ops.len() as u32 LE` 再 `seq u64 LE`，逐点操作写 kind/key/value（墓碑只写 key，`DELETE_SIZED` 追加 `extra`），再依次写 `log_datas`、`range_dels`、`range_keys` 三段可选扩展；解码用 `checked_slice` 防越界，全部点操作先放进局部 `ops`，校验通过才赋给 `batch`，避免半截脏批；非法 kind、非法 range-key kind、超大计数直接返回 `Error::Corruption`（测试 `batch_hostile_u32_counts_fail_fast`）。
- **批内自读**（`batch.rs:Batch::iter(&self, opts) -> Result<DbIterator>`）：非 indexed 返回 `Err(Error::NotIndexed)`；将每个点操作临时编码成 `key ++ trailer(seq=idx+1, kind)` 交给 eager 迭代器，且强制 `snapshot=Some(MAX_SEQUENCE_NUM)`，所以“后写覆盖先写”的语义与 `opts.snapshot` 无关；`get_in_batch` 反向扫 `ops` 取最新一条。
- **提交单一漏斗**（`db/write.rs:DB::apply/apply_with_options` 与 `DbInner::apply_locked`）：`DB` 是 `Arc<Mutex<DbInner>>` 的廉价克隆句柄，`apply` 默认 `WriteOptions { sync: true }`。`apply_locked` 先 `check_writable()`（只读库 `ReadOnly`、已关闭 `Closed`），空批直接 `Ok(())`；随后校验每个 `RangeKeyOp` 的 kind 与 `start < end`（否则 `EmptyRange`/`Corruption`），**在碰 WAL 之前**返回，避免坏区间污染日志（测试 `invalid_range_key_does_not_poison_wal`）。
- **赋值与落盘顺序**：`base = last_seq.wrapping_add(1)`，`b.seq = base`，`new_last = last_seq + b.len()`；若未 `disable_wal`，先 `log.add_record(&b.encode())`，`wopts.sync` 时 `sync_wal_locked()`（`WalWriter::sync`），再把点操作按 `base + i` 写进 `MemTable::apply_batch`；区间墓碑从 `base + point_len` 开始逐条赋 seq 并写入 `RangeDelStore`，同时 `materialize_range_del` 对 `[start, end)` 内当前可见键物化点 `DEL`；区间键写入 `RangeKeyStore`。最后推进 `last_seq`、累计 metrics，调用 `TxnTracker::record_commit` / `prune_recent_writes`，并按 memtable 大小触发 `maybe_rotate_and_flush_locked`。有区间操作时置 `keyspans_dirty = true`，flush 删除旧 WAL 前会先把区间侧车原子落稳（`db/keyspans.rs`）。
- **并发与原子性**：整个检查—编码—WAL—memtable 更新都在同一把 `DbInner` 互斥锁内完成；`run` 把锁内入队的 `pending_events` 取出来，解锁后再同步派发回调，避免回调重入死锁。`DB::apply` 返回 `Result<(), furnacedb_kv::Error>`，失败时不会把半批写进 memtable。
- **WAL 重放**（`db/open.rs:DB::open`）：逐条 `Batch::decode(payload)`，按 `b.seq`（为 0 则按已重放最大 seq 顺延）把点操作写进 `replay_mem`；区间墓碑收集进 `spans`，开库末尾按原 seq 调 `materialize_range_del` 补偿点删，区间键重新装入 `RangeKeyStore`；无法解码的 WAL 载荷被跳过，WAL 层 CRC 负责撕裂尾。`DB::open` 还恢复 `last_seq`、写回 manifest，并继续使用 `Batch` 作为唯一 WAL 记录格式。

## 5 在本仓库的演进

- **原 Zig 阶段**：设计手记 `.commit/68f5aed-lsm-foundation.md` 记录首版把 `Batch`、WAL 编码、`DB.apply` 一起落地；`.commit/e4c6e03-delete-sized-caches.md` 记录补齐 `DeleteSized`、range、`logData`、indexed batch 自读；`.commit/f74f507-security-hardening.md` 记录 `Batch.decode` 收敛到 `checked_slice` 防回绕、以及 rangeDel 重启物化补偿。（这些 Zig 提交不在当前浅历史中，手记文件保留在 `.commit/`。）
- **Rust 完整移植 `fbaf754`**：把原 Zig 版 Batch 模块重写为 `crates/furnacedb-kv/src/batch.rs`，以 `Result`/typed `Error` 取代错误码与手工 allocator，`Op/Batch` 全拥有 `Vec<u8>`，`iter` 返回 owned/RAII 的 `DbIterator`；同时把 `DB` 变成 `Arc<Mutex<DbInner>>` 的可克隆句柄，并在 `DB::open` 保留 Zig/Go 真值夹具互操作（`testdata/zigvec/batch.bin`、`zig_db_fixture_opens_and_reads`）。
- **后续一致性强化的语义**：Go 回审修复（`fbaf754` 移植）的原子提交/空批语义由 Rust 继承；PR #1 的 Rust 补齐 `c2c5a15` 把懒迭代器和安全 SST reopen 接进 `DB::new_iter`/`TableReader::reopen`（见 `storage-seam.md`），Batch 本身格式不变。当前测试分布见 `crates/furnacedb-kv/src/batch.rs` 与 `db/tests.rs`，README 的统计只作快照参考。
- 阅读设计动机可直接看 `.commit/fbaf754-rust-port.md`、`.commit/f74f507-security-hardening.md` 与 `.commit/68f5aed-lsm-foundation.md`。

## 6 动手玩

先跑这批真实单测（`--lib` 指 crate 内单元测试）：

```sh
cargo test -p furnacedb-kv --lib batch_encode_decode_and_iter
cargo test -p furnacedb-kv --lib batch_matches_zig_vector
cargo test -p furnacedb-kv --lib batch_hostile_u32_counts_fail_fast
cargo test -p furnacedb-kv --lib db_batch_atomic_and_flush_sst
cargo test -p furnacedb-kv --lib db_indexed_batch_read_own_writes
cargo test -p furnacedb-kv --lib batch_set_and_delete_range_hides_same_batch_set
```

小实验：在 Rust 里先自查一个 indexed batch，再原子提交：

```rust
use furnacedb_kv::{Batch, DB, IterOptions, Options};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let dir = std::env::temp_dir().join("furnacedb-ds-batch-demo");
    let db = DB::open(&dir, Options::for_tests())?;

    let mut b = Batch::new_indexed();
    b.set(b"a", b"1").set(b"b", b"2").set(b"a", b"3").delete(b"c");
    let mut it = b.iter(IterOptions::default())?;
    it.seek_to_first()?;
    assert_eq!(it.key(), b"a");
    assert_eq!(it.value(), b"3");
    drop(it);

    db.apply(&mut b)?; // 失败则整批不落 memtable；默认 sync=true
    assert_eq!(db.get(b"a")?, b"3".as_slice());
    db.close()?;
    Ok(())
}
```

把 `Options::for_tests()` 换成 `Options::default()` 或调 `apply_with_options(..., WriteOptions { sync: false })` 可观察持久性策略差异；中途 `kill -9` 进程应看到恢复后整批在或整批不在（`scripts/crash-loop.sh` 是仓库级验证）。

## 7 自测 3 问

1. `seq` 是攒 batch 时赋还是 `apply` 时赋？为什么？
   <details><summary>答案</summary>在 `DB::apply_locked` 时按当前 `last_seq + 1` 统一赋给 `b.seq`，点操作按序递增、区间操作接在点操作之后。这样同批共享一个连续区间，WAL 重放、快照可见性与原子提交语义一致，batch 本身也可以先组装再复用。</details>

2. 空 batch `apply` 会发生什么？只有 `log_data` 的 batch 呢？
   <details><summary>答案</summary>`is_empty()` 为真直接返回 `Ok(())`，不写 WAL、不占 seq。只有 `log_data` 时 `is_empty()` 为假，会写一条 WAL 记录并累计 `log_data_bytes`，但 `len()==0`，不推进 `last_seq`，也不进 memtable 键空间。</details>

3. `indexed` 有什么代价？`Batch::iter` 为什么忽略 `opts.snapshot`？
   <details><summary>答案</summary>代价是维护可自读索引/临时迭代器所需的内存与 CPU；默认 `Batch::new()` 的 `indexed=false`，调用 `iter` 会得到 `Error::NotIndexed`。`iter` 把批内操作按出现顺序编成合成序列号并强制 `MAX_SEQUENCE_NUM`，目的是让“批内后写覆盖先写”永远可见，而不是模拟某个历史快照。</details>

## 8 误区与扩展

- **误区 1：“Batch 返回 `Ok` 就已经绝对持久”** → 纠正：默认 `WriteOptions { sync: true }` 会对 WAL `fsync`，但 `sync=false`、`Options.disable_wal=true`、或只调用 `apply` 尚未 flush/close 时，数据与 SST/manifest 的落盘时机不同；崩溃语义要看 WAL sync 与 manifest 原子替换，不能把“提交成功”等同于“所有层都已刷盘”。
- **误区 2：“Batch 能跨 DB 随便混用”** → 纠正：`Batch` 自身是纯数据容器，但 `encode/decode` 与 WAL 格式绑定 `furnacedb-kv` 的版本；`seq` 在每次 `apply` 会被覆盖为该 DB 的 `last_seq + 1`，`indexed` 自读的合成 seq 也不是提交后的真实 seq。跨库复用前应 `reset()` 并确认比较器/合并器语义一致。
- **误区 3：“range 删就是逐 key 删的语法糖”** → 纠正：`RangeDelOp` 既作为一条跨度记录持久化在 sidecar/WAL，又会对当前可见键物化点 `DEL`；区间键 `RangeKeyOp` 则只进入 `RangeKeyStore`，由 `DB::range_key_lookup` 按快照查最新 SET。细节见 `keyspan.md`。
- **误区 4：“`Batch::decode` 遇到尾部垃圾会 panic/无限分配”** → 纠正：Rust 版统一用 `checked_slice`/`decode_uvarint`，并对 `ops` 计数与扩展段计数做剩余长度上界检查，恶意输入返回 `Error::Corruption`。
- **下一步读**：[wal.md](./wal.md)（WAL 帧与同步）→ [internal-key.md](./internal-key.md)（seq/kind trailer）→ [keyspan.md](./keyspan.md)（区间操作）→ [mvcc-txn.md](./mvcc-txn.md)（事务如何复用 Batch）→ [docs/06-Batch与Iterator-打包员与导游.md](../docs/06-Batch与Iterator-打包员与导游.md) → [.commit/fbaf754-rust-port.md](../.commit/fbaf754-rust-port.md)。
