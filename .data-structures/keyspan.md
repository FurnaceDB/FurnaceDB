# 大橡皮与荧光笔：区间墓碑和区间键 Keyspan

> 一句话：它用 `[start, end)` 区间同时表达“一整段擦掉”（`RangeDel`）与“给一整段贴属性”（`RangeKey`）；Rust 源码在 `crates/furnacedb-kv/src/keyspan.rs`（`RangeDel/RangeKey/RangeDelStore/RangeKeyStore`）与 `crates/furnacedb-kv/src/batch.rs`（`RangeDelOp/RangeKeyOp`），执行接线在 `crates/furnacedb-kv/src/db/{write,keyspans}.rs`（`DB::delete_range/range_key_*`、`apply_locked/materialize_range_del/persist_keyspans_locked/load_keyspans`），启动重放在 `db/open.rs:DB::open`，行号漂移，以符号名为准。

## 1 生活比喻

点删是拿涂改液一个个涂掉 key（每条一个 tombstone），区间删则是拿一把大橡皮擦过整页：`DELETE [b, d)` 只写一条跨度记录，凡是落在 `b <= key < d` 且 `seq <= snapshot` 的版本都受它影响。区间键（RangeKey）反过来像荧光笔：在整段 `[a, z)` 上贴一个带后缀 `suffix` 的属性值，例如“这排书架统一标 `@v1=foo`”，读某个 key 时查最新覆盖它且 `seq <= snapshot` 的 SET 记录。

橡皮和荧光笔都遵守同一条边界规矩：左闭右开 `[start, end)`。`covers("d", [b, d)) == false`，相邻区间 `[b,d)` 与 `[d,f)` 可以无缝拼接，不会把边界 key 重复覆盖；空区间或反向区间对橡皮来说是“白擦”，`RangeDelStore::add` 静默忽略，而对荧光笔则大声报 `Error::EmptyRange`，避免调用方以为属性贴上了。

## 2 为什么需要它

没有区间删，删除十万个 key 就要写十万条点墓碑，WAL 与 memtable 瞬间膨胀，扫描还要逐条判断；有了 `RangeDelOp`，一次提交只需一条跨度。没有区间键，想给一段 key 统一附加元信息（例如某类数据的范围属性）只能给每个 key 复制一份 value。

但区间操作和快照隔离天生纠缠：如果 `covers` 不看 `seq`，新快照做的区间删会误伤旧快照应该看到的旧值；如果不把区间删物化成点墓碑，重启后靠 WAL 重放就可能让被删的 key“复活”。Rust 版采用双重保险：

1. **跨度真实存储**：`RangeDelStore/RangeKeyStore` 保存 `RangeDel`/`RangeKey`（带 `seq`、`suffix`、`kind`），`DB::range_key_lookup` 从后者按快照查；
2. **点删物化补偿**：`DB::apply_locked` 与 `DB::open` 重放 WAL 时都调用 `materialize_range_del`，按区间删自己的 `seq` 给当前可见的每个 key 写一条 `Kind::DEL` 到 memtable，使点查/迭代/压缩路径无需到处理解区间跨度。

## 3 长什么样

```text
用户键空间：
  a        b              d        f
  |--------|--------------|--------|
           [=== RangeDel [b,d) seq=10 ===)        // 覆盖 b、c；不覆盖 d
  [========== RangeKey SET [a,f) suffix=@v1 value=x seq=5 ==========)

持久化格式（sidecar 用 .tmp + fsync + rename 原子替换；flush 删除 WAL 前也会落稳）：
  RANGEDELS: count u32LE ++ {start_len uvarint,start,end_len,end,seq u64LE}...
  RANGEKEYS: count u32LE ++ {kind u8,start,end,suffix,value(仅kind=1),seq}...
```

| 类型 / 方法 | 语义 | 错误 / 边界 |
|---|---|---|
| `RangeDel { start, end, seq }` | `[start,end)` 上的删除跨度 | `covers` 同时检查 `seq <= snapshot` 与半开区间 |
| `RangeDelStore::add` | 追加一条跨度 | `start >= end` 返回 `Ok(())` 忽略；否则 owned push |
| `RangeDelStore::covers/count` | 线性扫 `spans` 判任一覆盖 / 计数 | O(spans)；空 store 返回 false |
| `RangeKey { start,end,suffix,value,seq,kind: RangeKeyKind }` | 区间属性记录 | `kind` 为 `SET(1)/UNSET(2)/DEL(3)` |
| `RangeKeyStore::range_key_set/unset/delete` | 追加对应 kind 的记录 | `start >= end` 返回 `Error::EmptyRange`；返回 `Result<()>` |
| `RangeKeyStore::lookup(key, snapshot)` | 找最新覆盖且可见且未被更新的 UNSET（同 suffix）或 DEL 抑制的 SET | 按 seq 降序检查 SET，检查更高 seq 的 UNSET/DEL；无则 `None`；O(spans) |

不变量：所有区间均为左闭右开；`cover` 必须满足 `seq <= snapshot`；`RangeDelStore` 只接受合法/空区间，`RangeKeyStore` 拒绝空区间；`lookup` 返回最新可见 SET，但更新的可见 UNSET（同 suffix）或 DEL（任意 suffix）会抑制旧 SET；跨度以追加为主，不做自动碎片合并，因此过滤/判定复杂度是 O(spans)。

## 4 源码实现

- **跨度与覆盖判定**（`crates/furnacedb-kv/src/keyspan.rs:RangeDel/RangeKey`）：`covers(&self, user_key, snapshot) -> bool` 先用 `self.seq > snapshot` 拒绝未来版本，再用 `compare_user`（当前 Rust 版是字节序 `a.cmp(b)`）比较 `user_key < start` 与 `user_key >= end`，两者都不是才返回 `true`。因为 Rust 用 `Vec<u8>` 拥有数据，克隆/传递不会悬垂；`RangeKeyKind` 是 `Copy` newtype，常量 `SET/UNSET/DEL` 对应 `1/2/3`。
- **两个 Store**（`keyspan.rs:RangeDelStore/RangeKeyStore`）：都是把 `spans` 放在 `Vec` 上的线性表，`#[derive(Default)]` 可直接造空 store；`RangeDelStore::add` 用 `compare_user(start, end).is_ge()` 把空/反向区间静默丢掉，保持调用方批量幂等；`RangeKeyStore` 的三个写方法统一先查 `EmptyRange` 再 push，保证一旦返回 `Err` 不会留下半条记录；`lookup` 过滤出 `covers` 的可见记录，把 SET 按 seq 降序检查；若存在更高 seq 的可见 DEL 或同 suffix 的 UNSET 则跳过该 SET，返回第一个未被抑制的 SET（owned `Option<RangeKey>`）。
- **批载体**（`crates/furnacedb-kv/src/batch.rs:RangeDelOp/RangeKeyOp`、`Batch::delete_range/range_key_set/range_key_unset/range_key_delete`）：这些 builder 只把操作 push 进 `range_dels/range_keys`，与点操作同属一个 `Batch`，随 WAL 编码一起原子提交；`Batch::decode` 会校验区间键的 `kind` 必须在 `1..=3`，并在解码点操作后用 `checked_slice` 逐段读长度。
- **提交路径**（`crates/furnacedb-kv/src/db/write.rs:DbInner::apply_locked`）：先 `check_writable()`、空批短路；对所有 `range_keys` 做 `kind in 1..=3 && start < end` 预校验，失败在写 WAL 前返回 `Error::EmptyRange`（测试 `invalid_range_key_does_not_poison_wal`）。写出 WAL 后：点操作占 `base..base+point_len`；`range_dels` 从 `rseq = base + point_len` 起逐条赋 seq，调用 `self.range_dels.add(&start, &end, rseq)?`（空区间被 Store 忽略），再调用 `materialize_range_del(&start, &end, rseq, new_last)`；`range_keys` 接着逐条赋 seq 写入对应 store。最后统一推进 `last_seq`、metrics，并调用 `self.txns.record_commit(b, base)` 更新 `TxnTracker.recent_writes` 与 `last_range_seq`（存在区间操作会抬高范围冲突 fence）；存在区间操作时同时置 `keyspans_dirty = true`，为后续删 WAL 前的侧车落盘做标记。
- **区间删物化**（`db/write.rs:DbInner::materialize_range_del`）：如果 `start >= end` 立即返回；否则用 `IterOptions { lower: start, upper: end, snapshot: new_last }` 构造懒迭代器（带 blob resolver），把 `[start, end)` 内当前可见的 user key 收集到 `to_del`，对每个 key 在活跃 memtable 里 `put(rseq, Kind::DEL, key, &[])`。注意它只删区间删发生那一刻**已存在**的可见键；之后新写入的同区间 key 有更高 seq，会正常存活，旧快照因 `seq` 门仍看到旧值。
- **持久化与恢复**（`db/keyspans.rs:DbInner::persist_keyspans_locked/load_keyspans`、`db/flush.rs:remove_flushed_wals_locked`、`db/open.rs:DB::open`）：持久化走 `write_atomic`（`.tmp` + fsync + rename）。`sync_all_locked`/`close_locked`（仅 `dirty && !read_only`）写两份 sidecar；更关键的是 `flush_immutables_locked` 在删除旧 WAL 前调用 `persist_keyspans_if_dirty_locked`，因为 `RANGEKEYS` 不进入 SST，若等 close 才落盘，flush 已把 WAL 清理掉后崩溃就会永久丢失区间键。`DB::open` 先重放 WAL 中的 `Batch`（点写进 replay MemTable、range del/range key 进内存 store 并收集 `ReplaySpan`），再调用 `load_keyspans`：文件不存在视为空；存在但短于头、记录截断、非法 kind、反向区间或尾随垃圾一律返回 `Error::Corruption` 并使打开失败（不再静默跳过损坏侧车）。加载合并后按原 `seq` 对 WAL 收集的 span 调用 `materialize_range_del`；WAL 里的非法空区间仍按原语义忽略（测试 `wal_replay_tolerates_invalid_empty_range_key`）。`range_key_lookup(key, snapshot)` 在 `DB::run_plain` 中持锁查询，`snapshot=None` 使用当前 `last_seq`。
- **checkpoint 失败语义**（`db/maintenance.rs:DbInner::checkpoint_locked`）：可写库先 flush 并把脏侧车落稳，再复制活 SST、活 Blob、两份侧车和 manifest；扫描活表/读取活 Blob 出错或活 Blob 缺失会直接返回 `Error::Corruption`/I/O 错误，而不是 `continue` 生成一个缺少大值/区间元数据的“成功”备份。
- **所有权与错误语义**：`RangeDelStore/RangeKeyStore` 的跨度均拥有自己的 `Vec<u8>`；DB API 返回 `Result<()>` / `Option<RangeKey>`，写路径错误统一走 `kv::Error::{EmptyRange,Corruption,ReadOnly,Closed}`，不会 panic；`Batch::delete_range` 的区间删由 Store 忽略空范围，而区间键写 API 返回 `EmptyRange`（测试 `delete_range_empty_end_is_noop_and_survives_reopen` 也覆盖空区间删的 noop 语义）。新增回归：`db_range_key_survives_wal_removal_without_close`（flush 删 WAL 后不 close 直接重开仍能查到区间键）、`db_corrupt_keyspan_sidecars_fail_open_loudly`（截断/尾随垃圾/空文件均报 `Corruption`）、`db_checkpoint_fails_when_live_blob_missing`（缺活 Blob 时 checkpoint 失败）。

## 5 在本仓库的演进

- **Pebble 对标与初版**：`.commit/68f5aed-lsm-foundation.md` 说明 `keyspan` 从一开始就作为内部键/MVCC 地基的一部分落地；首版主要提供 `RangeDel` 覆盖判定、线性 Store 与 batch 区间删编码。
- **补齐语义与加固**：`.commit/e4c6e03-delete-sized-caches.md` 记录 `RangeDel`/`RangeKey` 接口与批量路径继续补齐；`.commit/f74f507-security-hardening.md` 记录 `deleteRange` 重启复活问题：早期 eager 点删只进内存、WAL 重放不补物化，修法是 open 时收集 span 并按原 seq 重放物化，同时 `Batch.decode` 收敛到 `checked_slice`。原始 Zig 提交已不在当前浅历史，注释与手记保留设计经过。
- **Rust 完整移植 `fbaf754`**：将 `keyspan` 写成 `crates/furnacedb-kv/src/keyspan.rs`，所有跨度改为 owned `Vec<u8>`；把 `RangeKeyKind` 做成 `Copy` newtype 并提供 `SET/UNSET/DEL` 常量；`DB` 侧接线 `RangeDelStore/RangeKeyStore`、`apply_locked` 的区间预校验与 `materialize_range_del`、`load_keyspans/persist_keyspans_locked`、`DB::range_key_lookup`；`RangeDel` 的 `covers` 与 `RangeKey::covers` 全部保持 `seq <= snapshot` 条件。Rust 测试把 `keyspan_stores`、`db_delete_range_and_range_keys`、`db_delete_range_reopen_after_flush`、`db_delete_range_survives_reopen_without_flush`、`invalid_range_key_does_not_poison_wal` 等行为钉死（见 `.commit/fbaf754-rust-port.md` 的验证矩阵）。
- **相关后续**：PR #1 的 Rust 补齐 `c2c5a15` 让懒迭代器与安全 reopen 在旧 SST 被压缩删除后仍可读，区间删物化使用的 `build_lazy_iter_locked` 也受益于该迭代器路径；`5e6ecd3` 的 `KvStore` 分页/扫描缝与 `db978fd` 的 ring 分页搬家在存储缝合层复用（详见 `storage-seam.md` 与 `ring.md`）。
- **架构分层 `85366eb`**：`db.rs` 按职责拆为 `src/db/` 子模块，区间侧车逻辑集中到 `keyspans.rs`，事务字段收拢进 `TxnTracker`；同一提交修复了“flush 删 WAL 前未落侧车”和“损坏侧车静默跳过”的问题，并补上对应的 3 个回归测试。

## 6 动手玩

```sh
cargo test -p furnacedb-kv --lib keyspan_stores
cargo test -p furnacedb-kv --lib db_delete_range_and_range_keys
cargo test -p furnacedb-kv --lib db_delete_range_reopen_after_flush
cargo test -p furnacedb-kv --lib db_delete_range_survives_reopen_without_flush
cargo test -p furnacedb-kv --lib delete_range_empty_end_is_noop_and_survives_reopen
cargo test -p furnacedb-kv --lib invalid_range_key_does_not_poison_wal
cargo test -p furnacedb-kv --lib batch_set_and_delete_range_hides_same_batch_set
cargo test -p furnacedb-kv --lib wal_replay_tolerates_invalid_empty_range_key
cargo test -p furnacedb-kv --lib db_range_key_survives_wal_removal_without_close
cargo test -p furnacedb-kv --lib db_corrupt_keyspan_sidecars_fail_open_loudly
cargo test -p furnacedb-kv --lib db_checkpoint_fails_when_live_blob_missing
```

小实验：直接验证右开区间与快照门，再通过 DB 观察物化与重开恢复：

```rust
use furnacedb_kv::{RangeDelStore, RangeKeyStore, DB, Options};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut dels = RangeDelStore::default();
    dels.add(b"b", b"d", 10)?;
    assert!(dels.covers(b"c", 10));
    assert!(!dels.covers(b"d", 10)); // end 是开区间
    assert!(!dels.covers(b"c", 9));  // 新删对旧快照不可见
    dels.add(b"d", b"b", 20)?;       // 空/反向区间被静默忽略
    assert_eq!(dels.count(), 1);

    let mut rks = RangeKeyStore::default();
    rks.range_key_set(b"a", b"z", b"@1", b"v1", 5)?;
    assert_eq!(rks.lookup(b"m", 10).unwrap().value.as_slice(), b"v1");
    assert!(rks.lookup(b"m", 4).is_none());

    let dir = std::env::temp_dir().join("furnacedb-ds-keyspan-demo");
    let db = DB::open(&dir, Options::for_tests())?;
    db.set(b"b", b"2")?;
    db.set(b"c", b"3")?;
    db.set(b"d", b"4")?;
    let snap = db.new_snapshot()?;
    let snap_seq = snap.seq;
    db.delete_range(b"b", b"d")?;
    assert!(db.get(b"c").is_err());
    assert_eq!(db.get_at(b"c", snap_seq)?, b"3".as_slice());
    assert_eq!(db.get(b"d")?, b"4".as_slice());
    db.range_key_set(b"a", b"d", b"@1", b"rv")?;
    assert_eq!(db.range_key_lookup(b"b", None).unwrap().value.as_slice(), b"rv");
    db.close()?;
    Ok(())
}
```

## 7 自测 3 问

1. 为什么区间要用左闭右开 `[start, end)`？
   <details><summary>答案</summary>这样 `[b,d)` 与 `[d,f)` 可以无缝拼接，边界 key `d` 不会被左边误盖；`covers` 只需判断 `key >= start && key < end`，物化扫描的 `lower/upper` 也能直接交给迭代器，不需要额外 +1 或包含端点的特判。</details>

2. `RangeKeyStore::lookup` 如何同时处理 SET/UNSET/DEL？
   <details><summary>答案</summary>`lookup` 先在可见覆盖记录里找 SET，按 seq 从新到旧检查：更新的 DEL 覆盖整个 range 使所有更老 SET 失效；更新的同 suffix UNSET 只使该 suffix 的更老 SET 失效；返回第一个仍活跃的 SET。不同 suffix 的 SET 互相独立，但 API 返回最新仍活跃的一条。</details>

3. 为什么 `DB::open` 重放 WAL 后还要再 `materialize_range_del`？不补会怎样？
   <details><summary>答案</summary>因为区间删的 eager 点删产物当时只写进了 memtable，WAL 里持久化的是 `RangeDelOp` 本身；如果在物化前崩溃或日志只重放到 memtable，重开时被删的 key 会从旧 SST/memtable 重新冒出来（原 Zig 版真实发生过，见 `.commit/f74f507-security-hardening.md`）。Rust 版在 `DB::open` 收集 `ReplaySpan` 并按原 seq 对当前可见键补写 `Kind::DEL`，同时保留旧快照可见性。</details>

## 8 误区与扩展

- **误区 1：“区间删就是逐 key 发的点删语法糖”** → 纠正：提交与 WAL/ sidecar 中是一条带 seq 的跨度记录，`RangeDelStore` 保存它，`materialize_range_del` 只是为了让既有读/压缩路径统一工作而补偿点 `DEL`；因此快照可见性、空区间忽略、重启物化都有独立语义。
- **误区 2：“`covers` 只要看区间重叠，不用 seq”** → 纠正：MVCC 下 `seq > snapshot` 的新区间删绝不能被旧快照看到；`RangeDel::covers` 与 `RangeKey::covers` 都先做 seq 门。去掉它会让历史快照读错误消失。
- **误区 3：“区间键和区间删只是键值对，不用持久化/恢复”** → 纠正：`RANGEDELS`/`RANGEKEYS` 是独立 sidecar，`sync_all`/`close` 时写入，`DB::open` 加载并结合 WAL 重放；`range_key_lookup` 读的是内存里的 `RangeKeyStore`，所以必须保证恢复路径完整。
- **误区 4：“线性扫描太慢，所以应该默认做复杂区间索引”** → 纠正：当前实现刻意用 `Vec` 线性表，跨度数量通常很少，O(spans) 常数小且代码可审计；Pebble 式的跨度碎片化、区间索引、compaction 交集归并尚未实装，这是诚实的功能边界（见 `../.algorithms/compaction.md` 里的区间处理边界）。
- **下一步读**：[batch.md](./batch.md)（`RangeDelOp/RangeKeyOp` 的批载体与 WAL 编码）→ [internal-key.md](./internal-key.md)（seq 与可见性）→ [merging-iterator.md](./merging-iterator.md)（读路径如何叠加墓碑）→ [.algorithms/compaction.md](../.algorithms/compaction.md)（GC 与快照保留）→ [.commit/f74f507-security-hardening.md](../.commit/f74f507-security-hardening.md) → [.commit/fbaf754-rust-port.md](../.commit/fbaf754-rust-port.md)。
