# Batch 与 Iterator：打包员与导游

> 源码：`src/kv/batch.zig:1-686`（`Batch` 在 `src/kv/batch.zig:55-72`），
> `src/kv/iterator.zig:1-535`（`IterOptions` 在 `src/kv/iterator.zig:13-22`），
> 快照 `Snapshot` 在 `src/kv/options.zig:119-122`

## Batch：原子打包盒

`Batch` = 一只打包盒，要么整盒上架，要么整盒不算数（原子性）。
盒里能装五样（对应 Pebble 的点/区间/LogData）：

```zig
// src/kv/batch.zig:55-62
pub const Batch = struct {
    ops: ArrayList(Op),             // 点写: SET/MERGE/DEL/SINGLEDEL/DELETESIZED
    range_dels: ArrayList(RangeDelOp), // 片区拆迁 [start,end)
    range_keys: ArrayList(RangeKeyOp), // 区间键 set/unset/del
    log_data: ArrayList([]u8),        // 只记WAL不建索引 (调测留痕)
    seq: SequenceNum,                 // 提交时赋值, 0=未提交
    indexed: bool,
};
```

编码（WAL 落盘用，`src/kv/batch.zig:2-3`）：`count u32LE ++ ops...`，
每 op：`kind u8 ++ key_len uvarint ++ key ++ (val_len ++ val)`。
`DeleteSized` 多带一个 `extra`（删掉的值大小，advisory，只记 WAL 不参与 GC，README 有声明）。

```zig
var b = Batch.init(gpa);
defer b.deinit();
try b.set("a", "1");
try b.merge("k", "m1");
try b.delete("tmp");
try b.deleteRange("a", "z");   // RangeDel
try b.logData("trace-123");    // 只进WAL
try db.apply(&b, .{ .sync = true });
```

- `initIndexed`：打包盒自带小目录，提交前自己可读可遍历（`batch.iter` 走默认 merger）。
- `seq` 提交时由 DB 统一分配一段连续号，保证盒内操作 seq 连续、原子可见。
- 空 Batch 提交是 no-op，别拿它刷存在感。

## Iterator：拿着拍立得的导游

`DBIterator` 是** detached 快照**：`newIter` 那一刻“咔嚓”拍照，
把 MemTable + 所有 SST 的可见条目收集→排序→去重→煮 Merge→过滤 tombstone，
后面 `setBounds` 只能**收紧**（构造时被滤掉的 key 回不来了，README 行 67-68）。

```zig
pub const IterOptions = struct { // src/kv/iterator.zig:13-22
    lower: ?[]const u8 = null,  // 含 lower
    upper: ?[]const u8 = null,  // 不含 upper
    prefix: ?[]const u8 = null, // 只看此前缀
    table_filter: ?TableFilterFn = null,
    snapshot: SequenceNum = kMaxSequenceNum,
    merger: *const Merger = &default_merger, // DB会覆盖为配置值!
};
```

导游手势：`seekToFirst/seekToLast/SeekGE(key)/next/prev/valid/key/value`。
内部实现是自写快排（`quickSortOwned` + median-of-three，`src/kv/iterator.zig:44-79`），
简单直接，数据量中等时够用。

```
newIter({lower="a", upper="m", snapshot=S}):
  收集: mem[l0..] + sst[l0..l6] 中 seq<=S 的条目 (借用)
    → 按内部序排序
    → 同user只留seq最大且<=S的那版
    → DEL/RANGEDEL遮蔽的丢掉
    → Merge链用 opts.merger 煮熟 (owned拷贝)
    → bounds/prefix/table_filter 过滤
  游标: 双向走, next/prev 都是 O(1) amortized
```

`table_filter` 是按 key 的谓词（`src/kv/iterator.zig:10`），`blockprop`（`src/kv/blockprop.zig:89` 行小模块）
提供按表属性跳过整表的粗筛 —— 先粗后细，读放大杀手。

## 快照与 RangeDel/RangeKey

- `Snapshot{seq}`（`src/kv/options.zig:119-122`）：`DB.newSnapshot()`  pin 住当前 seq，
  用完 `DB.releaseSnapshot`。长快照会挡住 compaction 回收旧版本（空间换时间）。
- `RangeDel`（`src/kv/keyspan.zig:11-30`）：`[start,end)` 的拆迁令，`covers(key,snapshot)` 判遮蔽。
  点查不管它（memtable 点查跳过 rangedel），迭代器/compaction 才处理。
- `RangeKey`（`src/kv/keyspan.zig:36-59`）：区间键值 triple（set/unset/del + suffix + value），
  覆盖判断同理。`fragmenting/interleaving` 辅助 compaction 切片。

```zig
var snap = try db.newSnapshot();
defer db.releaseSnapshot(&snap);
var it = try db.newIter(.{ .snapshot = snap.seq });
defer it.deinit();
it.seekToFirst();
// 这个 it 永远停在 snap 的世界, 别人写再多也看不见
```

## 坑

| 坑 | 真相 |
|---|---|
| `setBounds` 放宽想看更多？ | 不行。拍照时已丢，只能重拍（重新 `newIter`）。 |
| batch 里读到旧值？ | 非 indexed batch 不可读；要读用 `initIndexed`。 |
| 迭代器需要 free value 吗？ | `key()/value()` 是借用，`it.deinit()` 统一收，别逐条 free。 |

## 记忆口诀 + 自测

> 口诀：**打包要么整盒上，要么整盒不算数；导游咔嚓先拍照，收紧可放宽不行。**
>
> 想象网购打包：盒内5样一次发出，少一样整盒退回；导游带团前先拍大合影，之后谁跑了团里也看不见——想看新人？重拍。

- [ ] 空Batch提交会干嘛？（答：no-op，别刷存在感）
- [ ] setBounds能放宽吗？（答：不能，拍照时已丢）
- [ ] 迭代器value要free吗？（答：借用，deinit统一收）
