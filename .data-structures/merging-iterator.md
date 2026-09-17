# 合并迭代器：多路归并的导游与相机

> 一句话：它是把“内存黑板 + 各层 SST + Batch 镜像”按内部序归并、按快照过滤、按 merger 煮锅的只读装配器，像拿着旧照片（快照）带团的导游，源码在 `src/kv/iterator.zig`（`IterOptions/DBIterator/BorrowedEntry`）+ `src/kv/merger.zig`（`Merger`），最早见 `68f5aed`，剪枝/悬垂/prune 修 Important 见 `870ba01/c8c1320/9130462/014ab8d`。（行号漂移，以符号名为准）

## 1 生活比喻

图书馆有 5 个书架（黑板、L0、L1、L2、Batch 草稿），同一本书名到处都有旧版。导游出发前先“咔嚓”拍张全馆照片（快照 snapshot=seq），宣布：只认拍照前出版的，之后的当没看见。然后把各架同名书抽出来按“邮戳倒序”排好：最新是销户章→“此书已下架”；是配料条→继续往旧架找锅底，找到 SET 才开锅（merger.assemble 煮成 `base,m1,m2`）；是片区拆迁令（rangedel）→整排跳过。团里还有规矩：下限（含）到上限（不含）才讲、前缀不符不讲、桌桌点菜（table_filter）不过不讲。照片拍完就不动了——这就是“拍照式快照迭代器”，简单但诚实（`docs/00总览`第三条诚实声明）。

## 2 为什么需要它

不用会怎样？各层各自有序，全局无序：`get` 不知道去哪层找最新，`scan` 会吐出重复旧版，DEL 墓碑会被当成“没这书”，MERGE 配料永远煮不熟。合并迭代器解决四件事：多路归并（collect-sort-dedupe）、快照可见性（`seq<=snapshot`）、墓碑/区间删除语义、merge 煮锅。对应 commit：`e4c6e03` 补 iterator/batch API；`870ba01` 做 file pruning（Bloom/stats 先剪）；`c8c1320` 修 use-after-free（缓存驱逐致悬垂）；`9130462` 修 prune 误删；`014ab8d` 把 merger 抽成 vtable 可插拔。

## 3 长什么样

```
输入：borrowed 各层条目（enc_key + value，内部序无关，init 内会排序）
处理：排序 → 按 user 分组（组内 seq 降序）→ bounds/prefix/filter →
      快照过滤 → tombstone 跳过 → merge 链 assemble → 可见有序表
输出：DBIterator{ items（user 升序、仅可见）, pos, opts }
```

| 字段 | 含义 |
|---|---|
| `IterOptions{lower, upper, prefix, table_filter, snapshot, merger}` | 下含上不含、前缀、每 key 谓词、读时间戳、煮锅算子 |
| `BorrowedEntry{enc_key, value}` | 建迭代器时的借用输入，不拥有 |
| `DBIterator{items, pos, valid_flag, opts}` | 分离快照结果；`seekGE/next/prev` 只在 items 上走 |
| `Merger{name, assemble}` | `assemble(gpa, base, merges_newest_first)`，须确定性 |

复杂度：构造 O(n log n)（collect-sort，本实现简化版多路归并）；`next/prev/seekGE` 均摊 O(1)/O(log n)；点查剪枝后常为 O(层数 × log 块)。

## 4 源码实现

- `src/kv/iterator.zig: IterOptions`：`lower（含）/upper（不含）/prefix/table_filter/snapshot/merger`，注释写明 DB 迭代器用配置 merger、batch 迭代器用默认。
- `src/kv/iterator.zig: BorrowedEntry`：借用对，`DBIterator.init` 内 dupe 成 owned 再 `quickSortOwned`。
- `src/kv/iterator.zig: DBIterator`：`init` 做“排序→分组→bounds/prefix/filter→快照→tombstone→merge assemble”全链；`seekGE/next/prev/valid` 为游标操作（拍照后不动）。
- `src/kv/merger.zig: Merger`：`{ name, assemble }`，默认 `appendComma`（`base,m1,m2`，oldest-first 折叠，输入是 newest-first）；`Options.merger_name` 可插拔；compaction 从不 assemble（读时才煮，换算子对历史 retroactive 生效）。
- 调用规矩：`MemTable.getChain`/`TableReader.getChain` 产链 + `merger.assemble` 煮锅；`014ab8d` 把散落各处的 assemble 收敛到一处。
- 以符号名为准：搜 `IterOptions`、`DBIterator.init`、`Merger.assemble` 即到。

## 5 在本仓库的演进

- `68f5aed`：`src/kv/iterator.zig`（约 400 行）出生：collect-sort-dedupe + 快照 + tombstone + merge。
- `e4c6e03`：`src/kv/iterator.zig | 153 +++---`，iterator/batch API 补齐（DeleteSized/range compaction 配套）。
- `870ba01`：iterator file pruning——Bloom/stats 先剪文件，少解码（`--stat: src/kv/db.zig 182 行`配合）。
- `c8c1320`：修 use-after-free（缓存驱逐后迭代器持悬垂切片）+ `materializeRangeDel` 扫描加界：修法是 dupe 断悬垂（`src/kv/db.zig 61 行`）。
- `9130462` audit：修“prune 误删”（剪枝谓词与迭代器失效交互，`src/kv/db.zig 13 行`）+ const-correct。
- `014ab8d`：`Merger` vtable + `IterOptions/db` 接线 + assemble 去重（新增 `src/kv/merger.zig 113 行`，`src/kv/iterator.zig 78 行`重排）。

## 6 动手玩

实验 1——快照拍照（`docs/17 Lab1` 延伸）：

```sh
zig test src/root.zig --test-filter "iterator"
```

构造 `set(1)+delete(3)`，snapshot=1 vs 99 各建一次迭代器，看 1 见旧版、99 见下架。

实验 2—— bounds 与前缀：`IterOptions{ .lower="b", .upper="d", .prefix="b" }` 扫一遍，看边界含/不含与前缀过滤。

实验 3——换 merger 立刻生效：默认逗号 merger 写 `base+m1`，换自定义 merger 重读同一 key（不重写数据），看结果变没变——验证“compaction 从不煮、读时才煮”。

## 7 自测3问

1. `lower/upper` 含不含？`prefix` 与 `table_filter` 谁先？
   <details><summary>答案</summary>lower 含、upper 不含。实现按 user 分组后依次判 bounds→prefix→filter，不过即整组跳过。</details>

2. merge-only 链在迭代器里怎么收尾？
   <details><summary>答案</summary>本层煮出配料后继续向深层要，直到某层给出 SET/DEL 或全找完；全是配料则煮“无锅底版”。</details>

3. 为什么迭代器是“拍照式”？代价是什么？
   <details><summary>答案</summary>构造时 dupe+排序+过滤成可见表，之后不动。代价是构造 O(n log n) 与内存拷贝，换来游标简单、无并发惊吓（单线程假设）。</details>

## 8 误区与扩展

- 误区 1：“迭代器看到实时写入”→ 纠正：只见构造时 snapshot，之后写看不见。
- 误区 2：“compaction 会把 merge 煮好”→ 纠正：compaction 只保留操作数原样，煮永远在读时（可插拔 retroactive 的根因）。
- 误区 3：“BorrowedEntry 可长期持有”→ 纠正：`init` 会 dupe，正是为了断悬垂（`c8c1320` 的教训）。
- 下一步：读 `docs/06-Batch与Iterator.md` → `docs/pluggable-merger.md` → `.commit/c8c1320-iterator-use-after-free.md`。
