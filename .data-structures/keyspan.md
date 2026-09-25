# 区间跨度：橡皮擦与荧光笔

> 一句话：它是一块“[start,end) 区间”的橡皮擦（RangeDel）与荧光笔（RangeKey），像用大橡皮一擦一整页、用荧光笔一涂一整段，源码在 `src/kv/keyspan.zig`（`RangeDel/RangeKey/RangeDelStore/RangeKeyStore/covers/lookup`）+ `src/kv/batch.zig`（`RangeDelOp/RangeKeyOp`），Pebble `rangedel/rangekey` 的 API 级镜像。（行号漂移，以符号名为准）

## 1 生活比喻

点删是一个个涂改（每个 key 一条 tombstone），区间删是拿橡皮擦整段：`DELETE WHERE k BETWEEN 'b' AND 'd'` 一条 `[b,d)` 跨度即清一片。区间键反之是荧光笔：给整段贴一个属性（`SET [a,z) @suffix=v`），读某 key 时看最新覆盖它的那笔。空区间（`start>=end`）直接扔掉——橡皮没宽度擦了也白擦。

## 2 为什么需要它

没有它，大范围删/清/过期只能逐 key 写 tombstone，写放大爆炸；没有 seq 感知的 `covers`，快照读会看到不该看到的删除（把旧快照的数也擦了）。对应设计：`covers`  bid 条件 `seq<=snapshot 且 start<=key<end`，快照隔离天然成立。

## 3 长什么样

```
RangeDel{ start, end, seq }                    // [start,end)，左闭右开
RangeKey{ start, end, suffix, value, seq, kind }// kind=set/unset/del
RangeDelStore{ spans: []RangeDel }             // 线性表
RangeKeyStore{ spans: []RangeKey }
```

| 操作 | 语义 | 代价 |
|---|---|---|
| `add/covers` | 追加跨度；逐条判覆盖 | O(n) 线性扫 |
| `rangeKeySet/Unset/Delete` | 贴/撕整段属性 | O(1) 追加 |
| `lookup` | 最新可见 SET（seq 最大且覆盖） | O(n) |
| 空区间 | `add` 忽略 / `rangeKey*` 报 `EmptyRange` | O(1) |

不变量：`end` exclusive（`covers("d",[b,d))==false`）；`seq>snapshot` 不可见；`del` 的全段遮蔽由 DB 迭代器层决议（store 只管 SET 检索）。

## 4 源码实现

- `src/kv/keyspan.zig: RangeDel.covers/RangeKey.covers`：双条件（seq + 区间），`compareUser` 只比 user-key。
- `src/kv/keyspan.zig: RangeDelStore.add/covers/count`：空区间忽略，`covers` 线性或；`RangeKeyStore.rangeKeySet/Unset/Delete/lookup`：SET 才参与 `lookup`，取 seq 最大者。
- `src/kv/batch.zig: RangeDelOp/RangeKeyOp`：Batch 载体，WAL 原子提交的“区间写”。
- `src/kv/db.zig` 迭代器层：点查/扫读叠加 `covers` 做 tombstone 遮蔽 + range 围栏冲突（见 txn 篇）。
- 以符号名为准：搜 `RangeDel.covers`、`RangeKeyStore.lookup` 即到。

## 5 在本仓库的演进

- Pebble 对标：`keyspan.zig` 头注明镜像 `rangedel/rangekey/keyspan` 三包 API，但碎片化/交织 helpers 暂只落地最小可用（compaction/迭代器够用即止，诚实声明）。
- `e4c6e03` 删除语义整理：tombstone + GC + 快照可见性一次收敛，区间跨度即同一批的“大号橡皮”。
- 单测钉死：`rangedel covers`（右开 + seq 门）与 `rangekey set/lookup`（快照门 + 越界 null）。
- 以 git 为准：`git show e4c6e03 --stat` 看删除/GC 批量。

## 6 动手玩

实验 1——右开验证：`add("b","d",10)` 后 `covers("d",10)==false`、`covers("c",9)==false`，改一字看单测变红。

实验 2——区间键检索：`rangeKeySet("a","z","@1","v1",5)` 后 `lookup("m",10)==v1`、`lookup("m",4)==null`。

实验 3——扫读叠加：往 DB 插 `b/c/d` 再加 `[b,d)` 删，快照 9 读得见 c，快照 10 读不见。

## 7 自测3问

1. 为什么 `end` 要 exclusive？
   <details><summary>答案</summary>区间拼接无缝：`[b,d)+[d,f)==[b,f)`，含端则边界 key 被两段同时覆盖，GC/迭代器难推理。</details>

2. `lookup` 为什么只看 SET？
   <details><summary>答案</summary>UNSET/DEL 的遮蔽语义由上层（DB 迭代器）统一决议，store 只答“最新可见值”，分层不抢职责。</details>

3. 空区间为什么直接扔？
   <details><summary>答案</summary>零宽橡皮擦了也白擦，还污染 Store 长度；`rangeKey*` 报 `EmptyRange` loud，`add` 静默忽略（调用方批量场景多）。</details>

## 8 误区与扩展

- 误区 1：“区间删即逐 key 删的语法糖”→ 纠正：存储是一条跨度记录，不是 n 条 tombstone，GC/压缩路径完全不同。
- 误区 2：“seq 门可省”→ 纠正：省了快照读就错——新删盖不住旧快照是 MVCC 铁律。
- 误区 3：“线性扫太慢”→ 纠正：跨度数通常极少（DDL/过期级），O(n) 常数小；真多时上层会碎片化/索引（Pebble 做法，本仓未做已声明）。
- 下一步：读 `.data-structures/batch.md`（Batch 载体）→ `.data-structures/merging-iterator.md`（遮蔽决议）→ `.algorithms/compaction.md`（GC 侧）→ Pebble `rangedel` 文档对照。
