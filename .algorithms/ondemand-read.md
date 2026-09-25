# 按需读块：懒开书 + 两槽备忘环（on-demand read）

> 一句话：解决“打开 SSTable 就全量解码太贵”——像查字典只翻要的那页，随手夹两张书签；源码 `src/kv/sstable.zig:TableReader.open/ensureEntries` + 两槽 `scratch` 环，最早 `c64527f`。
> 行号漂移，以符号名为准。

## 1 生活比喻（故事化开场）

以前的图书馆规矩笨：借一本书必须整本复印（eager：open 即全量解码 `all_entries`）。新规矩聪明（on-demand）：只登记目录（footer/index/filter），正文要哪页翻哪页；手里最多捏两页草稿纸（两槽 scratch 环），翻新页就复用最旧那张。查一个 key 只付一块的钱，扫全表才付全表的钱。

## 2 为什么需要它（不做会怎样，对应 commit）

| 不做 | 后果 | commit |
|---|---|---|
| eager 全解码 | open 一本大书就 O(n) 内存+CPU，点查也被拖累 | `c64527f` 前的 oracle 行为 |
| 无 scratch 环 | 每次点查都分配/释放，allocator 抖动 | `c64527f` 加 `[2]?ScratchSlot + scratch_cursor` |
| 掃描仍逐块懒 | 区间扫反复二分+解码，吞吐差 | `c64527f` 加 `ensureEntries` 快道 |

对照实验：eager oracle vs on-demand 对等测试，9 快照 × 12 探针逐 key 比对，保证语义一致。

## 3 怎么做（步骤 + 图 + 代价表）

点查：

```
open(file_data) → 只解 footer/index/filter（O(索引)）
get(k): 二分块索引 → 命中块? scratch 有? 复用 : 解一块进 scratch[curso^=1]
  → 块内二分 → 返回可见版
```

扫描：

```
ensureEntries() → 一次性解全块（amortized O(n)），供迭代器顺序走
```

```
index: [b0][b1][b2][b3]  --二分--> b2
scratch: [slot0=b1][slot1=b2]  cursor=0 → 下次复用 slot0
```

| 路径 | 复杂度 | 内存 |
|---|---|---|
| 点查命中 | O(log 块数 + log 块内) | O(块大小 × 2) |
| 点查未命中 | O(log 块数) + filter 一跳 | 同上 |
| 全表扫 | O(n) 解一次 | O(n)（快道） |
| eager 对照 | open 即 O(n) | O(n) 常驻 |

## 4 源码实现（以符号名为准）

- `src/kv/sstable.zig`：`restart_interval=16`（约 17）、`TableReader`（约 442）、`scratch:[2]?ScratchSlot`（约 464）、`scratch_cursor`（约 465）、`open`（约 476，只解元数据）、`deinit/freeScratch`（约 506/520）、`ensureEntries`（约 582）、`getChain`（约 681）、`get`（约 751）。
- `src/kv/db.zig:getCachedReader`（约 971）+ `FileCache` 配合：热书常驻，冷书懒开；`src/kv/util.zig:checkedSlice/decodeUvarint` 保块内解析不 panic。
- 语义：`get` 走 scratch 环，`newIter` 扫区间前调 `ensureEntries`。

## 5 在本仓库的演进（git show 核实）

- `68f5aed` first commit：SSTable eager 初版。
- `870ba01` optimize…：堆表 + 文件剪枝，先少读。
- `f74f507` security hardening…：溢出安全解析，块解码 fail-closed。
- `104d6f2` seed sweep + hostile…：修 `open` 泄漏（490 行级），懒打开更需 rigor。
- `c64527f` on-demand block reads…：懒 open + scratch 环 + `ensureEntries` + 9×12 对等测试。
- `c5cc59a` meta: design note for on-demand…：补设计手记。
- `9130462` 0.16 audit…：修剪枝使迭代器失效，懒读剪枝边界收紧。

## 6 动手玩（3 个实验）

1. 对等测试：
```sh
zig test src/kv/sstable.zig
zig test src/hostile_test.zig
```

2. 点查 vs 扫描耗时对比（bench 动词）：
```sh
zig build
./zig-out/bin/furnacedb bench /tmp/b1 --help 2>&1 | head -n 20
./zig-out/bin/furnacedb verify /tmp/b1
```

3. 看 scratch 复用：
```sh
# 在 TableReader.get 加临时 std.debug.print，看二次点查是否命中 slot
zig test src/kv/sstable.zig -- --test-filter scratch
```

## 7 自测 3 问（含答案）

1. 问：为什么是两槽不是一槽/无限槽？
答：一槽来回抖（ABAB 翻页每次都 miss）；无限槽退化成 eager。两槽是最小的“复用+预取”平衡。

2. 问：`ensureEntries` 何时调？
答：要顺序扫大片区间时，一次解完摊薄二分/分配开销；单点查不调。

3. 问：懒打开会读到旧数据吗？
答：不会。懒只省解码，footer/index 仍校验 CRC/magic；块数据解时同样验 trailer CRC。

## 8 误区与扩展（3 误解纠正 + 读什么）

- 误解“懒=不校验”：错。校验前置，只是推迟解码。
- 误解“scratch 越大越好”：错。大 scratch 占内存且污染缓存，两槽已覆盖点查局部性。
- 误解“扫描也该逐块懒”：错。大扫描逐块懒反而反复分配，一次 `ensureEntries` 更赚。
- 读什么：`docs/04-SSTable-压缩饼干.md`、`.commit/c64527f-ondemand-block-reads.md`、`docs/parallel-subcompaction.md`（arena 思想同源）、RocksDB block cache 论文。
