# 压缩理架算法：三权分立与并行搬书（compaction）

> 一句话：解决“L0 越堆越乱、读放大爆炸”——像图书馆闭馆理架：挑书→并行搬→原子换目录；源码 `src/kv/db.zig:compact/buildChunkFiles/publishBuiltFiles/emitParallel`，最早 `68f5aed`，range 见 `e4c6e03`，并行见 `723bf33`。
> 行号漂移，以符号名为准。

## 1 生活比喻（故事化开场）

闭馆后三拨人分工理架，互不抢活——这就是“三权分立”：

- **选书员**：看哪层太挤（L0 本数超标、某层分数超了），圈出“这次搬哪几本、搬到哪层、切几个区间”。
- **搬书队**：每人领一个区间，并行把旧书内容归并抄成新书（可多线程，`Io.Group`）。
- **登记员**：新书落盘后，原子换楼层目录（manifest），旧书再下架。读者要么看到全旧、要么看到全新，不会看到半新半旧。

## 2 为什么需要它（不做会怎样，对应 commit）

| 不做 | 后果 |
|---|---|
| 无 compaction（`68f5aed` 之后必须有） | L0 无限重叠，点查翻全架，读放大爆炸 |
| 只有全量 compaction（`e4c6e03` 前） | 每次搬全层，写放大巨大，小区间写入也被拖累 |
| 单线程搬（`723bf33` 前） | 大归并独占前台，尾延迟飙升，多核闲置 |
| 无序发表/目录非原子 | 读者看到半截新书，快照可见性错乱 |

## 3 怎么做（步骤 + 图 + 代价表）

```
[选书 pick] → [切分 range/subcompaction] → [并行搬 emitParallel over Io.Group]
  → [publishBuiltFiles 原子换图] → [checkLevels 自检 + metrics]
```

- leveled：L1+ 每层内部有序不重叠，逐层倍数下沉。
- range compaction：`compactLevelRange(level,start,end)` 只搬指定 key 区间，小手术。
- universal：`compactUniversal` 全库归并兜底。
- 并行子压缩：按 key 切 N 个不重叠子区间，各 worker 独立归并，最后按序发表（ordered publish），保证层内仍有序。

伪代码：

```zig
files = pick(level); // 选书
ranges = split(files, parts); // 切区间
par over io_group: buildChunkFiles(r) -> BuiltFile; // 并行搬
publishBuiltFiles(target, built); // 原子换图
```

| 风格 | 适用 | 代价 |
|---|---|---|
| leveled | 通用 | 写放大中等，读友好 |
| range | 热点区间/手动整理 | 只付区间代价，最省 |
| universal | 层数乱/兜底 | 一次性大，之后清爽 |
| parallel-sub | 大归并+多核 | CPU 换延迟，需 arena 隔离防泄漏 |

## 4 源码实现（以符号名为准）

- `src/kv/db.zig`：`buildChunkFiles`（约 55）、`publishBuiltFiles`（约 1896）、`emitParallel`（约 1996）、`compact`（约 1676）、`compactUniversal`（约 1658）、`compactLevelRange`（约 2111）、`compactLevelSubcompacted`（约 2104）、`checkLevels`（约 2384）、`getMetrics`。
- `src/kv/manifest.zig`：`num_levels=7`、版本切换/原子落盘；`src/kv/sstable.zig:TableBuilder/TableReader` 负责新书编码与校验；`src/kv/options.zig` 可调 L0 阈值与 parts 数。
- 并行要点：arena 隔离分配、`Io.Group` 调度、有序发表；分配器规则“谁分配谁释放”，三个历史 bug 全是 arena/越界释放（见 `docs/parallel-subcompaction.md`）。

## 5 在本仓库的演进（git log 核实）

- `68f5aed` first commit：基础 flush/compaction 闭环。
- `e4c6e03` cover DeleteSized, range compaction…：引入 `compactLevelRange` 与迭代器剪枝。
- `b7ec730` readonly…, checkLevels self-check…：加自检，不变量可断言。
- `870ba01` optimize…：缓存表统计 + 文件剪枝，少搬无用书。
- `014ab8d` pluggable merger…：compaction 明确不煮 Merge，读时装配。
- `723bf33` parallel subcompactions over Io.Group…：并行搬 + raft metrics 计数。
- `c64527f` on-demand…：读路径懒加载，compaction 产出的书仍按需打开，互补。

## 6 动手玩（3 个实验）

1. 手动区间压缩：
```sh
zig build
./zig-out/bin/furnacedb put /tmp/c1 a 1
./zig-out/bin/furnacedb compact /tmp/c1
./zig-out/bin/furnacedb verify /tmp/c1
```

2. 并行子压缩单测：
```sh
zig test src/kv/db_test.zig
# 找 compactLevelSubcompacted / parallel 相关用例，看 parts=4 是否有序发表
```

3. 读 `docs/parallel-subcompaction.md` 复述三权分立，再跑：
```sh
zig build test 2>&1 | tail -n 20
```

## 7 自测 3 问（含答案）

1. 问：为什么发表必须有序且原子？
答：层内要求有序不重叠；非原子会让并发读看到半新图，违反快照语义。先落新书再原子换图，旧书延后删。

2. 问：range 与 universal 何时用？
答：range 修热点小区间；universal 做全库大扫除。前者省 IO，后者治乱。

3. 问：并行为什么要用 arena 隔离？
答：多 worker 分配生命周期不同，arena 按任务批量释放，避免错 free/泄漏；历史 bug 教训。

## 8 误区与扩展（3 误解纠正 + 读什么）

- 误解“compaction 越勤越好”：错。太勤写放大烧盘，要按 L0 本数/分数阈值触发。
- 误解“并行 parts 越多越快”：错。切太细调度与发表开销反超，且小文件增多加重读放大。
- 误解“compaction 会丢旧版本”：错。只丢快照不可见的垃圾，可见版本必须保留（配合 oldest-snapshot GC）。
- 读什么：`docs/07-DB-城市大脑.md`、`docs/parallel-subcompaction.md`、`docs/14-急诊手册-排查与调优.md`、RocksDB leveled/universal 论文、`.commit/723bf33-parallel-subcompaction.md`。
