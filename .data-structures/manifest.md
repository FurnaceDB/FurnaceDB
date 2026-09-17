# Manifest：七层楼的楼层管理员

> 一句话：它是“哪本书在第几层、范围多大”的版本集，像图书馆的楼层分布图+换图原子翻页，源码在 `src/kv/manifest.zig`（`num_levels/FileMeta/Version`），文件名见 `src/kv/filenames.zig`，最早见 `68f5aed`，原子换图见 `f74f507/ab92fea`。（行号漂移，以符号名为准）

## 1 生活比喻

图书馆有 7 层（L0–L6）。新装订的书先堆 L0 暂存架——可以乱放、范围可以重叠（反正刚来还没整理）。管理员定期把 L0 的书往 L1 搬：L1 以上是正式书架，每层内部书的范围**互不重叠、排好序**，越往下书越老、越大、越少动。管理员手里那张“分布图”就是 Manifest（Version）：每层有哪些书（FileMeta：编号、大小、最小/最大键、seq 水位）。换图时不能让读者看到半张图：先写好新图（MANIFEST 新文件）+ fsync，再原子翻 CURRENT 指针指过去——读者要么看到旧全图，要么看到新全图，绝无中间态。L0 可重叠是故意的：flush 快（ append 即可），整理账算到 compaction 头上。

## 2 为什么需要它

不用会怎样？SST 文件散在盘上，没人知道 `get(k)` 该翻哪几本、compaction 该搬哪几本、恢复时该信哪张图。Manifest 解决三个问题：定位（每层文件集合 + 范围）、不变量（L1+ 不重叠，`checkLevels` 自检）、崩溃一致性（原子换图 + CURRENT 指针）。对应 commit：`68f5aed` 建 `src/kv/manifest.zig`（约 400 行）；`ab92fea` 做 filenames/一致性 pass；`f74f507` 做 fsync/原子 manifest hardening。

## 3 长什么样

```
num_levels=7：L0 可重叠，L1..L6 每层内不重叠、有序
FileMeta{ file_num, size, smallest_enc, largest_enc, smallest_seq, largest_seq }
Version{ levels[7]: ArrayList(FileMeta) }
持久化：MANIFEST 全量快照编码 + CURRENT 指向它
```

| 操作 | 含义 | 代价 |
|---|---|---|
| `overlapsUser/overlaps` | 用户键区间是否相交（seq 忽略） | O(key) |
| `Version.add` | L0 append；L1+ 按 smallest 有序插 | O(文件数) |
| `Version.encode/persist` | 全量快照写 MANIFEST + fsync + 翻 CURRENT | O(文件总数) |
| `checkLevels` | L1+ 交叠自检 | O(层内两两) |

读路径：MemTable → L0（多本都可能命中，取最新）→ L1→…→L6（每层至多一本命中）。

## 4 源码实现

- `src/kv/manifest.zig: num_levels`：`pub const num_levels: usize = 7;`，L0 + L1..L6。
- `src/kv/manifest.zig: FormatMajorVersion`：Pebble 子集版本号（注释写明 monotonic），`persist/encodeWithFormat` 用它。
- `src/kv/manifest.zig: FileMeta`：`init/deinit/overlapsUser/overlaps`，bounds 都是 owned 编码内部键；`overlapsUser` 解码失败 fail-open 返 true（宁可多查，不可漏查）。
- `src/kv/manifest.zig: Version`：`init/deinit/numFiles/levelSize/add/encode/encodeWithFormat/persist`；`add` 注释“Insert a file (L0 appends; L1+ stays sorted by smallest key)”。
- `src/kv/filenames.zig`：`MANIFEST-/CURRENT/`SST/BLOB/LOG 命名规则（`ab92fea` 一致性 pass 的落点）。
- 原子换图（`persist` 思想）：新 MANIFEST 写 + sync → CURRENT 原子指过去；恢复只信 CURRENT 指的那张。
- 以符号名为准：搜 `num_levels`、`FileMeta.overlaps`、`Version.persist` 即到。

## 5 在本仓库的演进

- `68f5aed`：新建 `src/kv/manifest.zig` + `src/kv/filenames.zig`，7 层 + FileMeta + Version + 编解码。
- `b7ec730`：`checkLevels` 自检 + ingest stats（`--stat` 外的自检线，读侧防腐）。
- `ab92fea` consistency pass：`src/kv/manifest.zig | 32 ++---`，filenames 接线、paranoid 检查、删死代码。
- `f74f507` hardening：`src/kv/manifest.zig | 10 +-`，fsync/原子 manifest（CURRENT 翻转语义收紧）。
- `4d1545a` CLI：`verify/dump/checkpoint` 动词落地，`dump` 看 `[smallest..largest]`，`verify` 做交叠检查——Manifest 的可观测面。
- 以 git 为准：`git show f74f507 --stat` 看 manifest/diff，`git show ab92fea --stat` 看 filenames 接线。

## 6 动手玩

实验 1——画楼层图：

```sh
./zig-out/bin/furnacedb put /tmp/ds-mani a 1
./zig-out/bin/furnacedb dump /tmp/ds-mani
./zig-out/bin/furnacedb verify /tmp/ds-mani
# 看 levels/files/entries 与每书范围
```

实验 2——L0 重叠：连续 flush 若干小表（小 `memtable_size_bytes`），`dump` 看 L0 多本范围重叠；`compact` 后看 L1 有序不重叠。

实验 3——读代码：读 `overlapsUser`，思考为什么 seq 被忽略、解码失败返 true；读 `Version.add`，看 L1+ 有序插入实现。

## 7 自测3问

1. 为什么 L0 允许重叠、L1+ 不允许？
   <details><summary>答案</summary>L0 是 flush 直写架，重叠则 flush 快（append 即可）；L1+ 经 compaction 整理，不重叠则读时每层至多一本命中，读放大可控。</details>

2. 原子换图保证什么？CURRENT 是干嘛的？
   <details><summary>答案</summary>读者只见整张旧图或整张新图。CURRENT 是指针文件，永远指向有效 MANIFEST，恢复只信它。</details>

3. `smallest_seq/largest_seq` 有什么用？
   <details><summary>答案</summary>文件 seq 水位：快照判定、compaction 取舍、GC 旧版的重要输入（配合 txn 的 oldest-snapshot，见 MVCC 篇）。</details>

## 8 误区与扩展

- 误区 1：“Manifest 是增量日志”→ 纠正：本仓库是全量快照 + CURRENT 指针（注释原话 Simple + crash-safe），简单优先。
- 误区 2：“L0 书少就不用 compact”→ 纠正：L0 重叠读放大随书数线性涨，默认 4 本即触发整理。
- 误区 3：“范围比较要带 seq”→ 纠正：文件交叠只看 user key，seq 是版本判定不是范围判定。
- 下一步：读 `docs/05-Manifest-楼层管理员.md` → `.commit/ab92fea-consistency-pass.md` → `.commit/f74f507-security-hardening.md`。
