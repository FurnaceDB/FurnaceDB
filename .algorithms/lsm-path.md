# LSM 读写全路径：城市大脑的一天（put/get/flush/恢复）

> 一句话：解决“写得快、读得对、 crash 不丢”——像城市前台接单→记账→上黑板→装订→找书；源码 `src/kv/db.zig`（2759 行，`DB.open/get/flush/checkLevels`），最早 commit `68f5aed`。
> 行号会漂移，一律以符号名为准。

## 1 生活比喻（故事化开场）

你是七层图书馆的前台馆员（`docs/00-总览-七层图书馆.md` 的延续）：

- 读者递纸条 `put("hello","world")`：你先撕小票（WAL），再抄小黑板（MemTable，有序索引默认跳表、可红黑树），立刻回“记下了！”。
- 黑板写满了（默认 4MB，测试 32KB）：你把黑板拍照装订成书，搬到 L0 暂存架——这叫 `flush`。
- L0 乱书太多（默认 4 本）：理架员 `compaction` 把书归并到 L1–L6 正式书架。
- 读者查书 `get("hello")`：你从黑板→L0→L1…从上往下找最新版，顺带把“合订本留言”（Merge 链）现场煮成一锅。

城市大脑 `DB` 就是这个前台：分配时间邮戳 `seq`、记账、查书、调度装订和理架。

## 2 为什么需要它（不做会怎样，对应 commit）

| 不做 | 后果 | 对应 commit |
|---|---|---|
| 只写内存不记 WAL | kill-9 就丢数据 | `68f5aed` 建 LSM 地基：WAL+MemTable+SSTable 三件套 |
| 黑板无限长 | 内存爆、重启回放太慢 | `flush`/`flushImmutables` 切不可变表再装订 |
| L0 无限堆 | 读要翻几百本书，越读越慢 | `e4c6e03` 引入 range compaction |
| 层间重叠没人查 | 读到旧版/丢版，静默错 | `b7ec730` 加 `checkLevels` 自检：L1+ 不许重叠 |

## 3 怎么做（步骤 + 图 + 代价表）

写路径 `put` 四步：

```
put(k,v) → [1 拿号 seq++] → [2 Batch 打包 kind=SET]
  → [3 WalWriter.addRecord + sync 落盘] → [4 MemTable.put 有序索引插入（默认跳表/可红黑树）]
  → 黑板满? → flushImmutables → flush → L0 新书
```

读路径 `get` 自顶向下：

```
get(k) → MemTable.getChain
  → L0 每本 TableReader.get（可重叠，全查取最新 seq）
  → L1..L6 每层至多一块（二分定位）
  → Merger.assemble 煮 Merge 链 → 返回
```

恢复三步（`DB.open` 重启时）：

```
1. 读 CURRENT/MANIFEST 建楼层图（manifest）
2. WAL 全偏移 sweep：readRecords 逐帧 CRC，坏帧截断丢尾
3. 重放有效 Batch → 重建 MemTable，重建 seq 水位
```

| 操作 | 复杂度 | 代价/放大 |
|---|---|---|
| MemTable 读写 | O(log n)（跳表期望/红黑树最坏） | 内存快，无 IO |
| flush | O(n) 顺序写 | 写放大 ~1，顺序 IO 最划算 |
| get 点查 | O(层数 × log 块数) | 读放大，随层数涨；Bloom/剪枝可降 |
| compaction | O(n log n) 归并 | 写放大大头，用并行/分级摊薄 |
| 恢复 | O(WAL 大小) | WAL 太大则重启慢，靠定期 flush 截断 |

## 4 源码实现（src/xx.zig 符号 + 行，以符号名为准）

- `src/kv/db.zig`：`DB.open`（约 222 行）、`DB.apply/applyWithOptions`、`DB.set/delete/merge` 系列、`DB.get`（约 881）、`DB.getAt`（约 909，快照读）、`DB.getCachedReader`（约 971）、`DB.flush`（约 1477）、`flushImmutables`（约 1483）、`DB.compact/compactUniversal`（约 1658/1676）、`compactLevelRange/compactLevelSubcompacted`（约 2104/2111）、`publishBuiltFiles`（约 1896）、`emitParallel`（约 1996）、`DB.checkLevels`（约 2384）、`buildChunkFiles`（约 55）。
- 协作件：`src/kv/memtable.zig:MemTable.put/getChain/get`、`src/kv/rbtree.zig:RBTree`（可选后端）、`src/kv/options.zig:memtable_backend`、`src/kv/wal.zig:WalWriter.addRecord/sync/readRecords`、`src/kv/sstable.zig:TableReader.get/getChain/ensureEntries`、`src/kv/manifest.zig:num_levels=7`、`src/kv/keys.zig:InternalKey/SequenceNum`、`src/kv/merger.zig:Merger.assemble`（读时才煮，compaction 从不煮）。
- 不变量：L0 可重叠，L1+ 层内不重叠有序；快照读只看 `seq ≤ snapshot`；行号漂移时以符号名检索为准。

## 5 在本仓库的演进（按时间，git show 核实）

- `68f5aed` first commit：LSM 地基三件套跑通。
- `e4c6e03` cover DeleteSized, range compaction…：补删除语义 + 区间压缩 + 缓存接线。
- `b7ec730` readonly side-effect guards, checkLevels self-check…：只读卫兵 + 楼层自检 + ingest 统计。
- `7a4bcbe` zig-0.16 style pass：穷举 kind、收窄错误、全 pub 文档。
- `870ba01` optimize…：堆表/统计缓存/文件剪枝/增量 WAL 追加。
- `538d059` modularize…：拆 `src/kv/options.zig`，DB 集成测试搬 `src/kv/db_test.zig`。
- `f74f507` security hardening…：quorum 修 + rangedel 重放 + fsync/原子 manifest。
- `c64527f` on-demand block reads…：懒打开 + scratch 环，读路径大改但全路径语义不变。

## 6 动手玩（3 个实验）

1. 全路径冒烟：
```sh
zig build
./zig-out/bin/furnacedb put /tmp/demo hello world
./zig-out/bin/furnacedb get /tmp/demo hello
./zig-out/bin/furnacedb scan /tmp/demo
```
预期：get 回 `world`。

2. flush 与层级自检：
```sh
zig test src/kv/db_test.zig
# 或在单测里调 DB.flush() 后调 DB.checkLevels()，看 CheckLevelsStats
./zig-out/bin/furnacedb verify /tmp/demo
```
预期：verify 退出 0，层级无重叠报错。

3. kill-9 恢复前缀断言（见 wal-recovery 篇）：
```sh
BIN=./zig-out/bin/furnacedb DIR=/tmp/crashdb ./scripts/crash-loop.sh 3
```
预期：每次 reopen 干净，无 partial batch。

## 7 自测 3 问（含答案）

1. 问：为什么写要先 WAL 再 MemTable？反过来行吗？
答：不行。WAL 是 crash 后的“小票存根”。先记账再上黑板，crash 后可重放；反过来 crash 会丢已确认写。

2. 问：`get` 为什么从上往下找？找到就停吗？
答：越上越新。L0 要全查（可重叠），L1+ 可二分剪枝；要比 `seq` 取最新可见版，不能见第一本就停，还要处理 Merge 链与快照可见性。

3. 问：`checkLevels` 查什么？
答：查楼层图不变量：L1+ 层内区间不重叠、有序；文件存在且引用合法。读到错版之前先自检报警。

## 8 误区与扩展（3 误解纠正 + 读什么）

- 误解“flush 就是 compaction”：错。flush 是黑板→L0（纵向装订），compaction 是 L0→下层归并（横向理架）。
- 误解“compaction 会合并 Merge 操作数”：错。本仓从不在 compaction 煮 Merge，只保留操作数原样，读时 `Merger.assemble` 才煮，保证可插拔 retroactive 生效。
- 误解“迭代器看到实时写入”：错。迭代器是拍照式快照，构造时定 `seq`，之后写入不可见。
- 读什么：`docs/07-DB-城市大脑.md`、`docs/05-Manifest-楼层管理员.md`、论文 LevelDB/RocksDB LSM、` .commit/68f5aed-lsm-foundation.md`、`docs/parallel-subcompaction.md`。
