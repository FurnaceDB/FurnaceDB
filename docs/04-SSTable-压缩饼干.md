# SSTable：压缩饼干与图书馆藏书

> 源码：`src/kv/sstable.zig:1-882`，块尾/脚注格式见文件头 `src/kv/sstable.zig:1-7`，
> 常量 `src/kv/sstable.zig:14-28`，读写 `verifyBlock` 在 `src/kv/sstable.zig:75-88`
> 学习目标：画出文件五段式、讲清前缀压缩/Bloom/CRC三招、会用TableBuilder。

## 开场：装订毕业纪念册

> 四年照片3000张，乱堆占满宿舍。班长这样做：按日期排好，相邻照片只记“和上一张
> 差哪几张”（前缀压缩）；封底贴“我班有/无xxx”（Bloom，出门前先看一眼，省得白跑）；
> 每页盖骑缝章（CRC），缺角立刻发现。装订后只读不改，改一字重印一本。
>
> 人话一句话：**SSTable是排好序、压扁了、带目录和防伪的只读书。**

## 生动比喻

SSTable 就是**装订好的藏书**：不可变、有序、带目录和防伪码。
MemTable 黑板写满 → 抄一遍排好序 → 装订成一本 SSTable 搬进书库。
一旦上架就**只读**，改一个字都是重印一本（compaction）。

## 文件长啥样？

```
┌─ data block ─┐┌─ data block ─┐  ... ┌─ filter ─┐┌─ index ─┐┌─ footer 40B ─┐
│ 前缀压缩条目  ││ 前缀压缩条目  │      │ Bloom 1KB ││每块目录 ││idx_off/len   │
│ +restarts    ││ +restarts    │      │ 7探针    ││         ││flt_off/len   │
│ +trailer 5B  ││ +trailer 5B  │      │+trailer  ││+trailer ││magic 8B      │
└──────────────┘└──────────────┘      └─────────┘└─────────┘└─────────────┘
trailer = 压缩类型(1B) ++ masked_crc32c(压缩后数据++类型)(4B)
footer  = index_off u64 ++ index_len u64 ++ filter_off u64 ++ filter_len u64 ++ magic u64
magic   = 0x5a47454c42424550 ("PPEBLEGZ"-ish, src/kv/sstable.zig:21, 自创格式!)
```

**三个压缩饼干技巧**：

1. **前缀压缩**：块内条目按序排，相邻 key 前缀相同的部分只存“和上一条相同几个字节”。
   `sharedPrefix`（`src/kv/sstable.zig:30-35`）算重叠，restarts 每 16 条（`restart_interval`）存一个完整 key 做跳表入口
   （准确说是块内二分索引的锚点，与 MemTable 的 skiplist 后端是两回事）。
2. **Bloom 过滤器**：1KB + 7 探针（`filter_bytes/filter_probes`）。`get` 前先问“这本书可能有这个 key 吗”，
   没有就跳过整本书 —— 读放大的守门员。
3. **CRC 防伪**：每块 5 字节 trailer，`verifyBlock` 解包时验货（`src/kv/sstable.zig:75-88`），
   坏了报 `error.Corruption`。压缩类型字节不对 → `UnsupportedCompression`。

> 注意：`Reader` 是**懒汉式**（lazy decode）—— 打开只解析 footer/filter/index
> （给点查留路），点查（`getChain`）经块索引二分、最多解两块进两槽 scratch，
> 全量扫描才走 `ensureEntries` 一次解完。只被 bloom 拒掉的表约等于没花钱。
> `BlockCache` 与 SST 数据块无关——它只装 blob 文件镜像（`blob-<num>` 键，
> 见 `src/kv/db.zig` 解析路径）；解码块缓存是下一步，不在这轮。

## 写书：TableBuilder

```zig
var b = try TableBuilder.init(gpa, 4096); // 或 initWithCompression(..., .snappy)
defer b.deinit();
try b.add(encKey, value); // 内部键编码 + 值, 必须有序!
const bytes = try b.finish(); // owned, 调用方落盘
defer gpa.free(bytes);
```

- `add` 要求**有序**（乱序是调用方 bug，compaction/ flush 保证排好）。
- 写满 `target_file_size`（默认 2MB，测试 16KB）就滚动成新文件 —— compaction 的多文件切分就靠这个。
- `finish` 后把 `bytes` 写盘 + 登记 `FileMeta`（smallest/largest/seq 范围）进 Manifest。

读书记忆口诀：**filter 说没有 → 肯定没有；说有 → 可能有，去 data 块翻**。

## 文件名人类学

`src/kv/filenames.zig`（69 行小文件）：`MANIFEST-xxx`、`000123.sst`、`BLOB-*.blob`、`*.log` 解析。
`DB.sstables()` 返回的 `SstableInfo`（`src/kv/options.zig:125-138`）就是靠它 + Manifest 拼出来的，
CLI `dump` 命令打印的 `L{d} #{d} entries=... [{s}..{s}]` 即此（`main.zig:156-170`）。

## 动手玩

```zig
var b = try TableBuilder.init(gpa, 256);
defer b.deinit();
// enc = "ext" ++ trailer(SET@1)
try b.add(enc, "ernal");
const bytes = try b.finish();
defer gpa.free(bytes);
// 落盘后 ingest 进 DB (main.zig:277-290 有完整示例)
```

## 记忆口诀 + 自测

> 口诀：**前缀省墨，布隆看门，CRC盖章，乱序不收。**
> 读书记三句：filter说没有→肯定没有；说有→可能有，去翻；CRC不过→书烂了，别读。

- [ ] restarts每16条存完整key干嘛？（答：块内二分索引的锚点，与 MemTable 的 skiplist 后端是两回事；不然要从头解到尾）
- [ ] 点查最多解几块？借用语义变了吗？（答：版本跨块时两块；没变——scratch 环借出、同步消费，和以前借 eager 条目同契约）
- [ ] 全量扫描还解全表吗？（答：解，`ensureEntries` 一次；扫描本来就要全量，不亏）
- [ ] add乱序会咋样？（答：调用方bug，flush/compaction保证有序）
