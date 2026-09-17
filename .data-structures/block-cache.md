# 块缓存与文件缓存：图书馆的热门书架

> 一句话：它们是“拿空间换磁盘 I/O”的两层速查架，像前台的热门书小推车，源码在 `src/kv/util.zig`（`BlockCache`）+ `src/kv/filecache.zig`（`FileCache`）+ `src/kv/db.zig`（`block_cache/blob cache` 接线），最早见 `68f5aed/e4c6e03`，成型见 `870ba01/c64527f`。（行号漂移，以符号名为准）

## 1 生活比喻

读者天天借《三体》，管理员学精了：把最火的 20 本复印一份放前台小推车（块缓存：key=(文件,偏移)的解码块），把整本借阅率最高的 32 本直接放手边（文件缓存：file_num→TableReader）。有人要书先摸推车：有就秒给（hit），没有才下仓库翻（miss，下盘解码），翻回来复印一份推车上。推车满了就扔最旧的（FIFO/clock 淘汰）。还有个诚实规矩：刚按需解出来的草稿块（scratch 环里的两块）**不**直接上架——草稿是过程量，上架的是干净拷贝；免得“手里草稿被蹭走改了，原书跟着脏”。

## 2 为什么需要它

不用会怎样？每次点查都走：open 文件→解 filter/index→解数据块→CRC→解压，一次 get 放大成多次磁盘读与解码，热点 key 也每次重算。两层缓存把“反复读”变成“读一次、享多次”。对应 commit：`68f5aed` 首版带 `src/kv/filecache.zig`（约 100 行）与 `util.BlockCache`；`e4c6e03` 接线 block/blob cache（`--stat: src/kv/db.zig 635 行`大改）；`870ba01` 加 blob cache + cached stats + close dirty tracking；`c64527f` 诚实声明“解码块（scratch）不缓存”，只缓存干净拷贝。

## 3 长什么样

```
get(key)：
 MemTable → [Bloom?] → FileCache(file_num→Reader) → BlockCache((file,off)→块) → 盘
   hit/miss 记到 Metrics(block_cache_hits/misses)
淘汰：FileCache FIFO（order 队列，capacity 默认 32）
      BlockCache FIFO-clock（clock_hand + used_bytes/capacity_bytes，默认 8MB）
```

| 缓存 | 键 | 值 | 淘汰 |
|---|---|---|---|
| `FileCache` | `file_num: u64` | `*TableReader`（owned） | FIFO，`order` 队头先出 |
| `BlockCache` | 调用方字符串（常为 `(file,offset)` 思路） | 解码块字节拷贝 | FIFO-clock，按 `key+value` 字节算 `used_bytes` |
| `blob cache` | blob handle | 大值内容 | 同 BlockCache 思想（`870ba01` 接入） |

复杂度：命中 O(1) 哈希；未命中 = 一次盘读 + 解码；空间有界（capacity 封顶，超大单值拒绝入缓存）。

## 4 源码实现

- `src/kv/util.zig: BlockCache`：`init/lookup/insert/remove`，`lookup` 命中 `hits+=1` 返借用切片，未中 `misses+=1`；`insert` 超大值直接拒收、按 `used_bytes` 驱逐、自带 map 索引修正；`remove` 精确一次 free（注释强调 kv.key 与 e.key 同一分配）。
- `src/kv/filecache.zig: FileCache`：`init(allocator, capacity)`（0→默认 32）、`lookup/insert/evict`，`insert` 超容 `orderedRemove(0)` 扔最旧并 `deinit` 旧 reader；`evict` 删文件时调。
- `src/kv/db.zig: block_cache/blob cache`：`DB{ block_cache: util.BlockCache, ... }`，`opts.block_cache_capacity`（默认 8MB，0 表禁用），`metrics.block_cache_hits/misses`，读路径 `lookup→miss→解码→insert`，删文件/compact 后 `remove`。
- `c64527f` 契约：`TableReader.scratch` 两槽环是过程草稿，不直接入缓存；入缓存的是干净拷贝（诚实声明，防悬垂/脏读）。
- 以符号名为准：搜 `BlockCache.lookup`、`FileCache.insert`、`block_cache_hits` 即到。

## 5 在本仓库的演进

- `68f5aed`：`src/kv/filecache.zig` + `util.BlockCache` 出生，DB 侧简单接线。
- `e4c6e03` wire block and blob caches：`src/kv/db.zig` 大改，读路径正式走缓存，`src/kv/util.zig | 30 +++` 补基础件。
- `870ba01`：blob cache 接入 + cached table stats（少解码）+ close dirty tracking（脏关跟踪），`src/kv/db.zig 182 行`重排。
- `c8c1320`：修迭代器 use-after-free（缓存驱逐致悬垂）——缓存“借出切片”的代价，修法是 dupe 断悬垂（详见合并迭代器篇）。
- `c64527f`：按需读后重申“解码块（scratch）不缓存”，缓存只收干净拷贝；`src/kv/db.zig 61 行`配合 lazy open。
- `9130462` audit：修 prune 误删（剪枝与缓存/迭代器交互），`src/kv/db.zig 13 行`。

## 6 动手玩

实验 1——命中计数器：

```sh
zig test src/root.zig --test-filter "block_cache"
```

或看 `src/kv/db_test.zig` 中 `block_cache_hits>=1, misses>=1` 的断言；同一 key 读两次，看 hits 涨。

实验 2——关缓存对比（`docs/17 Lab3` 风格）：

```zig
// Options{ .block_cache_capacity = 0 } vs 默认 8MB
// 同一 workload 跑两遍，对比 sst_reads 与耗时
```

实验 3——驱逐：`FileCache.init(gpa, 2)`，insert 3 个 file_num，看最旧的是否被 `orderedRemove` 掉；`evict` 后 `lookup` 是否为 null。

## 7 自测3问

1. `(file,offset)` 做缓存键有什么取舍？
   <details><summary>答案</summary>优点：精确定位到块，compaction 换文件即天然失效；缺点：文件号复用/删除后必须显式 remove，否则 stale。value 用拷贝而非引用，防底层释放后悬垂。</details>

2. 为什么 scratch 解码块不直接入缓存？
   <details><summary>答案</summary>scratch 是复用的过程草稿（两槽环），下一查就覆盖。入缓存必须 dupe 干净拷贝，否则缓存拿到的是“会被改写的借用”。</details>

3. 缓存能保证读到最新吗？靠什么？
   <details><summary>答案</summary>能。LSM 文件 immutable + 版本链按 seq 判定新旧；文件删除/compaction 后调 remove/evict 失效。缓存只加速，不改变可见性语义。</details>

## 8 误区与扩展

- 误区 1：“缓存越大一定越好”→ 纠正：超大单值拒绝入缓存；内存有限时 FIFO 也会抖动，看 `hits/misses` 调参。
- 误区 2：“命中即最新”→ 纠正：新旧由 seq/snapshot 判定，缓存只存“某版本解码结果”，删文件必须失效。
- 误区 3：“文件缓存≈块缓存”→ 纠正：文件缓存省 open+解析（粗），块缓存省解码+解压（细），两层叠加。
- 下一步：读 `docs/11-边角关键`（缓存节）→ `.commit/870ba01-perf-caches-pruning.md` → `.commit/c8c1320-iterator-use-after-free.md` 看悬垂修法。
