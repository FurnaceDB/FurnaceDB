# 花小钱办大事：六处省 CPU、省 I/O、省栈一起动手

> 提交：`870ba01` —— `src/db.zig`（182行）、`src/blob.zig`、`src/wal.zig`、`src/sstable.zig`、`src/snappy.zig`、`src/lz4.zig`。
> 对应需求：首轮性能与资源短板集中收敛——栈溢出、重复统计、全量迭代、blob 重读、WAL 全量重写、干净 close 空转。

## 为什么做

基座正确但大手大脚：snappy/lz4 的哈希表（32KB/144KB）直接放栈上，fiber 小栈一压就爆；`TableReader.stats()` 每次扫全表算字节，`sstables()` 调一次 O(n) 一次；迭代器不管 bounds 先把所有表全打开；blob 每次 `resolveValue` 都重读整个文件；WAL 每次 sync 全量覆写；干净库 close 还要重写 manifest。不做的话，大表一多就栈溢出，小迭代一跑就全库 I/O，WAL 越长写放大越狠。

## 方案是怎么选出来的

1. **加栈/调大 fiber 栈（毙）**——144KB 的表人人加栈，多少栈都不够分。一句话：让数据结构减肥，别让所有线程增肥。
2. **`stats` 加外部缓存 map（毙）**——还要管失效与一致性，不如 parse 时一次算好存表里。一句话：现成的一次遍历不用，非要再维护一张表。
3. **迭代器保持全量打开、靠上层过滤（毙）**——open 本身就有 I/O 与拷贝，滤得再快也白花了。一句话：进门就花钱，出来再报销等于没省。
4. **采用堆表+表内缓存+构造期剪枝+镜像缓存+尾追加+脏位**：编解码表堆分配，stats 在 parse 期累加，迭代按 span 在构造期跳文件，blob 整镜像进块缓存，WAL 只写 `synced_len` 之后，close 看 `dirty` 再动手。

## 关键机制

比喻：以前是“每次做饭都现买菜、现数米、把全仓库翻一遍”；现在是“菜谱贴墙上（缓存 stats）、买菜先看单子（剪枝）、剩菜放冰箱（blob 镜像）、账本只记新增（WAL 尾写）、没动过锅就不刷（dirty）”，而编解码的大案板终于从肩上卸下来放地上了（堆上）。

代码位置（当前 HEAD 近似行）：

- 堆表：`src/snappy.zig:98` 处 32KB 表 `alloc`，`src/lz4.zig:45` 处双表 ~144KB 堆分配，用完即 free。
- 缓存 stats：`src/sstable.zig:456` 的 `cached_data_bytes/smallest/largest`，`src/sstable.zig:603` 在 parse 期累加，`src/sstable.zig:879` 的 `stats()` 降为 O(1) 直接返回。
- 剪枝：`src/db.zig:1096` 的 `fileRelevantForIter` 按 lower/upper/prefix 判交集（prefix 走 `PrefixFilter`），`src/db.zig:1155`/`src/db.zig:1206` 处两条迭代构造路径先剪后开，且改走 `getCachedReader` 不再自建 reader。
- blob：`src/blob.zig:116` 拆出 `readRecordFromData`，`src/db.zig:1065` 处 `resolveFromBlobImage` 从 `blob-{n}` 镜像解析，`gcBlobs` 删文件时同步 `remove` 该键。
- 增量：`src/wal.zig:29` 的 `synced_len`，`src/wal.zig:100` 处已同步直接返回，否则 `writePositionalAll` 只写尾巴，磁盘 size 对不上则全量重写兜底；`src/blob.zig` 的 `appendRecord` 同理先编码再 `writePositionalAll`，告别读改写。
- 脏位：`src/db.zig:192` 的 `dirty` 在 apply/rotate/compact/GC/ingest 处立旗，`src/db.zig:410` 的 `close` 仅当 `!read_only and dirty` 才三件套落盘；checkpoint 也改从缓存拷表，无需重读。

## 过程中抓到的 bug

本提交信息未明示具体 bug，推断为主：按形状最可能的是 fiber 栈溢出（大数组放栈上在 `Io.Group` 线程池里必爆，所以注释特意写“too large for (fiber) stacks”）、`stats` 重复解码导致 `sstables()` 越跑越慢、以及 WAL 全量重写在中途崩溃留下半截文件的风险（所以尾写加了 `st.size != synced_len` 全量兜底）。但 diff 没给复现堆栈与火焰图，以上是动机反推，不当实录。

## 验证矩阵

- 新增三证据：`wal incremental sync appends tails`（第二次 sync 恰为尾巴长度、无新记录时 no-op、重读两条全对）、`db bounded iter over flushed tables`（`lower=m` 只见 m/n，`lower=z` 为空）、`sstable build/read` 内加 stats 断言（4 条、首尾 a/d、data_bytes>0）。
- 存量回归：迭代改走缓存+剪枝后，既有迭代/快照/GC 用例须全绿，否则剪枝就是误杀；blob 镜像命中由 `block_cache_hits` 可观测。
- 本提交信息未明示性能数字与双工具链，推断无 benchmark 对比，只有正确性单测；栈溢出是否真灭需在 fiber 并发下复测。

## 诚实声明

- 块缓存的仍是原始表字节与 blob 整镜像，不是解码块；热点 key 重复点查仍重复解块，大 blob 会挤占 SST 缓存份额。
- 剪枝是快照无关的 span 判断，正确但保守；前缀过滤依赖 `TableProperties` 的首尾，极端 comparer 下可能退化为全开。
- WAL 尾写依赖 `stat.size == synced_len` 的假设，外部截断会退化为全量重写；`dirty` 只省 clean-close 的空转，不改变崩溃语义。
- bug 与收益数字多为推断：提交信息无火焰图、无 QPS，本篇不编造“提升 X%”。
