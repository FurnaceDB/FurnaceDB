# 把“每次点查重新解压一页”改成共享活页夹：有界解码块缓存、reader 池与孤儿清理

> 提交：`c2eccf0` —— `crates/furnacedb-kv/src/table_reader.rs` 新增
> `DecodedBlockCache`、`TableReaderInner.decoded_cache: Option<(DecodedBlockCache, u64)>`、
> `TableReader::open_file_cached`、`decode_data_block` 双层查缓存与
> `BlockIterator.block: Option<Arc<DecodedBlock>>`；`crates/furnacedb-kv/src/db.rs`
> 新增 `DbInner.decoded_block_cache`、`DB::get_many/get_many_at`、启动孤儿清理
> `cleanup_orphan_staged_files`，并把点查/迭代器 reader 与解码缓存接线；新增
> 2 个 table_reader 测试 + 3 个 db 测试（其中 `db_get_many_*` 为 e0f1aaa 提供原子批量 API）。

## 为什么做

上一轮 PR #6 把文件背衬 reader 的 `seek+read_exact` 换成了位置读
`read_at`/`seek_read`，但读路径仍有三处明显浪费：

1. **每个 DB 点查都先把整张 SST 读进内存**：`get_cached_reader_locked` 先用
   `fs::read` 读完整文件、塞进 `BlockCache`（键 `sst-{n}`），再用
   `TableReader::open(data)` 建内存 reader。大表只为查一个块也要占整表内存，
   而且 `BlockCache` 预算被整表镜像吃掉；这并不是“有界解码块缓存”。
2. **解码结果用完即弃**：`BlockIterator` / `get_chain` 每次 `decode_data_block`
   都重新读文件、验 CRC、解压、解前缀压缩；热点 key 反复点查或 SQL 回表每行
   一次 `get` 时，同块反复解码。
3. **迭代器绕开 reader 池**：`open_file_table_for_iter_locked` 直接
   `TableReader::open_file`，每次 `new_iter` 都给每张相关表新开 fd 并重新解析
   footer/filter/index；表和迭代器一多，fd 与打开成本都上涨。
4. **崩溃可能留下孤儿暂存 SST**：flush/compaction 先在 manifest `next_file`
   之上分配 `<n>.sst` 并落盘，成功后才换 manifest。中途被 kill 时，编号
   `>= next_file` 且不在 Version 里的文件永远不会被引用，也不会自动消失；
   `MANIFEST.tmp` 也可能残留。

同时，`DB::get_many` 批量读与启动清理也属于这次“读路径/自愈”改造的一部分，
供 SQL/事务批量回表使用（SQL 改动见 `e0f1aaa` 的设计手记）。

## 方案是怎么选出来的

1. **继续缓存整张 SST 文件镜像（弃）** —— 省实现，但每张热点表都复制整文件，
   大表点查内存与读放大明显；且每次 `decode_data_block` 仍重复解压/CRC。
2. **每个 `TableReader` 各自带一个小 LRU（弃作主方案）** —— reader 池/重开/
   多个表 reader 之间缓存不共享；同一文件重开或 SQL 批量回表时命中率低，
   也无法集中按表号失效。
3. **按 `(file_num, block_idx)` 共享、容量按字节计的解码块缓存（采用）** ——
   `Arc<DecodedBlock>` 让命中只克隆指针；缓存键天然与不可变 SST 绑定；容量
   `block_cache_capacity` 有界，`evict_caches_locked(file_num)` 能整表失效；
   `TableReader` 是 `Arc` 克隆，共享缓存句柄后所有克隆/重开 reader 共用同一池。
4. **缓存锁内做 I/O 或解码（弃）** —— 会把不同块/不同表读串行化，重演旧
   `Mutex<File>` 问题；采用锁只保护哈希表/队列，查未中后锁外位置读 + CRC +
   解压 + 解码，再短暂加锁插入。并发下同块可能被解两次，最终只留一份。
5. **缓存所有解码块不限量 / 淘汰时 O(n) 重排 HashMap（弃）** —— 无界内存风险；
   `VecDeque<(key, generation)>` 的 FIFO 队列配合 generation 过滤陈旧项，均摊
   O(1) 淘汰，`invalidate_file` 只做一次按文件收集删除。
6. **不给缓存处理 0 容量（弃）** —— `DecodedBlockCache::new(0)` 直接关闭
   lookup/insert 且不计 hit/miss，语义清晰；与 `BlockCache::new(0)` 的历史
   “保底最多一条”测试语义分开，不混用。
7. **把所有非 live 的 `.sst` 都删掉（弃）** —— 太激进，可能删掉用户放在目录
   里的非版本文件；只在非只读 open 时删除编号 `>= manifest next_file` 且不在
   Version 的数值命名 `.sst`（崩溃暂存文件必满足此条件），外加 `MANIFEST.tmp`。
   `read_only` 打开绝不改动目录。

## 关键机制

- **`DecodedBlockCache`（`table_reader.rs`）**
  - 字段：`capacity_bytes`、`used_bytes`、`next_generation`、
    `map: HashMap<(u64, usize), CachedDecodedBlock>`、
    `order: VecDeque<((u64, usize), u64)>`、`hits/misses`。
  - `decoded_block_size` 按 keys/values 字节 + 每项 24B + 容器 32B 粗估；单块
    超过总预算时仍正常解码返回，但不入缓存。
  - `lookup` 命中克隆 `Arc<DecodedBlock>` 并 `hits++`；未中 `misses++`；
    `capacity=0` 时直接 `None` 且不计数。
  - `insert` 已存在同键则不覆盖（块不可变）；否则循环从队头弹出，只有
    generation 匹配的条目才真正移除并扣 `used_bytes`；`invalidate_file` 收集
    该文件全部键删除；`clear` 清空条目保留累计计数。
- **`TableReader` 接线**
  - `TableReaderInner` 增加 `decoded_cache: Option<(DecodedBlockCache, u64)>`；
    `open_table_reader_handle` 多收该参数，内存 reader/普通 `open_table_reader_file`
    传 `None`；`TableReader::open_file_cached(path, file_num, cache)` 供 DB 使用。
  - `reopen()` 在按路径重开或 Linux `/proc/self/fd/<fd>` 回退时都保留同一
    `(cache, file_num)`，被快照钉住的迭代器克隆仍可命中/写入共享缓存。
  - `decode_data_block` 先检查块号范围并查缓存，未中才调用
    `decode_data_block_uncached`（位置读/内存切片 → `verify_block` → `decode_block`），
    成功后插入并返回 `Arc<DecodedBlock>`。坏块、CRC 错、越界错误永不入缓存。
  - `BlockIterator.block` 改为 `Option<Arc<DecodedBlock>>`；`ensure_entries` 逐块
    走同一缓存路径再克隆键值进 `EntriesState`。
- **DB reader 池与缓存接线（`db.rs`）**
  - `DbInner` 新增 `decoded_block_cache: DecodedBlockCache`；
    `get_cached_reader_locked` 命中 `FileCache` 则返回共享 `Arc`，未中则
    `TableReader::open_file_cached(&sst_path, file_num, cache.clone())` 打开
    文件背衬 reader 并插入 `FileCache`；不再 `fs::read` 整表镜像进 `BlockCache`。
  - `open_file_table_for_iter_locked` 改为 `get_cached_reader_locked(...).as_ref().clone()`；
    `build_lazy_iter_locked`、`gc_blobs_locked`、`checkpoint_locked`、
    `check_levels_locked`、`sstables_locked` 都复用池化句柄。
  - `evict_caches_locked(file_num)` 同时 `file_cache.evict` 与
    `decoded_block_cache.invalidate_file`；`free_resources_locked` 调用
    `decoded_block_cache.clear()`；`block_cache` 仅留给 Blob 原始镜像。
  - `get_metrics_locked` 把 `decoded_block_cache.hits()/misses()` 加到
    `Metrics::block_cache_hits/misses`（Blob `BlockCache` 自身命中仍计原字段），
    保持既有 `db_block_cache_repeat_reads` 观测口径同时覆盖两类块缓存。
- **批量读取 API**：`DB::get_many(&self, keys: &[Vec<u8>])` 与
  `get_many_at(keys, snapshot)` 在一次 DB 锁内保持同一最新/指定快照，逐 key
  调用 `get_at_locked`，返回与输入等长、顺序一致、逐项独立的 `Result`。
- **孤儿暂存清理**：`cleanup_orphan_staged_files(dirname, manifest_next_file, version)`
  在 `DB::open` 读到 existing manifest 后、且 `!opts.read_only` 时执行；收集
  Version 的 live file_num，遍历目录：删除 `MANIFEST.tmp`；删除文件名形如
  纯数字 `.sst` 且 `num >= manifest_next_file && !live.contains(num)` 的文件。
  非法/非数字文件名、更低编号文件、live 文件都不动；删除失败忽略，避免无关
  文件阻塞启动。
- **测试**
  - `decoded_block_cache_shared_bounded_and_invalidated`：0 容量关闭、跨 reader
    共享命中、miss 不重计、按文件失效保留统计、字节预算封顶。
  - `decoded_block_cache_concurrent_readers_are_consistent`：4 线程共享同一
    cached reader 并发点查/版本链/缺失 key。
  - `db_get_many_preserves_order_errors_and_snapshot`：顺序、重复 key、缺失错误、
    快照隔离与关闭后错误映射。
  - `iter_reuses_reader_pool_and_shared_block_cache`：第二次建惰性迭代器命中
    FileCache，重复点查同时出现解码块 hit/miss。
  - `open_cleans_orphan_staged_ssts_and_manifest_tmp`：只读打开不删、写入打开
    删除 `900000001.sst` 与 `MANIFEST.tmp`，保留低编号 `1.sst`、非数字
    `keep.sst` 与 live SST。

## 过程中抓到的 bug / 边界

- **`lookup` 借用冲突**：`if let Some(entry) = inner.map.get(&key) { inner.hits += 1; ... }`
  会在 `entry` 借用期间可变借 `inner`；改为先克隆 `Arc` 再改计数，仍未复制块内容。
- **`ensure_entries` 的 Arc 消费**：原先 `blk.keys.into_iter()` 移动 `DecodedBlock`；
  改为借用迭代并克隆键值入 `EntriesState`，避免为了全表统计额外克隆整个块。
- **零容量语义分叉**：`BlockCache::new(0)` 保留既有“最多 1 条”语义；
  `DecodedBlockCache::new(0)` 选择彻底关闭且不制造假 miss 计数，避免与旧指标
  测试和 DB `block_cache_capacity == 0` 语义混淆。
- **生成式队列陈旧项**：`invalidate_file` 不从 `VecDeque` 中间删除，靠
  generation 校验跳过陈旧项，防止误删之后重新插入的同键新块。
- **启动清理边界**：只在 `!read_only && existing.is_some()` 时清理；`error_if_exists`
  检查在清理前返回 `AlreadyExists`，不会偷偷改目录；清理仅删除 `>= next_file`
  的数值 `.sst`，不碰低编号/非数字/仍被 Version 引用的文件。

## 验证矩阵

- `cargo fmt --all -- --check`（通过）
- `cargo clippy --workspace --all-targets --all-features --offline`（0 警告）
- `RUSTDOCFLAGS="-D warnings" cargo doc --workspace --no-deps --offline`（通过）
- `cargo test --workspace --offline` 与 `--release`：**447 passed、0 failed、0 ignored**
- `FURNACE_SEED=1..6 cargo test --workspace --offline`：各 **447/447**
- `BIN=./target/release/furnacedb ./scripts/crash-loop.sh 10`：10/10
- 跨语言互操作脚本：DB / SQL / SQ8 向量索引 / checkpoint / 四种压缩全部通过
- 文档相对 `.md` 链接审计：docs / .algorithms / .data-structures / README 0 死链

## 诚实声明

- `block_cache_capacity` 同时作为解码块缓存与 Blob 原始镜像 `BlockCache` 的
  各自字节上限；两者同时活跃时总缓存内存上限约接近两份预算之和（各自仍有界），
  没有把两个池合并成一个统一预算。
- 缓存满时按 FIFO 队列淘汰，不按真实热点/LRU 权重；同一块并发未中时可能被
  解码两次再首次插入。解码在锁外，热点块首次访问仍有位置读/CRC/解压成本。
- 压缩扫描 `scan_compaction_survivors` 仍直接 `TableReader::open_file`
  （未接入 `DecodedBlockCache`/`FileCache` 池），输入很多时仍会同时持有多个
  fd；本次池化覆盖点查、懒迭代器、统计/检查/GC/checkpoint 路径。
- 孤儿清理只针对编号 `>= manifest next_file` 的数值 `.sst` 与 `MANIFEST.tmp`；
  低编号但未被 Version 引用的文件不主动删除，清理失败也忽略以保证启动可用。
- 文件格式、SQL/向量键编码、WAL/Manifest 字节、Raft 协议均未改变；无
  `unsafe`、无新第三方依赖。
