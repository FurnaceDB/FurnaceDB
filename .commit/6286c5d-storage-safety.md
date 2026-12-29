# 存储层的脏水边界：坏 blob 句柄、WAL 撕裂、SST 结构校验与向量键碰撞

> 提交：`6286c5d` —— 修复全量审计确认的 KV/向量安全问题：损坏 blob handle 被当 inline 字节、读取整份 blob 文件、不校验记录 seq；eager/lazy 迭代器对 `Merger::Ok(None)` 回退 base 与点读不一致；`RangeKeyStore::lookup` 忽略 UNSET/DEL；WAL `sync` 外部截断/未知类型处理；SST 结构校验与 builder 失败污染；BlockCache/FileCache 容量；`compare_encoded` 非全序；seek key 跳过 MAX_SEQ 非 SET 条目；解压 1GiB 放大；manifest `persist`/CURRENT；选项校验与 `Snapshot.closed` 可绕过；向量键 `/` 命名碰撞、`train` 非有限输入、SQ8 溢出。新增/补充测试后工作区 500 → **511**。

## 为什么做（审计发现的问题）

1. **Blob 句柄与记录**：`decode_blob_handle` 返回 `Option`，长度/CRC 损坏都变成 `None`，读取路径当作普通 inline 字节返回；`read_blob_record` 每次 `fs::read` 整个 blob 文件；`resolve_value_locked` 只校验 key 与 `value.len()`，不校验 `BlobRecord.seq`，同 key 同长度旧版本可被错误解析；`append_blob_record` 用 seek-end + write 无锁，并发追加可互相覆盖。
2. **合并/迭代语义**：`iterator.rs`/`lazy_iter.rs` 在 `merger.assemble(Some(base), merges)` 返回 `Ok(None)` 时回退 `base`，而点读返回 `NotFound`；同一份数据点读和扫描结果不同。`LazyIterOptions::default()` 的 `snapshot=0` 与 `IterOptions::default()` 最新快照语义不一致。
3. **区间键**：`RangeKeyStore::lookup` 只挑 SET，更新的 `UNSET`（同 suffix）或 `DEL`（整 range）无法删除旧 SET，`range_key_unset/delete` 持久化后形同无效。
4. **缓存**：`BlockCache::insert` 只检查 `value.len() > capacity`，忽略 key 长度且替换已有键时不重新检查容量；`FileCache::default()` 派生 `capacity=0`，实际最多只缓存 1 个 reader。
5. **内部键/seek**：`compare_encoded` 对两个坏键都返回 `Less`（不反对称）；skiplist/rbtree 的 `encode_user_seek` 用 `(MAX_SEQUENCE_NUM, Kind::SET)`，而 kind 降序使同 seq 的 MERGE/DEL 等排在 seek 前被跳过；`MemTable::get_chain` 有 1,048,576 次迭代静默截断；`entry_count` 在替换同一内部键时与实际 `len` 脱节。
6. **WAL**：`sync` 在 `buf.len()==synced_len` 时直接返回，不检测外部截断/缺文件，文档却承诺检测修复；`read_records` 对 `type>4` 先按长度跳过再做 CRC，能从损坏帧重同步并接受后续垃圾帧。
7. **SST/表读取**：`decode_block` 不校验 restart 偏移有序/指向 entry、也不校验键顺序；`TableBuilder::add` 先改状态再 `decode_internal_parts`，失败会留下半条畸形 entry；`parse_header` 忽略 filter 块尾随字节和 index value 尾随字节，不校验 index handle 范围；`decode_data_block` 不校验块尾键与 index `last_key`、块间首键顺序；`BlockIterator` 失效后 `key()/value()` 仍泄漏上一项。
8. **压缩/解压**：三个 codec 的 1 GiB 上限对小输入可放大到 1 GiB 分配，仍是明显内存 DoS。
9. **Manifest/配置**：`Version::persist` 直接 `std::fs::write`；`load_version` 忽略 `CURRENT`；`encode_into` CRC 覆盖整个 `dst`，追加到非空 buffer 后新片段自身 CRC 不成立；`Options::validate` 接受 0/顺序错误的 L0/FIFO 阈值；`Snapshot.closed` 是 pub，外部可设 true 跳过释放 hook 泄漏 pin。
10. **向量**：表/索引名中的 `/` 未转义导致 `centroids_key("a/b","c")==centroids_key("a","b/c")` 等元数据/postings 重叠；`train` 接受结构合法但含 NaN/Inf 的向量并产生非有限质心；`sq8_decode_view` 允许 `lo+span` 溢出 f32 为无穷。
11. 其他：`Batch::len()` 不含 `log_datas` 而 `is_empty()` 含；`chunk_bounds` 可产生重复边界导致空压缩块；`SEMICOLON_MERGER` 把 base/operand 内部逗号也改成分号。

## 方案是怎么选出来的

- **Blob 严格边界（不改变磁盘格式）**：新增 `decode_blob_handle_strict -> Result<Option<BlobHandle>>`：非 `BLOB_MAGIC` 前缀为 inline；以 magic 开头但长度不是 44 或 CRC 错返回 `Corruption`。保留旧 `decode_blob_handle -> Option` 兼容签名（内部读路径全部改用 strict）。`Chain` 增加 `base_seq`/`merge_seqs`，`ResolveFunc`/`ResolveFn` 增加 `SequenceNum` 参数，点读/扫描统一校验 `rec.key`、`rec.value.len()` 与 `rec.seq == expected_seq`。`read_blob_record` 改为按 offset 逐字段流式读取并增量算 CRC，不再整文件入内存；DB 未开 block cache 时走流式路径，开 cache 时保留按文件镜像缓存的既有语义。`append_blob_record` 用 O_APPEND + 进程内 `BLOB_APPEND_LOCK` 并 fsync。
- **合并语义统一**：eager/lazy 迭代器遇 `Merger::assemble` 返回 `Ok(None)` 一律隐藏该键（与 DB 点读 `finish_found(None) -> NotFound` 一致）；`LazyIterOptions` 手动实现 `Default`，`snapshot = MAX_SEQUENCE_NUM`。
- **RangeKey 遮蔽**：`lookup` 收集可见覆盖记录，按 seq 降序检查 SET；更高 seq 的 `DEL` 或同 suffix 的 `UNSET` 抑制旧 SET，返回第一个仍活跃的 SET。
- **缓存/计数/键序**：`BlockCache` 以 `key.len()+value.len()` 对正容量严格限容，超限替换会先移除旧项；保留零容量最多一条的既有特殊语义。`FileCache` 手写 `Default = new(0)`（即默认 32）。`Batch::len` 纳入 `log_datas`。`chunk_bounds` 跳过与上一界相同的切点并保证最后一个界不重复。`compare_encoded` 两个坏键按原始字节比较；`encode_user_seek` 用 `Kind(0xff)` 覆盖 MAX_SEQUENCE_NUM 上所有 kind；`MemTable::get_chain` 去掉固定迭代上限（seq 严格递减有界），`entry_count` 每次同步为 `count()`。`SEMICOLON_MERGER` 只替换连接分隔符，保留 base/operand 内部字节。
- **WAL 原子重写与严格停帧**：`sync` 先看元数据；无新字节且文件不存在/长度匹配时不创建不写；长度不符（即使无新字节）走同目录临时文件 + fsync + rename（并尝试 fsync 目录）。`read_records` 先验 CRC，CRC 合法但 `type > 4` 直接停止，不再跳过未知类型。
- **SST 结构闭合**：`decode_block` 校验 restart 数组严格递增、首项为 0、每项指向 entry 起点，校验 entry 键用 `compare_encoded_strict` 非降序；`TableBuilder::add` 先解码键并严格比较再改任何状态；`parse_header` 要求 filter 精确长度且 probes>0、index value 无尾随、index handle 在文件内；`decode_data_block` 校验块尾键等于 index `last_key`、块首键不小于上一 index 尾键；`BlockIterator::key/value` 先看 `valid_flag`。
- **解压上限收紧**：Snappy/LZ4/Zstd 的声明输出上限从 `1<<30` 降为 `64<<20`，保持各 codec 既有错误类型差异（Snappy `TooLarge`，LZ4/Zstd `Corruption`）。
- **Manifest/配置**：`Version::persist` 用 `write_atomic_file`（临时文件+fsync+rename+目录 fsync），`load_version` 必须先验证 `CURRENT=="MANIFEST\n"`，缺损 fail-closed；`encode_into` CRC 只覆盖本次追加片段。`Options::validate` 增加 L0/FIFO 非零与 `l0_compaction_threshold <= l0_stop_writes_threshold`；`Snapshot.closed` 改私有并加 `is_closed()`。更新了 4 个旧测试把 `l0_compaction_threshold=100` 配 `stop=200`。
- **向量**：`centroids_key`/`posting_family` 对 table/iname 做 `%`→`%25`、`/`→`%2F` 转义，普通名字字节不变（固定夹具兼容）；`train` 校验输入/输出质心有限；`sq8_decode_view` 校验 `lo+span` 不溢出 f32。
- **备选方案取舍**：
  - *给存储值加 tag/转义以彻底消除 44 字节用户值与 blob handle 的碰撞*：需要改 WAL/SST/Blob 格式与兼容层，本 PR 不做；先实现 magic 前缀损坏检测与严格 seq/key/len 校验，并在诚实声明保留“用户值恰好等于合法 handle”的残余碰撞。
  - *把 blob 记录 seq 放进 44 字节 handle*：破坏 44 字节格式/夹具；改为从内部键 `Chain` 携带 seq 并在读取 record 时比对。
  - *给 `MemTable::get/TableReader::get` 增加 configured merger 参数*：会改变公开签名且现有文档已说明它们是单层默认 merger 便捷包装；本 PR 只修 `Ok(None)` 隐藏语义在迭代器与 DB 点读间的一致性。
  - *`BlockCache` 容量 0 也拒绝一切插入*：与既有 Go 修复测试“零容量保留最新一条”冲突，保留该特殊语义并明确正容量按 key+value 限容。

## 关键机制与改动点

- `blob.rs`：`decode_blob_handle_strict`、O_APPEND+锁、流式 `read_blob_record`、新增严格/流式测试。
- `keys.rs` / `memtable.rs` / `table_reader.rs` / `iterator.rs` / `lazy_iter.rs` / `db/{read,write,db.rs,maintenance}.rs`：`Chain` seq 字段、Resolver seq 参数、`Ok(None)` 统一隐藏、`get_chain` 无截断、seek kind 0xff、BlockIterator 失效清空、外部迭代器严格 handle。
- `keyspan.rs`：UNSET/DEL 遮蔽 lookup；`compaction.rs`：防重复 chunk bounds 与测试；`merger.rs`：分号保留内部逗号；`batch.rs`：len 含 log_datas。
- `wal.rs`：原子修复重写、失败不创建空 WAL、未知类型 CRC 后停止；`sstable.rs` / `table_reader.rs`：结构与顺序校验；`options.rs`：校验补全与 Snapshot 封装；`manifest.rs`：原子 persist、CURRENT 校验、追加 CRC；`util.rs`/`filecache.rs`：缓存容量。
- `lz4.rs`/`snappy.rs`/`zstd.rs`：64 MiB 解码上限。
- `furnacedb-vec/src/index.rs`/`codec.rs`：名字转义、有限值校验、SQ8 溢出。
- 测试：新增/扩展 11 个回归（KV 160 → 161 总，Vec 24 含新断言；工作区 500 → 511）：WAL 无新字节修复与未知类型停帧、blob 流式/严格句柄/seq 校验、BlockCache 容量、eager/lazy `Ok(None)` 隐藏、BlockIterator 失效清空、TableBuilder 失败 add 不污染、RangeKey UNSET/DEL、chunk bounds、LazyIterOptions 默认最新、向量键转义与非有限/SQ8 溢出。

## 过程中抓到的 bug / 测试修正

1. **`sync` 修复误创建空 WAL**：初版每次都 `OpenOptions::create(true)`，导致 DB 轮转/flush 后留下空 `.log`，破坏 `stale_wal_replay_does_not_resurrect_merge_operands` 等 WAL 清理测试。改为先看 metadata：无新字节且文件不存在直接返回；只有确实需要修复才重写。
2. **`keys` 新增双坏键断言写反**（"short" < "tiny"），修正期望。
3. **memtable MAX_SEQ 测试同 seq 同时放 MERGE+SET**：同 seq 下 kind 降序使 MERGE 排在 SET 前，`get_hit` 返回 MERGE；改为分别测试 MERGE-only 与 DEL-only 条目，验证 seek 不再跳过它们。
4. **`LazyIterOptions::default` 测试复用了带预置数据的 helper**，读到预置键而非自己加入的键；改为直接构造 `LazyIterator::new`。
5. **clippy**：`redundant_guards`、`unnecessary_sort_by`、`while_let_loop`、`needless_question_mark` 全部修正。

## 验证矩阵

- `cargo fmt --all -- --check`
- `cargo clippy --workspace --all-targets -- -D warnings`
- `cargo test --workspace --quiet`：**511 passed / 0 failed**（debug；原有 500 + 11）
- 兼容性：`testdata/zigvec/*` SST/Manifest/WAL/vector 字节向量全部通过；普通名称的向量键字节不变。
- 文档同步：`docs/26` 存储安全护栏段、`.algorithms/{compression,hostile,wal-recovery,crc}.md`、`.data-structures/{blob,block-cache,merging-iterator,memtable,keyspan,internal-key,sstable,wal,manifest,vector-index}.md`、各 README/地图计数。

## 诚实声明

- **44 字节碰撞未彻底消除**：用户若写入一个恰好 44 字节且以 `BLOB_MAGIC` 开头且 CRC 合法的值，仍会被当成 blob 句柄；彻底修复需要值编码 tag/escape 与格式版本迁移，本 PR 仅让 magic 前缀损坏/截断/CRC 错 fail-closed，并校验 handle 内 seq/key/len。
- **指针/首字节翻转的 magic 损坏仍不可检测**：若 magic 本身某字节被翻转（不再以完整 magic 开头），严格分类会当 inline；没有外置 tag 时无法判定是损坏 handle 还是用户字节。
- **`ResolveFunc` 公开签名变化**：新增 `SequenceNum` 参数；workspace 内调用方与测试已同步，外部调用者需适配。`Snapshot.closed` 变为私有，改用 `is_closed()`。
- **解压上限 64 MiB 是经验值**：超过 64 MiB 解压输出的合法超大块/blob 会失败；需要更大单块可后续把上限与 `Options` 关联，本 PR 优先封堵小输入大分配 DoS（LZ4/Zstd 仍返回 `Corruption`、Snappy `TooLarge` 的既有错误差异保留）。
- **SST open 仍是惰性元数据校验**：`parse_header` 校验 footer/filter/index 结构与范围，但逐个数据块的 last_key/边界校验在块解码时进行；不预先全量解码所有数据块以免破坏懒读设计。`ensure_entries`/check_levels 会触发逐块校验。
- **`TableReader::get`/`MemTable::get` 仍固定默认 merger**：现有文档明确它们是单层便捷包装，DB 读取走配置 merger；仅迭代器/点读对 `Ok(None)` 的隐藏语义统一了。
- **`BlockCache` 零容量语义保留**：`capacity=0` 仍最多保留最新一条（既有 Go 兼容测试）；正容量严格按 key+value 限容。`get_cached_reader_locked` 仍用块缓存镜像整份 SST（既有设计），blob cache 开启时仍缓存整份 blob 文件镜像。
- **Blob 跨进程追加**：O_APPEND 保证单次 write 系统调用追加原子性，但仍无跨进程文件锁；`BLOB_APPEND_LOCK` 仅进程内串行化。并发跨进程追加同一 blob 文件不受支持。
- **未处理的其他审计项**：KV 大模块拆分（`table_reader/lazy_iter/iterator/util`）、WAL 损坏批次 replay 跳过策略、`TableReader`/`MemTable` 公开 helper 的 merger 配置注入、`RangeDelStore`/`RangeKeyStore` 线性排序优化、列锁/事务命名空间等留待后续聚焦 PR。
