# 给指纹分堆的图书馆：IVF 向量索引

> 一句话：它把 embedding 存成规范字节，用确定性 k-means++ 训练质心，把每行放进最近的 posting 堆，查询只翻 `nprobe` 个堆再交回原 SQL 管线排序过滤；Rust 源码在 `crates/furnacedb-vec/src/codec.rs`（编码/距离/SQ8）、`crates/furnacedb-vec/src/index.rs`（键布局/训练/分配/质心像）、`crates/furnacedb-sql/src/{value,vec_glue,exec,select}.rs`（SQL 类型、DDL、维护、规划器、EXPLAIN），行号漂移，以符号名为准。

## 1 生活比喻

以前找书靠门牌号（主键）和目录卡（二级索引），精确但只认字面相等。现在读者举着一张照片问“有气质相近的书吗”：embedding 就是照片的数字指纹（例如 1536 个 float，规范成 `dims u16 LE ++ f32 LE` 字节）。新部门先把全馆指纹按气质分进 `LISTS` 个堆——训练出每堆的质心（centroid），训练用固定种子的 SplitMix64 做 k-means++ 初始化与至多 25 轮 Lloyd 迭代，因此同样数据同样参数总有同样质心；空表也能建索引，得到确定性伪质心。

查询时先量查询指纹到各质心的距离，只选最近的 `NPROBE` 个堆（`nearest_lists`）；NULL 向量行没有距离但有专门保留堆 `NULL_LIST = u32::MAX`，查询总是连同 NULL 堆一起扫。每个堆里的 posting 只是“行指针”（值是完整 rowkey），取回后可回表得到整行；随后 WHERE、ORDER BY、GROUP BY、DISTINCT、LIMIT 仍由原 SQL 管线重新跑一遍。人话总结：**索引只负责缩小候选集，不负责最终排序；翻少了可能漏召回，但不会把翻到的结果排错。**

## 2 为什么需要它

精确 KNN 要对全表每个向量求距再排序：`ORDER BY l2_distance(emb, '[..]') LIMIT k` 在数据量大时线性爬走。IVF（Inverted File）把向量空间先粗分堆，查询只扫少量堆，把距离计算从 O(n × dims) 降到 O(lists × dims + candidates × dims)，其中候选数通常远小于 n。

工程上有三道硬约束：

- **字节就是契约**：所有存储向量、查询字面量、索引 payload 都使用同一规范字节，编码与解码不得依赖内存对齐（`Decoded::at` 用字节拼 f32，避免未对齐 reinterpret 的 panic）；只允许有限 float，NaN/Inf 在解析与编码时都拒绝。
- **确定性**：训练种子固定 `TRAIN_SEED = 0x5645_4354_4F52_4156`，分裂/选堆平局规则明确，跨进程同数据同参数结果稳定。
- **正确性优先**：SQL planner 只有在完全满足形状时才走 IVF，其余情况回退精确路径；IVF 只做候选窄化，`nprobe == lists` 时结果与精确 KNN 逐行一致（有单测钉死）。

## 3 长什么样

```text
规范向量字节：dims u16 LE ++ dims × f32 LE        （MAX_DIMS = 4096，单向量 ≤ 16KiB）
距离：l2_sq（平方欧氏，省 sqrt）；cosine = 1 - dot/(||a|| ||b||)（零范数 ZeroNorm）；
      neg_inner = -dot（三者统一 ORDER BY ASC，越小越相似）

IVF 键布局（前缀 \x00__vec__/ 与 SQL/SST 普通键空间隔离）：
  c/<table>/<index>                               质心像：
      nlists uvarint ++ dims u16 LE ++ quant u8 ++ payload
      quant=0(None)：nlists × dims × f32 LE；quant=1(SQ8)：每行 10B头( dims u16, lo f32, span f32 ) + dims×(u8 code)
  p/<table>/<index>/<list BE u32>/<pkenc>         posting → 完整 rowkey 字节
  list = u32::MAX (NULL_LIST)                     SQL NULL 向量行的保留堆

查询执行：
  查询向量 ──► nearest_lists(metric, centroids, q, nprobe) ──► nprobe 个 list + NULL_LIST
       ──► posting_prefix 前缀扫 ──► s_get(rowkey) 回表 ──► WHERE/ORDER BY/DISTINCT/LIMIT 原管线重跑
```

| 部位 / 符号 | 语义与布局 | 错误 / 边界 |
|---|---|---|
| `encode/decode_view/Decoded::at/decode` | 规范字节编解码 | 非法 dims/长度 → `Corruption`；编码/文本解析拒 NaN/Inf → `NonFinite`/`BadVector` |
| `Metric::{L2,Cosine,InnerProduct}` | 三种距离、SQL 函数名 `l2_distance/cosine_distance/inner_product` | `parse_metric` 大小写不敏感；cosine 零范数 SQL 距离报 `ZeroNorm` |
| `Quant::{None,SQ8}` + `sq8_encode/sq8_decode_view` | 质心行量化/反量化 | SQ8 头 `dims u16 + lo f32 + span f32`；span 必须有限且 ≥0 |
| `centroids_key/posting_family/posting_prefix/posting_key` | 四层键构造，返回 owned `Vec<u8>` | 列表号用大端 u32 保证字节序即数字序 |
| `encode_centroids/decode_centroids` | 质心像编解码 | 与目录 `expect_dims/expect_lists/expect_quant` 交叉校验，分歧即 `Corruption` |
| `train(metric, dims, vecs, lists)` | 确定性训练 | `lists=0` 或 `> MAX_LISTS(4096)` → `BadVectorIndex`；空输入返回伪质心 |
| `assign/nearest_lists` | 单向量分堆 / 取最近 nprobe 个堆 | 空质心列表 `Corruption`；维度不符 `DimensionMismatch`；平局取较小下标 |
| `build_vector_posting`（SQL） | 由行生成 posting：NULL → `NULL_LIST`，否则 `assign` | 行缺失/维度不符/质心坏 → `Corruption`/`DimensionMismatch` |
| `exec_create_vector_index/exec_reindex` | DDL 训练/重训并原子替换 | 仅单向量列；`lists 1..=4096`；`nprobe 1..=lists`；普通索引 REINDEX 报 `NotAVectorIndex` |

不变量：每条可见行在其向量索引里恰好有一条 posting（NULL 行在 `NULL_LIST`）；posting 的值是完整 rowkey，若回表 `s_get(rowkey)` 缺失则视为 `Corruption`；质心像自描述 `quant` 且必须与目录 `VectorDef.quant` 一致；IVF 查询结果必须与“对相同候选做原管线过滤排序”一致，近似只影响召回。

## 4 源码实现

- **编解码与距离**（`crates/furnacedb-vec/src/codec.rs:encode/decode_view/decode/Decoded/Metric/Quant/sq8_encode/sq8_decode_view`）：`encode(data: &[f32]) -> Result<Vec<u8>>` 检查 `1..=MAX_DIMS` 与有限性，写 `dims u16 LE` 与每个 `f32::to_bits().to_le_bytes()`；`decode_view` 只做结构与长度校验，允许结构合法但含任意 NaN 位模式（与 Go/Zig 参考实现一致），`Decoded::at` 越界返回 `0.0` 而不 panic；`parse_text` 严格解析 `"[1, 2.5]"`，尾随垃圾/空元素/非有限值拒绝，`expect_dims` 不符返回 `DimensionMismatch`；`l2_sq` 用 f64 累加返回平方距离，`cosine` 零范数返回 `Error::ZeroNorm`，`neg_inner` 返回负内积；`sq8_encode` 每行计算 min/span 并把值线性映射到 `0..=255`，`sq8_decode_view` 校验长度 `10+dims`、有限 `lo/span`、`span>=0` 且 `lo+span` 不溢出 f32 为无穷，并按与参考实现一致的 float32 分步反量化。
- **键与质心像**（`crates/furnacedb-vec/src/index.rs:VEC_PFX/NULL_LIST/TRAIN_SEED/MAX_LISTS/centroids_key/posting_family/posting_prefix/posting_key/encode_centroids/decode_centroids`）：`centroids_key(table,iname)` = `\x00__vec__/c/<esc(table)>/<esc(iname)>`；`posting_family` = `\x00__vec__/p/<esc(table)>/<esc(iname)>/`（`%`→`%25`、`/`→`%2F` 转义，普通名字保持旧字节，`6286c5d` 起避免含 `/` 的表/索引名碰撞）；`posting_prefix` 追加 `list.to_be_bytes()` 与 `/`，`posting_key` 再追加 `pkenc`，返回新 `Vec` 不借用调用方切片。`encode_centroids(dims, centroids, quant)` 写 `nlists uvarint ++ dims u16 LE ++ quant u8 ++ payload`；`decode_centroids(buf, expect_dims, expect_lists, expect_quant)` 用带溢出保护的 uvarint（最多 5 字节）读取数量，校验与目录三项一致，再按 `quant` 预先算精确字节长度上界后解码（SQ8 行大小 `10+dims`），任何截断/多尾/坏 tag 返回 `Error::Corruption`，不产生巨型分配。
- **训练与分配**（`index.rs:SplitMix64/train/assign/nearest_lists`）：`SplitMix64` 提供确定性 `next()` 与 `unit()`；`train` 先把输入全部解码为 `Vec<Vec<f32>>`、校验 dims 与每个分量有限（NaN/Inf 返回 `NonFinite`，防止污染质心），空输入按 metric 生成 unit-ish 或 uniform(-1,1) 伪质心；非空时 k-means++ 首点用 `rng.next() % rows.len()`，后续按平方距离加权抽样（重复种子用首维 `+1e-3` 扰动），Lloyd 迭代最多 25 轮、中心不变早停，空簇保留原种子。`assign` 返回最近质心下标的 `u32`，cosine 零范数内部按 `+f64::INFINITY` 路由（与用户可见距离函数 loud 区分），平局严格用 `<` 保留较小下标；`nearest_lists` 给所有质心打分后稳定排序（距离升序、平局下标升序），取前 `min(nprobe, centroids.len())` 个。
- **SQL 类型与 DDL**（`crates/furnacedb-sql/src/value.rs:Value/VectorDef/IndexDef`、`exec/ddl.rs:SQL::exec_create/exec_create_vector_index/train_vector_index/exec_reindex/exec_drop_index/exec_drop`）：`Value::Vec(Vec<u8>)` 存规范字节；`VectorDef{lists,nprobe,metric,quant}` 挂在 `IndexDef.vector: Option<VectorDef>`；`CREATE TABLE` 拒绝向量主键（`VectorPrimaryKey`）、非 NULL 默认值（`VectorDefault`）与普通索引含向量列（`VectorPlainIndex`）。`exec_create_vector_index` 校验名字/表/列/维度与 `lists 1..=MAX_LISTS`、`nprobe 1..=lists`，`train_vector_index` 调用 `fence_table_rows`、`scan_table` 收集非 NULL 向量、`vec_glue::train` 训练、`encode_centroids` 编码；**关键修复**：随后立刻 `decode_centroids(&image, dims, lists, quant)` 得到实际会落盘的质心（SQ8 有量化误差），用这份 `effective_cents` 回填 posting，避免 CREATE 回填与后续 INSERT/UPDATE/DELETE 走不同分堆（测试 `sq8_quantized_vector_index_backfill_matches_decoded_centroids`；对应 Go 回审修复语义，Rust 移植 `fbaf754` 继承）。最后用 `Sink` 原子写入目录新 schema、centroid key 与所有 posting。
- **维护、删除与重训**（`exec/dml.rs:exec_insert/exec_update/exec_delete`、`exec/ddl.rs:exec_reindex/exec_drop_index/exec_drop`、`exec/row.rs:build_vector_posting`）：INSERT 调 `load_vector_defs` 读取质心并为每行 `build_vector_posting`；UPDATE 算旧/新 posting，键相同跳过，否则加入 `vec_dels/vec_sets`；DELETE 按旧行算 posting 删除；以上与基表/普通索引同处一个 `Sink`，事务内进入同一 `Txn` 草稿。`REINDEX INDEX name` 要求已是向量索引，复用原 `VectorDef` 参数重训，删除旧 `posting_family` 全部键、写入新质心像与新 posting（单 `Sink` 原子替换；测试 `vector_reindex_rebuilds_over_drifted_data`、`vector_index_reindex_conflicts_with_concurrent_writer_read_of_centroids`）。`DROP INDEX` 与 `DROP TABLE` 除删目录/行/普通索引外，还扫描并删除向量 posting family 与 centroid key，防止同名重建复活陈旧 posting（测试 `vector_drop_index_and_drop_table_clean_postings`）。
- **查询与规划器**（`select/plan.rs:plan_vector_use`、`select/explain.rs:exec_explain`、`exec/table.rs:scan_table/load_vector_centroids`、`crates/furnacedb-sql/src/vec_glue.rs`）：`plan_vector_use` 只在单表、无 JOIN、无 DISTINCT/GROUP BY/HAVING/FOR UPDATE、首 ORDER BY 项为 ASC 的 `l2_distance(col,'[..]')`/`cosine_distance`/`inner_product`（一列为向量列、另一为文本常量）、LIMIT 存在且非负（允许 0）且与某向量索引的列/metric 匹配时返回 `VectorUse{def_index, query}`；否则返回 `None` 走精确全扫。`scan_table` 的向量分支调 `load_vector_centroids`（事务中 `note_read_key(centroid_key)`），解析查询向量，`nearest_lists(vd.metric, &cents, &qfloats, vd.nprobe)`，依次扫 `NULL_LIST` 前缀与每个选中 list 前缀，`s_get(rowkey)` 回表解码入候选；`self.db.note_vector_scan(out.len())` 累计 `vec_index_scans/vec_candidates`；之后原 SELECT 管线继续 WHERE/聚合/排序/去重/LIMIT。`exec_explain` 与实际 planner 同源，输出 `Vector IVF <name> ON <alias> (<col>, metric <m>, nprobe <n>/<lists>[, quant sq8])`；`EXPLAIN ANALYZE` 追加 `Execution: N rows in X us` 与 `Vector: C candidates in S scans`。`sql_indexes` 视图暴露 `kind/vmetric/vlists/vnprobe/vquant` 列。
- **精确路径与可观测**：无索引或 planner 回退时 `finish`/排序走精确距离函数（`l2_distance` 返回真欧氏，codec 内部仍是 `l2_sq`），`top_k_select` 在 `LIMIT k <= n/4` 时用有界堆做 O(n log k) 近似，测试 `top_k_heap_matches_full_sort_on_tie_free_data` 与 `vector_ivf_with_full_nprobe_equals_exact_search` 钉住等价性；SQL 测试 `vector_planner_fallbacks_stay_correct`、`vector_index_matches_exact_path_with_nulls_present` 覆盖回退与 NULL。CLI `furnacedb vecbench <dir> [n]` 在 `crates/furnacedb-cli/src/commands/bench.rs:vecbench` 生成固定种子 8 维 8 簇/8 lists/k=10/20 查询数据，使用 `<dir>.vecbench-<pid>-<id>` 临时库并在退出时清理（不污染/不复用目标目录），用查询前后 metrics 差值计算 `candidates_per_q` 并校验 `vec_index_scans` 增量 ≥ 查询数，输出 CSV `n,dims,lists,k,queries,recall_at_k,exact_us_per_q,ivf_us_per_q,candidates_per_q`。

## 5 在本仓库的演进

- **原 Zig 阶段**：`.commit/d3e9d10-vec-codec.md` 记录向量栈 P0：规范字节、三距离、严格校验（去掉未对齐 reinterpret）；`.commit/55a3dbe-vec-type-knn.md` 记录 P1 `VECTOR(n)` 类型、写入校验、距离函数与精确 KNN 基线；`.commit/9b26bae-vector-ivf.md` 记录 P2 IVF 训练/维护/规划器/EXPLAIN 与只丢召回不丢正确性；`.commit/53bc324-reindex-sq8.md` 记录 `REINDEX` 与 SQ8 质心量化；`.commit/58cf3b0-explain-analyze.md`、`.commit/779f1ce-topk-metrics.md`、`.commit/da814e8-docs-vector.md` 记录 EXPLAIN ANALYZE、Top-K 堆/向量计数与目录视图列。这些 Zig 提交部分存在于当前 git 历史（`d3e9d10`、`55a3dbe`、`9b26bae`、`53bc324`、`58cf3b0`、`779f1ce`、`da814e8` 均可查），更早的旧 Zig 手记保留在 `.commit/`。
- **Rust 完整移植 `fbaf754`**：向量算法落在 `crates/furnacedb-vec`（纯 Rust、`#![forbid(unsafe_code)]`），SQL 适配在 `crates/furnacedb-sql/src/vec_glue.rs` 与 `exec/select`；错误统一为 typed `enum Error`，所有键/向量返回 owned `Vec<u8>`，`decode/reopen` 全部边界校验无 panic。移植继承了 Go 复审修复（`fbaf754`）的 SQ8 解码质心回填与 SQL planner 事务读依赖，Rust 以 `sq8_quantized_vector_index_backfill_matches_decoded_centroids`、`vector_index_reindex_conflicts_with_concurrent_writer_read_of_centroids` 回归测试钉死；`506addb`（git 历史可查）的 review hardening 补充 NULL-list IVF 与计数诚实性；PR #1 的 Rust 补齐 `c2c5a15` 加强懒迭代器与安全 reopen，支撑查询时的 SST 按需读与快照克隆。

## 6 动手玩

```sh
cargo test -p furnacedb-vec --lib codec_roundtrip
cargo test -p furnacedb-vec --lib distances_on_known_values
cargo test -p furnacedb-vec --lib sq8_roundtrips_within_half_a_bin
cargo test -p furnacedb-vec --lib train_separates_obvious_clusters_deterministically
cargo test -p furnacedb-vec --lib centroid_image_roundtrips_with_validation
cargo test -p furnacedb-vec --lib key_layout_is_prefix_scannable
cargo test -p furnacedb-sql --lib vector_ivf_with_full_nprobe_equals_exact_search
cargo test -p furnacedb-sql --lib vector_ivf_recall_on_clustered_data
cargo test -p furnacedb-sql --lib vector_index_maintenance_on_write_delete_update
cargo test -p furnacedb-sql --lib vector_reindex_rebuilds_over_drifted_data
cargo test -p furnacedb-sql --lib vector_quantize_sq8_end_to_end
cargo test -p furnacedb-sql --lib vector_planner_fallbacks_stay_correct
cargo test -p furnacedb-sql --lib vector_drop_index_and_drop_table_clean_postings
cargo test -p furnacedb-sql --lib explain_analyze_reports_actuals
```

CLI 端到端与召回基线：

```sh
cargo run --release -p furnacedb-cli -- sql /tmp/ds-vec \
  "CREATE TABLE docs (id INTEGER PRIMARY KEY, emb VECTOR(2));"
cargo run --release -p furnacedb-cli -- sql /tmp/ds-vec \
  "INSERT INTO docs VALUES (1, '[0, 0]'), (2, '[3, 0]'), (3, '[0, 4]');"
cargo run --release -p furnacedb-cli -- sql /tmp/ds-vec \
  "CREATE VECTOR INDEX iv ON docs (emb) LISTS 2 NPROBE 1 METRIC l2 QUANTIZE sq8;"
cargo run --release -p furnacedb-cli -- sql /tmp/ds-vec \
  "EXPLAIN SELECT id FROM docs ORDER BY l2_distance(emb, '[0,0]') LIMIT 2;"
cargo run --release -p furnacedb-cli -- sql /tmp/ds-vec "REINDEX INDEX iv;"
cargo run --release -p furnacedb-cli -- vecbench /tmp/ds-vec-bench 400
```

小实验：直接调用 `furnacedb_vec` 看训练、SQ8 质心与选堆：

```rust
use furnacedb_vec::{
    assign, decode_centroids, encode, encode_centroids, l2_sq, train, Metric, Quant,
};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let a = encode(&[0.0, 0.0])?;
    let b = encode(&[3.0, 4.0])?;
    assert_eq!(l2_sq(&a, &b)?, 25.0);

    let cents = train(Metric::L2, 2, &[a.clone(), b.clone()], 2)?;
    let image = encode_centroids(2, &cents, Quant::SQ8)?;
    let decoded = decode_centroids(&image, 2, 2, Quant::SQ8)?;
    let list = assign(Metric::L2, &decoded, &[0.0, 0.0])?;
    println!("list={list}, image_bytes={}", image.len());
    Ok(())
}
```

## 7 自测 3 问

1. IVF 查询会不会把距离排序排错？为什么？
   <details><summary>答案</summary>不会把候选内部排序算错，因为 IVF 只负责选候选 posting 集合并回表，之后 WHERE、ORDER BY 距离函数、DISTINCT、LIMIT 仍由原 SQL 管线完整执行；它可能漏掉没被 `nprobe` 选中的相关行（只影响召回），但返回的候选集经原管线排序/过滤结果是精确的。`nprobe == lists` 时覆盖全部堆（加 NULL 堆），与精确 KNN 逐行一致，单测 `vector_ivf_with_full_nprobe_equals_exact_search` 锁定此性质。</details>

2. 质心像的 `quant` tag 为什么必须存在？SQ8 量化的是行向量还是质心？
   <details><summary>答案</summary>`encode_centroids` 把 `nlists/dims/quant` 写进像头；读取时 `decode_centroids` 用目录里的 `expect_dims/expect_lists/expect_quant` 交叉校验，tag 不一致直接 `Corruption`，避免静默按错误精度解读字节。SQ8 只量化质心像（每行 `10+dims` 字节，约为 f32 质心的 4 倍缩小），行向量仍以完整规范 f32 字节存于行数据/postings 中；`CREATE` 回填使用解码后的 SQ8 质心，确保 CREATE 与后续 DML 分堆一致。</details>

3. 数据分布漂移后召回下降怎么办？空表先建索引再灌数据会怎样？
   <details><summary>答案</summary>质心是不可变训练快照，索引不会自动跟随新写入分布更新；应执行 `REINDEX INDEX <name>`，它用目录中原参数重新训练、删除旧 posting family 并原子写入新质心像与 posting（事务内可回滚）。空表建索引时 `train` 返回确定性伪质心，之后写入的行按伪质心分堆，召回可能差；修法同样是先灌数据再建索引，或事后 `REINDEX`。`DROP INDEX/TABLE` 会清掉对应 posting 与 centroid，避免同名重建读到陈旧数据。</details>

## 8 误区与扩展

- **误区 1：“IVF 是近似查询，所以结果可能排序错误/返回不满足 WHERE 的行”** → 纠正：IVF 只把全表扫描替换成 posting 候选扫描；候选回表后，SQL 原规划器继续执行 WHERE、ORDER BY、GROUP BY、DISTINCT、LIMIT，因此候选内结果与精确路径一致，风险只有漏召回。并且 `plan_vector_use` 有严格形状门控（单表、无 DISTINCT/GROUP/HAVING/FOR UPDATE、ASC 距离首排序、文本常量查询、LIMIT 非负、metric 与列匹配），不满足就回退精确路径。
- **误区 2：“SQ8 会把整行向量压成 8 位”** → 纠正：当前仅质心像支持 `Quant::SQ8`，行向量编码始终是 `dims u16 LE + f32 LE`；对行做标量/乘积量化是明确未实现的扩展点。另外 cosine 零范数在用户可见距离函数里返回 `ZeroNorm` 大声失败，而内部 `assign/nearest_lists` 把零范数当 `+∞` 路由，二者分层不同。
- **误区 3：“向量列可以和普通列一样建索引/当主键”** → 纠正：DDL 明确拒绝 `VECTOR` 作主键（`VectorPrimaryKey`）、非 NULL DEFAULT（`VectorDefault`）与普通 B-tree/等值索引（`VectorPlainIndex`）；向量索引只能通过 `CREATE VECTOR INDEX ... LISTS ... NPROBE ... METRIC ... [QUANTIZE sq8]` 创建，且 `REINDEX` 只接受向量索引（否则 `NotAVectorIndex`）。`NULL` 向量允许并存，进入 `NULL_LIST` 保留堆。
- **误区 4：“`sql_indexes` 返回的列和普通索引一样”** → 纠正：Rust 版 `sql_indexes` 视图为 `name,tbl,is_unique,cols,kind,vmetric,vlists,vnprobe,vquant` 九列；普通索引 `kind=btree` 其余向量参数为 `NULL`，向量索引 `kind=ivf` 并展示实际 metric/lists/nprobe/quant（测试 `sql_indexes_view_exposes_vector_params`），且 planner/EXPLAIN 只认向量索引时输出 `Vector IVF ...` 行。
- **下一步读**：[secondary-index.md](./secondary-index.md)（SQL 键编码与普通索引）→ [.algorithms/vector-search.md](../.algorithms/vector-search.md)（精确 vs 近似决策与 Top-K）→ [docs/24-向量检索-IVF索引.md](../docs/24-向量检索-IVF索引.md)（六条边界）→ [.commit/9b26bae-vector-ivf.md](../.commit/9b26bae-vector-ivf.md) → [.commit/53bc324-reindex-sq8.md](../.commit/53bc324-reindex-sq8.md) → [.commit/fbaf754-rust-port.md](../.commit/fbaf754-rust-port.md)。
