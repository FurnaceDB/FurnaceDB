# 按气质分抽屉的画像档案馆：精确 KNN 基线、IVF 规划器与 SQ8 质心

> 一句话：输入“向量列 + 距离 ORDER BY + LIMIT”，先用全表求距的精确路径守住正确性基线，再由规划器决定是否只扫 IVF 的 `nprobe` 个候选帖子；候选集之后仍跑完整 WHERE/ORDER/DESC/LIMIT 管线，所以近似只丢召回不丢正确。实现见 `crates/furnacedb-vec/src/codec.rs`（规范字节、距离、SQ8）与 `index.rs`（IVF 键布局、训练、分配、选单），SQL 侧见 `crates/furnacedb-sql/src/select.rs:plan_vector_use/exec_explain` 与 `exec.rs:scan_table/build_vector_posting/train_vector_index`。符号名为准。

## 1 生活比喻

画像档案馆里存了上万张人物画像（`VECTOR(n)` 的 f32 向量），读者举着一张“气质参考像”问：最像的 k 张是哪几张？

- **笨办法（精确 KNN）**：把全馆画像一张张拿来量距离、排序、取前 k——答案绝对正确，但每次翻遍全馆。它是所有近似方案的正确性基线，任何索引路径都必须在这条基线的语义下成立。
- **聪明办法（IVF）**：建索引时先训练 L 个“气质代表”（质心 centroids），把每张画像分到最近代表的抽屉（posting list），键是 `p/<表>/<索引>/<list BE u32>/<pkenc>`，值指向原行。查询时先量参考像最近代表是哪几个（`nearest_lists` 取 `nprobe` 个抽屉），只翻这几堆的帖子，回表取行；`WHERE`、排序、`DISTINCT`、`LIMIT` 仍然在取出的行上原样跑一遍——**翻漏的认（召回下降），翻到的排序必须对**。当 `nprobe == lists` 时所有抽屉都翻，结果必须和笨办法逐行一致。
- **两张特殊便签**：NULL 画像没有距离，但 SQL `ORDER BY` 把 NULL 排最前；所以 NULL 行单独放在 `NULL_LIST = u32::MAX` 抽屉，IVF 查询无论探几个堆都先把它整堆取回，否则会丢行（这是 `506addb` 修掉的真 bug）。cosine 遇到零范数在 SQL 距离函数里大声报 `ZeroNorm`，但在训练/分配/选堆内部只把这种距离当 `+inf` 路由，不让一条零向量毁掉整次建索引。
- **压缩代表画像（SQ8）**：只压质心像（`c/<表>/<索引>`，每维 1 字节，约 4 倍小），行里的 f32 向量不动；训练/回填/查询都以解码后的质心为准，避免“建索引时分堆”和“后续维护时分堆”不一致。
- **运维：重训与看账单**：数据分布漂移后 `REINDEX INDEX iv` 重训质心并原子替换帖子；`EXPLAIN` 看计划（`Vector IVF ...` 或 `Seq Scan`），`EXPLAIN ANALYZE` 追加真实行数、耗时和 `Vector: C candidates in S scans`；`vecbench` 用固定种子合成簇数据打印 recall/耗时成绩单。
- **值班规划员（`plan_vector_use`）**：只在形状明确匹配时才放行 IVF（单表、无 `DISTINCT/GROUP BY/HAVING/FOR UPDATE`、首个 ORDER 键为 ASC 距离函数、有非负 `LIMIT`、metric 一致），其余形状回退精确全表——宁可慢，不可给出错误语义。

## 2 为什么需要它

| 不做 | 后果 | 对应提交 / 实现 |
|---|---|---|
| 无规范字节与严格解码 | 各层各自解释 float，NaN/截断/维度错乱混入 | `d3e9d10`：`dims u16LE + f32LE`，`MAX_DIMS=4096`，非有限值 encode 拒收 |
| 无精确基线 | 近似结果对错无从判断 | `55a3dbe`：`VECTOR(n)` + 距离函数 + 排序分页 |
| 无 IVF | 大表每次全表求距，不可用 | `9b26bae`：k-means++/Lloyd 训练、posting 维护、`nprobe` 选单 |
| 无规划器门控 | 在 `DISTINCT/GROUP BY/FOR UPDATE/DESC` 等形状下近似候选破坏语义 | `plan_vector_use` 回退精确路径，结果与基线一致 |
| 索引只挖候选不重跑管线 | 近似直接决定结果，丢召回同时可能排错/漏过滤 | `scan_table` 只给候选行，后续原管线重新过滤排序 |
| NULL 行无 posting | 建索引后 NULL 行从结果消失（错行，不是召回） | `506addb`：保留 `NULL_LIST`，查询必扫并在之后重排 |
| 质心不可重训 | 数据漂移后召回渐降，只能删索引重建 | `53bc324`：`REINDEX INDEX` 同参数重训、同事务原子替换 |
| SQ8 回填用未解码质心 | CREATE 与后续 INSERT/UPDATE 分堆不一致 | Rust `fbaf754` 继承 Go 复审修复：回填也用 `decode_centroids` 后的质心（Rust `review.rs` 回归钉死） |
| 无实际指标 | `nprobe/lists` 调参全靠猜、vecbench 可能拿精确冒充满分 | `779f1ce`/`58cf3b0`/`9633121`：metrics + ANALYZE + `vec_index_scans` 自检 |

## 3 怎么做

```text
精确路径: scan_table(rows) -> build_rows(WHERE) -> project(ORDER 表达式)
          -> finish:
               若 order_keys 非空:
                 计算每行 order 数组
                 窗口 w_end = min(n, offset+limit)（越界/负数保守回退全排）
                 w_end <= n/4 且 w_end>0 -> top_k_select(O(n log k))；否则 sort_by 全排
               -> offset/limit 切片 -> ResultSet

IVF 路径:
  plan_vector_use(schema, alias, sel):
    单表 + 无 DISTINCT/GROUP BY/HAVING/FOR UPDATE + LIMIT>=0
    + 首 ORDER 键 ASC 的 l2_distance/cosine_distance/inner_product(列, 文本常量)
    + 列是 VECTOR 且维度解析成功 + 找到同 metric/同列的单列向量索引
    -> VectorUse { def_index, query }
  scan_table(vuse):
    load_vector_centroids(读 c/<表>/<索引>，事务内 note_read_key)
    nearest_lists(metric, cents, qfloats, vd.nprobe)
    s_scan_values_many：autocommit 下用一个迭代器按序 seek 各前缀（NULL_LIST 在前，
      再按 nearest_lists 顺序）收集全部 rowkey；事务内逐前缀走 Txn::scan_prefix
    -> s_get_many 一次加锁批量回表 -> decode_scope 每行一次
    db.note_vector_scan(out.len())
  之后的 build_rows/project/finish 与原管线完全相同（只丢召回，不改语义）

建/维护:
  CREATE VECTOR INDEX iv ON docs(emb) LISTS 8 METRIC l2 NPROBE 4 QUANTIZE sq8
    -> train(metric, dims, 非 NULL 向量, lists) -> encode_centroids(quant)
    -> decode_centroids 得到实际生效质心 -> 为每行 build_vector_posting（NULL 进 NULL_LIST）
    -> 同一 Sink 原子写目录 schema + 质心像 + 全部帖子
  INSERT/UPDATE/DELETE: 用当前质心重算旧/新 posting，同一 Sink 原子增删
  REINDEX INDEX iv: 重新训练、删旧 posting 族、写新质心像与新帖子（同一 Sink）
  DROP INDEX/TABLE: 连带删除 posting 族与质心键，避免同名重建复活陈旧帖子
```

| 路径 | 代价 | 正确性 / 召回 |
|---|---|---|
| 精确全表 | O(n·d + n log n)；Top-K 堆 O(n·d + n log k) | 全部正确，基线 |
| IVF 候选 | O(lists·d + nprobe posting 扫描 + 候选·d) | 留下的行排序正确；可能漏候选（召回<1） |
| `nprobe == lists` | 扫全部 posting + NULL list | 必须与精确路径逐行一致（有单测） |
| 规划器拒绝 | 回退精确路径 | 全对，只是慢；`EXPLAIN` 显示 `Seq Scan` |
| SQ8 质心 | 质心像约 4× 小，半 bin 误差界 | 训练/回填/查询统一用解码后的质心 |

## 4 源码实现

`furnacedb-vec` 是 `#![forbid(unsafe_code)]` 的纯值库：`decode_view` 返回借用 `Decoded<'a>`，所有浮点访问按字节小端读取（`Decoded::at` 越界返回 0 而不 panic）；`encode`/`parse_text` 只接受 `1..=MAX_DIMS` 内的有限 f32，`decode` 允许结构合法但携带 NaN 位模式的字节（跨语言兼容）；所有错误走 `Result<T, vec::Error>`。SQL 侧 `vec_glue.rs` 负责错误翻译与参数（`Metric`、`Quant`、`MAX_LISTS`、`NULL_LIST`），`sql::Value::Vec(Vec<u8>)` 存规范字节，`Value::Text` 字面量在 `coerce_for_store` 时解析并二次核对维度。

```rust
// crates/furnacedb-vec/src/codec.rs
pub fn encode(data: &[f32]) -> Result<Vec<u8>>;
pub fn decode_view(buf: &[u8]) -> Result<Decoded<'_>>;
pub fn l2_sq(a: &[u8], b: &[u8]) -> Result<f64>;
pub fn cosine(a: &[u8], b: &[u8]) -> Result<f64>;
// crates/furnacedb-vec/src/index.rs
pub fn train(metric: Metric, dims: u16, vecs: &[Vec<u8>], lists: u32) -> Result<Vec<Vec<f32>>>;
pub fn nearest_lists(metric: Metric, centroids: &[Vec<f32>], query: &[f32], nprobe: u32) -> Result<Vec<u32>>;
// crates/furnacedb-sql/src/select.rs
fn plan_vector_use(&self, schema: &TableSchema, alias: &str, sel: &Select) -> Result<Option<VectorUse>>;
pub(crate) fn exec_explain(&mut self, ex: &Explain) -> Result<ResultSet>;
```

- **规范字节与距离**：布局固定 `dims u16LE ++ dims × f32LE`（最大 4096 维 = 16,386 字节）；SQL 距离函数先以借用 view 校验维度并直接借用向量字节（`vec_glue::vec_dims`/`eval.rs:coerce_vec_operand`），只分配文本探针解析后的字节，避免逐行构造 `Vec<f32>`；`l2_sq` 返回平方欧氏（省 sqrt，单调等价），SQL 的 `l2_distance` 展示层再开方返回真欧氏；`cosine` 返回 `1 - cos`，任一侧零范数返回 `Error::ZeroNorm`；`inner_product` 取负内积，使三种 metric 都统一成“越小越近、ASC 排序”。指标解析接受 `l2/l2sq/euclidean`、`cosine`、`ip/inner_product/dot`，大小写不敏感。
- **IVF 键与训练**：`VEC_PFX = b"\x00__vec__/"`；质心键 `c/<table>/<iname>`，posting 族 `p/<table>/<iname>/`，单堆前缀为族前缀 + `list.to_be_bytes()` + `/`（大端让同一 list 的键连续成前缀），完整键再拼 `pkenc`，值存完整 rowkey。`encode_centroids` 写 `nlists uvarint ++ dims u16LE ++ quant u8 ++ payload`（SQ8 每行 `dims u16LE ++ min f32LE ++ span f32LE ++ dims 个 u8`，共 `10+dims` 字节），`decode_centroids` 交叉校验 dims/lists/quant 并解量化回 f32。`train` 用固定种子 `TRAIN_SEED = 0x5645_4354_4F52_4156` 的 `SplitMix64` 做 k-means++ 初始化 + 最多 25 轮 Lloyd 迭代（空输入产生确定性伪质心；cosine 归一化）；`assign`/`nearest_lists` 对零范数 cosine 距离按 `+inf` 处理、并列取较小下标，`nearest_lists` 最多返回 `min(nprobe, centroids.len())` 个 list。`NULL_LIST = u32::MAX`，`MAX_LISTS = 4096`。
- **SQL 规划与扫描**：`bind_table` 仅在单表无连接且没有普通等值索引 seek 命中时尝试 `plan_vector_use`；它要求 `sel.from.len()==1`、无 `distinct/group_by/having/for_update`、`order_by` 非空、`limit >= 0`、首个排序项非 DESC 且是距离函数、恰好一个列参数（列限定名等于别名）与一个可求值为文本并成功 `parse_text(.., Some(vec_dims))` 的常量、找到同 metric 且同列的单列向量索引。`scan_table` 加载质心（事务内 `note_read_key(ck)` 记录读依赖）、`decode_vec` 查询向量、`nearest_lists` 选堆；把 `[NULL_LIST 前缀, 各选中 list 前缀]` 交给 `s_scan_values_many(family, prefixes)`：autocommit 下只开一个带 `prefix=family` 的惰性迭代器，按请求顺序对排序去重后的前缀 `seek_ge` 并收集 value，最后按原请求顺序（保留重复）拼回候选 rowkey；事务内逐前缀走 `Txn::scan_prefix` 以叠加 overlay。随后 `s_get_many`（事务内走 `Txn::get_many` overlay）一次批量回表，逐行 `decode_scope` 一次，最后 `note_vector_scan(out.len())` 计入指标。SQL `eval.rs:coerce_vec_operand` 距离求值借用 `Value::Vec` 字节与 `vec_glue::vec_dims` codec 校验视图，避免每行分配多份 `Vec<f32>`。`EXPLAIN` 走同一个 planner 打印 `Vector IVF <name> ON <alias> (<col>, metric <m>, nprobe <p>/<lists>[, quant <q>])`；`EXPLAIN ANALYZE` 先真执行取 `Execution: N rows in Xus`，若期间有向量扫描再追加 `Vector: C candidates in S scans`（metrics 差值），执行错误直接穿透不输出半截计划。
- **维护、事务与冲突**：`train_vector_index` 扫描非 NULL 行、训练质心、编码后再 **decode 质心**并用同一份 `effective_cents` 回填 posting（保证 SQ8 建索引与后续维护一致，`review.rs` 的 `sq8_quantized_vector_index_backfill_matches_decoded_centroids` 验证）。`exec_create_vector_index`、`exec_reindex`、`exec_drop_index`、`exec_drop_table` 以及 INSERT/UPDATE/DELETE 的 posting 更新都通过 `Sink` 与目录/行数据在同一事务或原子 batch 中落盘；`REINDEX` 删旧 posting 族、写新质心像与新帖子；向量索引 DDL/整表训练调 `fence_table_rows` 对并发行写做前缀冲突检查，`load_vector_centroids` 把质心键记为读依赖使并发 `REINDEX` 与用旧质心的写入冲突（`vector_index_reindex_conflicts_with_concurrent_writer_read_of_centroids`）。精确与 IVF 共享 `finish` 的排序/切片，`WHERE` 在 `build_rows` 执行，所以 IVF + WHERE 只影响召回不影响过滤正确性；`FOR UPDATE` 使规划器回退 `Seq Scan` 以保留行锁语义；`vector_index_under_transactions` 覆盖回滚/提交与 `ROLLBACK` 后索引可见性。
- **结果正确性回归**：`vector_ivf_with_full_nprobe_equals_exact_search` 用 40 行数据对比 `nprobe=lists` 与无索引精确路径逐行相等；`vector_planner_fallbacks_stay_correct` 覆盖 DESC、无 LIMIT、普通 WHERE、metric 不一致、DISTINCT、GROUP BY、FOR UPDATE 回退与 NULL 行维护；`vector_index_matches_exact_path_with_nulls_present` 钉住 NULL 行在索引前后的顺序与 LIMIT 结果；`vector_drop_index_and_drop_table_clean_postings` 钉住删索引/删表后同名重建不串旧帖子；`explain_analyze_reports_actuals` 钉住计划/执行/向量统计行与维度错误穿透。

## 5 在本仓库的演进

- **Zig 参考实现**：`d3e9d10` 先落规范字节、三种距离、文本探针与 SQ8 叶子；`55a3dbe` 加 `VECTOR(n)` 列类型、距离函数与精确 KNN；`9b26bae` 打通 IVF 训练/维护/规划器，确立“只窄化候选、管线重跑、nprobe=lists 等价”设计；`779f1ce` 给精确侧加 Top-K 堆与 `vec_index_scans/vec_candidates` 计数（见 `topk-select.md`）；`9633121` 加 `vecbench`；`53bc324` 加 `REINDEX` 与 SQ8 质心；`58cf3b0` 加 `EXPLAIN ANALYZE`；`46b5dbf` 加向量脏水电池；`506addb` 修 NULL 行丢失（引入 `NULL_LIST`）并补诚实度。
- **Go 复查修复（Rust 移植 `fbaf754` 继承）**：SQ8 回填改用解码后的质心、向量质心读依赖与 DDL 行栅栏（并发 REINDEX 与写冲突）、`-0.0/+0.0` 规范化与索引零命中残余谓词回退——这些修复都在 Rust `crates/furnacedb-sql/src/tests/review.rs` 留有回归测试。
- **Rust 完整移植 `fbaf754`**：`furnacedb-vec` 成为独立叶子 crate（无 unsafe、`Result` 错误、解析即限 max_dims、所有键布局逐字节对齐）；SQL 规划/扫描/维护以 `plan_vector_use`、`scan_table`、`train_vector_index`、`build_vector_posting` 重写并全部用 owned `Vec<u8>` 与 `Sink` 原子写入。
- **移植后修复**：`c2c5a15`补 KV 懒迭代器 clone/reopen 与旧 SST 重开，支撑 SQL 扫描和快照迭代在压缩后仍稳定；`807fb27`/`6a0ad94` 属于 Raft 侧，不改变向量路径；`e0f1aaa` 将 IVF 回表改为先收集全部 posting rowkey 再 `s_get_many` 批量取行/单次解码，并新增事务 overlay 下向量查询回归；`b6d7f23` 去掉向量距离求值中的 `Vec<f32>` 分配且 IVF 改用单迭代器多前缀扫描（新增 `sql_scan_values_many_preserves_prefix_order_and_overlay` 覆盖前缀顺序、重复前缀与事务 overlay）。

## 6 动手玩

```sh
# 向量叶：编码往返、距离、训练、选单、SQ8、键布局
cargo test -p furnacedb-vec --lib codec_roundtrip
cargo test -p furnacedb-vec --lib distances_on_known_values
cargo test -p furnacedb-vec --lib train_separates_obvious_clusters_deterministically
cargo test -p furnacedb-vec --lib nearest_lists_edge_cases
cargo test -p furnacedb-vec --lib sq8_centroid_images_are_4x_smaller_within_tolerance
cargo test -p furnacedb-vec --lib key_layout_is_prefix_scannable
# SQL 向量：精确基线、IVF、规划器回退、NULL、维护、事务、REINDEX、SQ8、ANALYZE
cargo test -p furnacedb-sql --lib vector_exact_knn_via_order_by_distance
cargo test -p furnacedb-sql --lib vector_ivf_with_full_nprobe_equals_exact_search
cargo test -p furnacedb-sql --lib vector_planner_fallbacks_stay_correct
cargo test -p furnacedb-sql --lib vector_index_matches_exact_path_with_nulls_present
cargo test -p furnacedb-sql --lib vector_index_maintenance_on_write_delete_update
cargo test -p furnacedb-sql --lib vector_index_under_transactions
cargo test -p furnacedb-sql --lib vector_reindex_rebuilds_over_drifted_data
cargo test -p furnacedb-sql --lib vector_quantize_sq8_end_to_end
cargo test -p furnacedb-sql --lib explain_analyze_reports_actuals
cargo test -p furnacedb-sql --lib vector_index_reindex_conflicts_with_concurrent_writer_read_of_centroids
# 基准矩阵（合成簇数据，固定种子；检查 vec_index_scans 真被使用）
cargo run -p furnacedb-cli -- vecbench /tmp/vecbench-lab 200
```

也可以直接用 CLI 对照精确/索引计划：

```sh
cargo run -p furnacedb-cli -- sql /tmp/vdb "CREATE TABLE docs (id INTEGER PRIMARY KEY, emb VECTOR(2));"
cargo run -p furnacedb-cli -- sql /tmp/vdb "INSERT INTO docs VALUES (1, '[0, 0]'), (2, '[3, 0]'), (3, '[0, 4]');"
cargo run -p furnacedb-cli -- sql /tmp/vdb "EXPLAIN SELECT id FROM docs ORDER BY l2_distance(emb, '[0,0]') LIMIT 2;"
cargo run -p furnacedb-cli -- sql /tmp/vdb "CREATE VECTOR INDEX iv ON docs (emb) LISTS 2 NPROBE 1 METRIC l2;"
cargo run -p furnacedb-cli -- sql /tmp/vdb "EXPLAIN ANALYZE SELECT id FROM docs ORDER BY l2_distance(emb, '[0,0]') LIMIT 2;"
```

小实验（心智 + 代码）：把同一查询在未建索引与建索引后各跑一次，`nprobe` 先设为 1 看召回/候选数，再设成 `LISTS` 验证逐行一致；或直接在 Rust 里比较 `encode(&[1.5, -2.0])` 与 `encode` 后用 `decode_view` 读回，观察 `Decoded::at` 按小端字节取值：

```rust
use furnacedb_vec::{decode_view, encode, Metric, Quant};

let bytes = encode(&[1.5, -2.0]).unwrap();
let view = decode_view(&bytes).unwrap();
assert_eq!(view.dims, 2);
assert_eq!(view.at(1), -2.0);
assert_eq!(Metric::Cosine.name(), "cosine");
assert_eq!(Quant::SQ8.to_u8(), 1);
```

## 7 自测 3 问

<details><summary>1. 规划器形状不匹配时为什么回退精确路径，而不是报错？</summary>回退保证结果永远正确，只是慢；报错会把本可服务的查询（例如 `DISTINCT ... ORDER BY distance LIMIT` 或带 `FOR UPDATE` 的查询）拒之门外。`EXPLAIN` 不出现 `Vector IVF` 行即说明走了精确路径；本仓测试 `vector_planner_fallbacks_stay_correct` 逐形状校验结果一致。</details>
<details><summary>2. 为什么 IVF + WHERE 结果可能“正确但召回下降”？NULL 行为什么必须单独处理？</summary>IVF 候选窄化发生在 `WHERE` 过滤之前：只扫 `nprobe` 堆的 posting，再在候选行上跑完整 WHERE；符合 WHERE 的行若落在未探的堆里就不会出现，但留下的行过滤/排序都正确。NULL 行虽然距离函数结果为 NULL，但 SQL 排序把 NULL 放最前，若 posting 不收 NULL 行，建索引后这些行会直接消失——这是错行不是召回问题，所以用 `NULL_LIST = u32::MAX` 单独存并每次查询必扫。</details>
<details><summary>3. `nprobe == lists` 的等价单测钉住了什么？SQ8 为什么只压质心？</summary>它把所有抽屉都打开，候选集合等于全表（加 NULL 堆），之后的 WHERE/投影/排序/切片必须与精确路径逐行相同；不一致就说明回表、posting 维护或管线接线有 bug，而非召回差异。SQ8 只压质心像是为了保持行存储格式不变、把改动限制在质心编解码与路由层；训练/回填/维护都从保存的量化像解码出同一份 f32 质心再做 `assign`，因此分堆一致，误差只影响质心位置带来的召回。</details>

## 8 误区与扩展

- **误解“nprobe 越大越准所以无脑拉满”**：召回随 `nprobe` 单调不减没错，但候选扫描与回表代价近似线性上涨；默认 `nprobe = min(lists, 4)`，该取多少由 `vecbench`/`EXPLAIN ANALYZE` 的召回与延迟数字决定，不是玄学。
- **误解“cosine 遇零向量返回 0 距离就行”**：不行。零范数没有方向，返回 0 会污染排序；SQL 距离函数选择 loud（`ZeroNorm`），只有内部训练/分配/选堆把无效距离路由为 `+inf` 并保持确定性 tie-break，两层行为必须分别测试。
- **误解“有 IVF 索引的查询一定会走索引”**：门控任一条件不满足（多表/JOIN、`DISTINCT`、`GROUP BY`/`HAVING`、`FOR UPDATE`、无 `LIMIT`、负 `LIMIT`、首排序 DESC、metric 不匹配、列不是向量列、探针解析失败）都会回退 `Seq Scan`，结果一致只是计划不同。
- **误解“SQ8 把行向量也压成 1 字节了”**：错。当前只量化质心像，行里的 `Value::Vec` 仍是完整 f32 规范字节；行级量化会牵动列 DDL、行编解码与混合精度距离，仍是后续工作。
- **误解“建了索引后更新/删除不会动 posting”**：错。INSERT/UPDATE/DELETE 都在同一 `Sink` 中按当前质心重算并原子增删 posting（NULL 与非 NULL 之间迁移也包括）；`DROP INDEX/TABLE` 会清理 posting 族和质心键，避免同名重建复活旧帖子。
- 继续读：Top-K 选择 `topk-select.md`；结构侧 `../.data-structures/vector-index.md`；故事版 `../docs/24-向量检索-IVF索引.md`；手记 `../.commit/d3e9d10-vec-codec.md`、`../.commit/55a3dbe-vec-type-knn.md`、`../.commit/9b26bae-vector-ivf.md`、`../.commit/779f1ce-topk-metrics.md`、`../.commit/53bc324-reindex-sq8.md`、`../.commit/58cf3b0-explain-analyze.md`、`../.commit/9633121-vecbench.md`、`../.commit/506addb-review-hardening.md`、`../.commit/fbaf754-rust-port.md`。
