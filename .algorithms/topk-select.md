# 只留 k 把决赛椅的擂台：SQL 有界 Top-K 堆与确定性排序

> 一句话：输入 n 行已算好排序键的行，输出前 k 行有序结果——像决赛擂台只摆 k 把椅子，最弱者坐 C 位（堆顶），后来者更强就替换它再下滤；实现见 `crates/furnacedb-sql/src/select/project.rs:top_k_select/sift_down_idx/less_idx/order_compare/finish`，与向量精确/IVF 查询共用同一排序管线。符号名为准。

## 1 生活比喻

全校 n 人海选前 k 名：

- **全排序**：让所有人排成一队，从矮到高排完取前 k 个——`rows.sort_by(order_compare)`，简单稳定，但 n 大时比较次数是 O(n log n)。
- **有界擂台（有界 max-heap）**：台上只摆 k 把椅子，先让前 k 人坐满，并让当前“最差的那位”坐在 C 位（堆顶 `heap[0]`，比较器意义下的最大者）。后面每来一个人 `j`，只跟 C 位比：如果 `j` 比 C 位更强（`less_idx(j, heap[0])`），把 C 位赶下去，让 `j` 坐上并沿堆向下调整（`sift_down_idx`），重新让最差者浮到根；更弱的人连椅子都不必靠近。结束后把台上的 k 人按强弱排好，放在队首，其余未入选者保持原来的相对队形跟在后面——这样 `LIMIT/OFFSET` 切片看到的是“前 k 有序 + 其余原序”的完整队列。
- **门控的值班员**：`finish` 只在目标窗口 `w_end` 满足 `0 < w_end <= n/4` 时才摆擂台；k 接近 n 时堆的比较常数和最后重排不划算，直接全排序更省。默认 `LIMIT` 很小、`OFFSET` 也计入 `w_end`（保留前 offset+limit 名再切片），所以分页和 Top-K 不冲突。
- **并列怎么排**：`less_idx` 在排序键全部相等时用输入下标决胜（`a < b`）；全排序走 Rust 稳定的 `slice::sort_by`，遇到相等键同样保留原输入顺序。两条路对无 tie 数据逐行一致，对 tie 也有同一个确定规则，不会两次运行漂移。
- **不要误会它管什么**：堆只减少**排序**比较，不负责少算距离——精确路径里每行的距离在进入 `finish` 前已由 `project` 算好；真正减少候选行是 IVF 规划器和 `nprobe` 的事（见 `vector-search.md`）。

## 2 为什么需要它

| 不做 | 后果 | 对应提交 / 实现 |
|---|---|---|
| `ORDER BY 距离 LIMIT k` 也全排序 | n 大时多付 O(n log n) 比较，KNN 常见形状被拖慢 | `779f1ce`：`top_k_select`，k≤n/4 时 O(n log k) |
| 堆与全排序比较逻辑分叉 | tie/多键/DESC/NULL 顺序两路不一致 | 两条路共享 `less_idx`/`order_compare` 的 `compare_values` 语义；tie 用输入下标/稳定排序 |
| 无门控无脑走堆 | k 接近 n 时堆更慢还多一次重排 | `finish` 门控 `w_end > 0 && w_end <= n/4`，否则 `sort_by` |
| 只保留 limit 不保留 offset | `LIMIT k OFFSET m` 用堆时前 m 名被丢掉 | Top-K 的 k 是 `w_end = offset + limit`，最后再切 `[offset, end)` |
| 堆存整行 | 交换/搬移整行（含 `Scope`/`Vec<Value>`）代价高 | 堆只存 `usize` 行下标，比较按需查 `rows` |
| 无指标/无计划 | 不知道向量加速有没有发生，堆省了多少无从观察 | `779f1ce`/`58cf3b0`：`vec_index_scans/vec_candidates` + `EXPLAIN ANALYZE` |
| 无等价回归 | 堆边界（k=0、k=n、OFFSET、tie）一改就错 | `top_k_heap_matches_full_sort_on_tie_free_data` 钉住 LIMIT/OFFSET 与全排一致 |

## 3 怎么做

```text
finish(sel, out):
  if !order_keys.is_empty():
    为每行计算 w.order（引用输出列或重新求值 ScopeExpr）
    n = rows.len()
    按 offset/limit 算窗口 w_end:
      offset<0 -> n；offset>=n -> n
      limit=None -> n；limit<0 -> n；limit>n-offset -> n
      否则 w_end = offset + limit
    if w_end > 0 && w_end <= n/4:
        top_k_select(rows, descs, w_end)       // O(n log w_end)
    else:
        rows.sort_by(order_compare)            // 稳定全排序
    清空每行 order 缓存
  再按 offset/limit 切片输出 ResultSet

top_k_select(rows, descs, k):
  n = rows.len(); if k==0 || k>=n: return
  heap = [0, 1, ..., k-1]                     // 存下标，不搬整行
  for i = k/2-1 down to 0: sift_down_idx(heap, i)   // 建 max-heap（根=最差）
  for j in k..n:
      if less_idx(j, heap[0]):                //  newcomer 比最差者更强
          heap[0] = j; sift_down_idx(heap, 0)
  heap.sort_by(less_idx)                      // 胜者按强弱升序
  taken = bool[n]; 标出 heap 中下标
  tmp = [rows[i] for i in heap] + [rows[i] for i not taken in 原顺序]
  *rows = tmp
```

| 路径 | 时间复杂度 | 空间 | 何时使用 |
|---|---|---|---|
| 有界堆 `top_k_select` | O(n log k) 比较 + O(k log k) 收尾 | 堆下标 O(k) + 重排暂存 O(n)（输入行本身 O(n)） | `0 < w_end <= n/4` |
| 稳定全排序 | O(n log n) | 原地 O(1) 额外（迭代器栈/临时） | `w_end == 0`、`w_end > n/4` 或负 limit 回退 |
| 精确向量扫描 + 堆 | 扫描/求距 O(n·d) + 排序 O(n log k) | 行本身 O(n) | 无索引或规划器回退 |
| IVF 候选 + 堆 | 候选数 × 距离 + O(c log k) | 候选行 O(c) | 规划器放行 IVF，`c` 通常远小于 n |

## 4 源码实现

`top_k_select`/`sift_down_idx`/`less_idx`/`order_compare` 都是 `select/project.rs` 内的纯函数，操作 `select/model.rs` 定义的 `WorkRow { scope, vals, order }`。`order` 在 `finish` 阶段临时填充，排序结束后清空；`rows: Vec<WorkRow>` 的所有权在重排时通过 `std::mem::take` + `Vec<Option<WorkRow>>` 暂存槽位转移，不克隆 `Scope`/`Value`，堆内只交换 `usize` 下标。比较统一走 `eval::compare_values`（处理 NULL、整数/实数/文本/blob 等跨类型排序），`LESS` 比较在 `descs` 对应位为 true 时反转。

```rust
fn less_idx(rows: &[WorkRow], descs: &[bool], a: usize, b: usize) -> bool;
fn top_k_select(rows: &mut Vec<WorkRow>, descs: &[bool], k: usize);
fn sift_down_idx(rows: &[WorkRow], descs: &[bool], heap: &mut [usize], root: usize);
fn order_compare(a: &WorkRow, b: &WorkRow, descs: &[bool]) -> Ordering;
```

- **`less_idx` 与比较器一致性**：逐列调用 `compare_values(a.order[i], b.order[i])`；相等继续下一列；`desc` 为真则把 `Ordering` 反向；全部键相等时返回 `a < b`（下标小者在前）。`order_compare` 使用完全相同的逐列比较并尊重 `descs`，全部相等返回 `Equal`，交给 `Vec::sort_by` 的稳定排序保持原有输入次序——因此“堆路径 tie 按输入下标、全排路径 tie 按原序”是同一确定性规则。`compare_values` 把 NULL 统一排在前，距离函数对 NULL 返回 NULL，所以向量查询里 NULL 行也自然落在最前（这也是 IVF 必扫 `NULL_LIST` 的原因）。
- **建堆与下滤**：`heap: Vec<usize> = (0..k).collect()`；从 `i = k/2` 递减（先 `i -= 1` 再下滤）实现原地 Floyd 建堆。`less_idx(a, b)` 为真表示 a 在最终排序中更靠前（更好）。`sift_down_idx` 比较根 `i`、左子 `2i+1`、右子 `2i+2`：若 `less_idx(heap[worst], heap[l])` 为真，说明左子比当前 `worst` 更靠后（更差），于是把 `worst` 更新为左子（右子同理）；若 `worst != i` 就交换并把 `i` 移到 `worst` 继续下滤，最终让最差者留在根——堆顶始终是当前最差者，便于 `less_idx(j, heap[0])` 时 O(log k) 替换。
- **流式替换与稳定拼接**：`for j in k..n` 只与 `heap[0]` 比较一次，命中则替换根并下滤；未命中直接跳过。收尾时 `heap.sort_by` 用 `less_idx` 升序排出胜者（含 tie 下标规则），`taken` 标记入选下标，`tmp` 先按胜者顺序放入选行，再按原始下标顺序放其余行，最后整体赋回 `*rows`。因此 `rows[..k]` 是正确的前 k 名，`rows[k..]` 是落选者的原始相对顺序，后续 `offset/limit` 切片与 `EXPLAIN ANALYZE` 的稳定输出都成立。
- **调用方门控与窗口公式**：`finish` 先处理 `DISTINCT`（去重后再排序，保证 DISTINCT 语义在堆之前确定）；`aggregate` 路径的 `order` 同样在 `finish` 计算。`w_end` 计算与最终切片逐项核对过：`offset >= n` 时窗口取 n 回退全排，`limit<0`/超界取 n 回退全排，只有 `0 < w_end <= n/4` 才进堆。`top_k_select` 自己再防御 `k==0 || k>=n` 直接返回。负 `offset`/`limit` 在切片前返回 `BadLimit`。
- **与向量/指标/EXPLAIN 的接线**：向量精确路径 `scan_table` 返回全表行后，`finish` 的堆优化对所有 `ORDER BY ... LIMIT k` 查询生效（不限于向量）；IVF 路径先用 `scan_table(vuse)` 缩小候选行并 `db.note_vector_scan(out.len())` 计入 `vec_index_scans/vec_candidates`，再在候选上跑同一套 `finish` 排序（候选数 c 若满足 c/4 阈值同样走堆）。`EXPLAIN` 只打印计划，`EXPLAIN ANALYZE` 真执行并附 `Execution: N rows in Xus`，若有向量扫描再附 `Vector: C candidates in S scans`；堆本身没有单独计数器，靠行数与耗时对照。

## 5 在本仓库的演进

- **Zig 参考实现**：`55a3dbe` 精确 KNN 先以全排序分页立基线；`779f1ce` 加有界堆 `topKSelect/siftDownIdx/OrderCtx.lessIdx` 与 `vec_index_scans/vec_candidates` 计数器，并确立 `k <= n/4` 门控与 `OrderCtx` 共用比较器的防漂移做法；`58cf3b0` 加 `EXPLAIN ANALYZE` 实际行数/耗时/候选数；`506addb` 修 IVF NULL 行一致性并补指标/解析诚实度（Top-K 与向量共享排序语义，因此也间接受益）。
- **Go 复查修复（Rust 移植 `fbaf754` 继承）**：规范 REAL `-0.0/+0.0` 编码保证 `ORDER BY`/索引值与 SQL 数值比较一致；索引零命中时回退顺序扫描以保留残余谓词错误——这些影响进入排序前后的行集合，Rust 移植全部继承并在 `review.rs` 留回归测试。
- **Rust 完整移植 `fbaf754`**：`top_k_select` 重写为下标堆 + `Vec<Option<WorkRow>>` 所有权转移（不 clone 行），tie 用输入下标显式决胜；全排序走稳定的 `sort_by`；`finish` 门控和 OFFSET 窗口沿用；`EXPLAIN ANALYZE` 用 `Instant::now()` 计时并读 `DB::get_metrics()` 前后差值。`c2c5a15`补齐 KV 懒迭代器与旧 SST 重开，保证排序前的扫描/快照迭代稳定；`6a0ad94`/`807fb27` 属 Raft 侧无直接改动。

## 6 动手玩

```sh
# 堆路径 vs 全排序：LIMIT 5 vs LIMIT 40、LIMIT 3 OFFSET 2 逐行一致
cargo test -p furnacedb-sql --lib top_k_heap_matches_full_sort_on_tie_free_data
# 精确 KNN 排序分页基线
cargo test -p furnacedb-sql --lib vector_exact_knn_via_order_by_distance
# EXPLAIN/ANALYZE 与向量计划
cargo test -p furnacedb-sql --lib sql_index_planner_and_explain
cargo test -p furnacedb-sql --lib explain_analyze_reports_actuals
# 基准：vecbench 固定种子 recall/延迟
cargo run -p furnacedb-cli -- vecbench /tmp/vecbench-topk 200
```

小实验（SQL + Rust 片段）：n=5 时 `LIMIT 2` 的窗口 2 ≤ 5/4=1 不成立（走全排序），把数据扩到 100 行后 `LIMIT 2` 才进入堆路径；无论哪条路径，`LIMIT` 与 `OFFSET` 结果都应与全量排序切片一致：

```rust
use furnacedb_kv::{DB, Options};
use furnacedb_sql::SQL;

let dir = std::env::temp_dir().join("topk-lab");
let _ = std::fs::remove_dir_all(&dir);
let db = DB::open(&dir, Options::for_tests()).unwrap();
let mut s = SQL::new(db);
s.exec("CREATE TABLE t (id INTEGER PRIMARY KEY, k INTEGER);").unwrap();
s.exec("INSERT INTO t VALUES (0,10),(1,20),(2,5),(3,30),(4,1);").unwrap();
let small = s.query("SELECT id FROM t ORDER BY k LIMIT 2;").unwrap();
let full = s.query("SELECT id FROM t ORDER BY k;").unwrap();
assert_eq!(small.rows.len(), 2);
assert_eq!(small.rows[0], full.rows[0]);
let off = s.query("SELECT id FROM t ORDER BY k LIMIT 2 OFFSET 1;").unwrap();
assert_eq!(off.rows[0], full.rows[1]);
```

## 7 自测 3 问

<details><summary>1. 为什么堆里存行下标，而不是直接存 `WorkRow`？</summary>`WorkRow` 拥有 `Scope`（一组 `Binding`/`Value`）和输出值，移动它要搬大量 `Vec`/枚举；堆只交换 `usize` 下标，比较时按需查 `rows[idx].order`，交换成本 O(1)。最后重排用 `Vec<Option<WorkRow>>` + `take()` 把行所有权搬一次，不发生深拷贝。</details>
<details><summary>2. 为什么 `w_end > n/4` 就回退全排序？`OFFSET` 为什么按 `offset + limit` 进窗口？</summary>k 接近 n 时 O(n log k) 与 O(n log n) 同阶，堆还多一次建堆/收尾/拼接的常数开销，所以门控限制小窗口才用堆。`LIMIT limit OFFSET offset` 需要的是全局排序后的 `[offset, offset+limit)` 区间；只保留 limit 行会丢掉 offset 之前的前缀，因此堆选择的 k 必须是 `offset + limit`，之后再切掉前 offset 行。</details>
<details><summary>3. Top-K 堆和 IVF 的 `nprobe` 分别影响什么？</summary>Top-K 堆只优化排序阶段（把 O(n log n) 变成 O(n log k)），不改变候选集合，也不减少每行距离计算（精确路径仍全表求距）；IVF 的 `nprobe/lists` 决定候选集合大小，影响召回与扫描/求距行数，近似只可能漏候选。两者正交：IVF 缩小候选后，候选上的排序仍可继续享受 Top-K 堆。</details>

## 8 误区与扩展

- **误解“堆总比全排序快”**：错。k 接近 n 时堆的渐近优势消失而常数更大；门控 `k <= n/4` 正是“只赚不亏”的边界，负 limit/空窗口等边界保守回退全排。
- **误解“堆会打乱并列顺序”**：错。`less_idx` 在全部排序键相等时用输入下标 `a < b` 决胜，`order_compare` 返回 `Equal` 交给稳定 `sort_by` 保持原序，两条路径对 tie 都是同一套确定顺序；测试用无 tie 数据是为了让断言更直观，并不代表 tie 无定义。
- **误解“Top-K 能提升向量召回”**：错。它只加速/稳定排序，不改变哪些行进入排序；召回由 IVF 的 `nprobe/lists` 与规划器是否启用索引决定。
- **误解“用了堆就不算距离了”**：错。精确路径在 `project`/`finish` 之前已为每行求值排序键（距离），堆省的是比较与排序；要少算距离必须靠索引候选窄化或 WHERE 过滤前置（后者在本仓候选窄化之后执行，见 `vector-search.md`）。
- 继续读：向量检索 `vector-search.md`；结构侧 `../.data-structures/secondary-index.md`；用户故事 `../docs/24-向量检索-IVF索引.md`；手记 `../.commit/779f1ce-topk-metrics.md`、`../.commit/55a3dbe-vec-type-knn.md`、`../.commit/58cf3b0-explain-analyze.md`、`../.commit/506addb-review-hardening.md`、`../.commit/fbaf754-rust-port.md`。
