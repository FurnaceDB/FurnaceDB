# 让 SQL 少跑空路：批量回表、安全等值哈希连接与聚合去重

> 提交：`e0f1aaa` —— `crates/furnacedb-txn/src/lib.rs` 新增 `Txn::get_many`；
> `crates/furnacedb-sql/src/exec.rs` 新增 `s_scan_values`/`s_get_many`，索引与
> IVF 分支改为收集 rowkey 后批量回表；`crates/furnacedb-sql/src/select.rs` 新增
> `try_hash_join`、`build_rows`/`project` 移动代替克隆、`collect_aggs` 去重；
> `crates/furnacedb-sql/src/tests/review.rs` 新增 2 个回归测试（事务层另加
> `txn_get_many_matches_point_get_with_overlay`）。

## 为什么做

SQL 查询的结果正确性已经稳定，但读路径仍有四类可测的重复劳动：

1. **逐行回表锁开销**：`scan_table` 的二级索引分支和 IVF 分支都是
   `前缀扫描得到 rowkey → 对每个 rowkey 调 self.s_get → decode_scope`。
   非事务模式每个 `s_get` 都重新抢一次 DB 锁；一个索引命中 1000 行就是
   1000 次加锁 + 1000 次独立点查。数据库明明提供了同一份快照，却按行拆散。
2. **扫描时复制没用的 key**：索引条目与向量 posting 扫描只需要值（rowkey）
   或行值本身，`s_scan` 却逐条 `.to_vec()` key 和 value，回表时又把 rowkey
   再拷贝一份。
3. **JOIN 永远嵌套循环**：`bind_table` 对 `INNER JOIN ... ON` 逐对
   `merge_scopes(lrow, rrow)` + `eval_where(on)`，O(n×m) 次整行深拷贝和表达式
   求值；最常见的 `a.x = b.y` 等值连接完全可以用哈希表降到平均 O(n+m)。
4. **整行重复 clone 与重复聚合**：`build_rows` 对单表也先 `merge_scopes(空, 行)`
   克隆整行，WHERE 过滤再 clone 命中行，`project` 又 clone 一份 scope 进
   `WorkRow`；`aggregate` 收集聚合表达式时同一个 `COUNT(*)`/`SUM(v)` 在 SELECT
   和 HAVING 中出现几次就 `accum_agg` 几次。

另外，向量查询先扫完 posting 再逐条取行与索引回表是同一模式；先收齐所有候选
rowkey 再批量取行，还能让每行只 `decode_scope` 一次。

## 方案是怎么选出来的

1. **在 SQL 层用一个 Mutex 把多个 `s_get` 包起来（弃）** —— SQL 层拿不到
   DB 内部锁；`DB::apply/get` 各自加锁，无法原子化。应当在 KV 层提供批量接口。
2. **给 DB 加通用多点读并保持返回值顺序/逐项错误（采用）** ——
   `DB::get_many`/`get_many_at` 在一次 DB 锁内固定快照后逐 key 调
   `get_at_locked`。不按 key 排序、不去重，输出与输入逐项对齐；缺失/错误只影响
   对应槽位，调用方保持原顺序检查。事务层 `Txn::get_many` 先挑出真正需要基表
   快照的 key（不在镜像中，或镜像只有 MERGE 无 base），一次 `get_many_at` 取回，
   再用原有 `materialize` 叠镜像，严格保持 read-your-writes 与错误优先级。
3. **批量取行改用 range 扫描（弃）** —— 索引行/向量候选的 rowkey 可能分散在
   主键空间各处，扫整个表前缀比逐点取行更贵，还会读无关行。
4. **新增 `s_scan_values` 只返回值（采用）** —— `s_scan` 仍保留给需要 key 的
   目录/测试代码；索引/向量/全表行扫描只需 value，省掉每条 key 的堆分配。
5. **JOIN 只支持一种简单形状，其余全部回退（采用）** —— `try_hash_join` 要求：
   - `ON` 恰好是 `Expr::Binary { op: Eq, left: Column, right: Column }`；
   - 两列都带显式表别名，一边是当前 join 右表别名，另一边属于已存在的左表别名；
   - 两边列在 schema 中存在、声明类型相同且属于 INTEGER/REAL/TEXT/BLOB；
   - 两侧/所有行的绑定位置与 schema 类型完全一致；Real 必须有限，`-0.0` 归一为
     `+0.0` 与 `cmp_values` 数值相等语义一致；NULL 不进入哈希表（SQL `NULL = ...`
     非真）。
   任何条件不满足（混合数型 Integer=Real、向量列、表达式 ON、复合 ON、类型
   异常/缺绑定）立即返回 `None`，由原嵌套循环处理——包括 `eval_where` 的完整
   类型错误与执行顺序。哈希桶保存右侧行下标（按原顺序 push），左侧按原顺序
   探测，因此输出顺序与嵌套循环完全相同。
6. **用 UNIQUE 索引/外键做 JOIN 优化（弃）** —— SQL 层没有外键元数据，且
   join 表已全表扫进内存；先做通用哈希连接已覆盖主要成本，不引入额外 planner
   状态。
7. **单表也走通用 merge_scopes（放弃）** —— `build_rows` 现在 `mem::take`
   首表 `rows`，直接在原 Vec 上做 WHERE 保留判断（移动命中行）而不是 clone；
   `project` 无聚合分支直接消耗 `rows` 把 `scope` 移进 `WorkRow`。这样一次
   单表全扫从“2~3 次整行深拷贝”降为“0 次额外整行拷贝”（行构建本身除外）。
8. **聚合结果按表达式去重而非只缓存计算结果（采用）** —— `collect_aggs`
   在收集时用已有 `expr_eql` 检查重复，避免同一聚合在 `accum_agg` 中重复遍历
   组内成员；重复聚合表达式只算一次状态，输出阶段仍按位置取值。

## 关键机制

- **`DB::get_many` / `DB::get_many_at`（`crates/furnacedb-kv/src/db.rs`）**
  - 返回 `Vec<Result<Vec<u8>>>`，长度与输入一一对应；`get_many` 在锁内读取一次
    `g.last_seq`，同一批共享快照；`get_many_at` 使用调用方 pinned 快照。
  - 空输入返回空 Vec；关闭的 DB 每个 key 返回 `Err(Error::Closed)`（由
    `get_at_locked` 的 `check_open` 产生）。
- **`Txn::get_many`（`crates/furnacedb-txn/src/lib.rs`）**
  - 检查事务 active；若已关闭则每个 key 返回 `Err(Error::TxnClosed)`。
  - 先遍历 mirror 判断哪些 key 需要基表值：不在 mirror → 需要；mirror 有记录
    但 `base.is_none() && !deleted && !merges.is_empty()` → 需要；显式 base、纯
    delete、空 merge 不需要基表。需要基表的 key 拼成 `base_keys`，一次调用
    `db.get_many_at(&base_keys, self.begin_seq)`。
  - 再按原 key 顺序生成结果：镜像 merge 有 base 走 `materialize(Some(base), m)`，
    基表 NotFound 时走 `materialize(None, m)`；其他镜像状态 `materialize(None, m)`；
    无镜像 key 直接用基表结果（`NotFound` 保留为 `Error::Kv(NotFound)`）。
    这样与逐条 `Txn::get` 的语义/错误值完全一致。
- **SQL 批量化（`exec.rs`）**
  - `s_scan_values(prefix)`：事务下调用 `Txn::scan_prefix` 只取 value；非事务下
    建 `DB::new_iter` 前缀迭代器只克隆 `it.value()`，仍检查 `it.err()` 返回
    `Error::Kv`。
  - `s_get_many(keys)`：空输入短路；事务内把 `Txn::get_many` 的
    `Error::Kv(NotFound)` 映射为 `None`，其他错误 `translate_txn_err`；非事务
    把 `DB::get_many` 的 `NotFound` 映射 `None`，其他错误包成 `Error::Kv`。
  - 二级索引：`s_scan_values(index_prefix)` 得 rowkeys → `s_get_many` 一次取行
    → 按原顺序逐行检查 `None` 即 `Corruption` 并 `decode_scope`；若 0 命中
    （`out.is_empty()`）仍回退一次全表扫，保留残余 WHERE 的类型错误/除零语义。
  - IVF：先 `s_scan_values(NULL_LIST 前缀)`，再对每个 `nearest_lists` 结果追加
    `s_scan_values(list 前缀)` 到同一个 `row_keys`；一次 `s_get_many` 取全部行，
    每行 `decode_scope` 一次并保持候选顺序（NULL 在前、list 顺序不变），最后
    `note_vector_scan(out.len())`。任何 posting 指向缺失行仍报 `Corruption`。
  - 全表扫描：`s_scan_values(row_prefix)` 后逐值 `decode_scope`。
- **哈希连接（`select.rs`）**
  - `join_key(v, ctype)`：Null→`Some(None)`（跳过）；Integer→大端 i64 字节；
    Real→若 `!is_finite()` 返回 `None`（回退），`-0.0` 归一为 `0.0` 后取 bits；
    Text/Blob→原字节；其余/类型不符→`None`（回退）。
  - `binding_index(scope, table, col)` 按 `(binding.table, binding.col)` 找位置；
    开工前用首行确定位置，逐行核对每个待连接行确实在该位置拥有 `(alias,col)`
    且类型匹配；任何偏差回退嵌套循环。
  - 右表建 `HashMap<Vec<u8>, Vec<usize>>`，左表按顺序探测，命中则按右表原下标
    顺序 `merge_scopes`；由于只在简单等值列上使用，不会跳过 ON 中其他可能报错
    的表达式（其余形状根本没进哈希路径）。
- **聚合与内存移动（`select.rs`）**
  - `collect_aggs` 对 `Expr::Agg` 用 `expr_eql` 去重；`aggregate` 的
    `agg_items` 与 `states` 一一对应。
  - `build_rows(&mut [BoundTable])`：首表 `std::mem::take`，其余表做笛卡尔积；
    任一表空则清空短路；WHERE 消耗 `out` 并把命中行移动进 `kept`。
  - `project` 非聚合分支消耗 `rows`，`for scope in rows` 后把 `scope` 直接
    移入 `WorkRow`，条件读取用 `&scope`。
- **新增回归测试**
  - `txn_get_many_matches_point_get_with_overlay`：覆盖快照基值、set/delete/
    merge、缺失 key、空输入、提交后可见性，并逐项对比 `Txn::get`。
  - `sql_hash_join_handles_nulls_duplicates_and_falls_back_cleanly`：整数/文本
    键、ON 两侧方向、重复键、NULL 不匹配、复合 ON 与 `l.k + 0 = r.k` 的回退、
    GROUP BY 聚合。
  - `sql_batched_fetches_see_transaction_overlay_and_aggregate_dedup`：索引批量
    回表在事务 overlay 中看到 UPDATE/INSERT 且提交后仍正确；重复 SUM/COUNT
    聚合结果；向量 IVF 查询在事务中看到新插入行、ROLLBACK 后恢复；覆盖
    `s_get_many` 的 autocommit 与 `Txn::get_many` 两条路径。

## 过程中抓到的 bug / 边界

- **事务批量取基值不能漏掉“需要基表的镜像”**：仅按“key 不在 mirror”取基值会
  漏掉 `MERGE` 叠快照基值的情况；`needs_base` 精确覆盖 `base.is_none() &&
  !deleted && !merges.is_empty()`，并用 `materialize` 既有逻辑处理基值缺失。
- **批量快照一致性与旧逐行行为差异**：以前逐行 `s_get` 在大并发写之间可能读到
  不同 `last_seq`；批量版本在单锁内固定一次 `last_seq`，更符合一条查询的一致
  快照语义，且测试断言仍通过。显式事务继续用 `begin_seq` 不改变 SI。
- **索引 0 命中回退不能被批量化绕过**：批量后若 `row_keys` 为空，仍要进入原
  `scan_table(schema, None, None)` 全扫路径，否则 `WHERE i = 5 AND 1/0 = 1`
  这类残余谓词错误会消失（已有 `sql_index_seek_zero_rows_still_raises_residual_errors`
  钉住）。
- **哈希连接类型边界**：Integer/Real 混合列不能用同一字节键（比较语义是数值
  提升），向量列 `cmp_values` 会报 `TypeMismatch`，非有限 Real 与 -0.0 语义
  特殊；因此只对声明类型相同的 INTEGER/TEXT/BLOB/有限 REAL 建哈希，`-0.0`
  归一到 `+0.0`，其余全部回退嵌套循环。右表为空/左表为空直接返回空结果，
  与嵌套循环一致（没有行对就没有 ON 求值）。
- **ON 两列方向**：SQL 里 `o.uid = u.id` 与 `u.id = o.uid` 都常见；检测当前
  join 右表别名落在哪一侧并交换左右角色，两类测试都覆盖。
- **聚合去重不能改变嵌套/未分组检查顺序**：去重只在 `collect_aggs` 收集阶段，
  `require_grouped_expr`、`NotGrouped`、`HAVING` 逻辑保持不变；已有 group/having
  测试全部通过。

## 验证矩阵

- `cargo fmt --all -- --check`（通过）
- `cargo clippy --workspace --all-targets --all-features --offline`（0 警告）
- `RUSTDOCFLAGS="-D warnings" cargo doc --workspace --no-deps --offline`（通过）
- `cargo test --workspace --offline` 与 `--release`：**447 passed、0 failed、0 ignored**
- `FURNACE_SEED=1..6 cargo test --workspace --offline`：各 **447/447**
- `BIN=./target/release/furnacedb ./scripts/crash-loop.sh 10`：10/10
- 跨语言互操作脚本：DB / SQL / SQ8 向量索引 / checkpoint / 四种压缩全通过
- 文档链接审计：docs / .algorithms / .data-structures / README 0 死链

## 诚实声明

- `try_hash_join` 仅优化单列等值 `INNER JOIN`；多条件 ON、非等值、混合数型列、
  向量列、无显式别名等仍走原嵌套循环，复杂度 O(n×m) 不变。JOIN 结果仍全部
  物化在内存，没有流式/外排 join。
- `DB::get_many` 只是“同一把 DB 锁内循环 `get_at_locked`”，没有做跨 key 的
  reader/块访问排序或 Bloom 联合剪枝；主要节省的是锁获取、统一快照与配合
  reader 池/解码缓存后的重复打开。重复 key 会重复查询。
- 批量回表改变了错误优先级吗？在正常数据（posting/索引均指向存在的行）下
  结果、顺序、指标计数与逐条路径一致；若数据损坏且同时存在多个坏 posting，
  以前可能在扫到后续 posting 前先返回前一个缺失行错误，现在会先完成所有
  posting 前缀扫描再按顺序检查回表结果；两者都是 `Corruption`，但若扫描本身
  报 I/O 错误，错误来源可能与旧顺序不同。
- 单表全扫只去掉 clone，没有把 WHERE 下推到迭代器/跳过未命中块；复杂表达式
  求值成本仍在。聚合去重只对完全相同表达式生效，没有公共子表达式优化。
- 未改变 SQL 键布局、向量键布局、事务冲突协议或既有错误语义；无第三方依赖、
  无 `unsafe`。
