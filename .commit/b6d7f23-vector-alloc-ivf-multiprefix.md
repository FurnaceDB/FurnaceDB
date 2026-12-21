# 给向量热路径减负：借用视图做距离、单迭代器多前缀扫描与 HashSet 主键去重

> 提交：`b6d7f23` —— `crates/furnacedb-sql/src/vec_glue.rs` 新增 `vec_dims`；
> `crates/furnacedb-sql/src/eval.rs` 距离函数改用借用操作数 `coerce_vec_operand`；
> `crates/furnacedb-sql/src/exec.rs` 新增 `s_scan_values_many`，IVF 扫描改用它，
> `exec_insert` 的语句内主键去重从线性 `pks.iter().any` 改为 `HashSet`；
> `crates/furnacedb-sql/src/tests/review.rs` 新增
> `sql_scan_values_many_preserves_prefix_order_and_overlay`。

## 为什么做

上一轮 PR #7 把 SQL 的批量回表和连接做顺之后，继续看查询热路径发现三处“正确但浪费”：

1. **每条候选的向量距离求值都在堆上乱分配**：`eval_scalar_func` 计算
   `l2_distance(emb, '[..]')` 时，先 `vec_operand` 把 `Value::Vec` 克隆成
   `Vec<u8>`，再 `decode_vec` 解成 `Vec<f32>` 只为拿维度，第二操作数又解一次，
   最后 `metric_distance` 内部又 `decode_view` 两次。`ORDER BY 距离` 对每行
   执行一次，全表 KNN 会平白产生几十万次小分配；IVF 候选多时同样明显。
2. **IVF 每个 posting 列表都重建一次 DB 惰性迭代器**：`scan_table` 的向量分支
   对 `NULL_LIST` + `nprobe` 个列表分别调 `s_scan_values(pfx)`；每次
   `DB::new_iter` 都要抢 DB 锁、重新装配各层表 reader/快照并重新 seek。
   `nprobe` 调大（例如 `nprobe == lists` 用于精确对拍）时，构造/析构迭代器的
   固定成本会明显上涨。
3. **多行 INSERT 的语句内主键去重是 O(n²)**：每行对已收集的 `pks` 做线性
   `pks.iter().any(|p| p == &kk)`；批量插入几千行时纯 CPU 平方放大。

## 方案是怎么选出来的

1. **缓存解析后的文本探针/整条 ORDER BY 表达式（本 PR 不做）** —— 需要跨行
   求值缓存或把表达式编译成带状态的 evaluator，牵涉错误求值时机（0 行时是否
   触发非法文本/类型错误）和别名/作用域替换，改动面远大于收益；先把每行重复的
   三份 `Vec<f32>` 分配去掉，风险小且立刻见效。
2. **`vec_operand` 继续返回拥有所有权的 `Vec<u8>`（仅优化内部实现）** ——
   仍会把每个 `Value::Vec` 克隆一遍；原因是公开 `vec_operand(Value) -> Result<Vec<u8>>`
   的签名要兼容，不能直接把借用暴露出去。采用内部 `coerce_vec_operand` 返回
   `VecOperand<'a>`：`Value::Vec` 借用切片，`Value::Text` 解析结果用 owned 枚举
   分支承接；公开 `vec_operand` 仍按原签名转成 `Vec<u8>`，外部行为不变。
3. **距离前用 `decode_view` 借出 view 算，不分配 `Vec<f32>`（采用）** ——
   新增 `vec_glue::vec_dims(buf) -> Result<u16>`，只做 `decode_view` 校验并返回
   `view.dims`，完全靠 `furnacedb-vec` 的既有边界检查，不复制算法；真正的距离
   仍调用 `vec_glue::metric_distance` → `furnacedb-vec` 的 `l2_sq/cosine/neg_inner`，
   保证 float 运算顺序/精度与参考实现逐位一致。
4. **把多个前缀拼成一个超长范围扫描（弃）** —— `NULL_LIST=0xFFFFFFFF` 与所选
   list 在 posting 族中可能相距很远，扩成一个连续范围会把未选中的列表也扫出来；
   逐前缀 seek 才只读候选。
5. **为每个前缀并行开线程扫（弃）** —— 会把多点读延迟藏起来但并发打开多个
   迭代器/快照，且结果顺序/错误冒泡需要额外合并；单迭代器按序 seek 已经省掉
   迭代器重建开销，也不增加并发下的锁竞争。
6. **`s_scan_values_many` 单迭代器多前缀（采用）** —— autocommit 下只
   `DB::new_iter(IterOptions { prefix: Some(family) })` 一次，把请求前缀排序去重，
   对每个唯一前缀 `it.seek_ge(pfx)` 后收集 `it.value()` 直到离开该前缀，再按
   原始请求顺序（重复前缀保留）拼回结果。事务内保持逐前缀 `Txn::scan_prefix`，
   因为需要叠加本事务的镜像/删除，走通用 overlay 路径最简单且零语义变化。
7. **INSERT 主键去重保持线性扫描（弃）** —— 直接换成 `HashSet<Vec<u8>>`：
   仍按行先 `s_get` 查数据库/事务快照重键，再 `pk_seen.insert` 查语句内重复，
   错误（`DuplicateKey`）出现顺序与原实现一致；只省去 O(n²) 字符串比较。

## 关键机制

- **借用向量操作数（`eval.rs`）**
  - `VecOperandBytes<'a> { Borrowed(&'a [u8]), Owned(Vec<u8>) }` +
    `VecOperand<'a> { bytes, dims }`；`coerce_vec_operand(v, expect_dims)`：
    - `Value::Vec(bytes)`：`vec_glue::vec_dims(bytes)?` 验证规范字节并取维度；
      若给了 `expect_dims` 且不符返回 `DimensionMismatch`；`Borrowed(bytes)`。
    - `Value::Text(text)`：UTF-8 校验 → `vec_glue::parse_text(s, expect_dims)` →
      `vec_glue::vec_dims(&owned)`；`Owned(owned)`。
    - 其他值（含 `Null` 在进入前已被判空返回 `Null`）返回 `TypeMismatch`。
  - `eval_scalar_func` 距离分支：
    `a = coerce_vec_operand(&items[0], None)?`；
    `b = coerce_vec_operand(&items[1], Some(a.dims))?`；
    `metric_distance(metric, a.as_slice(), b.as_slice())`；L2 仍 `sqrt` 后返回。
    全程只可能为文本探针解析分配一份 `Vec<u8>`；`Value::Vec` 零拷贝、零 `Vec<f32>`。
  - 公开 `vec_operand` 保留原签名，内部复用 `coerce_vec_operand`，确保兼容。
- **单迭代器多前缀扫描（`exec.rs:s_scan_values_many`）**
  - 输入 `family` 与 `prefixes: &[Vec<u8>]`；空 prefixes 直接 `Ok(vec![])`。
  - 事务内：循环 `self.s_scan_values(pfx)` 追加（每个内部走 `Txn::scan_prefix`）。
  - Autocommit：
    1. `(prefix, original_idx)` 按字节排序；合并相同前缀为 group，记录
       `group_of[orig_idx]`，因此不重复扫描重复前缀。
    2. `new_iter(IterOptions { prefix: Some(family.to_vec()), ..Default })` 只建
       一个惰性迭代器；对每个唯一前缀（升序）`seek_ge(pfx)`，在
       `it.valid() && it.key().starts_with(pfx)` 期间推入 `it.value().to_vec()` 并
       `it.next()`；检查 `it.err()` 转 `Error::Kv`。
    3. 统计每组被请求次数：只出现一次的组 `append` 移动结果；重复前缀组按出现
       次数克隆补齐；按原 `orig_idx` 顺序写回输出，保持调用方请求顺序。
  - `scan_table` 向量分支：构造 `prefixes = [NULL_LIST 前缀, 每个 nearest list 前缀]`
    （顺序与旧实现一致），调 `s_scan_values_many(&posting_family, &prefixes)`，
    随后仍是一次 `s_get_many` 批量回表、逐行 `decode_scope` 一次、
    `note_vector_scan(out.len())`。
- **INSERT 主键 `HashSet`（`exec.rs:exec_insert`）**
  - 原逻辑不变：首行前验证 `pk_index` 范围；每行 `row_key` → `s_get` 查 DB/事务
    overlay → 语句内重复检查 → `pks.push`。
  - 只把 `pks.iter().any` 换成 `pk_seen.insert(kk.clone())`；`pks` 仍保留顺序用于
    后续按 rows 写 `Sink`。
- **新增测试**：`sql_scan_values_many_preserves_prefix_order_and_overlay` 用裸
  KV 键模拟 posting 族：非事务下请求 `[2,1,2]` 返回 `[2a,1a,1b,2a]`（顺序/重复
  保留，未选中 list 3 不出现），空输入返回空；事务内 set 两个前缀下的新键后，
  结果按原请求顺序叠上 overlay，ROLLBACK 后回滚。

## 过程中抓到的 bug / 边界

- **排序扫描 ≠ 改变输出顺序**：如果直接把排序后的扫描结果返回，`NULL_LIST`
  会被排到 list 末尾且 `nearest_lists` 顺序会被打乱，可能改变同距离并列时的
  候选顺序/LIMIT tie 行为；实现保留 `group_of` 映射，按原请求顺序回填，重复
  前缀也按原次数出现。
- **借用 `groups.last_mut()` 与 `groups.len()` 的同时借用冲突**：Rust 借用检查
  报 E0502；改为先取 `let gi = groups.len() - 1` 下标再 `groups[gi]` 访问。
- **距离错误优先级**：原来的 `decode_vec` 两次额外校验不会产生不同错误类型，
  因为都是同一 `decode_view`；保留先校验/解析第一操作数、再以第一操作数维度
  约束第二操作数的顺序，维度不符仍返回 `DimensionMismatch`，坏 bytes/文本仍
  返回对应 `BadVector`/`Corruption`。
- **事务内多前缀不能合并成一次普通迭代器**：事务 overlay 不在 `DB::new_iter`
  的持久快照里，因此事务分支必须保留 `Txn::scan_prefix` 逐前缀合并；测试同时
  覆盖 autocommit 与事务 overlay 两条路径。

## 验证矩阵

- `cargo fmt --all -- --check`（通过）
- `cargo clippy --workspace --all-targets --all-features --offline`（0 警告）
- `RUSTDOCFLAGS="-D warnings" cargo doc --workspace --no-deps --offline`（通过）
- `cargo test --workspace --offline` 与 `--release`：**450 passed、0 failed、0 ignored**
- `FURNACE_SEED=1..6 cargo test --workspace --offline`：各 **450/450**
- `BIN=./target/release/furnacedb ./scripts/crash-loop.sh 10`：10/10
- 跨语言互操作脚本：DB / SQL / SQ8 向量索引 / checkpoint / 四种压缩全通过
- 文档相对 `.md` 链接审计：0 死链

## 诚实声明

- 文本探针 `'[0.1, 0.2]'` 仍在每行距离求值时 `parse_text` 一次；只去掉了
  `Value::Vec` 的克隆与三份 `Vec<f32>` 分配，并没有做跨行常量缓存/编译求值。
- `s_scan_values_many` 在 autocommit 下按排序后的前缀顺序扫描、再按请求顺序
  拼回；正常数据下结果完全一致，但如果 DB 在某些前缀区间有损坏，报错时先碰到
  的前缀可能与旧“按请求顺序逐前缀扫描”不同（最终都是 `Corruption`）。事务路径
  保持逐前缀请求顺序。
- 单迭代器多前缀仍需要对每个前缀调用 `seek_ge`（各层表块游标重新定位），只是
  省掉了每次重建 reader/snapshot/迭代器的固定开销；没有做块级预取或多线程扫描。
- INSERT 主键去重改 HashSet 需要每行多保留一份 `kk` 克隆（`pk_seen` + `pks`），
  在极小批量写入时多一次分配，但把大规模批量插入的 O(n²) 比较降为均摊 O(n)。
- 未改变 SQL 编码、向量编码、错误变体或事务协议；无 `unsafe`、无新依赖。
