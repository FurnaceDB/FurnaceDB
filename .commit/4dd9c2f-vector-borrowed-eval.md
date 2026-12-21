# 别再为每行距离造三份 `Vec<f32>`：借用式向量求值

> 提交：`4dd9c2f` —— `crates/furnacedb-sql/src/vec_glue.rs` 新增
> `vec_dims`；`crates/furnacedb-sql/src/eval.rs` 新增 `VecOperandBytes` /
> `VecOperand` / `coerce_vec_operand`，距离函数改用借用视图与字节；
> 公开 `vec_operand` 签名与语义保持兼容。

## 为什么做

`ORDER BY l2_distance(emb, '[0,0]')` 对每一行/候选执行一次距离求值；原实现：

1. `vec_operand(&items[0], None)` 对 `Value::Vec` 调 `decode_vec` 分配一份
   `Vec<f32>` 做校验，再把 canonical bytes `.clone()`；
2. `decode_vec(&a)` 为取维度再解一份 `Vec<f32>`；
3. `vec_operand(&items[1], Some(adims))` 再处理第二操作数（文本会 parse 出 canonical
   bytes）；
4. `metric_distance` 内部 `vec::l2_sq/cosine/neg_inner` 再 `decode_view` 两侧。

即每行距离都会多分配 `Vec<f32>` 与一份 `Vec<u8>`，实际算法只需要校验结构与维度。

## 方案选择

- **缓存解析后的文本探针/常量折叠（不在本提交）**：需跨行求值状态或编译式
  evaluator，会触及“0 行时是否求值非法常量”的错误时机，改动面大。
- **继续返回 owned `Vec<u8>`（弃）**：`VecOperand` 仍会克隆每个 `Value::Vec`。
- **新增私有 `coerce_vec_operand` 返回 `VecOperand<'a>`（采用）**：
  - `VecOperandBytes<'a>::Borrowed(&'a [u8])` 用于 `Value::Vec`（零拷贝）；
  - `Owned(Vec<u8>)` 用于 `Value::Text` 解析出的 canonical bytes；
  - `dims` 由 `vec_glue::vec_dims` 通过 `vec::decode_view` 只读校验得到，不构造
    `Vec<f32>`；`expect_dims` 不符仍返回 `DimensionMismatch`；
  - 距离仍调用 `vec_glue::metric_distance` → `furnacedb-vec` 原有 `l2_sq/cosine/
    neg_inner`，浮点运算顺序与错误与参考实现一致。
- **公开 `vec_operand` 保持原 API**：内部复用 `coerce_vec_operand` 转成 `Vec<u8>`，
  对外签名/错误语义不变。

## 关键机制 / 边界

- `eval_scalar_func` 距离分支：`a = coerce_vec_operand(items[0], None)`；用 `a.dims`
  约束 `b = coerce_vec_operand(items[1], Some(a.dims))`；`metric_distance(metric,
  a.as_slice(), b.as_slice())`；L2 仍在 SQL 展示层 `sqrt`，其它 metric 直接返回。
- 求值顺序保持：先处理第一操作数、再以其维度约束第二操作数；NULL 仍提前返回
  `Value::Null`；错误仍为 `BadVector`/`DimensionMismatch`/`TypeMismatch`/`ZeroNorm`。
- 既有 `tests/frontend.rs:eval_vector_distance_functions` 覆盖三种 metric、文本/
  Vec/Null/维度不匹配/坏文本/零范数/arity 与 `vec_operand` 文本解析，本提交直接
  通过，无需改变断言。

## 诚实声明

- 文本探针字面量仍每行 `parse_text` 一次（分配 canonical bytes）；只消除了
  `Value::Vec` 的克隆与多份 `Vec<f32>` 临时分配，没有做跨行常量缓存/编译。
- 仅 SQL 向量距离求值；不含 IVF 多前缀扫描、批量回表、哈希连接、聚合、KV/Blob、
  清理或 Raft 测试修复。文档仅更新 `vector-search.md`/`sql.md`/`README`/`docs25`
  中距离求值相关描述；全局测试计数保持主线基线。

## 验证

- `cargo test -p furnacedb-sql --offline`：76 passed / 0 failed。
- `cargo test --workspace --offline`：439 passed / 0 failed。
- `cargo fmt --all -- --check`、`cargo clippy --workspace --all-targets --all-features --offline` 通过。
