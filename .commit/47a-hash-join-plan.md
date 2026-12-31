# Hash Equi-Join 规划与桶键：只保证无假阴性

> 对应 issue：#47（PR-47A）。

## 为什么先隔离规划

Hash Join 的正确性风险集中在“哪些谓词能哈希 + 跨类型数值如何进桶 + 候选对是否复评 ON”。
把纯规划/编码放到 `select/plan/join.rs` 并独立单测，便于 47B 的算子直接消费并保持可审计。

## 关键不变量

- 仅从 `ON` 顶层 AND 提取**限定别名、直接列引用**的等值对；左右类型为同类型
  Text/Text、Blob/Blob 或任意 Integer/Real 数值组合；Expression key、未限定列、`<`/`OR`
  一律回退 NestedLoop。
- 整个 `ON` 必须通过多表版 `expr_may_error_with`（保守判错）；可能报错的 ON 回退
  NestedLoop，避免哈希跳过候选对隐藏错误。
- `residual_on` 永远保存完整原始 ON；桶键允许假阳性（例如接近 2^53 的相邻整数转 f64 后
  同桶），算子必须复评 ON 排除，但绝不允许假阴性：SQL 相等的值必得同桶。
- Numeric 桶：Integer/Real 统一转 f64 bits，`-0.0` 规范化为 `+0.0`，NULL 返回 None；
  Text/Blob 分 tag + u64 长度 + 字节；多键顺序拼接无歧义。
- 左表集合支持多级 JOIN 的前序别名，操作数反向（`u.tid = t.id`）自动定向。

## 验证

- 单测：键编码等价/无假阴性、f64 精度碰撞允许假阳性、NULL、±0、Text/Blob tag、多键
  帧消歧；规划器提取多键/反向操作数，并拒绝非等值、未限定列、跨类型、表达式 key、
  含 `1/0` 的 ON。
