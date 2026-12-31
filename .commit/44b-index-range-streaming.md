# 二级索引范围与流式 LIMIT：先缩候选，再早停

> 对应 issue：#44（PR-44B）· 依赖 PR-44A；不改存储格式。

## 为什么做

PR-44A 解决了主键点/范围，但二级索引仍只支持前导全等值；并且 `LIMIT` 仍先把所有匹配行
物化到 `Vec<Scope>` 再截断。对大表 `WHERE pk... ORDER BY pk LIMIT k` 来说扫描/内存都浪费。

## 关键设计

1. **同索引扩展而非换索引**：先按旧规则算 `IndexUse`，再尝试 `plan_index_range`；若范围计划
   针对同一个索引且等值前缀长度一致，就用 `IndexRangeScan` 替换原等值 seek，保留既有索引
   选择优先级（PK > 同索引范围扩展 > 旧等值索引 > 向量 > 独立索引范围 > 顺序扫描）。
2. **范围后缀编码**：二级索引 key 列编码为 `0x01 || encode_ordered(value)`；数值范围先换算成
   该后缀空间 `[lower, upper)`，再拼到等值前缀后，并 clamp 到 `prefix_successor(index_prefix)`
   索引族上界。Text/Blob 仍只用于等值前缀，不做字典序范围。Integer 列与 Real 字面量沿用
   PR-44A 的“首个包含/首个排除整数”保守阈值与 `|r| >= 2^53` 回退。
3. **流式行源**：`TableRowStream` 支持 PK 点（有序 key + 缺失即跳过）、PK 范围、索引范围
   （命中 row_key 再点取行）、顺序扫描；事务路径复用 `TxnScanIter` 自有快照 pin，自动提交
   路径用 `DbIterator`。打开时登记与原扫描相同的保守读前缀。
4. **早停门禁**：仅单表、无 JOIN/视图/DISTINCT/GROUP/HAVING/锁，WHERE 与 SELECT 表达式通过
   `expr_may_error`/`scalar_may_error`，ORDER BY 为空或单列数值主键 ASC 时才走流式。索引范围
   遍历顺序是索引序，带 ORDER BY PK 时回退，避免错误早停；Text/Blob 主键与 DESC 同样回退。
   `ORDER BY` 列名被输出别名遮蔽时保守回退。
5. **窗口与语义**：流式过滤 WHERE、跳过 OFFSET、只收集 LIMIT 个 `Scope`，再把窗口交给既有
   `project`/`finish`（ORDER BY 排序/类型推断/别名/星号展开全部复用），把 OFFSET 清零避免二次
   偏移。`LIMIT 0` 仍保留列元数据但不读行。跳过行不求值投影/WHERE 由安全门禁保证无错误隐藏。

## 防住的坑

- 索引范围 `<=` / `<` 上界容易错：统一由 `0x01||enc(v)` 的后缀半开边界推导，并在测试覆盖
  `Between`、`< 7`、`> 5`、前导范围、多列等值前缀；测试断言索引序（`b=5 ids 1,3` 在 `b=7 id 2`
  之前）而非主键序。
- 负字面量/溢出：整数 Real 边界严格限制在 `|r| < 2^53`；无法安全换算的谓词忽略裁剪，由残差
  WHERE 兜底，宁可不剪不漏行。
- 安全门禁失败必须回退旧路径：`1/0` 投影/WHERE 在 LIMIT 1/0 下仍按旧语义报错；强制类型错误
  的残差测试保持通过。
- 流式窗口列元数据：空窗口仍靠 `BoundTable.schema` 展开 `*`，`LIMIT 0` 返回正确列名与空行。

## 验证

- 新增测试覆盖：多列索引等值+下一列范围、单独前导索引范围、索引序输出、TEXT 主键 ORDER BY
  回退、DESC 回退、LIMIT/OFFSET/PK IN 排序、LIMIT 0 列元数据、危险表达式回退报错、事务内
  索引范围与 overlay/rollback。
- `cargo fmt --check`、`cargo clippy --workspace --all-targets`、全 workspace 测试（见 PR 检查）。
