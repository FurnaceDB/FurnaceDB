# VECTOR 类型与精确 KNN：变体、编解码、距离函数

> 对应分支 `feat/vector` 提交 `55a3dbe`（P1）。向量栈三部曲之二：
> 类型进库、精确查询先行，不碰索引。

## 为什么做

P0 的字节要变成“一等公民”：`VECTOR(n)` 列、写入校验、距离函数、
`ORDER BY dist LIMIT k` 精确 Top-K。精确路径是后继一切近似方案的正确性
基线（P2 用“nprobe=lists ⟺ 精确一致”单测钉死），必须先立住。

## 方案是怎么选出来的

- parser：`VECTOR(n)`（dims 必填、1..4096 当场卡死；裸 VECTOR、0、超限全
  parse error）；`ColDef/ColSchema` 加 `vec_dims`。
- `Value.vec` 存规范字节：10+ 处 exhaustive switch 由编译器枚举（codec、
  序、hash、展示、CLI、测试），`deinit` 的 `else` 分支差点漏 free—— thinning
  hazard 全靠逐一核对。
- catalog tag 5 + dims 内联（老行字节一致、老二进制读新行走严格尾检查）；
  Value tag 5（decode 重验布局，hostile 行变 Corruption）。
- DDL 拒绝：向量 PK、非空 DEFAULT、普通索引含向量列（全 loud，P2 给出路）。
- 写入：text 字面量解析 + dims 核对（含跨表 INSERT..SELECT 的二次核对）；
  距离函数接受列/text/NULL（传播），文本探针让查询可内联。
- `l2_distance` 返回真欧氏（codec 内部平方，两层各取所需）。

## 关键机制

生活上像给指纹办身份证：先定尺码，`VECTOR(n)` 必带维度，裸证超限当场拒收；再定存法，统一压成规范字节；门禁三不许——不当主键、不带非空默认、不进普通索引；查人用量尺量远近，空值传染，全表量完排序取前几名即精确搜人。

代码上：`src/sql/sql_parse.zig:parseColType` 与 `src/sql/sql_parse.zig:ColDef` 吃维度入库；`src/sql/sql_value.zig:Value` 新增规范字节变体；`src/sql/sql_exec.zig:coerceForStore` 做字面量解析与二次核对，`src/sql/sql_exec.zig:vecDistanceFunc` 配 `src/sql/sql_exec.zig:vecOperand` 承接三距离函数，维度 mismatch 全 loud，排序加分页即基线。

## 过程中抓到的 bug

- **编解码错位**：encode 写 tag|dims|flags，decode 读成 tag|flags|…|dims，
  4 个单测全红；另补 `pos+2` 越界卫兵（直接索引会 panic）。
- **cosine 零向量**：测试集 `[0,0]` 行让整查询 ZeroNorm——设计行为（loud），
  测试改断言 + 另建无零表。

## 验证矩阵

- DDL/写入/KNN/NULL/跨重启 catalog 全链路单测；`FURNACE_SEED` 横扫在 P2 轮补齐。

## 诚实声明

- 精确 KNN 全表扫描 + 逐行求距，大表慢——这正是 P2（`9b26bae`）要解决的；
  本提交是基线，不是终点。
