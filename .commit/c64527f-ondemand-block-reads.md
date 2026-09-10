# 按需读块：点查不再为整表买单

> 提交：`c64527f` —— `src/sstable.zig`（`TableReader` 懒化）、
> `src/db.zig`（10 处 `ensureEntries` 路由）、测试与文档同步。
> 对应需求：“都要”之按需读块（README 曾诚实声明“无按需读”，本轮删掉这句）。

## 为什么做

读路径有个长期不对称：点查（`getChain`）先过 bloom，再对**全表解码后**
的条目二分——bloom 拦掉的表白花钱解码，大表点查一次就吃掉整表内存
（`BlockCache` 缓的还是整表原始字节，雪上加霜）。扫描/压缩本来就要全量，
不动；只把点查的账算清楚。

## 方案是怎么选出来的

1. **全量流式压缩路径（毙）**——压缩输入收集、校验、快照 GC 全要重写，
   动 10+ 处核心链路，收益却只在超大压缩场景。风险/收益比太差。
2. **解码块缓存（暂缓）**——`BlockCache` 改键为 `(file, offset)` 存解码块，
   涉及失效、驱逐、内存核算三件套。这轮先不要共享状态：点查解块不缓存，
   用完即扔，用 metrics 证明不够快再加。
3. **懒 open + 点查块寻址 + 全量 ensure（采用）**——`open` 只解析
   footer/filter/index（本来就要验 CRC 的部分）；`getChain` 经块索引二分
   定位，最多解两块进两槽 scratch 环；`Iterator`/压缩/校验/统计走
   `ensureEntries` 一次解完。行为零变化，内存/CPU 只减不增。

## 关键机制

- **块索引即路标**：index 条目是“块末键 → 句柄”，找 `last.user >= key`
  的首块；版本跨块只发生在块尾恰是目标 key 时（版本天然连续），此时
  多看下一块——两槽环正是为这个“至多两块”准备的，前向扫描永不驱逐脚下。
- **借用契约不变**：`Chain` 照样借出、调用方同步消费（`sstGetChain`
  注释原话）。scratch 翻页只发生在同 reader 的下一次点查，而调用方那时
  早已装配完 owned 结果——契约的每一字都没动。
- **字段改名当编译器用**：`entries` → `all_entries`，所有直引点当场编译
  失败，一个一个路由到 `ensureEntries`，漏一个都不可能（静默读空表才是
  真事故，慢只是账单）。
- **CRC 覆盖不丢**：数据块 CRC 从 open 时验改到访问时验；`checkLevels`、
  `verify`、`ingest` 全走 ensure 路径，坏块照样 loud。

## 过程中抓到的 bug（全是自己的）

1. **scratch 驱逐双重释放**：先释放旧槽再解码新块，解码失败时 errdefer
   又释放一次——修法：先置空再解码，失败即干净。
2. **终结分支的死代码**：`terminated=true` 后面又判 `!terminated`——重写成
   裸 `return`，终结即走。
3. **`toOwnedSlice` 后双 errdefer**：沿用本仓血泪模式，接管标志/作用域收窄
   处理（`project` 里同类问题上周刚交过学费）。
4. **测试数据违序**：40 个版本 seq 升序塞进 builder，被 `assert(有序)` 当场
   拍死——内部序是“同 user seq 降序”，测试反向生成。
5. **旧单测断言 open 即全解**：三处 `num_entries` 直读改 `ensure` 后读；
   `TableReader.iterator()` 改 fallible（静默空迭代比多写个 `try` 贵得多）。

## 验证矩阵

- **对等性测试**（新增）：双 reader（强制 eager 当 oracle）× 9 快照 × 12 探针
  键（含缺失键、前缀、40 版本跨块链、墓碑、未来版本），`getChain` +
 `isShadowed` 逐项相等；另断言点查前后 `entries_loaded` 为假、bloom 未中
  时 scratch 纹丝不动。
- **全量**：234 pass（0.17-dev 裸跑×2）+ `build test`/`build` 双工具链绿 +
 0.16 ReleaseSafe 绿 + 脏水/混沌种子矩阵。
- **stats 语义**：`stats()` 改 fallible（内部 ensure），`tableStats` 显式
  ensure 并重写注释——诊断函数返回常用 0 比费点 CPU 更坏。

## 诚实声明

- 解码块**不缓存**：热点 key 重复点查会重复解块。`BlockCache` 动键类型、
  加驱逐核算是下一步，先用 metrics 看命不命中再动手。
- `mayContainPrefix` 的前缀回退仍走全量（它本来就要扫全表，无回归）。
- `Iterator` 改 fallible 是公开 API 破坏（0.1.0 前，无兼容承诺，见本篇）。
