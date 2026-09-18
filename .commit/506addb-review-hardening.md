# 合后复查：NULL 一致性 bug + 初始化顺序/诚实度修补

> 对应 `main` 提交 `506addb`。一句话：合并后把新代码逐段重读一遍，
> 抓到 1 个真一致性 bug、1 个潜伏 UAF、5 处诚实度/鲁棒性修补，
> 外加一次自我纠正（详见§4）。

## 1. 为什么做

大合并后（向量栈 + 11 个跟进提交）必须有一次不信任式重读：写代码时的
假设要逐条复核。范围：finish/Top-K、planner、REINDEX、close、退避、
ANALYZE、vec 编解码、vecbench 所有权。

## 2. 修了什么

- **真 bug（P0）：IVF 丢 NULL 行**。精确路径 `NULL` 排最前（`null < all`），
  但帖子里没有 NULL 行——建索引后 `ORDER BY distance LIMIT k` 静默丢掉本该
  排最前的行（错行，不是召回）。修：保留帖子表 `null_list`（u32 max）、
  `buildVectorPosting` 永不跳过、候选扫描必含 null 表、ORDER BY 重排保精确。
  回归测试用开关法证明（关修复红 1 个、开全绿）。
- **潜伏 UAF**：`trainVectorIndex` 里 `tmpcols` 的 defer 在元素 dupe 前 armed，
  dupe 一抛就是 free 未初始化内存。修：块作用域 errdefer（元素先行，数组殿后）。
- **老遗留 OOM 泄漏**：`finish()` 排序键构造循环中途 OOM，前面行的 key 数组
  无人释放。修：errdefer 中和，等 owner deinit。
- **DoS 面**：`parseText` 超长字面量先攒几百万 float 才报错——解析中即按
  `max_dims` 截断。
- **诚实度**：ANALYZE 时钟回拨夹零（不打负耗时）；vecbench 分母按基线实长
  （小 n 不再虚低 recall）；`metricDist` 四处 bare catch 改穷举 switch
  （未来加误差变体必先过编译）。
- **注释纠错**：见§4。

## 3. 复核通过（无问题）的清单

close/syncAll（dirty 只两处读）、退避循环（饱和/抖动/复位）、planner
（probe 零泄漏路径全走通）、vecbench 所有权（defers 全覆盖）、拆分逐字性
（`cmpValues` 抽查）、Top-K 门与切片器公式一致。

## 4. 自我纠正（诚实声明的核心）

- 本轮中途我曾断言“老代码 errdefer+append 有 double-free”，复核 Zig 块作用域
  语义后确认**该断言错误**（块正常结束即取消，不跨轮）——改写只是风格统一，
  提交信息与注释已更正，不把等价重构包装成修 bug。
- 验证：全量 + 种子 1..6 + crash-loop 10/10 + vecbench 实跑 + fmt，
  全部在 `main` 合后状态重跑。
