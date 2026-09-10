# 合并语义从五处私刑收归一部法典

> 提交：`014ab8d` —— 新增 `src/merger.zig`（`Merger` vtable+默认逗号/
> 示例分号实现），`Options.merger_name`+`merger()` 选择，
> `IterOptions/db` 全链路走配置，`iterator.zig` 两处内联装配消除，
> 新增 `docs/pluggable-merger.md`。
> 对应需求：README 曾声明“Fixed merge operator”，与上游 Pebble 的可插拔
> Merger 对齐（本轮删掉那句）。

## 为什么做

合并语义（SET 基+merge 操作数拼成可见值）以逗号拼接硬编码在 5 处：db
跨层折叠、memtable/sstable 各一处、iterator 两处内联。改一处漏一处就是
一次“读放大事故”：flush 前后读到不一样的值；用户想换分隔/换 CRDT 语义
无门可入。不做会怎样：任何自定义合并需求都要 fork 五处代码，且 compaction
（只保留操作数）与读路径（装配）稍一错位就是静默数据分叉。

## 方案是怎么选出来的

1. **每个调用点加函数参数传 merger（毙）**——六个调用点签名 churn，
   batch/无 DB 场景还要到处传 default，一句话：为传参而传参，兼容性全碎。
2. **写时装配、读时直接取（毙）**——compaction 若提前装配，换算子后历史
   数据语义冻结，新旧混读必然分叉；且违背 Pebble“compaction 从不装配”
   的铁律，一句话：方向反了。
3. **字符串模板/分隔符配置（毙）**——只能换分隔符，表达不了“丢弃/求和/
   去重”类语义，一句话：把接口做成了配置项。
4. **纯函数 vtable + 读时装配（采用）**——`assemble(gpa, base,
   merges_newest_first)` 一个函数即全部契约；compaction 永远只搬操作数
   原文，换算子天然追溯既往；`IterOptions.merger` 搭车既有 options 通道，
   零签名 churn。

## 关键机制

比喻：以前五个衙门各有一本私刑账（五处拼接循环），量刑（分隔符、顺序）
全凭经办人记忆；现在收归一部法典（`Merger`），衙门只负责把卷宗（操作数
原文）原样归档，判的时候统一翻法典。改法典即改既往判决，但卷宗从不动。

代码位置：`Merger` vtable（`src/merger.zig:16`，确定性是唯一硬性契约）；
`appendComma` 默认实现（`:69`，newest-first 逆序消费拼 oldest-first）；
`semicolon_merger` 示例算子（`:89`，复用默认再换分隔，演示组合而非重写）；
`Options.merger()` 选择（`src/options.zig:89`，未知名回落默认）；
db 三处接线（`foldLevelChain`、两处 `newIter*`、`ingest` 外部迭代）；
iterator 双轨（借用/自有 `resolved`）删除，统一经 merger 拿自有缓冲、
null 回落普通拷贝；`util.assembleMergeChain`（`src/util.zig:448`）收为
默认实现的薄包装，旧调用点行为不变。

## 过程中抓到的 bug

1. **五处装配语义漂移风险（本篇主因）**：现象——iterator 内 set-case 与
   merge-only 链各手写一遍拼接循环，顺序/分隔任一处笔误即 flush 前后读值
   不一致；修法——两处内联删除，统一走 `opts.merger.assemble`，默认语义
   有且仅有一份实现（`appendComma`）。
2. **`resolved` 双轨的空悬**：旧 set-case 分借用/自有两条路，事后 `dupe`
   的归属极易错（本仓 `toOwnedSlice` 事故重灾区）。修法——merger 直接给
   自有缓冲，分支少一半；自定义算子返回 null（允许丢弃）时回落拷贝，
   保证函数全（total）。
3. **metamorphic 模型共享实现的诱惑**：若模型调同一份 `assemble`，等于
   自己给自己判卷。修法——模型保持独立实现（改语义改两处，测试逼你记得），
   文档明示。

## 验证矩阵

- 新增单测（事实）：merger 拼序×2（`base,m1,m2` 与空链 null）、options
  选择（默认/分号/未知回落）、DB 端到端（set+merge×2 → memtable 读 →
  flush → compact → 迭代器，全链 `base;m1;m2`，另覆无 base 纯 merge 链）。
- 全量 159/159（据 `docs/pluggable-merger.md`；写作时未重跑，数字转引，
  不 утвержда 独立验证）。
- 行为零变化：默认算子下所有旧用例输出应逐字节一致——由薄包装收敛保证
  （推断：未做新旧双跑 diff）。

## 诚实声明

- 没做：算子变更的版本门控/兼容性矩阵（换算子追溯既往是特性也是风险，
  混用分隔符的旧读端需自行协调）；`memtable.get`/`sstable.get` 单表便捷
  函数仍走默认 merger（文档注明生产读走 `getChain`+配置）。
- 妥协：未知 `merger_name` 静默回落默认（fail-open），拼写错误不会 loud；
  与 `comparer` 选择语义一致，但严格性上值得商榷。
- 留给以后：算子若非确定性（如读时钟/随机），多副本分叉无运行时防护，
  只靠文档契约；`DeleteSized` 仍是 tombstone 语义，未纳入 merger 体系。
