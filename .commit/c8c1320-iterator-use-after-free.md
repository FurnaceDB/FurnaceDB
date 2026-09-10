# 借来的书不能当自己的：迭代器悬垂修复

> 提交：`c8c1320` —— `src/db.zig` 2 处借用改即时 dupe（`newIter` 与
> `newIterWithPropertyFilter`），`materializeRangeDel` 改界内扫描；
> `src/db_test.zig` 增缓存驱逐用例。
> 对应需求：file cache 容量收紧后暴露的 use-after-free，外加小范围
> rangeDel 全表扫描的浪费。

## 为什么做

`newIter` 组装快照时，为省拷贝直接借 `TableReader.entries` 的内存——而
reader 住在有限容量的 file cache 里。循环里每查一个文件都可能驱逐前面
的文件：你手里攥着的“书”是图书馆的，管理员转身就把它借给了别人，
下一页翻开是别人的字（悬垂指针），运气差就是 segfault。cache 越小、
文件越多，崩得越稳。附带问题：`materializeRangeDel` 为小区间算点删却
扫全表，大库小删一次全量 I/O。

## 方案是怎么选出来的

1. **迭代器持有 reader 引用计数/pin（毙）**——给 cache 加 pin 语义要动
   驱逐、替换、关闭三处不变量，快照生命周期还长短不一，一句话：为省拷贝
   给缓存加锁，复杂度反噬。
2. **调大默认 cache 让问题“不发生”（毙）**——容量只是概率旋钮，用户配
   `file_cache_capacity=2` 照崩不误，一句话：掩耳盗铃，测试一配小就露馅。
3. **组装即 dupe，迭代器全自有（采用）**——快照本就是“detached”语义，
   内存归迭代器自己，cache 爱驱逐谁驱逐谁；代价是一次性拷贝，换的是
   结构级安全。
4. **rangeDel 扫描加界（采用）**——`newIter(.{lower,upper})` 的裁剪本就
   现成，不用白不用，顺手把 O(全库) 降成 O(区间)。

## 关键机制

比喻：抄作业。以前是“把同学的作业本页角折起来当书签”（借用），同学把本
子拿走书签就指着空气；现在是“当场复印整页带走”（dupe 进 `tmps`），原件
如何流转与我无关。复印费（内存）认缴，半夜惊魂（UAF）清零。

代码位置：`newIter` 内 `tmps` 即拷即收（`src/db.zig:1148`，注释写明
“later cache lookup may evict earlier file”），key/value 双 dupe、
blob 句柄当场 resolve；`newIterWithPropertyFilter` 同样手法
（`src/db.zig:1199` `tmps2`）；`materializeRangeDel` 开头改界内迭代器
（`src/db.zig:694`，注释“files outside [start,end) pruned before I/O”）。

## 过程中抓到的 bug

1. **跨文件借用悬垂（本篇主角）**：现象——`file_cache_capacity=2`、
   10 个 flush 出 10 张 L0 表时，全表迭代读到一半崩溃或读出串味数据；
   根因——`borrowed` 存 `e.enc_key/e.value` 裸引用，后续 `getCachedReader`
   驱逐早先文件；修法——两处循环改逐条 dupe，`tmps/tmps2` 统一释放。
   复现：单测 `db iterator survives file cache eviction`
   （`src/db_test.zig`）把条件钉死（cache=2、阈值 100 保 10 表全活 L0、
   断言 key==value 逐条 10 个）。
2. **修法自身的 err 路径泄漏**：dupe 两次（key 后 value）中第二次失败会
   漏第一次。修法：每次 append 失败当场 free（`catch |err| { free; return
   err; }`），沿用本仓 `toOwnedSlice` 血泪模式。
3. **旧变量名误导**：`resolved_tmps` 只覆盖 blob 路径，非 blob 的借用
   藏在名字背后让人以为“都处理了”。修法：改名 `tmps/tmps2`，名实相符。

## 验证矩阵

- 新增单测（事实）：cache 驱逐迭代 1 用例，10 表×小 cache，逐键断言。
- 全量/双链/ReleaseSafe：写作时未重跑，不虚构；改动是内存归属收紧，
  行为面（读到的数据）应逐字节一致，最佳复核是跑一遍全量 + ASAN 语义
  （若工具链支持），记为推断建议。
- 性能影响：未测。dupe 全快照 vs 借用，点查/迭代各有一次额外拷贝；
  以正确性换拷贝是本篇的明示 trade-off，metrics 留给以后。

## 诚实声明

- 没做：零拷贝快照（pin/引用计数）仍是未来选项；`getCachedReader`
  `catch continue` 的静默跳过语义没动（坏表在迭代里被跳过而非 loud，
  与 `checkLevels` 的严格形成反差，留待统一）。
- 妥协：内存占用上升（快照全自有），大表全迭代比以前更吃内存；
  `materializeRangeDel` 的界内裁剪依赖 `fileRelevantForIter` 的区间
  判定，若判定有 bug 会漏删——由 rangeDel 重开用例（`f74f507` 篇）间接覆盖。
- 留给以后：file cache 键仍是整表字节，解码块缓存（`c64527f` 篇已声明
  暂缓）与本篇正交，可叠加。
