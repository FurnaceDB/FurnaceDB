# 双后端进教材：代码改了，文档不能还说“不用红黑树”

> 提交：`fa4a1e5` —— 21 文件 +269 −104：新增 `.data-structures/rbtree.md`
> （第 15 种结构），改写 `docs/02` 双后端叙事，`docs/00/01/04/07/10/14/15/17/README`、
> `.data-structures/{README,skiplist,memtable,batch}.md`、`.algorithms/{README,lsm-path}.md`、
> `junior-backend-guide.html`、`scripts/serve-docs.py` 计数同步。
> 对应需求：红黑树要合理地融入文档。

## 为什么做

`1626c68` 把 MemTable 后端做成可配置后，文档里躺着两类“谎言”：一类会直接误导
读者（`docs/02` 有整节“跳表：为什么不用红黑树？”、`.data-structures/skiplist.md`
说“红黑树旋转调色难写”——而仓库现在自带实现），一类会直接编译失败
（`docs/17`、`.data-structures/skiplist.md` 里的 `MemTable.init(gpa, 1)` 少了第三参）。
代码是新的，教材是旧的，学习路径上每一站都可能把人带沟里——必须系统性融入，
而不是在 changelog 里藏一句。

## 方案是怎么选出来的

1. **只在 skiplist.md 加一句“另有 rbtree”（毙）**——留下三处“为什么不用红黑树”
   的事实矛盾，和两处编译不过的示例；读者信任一次崩塌，后面补十句也救不回。
2. **新写一篇大而全的“MemTable 双后端”替换 `docs/02`（毙）**——跳表本身的教学价值
   远大于“可插拔”这件事，整篇重写会稀释掉跳表的比喻与塔结构；而且 `docs/` 是系统
   视角、`.data-structures/` 是结构视角，分层融入才符合既有信息架构。
3. **三件套分层融入（采用）**——(a) `.data-structures/rbtree.md` 新开第 15 种结构卡，
   按既有 8 节结构写；(b) 现有各篇就地最小改写（矛盾句、API 示例、首次出现处加
   统一句式）；(c) 所有计数联动同步（14→15 等 6 处）。改完再用校验脚本收口。

## 关键机制

- **事实优先**：先全面 grep 定位“skiplist/跳表/内存表/MemTable”，分出三类靶点——
  与代码矛盾的论点（5 处）、会编译失败的示例（2 处）、计数/旋钮过时（3 处），
  按“会误导 > 会报错 > 过时”排序处理。
- **统一句式**：第一次提双后端的地方统一写“有序索引默认 skiplist，可经
  `Options.memtable_backend = .rbtree` 切换；两者契约一致，有逐项一致性单测”，
  后续只给链接，避免全文堆砌。
- **8 节锁结构**：新卡沿用“比喻→为什么→长相→源码→演进→动手→自测→误区”，
  与其余 14 篇对仗；行号一律写符号名（`RBTree/insertFixup/checkInvariants`）。
- **计数联动清单**：`.data-structures/README`（14→15、表格重编号）、
  `junior-backend-guide.html`（hero、导航、附录 B 加第 15 行）、
  `README.md`（15+14）、`scripts/serve-docs.py`（描述）。
- **并行分区**：两个写作 agent 按“docs/”与“手册+HTML+服务器”分区互不重叠，
  唯一交叉点 `rbtree.md` 由主笔先写、agent 只引用不创建，避免谁覆盖谁。

## 过程中抓到的 bug（文档里的“事故”）

1. **编译级错误示例 2 处**：`docs/17-实验手册` 与 `.data-structures/skiplist.md` 的
   `MemTable.init(gpa, 1)` 已不满足三参签名——学习者照抄必红。已补 `.skiplist`。
2. **事实矛盾 5 处**：“为什么不用红黑树”“红黑树难一次写对”等论断与新代码直接冲突，
   全部改写为“默认跳表（实现短/并发友好/期望 O(log n)）vs 红黑树可选（最坏保证/
   省塔指针/无 PRNG）”。
3. **历史数字腐烂**：`docs/00-课程导学` 还写“34 个文件”（实为 48），
   `docs/10` 还写“Options 44 键”（实为 25，另有行号漂移）——顺手以实测重数。
4. **Markdown 链接检查误报 1 处**：`docs/01` 的 `merges=["m2","m1"](新→旧)`
   被检测脚本当成链接；人工确认是行内文字，非断链。

## 验证矩阵

- HTML 校验：`junior-backend-guide.html` 110 个 href 0 缺失、锚点 0 缺失、
  HTMLParser 标签无未闭合/错配；新增 `rbtree.md` 链接全部命中。
- Markdown 链接扫描（docs/.data-structures/.algorithms/.commit）：除上述 1 处
  正则误报外 0 断链。
- 计数一致性 `grep`：`15 种结构`/`附录 B（15 种）`/`15+14` 全部对齐；
  附录 A 对历史提交 `ae13e16` 的“14 种结构”保留（那是当时的事实）。
- 服务器：`python3 -m py_compile scripts/serve-docs.py` 通过。
- 代码零触及：`zig build test` 结论沿用 `1626c68`（全绿，含 rbtree 系列）。

## 诚实声明

- **CLI 仍无开关**：文档写明只能代码里 `opts.memtable_backend = .rbtree`，
  没把下一步的愿望写成现状。
- **rbtree.md 与 memtable.md 有适度重复**：8 节模板要求每篇独立可读，
  重复是刻意买的“单篇自足”，不是偷懒复制。
- **性能口径未进文档**：两后端只声明行为一致，不宣称谁快；对比数字留给实测。
- 历史 `.commit/` 篇目一律不回改（那是当时的决策记录），新篇交叉引用；
  本次两份手记同批落盘，止损在 meta 提交。
