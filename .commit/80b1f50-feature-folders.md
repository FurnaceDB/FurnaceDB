# 源码按功能块分文件夹：kv/sql/txn/raft/replication

> 对应提交 `80b1f50`。一句话：48 个文件从平面大锅搬进 5 个功能文件夹，
> 零逻辑改动，纯移动 + 相对路径重写。

## 1. 为什么做

`src/` 根下 51 个文件摊平，找“复制协议在哪几份文件”只能靠 `ls | grep repl`；
新一块功能（比如以后加备份工具）没地方落脚，只能继续摊平。目录即文档：
`kv`（存储引擎）、`sql`（查询）、`txn`（事务）、`raft`（共识）、`replication`
（复制协议）五个块正好对应 README 的 feature map，目录结构和心智模型对齐后，
“改复制协议”＝“看 `src/replication/` 四个文件”， reviewer 第一眼就知道 blast
radius。

## 2. 方案是怎么选出来的

- **一次搬完 vs 渐进搬**：备选 A 是每次改一块顺手搬几个文件——中间态新老并存
  几个月，最乱。备选 B（采用）：一次 `git mv` 全搬，反正纯移动无逻辑风险，
  用 `git status R` 可验证 rename 检出率。毙掉 A 的理由：过渡态的混乱比一次
  到位的 diff 更贵。
- **import 改写手工 vs 脚本**：备选 A 是 40+ 文件逐个手改——134 处，漏一处就是
  编译错， rev 起来也痛苦。备选 B（采用）：`/tmp` 下一次性脚本（不在仓库里），
  规则只有一条：无斜杠且以 `.zig` 结尾的 `@import` 按 basename 定位新家算
  `relpath`；`std`/`builtin` 不动；同目录自引用自然保持原样。脚本打印每个文件
  改了几处（共 15 文件 134 处），配合 `git diff` 抽查 + `zig build check` 兜底。
- **root.zig/main.zig 放哪**：留在 `src/` 顶层。`build.zig` 引的是它俩，
  不动构建文件 = 少一个出错点；`hostile_test.zig` 跨所有块，也留顶层。
  `txn/` 只有一个文件也独立成块——事务是独立特性，不是 SQL 附庸，目录先占好。

## 3. 关键机制

比喻：原来是 51 个人挤一间大开间，现在按部门分了 5 间办公室 + 前台
（root.zig 重导出，对外 API 一字未动，`main.zig` 的 `@import("furnace")`
模块引用也不受影响）。

- 移动：`git mv` 48 文件 → `kv`(30) / `sql`(4) / `txn`(1) / `raft`(9) /
  `replication`(4)；顶层剩 `root.zig`、`main.zig`、`hostile_test.zig`。
- 路径：脚本重写后如 `replication/repl_core.zig: @import("../kv/kv.zig")`、
  `root.zig: @import("kv/keys.zig")`；同块内 `"keys.zig"` 保持扁平。
- 文档：README Layout 节同步新路径，并写明块间依赖方向
  （`kv` <- `txn`/`sql`，`kv` <- `replication`/`raft` 经 `KvStore`）。
  `docs/`、`junior-backend-guide.html` 里的旧路径是非编译内容，留给 docs 轮扫。

## 4. 过程中抓到的 bug

无逻辑改动，预期零 bug——验证就是用来证明这一点的。唯一插曲：脚本第一版
把 `root.zig` 的 94 处重导出也算进“改写”，复查发现全是 `kv/...`、`sql/...`
的正确前缀，无一误伤（`std` 零改动）。

## 5. 验证矩阵

- `zig build check`：一次通过。
- `zig build test`：全通过；`FURNACE_SEED=2` 再跑一遍：通过。
- `zig fmt --check src/ build.zig`：干净（移动本身不改格式，脚本只动 import 行）。
- `git status` 全 `R` rename，无 `A/D` 对（删除+新增伪装）——历史可追溯性 intact。

## 6. 诚实声明

- **没做的**：`docs/`（29 文件）与 html 指南中的 `src/*.zig` 旧路径未同步；
  `sql_exec.zig` 的大文件拆分、`txn` 的接口化仍在候选队列——本轮刻意只做移动，
  不掺逻辑重构，diff 才 reviewable。
- **约定**：新功能先选块、再建文件；跨块引用必须走已有的接缝
  （`KvStore`、叶子类型、注册表），不许直连具体实现——本篇立字为据。
