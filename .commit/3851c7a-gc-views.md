# GC 策略搬入 compaction + Options 视图落地

> 对应分支 `feat/vector` 提交 `3851c7a`。一句话：`db.zig` 再瘦 200 行；
> 窄视图从“建好不用”变成“调用点真用”。

## 为什么做

P2 路线图两项：GC（版本链谁活谁死）是纯函数，却住在 2700 行的 orchestrator
里；Options 视图建好了，`db.zig` 里还是 `self.opts.xxx` 直读——视图不变现
就是死代码。

## 方案是怎么选出来的

- 搬：`gcGroupNoSnaps/gcGroupWithSnap(+Free)/GcCase/ helpers/单测` 逐字搬
  `compaction.zig`（`self.allocator→gpa` 是唯一改动；方法变自由函数），
  `db.zig` 留两处 `compaction_mod.*` 调用。
- 视图：flush/compact/auto/fifo/range 六处读视图（局部变量，不重复构造）。
- 脚本 regex 吃空格 bug（`pub fngc...`）+ `pub test` 非法——编译器两连拦，
  修完 `check` 即过。教训：写文件的脚本也要单测，至少跑一遍。

## 关键机制

生活上像给图书馆立剔旧规则：同书十个版本留谁扔谁，不由馆长拍脑袋，贴一张生死表在库房墙上；借书口只看窗口小卡片，不翻总账本。规则归库房，卡片归窗口，馆长室自然瘦下来。

代码上：`src/kv/compaction.zig:gcGroupNoSnaps` 与 `src/kv/compaction.zig:gcGroupWithSnapFree` 逐字搬入改自由函数，`src/kv/compaction.zig:GcCase` 随行，唯一改动是分配器换参；`src/kv/db.zig:maybeRotateAndFlush`、`src/kv/db.zig:maybeAutoCompact` 等六处改读窄视图，调用点只留两处转发，`db.zig` 再瘦两百行。

## 过程中抓到的 bug

- python 替换命中了错误的同文块（`maybeAutoCompact` vs `maybeRotateAndFlush`
  文本相同）——`check` 报 `cmp_opts` 未定义，定位即修。教训：同文替换必须
  带更多上下文锚点。

## 验证矩阵

- `check` / `test`（GC 单测随搬迁移，照跑）/ `fmt` 全过；
  `db.zig` 2505 行（-200）。

## 诚实声明

- `db.zig` 仍是 God 对象（事务锁/版本编排还在里面）——路还长，但每次 200 行。
