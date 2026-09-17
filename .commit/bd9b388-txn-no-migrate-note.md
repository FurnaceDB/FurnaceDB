# txn 不迁接口的决定 + 快照 pin 生命周期回归测试

> 对应提交 `bd9b388`。一句话：认真读完 930 行后，决定 txn **不**迁 `KvStore`，
> 把“为什么不迁”写进代码注释，并补上最危险的资源泄漏类回归测试。

## 1. 为什么做（以及为什么最后没迁）

用户要“都要”（审计、拆 sql、迁 txn）。前两者落地后，txn 是最后一块直连
`*db.DB` 的大模块。动手前先读透：Txn 需要 DB 的 15+ 个 MVCC 原语——快照读
（`getAt`/带快照的 `newIter`）、FCW 冲突索引（`hasConflict`/`rangeConflicted`/
`noteWriteConflict`）、行锁（`tryLock`/`lockedByOther`）、事务注册表
（`register/unregisterTxn`）、合并算子、批量提交。`KvStore` 只有 get/apply/scan。

## 2. 方案是怎么选出来的

- **备选 A：硬迁**——把接口撑到 15+ 方法，给 `MemStore` 配一个假 MVCC
  （版本号、seq、冲突表、锁、注册表）。毙掉的理由：等于再写一个数据库，
  假实现的正确性本身需要一整套测试来证明；一旦真假实现行为分叉，所有基于
  假实现的单测都是虚假信心。这是教科书级的过度抽象，违背“避免 bug”初衷。
- **备选 B（采用）：不迁 + 立字为据 + 补最危险的测试**——在 `Txn` 定义处用
  注释写明“需要 MVCC 原语，接口只在有第二个真实后端时再拓宽”；同时审计
  txn 的退出路径资源纪律，缺哪块测试补哪块。
- 审计结论（好消息）：退出路径是干净的——commit 成功/冲突/`apply` 失败经
  `errdefer abortActive` 收敛，rollback/deinit  active 经 `abortActive` 收敛，
  `unregisterTxn` 内行锁 + unique pend 一并释放，begin 失败在 register 之前
  就释放快照。锁释放已有两个单测覆盖（commit/rollback 各一）。
- 找到的缺口：**快照 pin 泄漏无覆盖**——pin 泄漏会让 `oldestSnapshot` 永不
  前进，版本 GC  stall，静默且致命。新单测断言 commit/rollback/冲突 abort/
  deinit 代滚四条路径后 `pinned_snapshots` 归零。

## 3. 关键机制

无机制变化。测试用 `db.getMetrics().pinned_snapshots` 做观测（DB 侧现成的
 gauge，不用加新 API）。

## 4. 过程中抓到的 bug

无新 bug（最好的一种结果：纪律原本就是对的，测试只是把它钉住）。
`rollbackTo` 里“锁在 savepoint 回滚后保留”是文档化的刻意选择（fail-safe
超集），不是泄漏——读代码时差点误报，核对注释后确认。

## 5. 验证矩阵

- `zig build check` / `zig build test` / `zig fmt --check`：全过。

## 6. 诚实声明

- 这是三个提交里唯一“没迁”的迁移动作——但“决定不迁并写下理由”本身就是
  维护性工作：三个月后的人不会重蹈“给 txn 套接口”的覆辙。
- 快照 pin 测试依赖 `Metrics.pinned_snapshots` 的 gauge 语义；若 DB 侧改
  gauge 口径，测试会跟着变，属正常耦合。
