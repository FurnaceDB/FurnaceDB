# 断电演习先杀错了人：整组带走 + 堵住 open 泄漏

> 提交：`b52363b` —— `scripts/crash-loop.sh`（`set -m` + 整组 kill）、
> `src/db.zig`（`open()` 两分支 `errdefer` 补 memtable 释放）。
> 对应需求：CI `crash-loop.sh 10` 在 iter 2 以 `FileNotFound`（`persistManifest`
> rename 处）+ DebugAllocator 泄漏失败。

## 为什么做

kill-9 循环是“断电可恢复”的唯一实证，它自己必须是可信的：kill 点之后不许有
writer 存活，这是脚本头注释写明的契约。而失败现场（`rename MANIFEST.tmp →
MANIFEST` 报 FileNotFound，且代码里没有任何地方删除 tmp）恰恰证明契约被违反了
——不修脚本，以后每一次红都是狼来了；不修泄漏，错误路径的 DebugAllocator
会一直哭。

## 方案是怎么选出来的

1. **给 `MANIFEST.tmp` 加随机后缀/唯一名（毙）**——能治 rename 相撞这一个症状，
   但并发 writer 在没有文件锁的情况下到处都是竞态（WAL 序号、CURRENT），掩耳盗铃。
2. **verify/select 前 `pkill -f "$BIN"` 清场（毙）**——模式匹配误伤无辜进程，
   且孤儿在 `rm -rf` 与下一轮 setup 之间仍有窗口作乱，治标不治本。
3. **`set -m` + `kill -9 -- -$WPID` 整组带走（采用）**——后台任务自成进程组，
   一次杀掉循环壳与在飞的 `$BIN sql` 孙进程；kill 点的定义从“壳死”收紧为
   “组死”，与脚本契约对齐。另顺手堵 `open()` 错误路径的 memtable 泄漏
   （两分支 `errdefer`，`else` 分支用 `m_init` 标志因 `init()` 失败时自清理）。

## 关键机制

- **孤儿的形成**：`kill -9 $WPID` 只杀 subshell，孙进程被 init 收养继续跑；
  本地实证 subshell 死后 `pebble-zig put` 进程仍在（`pgrep` 确认）。
- **相撞的形成**：存活者与前台 `verify`/SELECT/下一轮 setup 都以读写模式 open，
  每次 open 都 `persistManifest`，固定临时名下 A 的 rename 吃掉 B 的 tmp → B 报
  FileNotFound；下一轮 `rm -rf` 砸在活 writer 头上同理。
- **泄漏的形成**：`open()` 390/398 行 `persistManifest` 失败时，`self` 被 errdefer
  销毁（不走 `close()`），新建的 `m` 无人释放；`has_live_logs` 分支连 `destroy`
  都没有。修法见 `src/db.zig:372`、`src/db.zig:392` 两处 `errdefer`。

## 过程中抓到的 bug（修 Fix 时的插曲）

1. **`pgrep -f` 自匹配假阳性**：验证组杀效果时 `pgrep -f "pebble-zig put …"` 把
   pgrep 自身（含参数串的命令行）也算进去，误报 ORPHAN-SURVIVED。修法：模式写成
   `gk[d]b` 让正则匹配目标但字面避开自身命令行。
2. **`pkill -f` 自杀前科**：`pkill -f <pattern>` 会匹配执行命令的 shell 自身
   （命令行里含 pattern 串），直接把工具超时。本轮改用端口探测确认服务已停。

## 验证矩阵

- 对照实验：`set -m` 前孤儿存活、`kill -- -PGID` 后零残留（`pgrep` + `ps -o pgid=` 双确认）。
- `./scripts/crash-loop.sh 10` 本地十轮全过（此前 CI 在 iter 2 挂）。
- `zig build test` 全绿（246 test 块），`db.zig` 改动无回归。

## 诚实声明

- 真正的多进程并发 open（文件锁）仍不在 scope：脚本契约是 kill 点后无并发，
  注释里写明了；有人绕过脚本并发开库，照样会撞坏。
- 泄漏修只覆盖 `open()` 尾部两分支；更早失败路径沿用原有 errdefer，未逐行审计。
- 本篇即 `b52363b` 的卡；同批的 `f5f3745`（README）、`0e05a49`（种子变量名）为纯文档，
  无单独成篇。
