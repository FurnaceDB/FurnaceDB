# 给 CLI 配六个新动词，顺手拆了一颗死锁雷

> 提交：`4d1545a` —— `src/main.zig` 新增 compact/checkpoint/ingest/
> verify/dump 并抽出可测 `run()`（stdout 注入），`build.zig` 把 exe
> 单测并入 `test` 步骤，新增 `docs/cli-stdout-ipc.md`。
> 对应需求：CLI 从读写演示走向运维可用（`pebble tool db` 子集），以及
> exe 单测引入后 `zig build test` 的确定性卡死。

## 为什么做

CLI 只有 put/get/delete/scan/bench/check，运维三件套（压一压、照个相、
验一体检）全缺：compact 只能写程序调，checkpoint/ingest 没有入口，
verify/dump 更无从谈起——库有能力，门没开。不做会怎样：每次验证都手写
Zig 小程序，`checkLevels`/`sstables` 的公共 API 在终端侧零覆盖。更急的是
第二件事：给 CLI 加单测后 `zig build test` 直接卡死一小时，CPU 0%，
不是 flaky，是死锁，不拆雷以后任何 exe 测试都加不进来。

## 方案是怎么选出来的

1. **每个动词独立 main 分支直写 stdout（毙）**——正是死锁的写法，
   测试一碰 stdout 就和 test runner 的 IPC 抢线，一句话：症状即病因。
2. **测试里重定向/恢复 stdout（毙）**——0.17 test runner 的 stdout 是
   结构化帧通道，重定向等于拔电话线，且恢复时序不可靠，一句话：
   在别人的通道上动土。
3. **`run(gpa,io,args,out)` 注入 writer（采用）**——生产传 8KB stdout
   writer，测试传 `Writer.Discarding`；同一条代码路径、两种归宿，
   无 `if (testing)` 分支。
4. **动词实现复用公共 API（采用）**——verify/dump 直调
   `checkLevels`/`sstables`，compact 调 `compactLevelRange`（顺手由私
   转公），不各写一套遍历。

## 关键机制

比喻：电话总机。以前每个话务员（动词）拿起桌上的公用电话（stdout）就喊；
现在总机（`run`）规定：说话必须用发给你的那部内线（`out: *Io.Writer`），
前台给你接外线（`main` 里包 stdout+flush），测试给你接黑洞
（`runQuiet`+Discarding，`src/main.zig:262`）。抢线死锁从结构上消失。

代码位置：`Command` 枚举+用法（`src/main.zig:29-54`）；`run` 签名与
错误映射（`:81`，`Usage`/`KeyNotFound` 由 `main` 翻成用量文本/`not found`+exit 1）；
compact/checkpoint/ingest/verify/dump（`:128-170`）；`build.zig` exe 单测
并入 test 步骤；排查手记全文 `docs/cli-stdout-ipc.md`（CPU 0% 先判等 I/O、
`ps` 定等谁、`--verbose` 定位二进制、`strings` 一秒定性）。

## 过程中抓到的 bug

1. **`zig build test` 确定性死锁（本篇主角）**：现象——加 CLI 单测后构建
   卡死≥1h，双方 CPU 0%；根因——0.17 test runner 用 stdin/stdout 跑
   `--listen=-` 结构化 IPC，测试体往 stdout 吐裸字节，对端永远等不来下
   一帧；修法——`run` 全走注入 writer，测试零 stdout 触碰。复现：回退本
   提交、跑 `zig build test` 即卡（详见 `docs/cli-stdout-ipc.md`）。
2. **exe 单测只收录 3 个 case 的迷惑**：模块导入不传递 test 收录，
   lib 的 100+ 用例不会进 exe 二进制——症状（只在加 CLI 测试后卡住）与
   变更隔了一层，极易误判成构建系统问题。修法：认知修正+文档记录，无代码改。
3. **scan/check 的裸 stdout 与多余 writer 包装**：旧代码每次调用包一层
   writer，统一改走 `out`（scan 的 `std.log.info` 走 stderr，IPC 安全，保留）。

## 验证矩阵

- 新增单测（事实）：put/get/delete roundtrip、usage 错误矩阵、
  compact/checkpoint/ingest 全流（含外部 SST ingest 后 get 命中）。
- 真机验证（据 `docs/cli-stdout-ipc.md`）：`zig build test` 退出 0，
  `put/get/verify/dump` 二进制实跑通过。
- 双工具链/ReleaseSafe 轮数：写作时未重跑，不虚构；死锁类结论是结构性的
  （通道不再共享），不依赖轮数。

## 诚实声明

- 没做：`--format=json` 等机器输出（若加，必须同样走 `out`，文档已预警）；
  ingest 的外部文件校验复用库路径，CLI 侧无额外校验。
- 妥协：`runQuiet` 吞掉一切输出，动词排版 bug（如 dump 格式串列）只能靠
  真机 eyeball，测试覆盖不到——输出断言 vs 死锁风险的取舍，选了后者。
- 留给以后：固定测试目录名（`test-cli-00x`）是另一处“伪本地实全局”资源，
  并行跑二进制会撞（raft 篇固定端口同理），CI 串行前提下可接受。
