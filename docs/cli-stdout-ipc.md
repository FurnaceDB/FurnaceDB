# CLI 动词与一次 stdout 死锁：设计与编码手记

> 对应改动：`src/main.zig`（`run()` 全走注入 writer＋6 个新动词＋3 个单测）、
> `build.zig`（exe 单测并入 `test` 步骤）、`src/kv/db.zig`（`compactLevelRange`
> 公开、`sstables` 复用）。验证：`zig build test` 退出 0，
> `zig-out/bin/furnacedb put/get/verify/dump` 真机通过。

## 设计者视角：测试替身画错了边界

CLI 的 `run()` 最初直接写 stdout——`writeStreamingAll(io, "ok\n")`。在
终端里跑完全正确，于是测试也照抄了生产路径：调 `run()`，断言 DB 状态，
顺带让 "ok\n" 淌到测试输出里。看起来人畜无害。

但这条线埋了两个错位：

1. **stdout 在 `zig build test` 下不是屏幕，是线。** 0.17 的 test runner
   用 stdin/stdout 跑结构化 IPC（`--listen=-`）：父进程发帧、子进程回帧。
   测试体往 stdout 吐裸字节，等于往电话线里喊话——对端解析器永远等不来
   下一帧，子进程跑完 case 永远等不来下一条命令。双方 CPU 都是 0，
   天荒地老。这就是 `zig build test` 卡死一小时的现场：不是 flaky，
   是确定性死锁。
2. **exe 单测二进制只跑 3 个 case**（lib 的 155 个不会被重复收录），
   所以只有加了 CLI 测试之后构建才第一次卡住——症状和变更之间隔了一层，
   很容易误判成“构建系统问题”。

教训：**凡是测试替身（test double）能触达的共享资源，都要当成 API
边界来设计**。stdout、时钟、随机数、 cwd 里的固定目录名，全是“看着像
本地、实则是全局”的东西。`run(gpa, io, args, out)` 这个签名就是把边界
画对：调用方拥有输出，`main` 给屏幕，测试给黑洞。

## 编码者视角：三处关键手法

**1. 用 `*std.Io.Writer` 而不是具体类型。** 所有输出（`writeAll` 的
"ok\n"、各动词的 `print` 排版）统一走接口指针。生产侧包一层 8KB
`File.stdout().writer` 再 `flush`；测试侧 `Writer.Discarding` 吃掉一切。
没有 `if (testing)` 分支，没有条件编译——同一条代码路径，两种归宿。

**2. 顺手还的债。** 排查时确认 `zig build test` 是 lib/exe 两二进制；
exe 只含 3 个 CLI case（模块导入不传递 test 收录——这本身也是个值得
记住的 Zig 行为）。`verify`/`dump` 直接复用 `checkLevels`/`sstables`
公共 API 而不是各写一套遍历；`compactLevelRange` 从私有提为公有，
CLI `compact a z` 和单测共用同一入口。

**3. 排查方法论。** 卡死类问题先看 CPU：0% 说明在等 I/O/锁，不是死循环。
再看 `ps` 确认“谁还活着、谁在等谁”。最后用 `--verbose` 找到底是哪一个
测试二进制，再剥掉构建系统、裸跑二进制复现。`strings` 看二进制里含
"cli put" 还是 "metamorphic"，一秒定性，比猜快得多。

## 遗留与后续

- `scan` 的 `std.log.info` 走 stderr，在构建测试下安全（IPC 只用
  stdin/stdout），保留。
- 想给 CLI 加 `--format=json` 之类机器可读输出时，记得它同样要走 `out`，
  否则死锁会回来。
