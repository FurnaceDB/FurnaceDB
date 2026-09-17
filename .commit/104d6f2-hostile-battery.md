# 脏水立功：质检员一次抓出两个真 bug

> 提交：`104d6f2` —— 新增 `src/hostile_test.zig`（310 行）、`.github/workflows/ci.yml`（混沌矩阵）、`docs/20-种子与恶意输入.md`；修 `src/sstable.zig`、`src/util.zig`；三处 chaos 测试接 `FURNACE_SEED`。
> 对应需求：多种子扫描＋恶意输入电池，附带 2 个真实 bug 修复。

## 为什么做

此前 chaos 测试全是 baked-in 种子：天天跑同一路线，只能证明“这条路线没坑”，专治不了“只会跑固定路线”的侥幸。同时解码器们（WAL/SST/varint/codec/内部键）从未被“把比特翻烂、文件砍半、长度谎报”的输入泼过——脏水没泼过的地方，`panic` 与泄漏都在裸奔。本提交一次补上两种武器：多种子换路线，脏水泼解码。

## 方案是怎么选出来的

1. **libfuzzer 外挂 harness（毙）**——要另起 fuzz 基础设施、语料库、崩溃去重，投入大；确定性 seeded 变异跑在 `zig build test` 里，零新增依赖，CI 直接复用。
2. **纯随机变异（毙）**——红了无法复现等于没测；变异流是 xorshift64* 确定性序列（与 skiplist 同族），`mutSeed` 默认 `0x4057113`，`FURNACE_SEED` 非零才换流，默认路径位一致。
3. **`std.process` 读环境变量（毙）**——该工具链下 `getEnvVarOwned` 已消失、新 `Environ` API 还在 churn；`testSeed`（`src/util.zig:468`）走 Linux `/proc/self/environ` 解析，失败一律回 0（种子 override 永不炸测试）。
4. **脏水只断言不崩不漏（采用）**——电池不证明有效输入的逻辑正确（那是 conformance/chaos 的活），只证明恶意字节只能换来干净 error；testing allocator 同时 enforcement：panic 即红、泄漏即红。

## 关键机制

- **两种武器即矩阵**：路考换路线（CI 矩阵扫 seed 1..6，`FURNACE_SEED=N zig build test`）＋泼脏水（7 组电池：WAL×300、SST×200、op 解码 256 单字节＋全前缀＋尾赃＋溢出尾、varint 垃圾×300、codec×300、内部键×200，见 `src/hostile_test.zig:64–377`）。
- **sstable 泄漏修复**（`src/sstable.zig:476,490`）：`TableReader::open` 的 errdefer 只放了 entries 壳，切片与 filter 在腐败输入路径上泄漏；修法是失败时释放全部部分解码态，同时把 ownership 契约写进注释（成功 reader 全拿、`data` 归调用方见 `db.zig:1533` 前例）。
- **varint 上溢修复**（`src/util.zig:47`）：10 字节延续把移位 `s += 7` 冲破 u6 直接 panic；修法是第 10 字节延续即 `Overflow`、末字节超 u64 即 `Overflow`，fail-closed 不静默截断；顺带审计 snappy/lz4 preamble 守卫齐全（脏水封口，非改代码）。

## 过程中抓到的 bug

即上文两个（皆测试先红后绿，grounded 于 diff）：一是 `TableReader::open` 失败路径泄漏——现象是 hostile sstable 用例在 testing allocator 下报 leak；根因是 errdefer 只 deinit 了列表壳；修法如上。二是 `decodeUvarint` 十字节延续 panic——现象是 hostile varint 用例崩溃而非干净 error；根因是 `s: u6` 溢出；修法是两处 `Overflow` 门。另有三处 chaos 测试（raft/replication/pb）的种子 override 改动（`seed==0` 映射硬编码常量），属 wiring，无 bug。

## 验证矩阵

- hostile：6 文件头注释明示“不证明逻辑正确，只证明不崩不漏”；WAL 断言输出≤输入、SST 成功/失败双路径所有权、op 解码 applied 恒 0、varint 成功则 len≤10、codec 成功则 ≤1GB、内部键借用不越界。
- seed sweep：`util.testSeed` 读 environ（三处 chaos：raft `20240`/`0xC0FFEE`、replication `505`/`0xBEEC40C5`、pb `0x9BAC0A05` 均保留 0 映射）；CI 新增 chaos-matrix（seed 1..6）＋fmt＋build test＋build。
- 种子为 0 的映射表是兼容性关键：本地默认跑与从前位一致的 baked-in 场景，CI 换种子只换故障流与变异流，不换断言阈值——红格即种子相关逻辑 bug，同种子本地必现，不是 flaky。
- 本手记未跑全量；`ci.yml` 用 `setup-zig master`（当时 stable 链，推断：与仓库双工具链Sheet以 CI 为准）。

## 诚实声明

- `testSeed` Linux-only（读 `/proc/self/environ`），macOS/Windows 恒 0——多种子矩阵只在 Linux CI 生效，其他平台跑的永远是 baked-in 路线。
- 脏水用 `garbage`/`flip` 合成输入，非真实损坏盘片/网络字节；“不崩不漏”≠“语义正确”，两者各由一半测试负责（文件头已明示）。
- CI seed 只扫 1..6，valgrind/ASan 之类未接；testing allocator 抓的是 Zig 侧泄漏，C 侧（zstd dlopen）不在网内。
