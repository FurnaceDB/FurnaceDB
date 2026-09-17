# WAL 重放与撕裂截断恢复：飞机黑匣子

> 一句话：解决“kill-9 后哪些写算数”——像飞机黑匣子：帧化记账→CRC 验封→坏尾整段丢；源码 `src/kv/wal.zig:WalWriter.addRecord/sync/readRecords/readFileRecords`，最早 `68f5aed`，硬化见 `f74f507`，证据见 `4db914b`。
> 行号漂移，以符号名为准。

## 1 生活比喻（故事化开场）

前台小票机（WAL）不是拿张纸随便写，而是：把每笔账装进标准信封（帧化：长度+类型+载荷+CRC），信封封口盖火漆印（CRC）。飞机失事（kill-9）后，调查员按顺序拆信：火漆对得上就记账，对不上——后面整袋全不要（撕裂截断）。宁可丢尾，不认脏账。

## 2 为什么需要它（不做会怎样，对应 commit）

| 不做 | 后果 | commit |
|---|---|---|
| 无帧化/CRC | 半截写入被当有效账，读出撕裂值 | `68f5aed` 建 WAL 地基 |
| 坏帧继续往后读 | 脏账污染 MemTable，越恢复越错 | `f74f507` 坏帧即停 + 溢出安全解析 |
| 不同步/目录不同步 | 操作系统缓存里“已确认”实际没落盘 | `f74f507` fsync/原子 manifest |
| 无 crash 证据 | 自称 crash-safe 没人信 | `4db914b` kill-9 loop + 截断 sweep + `scripts/crash-loop.sh` |

## 3 怎么做（步骤 + 图 + 代价表）

写：

```
Batch.encode → WalWriter.emit(typ,payload) → [header 7B: len+crc+typ]
  → WalWriter.sync(io,dir,file) → fsync 文件 + 目录
```

读/恢复：

```
readFileRecords → 逐帧: 读 header → checkedSlice 取载荷
  → 重算 crc32c 比 maskCrc → 对不上 => break（截断丢尾）
  → Batch.decode → 重放 MemTable
```

```
帧: [u32 len][u8 type][payload][u32 masked_crc]
         ──► 坏在 K，则 [0..K) 生效，[K..) 全丢（前缀语义）
```

| 项 | 取值/复杂度 | 说明 |
|---|---|---|
| `block_size` | 32KB | 复用经典 WAL 块尺寸 |
| `header_size` | 7B | 长度+类型+CRC 头 |
| 恢复 | O(WAL 字节) | 全偏移 sweep，坏即停 |
| 同步代价 | 每次 sync 一次 fsync | 最贵，可批量组提交摊薄 |
| `disable_wal` | 不要小票 | 快但 crash 丢，测试专用 |

## 4 源码实现（以符号名为准）

- `src/kv/wal.zig`：`block_size`（约 10）、`header_size`（约 12）、`RecordType`（约 15）、`WalWriter.init/deinit/emit/addRecord/sync/reset`（约 24–124）、`readRecords`（约 132）、`readFileRecords`（约 207）、`freeRecords`。
- `src/kv/util.zig:crc32c/maskCrc/unmaskCrc/checkedSlice/decodeUvarint`：CRC 与溢出安全边界；`src/kv/db.zig:DB.open/applyWithOptions` 调恢复与写路径；`src/kv/manifest.zig` 原子换图配合同步。
- 语义：CRC 不对=截断点，不是跳过；未知类型/tag 即停（见 crc 篇三铁律）。

## 5 在本仓库的演进（git show 核实）

- `68f5aed` first commit：WAL 黑匣子初版。
- `7a4bcbe` zig-0.16 style pass：错误收窄，pub 文档补齐。
- `870ba01` optimize…：增量 WAL/blob 追加，`bytesBuffered` 可观测。
- `f74f507` security hardening…：rangedel 重放 + fsync/原子 manifest + 溢出安全解析。
- `4db914b` crash evidence…：`scripts/crash-loop.sh`（78 行）+ WAL 截断 sweep 单测 + blob GC 重跑。
- `e4c6e03` cover…WAL and readonly options：WAL 开关与只读选项接线。

## 6 动手玩（3 个实验）

1. 单测 sweep：
```sh
zig test src/kv/wal.zig
zig test src/hostile_test.zig
```

2. 真 kill-9 loop（10 轮默认）：
```sh
zig build
BIN=./zig-out/bin/furnacedb DIR=/tmp/crashdb ./scripts/crash-loop.sh 3
# 看“前缀性”：partial batch 即 FAIL
```

3. 全偏移截断手搓：
```sh
zig test src/hostile_test.zig -- --test-filter trunc
# 或用 python 把 WAL 尾部逐字节截断，重开 verify，应始终成功
```

## 7 自测 3 问（含答案）

1. 问：为什么坏帧后面全丢，而不是跳过坏帧继续？
答：掉电撕裂后偏移已不可信，后面字节可能是错位垃圾。前缀语义是唯一可证明安全的。

2. 问：`sync` 到底 sync 了什么？
答：文件内容 + 目录项。只 sync 文件不 sync 目录，crash 后文件名都可能没了。

3. 问：`disable_wal` 何时能开？
答：压测/可丢数据/上层另有日志时。默认生产必须开。

## 8 误区与扩展（3 误解纠正 + 读什么）

- 误解“WAL 越大越好”：错。WAL 大则恢复慢，要靠定期 flush 截断。
- 误解“CRC 能纠错”：错。CRC 只检错不纠错，本仓策略是截断，不是修复。
- 误解“verify 通过=数据全在”：错。verify 只证“现存数据自洽 + 前缀完整”，已丢的尾是合法丢失（未 fsync 的本来就可丢）。
- 读什么：`docs/03-WAL-黑匣子.md`、`docs/20-种子与恶意输入.md`、`scripts/crash-loop.sh`、`.commit/f74f507-security-hardening.md`、`.commit/4db914b-crash-evidence.md`、ARIES 论文恢复部分。
