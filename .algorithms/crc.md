# CRC 校验与腐败判定三铁律：火漆印信

> 一句话：解决“脏数据是该忍、该修还是该扔”——像信封火漆：对不上就整封扔；源码 `src/kv/util.zig:crc32c/maskCrc/unmaskCrc/checkedSlice` + 各处 `error.Corruption`，硬化见 `f74f507`，codec 见 `1caac21`。
> 行号漂移，以符号名为准。

## 1 生活比喻（故事化开场）

每封信（WAL 帧/SST 块/manifest/网络包）封口都盖火漆（masked crc32c）。调查员三条铁律：

1. **印章不对就扔**：未知版本、未知 tag、未知枚举——一律当腐败，不猜。
2. **多一字节也扔**：尾巴多一字节也是篡改/撕裂，不“顺手收下”。
3. **只检错不纠错**：火漆只能验真，不能复原烧掉的信。坏了就截断/报错，让上层重试或报修。

## 2 为什么需要它（不做会怎样，对应 commit）

| 放松 | 后果 | commit |
|---|---|---|
| 未知版本宽容解析 | 脏水伪装新版本，解码器走错分支 | `f74f507` 未知即 Corruption |
| 尾多字节忽略 | 撕裂尾被当有效数据，静默错 | `f74f507` + `1caac21` 严格长度（`buf.len != pos` 即腐） |
| 越界 clamp 而非报错 | 脏长度读出块外，panic/泄密 | `f74f507` `checkedSlice/rangeIn/mul/add/cast` 全 fail-closed |

## 3 怎么做（步骤 + 图 + 代价表）

```
写: payload → crc32c(payload, seed) → maskCrc → 存 [data][masked_crc]
读: 重算 maskCrc(data) == stored? 否 → error.Corruption（WAL 则截断丢尾）
```

- mask 是为了防 CRC 的线性可锻（XOR 掩码），`unmaskCrc` 可逆仅用于测试向量。
- 各层 seed 不同：WAL 含 `RecordType`，SST 含 `ctype`，manifest 含魔数段。

| 覆盖面 | 校验内容 | 失败动作 |
|---|---|---|
| WAL 帧 | type+payload | 截断丢尾，前缀生效 |
| SST 块 trailer | block+ctype | 整块 Corruption |
| SST footer/index | magic+区间 | open 失败 |
| manifest | 全文件 | 拒绝启动，靠旧版本/备份 |
| TCP 包 | version+len+payload | 断连丢包 |

代价：O(n) hash，相对 IO 可忽略；换来的是 fail-closed 确定性。

## 4 源码实现（以符号名为准）

- `src/kv/util.zig`：`crc32c`（约 90）、`maskCrc`（约 99）、`unmaskCrc`（约 104）、`checkedSlice`（约 37）、`decodeUvarint` 溢出分支；单测 `crc32c known vector`（"123456789" 标准向量）。
- `src/kv/wal.zig`：`emit` 算 CRC（约 49–55）、`readRecords` 比对（约 166–168， mismatch 即 break）。
- `src/kv/sstable.zig`：trailer 编解（约 68–84）、块解析（约 121–143）、footer（约 532–572）；`src/kv/manifest.zig` 文件 CRC（约 215/234）；`src/raft/raft_codec.zig:encode/decode`（约 284/296）同样未知版本/尾长即腐。
- 约定：`error.Corruption` 永远意味着“数据不可信”，调用方只许截断/报错，不许猜。

## 5 在本仓库的演进（git show 核实）

- `68f5aed` first commit：CRC 地基。
- `7a4bcbe` zig-0.16 style pass：错误类型收窄，Corruption 独立。
- `f74f507` security hardening…：全链溢出安全 + quorum/rangedel 同批修。
- `1caac21` real network transport…：wire codec 严格长度 + 64MB 封顶。
- `104d6f2` seed sweep + hostile…：脏水电池验证三铁律。
- `4db914b` crash evidence…：截断 sweep 单测固化前缀语义。

## 6 动手玩（3 个实验）

1. 标准向量：
```sh
zig test src/kv/util.zig -- --test-filter crc
```

2. 改一字节必败：
```sh
zig test src/kv/sstable.zig -- --test-filter corrupt
zig test src/kv/wal.zig
# 手改 trailer 最后一字节，期望 Corruption
```

3. 尾多一字节必败：
```sh
zig test src/hostile_test.zig
# 给合法包 append 0x00，应 Corruption 而非成功
```

## 7 自测 3 问（含答案）

1. 问：为什么未知版本不能“向前兼容忽略”？
答：忽略=猜语义。存储层猜错会静默错读，比直接报错严重得多。升级靠显式 `ratchetFormatMajorVersion`。

2. 问：WAL 坏帧为何截断，SST 坏块为何整库报错？
答：WAL 有前缀语义（尾可丢）；SST 块是已确认数据的一部分，坏了只能报错让运维从备份/副本修。

3. 问：mask 有什么用？
答：防 CRC 黏连/锻造与全零误判，Pebble/RocksDB 传统做法；测试用 `unmaskCrc` 还原验证。

## 8 误区与扩展（3 误解纠正 + 读什么）

- 误解“CRC 能修复”：错。只能检错，修复靠复制/重放/备份。
- 误解“小概率碰撞可忽略所以可不验”：错。不验则撕裂/脏水 100% 漏过，验则把随机错降到 2^-32 且确定性拦脏水。
- 误解“Corruption 可以重试读”：错。同一字节重试必败，要换副本/截断/报修。
- 读什么：`docs/03-WAL-黑匣子.md`、`docs/23-真网络-TCP传输.md`、CRC32C（Castagnoli）论文、`.commit/f74f507-security-hardening.md`。
