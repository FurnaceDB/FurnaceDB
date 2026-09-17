# 三编解码：Snappy / LZ4 / Zstd（行李打包术）

> 一句话：解决“块太大、IO 太贵”——像托运行李选压缩袋：Snappy 快、LZ4 更省、Zstd 最狠但要外借工具；源码 `src/kv/compression.zig` 门面 + `src/kv/snappy.zig/lz4.zig/zstd.zig`，`zstd` 经 `dlopen` 运行时加载，最早 `68f5aed`，dlopen 见 `5e1dbca`，堆表见 `870ba01`，脏水见 `104d6f2`。
> 行号漂移，以符号名为准。

## 1 生活比喻（故事化开场）

SSTable 的每个数据块出门前都要打包：

- **Snappy**：按压式真空袋，按一下就行，快但不太瘪（自研解码，速度优先）。
- **LZ4**：抽气泵，步骤多点，更瘪一点（自研，格式兼容）。
- **Zstd**：工业压缩机，效果最好但图书馆没买——临时去隔壁借（`dlopen` 系统库），借不到就老实说“不支持”（`available()==false`），绝不硬上。

收件时（读块）先看行李牌 `ctype`（trailer 1B），再验火漆（CRC 含 ctype），对上了才拆包。

## 2 为什么需要它（不做会怎样，对应 commit）

| 不做 | 后果 | commit |
|---|---|---|
| 无压缩 | SSTable 大数倍，读放大、磁盘全涨 | `68f5aed` 地基即有压缩钩子 |
| 查表每次现算 | 编码表重复建，CPU 浪费 | `870ba01` 堆表（heap codec tables）+ 统计缓存 |
| 编译期硬链 zstd | 没装 libzstd 的机器编不过/跑不起 | `5e1dbca` 改运行时 `dlopen`，五函数 + 1GB 封顶 + 1.5.7 版本线 |
| 脏压缩包不设防 | 恶意长度致大分配/panic | `104d6f2` 脏水 300 轮混合变异 + `f74f507` 溢出安全 |

## 3 怎么做（步骤 + 图 + 代价表）

写块：

```
block_data → Compressor.encode → [compressed][1B ctype][4B masked_crc(block+ctype)]
```

读块：

```
trailer 切分 → 重算 crc32c 比对 → 按 ctype 调 decode
  → 长度封顶检查 → 返回 block_data
```

| 编解码 | 速度 | 压缩比 | 实现 | 脏水策略 |
|---|---|---|---|---|
| none | 最快 | 1.0 | 恒等 | 只验 CRC |
| Snappy | 快 | 中 | 自研 `src/kv/snappy.zig` | 坏流→Corruption |
| LZ4 | 较快 | 中高 | 自研 `src/kv/lz4.zig`，`max_decode_bytes` 封顶 | 超限/越界→Corruption |
| Zstd | 慢（但比 IO 便宜） | 最高 | `dlopen` 系统 lib，缺库则不可用 | 长度不符/截断→Corruption |

Zstd dlopen 要点：绝对路径优先候选、只绑五函数、输出 1GB 封顶、版本≥1.5.7、无 libc 目标不支持（诚实 `available()`）。

## 4 源码实现（以符号名为准）

- `src/kv/compression.zig`：`Compression` 枚举（`none/snappy/zstd/lz4`，约 2–27）、`name()`、`encode/decode` 门面。
- `src/kv/snappy.zig`：自研编解码 + `Corruption` 分支（`f74f507` 加固）。
- `src/kv/lz4.zig`：`decode`（约 117–171，全分支 `Corruption`）、`max_decode_bytes` 封顶。
- `src/kv/zstd.zig`：`available/isSupportedTarget/encode/decode`（约 94–159）、`dlopen` 候选路径、五函数绑定、`want > max_decode_bytes→Corruption`。
- `src/kv/sstable.zig`：`encodeTrailer/decodeTrailer`（约 68–84，`crc(block+ctype)`），`ctype` 未知即腐败（见 crc 篇）。

## 5 在本仓库的演进（git show 核实）

- `68f5aed` first commit：压缩钩子初版。
- `870ba01` optimize…：堆编解码表 + 表统计缓存 + blob 缓存。
- `f74f507` security hardening…：snappy/lz4 加 `Corruption` 分支与边界。
- `104d6f2` seed sweep + hostile…：脏水混合变异 300 轮，抓两真 bug。
- `5e1dbca` zstd via runtime dlopen…：codec + facade + SST tag + libc 构建。
- `f66dee1` meta: .commit convention + zstd example：补手记规范。
- `e4c6e03` cover…wire block and blob caches：块/blob 缓存接线，压缩块可缓存。

## 6 动手玩（3 个实验）

1. 门面单测：
```sh
zig test src/kv/compression.zig
zig test src/kv/snappy.zig
zig test src/kv/lz4.zig
zig test src/kv/zstd.zig
```

2. 有无 zstd 对比：
```sh
zig build
./zig-out/bin/furnacedb bench /tmp/z1 2>&1 | head -n 30
# 看 available() 在本机 true/false；false 时 SST 不选 zstd
```

3. 脏包必须 Corruption：
```sh
zig test src/hostile_test.zig
# 截半包/改 ctype/改长度，期望 error.Corruption 而非 panic
```

## 7 自测 3 问（含答案）

1. 问：为什么 Zstd 不静态链接？
答：避免构建强依赖系统库。dlopen 让没装 libzstd 的机器也能编跑，只是自动降级不用 zstd。

2. 问：CRC 为什么要把 `ctype` 也算进去？
答：防“压缩包配错钥匙”：把 Snappy 包标成 Zstd 去解。ctype 参与 CRC，篡改即被发现。

3. 问：解压长度封顶有何用？
答：防恶意 `uncompressed_len=4GB` 骗分配器 OOM。超 `max_decode_bytes`/1GB 直接 Corruption。

## 8 误区与扩展（3 误解纠正 + 读什么）

- 误解“压缩比越高越好”：错。要看 CPU+IO 总账；点查热数据用 Snappy 常更快。
- 误解“压缩能代替前缀编码”：错。两者正交：前缀吃有序红利，压缩吃熵红利，可叠加。
- 误解“dlopen 失败是 bug”：错。是正常降级，`available()` 会诚实返回 false。
- 读什么：`docs/08-压缩与Blob-行李托运.md`、`docs/12-压缩双子星-内脏.md`、Snappy/LZ4/Zstd 格式文档、`.commit/5e1dbca-zstd-via-dlopen.md`。
