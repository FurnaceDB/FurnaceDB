# 压缩与 Blob：行李打包与超大托运

> 源码：`src/kv/compression.zig:1-107`，`src/kv/snappy.zig:346` 行，`src/kv/lz4.zig:238` 行，
> `src/kv/blob.zig:1-214`（magic/handle 见 `src/kv/blob.zig:10-42`）
> 学习目标：选对压缩算法、讲清44B提取牌、说出GC何时删文件。

## 开场：搬家打包

> 小件塞行李箱（SST块压缩），超大沙发走物流（Blob托运，箱上只贴提货码）。
> 提货码=magic+file+offset+len+CRC共44字节，丢了码、错了码都按普通包裹处理（fail-open）。
>
> 人话一句话：**小值压扁塞书里，大值托运只留提货码。**

## 压缩：三种打包法 + 一个空位

`Compression`（`src/kv/compression.zig:14-20`）是块级打包法，写在每块 trailer 的 1 字节标签里
（`src/kv/sstable.zig:23-25`：0=none, 1=snappy, 3=lz4）：

| 法 | 比喻 | 源码 | 特点 |
|---|---|---|---|
| `none` | 裸奔 | `dupe` 直接拷贝 | 最快，最大 |
| `snappy` | 真空压缩袋 | 自研 block 格式，golang/snappy 兼容 | 快，压缩比中 |
| `lz4` | 卷卷卷 | 自研 raw-block（varint len + raw 块， framing 自有） | 更快，压缩比略低 |
| `zstd` | 物流外包 | `dlopen` 系统库（默认 level 3），缺库则 `UnsupportedCompression`，零构建依赖 |

```zig
// src/kv/compression.zig:51-68, 分配器永远第一参 (std惯例)
const enc = try compression.compress(gpa, .snappy, block);
defer gpa.free(enc);
const dec = try compression.decompress(gpa, .snappy, enc);
defer gpa.free(dec);
```

读侧守卫（`src/kv/sstable.zig:84-87`）：先看**原始字节**是不是认识的标签，
不认识直接报错，别信 `fromU8` 的 fail-open 默认（注释写明了为什么）。

选型口诀：**热数据 lz4/snappy（CPU 换 I/O），冷数据 zstd（压得最狠，解稍慢），本来就不读的用 none**。

级别旋钮：`Options.zstd_level`（默认 3，同时管 SST 块和 blob 值），编码时钳到 [1, 22]；非 Linux（`isSupportedTarget` 目前只认 linux）或缺库都报 `UnsupportedCompression`，绝不静默回退。

## Blob：超大行李去托运

值太大（`>= blob_threshold_bytes`，0=关闭，`src/kv/options.zig:64`）塞 SST 会让 compaction
反复搬大件 —— 分离出去：SST 只留 44 字节**提取牌**，真身放 `BLOB-<num>.blob`。

```
SST内: key → BlobHandle(44B) = magic(16B "\x00__furnace_blob1") ++ file_num u64
                                    ++ offset u64 ++ len u64 ++ crc32c(4B)
BLOB文件: key_len ++ key ++ seq u64 ++ codec u8 ++ val_len ++ stored(压缩后) ++ crc
```

- `BlobHandle.encode/decode`（`src/kv/blob.zig:21-41`）：magic + CRC 双保险，
  内联值撞 magic 但 CRC 不过 → fail-open 当普通值读，不崩。
- `appendRecord`（`src/kv/blob.zig:54` 起）：`stored` 按 `blob_compression` 压缩，handle 记**未压缩长度**。
- GC：`DB` 定期扫“还有谁指着这个 blob”，没人指就删文件。compaction 搬 SST 时 handle 原样搬（和 Merge 操作数同理：不拆包）。
- `DeleteSized` 的 size 只是 WAL 里的 advisory（README 行 64-66），不进 GC 启发式 —— 别指望它省空间。

```zig
// src/kv/options.zig:64-65
.{ .blob_threshold_bytes = 1024, .blob_compression = .snappy }
```

**什么时候开？** 值大小两极分化（小 key + 偶发大 value）且 compaction 写放大肉疼时开；
值都差不多大就别折腾，多一次间接 I/O 不值。

## 记忆口诀 + 自测

> 口诀：**热数据上压缩，冷数据裸奔；大件托运贴提货码，没人指了再销毁。**
>
> 想象行李箱：常用衣物真空袋（snappy/lz4），already压缩的视频裸装；沙发走物流只留44B提货码，
> GC天天查“还有谁的码指着它”，没人指就拖走。

- [ ] 没装 libzstd 的机器上 zstd 会怎样？（答：`available()` 为假，读写报 `UnsupportedCompression`，绝不静默；静态链接二进制同理）
- [ ] handle里len是压缩前还是后？（答：未压缩长）
- [ ] 啥时开blob？（答：大小两极分化+写放大疼时）
