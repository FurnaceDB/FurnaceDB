# zstd level knob 168b876 (parent 7ae7571)

1. 为什么: P1 收尾 — level 3 写死,冷数据想压更狠/热数据想更快都没门。
2. 毙掉备选: 往 Compression enum 里塞 level(污染类型+持久格式); 静默忽略越界(选了钳制+文档, 与 C 库行为一致)。
3. 机制: Options.zstd_level → TableBuilder.initWithCompressionLevel/buildChunkFiles/PartitionSlot/blob appendRecord → compressLevel/encodeLevel,钳 [1,22]。
4. 抓到 bug: 中途把 zstd.zig 文档注释贴错函数、文档里写错非 Linux 行为(isSupportedTarget 只认 linux),修回。
5. 验证矩阵: 0.17-dev+0.16.0 build test 全绿; 新测试 levels roundtrip and clamp(1/3/19/100/-5)。
6. 诚实声明: 级别只影响压缩比/CPU,不进文件格式; 解码无视 level。
