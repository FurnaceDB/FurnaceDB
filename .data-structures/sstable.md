# SSTable：搬不走的压缩饼干仓库书

> 一句话：它是“排好序、压紧、前缀压缩、带目录和防伪封条”的只读文件，像装订好的压缩饼干合集，源码在 `src/kv/sstable.zig`（`TableBuilder/Entry/IndexEntry/TableReader/BlockHandle`），最早见 `68f5aed`，按需读/泄漏修复/zstd 见 `c64527f/104d6f2/5e1dbca`。（行号漂移，以符号名为准）

## 1 生活比喻

黑板（MemTable）写满要装订成书搬进仓库，但仓库租金贵，老板有三招：第一，字挨着写——“apple、application、apply”只写一遍 `appl`，后面写“省 4 字+i…”（前缀压缩）；第二，每 16 行盖个“快速定位章”（restart 点），找字先跳章再细翻，不用从头解；第三，书末附三样东西：全书人名索引（index block，记每块最后一键+位置）、人名速查试纸（filter block，Bloom 说“肯定没有/可能有”）、封底卡（footer 40B：index 位置、filter 位置、magic 防伪码）。每页（block）还贴 5 字节封条（1B 压缩类型 + 4B CRC），撕过就知道。书一旦装订永不涂改（immutable），要改只能写新书、旧书整本扔——这就是 SSTable。

## 2 为什么需要它

没有它，flush 下来的数据是散的、大的、没法二分找的。SSTable 把“有序内存”变成“有序文件”，解决三个需求：持久化（掉电还在）、读放大可控（二分到块 + restart 行内定位 + Bloom 跳过整文件）、空间可控（前缀压缩 + 整块压缩）。对应 commit：`68f5aed` 第一版约 800 行建全格式；`104d6f2` 修 `open` 泄漏（失败路径 caller 仍拥有 `file_data`）与 varint 溢出；`c64527f` 做按需读（lazy open + scratch 环 + ensureEntries）；`5e1dbca` 加 zstd（tag=2）。

## 3 长什么样

```
文件：data块... | filter块(+5B封条) | index块(+5B封条) | footer 40B
块内：[shared,varint][non_shared][val_len][key后缀][value]... [restart数组][restart数]
封条：compression(1B: 0 none/1 snappy/2 zstd/3 lz4) + masked_crc32c(4B)
footer：index_off u64 + index_len u64 + filter_off u64 + filter_len u64 + magic u64
```

常量/结构表：

| 符号 | 值/含义 |
|---|---|
| `default_block_size` | 4096（4KB）目标块大小 |
| `restart_interval` | 16，每 16 条一个 restart 点 |
| `footer_len` | 40（5×8B） |
| `magic` | `0x5a47454c42424550`，自创格式，非 Pebble/RocksDB 通用 |
| `compression_none/snappy/zstd/lz4` | `0/1/2/3`，存于每块封条首字节 |
| `filter_bytes/filter_probes` | 1024B + 7 探针 |
| `BlockHandle{offset,size}` | uvarint 对，size 不含封条 |
| `Entry/IndexEntry` | 数据项（owned）/ 索引项（last_key + handle） |

复杂度：点查 O(log 块数 + 块内二分/线性 + Bloom O(7))；范围扫 O(k)；空间靠前缀+块压缩。

## 4 源码实现

- `src/kv/sstable.zig: default_block_size/restart_interval/footer_len/magic`：见上表，文件头注释即格式契约。
- `src/kv/sstable.zig: compression_none/snappy/zstd/lz4` 与 `filter_bytes/filter_probes`：封条 tag 与 Bloom 参数。
- `src/kv/sstable.zig: BlockHandle`：`encode` 写 uvarint 对，`decode` 拆回并报消费长度。
- `src/kv/sstable.zig: TableBuilder`：`init/initWithCompression/add/encodeEntry/flushBlock/finish`；`add` 要求 internal-key 有序（debug assert），同步维护 smallest/largest、filter、index；`encodeEntry` 做前缀压缩（整 restart 点 shared=0）。
- `src/kv/sstable.zig: Entry/IndexEntry/DecodedBlock/decodeBlock`：块解码与 owned 归属；`verifyBlock` 验 5B 封条（CRC + 未知 tag 报 `UnsupportedCompression`）。
- `src/kv/sstable.zig: TableReader`：`open` 只解析 footer/filter/index（小而必需）；`getChain` 走 Bloom→index→scratch 环至多解两块；`ensureEntries` 才全量解；`mayContain/mayContainPrefix/get/isShadowed` 全套；`rangeIn` 做溢出安全 fail-closed。
- 归属契约（`open` 注释原文思想）：成功 reader 全拥有，失败 caller 仍拥有 `file_data`——`104d6f2` 泄漏修复的根因行。

## 5 在本仓库的演进

- `68f5aed` first commit：新建 `src/kv/sstable.zig`，格式、Builder、Reader、CRC、单测一次到位。
- `e4c6e03`：`src/kv/sstable.zig | 4 +-` 小改（配合 DeleteSized/缓存接线）。
- `870ba01` optimize：`src/kv/sstable.zig | 42 +++---`，cached table stats（`cached_data_bytes/smallest/largest`，`ensureEntries` 时一次 rollup）+ 编解码表堆化。
- `104d6f2` hostile battery：修 2 真 bug 之其一——sstable open 泄漏（失败路径释放约定）+ varint 溢出 fail-closed（`rangeIn` 思想的落点）。
- `c64527f` on-demand：`src/kv/sstable.zig | 533 +++---` 大改，`all_entries/entries_loaded` 改名门卫（逼所有直读走门）、scratch 两槽环点查、bloom 未中 scratch 不动。
- `5e1dbca` zstd：tag 2 落盘（`compression_zstd=2`），`verifyBlock` 未知 tag 显式报错，运行时 dlopen、无库则 `UnsupportedCompression`。

## 6 动手玩

实验 1——亲手装订一本书：

```sh
zig test src/root.zig --test-filter "sstable"
```

读 `TableBuilder.add` 的有序 assert：故意乱序 add，看 debug 断言怎么炸。

实验 2——dump 看楼层与书：

```sh
./zig-out/bin/furnacedb put /tmp/ds-sst a 1
./zig-out/bin/furnacedb put /tmp/ds-sst b 2
./zig-out/bin/furnacedb dump /tmp/ds-sst
./zig-out/bin/furnacedb verify /tmp/ds-sst
# 看 L0 文件与 [smallest..largest]、bytes 列
```

实验 3——压缩对比（`docs/17 Lab3` 风格）：`compression=.none/.snappy/.lz4` 各 bench 一次，对比 `dump` 的 bytes 列；思考块从 4KB 改 1KB 时压缩比与随机读的变化。

## 7 自测3问

1. footer 40B 里装了哪 5 个 u64？
   <details><summary>答案</summary>index_off、index_len、filter_off、filter_len、magic。Reader open 就靠它找到目录和试纸。</details>

2. restart 点是干嘛的？每几条一个？
   <details><summary>答案</summary>块内二分/跳读的锚点，该行存全键（shared=0）。本仓库每 16 条一个。</details>

3. Bloom 说“没有” vs “可能有”，分别能推出什么？
   <details><summary>答案</summary>“没有”一定没有（无假阴性），可跳过整文件；“可能有”要真去块里找（有假阳性）。</details>

## 8 误区与扩展

- 误区 1：“SSTable 能原地改”→ 纠正：immutable，只增不改，靠 compaction 换新扔旧。
- 误区 2：“本仓库文件 Pebble 可读”→ 纠正：magic 自创，`README` 诚实声明不通用。
- 误区 3：“Reader open 就全解码”→ 纠正：`c64527f` 后只解 footer/filter/index，数据块按需解。
- 下一步：读 `docs/04-SSTable-压缩饼干.md` → `.commit/c64527f-ondemand-block-reads.md` → `.commit/104d6f2-hostile-battery.md` 看泄漏修法。
