# 给编译器当监工：穷举、窄错与全员文档

> 提交：`7a4bcbe` —— 21文件279行纯风格补丁（`src/db.zig`、`src/keys.zig`、`src/sstable.zig`、`src/compression.zig` 等）。
> 对应需求：Zig 0.16 下让 kind 分支穷举可审、错误类型收窄、公开 API 人人有文档。

## 为什么做

功能跑通后，代码开始“说方言”：到处是 `else =>` 一锅端，新加的 `deletesized/rangedel` 很可能被静默吞进错误分支；错误动不动就是大而化之，调用方想精确 `catch` 都不行；公开函数一半没文档，三个月后的自己得靠猜。如果放任，下一轮加 kind 或换工具链，编译器本该提前喊的那一嗓子永远喊不出来。不做的话，正确性会从“编译器帮你看”退化成“靠人眼逐行看”。

## 方案是怎么选出来的

1. **保留 `else` 求少改（毙）**——`else` 会把未来新 kind 也吞掉，DeleteSized 刚补上就可能在这里被当垃圾跳过。一句话：省三行，埋一颗哑雷。
2. **错误继续用宽泛 `anyerror`/大并集（毙）**——调用方无法区分 `Corruption` 还是 `UnsupportedCompression`，重试与报错策略没法写。一句话：错都分不清，对就更谈不上。
3. **只给核心 API 写文档（毙）**——边缘的 `Comparer.equal/less`、`BlockCache.lookup/insert` 恰恰是新人最先摸的。一句话：文档只写一半，等于路标只立一半。
4. **采用穷举+显式 `_`+窄错+全员文档**：`else` 拆成 `.rangedel, _` 让未知 kind 走 fail-open 但留下可 grep 的形状，压缩路径明确 `.zstd, _ => UnsupportedCompression`，每个 `pub` 补一句“是什么/谁释放/失败语义”。

## 关键机制

比喻：这轮像给仓库装“烟雾报警器+标签机”。以前所有门都写“其他情况”，现在每扇门都写清“谁能进、谁去哪”；报警器以前只会喊“出事了”，现在会喊“几号库、什么烟”；货架上每个箱子都贴了标签，新人闭眼也能理货。

代码位置（当前 HEAD 近似行）：

- 穷举：压缩门面按 `.zstd, _ => error.UnsupportedCompression` 收口；`src/memtable.zig:56` 的 `put` 把 tombstone 带空值分支写成 `.del,.singledel,.rangedel,.deletesized` 而值分支是 `.set,.merge,_`；`src/sstable.zig:681` 的 `getChain` 与 `isShadowed` 同理用 `.rangedel, _ => continue`，`src/db.zig` 的 GC 分组亦然。
- 窄错与文档：`src/keys.zig` 的 `kMaxSequenceNum/trailer_len/packTrailer`、`src/util.zig` 的 varint/CRC/Bloom/`BlockCache`（`lookup/insert` 语义）、`src/sstable.zig:44` 的 `BlockHandle`、`src/sstable.zig:271` 的 `add`（要求 internal 有序）、`src/sstable.zig:336` 的 `finish`、`src/db.zig:222` 的 `open` 与 `src/db.zig:648` 的 `applyWithOptions` 等 21 文件的 `pub` 全补注释。
- 行为锚点：`Compression.fromU8` 未知 tag 仍映射 `.none`，所以调用方必须先验原始字节——注释把这个 fail-open 陷阱写进了契约。

## 过程中抓到的 bug

本提交信息未明示抓到功能 bug，推断为零功能改动：`git show` 全是 `+///` 文档与 `else => .rangedel, _` 的分支展开，无逻辑反转。若硬说“抓到”，那也是审出来的两处“语义漂移风险”——tombstone 空值分支是否该含 `rangedel`、压缩未知分支是否该 loud 而非 fail-open——本轮用显式分支把它们钉死。但这属于设计澄清，不是线上崩溃复盘，见诚实声明。

## 验证矩阵

- 以编译器为测试：Zig 0.16 下 `zig build test` 与 `zig build check` 双绿即通过——穷举分支若漏 kind，编译期直接失败，比单测更早。
- 行为零变化：无新增功能单测是本轮的正常形状；既有 100+ 用例全过即证明重构无回归。
- 本提交信息未明示双工具链与 ReleaseSafe，推断当时只跑了本地 0.16；`_` 分支的未来兼容性要等 0.17 工具链进来才算真验。

## 诚实声明

- 这是纯风格提交，不修功能、不加性能；若有人指望它治 bug，会失望。
- `.rangedel, _` 的 fail-open 仍是妥协：未知 kind 选“跳过/带值”而不是直接 `Corruption`，是为了前向兼容旧编码，代价是坏数据可能静默存活一段。
- 文档覆盖是“每个 pub 一句”，不是教程；想学 LSM 还是去看 `docs/` 与 metamorphic 模型。
- bug 一节诚实为空：提交信息只写了风格意图，无现象可写，本篇不硬凑。
