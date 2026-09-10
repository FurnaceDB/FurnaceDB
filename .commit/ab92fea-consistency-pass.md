# 说到做到：偏执检查通电、死代码退场

> 提交：`ab92fea` —— `src/db.zig`（paranoid+事件+seq 修正）、`src/manifest.zig`（走 `filenames`）、`src/events.zig` 与 `src/filecache.zig` 瘦身、`src/batch.zig` 墓碑统一。
> 对应需求：把“写了却没通电”的开关接上线（paranoid、wal-created、文件名），并删掉已死的兼容垫片。

## 为什么做

模块化之后账越算越清楚：`Options.paranoid_checks` 默认 true 却没人读，等于贴了“小心地滑”却不拖地；`EventListener.on_wal_created` 声明了却从不触发，监听 WAL 轮转的人永远等不到电话；`manifest.sstPath/walPath` 各自手搓 `"{d}.sst"`，`filenames` 的解析/格式化两张皮；`Batch.count_cached`、`FileMeta.clone/Version.clone`、`TableStats`、`DBError`、`encodeFixed` 等死代码还占着导航栏。更实的是 seq 账算错了：range 段的 `rseq` 用 `ops.len` 起算，把 range 自身也算进了 point 长度。不做的话，偏执等于自欺，事件等于哑巴，seq 错位会在混合 batch 回放时悄悄错开快照线。

## 方案是怎么选出来的

1. **paranoid 做成独立 verify 二进制（毙）**——要另 open 一遍库，够不着刚写的内存 `version`，还多一次全量 I/O。一句话：放着写后即验的顺手活不干，非要另起一摊。
2. **WAL 事件每次 sync 都 fire（毙）**——sync 是高频操作，监听方会被淹没，且“创建”语义被稀释。一句话：把出生证明办成考勤打卡，信息就贬值了。
3. **保留死代码求“以后可能用”（毙）**——`clone/TableStats/DBError` 已无调用者，留着只会让新人误搭便车。一句话：博物馆式囤积，导航越囤越瞎。
4. **采用写后即验+轮转即通知+路径收口+删死代码**：manifest 落盘后重载对水位，SST 落盘后绕过缓存重开验 magic/CRC，WAL 只在 rotate 分配新号时 fire，路径全走 `filenames`，无引用 helper 直接删。

## 关键机制

比喻：这轮像给仓库通电收尾：偏执检查是“封箱必过 X 光”，WAL 事件是“新账本启用必敲钟”，文件名收口是“门牌全由一家刻”，删死代码是“废脚手架必须拆”，而 seq 修正是“把账本上多算的一页撕掉重记”。

代码位置（当前 HEAD 近似行）：

- 偏执：`src/db.zig:490` 的 `verifyManifest`（重载比 `next_file/last_seq/numFiles` 三水位），`src/db.zig:502` 的 `paranoidVerifyTable`（绕缓存直读重开），调用点在 persist 后（`src/db.zig:486`）、flush 落表后（`src/db.zig:1551`）与 compaction 双发射点（`src/db.zig:1913`），全受 `paranoid_checks` 门控。
- 事件：`src/events.zig:36` 的 `on_wal_created`，`src/db.zig:858` 处 rotate 分配 `new_log` 后 fire（注释写明文件靠增量写首次 sync 物化）。
- 路径：`src/filenames.zig:41` 的 `formatSst` 与 `src/filenames.zig:46` 的 `formatLog`，`src/manifest.zig:317`/`src/manifest.zig:324` 改为调它们再 `joinPath`。
- seq 与墓碑：`src/db.zig:338`（回放）、`src/db.zig:665`（提交）、`src/db.zig:683`（metrics）三处 `b.ops.items.len` 改 `b.pointLen()`（`src/batch.zig:109`），`src/batch.zig:270`/`src/batch.zig:314` 处编解码统一走 `!isTombstone()`（`src/batch.zig:18`），`src/metamorphic.zig` 模型同步同改。
- 删：`Batch.count_cached`、`keys.decodeTrailer`、`FileMeta.clone/Version.clone`、`filecache.TableStats`、`options.DBError`（`db.DBError` 别名同步删）、`util.encodeFixed32/64/decodeFixed32/64`，`events.Logger` 退场改走 `std.log`。

## 过程中抓到的 bug

本轮最实的一只是 **seq 起算多算了 range 段**：`rseq = base + ops.len` 把 point 数与总 op 数混为一谈，含 range-del/range-key 的混合 batch 在提交与 WAL 回放时会给 range 段错配 seq，快照线悄悄错一位。修法是三处同改 `pointLen()`（点数），`len()` 仍用于 `last_seq` 步进，模型侧同步，属“记账口径”级修复。另有 `Batch.encode` 的 `.set/.merge` 双分支与 `isTombstone` 不一致（未来 kind 会漏），本轮顺手统一。其余偏执与事件皆为“接线”而非“救火”，无崩溃实录；以上 bug 判读来自 `git show ab92fea` 的 hunks 本身，非编造。

## 验证矩阵

- 新增两笼子：`db paranoid checks can be disabled`（关了能跑通 flush+compact，开了同负载 `checkLevels` 过），`db wal-created listener fires on rotate`（计数器在 flush 轮转后 ≥1）。
- 存量即回归：混合 batch 的回放/提交路径被 metamorphic 模型同改覆盖，`pointLen` 改错会立刻在种子对比里现形；`paranoidVerifyTable` 的 loud 失败由既有 flush/compact 用例承接。
- 本提交信息未明示轮数与工具链，推断本地 `zig build test` 绿即合入；paranoid 默认开的额外重读成本未做 benchmark。

## 诚实声明

- 偏执默认开是有代价的：每次落表多一次读+解析，flush/compaction 密集时会放大 I/O；关了能跑但等于裸奔，本篇不劝关。
- 删死代码是公开 API 破坏（`DBError/TableStats/clone/encodeFixed/Logger` 外部若有人用会断），0.1.0 前无兼容承诺，但仍需在 CHANGELOG 喊一嗓子。
- `seq` 修复的 blast radius 只覆盖了 point/range 分段口径，若还有第三处手算 seq 的地方，仍需按 `pointLen` 全仓再 grep 一遍；本篇只保已改三处。
- 其余“抓到 bug”的表述以 diff 为界：无堆栈、无 issue 号，不虚构重现步骤。
