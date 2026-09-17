# Blob：超大行李的托运处

> 一句话：它是“大 value 搬出 SST、只留 44 字节存根”的分离存储，像机场超规行李托运，源码在 `src/kv/blob.zig`（`BlobHandle/appendRecord`，`handle_len=44`），最早见 `68f5aed`，增量 append/GC/fail-closed 见 `870ba01/8b69c1e/4db914b`。（行号漂移，以符号名为准）

## 1 生活比喻

坐飞机，行李架（SST block，4KB）塞不下你的滑雪板（100KB value）。机场做法：滑雪板送托运处（`BLOB-<num>.blob` 文件），给你一张 44 字节托运牌（handle：16B magic + file_num 8B + offset 8B + len 8B + CRC 4B），牌子塞进行李架。取时凭牌去托运处领，牌子丢了/对不上 CRC 就当没托运（fail-open 回 inline，读老数据不炸；GC 侧 fail-closed，见下）。托运处只进不出：新行李永远 append 到尾；清理（GC rerun）时把还有人认领的牌子抄到新托运单，无人认领的旧单整本 shred——大件 GC 从不原地改，只换新扔旧，和 SST 同哲学。

## 2 为什么需要它

不用会怎样？大 value 混在 SST 里：块膨胀→前缀压缩失效→读小 key 也拖大块→compaction 搬大象→写放大爆炸。分离后 SST 只留小存根，compaction/缓存/扫描全变轻。对应 commit：`68f5aed` 建 `src/kv/blob.zig`（约 170 行）；`e4c6e03` 接线 blob 读写；`870ba01` 做 blob cache + 增量 append（positional 尾写，不全量读改写）；`8b69c1e` 做 fail-closed GC；`4db914b` 做 GC rerun 实证。

## 3 长什么样

```
SST 内：value(>=阈值) → 44B handle
handle：magic 16B("\x00__furnace_blob1") + file 8 + off 8 + len 8 + crc4
blob 记录：key_len + key + seq u64 + codec u8 + val_len + stored(压缩后) + crc4
阈值：Options value-separation threshold（小值 inline，大值托运）
```

| 操作 | 代价 | 说明 |
|---|---|---|
| 写大值 | O(val) append + fsync | positional 尾写，无读改写 |
| 读大值 | O(1)  handle 解 + 一次 blob 读 | handle CRC 不过则回退 inline |
| GC rerun | O(活 handle) | 抄活牌到新 blob，旧文件删 |
| 空间 | SST 瘦 + blob 胖 | 读放大降， blob 文件数受 GC 控 |

## 4 源码实现

- `src/kv/blob.zig: magic/handle_len`：`magic="\x00__furnace_blob1"`，`handle_len=16+8+8+8+4=44`。
- `src/kv/blob.zig: BlobHandle`：`encode(out *[44]u8)` / `decode(value) ?BlobHandle`（长度+magic+CRC 三检，不过返 null→fail-open inline）。
- `src/kv/blob.zig: blobPath/appendRecord/encodeRecord`：`BLOB-{d}.blob` 命名；`appendRecord` 先编码再 `stat.size` 处 positional 尾写 + `f.sync`（注释：blob 背 SST handle 的 manifest，必须 durable）；`encodeRecord` 记 key/seq/codec，stored 按 comp 压缩，handle 记**未压缩长**。
- 读侧（`src/kv/db.zig`，以符号名为准）：SST value 先试 `BlobHandle.decode`，命中则读 blob 并解压；失败回 inline（老数据/碰撞不炸）。
- GC（以符号名为准）：`8b69c1e` fail-closed（GC 判不准就不删），`4db914b` rerun（重跑收敛）。
- 以符号名为准：搜 `BlobHandle.decode`、`appendRecord`、`handle_len` 即到。

## 5 在本仓库的演进

- `68f5aed`：新建 `src/kv/blob.zig`，handle + append + resolve 雏形。
- `e4c6e03`：`src/kv/blob.zig | 59 +++-`，DB 读写接线（大值自动托运/取回）。
- `870ba01`：`src/kv/blob.zig | 44 +++---`，增量 append（去读改写）+ blob cache（热点大值不反复解）。
- `8b69c1e` complete MVCC：fail-closed blob GC（宁可残留，不可误删活值）+ SELECT FOR UPDATE/savepoints 配套。
- `4db914b` crash evidence：blob GC rerun（崩溃后重跑收敛）+ kill-9 loop 实证。
- `9308f35` UNIQUE 索引：索引维护与 blob 互不干扰（大值表 + 索引表各自语义，见 MVCC 篇）。

## 6 动手玩

实验 1——眼见存根：

```sh
zig test src/root.zig --test-filter "blob"
./zig-out/bin/furnacedb put /tmp/ds-blob big <(head -c 200000 /dev/urandom | base64)
./zig-out/bin/furnacedb dump /tmp/ds-blob  # 看 SST bytes 瘦、blob 文件胖
```

实验 2——CRC 回退：手改 SST 内 handle 一字节，重读该 key，看是否回退 inline 而非炸（fail-open 语义）。

实验 3——GC rerun：删掉大值 key，若干次 compaction/GC 后看旧 blob 是否被收；kill -9 后重跑，看 GC rerun 是否收敛（`4db914b` 剧本）。

## 7 自测3问

1. 44B 里是哪 5 段？
   <details><summary>答案</summary>magic 16B + file_num 8B + offset 8B + len 8B + CRC 4B。CRC 覆盖前 40B。</details>

2. fail-open 与 fail-closed 分别用在哪？
   <details><summary>答案</summary>读侧 fail-open（handle 坏就当 inline，老数据不炸）；GC 删侧 fail-closed（判不准就不删，宁残留不误删）。</details>

3. 为什么 append 后必须 fsync？
   <details><summary>答案</summary>blob 记录背 SST handle 的引用（manifest 可达）。SST 先持久、blob 后丢＝悬空牌。先 blob durable 再让人拿到牌。</details>

## 8 误区与扩展

- 误区 1：“小值也托运更整齐”→ 纠正：阈值以下 inline 更快（少一次跳读），分离只赚大值。
- 误区 2：“GC 原地清 dead 记录”→ 纠正：只换新扔旧（copy-live），与 SST compaction 同构。
- 误区 3：“handle 碰撞会取错”→ 纠正：magic+长度+CRC 三检，inline 误判概率可忽略，坏牌回退 inline。
- 下一步：读 `docs/08-压缩与Blob.md` → `.commit/8b69c1e-mvcc-complete.md`（GC 节）→ `.commit/4db914b-crash-evidence.md`。
