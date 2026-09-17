# 实验手册：四个 Lab（必做）

> 环境：`zig build test` 全绿。每个 Lab 约 30 分钟：照着敲 → 对预期输出 → 答思考题。
> 评分：能跑 + 能讲清为什么 = 过；能讲清复杂度/权衡 = 优。

## Lab1：版本链与快照（对应 `01/02/06`）

**目标**：亲手摸到 MVCC，理解“删不是真删”。

```sh
zig test src/root.zig --test-filter "memtable"  # 先看现有断言
```

```zig
// 新建 scratch.zig 或在测试里加：
var m = try MemTable.init(gpa, 1, .skiplist);
defer m.deinit();
try m.set(1, "k", "base");
try m.merge(2, "k", "m1");
try m.delete(3, "k");
// 问：get(k, 2) = ? get(k, 99) = ? isShadowed(k, 99) = ?
const v2 = try m.get("k", 2, gpa);   // → "base,m1"? 还是 "base"? 为什么?
```

**预期**：`get(k,2)` 见 `base+m1`（merge 煮了），`get(k,99)` 为 null（DEL 盖帽），
`isShadowed=true`（配料救不活销户）。`get(k,1)` 回 `base`（时光机）。

**思考**：DEL 上面再叠 MERGE 能复活吗？`getChain` 哪一行决定了不能？（看 `src/kv/memtable.zig: MemTable.getChain`）

**小实验（换后端）**：把上面的 `.skiplist` 换成 `.rbtree`，同一套断言应完全相同——两后端契约逐项一致；
再跑 `zig test src/root.zig --test-filter "rbtree"`，看红黑树不变量与 fuzz 对照模型怎么查。

## Lab2：Crash 恢复（对应 `03/04/05`）

**目标**：证明掉电不丢已确认的写，理解截断语义。

```sh
./zig-out/bin/furnacedb put /tmp/lab2 a 1
./zig-out/bin/furnacedb put /tmp/lab2 b 2
# 模拟撕裂：往最后一个 .log 尾部追加半截字节（echo -n "xx" >>）
furnacedb get /tmp/lab2 a   # 仍应为 1（坏尾被截断）
furnacedb verify /tmp/lab2  # ok: levels/files/entries
furnacedb dump /tmp/lab2    # 看 L0 文件与 [smallest..largest]
```

**预期**：半截尾不影响已提交数据（WAL 读到坏 CRC 即停，`src/kv/wal.zig:166-168`）。
`dump` 看到 flush 前 L0 为空、flush 后有书；`verify` 交叠检查全过。

**思考**：`disable_wal=true` 重来一次，kill -9 后 `a` 还在吗？为什么 SST 里的数据不受影响？

## Lab3：Compaction 调参与压缩（对应 `07/08/12`）

**目标**：亲手量出写放大与压缩比，学会看 Metrics。

```sh
furnacedb bench /tmp/lab3 10000            # 基线 ns/op
furnacedb check /tmp/lab3                  # keys/sst/flushes/compactions
# 改 Options.compaction_style = .universal 再 bench，对比 writes ns/op 与 sst 个数
# 改 compression = .snappy/.lz4/.none 三遍，对比 dump 的 bytes 列
```

```zig
// 代码里看：
const mt = db.getMetrics();
std.debug.print("flush={d} compact={d} sst={d} sst_reads={d} hits={d}/{d}\n", .{
    mt.flushes, mt.compactions, mt.live_sst_files,
    mt.sst_reads, mt.block_cache_hits, mt.block_cache_misses });
```

**预期**：universal 写更快、文件更大；snappy/lz4 文件 bytes 明显小于 none；
缓存热后 `hits` 涨、`sst_reads` 跌。`subcompaction_concurrency=4` 与 1 的输出文件集合字节等价
（并行文档的等价断言）。

**思考**： FIFO 适合什么业务？（提示：TTL/日志）块从 4KB 改 1KB，压缩比和随机读各怎么变？

## Lab4：杀主与分区（对应 `09/13`）

**目标**：手推 Raft 一次完整 failover，理解多数派。

```sh
zig test src/root.zig --test-filter "raft_cluster" -v  # 看沙盘剧本名
```

剧本（对照 `src/raft/raft_cluster.zig` 单测照着念）：
1. `runUntilLeader` 选主 → `propose` 写 → `waitCommitted/waitApplied` 过半确认
2. `kill(leader)` → `tickN` 看重选（election 10..20 tick + 随机）
3. 老主 `restart` → 追 log（splice 对账，已提交绝不换）
4. 隔离少数派 → 写不提交（quorum 保护）→ 愈合后提交
5. 掉队太久 → 收 snapshot 整柜（`compact` 移 base）

**思考**：为什么读要走 ReadIndex 而不能直接读 follower？（stale 读反例）
同 term 老 leader 收到新 leader 心跳为什么 step down 而不是 panic？（toydb delta，`src/raft/raft_node.zig:1-19`）

## 统一自测卷（10 分钟，8/10 过）

1. 内部序三元组是什么？seq 为何倒序？
2. `getChain` 遇到 SET/DEL/MERGE 各干嘛？
3. WAL 如何处理撕裂写？（三个关键词）
4. Bloom 语义正反两句是什么？
5. flush 与 compaction 输入输出各是什么？
6. 并行 subcompaction 三个不变量是什么？
7. Blob 44B 里装了啥？GC 何时删文件？
8. merger 为什么换了立刻对历史生效？
9. commit 与 apply 差在哪？谁需要过半？
10. 快照 pin 住旧版对空间有何影响？

答案全在 `15-FAQ` + 各章“坑表”，先背再理解，理解后再回来背一遍。
