# 快照隔离事务：first-committer-wins 与行锁（SI）

> 一句话：解决“并发读写互不踩脚”——像每人发一张旧地图拍照读，交卷时撞车者重考；源码 `src/txn/txn.zig:Txn/savepoint/commit` + `src/kv/db.zig:registerTxn/hasConflict/tryLock`，见 `ab7f6f0/a355461/8b69c1e`。
> 行号漂移，以符号名为准。

## 1 生活比喻（故事化开场）

考试开卷但发旧教材快照：

- 开考（BEGIN）领一张“第 N 版教材”拍照（`begin_seq`），整场只看这版，别人交卷更新了你也看不见——这就是快照读。
- 交卷（COMMIT）时老师查：你改的题有没有被先交卷的人改过？有→“撞车，后交的重考”（first-committer-wins）；没有→你的整张卷子原子贴上墙（seq 递增落盘）。
- 想占座（SELECT FOR UPDATE）可先放书包（`tryLock` 行锁，NOWAIT 拿不到立刻走，不排队）；写一半可夹书签（savepoint），错了撕到书签重写。

## 2 为什么需要它（不做会怎样，对应 commit）

| 不做 | 后果 | commit |
|---|---|---|
| 无快照 | 不可重复读/幻读，读一半被改 | `ab7f6f0` Txn over 公共 API + SQL BEGIN/COMMIT/ROLLBACK |
| 无冲突检查 | 后提交覆盖先提交，丢更新 | `a355461` first-committer-wins + oldest-snapshot GC + metrics |
| 版本无限留 | 老快照卡住 GC，磁盘涨 | `a355461` oldest-snapshot 以下可收 |
| 无行锁/savepoint | 군이抢同一行活锁、无部分回滚 | `8b69c1e` SELECT FOR UPDATE + savepoint + schema 冲突 + fail-closed blob GC |

## 3 怎么做（步骤 + 图 + 代价表）

```
BEGIN → begin_seq = 当前 seq，registerTxn(id,begin_seq)
读: getAt(k, begin_seq) + 读自己 batch 镜像（read-your-writes）
写: 进 batch + 记 write-set（含点/范围谓词，以符号名为准）
COMMIT:
  1. 对 write-set 每个 key 查 hasConflict(begin_seq,k)（有更新 seq>begin_seq 即撞）
  2. 撞 → abort（error.WriteConflict），不落盘
  3. 不撞 → 拿新 seq 批量 apply（原子），unregisterTxn，note metrics
ROLLBACK → 丢 batch + unregister
SAVEPOINT sp → 记 cursor+镜像 clone；ROLLBACK TO sp → 截 batch 尾+恢复镜像
```

行锁：`tryLock(k,id)` 成功则占，`lockedByOther` 见别人占；`SELECT FOR UPDATE NOWAIT` 拿不到即错，不等。

| 隔离 | 保证 | 不保证 |
|---|---|---|
| SI（本仓） | 快照读可重复、原子提交、先提交赢 | 可串行化（写偏 skew 仍可发生，应用层防） |
| 冲突检查 | O(写集) 查 `hasConflict/rangeConflicted` | 范围谓词过大则保守 abort |
| GC | oldest-snapshot 之前版本可收 | 有长事务则 GC 停滞 |

## 4 源码实现（以符号名为准）

- `src/txn/txn.zig`：`Txn`（含 `savepoints` 约 133）、`savepoint`（约 454）、回滚/释放（约 485–520）、`commit` first-committer-wins（约 396）、`get`（约 280，读镜像+快照合并）。
- `src/kv/db.zig`：`nextTxnId`（约 1277）、`registerTxn/unregisterTxn`（约 1284/1291）、`tryLock/lockedByOther`（约 1329/1341）、`hasConflict/rangeConflicted/noteWriteConflict`（约 1410–1422）、`checkUniquePending/claimUnique/truncateUniquePending`（二级索引协同）。
- SQL 侧：`BEGIN/COMMIT/ROLLBACK/SAVEPOINT/SELECT FOR UPDATE` 在 `sql_parse/sql_exec` 落为 Txn 调用（见 sql 篇）。

## 5 在本仓库的演进（git show 核实）

- `ab7f6f0` snapshot-isolated transactions…：Txn + SQL 事务语句初版。
- `a355461` P0 transactions…：first-committer-wins + oldest-snapshot GC + metrics。
- `8b69c1e` complete MVCC…：schema 冲突 + fail-closed blob GC + SELECT FOR UPDATE + savepoints。
- `9308f35` UNIQUE secondary indexes…：DDL/维护/前缀 planner/EXPLAIN/pending claims 与事务协同。
- `9130462` 0.16 audit…：修剪枝使迭代器失效，事务读路径收紧。

## 6 动手玩（3 个实验）

1. 双句柄隔离：
```sh
zig test src/txn/txn.zig
# 看 t1/t2 同 key 交错提交，后提交者 WriteConflict
```

2. savepoint 部分回滚：
```sh
zig test src/txn/txn.zig -- --test-filter savepoint
```

3. SQL 事务：
```sh
zig build
./zig-out/bin/furnacedb sql /tmp/tx "CREATE TABLE t (id INTEGER PRIMARY KEY, v INTEGER);"
./zig-out/bin/furnacedb sql /tmp/tx "BEGIN; INSERT INTO t VALUES (1,7); ROLLBACK;"
./zig-out/bin/furnacedb sql /tmp/tx "SELECT * FROM t;"
```

## 7 自测 3 问（含答案）

1. 问：先提交为什么能赢？
答：先落盘者把版本 seq 推高，后者检查写集发现 `seq>begin_seq` 即撞，只能 abort 重试。无锁、只比版本号。

2. 问：SI 能防写偏吗？（A、B 各取对方余额转钱）
答：不能完全防。SI 只查写写冲突，读写偏序需应用层加锁/谓词锁或走可串行化。本仓诚实声明“不保证串行化”。

3. 问：长事务为何拖垮 GC？
答：GC 只能收 oldest-snapshot 之前的版本；一个不提交的老快照钉住水位，新版本全得留着。

## 8 误区与扩展（3 误解纠正 + 读什么）

- 误解“快照=拷贝全库”：错。快照只是一个 `seq` 数字，读时过滤版本，零拷贝。
- 误解“NOWAIT 锁=没锁”：错。NOWAIT 只是不等，拿到了同样互斥；拿不到立刻报错让应用重试/换序，防死锁。
- 误解“savepoint 是嵌套事务”：错。它只是 batch 游标+镜像，提交仍随外层一次原子落盘。
- 读什么：`docs/22-事务-快照隔离.md`、`.commit/ab7f6f0-snapshot-txn.md`、`.commit/a355461-first-committer-wins.md`、Berenson《A Critique of ANSI SQL Isolation》。
