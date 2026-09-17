# 写批 Batch：要么全上桌，要么全撤单

> 一句话：它是“多个读写打包成一次原子提交”的暂存单，像饭馆的拼单小票，源码在 `src/kv/batch.zig`（`Batch/Op/RangeDelOp`），经 `DB.apply` 提交，最早见 `68f5aed`，API 补齐见 `e4c6e03/ab92fea`。（行号漂移，以符号名为准）

## 1 生活比喻

四个人拼单：A 点宫保鸡丁、B 点麻婆豆腐、C 把上次点的可乐删了、D 加备注“多放辣”（log_data）。服务员不一道道喊，而是写在一张小票上，一起拍进后厨：要么四道全上，要么后厨失火全撤——绝不出现“上了两道、另两道消失了”。小票还能先给客人过目（`initIndexed`：batch 自身可读可迭代，提交前可查），结账时服务员按顺序喊菜（`apply` 按 op 顺序赋 seq），每道菜盖连续邮戳（seq 连续分配）。WAL 小本抄的是整张小票的编码（count + ops），撕了重放也不拆散。

## 2 为什么需要它

不用会怎样？多次 `put` 各自提交：中途崩溃留半截（A 上了、B 没了），并发交错破坏“这组操作是一个意思”（如转账：扣 A + 加 B 必须同生死）。Batch 给三个保证：原子性（全有或全无）、顺序性（ops 按序给 seq）、可读性（indexed batch 提交前自查）。对应 commit：`68f5aed` 建 `src/kv/batch.zig`（约 450 行）；`e4c6e03` 补 iterator/batch API（含 DeleteSized/range）；`ab92fea` 做一致性 pass（paranoid 检查、事件接线）。

## 3 长什么样

```
编码（进 WAL）：count u32 LE ++ ops...
op：kind u8 + key_len uvarint + key + (val_len uvarint + val，若 SET/MERGE)
Batch{ ops, log_data, range_dels, range_keys, seq(提交时赋，0=未赋), indexed }
```

| 符号 | 含义 |
|---|---|
| `Op{kind, key, value, extra}` | 点操作；`isTombstone`=del/singledel/deletesized；extra 是 deletesized 的大小 hint |
| `RangeDelOp{start,end}` | 区间墓碑 `[start,end)` |
| `RangeKeyOp{kind,start,end,suffix,value}` | range-key 更新（1=set,2=unset,3=del） |
| `len/isEmpty/pointLen` | 总数/是否空/点操作数 |
| `reset` | 清空复用，留 capacity |

复杂度：组装 O(ops)；提交 O(ops × log n)（逐条进 MemTable，默认跳表/可红黑树）；编码 O(总字节)。

## 4 源码实现

- `src/kv/batch.zig: Op/RangeDelOp/RangeKeyOp`：三种操作体，`Op.deinit` 释放 key/value，注释写明编码格式。
- `src/kv/batch.zig: Batch`：`init/initIndexed/deinit/reset/len/isEmpty`，`indexed=true` 才可读/可迭代（省索引开销的取舍）。
- `src/kv/batch.zig: set/merge/delete/...` 系列 builder：攒 op 不赋 seq（seq 在 `DB.apply` 时连续分配，保证原子组的 seq 连续）。
- 提交点 `src/kv/db.zig: DB.apply`（以符号名为准）：判空→编码→`WalWriter.addRecord`+sync→逐 op `MemTable.put`（默认跳表/可红黑树）→注册 seq/事件。失败则整批不生效（原子性落点）。
- 恢复：WAL `readRecords` 解出 batch 编码→重放 `apply`（`f74f507` rangedel replay 即此处语义收紧）。
- 以符号名为准：搜 `Batch.initIndexed`、`DB.apply`、`isTombstone` 即到。

## 5 在本仓库的演进

- `68f5aed`：新建 `src/kv/batch.zig`，原子组 + WAL 编码 + `apply` 初版。
- `e4c6e03`：`src/kv/batch.zig | 105 +++++-`，DeleteSized/range/iterator API 补齐（`--stat` 主改之一）。
- `7a4bcbe`：`src/kv/batch.zig | 17 ++`，文档与 exhaustive kind。
- `ab92fea`：`src/kv/batch.zig | 10 +-`，paranoid 检查接线（空批、readonly 守卫配合）。
- `f74f507`：`src/kv/batch.zig | 232 +++---` 大改：rangedel replay + overflow-safe 解析（编解码 fail-closed）。
- 后续 txn/SQL（`ab7f6f0/a355461`）复用 Batch 做原子提交载体——“事务的原子性先由 Batch 扛一半”。

## 6 动手玩

实验 1——原子性眼见为实：

```zig
var b = Batch.init(gpa);
try b.set("a", "1"); try b.set("b", "2"); try b.delete("c");
try db.apply(&b); // 要么全进，要么全不进
```

中途（apply 前）kill -9，恢复后 `a/b` 要么都有要么都没。

实验 2——indexed 自查：`initIndexed` 的 batch 在 apply 前自己迭代一遍，看得到自己的写；换 `init` 的再试，看读到什么（思考为什么默认不索引）。

实验 3——编码：读 `src/kv/batch.zig` 头注释编码格式，手算 `set("hi","yo")` 的字节，再对照 WAL dump。

## 7 自测3问

1. seq 是攒 batch 时赋还是 apply 时赋？为什么？
   <details><summary>答案</summary>apply 时连续赋。保证同批 seq 连续、快照语义“同批同生死”，恢复重放也按此顺序。</details>

2. 空 batch apply 会发生什么？
   <details><summary>答案</summary>`isEmpty` 为 true（含 log_data 判定），直接无事返回，不写 WAL、不占 seq。</details>

3. `indexed` 有什么代价？
   <details><summary>答案</summary>维护可读索引的内存/CPU。默认关闭，需要“提交前自查/读己之写”才开。</details>

## 8 误区与扩展

- 误区 1：“Batch 提交了就持久了”→ 纠正：还看 `sync` 选项；`disable_wal` 或异步 sync 下 OS crash 可丢（WAL 篇的 sync 语义）。
- 误区 2：“Batch 能跨 DB 用”→ 纠正：Batch 绑定分配器与 DB 语义（kind/比较器一致才安全），别跨库混用。
- 误区 3：“range 删和点删一样”→ 纠正：range 删是区间墓碑，走 keyspan 覆盖判定，点查与迭代路径不同（见内部键/迭代器篇）。
- 下一步：读 `docs/06-Batch与Iterator.md` → `.commit/f74f507-security-hardening.md`（rangedel 部分）→ MVCC 篇看 txn 如何复用 Batch。
