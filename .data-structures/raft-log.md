# 账房先生的活页总账：Raft 日志、条目臂与快照基线

> 一句话：它是“多数派说了算”的内存复制日志——`Entry { index, term, command, conf }` 记每一页，`RaftLog { entries, base_index, base_term, commit_index }` 维护快照基线、已提交水位与可截断尾部；源码 `crates/furnacedb-raft/src/log.rs:RaftLog/Entry/SpliceChange`，`crates/furnacedb-raft/src/types.rs:Entry/ConfChange/Voter`，节点与落盘接线在 `crates/furnacedb-raft/src/node.rs`。符号名为准。

## 1 生活比喻

账房先生有本活页总账，三家分馆共同维护：

- **装订线前后的页**：最前面被快照“封存”的前缀不留在活页夹里，只记两个锚点：`base_index`（已封存到第几页）和 `base_term`（那一页的届号章）。活页夹里的条目从 `base_index + 1` 开始连续编号，一格都不许缺；`last_index/last_term` 在非空时看最后一页，否则回落到基线锚点。
- **每页只有一种内容**：`Entry` 有三条互斥的臂——空白页（`command: None, conf: None`，新馆长上任先抄一页确立本届起点）、用户命令页（`command: Some(...)`）、人事令页（`conf: Some(ConfChange)`，加/减一个投票馆员）。`Entry::validate` 保证不会同时出现 command 和 conf；清空命令 `Some(Vec::new())` 在内存中区别于空白页，但落盘格式里两者字节同形，重放按历史兼容语义当作空白页。
- **对账与撕尾（`splice`）**：新馆长从 `first_index` 开始送来的条目，先逐条跳过与本地完全相同的届号前缀；遇到届号不同的位置就是分叉点 `cut_at`。**已提交的页永远不许改写或截断**——若同 index 已提交却内容不同，或切点落进 `commit_index` 以内，直接报 `Corruption`；若切点合法，则撕掉 `cut_at` 之后的旧尾，把新条目深拷贝（command 与 conf 都拷）接入，并返回 `SpliceChange { changed, cut_at, old_last, new_last }` 告诉节点/持久化该重写哪些后缀、删除哪些旧行。
- **封存进快照（`compact`）**：状态机快照生成后，把 `<= last_index` 的活页挪进保险柜（快照），`base_index/base_term` 更新为快照锚点，并保证 `commit_index >= base_index`；被压缩的前缀不再能 `get`，但 `has(index, term)` 仍能核对基线那一页的届号，索引 0 永远视为匹配（空日志万能前缀）。
- **提交水位**：`commit_index` 只进不退；`commit(index)` 必须指向存在的条目（或恰为基线），重复调用幂等。节点负责用多数派中位数算出该提交到哪一页，`RaftLog` 只负责守住“已提交不可变”的边界。

## 2 为什么需要它

| 不做 | 后果 | 对应提交 / 实现 |
|---|---|---|
| 日志不连续/两种载荷混装 | 应用时错位；conf 被当命令或反之 | `Entry::validate` + `splice` 入参校验（index 连续、term 非 0、conf 合法） |
| 允许改写已提交页 | 已确认给客户端的数据被新主覆盖，状态机分叉 | `splice` 对 `idx <= commit_index` 只接受完全相同的条目，切点 `> commit_index` 否则 `Corruption` |
| `splice` 只深拷 command | follower 应用 conf 时变 noop，成员表分叉 | `3b8f473` 修复；Rust `e.clone()` 同时深拷 `command` 与 `conf` |
| 没有 `SpliceChange` 记账 | 只把“新追加的”落盘，冲突后缀的旧行没重写、截断尾没删 | Rust `RaftLog::splice` 返回 `cut_at/old_last/new_last`，follower 按改写后缀写盘并 `delete_log_range` |
| 压缩后基线不可核对 | 落后者 base 检查误判，或旧 term 被覆盖 | `base_index/base_term` + `has` 对基线页按 term 匹配 |
| 快照安装只删 `old_base+1..last_index` | `last_index` 之上的旧持久化尾残留，重启加载幽灵条目/报 `Corruption` | `fbaf754` 修复：删除到 `max(old_last, snapshot.last_index)`，回归测试 `snapshot_install_discards_stale_persisted_suffix` |
| 压缩后日志无限增长 | 内存与重放成本无界 | `maybe_snapshot` + `compact` + 删除持久化旧行 |

## 3 长什么样

```text
RaftLog {
  entries: Vec<Entry>,        // 连续，entries[0].index == base_index+1（非空时）
  base_index: Index,          // 已压缩快照的最后 index（0=无）
  base_term: Term,            // base_index 的 term（0=无）
  commit_index: Index,        // 最高已提交 index（单调不减）
}

Entry 三臂（互斥）:
  ┌─ noop:    command=None,      conf=None          （新 leader 上任空白页）
  ├─ command: command=Some(Vec),  conf=None          （用户状态机命令，首字节不得为 0xFF）
  └─ conf:    command=None,      conf=Some(ConfChange { op: Add|Remove, node, addr })
ConfChange 序列化: op u8(1/2) ++ node u64LE ++ addrlen uvarint ++ addr（Add 非空，Remove 必须空，node != 0）

日志布局示意:
  [ 快照封存 1..=5 ] | index: 6   7   8   9   10
  base_index=5         term:  2   2   2   3   3
  base_term=2                        ^ commit_index=8（已提交 1..=8 永不改写）
                                     └─ 9..10 未提交尾，可被 splice 截断/替换
```

```text
splice(first_index=8, new=[8(t=3,x), 9(t=3,y)]) 到上面日志:
  1. 校验入参 range、term!=0、conf 合法（全部通过后才动状态）
  2. 跳过相同 (term==3 且内容相同) 的 index 8：start=1
  3. cut_at=9 > commit_index=8；prev_term(8)=3 <= 新条目 term=3
  4. 撕掉 9..10 -> 追加 9(t=3,y) -> changed=true, old_last=10, new_last=9
  若试图改写 index<=8 或把切点压到 <=commit_index -> Err(Corruption)
```

| 操作 | 语义 | 代价 / 不变量 |
|---|---|---|
| `append(term, cmd)` | 尾加命令/空白页，返回新 index | O(1)；term != 0 且 >= last_term，溢出报 `Overflow` |
| `append_conf(term, conf)` | 尾加成员变更页 | O(1)；接管 `ConfChange` 所有权，conf 臂与 command 互斥 |
| `commit(index)` | 推进提交水位 | O(1)；index 必须存在或等于 base；只增不减 |
| `has(index, term)` | 一致性核对 | index 0 恒 true；base 比 term；其余查 entries O(1) |
| `get(index)` | 取条目引用 | O(1)；`<= base_index` 或越界返回 `None` |
| `splice(first, entries)` | 跳过同前缀、截断分叉尾、深拷接入 | O(分叉后缀长度)；返回 `SpliceChange`；已提交不可换 |
| `compact(index, term)` | 以快照锚点推进 base 并 drop 前缀 | O(drop 条数)；不允许 base 回退或越过 last |

## 4 源码实现

`RaftLog` 是纯内存、纯拥有的 Rust 结构（`Vec<Entry>`，无裸指针无 allocator），所有变更返回 `Result<T>`（`Error::Corruption`/`Error::Overflow`），越界与非法形状绝不 panic；`Entry::clone` 是派生深拷贝，`Vec<u8>` 与 `Option<ConfChange>` 都独立拥有。`Node` 持有 `log: RaftLog`，在落盘与恢复之间充当唯一协调者：

```rust
pub struct SpliceChange {
    pub changed: bool,
    pub cut_at: Index,
    pub old_last: Index,
    pub new_last: Index,
}

impl RaftLog {
    pub fn append(&mut self, term: Term, command: Option<Vec<u8>>) -> Result<Index>;
    pub fn append_conf(&mut self, term: Term, conf: ConfChange) -> Result<Index>;
    pub fn splice(&mut self, first_index: Index, new_entries: &[Entry]) -> Result<SpliceChange>;
    pub fn commit(&mut self, index: Index) -> Result<()>;
    pub fn compact(&mut self, last_index: Index, last_term: Term) -> Result<()>;
}
```

- **`Entry`/`ConfChange` 类型边界**：`Entry { index: u64, term: u64, command: Option<Vec<u8>>, conf: Option<ConfChange> }`；`validate` 只检查两臂不同时有值；`is_conf()`、`is_noop()` 提供判别。`ConfChange { op: ConfOp::{Add,Remove}, node: NodeId, addr: Vec<u8> }` 的 `encode/decode/validate` 严格校验 node≠0、addr 长度 ≤ `MAX_CONF_ADDR(256)`、Add 地址非空/Remove 必须空、uvarint 最多 5 字节、尾多余字节 `Corruption`。持久化层 `persist.rs:CONF_MAGIC = 0xFF` 把 conf 行编码为 `term ++ 0xFF ++ conf payload`，而准入层 `RESERVED_CMD_BYTE = 0xFF` 禁止用户命令使用该首字节。
- **`splice` 的完整校验顺序**：空输入直接返回默认 `SpliceChange { changed:false, .. }`；`first_index < 1`、`first_index <= base_index`、`first_index > last_index+1` 均 `Corruption`；随后**修改前**整批校验 `e.index == first_index+i`、`e.term != 0`、`e.validate()`、conf `validate()`，确保恶意 wire 输入不会留下半截日志。跳过相同前缀时逐条比较 term；对 `idx <= commit_index` 的位置还要求 `command` 字节相等且 conf 相等（否则 `Corruption`）；若全部冗余返回默认值；`cut_at <= commit_index` 拒绝；保留前缀尾 term 必须不大于新条目首 term，新条目 term 非减；最后 `pop` 尾部直到 `< cut_at`，循环 `push(e.clone())`，返回精确 `SpliceChange`。`start==0` 时 `cut_at=first_index`；`old_last` 在截断前记录。
- **`append`/`commit`/`compact` 边界**：`append`/`append_conf` 拒绝 `term==0 || term < last_term()`（保证非减）并用 `checked_add(1)` 防溢出；`commit` 拒绝 index 0，且 `get(index).is_none() && index != base_index` 视为 `Corruption`，只在新 index 更大时更新；`compact` 拒绝 `last_index < base_index` 或 `> last_index()`，用 `drain(..n)` 丢掉 `<= last_index` 的条目并更新锚点，若 `commit_index < last_index` 同步抬到 `last_index`（快照覆盖的内容当然已提交）。`has(0, _)` 返回 true；`has(base_index, term)` 比 `base_term`；`get` 对基线及更小 index 返回 `None`。
- **节点侧如何用这三个值**：`Node::on_follower_message` 收 `Append` 时先校验 `base_index` 与 `base_term`（压缩后的 follower 拒绝 `base_index < log.base_index` 或 base 不匹配，测试 `append_base_index_zero_rejected_on_compacted_follower`），再把 `first_index = base_index + 1` 交给 `splice`。若 `change.changed`，从 `cut_at - base_index - 1` 起的 `log.entries` 后缀整体 `write_log_entries` 原子落盘（覆盖冲突旧尾也写），若 `new_last < old_last` 则 `delete_log_range(new_last+1..old_last)` 删掉被截断的持久化行（测试 `follower_append_persists_overwritten_suffix` / `follower_append_truncation_persists_tail_deletion`）。`Node::open` 先读快照拿 `base_index/base_term`，从 `base+1` `load_log_entries`，校验 index 连续、`e.validate()`、term 非 0 且非减、commit 不超 last，再把 `applied_index` 与 `apply_committed` 接上。
- **快照压缩与后缀清理**：`Node::maybe_snapshot` 在日志跨度达到 `snapshot_threshold` 后取状态机快照，构造 `Snapshot { last_index: applied_index, last_term, data, voters, voters_index }` 落盘，然后 `log.compact(applied_index, term_at)` 并删除 `old_base+1..applied_index` 的旧日志行。`Message::Snapshot` 安装则清空内存 `entries`、把 base 设为快照位置、推进 commit 并 `save_commit`，删除 `old_base+1..max(old_last, s.last_index)` 的全部旧行（`fbaf754` 修复的回归），再安装状态机快照与可选采纳更新的选民表。
- **测试钉死的不变量**：`log_append_get_has_basics`（append/commit/has/非法 term 拒绝）、`log_splice_replaces_divergent_tail`（跳过相同前缀、重写尾、noop 条目）、`log_splice_deep_copies_conf_entries`（源 conf 被改不影响日志）、`log_splice_tracks_rewritten_suffix_and_truncation`（冗余无变化 + 缩短尾的 old/new last）、`log_splice_rejects_invalid_and_committed_mutations`（改写已提交、切已提交、压进 base、index/term/双载荷/term 回退全拒）、`log_compact_advances_base`（base 锚点、has/get、append 续号、边界拒绝）。

## 5 在本仓库的演进

- **Zig 参考实现**：`6dddbe5` 一次落齐 log/node/message/cluster/persist/store，确立连续编号、空 noop、`splice` 跳过相同前缀再截尾、commit 只进不退；`dcdba66` 收紧回复路由与投票，日志语义不变；`f74f507` 修多数派 quorum 与存储安全；`3b8f473` 给 `Entry` 加 `conf` 臂，修 `splice` 与重启重放曾只拷贝 command 导致 conf 变 noop 的 bug，并补 `splice` 深拷回归与快照携带选民。
- **Rust 完整移植 `fbaf754`**：`RaftLog` 改为拥有 `Vec<Entry>` 的纯值结构，引入 `SpliceChange` 让节点能精确持久化“改写后缀 + 截断删除”，`splice` 增加入参整批预校验与已提交内容逐字节比对，所有错误走 `Result`；移植中捕获并修复“快照安装只删到 `snapshot.last_index`、遗留其上的旧持久化尾”的真实 bug。
- **移植后相关修复**：`6a0ad94`只调回环 TCP 测试的选举钟与重试 helper；`807fb27` 在节点消息层忽略非本地选民发来的 `Campaign` 并在投票时检查候选人成员身份，日志结构本身无改动但避免了被移除节点的过期竞选驱动 term 污染；`c2c5a15`补 KV 层懒迭代/重开，不触碰 Raft 日志。

## 6 动手玩

```sh
# 日志核心：追加/查/提交/压缩
cargo test -p furnacedb-raft --lib log_append_get_has_basics
cargo test -p furnacedb-raft --lib log_compact_advances_base
# splice 分叉替换、conf 深拷、SpliceChange、已提交保护
cargo test -p furnacedb-raft --lib log_splice_replaces_divergent_tail
cargo test -p furnacedb-raft --lib log_splice_deep_copies_conf_entries
cargo test -p furnacedb-raft --lib log_splice_tracks_rewritten_suffix_and_truncation
cargo test -p furnacedb-raft --lib log_splice_rejects_invalid_and_committed_mutations
# 节点落盘：改写后缀、截断删尾、压缩后拒绝非法 base
cargo test -p furnacedb-raft --lib follower_append_persists_overwritten_suffix
cargo test -p furnacedb-raft --lib follower_append_truncation_persists_tail_deletion
cargo test -p furnacedb-raft --lib append_base_index_zero_rejected_on_compacted_follower
cargo test -p furnacedb-raft --lib snapshot_install_discards_stale_persisted_suffix
```

小实验（Rust 测试片段）：提交第 1 页后，用新 term 的分叉条目替换未提交的第 2 页，观察旧尾被截断且第 1 页原封不动：

```rust
use furnacedb_raft::{Entry, RaftLog};

let mut log = RaftLog::new();
log.append(1, Some(b"a".to_vec())).unwrap();
log.append(1, Some(b"b".to_vec())).unwrap();
log.append(1, Some(b"c".to_vec())).unwrap();
log.commit(2).unwrap(); // 1,2 已提交，3 未提交

let cut = log.splice(3, &[Entry {
    index: 3, term: 2, command: Some(b"C".to_vec()), conf: None,
}]).unwrap();
assert!(cut.changed);
assert_eq!((cut.cut_at, cut.old_last, cut.new_last), (3, 3, 3));
assert_eq!(log.get(3).unwrap().term, 2);
assert_eq!(log.get(2).unwrap().command.as_deref(), Some(&b"b"[..]));

// 改写已提交的第 2 页必须被拒绝
let bad = [Entry { index: 2, term: 2, command: Some(b"X".to_vec()), conf: None }];
assert!(log.splice(2, &bad).is_err());
```

## 7 自测 3 问

<details><summary>1. commit 与 apply 差在哪？谁需要过半？</summary>commit 是日志层面的多数派复制结果（`advance_commit` 用多数派 match 中位数且只提交当前 term 条目），`RaftLog::commit` 只把水位推进并保持单调，保证持久性；apply 是本地状态机按 index 顺序执行已提交条目（`FurnaceStateMachine::apply` 并持久化 applied index），负责可见性，不需要再过半。已提交未应用的条目会在重启时由 `Node::open` 重放。</details>
<details><summary>2. `splice` 为什么必须返回 `SpliceChange`，而不是只返回是否变化？</summary>follower 之前可能在磁盘上存着与新 leader 不同的未提交后缀，以及比新条目更长的尾。若只把“新进来的条目”落盘，旧冲突行和应截断的行会留在存储里，重启后 `Node::open` 会加载它们造成幽灵条目或校验失败。`cut_at` 告诉从哪个 index 开始把内存后缀重写为磁盘行，`old_last/new_last` 告诉是否要删除 `new_last+1..old_last`；正是这个契约让“日志对账”和“持久化对账”保持一致。</details>
<details><summary>3. 压缩掉的前缀还能用 `has` 核对吗？`base_index/base_term` 有什么用？</summary>能。`get` 对 `index <= base_index` 返回 `None`，但 `has(index, term)` 对 `base_index` 比较 `base_term`，对 0 永远返 true，对活页条目查 term。这样 follower/leader 做 `Append` 的 `base_index/base_term` 一致性检查以及快照恢复后的比对时，仍能确认“基线那一页确实属于某 term”，不会因为条目被 compact 就把有效前缀误判为分叉。</details>

## 8 误区与扩展

- **误解“已提交条目可以像普通尾部一样被新 leader 覆盖”**：错。Raft 的安全核心就是已提交条目永不改写；`splice` 对 `<= commit_index` 的位置要求内容完全一致，切点一旦落入已提交区直接 `Corruption`，节点在 `advance_commit` 也只提交当前 term 的条目。
- **误解“`Entry.command == Some(vec![])` 与空白 noop 在所有层都一样”**：只在持久化字节层同形：`encode_log_value` 对两者都只写 8 字节 term，`decode_log_value` 把 8 字节行解码为 noop（历史兼容测试 `log_value_preserves_noop_and_empty_command_legacy_bytes`）。内存里 `Entry::is_noop` 会区分二者；应用层把空 command 当普通命令解码失败，因此不要把空 payload 当有效用户命令。
- **误解“`compact` 后日志条目没了，所以 term 历史也没了”**：快照保存 `last_index/last_term` 作为新 `base_index/base_term`，`has` 仍能核对基线；但更早的前缀确实不可再 `get`——这正是快照阈值与日志回收存在的意义，落后者必须走快照安装而不是继续 Append。
- **误解“`splice` 传入非法条目会先改一半再报错”**：错。`splice` 在任何状态变更前完成全部入参校验（连续 index、非零 term、Entry/ConfChange 合法），并在已提交区做内容比对；校验失败时日志保持原样，节点再把错误作为 `Corruption` 上报。
- 继续读：节点主线 `../.algorithms/raft.md`；辅助机制 `../.algorithms/raft-aux.md`；传输与 wire 编码 `../.algorithms/tcp-codec.md`；持久化结构 `raft-persist.md`；故事版 `../docs/09-Raft-选馆长抄书.md`、`../docs/13-Raft深水区-日志与沙盘.md`；手记 `../.commit/6dddbe5-raft-consensus.md`、`../.commit/dcdba66-raft-harden.md`、`../.commit/3b8f473-raft-membership.md`、`../.commit/fbaf754-rust-port.md`、`../.commit/807fb27-raft-removal-and-crash-wait.md`。
