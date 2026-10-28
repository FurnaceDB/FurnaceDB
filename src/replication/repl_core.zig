//! 非Raft复制协议的共享基质（链复制，
//! 同步主备份）：内存中的操作日志，每node应用
//! index 以原子方式持续存在于每个操作和协议注册表中。
//!
//! # 为什么要有这一层"共用基座"
//!
//! 多余非 Raft 都要协议三样东西:(a) 全序op,(b) 每节点按序回放做追
//! 赶，(c) 崩溃安全的应用位置。两份实现、一份代码——与合并的
//! “第二份实现”纪律一致：journal 是真相之源,DB 是派生状态。
//! 索引与纪元落盘逻辑写两次，迟早有一处罢了，于是抽到一处。
//!
//! # 比喻:复制协议的"总账本"
//!
//! 日记本是总账，每条都有一个序号；每个副本DB是本账的影子，已应用
//! 索引就是“影子抄到第几页”的标注。簿记只在账本上发生，影子
//! 只追账,绝不反向改账。
//!
//! 故障模型：仅故障停止（终止=进程消失，磁盘完好无损）。
//! 网络分区需要隔离（epochs/terms）； Raft (`raft_*`) 拥有
//! 这个问题——这些协议假设一个稳定的成员资格观点并说
//! 在他们的文档中如此大声。
//!
//! Generation fencing (epochs)：每个操作都携带它的日志生成
//! 被附加，并且每个商店都保留其采用的一代。
//! 大声执行规则：一代人只会前进（`bumpEpoch`，
//! `writeEpoch`);来自比商店老一代的操作被拒绝
//! (`StaleEpoch`) 而不是分叉状态——这就是阻止僵尸的原因
//! ex-primary 的 Same-seq 发散写入会静默合并。较新的
//! 生成是通过操作以原子方式采用的（这就是让我们重新加入
//! 重播在各代之间趋于一致）。故障转移入口点
//! (`reconfigure`/`failover`) 明确选择新一代：挑选
//! 这是操作员的决定（每个故障转移都是唯一的），并且回归它是
//! 操作员错误 (`EpochRegression`)。
//!
//! NOT 纪元做什么：阻止分区前主节点为其提供服务
//! 在本地拥有陈旧的读/写（只能杀死它，或者租约，可以做
//! 那）。他们阻止POISONING其他人。分区仍保留在
//! 模型 — 在那里使用Raft。
//!
//! # Applied / epoch 落盘布局 (每节点 store 中的保留键)
//!
//!    +----------------------------+----------------------------+
//! |键“\x00__repl__/已应用”|键“\x00__repl__/epoch”|
//! | 8 字节 小尾数 u64 | 8 字节 小尾数 u64 |
//! | 0 = 从未应用 | 0 = 从未被围栏（新鲜DB）|
//!    +----------------------------+----------------------------+
//!    0                            8                            16
//!
//! 两者都写在与数据操作同`apply`里（applyOp），所以“applied N”与
//! “领养G代”永远同时落盘——崩溃恢复看不到半更新。
//!
//! # Op 的内存布局 (Op struct, 无磁盘字节序——journal 只在内存中)
//!
//!    +------+--------+-----+--------+-------+
//! |序列|善良|关键|价值|纪元 |
//! | u64 | 64 64 u8 | 64 u8 []u8| []u8 | u64 | 64 64
//!    +------+--------+-----+--------+-------+
//! 1 起始序号；删除的值为空片；纪元在附加时标记，
//! 之后家族 (in-flight 不变代)。
//!
//! 明确不做
//! - 不做网络分区击剑（Raft的事）；
//! - 不做后台追赶线程（调用方显式重播/重新加入）；
//! - 不做日志截断的自动GC (truncate 是显式API, 断言导出持久已);
//!   - 不做多进程协调。
//!
//! 不变量
//! - ops[i].seq == i + 1，永不出现空洞；
//! - 应用索引只单调递增，applyOp 强制严格按顺序 (seq == cur+1)；
//! - epoch只单调递增，跨代采用在同一个中原子发生；
//! - 预留`\x00__repl__/`永不作为用户数据。

const std = @import("std");
const kv_mod = @import("../kv/kv.zig");

/// Node 标识符（不透明 u64；0 永远不是有效成员）。
pub const NodeID = u64;
/// 单调操作序列号（日志中从 1 开始；0 = 无）。
pub const Seq = u64;

/// 复制操作类型。
pub const OpKind = enum(u8) {
    set = 1,
    del = 2,
};

/// 一个完全有序的操作。 `seq` 从每个集群 1 个开始； `value` 为空
/// 用于删除。 `epoch` 是在append: ops 处标记的隔离生成
/// 永远不会改变奔跑中的一代人，一代人只会向前迈进。
/// 拥有所有切片。
pub const Op = struct {
    seq: Seq,
    kind: OpKind,
    key: []u8,
    value: []u8, // 德尔为空
    epoch: u64, // 击剑生成（无默认值：必须盖章）

    /// 释放拥有的键/值切片（Op 拥有它们）。
    pub fn deinit(self: *Op, gpa: std.mem.Allocator) void {
        gpa.free(self.key);
        gpa.free(self.value);
        self.* = undefined;
    }
};

/// 内存中全序操作日志（重放的真相来源）。
/// 受测试规模限制；生产将通过检查点截断（
/// Raft 快照扮演相同的角色）。切勿静默截断：`truncate`
/// 是显式的，并断言该前缀在其他地方是持久的。
///
/// `epoch` 是当前的 fencing 生成：每个附加操作都被标记
/// 与它。一代又一代人只往前走（`bumpEpoch`）；每次操作检查
/// `applyOp` 拒绝被取代的世代，而不是默默地分叉。
pub const Journal = struct {
    allocator: std.mem.Allocator,
    ops: std.ArrayList(Op), // ops[i].seq == i + 1
    epoch: u64 = 1, // 从 1 开始围栏； 0 只是“从未初始化”

    /// 第 1 代的新鲜日志（0 表示“从未初始化”）。
    pub fn init(allocator: std.mem.Allocator) Journal {
        return .{ .allocator = allocator, .ops = .empty };
    }

    /// 发布每个操作和支持列表。
    pub fn deinit(self: *Journal) void {
        for (self.ops.items) |*o| o.deinit(self.allocator);
        self.ops.deinit(self.allocator);
        self.* = undefined;
    }

    /// 最高分配的 seq（空时为 0）。
    pub fn lastSeq(self: *const Journal) Seq {
        return @intCast(self.ops.items.len);
    }

    /// 附加一个集合操作，分配下一个序列。返回存储的操作。
    pub fn appendSet(self: *Journal, key: []const u8, value: []const u8) !*const Op {
        const seq: Seq = @intCast(self.ops.items.len + 1);
        const o: Op = .{
            .seq = seq,
            .kind = .set,
            .epoch = self.epoch, // 标记：此后从未变异
            .key = try self.allocator.dupe(u8, key),
            .value = try self.allocator.dupe(u8, value),
        };
        errdefer {
            self.allocator.free(o.key);
            self.allocator.free(o.value);
        }
        try self.ops.append(self.allocator, o);
        return &self.ops.items[self.ops.items.len - 1];
    }

    /// 附加删除操作，分配下一个序列。
    pub fn appendDel(self: *Journal, key: []const u8) !*const Op {
        const seq: Seq = @intCast(self.ops.items.len + 1);
        const o: Op = .{
            .seq = seq,
            .kind = .del,
            .epoch = self.epoch,
            .key = try self.allocator.dupe(u8, key),
            .value = try self.allocator.alloc(u8, 0),
        };
        errdefer {
            self.allocator.free(o.key);
            self.allocator.free(o.value);
        }
        try self.ops.append(self.allocator, o);
        return &self.ops.items[self.ops.items.len - 1];
    }

    /// 进入严格领先于当前一代的击剑一代。
    /// 操作员驱动（故障转移）：调用者必须保留新纪元
    /// 实时成员（参见chain.reconfigure / primary_backup.failover）。
    /// 回归或重复生成是一个操作员错误：声音很大。
    pub fn bumpEpoch(self: *Journal, next: u64) !void {
        if (next <= self.epoch) return error.EpochRegression;
        self.epoch = next;
    }

    /// 通过 seq（从 1 开始）借用 op，超出尾部时为 null。
    pub fn get(self: *const Journal, seq: Seq) ?*const Op {
        if (seq == 0 or seq > self.ops.items.len) return null;
        return &self.ops.items[seq - 1];
    }
};

/// 保留的 Applied-index 键前缀（绝不有效的用户数据）。
pub const applied_prefix: []const u8 = "\x00__repl__/";

fn appliedKey(gpa: std.mem.Allocator) ![]u8 {
    var out: std.ArrayList(u8) = .empty;
    errdefer out.deinit(gpa);
    try out.appendSlice(gpa, applied_prefix);
    try out.appendSlice(gpa, "applied");
    return out.toOwnedSlice(gpa);
}

/// 防护生成密钥 (u64 LE)。缺席（新鲜DB）读作 0 =
/// 第一个应用的操作采用“never fenced”。
fn epochKey(gpa: std.mem.Allocator) ![]u8 {
    var out: std.ArrayList(u8) = .empty;
    errdefer out.deinit(gpa);
    try out.appendSlice(gpa, applied_prefix);
    try out.appendSlice(gpa, "epoch");
    return out.toOwnedSlice(gpa);
}

/// 持久的围栏生成（从不围栏时为 0）。
pub fn readEpoch(store: kv_mod.KvStore, gpa: std.mem.Allocator) !u64 {
    const k = try epochKey(gpa);
    defer gpa.free(k);
    const v = try store.get(gpa, k);
    defer if (v) |x| gpa.free(x);
    const val = v orelse return 0;
    if (val.len != 8) return error.Corruption;
    return std.mem.readInt(u64, val[0..8], .little);
}

/// 保持围栏生成（单调：回归是操作员错误）。
/// 仅管理路径（故障转移颠簸）；每个操作的采用都在内部
/// `applyOp` 的原子批处理。
pub fn writeEpoch(store: kv_mod.KvStore, gpa: std.mem.Allocator, epoch: u64) !void {
    if (epoch == 0) return error.InvalidEpoch;
    const cur = try readEpoch(store, gpa);
    if (epoch < cur) return error.EpochRegression;
    if (epoch == cur) return;
    const k = try epochKey(gpa);
    defer gpa.free(k);
    var eb: [8]u8 = undefined;
    std.mem.writeInt(u64, &eb, epoch, .little);
    try store.put(k, &eb);
}

/// 应用的 seq 保留在 `store`（0 表示从未应用）。
/// 采用`KvStore`接口（不是`*db.DB`），因此复制逻辑是
/// 无需磁盘即可针对 `MemStore` 进行测试；生产合格证
/// `kv.fromDb(db)`。
pub fn readApplied(store: kv_mod.KvStore, gpa: std.mem.Allocator) !Seq {
    const k = try appliedKey(gpa);
    defer gpa.free(k);
    const v = try store.get(gpa, k);
    defer if (v) |x| gpa.free(x);
    const val = v orelse return 0;
    if (val.len != 8) return error.Corruption;
    return std.mem.readInt(u64, val[0..8], .little);
}

/// Apply 到 `store` 的一个操作，当且仅当它正是下一个预期的 seq，碰撞
/// 在同一批次中以原子方式持久应用index（相同
/// 模式 `FurnaceStateMachine.applyEntry` 使用）。无序apply 是
/// 协议错误：大声拒绝，从不默默重新排序。
///
/// 一代击剑一路走来：来自 OLDER 一代而不是
/// store 是一个被取代的一代写入（来自相同序列的不同分支
/// 僵尸前小学）并被`StaleEpoch`拒绝，而不是
/// 应用。 NEWER 代在同一代中以原子方式向前采用
/// 批处理（这就是跨代重新加入重放收敛的原因）。
/// 新鲜存储（epoch 0）采用它首先应用的任何内容。
pub fn applyOp(store: kv_mod.KvStore, op: *const Op, gpa: std.mem.Allocator) !void {
    const cur = try readApplied(store, gpa);
    if (op.seq != cur + 1) return error.OutOfOrder;
    const ce = try readEpoch(store, gpa);
    if (op.epoch < ce) return error.StaleEpoch;
    const ak = try appliedKey(gpa);
    defer gpa.free(ak);
    var ab: [8]u8 = undefined;
    std.mem.writeInt(u64, &ab, op.seq, .little);
    const ek = try epochKey(gpa);
    defer gpa.free(ek);
    var eb: [8]u8 = undefined;
    std.mem.writeInt(u64, &eb, op.epoch, .little);
    // 仅当采用前向时才包含纪元写入（相同的原子批次：
    // seq 和 Generation 一起移动或根本不移动）。
    const adopt = op.epoch > ce;
    switch (op.kind) {
        .set => {
            if (adopt) {
                try store.apply(&.{ .{ .key = op.key, .value = op.value }, .{ .key = ak, .value = &ab }, .{ .key = ek, .value = &eb } });
            } else {
                try store.apply(&.{ .{ .key = op.key, .value = op.value }, .{ .key = ak, .value = &ab } });
            }
        },
        .del => {
            if (adopt) {
                try store.apply(&.{ .{ .key = op.key, .value = null }, .{ .key = ak, .value = &ab }, .{ .key = ek, .value = &eb } });
            } else {
                try store.apply(&.{ .{ .key = op.key, .value = null }, .{ .key = ak, .value = &ab } });
            }
        },
    }
}

/// 按顺序将日志后缀`(from_seq, last_seq]` 重播到`store` 上。
/// 仅当应用的位置得到尊重时，每个操作幂等：始终通过
/// node 的真实 `readApplied`，在二手商店中永远不会是 0（这会重播）
/// 前缀和 - 当集合收敛时 - 复活已删除的键
/// 乱序...实际上按顺序完整重放也收敛，但浪费了
/// 工作并隐藏位置错误；严格的`applyOp`检查会捕获它们）。
pub fn replay(store: kv_mod.KvStore, journal: *const Journal, from_seq: Seq, gpa: std.mem.Allocator) !void {
    var s = from_seq + 1;
    while (journal.get(s)) |op| : (s += 1) {
        try applyOp(store, op, gpa);
    }
}

/// 本地点读取跳过保留键（拥有的值或空）。
pub fn readLocal(store: kv_mod.KvStore, gpa: std.mem.Allocator, key: []const u8) !?[]u8 {
    if (std.mem.startsWith(u8, key, applied_prefix)) return null;
    return store.get(gpa, key);
}

/// 复制协议选择器（字符串类型，如 `merger_name` /
/// `comparer_name`：未知名称无法打开`.raft`）。
pub const Protocol = enum {
    raft,
    chain,
    primary_backup,

    /// 稳定的线路名称（与字符串类型的配置键匹配）。
    pub fn name(self: Protocol) []const u8 {
        return switch (self) {
            .raft => "repl.Raft",
            .chain => "repl.ChainReplication",
            .primary_backup => "repl.PrimaryBackup",
        };
    }

    /// 宽松的解析：未知名称对`.raft`（compat）开放。
    pub fn parse(s: []const u8) Protocol {
        return tryParse(s) orelse .raft;
    }

    /// 严格解析：未知名称为 null。在 new 中更喜欢这个而不是 `parse`
    /// 代码 — 静默回退到 `.raft` 将拼写错误变成错误的协议。
    pub fn tryParse(s: []const u8) ?Protocol {
        if (std.mem.eql(u8, s, "repl.Raft")) return .raft;
        if (std.mem.eql(u8, s, "repl.ChainReplication")) return .chain;
        if (std.mem.eql(u8, s, "repl.PrimaryBackup")) return .primary_backup;
        return null;
    }
};

test "journal append/get sequencing" {
    const gpa = std.testing.allocator;
    var j = Journal.init(gpa);
    defer j.deinit();
    try std.testing.expectEqual(@as(Seq, 0), j.lastSeq());
    try std.testing.expect(j.get(1) == null);
    const a = try j.appendSet("k", "v");
    try std.testing.expectEqual(@as(Seq, 1), a.seq);
    const b = try j.appendDel("k");
    try std.testing.expectEqual(@as(Seq, 2), b.seq);
    try std.testing.expectEqual(@as(Seq, 2), j.lastSeq());
    try std.testing.expectEqualStrings("k", j.get(1).?.key);
    try std.testing.expect(j.get(3) == null);
    try std.testing.expect(j.get(0) == null);
}

test "applyOp is strictly in-order with atomic applied index" {
    // 在内存假上运行：复制逻辑不需要磁盘。这
    // DB支持的路径被`kv.fromDb`覆盖（参见kv.zig）加上
    // 链/主备份集成测试。
    const gpa = std.testing.allocator;
    var mem = kv_mod.MemStore.init(gpa);
    defer mem.deinit();
    const store = mem.store();
    var j = Journal.init(gpa);
    defer j.deinit();
    const a = try j.appendSet("k", "v1");
    const b = try j.appendSet("k", "v2");
    // 跳过将被拒绝，并且不会重新排序。
    try std.testing.expectError(error.OutOfOrder, applyOp(store, b, gpa));
    try applyOp(store, a, gpa);
    try std.testing.expectEqual(@as(Seq, 1), try readApplied(store, gpa));
    // 重新应用相同的操作会被拒绝（没有静默的双apply）。
    try std.testing.expectError(error.OutOfOrder, applyOp(store, a, gpa));
    try applyOp(store, b, gpa);
    const v = (try readLocal(store, gpa, "k")).?;
    defer gpa.free(v);
    try std.testing.expectEqualStrings("v2", v);
    // 保留键对于读取来说是不可见的。
    try std.testing.expect(try readLocal(store, gpa, "\x00__repl__/applied") == null);
}

test "replay converges a fresh store to the journal" {
    const gpa = std.testing.allocator;
    var mem = kv_mod.MemStore.init(gpa);
    defer mem.deinit();
    const store = mem.store();
    var j = Journal.init(gpa);
    defer j.deinit();
    _ = try j.appendSet("a", "1");
    _ = try j.appendSet("b", "2");
    _ = try j.appendDel("a");
    try replay(store, &j, 0, gpa);
    try std.testing.expect(try readLocal(store, gpa, "a") == null);
    const v = (try readLocal(store, gpa, "b")).?;
    defer gpa.free(v);
    try std.testing.expectEqualStrings("2", v);
    try std.testing.expectEqual(@as(Seq, 3), try readApplied(store, gpa));
    // 从真实位置重放后缀是无操作的。
    try replay(store, &j, 3, gpa);
    try std.testing.expectEqual(@as(Seq, 3), try readApplied(store, gpa));
}

test "protocol parse fails open to raft" {
    try std.testing.expectEqual(Protocol.raft, Protocol.parse("repl.Raft"));
    try std.testing.expectEqual(Protocol.chain, Protocol.parse("repl.ChainReplication"));
    try std.testing.expectEqual(Protocol.primary_backup, Protocol.parse("repl.PrimaryBackup"));
    try std.testing.expectEqual(Protocol.raft, Protocol.parse("bogus"));
    try std.testing.expectEqualStrings("repl.ChainReplication", Protocol.chain.name());
}

test "protocol tryParse is strict" {
    try std.testing.expectEqual(Protocol.chain, Protocol.tryParse("repl.ChainReplication").?);
    try std.testing.expect(Protocol.tryParse("bogus") == null);
    try std.testing.expect(Protocol.tryParse("") == null);
}

test "stale generation ops are rejected, never merged" {
    // 分叉场景：成员采用第 2 代，然后被取代
    // 第 1 代操作与恰好正确的下一个 seq 一起到达。
    // 仅 Seq-gating 就会 ACCEPT 它（相同的 seq！）；纪元检查必须
    // 拒绝它，保持收敛值不变。
    const gpa = std.testing.allocator;
    var mem = kv_mod.MemStore.init(gpa);
    defer mem.deinit();
    const store = mem.store();
    var j = Journal.init(gpa);
    defer j.deinit();
    const a = try j.appendSet("k", "v1");
    try applyOp(store, a, gpa);
    try j.bumpEpoch(2);
    const b = try j.appendSet("k", "v2");
    try applyOp(store, b, gpa);
    // 伪造的僵尸操作：正确的下一个序列（3），错误的（旧）一代。
    const fk = try gpa.dupe(u8, "k");
    defer gpa.free(fk);
    const fv = try gpa.dupe(u8, "evil");
    defer gpa.free(fv);
    const zombie = Op{ .seq = 3, .kind = .set, .key = fk, .value = fv, .epoch = 1 };
    try std.testing.expectError(error.StaleEpoch, applyOp(store, &zombie, gpa));
    // 无分叉：收敛价值不变，仓位不变。
    const v = (try readLocal(store, gpa, "k")).?;
    defer gpa.free(v);
    try std.testing.expectEqualStrings("v2", v);
    try std.testing.expectEqual(@as(Seq, 2), try readApplied(store, gpa));
    try std.testing.expectEqual(@as(u64, 2), try readEpoch(store, gpa));
}

test "epoch generations only move forward" {
    const gpa = std.testing.allocator;
    var mem = kv_mod.MemStore.init(gpa);
    defer mem.deinit();
    const store = mem.store();
    var j = Journal.init(gpa);
    defer j.deinit();
    try std.testing.expectEqual(@as(u64, 1), j.epoch);
    try std.testing.expectError(error.EpochRegression, j.bumpEpoch(1));
    try std.testing.expectError(error.EpochRegression, j.bumpEpoch(0));
    try j.bumpEpoch(2);
    try std.testing.expectEqual(@as(u64, 2), j.epoch);
    // 管理写入路径也很单调（新鲜存储隐式采用，
    // 回归已采用的商店是响亮的）。
    try writeEpoch(store, gpa, 2);
    try std.testing.expectError(error.EpochRegression, writeEpoch(store, gpa, 1));
    try std.testing.expectError(error.InvalidEpoch, writeEpoch(store, gpa, 0));
    // ...而每操作的采用仍然会汇聚一个新的商店。
    try std.testing.expectEqual(@as(u64, 2), try readEpoch(store, gpa));
}
