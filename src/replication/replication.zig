//! 通过确定性 Raft 集群进行主备复制。
//!
//! #为什么在Raft上方再包一层
//!
//! Raft 已经把日志从leader复制到follower;本模块是面向用户的主从复制
//! (primary-backup)抽象，把Raft的"认知"翻译成"角色、写路由、分层读
//! (线性化 vs 陈旧)、复制延迟可失效、带硬保证的故障转移”。
//! 的细节 (term/election/commit) 交易Raft，这里只回答“谁是主、写到哪”
//! 了、读该去哪"。
//!
//! # 比喻:Raft 是邮局,本模块是前台
//!
//! Raft 负责把信 (日志入境) 可靠送达;本模块是前台接待——登记、查件、
//! 告诉客户"您的写入已送达全部节点"。前台绝不自己送信,只查邮局状态。
//!
//! Raft 层已经复制了 log 条目 leader -> 关注者；这
//! 模块是顶部面向用户的主从复制（主备）抽象：
//! 角色、写入路由、分层读取（线性化与陈旧）、复制
//! 滞后可观察性和故障转移具有硬性保证。
//!
//! # 物理布局:收据与读结果编码
//!
//! 收据 { index: Index, 主要: NodeID } (Index/NodeID 均 u64)
//! 读取结果编码(raft_store,见decodeRead):
//! 0 → 不存在（空）
//! 1 ++ uvarint len ++ 值 → 当前
//!
//! 设计规则（每一个都是主备系统中过去的错误类别）：
//! * 角色NEVER缓存：`role()`/`primary()`查询实时leader
//! 每次通话。缓存的“我是主要的”是裂脑写入的发生方式。
//! * 所有等待都是有界的（`max_rounds`）：这里没有任何东西可以挂起，它可以
//! 只返回`error.Timeout`。
//! * `write` 仅在提交条目后返回 `Receipt` AND
//! 应用于每个可到达的node。相反`error.Timeout`则NOT
//! 意思是“未提交”——该条目稍后可能commit（参见`write`）。
//! * 该类型借用簇（如 `FurnaceStateMachine` 借用簇）
//! DB)：调用者拥有`*Cluster`并且必须使其保持活动状态。
//!
//! 所有权：`key`/`value` 切片被借用；返回值被拥有
//! （调用者使用相同的分配器释放）； `Receipt` 是一个普通值。
//!
//! # lag计算(排水,永不下溢)
//!
//! 滞后(id) = commitIndex -| appliedIndex(id) (雨水减量)
//! commitIndex = log.commit_index 的活动节点的最大值
//! appliedIndex(id) = node.applied_index（如果未知/向下则为 0）
//! null when nodeunknown/down (死节点是"消失",不是"落后")
//!
//! 明确不做
//! - 不存储角色（每次查leader）；
//! - 不做无限等待（全部有界，超时error.Timeout）；
//! - 不做未提交付款的保证（无收据的建议可能造成损失）；
//! - 不拥有集群（调用方保活借用）。
//!
//! 不变量
//! - 至多一名主选（零个也合法，选举中）；
//! - commitIndex单调不减；
//! - 已收到的写入在故障转移后仍可（Raft commit 规则）；
//! - 滞后水渠，永不下溢。

const std = @import("std");
const types = @import("../raft/raft_types.zig");
const cluster_mod = @import("../raft/raft_cluster.zig");
const store_mod = @import("../raft/raft_store.zig");
const util = @import("../kv/util.zig");

/// Node 标识符（raft NodeID 的别名）。
pub const NodeID = types.NodeID;
/// Log index（raft Index 的别名）。
pub const Index = types.Index;
/// 借用Raft 集群句柄。
pub const Cluster = cluster_mod.Cluster;

/// 主备角色一node，实时解析。 `null`（参见`role`）
/// 表示node 未知或已关闭 - 关闭是NOT 次要的。
pub const Role = enum {
    primary,
    secondary,
};

/// 确认复制写入：`index` 已提交并应用
/// 在每个可到达的node 上，`primary` 都提供服务。
pub const Receipt = struct {
    index: Index,
    primary: NodeID,
};

/// 通过`*Cluster` 借用主备份句柄。
pub const Replication = struct {
    cluster: *Cluster,

    /// 包装一个活动集群（借用；必须比该句柄寿命更长）。
    pub fn init(cluster: *Cluster) Replication {
        return .{ .cluster = cluster };
    }

    /// 实时主 ID，如果恰好有一个 node 认为自己是 leader。
    /// `null` 在选举、平局或majority 失败期间 — 致电者必须
    /// 将“无主”视为正常状态，而不是错误。
    pub fn primary(self: *Replication) ?NodeID {
        return self.cluster.leader();
    }

    /// `id` 的实时角色：`.primary`，当且仅当它是单个 leader，
    /// `.secondary` 当且仅当它已启动但不是 leader，`null` 当且仅当未知/关闭。
    pub fn role(self: *Replication, id: NodeID) ?Role {
        if (self.cluster.nodes.get(id) == null) return null;
        const lid = self.cluster.leader() orelse return .secondary;
        return if (lid == id) .primary else .secondary;
    }

    /// 复制写入：在主数据库上提议，等待commit，然后等待
    /// 直到每个可到达的node都应用了它。返回收据。
    ///
    /// 失败契约（仔细阅读）：
    /// * `error.NoLeader` — 目前没有任何一次初选（选举、平局、
    /// 或 majority 向下）。没有提出任何建议。
    /// * `error.Timeout` — commit/apply 未完成 200 轮。
    /// 条目MAY之后仍然是commit（majority在我们给出之后到达
    /// 向上）;重试写入是安全的（相同的键+值收敛），但是
    /// 仅针对完全同步的写入返回收据。
    pub fn write(
        self: *Replication,
        gpa: std.mem.Allocator,
        key: []const u8,
        value: []const u8,
    ) !Receipt {
        const c = self.cluster;
        const op = try store_mod.encodeSet(gpa, key, value);
        defer gpa.free(op);
        const p = try c.propose(op);
        try c.waitCommitted(p.index, 200);
        try c.waitApplied(p.index, 200);
        return .{ .index = p.index, .primary = p.leader };
    }

    /// 复制删除（逻辑删除像任何写入一样复制）。
    pub fn delete(self: *Replication, gpa: std.mem.Allocator, key: []const u8) !Receipt {
        const c = self.cluster;
        const op = try store_mod.encodeDel(gpa, key);
        defer gpa.free(op);
        const p = try c.propose(op);
        try c.waitCommitted(p.index, 200);
        try c.waitApplied(p.index, 200);
        return .{ .index = p.index, .primary = p.leader };
    }

    /// 线性化读取：通过ReadIndex路由到主节点（看到每个
    /// 提交写入）。当没有时失败并显示`error.NoLeader`
    /// 单小学。拥有值或空时为 null。
    pub fn read(self: *Replication, gpa: std.mem.Allocator, key: []const u8) !?[]u8 {
        const q = try store_mod.encodeGet(gpa, key);
        defer gpa.free(q);
        const raw = try self.cluster.readOnLeader(q, 200);
        return decodeRead(gpa, raw);
    }

    /// 从一个node（任何角色）读取的内容可能是过时的：便宜，永远不会阻塞
    /// quorum，但可能落后主要`lag(id)`。用于
    /// 耐过时路径（缓存、仪表板），从不用于决策
    /// 需要“让所有看到的副本都写W”。
    /// `error.UnknownNode` 当`id` 已关闭或从未存在时。
    pub fn readStale(
        self: *Replication,
        gpa: std.mem.Allocator,
        id: NodeID,
        key: []const u8,
    ) !?[]u8 {
        if (self.cluster.nodes.get(id) == null) return error.UnknownNode;
        const q = try store_mod.encodeGet(gpa, key);
        defer gpa.free(q);
        const raw = try self.cluster.readLocal(id, q);
        return decodeRead(gpa, raw);
    }

    /// 活动节点上的最高 commit index（没有时为 0）。单调同时
    /// 集群取得进展；基线 `lag()` 措施。
    pub fn commitIndex(self: *Replication) Index {
        var max: Index = 0;
        var it = self.cluster.nodes.iterator();
        while (it.next()) |kv| max = @max(max, kv.value_ptr.*.log.commit_index);
        return max;
    }

    /// 应用了一个node 的index（未知/关闭时为0）。
    pub fn appliedIndex(self: *Replication, id: NodeID) Index {
        const n = self.cluster.nodes.get(id) orelse return 0;
        return n.applied_index;
    }

    /// log 条目中 `id` 的复制滞后：`commitIndex - applied`，
    /// 饱和（即使短暂重新启动node也不会下溢
    /// 报告应用的index 高于实时最大值commit）。
    /// `null` 当node 未知/已关闭时 — 死去的node 消失了，
    /// 不“滞后”。
    pub fn lag(self: *Replication, id: NodeID) ?u64 {
        if (self.cluster.nodes.get(id) == null) return null;
        return self.commitIndex() -| self.appliedIndex(id);
    }

    /// 勾选直到`id` 应用了`index`（有界）。 `error.UnknownNode`
    /// 当下降时； `error.Timeout` 当它无法及时赶上时 (e.g.
    /// 仍然被分割——首先修复它）。
    pub fn waitSynced(self: *Replication, id: NodeID, index: Index, max_rounds: usize) !void {
        if (self.cluster.nodes.get(id) == null) return error.UnknownNode;
        var i: usize = 0;
        while (i < max_rounds) : (i += 1) {
            if (self.appliedIndex(id) >= index) return;
            try self.cluster.tick();
        }
        return error.Timeout;
    }

    /// 故障转移：使当前主节点崩溃并等待新的主节点出现
    /// 初生出现，簇稳定下来。返回新的主节点。
    ///
    /// 保证：在故障转移之前，每次写入都会以 `Receipt` 确认
    /// 之后保持可读（Raft commit 规则）。未提交的提案
    /// （没有收据）可能会丢失——这是固有的，而不是错误。
    /// 被杀死的前主节点会保留其磁盘状态，并且稍后可以 `restart`
    /// 作为辅助（请参阅故障转移测试）。
    pub fn failover(self: *Replication, max_rounds: usize) !NodeID {
        const c = self.cluster;
        const old = c.leader() orelse return error.NoLeader;
        try c.kill(old);
        const new = try c.runUntilLeader(max_rounds);
        // 被杀的node无法赢得选举；断言不变量。
        std.debug.assert(new != old);
        // 解决：让落后者apply任何人申请的一切。
        try c.tickN(@min(max_rounds, 10));
        var max_applied: Index = 0;
        var it = c.nodes.iterator();
        while (it.next()) |kv| max_applied = @max(max_applied, kv.value_ptr.*.applied_index);
        try c.waitApplied(max_applied, max_rounds);
        return new;
    }
};

/// 解码状态机读取结果（拥有、拥有或空输出）。
/// 编码（`raft_store.zig:200-220`）：`0` = 不存在，`1 ++ len ++ value`。
/// 每条路径上的缓冲区都会被释放，包括损坏。
fn decodeRead(gpa: std.mem.Allocator, raw: []u8) !?[]u8 {
    defer gpa.free(raw);
    if (raw.len < 1) return error.Corruption;
    if (raw[0] == 0) return null;
    if (raw[0] != 1) return error.Corruption;
    const vl = try util.decodeUvarint(raw[1..]);
    const vs = try util.checkedSlice(raw, 1 + vl.len, vl.value);
    if (1 + vl.len + vs.len != raw.len) return error.Corruption;
    return try gpa.dupe(u8, vs);
}

const repl_config: cluster_mod.Config = .{
    .election_timeout_min_ms = 40,
    .election_timeout_max_ms = 80,
    .heartbeat_interval_ms = 10,
    .max_append_entries = 100,
    .snapshot_threshold = 0, // 禁用：这些测试执行 log 路径
};

fn openReplCluster(gpa: std.mem.Allocator, io: std.Io, base: []const u8, seed: u64) !*Cluster {
    const dir = std.Io.Dir.cwd();
    dir.deleteTree(io, base) catch {};
    return Cluster.open(gpa, io, base, 3, repl_config, seed);
}

test "replication primary writes, secondaries converge" {
    const gpa = std.testing.allocator;
    const io = std.testing.io;
    const base = "test-repl-basic-001";
    var c = try openReplCluster(gpa, io, base, 501);
    defer {
        c.close();
        std.Io.Dir.cwd().deleteTree(io, base) catch {};
    }
    var r = Replication.init(c);
    const p0 = try c.runUntilLeader(200);
    try std.testing.expectEqual(Role.primary, r.role(p0).?);
    // 另外两个开始时是次要的。
    var id: NodeID = 1;
    while (id <= 3) : (id += 1) {
        if (id == p0) continue;
        try std.testing.expectEqual(Role.secondary, r.role(id).?);
    }
    var last: Index = 0;
    var i: usize = 0;
    while (i < 5) : (i += 1) {
        var kb: [32]u8 = undefined;
        var vb: [32]u8 = undefined;
        const k = try std.fmt.bufPrint(&kb, "rk{d:0>3}", .{i});
        const v = try std.fmt.bufPrint(&vb, "rv{d}", .{i});
        const rcpt = try r.write(gpa, k, v);
        try std.testing.expectEqual(p0, rcpt.primary);
        last = rcpt.index;
    }
    // 每个辅助同步到最后的收据；滞后消耗为零。
    id = 1;
    while (id <= 3) : (id += 1) {
        try r.waitSynced(id, last, 200);
        try std.testing.expectEqual(@as(?u64, 0), r.lag(id));
    }
    // node 与 node 的读取相同（陈旧 == 静止时可线性化）。
    i = 0;
    while (i < 5) : (i += 1) {
        var kb: [32]u8 = undefined;
        const k = try std.fmt.bufPrint(&kb, "rk{d:0>3}", .{i});
        var vb: [32]u8 = undefined;
        const want = try std.fmt.bufPrint(&vb, "rv{d}", .{i});
        const lin = try r.read(gpa, k);
        defer if (lin) |x| gpa.free(x);
        try std.testing.expectEqualStrings(want, lin.?);
        id = 1;
        while (id <= 3) : (id += 1) {
            const st = try r.readStale(gpa, id, k);
            defer if (st) |x| gpa.free(x);
            try std.testing.expectEqualStrings(want, st.?);
        }
    }
}

test "replication stale lags, linearizable does not" {
    const gpa = std.testing.allocator;
    const io = std.testing.io;
    const base = "test-repl-stale-001";
    var c = try openReplCluster(gpa, io, base, 502);
    defer {
        c.close();
        std.Io.Dir.cwd().deleteTree(io, base) catch {};
    }
    var r = Replication.init(c);
    const p0 = try c.runUntilLeader(200);
    const sec: NodeID = if (p0 == 1) 2 else 1;
    _ = try r.write(gpa, "sk", "v1");
    try r.waitSynced(sec, r.commitIndex(), 200);
    // 对辅助分区进行分区，然后写入majority。
    try c.isolate(sec);
    const rcpt = try r.write(gpa, "sk", "v2");
    _ = rcpt;
    // 隔离的辅助设备落后：滞后 > 0，陈旧读取显示 v1。
    const l = r.lag(sec).?;
    try std.testing.expect(l > 0);
    const stale = try r.readStale(gpa, sec, "sk");
    defer if (stale) |x| gpa.free(x);
    try std.testing.expectEqualStrings("v1", stale.?);
    // 线性化读取（通过主节点）参见 v2。
    const lin = try r.read(gpa, "sk");
    defer if (lin) |x| gpa.free(x);
    try std.testing.expectEqualStrings("v2", lin.?);
    // 治愈：次要赶上，滞后流失，陈旧收敛。
    c.heal(sec);
    try r.waitSynced(sec, r.commitIndex(), 200);
    try std.testing.expectEqual(@as(?u64, 0), r.lag(sec));
    const stale2 = try r.readStale(gpa, sec, "sk");
    defer if (stale2) |x| gpa.free(x);
    try std.testing.expectEqualStrings("v2", stale2.?);
}

test "replication failover keeps committed writes" {
    const gpa = std.testing.allocator;
    const io = std.testing.io;
    const base = "test-repl-failover-001";
    var c = try openReplCluster(gpa, io, base, 503);
    defer {
        c.close();
        std.Io.Dir.cwd().deleteTree(io, base) catch {};
    }
    var r = Replication.init(c);
    const p0 = try c.runUntilLeader(200);
    var i: usize = 0;
    while (i < 10) : (i += 1) {
        var kb: [32]u8 = undefined;
        var vb: [32]u8 = undefined;
        const k = try std.fmt.bufPrint(&kb, "fk{d:0>3}", .{i});
        const v = try std.fmt.bufPrint(&vb, "fv{d}", .{i});
        _ = try r.write(gpa, k, v);
    }
    // 使主系统崩溃；必须出现一个新的。
    const p1 = try r.failover(300);
    try std.testing.expect(p1 != p0);
    try std.testing.expectEqual(Role.primary, r.role(p1).?);
    try std.testing.expect(r.role(p0) == null); // 下来不是次要的
    try std.testing.expect(r.lag(p0) == null);
    // 每个已确认的写入都会在新的主数据库上生存。
    i = 0;
    while (i < 10) : (i += 1) {
        var kb: [32]u8 = undefined;
        var vb: [32]u8 = undefined;
        const k = try std.fmt.bufPrint(&kb, "fk{d:0>3}", .{i});
        const want = try std.fmt.bufPrint(&vb, "fv{d}", .{i});
        const got = try r.read(gpa, k);
        defer if (got) |x| gpa.free(x);
        try std.testing.expectEqualStrings(want, got.?);
    }
    // 前主节点作为辅助节点重新启动并完全赶上。
    try c.restart(p0);
    try std.testing.expectEqual(Role.secondary, r.role(p0).?);
    try r.waitSynced(p0, r.commitIndex(), 300);
    try std.testing.expectEqual(@as(?u64, 0), r.lag(p0));
    const st = try r.readStale(gpa, p0, "fk000");
    defer if (st) |x| gpa.free(x);
    try std.testing.expectEqualStrings("fv0", st.?);
    // 故障转移+重新加入后，集群仍提供写入服务。
    _ = try r.write(gpa, "fk010", "fv10");
    const got = try r.read(gpa, "fk010");
    defer if (got) |x| gpa.free(x);
    try std.testing.expectEqualStrings("fv10", got.?);
}

// 通过主备份API确定性混乱：种子写入，
// 删除、终止、重新启动、分区和两次故障转移。密钥用于
// 最多一次，因此每个收到的写入永远都有一个准确的期望值；
// 超时尝试落在`touched`（仅收敛 - 它们可能commit
// 之后）。不变量：收到的写入保持线性可读，角色
// 保持诚实，休息时滞后，commitIndex 永不倒退。
test "replication chaos keeps receipts, roles and lag honest" {
    const gpa = std.testing.allocator;
    const io = std.testing.io;
    const base = "test-repl-chaos-001";
    const seed = util.testSeed(io, gpa);
    var c = try openReplCluster(gpa, io, base, if (seed == 0) 505 else seed);
    defer {
        c.close();
        std.Io.Dir.cwd().deleteTree(io, base) catch {};
    }
    var r = Replication.init(c);

    const Prng = struct {
        s: u64,
        fn below(self: *@This(), n: usize) usize {
            var x = self.s;
            x ^= x >> 12;
            x ^= x << 25;
            x ^= x >> 27;
            self.s = x;
            return @as(usize, @intCast((x *% 2685821657736338717) % @as(u64, @intCast(n))));
        }
    };
    var rng = Prng{ .s = if (seed == 0) 0xBEEC40C5 else seed *% 0x9e3779b97f4a7c15 };
    // 确切的期望：收到的仅写入（拥有的密钥 -> 拥有的值；
    // 空值标记已收到的删除）。
    var expected: std.StringHashMapUnmanaged([]u8) = .empty;
    defer {
        var it = expected.iterator();
        while (it.next()) |kv| {
            gpa.free(kv.key_ptr.*);
            gpa.free(kv.value_ptr.*);
        }
        expected.deinit(gpa);
    }
    // 仅收敛密钥：已尝试但未确认（稍后可能commit）。
    var touched: std.StringHashMapUnmanaged(void) = .empty;
    defer {
        var it = touched.iterator();
        while (it.next()) |kv| gpa.free(kv.key_ptr.*);
        touched.deinit(gpa);
    }
    var down: [3]bool = .{ false, false, false };
    var down_count: usize = 0;
    var isolated: [3]bool = .{ false, false, false };
    var cursor: usize = 0;
    var last_commit: Index = 0;

    const checkRoles = struct {
        fn f(rr: *Replication) !void {
            var primaries: usize = 0;
            var id: NodeID = 1;
            while (id <= 3) : (id += 1) {
                const role = rr.role(id);
                if (rr.cluster.nodes.get(id) == null) {
                    try std.testing.expect(role == null);
                    try std.testing.expect(rr.lag(id) == null);
                } else if (role.? == .primary) {
                    primaries += 1;
                }
            }
            // 最多一个主要的；选举中期，零就很好了。
            try std.testing.expect(primaries <= 1);
            if (rr.primary()) |p| try std.testing.expectEqual(Role.primary, rr.role(p).?);
        }
    }.f;

    _ = try c.runUntilLeader(200);
    var round: usize = 0;
    while (round < 100) : (round += 1) {
        // 两次确定性故障转移；收据必须同时保存。
        if (round == 40 or round == 75) {
            if (r.primary() != null and down_count == 0) {
                _ = try r.failover(300);
            }
        }
        const op = rng.below(100);
        if (op < 35) {
            // 新钥匙，单组尝试。
            var kb: [32]u8 = undefined;
            var vb: [32]u8 = undefined;
            const k = try std.fmt.bufPrint(&kb, "qk{d:0>5}", .{cursor});
            const v = try std.fmt.bufPrint(&vb, "qv{d}", .{cursor});
            cursor += 1;
            const rcpt = r.write(gpa, k, v) catch {
                try touched.put(gpa, try gpa.dupe(u8, k), {});
                try c.tickN(2);
                continue;
            };
            _ = rcpt;
            try expected.put(gpa, try gpa.dupe(u8, k), try gpa.dupe(u8, v));
            try touched.put(gpa, try gpa.dupe(u8, k), {});
            // 读取您的收据：线性化读取可以立即看到它。
            const got = try r.read(gpa, k);
            defer if (got) |x| gpa.free(x);
            try std.testing.expectEqualStrings(v, got.?);
            try c.tickN(2);
        } else if (op < 45) {
            // 新鲜密钥，单次删除尝试（缺失密钥的墓碑）。
            var kb: [32]u8 = undefined;
            const k = try std.fmt.bufPrint(&kb, "qk{d:0>5}", .{cursor});
            cursor += 1;
            _ = r.delete(gpa, k) catch {
                try touched.put(gpa, try gpa.dupe(u8, k), {});
                try c.tickN(2);
                continue;
            };
            try expected.put(gpa, try gpa.dupe(u8, k), try gpa.dupe(u8, ""));
            try touched.put(gpa, try gpa.dupe(u8, k), {});
            try c.tickN(2);
        } else if (op < 55) {
            if (down_count > 0) {
                try c.tickN(2);
                continue;
            }
            const id: NodeID = @intCast(rng.below(3) + 1);
            if (c.nodes.get(id) == null) {
                try c.tickN(2);
                continue;
            }
            c.kill(id) catch {
                try c.tickN(2);
                continue;
            };
            down[id - 1] = true;
            down_count += 1;
            try c.tickN(3);
        } else if (op < 65) {
            var id: ?NodeID = null;
            var i: usize = 0;
            while (i < 3) : (i += 1) {
                if (down[i]) {
                    id = @intCast(i + 1);
                    break;
                }
            }
            if (id) |nid| {
                c.restart(nid) catch {};
                down[nid - 1] = false;
                down_count -= 1;
            }
            try c.tickN(3);
        } else if (op < 75) {
            var cands: [3]NodeID = .{ 0, 0, 0 };
            var nc: usize = 0;
            var i: usize = 0;
            while (i < 3) : (i += 1) {
                const nid: NodeID = @intCast(i + 1);
                if (!down[i] and !isolated[i] and c.nodes.get(nid) != null) {
                    cands[nc] = nid;
                    nc += 1;
                }
            }
            if (nc > 0) {
                const pick = cands[rng.below(nc)];
                c.isolate(pick) catch {};
                isolated[pick - 1] = true;
            }
            try c.tickN(3);
        } else if (op < 85) {
            var cands: [3]NodeID = .{ 0, 0, 0 };
            var nc: usize = 0;
            var i: usize = 0;
            while (i < 3) : (i += 1) {
                if (isolated[i]) {
                    cands[nc] = @intCast(i + 1);
                    nc += 1;
                }
            }
            if (nc > 0) {
                const pick = cands[rng.below(nc)];
                c.heal(pick);
                isolated[pick - 1] = false;
            }
            try c.tickN(5);
        } else {
            try c.tickN(3);
        }
        // 每轮诚实：角色理智，commit单调。
        try checkRoles(&r);
        const ci = r.commitIndex();
        try std.testing.expect(ci >= last_commit);
        last_commit = ci;
    }

    // 治愈+重启一切，选择，解决。
    {
        var i: usize = 0;
        while (i < 3) : (i += 1) {
            const nid: NodeID = @intCast(i + 1);
            if (isolated[i]) {
                c.heal(nid);
                isolated[i] = false;
            }
            if (down[i]) {
                c.restart(nid) catch {};
                down[i] = false;
                down_count -= 1;
            }
        }
    }
    _ = try c.runUntilLeader(300);
    {
        var max_applied: Index = 0;
        var it = c.nodes.iterator();
        while (it.next()) |kv| max_applied = @max(max_applied, kv.value_ptr.*.applied_index);
        try c.waitApplied(max_applied, 300);
    }
    // 每个收到的写入/删除的确切值。
    {
        var eit = expected.iterator();
        while (eit.next()) |kv| {
            const got = try r.read(gpa, kv.key_ptr.*);
            defer if (got) |x| gpa.free(x);
            if (kv.value_ptr.*.len == 0) {
                try std.testing.expect(got == null);
            } else {
                try std.testing.expect(got != null);
                try std.testing.expectEqualStrings(kv.value_ptr.*, got.?);
            }
        }
    }
    // 所有节点上每个触摸键的收敛。
    {
        var tit = touched.iterator();
        while (tit.next()) |kv| {
            const first = try r.readStale(gpa, 1, kv.key_ptr.*);
            defer if (first) |x| gpa.free(x);
            var id: NodeID = 2;
            while (id <= 3) : (id += 1) {
                const got = try r.readStale(gpa, id, kv.key_ptr.*);
                defer if (got) |x| gpa.free(x);
                if (first) |v0| {
                    try std.testing.expect(got != null);
                    try std.testing.expectEqualStrings(v0, got.?);
                } else {
                    try std.testing.expect(got == null);
                }
            }
        }
    }
    // 静止状态下到处都有滞后现象；角色最后诚实。
    {
        var id: NodeID = 1;
        while (id <= 3) : (id += 1) {
            try std.testing.expectEqual(@as(?u64, 0), r.lag(id));
        }
        try checkRoles(&r);
        try std.testing.expect(r.primary() != null);
    }
}

test "replication write fails without majority" {
    const gpa = std.testing.allocator;
    const io = std.testing.io;
    const base = "test-repl-quorum-001";
    var c = try openReplCluster(gpa, io, base, 504);
    defer {
        c.close();
        std.Io.Dir.cwd().deleteTree(io, base) catch {};
    }
    var r = Replication.init(c);
    _ = try c.runUntilLeader(200);
    _ = try r.write(gpa, "qk", "v1");
    // 杀死三人中的两人：majority 再也不能commit 了。
    try c.kill(1);
    try c.kill(2);
    // 诚实地报告角色/滞后：死亡节点是未知的，而不是次要的。
    try std.testing.expect(r.role(1) == null);
    try std.testing.expect(r.lag(2) == null);
    try std.testing.expectError(error.UnknownNode, r.readStale(gpa, 1, "qk"));
    try std.testing.expectError(error.UnknownNode, r.waitSynced(2, 1, 10));
    // 写入未被确认（任何错误：NoLeader now 或超时
    // 在幸存者不断单独求婚之后——无论哪种方式，都没有收据）。
    var acked = true;
    _ = r.write(gpa, "qk", "v2") catch {
        acked = false;
    };
    try std.testing.expect(!acked);
}
