//! 通过熔炉 DBs 进行同步主备复制。
//!
//! #为什么主备（主备）
//!
//! 一个主节点执行写并按顺序转发给备;写按策略确认,读走主(稳定主
//! 下线性化）或任意节点（stale）。比链式复制更少跳数：主直接扇区
//! 出到备，延迟O(1)又O(N)，代价是主是单点——主挂了要故障转移。
//!
//! # 比喻:主管与副主管
//!
//! 主管 (primary) 决定一切并抄送副主管 (backup); 副主管只记录,不决策。
//! 主管出事，副主管里“抄得最全”的接任——这就是promote-max。
//!
//! 一个主节点执行写入并转发它们以进行备份。
//! 根据确认策略对写入进行确认；读取到初级
//! （在稳定的初级下可线性化）或任何node（陈旧）。
//!
//! Ack 策略（在 `open` 选择，在集群生命周期内固定）：
//! * `.all` — 应用的每个成员（向下成员块写入
//! `error.NodeDown` 直到 `rejoin`)。故障转移时零确认写入丢失，
//! 最低可用性：经典的CP角。
//! * `.majority` — 主要 + 足够的备份，可供 3 中的 2 所应用。幸存下来
//! 一次失败不阻塞，但故障转移MUST促进直播
//! 使用最高应用的 seq 进行备份（`failover` 正是这样做的）。
//!
//! # 物理布局：ack计数与应用索引
//!
//! 主要应用的 seq S ──扇出──► 备份 1 应用 (<=S)
//! └► 已应用备份2 (<=S)
//! acked 当且仅当实时备份数 + 1 >= need
//! .all：需要= 3（全体成员）
//! .majority: 需要 = 2 (主 + 1 备)
//!
//! 为什么promote-max是安全的（单一失败，按顺序交付）：一个确认
//! 写入位于主节点和一些备份 B 上。如果主节点死亡，B 会被删除
//! 居住;提升的node已应用> = B的seq，并且按顺序交付
//! 意味着“应用 N”意味着“有 1..N”——因此它具有每个已确认的写入。
//! 两个同时发生的故障打破了这一点（记录、测试为错误，
//! 从来没有像无声的损失）。
//!
//! 故障模型：故障停止（与`chain.zig`相同）。分区前小学
//! 再加上一个新的初级会出现裂脑；这些协议没有防护
//! 令牌 — Raft (`raft_*`) 拥有分区。
//!
//! 明确不做
//! - 不做网络分区击剑（Raft的事）；
//! - 不做自动故障转移（故障转移是操作员显式调用）；
//! - 不做部分 ack 后继续 (NoQuorum 就是大声拒绝);
//! - 不做多主（primary 唯一，kill 后 null 直到故障转移）。
//!
//! 不变量
//! -primary 唯一或 null，从不出现两个primary；
//! - 确认在单故障下写幸存者必然持有（promote-max）；
//! - 应用索引只单调递增，与期刊相邻一致；
//! - epoch只单调递增(EpochRegression)。

const std = @import("std");
const core = @import("repl_core.zig");
const kv_mod = @import("../kv/kv.zig");
const db_mod = @import("../kv/db.zig");
const util = @import("../kv/util.zig");

/// Node 标识符（core.NodeID 的别名）。
pub const NodeID = core.NodeID;
/// 操作序列（core.Seq 的别名）。
pub const Seq = core.Seq;

/// 确认策略，固定为`open`。
pub const AckPolicy = enum {
    /// 每个成员都应用（向下成员块写入）。
    all,
    /// 应用了主要 + majority 3 个（在一次失败后幸存下来）。
    majority,
};

/// 写收据：根据确认策略持久。
pub const Receipt = struct {
    seq: Seq,
    primary: NodeID,
};

/// 主备集群。拥有DBs、目录和日志。
pub const PBCluster = struct {
    allocator: std.mem.Allocator,
    io: std.Io,
    base_dir: []u8, // 拥有的
    primary: ?NodeID,
    dbs: std.AutoHashMapUnmanaged(NodeID, *db_mod.DB),
    dirs: std.AutoHashMapUnmanaged(NodeID, []u8),
    down: std.AutoHashMapUnmanaged(NodeID, void),
    policy: AckPolicy,
    journal: core.Journal,

    /// 在`base_dir`下打开3个副本（`1..=3`，主=1）。
    pub fn open(
        allocator: std.mem.Allocator,
        io: std.Io,
        base_dir: []const u8,
        policy: AckPolicy,
    ) !*PBCluster {
        const self = try allocator.create(PBCluster);
        errdefer allocator.destroy(self);
        self.* = .{
            .allocator = allocator,
            .io = io,
            .base_dir = try allocator.dupe(u8, base_dir),
            .primary = 1,
            .dbs = .empty,
            .dirs = .empty,
            .down = .empty,
            .policy = policy,
            .journal = core.Journal.init(allocator),
        };
        errdefer {
            self.closeParts();
            allocator.free(self.base_dir);
            allocator.destroy(self);
        }
        const dir = std.Io.Dir.cwd();
        dir.createDirPath(io, base_dir) catch |err| switch (err) {
            error.PathAlreadyExists => {},
            else => |e| return e,
        };
        var id: NodeID = 1;
        while (id <= 3) : (id += 1) try self.addNode(id);
        return self;
    }

    fn nodeDirName(self: *PBCluster, id: NodeID) ![]u8 {
        var fb: [64]u8 = undefined;
        const name = try std.fmt.bufPrint(&fb, "n{d}", .{id});
        return util.joinPath(self.allocator, self.base_dir, name);
    }

    fn addNode(self: *PBCluster, id: NodeID) !void {
        const gpa = self.allocator;
        const dir = std.Io.Dir.cwd();
        const dirname = try self.nodeDirName(id);
        errdefer gpa.free(dirname);
        dir.createDirPath(self.io, dirname) catch |err| switch (err) {
            error.PathAlreadyExists => {},
            else => |e| return e,
        };
        try self.dirs.put(gpa, id, dirname);
        errdefer _ = self.dirs.fetchRemove(id);
        const db = try db_mod.DB.open(gpa, self.io, dirname, db_mod.Options.forTests());
        errdefer db.close();
        try self.dbs.put(gpa, id, db);
    }

    fn closeParts(self: *PBCluster) void {
        var it = self.dbs.valueIterator();
        while (it.next()) |dp| dp.*.close();
        self.dbs.deinit(self.allocator);
        var dit = self.dirs.valueIterator();
        while (dit.next()) |dp| self.allocator.free(dp.*);
        self.dirs.deinit(self.allocator);
        self.down.deinit(self.allocator);
        self.journal.deinit();
    }

    /// 关闭所有DBs并释放拥有的内存（调用一次）。
    pub fn close(self: *PBCluster) void {
        const alloc = self.allocator;
        self.closeParts();
        alloc.free(self.base_dir);
        alloc.destroy(self);
    }

    /// 活动主要，如果有的话（`kill(primary)`之后为空，直到`failover`）。
    pub fn livePrimary(self: *PBCluster) ?NodeID {
        const p = self.primary orelse return null;
        if (self.down.contains(p)) return null;
        if (!self.dbs.contains(p)) return null;
        return p;
    }

    /// 应用 1 node 的 seq（当关闭/未知时为 0）。
    pub fn appliedIndex(self: *PBCluster, id: NodeID) Seq {
        const db = self.dbs.get(id) orelse return 0;
        if (self.down.contains(id)) return 0;
        return core.readApplied(kv_mod.fromDb(db), self.allocator) catch 0;
    }

    /// 实时备份 ID（不包括主节点和故障节点），升序。
    fn liveBackups(self: *PBCluster, buf: *[3]NodeID) []NodeID {
        var n: usize = 0;
        var id: NodeID = 1;
        while (id <= 3) : (id += 1) {
            if (self.primary != null and id == self.primary.?) continue;
            if (self.down.contains(id)) continue;
            if (!self.dbs.contains(id)) continue;
            buf[n] = id;
            n += 1;
        }
        return buf[0..n];
    }

    /// 策略门，检查BEFORE日志：拒绝写入留下没有
    /// 跟踪任何地方（甚至不在主数据库上），因此日志只
    /// 保留应用于所有活动成员的操作 - 活动节点永远看不到
    /// 序列间隙。 `.all` 任何成员向下拒绝`error.NodeDown`；
    /// `.majority` 只需要一个实时主选（接下来是 3 个中的 2 个）。
    fn checkPolicy(self: *PBCluster) !NodeID {
        const p = self.livePrimary() orelse return error.NoPrimary;
        if (self.policy == .all) {
            var id: NodeID = 1;
            while (id <= 3) : (id += 1) {
                if (self.down.contains(id)) return error.NodeDown;
            }
        }
        return p;
    }

    /// 复制写入：首先应用主库，然后按顺序应用实时备份；
    /// 每个策略确认。向下备份（majority 策略）错过操作并捕获
    /// 通过`rejoin`重播；现场成员步调一致。
    pub fn write(self: *PBCluster, key: []const u8, value: []const u8) !Receipt {
        const p = try self.checkPolicy();
        const op = try self.journal.appendSet(key, value);
        try core.applyOp(kv_mod.fromDb(self.dbs.get(p).?), op, self.allocator);
        var buf: [3]NodeID = undefined;
        var acked: usize = 1; // 主要应用
        for (self.liveBackups(&buf)) |id| {
            try core.applyOp(kv_mod.fromDb(self.dbs.get(id).?), op, self.allocator);
            acked += 1;
        }
        const need: usize = switch (self.policy) {
            .all => 3,
            .majority => 2,
        };
        if (acked < need) return error.NoQuorum;
        return .{ .seq = op.seq, .primary = p };
    }

    /// 重复删除。
    pub fn delete(self: *PBCluster, key: []const u8) !Receipt {
        const p = try self.checkPolicy();
        const op = try self.journal.appendDel(key);
        try core.applyOp(kv_mod.fromDb(self.dbs.get(p).?), op, self.allocator);
        var buf: [3]NodeID = undefined;
        var acked: usize = 1;
        for (self.liveBackups(&buf)) |id| {
            try core.applyOp(kv_mod.fromDb(self.dbs.get(id).?), op, self.allocator);
            acked += 1;
        }
        const need: usize = switch (self.policy) {
            .all => 3,
            .majority => 2,
        };
        if (acked < need) return error.NoQuorum;
        return .{ .seq = op.seq, .primary = p };
    }

    /// 从实时主库中线性化读取（稳定主库假设）。
    pub fn read(self: *PBCluster, key: []const u8) !?[]u8 {
        const p = self.livePrimary() orelse return error.NoPrimary;
        return core.readLocal(kv_mod.fromDb(self.dbs.get(p).?), self.allocator, key);
    }

    /// 从任何实时 node 读取的内容可能已过时。
    pub fn readStale(self: *PBCluster, id: NodeID, key: []const u8) !?[]u8 {
        if (self.down.contains(id)) return error.UnknownNode;
        const db = self.dbs.get(id) orelse return error.UnknownNode;
        return core.readLocal(kv_mod.fromDb(db), self.allocator, key);
    }

    /// 使node崩溃（为`rejoin`保留的磁盘）。
    pub fn kill(self: *PBCluster, id: NodeID) !void {
        const kv = self.dbs.fetchRemove(id) orelse return error.UnknownNode;
        kv.value.close();
        try self.down.put(self.allocator, id, {});
    }

    /// 故障转移：提升具有最高应用 seq 的实时备份，
    /// 首先击剑一代人。保留每个已确认的写入
    /// 在单一故障下（参见标题）。 `new_epoch` 玩得一样
    /// `ChainCluster.reconfigure` 中的角色：被取代的一代写入
    /// 来自前初选的被拒绝，而不是合并。
    pub fn failover(self: *PBCluster, new_epoch: u64) !NodeID {
        try self.journal.bumpEpoch(new_epoch);
        // 将现场成员隔离到新一代（与
        // ChainCluster.reconfigure：单调性高于原子性）。
        var fit = self.dbs.iterator();
        while (fit.next()) |kv| {
            if (self.down.contains(kv.key_ptr.*)) continue;
            try core.writeEpoch(kv_mod.fromDb(kv.value_ptr.*), self.allocator, new_epoch);
        }
        var best: ?NodeID = null;
        var best_applied: Seq = 0;
        var id: NodeID = 1;
        while (id <= 3) : (id += 1) {
            if (self.primary != null and id == self.primary.?) continue;
            if (self.down.contains(id)) continue;
            if (!self.dbs.contains(id)) continue;
            const a = self.appliedIndex(id);
            if (best == null or a > best_applied) {
                best = id;
                best_applied = a;
            }
        }
        const winner = best orelse return error.NoCandidate;
        self.primary = winner;
        return winner;
    }

    /// 重新加入被杀死的node：重新打开并按顺序重播错过的后缀
    /// （与链路径相同的 EpochRegression 防护：移动的磁盘失败
    /// 大声而不是合并；没有预设——每个操作单调采用
    /// 收敛跨代后缀）。
    pub fn rejoin(self: *PBCluster, id: NodeID) !void {
        if (self.dbs.contains(id)) return error.AlreadyUp;
        _ = self.down.fetchRemove(id);
        const gpa = self.allocator;
        const dirname = self.dirs.get(id) orelse return error.UnknownNode;
        const db = try db_mod.DB.open(gpa, self.io, dirname, db_mod.Options.forTests());
        errdefer db.close();
        try self.dbs.put(gpa, id, db);
        errdefer _ = self.dbs.fetchRemove(id);
        const kvstore = kv_mod.fromDb(db);
        const from = try core.readApplied(kvstore, gpa);
        const stored_epoch = try core.readEpoch(kvstore, gpa);
        if (stored_epoch > self.journal.epoch) return error.EpochRegression;
        try core.replay(kvstore, &self.journal, from, gpa);
    }
};

fn openTestPB(gpa: std.mem.Allocator, io: std.Io, base: []const u8, policy: AckPolicy) !*PBCluster {
    const dir = std.Io.Dir.cwd();
    dir.deleteTree(io, base) catch {};
    return PBCluster.open(gpa, io, base, policy);
}

test "pb all: writes hit every node, primary reads" {
    const gpa = std.testing.allocator;
    const io = std.testing.io;
    const base = "test-pb-all-001";
    var c = try openTestPB(gpa, io, base, .all);
    defer {
        c.close();
        std.Io.Dir.cwd().deleteTree(io, base) catch {};
    }
    try std.testing.expectEqual(@as(?NodeID, 1), c.livePrimary());
    var i: usize = 0;
    while (i < 5) : (i += 1) {
        var kb: [32]u8 = undefined;
        var vb: [32]u8 = undefined;
        const k = try std.fmt.bufPrint(&kb, "pk{d:0>3}", .{i});
        const v = try std.fmt.bufPrint(&vb, "pv{d}", .{i});
        const rcpt = try c.write(k, v);
        try std.testing.expectEqual(@as(Seq, i + 1), rcpt.seq);
        try std.testing.expectEqual(@as(NodeID, 1), rcpt.primary);
        // 全策略：每个 node 在确认之前应用。
        var id: NodeID = 1;
        while (id <= 3) : (id += 1) {
            try std.testing.expectEqual(@as(Seq, i + 1), c.appliedIndex(id));
            const st = try c.readStale(id, k);
            defer if (st) |x| gpa.free(x);
            try std.testing.expectEqualStrings(v, st.?);
        }
    }
    _ = try c.delete("pk000");
    const gone = try c.read("pk000");
    defer if (gone) |x| gpa.free(x);
    try std.testing.expect(gone == null);
}

test "pb all blocks on down backup until rejoin" {
    const gpa = std.testing.allocator;
    const io = std.testing.io;
    const base = "test-pb-allblock-001";
    var c = try openTestPB(gpa, io, base, .all);
    defer {
        c.close();
        std.Io.Dir.cwd().deleteTree(io, base) catch {};
    }
    _ = try c.write("k", "v1");
    try c.kill(3);
    // 拒绝而不是部分确认：经典的同步复制
    // 可用性受到打击，以错误的形式出现，从来没有无声的分歧。
    try std.testing.expectError(error.NodeDown, c.write("k", "v2"));
    // 原子拒绝：任何地方都没有应用任何内容，日志未受影响。
    try std.testing.expectEqual(@as(Seq, 1), c.appliedIndex(1));
    try std.testing.expectEqual(@as(Seq, 1), c.journal.lastSeq());
    try c.rejoin(3);
    try std.testing.expectEqual(@as(Seq, 1), c.appliedIndex(3));
    _ = try c.write("k", "v3");
    const got = try c.readStale(3, "k");
    defer if (got) |x| gpa.free(x);
    try std.testing.expectEqualStrings("v3", got.?);
}

test "pb majority survives one failure, failover keeps acked writes" {
    const gpa = std.testing.allocator;
    const io = std.testing.io;
    const base = "test-pb-majfail-001";
    var c = try openTestPB(gpa, io, base, .majority);
    defer {
        c.close();
        std.Io.Dir.cwd().deleteTree(io, base) catch {};
    }
    var i: usize = 0;
    while (i < 6) : (i += 1) {
        var kb: [32]u8 = undefined;
        var vb: [32]u8 = undefined;
        const k = try std.fmt.bufPrint(&kb, "mk{d:0>3}", .{i});
        const v = try std.fmt.bufPrint(&vb, "mv{d}", .{i});
        _ = try c.write(k, v);
    }
    // 一项备份下来：majority 仍然写入 ack。
    try c.kill(3);
    _ = try c.write("mk006", "mv6");
    // Primary die：提升max-applied live backup；每个确认
    // write 仍然存在（标头中的单一失败参数）。
    try c.kill(1);
    try std.testing.expect(c.livePrimary() == null);
    const p1 = try c.failover(2);
    try std.testing.expect(p1 == 2); // node 2 看到了一切
    var j: usize = 0;
    while (j < 7) : (j += 1) {
        var kb: [32]u8 = undefined;
        var vb: [32]u8 = undefined;
        const k = try std.fmt.bufPrint(&kb, "mk{d:0>3}", .{j});
        const want = try std.fmt.bufPrint(&vb, "mv{d}", .{j});
        const got = try c.read(k);
        defer if (got) |x| gpa.free(x);
        try std.testing.expectEqualStrings(want, got.?);
    }
    // 两个死亡节点重新连接并汇聚。
    try c.rejoin(1);
    try c.rejoin(3);
    try std.testing.expectEqual(c.appliedIndex(2), c.appliedIndex(1));
    try std.testing.expectEqual(c.appliedIndex(2), c.appliedIndex(3));
}

test "pb chaos: receipts survive faults under majority" {
    const gpa = std.testing.allocator;
    const io = std.testing.io;
    const base = "test-pb-chaos-001";
    var c = try openTestPB(gpa, io, base, .majority);
    defer {
        c.close();
        std.Io.Dir.cwd().deleteTree(io, base) catch {};
    }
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
    const seed = util.testSeed(io, gpa);
    var rng = Prng{ .s = if (seed == 0) 0x9BAC0A05 else seed *% 0x9e3779b97f4a7c15 };
    // 对已确认操作的确切期望（拥有的密钥 -> 拥有的值；空
    // 值标记已确认删除）。密钥使用一次，因此稍后超时
    // 尝试永远不会覆盖收到的值。
    var expected: std.StringHashMapUnmanaged([]u8) = .empty;
    defer {
        var it = expected.iterator();
        while (it.next()) |kv| {
            gpa.free(kv.key_ptr.*);
            gpa.free(kv.value_ptr.*);
        }
        expected.deinit(gpa);
    }
    var touched: std.StringHashMapUnmanaged(void) = .empty;
    defer {
        var it = touched.iterator();
        while (it.next()) |kv| gpa.free(kv.key_ptr.*);
        touched.deinit(gpa);
    }
    var down_count: usize = 0;
    var cursor: usize = 0;
    var round: usize = 0;
    while (round < 80) : (round += 1) {
        // 第 50 轮的脚本双故障：主 + 备份故障，
        // 写入必须失败LOUDLY（无部分确认），然后两者重新加入。
        if (round == 50) {
            try c.kill(1);
            try c.kill(3);
            down_count = 2;
            var kb: [32]u8 = undefined;
            const k = try std.fmt.bufPrint(&kb, "qk{d:0>5}", .{cursor});
            cursor += 1;
            var acked = true;
            _ = c.write(k, "doomed") catch {
                acked = false;
            };
            try std.testing.expect(!acked);
            try touched.put(gpa, try gpa.dupe(u8, k), {});
            try c.rejoin(1);
            try c.rejoin(3);
            down_count = 0;
            continue;
        }
        // 两次确定性故障转移；收据必须保留。几代人
        // 严格增加（同一纪元重复是操作员错误）。
        if (round == 30 or round == 65) {
            if (c.livePrimary() != null) _ = try c.failover(if (round == 30) 2 else 3);
        }
        const op = rng.below(100);
        if (op < 40) {
            var kb: [32]u8 = undefined;
            var vb: [32]u8 = undefined;
            const k = try std.fmt.bufPrint(&kb, "qk{d:0>5}", .{cursor});
            const v = try std.fmt.bufPrint(&vb, "qv{d}", .{cursor});
            cursor += 1;
            _ = c.write(k, v) catch {
                try touched.put(gpa, try gpa.dupe(u8, k), {});
                continue;
            };
            try expected.put(gpa, try gpa.dupe(u8, k), try gpa.dupe(u8, v));
            try touched.put(gpa, try gpa.dupe(u8, k), {});
            // 阅读主设备上的收据。
            const got = try c.read(k);
            defer if (got) |x| gpa.free(x);
            try std.testing.expectEqualStrings(v, got.?);
        } else if (op < 50) {
            var kb: [32]u8 = undefined;
            const k = try std.fmt.bufPrint(&kb, "qk{d:0>5}", .{cursor});
            cursor += 1;
            _ = c.delete(k) catch {
                try touched.put(gpa, try gpa.dupe(u8, k), {});
                continue;
            };
            try expected.put(gpa, try gpa.dupe(u8, k), try gpa.dupe(u8, ""));
            try touched.put(gpa, try gpa.dupe(u8, k), {});
        } else if (op < 60) {
            if (down_count > 0) continue;
            const id: NodeID = @intCast(rng.below(3) + 1);
            if (c.dbs.contains(id) == false) continue;
            c.kill(id) catch continue;
            down_count += 1;
        } else if (op < 75) {
            var id: ?NodeID = null;
            var i: NodeID = 1;
            while (i <= 3) : (i += 1) {
                if (c.down.contains(i)) {
                    id = i;
                    break;
                }
            }
            if (id) |nid| {
                c.rejoin(nid) catch continue;
                down_count -= 1;
            }
        } else if (op < 85) {
            // 抽查：实时node的应用永远不会超过日志。
            const id: NodeID = @intCast(rng.below(3) + 1);
            if (c.dbs.contains(id) and !c.down.contains(id)) {
                try std.testing.expect(c.appliedIndex(id) <= c.journal.lastSeq());
            }
        }
        // 主要诚实：livePrimary 同意主要领域。
        if (c.livePrimary()) |p| {
            try std.testing.expectEqual(c.primary.?, p);
        } else {
            const p = c.primary.?;
            try std.testing.expect(c.down.contains(p));
        }
    }
    // 重新加入掉队者，然后验证一切。
    {
        var id: NodeID = 1;
        while (id <= 3) : (id += 1) {
            if (c.down.contains(id)) try c.rejoin(id);
        }
    }
    {
        var eit = expected.iterator();
        while (eit.next()) |kv| {
            const got = try c.read(kv.key_ptr.*);
            defer if (got) |x| gpa.free(x);
            if (kv.value_ptr.*.len == 0) {
                try std.testing.expect(got == null);
            } else {
                try std.testing.expect(got != null);
                try std.testing.expectEqualStrings(kv.value_ptr.*, got.?);
            }
        }
    }
    {
        var tit = touched.iterator();
        while (tit.next()) |kv| {
            const first = try c.readStale(1, kv.key_ptr.*);
            defer if (first) |x| gpa.free(x);
            var id: NodeID = 2;
            while (id <= 3) : (id += 1) {
                const got = try c.readStale(id, kv.key_ptr.*);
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
}

test "pb failover fences the generation forward" {
    const gpa = std.testing.allocator;
    const io = std.testing.io;
    const base = "test-pb-epoch-001";
    var c = try openTestPB(gpa, io, base, .majority);
    defer {
        c.close();
        std.Io.Dir.cwd().deleteTree(io, base) catch {};
    }
    _ = try c.write("k", "v1");
    try c.kill(1);
    const p = try c.failover(2);
    try std.testing.expect(p == 2 or p == 3);
    // 每个活着的成员都收养了被围栏的一代。
    var id: NodeID = 1;
    while (id <= 3) : (id += 1) {
        if (c.down.contains(id)) continue;
        const db = c.dbs.get(id).?;
        try std.testing.expectEqual(@as(u64, 2), try core.readEpoch(kv_mod.fromDb(db), gpa));
    }
    // ...复制仍然在受保护的一代下进行
    // （采用前向收敛；精确的分叉拒绝包含在
    // repl_core 具有巧合正确的 seq）。
    _ = try c.write("k", "v2");
    const back = try c.read("k");
    defer if (back) |x| gpa.free(x);
    try std.testing.expectEqualStrings("v2", back.?);
}
