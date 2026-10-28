//! Synchronous primary-backup replication over furnace DBs.
//!
//! # 为什么主备 (primary-backup)
//!
//! 一个主节点执行写并按序转发给备;写按 ack 策略确认,读走主 (稳定主
//! 下 linearizable) 或任意节点 (stale)。比链式复制更少跳数:主直接扇
//! 出到备,延迟 O(1) 而非 O(N),代价是主是单点——主挂了要 failover。
//!
//! # 比喻:主管与副主管
//!
//! 主管 (primary) 决定一切并抄送副主管 (backup);副主管只记录,不决策。
//! 主管出事,副主管里"抄得最全"的接任——这就是 promote-max。
//!
//! One primary executes writes and forwards them in order to backups.
//! A write is acked per the ack policy; reads go to the primary
//! (linearizable under a stable primary) or to any node (stale).
//!
//! Ack policies (chosen at `open`, fixed for the cluster lifetime):
//! * `.all` — every member applied (down member blocks writes with
//!   `error.NodeDown` until `rejoin`). Zero acked-write loss on failover,
//!   lowest availability: the classic CP corner.
//! * `.majority` — primary + enough backups for 2-of-3 applied. Survives
//!   one failure without blocking, but failover MUST promote the live
//!   backup with the highest applied seq (`failover` does exactly that).
//!
//! # 物理布局:ack 计数与 applied 索引
//!
//!    primary applied seq S  ──fan-out──►  backup1 applied (<=S)
//!                                      └►  backup2 applied (<=S)
//!    acked 当且仅当 live backups 数 + 1 >= need
//!      .all:      need = 3 (全员)
//!      .majority: need = 2 (主 + 1 备)
//!
//! Why promote-max is safe (single failure, in-order delivery): an acked
//! write sits on the primary plus some backup B. If the primary dies, B is
//! live; the promoted node has applied >= B's seq, and in-order delivery
//! means "applied N" implies "has 1..N" — so it has every acked write.
//! Two simultaneous failures break this (documented, tested as an error,
//! never as silent loss).
//!
//! Failure model: fail-stop (same as `chain.zig`). A partitioned ex-primary
//! plus a new primary would split-brain; these protocols have no fencing
//! tokens — Raft (`raft_*`) owns partitions.
//!
//! 明确不做
//!   - 不做网络分区 fencing (Raft 的事);
//!   - 不做自动 failover (failover 是 operator 显式调用);
//!   - 不做部分 ack 后继续 (NoQuorum 就是 loudly 拒绝);
//!   - 不做多主 (primary 唯一, kill 后 null 直到 failover).
//!
//! 不变量
//!   - primary 唯一或 null, 永不出现两个 primary;
//!   - acked 写在单故障下 survivor 必然持有 (promote-max);
//!   - applied 索引只单调递增, 与 journal 前缀一致;
//!   - epoch 只单调递增 (EpochRegression).

const std = @import("std");
const core = @import("repl_core.zig");
const kv_mod = @import("../kv/kv.zig");
const db_mod = @import("../kv/db.zig");
const util = @import("../kv/util.zig");

/// Node identifier (alias of core.NodeID).
pub const NodeID = core.NodeID;
/// Op sequence (alias of core.Seq).
pub const Seq = core.Seq;

/// Ack policy, fixed at `open`.
pub const AckPolicy = enum {
    /// Every member applied (down member blocks writes).
    all,
    /// Primary + majority of 3 applied (survives one failure).
    majority,
};

/// Write receipt: durable per the ack policy.
pub const Receipt = struct {
    seq: Seq,
    primary: NodeID,
};

/// Primary-backup cluster. Owns DBs, dirs and the journal.
pub const PBCluster = struct {
    allocator: std.mem.Allocator,
    io: std.Io,
    base_dir: []u8, // owned
    primary: ?NodeID,
    dbs: std.AutoHashMapUnmanaged(NodeID, *db_mod.DB),
    dirs: std.AutoHashMapUnmanaged(NodeID, []u8),
    down: std.AutoHashMapUnmanaged(NodeID, void),
    policy: AckPolicy,
    journal: core.Journal,

    /// Open 3 replicas (`1..=3`, primary=1) under `base_dir`.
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

    /// Close all DBs and free owned memory (call once).
    pub fn close(self: *PBCluster) void {
        const alloc = self.allocator;
        self.closeParts();
        alloc.free(self.base_dir);
        alloc.destroy(self);
    }

    /// Live primary, if any (null after `kill(primary)` until `failover`).
    pub fn livePrimary(self: *PBCluster) ?NodeID {
        const p = self.primary orelse return null;
        if (self.down.contains(p)) return null;
        if (!self.dbs.contains(p)) return null;
        return p;
    }

    /// Applied seq of one node (0 when down/unknown).
    pub fn appliedIndex(self: *PBCluster, id: NodeID) Seq {
        const db = self.dbs.get(id) orelse return 0;
        if (self.down.contains(id)) return 0;
        return core.readApplied(kv_mod.fromDb(db), self.allocator) catch 0;
    }

    /// Live backup ids (excludes primary and down nodes), ascending.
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

    /// Policy gate, checked BEFORE journaling: a refused write leaves no
    /// trace anywhere (not even on the primary), so the journal only ever
    /// holds ops applied on all live members — live nodes can never see a
    /// seq gap. `.all` with any member down refuses with `error.NodeDown`;
    /// `.majority` only needs a live primary (2-of-3 follows).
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

    /// Replicated write: primary applies first, then live backups in order;
    /// ack per policy. Down backups (majority policy) miss the op and catch
    /// up via `rejoin` replay; live members move in lockstep.
    pub fn write(self: *PBCluster, key: []const u8, value: []const u8) !Receipt {
        const p = try self.checkPolicy();
        const op = try self.journal.appendSet(key, value);
        try core.applyOp(kv_mod.fromDb(self.dbs.get(p).?), op, self.allocator);
        var buf: [3]NodeID = undefined;
        var acked: usize = 1; // primary applied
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

    /// Replicated delete.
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

    /// Linearizable read from the live primary (stable-primary assumption).
    pub fn read(self: *PBCluster, key: []const u8) !?[]u8 {
        const p = self.livePrimary() orelse return error.NoPrimary;
        return core.readLocal(kv_mod.fromDb(self.dbs.get(p).?), self.allocator, key);
    }

    /// Possibly-stale read from any live node.
    pub fn readStale(self: *PBCluster, id: NodeID, key: []const u8) !?[]u8 {
        if (self.down.contains(id)) return error.UnknownNode;
        const db = self.dbs.get(id) orelse return error.UnknownNode;
        return core.readLocal(kv_mod.fromDb(db), self.allocator, key);
    }

    /// Crash a node (disk kept for `rejoin`).
    pub fn kill(self: *PBCluster, id: NodeID) !void {
        const kv = self.dbs.fetchRemove(id) orelse return error.UnknownNode;
        kv.value.close();
        try self.down.put(self.allocator, id, {});
    }

    /// Failover: promote the live backup with the highest applied seq,
    /// fencing the generation forward first. Preserves every acked write
    /// under a single failure (see header). `new_epoch` plays the same
    /// role as in `ChainCluster.reconfigure`: superseded-generation writes
    /// from the ex-primary are rejected, not merged.
    pub fn failover(self: *PBCluster, new_epoch: u64) !NodeID {
        try self.journal.bumpEpoch(new_epoch);
        // Fence live members to the new generation (same reasoning as
        // ChainCluster.reconfigure: monotonicity over atomicity).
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

    /// Rejoin a killed node: reopen and replay the missed suffix in order
    /// (same EpochRegression guard as the chain path: moved disks fail
    /// loudly instead of merging; no pre-set — per-op monotonic adoption
    /// converges cross-generation suffixes).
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
        // All-policy: every node applied before the ack.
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
    // Refuse rather than ack partially: the classic sync-replication
    // availability hit, surfaced as an error, never silent divergence.
    try std.testing.expectError(error.NodeDown, c.write("k", "v2"));
    // Atomic refusal: nothing applied anywhere, journal untouched.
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
    // One backup down: majority writes still ack.
    try c.kill(3);
    _ = try c.write("mk006", "mv6");
    // Primary dies: promote the max-applied live backup; every acked
    // write survives (single-failure argument in the header).
    try c.kill(1);
    try std.testing.expect(c.livePrimary() == null);
    const p1 = try c.failover(2);
    try std.testing.expect(p1 == 2); // node 2 saw everything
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
    // Both dead nodes rejoin and converge.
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
    // Exact expectations for acked ops (owned key -> owned value; empty
    // value marks an acked delete). Keys are used once, so later timed-out
    // attempts can never overwrite a receipted value.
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
        // Scripted double fault at round 50: primary + backup down, the
        // write must fail LOUDLY (no partial ack), then both rejoin.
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
        // Two deterministic failovers; receipts must survive. Generations
        // strictly increase (same-epoch repeats are operator bugs).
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
            // Read-your-receipt on the primary.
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
            // Spot-check: a live node's applied never exceeds the journal.
            const id: NodeID = @intCast(rng.below(3) + 1);
            if (c.dbs.contains(id) and !c.down.contains(id)) {
                try std.testing.expect(c.appliedIndex(id) <= c.journal.lastSeq());
            }
        }
        // Primary honesty: livePrimary agrees with the primary field.
        if (c.livePrimary()) |p| {
            try std.testing.expectEqual(c.primary.?, p);
        } else {
            const p = c.primary.?;
            try std.testing.expect(c.down.contains(p));
        }
    }
    // Rejoin stragglers, then verify everything.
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
    // Every live member adopted the fenced generation.
    var id: NodeID = 1;
    while (id <= 3) : (id += 1) {
        if (c.down.contains(id)) continue;
        const db = c.dbs.get(id).?;
        try std.testing.expectEqual(@as(u64, 2), try core.readEpoch(kv_mod.fromDb(db), gpa));
    }
    // ...and replication still flows under the fenced generation
    // (adopt-forward converges; exact fork rejection is covered in
    // repl_core with a coincidentally-right seq).
    _ = try c.write("k", "v2");
    const back = try c.read("k");
    defer if (back) |x| gpa.free(x);
    try std.testing.expectEqualStrings("v2", back.?);
}
