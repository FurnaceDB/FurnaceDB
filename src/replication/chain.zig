//! Chain Replication (van Renesse & Schneider, OSDI '04) over furnace DBs.
//!
//! # 为什么选链式复制
//!
//! 把"写入顺序"与"读取位置"拆开:写只走一条链 (head→...→tail),读去
//! 尾 (linearizable,因为尾拥有所有已 ack 的写);便宜节点本地读 stale。
//! 链的代价是写延迟随节点数线性增长,换来的是读强一致与简单的故障
//! 语义——链上任一节点掉线,写就阻塞,而不是偷偷分叉。
//!
//! # 比喻:工厂流水线
//!
//! 每个节点是一道工序;产品 (写) 从头道开始,一道一道往下传,只有尾
//! 道产出才算"完成"。任一工序停机,整条线停机 (宁可停,不可半成品)。
//!
//! Topology: an ordered chain head -> ... -> tail. Writes enter at the head
//! and propagate in order; a write is acked only after the TAIL applied it.
//! Reads go to the tail (linearizable: the tail has every acked write).
//! Cheaper nodes serve stale reads locally.
//!
//! # 物理布局:链与 applied 索引
//!
//!    head (node 1) ──apply──► node 2 ──apply──► ... ──apply──► tail (node N)
//!    applied[1] >= applied[2] >= ... >= applied[N]        (prefix 不变量)
//!    applied[N] == journal tail  (全员存活时)
//!
//! 每个节点 store 中的 `\x00__repl__/applied` 是它"抄到第几页"的书签;
//! journal 是所有节点共用的总账本 (内存, DB 只是影子)。
//!
//! Core invariant (asserted in tests): node states are prefixes of their
//! predecessor's — `applied[i] <= applied[i-1]` along the chain, and the
//! tail's applied == journal tail whenever all members are up.
//!
//! Failure model: fail-stop. A down member BLOCKS writes (`error.NodeDown`)
//! until `reconfigure` excises it or `rejoin` replays it back at the tail.
//! Writes pre-check whole-chain liveness BEFORE applying anywhere, so a
//! failure can never leave a half-walked chain (head applied, tail not).
//! Rejoin requires quiescence (no concurrent writes): single-threaded
//! harness gives that by construction; production would tail the journal.
//!
//! 明确不做
//!   - 不做网络分区 fencing (Raft 的事);
//!   - 不做后台 catch-up 线程 (rejoin 显式回放);
//!   - 不做自动成员变更 (reconfigure/failover 是 operator 显式调用);
//!   - 不做部分链写 (全链 liveness 预检, 要么全走、要么不走).
//!
//! 不变量
//!   - applied[i] <= applied[i-1] 沿链非增;
//!   - 全员存活时 tail.applied == journal tail;
//!   - 写入只在 journal 先 append、再全链 apply 成功后 ack;
//!   - reconfigure 的 new_epoch 必须严格大于当前代 (EpochRegression).

const std = @import("std");
const core = @import("repl_core.zig");
const kv_mod = @import("../kv/kv.zig");
const db_mod = @import("../kv/db.zig");
const util = @import("../kv/util.zig");

/// Node identifier (alias of core.NodeID).
pub const NodeID = core.NodeID;
/// Op sequence (alias of core.Seq).
pub const Seq = core.Seq;

/// Write receipt: applied end-to-end through the tail.
pub const Receipt = struct {
    seq: Seq,
    tail: NodeID,
};

/// Chain of furnace-backed replicas. Owns DBs, dirs and the journal.
pub const ChainCluster = struct {
    allocator: std.mem.Allocator,
    io: std.Io,
    base_dir: []u8, // owned
    order: std.ArrayList(NodeID), // head -> tail, live members only
    dbs: std.AutoHashMapUnmanaged(NodeID, *db_mod.DB),
    dirs: std.AutoHashMapUnmanaged(NodeID, []u8),
    down: std.AutoHashMapUnmanaged(NodeID, void),
    journal: core.Journal,

    /// Open `n` replicas (`1..=n`, head=1, tail=n) under `base_dir`.
    pub fn open(allocator: std.mem.Allocator, io: std.Io, base_dir: []const u8, n: usize) !*ChainCluster {
        std.debug.assert(n >= 1);
        const self = try allocator.create(ChainCluster);
        errdefer allocator.destroy(self);
        self.* = .{
            .allocator = allocator,
            .io = io,
            .base_dir = try allocator.dupe(u8, base_dir),
            .order = .empty,
            .dbs = .empty,
            .dirs = .empty,
            .down = .empty,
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
        while (id <= n) : (id += 1) {
            try self.addNode(id);
            try self.order.append(allocator, id);
        }
        return self;
    }

    fn nodeDirName(self: *ChainCluster, id: NodeID) ![]u8 {
        var fb: [64]u8 = undefined;
        const name = try std.fmt.bufPrint(&fb, "n{d}", .{id});
        return util.joinPath(self.allocator, self.base_dir, name);
    }

    fn addNode(self: *ChainCluster, id: NodeID) !void {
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

    fn closeParts(self: *ChainCluster) void {
        var it = self.dbs.valueIterator();
        while (it.next()) |dp| dp.*.close();
        self.dbs.deinit(self.allocator);
        var dit = self.dirs.valueIterator();
        while (dit.next()) |dp| self.allocator.free(dp.*);
        self.dirs.deinit(self.allocator);
        self.order.deinit(self.allocator);
        self.down.deinit(self.allocator);
        self.journal.deinit();
    }

    /// Close all DBs and free owned memory (call once).
    pub fn close(self: *ChainCluster) void {
        const alloc = self.allocator;
        self.closeParts();
        alloc.free(self.base_dir);
        alloc.destroy(self);
    }

    /// Current head (first live member), or null if empty.
    pub fn head(self: *ChainCluster) ?NodeID {
        return if (self.order.items.len > 0) self.order.items[0] else null;
    }

    /// Current tail (last live member), or null if empty.
    pub fn tail(self: *ChainCluster) ?NodeID {
        if (self.order.items.len == 0) return null;
        return self.order.items[self.order.items.len - 1];
    }

    /// Is `id` a live chain member right now?
    pub fn isMember(self: *ChainCluster, id: NodeID) bool {
        if (self.down.contains(id)) return false;
        return self.dbs.contains(id);
    }

    /// Applied seq of one node (0 when down/unknown).
    pub fn appliedIndex(self: *ChainCluster, id: NodeID) Seq {
        const db = self.dbs.get(id) orelse return 0;
        if (self.down.contains(id)) return 0;
        return core.readApplied(kv_mod.fromDb(db), self.allocator) catch 0;
    }

    /// Whole-chain liveness gate. Called BEFORE journaling so a failed
    /// write leaves no trace: the journal only ever holds fully-propagated
    /// ops, hence live members can never see a seq gap (`applyOp` would
    /// reject it loudly instead of diverging silently).
    fn checkLive(self: *ChainCluster) !void {
        if (self.order.items.len == 0) return error.EmptyChain;
        for (self.order.items) |id| {
            if (!self.isMember(id)) return error.NodeDown;
        }
    }

    /// Walk one op down the whole chain (liveness pre-checked by the
    /// caller; single-threaded, so it cannot change mid-walk).
    fn propagate(self: *ChainCluster, op: *const core.Op) !void {
        for (self.order.items) |id| {
            try core.applyOp(kv_mod.fromDb(self.dbs.get(id).?), op, self.allocator);
        }
    }

    /// Write via the head; acked after the tail applied it.
    pub fn write(self: *ChainCluster, key: []const u8, value: []const u8) !Receipt {
        try self.checkLive();
        const op = try self.journal.appendSet(key, value);
        try self.propagate(op);
        return .{ .seq = op.seq, .tail = self.tail().? };
    }

    /// Delete via the head (tombstone walks the chain like any op).
    pub fn delete(self: *ChainCluster, key: []const u8) !Receipt {
        try self.checkLive();
        const op = try self.journal.appendDel(key);
        try self.propagate(op);
        return .{ .seq = op.seq, .tail = self.tail().? };
    }

    /// Linearizable read from the tail (sees every acked write).
    pub fn read(self: *ChainCluster, key: []const u8) !?[]u8 {
        const t = self.tail() orelse return error.EmptyChain;
        if (!self.isMember(t)) return error.NodeDown;
        return core.readLocal(kv_mod.fromDb(self.dbs.get(t).?), self.allocator, key);
    }

    /// Possibly-stale read from any live member.
    pub fn readStale(self: *ChainCluster, id: NodeID, key: []const u8) !?[]u8 {
        if (!self.isMember(id)) return error.UnknownNode;
        return core.readLocal(kv_mod.fromDb(self.dbs.get(id).?), self.allocator, key);
    }

    /// Crash a member (disk kept for `rejoin`). Blocks writes until
    /// `reconfigure` or `rejoin`.
    pub fn kill(self: *ChainCluster, id: NodeID) !void {
        const kv = self.dbs.fetchRemove(id) orelse return error.UnknownNode;
        kv.value.close();
        try self.down.put(self.allocator, id, {});
    }

    /// Excise down members from the chain (head/tail move as needed).
    /// Acked writes are preserved: every survivor already applied them
    /// (receipts require full-chain application).
    ///
    /// `new_epoch` MUST exceed the journal's current generation
    /// (`core.Journal.bumpEpoch` enforces): it fences the excised members'
    /// future writes — any same-seq divergent op they still propagate is
    /// rejected as `StaleEpoch` instead of forking survivors. Picking the
    /// epoch is an operator decision (it must be unique across failovers;
    /// a timestamp or a monotonically increasing generation counter both
    /// work — the journal only demands strict increase).
    pub fn reconfigure(self: *ChainCluster, new_epoch: u64) !void {
        try self.journal.bumpEpoch(new_epoch);
        // Fence live members up front (atomicity across members is NOT
        // required: a member with the old epoch applies old-generation ops
        // fine and adopts the new one on first contact — monotonicity is
        // what matters, and every path here only moves forward).
        var it = self.dbs.iterator();
        while (it.next()) |kv| {
            if (self.down.contains(kv.key_ptr.*)) continue;
            const kvstore = kv_mod.fromDb(kv.value_ptr.*);
            try core.writeEpoch(kvstore, self.allocator, new_epoch);
        }
        var i: usize = 0;
        while (i < self.order.items.len) {
            if (self.down.contains(self.order.items[i])) {
                _ = self.order.orderedRemove(i);
            } else i += 1;
        }
        if (self.order.items.len == 0) return error.EmptyChain;
    }

    /// Rejoin a killed node at the tail: reopen its DB and replay the
    /// journal suffix it missed, in order. A node from a NEWER generation
    /// than the journal (moved disks between clusters — operator error) is
    /// rejected with `EpochRegression` instead of being silently merged.
    /// No explicit adoption here: the missed suffix may span generations
    /// (pre-failover ops first), and per-op monotonic adoption in `applyOp`
    /// converges it in order. Pre-setting the journal epoch would reject
    /// those legitimate older-generation ops. Requires quiescence (no
    /// concurrent writes) — guaranteed by the single-threaded harness.
    pub fn rejoin(self: *ChainCluster, id: NodeID) !void {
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
        try self.order.append(gpa, id);
    }
};

fn openTestChain(gpa: std.mem.Allocator, io: std.Io, base: []const u8, n: usize) !*ChainCluster {
    const dir = std.Io.Dir.cwd();
    dir.deleteTree(io, base) catch {};
    return ChainCluster.open(gpa, io, base, n);
}

test "chain basic: head writes, tail reads, prefix invariant" {
    const gpa = std.testing.allocator;
    const io = std.testing.io;
    const base = "test-chain-basic-001";
    var c = try openTestChain(gpa, io, base, 3);
    defer {
        c.close();
        std.Io.Dir.cwd().deleteTree(io, base) catch {};
    }
    try std.testing.expectEqual(@as(?NodeID, 1), c.head());
    try std.testing.expectEqual(@as(?NodeID, 3), c.tail());
    var i: usize = 0;
    while (i < 5) : (i += 1) {
        var kb: [32]u8 = undefined;
        var vb: [32]u8 = undefined;
        const k = try std.fmt.bufPrint(&kb, "ck{d:0>3}", .{i});
        const v = try std.fmt.bufPrint(&vb, "cv{d}", .{i});
        const rcpt = try c.write(k, v);
        try std.testing.expectEqual(@as(Seq, i + 1), rcpt.seq);
        try std.testing.expectEqual(@as(NodeID, 3), rcpt.tail);
        // Prefix invariant after every write: applied non-increasing
        // head -> tail (here all equal, since the walk is synchronous).
        var prev: Seq = std.math.maxInt(Seq);
        for (c.order.items) |id| {
            const a = c.appliedIndex(id);
            try std.testing.expect(a <= prev);
            prev = a;
        }
        const got = try c.read(k);
        defer if (got) |x| gpa.free(x);
        try std.testing.expectEqualStrings(v, got.?);
    }
    _ = try c.delete("ck000");
    const gone = try c.read("ck000");
    defer if (gone) |x| gpa.free(x);
    try std.testing.expect(gone == null);
}

test "chain down member blocks writes until reconfigure" {
    const gpa = std.testing.allocator;
    const io = std.testing.io;
    const base = "test-chain-reconf-001";
    var c = try openTestChain(gpa, io, base, 3);
    defer {
        c.close();
        std.Io.Dir.cwd().deleteTree(io, base) catch {};
    }
    _ = try c.write("k", "v1");
    // Kill the middle: nothing may half-walk the chain.
    try c.kill(2);
    try std.testing.expectError(error.NodeDown, c.write("k", "v2"));
    // The head applied nothing new: still v1 everywhere reachable.
    const h = try c.readStale(1, "k");
    defer if (h) |x| gpa.free(x);
    try std.testing.expectEqualStrings("v1", h.?);
    try std.testing.expect(!c.isMember(2));
    // Excise node 2: chain is [1,3], writes resume, acked data intact.
    try c.reconfigure(2);
    try std.testing.expectEqual(@as(usize, 2), c.order.items.len);
    _ = try c.write("k", "v2");
    const got = try c.read("k");
    defer if (got) |x| gpa.free(x);
    try std.testing.expectEqualStrings("v2", got.?);
    // The excised node rejoins at the tail and converges via replay.
    try c.rejoin(2);
    try std.testing.expectEqual(@as(?NodeID, 2), c.tail());
    const back = try c.readStale(2, "k");
    defer if (back) |x| gpa.free(x);
    try std.testing.expectEqualStrings("v2", back.?);
}

test "chain head and tail failover" {
    const gpa = std.testing.allocator;
    const io = std.testing.io;
    const base = "test-chain-failover-001";
    var c = try openTestChain(gpa, io, base, 3);
    defer {
        c.close();
        std.Io.Dir.cwd().deleteTree(io, base) catch {};
    }
    _ = try c.write("a", "1");
    _ = try c.write("b", "2");
    // Kill the head: reconfigure promotes node 2, acked writes intact.
    try c.kill(1);
    try c.reconfigure(2);
    try std.testing.expectEqual(@as(?NodeID, 2), c.head());
    const a = try c.read("a");
    defer if (a) |x| gpa.free(x);
    try std.testing.expectEqualStrings("1", a.?);
    _ = try c.write("c", "3");
    // Kill the tail: reads move to the new tail with full history.
    // Second failover needs a HIGHER generation (same-epoch repeats are
    // operator bugs, rejected by bumpEpoch).
    try c.kill(3);
    try c.reconfigure(3);
    try std.testing.expectEqual(@as(?NodeID, 2), c.tail());
    const cc = try c.read("c");
    defer if (cc) |x| gpa.free(x);
    try std.testing.expectEqualStrings("3", cc.?);
    // Rejoin both: full convergence at the tail end ([2,1,3]).
    try c.rejoin(1);
    try c.rejoin(3);
    try std.testing.expectEqual(@as(usize, 3), c.order.items.len);
    const b = try c.readStale(3, "b");
    defer if (b) |x| gpa.free(x);
    try std.testing.expectEqualStrings("2", b.?);
}

test "chain rejoin converges across generations" {
    const gpa = std.testing.allocator;
    const io = std.testing.io;
    const base = "test-chain-epoch-001";
    var c = try openTestChain(gpa, io, base, 3);
    defer {
        c.close();
        std.Io.Dir.cwd().deleteTree(io, base) catch {};
    }
    _ = try c.write("k", "v1");
    try c.kill(3);
    // Failover fences forward: survivors adopt generation 2.
    try c.reconfigure(2);
    _ = try c.write("k", "v2");
    // Rejoin replays across the generation boundary (epoch-1 prefix +
    // epoch-2 suffix) and adopts the current generation.
    try c.rejoin(3);
    const back = try c.readStale(3, "k");
    defer if (back) |x| gpa.free(x);
    try std.testing.expectEqualStrings("v2", back.?);
    const db3 = c.dbs.get(3).?;
    try std.testing.expectEqual(@as(u64, 2), try core.readEpoch(kv_mod.fromDb(db3), gpa));
    try std.testing.expectEqual(@as(u64, 2), c.journal.epoch);
    // Regressing the generation is an operator bug: loud.
    try std.testing.expectError(error.EpochRegression, c.reconfigure(2));
    try std.testing.expectError(error.EpochRegression, c.reconfigure(1));
}

test "chain rejoin rejects future-generation disks" {
    const gpa = std.testing.allocator;
    const io = std.testing.io;
    const base = "test-chain-epoch-002";
    var c = try openTestChain(gpa, io, base, 3);
    defer {
        c.close();
        std.Io.Dir.cwd().deleteTree(io, base) catch {};
    }
    _ = try c.write("k", "v1");
    try c.kill(3);
    // Simulate moved disks / operator error: the dead node's store claims
    // a generation from the future.
    const dirname = try c.nodeDirName(3);
    defer gpa.free(dirname);
    {
        var db = try db_mod.DB.open(gpa, io, dirname, db_mod.Options.forTests());
        defer db.close();
        try core.writeEpoch(kv_mod.fromDb(db), gpa, 99);
    }
    try std.testing.expectError(error.EpochRegression, c.rejoin(3));
}
