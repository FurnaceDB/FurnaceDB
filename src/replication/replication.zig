//! Primary-backup replication over the deterministic Raft cluster.
//!
//! # 为什么在 Raft 之上再包一层
//!
//! Raft 已经把日志从 leader 复制到 follower;本模块是面向用户的 主从复制
//! (primary-backup) 抽象,把 Raft 的"共识"翻译成"角色、写路由、分层读
//! (linearizable vs stale)、复制延迟可观测、带硬保证的 failover"。共识
//! 的细节 (term/election/commit) 留给 Raft,这里只回答"谁是主、写到哪
//! 了、读该去哪"。
//!
//! # 比喻:Raft 是邮局,本模块是前台
//!
//! Raft 负责把信 (日志条目) 可靠送达;本模块是前台接待——登记、查件、
//! 告诉客户"您的写入已送达全部节点"。前台绝不自己送信,只查邮局状态。
//!
//! The Raft layer already replicates log entries leader -> followers; this
//! module is the user-facing 主从复制 (primary-backup) abstraction on top:
//! roles, write routing, tiered reads (linearizable vs stale), replication
//! lag observability, and failover with a hard guarantee.
//!
//! # 物理布局:Receipt 与读结果编码
//!
//!    Receipt { index: Index, primary: NodeID }   (Index/NodeID 均 u64)
//!    读结果编码 (raft_store, 见 decodeRead):
//!       0                          → absent (null)
//!       1 ++ uvarint len ++ value   → present
//!
//! Design rules (every one is a past bug class in primary-backup systems):
//! * Roles are NEVER cached: `role()`/`primary()` query the live leader
//!   every call. A cached "I am primary" is how split-brain writes happen.
//! * All waits are bounded (`max_rounds`): nothing here can hang, it can
//!   only return `error.Timeout`.
//! * `write` returns a `Receipt` only after the entry is committed AND
//!   applied on every reachable node. Conversely `error.Timeout` does NOT
//!   mean "not committed" — the entry may commit later (see `write`).
//! * This type borrows the cluster (like `FurnaceStateMachine` borrows the
//!   DB): the caller owns the `*Cluster` and must keep it alive.
//!
//! Ownership: `key`/`value` slices are borrowed; returned values are owned
//! (caller frees with the same allocator); `Receipt` is a plain value.
//!
//! # lag 计算 (饱和, 永不下溢)
//!
//!    lag(id) = commitIndex -| appliedIndex(id)   (饱和减)
//!    commitIndex = max over live nodes of log.commit_index
//!    appliedIndex(id) = node.applied_index (0 if unknown/down)
//!    null when node unknown/down (死节点是"消失",不是"落后")
//!
//! 明确不做
//!   - 不缓存角色 (每次查 leader);
//!   - 不做无限等待 (全部 bounded, 超时 error.Timeout);
//!   - 不做未提交写入的保证 (无 receipt 的 proposal 可丢失);
//!   - 不拥有 cluster (借用, 调用方保活).
//!
//! 不变量
//!   - at most one primary (零个也合法, 选举中);
//!   - commitIndex 单调不减;
//!   - 已 receipt 的写在 failover 后仍可读 (Raft commit rule);
//!   - lag 饱和, 永不 underflow.

const std = @import("std");
const types = @import("../raft/raft_types.zig");
const cluster_mod = @import("../raft/raft_cluster.zig");
const store_mod = @import("../raft/raft_store.zig");
const util = @import("../kv/util.zig");

/// Node identifier (alias of raft NodeID).
pub const NodeID = types.NodeID;
/// Log index (alias of raft Index).
pub const Index = types.Index;
/// Borrowed Raft cluster handle.
pub const Cluster = cluster_mod.Cluster;

/// Primary-backup role of one node, resolved live. `null` (see `role`)
/// means the node is unknown or down — down is NOT secondary.
pub const Role = enum {
    primary,
    secondary,
};

/// Acknowledgment for a replicated write: `index` is committed and applied
/// on every reachable node, `primary` served it.
pub const Receipt = struct {
    index: Index,
    primary: NodeID,
};

/// Borrowing primary-backup handle over a `*Cluster`.
pub const Replication = struct {
    cluster: *Cluster,

    /// Wrap a live cluster (borrowed; must outlive this handle).
    pub fn init(cluster: *Cluster) Replication {
        return .{ .cluster = cluster };
    }

    /// Live primary id, if exactly one node considers itself leader.
    /// `null` during elections, ties, or majority loss — callers must
    /// treat "no primary" as a normal state, not an error.
    pub fn primary(self: *Replication) ?NodeID {
        return self.cluster.leader();
    }

    /// Live role of `id`: `.primary` iff it is the single leader,
    /// `.secondary` iff it is up but not leader, `null` iff unknown/down.
    pub fn role(self: *Replication, id: NodeID) ?Role {
        if (self.cluster.nodes.get(id) == null) return null;
        const lid = self.cluster.leader() orelse return .secondary;
        return if (lid == id) .primary else .secondary;
    }

    /// Replicated write: propose on the primary, wait for commit, then wait
    /// until every reachable node applied it. Returns the receipt.
    ///
    /// Failure contract (read carefully):
    /// * `error.NoLeader` — no single primary right now (election, tie,
    ///   or majority down). Nothing was proposed.
    /// * `error.Timeout` — commit/apply did not finish in 200 rounds.
    ///   The entry MAY still commit later (majority reached after we gave
    ///   up); retrying the write is safe (same key+value converges) but a
    ///   receipt is only returned for fully-synced writes.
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

    /// Replicated delete (tombstone replicated like any write).
    pub fn delete(self: *Replication, gpa: std.mem.Allocator, key: []const u8) !Receipt {
        const c = self.cluster;
        const op = try store_mod.encodeDel(gpa, key);
        defer gpa.free(op);
        const p = try c.propose(op);
        try c.waitCommitted(p.index, 200);
        try c.waitApplied(p.index, 200);
        return .{ .index = p.index, .primary = p.leader };
    }

    /// Linearizable read: routed to the primary via ReadIndex (sees every
    /// committed write). Fails with `error.NoLeader` when there is no
    /// single primary. Owned value or null when absent.
    pub fn read(self: *Replication, gpa: std.mem.Allocator, key: []const u8) !?[]u8 {
        const q = try store_mod.encodeGet(gpa, key);
        defer gpa.free(q);
        const raw = try self.cluster.readOnLeader(q, 200);
        return decodeRead(gpa, raw);
    }

    /// Possibly-stale read from one node (any role): cheap, never blocks on
    /// a quorum, but may lag the primary by `lag(id)`. Use for
    /// staleness-tolerant paths (caches, dashboards), never for decisions
    /// that require "have all replicas seen write W".
    /// `error.UnknownNode` when `id` is down or never existed.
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

    /// Highest commit index over live nodes (0 when none). Monotonic while
    /// the cluster makes progress; the baseline `lag()` measures against.
    pub fn commitIndex(self: *Replication) Index {
        var max: Index = 0;
        var it = self.cluster.nodes.iterator();
        while (it.next()) |kv| max = @max(max, kv.value_ptr.*.log.commit_index);
        return max;
    }

    /// Applied index of one node (0 when unknown/down).
    pub fn appliedIndex(self: *Replication, id: NodeID) Index {
        const n = self.cluster.nodes.get(id) orelse return 0;
        return n.applied_index;
    }

    /// Replication lag of `id` in log entries: `commitIndex - applied`,
    /// saturating (never underflows even if a restarted node briefly
    /// reports a higher applied index than the live max commit).
    /// `null` when the node is unknown/down — a dead node is gone,
    /// not "lagging".
    pub fn lag(self: *Replication, id: NodeID) ?u64 {
        if (self.cluster.nodes.get(id) == null) return null;
        return self.commitIndex() -| self.appliedIndex(id);
    }

    /// Tick until `id` has applied `index` (bounded). `error.UnknownNode`
    /// when down; `error.Timeout` when it cannot catch up in time (e.g.
    /// still partitioned — heal it first).
    pub fn waitSynced(self: *Replication, id: NodeID, index: Index, max_rounds: usize) !void {
        if (self.cluster.nodes.get(id) == null) return error.UnknownNode;
        var i: usize = 0;
        while (i < max_rounds) : (i += 1) {
            if (self.appliedIndex(id) >= index) return;
            try self.cluster.tick();
        }
        return error.Timeout;
    }

    /// Failover: crash the current primary and wait until a new single
    /// primary emerges and the cluster settles. Returns the new primary.
    ///
    /// Guarantee: every write acked with a `Receipt` before the failover
    /// stays readable afterwards (Raft commit rule). Uncommitted proposals
    /// (no receipt) may be lost — that is inherent, not a bug.
    /// The killed ex-primary keeps its disk state and can `restart` later
    /// as a secondary (see the failover test).
    pub fn failover(self: *Replication, max_rounds: usize) !NodeID {
        const c = self.cluster;
        const old = c.leader() orelse return error.NoLeader;
        try c.kill(old);
        const new = try c.runUntilLeader(max_rounds);
        // A killed node cannot win an election; assert the invariant.
        std.debug.assert(new != old);
        // Settle: let stragglers apply everything anyone applied.
        try c.tickN(@min(max_rounds, 10));
        var max_applied: Index = 0;
        var it = c.nodes.iterator();
        while (it.next()) |kv| max_applied = @max(max_applied, kv.value_ptr.*.applied_index);
        try c.waitApplied(max_applied, max_rounds);
        return new;
    }
};

/// Decode a state-machine read result (owned in, owned-or-null out).
/// Encoding (`raft_store.zig:200-220`): `0` = absent, `1 ++ len ++ value`.
/// The buffer is freed on every path, including corruption.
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
    .snapshot_threshold = 0, // disabled: these tests exercise the log path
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
    // The other two start as secondaries.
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
    // Every secondary syncs to the last receipt; lag drains to zero.
    id = 1;
    while (id <= 3) : (id += 1) {
        try r.waitSynced(id, last, 200);
        try std.testing.expectEqual(@as(?u64, 0), r.lag(id));
    }
    // Identical reads node by node (stale == linearizable at rest).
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
    // Partition the secondary, then write through the majority.
    try c.isolate(sec);
    const rcpt = try r.write(gpa, "sk", "v2");
    _ = rcpt;
    // The isolated secondary is behind: lag > 0, stale read shows v1.
    const l = r.lag(sec).?;
    try std.testing.expect(l > 0);
    const stale = try r.readStale(gpa, sec, "sk");
    defer if (stale) |x| gpa.free(x);
    try std.testing.expectEqualStrings("v1", stale.?);
    // Linearizable read (via primary) sees v2.
    const lin = try r.read(gpa, "sk");
    defer if (lin) |x| gpa.free(x);
    try std.testing.expectEqualStrings("v2", lin.?);
    // Heal: the secondary catches up, lag drains, stale converges.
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
    // Crash the primary; a new one must emerge.
    const p1 = try r.failover(300);
    try std.testing.expect(p1 != p0);
    try std.testing.expectEqual(Role.primary, r.role(p1).?);
    try std.testing.expect(r.role(p0) == null); // down is not secondary
    try std.testing.expect(r.lag(p0) == null);
    // Every acked write survives on the new primary.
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
    // The ex-primary restarts as a secondary and catches up fully.
    try c.restart(p0);
    try std.testing.expectEqual(Role.secondary, r.role(p0).?);
    try r.waitSynced(p0, r.commitIndex(), 300);
    try std.testing.expectEqual(@as(?u64, 0), r.lag(p0));
    const st = try r.readStale(gpa, p0, "fk000");
    defer if (st) |x| gpa.free(x);
    try std.testing.expectEqualStrings("fv0", st.?);
    // The cluster still serves writes after failover + rejoin.
    _ = try r.write(gpa, "fk010", "fv10");
    const got = try r.read(gpa, "fk010");
    defer if (got) |x| gpa.free(x);
    try std.testing.expectEqualStrings("fv10", got.?);
}

// Deterministic chaos through the primary-backup API: seeded writes,
// deletes, kills, restarts, partitions and two failovers. Keys are used at
// most once, so every receipted write has an exact expected value forever;
// timed-out attempts land in `touched` (convergence only — they may commit
// later). Invariants: receipted writes stay linearizable-readable, roles
// stay honest, lag drains at rest, commitIndex never regresses.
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
    // Exact expectations: receipted writes only (owned key -> owned value;
    // empty value marks a receipted delete).
    var expected: std.StringHashMapUnmanaged([]u8) = .empty;
    defer {
        var it = expected.iterator();
        while (it.next()) |kv| {
            gpa.free(kv.key_ptr.*);
            gpa.free(kv.value_ptr.*);
        }
        expected.deinit(gpa);
    }
    // Convergence-only keys: attempted but unacked (may commit later).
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
            // At most one primary; zero is fine mid-election.
            try std.testing.expect(primaries <= 1);
            if (rr.primary()) |p| try std.testing.expectEqual(Role.primary, rr.role(p).?);
        }
    }.f;

    _ = try c.runUntilLeader(200);
    var round: usize = 0;
    while (round < 100) : (round += 1) {
        // Two deterministic failovers; receipts must survive both.
        if (round == 40 or round == 75) {
            if (r.primary() != null and down_count == 0) {
                _ = try r.failover(300);
            }
        }
        const op = rng.below(100);
        if (op < 35) {
            // Fresh key, single set attempt.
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
            // Read-your-receipt: linearizable read sees it immediately.
            const got = try r.read(gpa, k);
            defer if (got) |x| gpa.free(x);
            try std.testing.expectEqualStrings(v, got.?);
            try c.tickN(2);
        } else if (op < 45) {
            // Fresh key, single delete attempt (tombstone of absent key).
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
        // Per-round honesty: roles sane, commit monotonic.
        try checkRoles(&r);
        const ci = r.commitIndex();
        try std.testing.expect(ci >= last_commit);
        last_commit = ci;
    }

    // Heal + restart everything, elect, settle.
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
    // Exact values for every receipted write/delete.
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
    // Convergence on every touched key across all nodes.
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
    // Lag drains everywhere at rest; roles honest at the end.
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
    // Kill two of three: no majority can commit anymore.
    try c.kill(1);
    try c.kill(2);
    // Role/lag report honestly: dead nodes are unknown, not secondary.
    try std.testing.expect(r.role(1) == null);
    try std.testing.expect(r.lag(2) == null);
    try std.testing.expectError(error.UnknownNode, r.readStale(gpa, 1, "qk"));
    try std.testing.expectError(error.UnknownNode, r.waitSynced(2, 1, 10));
    // The write is not acknowledged (any error: NoLeader now or Timeout
    // after the survivor keeps proposing alone — either way, no receipt).
    var acked = true;
    _ = r.write(gpa, "qk", "v2") catch {
        acked = false;
    };
    try std.testing.expect(!acked);
}
