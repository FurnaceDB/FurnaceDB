//! riak_core-style placement for furnace replication: a consistent-hash
//! ring, vnode ownership, preference lists, quorum arithmetic, coverage
//! order, and ownership-handoff migration helpers.
//!
//! What this is: the *control plane* for "which node owns which key".
//! Raft owns membership (who is a voter); the ring consumes a confirmed
//! voter set — via `buildFromVoters`/`syncMembership` — and derives
//! placement deterministically. Every key hashes to a partition
//! (`partitionForKey`); each partition has exactly one owner vnode; the
//! first N distinct owners walking forward from that partition form the
//! preference list (the `preflist` riak_core coordinators use).
//!
//! Data movement is explicit two-phase copy/verify/delete over a
//! caller-chosen key namespace (`collectHandoffKeys`, `applyHandoffKeys`,
//! `verifyHandoffKeys`, `deleteHandoffKeys`). There is no cross-store
//! atomic move — the API forces the safe order instead of pretending.
//! Reserved control keys (`0x00` prefix: Raft/replication metadata) are
//! never migrated; they are counted (`skipped_reserved`), never silently
//! skipped.
//!
//! What this is NOT: gossip, background anti-entropy threads, vector
//! clocks, or a new storage engine. Quorum here means parameter checks
//! plus ack counting plus alive preflists (`Quorum`, `acksMet`,
//! `requireAliveTargets`); value reconciliation stays with the existing
//! journals and Raft. A down mark is explicit (`markDown`/`markUp`):
//! unknown nodes fail loudly, and `syncMembership` prunes marks for
//! departed members so no stale "down" survives a reconfiguration.
//!
//! Failure model: fail-stop plus explicit down marks. Liveness detection
//! itself (who is down) is the caller's job — same split as the rest of
//! this tree, where Raft owns partitions and these protocols assume a
//! stable, explicitly-updated membership view.

const std = @import("std");
const kv_mod = @import("../kv/kv.zig");
const raft_types = @import("../raft/raft_types.zig");

pub const NodeID = u64;
pub const Partition = u32;

/// Upper bound on ring partitions: keeps `owners` (one id per partition)
/// and handoff plans bounded. riak_core defaults to 64; 4096 leaves ample
/// headroom without letting a typo allocate gigabytes.
pub const max_partitions: u32 = 4096;
pub const default_partitions: u32 = 64;
pub const default_replicas: u8 = 3;
/// Quorum arithmetic is parameter-only; cap N where preflist buffers stay
/// small and quorum math stays meaningful.
pub const max_replicas: u8 = 32;

fn sortIds(ids: []NodeID) void {
    std.mem.sort(NodeID, ids, {}, struct {
        fn lt(_: void, a: NodeID, b: NodeID) bool {
            return a < b;
        }
    }.lt);
}

/// Validate a voter set before it becomes placement truth: empty, zero,
/// and duplicated ids are all operator/config bugs, rejected loudly.
fn checkVoters(gpa: std.mem.Allocator, voters: []const NodeID) !void {
    if (voters.len == 0) return error.EmptyMembership;
    for (voters) |id| {
        if (id == 0) return error.BadNodeID;
    }
    const sorted = try gpa.dupe(NodeID, voters);
    defer gpa.free(sorted);
    sortIds(sorted);
    var i: usize = 1;
    while (i < sorted.len) : (i += 1) {
        if (sorted[i] == sorted[i - 1]) return error.DuplicateNode;
    }
}

fn hashPartition(p: Partition) u64 {
    var b: [4]u8 = undefined;
    std.mem.writeInt(u32, &b, p, .little);
    return std.hash.Wyhash.hash(0, &b);
}

/// Partition for a key: stable hash modulo the ring size. Empty keys hash
/// fine (they still land somewhere deterministic); placement never rejects
/// a key — validation lives at the membership/quorum layer instead.
pub fn partitionForKey(key: []const u8, partitions: u32) Partition {
    std.debug.assert(partitions > 0);
    const h = std.hash.Wyhash.hash(0, key);
    return @intCast(h % @as(u64, partitions));
}

/// A (partition, old owner, new owner) triple: the unit of an ownership
/// handoff. `from == to` never appears — the plan lists only moves.
pub const Move = struct {
    partition: Partition,
    from: NodeID,
    to: NodeID,
};

/// The ring: placement truth plus explicit liveness marks. `owners` has
/// exactly `partitions` entries; `down` holds explicitly-marked members.
pub const Ring = struct {
    allocator: std.mem.Allocator,
    partitions: u32,
    owners: []NodeID,
    down: std.AutoHashMapUnmanaged(NodeID, void),

    /// Build a fresh ring: every partition goes to a deterministic owner
    /// derived from the sorted voter set. Deterministic, not minimal-move:
    /// membership changes rebuild and `planHandoff` lists every difference
    /// (completeness over cleverness; the handoff path makes moves safe).
    pub fn build(gpa: std.mem.Allocator, partitions: u32, voters: []const NodeID) !Ring {
        if (partitions == 0 or partitions > max_partitions) return error.BadPartitionCount;
        try checkVoters(gpa, voters);
        const owners = try gpa.alloc(NodeID, partitions);
        errdefer gpa.free(owners);
        const sorted = try gpa.dupe(NodeID, voters);
        defer gpa.free(sorted);
        sortIds(sorted);
        const n: u64 = sorted.len;
        for (owners, 0..) |*slot, p| {
            const h = hashPartition(@intCast(p));
            slot.* = sorted[@as(usize, @intCast(h % n))];
        }
        return .{
            .allocator = gpa,
            .partitions = partitions,
            .owners = owners,
            .down = .empty,
        };
    }

    /// Build directly from Raft-confirmed voters (addresses are opaque to
    /// placement, exactly as they are to consensus). This is the intended
    /// Raft -> ring seam: pass `Node.voters()` output after the conf entry
    /// commits, never a speculative peer list.
    pub fn buildFromVoters(
        gpa: std.mem.Allocator,
        partitions: u32,
        voters: []const raft_types.Voter,
    ) !Ring {
        const ids = try gpa.alloc(NodeID, voters.len);
        defer gpa.free(ids);
        for (voters, 0..) |*v, i| {
            if (v.id == 0) return error.BadNodeID;
            ids[i] = v.id;
        }
        return Ring.build(gpa, partitions, ids);
    }

    pub fn deinit(self: *Ring) void {
        self.allocator.free(self.owners);
        self.down.deinit(self.allocator);
        self.* = undefined;
    }

    /// Replace the voter set (the Raft-membership entry point): rebuild
    /// owners deterministically, prune down-marks for departed members,
    /// and return the ownership moves the handoff path must execute.
    /// `self` is untouched when this fails.
    pub fn syncMembership(self: *Ring, gpa: std.mem.Allocator, voters: []const NodeID) ![]Move {
        var fresh = try Ring.build(gpa, self.partitions, voters);
        errdefer fresh.deinit();
        const moves = try planHandoff(gpa, self, &fresh);
        errdefer gpa.free(moves);
        gpa.free(self.owners);
        self.owners = fresh.owners;
        fresh.owners = &.{};
        // Prune liveness marks for departed members: a stale "down" for a
        // node that no longer exists would otherwise poison every future
        // alive-preflist that overlaps it.
        var drop: std.ArrayList(NodeID) = .empty;
        defer drop.deinit(gpa);
        var it = self.down.keyIterator();
        while (it.next()) |id| {
            if (!self.containsOwner(id.*)) try drop.append(gpa, id.*);
        }
        for (drop.items) |id| _ = self.down.remove(id);
        fresh.down.deinit(gpa);
        return moves;
    }

    pub fn containsOwner(self: *const Ring, id: NodeID) bool {
        for (self.owners) |o| {
            if (o == id) return true;
        }
        return false;
    }

    pub fn owner(self: *const Ring, p: Partition) !NodeID {
        if (p >= self.partitions) return error.BadPartition;
        return self.owners[p];
    }

    pub fn ownerForKey(self: *const Ring, key: []const u8) NodeID {
        return self.owners[partitionForKey(key, self.partitions)];
    }

    /// Distinct owners, ascending: the ring's live voter set as placement
    /// sees it (down marks included — liveness is the caller's filter).
    pub fn distinctOwners(self: *const Ring, gpa: std.mem.Allocator) ![]NodeID {
        var out: std.ArrayList(NodeID) = .empty;
        errdefer out.deinit(gpa);
        for (self.owners) |o| {
            if (std.mem.indexOfScalar(NodeID, out.items, o) == null) {
                try out.append(gpa, o);
            }
        }
        sortIds(out.items);
        return out.toOwnedSlice(gpa);
    }

    /// Partitions currently owned by `id` (ascending). Unknown owners fail
    /// loudly instead of returning an empty list that looks like "owns
    /// nothing".
    pub fn partitionsOwnedBy(self: *const Ring, gpa: std.mem.Allocator, id: NodeID) ![]Partition {
        if (!self.containsOwner(id)) return error.UnknownOwner;
        var out: std.ArrayList(Partition) = .empty;
        errdefer out.deinit(gpa);
        for (self.owners, 0..) |o, p| {
            if (o == id) try out.append(gpa, @intCast(p));
        }
        return out.toOwnedSlice(gpa);
    }

    /// Preference list for `key`: the first `out.len` distinct owners
    /// walking forward from the key's partition (wrapping). Returns how
    /// many were written; fewer than requested means the ring simply has
    /// fewer distinct owners — the caller decides whether that is fatal
    /// (`requirePreferenceList`) or a degraded fallback set.
    pub fn preferenceList(self: *const Ring, key: []const u8, out: []NodeID) !usize {
        if (out.len == 0) return error.EmptyPreference;
        const start = partitionForKey(key, self.partitions);
        var count: usize = 0;
        var p = start;
        var steps: u32 = 0;
        while (steps < self.partitions and count < out.len) : ({
            p += 1;
            if (p >= self.partitions) p = 0;
            steps += 1;
        }) {
            const o = self.owners[p];
            if (std.mem.indexOfScalar(NodeID, out[0..count], o) == null) {
                out[count] = o;
                count += 1;
            }
        }
        return count;
    }

    /// Preference list skipping explicitly-down members (riak_core
    /// "fallback" replicas): the coordinator's read/write set when the
    /// primary owner is unavailable.
    pub fn alivePreferenceList(self: *const Ring, key: []const u8, out: []NodeID) !usize {
        if (out.len == 0) return error.EmptyPreference;
        const start = partitionForKey(key, self.partitions);
        var count: usize = 0;
        var p = start;
        var steps: u32 = 0;
        while (steps < self.partitions and count < out.len) : ({
            p += 1;
            if (p >= self.partitions) p = 0;
            steps += 1;
        }) {
            const o = self.owners[p];
            if (self.down.contains(o)) continue;
            if (std.mem.indexOfScalar(NodeID, out[0..count], o) == null) {
                out[count] = o;
                count += 1;
            }
        }
        return count;
    }

    /// Strict preference list of exactly `n` distinct owners, or a loud
    /// error. Use for the coordinator's N set; use the lenient form for
    /// degraded/fallback paths that handle short lists explicitly.
    pub fn requirePreferenceList(self: *const Ring, key: []const u8, n: usize, out: []NodeID) ![]NodeID {
        if (n == 0) return error.BadQuorum;
        if (out.len < n) return error.SmallBuffer;
        const got = try self.preferenceList(key, out[0..n]);
        if (got < n) return error.NotEnoughOwners;
        return out[0..n];
    }

    /// Strict preference list of exactly `n` ALIVE owners.
    pub fn requireAliveTargets(self: *const Ring, key: []const u8, n: usize, out: []NodeID) ![]NodeID {
        if (n == 0) return error.BadQuorum;
        if (out.len < n) return error.SmallBuffer;
        const got = try self.alivePreferenceList(key, out[0..n]);
        if (got < n) return error.NotEnoughReplicas;
        return out[0..n];
    }

    /// Mark a member down (explicit liveness input, never inferred here).
    /// Unknown ids fail loudly: a typo must not create a phantom outage.
    pub fn markDown(self: *Ring, id: NodeID) !void {
        if (!self.containsOwner(id)) return error.UnknownNode;
        try self.down.put(self.allocator, id, {});
    }

    /// Clear a down mark. Unknown ids fail loudly for the same reason:
    /// callers that "heal everything" should iterate members explicitly.
    pub fn markUp(self: *Ring, id: NodeID) !void {
        if (!self.containsOwner(id)) return error.UnknownNode;
        _ = self.down.remove(id);
    }

    pub fn isUp(self: *const Ring, id: NodeID) bool {
        return self.containsOwner(id) and !self.down.contains(id);
    }

    /// Full-ring scan order starting at `start` (coverage queries, repair
    /// sweeps): every partition exactly once, wrapping. Programmer-error
    /// inputs assert; runtime inputs go through validated constructors.
    pub const Coverage = struct {
        partitions: u32,
        cursor: u32,
        remaining: u32,

        pub fn init(partitions: u32, start: u32) Coverage {
            std.debug.assert(partitions > 0);
            std.debug.assert(start < partitions);
            return .{ .partitions = partitions, .cursor = start, .remaining = partitions };
        }

        pub fn next(self: *Coverage) ?Partition {
            if (self.remaining == 0) return null;
            const p = self.cursor;
            self.cursor += 1;
            if (self.cursor >= self.partitions) self.cursor = 0;
            self.remaining -= 1;
            return p;
        }
    };
};

/// Ownership moves between two same-shape rings: every partition whose
/// owner differs, exactly once, in ascending partition order. Different
/// shapes fail loudly — resizing the ring is a distinct, explicit
/// operation, never an accident of comparing mismatched rings.
pub fn planHandoff(gpa: std.mem.Allocator, old: *const Ring, new: *const Ring) ![]Move {
    if (old.partitions != new.partitions) return error.RingMismatch;
    var out: std.ArrayList(Move) = .empty;
    errdefer out.deinit(gpa);
    for (old.owners, 0..) |from, p| {
        const to = new.owners[p];
        if (from != to) try out.append(gpa, .{
            .partition = @intCast(p),
            .from = from,
            .to = to,
        });
    }
    return out.toOwnedSlice(gpa);
}

/// Quorum parameters (riak_core N/R/W): N replicas coordinate, W acks
/// complete a write, R matching reads complete a read. `r + w > n` is
/// required so every read quorum overlaps every write quorum
/// (read-your-write); weaker settings fail loudly at construction, never
/// as a surprising stale read in production.
pub const Quorum = struct {
    n: u8,
    r: u8,
    w: u8,

    pub fn init(n: u8, r: u8, w: u8) !Quorum {
        if (n == 0 or n > max_replicas) return error.BadQuorum;
        if (r == 0 or r > n or w == 0 or w > n) return error.BadQuorum;
        if (@as(u16, r) + @as(u16, w) <= @as(u16, n)) return error.WeakQuorum;
        return .{ .n = n, .r = r, .w = w };
    }
};

/// Ack counting for a coordinator round: `need == 0` is a caller bug and
/// counts as unmet (the constructors above never produce it).
pub fn acksMet(acks: usize, need: usize) bool {
    if (need == 0) return false;
    return acks >= need;
}

/// Reserved control-key prefix (`0x00...`): Raft metadata, replication
/// applied-index/epoch keys. Placement covers every key, but migration
/// never moves control state — it is counted, never silently skipped.
fn isReserved(key: []const u8) bool {
    return key.len > 0 and key[0] == 0;
}

pub const HandoffStats = struct {
    scanned: usize = 0,
    collected: usize = 0,
    skipped_reserved: usize = 0,
};

/// Owned key set for one handoff destination: keys under `prefix` whose
/// current owner is `new_owner`. Backed by scan output with non-matching
/// entries freed inline, so failure paths own exactly what they must.
pub const HandoffBatch = struct {
    keys: []kv_mod.KV,
    stats: HandoffStats,

    pub fn deinit(self: *HandoffBatch, gpa: std.mem.Allocator) void {
        kv_mod.freeKVs(gpa, self.keys);
        self.* = undefined;
    }
};

/// Collect the keys `new_owner` must receive from `source`, restricted to
/// `prefix` (a caller-chosen namespace; empty scans everything the backend
/// exposes). Unknown owners fail loudly; reserved keys are counted in
/// `skipped_reserved` and left in place.
pub fn collectHandoffKeys(
    gpa: std.mem.Allocator,
    source: kv_mod.KvStore,
    ring: *const Ring,
    new_owner: NodeID,
    prefix: []const u8,
) !HandoffBatch {
    if (!ring.containsOwner(new_owner)) return error.UnknownOwner;
    const all = try source.scan(gpa, prefix);
    var out: std.ArrayList(kv_mod.KV) = .empty;
    errdefer {
        kv_mod.freeKVs(gpa, out.items);
        out.deinit(gpa);
    }
    var stats = HandoffStats{ .scanned = all.len };
    for (all) |kv| {
        if (isReserved(kv.key)) {
            stats.skipped_reserved += 1;
            gpa.free(kv.key);
            gpa.free(kv.value);
            continue;
        }
        if (ring.ownerForKey(kv.key) != new_owner) {
            gpa.free(kv.key);
            gpa.free(kv.value);
            continue;
        }
        try out.append(gpa, kv);
        stats.collected += 1;
    }
    gpa.free(all);
    return .{ .keys = try out.toOwnedSlice(gpa), .stats = stats };
}

/// Copy a batch to the destination in ONE backend batch (atomic per the
/// `KvStore` contract: the receiver gets all of it or none of it).
pub fn applyHandoffKeys(dest: kv_mod.KvStore, gpa: std.mem.Allocator, batch: *const HandoffBatch) !void {
    const writes = try gpa.alloc(kv_mod.Write, batch.keys.len);
    defer gpa.free(writes);
    for (batch.keys, 0..) |*kv, i| {
        writes[i] = .{ .key = kv.key, .value = kv.value };
    }
    try dest.apply(writes);
}

/// Verify every batched key is present with identical bytes on the
/// destination. First mismatch fails loudly (`NotReplicated` vs
/// `Mismatch`); the source is untouched either way — verification always
/// precedes deletion.
pub fn verifyHandoffKeys(dest: kv_mod.KvStore, gpa: std.mem.Allocator, batch: *const HandoffBatch) !void {
    for (batch.keys) |*kv| {
        const got = try dest.get(gpa, kv.key);
        defer if (got) |x| gpa.free(x);
        const want = got orelse return error.NotReplicated;
        if (!std.mem.eql(u8, want, kv.value)) return error.Mismatch;
    }
}

/// Delete a VERIFIED batch from the source in one backend batch. Callers
/// must `verifyHandoffKeys` first: deleting an unverified batch could drop
/// keys the destination never received.
pub fn deleteHandoffKeys(source: kv_mod.KvStore, gpa: std.mem.Allocator, batch: *const HandoffBatch) !void {
    const writes = try gpa.alloc(kv_mod.Write, batch.keys.len);
    defer gpa.free(writes);
    for (batch.keys, 0..) |*kv, i| {
        writes[i] = .{ .key = kv.key, .value = null };
    }
    try source.apply(writes);
}

test "ring rejects hostile shapes" {
    const gpa = std.testing.allocator;
    try std.testing.expectError(error.EmptyMembership, Ring.build(gpa, 8, &.{}));
    try std.testing.expectError(error.BadNodeID, Ring.build(gpa, 8, &.{ 1, 0 }));
    try std.testing.expectError(error.DuplicateNode, Ring.build(gpa, 8, &.{ 2, 1, 2 }));
    try std.testing.expectError(error.BadPartitionCount, Ring.build(gpa, 0, &.{1}));
    try std.testing.expectError(error.BadPartitionCount, Ring.build(gpa, max_partitions + 1, &.{1}));
    var r0 = try Ring.build(gpa, 8, &.{1});
    defer r0.deinit();
    try std.testing.expectError(error.BadPartition, r0.owner(8));
    var r = try Ring.build(gpa, 8, &.{1});
    defer r.deinit();
    try std.testing.expectError(error.EmptyPreference, r.preferenceList("k", &.{}));
    try std.testing.expectError(error.BadPartition, r.owner(9));
    try std.testing.expectError(error.UnknownOwner, r.partitionsOwnedBy(gpa, 7));
    try std.testing.expectError(error.UnknownNode, r.markDown(7));
    try std.testing.expectError(error.UnknownNode, r.markUp(7));
}

test "ring buildFromVoters mirrors raft membership" {
    const gpa = std.testing.allocator;
    var v1 = raft_types.Voter{ .id = 3, .addr = try gpa.dupe(u8, "") };
    defer v1.deinit(gpa);
    var v2 = raft_types.Voter{ .id = 1, .addr = try gpa.dupe(u8, "") };
    defer v2.deinit(gpa);
    var v3 = raft_types.Voter{ .id = 2, .addr = try gpa.dupe(u8, "") };
    defer v3.deinit(gpa);
    const vs = [_]raft_types.Voter{ v1, v2, v3 };
    // NOTE: buildFromVoters borrows ids only; the caller's Voters stay owned
    // by the caller (mirrors Node.voters/freeVoters discipline).
    var ring = try Ring.buildFromVoters(gpa, 16, &vs);
    defer ring.deinit();
    const owners = try ring.distinctOwners(gpa);
    defer gpa.free(owners);
    try std.testing.expectEqualSlices(NodeID, &.{ 1, 2, 3 }, owners);
    var bad = raft_types.Voter{ .id = 0, .addr = try gpa.dupe(u8, "") };
    defer bad.deinit(gpa);
    try std.testing.expectError(error.BadNodeID, Ring.buildFromVoters(gpa, 8, &.{bad}));
}

test "placement is deterministic and preflists walk forward" {
    const gpa = std.testing.allocator;
    const voters = [_]NodeID{ 1, 2, 3 };
    var a = try Ring.build(gpa, 32, &voters);
    defer a.deinit();
    var b = try Ring.build(gpa, 32, &voters);
    defer b.deinit();
    try std.testing.expectEqualSlices(NodeID, a.owners, b.owners);
    // Same key, same owner, every time; the owner is always a voter.
    const keys = [_][]const u8{ "", "k", "user/1", "user/2", "a-very-long-key-xxxxxxxxxxxxxxxx" };
    for (keys) |k| {
        const o1 = a.ownerForKey(k);
        const o2 = b.ownerForKey(k);
        try std.testing.expectEqual(o1, o2);
        try std.testing.expect(a.containsOwner(o1));
        var buf: [3]NodeID = undefined;
        const n = try a.preferenceList(k, &buf);
        try std.testing.expectEqual(@as(usize, 3), n);
        try std.testing.expectEqual(o1, buf[0]);
        // Distinct owners, in ring order.
        try std.testing.expect(buf[0] != buf[1] and buf[1] != buf[2] and buf[0] != buf[2]);
        const strict = try a.requirePreferenceList(k, 3, &buf);
        try std.testing.expectEqual(@as(usize, 3), strict.len);
        var wide: [4]NodeID = undefined;
        try std.testing.expectError(error.NotEnoughOwners, a.requirePreferenceList(k, 4, &wide));
        var small: [2]NodeID = undefined;
        try std.testing.expectError(error.SmallBuffer, a.requirePreferenceList(k, 3, &small));
    }
}

test "syncMembership plans every move exactly once and prunes down marks" {
    const gpa = std.testing.allocator;
    var ring = try Ring.build(gpa, 8, &[_]NodeID{ 1, 2 });
    defer ring.deinit();
    try ring.markDown(2);
    try std.testing.expect(!ring.isUp(2));
    const moves = try ring.syncMembership(gpa, &[_]NodeID{ 1, 2, 3 });
    defer gpa.free(moves);
    // Every move is a real ownership change, sorted by partition, unique.
    var last: ?Partition = null;
    for (moves) |m| {
        try std.testing.expect(m.from != m.to);
        if (last) |l| try std.testing.expect(m.partition > l);
        last = m.partition;
        // The new ring agrees with the move's destination.
        try std.testing.expectEqual(m.to, try ring.owner(m.partition));
    }
    // Completeness: no changed partition is missing from the plan. (The
    // fresh-build baseline is recomputed here; the plan itself came from
    // syncMembership, so this checks coverage, not the implementation.)
    var fresh = try Ring.build(gpa, 8, &[_]NodeID{ 1, 2, 3 });
    defer fresh.deinit();
    var old = try Ring.build(gpa, 8, &[_]NodeID{ 1, 2 });
    defer old.deinit();
    for (0..8) |p| {
        const pp: Partition = @intCast(p);
        const changed = (try old.owner(pp)) != (try fresh.owner(pp));
        var listed = false;
        for (moves) |m| {
            if (m.partition == pp) {
                listed = true;
                try std.testing.expectEqual(try old.owner(pp), m.from);
                try std.testing.expectEqual(try fresh.owner(pp), m.to);
            }
        }
        try std.testing.expectEqual(changed, listed);
    }
    // A departed member's down mark does not survive reconfiguration...
    var ring2 = try Ring.build(gpa, 8, &[_]NodeID{ 1, 2, 3 });
    defer ring2.deinit();
    try ring2.markDown(3);
    const moves2 = try ring2.syncMembership(gpa, &[_]NodeID{ 1, 2 });
    defer gpa.free(moves2);
    try std.testing.expect(!ring2.down.contains(3));
    // ...but mismatched shapes fail loudly instead of planning garbage.
    var other = try Ring.build(gpa, 16, &[_]NodeID{ 1, 2 });
    defer other.deinit();
    try std.testing.expectError(error.RingMismatch, planHandoff(gpa, &ring2, &other));
}

test "alive preflists skip down members and fail loudly when short" {
    const gpa = std.testing.allocator;
    var ring = try Ring.build(gpa, 16, &[_]NodeID{ 1, 2, 3 });
    defer ring.deinit();
    try ring.markDown(1);
    try ring.markDown(2);
    var buf: [3]NodeID = undefined;
    // Only node 3 can serve: asking for 2 is an honest error, not a
    // silently short list.
    try std.testing.expectError(error.NotEnoughReplicas, ring.requireAliveTargets("any-key", 2, &buf));
    const one = try ring.requireAliveTargets("any-key", 1, &buf);
    try std.testing.expectEqual(@as(usize, 1), one.len);
    try std.testing.expectEqual(@as(NodeID, 3), one[0]);
    try ring.markUp(1);
    const two = try ring.requireAliveTargets("any-key", 2, &buf);
    try std.testing.expectEqual(@as(usize, 2), two.len);
}

test "quorum parameters reject weak and malformed settings" {
    const q = try Quorum.init(3, 2, 2);
    try std.testing.expectEqual(@as(u8, 3), q.n);
    try std.testing.expect(acksMet(2, 2));
    try std.testing.expect(!acksMet(1, 2));
    try std.testing.expect(!acksMet(5, 0)); // need==0 is a caller bug: unmet
    try std.testing.expectError(error.BadQuorum, Quorum.init(0, 1, 1));
    try std.testing.expectError(error.BadQuorum, Quorum.init(3, 0, 3));
    try std.testing.expectError(error.BadQuorum, Quorum.init(3, 4, 1));
    try std.testing.expectError(error.WeakQuorum, Quorum.init(3, 1, 1));
    try std.testing.expectError(error.WeakQuorum, Quorum.init(2, 1, 1));
}

test "coverage visits every partition exactly once" {
    var c = Ring.Coverage.init(8, 5);
    var seen: [8]bool = .{false} ** 8;
    var count: usize = 0;
    while (c.next()) |p| {
        try std.testing.expect(!seen[p]);
        seen[p] = true;
        count += 1;
    }
    try std.testing.expectEqual(@as(usize, 8), count);
    for (seen) |s| try std.testing.expect(s);
}

test "ownership handoff copies, verifies, then deletes one namespace" {
    const gpa = std.testing.allocator;
    var old = try Ring.build(gpa, 8, &[_]NodeID{ 1, 2 });
    defer old.deinit();
    var new = try Ring.build(gpa, 8, &[_]NodeID{ 1, 2, 3 });
    defer new.deinit();
    const moves = try planHandoff(gpa, &old, &new);
    defer gpa.free(moves);
    try std.testing.expect(moves.len > 0);

    var src_mem = kv_mod.MemStore.init(gpa);
    defer src_mem.deinit();
    var dst_mem = kv_mod.MemStore.init(gpa);
    defer dst_mem.deinit();
    const src = src_mem.store();
    const dst = dst_mem.store();
    // Seed namespaced user keys plus control state that must never move.
    var i: usize = 0;
    while (i < 24) : (i += 1) {
        var kb: [16]u8 = undefined;
        const k = try std.fmt.bufPrint(&kb, "u/k{d:0>2}", .{i});
        var vb: [16]u8 = undefined;
        const v = try std.fmt.bufPrint(&vb, "v{d:0>2}", .{i});
        try src.put(k, v);
    }
    try src.put("\x00__raft__/term", "t");
    try src.put("other/k", "untouched");

    // Migrate what node 3 (the joiner) now owns: copy, verify, delete.
    // Keys still owned by 1/2 stay exactly where they are.
    var batch = try collectHandoffKeys(gpa, src, &new, 3, "u/");
    defer batch.deinit(gpa);
    try std.testing.expect(batch.stats.collected > 0);
    try std.testing.expectEqual(@as(usize, 0), batch.stats.skipped_reserved);
    try applyHandoffKeys(dst, gpa, &batch);
    try verifyHandoffKeys(dst, gpa, &batch);
    try deleteHandoffKeys(src, gpa, &batch);
    // Postconditions: nothing owned by 3 remains at the source;
    // everything collected verifies at the destination; control and
    // foreign-namespace keys never moved.
    const rest = try src.scan(gpa, "u/");
    defer kv_mod.freeKVs(gpa, rest);
    for (rest) |*kv| {
        try std.testing.expect(new.ownerForKey(kv.key) != 3);
    }
    // Untouched keys plus moved keys account for the whole namespace.
    const at_dst = try dst.scan(gpa, "u/");
    defer kv_mod.freeKVs(gpa, at_dst);
    try std.testing.expectEqual(@as(usize, 24), rest.len + at_dst.len);
    for (at_dst) |*kv| {
        try std.testing.expectEqual(@as(NodeID, 3), new.ownerForKey(kv.key));
    }
    const term = (try src.get(gpa, "\x00__raft__/term")).?;
    defer gpa.free(term);
    try std.testing.expectEqualStrings("t", term);
    const other = (try src.get(gpa, "other/k")).?;
    defer gpa.free(other);
    try std.testing.expectEqualStrings("untouched", other);
}
