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
/// Returns the owned, ascending-sorted ids for deterministic assignment.
fn sortedVoters(gpa: std.mem.Allocator, voters: []const NodeID) ![]NodeID {
    if (voters.len == 0) return error.EmptyMembership;
    const out = try gpa.dupe(NodeID, voters);
    errdefer gpa.free(out);
    for (out) |id| {
        if (id == 0) return error.BadNodeID;
    }
    sortIds(out);
    var i: usize = 1;
    while (i < out.len) : (i += 1) {
        if (out[i] == out[i - 1]) return error.DuplicateNode;
    }
    return out;
}

fn checkVoters(gpa: std.mem.Allocator, voters: []const NodeID) !void {
    const sorted = try sortedVoters(gpa, voters);
    gpa.free(sorted);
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

/// A proposed owner table plus the moves it implies, computed without
/// touching the live ring. See `Ring.stageMembership`/`commitPlan`.
pub const StagedPlan = struct {
    partitions: u32,
    owners: []NodeID, // len == partitions once staged (empty after commit)
    moves: []Move, // ascending partitions (empty after commit)

    pub fn deinit(self: *StagedPlan, gpa: std.mem.Allocator) void {
        // Length guards: a committed plan holds `&.{} static empties,
        // which must never be freed.
        if (self.owners.len > 0) gpa.free(self.owners);
        if (self.moves.len > 0) gpa.free(self.moves);
        self.* = undefined;
    }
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

    /// Replace the voter set (the Raft-membership entry point): stable
    /// claim keeps every owner that remains a member, hands orphaned
    /// partitions to the least-loaded members, and rebalances toward the
    /// canonical balance; down-marks for departed members are pruned.
    /// Returns the ownership moves the handoff path must execute.
    /// `self` is untouched when this fails (`stage` then `commit`).
    pub fn syncMembership(self: *Ring, gpa: std.mem.Allocator, voters: []const NodeID) ![]Move {
        var staged = try self.stageMembership(gpa, voters);
        errdefer staged.deinit(gpa);
        return self.commitPlan(&staged);
    }

    /// Preview a membership change WITHOUT touching the live ring (riak
    /// "cluster plan"): the proposed owner table plus the moves it implies,
    /// both owned by the caller. Inspect, then `commitPlan` — or drop it.
    pub fn stageMembership(self: *const Ring, gpa: std.mem.Allocator, voters: []const NodeID) !StagedPlan {
        const members = try sortedVoters(gpa, voters);
        defer gpa.free(members);
        const owners = try claimOwners(gpa, self.partitions, self.owners, members);
        errdefer gpa.free(owners);
        var moves: std.ArrayList(Move) = .empty;
        errdefer moves.deinit(gpa);
        for (self.owners, 0..) |from, p| {
            const to = owners[p];
            if (from != to) try moves.append(gpa, .{
                .partition = @intCast(p),
                .from = from,
                .to = to,
            });
        }
        return .{
            .partitions = self.partitions,
            .owners = owners,
            .moves = try moves.toOwnedSlice(gpa),
        };
    }

    /// Adopt a staged plan (riak "cluster commit"): the live ring takes the
    /// proposed owners, down-marks for departed members are pruned, and the
    /// plan's moves are handed to the caller for the handoff path. The plan
    /// is consumed (safe to `deinit` afterwards — it frees nothing twice).
    /// Cannot fail: adoption is pointer swaps plus map removals only.
    pub fn commitPlan(self: *Ring, plan: *StagedPlan) []Move {
        std.debug.assert(plan.partitions == self.partitions);
        std.debug.assert(plan.owners.len == self.partitions);
        self.allocator.free(self.owners);
        self.owners = plan.owners;
        plan.owners = &.{};
        // Prune liveness marks for departed members: a stale "down" for a
        // node that no longer exists would otherwise poison every future
        // alive-preflist that overlaps it. Restart-after-remove keeps the
        // iteration valid (no allocation, no failure).
        var clean = false;
        while (!clean) {
            clean = true;
            var it = self.down.keyIterator();
            while (it.next()) |id| {
                if (!self.containsOwner(id.*)) {
                    _ = self.down.remove(id.*);
                    clean = false;
                    break;
                }
            }
        }
        const moves = plan.moves;
        plan.moves = &.{};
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

/// Stable claim for a membership change: keep every owner that remains a
/// member, hand orphaned partitions (whose owner left) to the least-loaded
/// members, then rebalance toward the canonical balance (first
/// `P % n` members hold one extra). Deterministic in every tie-break
/// (ascending member id, ascending partition), so all nodes compute the
/// identical table from the identical voter set — no gossip needed.
///
/// Minimal-move in the precise sense: no partition whose owner is still a
/// member changes hands unless balance demands it. Each rebalance step
/// moves one partition from an over-target member to an under-target one,
/// shrinking total deviation by exactly 2, so the loop terminates.
fn claimOwners(
    gpa: std.mem.Allocator,
    partitions: u32,
    old_owners: []const NodeID,
    members: []const NodeID, // sorted, validated, non-empty
) ![]NodeID {
    std.debug.assert(members.len > 0);
    std.debug.assert(old_owners.len == partitions);
    const n = members.len;
    const np: usize = partitions;
    const owners = try gpa.dupe(NodeID, old_owners);
    errdefer gpa.free(owners);
    // Orphan partitions whose owner left (0 is never a valid NodeID, so it
    // is a safe "unclaimed" sentinel inside this function only).
    for (owners) |*o| {
        if (std.mem.indexOfScalar(NodeID, members, o.*) == null) o.* = 0;
    }
    const base: usize = np / n;
    const rem: usize = np % n;
    const counts = try gpa.alloc(usize, n);
    defer gpa.free(counts);
    @memset(counts, 0);
    const targets = try gpa.alloc(usize, n);
    defer gpa.free(targets);
    for (0..n) |i| targets[i] = base + (if (i < rem) @as(usize, 1) else 0);
    for (owners) |o| {
        if (o == 0) continue;
        counts[std.mem.indexOfScalar(NodeID, members, o).?] += 1;
    }
    // Orphans, ascending partition, to the least-loaded under-target
    // member (tie: lowest member). An orphan implies total deficit, so a
    // recipient always exists.
    for (owners) |*o| {
        if (o.* != 0) continue;
        var best: ?usize = null;
        for (members, 0..) |_, j| {
            if (counts[j] >= targets[j]) continue;
            if (best == null or counts[j] < counts[best.?]) best = j;
        }
        const j = best orelse unreachable; // deficit exists: see above
        o.* = members[j];
        counts[j] += 1;
    }
    // Rebalance over-target donors into under-target recipients. Donor and
    // recipient are re-picked every step (counts move), ties go to the
    // lowest member id, and the moved partition is always the donor's
    // lowest-numbered one.
    while (true) {
        var donor: ?usize = null;
        var recip: ?usize = null;
        for (members, 0..) |_, j| {
            if (counts[j] > targets[j] and (donor == null or counts[j] > counts[donor.?])) donor = j;
            if (counts[j] < targets[j] and (recip == null or counts[j] < counts[recip.?])) recip = j;
        }
        const d = donor orelse break;
        const r = recip orelse break;
        var q: u32 = 0;
        while (owners[q] != members[d]) : (q += 1) {}
        owners[q] = members[r];
        counts[d] -= 1;
        counts[r] += 1;
    }
    return owners;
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

/// Collect one partition's keys under `prefix` (same ownership rules as
/// `collectHandoffKeys`, including the reserved-key count). Repair uses
/// this: unlike ownership handoff, repair keeps the source — copy plus
/// verify, no delete.
pub fn collectPartitionKeys(
    gpa: std.mem.Allocator,
    source: kv_mod.KvStore,
    ring: *const Ring,
    partition: Partition,
    prefix: []const u8,
) !HandoffBatch {
    if (partition >= ring.partitions) return error.BadPartition;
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
        if (partitionForKey(kv.key, ring.partitions) != partition) {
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

/// Order-free digest of one partition's live user keys under `prefix`:
/// XOR of per-key hashes. Keys are unique per store, so each (key, value)
/// contributes exactly once; equal live sets give equal digests,
/// regardless of write order. Reserved keys are excluded (control plane
/// has its own checks). Two stores that agree on every partition have
/// converged over this namespace — that is the repair target.
pub fn partitionDigest(
    store: kv_mod.KvStore,
    gpa: std.mem.Allocator,
    ring: *const Ring,
    partition: Partition,
    prefix: []const u8,
) !u64 {
    if (partition >= ring.partitions) return error.BadPartition;
    const all = try store.scan(gpa, prefix);
    defer kv_mod.freeKVs(gpa, all);
    var acc: u64 = 0;
    for (all) |*kv| {
        if (isReserved(kv.key)) continue;
        if (partitionForKey(kv.key, ring.partitions) != partition) continue;
        acc ^= std.hash.Wyhash.hash(0, kv.key) ^ std.hash.Wyhash.hash(0, kv.value);
    }
    return acc;
}

/// Partitions (ascending) whose digests differ between two stores: the
/// repair set. Empty means converged over this namespace. Repair is
/// `collectPartitionKeys` + `applyHandoffKeys` + `verifyHandoffKeys` per
/// listed partition — the same tested path as ownership handoff, minus
/// the delete.
pub fn divergentPartitions(
    gpa: std.mem.Allocator,
    a: kv_mod.KvStore,
    b: kv_mod.KvStore,
    ring: *const Ring,
    prefix: []const u8,
) ![]Partition {
    var out: std.ArrayList(Partition) = .empty;
    errdefer out.deinit(gpa);
    var p: Partition = 0;
    while (p < ring.partitions) : (p += 1) {
        const da = try partitionDigest(a, gpa, ring, p, prefix);
        const db = try partitionDigest(b, gpa, ring, p, prefix);
        if (da != db) try out.append(gpa, p);
    }
    return out.toOwnedSlice(gpa);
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

test "syncMembership is stable, balanced, complete, and prunes" {
    const gpa = std.testing.allocator;
    var ring = try Ring.build(gpa, 12, &[_]NodeID{ 1, 2, 3 });
    defer ring.deinit();
    const before = try gpa.dupe(NodeID, ring.owners);
    defer gpa.free(before);
    try ring.markDown(2);
    // Join: existing members may shed AND (when the hash bootstrap left
    // them under target) receive — balance is the goal, not "only the
    // joiner moves". What must hold: moves stay inside the membership,
    // sources match the pre-change owners, and the joiner gains to target.
    const moves = try ring.syncMembership(gpa, &[_]NodeID{ 1, 2, 3, 4 });
    defer gpa.free(moves);
    try std.testing.expect(moves.len > 0);
    for (moves) |m| {
        try std.testing.expect(m.from != m.to);
        try std.testing.expect(m.from == 1 or m.from == 2 or m.from == 3);
        try std.testing.expect(m.to == 1 or m.to == 2 or m.to == 3 or m.to == 4);
        try std.testing.expectEqual(before[m.partition], m.from);
    }
    // Determinism: the same change stages identically twice.
    var staged = try ring.stageMembership(gpa, &[_]NodeID{ 1, 2, 3, 4 });
    defer staged.deinit(gpa);
    try std.testing.expectEqual(@as(usize, 0), staged.moves.len); // already applied: no-op
    var counts = [_]usize{ 0, 0, 0, 0 };
    for (ring.owners) |o| counts[o - 1] += 1;
    // Canonical balance for 12/4: exactly 3 each.
    for (counts) |c| try std.testing.expectEqual(@as(usize, 3), c);
    // Completeness: the plan lists exactly the changed partitions.
    var listed: usize = 0;
    for (before, 0..) |o, p| {
        if (o != ring.owners[p]) listed += 1;
    }
    try std.testing.expectEqual(moves.len, listed);
    // Down marks for members survive; leave prunes the departed.
    try std.testing.expect(ring.down.contains(2));
    const mid = try gpa.dupe(NodeID, ring.owners);
    defer gpa.free(mid);
    const moves2 = try ring.syncMembership(gpa, &[_]NodeID{ 1, 2, 4 });
    defer gpa.free(moves2);
    // Leave: every orphan (previously owned by 3) moves exactly once
    // with from == 3, and nothing ever targets the departed member.
    var orphans: usize = 0;
    for (mid, 0..) |o, p| {
        if (o != 3) continue;
        orphans += 1;
        var found = false;
        for (moves2) |m| {
            if (m.partition == p) {
                found = true;
                try std.testing.expectEqual(@as(NodeID, 3), m.from);
                try std.testing.expect(m.to != 3);
            }
        }
        try std.testing.expect(found);
    }
    try std.testing.expect(orphans > 0);
    for (moves2) |m| {
        try std.testing.expectEqual((try ring.owner(m.partition)), m.to);
    }
    try std.testing.expect(!ring.down.contains(3));
    // Balance again for 12/3: exactly 4 each.
    var counts2 = [_]usize{ 0, 0, 0, 0, 0 };
    for (ring.owners) |o| counts2[o - 1] += 1;
    try std.testing.expectEqual(@as(usize, 4), counts2[0]);
    try std.testing.expectEqual(@as(usize, 4), counts2[1]);
    try std.testing.expectEqual(@as(usize, 0), counts2[2]);
    try std.testing.expectEqual(@as(usize, 4), counts2[3]);
    // Mismatched shapes still fail loudly.
    var other = try Ring.build(gpa, 16, &[_]NodeID{ 1, 2 });
    defer other.deinit();
    try std.testing.expectError(error.RingMismatch, planHandoff(gpa, &ring, &other));
}

test "stage previews without touching, commit adopts" {
    const gpa = std.testing.allocator;
    var ring = try Ring.build(gpa, 8, &[_]NodeID{ 1, 2 });
    defer ring.deinit();
    const before = try gpa.dupe(NodeID, ring.owners);
    defer gpa.free(before);
    var staged = try ring.stageMembership(gpa, &[_]NodeID{ 1, 2, 3 });
    defer staged.deinit(gpa);
    // Staging changed nothing live...
    try std.testing.expectEqualSlices(NodeID, before, ring.owners);
    try std.testing.expectEqual(@as(u32, 8), staged.partitions);
    try std.testing.expectEqual(@as(usize, 8), staged.owners.len);
    // ...but the preview already names real moves against this ring.
    for (staged.moves) |m| {
        try std.testing.expectEqual(before[m.partition], m.from);
    }
    // Commit adopts the preview verbatim and hands over the moves.
    const want_moves = staged.moves.len;
    const want_owners = try gpa.dupe(NodeID, staged.owners);
    defer gpa.free(want_owners);
    const moves = ring.commitPlan(&staged);
    defer gpa.free(moves);
    try std.testing.expectEqual(want_moves, moves.len);
    try std.testing.expectEqualSlices(NodeID, want_owners, ring.owners);
    for (moves) |m| {
        try std.testing.expectEqual(ring.owners[m.partition], m.to);
    }
    var staged2 = try ring.stageMembership(gpa, &[_]NodeID{ 1, 2, 3 });
    defer staged2.deinit(gpa);
    try std.testing.expectEqual(@as(usize, 0), staged2.moves.len); // already there: no-op plan
    // Hostile membership inputs fail at stage time, live ring untouched.
    const steady = try gpa.dupe(NodeID, ring.owners);
    defer gpa.free(steady);
    try std.testing.expectError(error.EmptyMembership, ring.stageMembership(gpa, &.{}));
    try std.testing.expectError(error.DuplicateNode, ring.stageMembership(gpa, &[_]NodeID{ 1, 1 }));
    try std.testing.expectEqualSlices(NodeID, steady, ring.owners);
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

test "anti-entropy finds exactly the divergent partitions and repairs them" {
    const gpa = std.testing.allocator;
    var ring = try Ring.build(gpa, 8, &[_]NodeID{ 1, 2 });
    defer ring.deinit();
    var ma = kv_mod.MemStore.init(gpa);
    defer ma.deinit();
    var mb = kv_mod.MemStore.init(gpa);
    defer mb.deinit();
    const a = ma.store();
    const b = mb.store();
    var i: usize = 0;
    while (i < 16) : (i += 1) {
        var kb: [16]u8 = undefined;
        const k = try std.fmt.bufPrint(&kb, "u/k{d:0>2}", .{i});
        var vb: [16]u8 = undefined;
        const v = try std.fmt.bufPrint(&vb, "v{d:0>2}", .{i});
        try a.put(k, v);
        try b.put(k, v);
    }
    // Converged stores: empty repair set.
    const clean = try divergentPartitions(gpa, a, b, &ring, "u/");
    defer gpa.free(clean);
    try std.testing.expectEqual(@as(usize, 0), clean.len);
    // Tamper one key on b and drop another: exactly their partitions list.
    try b.put("u/k03", "evil");
    try b.del("u/k07");
    const bad = try divergentPartitions(gpa, a, b, &ring, "u/");
    defer gpa.free(bad);
    // Exactly the tampered keys' partitions, in ascending order (the two
    // keys must land apart; if a hash change ever collides them, this
    // fails loudly and new keys get picked — never silently weakens).
    const p3 = partitionForKey("u/k03", 8);
    const p7 = partitionForKey("u/k07", 8);
    try std.testing.expect(p3 != p7);
    var want = [_]Partition{ p3, p7 };
    std.mem.sort(Partition, &want, {}, struct {
        fn lt(_: void, x: Partition, y: Partition) bool {
            return x < y;
        }
    }.lt);
    try std.testing.expectEqualSlices(Partition, &want, bad);
    // Repair each listed partition from a (copy+verify, no delete) and
    // converge. A delete on b is a divergence too: repair restores it.
    for (bad) |p| {
        var batch = try collectPartitionKeys(gpa, a, &ring, p, "u/");
        defer batch.deinit(gpa);
        try applyHandoffKeys(b, gpa, &batch);
        try verifyHandoffKeys(b, gpa, &batch);
    }
    const clean2 = try divergentPartitions(gpa, a, b, &ring, "u/");
    defer gpa.free(clean2);
    try std.testing.expectEqual(@as(usize, 0), clean2.len);
    // Hostile partition indexes fail loudly.
    try std.testing.expectError(error.BadPartition, partitionDigest(a, gpa, &ring, 8, "u/"));
    try std.testing.expectError(error.BadPartition, collectPartitionKeys(gpa, a, &ring, 99, "u/"));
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
