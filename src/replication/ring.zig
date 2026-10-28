//! riak_core-style placement for furnace replication: a consistent-hash
//! ring, vnode ownership, preference lists, quorum arithmetic, coverage
//! order, and ownership-handoff migration helpers.
//!
//! # 为什么需要"环" (consistent-hash ring)
//!
//! "哪个节点拥有哪个 key"必须是确定性函数,不能靠 gossip/查表——否则
//! 节点视图稍有不同就会把同一 key 写到两处。环把 key 哈希到 partition,
//! partition 固定拥有者;成员变更时只移动受影响的 partition,不是全量
//! 重分。Raft 拥有成员 (谁是 voter);环只消费已提交的 voter 集,派生
//! 放置——共识与放置分离,各管各的。
//!
//! # 比喻:图书馆的分区目录
//!
//! 每个 partition 是书架分区,每个 owner 是管理员。目录 (环) 决定"书
//! 应该放哪个分区、由谁管";书 (数据) 本身不动,搬书是显式 handoff。
//! 管理员 (voter) 变更时只重排目录,不搬书——搬书另走流程。
//!
//! What this is: the *control plane* for "which node owns which key".
//! Raft owns membership (who is a voter); the ring consumes a confirmed
//! voter set — via `buildFromVoters`/`syncMembership` — and derives
//! placement deterministically. Every key hashes to a partition
//! (`partitionForKey`); each partition has exactly one owner vnode; the
//! first N distinct owners walking forward from that partition form the
//! preference list (the `preflist` riak_core coordinators use).
//!
//! # 物理布局:环与 handoff
//!
//!    partition 0..P-1, owners[p] = owner vnode for partition p
//!    partitionForKey(key) = Wyhash(key) % P
//!    preferenceList(key) = 前 N 个 distinct owner, 从 partitionForKey 起顺时针
//!
//!    Move { partition, from, to }: 单位 handoff, from != to
//!    HandoffBatch { keys: []KV, stats }   keys 为 new_owner 应收的 key 集
//!    PagedBatch { batch, next:?[]u8 }     next = 最后 TAKEN key (cursor 只前进)
//!
//!    reserved 控制键 (\x00 前缀) 永不迁移, 计入 skipped_reserved
//!
//! Data movement is explicit two-phase copy/verify/delete over a
//! caller-chosen key namespace (`collectHandoffKeys`, `applyHandoffKeys`,
//! `verifyHandoffKeys`, `deleteHandoffKeys`), or streaming page-by-page
//! (`collectHandoffKeysPaged`, `migrateHandoffPaged`) with key+byte budgets
//! and resume cursors. There is no cross-store atomic move — the API forces
//! the safe order instead of pretending.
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
//!
//! # Quorum 算术 (riak_core N/R/W)
//!
//!    Quorum { n, r, w }   r + w > n  (构造时强制, 否则 WeakQuorum)
//!    acksMet(acks, need) = acks >= need (need==0 视为未满足)
//!
//! 明确不做
//!   - 不做 gossip / 后台 anti-entropy 线程 / 向量时钟;
//!   - 不做新存储引擎 (只做放置控制面);
//!   - 不做跨 store 原子移动 (API 强制 copy→verify→delete 顺序);
//!   - 不做 liveness 推断 (down 标记显式, unknown 节点 loud fail);
//!   - 不做 ring 扩缩容的自动数据重平衡 beyond claimOwners.
//!
//! 不变量
//!   - owners.len == partitions, 每个 partition 恰好一个 owner;
//!   - Move 只列 from != to 的 partition;
//!   - preferenceList 返回 distinct owners, 顺时针;
//!   - syncMembership/commitPlan 只在 stage 通过后才改 live ring;
//!   - down 标记只保留仍为 owner 的成员 (commitPlan 修剪);
//!   - cursor 只前进, 分页必终止.

const std = @import("std");
const kv_mod = @import("../kv/kv.zig");
const raft_types = @import("../raft/raft_types.zig");

/// Node identifier (opaque u64; 0 is never a valid member).
pub const NodeID = u64;
/// Ring partition index (0..partitions-1).
pub const Partition = u32;

/// Upper bound on ring partitions: keeps `owners` (one id per partition)
/// and handoff plans bounded. riak_core defaults to 64; 4096 leaves ample
/// headroom without letting a typo allocate gigabytes.
/// Hard cap on ring partitions (bounds owners/handoff plans).
pub const max_partitions: u32 = 4096;
/// Default partition count (riak_core-ish).
pub const default_partitions: u32 = 64;
/// Default replica count N.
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

    /// Free staged owners/moves (no-op after commit).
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

    /// Free owners and down map.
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

    /// True iff `id` owns at least one partition.
    pub fn containsOwner(self: *const Ring, id: NodeID) bool {
        for (self.owners) |o| {
            if (o == id) return true;
        }
        return false;
    }

    /// Owner of partition `p` (Bounds-checked).
    pub fn owner(self: *const Ring, p: Partition) !NodeID {
        if (p >= self.partitions) return error.BadPartition;
        return self.owners[p];
    }

    /// Owner vnode for `key` (no allocation).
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

    /// True iff `id` is an owner and not marked down.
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

        /// Start a full-ring scan at `start`.
        pub fn init(partitions: u32, start: u32) Coverage {
            std.debug.assert(partitions > 0);
            std.debug.assert(start < partitions);
            return .{ .partitions = partitions, .cursor = start, .remaining = partitions };
        }

        /// Next partition in coverage order (null when done).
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

    /// Validate N/R/W (r+w>n required).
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

/// Per-namespace quorum overrides (riak bucket-properties idea, minus the
/// buckets): hot keys get strong settings, cold data cheaper ones. Lookup
/// is longest-prefix match, falling back to `default`. Prefixes are owned;
/// empty prefixes are rejected (that spelling is `default`).
pub const QuorumPolicy = struct {
    allocator: std.mem.Allocator,
    default: Quorum,
    overrides: std.ArrayList(QuorumOverride),

    /// One prefix override (prefix owned).
    pub const QuorumOverride = struct {
        prefix: []u8, // owned
        quorum: Quorum,
    };

    /// Empty policy with `default`.
    pub fn init(allocator: std.mem.Allocator, default: Quorum) QuorumPolicy {
        return .{ .allocator = allocator, .default = default, .overrides = .empty };
    }

    /// Free owned prefixes.
    pub fn deinit(self: *QuorumPolicy) void {
        for (self.overrides.items) |*o| self.allocator.free(o.prefix);
        self.overrides.deinit(self.allocator);
        self.* = undefined;
    }

    /// Set (or replace) the quorum for `prefix`. The `Quorum` value arrives
    /// pre-validated (`Quorum.init` is the only constructor), so this
    /// cannot install a weak setting by accident.
    pub fn set(self: *QuorumPolicy, prefix: []const u8, quorum: Quorum) !void {
        if (prefix.len == 0) return error.BadPrefix;
        for (self.overrides.items) |*o| {
            if (std.mem.eql(u8, o.prefix, prefix)) {
                o.quorum = quorum;
                return;
            }
        }
        const owned = try self.allocator.dupe(u8, prefix);
        errdefer self.allocator.free(owned);
        try self.overrides.append(self.allocator, .{ .prefix = owned, .quorum = quorum });
    }

    /// Longest-prefix match, else `default`. Ties cannot happen (exact
    /// prefix keys are unique in the list).
    pub fn forKey(self: *const QuorumPolicy, key: []const u8) Quorum {
        var best: ?Quorum = null;
        var best_len: usize = 0;
        for (self.overrides.items) |*o| {
            if (o.prefix.len > best_len and std.mem.startsWith(u8, key, o.prefix)) {
                best = o.quorum;
                best_len = o.prefix.len;
            }
        }
        return best orelse self.default;
    }
};

/// Fold over the whole ring in coverage order (map-reduce without the
/// framework): `f` sees every `(partition, owner)` exactly once, threading
/// an accumulator. The caller owns whatever the callback needs (e.g. a
/// map of owner -> store); this function only guarantees the visitation
/// contract. Errors abort the fold loudly with whatever prefix completed.
pub fn foldRing(
    comptime Ctx: type,
    ring: *const Ring,
    start: Partition,
    ctx: Ctx,
    f: *const fn (Ctx, Partition, NodeID) anyerror!Ctx,
) !Ctx {
    if (start >= ring.partitions) return error.BadPartition;
    var cov = Ring.Coverage.init(ring.partitions, start);
    var acc = ctx;
    while (cov.next()) |p| {
        acc = try f(acc, p, try ring.owner(p));
    }
    return acc;
}

/// Whole-ring fingerprint over a namespace: XOR of every partition digest.
/// A cheap inequality pre-check before the per-partition
/// `divergentPartitions` walk — equal fingerprints mean converged (up to
/// XOR's limits, documented on `partitionDigest`), different means repair.
pub fn ringFingerprint(
    store: kv_mod.KvStore,
    gpa: std.mem.Allocator,
    ring: *const Ring,
    prefix: []const u8,
) !u64 {
    var acc: u64 = 0;
    var p: Partition = 0;
    while (p < ring.partitions) : (p += 1) {
        acc ^= try partitionDigest(store, gpa, ring, p, prefix);
    }
    return acc;
}

/// Reserved control-key prefix (`0x00...`): Raft metadata, replication
/// applied-index/epoch keys. Placement covers every key, but migration
/// never moves control state — it is counted, never silently skipped.
fn isReserved(key: []const u8) bool {
    return key.len > 0 and key[0] == 0;
}

/// Counts for one handoff pass.
pub const HandoffStats = struct {
    scanned: usize = 0,
    collected: usize = 0,
    skipped_reserved: usize = 0,
};

/// Owned key set for one handoff destination: keys under `prefix` whose
/// current owner is `new_owner`. Collection copies out of the scan (the
/// scan shell is freed whole), so failure paths are trivially exact.
pub const HandoffBatch = struct {
    keys: []kv_mod.KV,
    stats: HandoffStats,

    /// Free owned keys.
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
    // Copy (never move) out of the scan: the scan shell owns every entry,
    // so ANY failure path frees the scan whole — no per-entry ownership
    // bookkeeping to get wrong. One memcpy per migrated key; handoff is
    // rare, correctness is not the place to save it.
    const all = try source.scan(gpa, prefix);
    defer {
        for (all) |*e| {
            gpa.free(e.key);
            gpa.free(e.value);
        }
        gpa.free(all);
    }
    var out: std.ArrayList(kv_mod.KV) = .empty;
    errdefer {
        kv_mod.freeKVs(gpa, out.items);
        out.deinit(gpa);
    }
    var stats = HandoffStats{ .scanned = all.len };
    for (all) |kv| {
        if (isReserved(kv.key)) {
            stats.skipped_reserved += 1;
            continue;
        }
        if (ring.ownerForKey(kv.key) != new_owner) continue;
        const k = try gpa.dupe(u8, kv.key);
        errdefer gpa.free(k);
        const v = try gpa.dupe(u8, kv.value);
        errdefer gpa.free(v);
        try out.append(gpa, .{ .key = k, .value = v });
        stats.collected += 1;
    }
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
    defer {
        for (all) |*e| {
            gpa.free(e.key);
            gpa.free(e.value);
        }
        gpa.free(all);
    }
    var out: std.ArrayList(kv_mod.KV) = .empty;
    errdefer {
        kv_mod.freeKVs(gpa, out.items);
        out.deinit(gpa);
    }
    var stats = HandoffStats{ .scanned = all.len };
    for (all) |kv| {
        if (isReserved(kv.key)) {
            stats.skipped_reserved += 1;
            continue;
        }
        if (partitionForKey(kv.key, ring.partitions) != partition) continue;
        const k = try gpa.dupe(u8, kv.key);
        errdefer gpa.free(k);
        const v = try gpa.dupe(u8, kv.value);
        errdefer gpa.free(v);
        try out.append(gpa, .{ .key = k, .value = v });
        stats.collected += 1;
    }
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

/// Per-page budget for streaming migration: at most `max_keys` collected
/// keys, and (when `max_bytes > 0`) at most that many key+value bytes.
/// `max_keys == 0` is a caller bug (`error.BadLimit`, like `scanPage`).
/// Budgets bound apply-batch size, pacing granularity, and resume points —
/// they ride on `scanPage`, whose transient-memory note applies here too.
pub const PageLimit = struct {
    max_keys: usize,
    max_bytes: usize = 0, // 0 = no byte cap

    /// Reject max_keys==0.
    pub fn validate(self: PageLimit) !void {
        if (self.max_keys == 0) return error.BadLimit;
    }
};

/// One streaming-migration page: a batch plus the resume cursor. `next`
/// is the last TAKEN key when the page took any (unexamined tail is
/// revisited next page), else the page end (a fully-filtered page is
/// skipped whole); null means the stream is exhausted. Either way the
/// cursor only moves forward, so pagination always terminates.
pub const PagedBatch = struct {
    batch: HandoffBatch,
    next: ?[]u8,

    /// Free batch and cursor.
    pub fn deinit(self: *PagedBatch, gpa: std.mem.Allocator) void {
        self.batch.deinit(gpa);
        if (self.next) |n| gpa.free(n);
        self.* = undefined;
    }
};

/// Collect one page of `new_owner`'s keys under `prefix`, resuming after
/// `start_after`. Same ownership/filter rules as `collectHandoffKeys`,
/// plus `PageLimit` caps. Unknown owners and empty limits fail loudly.
pub fn collectHandoffKeysPaged(
    gpa: std.mem.Allocator,
    source: kv_mod.KvStore,
    ring: *const Ring,
    new_owner: NodeID,
    prefix: []const u8,
    start_after: ?[]const u8,
    limit: PageLimit,
) !PagedBatch {
    if (!ring.containsOwner(new_owner)) return error.UnknownOwner;
    try limit.validate();
    var after: ?[]u8 = if (start_after) |s| try gpa.dupe(u8, s) else null;
    defer if (after) |x| gpa.free(x);
    var out: std.ArrayList(kv_mod.KV) = .empty;
    errdefer {
        kv_mod.freeKVs(gpa, out.items);
        out.deinit(gpa);
    }
    var stats = HandoffStats{};
    var bytes: usize = 0;
    var next: ?[]u8 = null;
    errdefer if (next) |x| gpa.free(x);
    // Cursor rule (correctness-critical): resume past the last TAKEN key
    // when this page took any, else past the page end. Resuming past the
    // last EXAMINED key would skip matching keys that a limit cut off
    // mid-page (found by the paged-migration test: 8 wanted, 3 moved).
    while (out.items.len < limit.max_keys and
        (limit.max_bytes == 0 or bytes < limit.max_bytes))
    {
        const page = try source.scanPage(gpa, prefix, after, @max(limit.max_keys, 64));
        if (page.len == 0) {
            gpa.free(page);
            break;
        }
        // The scan shell owns every entry; entries are COPIED out (never
        // moved), so this defer frees the page whole on every path and no
        // per-entry bookkeeping can go wrong.
        defer {
            for (page) |*e| {
                gpa.free(e.key);
                gpa.free(e.value);
            }
            gpa.free(page);
        }
        var took_any = false;
        var last_taken: ?[]const u8 = null;
        for (page) |kv| {
            if (isReserved(kv.key)) {
                stats.skipped_reserved += 1;
                continue;
            }
            if (ring.ownerForKey(kv.key) != new_owner) continue;
            if (out.items.len >= limit.max_keys or
                (limit.max_bytes > 0 and bytes >= limit.max_bytes))
            {
                break; // limit hit: unexamined tail is revisited next page
            }
            const k = try gpa.dupe(u8, kv.key);
            errdefer gpa.free(k);
            const v = try gpa.dupe(u8, kv.value);
            errdefer gpa.free(v);
            try out.append(gpa, .{ .key = k, .value = v });
            bytes += k.len + v.len;
            stats.collected += 1;
            took_any = true;
            last_taken = k; // owned by `out`; duped below before use
        }
        stats.scanned += page.len;
        const cursor_src = last_taken orelse page[page.len - 1].key;
        const new_after = try gpa.dupe(u8, cursor_src);
        if (after) |x| gpa.free(x);
        after = new_after;
        if (!took_any) continue; // whole page filtered: keep scanning
        if (out.items.len >= limit.max_keys or
            (limit.max_bytes > 0 and bytes >= limit.max_bytes))
        {
            next = try gpa.dupe(u8, after.?);
            break;
        }
    }
    return .{
        .batch = .{ .keys = try out.toOwnedSlice(gpa), .stats = stats },
        .next = next,
    };
}

/// Totals across a streaming migration (pages, keys, key+value bytes).
pub const MigrateStats = struct {
    pages: usize = 0,
    keys: usize = 0,
    bytes: usize = 0,
};

/// Migrate a whole namespace in bounded pages: per page, copy, verify,
/// then delete (the same safe order as the one-shot path, but resumable:
/// a crash between pages loses nothing — completed pages are verified
/// replicas, the cursor restarts from `start_after`). Returns when a page
/// reports exhaustion. Any verification failure aborts loudly with the
/// source intact for the failed page.
pub fn migrateHandoffPaged(
    dest: kv_mod.KvStore,
    source: kv_mod.KvStore,
    gpa: std.mem.Allocator,
    ring: *const Ring,
    new_owner: NodeID,
    prefix: []const u8,
    limit: PageLimit,
) !MigrateStats {
    var stats = MigrateStats{};
    var after: ?[]u8 = null;
    defer if (after) |x| gpa.free(x);
    while (true) {
        var page = try collectHandoffKeysPaged(gpa, source, ring, new_owner, prefix, after, limit);
        defer page.deinit(gpa);
        for (page.batch.keys) |*kv| stats.bytes += kv.key.len + kv.value.len;
        stats.keys += page.batch.keys.len;
        stats.pages += 1;
        try applyHandoffKeys(dest, gpa, &page.batch);
        try verifyHandoffKeys(dest, gpa, &page.batch);
        try deleteHandoffKeys(source, gpa, &page.batch);
        if (page.next) |n| {
            if (after) |x| gpa.free(x);
            after = try gpa.dupe(u8, n);
        } else break;
    }
    return stats;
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

test "quorum policy matches longest prefix, else default" {
    const gpa = std.testing.allocator;
    var pol = QuorumPolicy.init(gpa, try Quorum.init(3, 2, 2));
    defer pol.deinit();
    try std.testing.expectEqual(@as(u8, 2), pol.forKey("cold/k").r);
    try pol.set("hot/", try Quorum.init(5, 3, 3));
    try pol.set("hot/vip/", try Quorum.init(5, 4, 4));
    try std.testing.expectEqual(@as(u8, 3), pol.forKey("hot/k").w);
    try std.testing.expectEqual(@as(u8, 4), pol.forKey("hot/vip/k").r);
    try std.testing.expectEqual(@as(u8, 2), pol.forKey("cold/k").w);
    // Replace, don't duplicate.
    try pol.set("hot/", try Quorum.init(3, 2, 2));
    try std.testing.expectEqual(@as(u8, 2), pol.forKey("hot/k").w);
    try std.testing.expectEqual(@as(usize, 2), pol.overrides.items.len);
    try std.testing.expectError(error.BadPrefix, pol.set("", try Quorum.init(3, 2, 2)));
}

test "foldRing visits every partition once; fingerprint agrees iff converged" {
    const gpa = std.testing.allocator;
    var ring = try Ring.build(gpa, 8, &[_]NodeID{ 1, 2 });
    defer ring.deinit();
    const Ctx = struct {
        count: usize,
        owners_ok: bool,
    };
    const visit = struct {
        fn f(ctx: Ctx, p: Partition, o: NodeID) anyerror!Ctx {
            return .{
                .count = ctx.count + 1,
                .owners_ok = ctx.owners_ok and (o == 1 or o == 2) and p < 8,
            };
        }
    }.f;
    const done = try foldRing(Ctx, &ring, 3, .{ .count = 0, .owners_ok = true }, &visit);
    try std.testing.expectEqual(@as(usize, 8), done.count);
    try std.testing.expect(done.owners_ok);
    try std.testing.expectError(error.BadPartition, foldRing(Ctx, &ring, 8, .{ .count = 0, .owners_ok = true }, &visit));
    var ma = kv_mod.MemStore.init(gpa);
    defer ma.deinit();
    var mb = kv_mod.MemStore.init(gpa);
    defer mb.deinit();
    const a = ma.store();
    const b = mb.store();
    try a.put("u/k1", "v1");
    try b.put("u/k1", "v1");
    try std.testing.expectEqual(try ringFingerprint(a, gpa, &ring, "u/"), try ringFingerprint(b, gpa, &ring, "u/"));
    try b.put("u/k1", "evil");
    try std.testing.expect(try ringFingerprint(a, gpa, &ring, "u/") != try ringFingerprint(b, gpa, &ring, "u/"));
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

test "paged migration moves a namespace in bounded chunks with resume" {
    const gpa = std.testing.allocator;
    var ring = try Ring.build(gpa, 8, &[_]NodeID{ 1, 2, 3 });
    defer ring.deinit();
    var src_mem = kv_mod.MemStore.init(gpa);
    defer src_mem.deinit();
    var dst_mem = kv_mod.MemStore.init(gpa);
    defer dst_mem.deinit();
    const src = src_mem.store();
    const dst = dst_mem.store();
    var i: usize = 0;
    while (i < 20) : (i += 1) {
        var kb: [16]u8 = undefined;
        const k = try std.fmt.bufPrint(&kb, "u/k{d:0>2}", .{i});
        var vb: [16]u8 = undefined;
        const v = try std.fmt.bufPrint(&vb, "v{d:0>2}", .{i});
        try src.put(k, v);
    }
    // One manual page first: bounded take plus a resume cursor.
    var first = try collectHandoffKeysPaged(gpa, src, &ring, 2, "u/", null, .{ .max_keys = 3 });
    defer first.deinit(gpa);
    try std.testing.expect(first.batch.keys.len <= 3);
    try std.testing.expect(first.next != null); // more keys remain
    for (first.batch.keys) |*kv| {
        try std.testing.expectEqual(@as(NodeID, 2), ring.ownerForKey(kv.key));
    }
    // Full driver run from scratch: every key owned by 2 moves exactly
    // once, in bounded pages, and the source keeps nothing of 2's.
    const stats = try migrateHandoffPaged(dst, src, gpa, &ring, 2, "u/", .{ .max_keys = 3 });
    try std.testing.expect(stats.pages >= 1);
    var want: usize = 0;
    var j: usize = 0;
    while (j < 20) : (j += 1) {
        var kb: [16]u8 = undefined;
        const k = try std.fmt.bufPrint(&kb, "u/k{d:0>2}", .{j});
        if (ring.ownerForKey(k) == 2) want += 1;
    }
    try std.testing.expectEqual(want, stats.keys);
    try std.testing.expect(want > 0);
    const rest = try src.scan(gpa, "u/");
    defer kv_mod.freeKVs(gpa, rest);
    for (rest) |*kv| {
        try std.testing.expect(ring.ownerForKey(kv.key) != 2);
    }
    // Hostile limits fail loudly.
    try std.testing.expectError(error.BadLimit, collectHandoffKeysPaged(gpa, src, &ring, 2, "u/", null, .{ .max_keys = 0 }));
    try std.testing.expectError(error.UnknownOwner, collectHandoffKeysPaged(gpa, src, &ring, 9, "u/", null, .{ .max_keys = 3 }));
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
