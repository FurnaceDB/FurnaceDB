//! Shared substrate for non-Raft replication protocols (chain replication,
//! synchronous primary-backup): an in-memory op journal, a per-node applied
//! index persisted atomically with each op, and the protocol registry.
//!
//! Why shared: both protocols need (a) totally-ordered ops, (b) per-node
//! in-order replay for catch-up, (c) crash-safe applied positions. One
//! implementation, two users — the same "second implementation" discipline
//! as the merger applies: the journal is the single source of truth, the
//! DBs are derived state.
//!
//! Failure model: fail-stop only (kill = process gone, disk intact).
//! Network partitions need fencing (epochs/terms); Raft (`raft_*`) owns
//! that problem — these protocols assume a stable membership view and say
//! so loudly in their docs.

const std = @import("std");
const db_mod = @import("db.zig");
const util = @import("util.zig");

pub const NodeID = u64;
pub const Seq = u64;

/// Replicated operation kind.
pub const OpKind = enum(u8) {
    set = 1,
    del = 2,
};

/// One totally-ordered op. `seq` starts at 1 per cluster; `value` is empty
/// for deletes. All slices owned.
pub const Op = struct {
    seq: Seq,
    kind: OpKind,
    key: []u8,
    value: []u8, // empty for del

    pub fn deinit(self: *Op, gpa: std.mem.Allocator) void {
        gpa.free(self.key);
        gpa.free(self.value);
        self.* = undefined;
    }
};

/// In-memory totally-ordered op journal (the source of truth for replay).
/// Bounded by test sizes; production would truncate via checkpoint (the
/// same role Raft snapshots play). Never truncate silently: `truncate`
/// is explicit and asserts the prefix is durable elsewhere.
pub const Journal = struct {
    allocator: std.mem.Allocator,
    ops: std.ArrayList(Op), // ops[i].seq == i + 1

    pub fn init(allocator: std.mem.Allocator) Journal {
        return .{ .allocator = allocator, .ops = .empty };
    }

    pub fn deinit(self: *Journal) void {
        for (self.ops.items) |*o| o.deinit(self.allocator);
        self.ops.deinit(self.allocator);
        self.* = undefined;
    }

    /// Highest assigned seq (0 when empty).
    pub fn lastSeq(self: *const Journal) Seq {
        return @intCast(self.ops.items.len);
    }

    /// Append a set op, assigning the next seq. Returns the stored op.
    pub fn appendSet(self: *Journal, key: []const u8, value: []const u8) !*const Op {
        const seq: Seq = @intCast(self.ops.items.len + 1);
        const o: Op = .{
            .seq = seq,
            .kind = .set,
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

    /// Append a delete op, assigning the next seq.
    pub fn appendDel(self: *Journal, key: []const u8) !*const Op {
        const seq: Seq = @intCast(self.ops.items.len + 1);
        const o: Op = .{
            .seq = seq,
            .kind = .del,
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

    /// Borrowed op by seq (1-based), or null when beyond the tail.
    pub fn get(self: *const Journal, seq: Seq) ?*const Op {
        if (seq == 0 or seq > self.ops.items.len) return null;
        return &self.ops.items[seq - 1];
    }
};

/// Reserved applied-index key prefix (never valid user data).
pub const applied_prefix: []const u8 = "\x00__repl__/";

fn appliedKey(gpa: std.mem.Allocator) ![]u8 {
    var out: std.ArrayList(u8) = .empty;
    errdefer out.deinit(gpa);
    try out.appendSlice(gpa, applied_prefix);
    try out.appendSlice(gpa, "applied");
    return out.toOwnedSlice(gpa);
}

/// Applied seq persisted in `db` (0 when never applied).
pub fn readApplied(db: *db_mod.DB, gpa: std.mem.Allocator) !Seq {
    const k = try appliedKey(gpa);
    defer gpa.free(k);
    const v = try db.get(k);
    defer if (v) |x| gpa.free(x);
    const val = v orelse return 0;
    if (val.len != 8) return error.Corruption;
    return std.mem.readInt(u64, val[0..8], .little);
}

/// Apply one op to `db` iff it is exactly the next expected seq, bumping
/// the persisted applied index atomically in the same batch (the same
/// pattern `FurnaceStateMachine.applyEntry` uses). Out-of-order apply is a
/// protocol bug: rejected loudly, never silently reordered.
pub fn applyOp(db: *db_mod.DB, op: *const Op, gpa: std.mem.Allocator) !void {
    const cur = try readApplied(db, gpa);
    if (op.seq != cur + 1) return error.OutOfOrder;
    var b = db.newBatch();
    defer b.deinit();
    switch (op.kind) {
        .set => try b.set(op.key, op.value),
        .del => try b.delete(op.key),
    }
    const ak = try appliedKey(gpa);
    defer gpa.free(ak);
    var ab: [8]u8 = undefined;
    std.mem.writeInt(u64, &ab, op.seq, .little);
    try b.set(ak, &ab);
    try db.apply(&b);
}

/// Replay journal suffix `(from_seq, last_seq]` onto `db` in order.
/// Idempotent per op only when applied positions are honored: always pass
/// the node's real `readApplied`, never 0 on a used DB (that would replay
/// the prefix and — while convergent for sets — resurrect deleted keys
/// out of order... actually in-order full replay converges too, but wastes
/// work and hides position bugs; the strict `applyOp` check catches them).
pub fn replay(db: *db_mod.DB, journal: *const Journal, from_seq: Seq, gpa: std.mem.Allocator) !void {
    var s = from_seq + 1;
    while (journal.get(s)) |op| : (s += 1) {
        try applyOp(db, op, gpa);
    }
}

/// Local point read skipping reserved keys (owned value or null).
pub fn readLocal(db: *db_mod.DB, key: []const u8) !?[]u8 {
    if (std.mem.startsWith(u8, key, applied_prefix)) return null;
    return db.get(key);
}

/// Replication protocol selector (stringly-typed like `merger_name` /
/// `comparer_name`: unknown names fail open to `.raft`).
pub const Protocol = enum {
    raft,
    chain,
    primary_backup,

    pub fn name(self: Protocol) []const u8 {
        return switch (self) {
            .raft => "repl.Raft",
            .chain => "repl.ChainReplication",
            .primary_backup => "repl.PrimaryBackup",
        };
    }

    pub fn parse(s: []const u8) Protocol {
        if (std.mem.eql(u8, s, "repl.ChainReplication")) return .chain;
        if (std.mem.eql(u8, s, "repl.PrimaryBackup")) return .primary_backup;
        return .raft;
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
    const gpa = std.testing.allocator;
    const io = std.testing.io;
    const dir = std.Io.Dir.cwd();
    const dirname = "test-replcore-apply-001";
    dir.deleteTree(io, dirname) catch {};
    try dir.createDirPath(io, dirname);
    defer dir.deleteTree(io, dirname) catch {};
    var db = try db_mod.DB.open(gpa, io, dirname, db_mod.Options.forTests());
    defer db.close();
    var j = Journal.init(gpa);
    defer j.deinit();
    const a = try j.appendSet("k", "v1");
    const b = try j.appendSet("k", "v2");
    // Skipping ahead is rejected, never reordered.
    try std.testing.expectError(error.OutOfOrder, applyOp(db, b, gpa));
    try applyOp(db, a, gpa);
    try std.testing.expectEqual(@as(Seq, 1), try readApplied(db, gpa));
    // Re-applying the same op is rejected (no silent double-apply).
    try std.testing.expectError(error.OutOfOrder, applyOp(db, a, gpa));
    try applyOp(db, b, gpa);
    const v = (try readLocal(db, "k")).?;
    defer gpa.free(v);
    try std.testing.expectEqualStrings("v2", v);
    // Reserved keys are invisible to reads.
    try std.testing.expect(try readLocal(db, "\x00__repl__/applied") == null);
}

test "replay converges a fresh db to the journal" {
    const gpa = std.testing.allocator;
    const io = std.testing.io;
    const dir = std.Io.Dir.cwd();
    const dirname = "test-replcore-replay-001";
    dir.deleteTree(io, dirname) catch {};
    try dir.createDirPath(io, dirname);
    defer dir.deleteTree(io, dirname) catch {};
    var db = try db_mod.DB.open(gpa, io, dirname, db_mod.Options.forTests());
    defer db.close();
    var j = Journal.init(gpa);
    defer j.deinit();
    _ = try j.appendSet("a", "1");
    _ = try j.appendSet("b", "2");
    _ = try j.appendDel("a");
    try replay(db, &j, 0, gpa);
    try std.testing.expect(try readLocal(db, "a") == null);
    const v = (try readLocal(db, "b")).?;
    defer gpa.free(v);
    try std.testing.expectEqualStrings("2", v);
    try std.testing.expectEqual(@as(Seq, 3), try readApplied(db, gpa));
    // Replaying the suffix from the real position is a no-op.
    try replay(db, &j, 3, gpa);
    try std.testing.expectEqual(@as(Seq, 3), try readApplied(db, gpa));
}

test "protocol parse fails open to raft" {
    try std.testing.expectEqual(Protocol.raft, Protocol.parse("repl.Raft"));
    try std.testing.expectEqual(Protocol.chain, Protocol.parse("repl.ChainReplication"));
    try std.testing.expectEqual(Protocol.primary_backup, Protocol.parse("repl.PrimaryBackup"));
    try std.testing.expectEqual(Protocol.raft, Protocol.parse("bogus"));
    try std.testing.expectEqualStrings("repl.ChainReplication", Protocol.chain.name());
}
