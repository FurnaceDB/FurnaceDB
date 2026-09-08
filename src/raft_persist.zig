//! Raft durable state on top of pebble-zig (toydb `raft/log.rs` storage half).
//!
//! Layout under the reserved `\x00__raft__/` prefix (never collides with
//! printable user keys):
//! * `hs`           term u64LE + voted flag u8 + voted_for u64LE
//! * `commit`       index u64LE + term u64LE
//! * `log/<20-digit index>`  term u64LE + command bytes (empty = noop)
//! * `snap`         last_index u64LE + last_term u64LE + len u64LE + data
//! The state machine's applied index and user data live alongside it but are
//! managed by `store.zig`, not here.

const std = @import("std");
const types = @import("raft_types.zig");
const db_mod = @import("db.zig");

pub const Term = types.Term;
pub const Index = types.Index;
pub const Entry = types.Entry;

/// Reserved key prefix isolating Raft internals from user data.
pub const prefix = "\x00__raft__/";

/// Snapshot metadata + opaque state bytes (all owned).
pub const Snapshot = struct {
    last_index: Index,
    last_term: Term,
    data: []u8,

    pub fn deinit(self: *Snapshot, allocator: std.mem.Allocator) void {
        allocator.free(self.data);
        self.* = undefined;
    }
};

/// Hard state: current term plus this term's vote.
pub const HardState = struct {
    term: Term = 0,
    voted_for: ?types.NodeID = null,
};

fn metaKey(gpa: std.mem.Allocator, name: []const u8) ![]u8 {
    var out: std.ArrayList(u8) = .empty;
    errdefer out.deinit(gpa);
    try out.appendSlice(gpa, prefix);
    try out.appendSlice(gpa, name);
    return out.toOwnedSlice(gpa);
}

fn logKey(gpa: std.mem.Allocator, index: Index) ![]u8 {
    var buf: [64]u8 = undefined;
    const name = try std.fmt.bufPrint(&buf, "log/{d:0>20}", .{index});
    var out: std.ArrayList(u8) = .empty;
    errdefer out.deinit(gpa);
    try out.appendSlice(gpa, prefix);
    try out.appendSlice(gpa, name);
    return out.toOwnedSlice(gpa);
}

fn parseLogIndex(key: []const u8) ?Index {
    const tail = "log/";
    if (!std.mem.startsWith(u8, key, prefix)) return null;
    const rest = key[prefix.len..];
    if (!std.mem.startsWith(u8, rest, tail)) return null;
    const digits = rest[tail.len..];
    if (digits.len != 20) return null;
    return std.fmt.parseInt(Index, digits, 10) catch null;
}

/// Persist term + vote (always synced, mirroring toydb's unconditional flush).
pub fn saveHardState(db: *db_mod.DB, term: Term, voted_for: ?types.NodeID) !void {
    const gpa = db.allocator;
    const k = try metaKey(gpa, "hs");
    defer gpa.free(k);
    var v: [17]u8 = undefined;
    std.mem.writeInt(u64, v[0..8], term, .little);
    if (voted_for) |id| {
        v[8] = 1;
        std.mem.writeInt(u64, v[9..17], id, .little);
    } else {
        v[8] = 0;
        std.mem.writeInt(u64, v[9..17], 0, .little);
    }
    try db.set(k, &v);
}

/// Load hard state; absent keys read as a fresh `{0, null}`.
pub fn loadHardState(db: *db_mod.DB) !HardState {
    const gpa = db.allocator;
    const k = try metaKey(gpa, "hs");
    defer gpa.free(k);
    const v = (try db.get(k)) orelse return .{};
    defer gpa.free(v);
    if (v.len != 17) return error.Corruption;
    const voted = v[8] == 1;
    return .{
        .term = std.mem.readInt(u64, v[0..8], .little),
        .voted_for = if (voted) std.mem.readInt(u64, v[9..17], .little) else null,
    };
}

/// Persist one log entry (term + command; empty command = noop).
pub fn writeLogEntry(db: *db_mod.DB, entry: *const Entry) !void {
    const gpa = db.allocator;
    const k = try logKey(gpa, entry.index);
    defer gpa.free(k);
    var buf: std.ArrayList(u8) = .empty;
    defer buf.deinit(gpa);
    var tb: [8]u8 = undefined;
    std.mem.writeInt(u64, &tb, entry.term, .little);
    try buf.appendSlice(gpa, &tb);
    if (entry.command) |c| try buf.appendSlice(gpa, c);
    try db.set(k, buf.items);
}

/// Atomically persist a contiguous entry range.
pub fn writeLogEntries(db: *db_mod.DB, entries: []const Entry) !void {
    if (entries.len == 0) return;
    var b = db.newBatch();
    defer b.deinit();
    for (entries) |*e| {
        const k = try logKey(db.allocator, e.index);
        defer db.allocator.free(k);
        var buf: std.ArrayList(u8) = .empty;
        defer buf.deinit(db.allocator);
        var tb: [8]u8 = undefined;
        std.mem.writeInt(u64, &tb, e.term, .little);
        try buf.appendSlice(db.allocator, &tb);
        if (e.command) |c| try buf.appendSlice(db.allocator, c);
        try b.set(k, buf.items);
    }
    try db.apply(&b);
}

/// Delete persisted log entries in [from_incl, to_incl] (no-op if empty).
pub fn deleteLogRange(db: *db_mod.DB, from_incl: Index, to_incl: Index) !void {
    if (to_incl < from_incl) return;
    const gpa = db.allocator;
    const log_prefix = try metaKey(gpa, "log/");
    defer gpa.free(log_prefix);
    var it = try db.newIter(.{ .prefix = log_prefix });
    defer it.deinit();
    var b = db.newBatch();
    defer b.deinit();
    var any = false;
    it.seekToFirst();
    while (it.valid()) : (it.next()) {
        if (parseLogIndex(it.key())) |idx| {
            if (idx >= from_incl and idx <= to_incl) {
                try b.delete(it.key());
                any = true;
            }
        }
    }
    if (any) try db.apply(&b);
}

/// Load persisted entries with index >= `from`, in ascending order.
pub fn loadLogEntries(db: *db_mod.DB, allocator: std.mem.Allocator, from: Index) !std.ArrayList(Entry) {
    var out: std.ArrayList(Entry) = .empty;
    errdefer {
        for (out.items) |*e| e.deinit(allocator);
        out.deinit(allocator);
    }
    const log_prefix = try metaKey(allocator, "log/");
    defer allocator.free(log_prefix);
    var it = try db.newIter(.{ .prefix = log_prefix });
    defer it.deinit();
    it.seekToFirst();
    while (it.valid()) : (it.next()) {
        const idx = parseLogIndex(it.key()) orelse continue;
        if (idx < from) continue;
        const raw = it.value();
        if (raw.len < 8) return error.Corruption;
        const term = std.mem.readInt(u64, raw[0..8], .little);
        const cmd = if (raw.len > 8) try allocator.dupe(u8, raw[8..]) else null;
        errdefer if (cmd) |c| allocator.free(c);
        try out.append(allocator, .{ .index = idx, .term = term, .command = cmd });
    }
    return out;
}

/// Highest persisted log index (0 when the log is empty).
pub fn loadLastIndex(db: *db_mod.DB) !Index {
    const gpa = db.allocator;
    const log_prefix = try metaKey(gpa, "log/");
    defer gpa.free(log_prefix);
    var it = try db.newIter(.{ .prefix = log_prefix });
    defer it.deinit();
    it.seekToLast();
    if (!it.valid()) return 0;
    return parseLogIndex(it.key()) orelse 0;
}

/// Persist the commit index + term (best-effort durable; recoverable via quorum).
pub fn saveCommit(db: *db_mod.DB, index: Index, term: Term) !void {
    const gpa = db.allocator;
    const k = try metaKey(gpa, "commit");
    defer gpa.free(k);
    var v: [16]u8 = undefined;
    std.mem.writeInt(u64, v[0..8], index, .little);
    std.mem.writeInt(u64, v[8..16], term, .little);
    try db.set(k, &v);
}

/// Load the commit point; absent reads as zero.
pub fn loadCommit(db: *db_mod.DB) !struct { index: Index, term: Term } {
    const gpa = db.allocator;
    const k = try metaKey(gpa, "commit");
    defer gpa.free(k);
    const v = (try db.get(k)) orelse return .{ .index = 0, .term = 0 };
    defer gpa.free(v);
    if (v.len != 16) return error.Corruption;
    return .{
        .index = std.mem.readInt(u64, v[0..8], .little),
        .term = std.mem.readInt(u64, v[8..16], .little),
    };
}

/// Persist a snapshot (overwrites any previous one).
pub fn saveSnapshot(db: *db_mod.DB, snap: *const Snapshot) !void {
    const gpa = db.allocator;
    const k = try metaKey(gpa, "snap");
    defer gpa.free(k);
    var buf: std.ArrayList(u8) = .empty;
    defer buf.deinit(gpa);
    var hb: [24]u8 = undefined;
    std.mem.writeInt(u64, hb[0..8], snap.last_index, .little);
    std.mem.writeInt(u64, hb[8..16], snap.last_term, .little);
    std.mem.writeInt(u64, hb[16..24], @as(u64, snap.data.len), .little);
    try buf.appendSlice(gpa, &hb);
    try buf.appendSlice(gpa, snap.data);
    try db.set(k, buf.items);
}

/// Load the snapshot, or null when none was taken.
pub fn loadSnapshot(db: *db_mod.DB, allocator: std.mem.Allocator) !?Snapshot {
    const gpa = allocator;
    const k = try metaKey(gpa, "snap");
    defer gpa.free(k);
    const v = (try db.get(k)) orelse return null;
    defer gpa.free(v);
    if (v.len < 24) return error.Corruption;
    const len: usize = @intCast(std.mem.readInt(u64, v[16..24], .little));
    if (v.len != 24 + len) return error.Corruption;
    return .{
        .last_index = std.mem.readInt(u64, v[0..8], .little),
        .last_term = std.mem.readInt(u64, v[8..16], .little),
        .data = try gpa.dupe(u8, v[24..]),
    };
}

test "hard state roundtrip" {
    const gpa = std.testing.allocator;
    const io = std.testing.io;
    const dir = std.Io.Dir.cwd();
    const dirname = "test-raft-persist-hs-001";
    dir.deleteTree(io, dirname) catch {};
    try dir.createDirPath(io, dirname);
    defer dir.deleteTree(io, dirname) catch {};
    var database = try db_mod.DB.open(gpa, io, dirname, db_mod.Options.forTests());
    defer database.close();
    try std.testing.expectEqualDeep(HardState{}, try loadHardState(database));
    try saveHardState(database, 7, 3);
    try std.testing.expectEqualDeep(HardState{ .term = 7, .voted_for = 3 }, try loadHardState(database));
    try saveHardState(database, 8, null);
    try std.testing.expectEqualDeep(HardState{ .term = 8, .voted_for = null }, try loadHardState(database));
}

test "log entries roundtrip with truncation" {
    const gpa = std.testing.allocator;
    const io = std.testing.io;
    const dir = std.Io.Dir.cwd();
    const dirname = "test-raft-persist-log-001";
    dir.deleteTree(io, dirname) catch {};
    try dir.createDirPath(io, dirname);
    defer dir.deleteTree(io, dirname) catch {};
    var database = try db_mod.DB.open(gpa, io, dirname, db_mod.Options.forTests());
    defer database.close();
    var e1 = Entry{ .index = 1, .term = 1, .command = try gpa.dupe(u8, "a") };
    defer e1.deinit(gpa);
    var e2 = Entry{ .index = 2, .term = 1, .command = null };
    defer e2.deinit(gpa);
    var e3 = Entry{ .index = 3, .term = 2, .command = try gpa.dupe(u8, "b") };
    defer e3.deinit(gpa);
    try writeLogEntries(database, &[_]Entry{ e1, e2, e3 });
    try std.testing.expectEqual(@as(Index, 3), try loadLastIndex(database));
    var loaded = try loadLogEntries(database, gpa, 2);
    defer {
        for (loaded.items) |*e| e.deinit(gpa);
        loaded.deinit(gpa);
    }
    try std.testing.expectEqual(@as(usize, 2), loaded.items.len);
    try std.testing.expect(loaded.items[0].command == null);
    try std.testing.expectEqualStrings("b", loaded.items[1].command.?);
    try deleteLogRange(database, 3, 3);
    try std.testing.expectEqual(@as(Index, 2), try loadLastIndex(database));
    try saveCommit(database, 2, 1);
    const c = try loadCommit(database);
    try std.testing.expectEqual(@as(Index, 2), c.index);
    var snap = Snapshot{ .last_index = 2, .last_term = 1, .data = try gpa.dupe(u8, "snapdata") };
    defer snap.deinit(gpa);
    try saveSnapshot(database, &snap);
    var loaded_snap = (try loadSnapshot(database, gpa)).?;
    defer loaded_snap.deinit(gpa);
    try std.testing.expectEqualStrings("snapdata", loaded_snap.data);
}
