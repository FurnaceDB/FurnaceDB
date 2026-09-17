//! Raft durable state on top of furnacedb (toydb `raft/log.rs` storage half).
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
const kv_mod = @import("../kv/kv.zig");

const KvStore = kv_mod.KvStore;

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
pub fn saveHardState(store: KvStore, gpa: std.mem.Allocator, term: Term, voted_for: ?types.NodeID) !void {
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
    try store.put(k, &v);
}

/// Load hard state; absent keys read as a fresh `{0, null}`.
pub fn loadHardState(store: KvStore, gpa: std.mem.Allocator) !HardState {
    const k = try metaKey(gpa, "hs");
    defer gpa.free(k);
    const v = (try store.get(gpa, k)) orelse return .{};
    defer gpa.free(v);
    if (v.len != 17) return error.Corruption;
    const voted = v[8] == 1;
    return .{
        .term = std.mem.readInt(u64, v[0..8], .little),
        .voted_for = if (voted) std.mem.readInt(u64, v[9..17], .little) else null,
    };
}

/// Persist one log entry (term + command; empty command = noop).
pub fn writeLogEntry(store: KvStore, gpa: std.mem.Allocator, entry: *const Entry) !void {
    const k = try logKey(gpa, entry.index);
    defer gpa.free(k);
    var buf: std.ArrayList(u8) = .empty;
    defer buf.deinit(gpa);
    var tb: [8]u8 = undefined;
    std.mem.writeInt(u64, &tb, entry.term, .little);
    try buf.appendSlice(gpa, &tb);
    if (entry.command) |c| try buf.appendSlice(gpa, c);
    try store.put(k, buf.items);
}

/// Atomically persist a contiguous entry range.
pub fn writeLogEntries(store: KvStore, gpa: std.mem.Allocator, entries: []const Entry) !void {
    if (entries.len == 0) return;
    // Borrowed slices: keys/bufs are owned temps freed after the atomic apply.
    var writes: std.ArrayList(kv_mod.Write) = .empty;
    defer writes.deinit(gpa);
    var keys: std.ArrayList([]u8) = .empty;
    defer {
        for (keys.items) |k| gpa.free(k);
        keys.deinit(gpa);
    }
    var vals: std.ArrayList([]u8) = .empty;
    defer {
        for (vals.items) |buf| gpa.free(buf);
        vals.deinit(gpa);
    }
    for (entries) |*e| {
        const k = try logKey(gpa, e.index);
        errdefer gpa.free(k);
        try keys.append(gpa, k);
        var buf: std.ArrayList(u8) = .empty;
        errdefer buf.deinit(gpa);
        var tb: [8]u8 = undefined;
        std.mem.writeInt(u64, &tb, e.term, .little);
        try buf.appendSlice(gpa, &tb);
        if (e.command) |c| try buf.appendSlice(gpa, c);
        try vals.append(gpa, try buf.toOwnedSlice(gpa));
        try writes.append(gpa, .{ .key = k, .value = vals.items[vals.items.len - 1] });
    }
    try store.apply(writes.items);
}

/// Delete persisted log entries in [from_incl, to_incl] (no-op if empty).
pub fn deleteLogRange(store: KvStore, gpa: std.mem.Allocator, from_incl: Index, to_incl: Index) !void {
    if (to_incl < from_incl) return;
    const log_prefix = try metaKey(gpa, "log/");
    defer gpa.free(log_prefix);
    const kvs = try store.scan(gpa, log_prefix);
    defer kv_mod.freeKVs(gpa, kvs);
    var writes: std.ArrayList(kv_mod.Write) = .empty;
    defer writes.deinit(gpa);
    for (kvs) |*kv| {
        // Strict: this prefix is our own namespace, so an unparseable key
        // can only mean corruption — skipping it would silently diverge the
        // log (delete the wrong range, load a shifted suffix).
        const idx = parseLogIndex(kv.key) orelse return error.Corruption;
        if (idx >= from_incl and idx <= to_incl) {
            try writes.append(gpa, .{ .key = kv.key, .value = null });
        }
    }
    if (writes.items.len > 0) try store.apply(writes.items);
}

/// Load persisted entries with index >= `from`, in ascending order
/// (`scan` already returns ascending order).
pub fn loadLogEntries(store: KvStore, allocator: std.mem.Allocator, from: Index) !std.ArrayList(Entry) {
    var out: std.ArrayList(Entry) = .empty;
    errdefer {
        for (out.items) |*e| e.deinit(allocator);
        out.deinit(allocator);
    }
    const log_prefix = try metaKey(allocator, "log/");
    defer allocator.free(log_prefix);
    const kvs = try store.scan(allocator, log_prefix);
    defer kv_mod.freeKVs(allocator, kvs);
    for (kvs) |*kv| {
        const idx = parseLogIndex(kv.key) orelse return error.Corruption;
        if (idx < from) continue;
        const raw = kv.value;
        if (raw.len < 8) return error.Corruption;
        const term = std.mem.readInt(u64, raw[0..8], .little);
        const cmd = if (raw.len > 8) try allocator.dupe(u8, raw[8..]) else null;
        errdefer if (cmd) |c| allocator.free(c);
        try out.append(allocator, .{ .index = idx, .term = term, .command = cmd });
    }
    return out;
}

/// Highest persisted log index (0 when the log is empty).
/// Linear scan over the log prefix: Raft metadata is small (bounded log +
/// snapshots truncate it), so this stays cheap; the DB adapter could
/// seekToLast in O(log n), but the interface keeps one ascending-scan
/// primitive so fakes stay trivially correct.
pub fn loadLastIndex(store: KvStore, gpa: std.mem.Allocator) !Index {
    const log_prefix = try metaKey(gpa, "log/");
    defer gpa.free(log_prefix);
    const kvs = try store.scan(gpa, log_prefix);
    defer kv_mod.freeKVs(gpa, kvs);
    if (kvs.len == 0) return 0;
    return parseLogIndex(kvs[kvs.len - 1].key) orelse return error.Corruption;
}

/// Persist the commit index + term (best-effort durable; recoverable via quorum).
pub fn saveCommit(store: KvStore, gpa: std.mem.Allocator, index: Index, term: Term) !void {
    const k = try metaKey(gpa, "commit");
    defer gpa.free(k);
    var v: [16]u8 = undefined;
    std.mem.writeInt(u64, v[0..8], index, .little);
    std.mem.writeInt(u64, v[8..16], term, .little);
    try store.put(k, &v);
}

/// Load the commit point; absent reads as zero.
pub fn loadCommit(store: KvStore, gpa: std.mem.Allocator) !struct { index: Index, term: Term } {
    const k = try metaKey(gpa, "commit");
    defer gpa.free(k);
    const v = (try store.get(gpa, k)) orelse return .{ .index = 0, .term = 0 };
    defer gpa.free(v);
    if (v.len != 16) return error.Corruption;
    return .{
        .index = std.mem.readInt(u64, v[0..8], .little),
        .term = std.mem.readInt(u64, v[8..16], .little),
    };
}

/// Persist a snapshot (overwrites any previous one).
pub fn saveSnapshot(store: KvStore, gpa: std.mem.Allocator, snap: *const Snapshot) !void {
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
    try store.put(k, buf.items);
}

/// Load the snapshot, or null when none was taken.
pub fn loadSnapshot(store: KvStore, allocator: std.mem.Allocator) !?Snapshot {
    const gpa = allocator;
    const k = try metaKey(gpa, "snap");
    defer gpa.free(k);
    const v = (try store.get(gpa, k)) orelse return null;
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
    // Memory fake: persistence logic needs no disk (the DB adapter path is
    // covered in kv.zig; cluster tests cover the integrated stack).
    const gpa = std.testing.allocator;
    var mem = kv_mod.MemStore.init(gpa);
    defer mem.deinit();
    const store = mem.store();
    try std.testing.expectEqualDeep(HardState{}, try loadHardState(store, gpa));
    try saveHardState(store, gpa, 7, 3);
    try std.testing.expectEqualDeep(HardState{ .term = 7, .voted_for = 3 }, try loadHardState(store, gpa));
    try saveHardState(store, gpa, 8, null);
    try std.testing.expectEqualDeep(HardState{ .term = 8, .voted_for = null }, try loadHardState(store, gpa));
}

test "log entries roundtrip with truncation" {
    const gpa = std.testing.allocator;
    var mem = kv_mod.MemStore.init(gpa);
    defer mem.deinit();
    const store = mem.store();
    var e1 = Entry{ .index = 1, .term = 1, .command = try gpa.dupe(u8, "a") };
    defer e1.deinit(gpa);
    var e2 = Entry{ .index = 2, .term = 1, .command = null };
    defer e2.deinit(gpa);
    var e3 = Entry{ .index = 3, .term = 2, .command = try gpa.dupe(u8, "b") };
    defer e3.deinit(gpa);
    try writeLogEntries(store, gpa, &[_]Entry{ e1, e2, e3 });
    try std.testing.expectEqual(@as(Index, 3), try loadLastIndex(store, gpa));
    var loaded = try loadLogEntries(store, gpa, 2);
    defer {
        for (loaded.items) |*e| e.deinit(gpa);
        loaded.deinit(gpa);
    }
    try std.testing.expectEqual(@as(usize, 2), loaded.items.len);
    try std.testing.expect(loaded.items[0].command == null);
    try std.testing.expectEqualStrings("b", loaded.items[1].command.?);
    try deleteLogRange(store, gpa, 3, 3);
    try std.testing.expectEqual(@as(Index, 2), try loadLastIndex(store, gpa));
    try saveCommit(store, gpa, 2, 1);
    const c = try loadCommit(store, gpa);
    try std.testing.expectEqual(@as(Index, 2), c.index);
    var snap = Snapshot{ .last_index = 2, .last_term = 1, .data = try gpa.dupe(u8, "snapdata") };
    defer snap.deinit(gpa);
    try saveSnapshot(store, gpa, &snap);
    var loaded_snap = (try loadSnapshot(store, gpa)).?;
    defer loaded_snap.deinit(gpa);
    try std.testing.expectEqualStrings("snapdata", loaded_snap.data);
}

test "malformed log keys fail loudly, never silently skipped" {
    const gpa = std.testing.allocator;
    var mem = kv_mod.MemStore.init(gpa);
    defer mem.deinit();
    const store = mem.store();
    // A key under our own log prefix that doesn't parse: only corruption
    // (or version skew) can put it there.
    try store.put("\x00__raft__/log/not-an-index", "junk");
    try std.testing.expectError(error.Corruption, loadLogEntries(store, gpa, 0));
    try std.testing.expectError(error.Corruption, loadLastIndex(store, gpa));
    try std.testing.expectError(error.Corruption, deleteLogRange(store, gpa, 0, 99));
}
