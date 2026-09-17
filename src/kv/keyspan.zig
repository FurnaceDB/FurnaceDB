//! KeySpan: range deletions + range keys.
//! Mirrors Pebble's rangedel/rangekey/keyspan packages at the API level:
//! - RangeDel: [start,end) tombstone at a seq (shadows point keys < seq).
//! - RangeKey: [start,end) + suffix/value at a seq (Set/Unset/Delete).
//! Fragmenting/interleaving helpers for compactions and iterators.

const std = @import("std");
const keys = @import("keys.zig");

/// Range tombstone [start, end) effective at `seq`.
pub const RangeDel = struct {
    start: []u8,
    end: []u8,
    seq: keys.SequenceNum,

    /// Free owned bounds.
    pub fn deinit(self: *RangeDel, gpa: std.mem.Allocator) void {
        gpa.free(self.start);
        gpa.free(self.end);
    }

    /// Does this tombstone shadow `user_key` at `snapshot`?
    /// True iff the tombstone shadows `user_key` at `snapshot`.
    pub fn covers(self: *const RangeDel, user_key: []const u8, snapshot: keys.SequenceNum) bool {
        if (self.seq > snapshot) return false;
        if (keys.compareUser(user_key, self.start) == .lt) return false;
        if (keys.compareUser(user_key, self.end) != .lt) return false;
        return true;
    }
};

/// Range-key operation kinds (mirrors Pebble's rangekey kinds).
pub const RangeKeyKind = enum(u8) { set = 1, unset = 2, del = 3 };

/// Range-key record covering [start, end) at `seq`.
pub const RangeKey = struct {
    start: []u8,
    end: []u8,
    suffix: []u8,
    value: []u8,
    seq: keys.SequenceNum,
    kind: RangeKeyKind,

    /// Free owned spans and payload.
    pub fn deinit(self: *RangeKey, gpa: std.mem.Allocator) void {
        gpa.free(self.start);
        gpa.free(self.end);
        gpa.free(self.suffix);
        gpa.free(self.value);
    }

    /// True iff this record covers `key` at `snapshot`.
    pub fn covers(self: *const RangeKey, key: []const u8, snapshot: keys.SequenceNum) bool {
        if (self.seq > snapshot) return false;
        if (keys.compareUser(key, self.start) == .lt) return false;
        if (keys.compareUser(key, self.end) != .lt) return false;
        return true;
    }
};

/// Ordered store of range dels with seq-aware covering query.
pub const RangeDelStore = struct {
    allocator: std.mem.Allocator,
    spans: std.ArrayList(RangeDel),

    /// Empty tombstone store.
    pub fn init(allocator: std.mem.Allocator) RangeDelStore {
        return .{ .allocator = allocator, .spans = .empty };
    }

    /// Free all tombstones.
    pub fn deinit(self: *RangeDelStore) void {
        for (self.spans.items) |*s| s.deinit(self.allocator);
        self.spans.deinit(self.allocator);
    }

    /// Append a tombstone (empty ranges are ignored).
    pub fn add(self: *RangeDelStore, start: []const u8, end: []const u8, seq: keys.SequenceNum) !void {
        if (keys.compareUser(start, end) != .lt) return; // empty range
        try self.spans.append(self.allocator, .{
            .start = try self.allocator.dupe(u8, start),
            .end = try self.allocator.dupe(u8, end),
            .seq = seq,
        });
    }

    /// True iff any tombstone shadows `key` at `snapshot`.
    pub fn covers(self: *const RangeDelStore, key: []const u8, snapshot: keys.SequenceNum) bool {
        for (self.spans.items) |*s| {
            if (s.covers(key, snapshot)) return true;
        }
        return false;
    }

    /// Stored tombstone count.
    pub fn count(self: *const RangeDelStore) usize {
        return self.spans.items.len;
    }
};

/// Ordered store of range keys.
pub const RangeKeyStore = struct {
    allocator: std.mem.Allocator,
    spans: std.ArrayList(RangeKey),

    /// Empty range-key store.
    pub fn init(allocator: std.mem.Allocator) RangeKeyStore {
        return .{ .allocator = allocator, .spans = .empty };
    }

    /// Free all range-key records.
    pub fn deinit(self: *RangeKeyStore) void {
        for (self.spans.items) |*s| s.deinit(self.allocator);
        self.spans.deinit(self.allocator);
    }

    /// Record a range-key SET.
    pub fn rangeKeySet(self: *RangeKeyStore, start: []const u8, end: []const u8, suffix: []const u8, value: []const u8, seq: keys.SequenceNum) !void {
        if (keys.compareUser(start, end) != .lt) return error.EmptyRange;
        try self.spans.append(self.allocator, .{
            .start = try self.allocator.dupe(u8, start),
            .end = try self.allocator.dupe(u8, end),
            .suffix = try self.allocator.dupe(u8, suffix),
            .value = try self.allocator.dupe(u8, value),
            .seq = seq,
            .kind = .set,
        });
    }

    /// Record a range-key UNSET for one suffix.
    pub fn rangeKeyUnset(self: *RangeKeyStore, start: []const u8, end: []const u8, suffix: []const u8, seq: keys.SequenceNum) !void {
        if (keys.compareUser(start, end) != .lt) return error.EmptyRange;
        try self.spans.append(self.allocator, .{
            .start = try self.allocator.dupe(u8, start),
            .end = try self.allocator.dupe(u8, end),
            .suffix = try self.allocator.dupe(u8, suffix),
            .value = try self.allocator.alloc(u8, 0),
            .seq = seq,
            .kind = .unset,
        });
    }

    /// Record a range-key DELETE over the whole span.
    pub fn rangeKeyDelete(self: *RangeKeyStore, start: []const u8, end: []const u8, seq: keys.SequenceNum) !void {
        if (keys.compareUser(start, end) != .lt) return error.EmptyRange;
        try self.spans.append(self.allocator, .{
            .start = try self.allocator.dupe(u8, start),
            .end = try self.allocator.dupe(u8, end),
            .suffix = try self.allocator.alloc(u8, 0),
            .value = try self.allocator.alloc(u8, 0),
            .seq = seq,
            .kind = .del,
        });
    }

    /// Newest visible RangeKeySet covering key (or null).
    /// Newest visible SET covering `key`, if any.
    pub fn lookup(self: *const RangeKeyStore, key: []const u8, snapshot: keys.SequenceNum) ?*const RangeKey {
        var best: ?*const RangeKey = null;
        for (self.spans.items) |*s| {
            if (s.kind != .set) continue;
            if (!s.covers(key, snapshot)) continue;
            if (best == null or s.seq > best.?.seq) best = s;
        }
        return best;
    }
};

test "rangedel covers" {
    const gpa = std.testing.allocator;
    var st = RangeDelStore.init(gpa);
    defer st.deinit();
    try st.add("b", "d", 10);
    try std.testing.expect(st.covers("c", 10));
    try std.testing.expect(!st.covers("a", 10));
    try std.testing.expect(!st.covers("d", 10)); // end exclusive
    try std.testing.expect(!st.covers("c", 9)); // seq too new
}

test "rangekey set/lookup" {
    const gpa = std.testing.allocator;
    var st = RangeKeyStore.init(gpa);
    defer st.deinit();
    try st.rangeKeySet("a", "z", "@1", "v1", 5);
    const r = st.lookup("m", 10).?;
    try std.testing.expectEqualStrings("v1", r.value);
    try std.testing.expect(st.lookup("m", 4) == null);
    try std.testing.expect(st.lookup("zz", 10) == null);
    try st.rangeKeyDelete("a", "z", 7);
    // lookup still returns newest SET <= snapshot (delete is separate kind;
    // full delete-shadowing is resolved by the DB iterator layer).
    try std.testing.expect(st.lookup("m", 10) != null);
}
