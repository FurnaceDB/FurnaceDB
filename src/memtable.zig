//! MemTable: mutable in-memory sorted store (skiplist-backed).
//! Analogue of Pebble's memtable + skiplist + arena.

const std = @import("std");
const keys = @import("keys.zig");
const skiplist = @import("skiplist.zig");
const util = @import("util.zig");

pub const MemTable = struct {
    allocator: std.mem.Allocator,
    list: skiplist.SkipList,
    log_num: u64,
    min_seq: keys.SequenceNum,
    max_seq: keys.SequenceNum,
    entry_count: usize,

    /// Empty table backed by `log_num` (its WAL identity).
    pub fn init(allocator: std.mem.Allocator, log_num: u64) !MemTable {
        return .{
            .allocator = allocator,
            .list = try skiplist.SkipList.init(allocator),
            .log_num = log_num,
            .min_seq = keys.kMaxSequenceNum,
            .max_seq = 0,
            .entry_count = 0,
        };
    }

    /// Free all versions and the skiplist.
    pub fn deinit(self: *MemTable) void {
        self.list.deinit();
        self.* = undefined;
    }

    /// True when no versions are stored.
    pub fn isEmpty(self: *const MemTable) bool {
        return self.list.len == 0;
    }

    /// Stored version count (all keys, all seqnums).
    pub fn count(self: *const MemTable) usize {
        return self.list.len;
    }

    /// Approximate memory footprint driving flush decisions.
    pub fn approxSize(self: *const MemTable) usize {
        return self.list.approx_size;
    }

    fn trackSeq(self: *MemTable, seq: keys.SequenceNum) void {
        if (seq < self.min_seq) self.min_seq = seq;
        if (seq > self.max_seq) self.max_seq = seq;
    }

    /// Insert one versioned record (tombstone kinds store empty values).
    pub fn put(self: *MemTable, seq: keys.SequenceNum, kind: keys.Kind, key: []const u8, value: []const u8) !void {
        var enc_buf: [4096]u8 = undefined;
        var enc: []const u8 = &.{};
        var owned: ?[]u8 = null;
        defer if (owned) |b| self.allocator.free(b);
        if (key.len + 8 <= enc_buf.len) {
            @memcpy(enc_buf[0..key.len], key);
            keys.encodeTrailer(enc_buf[key.len..][0..8], seq, kind);
            enc = enc_buf[0 .. key.len + 8];
        } else {
            const b = try self.allocator.alloc(u8, key.len + 8);
            @memcpy(b[0..key.len], key);
            keys.encodeTrailer(b[key.len..][0..8], seq, kind);
            owned = b;
            enc = b;
        }
        // tombstones carry empty value; unknown kinds fail open with value
        const v: []const u8 = switch (kind) {
            .del, .singledel, .rangedel, .deletesized => &.{},
            .set, .merge, _ => value,
        };
        try self.list.put(enc, v);
        self.trackSeq(seq);
        self.entry_count += 1;
    }

    /// Insert a SET record.
    pub fn set(self: *MemTable, seq: keys.SequenceNum, key: []const u8, value: []const u8) !void {
        return self.put(seq, .set, key, value);
    }

    /// Insert a DEL tombstone.
    pub fn delete(self: *MemTable, seq: keys.SequenceNum, key: []const u8) !void {
        return self.put(seq, .del, key, &.{});
    }

    /// Insert a MERGE operand.
    pub fn merge(self: *MemTable, seq: keys.SequenceNum, key: []const u8, value: []const u8) !void {
        return self.put(seq, .merge, key, value);
    }

    /// Visible version chain for `key` within this table (borrowed slices).
    /// Returns null when no version is visible at `snapshot`. A merge-only
    /// chain is unterminated: cross-level reads must continue descending.
    pub fn getChain(self: *MemTable, key: []const u8, snapshot: keys.SequenceNum, allocator: std.mem.Allocator) !?keys.Chain {
        var chain = keys.Chain{};
        errdefer chain.deinit(allocator);
        var cur_seq = snapshot;
        var guard: usize = 0;
        outer: while (guard < 1024 * 1024) : (guard += 1) {
            const e = self.list.get(key, cur_seq) orelse break;
            switch (e.kind) {
                .set => {
                    chain.base = e.value;
                    chain.terminated = true;
                    break :outer;
                },
                .merge => {
                    try chain.merges.append(allocator, e.value);
                    if (e.seq == 0) break :outer;
                    cur_seq = e.seq - 1;
                },
                .del, .singledel, .deletesized => {
                    chain.deleted = true;
                    chain.terminated = true;
                    break :outer;
                },
                .rangedel, _ => {
                    if (e.seq == 0) break :outer;
                    cur_seq = e.seq - 1;
                },
            }
        }
        if (!chain.terminated and chain.merges.items.len == 0) {
            chain.deinit(allocator);
            return null;
        }
        return chain;
    }

    /// Point lookup with snapshot visibility + tombstone handling.
    /// Returns owned copy of value (caller frees) or null if not found/deleted.
    /// Convenience helper using the default merger; cross-level production
    /// reads go through `getChain` plus the configured operator instead.
    pub fn get(self: *MemTable, key: []const u8, snapshot: keys.SequenceNum, allocator: std.mem.Allocator) !?[]u8 {
        var chain = try self.getChain(key, snapshot, allocator) orelse return null;
        defer chain.deinit(allocator);
        if (chain.deleted) return null;
        return try util.assembleMergeChain(allocator, chain.base, chain.merges.items);
    }

    /// Chain-aware tombstone shadowing: true iff the visible version chain
    /// terminates in a DEL/SINGLEDEL (merge operands above it don't resurrect).
    pub fn isShadowed(self: *MemTable, key: []const u8, snapshot: keys.SequenceNum) bool {
        return self.list.isShadowed(key, snapshot);
    }

    /// Raw internal-order iterator over all versions (including tombstones).
    pub fn iterator(self: *MemTable) skiplist.SkipList.Iterator {
        return self.list.iterator();
    }
};

test "memtable set/get/delete" {
    const gpa = std.testing.allocator;
    var m = try MemTable.init(gpa, 1);
    defer m.deinit();
    try m.set(1, "a", "1");
    try m.set(2, "b", "2");
    try m.delete(3, "a");
    const av = try m.get("a", keys.kMaxSequenceNum, gpa);
    try std.testing.expect(av == null);
    // snapshot before delete still sees old value
    const av1 = try m.get("a", 2, gpa);
    defer if (av1) |v| gpa.free(v);
    try std.testing.expectEqualStrings("1", av1.?);
    const bv = try m.get("b", 99, gpa);
    defer if (bv) |v| gpa.free(v);
    try std.testing.expectEqualStrings("2", bv.?);
    try std.testing.expect(m.isShadowed("a", 99));
    try std.testing.expect(!m.isShadowed("b", 99));
}

test "memtable merge" {
    const gpa = std.testing.allocator;
    var m = try MemTable.init(gpa, 1);
    defer m.deinit();
    try m.set(1, "k", "base");
    try m.merge(2, "k", "m1");
    try m.merge(3, "k", "m2");
    const v = try m.get("k", 99, gpa);
    defer if (v) |x| gpa.free(x);
    try std.testing.expectEqualStrings("base,m1,m2", v.?);
    try std.testing.expect(!m.isShadowed("k", 99));
}

test "memtable merge above tombstone stays shadowed" {
    const gpa = std.testing.allocator;
    var m = try MemTable.init(gpa, 1);
    defer m.deinit();
    try m.set(1, "k", "base");
    try m.delete(2, "k");
    try m.merge(3, "k", "m1");
    try std.testing.expect(try m.get("k", 99, gpa) == null);
    if (try m.get("k", 99, gpa)) |x| gpa.free(x);
    try std.testing.expect(m.isShadowed("k", 99));
    // Snapshot before the tombstone still sees the base value.
    const old = try m.get("k", 1, gpa);
    defer if (old) |x| gpa.free(x);
    try std.testing.expectEqualStrings("base", old.?);
    try std.testing.expect(!m.isShadowed("k", 1));
}

test "memtable seq tracking" {
    const gpa = std.testing.allocator;
    var m = try MemTable.init(gpa, 7);
    defer m.deinit();
    try std.testing.expect(m.isEmpty());
    try m.set(10, "x", "y");
    try m.set(20, "z", "w");
    try std.testing.expectEqual(@as(keys.SequenceNum, 10), m.min_seq);
    try std.testing.expectEqual(@as(keys.SequenceNum, 20), m.max_seq);
    try std.testing.expectEqual(@as(usize, 2), m.count());
}
