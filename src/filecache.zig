//! FileCache: open SSTable handle cache + table stats.
//! Mirrors Pebble's file_cache.go at the API level. Caches parsed
//! TableReaders by file number with an LRU-ish eviction policy and
//! aggregates per-table stats for `DB.TableStats`.

const std = @import("std");
const sstable = @import("sstable.zig");

/// Per-table rollup served from cached readers.
pub const TableStats = struct {
    file_num: u64,
    size_bytes: u64,
    num_entries: usize,
    num_data_blocks: usize = 0,
    smallest_user: []u8 = &.{},
    largest_user: []u8 = &.{},
    has_filter: bool = true,

    /// Free owned bound copies.
    pub fn deinit(self: *TableStats, gpa: std.mem.Allocator) void {
        if (self.smallest_user.len > 0) gpa.free(self.smallest_user);
        if (self.largest_user.len > 0) gpa.free(self.largest_user);
    }
};

/// Very small reader cache: maps file_num -> owned TableReader.
/// Evicts oldest (FIFO) beyond capacity. Single-threaded.
pub const FileCache = struct {
    allocator: std.mem.Allocator,
    capacity: usize,
    order: std.ArrayList(u64),
    map: std.AutoHashMapUnmanaged(u64, *sstable.TableReader),
    hits: u64 = 0,
    misses: u64 = 0,

    /// Cache holding at most `capacity` open readers (0 selects a default).
    pub fn init(allocator: std.mem.Allocator, capacity: usize) FileCache {
        return .{ .allocator = allocator, .capacity = if (capacity == 0) 32 else capacity, .order = .empty, .map = .empty };
    }

    pub fn deinit(self: *FileCache) void {
        var it = self.map.valueIterator();
        while (it.next()) |rp| {
            rp.*.deinit();
            self.allocator.destroy(rp.*);
        }
        self.map.deinit(self.allocator);
        self.order.deinit(self.allocator);
    }

    /// Borrowed cached reader, if present.
    pub fn lookup(self: *FileCache, file_num: u64) ?*sstable.TableReader {
        if (self.map.get(file_num)) |r| {
            self.hits += 1;
            return r;
        }
        self.misses += 1;
        return null;
    }

    /// Take ownership of `reader`, evicting oldest entries past capacity.
    pub fn insert(self: *FileCache, file_num: u64, reader: *sstable.TableReader) !void {
        if (self.map.contains(file_num)) {
            // replace
            if (self.map.get(file_num)) |old| {
                old.deinit();
                self.allocator.destroy(old);
            }
            try self.map.put(self.allocator, file_num, reader);
            return;
        }
        while (self.map.count() >= self.capacity) {
            const oldest = self.order.orderedRemove(0);
            if (self.map.fetchRemove(oldest)) |kv| {
                kv.value.deinit();
                self.allocator.destroy(kv.value);
            }
        }
        try self.map.put(self.allocator, file_num, reader);
        try self.order.append(self.allocator, file_num);
    }

    /// Drop one entry (no-op when absent), e.g. after file deletion.
    pub fn evict(self: *FileCache, file_num: u64) void {
        if (self.map.fetchRemove(file_num)) |kv| {
            kv.value.deinit();
            self.allocator.destroy(kv.value);
        }
        for (self.order.items, 0..) |n, i| {
            if (n == file_num) {
                _ = self.order.orderedRemove(i);
                break;
            }
        }
    }
};

test "filecache insert/lookup/evict" {
    const gpa = std.testing.allocator;
    var c = FileCache.init(gpa, 2);
    defer c.deinit();
    try std.testing.expect(c.lookup(1) == null);

    // Build a tiny table to cache.
    var b = try sstable.TableBuilder.init(gpa, 256);
    defer b.deinit();
    var ek: std.ArrayList(u8) = .empty;
    defer ek.deinit(gpa);
    try ek.appendSlice(gpa, "k");
    var tr: [8]u8 = undefined;
    const keys = @import("keys.zig");
    keys.encodeTrailer(&tr, 1, .set);
    try ek.appendSlice(gpa, &tr);
    try b.add(ek.items, "v");
    const bytes = try b.finish();
    const r = try gpa.create(sstable.TableReader);
    r.* = try sstable.TableReader.open(gpa, bytes);
    try c.insert(7, r);
    try std.testing.expect(c.lookup(7) != null);
    c.evict(7);
    try std.testing.expect(c.lookup(7) == null);
}
