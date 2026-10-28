//! Minimal key-value storage abstraction (dependency-inversion seam).
//!
//! Problem: `repl_core`, `chain`, `primary_backup` (and later Raft/SQL/txn)
//! imported the concrete `db.DB` directly, so replication logic could only
//! be tested against a real on-disk database and could never run on another
//! backend. This module defines the narrow interface replication actually
//! needs — point get plus atomic multi-write — with two implementations:
//!
//! - `fromDb`: zero-cost adapter over the real `*db.DB` (production path,
//!   atomicity via a real `Batch`).
//! - `MemStore`: in-memory fake for unit tests (no disk, no threads).
//!
//! New storage consumers should take `KvStore` by value. `db.zig` deliberately
//! does NOT import this module (the adapter points one way: kv -> db), so no
//! dependency cycle can form.

const std = @import("std");
const db_mod = @import("db.zig");

/// One write in an atomic batch. `value == null` means delete.
pub const Write = struct {
    key: []const u8,
    value: ?[]const u8,
};

/// One scanned entry. Both slices are owned by the `gpa` passed to `scan`.
pub const KV = struct {
    key: []u8,
    value: []u8,
};

/// Free a `scan` result.
pub fn freeKVs(gpa: std.mem.Allocator, kvs: []KV) void {
    for (kvs) |*kv| {
        gpa.free(kv.key);
        gpa.free(kv.value);
    }
    gpa.free(kvs);
}

pub const VTable = struct {
    /// Owned value (or null). Uniform ownership rule: the result is always
    /// allocated by the `gpa` you pass in — free it with the same `gpa`.
    /// (The DB adapter pays one extra copy to honor this; allocator-mismatch
    /// frees are heap corruption, a copy is cheap.)
    get: *const fn (ptr: *anyopaque, gpa: std.mem.Allocator, key: []const u8) anyerror!?[]u8,
    /// Apply all writes atomically (all-or-nothing as observed by readers).
    apply: *const fn (ptr: *anyopaque, writes: []const Write) anyerror!void,
    /// Prefix scan in ascending key order (owned slice, free with `freeKVs`).
    /// Backends without native iteration may materialize the whole match set;
    /// callers needing bounded reads should narrow the prefix.
    scan: *const fn (ptr: *anyopaque, gpa: std.mem.Allocator, prefix: []const u8) anyerror![]KV,
    /// Paged prefix scan: up to `limit` entries with `prefix`, strictly
    /// greater than `start_after`, ascending, owned (free with `freeKVs`).
    /// Bounds the RETURNED slice plus pacing/resume granularity for
    /// multi-page drivers — not transient scan memory: the DB iterator
    /// currently materializes retained files up front (see `DB.newIter`),
    /// so namespace sharding (narrow prefixes, ring partitions) remains
    /// the memory bound. The day the iterator goes lazy, this signature
    /// becomes truly bounded with zero API change.
    scanPage: *const fn (
        ptr: *anyopaque,
        gpa: std.mem.Allocator,
        prefix: []const u8,
        start_after: ?[]const u8,
        limit: usize,
    ) anyerror![]KV,
};

/// Type-erased handle to any key-value backend. Copyable (two words);
/// the borrowed backend must outlive the handle.
pub const KvStore = struct {
    ptr: *anyopaque,
    vtable: *const VTable,

    /// Point read through the vtable; result owned by `gpa` (null if absent).
    pub fn get(self: KvStore, gpa: std.mem.Allocator, key: []const u8) !?[]u8 {
        return self.vtable.get(self.ptr, gpa, key);
    }

    /// Apply a batch of writes atomically through the vtable.
    pub fn apply(self: KvStore, writes: []const Write) !void {
        return self.vtable.apply(self.ptr, writes);
    }

    /// Single-key put (one atomic batch of one write).
    pub fn put(self: KvStore, key: []const u8, value: []const u8) !void {
        return self.apply(&.{.{ .key = key, .value = value }});
    }

    /// Single-key delete (one atomic batch of one write).
    pub fn del(self: KvStore, key: []const u8) !void {
        return self.apply(&.{.{ .key = key, .value = null }});
    }

    /// Ascending prefix scan (owned, free with `freeKVs`).
    pub fn scan(self: KvStore, gpa: std.mem.Allocator, prefix: []const u8) ![]KV {
        return self.vtable.scan(self.ptr, gpa, prefix);
    }

    /// Paged prefix scan (owned, free with `freeKVs`). `limit == 0` is a
    /// caller bug (`error.BadLimit`); an empty result means exhaustion.
    pub fn scanPage(
        self: KvStore,
        gpa: std.mem.Allocator,
        prefix: []const u8,
        start_after: ?[]const u8,
        limit: usize,
    ) ![]KV {
        return self.vtable.scanPage(self.ptr, gpa, prefix, start_after, limit);
    }
};

// ---------------------------------------------------------------------------
// Production adapter: real DB.
// ---------------------------------------------------------------------------

fn dbGet(ptr: *anyopaque, gpa: std.mem.Allocator, key: []const u8) anyerror!?[]u8 {
    const db: *db_mod.DB = @ptrCast(@alignCast(ptr));
    // Uniform ownership: re-own under the caller's gpa even when it happens
    // to equal the DB allocator. One memcpy; never an allocator-mismatch free.
    const v = try db.get(key) orelse return null;
    defer db.allocator.free(v);
    return try gpa.dupe(u8, v);
}

fn dbApply(ptr: *anyopaque, writes: []const Write) anyerror!void {
    const db: *db_mod.DB = @ptrCast(@alignCast(ptr));
    var b = db.newBatch();
    defer b.deinit();
    for (writes) |w| {
        if (w.value) |v| try b.set(w.key, v) else try b.delete(w.key);
    }
    try db.apply(&b);
}

const db_vtable: VTable = .{ .get = dbGet, .apply = dbApply, .scan = dbScan, .scanPage = dbScanPage };

fn dbScan(ptr: *anyopaque, gpa: std.mem.Allocator, prefix: []const u8) anyerror![]KV {
    const db: *db_mod.DB = @ptrCast(@alignCast(ptr));
    var out: std.ArrayList(KV) = .empty;
    errdefer {
        for (out.items) |*kv| {
            gpa.free(kv.key);
            gpa.free(kv.value);
        }
        out.deinit(gpa);
    }
    var it = try db.newIter(.{ .prefix = prefix });
    defer it.deinit();
    it.seekToFirst();
    while (it.valid()) : (it.next()) {
        try out.append(gpa, .{
            .key = try gpa.dupe(u8, it.key()),
            .value = try gpa.dupe(u8, it.value()),
        });
    }
    return out.toOwnedSlice(gpa);
}

/// Paged scan over the DB: seek past `start_after`, then take up to
/// `limit` duped entries. The iterator still resolves retained files up
/// front (see `DB.newIter`), so this pages the *returned* slice and the
/// apply-batch that follows — not transient iterator memory.
fn dbScanPage(
    ptr: *anyopaque,
    gpa: std.mem.Allocator,
    prefix: []const u8,
    start_after: ?[]const u8,
    limit: usize,
) anyerror![]KV {
    if (limit == 0) return error.BadLimit;
    const db: *db_mod.DB = @ptrCast(@alignCast(ptr));
    var out: std.ArrayList(KV) = .empty;
    errdefer {
        for (out.items) |*kv| {
            gpa.free(kv.key);
            gpa.free(kv.value);
        }
        out.deinit(gpa);
    }
    var it = try db.newIter(.{ .prefix = prefix });
    defer it.deinit();
    if (start_after) |s| {
        it.seekGE(s);
        if (it.valid() and std.mem.eql(u8, it.key(), s)) it.next();
    } else {
        it.seekToFirst();
    }
    while (it.valid() and out.items.len < limit) : (it.next()) {
        try out.append(gpa, .{
            .key = try gpa.dupe(u8, it.key()),
            .value = try gpa.dupe(u8, it.value()),
        });
    }
    return out.toOwnedSlice(gpa);
}

/// Wrap a borrowed `*db.DB` as a `KvStore`. Zero allocation.
pub fn fromDb(db: *db_mod.DB) KvStore {
    return .{ .ptr = db, .vtable = &db_vtable };
}

// ---------------------------------------------------------------------------
// Test fake: in-memory store.
// ---------------------------------------------------------------------------

/// In-memory `KvStore` for unit tests. Single-threaded; `apply` is atomic
/// by construction (no interleaving point between writes).
pub const MemStore = struct {
    allocator: std.mem.Allocator,
    map: std.StringHashMapUnmanaged([]u8) = .empty,

    /// Create an empty in-memory store (map unallocated).
    pub fn init(allocator: std.mem.Allocator) MemStore {
        return .{ .allocator = allocator };
    }

    /// Free all owned keys/values and invalidate self.
    pub fn deinit(self: *MemStore) void {
        var it = self.map.iterator();
        while (it.next()) |kv| {
            self.allocator.free(kv.key_ptr.*);
            self.allocator.free(kv.value_ptr.*);
        }
        self.map.deinit(self.allocator);
        self.* = undefined;
    }

    /// Expose this store as a type-erased `KvStore` (borrows self; self must outlive handle).
    pub fn store(self: *MemStore) KvStore {
        return .{ .ptr = self, .vtable = &mem_vtable };
    }

    fn memGet(ptr: *anyopaque, gpa: std.mem.Allocator, key: []const u8) anyerror!?[]u8 {
        const self: *MemStore = @ptrCast(@alignCast(ptr));
        const v = self.map.get(key) orelse return null;
        return try gpa.dupe(u8, v);
    }

    fn memApply(ptr: *anyopaque, writes: []const Write) anyerror!void {
        const self: *MemStore = @ptrCast(@alignCast(ptr));
        for (writes) |w| {
            if (w.value) |v| {
                const gop = try self.map.getOrPut(self.allocator, w.key);
                if (gop.found_existing) {
                    // Dupe first so OOM leaves the old value intact.
                    const new_val = try self.allocator.dupe(u8, v);
                    self.allocator.free(gop.value_ptr.*);
                    gop.value_ptr.* = new_val;
                } else {
                    // Fresh slot: value_ptr is undefined — must NOT be freed.
                    gop.key_ptr.* = try self.allocator.dupe(u8, w.key);
                    errdefer {
                        self.allocator.free(gop.key_ptr.*);
                        _ = self.map.remove(w.key);
                    }
                    gop.value_ptr.* = try self.allocator.dupe(u8, v);
                }
            } else {
                if (self.map.fetchRemove(w.key)) |kv| {
                    self.allocator.free(kv.key);
                    self.allocator.free(kv.value);
                }
            }
        }
    }

    const mem_vtable: VTable = .{ .get = memGet, .apply = memApply, .scan = memScan, .scanPage = memScanPage };

    fn memScan(ptr: *anyopaque, gpa: std.mem.Allocator, prefix: []const u8) anyerror![]KV {
        const self: *MemStore = @ptrCast(@alignCast(ptr));
        var out: std.ArrayList(KV) = .empty;
        errdefer {
            for (out.items) |*kv| {
                gpa.free(kv.key);
                gpa.free(kv.value);
            }
            out.deinit(gpa);
        }
        var it = self.map.iterator();
        while (it.next()) |kv| {
            if (!std.mem.startsWith(u8, kv.key_ptr.*, prefix)) continue;
            try out.append(gpa, .{
                .key = try gpa.dupe(u8, kv.key_ptr.*),
                .value = try gpa.dupe(u8, kv.value_ptr.*),
            });
        }
        // Match DB iterator order: ascending by key bytes.
        std.mem.sort(KV, out.items, {}, struct {
            fn lt(_: void, a: KV, b: KV) bool {
                return std.mem.order(u8, a.key, b.key) == .lt;
            }
        }.lt);
        return out.toOwnedSlice(gpa);
    }

    /// Paged scan over the memory fake: same ascending order as `memScan`,
    /// sliced to (`start_after`, `start_after` + `limit`]. The fake has no
    /// lazy iteration, so this pages logically (same items, sliced) while
    /// the DB path seeks physically — identical observable behavior, which
    /// is what the contract promises.
    fn memScanPage(
        ptr: *anyopaque,
        gpa: std.mem.Allocator,
        prefix: []const u8,
        start_after: ?[]const u8,
        limit: usize,
    ) anyerror![]KV {
        if (limit == 0) return error.BadLimit;
        const all = try memScan(ptr, gpa, prefix);
        var start: usize = 0;
        if (start_after) |s| {
            while (start < all.len and std.mem.order(u8, all[start].key, s) != .gt) : (start += 1) {}
        }
        const end = @min(start + limit, all.len);
        var out: std.ArrayList(KV) = .empty;
        errdefer {
            for (out.items) |*kv| {
                gpa.free(kv.key);
                gpa.free(kv.value);
            }
            out.deinit(gpa);
        }
        for (all[start..end]) |kv| try out.append(gpa, kv);
        // Free the unscanned shell plus every entry we did NOT take.
        for (all[0..start]) |*kv| {
            gpa.free(kv.key);
            gpa.free(kv.value);
        }
        for (all[end..]) |*kv| {
            gpa.free(kv.key);
            gpa.free(kv.value);
        }
        gpa.free(all);
        return out.toOwnedSlice(gpa);
    }
};

test "memstore put/get/del roundtrip" {
    const gpa = std.testing.allocator;
    var m = MemStore.init(gpa);
    defer m.deinit();
    const s = m.store();
    try s.put("k", "v1");
    const v = (try s.get(gpa, "k")).?;
    defer gpa.free(v);
    try std.testing.expectEqualStrings("v1", v);
    try s.del("k");
    try std.testing.expect(try s.get(gpa, "k") == null);
}

test "memstore apply is multi-write atomic in effect" {
    const gpa = std.testing.allocator;
    var m = MemStore.init(gpa);
    defer m.deinit();
    const s = m.store();
    try s.put("a", "0");
    try s.apply(&.{ .{ .key = "a", .value = "1" }, .{ .key = "b", .value = "2" } });
    const a = (try s.get(gpa, "a")).?;
    defer gpa.free(a);
    const b = (try s.get(gpa, "b")).?;
    defer gpa.free(b);
    try std.testing.expectEqualStrings("1", a);
    try std.testing.expectEqualStrings("2", b);
}

test "scanPage pages in ascending order on both backends" {
    const gpa = std.testing.allocator;
    var m = MemStore.init(gpa);
    defer m.deinit();
    const s = m.store();
    try s.put("b/2", "v2");
    try s.put("a/1", "v1");
    try s.put("b/1", "v0");
    try s.put("b/3", "v3");
    try s.put("other", "x");
    // Full pages in order, then exhaustion.
    const p1 = try s.scanPage(gpa, "b/", null, 2);
    defer freeKVs(gpa, p1);
    try std.testing.expectEqual(@as(usize, 2), p1.len);
    try std.testing.expectEqualStrings("b/1", p1[0].key);
    try std.testing.expectEqualStrings("b/2", p1[1].key);
    const p2 = try s.scanPage(gpa, "b/", p1[1].key, 2);
    defer freeKVs(gpa, p2);
    try std.testing.expectEqual(@as(usize, 1), p2.len);
    try std.testing.expectEqualStrings("b/3", p2[0].key);
    const p3 = try s.scanPage(gpa, "b/", p2[0].key, 2);
    defer freeKVs(gpa, p3);
    try std.testing.expectEqual(@as(usize, 0), p3.len);
    // start_after outside the prefix still bounds correctly.
    const p4 = try s.scanPage(gpa, "b/", "a/1", 10);
    defer freeKVs(gpa, p4);
    try std.testing.expectEqual(@as(usize, 3), p4.len);
    try std.testing.expectError(error.BadLimit, s.scanPage(gpa, "b/", null, 0));
}

test "memstore scan filters by prefix in ascending order" {
    const gpa = std.testing.allocator;
    var m = MemStore.init(gpa);
    defer m.deinit();
    const s = m.store();
    try s.put("b/2", "v2");
    try s.put("a/1", "v1");
    try s.put("b/1", "v0");
    try s.put("other", "x");
    const kvs = try s.scan(gpa, "b/");
    defer freeKVs(gpa, kvs);
    try std.testing.expectEqual(@as(usize, 2), kvs.len);
    try std.testing.expectEqualStrings("b/1", kvs[0].key);
    try std.testing.expectEqualStrings("b/2", kvs[1].key);
    const all = try s.scan(gpa, "");
    defer freeKVs(gpa, all);
    try std.testing.expectEqual(@as(usize, 4), all.len);
}

test "db adapter mirrors memstore behavior" {
    const gpa = std.testing.allocator;
    const io = std.testing.io;
    const dir = std.Io.Dir.cwd();
    const dirname = "test-kv-adapter-001";
    dir.deleteTree(io, dirname) catch {};
    try dir.createDirPath(io, dirname);
    defer dir.deleteTree(io, dirname) catch {};
    var database = try db_mod.DB.open(gpa, io, dirname, db_mod.Options.forTests());
    defer database.close();
    const s = fromDb(database);
    try s.put("k", "v");
    const v = (try s.get(gpa, "k")).?;
    defer gpa.free(v);
    try std.testing.expectEqualStrings("v", v);
    try s.put("k2", "v2");
    const scanned = try s.scan(gpa, "");
    defer freeKVs(gpa, scanned);
    try std.testing.expectEqual(@as(usize, 2), scanned.len);
    try std.testing.expectEqualStrings("k", scanned[0].key);
    // Same paging contract as the memory fake.
    const pg = try s.scanPage(gpa, "", null, 1);
    defer freeKVs(gpa, pg);
    try std.testing.expectEqual(@as(usize, 1), pg.len);
    try std.testing.expectEqualStrings("k", pg[0].key);
    const pg2 = try s.scanPage(gpa, "", pg[0].key, 5);
    defer freeKVs(gpa, pg2);
    try std.testing.expectEqual(@as(usize, 1), pg2.len);
    try std.testing.expectEqualStrings("k2", pg2[0].key);
    try s.del("k");
    try s.del("k2");
    try std.testing.expect(try s.get(gpa, "k") == null);
}
