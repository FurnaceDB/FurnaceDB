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

pub const VTable = struct {
    /// Owned value (caller frees with `gpa`) or null. Reserved-key policy,
    /// if any, is the caller's business.
    get: *const fn (ptr: *anyopaque, gpa: std.mem.Allocator, key: []const u8) anyerror!?[]u8,
    /// Apply all writes atomically (all-or-nothing as observed by readers).
    apply: *const fn (ptr: *anyopaque, writes: []const Write) anyerror!void,
};

/// Type-erased handle to any key-value backend. Copyable (two words);
/// the borrowed backend must outlive the handle.
pub const KvStore = struct {
    ptr: *anyopaque,
    vtable: *const VTable,

    pub fn get(self: KvStore, gpa: std.mem.Allocator, key: []const u8) !?[]u8 {
        return self.vtable.get(self.ptr, gpa, key);
    }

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
};

// ---------------------------------------------------------------------------
// Production adapter: real DB.
// ---------------------------------------------------------------------------

fn dbGet(ptr: *anyopaque, gpa: std.mem.Allocator, key: []const u8) anyerror!?[]u8 {
    _ = gpa; // DB allocates reads with its own allocator (as before).
    const db: *db_mod.DB = @ptrCast(@alignCast(ptr));
    return db.get(key);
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

const db_vtable: VTable = .{ .get = dbGet, .apply = dbApply };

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

    pub fn init(allocator: std.mem.Allocator) MemStore {
        return .{ .allocator = allocator };
    }

    pub fn deinit(self: *MemStore) void {
        var it = self.map.iterator();
        while (it.next()) |kv| {
            self.allocator.free(kv.key_ptr.*);
            self.allocator.free(kv.value_ptr.*);
        }
        self.map.deinit(self.allocator);
        self.* = undefined;
    }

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

    const mem_vtable: VTable = .{ .get = memGet, .apply = memApply };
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
    try s.del("k");
    try std.testing.expect(try s.get(gpa, "k") == null);
}
