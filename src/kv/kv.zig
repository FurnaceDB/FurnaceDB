//! 最小的 key-value 存储抽象（依赖反转缝）。
//!
//! 问题：`repl_core`、`chain`、`primary_backup`（以及后来的 Raft/SQL/txn）
//! 直接 import 了具体的 `db.DB`，因此复制逻辑只能针对真实的磁盘数据库
//! 测试，永远无法跑在别的 backend 上。本模块定义复制实际需要的窄接口——
//! 点查加原子多写——附带两种实现：
//!
//! - `fromDb`：真实 `*db.DB` 的零成本适配器（生产路径，
//!   通过真实 `Batch` 提供原子性）。
//! - `MemStore`：单元测试用的内存 fake（无磁盘、无线程）。
//!
//! 新的存储消费者应按值接受 `KvStore`。`db.zig` 故意不 import 本模块
//! （适配器单向：kv -> db），因此不会形成依赖环。

const std = @import("std");
const db_mod = @import("db.zig");

/// 原子 batch 中的一次写入。`value == null` 表示删除。
pub const Write = struct {
    key: []const u8,
    value: ?[]const u8,
};

/// 一个扫描条目。两个切片都由传给 `scan` 的 `gpa` 拥有。
pub const KV = struct {
    key: []u8,
    value: []u8,
};

/// 释放 `scan` 结果。
pub fn freeKVs(gpa: std.mem.Allocator, kvs: []KV) void {
    for (kvs) |*kv| {
        gpa.free(kv.key);
        gpa.free(kv.value);
    }
    gpa.free(kvs);
}

pub const VTable = struct {
    /// 拥有所有权的值（或 null）。统一所有权规则：结果始终由你传入的
    /// `gpa` 分配——用同一 `gpa` 释放。
    /// （DB 适配器多付一次拷贝以遵守此规则；allocator 不匹配的 free
    /// 是堆损坏，拷贝很便宜。）
    get: *const fn (ptr: *anyopaque, gpa: std.mem.Allocator, key: []const u8) anyerror!?[]u8,
    /// 原子地应用所有写入（读取者观察到 all-or-nothing）。
    apply: *const fn (ptr: *anyopaque, writes: []const Write) anyerror!void,
    /// 按升序 key 的前缀扫描（owned 切片，用 `freeKVs` 释放）。
    /// 无原生迭代的 backend 可能物化整个匹配集；
    /// 需要有界读的调用方应缩小前缀。
    scan: *const fn (ptr: *anyopaque, gpa: std.mem.Allocator, prefix: []const u8) anyerror![]KV,
    /// 分页前缀扫描：最多 `limit` 条带 `prefix` 的条目，严格大于
    /// `start_after`，升序，owned（用 `freeKVs` 释放）。
    /// 限定 RETURNED 切片加上多页驱动的 pacing/resume 粒度——而非瞬态
    /// 扫描内存：DB iterator 目前 upfront 物化保留文件（见 `DB.newIter`），
    /// 因此 namespace sharding（窄前缀、ring 分区）仍是内存边界。迭代器
    /// 变惰性那天，此签名无需 API 变更即真正有界。
    scanPage: *const fn (
        ptr: *anyopaque,
        gpa: std.mem.Allocator,
        prefix: []const u8,
        start_after: ?[]const u8,
        limit: usize,
    ) anyerror![]KV,
};

/// 任意 key-value backend 的类型擦除 handle。可拷贝（两字）；
/// 借用的 backend 必须比 handle 存活得更久。
pub const KvStore = struct {
    ptr: *anyopaque,
    vtable: *const VTable,

    /// 通过 vtable 的点查；结果由 `gpa` 拥有（不存在时 null）。
    pub fn get(self: KvStore, gpa: std.mem.Allocator, key: []const u8) !?[]u8 {
        return self.vtable.get(self.ptr, gpa, key);
    }

    /// 通过 vtable 原子地应用一批写入。
    pub fn apply(self: KvStore, writes: []const Write) !void {
        return self.vtable.apply(self.ptr, writes);
    }

    /// 单键 put（一次写入的原子 batch）。
    pub fn put(self: KvStore, key: []const u8, value: []const u8) !void {
        return self.apply(&.{.{ .key = key, .value = value }});
    }

    /// 单键 delete（一次写入的原子 batch）。
    pub fn del(self: KvStore, key: []const u8) !void {
        return self.apply(&.{.{ .key = key, .value = null }});
    }

    /// 升序前缀扫描（owned，用 `freeKVs` 释放）。
    pub fn scan(self: KvStore, gpa: std.mem.Allocator, prefix: []const u8) ![]KV {
        return self.vtable.scan(self.ptr, gpa, prefix);
    }

    /// 分页前缀扫描（owned，用 `freeKVs` 释放）。`limit == 0` 是调用方
    /// bug（`error.BadLimit`）；空结果表示耗尽。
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
// 生产适配器：真实 DB。
// ---------------------------------------------------------------------------

fn dbGet(ptr: *anyopaque, gpa: std.mem.Allocator, key: []const u8) anyerror!?[]u8 {
    const db: *db_mod.DB = @ptrCast(@alignCast(ptr));
    // 统一所有权：即使恰好等于 DB allocator，也在调用方 gpa 下重新拥有
    // 一次 memcpy；绝不 allocator 不匹配的 free。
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

/// DB 上的分页扫描：seek 过 `start_after`，然后取最多 `limit` 个
/// duped 条目。迭代器仍 upfront 解析保留文件（见 `DB.newIter`），
/// 因此分页的是 *返回的* 切片与随后的 apply-batch——而非瞬态迭代器内存。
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

/// 将借用的 `*db.DB` 包装为 `KvStore`。零分配。
pub fn fromDb(db: *db_mod.DB) KvStore {
    return .{ .ptr = db, .vtable = &db_vtable };
}

// ---------------------------------------------------------------------------
// 测试 fake：内存 store。
// ---------------------------------------------------------------------------

/// 单元测试用的内存 `KvStore`。单线程；`apply` 构造上原子
/// （写入间无交错点）。
pub const MemStore = struct {
    allocator: std.mem.Allocator,
    map: std.StringHashMapUnmanaged([]u8) = .empty,

    /// 创建空的内存 store（map 未分配）。
    pub fn init(allocator: std.mem.Allocator) MemStore {
        return .{ .allocator = allocator };
    }

    /// 释放所有 owned key/value 并使 self 失效。
    pub fn deinit(self: *MemStore) void {
        var it = self.map.iterator();
        while (it.next()) |kv| {
            self.allocator.free(kv.key_ptr.*);
            self.allocator.free(kv.value_ptr.*);
        }
        self.map.deinit(self.allocator);
        self.* = undefined;
    }

    /// 将此 store 暴露为类型擦除的 `KvStore`（借用 self；self 必须比 handle 存活得更久）。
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
                    // 先 dup，以便 OOM 保留旧值。
                    const new_val = try self.allocator.dupe(u8, v);
                    self.allocator.free(gop.value_ptr.*);
                    gop.value_ptr.* = new_val;
                } else {
                    // 新 slot：value_ptr 未定义——绝不能 free。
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
        // 匹配 DB 迭代器顺序：按 key 字节升序。
        std.mem.sort(KV, out.items, {}, struct {
            fn lt(_: void, a: KV, b: KV) bool {
                return std.mem.order(u8, a.key, b.key) == .lt;
            }
        }.lt);
        return out.toOwnedSlice(gpa);
    }

    /// 内存 fake 上的分页扫描：与 `memScan` 相同的升序，切片到
    /// (`start_after`, `start_after` + `limit`]。fake 没有惰性迭代，
    /// 因此逻辑分页（相同条目切片），而 DB 路径物理 seek——可观测
    /// 行为相同，这正是契约承诺的。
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
        // 释放未扫描的 shell 加上每个未取的条目。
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
    // 完整页按顺序，然后耗尽。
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
    // prefix 之外的 start_after 仍正确界定。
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
    // 与内存 fake 相同的分页契约。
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
