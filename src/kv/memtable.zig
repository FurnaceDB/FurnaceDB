//! MemTable: mutable in-memory sorted store (pluggable backend).
//! 比喻：MemTable 是前台暂存盘——新写先落这,查也先翻这。
//! Analogue of Pebble's memtable + skiplist + arena. The ordered index is
//! selected by `Options.memtable_backend`: skiplist (default) or red-black
//! tree. Both backends share one contract (see rbtree.RBTree docs), so every
//! method below dispatches on the union and behaves identically.
//!
//! # 为什么 MemTable 是 LSM 的“第一层”
//!
//! 写入先落这里,查询也先查这里。三个不变量支撑全部语义:
//!   1. 条目按**内部键**有序 (用户键升序、版本降序);
//!   2. 同一用户键的多个版本共存,读时取第一个可见版本;
//!   3. 一旦冻结 (immutable), 内容不再变化, 可安全地被 flush 读取。
//!
//! # MemTable 条目编码
//!
//! 本端口的有序索引键本身就是编码后的内部键:
//!
//!    +----------------+-------------+
//!    | user key       | trailer     |
//!    | N 字节         | 8 字节 LE   |
//!    +----------------+-------------+
//!    0                N             N+8
//!
//! 索引 (skiplist/rbtree) 按内部键比较器排序,因此 Seek 一次就能定位
//! 到“第一个 >= 查询键”的条目,而因为版本降序,这个条目就是最新
//! 可见版本。值 (value) 与键分离存放, tombstone 存空值。
//!
//! # 为什么用 Arena + 索引结点只存切片
//!
//! 条目内存来自 Arena,索引结点只是指向 Arena 的切片;因此 MemTable
//! 的“数据”与“索引”生命周期一致,不需要逐个释放。先算 encodedLen
//! 再分配,避免 append 扩容导致“索引指向旧地址”。
//!
//! # 为什么序号由 DB 统一分配
//!
//! MemTable 不知道全局可见性边界,自行发号会破坏快照隔离。批次内的
//! 每条记录占一个序号,批次整体是原子的 (快照看不到“半个批次”)。
//!
//! # 为什么提供两种后端
//!
//! skiplist 与 rbtree 行为完全一致,只差时间/空间常数;允许按场景
//! 选择,且单元测试可对两者做差分验证。索引是“可插拔的有序容器”,
//! MemTable 不关心底层是跳表还是红黑树。

const std = @import("std");
const keys = @import("keys.zig");
const skiplist = @import("skiplist.zig");
const rbtree = @import("rbtree.zig");
const backend_mod = @import("backend.zig");
const merger_mod = @import("merger.zig");
const batch_mod = @import("batch.zig");

pub const MemTable = struct {
    allocator: std.mem.Allocator,
    store: Store,
    log_num: u64,
    min_seq: keys.SequenceNum,
    max_seq: keys.SequenceNum,
    entry_count: usize,

    /// The ordered index holding encoded internal keys. Variants are
    /// behavior-identical; only time/space constants differ.
    pub const Store = union(enum) {
        skiplist: skiplist.SkipList,
        rbtree: rbtree.RBTree,
    };

    /// Forward cursor over internal-key order (unified over both backends).
    pub const Iterator = struct {
        inner: union(enum) {
            skiplist: skiplist.SkipList.Iterator,
            rbtree: rbtree.RBTree.Iterator,
        },

        /// False once the cursor steps past the last entry.
        pub fn valid(self: *const Iterator) bool {
            return switch (self.inner) {
                .skiplist => |*it| it.valid(),
                .rbtree => |*it| it.valid(),
            };
        }

        /// Advance one entry.
        pub fn next(self: *Iterator) void {
            switch (self.inner) {
                .skiplist => |*it| it.next(),
                .rbtree => |*it| it.next(),
            }
        }

        /// Borrowed encoded key at the cursor.
        pub fn key(self: *const Iterator) []const u8 {
            return switch (self.inner) {
                .skiplist => |*it| it.key(),
                .rbtree => |*it| it.key(),
            };
        }

        /// Borrowed value at the cursor.
        pub fn value(self: *const Iterator) []const u8 {
            return switch (self.inner) {
                .skiplist => |*it| it.value(),
                .rbtree => |*it| it.value(),
            };
        }
    };

    /// Empty table backed by `log_num` (its WAL identity).
    pub fn init(allocator: std.mem.Allocator, log_num: u64, backend: backend_mod.MemtableBackend) !MemTable {
        return .{
            .allocator = allocator,
            .store = switch (backend) {
                .skiplist => .{ .skiplist = try skiplist.SkipList.init(allocator) },
                .rbtree => .{ .rbtree = try rbtree.RBTree.init(allocator) },
            },
            .log_num = log_num,
            .min_seq = keys.kMaxSequenceNum,
            .max_seq = 0,
            .entry_count = 0,
        };
    }

    /// Free all versions and the backing index.
    pub fn deinit(self: *MemTable) void {
        switch (self.store) {
            .skiplist => |*s| s.deinit(),
            .rbtree => |*t| t.deinit(),
        }
        self.* = undefined;
    }

    /// True when no versions are stored.
    pub fn isEmpty(self: *const MemTable) bool {
        return self.count() == 0;
    }

    /// Stored version count (all keys, all seqnums).
    pub fn count(self: *const MemTable) usize {
        return switch (self.store) {
            .skiplist => |*s| s.len,
            .rbtree => |*t| t.len,
        };
    }

    /// Approximate memory footprint driving flush decisions.
    pub fn approxSize(self: *const MemTable) usize {
        return switch (self.store) {
            .skiplist => |*s| s.approx_size,
            .rbtree => |*t| t.approx_size,
        };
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
        try switch (self.store) {
            .skiplist => |*s| s.put(enc, v),
            .rbtree => |*t| t.put(enc, v),
        };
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

    /// Ingest a write batch, assigning `base_seq+i` to op `i`.
    /// Returns the next free seq. Lives here (not on `Batch`) so the
    /// op container stays storage-agnostic: batches describe writes,
    /// tables decide how writes land.
    pub fn applyBatch(self: *MemTable, b: *const batch_mod.Batch, base_seq: keys.SequenceNum) !keys.SequenceNum {
        var s = base_seq;
        for (b.ops.items) |*o| {
            try self.put(s, o.kind, o.key, o.value);
            s += 1;
        }
        return s;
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
            const e = (switch (self.store) {
                .skiplist => |*s| try s.get(key, cur_seq),
                .rbtree => |*t| try t.get(key, cur_seq),
            }) orelse break;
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
        return try merger_mod.assembleDefault(allocator, chain.base, chain.merges.items);
    }

    /// Chain-aware tombstone shadowing: true iff the visible version chain
    /// terminates in a DEL/SINGLEDEL (merge operands above it don't resurrect).
    pub fn isShadowed(self: *MemTable, key: []const u8, snapshot: keys.SequenceNum) !bool {
        return switch (self.store) {
            .skiplist => |*s| try s.isShadowed(key, snapshot),
            .rbtree => |*t| try t.isShadowed(key, snapshot),
        };
    }

    /// Raw internal-order iterator over all versions (including tombstones).
    pub fn iterator(self: *MemTable) Iterator {
        return .{ .inner = switch (self.store) {
            .skiplist => |*s| .{ .skiplist = s.iterator() },
            .rbtree => |*t| .{ .rbtree = t.iterator() },
        } };
    }
};

test "memtable set/get/delete" {
    const gpa = std.testing.allocator;
    var m = try MemTable.init(gpa, 1, .skiplist);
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
    try std.testing.expect((try m.isShadowed("a", 99)));
    try std.testing.expect(!(try m.isShadowed("b", 99)));
}

test "memtable merge" {
    const gpa = std.testing.allocator;
    var m = try MemTable.init(gpa, 1, .skiplist);
    defer m.deinit();
    try m.set(1, "k", "base");
    try m.merge(2, "k", "m1");
    try m.merge(3, "k", "m2");
    const v = try m.get("k", 99, gpa);
    defer if (v) |x| gpa.free(x);
    try std.testing.expectEqualStrings("base,m1,m2", v.?);
    try std.testing.expect(!(try m.isShadowed("k", 99)));
}

test "memtable merge above tombstone stays shadowed" {
    const gpa = std.testing.allocator;
    var m = try MemTable.init(gpa, 1, .skiplist);
    defer m.deinit();
    try m.set(1, "k", "base");
    try m.delete(2, "k");
    try m.merge(3, "k", "m1");
    try std.testing.expect(try m.get("k", 99, gpa) == null);
    if (try m.get("k", 99, gpa)) |x| gpa.free(x);
    try std.testing.expect((try m.isShadowed("k", 99)));
    // Snapshot before the tombstone still sees the base value.
    const old = try m.get("k", 1, gpa);
    defer if (old) |x| gpa.free(x);
    try std.testing.expectEqualStrings("base", old.?);
    try std.testing.expect(!(try m.isShadowed("k", 1)));
}

test "memtable seq tracking" {
    const gpa = std.testing.allocator;
    var m = try MemTable.init(gpa, 7, .skiplist);
    defer m.deinit();
    try std.testing.expect(m.isEmpty());
    try m.set(10, "x", "y");
    try m.set(20, "z", "w");
    try std.testing.expectEqual(@as(keys.SequenceNum, 10), m.min_seq);
    try std.testing.expectEqual(@as(keys.SequenceNum, 20), m.max_seq);
    try std.testing.expectEqual(@as(usize, 2), m.count());
}

const DumpEnt = struct { enc: []u8, val: []u8 };

fn dumpTable(gpa: std.mem.Allocator, m: *MemTable, out: *std.ArrayList(DumpEnt)) !void {
    var it = m.iterator();
    while (it.valid()) : (it.next()) {
        const e = try gpa.dupe(u8, it.key());
        errdefer gpa.free(e);
        const v = try gpa.dupe(u8, it.value());
        errdefer gpa.free(v);
        try out.append(gpa, .{ .enc = e, .val = v });
    }
}

fn freeDump(gpa: std.mem.Allocator, out: *std.ArrayList(DumpEnt)) void {
    for (out.items) |e| {
        gpa.free(e.enc);
        gpa.free(e.val);
    }
    out.deinit(gpa);
}

// Same op script into both backends: counts, full dumps, point reads and
// shadow checks must agree exactly (approx_size excluded: node layouts differ).
test "memtable backends agree (skiplist vs rbtree)" {
    const gpa = std.testing.allocator;
    var a = try MemTable.init(gpa, 1, .skiplist);
    defer a.deinit();
    var b = try MemTable.init(gpa, 1, .rbtree);
    defer b.deinit();

    var seq: keys.SequenceNum = 0;
    var i: usize = 0;
    while (i < 400) : (i += 1) {
        seq += 1;
        var kbuf: [8]u8 = undefined;
        const k = std.fmt.bufPrint(&kbuf, "k{d:0>2}", .{i % 12}) catch unreachable;
        var vbuf: [16]u8 = undefined;
        const v = std.fmt.bufPrint(&vbuf, "v{d}", .{seq}) catch unreachable;
        switch (i % 4) {
            0, 1 => {
                try a.set(seq, k, v);
                try b.set(seq, k, v);
            },
            2 => {
                try a.merge(seq, k, v);
                try b.merge(seq, k, v);
            },
            else => {
                try a.delete(seq, k);
                try b.delete(seq, k);
            },
        }
    }
    try std.testing.expectEqual(a.count(), b.count());

    var da: std.ArrayList(DumpEnt) = .empty;
    defer freeDump(gpa, &da);
    var db: std.ArrayList(DumpEnt) = .empty;
    defer freeDump(gpa, &db);
    try dumpTable(gpa, &a, &da);
    try dumpTable(gpa, &b, &db);
    try std.testing.expectEqual(da.items.len, db.items.len);
    for (da.items, db.items) |x, y| {
        try std.testing.expectEqualStrings(x.enc, y.enc);
        try std.testing.expectEqualStrings(x.val, y.val);
    }

    const snaps = [_]keys.SequenceNum{ 0, 1, 50, 200, 399, 400, keys.kMaxSequenceNum };
    for (0..12) |k| {
        var kbuf: [8]u8 = undefined;
        const key = std.fmt.bufPrint(&kbuf, "k{d:0>2}", .{k}) catch unreachable;
        for (snaps) |snap| {
            const va = try a.get(key, snap, gpa);
            defer if (va) |x| gpa.free(x);
            const vb = try b.get(key, snap, gpa);
            defer if (vb) |x| gpa.free(x);
            if (va == null) {
                try std.testing.expect(vb == null);
            } else {
                try std.testing.expect(vb != null);
                try std.testing.expectEqualStrings(va.?, vb.?);
            }
            try std.testing.expectEqual((try a.isShadowed(key, snap)), (try b.isShadowed(key, snap)));
        }
    }
}

test "memtable applyBatch ingests ops with seq base" {
    const gpa = std.testing.allocator;
    var b = batch_mod.Batch.init(gpa);
    defer b.deinit();
    try b.set("a", "1");
    try b.set("b", "2");
    try b.delete("a");
    var m = try MemTable.init(gpa, 1, .skiplist);
    defer m.deinit();
    const next = try m.applyBatch(&b, 10);
    try std.testing.expectEqual(@as(keys.SequenceNum, 13), next);
    try std.testing.expect((try m.isShadowed("a", 99)));
    const bv = try m.get("b", 99, gpa);
    defer if (bv) |v| gpa.free(v);
    try std.testing.expectEqualStrings("2", bv.?);
}
