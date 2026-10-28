//! Merging iterator: collect-sort-dedupe over memtable + SST entries.
//! 比喻：迭代器是合并后的花名册——多源条目先排序去重,再翻页。
//! Correct snapshot + tombstone + merge handling. Forward/backward scan,
//! SeekGE, lower/upper bounds. zig-modern unmanaged lists.
//!
//! # 为什么把“迭代”抽象成一等接口/结构
//!
//! 上层需要把 memtable/imm/每张 SSTable 的迭代器拼起来才能形成一致
//! 视界;接口就是组合子世界的最小约定——Empty/Error/Concatenating/
//! Merging 都只依赖这个接口,不关心底层数据来源。如果接口里多一个
//! 方法,所有组合子和底层实现都要跟着改,所以只保留“位置 + 前进/
//! 后退 + 状态 + 释放”这最小集合。
//!
//! # 方向约定
//!
//! Next 向“比较器升序”移动, Prev 反之。DB 层的内部迭代器按内部键
//! 排序;用户迭代器按用户键排序。内部键排序 = 用户键升序, 同键版本
//! 降序, 因此同一用户键的多个版本在迭代器中连续出现, 最新版本在前。
//!
//! # 为什么无效位置要 panic
//!
//! 迭代器是“位置 + 数据”的组合;对无效位置取 Key/Value 没有合理
//! 返回值 (空切片会掩盖 bug)。与其返回一个看似正常的空值,不如
//! 立刻 panic,把“忘记检查 Valid”暴露在最早的位置。Close 的约定则
//! 相反:必须可以安全地重复调用,因为上层大量使用 `defer it.Close()`,
//! 如果 Close 不是幂等的,一次重复关闭就会把正常流程变成崩溃。
//!
//! # 为什么 DBIterator 先 collect-sort-dedupe 再暴露
//!
//! 多层 (memtable + 多张 SST) 的条目各自有序但整体无序;把它们收
//! 集后按内部键排序,再按 user key 分组、取最新可见版本,就能把
//! “多源合并”变成“单数组游标”,Seek/Next/Prev 都是 O(log n) 或 O(1)。
//! 代价是一次性物化可见集,适合扫描;点查走 getChain 不走这条路径。
//!
//! # 为什么 merge-only 链要继续向下层
//!
//! 一个只含 MERGE operand 的组没有终止符,必须把 operand 带到下一层
//! 寻找 SET/DEL 基值; assemble 时 base 可能来自更深的 SST。tombstone
//! (DEL/SINGLEDEL) 终止整条链, merge operands 不能复活被删的键。
//!
//! # 边界 (lower/upper/prefix)
//!
//! lower 含、upper 不含,与区间查询的习惯一致; prefix 是 lower 的
//! 便捷形式。setBounds 只支持收紧:构造时排除的键无法复活,位置
//! 失效后需重新 seek。

const std = @import("std");
const keys = @import("keys.zig");
const merger_mod = @import("merger.zig");

/// Per-key predicate for table-filtered iteration.
pub const TableFilterFn = *const fn (user_key: []const u8) bool;

/// Iteration bounds, prefix, filters and read timestamp.
pub const IterOptions = struct {
    lower: ?[]const u8 = null, // inclusive
    upper: ?[]const u8 = null, // exclusive
    prefix: ?[]const u8 = null, // if set, only keys with this prefix
    table_filter: ?TableFilterFn = null, // per-key filter hook (table-filter analogue)
    snapshot: keys.SequenceNum = keys.kMaxSequenceNum,
    /// Merge operator applied when resolving chains. DB iterators override
    /// this with the configured operator; batch iterators use the default.
    merger: *const merger_mod.Merger = &merger_mod.default_merger,
};

/// One internal key/value pair borrowed from a level for iterator construction.
pub const BorrowedEntry = struct {
    enc_key: []const u8,
    value: []const u8,
};

const OwnedEntry = struct {
    enc_key: []u8,
    value: []u8,
};

const Visible = struct {
    user_key: []u8,
    value: []u8,
};

fn cmpOwned(a: *const OwnedEntry, b: *const OwnedEntry) std.math.Order {
    return keys.InternalKey.compareEncoded(a.enc_key, b.enc_key);
}

fn quickSortOwned(a: []OwnedEntry) void {
    if (a.len < 2) return;
    qs(a, 0, a.len - 1);
}

fn qs(a: []OwnedEntry, lo: usize, hi: usize) void {
    if (lo >= hi) return;
    var i = lo;
    var j = hi;
    // median-of-three-ish pivot
    const pivot_idx = (lo + hi) / 2;
    const pivot_enc = a[pivot_idx].enc_key;
    // copy pivot for stable compare (pivot may move)
    while (i <= j) {
        while (keys.InternalKey.compareEncoded(a[i].enc_key, pivot_enc) == .lt) : (i += 1) {
            if (i >= a.len - 1) break;
        }
        while (keys.InternalKey.compareEncoded(a[j].enc_key, pivot_enc) == .gt) : (j -= 1) {
            if (j == 0) break;
        }
        if (i <= j) {
            const t = a[i];
            a[i] = a[j];
            a[j] = t;
            // pivot may have moved; re-fetch? keep original pivot value comparison
            // (correct albeit slightly less balanced after swaps)
            i += 1;
            if (j == 0) break;
            j -= 1;
            if (j < lo) break;
        }
        if (i >= a.len) break;
    }
    if (j > lo and j < a.len) qs(a, lo, j);
    if (i < hi) qs(a, i, hi);
}

/// Detached snapshot iterator over resolved visible key/values.
pub const DBIterator = struct {
    allocator: std.mem.Allocator,
    items: std.ArrayList(Visible), // sorted by user_key asc, visible only
    pos: usize,
    valid_flag: bool,
    opts: IterOptions,

    /// Resolve `borrowed` entries (all levels, internal order irrelevant)
    /// into the sorted visible keyspace. Takes no ownership of inputs.
    pub fn init(
        allocator: std.mem.Allocator,
        borrowed: []const BorrowedEntry,
        opts: IterOptions,
    ) !DBIterator {
        var owned: std.ArrayList(OwnedEntry) = .empty;
        defer {
            // owned entries' buffers moved or freed below; on error free all.
            // On success we free owned buffers after building visible list.
        }
        errdefer {
            for (owned.items) |*e| {
                allocator.free(e.enc_key);
                allocator.free(e.value);
            }
            owned.deinit(allocator);
        }
        for (borrowed) |be| {
            const kd = try allocator.dupe(u8, be.enc_key);
            errdefer allocator.free(kd);
            const vd = try allocator.dupe(u8, be.value);
            errdefer allocator.free(vd);
            try owned.append(allocator, .{ .enc_key = kd, .value = vd });
        }
        if (owned.items.len > 1) quickSortOwned(owned.items);

        var vis: std.ArrayList(Visible) = .empty;
        errdefer {
            for (vis.items) |*v| {
                allocator.free(v.user_key);
                allocator.free(v.value);
            }
            vis.deinit(allocator);
        }
        // Scan grouped by user key. Within group seq desc.
        var i: usize = 0;
        while (i < owned.items.len) {
            const d0 = try keys.InternalKey.decodeBorrowed(owned.items[i].enc_key);
            const uk = d0.user_key;
            // bounds / prefix / table-filter check on user key
            var in_bounds = true;
            if (opts.lower) |lo| {
                if (keys.compareUser(uk, lo) == .lt) in_bounds = false;
            }
            if (opts.upper) |hi| {
                if (keys.compareUser(uk, hi) != .lt) in_bounds = false;
            }
            if (opts.prefix) |pfx| {
                if (!std.mem.startsWith(u8, uk, pfx)) in_bounds = false;
            }
            if (opts.table_filter) |flt| {
                if (!flt(uk)) in_bounds = false;
            }
            // find group end
            var j = i;
            while (j < owned.items.len) {
                const dj = try keys.InternalKey.decodeBorrowed(owned.items[j].enc_key);
                if (!std.mem.eql(u8, dj.user_key, uk)) break;
                j += 1;
            }
            if (in_bounds) {
                // resolve group: newest visible wins, merges accumulate
                var merge_parts: std.ArrayList([]const u8) = .empty;
                defer merge_parts.deinit(allocator);
                var resolved_is_del = false;
                var k = i;
                while (k < j) {
                    const e = owned.items[k];
                    const d = try keys.InternalKey.decodeBorrowed(e.enc_key);
                    if (d.seq > opts.snapshot) {
                        k += 1;
                        continue;
                    }
                    switch (d.kind) {
                        .set => {
                            // The merger owns assembly (base + operands);
                            // fall back to a plain copy if it yields nothing.
                            const out = try opts.merger.assemble(allocator, e.value, merge_parts.items);
                            const owned_out = out orelse try allocator.dupe(u8, e.value);
                            errdefer allocator.free(owned_out);
                            const ukd = try allocator.dupe(u8, uk);
                            errdefer allocator.free(ukd);
                            try vis.append(allocator, .{ .user_key = ukd, .value = owned_out });
                            k = j;
                            continue;
                        },
                        .merge => {
                            try merge_parts.append(allocator, e.value);
                            k += 1;
                            continue;
                        },
                        .del, .singledel, .deletesized => {
                            resolved_is_del = true;
                            break;
                        },
                        .rangedel, _ => {
                            k += 1;
                            continue;
                        },
                    }
                    break;
                }
                if (merge_parts.items.len > 0 and !resolved_is_del) {
                    // check if group had any SET/DEL terminator; if only merges, emit them
                    // Determine if we broke due to SET (handled above) or exhausted group
                    var has_terminator = false;
                    var k2 = i;
                    while (k2 < j) {
                        const d = try keys.InternalKey.decodeBorrowed(owned.items[k2].enc_key);
                        if (d.seq > opts.snapshot) {
                            k2 += 1;
                            continue;
                        }
                        if (d.kind == .set or d.kind == .del or d.kind == .singledel or d.kind == .deletesized) {
                            has_terminator = true;
                            break;
                        }
                        k2 += 1;
                    }
                    if (!has_terminator) {
                        // Merge-only chain: the merger may also drop it (null).
                        if (try opts.merger.assemble(allocator, null, merge_parts.items)) |owned_out| {
                            errdefer allocator.free(owned_out);
                            const ukd = try allocator.dupe(u8, uk);
                            errdefer allocator.free(ukd);
                            try vis.append(allocator, .{ .user_key = ukd, .value = owned_out });
                        }
                    }
                }
            }
            i = j;
        }
        for (owned.items) |*e| {
            allocator.free(e.enc_key);
            allocator.free(e.value);
        }
        owned.deinit(allocator);
        return .{ .allocator = allocator, .items = vis, .pos = 0, .valid_flag = vis.items.len > 0, .opts = opts };
    }

    /// Free all resolved keys/values.
    pub fn deinit(self: *DBIterator) void {
        for (self.items.items) |*v| {
            self.allocator.free(v.user_key);
            self.allocator.free(v.value);
        }
        self.items.deinit(self.allocator);
        self.* = undefined;
    }

    /// Position at the first visible key.
    pub fn seekToFirst(self: *DBIterator) void {
        self.pos = 0;
        self.valid_flag = self.items.items.len > 0;
    }

    /// Position at the last visible key.
    pub fn seekToLast(self: *DBIterator) void {
        if (self.items.items.len == 0) {
            self.valid_flag = false;
            return;
        }
        self.pos = self.items.items.len - 1;
        self.valid_flag = true;
    }

    /// Position at the first key >= `target`.
    pub fn seekGE(self: *DBIterator, target: []const u8) void {
        var lo: usize = 0;
        var hi: usize = self.items.items.len;
        while (lo < hi) {
            const mid = (lo + hi) / 2;
            if (keys.compareUser(self.items.items[mid].user_key, target) == .lt) lo = mid + 1 else hi = mid;
        }
        self.pos = lo;
        self.valid_flag = lo < self.items.items.len;
    }

    /// Position at the greatest key strictly below `target`.
    pub fn seekLT(self: *DBIterator, target: []const u8) void {
        var lo: usize = 0;
        var hi: usize = self.items.items.len;
        while (lo < hi) {
            const mid = (lo + hi) / 2;
            if (keys.compareUser(self.items.items[mid].user_key, target) == .lt) lo = mid + 1 else hi = mid;
        }
        if (lo == 0) {
            self.valid_flag = false;
            return;
        }
        self.pos = lo - 1;
        self.valid_flag = true;
    }

    /// Position at the first entry; returns validity (Pebble First() style).
    pub fn first(self: *DBIterator) bool {
        self.seekToFirst();
        return self.valid_flag;
    }

    /// Position at the last entry; returns validity (Pebble Last() style).
    pub fn last(self: *DBIterator) bool {
        self.seekToLast();
        return self.valid_flag;
    }

    /// Always null: this in-memory iterator cannot hit I/O errors.
    pub fn err(_: *const DBIterator) ?anyerror {
        return null;
    }

    /// Deep copy of the iterator (independent position and buffers).
    pub fn clone(self: *const DBIterator) !DBIterator {
        var items: std.ArrayList(Visible) = .empty;
        errdefer {
            for (items.items) |*v| {
                self.allocator.free(v.user_key);
                self.allocator.free(v.value);
            }
            items.deinit(self.allocator);
        }
        for (self.items.items) |*v| {
            try items.append(self.allocator, .{
                .user_key = try self.allocator.dupe(u8, v.user_key),
                .value = try self.allocator.dupe(u8, v.value),
            });
        }
        return .{
            .allocator = self.allocator,
            .items = items,
            .pos = self.pos,
            .valid_flag = self.valid_flag,
            .opts = self.opts,
        };
    }

    /// Replace the lower/upper bounds, filtering the current list in place.
    /// Only tightening is supported: keys excluded at construction time cannot
    /// come back. Invalidates the current position (seek again afterwards).
    pub fn setBounds(self: *DBIterator, lower: ?[]const u8, upper: ?[]const u8) void {
        self.opts.lower = lower;
        self.opts.upper = upper;
        var w: usize = 0;
        for (self.items.items) |*v| {
            var keep = true;
            if (lower) |lo| {
                if (keys.compareUser(v.user_key, lo) == .lt) keep = false;
            }
            if (upper) |hi| {
                if (keys.compareUser(v.user_key, hi) != .lt) keep = false;
            }
            if (keep) {
                self.items.items[w] = v.*;
                w += 1;
            } else {
                self.allocator.free(v.user_key);
                self.allocator.free(v.value);
            }
        }
        self.items.items.len = w;
        self.pos = 0;
        self.valid_flag = false;
    }

    /// False before the first seek or past either end.
    pub fn valid(self: *const DBIterator) bool {
        return self.valid_flag;
    }

    /// Step toward larger keys.
    pub fn next(self: *DBIterator) void {
        if (!self.valid_flag) return;
        self.pos += 1;
        if (self.pos >= self.items.items.len) self.valid_flag = false;
    }

    /// Step toward smaller keys.
    pub fn prev(self: *DBIterator) void {
        if (!self.valid_flag) return;
        if (self.pos == 0) {
            self.valid_flag = false;
            return;
        }
        self.pos -= 1;
    }

    /// User key at the cursor (valid only while `valid()`).
    pub fn key(self: *const DBIterator) []const u8 {
        return self.items.items[self.pos].user_key;
    }

    /// Resolved value at the cursor (valid only while `valid()`).
    pub fn value(self: *const DBIterator) []const u8 {
        return self.items.items[self.pos].value;
    }
};

fn mkEnc(gpa: std.mem.Allocator, user: []const u8, seq: u64, kind: keys.Kind) ![]u8 {
    var l: std.ArrayList(u8) = .empty;
    defer l.deinit(gpa);
    try l.appendSlice(gpa, user);
    var tr: [8]u8 = undefined;
    keys.encodeTrailer(&tr, seq, kind);
    try l.appendSlice(gpa, &tr);
    return l.toOwnedSlice(gpa);
}

test "iterator basic dedupe + snapshot" {
    const gpa = std.testing.allocator;
    const e1 = try mkEnc(gpa, "a", 3, .set);
    defer gpa.free(e1);
    const e2 = try mkEnc(gpa, "a", 1, .set);
    defer gpa.free(e2);
    const e3 = try mkEnc(gpa, "b", 2, .set);
    defer gpa.free(e3);
    const borrowed = [_]BorrowedEntry{
        .{ .enc_key = e1, .value = "new" },
        .{ .enc_key = e2, .value = "old" },
        .{ .enc_key = e3, .value = "bval" },
    };
    var it = try DBIterator.init(gpa, &borrowed, .{});
    defer it.deinit();
    it.seekToFirst();
    try std.testing.expect(it.valid());
    try std.testing.expectEqualStrings("a", it.key());
    try std.testing.expectEqualStrings("new", it.value());
    it.next();
    try std.testing.expectEqualStrings("b", it.key());
    // snapshot=1 sees old
    var it2 = try DBIterator.init(gpa, &borrowed, .{ .snapshot = 1 });
    defer it2.deinit();
    it2.seekToFirst();
    try std.testing.expectEqualStrings("old", it2.value());
}

test "iterator tombstone hides key" {
    const gpa = std.testing.allocator;
    const e1 = try mkEnc(gpa, "k", 5, .del);
    defer gpa.free(e1);
    const e2 = try mkEnc(gpa, "k", 3, .set);
    defer gpa.free(e2);
    const borrowed = [_]BorrowedEntry{
        .{ .enc_key = e1, .value = "" },
        .{ .enc_key = e2, .value = "v" },
    };
    var it = try DBIterator.init(gpa, &borrowed, .{});
    defer it.deinit();
    it.seekToFirst();
    try std.testing.expect(!it.valid());
    var it2 = try DBIterator.init(gpa, &borrowed, .{ .snapshot = 4 });
    defer it2.deinit();
    it2.seekToFirst();
    try std.testing.expect(it2.valid());
    try std.testing.expectEqualStrings("v", it2.value());
}

test "iterator first/last/seekLT/clone" {
    const gpa = std.testing.allocator;
    var encs: std.ArrayList([]u8) = .empty;
    defer {
        for (encs.items) |e| gpa.free(e);
        encs.deinit(gpa);
    }
    var brr: std.ArrayList(BorrowedEntry) = .empty;
    defer brr.deinit(gpa);
    const ks = [_][]const u8{ "a", "b", "c" };
    for (ks, 0..) |k, i| {
        const e = try mkEnc(gpa, k, @intCast(i + 1), .set);
        try encs.append(gpa, e);
        try brr.append(gpa, .{ .enc_key = e, .value = k });
    }
    var it = try DBIterator.init(gpa, brr.items, .{});
    defer it.deinit();
    try std.testing.expect(it.first());
    try std.testing.expectEqualStrings("a", it.key());
    try std.testing.expect(it.last());
    try std.testing.expectEqualStrings("c", it.key());
    it.seekLT("b");
    try std.testing.expect(it.valid());
    try std.testing.expectEqualStrings("a", it.key());
    it.seekLT("a");
    try std.testing.expect(!it.valid());
    try std.testing.expect(it.err() == null);
    var c2 = try it.clone();
    defer c2.deinit();
    try std.testing.expect(!c2.valid());
    _ = c2.first();
    try std.testing.expectEqualStrings("a", c2.key());
    it.seekToFirst();
    try std.testing.expectEqualStrings("a", it.key());
}

test "iterator setBounds tightens" {
    const gpa = std.testing.allocator;
    var encs: std.ArrayList([]u8) = .empty;
    defer {
        for (encs.items) |e| gpa.free(e);
        encs.deinit(gpa);
    }
    var brr: std.ArrayList(BorrowedEntry) = .empty;
    defer brr.deinit(gpa);
    const ks = [_][]const u8{ "a", "b", "c", "d" };
    for (ks, 0..) |k, i| {
        const e = try mkEnc(gpa, k, @intCast(i + 1), .set);
        try encs.append(gpa, e);
        try brr.append(gpa, .{ .enc_key = e, .value = k });
    }
    var it = try DBIterator.init(gpa, brr.items, .{});
    defer it.deinit();
    it.setBounds("b", "d");
    try std.testing.expect(!it.valid()); // position invalidated
    try std.testing.expect(it.first());
    try std.testing.expectEqualStrings("b", it.key());
    it.next();
    try std.testing.expectEqualStrings("c", it.key());
    it.next();
    try std.testing.expect(!it.valid());
}

test "iterator bounds + seekGE" {
    const gpa = std.testing.allocator;
    var encs: std.ArrayList([]u8) = .empty;
    defer {
        for (encs.items) |e| gpa.free(e);
        encs.deinit(gpa);
    }
    var brr: std.ArrayList(BorrowedEntry) = .empty;
    defer brr.deinit(gpa);
    const ks = [_][]const u8{ "a", "b", "c", "d" };
    for (ks, 0..) |k, i| {
        const e = try mkEnc(gpa, k, @intCast(i + 1), .set);
        try encs.append(gpa, e);
        try brr.append(gpa, .{ .enc_key = e, .value = k });
    }
    var it = try DBIterator.init(gpa, brr.items, .{ .lower = "b", .upper = "d" });
    defer it.deinit();
    it.seekToFirst();
    try std.testing.expectEqualStrings("b", it.key());
    it.next();
    try std.testing.expectEqualStrings("c", it.key());
    it.next();
    try std.testing.expect(!it.valid());
    it.seekGE("c");
    try std.testing.expectEqualStrings("c", it.key());
}
