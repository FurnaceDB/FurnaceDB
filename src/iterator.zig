//! Merging iterator: collect-sort-dedupe over memtable + SST entries.
//! Correct snapshot + tombstone + merge handling. Forward/backward scan,
//! SeekGE, lower/upper bounds. zig-modern unmanaged lists.

const std = @import("std");
const keys = @import("keys.zig");

/// Per-key predicate for table-filtered iteration.
pub const TableFilterFn = *const fn (user_key: []const u8) bool;

/// Iteration bounds, prefix, filters and read timestamp.
pub const IterOptions = struct {
    lower: ?[]const u8 = null, // inclusive
    upper: ?[]const u8 = null, // exclusive
    prefix: ?[]const u8 = null, // if set, only keys with this prefix
    table_filter: ?TableFilterFn = null, // per-key filter hook (table-filter analogue)
    snapshot: keys.SequenceNum = keys.kMaxSequenceNum,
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
                var resolved: ?[]const u8 = null;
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
                            if (merge_parts.items.len == 0) {
                                resolved = e.value;
                            } else {
                                // assemble base + merges oldest->newest.
                                // merge_parts collected newest->oldest; so reverse.
                                var total: usize = e.value.len;
                                for (merge_parts.items) |p| total += 1 + p.len;
                                const out = try allocator.alloc(u8, total);
                                @memcpy(out[0..e.value.len], e.value);
                                var off = e.value.len;
                                var m = merge_parts.items.len;
                                while (m > 0) {
                                    m -= 1;
                                    out[off] = ',';
                                    off += 1;
                                    @memcpy(out[off .. off + merge_parts.items[m].len], merge_parts.items[m]);
                                    off += merge_parts.items[m].len;
                                }
                                resolved = out;
                                // mark allocated so we don't double-free logic below:
                                // append to vis directly and skip generic path
                                const ukd = try allocator.dupe(u8, uk);
                                errdefer allocator.free(ukd);
                                try vis.append(allocator, .{ .user_key = ukd, .value = @constCast(resolved.?) });
                                resolved = null; // consumed
                                // free remaining? break group
                                k = j;
                                continue;
                            }
                            break;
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
                if (resolved) |rv| {
                    const ukd = try allocator.dupe(u8, uk);
                    errdefer allocator.free(ukd);
                    const vd = try allocator.dupe(u8, rv);
                    errdefer allocator.free(vd);
                    try vis.append(allocator, .{ .user_key = ukd, .value = vd });
                } else if (merge_parts.items.len > 0 and !resolved_is_del) {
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
                        var total: usize = 0;
                        for (merge_parts.items, 0..) |p, pi| {
                            total += p.len;
                            if (pi + 1 < merge_parts.items.len) total += 1;
                        }
                        const out = try allocator.alloc(u8, total);
                        var off: usize = 0;
                        var m = merge_parts.items.len;
                        while (m > 0) {
                            m -= 1;
                            @memcpy(out[off .. off + merge_parts.items[m].len], merge_parts.items[m]);
                            off += merge_parts.items[m].len;
                            if (m > 0) {
                                out[off] = ',';
                                off += 1;
                            }
                        }
                        const ukd = try allocator.dupe(u8, uk);
                        errdefer allocator.free(ukd);
                        try vis.append(allocator, .{ .user_key = ukd, .value = out });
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
