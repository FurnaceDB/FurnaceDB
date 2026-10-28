//! KeySpan: range deletions + range keys.
//! Mirrors Pebble's rangedel/rangekey/keyspan packages at the API level:
//! - RangeDel: [start,end) tombstone at a seq (shadows point keys < seq).
//! - RangeKey: [start,end) + suffix/value at a seq (Set/Unset/Delete).
//! Fragmenting/interleaving helpers for compactions and iterators.
//!
//! # 为什么需要 range tombstone 与 range key
//!
//! 点删除（DEL）只能删一个键；批量删除区间、或给一段 key 范围附带
//! 元数据（suffix/value）时，逐键操作代价 O(n) 且写放大巨大。RangeDel
//! 用一条 `[start,end)` 记录表示整段删除，RangeKey 用一条记录表示整段
//! 的 suffix/value。它们在 compaction/iterator 层被“碎片化”成与点键
//! 对齐的片段，读时按 seq/shadowing 规则生效。
//!
//! # 比喻
//!
//! 像图书馆的“整架下架通知”：不必一本本盖章，贴一张“某书架到某书架
//! 全部下架”的告示；RangeKey 则是“某书架到某书架统一贴上新标签”。
//! 巡馆员（iterator）按告示决定跳过/覆写。
//!
//! # 明确不做
//!
//! - 不在本模块做碎片化/interleaving：那是 compaction/iterator 层职责。
//! - 不做 range key 的 delete-shadowing 最终裁决：`RangeKeyStore.lookup`
//!   只返回 newest SET；DEL/UNSET 的最终效果由 DB iterator 层解析。
//! - 不做重叠范围的自动合并：store 只追加，合并由上层决定。
//! - 不持久化：本模块是内存 store，落盘格式由 sstable/manifest 层。
//!
//! # 不变量
//!
//! - 范围左闭右开：`[start,end)`；`start < end`（compareUser）。
//! - `add`/`rangeKey*` 对空/逆序范围忽略或报 `EmptyRange`。
//! - `covers` 先比 seq：tombstone/key 只在 `seq <= snapshot` 时生效。
//! - bounds 为 owned 拷贝；`deinit` 释放。
//! - RangeKeyKind 取值 1/2/3，0 保留作“无”。
//!
//! # 布局 (ASCII)
//!
//!    RangeDel (单条 tombstone)
//!    +--------+------+------+
//!    | start  | end  | seq  |
//!    | []u8   | []u8 | u64  |
//!    +--------+------+------+
//!    [start,end) at seq
//!
//!    RangeKey (单条 range key)
//!    +-------+-----+--------+-------+-----+------+
//!    | start | end | suffix | value | seq | kind |
//!    | []u8  | []u8| []u8   | []u8  | u64 | u8   |
//!    +-------+-----+--------+-------+-----+------+
//!
//!    RangeDelStore / RangeKeyStore
//!    +-----------+-----------------------------+
//!    | allocator | spans: ArrayList(RangeDel)  |
//!    |           |   [r0, r1, ..., rN]        |
//!    +-----------+-----------------------------+
//!    追加顺序保留；查询线性扫描（小规模、compaction 前）。

const std = @import("std");
const keys = @import("keys.zig");

/// Range tombstone [start, end) effective at `seq`.
pub const RangeDel = struct {
    /// Inclusive start bound (owned).
    start: []u8,
    /// Exclusive end bound (owned).
    end: []u8,
    /// Sequence at which the tombstone becomes visible.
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
    /// Inclusive start bound (owned).
    start: []u8,
    /// Exclusive end bound (owned).
    end: []u8,
    /// Suffix identifying the range-key slot.
    suffix: []u8,
    /// Value payload (owned; empty for unset/del).
    value: []u8,
    /// Sequence at which the record becomes visible.
    seq: keys.SequenceNum,
    /// Operation kind.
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
    /// Allocator for owned bounds.
    allocator: std.mem.Allocator,
    /// Tombstones in insertion order.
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
    /// Allocator for owned spans/payloads.
    allocator: std.mem.Allocator,
    /// Range-key records in insertion order.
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
