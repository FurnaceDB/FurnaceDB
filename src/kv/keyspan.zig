//! KeySpan：range deletion + range key。
//! 在 API 层对应 Pebble 的 rangedel/rangekey/keyspan 包：
//! - RangeDel：某 seq 下的 [start,end) tombstone（遮蔽 seq 之前的点键）。
//! - RangeKey：某 seq 下的 [start,end) + suffix/value（Set/Unset/Delete）。
//! 提供 compaction 与 iterator 用的碎片化/interleaving 辅助。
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

/// 在 `seq` 生效的 range tombstone [start, end)。
pub const RangeDel = struct {
    /// 包含在内的起始边界（owned）。
    start: []u8,
    /// 排他的结束边界（owned）。
    end: []u8,
    /// tombstone 变为可见的 seq。
    seq: keys.SequenceNum,

    /// 释放 owned 边界。
    pub fn deinit(self: *RangeDel, gpa: std.mem.Allocator) void {
        gpa.free(self.start);
        gpa.free(self.end);
    }

    /// 此 tombstone 是否在 `snapshot` 下遮蔽 `user_key`？
    /// 当且仅当 tombstone 在 `snapshot` 下遮蔽 `user_key` 时为 true。
    pub fn covers(self: *const RangeDel, user_key: []const u8, snapshot: keys.SequenceNum) bool {
        if (self.seq > snapshot) return false;
        if (keys.compareUser(user_key, self.start) == .lt) return false;
        if (keys.compareUser(user_key, self.end) != .lt) return false;
        return true;
    }
};

/// Range-key 操作种类（对应 Pebble 的 rangekey kinds）。
pub const RangeKeyKind = enum(u8) { set = 1, unset = 2, del = 3 };

/// 覆盖 [start, end) at `seq` 的 range-key 记录。
pub const RangeKey = struct {
    /// 包含在内的起始边界（owned）。
    start: []u8,
    /// 排他的结束边界（owned）。
    end: []u8,
    /// 标识 range-key slot 的 suffix。
    suffix: []u8,
    /// value payload（owned；unset/del 为空）。
    value: []u8,
    /// 记录变为可见的 seq。
    seq: keys.SequenceNum,
    /// 操作种类。
    kind: RangeKeyKind,

    /// 释放 owned span 与 payload。
    pub fn deinit(self: *RangeKey, gpa: std.mem.Allocator) void {
        gpa.free(self.start);
        gpa.free(self.end);
        gpa.free(self.suffix);
        gpa.free(self.value);
    }

    /// 当且仅当此记录在 `snapshot` 下覆盖 `key` 时为 true。
    pub fn covers(self: *const RangeKey, key: []const u8, snapshot: keys.SequenceNum) bool {
        if (self.seq > snapshot) return false;
        if (keys.compareUser(key, self.start) == .lt) return false;
        if (keys.compareUser(key, self.end) != .lt) return false;
        return true;
    }
};

/// 带 seq 感知覆盖查询的 range del 有序存储。
pub const RangeDelStore = struct {
    /// owned 边界的 allocator。
    allocator: std.mem.Allocator,
    /// 按插入顺序的 tombstone。
    spans: std.ArrayList(RangeDel),

    /// 空的 tombstone store。
    pub fn init(allocator: std.mem.Allocator) RangeDelStore {
        return .{ .allocator = allocator, .spans = .empty };
    }

    /// 释放所有 tombstone。
    pub fn deinit(self: *RangeDelStore) void {
        for (self.spans.items) |*s| s.deinit(self.allocator);
        self.spans.deinit(self.allocator);
    }

    /// 追加 tombstone（空范围被忽略）。
    pub fn add(self: *RangeDelStore, start: []const u8, end: []const u8, seq: keys.SequenceNum) !void {
        if (keys.compareUser(start, end) != .lt) return; // 空范围
        try self.spans.append(self.allocator, .{
            .start = try self.allocator.dupe(u8, start),
            .end = try self.allocator.dupe(u8, end),
            .seq = seq,
        });
    }

    /// 当且仅当任一 tombstone 在 `snapshot` 下遮蔽 `key` 时为 true。
    pub fn covers(self: *const RangeDelStore, key: []const u8, snapshot: keys.SequenceNum) bool {
        for (self.spans.items) |*s| {
            if (s.covers(key, snapshot)) return true;
        }
        return false;
    }

    /// 存储的 tombstone 数。
    pub fn count(self: *const RangeDelStore) usize {
        return self.spans.items.len;
    }
};

/// range key 的有序存储。
pub const RangeKeyStore = struct {
    /// owned span/payload 的 allocator。
    allocator: std.mem.Allocator,
    /// 按插入顺序的 range-key 记录。
    spans: std.ArrayList(RangeKey),

    /// 空的 range-key store。
    pub fn init(allocator: std.mem.Allocator) RangeKeyStore {
        return .{ .allocator = allocator, .spans = .empty };
    }

    /// 释放所有 range-key 记录。
    pub fn deinit(self: *RangeKeyStore) void {
        for (self.spans.items) |*s| s.deinit(self.allocator);
        self.spans.deinit(self.allocator);
    }

    /// 记录一个 range-key SET。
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

    /// 为一个 suffix 记录 range-key UNSET。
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

    /// 记录覆盖整个 span 的 range-key DELETE。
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

    /// 覆盖 key 的最新可见 RangeKeySet（或 null）。
    /// 覆盖 `key` 的最新可见 SET（若存在）。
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
    try std.testing.expect(!st.covers("d", 10)); // end 排他
    try std.testing.expect(!st.covers("c", 9)); // seq 太新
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
    // lookup 仍返回 <= snapshot 的最新 SET（delete 是独立种类；
    // 完整的 delete-shadowing 由 DB iterator 层解析）。
    try std.testing.expect(st.lookup("m", 10) != null);
}
