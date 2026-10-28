//! Internal keys, sequence numbers and comparators.
//! 比喻：trailer 是键的身份证后缀——一眼看出版本新旧,不必拆开档案。
//! Mirrors Pebble's internal/base + internal/keyspan concepts in zig-modern style.
//!
//! # 为什么内部键 = 用户键 + 8 字节 trailer
//!
//! LSM 的读路径需要“同一用户键的多个版本”按时间倒序排列,以便
//! Seek 到第一个可见版本就停。把序号与类型塞进一个固定 8 字节
//! trailer,就能用**一次**整数比较完成“先比用户键,再比版本”的
//! 两级裁决,而不必拆字段分别比较。
//!
//! ## 物理布局 (偏移/字节宽)
//!
//!    +-------------+-------------+
//!    | user key    | trailer     |
//!    | N 字节      | 8 字节 LE   |
//!    +-------------+-------------+
//!    0             N             N+8
//!
//! trailer 位字段 (整数位):
//!
//!    +------------------+--------+
//!    | sequence (56 bit)| type   |
//!    | bit 63..8        | bit7..0|
//!    +------------------+--------+
//!
//! 高 56 位序号,低 8 位类型;2^56 次写入对单库绰绰有余,却换来
//! “序号+类型”一次整数比较完成两级裁决。trailer 在内存里是小端
//! 8 字节,但比较时先读成整数再按整数比较,不要直接 bytes.Compare
//! trailer 字节。
//!
//! 排序: user 升序, seq 降序, kind 降序。裸用户键 (无 trailer)
//! 视为 seq=0, 排在所有版本之后。
//!
//! 示例: user="k", seq=7, type=1 →
//!
//!    内部键 = 'k' | 01 07 00 00 00 00 00 00  (小端)
//!    trailer = 0x0000_0000_0000_0701
//!    排序:  k@7 < k@5 < k@3 < "k"(裸键)
//!           (trailer 越大越靠前; 裸键 trailer 视为 0)
//!
//! # 为什么 Kind 取非连续值 (1/2/4/5/6/7)
//!
//! 数值直接对应 Pebble/LevelDB 的 ValueType,恢复旧数据与跨实现
//! 互读时不必映射表。空隙 (3/8) 是历史版本占用的编号,不复用,
//! 以保持兼容。
//!
//! # 为什么 Seq 用 56 位
//!
//! 给 trailer 留出 1 字节 type,两者拼成 8 字节整数;2^56 次写入
//! 对单库绰绰有余。若拆成两个字段,每个内部键都会多 1~8 字节,
//! 且比较逻辑更复杂。
//!
//! # ValueTypeForSeek 类比
//!
//! 查找定位用的类型取最大 (TypeValue=1),保证 Seek 落到同键最前:
//! 内部键按 trailer 降序排列。对同一个序号 S,查询键 trailer = S<<8|1,
//! 删除墓碑 trailer = S<<8|0。删除键比查询键“小”,降序后排在查询键
//! 之后,因此 Seek 不会漏掉它;若取 0,查询键会落在墓碑之后,同样的
//! 删除就看不见了。这是一个只差 1 的取值,却决定了“读己之写”是否
//! 正确。

const std = @import("std");

pub const SequenceNum = u64;

/// Largest assignable sequence number (upper 56 bits of the trailer).
pub const kMaxSequenceNum: SequenceNum = (std.math.maxInt(u64) >> 8);
pub const kZeroSequenceNum: SequenceNum = 0;
/// Snapshot / read-your-own sentinel: larger than any assigned seq.
pub const kMaxVisibleSeq: SequenceNum = kMaxSequenceNum;

/// Internal record kinds (Pebble InternalKeyKind subset).
pub const Kind = enum(u8) {
    set = 1,
    merge = 2,
    del = 4,
    singledel = 5,
    rangedel = 6,
    deletesized = 7,
    _,

    /// Map a raw ValueType byte to `Kind`, or null for unknown. Why: keeps on-disk value types decodable without a lookup table; null rejects corruption.
    pub fn fromInt(v: u8) ?Kind {
        return std.enums.fromInt(Kind, v);
    }
};

/// Encoded trailer length in bytes appended to every internal key.
pub const trailer_len: usize = 8;

/// Compare two user keys bytewise.
/// Bytewise user-key ordering.
pub fn compareUser(a: []const u8, b: []const u8) std.math.Order {
    return std.mem.order(u8, a, b);
}

/// Pack seq + kind into trailer.
/// Pack `(seq, kind)` into the 8-byte trailer word.
pub fn packTrailer(seq: SequenceNum, kind: Kind) u64 {
    std.debug.assert(seq <= kMaxSequenceNum);
    return (seq << 8) | @as(u64, @intFromEnum(kind));
}

/// Split an 8-byte trailer word into seq + kind. Contract: kind defaults to `.set` if the low byte is unknown (forward-compat).
pub fn unpackTrailer(trailer: u64) struct { seq: SequenceNum, kind: Kind } {
    const kind_int: u8 = @truncate(trailer & 0xff);
    const seq: SequenceNum = trailer >> 8;
    const kind: Kind = Kind.fromInt(kind_int) orelse .set;
    return .{ .seq = seq, .kind = kind };
}

/// Write packed trailer into `buf` (little-endian). Obligation: `buf` must be at least 8 bytes; used by every internal-key encoder.
pub fn encodeTrailer(buf: *[8]u8, seq: SequenceNum, kind: Kind) void {
    std.mem.writeInt(u64, buf, packTrailer(seq, kind), .little);
}

/// Owned internal key.
pub const InternalKey = struct {
    user_key: []u8,
    seq: SequenceNum,
    kind: Kind,

    /// Allocate an owned internal key (user_key duped). Failure: OutOfMemory. Interaction: pairs with `deinit`.
    pub fn init(allocator: std.mem.Allocator, user_key: []const u8, seq: SequenceNum, kind: Kind) !InternalKey {
        const duped = try allocator.dupe(u8, user_key);
        return .{ .user_key = duped, .seq = seq, .kind = kind };
    }

    /// Free owned user_key and invalidate self.
    pub fn deinit(self: *InternalKey, allocator: std.mem.Allocator) void {
        allocator.free(self.user_key);
        self.* = undefined;
    }

    /// Deep-copy an internal key into fresh allocation.
    pub fn clone(self: *const InternalKey, allocator: std.mem.Allocator) !InternalKey {
        return init(allocator, self.user_key, self.seq, self.kind);
    }

    /// Encoded size = user_key.len + 8 (trailer).
    pub fn encodedLen(self: *const InternalKey) usize {
        return self.user_key.len + trailer_len;
    }

    /// Allocate and return the encoded internal key (user + trailer). Caller owns result.
    pub fn encode(self: *const InternalKey, allocator: std.mem.Allocator) ![]u8 {
        const out = try allocator.alloc(u8, self.encodedLen());
        @memcpy(out[0..self.user_key.len], self.user_key);
        encodeTrailer(out[self.user_key.len..][0..8], self.seq, self.kind);
        return out;
    }

    /// Decode from encoded form (borrows nothing; allocates user_key).
    pub fn decode(allocator: std.mem.Allocator, enc: []const u8) !InternalKey {
        if (enc.len < trailer_len) return error.InvalidKey;
        const ulen = enc.len - trailer_len;
        const trailer = std.mem.readInt(u64, enc[ulen..][0..8], .little);
        const u = unpackTrailer(trailer);
        return init(allocator, enc[0..ulen], u.seq, u.kind);
    }

    /// Decode without allocating (returns slices into enc).
    pub fn decodeBorrowed(enc: []const u8) !struct { user_key: []const u8, seq: SequenceNum, kind: Kind } {
        if (enc.len < trailer_len) return error.InvalidKey;
        const ulen = enc.len - trailer_len;
        const trailer = std.mem.readInt(u64, enc[ulen..][0..8], .little);
        const u = unpackTrailer(trailer);
        return .{ .user_key = enc[0..ulen], .seq = u.seq, .kind = u.kind };
    }

    /// Total order: user asc, seq desc, kind desc.
    pub fn compare(a: *const InternalKey, b: *const InternalKey) std.math.Order {
        const u = compareUser(a.user_key, b.user_key);
        if (u != .eq) return u;
        if (a.seq != b.seq) return if (a.seq > b.seq) std.math.Order.lt else std.math.Order.gt;
        const ka: u8 = @intFromEnum(a.kind);
        const kb: u8 = @intFromEnum(b.kind);
        if (ka == kb) return .eq;
        return if (ka > kb) std.math.Order.lt else std.math.Order.gt;
    }

    /// Compare two encoded internal keys without decoding/allocation. Why: hot path in SSTable binary search; malformed inputs sort as extremes rather than erroring.
    pub fn compareEncoded(a_enc: []const u8, b_enc: []const u8) std.math.Order {
        const a = decodeBorrowed(a_enc) catch return .lt;
        const b = decodeBorrowed(b_enc) catch return .gt;
        const u = compareUser(a.user_key, b.user_key);
        if (u != .eq) return u;
        if (a.seq != b.seq) return if (a.seq > b.seq) std.math.Order.lt else std.math.Order.gt;
        const ka: u8 = @intFromEnum(a.kind);
        const kb: u8 = @intFromEnum(b.kind);
        if (ka == kb) return .eq;
        return if (ka > kb) std.math.Order.lt else std.math.Order.gt;
    }

    /// Is `self` visible at `snapshot` (self.seq <= snapshot)?
    pub fn visible(self: *const InternalKey, snapshot: SequenceNum) bool {
        return self.seq <= snapshot;
    }
};

/// Default bytewise comparator (Pebble DefaultComparer analogue).
pub const DefaultComparator = struct {
    /// Bytewise user-key comparison used as the default comparator.
    pub fn compare(a: []const u8, b: []const u8) std.math.Order {
        return compareUser(a, b);
    }

    /// Comparator identity string (persisted in metadata for cross-implementation checks).
    pub fn name() []const u8 {
        return "leveldb.BytewiseComparator";
    }
};

/// Borrowed merge-chain segment from one LSM level (see `MemTable.getChain`).
/// A point read folds segments newest-level-first until one terminates: a
/// merge-only segment continues the search into deeper levels, while a
/// SET/DEL segment ends it. Slices borrow from the level's storage.
pub const Chain = struct {
    merges: std.ArrayList([]const u8) = .empty, // borrowed operands, newest-first
    base: ?[]const u8 = null, // borrowed SET value
    deleted: bool = false, // terminated by a tombstone
    terminated: bool = false, // hit a SET or DEL in this level

    /// Free the borrowed-merge list storage (not the borrowed slices).
    pub fn deinit(self: *Chain, allocator: std.mem.Allocator) void {
        self.merges.deinit(allocator);
    }
};

/// Borrowed point-lookup hit shared by the memtable index backends
/// (`skiplist.SkipList.get`, `rbtree.RBTree.get`). Slices borrow from the
/// index; the named type keeps the two backends switch-compatible.
pub const VersionHit = struct {
    enc_key: []const u8,
    value: []const u8,
    seq: SequenceNum,
    kind: Kind,
};

test "trailer pack/unpack roundtrip" {
    const t = packTrailer(12345, .set);
    const u = unpackTrailer(t);
    try std.testing.expectEqual(@as(SequenceNum, 12345), u.seq);
    try std.testing.expectEqual(Kind.set, u.kind);
}

test "internal key ordering: user asc, seq desc" {
    const gpa = std.testing.allocator;
    var a = try InternalKey.init(gpa, "foo", 10, .set);
    defer a.deinit(gpa);
    var b = try InternalKey.init(gpa, "foo", 9, .set);
    defer b.deinit(gpa);
    var c = try InternalKey.init(gpa, "bar", 100, .set);
    defer c.deinit(gpa);
    // same user, higher seq sorts first (lt)
    try std.testing.expectEqual(std.math.Order.lt, InternalKey.compare(&a, &b));
    try std.testing.expectEqual(std.math.Order.gt, InternalKey.compare(&b, &a));
    // user ordering dominates
    try std.testing.expectEqual(std.math.Order.gt, InternalKey.compare(&a, &c));
}

test "internal key encode/decode roundtrip" {
    const gpa = std.testing.allocator;
    var k = try InternalKey.init(gpa, "hello-world", 42, .del);
    defer k.deinit(gpa);
    const enc = try k.encode(gpa);
    defer gpa.free(enc);
    var k2 = try InternalKey.decode(gpa, enc);
    defer k2.deinit(gpa);
    try std.testing.expectEqualStrings(k.user_key, k2.user_key);
    try std.testing.expectEqual(k.seq, k2.seq);
    try std.testing.expectEqual(k.kind, k2.kind);
}

test "kind fromInt" {
    try std.testing.expectEqual(Kind.set, Kind.fromInt(1).?);
    try std.testing.expectEqual(Kind.del, Kind.fromInt(4).?);
    // Non-exhaustive enum: unknown values map to `._` tag, never null.
    const unknown = Kind.fromInt(99).?;
    try std.testing.expect(@intFromEnum(unknown) == 99);
}
