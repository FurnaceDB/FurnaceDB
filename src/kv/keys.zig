//! Internal keys, sequence numbers and comparators.
//! Mirrors Pebble's internal/base + internal/keyspan concepts in zig-modern style.
//! InternalKey encoding: user_key ++ trailer(8 bytes LE).
//! trailer = (seq << 8) | kind. Ordering: user asc, seq desc, kind desc.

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

pub fn unpackTrailer(trailer: u64) struct { seq: SequenceNum, kind: Kind } {
    const kind_int: u8 = @truncate(trailer & 0xff);
    const seq: SequenceNum = trailer >> 8;
    const kind: Kind = Kind.fromInt(kind_int) orelse .set;
    return .{ .seq = seq, .kind = kind };
}

pub fn encodeTrailer(buf: *[8]u8, seq: SequenceNum, kind: Kind) void {
    std.mem.writeInt(u64, buf, packTrailer(seq, kind), .little);
}

/// Owned internal key.
pub const InternalKey = struct {
    user_key: []u8,
    seq: SequenceNum,
    kind: Kind,

    pub fn init(allocator: std.mem.Allocator, user_key: []const u8, seq: SequenceNum, kind: Kind) !InternalKey {
        const duped = try allocator.dupe(u8, user_key);
        return .{ .user_key = duped, .seq = seq, .kind = kind };
    }

    pub fn deinit(self: *InternalKey, allocator: std.mem.Allocator) void {
        allocator.free(self.user_key);
        self.* = undefined;
    }

    pub fn clone(self: *const InternalKey, allocator: std.mem.Allocator) !InternalKey {
        return init(allocator, self.user_key, self.seq, self.kind);
    }

    pub fn encodedLen(self: *const InternalKey) usize {
        return self.user_key.len + trailer_len;
    }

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
    pub fn compare(a: []const u8, b: []const u8) std.math.Order {
        return compareUser(a, b);
    }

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
