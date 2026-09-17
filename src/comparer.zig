//! Comparer: pluggable key ordering + prefix extraction.
//! Mirrors Pebble's comparer.go (DefaultComparer + custom comparers).
//! zig-modern: function-pointer struct, no globals, explicit allocator.

const std = @import("std");

/// Pluggable key ordering + prefix extraction (Pebble Comparer analogue).
pub const Comparer = struct {
    name: []const u8,
    compare: *const fn (a: []const u8, b: []const u8) std.math.Order,
    split: *const fn (key: []const u8) usize,
    prefix: *const fn (key: []const u8) []const u8,
    separator: ?*const fn (a: []const u8, b: []const u8, dst: *std.ArrayList(u8), gpa: std.mem.Allocator) std.mem.Allocator.Error!void = null,
    successor: ?*const fn (key: []const u8, dst: *std.ArrayList(u8), gpa: std.mem.Allocator) std.mem.Allocator.Error!void = null,

    /// Equality under this comparer's order.
    pub fn equal(self: *const Comparer, a: []const u8, b: []const u8) bool {
        return self.compare(a, b) == .eq;
    }

    /// Strict less-than under this comparer's order.
    pub fn less(self: *const Comparer, a: []const u8, b: []const u8) bool {
        return self.compare(a, b) == .lt;
    }
};

fn bytewiseCompare(a: []const u8, b: []const u8) std.math.Order {
    return std.mem.order(u8, a, b);
}

fn fullSplit(key: []const u8) usize {
    return key.len;
}

fn fullPrefix(key: []const u8) []const u8 {
    return key;
}

/// Bytewise comparer selected by default (`comparer_name` unset/unknown).
pub const default_comparer: Comparer = .{
    .name = "leveldb.BytewiseComparator",
    .compare = bytewiseCompare,
    .split = fullSplit,
    .prefix = fullPrefix,
};

/// Split function for a fixed-N-byte prefix comparer.
pub fn fixedPrefixSplit(comptime n: usize) *const fn ([]const u8) usize {
    const S = struct {
        fn f(key: []const u8) usize {
            return @min(n, key.len);
        }
    };
    return S.f;
}

/// Prefix extractor for a fixed-N-byte prefix comparer.
pub fn fixedPrefixFn(comptime n: usize) *const fn ([]const u8) []const u8 {
    const S = struct {
        fn f(key: []const u8) []const u8 {
            return key[0..@min(n, key.len)];
        }
    };
    return S.f;
}

/// Example: 4-byte fixed prefix comparer.
pub const fixed4_comparer: Comparer = .{
    .name = "test.Fixed4Prefix",
    .compare = bytewiseCompare,
    .split = fixedPrefixSplit(4),
    .prefix = fixedPrefixFn(4),
};

/// Resolve a comparer by name. Unknown names fail open to the default
/// comparer (same policy as `merger.resolve`); use `tryResolve` +
/// `Options.validate` when you want typos to fail loudly. Single source
/// of truth: `Options.comparer()` delegates here.
pub fn resolve(name: []const u8) *const Comparer {
    return tryResolve(name) orelse &default_comparer;
}

/// Strict lookup: null when `name` matches no known comparer.
pub fn tryResolve(name: []const u8) ?*const Comparer {
    if (std.mem.eql(u8, name, fixed4_comparer.name)) return &fixed4_comparer;
    if (std.mem.eql(u8, name, default_comparer.name)) return &default_comparer;
    return null;
}

test "default comparer orders bytewise" {
    try std.testing.expect(default_comparer.compare("a", "b") == .lt);
    try std.testing.expect(default_comparer.compare("b", "a") == .gt);
    try std.testing.expect(default_comparer.compare("a", "a") == .eq);
    try std.testing.expectEqualStrings("leveldb.BytewiseComparator", default_comparer.name);
}

test "fixed prefix comparer" {
    const p = fixed4_comparer.prefix("abcdefgh");
    try std.testing.expectEqualStrings("abcd", p);
    try std.testing.expectEqual(@as(usize, 4), fixed4_comparer.split("abcdefgh"));
    try std.testing.expectEqual(@as(usize, 2), fixed4_comparer.split("ab"));
}
