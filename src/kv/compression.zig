//! Compression abstraction. Mirrors Pebble's table compression options
//! (NoCompression, Snappy, Zstd, LZ4). `none` is identity; `snappy` uses the
//! in-repo block-format codec (golang/snappy compatible); `lz4` uses the
//! in-repo raw-block codec (framing is ours: varint len + raw LZ4 block);
//! `zstd` loads the system library at runtime (see `zstd.zig`) and fails
//! loudly with `error.UnsupportedCompression` where it is absent.

const std = @import("std");
const snappy = @import("snappy.zig");
const lz4 = @import("lz4.zig");
const zstd = @import("zstd.zig");

/// Block codec selector. `zstd` availability is runtime-dependent
/// (`zstd.available()`); the rest are always implemented.
pub const Compression = enum(u8) {
    none = 0,
    snappy = 1,
    zstd = 2,
    lz4 = 3,
    _,

    /// Human-readable codec name.
    pub fn name(self: Compression) []const u8 {
        return switch (self) {
            .none => "NoCompression",
            .snappy => "Snappy",
            .zstd => "Zstd",
            .lz4 => "LZ4",
            _ => "Unknown",
        };
    }

    /// True for usable codecs. `zstd` probes the runtime library, so this
    /// can differ between machines (and between static/dynamic binaries).
    pub fn isSupported(self: Compression) bool {
        return switch (self) {
            .none, .snappy, .lz4 => true,
            .zstd => zstd.available(),
            _ => false,
        };
    }

    /// Block-trailer tag byte.
    pub fn toU8(self: Compression) u8 {
        return @intFromEnum(self);
    }

    /// Parse a trailer tag. Unknown tags map to `.none`, so callers must
    /// guard the raw byte first when that would be unsound.
    pub fn fromU8(v: u8) Compression {
        return std.enums.fromInt(Compression, v) orelse .none;
    }
};

/// Compress a block with the given codec (owned output).
/// Allocator-first, per std convention (`allocPrint`, `dupe`, ...).
/// zstd uses level 3; pass an explicit level via `compressLevel`.
pub fn compress(allocator: std.mem.Allocator, c: Compression, input: []const u8) ![]u8 {
    return compressLevel(allocator, c, input, 3);
}

/// Level-aware compress (level only affects zstd, clamped to [1, 22]).
pub fn compressLevel(allocator: std.mem.Allocator, c: Compression, input: []const u8, zstd_level: i32) ![]u8 {
    switch (c) {
        .none => return allocator.dupe(u8, input),
        .snappy => return snappy.encode(allocator, input),
        .lz4 => return lz4.encode(allocator, input),
        .zstd => return zstd.encodeLevel(allocator, input, zstd_level),
        _ => return error.UnsupportedCompression,
    }
}

/// Decompress a block with the given codec (owned output).
pub fn decompress(allocator: std.mem.Allocator, c: Compression, input: []const u8) ![]u8 {
    switch (c) {
        .none => return allocator.dupe(u8, input),
        .snappy => return snappy.decode(allocator, input),
        .lz4 => return lz4.decode(allocator, input),
        .zstd => return zstd.decode(allocator, input),
        _ => return error.UnsupportedCompression,
    }
}

test "none roundtrips" {
    const gpa = std.testing.allocator;
    const out = try compress(gpa, .none, "hello");
    defer gpa.free(out);
    try std.testing.expectEqualStrings("hello", out);
    const back = try decompress(gpa, .none, out);
    defer gpa.free(back);
    try std.testing.expectEqualStrings("hello", back);
}

test "snappy roundtrips via facade" {
    const gpa = std.testing.allocator;
    const enc = try compress(gpa, .snappy, "hello snappy world hello");
    defer gpa.free(enc);
    const dec = try decompress(gpa, .snappy, enc);
    defer gpa.free(dec);
    try std.testing.expectEqualStrings("hello snappy world hello", dec);
}

test "lz4 roundtrips via facade" {
    const gpa = std.testing.allocator;
    const enc = try compress(gpa, .lz4, "hello lz4 world hello lz4");
    defer gpa.free(enc);
    const dec = try decompress(gpa, .lz4, enc);
    defer gpa.free(dec);
    try std.testing.expectEqualStrings("hello lz4 world hello lz4", dec);
}

test "zstd roundtrips via facade when available" {
    const gpa = std.testing.allocator;
    if (!zstd.available()) return error.SkipZigTest;
    try std.testing.expect(Compression.zstd.isSupported());
    const enc = try compress(gpa, .zstd, "hello zstd world hello zstd");
    defer gpa.free(enc);
    const dec = try decompress(gpa, .zstd, enc);
    defer gpa.free(dec);
    try std.testing.expectEqualStrings("hello zstd world hello zstd", dec);
}

test "zstd levels roundtrip and clamp" {
    const gpa = std.testing.allocator;
    if (!zstd.available()) return error.SkipZigTest;
    for ([_]i32{ 1, 3, 19, 100, -5 }) |lvl| {
        const enc = try compressLevel(gpa, .zstd, "hello zstd world hello zstd", lvl);
        defer gpa.free(enc);
        const dec = try decompress(gpa, .zstd, enc);
        defer gpa.free(dec);
        try std.testing.expectEqualStrings("hello zstd world hello zstd", dec);
    }
}

test "codecs report names and support" {
    try std.testing.expectEqualStrings("Snappy", Compression.snappy.name());
    try std.testing.expect(Compression.snappy.isSupported());
    try std.testing.expect(Compression.lz4.isSupported());
    try std.testing.expect(Compression.none.isSupported());
    // zstd support is environment-dependent; both answers are valid as long
    // as facade and probe agree with each other.
    try std.testing.expectEqual(zstd.available(), Compression.zstd.isSupported());
    // Unknown tags stay unsupported and fail loudly.
    const bogus: Compression = @enumFromInt(@as(u8, 9));
    try std.testing.expect(!bogus.isSupported());
    const gpa = std.testing.allocator;
    try std.testing.expectError(error.UnsupportedCompression, compress(gpa, bogus, "x"));
    try std.testing.expectError(error.UnsupportedCompression, decompress(gpa, bogus, "x"));
}
