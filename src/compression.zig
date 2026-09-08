//! Compression abstraction. Mirrors Pebble's table compression options
//! (NoCompression, Snappy, Zstd, LZ4). `none` is identity; `snappy` uses the
//! in-repo block-format codec (golang/snappy compatible); `lz4` uses the
//! in-repo raw-block codec (framing is ours: varint len + raw LZ4 block).
//! Zstd remains an explicit stub (external-dependency sized; Pebble itself
//! vendors it via klauspost/compress).

const std = @import("std");
const snappy = @import("snappy.zig");
const lz4 = @import("lz4.zig");

pub const Compression = enum(u8) {
    none = 0,
    snappy = 1,
    zstd = 2,
    lz4 = 3,
    _,

    pub fn name(self: Compression) []const u8 {
        return switch (self) {
            .none => "NoCompression",
            .snappy => "Snappy",
            .zstd => "Zstd",
            .lz4 => "LZ4",
            _ => "Unknown",
        };
    }

    pub fn isSupported(self: Compression) bool {
        return self == .none or self == .snappy or self == .lz4;
    }

    pub fn toU8(self: Compression) u8 {
        return @intFromEnum(self);
    }

    pub fn fromU8(v: u8) Compression {
        return std.enums.fromInt(Compression, v) orelse .none;
    }
};

/// Compress a block with the given codec (owned output).
/// Allocator-first, per std convention (`allocPrint`, `dupe`, ...).
pub fn compress(allocator: std.mem.Allocator, c: Compression, input: []const u8) ![]u8 {
    switch (c) {
        .none => return allocator.dupe(u8, input),
        .snappy => return snappy.encode(allocator, input),
        .lz4 => return lz4.encode(allocator, input),
        else => return error.UnsupportedCompression,
    }
}

/// Decompress a block with the given codec (owned output).
pub fn decompress(allocator: std.mem.Allocator, c: Compression, input: []const u8) ![]u8 {
    switch (c) {
        .none => return allocator.dupe(u8, input),
        .snappy => return snappy.decode(allocator, input),
        .lz4 => return lz4.decode(allocator, input),
        else => return error.UnsupportedCompression,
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

test "unsupported returns error" {
    const gpa = std.testing.allocator;
    try std.testing.expectError(error.UnsupportedCompression, compress(gpa, .zstd, "x"));
    try std.testing.expectError(error.UnsupportedCompression, decompress(gpa, .zstd, "x"));
    try std.testing.expectEqualStrings("Snappy", Compression.snappy.name());
    try std.testing.expect(Compression.snappy.isSupported());
    try std.testing.expect(Compression.lz4.isSupported());
    try std.testing.expect(Compression.none.isSupported());
    try std.testing.expect(!Compression.zstd.isSupported());
}
