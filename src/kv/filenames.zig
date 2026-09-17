//! Filenames: DB file type parsing/formatting.
//! Mirrors Pebble's filenames.go (CURRENT, MANIFEST, WAL log, SST table,
//! OPTIONS). zig-modern: pure functions, caller-owned outputs.

const std = @import("std");

/// Database file kinds recognized by `parse`.
pub const FileType = enum {
    manifest,
    current,
    wal_log,
    sstable,
    options,
    unknown,
};

/// Result of parsing a database file basename.
pub const ParsedFile = struct {
    ftype: FileType,
    file_num: u64,
};

/// Parse a basename like "MANIFEST", "CURRENT", "000123.log", "000123.sst", "OPTIONS".
/// Classify a database file basename (never fails; unknown -> `.unknown`).
pub fn parse(basename: []const u8) ParsedFile {
    if (std.mem.eql(u8, basename, "MANIFEST")) return .{ .ftype = .manifest, .file_num = 0 };
    if (std.mem.eql(u8, basename, "CURRENT")) return .{ .ftype = .current, .file_num = 0 };
    if (std.mem.eql(u8, basename, "OPTIONS")) return .{ .ftype = .options, .file_num = 0 };
    if (basename.len > 4 and std.mem.eql(u8, basename[basename.len - 4 ..], ".log")) {
        const num = std.fmt.parseInt(u64, basename[0 .. basename.len - 4], 10) catch return .{ .ftype = .unknown, .file_num = 0 };
        return .{ .ftype = .wal_log, .file_num = num };
    }
    if (basename.len > 4 and std.mem.eql(u8, basename[basename.len - 4 ..], ".sst")) {
        const num = std.fmt.parseInt(u64, basename[0 .. basename.len - 4], 10) catch return .{ .ftype = .unknown, .file_num = 0 };
        return .{ .ftype = .sstable, .file_num = num };
    }
    return .{ .ftype = .unknown, .file_num = 0 };
}

/// Owned `<num>.sst` basename (caller frees).
pub fn formatSst(gpa: std.mem.Allocator, file_num: u64) ![]u8 {
    return std.fmt.allocPrint(gpa, "{d}.sst", .{file_num});
}

/// Owned `<num>.log` basename (caller frees).
pub fn formatLog(gpa: std.mem.Allocator, file_num: u64) ![]u8 {
    return std.fmt.allocPrint(gpa, "{d}.log", .{file_num});
}

test "parse filenames" {
    try std.testing.expectEqual(FileType.manifest, parse("MANIFEST").ftype);
    try std.testing.expectEqual(FileType.current, parse("CURRENT").ftype);
    try std.testing.expectEqual(FileType.wal_log, parse("12.log").ftype);
    try std.testing.expectEqual(@as(u64, 12), parse("12.log").file_num);
    try std.testing.expectEqual(FileType.sstable, parse("7.sst").ftype);
    try std.testing.expectEqual(@as(u64, 7), parse("7.sst").file_num);
    try std.testing.expectEqual(FileType.unknown, parse("junk").ftype);
    try std.testing.expectEqual(FileType.unknown, parse("abc.sst").ftype);
}

test "format helpers" {
    const gpa = std.testing.allocator;
    const s = try formatSst(gpa, 5);
    defer gpa.free(s);
    try std.testing.expectEqualStrings("5.sst", s);
    const l = try formatLog(gpa, 9);
    defer gpa.free(l);
    try std.testing.expectEqualStrings("9.log", l);
}
