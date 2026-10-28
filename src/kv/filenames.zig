//! Filenames: DB file type parsing/formatting.
//! Mirrors Pebble's filenames.go (CURRENT, MANIFEST, WAL log, SST table,
//! OPTIONS). zig-modern: pure functions, caller-owned outputs.
//! 比喻：文件名是库目录的门牌号——不进门就知道谁住哪、能不能拆。
//!
//! # 为什么文件名本身就是元数据
//!
//! 崩溃恢复时,目录里可能散落着 WAL、已提交的 SST、半成品临时文件、
//! 以及 MANIFEST/CURRENT。如果必须打开每个文件才能判断“这是什么”,
//! 恢复就会变慢且容易误判。把种类编码进后缀/固定名,就能在不打开
//! 文件的情况下决定处置策略:
//!   - `.log`  要重放 (WAL, 可能不完整, CRC 截断)
//!   - `.sst`  只读 (已提交的表, 可直接打开)
//!   - `.dbtmp` 可直接删 (半成品, 不参与恢复)
//!   - `MANIFEST`/`CURRENT` 是版本描述与指针,必须先读
//!
//! # 零填充 (%06d) 的意图
//!
//! LevelDB 规范用 `%06d` 把文件号填成 6 位:
//!
//!    dbname/
//!    ├── 000003.log        (%06d.log,   WAL)
//!    ├── 000004.ldb        (%06d.ldb,   SSTable; 旧版 .sst 仍可识别)
//!    ├── MANIFEST-000005   (MANIFEST-%06d, 描述文件)
//!    ├── CURRENT           (固定名, 内容 "MANIFEST-000005\n")
//!    ├── LOCK              (固定名, 进程互斥锁)
//!    ├── LOG               (固定名, info 日志)
//!    ├── LOG.old           (固定名, 轮转后的旧 info 日志)
//!    └── 000006.dbtmp      (%06d.dbtmp, 临时文件, 可直接删)
//!
//! 零填充让文件名字典序与数字序一致: `000009.ldb` 排在 `000010.ldb`
//! 之前,调试/脚本按名字排序时不会出现“10 排在 2 前面”的反直觉结果。
//! 6 位数字就是文件号,与 MANIFEST 的编号同一把尺,一眼对上。
//!
//! 本端口的 `formatSst`/`formatLog` 目前用十进制无前导零 (`{d}.sst`/
//! `{d}.log`),`parse` 识别 `.log`/`.sst`/`MANIFEST`/`CURRENT`/`OPTIONS`;
//! 命名约定本身与 LevelDB 可互读,只是数字宽度不同。
//!
//! # CURRENT 是指针文件
//!
//! `CURRENT` 的内容为 `"MANIFEST-<n>\n"`;崩溃恢复先读 CURRENT,再打开
//! 它指向的 MANIFEST-<n>。把“当前版本号”单独放在一个极小文件里,
//! 是为了原子替换:写新 MANIFEST 成功后再覆盖 CURRENT,崩溃永远停在
//! “旧 CURRENT 指向旧 MANIFEST”或“新 CURRENT 指向新 MANIFEST”,
//! 不会出现“MANIFEST 写了一半”的中间态。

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
