//! Blob files: large-value separation (value-separation analogue).
//! Values >= threshold are stored in `BLOB-<num>.blob` records; SSTs keep
//! a 44-byte handle. Handles carry magic + CRC so inline values colliding
//! with the magic are detected (fail-open to inline on resolve failure).
//!
//! NOTE: magic `"\x00__furnace_blob1"` is a FurnaceDB fork identifier.
//! Databases written by pebble-zig (`__pebble_blob_v1` handles) are NOT
//! readable after this rename (thorough-rename policy).
//!
//! # 为什么要把大值分离到 blob 文件
//!
//! SSTable 的读/写/compaction 都以“块”为单位；一个巨大的 value 会
//! 把整个 data block 撑大，导致每次读都要解压/传输大块，compaction
//! 反复拷贝大值，写放大严重。把大值移到独立的 blob 文件，SST 只留
//! 44 字节句柄，热路径的块保持小而密；blob 文件 append-only，GC 在
//! compaction 时回收无引用的旧 blob。
//!
//! # 比喻
//!
//! 像图书馆把超大附录单独装订成册，正书里只放一张“附录册号+页码”
//! 的卡片。查书时先看卡片，必要时再去附录室取；整理书架时不必搬动
//! 附录册。
//!
//! # 明确不做
//!
//! - 不做随机更新：blob 文件只 append，修改靠写新 record + 新 handle。
//! - 不做跨文件引用校验 beyond CRC：handle 的 file_num/offset 由写入方
//!   保证；读失败按 Corruption 处理。
//! - 不做压缩选择 beyond 传入 codec：appendRecord 接受 comp 参数。
//! - 不做 GC 本身：GC 由 compaction/DB 层决定何时删旧 blob 文件。
//!
//! # 不变量
//!
//! - handle 固定 44 字节，magic 前 16 字节；CRC 覆盖前 40 字节。
//! - record 的 CRC 覆盖 `key_len..stored` 末尾（不含 CRC 字段本身）。
//! - append 返回 record 起始偏移，handle 存该偏移；读时按 offset 定位。
//! - codec 字节只允许 0/1/3（none/snappy/lz4）；其它值视为 Corruption。
//! - `decode` 对长度/CRC/magic 任一不匹配返回 null，调用方 fail-open
//!   到 inline value。
//!
//! # BlobHandle 物理布局 (44 字节, little-endian)
//!
//!    +--------+----------+----------+----------+----------+
//!    | magic  | file_num | offset   | len      | crc32c   |
//!    | 16 B   | u64      | u64      | u64      | u32 (masked)
//!    +--------+----------+----------+----------+----------+
//!    0        16         24         32         40         44
//!    CRC 覆盖偏移 0..40（magic+三字段），防止句柄被篡改后指向错误位置。
//!
//! # Blob record 物理布局 (append-only, 一个 record 紧跟一个)
//!
//!    +---------+------+-----+--------+--------+---------+---------+--------+
//!    | key_len | key  | seq | codec  | val_len| stored  | crc32c  |
//!    | varint  | key_len B | u64 | u8     | varint | val_len B | u32 masked
//!    +---------+------+-----+--------+--------+---------+---------+--------+
//!    record_start                                    pos (CRC end)  +4
//!    CRC 覆盖从 record_start 到 stored 末尾（不含 CRC 字段）。
//!    `stored` 是 value 按 codec 压缩后的字节；handle.len 存原始长度。
//!
//! # BLOB 文件命名
//!
//!    <dirname>/BLOB-<file_num>.blob
//!    文件内是 record 的顺序拼接，无全局 header/footer；定位完全靠
//!    handle.offset + record 自描述长度。

const std = @import("std");
const util = @import("util.zig");
const compression_mod = @import("compression.zig");

pub const magic: []const u8 = "\x00__furnace_blob1";
pub const handle_len: usize = 16 + 8 + 8 + 8 + 4;

/// Reference to an externalized value: magic + file/offset/len + CRC.
/// Stored inline in SSTs in place of large values.
pub const BlobHandle = struct {
    /// Blob file number.
    file_num: u64,
    /// Byte offset of the record within the file.
    offset: u64,
    /// Uncompressed value length.
    len: u64,

    /// Serialize into a fixed-size inline handle.
    pub fn encode(self: *const BlobHandle, out: *[handle_len]u8) void {
        @memcpy(out[0..16], magic[0..16]);
        std.mem.writeInt(u64, out[16..24], self.file_num, .little);
        std.mem.writeInt(u64, out[24..32], self.offset, .little);
        std.mem.writeInt(u64, out[32..40], self.len, .little);
        const c = util.maskCrc(util.crc32c(out[0..40], 0));
        std.mem.writeInt(u32, out[40..44], c, .little);
    }

    /// Parse and CRC-verify an inline handle (null when not a handle).
    pub fn decode(value: []const u8) ?BlobHandle {
        if (value.len != handle_len) return null;
        if (!std.mem.eql(u8, value[0..16], magic[0..16])) return null;
        const want = std.mem.readInt(u32, value[40..44], .little);
        if (util.maskCrc(util.crc32c(value[0..40], 0)) != want) return null;
        return .{
            .file_num = std.mem.readInt(u64, value[16..24], .little),
            .offset = std.mem.readInt(u64, value[24..32], .little),
            .len = std.mem.readInt(u64, value[32..40], .little),
        };
    }
};

/// Owned `BLOB-<num>.blob` path inside `dirname` (caller frees).
pub fn blobPath(gpa: std.mem.Allocator, dirname: []const u8, file_num: u64) ![]u8 {
    var fb: [64]u8 = undefined;
    const name = try std.fmt.bufPrint(&fb, "BLOB-{d}.blob", .{file_num});
    return util.joinPath(gpa, dirname, name);
}

/// Append a record: key_len + key + seq u64 + codec u8 + val_len + stored + masked crc.
/// `stored` is the value compressed with `comp` (none/snappy/lz4). Handles keep
/// the uncompressed length. Returns record offset (for handles).
pub fn appendRecord(
    gpa: std.mem.Allocator,
    io: std.Io,
    dir: std.Io.Dir,
    dirname: []const u8,
    file_num: u64,
    key: []const u8,
    seq: u64,
    value: []const u8,
    comp: compression_mod.Compression,
    zstd_level: i32,
) !u64 {
    const path = try blobPath(gpa, dirname, file_num);
    defer gpa.free(path);
    // Encode first, then append positionally at end-of-file: no full
    // read-modify-write cycle per record.
    var rec: std.ArrayList(u8) = .empty;
    defer rec.deinit(gpa);
    try encodeRecord(&rec, gpa, key, seq, value, comp, zstd_level);
    var f = dir.openFile(io, path, .{ .mode = .write_only }) catch |err| switch (err) {
        error.FileNotFound => try dir.createFile(io, path, .{}),
        else => |e| return e,
    };
    defer f.close(io);
    const st = try f.stat(io);
    try f.writePositionalAll(io, rec.items, st.size);
    // Durable: blob records back SST handles referenced by the manifest.
    try f.sync(io);
    return st.size;
}

fn encodeRecord(buf: *std.ArrayList(u8), gpa: std.mem.Allocator, key: []const u8, seq: u64, value: []const u8, comp: compression_mod.Compression, zstd_level: i32) !void {
    const start = buf.items.len;
    try util.encodeUvarint(buf, gpa, key.len);
    try buf.appendSlice(gpa, key);
    var b8: [8]u8 = undefined;
    std.mem.writeInt(u64, &b8, seq, .little);
    try buf.appendSlice(gpa, &b8);
    try buf.append(gpa, comp.toU8());
    const stored = try compression_mod.compressLevel(gpa, comp, value, zstd_level);
    defer gpa.free(stored);
    try util.encodeUvarint(buf, gpa, stored.len);
    try buf.appendSlice(gpa, stored);
    const c = util.maskCrc(util.crc32c(buf.items[start..], 0));
    var cb: [4]u8 = undefined;
    std.mem.writeInt(u32, &cb, c, .little);
    try buf.appendSlice(gpa, &cb);
}

/// One validated blob record with owned buffers.
pub const Record = struct {
    /// Owned user key.
    key: []u8,
    /// Sequence number of the originating write.
    seq: u64,
    /// Owned decompressed value.
    value: []u8,
};

/// Read, CRC-verify and decompress one record (owned key/value).
pub fn readRecord(gpa: std.mem.Allocator, io: std.Io, dir: std.Io.Dir, dirname: []const u8, file_num: u64, offset: u64) !Record {
    const path = try blobPath(gpa, dirname, file_num);
    defer gpa.free(path);
    const data = try dir.readFileAlloc(io, path, gpa, .unlimited);
    defer gpa.free(data);
    return readRecordFromData(gpa, data, offset);
}

/// Parse + validate one record from a whole-file image (owned key/value).
/// Split out so callers can serve records from a cached file image.
pub fn readRecordFromData(gpa: std.mem.Allocator, data: []const u8, offset: u64) !Record {
    if (offset >= data.len) return error.Corruption;
    var pos: usize = @intCast(offset);
    const rec_start = pos;
    const kl = try util.decodeUvarint(data[pos..]);
    pos += kl.len;
    const ks = try util.checkedSlice(data, pos, kl.value);
    pos += ks.len;
    const kd = try gpa.dupe(u8, ks);
    errdefer gpa.free(kd);
    if (pos + 8 > data.len) {
        gpa.free(kd);
        return error.Corruption;
    }
    const sq = std.mem.readInt(u64, data[pos..][0..8], .little);
    pos += 8;
    if (pos + 1 > data.len) {
        gpa.free(kd);
        return error.Corruption;
    }
    const codec = data[pos];
    pos += 1;
    if (codec != 0 and codec != 1 and codec != 3) {
        gpa.free(kd);
        return error.Corruption;
    }
    const vl = try util.decodeUvarint(data[pos..]);
    pos += vl.len;
    const stored = util.checkedSlice(data, pos, vl.value) catch |err| {
        gpa.free(kd);
        return err;
    };
    pos += stored.len;
    if (pos + 4 > data.len) {
        gpa.free(kd);
        return error.Corruption;
    }
    const want = std.mem.readInt(u32, data[pos..][0..4], .little);
    if (util.maskCrc(util.crc32c(data[rec_start..pos], 0)) != want) {
        gpa.free(kd);
        return error.Corruption;
    }
    const comp = compression_mod.Compression.fromU8(codec);
    const vd = try compression_mod.decompress(gpa, comp, stored);
    errdefer gpa.free(vd);
    return .{ .key = kd, .seq = sq, .value = vd };
}

test "blob handle encode/decode" {
    var out: [handle_len]u8 = undefined;
    const h = BlobHandle{ .file_num = 7, .offset = 1234, .len = 56 };
    h.encode(&out);
    const back = BlobHandle.decode(&out).?;
    try std.testing.expectEqual(@as(u64, 7), back.file_num);
    try std.testing.expectEqual(@as(u64, 1234), back.offset);
    try std.testing.expectEqual(@as(u64, 56), back.len);
    // Inline values don't decode.
    try std.testing.expect(BlobHandle.decode("hello") == null);
    var zeros: [handle_len]u8 = std.mem.zeroes([handle_len]u8);
    try std.testing.expect(BlobHandle.decode(&zeros) == null);
}

test "blob append/read roundtrip" {
    const gpa = std.testing.allocator;
    const io = std.testing.io;
    const dir = std.Io.Dir.cwd();
    const dirname = "test-blob-001";
    dir.createDirPath(io, dirname) catch |err| switch (err) {
        error.PathAlreadyExists => {},
        else => |e| return e,
    };
    defer dir.deleteTree(io, dirname) catch {};
    const off = try appendRecord(gpa, io, dir, dirname, 1, "k", 42, "large-value-here", .none, 3);
    const rec = try readRecord(gpa, io, dir, dirname, 1, off);
    defer gpa.free(rec.key);
    defer gpa.free(rec.value);
    try std.testing.expectEqualStrings("k", rec.key);
    try std.testing.expectEqual(@as(u64, 42), rec.seq);
    try std.testing.expectEqualStrings("large-value-here", rec.value);
}

test "blob snappy record roundtrip" {
    const gpa = std.testing.allocator;
    const io = std.testing.io;
    const dir = std.Io.Dir.cwd();
    const dirname = "test-blob-snappy-001";
    dir.createDirPath(io, dirname) catch |err| switch (err) {
        error.PathAlreadyExists => {},
        else => |e| return e,
    };
    defer dir.deleteTree(io, dirname) catch {};
    var big: [512]u8 = undefined;
    @memset(&big, 'q');
    const off = try appendRecord(gpa, io, dir, dirname, 1, "big", 7, &big, .snappy, 3);
    const rec = try readRecord(gpa, io, dir, dirname, 1, off);
    defer gpa.free(rec.key);
    defer gpa.free(rec.value);
    try std.testing.expectEqualSlices(u8, &big, rec.value);
}
