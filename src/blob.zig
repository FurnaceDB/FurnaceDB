//! Blob files: large-value separation (value-separation analogue).
//! Values >= threshold are stored in `BLOB-<num>.blob` records; SSTs keep
//! a 44-byte handle. Handles carry magic + CRC so inline values colliding
//! with the magic are detected (fail-open to inline on resolve failure).
//!
//! NOTE: magic `"\x00__furnace_blob1"` is a FurnaceDB fork identifier.
//! Databases written by pebble-zig (`__pebble_blob_v1` handles) are NOT
//! readable after this rename (thorough-rename policy).

const std = @import("std");
const util = @import("util.zig");
const compression_mod = @import("compression.zig");

pub const magic: []const u8 = "\x00__furnace_blob1";
pub const handle_len: usize = 16 + 8 + 8 + 8 + 4;

/// Reference to an externalized value: magic + file/offset/len + CRC.
/// Stored inline in SSTs in place of large values.
pub const BlobHandle = struct {
    file_num: u64,
    offset: u64,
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
pub const Record = struct { key: []u8, seq: u64, value: []u8 };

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
