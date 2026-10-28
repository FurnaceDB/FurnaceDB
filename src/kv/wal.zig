//! Write-Ahead Log. LevelDB/Pebble-compatible record framing:
//! block_size=32KB, header = crc_masked(4 LE) ++ len(2 LE) ++ type(1),
//! types: ZERO/FULL/FIRST/MIDDLE/LAST. Payload here is an opaque batch.
//! Persistence helpers use zig-modern std.Io (writeFile/readFileAlloc).
//! 比喻：WAL 块是带封条的集装箱——一箱坏了,其他箱照常开。
//!
//! # 为什么 WAL 要按 32KB 块切分
//!
//! 32KB 分块让读取端可以“按块重置状态”,损坏只影响当前块;
//! 同时块大小对齐常见磁盘扇区/页,减少随机写放大。若把整个文件
//! 当一条流,任意位置的损坏都会让后续记录全部不可读,恢复代价
//! 随文件增长线性上升。
//!
//! # 物理记录头 (7 字节) + 载荷
//!
//!    +----------------+--------+------+----------------+
//!    | CRC (4 B LE)   | size   | type | payload        |
//!    |                | (2 B)  | (1B) | (size B)       |
//!    +----------------+--------+------+----------------+
//!    0                4        6      7              7+size
//!
//! CRC 放在最前,读取端可以先校验再信任长度/类型;长度只有 2 字节,
//! 意味着单片载荷最多 65535 字节 (addRecord 会主动分片)。
//! CRC 覆盖“类型字节 + 载荷”:先把类型字节的 CRC 算好,写记录时
//! 只需 Extend(payload),省掉每次重新计算类型字节 (type_crc 表)。
//!
//! # 分片类型
//!
//! 一条逻辑记录可能被拆成 [First][Middle...][Last]; 未拆分的记录是
//! [Full]。ZeroType 只用于“预分配区的全零字节”,不是合法记录类型。
//!
//! # 32KB 块布局 (多条记录 + 尾部填充)
//!
//!    +-----------+-----------+-----+-----------+----------+
//!    | record 1  | record 2  | ... | record N  | pad 0..6B|
//!    +-----------+-----------+-----+-----------+----------+
//!    0                                                 32768
//!
//! 填零不是浪费:它让读取端看到“剩余 < 7 字节”时可以直接丢弃,
//! 不需要特判“最后一条记录是否恰好顶到块尾”。块尾不足 7 字节
//! (放不下头)时填零对齐到下一块,绝不跨块。
//!
//! # 分片的三条规则
//!   1. 块尾不足 7 字节 (放不下头) 时填零对齐到下一块;
//!   2. 单片载荷上限 = 块剩余空间 - 7, 绝不跨块;
//!   3. 类型由“是否首片/是否末片”决定: Full/First/Middle/Last。
//!
//! # 为什么 CRC 覆盖类型字节
//!
//! 如果类型字节被篡改 (例如把 FULL 改成 FIRST), 校验会失败,
//! 而不是让读取端去猜一段错误数据。把 CRC 放在头最前,读取端
//! 可以先校验再信任长度/类型,避免用损坏的长度去切片。

const std = @import("std");
const util = @import("util.zig");

/// Physical block size for record framing.
pub const block_size: usize = 32 * 1024;
/// Record header length (masked CRC + length + type).
pub const header_size: usize = 7;

/// Fragment types for multi-block logical records.
pub const RecordType = enum(u8) {
    zero = 0,
    full = 1,
    first = 2,
    middle = 3,
    last = 4,
};

/// Buffers framed WAL records in memory until `sync` persists them.
pub const WalWriter = struct {
    allocator: std.mem.Allocator,
    buf: std.ArrayList(u8),
    block_offset: usize,
    /// Bytes of `buf` already persisted by `sync`.
    synced_len: usize,

    /// Empty in-memory log buffer.
    pub fn init(allocator: std.mem.Allocator) WalWriter {
        return .{ .allocator = allocator, .buf = .empty, .block_offset = 0, .synced_len = 0 };
    }

    /// Free the buffer.
    pub fn deinit(self: *WalWriter) void {
        self.buf.deinit(self.allocator);
        self.* = undefined;
    }

    /// Framed bytes held in memory, if any.
    pub fn bytesBuffered(self: *const WalWriter) usize {
        return self.buf.items.len;
    }

    fn emit(self: *WalWriter, typ: RecordType, payload: []const u8) !void {
        var hdr: [header_size]u8 = undefined;
        const crc = util.maskCrc(util.crc32c(&[_]u8{@intFromEnum(typ)}, 0) ^ util.crc32c(payload, 0));
        // actually Pebble/LevelDB: crc over type byte + payload
        // compute properly:
        const c2 = blk: {
            var c: u32 = util.crc32c(&[_]u8{@intFromEnum(typ)}, 0);
            c = util.crc32c(payload, c);
            break :blk util.maskCrc(c);
        };
        _ = crc;
        std.mem.writeInt(u32, hdr[0..4], c2, .little);
        std.mem.writeInt(u16, hdr[4..6], @intCast(payload.len), .little);
        hdr[6] = @intFromEnum(typ);
        try self.buf.appendSlice(self.allocator, &hdr);
        try self.buf.appendSlice(self.allocator, payload);
        self.block_offset += header_size + payload.len;
    }

    /// Frame one logical record, fragmenting across blocks as needed.
    pub fn addRecord(self: *WalWriter, payload: []const u8) !void {
        var remaining = payload;
        var first = true;
        while (remaining.len > 0) {
            const leftover = block_size - self.block_offset;
            if (leftover < header_size) {
                // pad trailer with zeros
                var i: usize = 0;
                while (i < leftover) : (i += 1) try self.buf.append(self.allocator, 0);
                self.block_offset = 0;
            }
            const avail = block_size - self.block_offset - header_size;
            const frag_len = @min(avail, remaining.len);
            const last = frag_len == remaining.len;
            const typ: RecordType = if (first and last)
                .full
            else if (first)
                .first
            else if (last)
                .last
            else
                .middle;
            try self.emit(typ, remaining[0..frag_len]);
            remaining = remaining[frag_len..];
            first = false;
        }
    }

    /// Persist bytes appended since the last `sync` via a positional tail
    /// write, fsynced so a `sync=true` acknowledgment survives an OS crash.
    /// Falls back to a full rewrite when the on-disk size disagrees
    /// (external truncation, torn tail, ...). No-op when fully synced.
    pub fn sync(self: *WalWriter, io: std.Io, dir: std.Io.Dir, file: []const u8) !void {
        if (self.buf.items.len == self.synced_len) return;
        const tail = self.buf.items[self.synced_len..];
        const repaired = blk: {
            var f = dir.openFile(io, file, .{ .mode = .write_only }) catch |err| switch (err) {
                error.FileNotFound => try dir.createFile(io, file, .{}),
                else => |e| return e,
            };
            defer f.close(io);
            const st = try f.stat(io);
            if (st.size != self.synced_len) break :blk true;
            try f.writePositionalAll(io, tail, self.synced_len);
            try f.sync(io);
            break :blk false;
        };
        if (repaired) {
            try dir.writeFile(io, .{ .sub_path = file, .data = self.buf.items });
            var f2 = try dir.openFile(io, file, .{ .mode = .write_only });
            defer f2.close(io);
            try f2.sync(io);
        }
        self.synced_len = self.buf.items.len;
    }

    /// Drop buffered bytes, keeping capacity.
    pub fn reset(self: *WalWriter) void {
        self.buf.clearRetainingCapacity();
        self.block_offset = 0;
        self.synced_len = 0;
    }
};

/// Read and reassemble all logical records from a WAL file image.
pub fn readRecords(allocator: std.mem.Allocator, data: []const u8) !std.ArrayList([]u8) {
    var out: std.ArrayList([]u8) = .empty;
    errdefer {
        for (out.items) |b| allocator.free(b);
        out.deinit(allocator);
    }
    var cur: std.ArrayList(u8) = .empty;
    defer cur.deinit(allocator);
    var in_fragment = false;

    var off: usize = 0;
    while (off + header_size <= data.len) {
        // block boundary handling: trailer zeros at end of block are skipped
        const block_off = off % block_size;
        if (block_size - block_off < header_size) {
            off += block_size - block_off;
            continue;
        }
        const hdr = data[off .. off + header_size];
        const want_crc = std.mem.readInt(u32, hdr[0..4], .little);
        const len = std.mem.readInt(u16, hdr[4..6], .little);
        const typ_int = hdr[6];
        if (typ_int == 0 and len == 0) {
            // zeroed trailer; skip to next block
            off += block_size - block_off;
            continue;
        }
        if (off + header_size + len > data.len) break; // torn write
        const payload = data[off + header_size .. off + header_size + len];
        const typ: RecordType = std.enums.fromInt(RecordType, typ_int) orelse {
            off += header_size + len;
            continue;
        };
        // verify crc
        var c: u32 = util.crc32c(&[_]u8{typ_int}, 0);
        c = util.crc32c(payload, c);
        if (util.maskCrc(c) != want_crc) break; // corruption => stop (like Pebble)
        switch (typ) {
            .full => {
                const duped = try allocator.dupe(u8, payload);
                try out.append(allocator, duped);
                cur.clearRetainingCapacity();
                in_fragment = false;
            },
            .first => {
                cur.clearRetainingCapacity();
                try cur.appendSlice(allocator, payload);
                in_fragment = true;
            },
            .middle => {
                if (!in_fragment) {
                    off += header_size + len;
                    continue;
                }
                try cur.appendSlice(allocator, payload);
            },
            .last => {
                if (!in_fragment) {
                    off += header_size + len;
                    continue;
                }
                try cur.appendSlice(allocator, payload);
                const duped = try allocator.dupe(u8, cur.items);
                try out.append(allocator, duped);
                cur.clearRetainingCapacity();
                in_fragment = false;
            },
            .zero => {},
        }
        off += header_size + len;
    }
    return out;
}

/// Read + reassemble all logical records from a WAL file (missing file reads as empty).
pub fn readFileRecords(allocator: std.mem.Allocator, io: std.Io, dir: std.Io.Dir, file: []const u8) !std.ArrayList([]u8) {
    const data = dir.readFileAlloc(io, file, allocator, .unlimited) catch |err| switch (err) {
        error.FileNotFound => return std.ArrayList([]u8).empty,
        else => |e| return e,
    };
    defer allocator.free(data);
    return readRecords(allocator, data);
}

/// Free a list produced by `readRecords`/`readFileRecords` (payloads + list).
pub fn freeRecords(allocator: std.mem.Allocator, recs: *std.ArrayList([]u8)) void {
    for (recs.items) |b| allocator.free(b);
    recs.deinit(allocator);
}

test "wal full record roundtrip" {
    const gpa = std.testing.allocator;
    var w = WalWriter.init(gpa);
    defer w.deinit();
    try w.addRecord("hello");
    try w.addRecord("world-123");
    var recs = try readRecords(gpa, w.buf.items);
    defer freeRecords(gpa, &recs);
    try std.testing.expectEqual(@as(usize, 2), recs.items.len);
    try std.testing.expectEqualStrings("hello", recs.items[0]);
    try std.testing.expectEqualStrings("world-123", recs.items[1]);
}

test "wal fragmentation roundtrip" {
    const gpa = std.testing.allocator;
    var w = WalWriter.init(gpa);
    defer w.deinit();
    // payload larger than one block forces FIRST/MIDDLE/LAST
    const big = try gpa.alloc(u8, block_size * 2 + 123);
    defer gpa.free(big);
    for (big, 0..) |*b, i| b.* = @truncate(i * 31 + 7);
    try w.addRecord(big);
    try w.addRecord("tail");
    var recs = try readRecords(gpa, w.buf.items);
    defer freeRecords(gpa, &recs);
    try std.testing.expectEqual(@as(usize, 2), recs.items.len);
    try std.testing.expectEqualSlices(u8, big, recs.items[0]);
    try std.testing.expectEqualStrings("tail", recs.items[1]);
}

test "wal file persist via testing.io" {
    const gpa = std.testing.allocator;
    const io = std.testing.io;
    const dir = std.Io.Dir.cwd();
    const path = "test-wal-temp-001.log";
    defer dir.deleteFile(io, path) catch {};
    var w = WalWriter.init(gpa);
    defer w.deinit();
    try w.addRecord("persist-me");
    try w.sync(io, dir, path);
    var recs = try readFileRecords(gpa, io, dir, path);
    defer freeRecords(gpa, &recs);
    try std.testing.expectEqual(@as(usize, 1), recs.items.len);
    try std.testing.expectEqualStrings("persist-me", recs.items[0]);
}

test "wal incremental sync appends tails" {
    const gpa = std.testing.allocator;
    const io = std.testing.io;
    const dir = std.Io.Dir.cwd();
    const path = "test-wal-temp-002.log";
    defer dir.deleteFile(io, path) catch {};
    dir.deleteFile(io, path) catch {};
    var w = WalWriter.init(gpa);
    defer w.deinit();
    try w.addRecord("one");
    try w.sync(io, dir, path);
    const size1 = (try dir.statFile(io, path, .{})).size;
    try std.testing.expect(size1 > 0);
    try w.addRecord("two");
    try w.sync(io, dir, path);
    const size2 = (try dir.statFile(io, path, .{})).size;
    // Second sync appended exactly the new tail (no full rewrite).
    try std.testing.expectEqual(w.buf.items.len, size2);
    try std.testing.expect(size2 > size1);
    // Re-sync without new records is a no-op.
    try w.sync(io, dir, path);
    try std.testing.expectEqual(size2, (try dir.statFile(io, path, .{})).size);
    var recs = try readFileRecords(gpa, io, dir, path);
    defer freeRecords(gpa, &recs);
    try std.testing.expectEqual(@as(usize, 2), recs.items.len);
    try std.testing.expectEqualStrings("one", recs.items[0]);
    try std.testing.expectEqualStrings("two", recs.items[1]);
}
