//! Snappy block-format 压缩（兼容 golang/snappy，
//! 供 Pebble/RocksDB 表块使用）。仅 raw block 编码
//! （无 stream identifier/header）。zig-modern：显式 allocator，
//! unmanaged 列表，无全局变量。

const std = @import("std");

/// 单个解码 block 的 hostile 输入上界（我们的 block 为 KB 级；
///
/// 更大者视为损坏，绝不分配）。
const max_decode_bytes: usize = 1 << 30;
const max_hash_table_bits: u6 = 14;
const max_hash_table_size: usize = @as(usize, 1) << max_hash_table_bits;
const input_margin: usize = 16 - 1;
const min_non_literal_block_size: usize = 1 + 4 + input_margin;
const max_hash_table_cap: usize = max_hash_table_size;

fn hash4(u: u32, shift: u5) usize {
    // Snappy hash：(u * 0x1e35a7bd) >> shift，表大小 1<<14。
    return @as(usize, (u *% 0x1e35a7bd) >> shift);
}

fn load32(b: []const u8, i: usize) u32 {
    return @as(u32, b[i]) | (@as(u32, b[i + 1]) << 8) | (@as(u32, b[i + 2]) << 16) | (@as(u32, b[i + 3]) << 24);
}

fn emitLiteral(out: *std.ArrayList(u8), gpa: std.mem.Allocator, lit: []const u8) !void {
    const n = lit.len - 1;
    if (n < 60) {
        try out.append(gpa, @as(u8, @intCast(n << 2)));
    } else if (n < 256) {
        try out.append(gpa, 60 << 2);
        try out.append(gpa, @truncate(n));
    } else if (n < 65536) {
        try out.append(gpa, 61 << 2);
        try out.appendSlice(gpa, &[_]u8{ @truncate(n), @truncate(n >> 8) });
    } else if (n < 16777216) {
        try out.append(gpa, 62 << 2);
        try out.appendSlice(gpa, &[_]u8{ @truncate(n), @truncate(n >> 8), @truncate(n >> 16) });
    } else {
        try out.append(gpa, 63 << 2);
        try out.appendSlice(gpa, &[_]u8{ @truncate(n), @truncate(n >> 8), @truncate(n >> 16), @truncate(n >> 24) });
    }
    try out.appendSlice(gpa, lit);
}

fn emitCopyLessThan64(out: *std.ArrayList(u8), gpa: std.mem.Allocator, offset: usize, length: usize) !void {
    std.debug.assert(length <= 64);
    std.debug.assert(offset < 65536);
    if (length < 12 and offset < 2048) {
        // 1-byte copy：3 位 len-4，11 位 offset（高 3 位在 tag，低 8 位在下一字节）。
        const tag: u8 = @as(u8, @intCast(((length - 4) << 5) | (((offset >> 8) & 0x7) << 2) | 1));
        try out.append(gpa, tag);
        try out.append(gpa, @truncate(offset & 0xff));
    } else {
        // 2-byte copy：6 位 len-1，16 位 LE offset。
        const tag: u8 = @as(u8, @intCast(((length - 1) << 2) | 2));
        try out.append(gpa, tag);
        try out.appendSlice(gpa, &[_]u8{ @truncate(offset & 0xff), @truncate((offset >> 8) & 0xff) });
    }
}

fn emitCopyLong(out: *std.ArrayList(u8), gpa: std.mem.Allocator, offset: usize, length: usize) !void {
    // 以 2-byte copy 发射 64 字节块，然后余数。
    var remaining = length;
    while (remaining >= 68) {
        try emitCopyLessThan64(out, gpa, offset, 64);
        remaining -= 64;
    }
    if (remaining > 64) {
        try emitCopyLessThan64(out, gpa, offset, 60);
        remaining -= 60;
    }
    if (remaining > 0) {
        try emitCopyLessThan64(out, gpa, offset, remaining);
    }
}

/// 使用 Snappy block 格式压缩。返回拥有所有权的缓冲区：
/// varint(uncompressed_len) ++ elements。
pub fn encode(allocator: std.mem.Allocator, input: []const u8) ![]u8 {
    var out: std.ArrayList(u8) = .empty;
    errdefer out.deinit(allocator);
    // 前导：未压缩长度 varint。
    var v = input.len;
    while (v >= 0x80) {
        try out.append(allocator, @as(u8, @truncate(v & 0x7f)) | 0x80);
        v >>= 7;
    }
    try out.append(allocator, @truncate(v));

    if (input.len < min_non_literal_block_size) {
        if (input.len > 0) try emitLiteral(&out, allocator, input);
        return out.toOwnedSlice(allocator);
    }

    const shift: u5 = 32 - max_hash_table_bits;
    // 堆分配：32KB 对（fiber）栈太大。
    const table = try allocator.alloc(u16, max_hash_table_size);
    defer allocator.free(table);
    @memset(table, 0);
    // next_emit 跟踪待处理 literal run 的起点。
    var next_emit: usize = 0;
    // next_hash：skip-ahead（snappy 对不可压数据的 "skip" 优化）。
    var skip: usize = 32;
    var next_hash: usize = 1;
    var s: usize = 1;

    const limit = if (input.len > input_margin) input.len - input_margin else 0;
    while (s < limit) {
        const cur = load32(input, s);
        var candidate: usize = 0;
        // 步骤 1：在 hash 表中找候选。
        var h = hash4(cur, shift);
        candidate = table[h];
        table[h] = @truncate(s);
        // 步骤 2：无匹配则 skip-ahead（不可压数据的快速路径）。
        if (candidate == 0 or load32(input, candidate) != cur) {
            s += 1;
            if (s >= next_hash) {
                skip += skip >> 5;
                s = next_hash + skip;
                next_hash = s;
            } else {
                // s 已递增；下方惰性 hash 下一位置。
            }
            continue;
        }
        // 步骤 3：找到 4 字节匹配；向后/向前扩展。
        // 向后扩展（最多到 next_emit）。
        const orig_c: usize = candidate;
        var a = s;
        var b = candidate;
        while (a > next_emit and b > 0 and input[a - 1] == input[b - 1]) {
            a -= 1;
            b -= 1;
        }
        // 发射 literal [next_emit, a)。
        if (a > next_emit) {
            try emitLiteral(&out, allocator, input[next_emit..a]);
        }
        // 从原始匹配点 (s, orig_c) 向前扩展。
        // 总拷贝覆盖 [a, s+fwd)，源为 [b, ...)；长度为
        // 向后扩展 (s-a) 加上从 s 起的向前 run。
        var fwd: usize = 4;
        while (s + fwd < input.len and orig_c + fwd < input.len and input[s + fwd] == input[orig_c + fwd]) {
            fwd += 1;
            // 单次 copy 上限 1<<20 以保持编码器简单（spec 允许更多
            // 通过重复 copy；反正 emitCopyLong 会分块）。
            if (fwd >= (1 << 20)) break;
        }
        const match_len = (s - a) + fwd;
        const offset = s - orig_c;
        std.debug.assert(offset == a - b);
        // Snappy 要求 1/2-byte copy 的 offset > 0 且 < 65536；回退
        // 到 4-byte copy 编码处理巨大 offset（罕见）。
        if (offset == 0 or offset >= 65536) {
            // 作为覆盖该 run 的 literal 发射（安全回退）。
            try emitLiteral(&out, allocator, input[a .. a + match_len]);
            next_emit = a + match_len;
            s = next_emit + 1;
            skip = 32;
            next_hash = s;
            continue;
        }
        if (match_len <= 64) {
            try emitCopyLessThan64(&out, allocator, offset, match_len);
        } else {
            try emitCopyLong(&out, allocator, offset, match_len);
        }
        next_emit = a + match_len;
        s = next_emit;
        // 为位置 s-1 插入 hash（帮助下一轮迭代，如参考实现）。
        if (s < limit) {
            h = hash4(load32(input, s - 1), shift);
            table[h] = @truncate(s - 1);
        }
        skip = 32;
        next_hash = s + skip;
    }
    if (next_emit < input.len) {
        try emitLiteral(&out, allocator, input[next_emit..]);
    }
    return out.toOwnedSlice(allocator);
}

/// Snappy 解码失败。
pub const DecodeError = error{ Corruption, TooLarge };

/// 解码 Snappy block 格式。返回拥有所有权的未压缩缓冲区。
pub fn decode(allocator: std.mem.Allocator, input: []const u8) ![]u8 {
    // 读取 preamble varint。
    var pos: usize = 0;
    var uncompressed_len: usize = 0;
    var shift: u6 = 0;
    while (true) {
        if (pos >= input.len) return error.Corruption;
        const b = input[pos];
        pos += 1;
        if (shift >= 32 and (b & 0x7f) != 0) return error.Corruption;
        uncompressed_len |= @as(usize, b & 0x7f) << shift;
        if (b < 0x80) break;
        shift += 7;
        if (shift >= 35) return error.Corruption;
    }
    if (uncompressed_len > max_decode_bytes) return error.TooLarge;
    const out = try allocator.alloc(u8, uncompressed_len);
    errdefer allocator.free(out);
    var written: usize = 0;
    while (pos < input.len) {
        const tag = input[pos];
        pos += 1;
        switch (tag & 3) {
            0 => {
                var length: usize = @as(usize, tag >> 2);
                if (length < 60) {
                    length += 1;
                } else {
                    const extra: usize = length - 59;
                    if (pos + extra > input.len) return error.Corruption;
                    length = 0;
                    for (0..extra) |i| {
                        length |= @as(usize, input[pos + i]) << @intCast(8 * i);
                    }
                    pos += extra;
                    length += 1;
                }
                if (pos + length > input.len) return error.Corruption;
                if (written + length > uncompressed_len) return error.Corruption;
                @memcpy(out[written .. written + length], input[pos .. pos + length]);
                pos += length;
                written += length;
            },
            1 => {
                const length: usize = (@as(usize, tag >> 5) & 0x7) + 4;
                if (pos >= input.len) return error.Corruption;
                const offset: usize = ((@as(usize, tag >> 2) & 0x7) << 8) | @as(usize, input[pos]);
                pos += 1;
                if (offset == 0 or offset > written) return error.Corruption;
                if (written + length > uncompressed_len) return error.Corruption;
                // 重叠拷贝必须按字节（memmove 语义）。
                var i: usize = 0;
                while (i < length) : (i += 1) {
                    out[written] = out[written - offset];
                    written += 1;
                }
            },
            2 => {
                const length: usize = (@as(usize, tag >> 2)) + 1;
                if (pos + 2 > input.len) return error.Corruption;
                const offset: usize = @as(usize, input[pos]) | (@as(usize, input[pos + 1]) << 8);
                pos += 2;
                if (offset == 0 or offset > written) return error.Corruption;
                if (written + length > uncompressed_len) return error.Corruption;
                var i: usize = 0;
                while (i < length) : (i += 1) {
                    out[written] = out[written - offset];
                    written += 1;
                }
            },
            else => {
                const length: usize = (@as(usize, tag >> 2)) + 1;
                if (pos + 4 > input.len) return error.Corruption;
                const offset: usize = @as(usize, input[pos]) |
                    (@as(usize, input[pos + 1]) << 8) |
                    (@as(usize, input[pos + 2]) << 16) |
                    (@as(usize, input[pos + 3]) << 24);
                pos += 4;
                if (offset == 0 or offset > written) return error.Corruption;
                if (written + length > uncompressed_len) return error.Corruption;
                var i: usize = 0;
                while (i < length) : (i += 1) {
                    out[written] = out[written - offset];
                    written += 1;
                }
            },
        }
    }
    if (written != uncompressed_len) return error.Corruption;
    return out;
}

test "snappy empty" {
    const gpa = std.testing.allocator;
    const enc = try encode(gpa, "");
    defer gpa.free(enc);
    try std.testing.expectEqual(@as(usize, 1), enc.len); // 仅 preamble 0
    const dec = try decode(gpa, enc);
    defer gpa.free(dec);
    try std.testing.expectEqual(@as(usize, 0), dec.len);
}

test "snappy roundtrip hello" {
    const gpa = std.testing.allocator;
    const enc = try encode(gpa, "hello world, hello world");
    defer gpa.free(enc);
    const dec = try decode(gpa, enc);
    defer gpa.free(dec);
    try std.testing.expectEqualStrings("hello world, hello world", dec);
}

test "snappy roundtrip repetitive" {
    const gpa = std.testing.allocator;
    var data: std.ArrayList(u8) = .empty;
    defer data.deinit(gpa);
    for (0..500) |_| try data.appendSlice(gpa, "abcdefgh");
    const enc = try encode(gpa, data.items);
    defer gpa.free(enc);
    try std.testing.expect(enc.len < data.items.len);
    const dec = try decode(gpa, enc);
    defer gpa.free(dec);
    try std.testing.expectEqualSlices(u8, data.items, dec);
}

test "snappy roundtrip binary" {
    const gpa = std.testing.allocator;
    const data = try gpa.alloc(u8, 4096);
    defer gpa.free(data);
    for (data, 0..) |*b, i| b.* = @truncate((i * 2654435761) >> 13);
    const enc = try encode(gpa, data);
    defer gpa.free(enc);
    const dec = try decode(gpa, enc);
    defer gpa.free(dec);
    try std.testing.expectEqualSlices(u8, data, dec);
}

test "snappy known vector (literal-only)" {
    // preamble len=3 + tag(len-1=2 => 2<<2=8) + "foo" = 00 03? preamble=3 -> 0x03。
    const gpa = std.testing.allocator;
    const raw = [_]u8{ 0x03, 0x08, 'f', 'o', 'o' };
    const dec = try decode(gpa, &raw);
    defer gpa.free(dec);
    try std.testing.expectEqualStrings("foo", dec);
}

test "snappy oversized preamble is rejected" {
    const gpa = std.testing.allocator;
    // 声称 6 字节输入解出 2 GiB：必须失败，绝不分配。
    const raw = [_]u8{ 0x80, 0x80, 0x80, 0x80, 0x08 };
    try std.testing.expectError(error.TooLarge, decode(gpa, &raw));
}

test "snappy corrupt returns error" {
    const gpa = std.testing.allocator;
    try std.testing.expectError(error.Corruption, decode(gpa, &[_]u8{ 0x05, 0x08, 'a' }));
}
