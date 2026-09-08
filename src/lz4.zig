//! LZ4 block-format codec (raw LZ4 block compatible).
//! Framing is ours: varint(uncompressed_len) ++ raw LZ4 block sequences.
//! Each sequence: token(lit_len:4, match_len:4) ++ lit extensions ++
//! literals ++ offset u16 LE ++ match extensions. Min match 4, last
//! 5 bytes are always literals (spec requirement).

const std = @import("std");

const min_match: usize = 4;
const hash_bits: u5 = 14;
const hash_size: usize = @as(usize, 1) << hash_bits;
const last_literals: usize = 5;

fn hash32(u: u32) usize {
    return @as(usize, (u *% 2654435761) >> 18);
}

fn load32(b: []const u8, i: usize) u32 {
    return @as(u32, b[i]) | (@as(u32, b[i + 1]) << 8) | (@as(u32, b[i + 2]) << 16) | (@as(u32, b[i + 3]) << 24);
}

fn writeLen(out: *std.ArrayList(u8), gpa: std.mem.Allocator, initial: usize, len: usize) !void {
    // Token already carries min(initial,15); extend with 0xFF bytes + remainder.
    var remaining = len - initial;
    while (remaining >= 0xFF) {
        try out.append(gpa, 0xFF);
        remaining -= 0xFF;
    }
    try out.append(gpa, @truncate(remaining));
}

/// Compress with LZ4 raw block format + varint length preamble.
pub fn encode(allocator: std.mem.Allocator, input: []const u8) ![]u8 {
    var out: std.ArrayList(u8) = .empty;
    errdefer out.deinit(allocator);
    var v = input.len;
    while (v >= 0x80) {
        try out.append(allocator, @as(u8, @truncate(v & 0x7f)) | 0x80);
        v >>= 7;
    }
    try out.append(allocator, @truncate(v));

    if (input.len == 0) return out.toOwnedSlice(allocator);

    // Heap-allocated: ~144KB combined is too large for (fiber) stacks.
    const table = try allocator.alloc(usize, hash_size);
    defer allocator.free(table);
    @memset(table, 0);
    const has = try allocator.alloc(bool, hash_size);
    defer allocator.free(has);
    @memset(has, false);
    var anchor: usize = 0;
    var i: usize = 0;
    const mflimit: usize = if (input.len > 12 + last_literals) input.len - 12 - last_literals else 0;

    while (i < mflimit) {
        const h = hash32(load32(input, i));
        const ref = table[h];
        const ref_set = has[h];
        table[h] = i;
        has[h] = true;
        if (!ref_set or ref >= i or i - ref > 0xFFFF or load32(input, ref) != load32(input, i)) {
            i += 1;
            continue;
        }
        // Extend backwards (at most to anchor).
        var lit_start = i;
        var match_start = ref;
        while (lit_start > anchor and match_start > 0 and input[lit_start - 1] == input[match_start - 1]) {
            lit_start -= 1;
            match_start -= 1;
        }
        // Forward match length from (i, ref).
        var mlen: usize = min_match;
        while (i + mlen < input.len and ref + mlen < input.len and input[i + mlen] == input[ref + mlen]) {
            mlen += 1;
        }
        const lit_len = lit_start - anchor;
        const total_match = (i - lit_start) + mlen;
        const offset = lit_start - match_start;
        std.debug.assert(offset > 0 and offset <= 0xFFFF);
        // Token.
        const tok_lit: u8 = if (lit_len < 15) @truncate(lit_len) else 15;
        const tok_mat: u8 = if (total_match - min_match < 15) @truncate(total_match - min_match) else 15;
        try out.append(allocator, (tok_lit << 4) | tok_mat);
        if (lit_len >= 15) try writeLen(&out, allocator, 15, lit_len);
        try out.appendSlice(allocator, input[anchor..lit_start]);
        try out.appendSlice(allocator, &[_]u8{ @truncate(offset & 0xFF), @truncate((offset >> 8) & 0xFF) });
        if (total_match - min_match >= 15) try writeLen(&out, allocator, 15, total_match - min_match);
        anchor = lit_start + total_match;
        i = anchor;
        // Repopulate hash at anchor-1 blend (optional; skip for simplicity, reset stride).
        if (i < mflimit) {
            const h2 = hash32(load32(input, i));
            table[h2] = i;
            has[h2] = true;
        }
    }
    // Last literals.
    const remaining = input.len - anchor;
    const tok_lit: u8 = if (remaining < 15) @truncate(remaining) else 15;
    try out.append(allocator, tok_lit << 4);
    if (remaining >= 15) try writeLen(&out, allocator, 15, remaining);
    try out.appendSlice(allocator, input[anchor..]);
    return out.toOwnedSlice(allocator);
}

/// Hostile-input bound, same rationale as snappy's `max_decode_bytes`.
const max_decode_bytes: usize = 1 << 30;

/// Decode framing + raw LZ4 block. Returns owned buffer.
pub fn decode(allocator: std.mem.Allocator, input: []const u8) ![]u8 {
    var pos: usize = 0;
    var uncompressed_len: usize = 0;
    var shift: u6 = 0;
    while (true) {
        if (pos >= input.len) return error.Corruption;
        const b = input[pos];
        pos += 1;
        uncompressed_len |= @as(usize, b & 0x7f) << shift;
        if (b < 0x80) break;
        shift += 7;
        if (shift >= 35) return error.Corruption;
    }
    if (uncompressed_len > max_decode_bytes) return error.Corruption;
    const out = try allocator.alloc(u8, uncompressed_len);
    errdefer allocator.free(out);
    var written: usize = 0;
    while (pos < input.len) {
        const token = input[pos];
        pos += 1;
        var lit_len: usize = @as(usize, token >> 4);
        if (lit_len == 15) {
            while (true) {
                if (pos >= input.len) return error.Corruption;
                const b = input[pos];
                pos += 1;
                lit_len += b;
                if (b != 0xFF) break;
                if (lit_len > uncompressed_len) return error.Corruption;
            }
        }
        if (pos + lit_len > input.len) return error.Corruption;
        if (written + lit_len > uncompressed_len) return error.Corruption;
        @memcpy(out[written .. written + lit_len], input[pos .. pos + lit_len]);
        pos += lit_len;
        written += lit_len;
        if (pos >= input.len) break; // last sequence ends with literals
        if (pos + 2 > input.len) return error.Corruption;
        const offset: usize = @as(usize, input[pos]) | (@as(usize, input[pos + 1]) << 8);
        pos += 2;
        if (offset == 0 or offset > written) return error.Corruption;
        var match_len: usize = @as(usize, token & 0xF) + min_match;
        if (match_len == min_match + 15) {
            while (true) {
                if (pos >= input.len) return error.Corruption;
                const b = input[pos];
                pos += 1;
                match_len += b;
                if (b != 0xFF) break;
                if (written + match_len > uncompressed_len) return error.Corruption;
            }
        }
        if (written + match_len > uncompressed_len) return error.Corruption;
        var k: usize = 0;
        while (k < match_len) : (k += 1) {
            out[written] = out[written - offset];
            written += 1;
        }
    }
    if (written != uncompressed_len) return error.Corruption;
    return out;
}

test "lz4 empty" {
    const gpa = std.testing.allocator;
    const enc = try encode(gpa, "");
    defer gpa.free(enc);
    const dec = try decode(gpa, enc);
    defer gpa.free(dec);
    try std.testing.expectEqual(@as(usize, 0), dec.len);
}

test "lz4 roundtrip text" {
    const gpa = std.testing.allocator;
    const enc = try encode(gpa, "hello lz4 world, hello lz4 world, hello!");
    defer gpa.free(enc);
    const dec = try decode(gpa, enc);
    defer gpa.free(dec);
    try std.testing.expectEqualStrings("hello lz4 world, hello lz4 world, hello!", dec);
}

test "lz4 roundtrip repetitive" {
    const gpa = std.testing.allocator;
    var data: std.ArrayList(u8) = .empty;
    defer data.deinit(gpa);
    for (0..800) |_| try data.appendSlice(gpa, "0123456789abcdef");
    const enc = try encode(gpa, data.items);
    defer gpa.free(enc);
    try std.testing.expect(enc.len < data.items.len);
    const dec = try decode(gpa, enc);
    defer gpa.free(dec);
    try std.testing.expectEqualSlices(u8, data.items, dec);
}

test "lz4 roundtrip binary" {
    const gpa = std.testing.allocator;
    const data = try gpa.alloc(u8, 5000);
    defer gpa.free(data);
    for (data, 0..) |*b, i| b.* = @truncate((i * 2246822519) >> 11);
    const enc = try encode(gpa, data);
    defer gpa.free(enc);
    const dec = try decode(gpa, enc);
    defer gpa.free(dec);
    try std.testing.expectEqualSlices(u8, data, dec);
}

test "lz4 tiny inputs" {
    const gpa = std.testing.allocator;
    for ([_][]const u8{ "a", "ab", "abc", "abcd", "abcde", "0123456789" }) |s| {
        const enc = try encode(gpa, s);
        defer gpa.free(enc);
        const dec = try decode(gpa, enc);
        defer gpa.free(dec);
        try std.testing.expectEqualSlices(u8, s, dec);
    }
}

test "lz4 oversized preamble is rejected" {
    const gpa = std.testing.allocator;
    const raw = [_]u8{ 0x80, 0x80, 0x80, 0x80, 0x08 };
    try std.testing.expectError(error.Corruption, decode(gpa, &raw));
}

test "lz4 corrupt errors" {
    const gpa = std.testing.allocator;
    try std.testing.expectError(error.Corruption, decode(gpa, &[_]u8{ 0x05, 0xF0 }));
}
