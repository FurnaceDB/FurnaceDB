//! Canonical vector codec + distances (leaf module: `std` only).
//!
//! Canonical bytes: dims u16 LE ++ dims x f32 LE. Every stored vector,
//! query literal and index payload uses exactly this layout, so `eql` is
//! byte equality and cross-module handoffs never re-interpret floats.
//!
//! Strictness rules (fail loud, never silent):
//! - dims must be in `1..=max_dims` (caps worst-case alloc at 16 KiB).
//! - only finite floats are encodable (NaN/Inf break index ordering and
//!   distance invariants; rejected at parse AND encode).
//! - distance operands must share dims, else `error.DimensionMismatch`.
//! - truncated/garbage bytes decode to `error.Corruption`, never panic.
//! - cosine with a zero-norm operand is `error.ZeroNorm` (no silent 0.0).

const std = @import("std");

/// Inclusive dimension cap (4096 x f32 = 16 KiB worst case).
pub const max_dims: u16 = 4096;

/// Decoded view over canonical bytes. The payload stays `u8` on purpose:
/// `u8` buffers carry no alignment guarantee, so float access is always
/// bytewise (`at`) — reinterpret-casting would panic on unaligned inputs
/// (arena slices, subslices, host-fed buffers).
pub const Decoded = struct {
    dims: u16,
    payload: []const u8, // dims x f32 LE

    pub fn at(self: *const Decoded, i: usize) f32 {
        std.debug.assert(i < self.dims);
        return @bitCast(std.mem.readInt(u32, self.payload[i * 4 ..][0..4], .little));
    }
};

/// Byte length of a canonical vector.
pub fn encodedLen(dims: u16) usize {
    return 2 + @as(usize, dims) * 4;
}

/// Validate dims range.
pub fn checkDims(dims: usize) !u16 {
    if (dims == 0 or dims > max_dims) return error.BadVector;
    return @intCast(dims);
}

/// Encode finite floats to owned canonical bytes.
pub fn encode(gpa: std.mem.Allocator, data: []const f32) ![]u8 {
    const dims = try checkDims(data.len);
    for (data) |x| {
        if (!std.math.isFinite(x)) return error.NonFinite;
    }
    const out = try gpa.alloc(u8, encodedLen(dims));
    std.mem.writeInt(u16, out[0..2], dims, .little);
    for (data, 0..) |x, i| {
        std.mem.writeInt(u32, out[2 + i * 4 ..][0..4], @bitCast(x), .little);
    }
    return out;
}

/// Decode canonical bytes with full validation (borrowed view).
pub fn decode(buf: []const u8) !Decoded {
    if (buf.len < 2) return error.Corruption;
    const dims = std.mem.readInt(u16, buf[0..2], .little);
    if (dims == 0 or dims > max_dims) return error.Corruption;
    if (buf.len != encodedLen(dims)) return error.Corruption;
    return .{ .dims = dims, .payload = buf[2..] };
}

/// Parse a text literal like `'[1, 2.5, -3]'` to owned canonical bytes.
/// Strict: brackets required, comma-separated finite ASCII floats, exact
/// dims when `expect_dims` is given, no trailing garbage.
pub fn parseText(gpa: std.mem.Allocator, text: []const u8, expect_dims: ?u16) ![]u8 {
    const t = std.mem.trim(u8, text, " \t\n\r");
    if (t.len < 2 or t[0] != '[' or t[t.len - 1] != ']') return error.BadVector;
    const inner = std.mem.trim(u8, t[1 .. t.len - 1], " \t\n\r");
    var vals: std.ArrayList(f32) = .empty;
    defer vals.deinit(gpa);
    if (inner.len > 0) {
        var it = std.mem.splitScalar(u8, inner, ',');
        while (it.next()) |part| {
            const p = std.mem.trim(u8, part, " \t\n\r");
            if (p.len == 0) return error.BadVector;
            const x = std.fmt.parseFloat(f32, p) catch return error.BadVector;
            if (!std.math.isFinite(x)) return error.BadVector;
            try vals.append(gpa, x);
        }
    }
    if (expect_dims) |d| {
        if (vals.items.len != d) return error.DimensionMismatch;
    }
    return encode(gpa, vals.items);
}

fn pair(a: []const u8, b: []const u8) !struct { x: Decoded, y: Decoded } {
    const da = try decode(a);
    const db = try decode(b);
    if (da.dims != db.dims) return error.DimensionMismatch;
    return .{ .x = da, .y = db };
}

/// Squared Euclidean distance (monotone with Euclidean; avoids sqrt).
pub fn l2sq(a: []const u8, b: []const u8) !f64 {
    const p = try pair(a, b);
    var acc: f64 = 0;
    var i: usize = 0;
    while (i < p.x.dims) : (i += 1) {
        const d = @as(f64, p.x.at(i)) - @as(f64, p.y.at(i));
        acc += d * d;
    }
    return acc;
}

/// Cosine distance (1 - cosine similarity). Zero-norm operand is an error.
pub fn cosine(a: []const u8, b: []const u8) !f64 {
    const p = try pair(a, b);
    var dot: f64 = 0;
    var na: f64 = 0;
    var nb: f64 = 0;
    var i: usize = 0;
    while (i < p.x.dims) : (i += 1) {
        const fx: f64 = p.x.at(i);
        const fy: f64 = p.y.at(i);
        dot += fx * fy;
        na += fx * fx;
        nb += fy * fy;
    }
    if (na == 0 or nb == 0) return error.ZeroNorm;
    return 1.0 - dot / (@sqrt(na) * @sqrt(nb));
}

/// Negative inner product (as a distance: smaller = more similar, so
/// ORDER BY ASC works uniformly across all three metrics).
pub fn negInner(a: []const u8, b: []const u8) !f64 {
    const p = try pair(a, b);
    var dot: f64 = 0;
    var i: usize = 0;
    while (i < p.x.dims) : (i += 1) dot += @as(f64, p.x.at(i)) * @as(f64, p.y.at(i));
    return -dot;
}

/// Supported distance metrics (matches SQL function names 1:1).
pub const Metric = enum {
    l2,
    cosine,
    ip,

    pub fn parse(s: []const u8) ?Metric {
        if (std.ascii.eqlIgnoreCase(s, "l2") or std.ascii.eqlIgnoreCase(s, "l2sq") or
            std.ascii.eqlIgnoreCase(s, "euclidean")) return .l2;
        if (std.ascii.eqlIgnoreCase(s, "cosine")) return .cosine;
        if (std.ascii.eqlIgnoreCase(s, "ip") or std.ascii.eqlIgnoreCase(s, "inner_product") or
            std.ascii.eqlIgnoreCase(s, "dot")) return .ip;
        return null;
    }

    pub fn name(self: Metric) []const u8 {
        return switch (self) {
            .l2 => "l2",
            .cosine => "cosine",
            .ip => "ip",
        };
    }

    pub fn distance(self: Metric, a: []const u8, b: []const u8) !f64 {
        return switch (self) {
            .l2 => l2sq(a, b),
            .cosine => cosine(a, b),
            .ip => negInner(a, b),
        };
    }
};

test "codec roundtrip" {
    const gpa = std.testing.allocator;
    const enc = try encode(gpa, &[_]f32{ 1.5, -2.0, 3.25 });
    defer gpa.free(enc);
    try std.testing.expectEqual(@as(usize, 14), enc.len);
    const d = try decode(enc);
    try std.testing.expectEqual(@as(u16, 3), d.dims);
    try std.testing.expectEqual(@as(f32, 1.5), d.at(0));
    try std.testing.expectEqual(@as(f32, 3.25), d.at(2));
}

test "codec rejects bad dims and non-finite" {
    const gpa = std.testing.allocator;
    try std.testing.expectError(error.BadVector, encode(gpa, &.{}));
    try std.testing.expectError(error.NonFinite, encode(gpa, &[_]f32{std.math.nan(f32)}));
    try std.testing.expectError(error.NonFinite, encode(gpa, &[_]f32{std.math.inf(f32)}));
    var too_many: [4097]f32 = undefined;
    @memset(&too_many, 1.0);
    try std.testing.expectError(error.BadVector, encode(gpa, &too_many));
}

test "decode rejects garbage without panicking" {
    const gpa = std.testing.allocator;
    const bad_cases = [_][]const u8{
        &.{},
        &.{3},
        &.{ 0, 0 }, // dims 0
        &.{ 1, 0, 0 }, // truncated payload
        &.{ 1, 0, 0, 0, 0, 0, 0 }, // overlong
        &.{ 0xFF, 0xFF, 0, 0 }, // dims > max
    };
    for (bad_cases) |c| {
        try std.testing.expectError(error.Corruption, decode(c));
    }
    // Random truncation / mutation fuzz over a valid encoding.
    const enc = try encode(gpa, &[_]f32{ 1, 2, 3, 4 });
    defer gpa.free(enc);
    var prng = std.Random.DefaultPrng.init(0xC0DEC);
    var rnd = prng.random();
    var i: usize = 0;
    while (i < 200) : (i += 1) {
        const n = rnd.intRangeAtMost(usize, 0, enc.len + 2);
        var buf: [32]u8 = undefined;
        @memcpy(buf[0..@min(n, enc.len)], enc[0..@min(n, enc.len)]);
        for (buf[0..n]) |*x| {
            if (rnd.boolean()) x.* = rnd.int(u8);
        }
        const r = decode(buf[0..n]);
        if (r) |d| {
            // Accepted only if structurally intact.
            try std.testing.expectEqual(encodedLen(d.dims), n);
        } else |e| {
            try std.testing.expectEqual(error.Corruption, e);
        }
    }
}

test "parseText strictness" {
    const gpa = std.testing.allocator;
    const good = try parseText(gpa, "[1, 2.5, -3]", 3);
    defer gpa.free(good);
    try std.testing.expectEqual(@as(u16, 3), (try decode(good)).dims);
    // Leading/trailing whitespace is trimmed: valid.
    const padded = try parseText(gpa, "  [1,2,3]  ", null);
    defer gpa.free(padded);
    // Everything else in this list must fail loudly.
    for ([_][]const u8{ "", "1,2,3", "[1,2", "[1,,2]", "[,]", "[nan]", "[NaN]", "[inf]", "[-inf]", "[1, x]", "[]", "[1,2] trailing", "[[1,2]]" }) |t| {
        if (parseText(gpa, t, null)) |v| {
            gpa.free(v);
            return error.TestUnexpectedResult;
        } else |_| {}
    }
    // Empty vector rejected (dims 0).
    try std.testing.expectError(error.BadVector, parseText(gpa, "[]", null));
    // Dim expectation enforced.
    try std.testing.expectError(error.DimensionMismatch, parseText(gpa, "[1,2]", 3));
}

test "distances on known values" {
    const gpa = std.testing.allocator;
    const a = try encode(gpa, &[_]f32{ 3, 0 });
    defer gpa.free(a);
    const b = try encode(gpa, &[_]f32{ 0, 4 });
    defer gpa.free(b);
    // 3-4-5 triangle.
    try std.testing.expectApproxEqAbs(@as(f64, 25), try l2sq(a, b), 1e-6);
    // Orthogonal unit-ish: cosine distance 1.
    try std.testing.expectApproxEqAbs(@as(f64, 1), try cosine(a, b), 1e-6);
    try std.testing.expectApproxEqAbs(@as(f64, 0), try negInner(a, b), 1e-6);
    const c = try encode(gpa, &[_]f32{ 6, 0 });
    defer gpa.free(c);
    // Same direction: cosine 0, l2 9.
    try std.testing.expectApproxEqAbs(@as(f64, 0), try cosine(a, c), 1e-6);
    try std.testing.expectApproxEqAbs(@as(f64, 9), try l2sq(a, c), 1e-6);
    // Dim mismatch is loud.
    const d = try encode(gpa, &[_]f32{ 1, 2, 3 });
    defer gpa.free(d);
    try std.testing.expectError(error.DimensionMismatch, l2sq(a, d));
    // Zero vector cosine is loud, l2 is fine ([3,0] vs [0,0] -> 9).
    const z = try encode(gpa, &[_]f32{ 0, 0 });
    defer gpa.free(z);
    try std.testing.expectError(error.ZeroNorm, cosine(a, z));
    try std.testing.expectApproxEqAbs(@as(f64, 9), try l2sq(a, z), 1e-6);
}

test "metric parse roundtrip" {
    try std.testing.expectEqual(Metric.l2, Metric.parse("l2").?);
    try std.testing.expectEqual(Metric.l2, Metric.parse("L2SQ").?);
    try std.testing.expectEqual(Metric.cosine, Metric.parse("cosine").?);
    try std.testing.expectEqual(Metric.ip, Metric.parse("inner_product").?);
    try std.testing.expect(Metric.parse("manhattan") == null);
}
