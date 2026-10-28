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
//!
//! Module interactions: consumed by `vec_index` (centroid images) and
//! `sql_exec`/`sql_eval` (distance + literal parsing); this is the leaf
//! codec both depend on, so byte layout changes here ripple everywhere.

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

    /// Read component i bytewise (little-endian f32); caller must ensure i < dims.
    /// Why bytewise: Decoded.payload is u8 with no alignment guarantee.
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
            // Cap parts up front: a megabyte-long literal must fail fast,
            // not after materializing millions of floats.
            if (vals.items.len >= max_dims) return error.BadVector;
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

    /// Parse a metric name (case-insensitive aliases); null on unknown.
    /// Why: SQL surface names map 1:1 to Metric variants; unknown metric is
    /// a query-time error surfaced as null to the caller, never a panic.
    pub fn parse(s: []const u8) ?Metric {
        if (std.ascii.eqlIgnoreCase(s, "l2") or std.ascii.eqlIgnoreCase(s, "l2sq") or
            std.ascii.eqlIgnoreCase(s, "euclidean")) return .l2;
        if (std.ascii.eqlIgnoreCase(s, "cosine")) return .cosine;
        if (std.ascii.eqlIgnoreCase(s, "ip") or std.ascii.eqlIgnoreCase(s, "inner_product") or
            std.ascii.eqlIgnoreCase(s, "dot")) return .ip;
        return null;
    }

    /// Canonical short name for storage/display (always lowercase).
    pub fn name(self: Metric) []const u8 {
        return switch (self) {
            .l2 => "l2",
            .cosine => "cosine",
            .ip => "ip",
        };
    }

    /// Dispatch distance computation to the metric's implementation.
    /// Contract: operands must share dims (DimensionMismatch otherwise) and
    /// cosine rejects zero-norm operands (ZeroNorm); see vec_codec distances.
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

/// Scalar quantization mode (centroid images; row storage stays f32).
/// `none` is bit-exact; `sq8` stores one byte per dim (4x smaller images)
/// with bounded error (half a bin per component). New modes extend this
/// enum; unknown tags decode to Corruption, never silent misread.
pub const Quant = enum(u8) {
    none = 0,
    sq8 = 1,

    /// Parse a quantization mode name (case-insensitive); null on unknown.
    /// Why: catalog stores the tag as text; unknown mode is rejected at
    /// parse, never silently coerced.
    pub fn parse(s: []const u8) ?Quant {
        if (std.ascii.eqlIgnoreCase(s, "none")) return .none;
        if (std.ascii.eqlIgnoreCase(s, "sq8") or std.ascii.eqlIgnoreCase(s, "scalar8")) return .sq8;
        return null;
    }

    /// Canonical short name for storage/display (always lowercase).
    pub fn name(self: Quant) []const u8 {
        return switch (self) {
            .none => "none",
            .sq8 => "sq8",
        };
    }
};

/// Encode floats with scalar quantization: dims u16 LE ++ min f32 LE ++
/// scale f32 LE ++ dims x u8. `scale == 0` means a constant vector (all
/// bytes must then be 0). Same strictness as `encode` (finite-only,
/// dims-checked).
pub fn sq8Encode(gpa: std.mem.Allocator, data: []const f32) ![]u8 {
    const dims = try checkDims(data.len);
    for (data) |x| {
        if (!std.math.isFinite(x)) return error.NonFinite;
    }
    var lo = data[0];
    var hi = data[0];
    for (data[1..]) |x| {
        lo = @min(lo, x);
        hi = @max(hi, x);
    }
    const out = try gpa.alloc(u8, 2 + 4 + 4 + dims);
    std.mem.writeInt(u16, out[0..2], dims, .little);
    std.mem.writeInt(u32, out[2..6], @as(u32, @bitCast(lo)), .little);
    const span = hi - lo;
    std.mem.writeInt(u32, out[6..10], @as(u32, @bitCast(span)), .little);
    if (span == 0) {
        @memset(out[10..], 0);
    } else {
        for (data, 0..) |x, i| {
            const q = @round((x - lo) / span * 255);
            out[10 + i] = @intFromFloat(@min(@max(q, 0), 255));
        }
    }
    return out;
}

/// Decoded SQ8 view (borrows the input; `at()` dequantizes on the fly).
pub const Sq8Decoded = struct {
    dims: u16,
    lo: f32,
    span: f32,
    codes: []const u8,

    /// Dequantize component i on the fly (half-open bin); constant vectors
    /// (span 0) return lo for every component.
    pub fn at(self: *const Sq8Decoded, i: usize) f32 {
        std.debug.assert(i < self.dims);
        if (self.span == 0) return self.lo;
        return self.lo + @as(f32, @floatFromInt(self.codes[i])) / 255.0 * self.span;
    }
};

/// Decode an SQ8 image with full validation (borrowed view).
pub fn sq8Decode(buf: []const u8) !Sq8Decoded {
    if (buf.len < 10) return error.Corruption;
    const dims = std.mem.readInt(u16, buf[0..2], .little);
    if (dims == 0 or dims > max_dims) return error.Corruption;
    if (buf.len != 10 + dims) return error.Corruption;
    const lo: f32 = @bitCast(std.mem.readInt(u32, buf[2..6], .little));
    const span: f32 = @bitCast(std.mem.readInt(u32, buf[6..10], .little));
    if (!std.math.isFinite(lo) or !std.math.isFinite(span) or span < 0) return error.Corruption;
    return .{ .dims = dims, .lo = lo, .span = span, .codes = buf[10..] };
}

test "sq8 roundtrips within half a bin" {
    const gpa = std.testing.allocator;
    const data = [_]f32{ -3.5, 0, 2.25, 10 };
    const enc = try sq8Encode(gpa, &data);
    defer gpa.free(enc);
    try std.testing.expectEqual(@as(usize, 14), enc.len);
    const d = try sq8Decode(enc);
    try std.testing.expectEqual(@as(u16, 4), d.dims);
    const bin: f32 = (10.0 - (-3.5)) / 255.0;
    for (data, 0..) |x, i| {
        try std.testing.expectApproxEqAbs(x, d.at(i), bin / 2 + 1e-6);
    }
    // Constant vector: exact, scale zero.
    const same = try sq8Encode(gpa, &[_]f32{ 7, 7, 7 });
    defer gpa.free(same);
    const ds = try sq8Decode(same);
    try std.testing.expectEqual(@as(f32, 7), ds.at(0));
    try std.testing.expectEqual(@as(f32, 7), ds.at(2));
}

test "sq8 rejects garbage and non-finite" {
    const gpa = std.testing.allocator;
    try std.testing.expectError(error.BadVector, sq8Encode(gpa, &.{}));
    try std.testing.expectError(error.NonFinite, sq8Encode(gpa, &[_]f32{std.math.nan(f32)}));
    for ([_][]const u8{ &.{}, &.{ 2, 0, 0 }, &.{ 2, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1 } }) |c| {
        try std.testing.expectError(error.Corruption, sq8Decode(c));
    }
    // NaN header floats are corruption, not silent poison.
    var bad = try sq8Encode(gpa, &[_]f32{ 1, 2 });
    defer gpa.free(bad);
    std.mem.writeInt(u32, bad[2..6], @as(u32, @bitCast(std.math.nan(f32))), .little);
    try std.testing.expectError(error.Corruption, sq8Decode(bad));
}

test "quant parse roundtrip" {
    try std.testing.expectEqual(Quant.none, Quant.parse("none").?);
    try std.testing.expectEqual(Quant.sq8, Quant.parse("SQ8").?);
    try std.testing.expect(Quant.parse("pq") == null);
}
