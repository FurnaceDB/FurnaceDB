//! Canonical vector 编解码 + 距离（leaf 模块：仅 `std`）。
//!
//! Canonical bytes：dims u16 LE ++ dims x f32 LE。每个存储的 vector、
//! query 字面量与 index payload 都使用此布局，因此 `eql` 是
//! 字节相等，跨模块交接绝不重新解释浮点。
//!
//! 严格性规则（大声失败，绝不静默）：
//! - dims 必须在 `1..=max_dims`（将最坏分配限制在 16 KiB）。
//! - 仅有限浮点可编码（NaN/Inf 会破坏索引顺序与
//!   距离不变量；在 parse 与 encode 时都拒绝）。
//! - 距离操作数必须共享 dims，否则 `error.DimensionMismatch`。
//! - 截断/垃圾 bytes 解码为 `error.Corruption`，绝不 panic。
//! - cosine 操作数为零范数时为 `error.ZeroNorm`（不静默返回 0.0）。
//!
//! 模块交互：被 `vec_index`（centroid 图像）与
//! `sql_exec`/`sql_eval`（距离 + 字面量解析）；这是 leaf
//! 编解码器，两者都依赖它，因此此处的字节布局改动会波及各处。

const std = @import("std");

/// 包含性的维度上限（4096 x f32 = 16 KiB 最坏情况）。
pub const max_dims: u16 = 4096;

/// canonical bytes 的解码视图。payload 故意保持 `u8`：
/// `u8` 缓冲区不保证对齐，因此浮点访问始终
/// 按字节（`at`）——重新解释转换会在未对齐输入上 panic
///（arena 切片、子切片、宿主喂入的缓冲区）。
pub const Decoded = struct {
    dims: u16,
    payload: []const u8, // dims x f32 LE

    /// 按字节读取分量 i（little-endian f32）；调用方需确保 i < dims。
    /// 为何按字节：Decoded.payload 是 u8，无对齐保证。
    pub fn at(self: *const Decoded, i: usize) f32 {
        std.debug.assert(i < self.dims);
        return @bitCast(std.mem.readInt(u32, self.payload[i * 4 ..][0..4], .little));
    }
};

/// canonical vector 的字节长度。
pub fn encodedLen(dims: u16) usize {
    return 2 + @as(usize, dims) * 4;
}

/// 校验 dims 范围。
pub fn checkDims(dims: usize) !u16 {
    if (dims == 0 or dims > max_dims) return error.BadVector;
    return @intCast(dims);
}

/// 将有限浮点编码为自有 canonical bytes。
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

/// 解码 canonical bytes 并完整校验（借用视图）。
pub fn decode(buf: []const u8) !Decoded {
    if (buf.len < 2) return error.Corruption;
    const dims = std.mem.readInt(u16, buf[0..2], .little);
    if (dims == 0 or dims > max_dims) return error.Corruption;
    if (buf.len != encodedLen(dims)) return error.Corruption;
    return .{ .dims = dims, .payload = buf[2..] };
}

/// 将文本字面量如 `'[1, 2.5, -3]'` 解析为自有 canonical bytes。
/// 严格：需要括号、逗号分隔的有限 ASCII 浮点、精确
/// dims 在给定 `expect_dims` 时检查，无尾部垃圾。
pub fn parseText(gpa: std.mem.Allocator, text: []const u8, expect_dims: ?u16) ![]u8 {
    const t = std.mem.trim(u8, text, " \t\n\r");
    if (t.len < 2 or t[0] != '[' or t[t.len - 1] != ']') return error.BadVector;
    const inner = std.mem.trim(u8, t[1 .. t.len - 1], " \t\n\r");
    var vals: std.ArrayList(f32) = .empty;
    defer vals.deinit(gpa);
    if (inner.len > 0) {
        var it = std.mem.splitScalar(u8, inner, ',');
        while (it.next()) |part| {
            // 先限制 parts 数量：兆字节级字面量必须快速失败，
            // 而非在物化数百万浮点之后。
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

/// 平方欧氏距离（与欧氏距离单调；避免 sqrt）。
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

/// Cosine 距离（1 - cosine 相似度）。零范数操作数是错误。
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

/// 负内积（作为距离：更小 = 更相似，因此
/// ORDER BY ASC 对所有三种 metric 统一有效）。
pub fn negInner(a: []const u8, b: []const u8) !f64 {
    const p = try pair(a, b);
    var dot: f64 = 0;
    var i: usize = 0;
    while (i < p.x.dims) : (i += 1) dot += @as(f64, p.x.at(i)) * @as(f64, p.y.at(i));
    return -dot;
}

/// 支持的距离 metric（与 SQL 函数名 1:1 对应）。
pub const Metric = enum {
    l2,
    cosine,
    ip,

    /// 解析 metric 名（大小写不敏感别名）；未知返回 null。
    /// 为何：SQL 表面名 1:1 映射到 Metric 变体；未知 metric 是
    /// 查询期错误以 null 返回给调用方，绝不 panic。
    pub fn parse(s: []const u8) ?Metric {
        if (std.ascii.eqlIgnoreCase(s, "l2") or std.ascii.eqlIgnoreCase(s, "l2sq") or
            std.ascii.eqlIgnoreCase(s, "euclidean")) return .l2;
        if (std.ascii.eqlIgnoreCase(s, "cosine")) return .cosine;
        if (std.ascii.eqlIgnoreCase(s, "ip") or std.ascii.eqlIgnoreCase(s, "inner_product") or
            std.ascii.eqlIgnoreCase(s, "dot")) return .ip;
        return null;
    }

    /// 存储/显示用 canonical 短名（始终小写）。
    pub fn name(self: Metric) []const u8 {
        return switch (self) {
            .l2 => "l2",
            .cosine => "cosine",
            .ip => "ip",
        };
    }

    /// 将距离计算分派到 metric 的实现。
    /// 契约：操作数必须共享 dims（否则 DimensionMismatch），且
    /// cosine 拒绝零范数操作数（ZeroNorm）；见 vec_codec 距离。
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
    // 对有效编码进行随机截断/变异 fuzz。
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
            // 仅在结构完整时接受。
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
    // 首尾空白被 trim：合法。
    const padded = try parseText(gpa, "  [1,2,3]  ", null);
    defer gpa.free(padded);
    // 此列表其余情况都必须大声失败。
    for ([_][]const u8{ "", "1,2,3", "[1,2", "[1,,2]", "[,]", "[nan]", "[NaN]", "[inf]", "[-inf]", "[1, x]", "[]", "[1,2] trailing", "[[1,2]]" }) |t| {
        if (parseText(gpa, t, null)) |v| {
            gpa.free(v);
            return error.TestUnexpectedResult;
        } else |_| {}
    }
    // 空 vector 被拒绝（dims 0）。
    try std.testing.expectError(error.BadVector, parseText(gpa, "[]", null));
    // 强制 dims 期望。
    try std.testing.expectError(error.DimensionMismatch, parseText(gpa, "[1,2]", 3));
}

test "distances on known values" {
    const gpa = std.testing.allocator;
    const a = try encode(gpa, &[_]f32{ 3, 0 });
    defer gpa.free(a);
    const b = try encode(gpa, &[_]f32{ 0, 4 });
    defer gpa.free(b);
    // 3-4-5 直角三角形。
    try std.testing.expectApproxEqAbs(@as(f64, 25), try l2sq(a, b), 1e-6);
    // 正交 unit-ish：cosine 距离 1。
    try std.testing.expectApproxEqAbs(@as(f64, 1), try cosine(a, b), 1e-6);
    try std.testing.expectApproxEqAbs(@as(f64, 0), try negInner(a, b), 1e-6);
    const c = try encode(gpa, &[_]f32{ 6, 0 });
    defer gpa.free(c);
    // 同方向：cosine 0，l2 9。
    try std.testing.expectApproxEqAbs(@as(f64, 0), try cosine(a, c), 1e-6);
    try std.testing.expectApproxEqAbs(@as(f64, 9), try l2sq(a, c), 1e-6);
    // dims 不匹配会大声报错。
    const d = try encode(gpa, &[_]f32{ 1, 2, 3 });
    defer gpa.free(d);
    try std.testing.expectError(error.DimensionMismatch, l2sq(a, d));
    // 零 vector 的 cosine 大声报错，l2 正常（[3,0] vs [0,0] -> 9）。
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

/// 标量 quantization 模式（centroid 图像；行存储仍为 f32）。
/// `none` 为 bit-exact；`sq8` 每 dim 存一字节（图像小 4 倍）
/// 有界误差（每分量半 bin）。新模式扩展此
/// enum；未知 tag 解码为 Corruption，绝不静默误读。
pub const Quant = enum(u8) {
    none = 0,
    sq8 = 1,

    /// 解析 quantization 模式名（大小写不敏感）；未知返回 null。
    /// 为何：catalog 以文本存储 tag；未知模式在
    /// parse，绝不静默强制转换。
    pub fn parse(s: []const u8) ?Quant {
        if (std.ascii.eqlIgnoreCase(s, "none")) return .none;
        if (std.ascii.eqlIgnoreCase(s, "sq8") or std.ascii.eqlIgnoreCase(s, "scalar8")) return .sq8;
        return null;
    }

    /// 存储/显示用 canonical 短名（始终小写）。
    pub fn name(self: Quant) []const u8 {
        return switch (self) {
            .none => "none",
            .sq8 => "sq8",
        };
    }
};

/// 用标量量化编码浮点：dims u16 LE ++ min f32 LE ++
/// scale f32 LE ++ dims x u8。`scale == 0` 表示常量 vector（所有
/// bytes 必须全为 0）。与 `encode` 相同严格性（仅有限值、
/// dims 已校验）。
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

/// 解码后的 SQ8 视图（借用输入；`at()` 即时反量化）。
pub const Sq8Decoded = struct {
    dims: u16,
    lo: f32,
    span: f32,
    codes: []const u8,

    /// 即时反量化分量 i（半开 bin）；常量 vector
    ///（span 0）每个分量返回 lo。
    pub fn at(self: *const Sq8Decoded, i: usize) f32 {
        std.debug.assert(i < self.dims);
        if (self.span == 0) return self.lo;
        return self.lo + @as(f32, @floatFromInt(self.codes[i])) / 255.0 * self.span;
    }
};

/// 解码 SQ8 图像并完整校验（借用视图）。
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
    // 常量 vector：精确，scale 为零。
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
    // NaN 头部浮点是 corruption，不是静默毒药。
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
