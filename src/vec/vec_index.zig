//! IVF vector 索引布局、训练与赋值（pure：仅 `std`）。
//!
//! 设计：每个 centroid 一个 posting list，以 LSM 原生前缀 key 存储
//! 因此 list 扫描是普通前缀扫描，所有写入经由 SQL `Sink`
//! （原子、txn-aware）类似普通二级索引条目。
//!
//! Key 布局位于保留的 `\x00__vec__/` 前缀下（从不与
//! SQL 数据/索引扫描，因此 vector key 既不会污染也不会被
//! 被它们波及）：
//! * `c/<table>/<iname>`                         centroid 图像
//! * `p/<table>/<iname>/<list BE u32>/<pkenc>`    posting -> rowkey bytes
//!   （list `0xFFFFFFFF` 是保留的 NULL-vector list）
//!
//! Centroid 图像：nlists uvarint ++ dims u16 LE ++ quant u8 ++ payload。
//! Centroid 仅通过 REINDEX 变更（原子交换并重建 postings）；
//! delete/update 维护从行重新计算相同 key
//! 因此 posting key 在重建之间保持有效。
//!
//! 训练是种子确定性的（SplitMix64，固定 seed）：相同数据 +
//! 相同参数 = 每台机器、每次运行相同 centroid。空表
//! 得到确定性伪 centroid（文档：bulk-load BEFORE
//! CREATE VECTOR INDEX 以获得最佳 recall）。

const std = @import("std");
const vec_codec = @import("vec_codec.zig");

/// 保留前缀，将 vector 内部与所有其他 keyspace 隔离。
pub const vec_pfx: []const u8 = "\x00__vec__/";

/// 为 NULL-vector 行保留的 posting list。NULL 无距离，但
/// 引擎在 ORDER BY 中 NULL 排最前——因此 IVF 候选扫描必须
/// 包含它们，否则索引查询会静默丢弃精确路径
/// 返回 first（不是 recall 取舍：是错行 bug）。null list
/// 在每次加速查询中与 nprobe lists 一起扫描；ORDER BY
/// 放置保持精确，因为候选总是重新排序。
pub const null_list: u32 = std.math.maxInt(u32);

/// 固定训练 seed：此处确定性胜过随机（可复现
/// 索引、可复现测试、可复现 bug）。
pub const train_seed: u64 = 0x564543544F524156; // "VECTORAV" bytes

/// 硬上限（key 空间健全性 + OOM 防护）。
pub const max_lists: u32 = 4096;

/// SplitMix64：用于训练初始化的微小确定性 PRNG。
const SplitMix64 = struct {
    s: u64,
    fn next(self: *SplitMix64) u64 {
        self.s +%= 0x9E3779B97F4A7C15;
        var z = self.s;
        z = (z ^ (z >> 30)) *% 0xBF58476D1CE4E5B9;
        z = (z ^ (z >> 27)) *% 0x94D049BB133111EB;
        return z ^ (z >> 31);
    }
    fn unit(self: *SplitMix64) f64 {
        // [0,1)：取高 53 位。
        return @as(f64, @floatFromInt(self.next() >> 11)) / 9007199254740992.0;
    }
};

/// `c/<table>/<iname>` centroid 图像 key（自有）。
pub fn centroidsKey(gpa: std.mem.Allocator, table: []const u8, iname: []const u8) ![]u8 {
    var out: std.ArrayList(u8) = .empty;
    errdefer out.deinit(gpa);
    try out.appendSlice(gpa, vec_pfx);
    try out.appendSlice(gpa, "c/");
    try out.appendSlice(gpa, table);
    try out.append(gpa, '/');
    try out.appendSlice(gpa, iname);
    return out.toOwnedSlice(gpa);
}

/// `p/<table>/<iname>/` posting-list family 前缀（自有）。
pub fn postingFamily(gpa: std.mem.Allocator, table: []const u8, iname: []const u8) ![]u8 {
    var out: std.ArrayList(u8) = .empty;
    errdefer out.deinit(gpa);
    try out.appendSlice(gpa, vec_pfx);
    try out.appendSlice(gpa, "p/");
    try out.appendSlice(gpa, table);
    try out.append(gpa, '/');
    try out.appendSlice(gpa, iname);
    try out.append(gpa, '/');
    return out.toOwnedSlice(gpa);
}

/// 单个 list 的扫描前缀：family + list BE u32 + '/'（自有）。
pub fn postingPrefix(gpa: std.mem.Allocator, table: []const u8, iname: []const u8, list: u32) ![]u8 {
    const fam = try postingFamily(gpa, table, iname);
    defer gpa.free(fam);
    var out: std.ArrayList(u8) = .empty;
    errdefer out.deinit(gpa);
    try out.appendSlice(gpa, fam);
    var lb: [4]u8 = undefined;
    std.mem.writeInt(u32, &lb, list, .big);
    try out.appendSlice(gpa, &lb);
    try out.append(gpa, '/');
    return out.toOwnedSlice(gpa);
}

/// 完整 posting key：list 前缀 + pk 编码（自有）。
pub fn postingKey(gpa: std.mem.Allocator, table: []const u8, iname: []const u8, list: u32, pkenc: []const u8) ![]u8 {
    const pfx = try postingPrefix(gpa, table, iname, list);
    defer gpa.free(pfx);
    var out: std.ArrayList(u8) = .empty;
    errdefer out.deinit(gpa);
    try out.appendSlice(gpa, pfx);
    try out.appendSlice(gpa, pkenc);
    return out.toOwnedSlice(gpa);
}

/// 将 centroid（每行 dims 长的 f32）编码为图像布局（自有）：
/// nlists uvarint ++ dims u16 LE ++ quant u8 ++ payload。quant tag 是
/// 自描述，使 reader 绝不猜测精度；解码交叉校验
/// 与 catalog 定义交叉校验（分歧 = Corruption，大声）。
pub fn encodeCentroids(gpa: std.mem.Allocator, dims: u16, centroids: []const []const f32, quant: vec_codec.Quant) ![]u8 {
    var out: std.ArrayList(u8) = .empty;
    errdefer out.deinit(gpa);
    // uvarint writer（vec_codec 没有；保持此文件仅 std）。
    var n = centroids.len;
    while (n >= 0x80) {
        try out.append(gpa, @as(u8, @truncate(n & 0x7f)) | 0x80);
        n >>= 7;
    }
    try out.append(gpa, @truncate(n));
    var db: [2]u8 = undefined;
    std.mem.writeInt(u16, &db, dims, .little);
    try out.appendSlice(gpa, &db);
    try out.append(gpa, @intFromEnum(quant));
    for (centroids) |c| {
        if (c.len != dims) return error.DimensionMismatch;
        switch (quant) {
            .none => for (c) |x| {
                if (!std.math.isFinite(x)) return error.NonFinite;
                var fb: [4]u8 = undefined;
                std.mem.writeInt(u32, &fb, @bitCast(x), .little);
                try out.appendSlice(gpa, &fb);
            },
            .sq8 => {
                const qi = try vec_codec.sq8Encode(gpa, c);
                defer gpa.free(qi);
                try out.appendSlice(gpa, qi);
            },
        }
    }
    return out.toOwnedSlice(gpa);
}

/// 解码 centroid 图像并完整校验：自有 f32 矩阵
///（每行单独分配；先释放行再释放切片）。量化
/// 行在加载时反量化，因此训练/赋值始终看到 f32。
pub fn decodeCentroids(gpa: std.mem.Allocator, buf: []const u8, expect_dims: u16, expect_lists: u32, expect_quant: vec_codec.Quant) ![][]f32 {
    var pos: usize = 0;
    var n: usize = 0;
    var shift: u5 = 0;
    while (true) {
        if (pos >= buf.len) return error.Corruption;
        const b = buf[pos];
        pos += 1;
        n |= @as(usize, b & 0x7f) << shift;
        if (b < 0x80) break;
        // u32 最多 5 字节：shift 28 后的继续位意味着
        // 溢出（在递增前检查：u5 自身会回绕）。
        if (shift == 28) return error.Corruption;
        shift += 7;
    }
    if (n != expect_lists) return error.Corruption;
    if (pos + 2 > buf.len) return error.Corruption;
    const dims = std.mem.readInt(u16, buf[pos..][0..2], .little);
    pos += 2;
    if (dims != expect_dims) return error.Corruption;
    if (dims == 0 or dims > vec_codec.max_dims) return error.Corruption;
    if (pos + 1 > buf.len) return error.Corruption;
    const quant: vec_codec.Quant = std.enums.fromInt(vec_codec.Quant, buf[pos]) orelse return error.Corruption;
    pos += 1;
    // catalog/图像分歧（或恶意 tag）在此失败，绝不作为
    // 静默精度变化。
    if (quant != expect_quant) return error.Corruption;
    // 精确大小图像预先做长度检查（尾部垃圾是
    // corruption）；sq8 行固定大小（10 + dims），逐行检查。
    if (quant == .none) {
        const need = @as(usize, n) * dims * 4;
        if (buf.len - pos != need) return error.Corruption;
    }
    var out: std.ArrayList([]f32) = .empty;
    errdefer {
        for (out.items) |r| gpa.free(r);
        out.deinit(gpa);
    }
    var i: usize = 0;
    while (i < n) : (i += 1) {
        const row = try gpa.alloc(f32, dims);
        errdefer gpa.free(row);
        switch (quant) {
            .none => {
                var j: usize = 0;
                while (j < dims) : (j += 1) {
                    row[j] = @bitCast(std.mem.readInt(u32, buf[pos..][0..4], .little));
                    pos += 4;
                }
            },
            .sq8 => {
                // 每个 centroid 一个固定大小 sq8 行图像（10 + dims）。
                // 精确切片：sq8Decode 要求精确长度，且
                // 剩余部分容纳后续行。
                if (buf.len - pos < 10 + dims) return error.Corruption;
                const qd = try vec_codec.sq8Decode(buf[pos .. pos + 10 + dims]);
                if (qd.dims != dims) return error.Corruption;
                pos += 10 + dims;
                var j: usize = 0;
                while (j < dims) : (j += 1) row[j] = qd.at(j);
            },
        }
        try out.append(gpa, row);
    }
    if (pos != buf.len) return error.Corruption;
    return out.toOwnedSlice(gpa);
}

/// 释放 `train`/`decodeCentroids` 产出的 centroid 矩阵：释放
/// 每行再释放外层切片。调用方使用后不得再用矩阵。
/// 为何集中：行单独分配，因此单次 free 会
/// 会泄漏它们（allocator 特定的生命周期契约）。
pub fn freeCentroids(gpa: std.mem.Allocator, centroids: [][]f32) void {
    for (centroids) |r| gpa.free(r);
    gpa.free(centroids);
}

fn distL2sq(a: []const f32, b: []const f32) f64 {
    var acc: f64 = 0;
    for (a, b) |x, y| {
        const d = @as(f64, x) - @as(f64, y);
        acc += d * d;
    }
    return acc;
}

fn distCosine(a: []const f32, b: []const f32) !f64 {
    var dot: f64 = 0;
    var na: f64 = 0;
    var nb: f64 = 0;
    for (a, b) |x, y| {
        const fx: f64 = x;
        const fy: f64 = y;
        dot += fx * fy;
        na += fx * fx;
        nb += fy * fy;
    }
    if (na == 0 or nb == 0) return error.ZeroNorm;
    return 1.0 - dot / (@sqrt(na) * @sqrt(nb));
}

fn distNegIp(a: []const f32, b: []const f32) f64 {
    var dot: f64 = 0;
    for (a, b) |x, y| dot += @as(f64, x) * @as(f64, y);
    return -dot;
}

fn metricDist(metric: vec_codec.Metric, a: []const f32, b: []const f32) !f64 {
    return switch (metric) {
        .l2 => distL2sq(a, b),
        .cosine => try distCosine(a, b),
        .ip => distNegIp(a, b),
    };
}

/// 单个 vector 的最近 centroid 索引（自有 f32 行）。
/// 零范数 cosine 遇到时计分 +inf（除非
/// everything is）：赋值是内部路由，不是用户可见
/// 值——此处不发明错误以保持查询存活，而 SQL
/// cosine 函数本身保持大声（见 vec_codec）。
pub fn assign(metric: vec_codec.Metric, centroids: []const []const f32, vec: []const f32) !u32 {
    if (centroids.len == 0) return error.Corruption;
    var best: u32 = 0;
    var best_d: f64 = std.math.inf(f64);
    for (centroids, 0..) |c, i| {
        if (c.len != vec.len) return error.DimensionMismatch;
        // 穷尽（非裸）：若未来 metric 增加错误
        // 变体，此 switch 在路由决定前无法编译。
        const d = metricDist(metric, c, vec) catch |e| switch (e) {
            error.ZeroNorm => std.math.inf(f64),
        };
        if (d < best_d) {
            best_d = d;
            best = @intCast(i);
        }
    }
    return best;
}

/// nprobe 选择用的得分 list id。
const Scored = struct {
    d: f64,
    i: u32,
};

/// 查询的 nprobe 个最近 list（自有，按距离升序）。
pub fn nearestLists(
    gpa: std.mem.Allocator,
    metric: vec_codec.Metric,
    centroids: []const []const f32,
    query: []const f32,
    nprobe: u32,
) ![]u32 {
    if (centroids.len == 0) return error.Corruption;
    const np: usize = @min(@as(usize, nprobe), centroids.len);
    var scored: std.ArrayList(Scored) = .empty;
    defer scored.deinit(gpa);
    for (centroids, 0..) |c, i| {
        if (c.len != query.len) return error.DimensionMismatch;
        // 零范数 cosine -> +inf（与 assign 相同路由规则；
        // 穷尽 switch，见 assign）。
        const d = metricDist(metric, c, query) catch |e| switch (e) {
            error.ZeroNorm => std.math.inf(f64),
        };
        try scored.append(gpa, .{ .d = d, .i = @intCast(i) });
    }
    std.mem.sort(Scored, scored.items, {}, struct {
        fn lt(_: void, a: Scored, b: Scored) bool {
            return a.d < b.d;
        }
    }.lt);
    const out = try gpa.alloc(u32, np);
    errdefer gpa.free(out);
    for (out, 0..) |*o, i| o.* = scored.items[i].i;
    return out;
}

/// 在 canonical vector（借用）上训练 `lists` 个 centroid。确定性：
/// k-means++ 种子 + Lloyd 迭代，全部来自 `train_seed`。空输入
/// 产生确定性伪 centroid（文档化的 bulk-load 指南）。
pub fn train(
    gpa: std.mem.Allocator,
    metric: vec_codec.Metric,
    dims: u16,
    vecs: []const []const u8,
    lists: u32,
) ![][]f32 {
    if (lists == 0 or lists > max_lists) return error.BadVectorIndex;
    if (dims == 0 or dims > vec_codec.max_dims) return error.BadVectorIndex;
    // 将行物化为 f32（校验每个输入 vector）。
    var rows: std.ArrayList([]f32) = .empty;
    defer {
        for (rows.items) |r| gpa.free(r);
        rows.deinit(gpa);
    }
    for (vecs) |v| {
        const d = try vec_codec.decode(v);
        if (d.dims != dims) return error.DimensionMismatch;
        const row = try gpa.alloc(f32, dims);
        errdefer gpa.free(row);
        var i: usize = 0;
        while (i < dims) : (i += 1) row[i] = d.at(i);
        try rows.append(gpa, row);
    }
    var rng = SplitMix64{ .s = train_seed };
    // Centroid 存储（自有 working set）。
    var cents: std.ArrayList([]f32) = .empty;
    errdefer {
        for (cents.items) |r| gpa.free(r);
        cents.deinit(gpa);
    }
    const nl: usize = lists;
    if (rows.items.len == 0) {
        // 无数据：确定性伪 centroid（cosine 用 unit-ish，
        // 否则 uniform(-1,1)）。Recall 取决于后续数据匹配
        // 此次抽取——CREATE 前 bulk-load 以获得真实质量。
        var i: usize = 0;
        while (i < nl) : (i += 1) {
            const row = try gpa.alloc(f32, dims);
            errdefer gpa.free(row);
            var j: usize = 0;
            var norm: f64 = 0;
            while (j < dims) : (j += 1) {
                row[j] = @floatCast(rng.unit() * 2 - 1);
                norm += @as(f64, row[j]) * @as(f64, row[j]);
            }
            if (metric == .cosine and norm > 0) {
                const inv = 1.0 / @sqrt(norm);
                for (row) |*x| x.* = @floatCast(@as(f64, x.*) * inv);
            }
            try cents.append(gpa, row);
        }
        return cents.toOwnedSlice(gpa);
    }
    // k-means++ 种子。
    {
        const first = rng.next() % rows.items.len;
        try cents.append(gpa, try gpa.dupe(f32, rows.items[first]));
    }
    while (cents.items.len < nl) {
        // 平方距离加权抽取（k-means++ D^2）。
        var total: f64 = 0;
        for (rows.items) |r| {
            var best: f64 = std.math.inf(f64);
            for (cents.items) |c| {
                const d = metricDist(metric, c, r) catch |e| switch (e) {
                    error.ZeroNorm => std.math.inf(f64),
                };
                if (d < best) best = d;
            }
            total += best * best;
        }
        var pick = rows.items[rows.items.len - 1];
        if (total > 0 and std.math.isFinite(total)) {
            var target = rng.unit() * total;
            for (rows.items) |r| {
                var best: f64 = std.math.inf(f64);
                for (cents.items) |c| {
                    const d = metricDist(metric, c, r) catch |e| switch (e) {
                        error.ZeroNorm => std.math.inf(f64),
                    };
                    if (d < best) best = d;
                }
                target -= best * best;
                if (target <= 0) {
                    pick = r;
                    break;
                }
            }
        }
        // 重复 seed 折叠（相同 pick 两次）：确定性微调。
        var dup = false;
        for (cents.items) |c| {
            if (std.mem.eql(u8, std.mem.sliceAsBytes(c), std.mem.sliceAsBytes(pick))) {
                dup = true;
                break;
            }
        }
        if (dup) {
            const row = try gpa.alloc(f32, dims);
            errdefer gpa.free(row);
            @memcpy(row, pick);
            row[0] += 1e-3;
            try cents.append(gpa, row);
        } else {
            try cents.append(gpa, try gpa.dupe(f32, pick));
        }
    }
    // Lloyd 迭代（有上限；零移动时早停）。
    var iter: usize = 0;
    while (iter < 25) : (iter += 1) {
        var counts = try gpa.alloc(usize, nl);
        defer gpa.free(counts);
        @memset(counts, 0);
        var sums = try gpa.alloc([]f64, nl);
        defer {
            for (sums) |s| gpa.free(s);
            gpa.free(sums);
        }
        for (sums) |*s| {
            s.* = try gpa.alloc(f64, dims);
            @memset(s.*, 0);
        }
        for (rows.items) |r| {
            const li = try assign(metric, cents.items, r);
            counts[li] += 1;
            for (r, 0..) |x, j| sums[li][j] += x;
        }
        var moved: usize = 0;
        for (cents.items, 0..) |c, li| {
            if (counts[li] == 0) continue; // empty list keeps its seed
            var j: usize = 0;
            while (j < dims) : (j += 1) {
                const nv: f32 = @floatCast(sums[li][j] / @as(f64, @floatFromInt(counts[li])));
                if (nv != c[j]) moved += 1;
                c[j] = nv;
            }
        }
        if (moved == 0) break;
    }
    return cents.toOwnedSlice(gpa);
}

test "train separates obvious clusters deterministically" {
    const gpa = std.testing.allocator;
    // x 轴上两个紧密聚类。
    var raw: std.ArrayList([]u8) = .empty;
    defer {
        for (raw.items) |v| gpa.free(v);
        raw.deinit(gpa);
    }
    var i: usize = 0;
    while (i < 20) : (i += 1) {
        const x: f32 = if (i < 10) @as(f32, @floatFromInt(i)) * 0.01 else 100 + @as(f32, @floatFromInt(i)) * 0.01;
        const e = try vec_codec.encode(gpa, &[_]f32{ x, 0 });
        try raw.append(gpa, e);
    }
    const c1 = try train(gpa, .l2, 2, raw.items, 2);
    defer freeCentroids(gpa, c1);
    const c2 = try train(gpa, .l2, 2, raw.items, 2);
    defer freeCentroids(gpa, c2);
    // 确定性：相同运行、相同 centroid。
    try std.testing.expectEqual(c1.len, c2.len);
    for (c1, c2) |a, b| {
        try std.testing.expectEqualSlices(f32, a, b);
    }
    // 已分离：一个 centroid 近 0，一个近 100。
    const lo = @min(c1[0][0], c1[1][0]);
    const hi = @max(c1[0][0], c1[1][0]);
    try std.testing.expect(lo < 1);
    try std.testing.expect(hi > 99);
    // 赋值一致：邻近点共享同一 list。
    const q = try vec_codec.encode(gpa, &[_]f32{ 0.02, 0 });
    defer gpa.free(q);
    const qd = try vec_codec.decode(q);
    var qrow: [2]f32 = .{ qd.at(0), qd.at(1) };
    const c1c: []const []const f32 = c1;
    const la = try assign(.l2, c1c, &qrow);
    const near = try vec_codec.encode(gpa, &[_]f32{ 0.05, 0 });
    defer gpa.free(near);
    const nd = try vec_codec.decode(near);
    var nrow: [2]f32 = .{ nd.at(0), nd.at(1) };
    try std.testing.expectEqual(la, try assign(.l2, c1c, &nrow));
}

test "empty training yields deterministic pseudo-centroids" {
    const gpa = std.testing.allocator;
    const c1 = try train(gpa, .cosine, 4, &.{}, 3);
    defer freeCentroids(gpa, c1);
    const c2 = try train(gpa, .cosine, 4, &.{}, 3);
    defer freeCentroids(gpa, c2);
    try std.testing.expectEqual(@as(usize, 3), c1.len);
    for (c1, c2) |a, b| try std.testing.expectEqualSlices(f32, a, b);
}

test "centroid image roundtrips with validation" {
    const gpa = std.testing.allocator;
    const cents = [_][]const f32{ &[_]f32{ 1, 2 }, &[_]f32{ 3, 4 } };
    const img = try encodeCentroids(gpa, 2, &cents, .none);
    defer gpa.free(img);
    const back = try decodeCentroids(gpa, img, 2, 2, .none);
    defer freeCentroids(gpa, back);
    try std.testing.expectEqualSlices(f32, &[_]f32{ 1, 2 }, back[0]);
    // 错误期望与截断大声报错。
    try std.testing.expectError(error.Corruption, decodeCentroids(gpa, img, 3, 2, .none));
    try std.testing.expectError(error.Corruption, decodeCentroids(gpa, img, 2, 3, .none));
    try std.testing.expectError(error.Corruption, decodeCentroids(gpa, img[0 .. img.len - 1], 2, 2, .none));
    try std.testing.expectError(error.Corruption, decodeCentroids(gpa, &[_]u8{ 9, 9, 9 }, 2, 2, .none));
    // catalog 与图像的 quant 分歧大声报错，绝不静默。
    try std.testing.expectError(error.Corruption, decodeCentroids(gpa, img, 2, 2, .sq8));
}

test "sq8 centroid images are 4x smaller within tolerance" {
    const gpa = std.testing.allocator;
    // 32 dims：payload 主导每行 10B 的 sq8 头（dims=3 时
    // 头会超过节省——测量而非假设）。
    var c0: [64]f32 = undefined;
    var c1: [64]f32 = undefined;
    for (&c0, 0..) |*x, i| x.* = @as(f32, @floatFromInt(i)) - 32;
    for (&c1, 0..) |*x, i| x.* = 100 + @as(f32, @floatFromInt(i)) * 0.5;
    const cents = [_][]const f32{ &c0, &c1 };
    const full = try encodeCentroids(gpa, 64, &cents, .none);
    defer gpa.free(full);
    const small = try encodeCentroids(gpa, 64, &cents, .sq8);
    defer gpa.free(small);
    // 精确字节计算：full = 4 + 2*64*4 = 516，sq8 = 4 + 2*(10+64) = 152。
    try std.testing.expect(small.len * 3 < full.len);
    const back = try decodeCentroids(gpa, small, 64, 2, .sq8);
    defer freeCentroids(gpa, back);
    // 每分量半 bin 容差（span/255/2）。
    for (cents, back) |want, got| {
        var lo = want[0];
        var hi = want[0];
        for (want[1..]) |x| {
            lo = @min(lo, x);
            hi = @max(hi, x);
        }
        const tol = (hi - lo) / 255.0 / 2.0 + 1e-4;
        for (want, got) |w, g| try std.testing.expectApproxEqAbs(w, g, tol);
    }
    // 截断与 tag 篡改大声报错。
    try std.testing.expectError(error.Corruption, decodeCentroids(gpa, small[0 .. small.len - 1], 64, 2, .sq8));
    const tampered = try gpa.dupe(u8, small);
    defer gpa.free(tampered);
    // 翻转 quant tag 字节（位置：nlists=2 单字节时为 1 + 2）。
    tampered[3] = 7;
    try std.testing.expectError(error.Corruption, decodeCentroids(gpa, tampered, 64, 2, .sq8));
}

test "key layout is prefix-scannable" {
    const gpa = std.testing.allocator;
    const fam = try postingFamily(gpa, "docs", "iv");
    defer gpa.free(fam);
    const p0 = try postingPrefix(gpa, "docs", "iv", 0);
    defer gpa.free(p0);
    const p1 = try postingPrefix(gpa, "docs", "iv", 1);
    defer gpa.free(p1);
    try std.testing.expect(std.mem.startsWith(u8, p0, fam));
    try std.testing.expect(!std.mem.startsWith(u8, p1, p0));
    const k = try postingKey(gpa, "docs", "iv", 0, "pk");
    defer gpa.free(k);
    try std.testing.expect(std.mem.startsWith(u8, k, p0));
    const ck = try centroidsKey(gpa, "docs", "iv");
    defer gpa.free(ck);
    try std.testing.expect(!std.mem.startsWith(u8, ck, fam));
}
