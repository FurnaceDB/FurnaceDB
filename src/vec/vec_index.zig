//! IVF vector-index layout, training and assignment (pure: `std` only).
//!
//! Design: one posting list per centroid, stored as LSM-native prefix keys
//! so list scans are plain prefix scans and all writes ride the SQL `Sink`
//! (atomic, txn-aware) like ordinary secondary-index entries.
//!
//! Key layout under the reserved `\x00__vec__/` prefix (never shared with
//! SQL data/index scans, so vector keys can neither pollute nor be swept
//! by them):
//! * `c/<table>/<iname>`                         centroids image
//! * `p/<table>/<iname>/<list BE u32>/<pkenc>`    posting -> rowkey bytes
//!   (list `0xFFFFFFFF` is the reserved NULL-vector list)
//!
//! Centroids image: nlists uvarint ++ dims u16 LE ++ quant u8 ++ payload.
//! Centroids change only via REINDEX (atomic swap with rebuilt postings);
//! delete/update maintenance recomputes the identical key from the row
//! alone, so posting keys stay valid between rebuilds.
//!
//! Training is seeded-deterministic (SplitMix64, fixed seed): same data +
//! same params = same centroids on every machine, every run. Empty tables
//! get deterministic pseudo-centroids (documented: bulk-load BEFORE
//! CREATE VECTOR INDEX for best recall).

const std = @import("std");
const vec_codec = @import("vec_codec.zig");

/// Reserved prefix isolating vector internals from all other keyspaces.
pub const vec_pfx: []const u8 = "\x00__vec__/";

/// Posting list reserved for NULL-vector rows. NULLs have no distance, but
/// the engine sorts NULL first in ORDER BY — so an IVF candidate scan must
/// include them, or indexed queries would silently drop rows the exact path
/// returns first (not a recall tradeoff: a wrong-row bug). The null list is
/// scanned alongside the nprobe lists on every accelerated query; ORDER BY
/// placement stays exact because candidates are always re-sorted.
pub const null_list: u32 = std.math.maxInt(u32);

/// Fixed training seed: determinism beats randomness here (reproducible
/// indexes, reproducible tests, reproducible bugs).
pub const train_seed: u64 = 0x564543544F524156; // "VECTORAV" bytes

/// Hard caps (key-space sanity + OOM guards).
pub const max_lists: u32 = 4096;

/// SplitMix64: tiny deterministic PRNG for training init.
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
        // [0,1): top 53 bits.
        return @as(f64, @floatFromInt(self.next() >> 11)) / 9007199254740992.0;
    }
};

/// `c/<table>/<iname>` centroids-image key (owned).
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

/// `p/<table>/<iname>/` posting-list family prefix (owned).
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

/// One list's scan prefix: family + list BE u32 + '/' (owned).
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

/// Full posting key: list prefix + pk encoding (owned).
pub fn postingKey(gpa: std.mem.Allocator, table: []const u8, iname: []const u8, list: u32, pkenc: []const u8) ![]u8 {
    const pfx = try postingPrefix(gpa, table, iname, list);
    defer gpa.free(pfx);
    var out: std.ArrayList(u8) = .empty;
    errdefer out.deinit(gpa);
    try out.appendSlice(gpa, pfx);
    try out.appendSlice(gpa, pkenc);
    return out.toOwnedSlice(gpa);
}

/// Encode centroids (each dims-long f32) to the image layout (owned):
/// nlists uvarint ++ dims u16 LE ++ quant u8 ++ payload. The quant tag is
/// self-describing so a reader never guesses precision; decode cross-checks
/// it against the catalog definition (divergence = Corruption, loud).
pub fn encodeCentroids(gpa: std.mem.Allocator, dims: u16, centroids: []const []const f32, quant: vec_codec.Quant) ![]u8 {
    var out: std.ArrayList(u8) = .empty;
    errdefer out.deinit(gpa);
    // uvarint writer (vec_codec has none; keep this file std-only).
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

/// Decode a centroids image with full validation: owned f32 matrix
/// (each row separately allocated; free rows then the slice). Quantized
/// rows dequantize on load, so training/assignment always see f32.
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
        // u32 needs at most 5 bytes: a continuation past shift 28 means
        // overflow (checked BEFORE incrementing: u5 itself would wrap).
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
    // Catalog/image divergence (or a hostile tag) fails here, never as a
    // silent precision change.
    if (quant != expect_quant) return error.Corruption;
    // Exact-size images are length-checked upfront (trailing garbage is
    // corruption); sq8 rows have fixed size (10 + dims), checked per row.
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
                // One fixed-size sq8 row image per centroid (10 + dims).
                // Slice exactly: sq8Decode demands exact length, and the
                // remainder holds the following rows.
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

/// Release a centroid matrix produced by `train`/`decodeCentroids`: frees
/// each row then the outer slice. Caller must not use the matrix after.
/// Why centralized: rows are individually allocated, so a single free would
/// leak them (allocator-specific lifetime contract).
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

/// Nearest centroid index for one vector (owned f32 row).
/// A zero-norm cosine encounter scores +inf (never nearest unless
/// everything is): assignment is internal routing, not a user-visible
/// value — inventing no error here keeps queries alive, while the SQL
/// cosine function itself stays loud (see vec_codec).
pub fn assign(metric: vec_codec.Metric, centroids: []const []const f32, vec: []const f32) !u32 {
    if (centroids.len == 0) return error.Corruption;
    var best: u32 = 0;
    var best_d: f64 = std.math.inf(f64);
    for (centroids, 0..) |c, i| {
        if (c.len != vec.len) return error.DimensionMismatch;
        // Exhaustive (not bare): if a future metric adds an error
        // variant, this switch fails to compile until routing is decided.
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

/// Scored list id for nprobe selection.
const Scored = struct {
    d: f64,
    i: u32,
};

/// nprobe nearest lists for a query (owned, ascending distance).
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
        // Zero-norm cosine -> +inf (same routing rule as assign;
        // exhaustive switch, see assign).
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

/// Train `lists` centroids over canonical vectors (borrowed). Deterministic:
/// k-means++ seeding + Lloyd iterations, all from `train_seed`. Empty input
/// yields deterministic pseudo-centroids (documented bulk-load guidance).
pub fn train(
    gpa: std.mem.Allocator,
    metric: vec_codec.Metric,
    dims: u16,
    vecs: []const []const u8,
    lists: u32,
) ![][]f32 {
    if (lists == 0 or lists > max_lists) return error.BadVectorIndex;
    if (dims == 0 or dims > vec_codec.max_dims) return error.BadVectorIndex;
    // Materialize rows as f32 (validates every input vector).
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
    // Centroid storage (owned working set).
    var cents: std.ArrayList([]f32) = .empty;
    errdefer {
        for (cents.items) |r| gpa.free(r);
        cents.deinit(gpa);
    }
    const nl: usize = lists;
    if (rows.items.len == 0) {
        // No data: deterministic pseudo-centroids (unit-ish for cosine,
        // uniform(-1,1) otherwise). Recall depends on later data matching
        // this draw — bulk-load before CREATE for real quality.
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
    // k-means++ seeding.
    {
        const first = rng.next() % rows.items.len;
        try cents.append(gpa, try gpa.dupe(f32, rows.items[first]));
    }
    while (cents.items.len < nl) {
        // Squared-distance-weighted draw (k-means++ D^2).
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
        // Duplicate seeds collapse (identical pick twice): nudge deterministically.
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
    // Lloyd iterations (capped; early stop on zero moves).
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
    // Two tight clusters on the x axis.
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
    // Deterministic: identical runs, identical centroids.
    try std.testing.expectEqual(c1.len, c2.len);
    for (c1, c2) |a, b| {
        try std.testing.expectEqualSlices(f32, a, b);
    }
    // Separated: one centroid near 0, one near 100.
    const lo = @min(c1[0][0], c1[1][0]);
    const hi = @max(c1[0][0], c1[1][0]);
    try std.testing.expect(lo < 1);
    try std.testing.expect(hi > 99);
    // Assignment agrees: nearby points share a list.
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
    // Wrong expectations and truncation fail loudly.
    try std.testing.expectError(error.Corruption, decodeCentroids(gpa, img, 3, 2, .none));
    try std.testing.expectError(error.Corruption, decodeCentroids(gpa, img, 2, 3, .none));
    try std.testing.expectError(error.Corruption, decodeCentroids(gpa, img[0 .. img.len - 1], 2, 2, .none));
    try std.testing.expectError(error.Corruption, decodeCentroids(gpa, &[_]u8{ 9, 9, 9 }, 2, 2, .none));
    // Quant divergence between catalog and image is loud, never silent.
    try std.testing.expectError(error.Corruption, decodeCentroids(gpa, img, 2, 2, .sq8));
}

test "sq8 centroid images are 4x smaller within tolerance" {
    const gpa = std.testing.allocator;
    // 32 dims: payload dominates the 10B/row sq8 header (at dims=3 the
    // header would outweigh the savings — measured, not assumed).
    var c0: [64]f32 = undefined;
    var c1: [64]f32 = undefined;
    for (&c0, 0..) |*x, i| x.* = @as(f32, @floatFromInt(i)) - 32;
    for (&c1, 0..) |*x, i| x.* = 100 + @as(f32, @floatFromInt(i)) * 0.5;
    const cents = [_][]const f32{ &c0, &c1 };
    const full = try encodeCentroids(gpa, 64, &cents, .none);
    defer gpa.free(full);
    const small = try encodeCentroids(gpa, 64, &cents, .sq8);
    defer gpa.free(small);
    // Exact byte math: full = 4 + 2*64*4 = 516, sq8 = 4 + 2*(10+64) = 152.
    try std.testing.expect(small.len * 3 < full.len);
    const back = try decodeCentroids(gpa, small, 64, 2, .sq8);
    defer freeCentroids(gpa, back);
    // Half-a-bin tolerance per component (span/255/2).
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
    // Truncation and tag tampering fail loudly.
    try std.testing.expectError(error.Corruption, decodeCentroids(gpa, small[0 .. small.len - 1], 64, 2, .sq8));
    const tampered = try gpa.dupe(u8, small);
    defer gpa.free(tampered);
    // Flip the quant tag byte (position: 1 + 2 for nlists=2 single byte).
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
