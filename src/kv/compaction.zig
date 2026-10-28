//! Compaction 文件构建：从 `db.zig` 提取出的纯 CPU 辅助。
//!
//! 本文件存在的原因：`db.zig`（2700 行 orchestrator）曾同时拥有
//! compaction *调度*（哪些 level、哪些文件、manifest 编辑、
//! 线程）与 compaction *文件构建*（从排序后的 survivor 切片生成
//! size-rolled SST 镜像）。后者是纯的——无文件号、无 I/O、无版本编辑，
//! 可安全在 worker 上运行——因此放这里，零 DB 状态即可独立测试。
//! `db.zig` 保留调度并调用之。

const std = @import("std");
const keys = @import("keys.zig");
const sstable = @import("sstable.zig");
const compression_mod = @import("compression.zig");

/// 由调用方 allocator 拥有的一个排序 survivor 条目。
pub const Entry = struct {
    enc: []u8,
    val: []u8,
};

/// 一个完成的 SSTable 镜像及其文件元数据输入，全部由传给
/// `buildChunkFiles` 的 allocator 拥有。调用方（`db.zig` 的
/// `publishBuiltFiles`）消费它们：边界 dup 进 version，
/// 字节在写入后释放。
pub const BuiltFile = struct {
    bytes: []u8,
    smallest: []u8,
    largest: []u8,
    sseq: keys.SequenceNum,
    lseq: keys.SequenceNum,

    /// 释放 built 文件的 bytes/smallest/largest owned 缓冲区。
    pub fn deinit(self: *BuiltFile, gpa: std.mem.Allocator) void {
        gpa.free(self.bytes);
        gpa.free(self.smallest);
        gpa.free(self.largest);
        self.* = undefined;
    }
};

/// `buildChunkFiles` 的旋钮，由调用方从 `Options` 投影。
/// 用参数对象（而非四个散落参数）以便新增旋钮不 churn 每个
/// 调用点与 worker-slot 结构。
pub const BuildOptions = struct {
    block_size: usize,
    compression: compression_mod.Compression,
    zstd_level: i32,
    target_file_size: usize,
};

/// 为排序后的 survivor 切片构建 size-rolled SSTable 镜像。
/// 追加到 `out`；出错时释放本调用追加的条目。
pub fn buildChunkFiles(
    alloc: std.mem.Allocator,
    opts: BuildOptions,
    owned: []Entry,
    kept: []const usize,
    out: *std.ArrayList(BuiltFile),
) !void {
    if (kept.len == 0) return;
    const start = out.items.len;
    errdefer {
        for (out.items[start..]) |*f| f.deinit(alloc);
        out.items.len = start;
    }
    var builder = try sstable.TableBuilder.initWithCompressionLevel(alloc, opts.block_size, opts.compression, opts.zstd_level);
    var builder_live = true;
    defer if (builder_live) builder.deinit();
    var cur_size: usize = 0;
    var first_in_file: bool = true;
    var file_small: ?[]u8 = null;
    defer if (file_small) |b| alloc.free(b);
    var file_large: ?[]u8 = null;
    defer if (file_large) |b| alloc.free(b);
    var file_sseq: keys.SequenceNum = keys.kMaxSequenceNum;
    var file_lseq: keys.SequenceNum = 0;
    for (kept) |idx| {
        const e = owned[idx];
        try builder.add(e.enc, e.val);
        cur_size += e.enc.len + e.val.len;
        const d = try keys.InternalKey.decodeBorrowed(e.enc);
        if (first_in_file) {
            if (file_small) |b| alloc.free(b);
            file_small = try alloc.dupe(u8, e.enc);
            file_sseq = d.seq;
            first_in_file = false;
        }
        if (file_large) |b| alloc.free(b);
        file_large = try alloc.dupe(u8, e.enc);
        if (d.seq < file_sseq) file_sseq = d.seq;
        if (d.seq > file_lseq) file_lseq = d.seq;
        if (cur_size >= opts.target_file_size) {
            const fb = try builder.finish();
            builder.deinit();
            builder_live = false;
            try out.append(alloc, .{
                .bytes = fb,
                .smallest = file_small.?,
                .largest = file_large.?,
                .sseq = file_sseq,
                .lseq = file_lseq,
            });
            file_small = null;
            file_large = null;
            builder = try sstable.TableBuilder.initWithCompressionLevel(alloc, opts.block_size, opts.compression, opts.zstd_level);
            builder_live = true;
            cur_size = 0;
            first_in_file = true;
            file_sseq = keys.kMaxSequenceNum;
            file_lseq = 0;
        }
    }
    if (!first_in_file) {
        const fb = try builder.finish();
        builder.deinit();
        builder_live = false;
        try out.append(alloc, .{
            .bytes = fb,
            .smallest = file_small.?,
            .largest = file_large.?,
            .sseq = file_sseq,
            .lseq = file_lseq,
        });
        file_small = null;
        file_large = null;
    } else {
        builder.deinit();
        builder_live = false;
    }
}

/// 将排序后的 survivor 索引切分为 <= parts 个连续 chunk，把切分点
/// 向前对齐到 user 边界，使没有 user 组跨文件。
/// 返回 owned 的边界偏移，以 0 开头、以 kept.len 结尾。
pub fn chunkBounds(
    allocator: std.mem.Allocator,
    owned: []Entry,
    kept: []const usize,
    parts: usize,
) !std.ArrayList(usize) {
    var bounds: std.ArrayList(usize) = .empty;
    errdefer bounds.deinit(allocator);
    try bounds.append(allocator, 0);
    const want = @max(@min(parts, kept.len), 1);
    var c: usize = 1;
    while (c < want) : (c += 1) {
        var pos = (kept.len * c) / want;
        while (pos < kept.len) {
            const cur_u = (try keys.InternalKey.decodeBorrowed(owned[kept[pos]].enc)).user_key;
            const prev_u = (try keys.InternalKey.decodeBorrowed(owned[kept[pos - 1]].enc)).user_key;
            if (!std.mem.eql(u8, cur_u, prev_u)) break;
            pos += 1;
        }
        if (pos < kept.len) try bounds.append(allocator, pos);
    }
    try bounds.append(allocator, kept.len);
    return bounds;
}

fn makeEntry(gpa: std.mem.Allocator, key: []const u8, seq: keys.SequenceNum) !Entry {
    const enc = try gpa.alloc(u8, key.len + 8);
    @memcpy(enc[0..key.len], key);
    keys.encodeTrailer(enc[key.len..][0..8], seq, .set);
    const val = try gpa.dupe(u8, "v");
    return .{ .enc = enc, .val = val };
}

test "chunkBounds snaps splits to user boundaries" {
    const gpa = std.testing.allocator;
    var owned: std.ArrayList(Entry) = .empty;
    defer {
        for (owned.items) |e| {
            gpa.free(e.enc);
            gpa.free(e.val);
        }
        owned.deinit(gpa);
    }
    // "a" 两条、"b" 两条（每 user 组 newest-first）。
    for ([_]struct { k: []const u8, s: u64 }{ .{ .k = "a", .s = 2 }, .{ .k = "a", .s = 1 }, .{ .k = "b", .s = 2 }, .{ .k = "b", .s = 1 } }) |e| {
        try owned.append(gpa, try makeEntry(gpa, e.k, e.s));
    }
    const kept = [_]usize{ 0, 1, 2, 3 };
    var bounds = try chunkBounds(gpa, owned.items, &kept, 2);
    defer bounds.deinit(gpa);
    // 必须在 user 组之间切分，绝不切在组内。
    try std.testing.expectEqualSlices(usize, &[_]usize{ 0, 2, 4 }, bounds.items);
}

test "buildChunkFiles rolls by size with valid bounds" {
    const gpa = std.testing.allocator;
    var owned: std.ArrayList(Entry) = .empty;
    defer {
        for (owned.items) |e| {
            gpa.free(e.enc);
            gpa.free(e.val);
        }
        owned.deinit(gpa);
    }
    var kept: std.ArrayList(usize) = .empty;
    defer kept.deinit(gpa);
    var i: usize = 0;
    while (i < 8) : (i += 1) {
        var kbuf: [8]u8 = undefined;
        const k = try std.fmt.bufPrint(&kbuf, "k{d}", .{i});
        try owned.append(gpa, try makeEntry(gpa, k, 1));
        try kept.append(gpa, i);
    }
    var out: std.ArrayList(BuiltFile) = .empty;
    defer {
        for (out.items) |*f| f.deinit(gpa);
        out.deinit(gpa);
    }
    // 极小目标迫使产生多个输出文件。
    try buildChunkFiles(gpa, .{ .block_size = 256, .compression = .none, .zstd_level = 3, .target_file_size = 16 }, owned.items, kept.items, &out);
    try std.testing.expect(out.items.len > 1);
    for (out.items) |f| {
        const small = try keys.InternalKey.decodeBorrowed(f.smallest);
        const large = try keys.InternalKey.decodeBorrowed(f.largest);
        try std.testing.expect(std.mem.order(u8, small.user_key, large.user_key) != .gt);
        try std.testing.expect(f.bytes.len > 0);
    }
}

// ---------------------------------------------------------------------------
// Version GC 策略：一个 user-key 版本链的哪些条目在
// compaction 中存活（原样从 db.zig 移动：纯函数作用于 entry 切片，零 DB
// 状态，下方无需打开数据库即可单元测试）。
// ---------------------------------------------------------------------------

/// 无 snapshot 的 GC，处理一个 user 组 [i, j)（seq 降序）：把 survivor
/// 索引追加到 kept_idx。从最新开始遍历 merge operands 到终止符，
/// 保留 merges 与终止符；DEL 终止符单独存活，以便继续遮蔽更低 level
/// 及其上的 merges。仅 merge 的组保留所有 operands。
/// 带 snapshot 的组 GC，处理一个 user-key 版本链 [i..j)
/// （newest-first）。保留比 `oldest` 更新的所有版本，加上在 `oldest`
/// 处的可见链（其上或等于它的 newest SET/DEL 终止 run，含 merges）；
/// 其余丢弃。
///
/// 正确性：被丢弃的版本位于对最老 snapshot 可见的终止符之下，因此
/// 对所有 >= oldest 的 snapshot 不可见（chain 读总是先终止于它）。
/// Merge chain 保持完整，因为整个可见链被保留；tombstone 遮蔽与
/// `gcGroupNoSnaps` 一致（tombstone 上的 merges 仍被丢弃）。Rangedel
/// 记录从不是终止符（与无 snapshot 路径相同）。
pub fn gcGroupWithSnap(
    gpa: std.mem.Allocator,
    owned: []Entry,
    kept_idx: *std.ArrayList(usize),
    i: usize,
    j: usize,
    oldest: keys.SequenceNum,
) !void {
    try gcGroupWithSnapFree(gpa, owned, kept_idx, i, j, oldest);
}

/// 无 snapshot 的组 GC：保留最新终止符（以及 SET 上的 merges），若无终止符则保留所有 merges；丢弃被遮蔽的旧版本。
pub fn gcGroupNoSnaps(
    gpa: std.mem.Allocator,
    owned: []Entry,
    kept_idx: *std.ArrayList(usize),
    i: usize,
    j: usize,
) !void {
    var t = i;
    while (t < j) {
        const dt = try keys.InternalKey.decodeBorrowed(owned[t].enc);
        switch (dt.kind) {
            .merge => {
                t += 1;
                continue;
            },
            .set, .del, .singledel, .deletesized => break,
            .rangedel, _ => {
                t += 1;
                continue;
            },
        }
    }
    if (t >= j) {
        for (i..j) |k| try kept_idx.append(gpa, k);
    } else {
        const dt = try keys.InternalKey.decodeBorrowed(owned[t].enc);
        if (dt.kind == .del or dt.kind == .singledel or dt.kind == .deletesized) {
            try kept_idx.append(gpa, t);
        } else {
            for (i..t + 1) |k| try kept_idx.append(gpa, k);
        }
    }
}

/// `DB.gcGroupWithSnap` 的自由函数核心（纯函数，作用于 entry 切片；
/// 无需数据库即可单元测试）。
pub fn gcGroupWithSnapFree(
    gpa: std.mem.Allocator,
    owned: []Entry,
    kept_idx: *std.ArrayList(usize),
    i: usize,
    j: usize,
    oldest: keys.SequenceNum,
) !void {
    var k = i;
    while (k < j) {
        const d = try keys.InternalKey.decodeBorrowed(owned[k].enc);
        if (d.seq <= oldest) break;
        k += 1;
    }
    for (i..k) |t| try kept_idx.append(gpa, t);
    var t = k;
    while (t < j) {
        const dt = try keys.InternalKey.decodeBorrowed(owned[t].enc);
        switch (dt.kind) {
            .merge => {
                t += 1;
                continue;
            },
            .set, .del, .singledel, .deletesized => break,
            .rangedel, _ => {
                t += 1;
                continue;
            },
        }
    }
    if (t >= j) {
        for (k..j) |x| try kept_idx.append(gpa, x);
    } else {
        const dt = try keys.InternalKey.decodeBorrowed(owned[t].enc);
        if (dt.kind == .del or dt.kind == .singledel or dt.kind == .deletesized) {
            try kept_idx.append(gpa, t);
        } else {
            for (k..t + 1) |x| try kept_idx.append(gpa, x);
        }
    }
}

pub const GcCase = struct {
    seq: keys.SequenceNum,
    kind: keys.Kind,
};

/// 构建 newest-first 测试组（全部 owned；调用方经 list 释放）。
fn gcTestGroup(gpa: std.mem.Allocator, cases: []const GcCase) !std.ArrayList(Entry) {
    var out: std.ArrayList(Entry) = .empty;
    errdefer {
        for (out.items) |*e| {
            gpa.free(e.enc);
            gpa.free(e.val);
        }
        out.deinit(gpa);
    }
    for (cases) |c| {
        var enc: std.ArrayList(u8) = .empty;
        defer enc.deinit(gpa);
        try enc.appendSlice(gpa, "k");
        var tr: [8]u8 = undefined;
        keys.encodeTrailer(&tr, c.seq, c.kind);
        try enc.appendSlice(gpa, &tr);
        try out.append(gpa, .{
            .enc = try enc.toOwnedSlice(gpa),
            .val = try gpa.dupe(u8, "v"),
        });
    }
    return out;
}

fn gcKept(gpa: std.mem.Allocator, cases: []const GcCase, oldest: keys.SequenceNum) ![]usize {
    var owned = try gcTestGroup(gpa, cases);
    defer {
        for (owned.items) |*e| {
            gpa.free(e.enc);
            gpa.free(e.val);
        }
        owned.deinit(gpa);
    }
    var kept: std.ArrayList(usize) = .empty;
    errdefer kept.deinit(gpa);
    try gcGroupWithSnapFree(gpa, owned.items, &kept, 0, owned.items.len, oldest);
    return kept.toOwnedSlice(gpa);
}

test "gc with snap drops shadowed history, keeps visible chain" {
    const gpa = std.testing.allocator;
    // SET@12, SET@8, SET@5, oldest 10：保留 12 + 可见的 8，丢弃 5。
    {
        const kept = try gcKept(gpa, &.{ .{ .seq = 12, .kind = .set }, .{ .seq = 8, .kind = .set }, .{ .seq = 5, .kind = .set } }, 10);
        defer gpa.free(kept);
        try std.testing.expectEqualSlices(usize, &.{ 0, 1 }, kept);
    }
    // Merge chain 完整：MERGE@12, MERGE@8, SET@5 -> 全部保留。
    {
        const kept = try gcKept(gpa, &.{ .{ .seq = 12, .kind = .merge }, .{ .seq = 8, .kind = .merge }, .{ .seq = 5, .kind = .set } }, 10);
        defer gpa.free(kept);
        try std.testing.expectEqualSlices(usize, &.{ 0, 1, 2 }, kept);
    }
    // Tombstone 终止：DEL@9, SET@5 -> 仅 tombstone。
    {
        const kept = try gcKept(gpa, &.{ .{ .seq = 9, .kind = .del }, .{ .seq = 5, .kind = .set } }, 10);
        defer gpa.free(kept);
        try std.testing.expectEqualSlices(usize, &.{0}, kept);
    }
    // 更新的 merge + 下方 tombstone：MERGE@12, DEL@9, SET@5 -> [0,1]。
    {
        const kept = try gcKept(gpa, &.{ .{ .seq = 12, .kind = .merge }, .{ .seq = 9, .kind = .del }, .{ .seq = 5, .kind = .set } }, 10);
        defer gpa.free(kept);
        try std.testing.expectEqualSlices(usize, &.{ 0, 1 }, kept);
    }
    // 边界：SET@10 == oldest 可见，SET@5 丢弃。
    {
        const kept = try gcKept(gpa, &.{ .{ .seq = 10, .kind = .set }, .{ .seq = 5, .kind = .set } }, 10);
        defer gpa.free(kept);
        try std.testing.expectEqualSlices(usize, &.{0}, kept);
    }
    // 全部更新：无丢弃。
    {
        const kept = try gcKept(gpa, &.{ .{ .seq = 12, .kind = .set }, .{ .seq = 11, .kind = .set } }, 10);
        defer gpa.free(kept);
        try std.testing.expectEqualSlices(usize, &.{ 0, 1 }, kept);
    }
    // 更新的 tombstone + 更旧 base：DEL@12, SET@5 -> 两者保留。
    {
        const kept = try gcKept(gpa, &.{ .{ .seq = 12, .kind = .del }, .{ .seq = 5, .kind = .set } }, 10);
        defer gpa.free(kept);
        try std.testing.expectEqualSlices(usize, &.{ 0, 1 }, kept);
    }
    // horizon 之下的仅 merge 历史保持完整。
    {
        const kept = try gcKept(gpa, &.{ .{ .seq = 8, .kind = .merge }, .{ .seq = 6, .kind = .merge } }, 10);
        defer gpa.free(kept);
        try std.testing.expectEqualSlices(usize, &.{ 0, 1 }, kept);
    }
}
