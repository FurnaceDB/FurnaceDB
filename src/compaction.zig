//! Compaction file building: pure CPU helpers extracted from `db.zig`.
//!
//! Why this file exists: `db.zig` (the 2700-line orchestrator) used to own
//! both compaction *scheduling* (which levels, which files, manifest edits,
//! threading) and compaction *file building* (size-rolled SST images from a
//! sorted survivor slice). The latter is pure — no file numbers, no I/O, no
//! version edits, safe to run on a worker — so it lives here, independently
//! testable with zero DB state. `db.zig` keeps orchestration and calls in.

const std = @import("std");
const keys = @import("keys.zig");
const sstable = @import("sstable.zig");
const compression_mod = @import("compression.zig");

/// One sorted survivor entry owned by the caller's allocator.
pub const Entry = struct {
    enc: []u8,
    val: []u8,
};

/// One finished SSTable image plus its file-metadata inputs, all owned by
/// the allocator passed to `buildChunkFiles`. The caller (`db.zig`
/// `publishBuiltFiles`) consumes these: bounds are duped into the version,
/// bytes are freed after writing.
pub const BuiltFile = struct {
    bytes: []u8,
    smallest: []u8,
    largest: []u8,
    sseq: keys.SequenceNum,
    lseq: keys.SequenceNum,

    pub fn deinit(self: *BuiltFile, gpa: std.mem.Allocator) void {
        gpa.free(self.bytes);
        gpa.free(self.smallest);
        gpa.free(self.largest);
        self.* = undefined;
    }
};

/// Knobs for `buildChunkFiles`, projected from `Options` by the caller.
/// A param object (not four loose args) so new knobs don't churn every
/// call site and worker-slot struct.
pub const BuildOptions = struct {
    block_size: usize,
    compression: compression_mod.Compression,
    zstd_level: i32,
    target_file_size: usize,
};

/// Build size-rolled SSTable images for a sorted survivor slice.
/// Appends to `out`; on error, entries appended by this call are freed.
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

/// Split sorted survivor indices into <= parts contiguous chunks, snapping
/// splits forward to user boundaries so no user group straddles files.
/// Returns owned bound offsets starting with 0 and ending with kept.len.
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
    // Two entries for "a", two for "b" (newest-first per user group).
    for ([_]struct { k: []const u8, s: u64 }{ .{ .k = "a", .s = 2 }, .{ .k = "a", .s = 1 }, .{ .k = "b", .s = 2 }, .{ .k = "b", .s = 1 } }) |e| {
        try owned.append(gpa, try makeEntry(gpa, e.k, e.s));
    }
    const kept = [_]usize{ 0, 1, 2, 3 };
    var bounds = try chunkBounds(gpa, owned.items, &kept, 2);
    defer bounds.deinit(gpa);
    // Must split between user groups, never inside one.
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
    // Tiny target forces multiple output files.
    try buildChunkFiles(gpa, .{ .block_size = 256, .compression = .none, .zstd_level = 3, .target_file_size = 16 }, owned.items, kept.items, &out);
    try std.testing.expect(out.items.len > 1);
    for (out.items) |f| {
        const small = try keys.InternalKey.decodeBorrowed(f.smallest);
        const large = try keys.InternalKey.decodeBorrowed(f.largest);
        try std.testing.expect(std.mem.order(u8, small.user_key, large.user_key) != .gt);
        try std.testing.expect(f.bytes.len > 0);
    }
}
