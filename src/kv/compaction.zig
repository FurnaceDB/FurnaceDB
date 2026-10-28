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

    /// Free bytes/smallest/largest owned buffers of a built file.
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

// ---------------------------------------------------------------------------
// Version GC policy: which entries of one user-key version chain survive a
// compaction (moved verbatim from db.zig: pure over the entry slice, zero DB
// state, unit-tested below without opening a database).
// ---------------------------------------------------------------------------

/// No-snapshot GC for one user group [i, j) (seq desc): appends survivor
/// indices to kept_idx. Walks newest-first through merge operands to the
/// terminator and keeps the merges plus the terminator; a DEL terminator
/// survives alone so it keeps shadowing lower levels and the merges above
/// it. Merge-only groups keep every operand.
/// Snapshot-aware group GC for one user-key version chain [i..j)
/// (newest-first). Keeps every version newer than `oldest`, plus the
/// visible chain at `oldest` (newest SET/DEL-terminated run at or below
/// it, merges included); drops the rest.
///
/// Soundness: a dropped version sits below a terminator visible to the
/// oldest snapshot, hence invisible to every snapshot >= oldest (chain
/// reads always terminate at it first). Merge chains stay intact
/// because the whole visible chain is kept; tombstone shadowing matches
/// `gcGroupNoSnaps` (merges above a tombstone stay dropped). Rangedel
/// records are never terminators (same as the no-snapshot path).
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

/// Snapshot-unaware group GC: keep the newest terminator (and merges above a SET) or all merges if no terminator; drops shadowed older versions.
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

/// Free-function core of `DB.gcGroupWithSnap` (pure over the entry slice;
/// unit-testable without a database).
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

/// Build a newest-first test group (all owned; caller frees via list).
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
    // SET@12, SET@8, SET@5, oldest 10: keep 12 + visible 8, drop 5.
    {
        const kept = try gcKept(gpa, &.{ .{ .seq = 12, .kind = .set }, .{ .seq = 8, .kind = .set }, .{ .seq = 5, .kind = .set } }, 10);
        defer gpa.free(kept);
        try std.testing.expectEqualSlices(usize, &.{ 0, 1 }, kept);
    }
    // Merge chain intact: MERGE@12, MERGE@8, SET@5 -> all kept.
    {
        const kept = try gcKept(gpa, &.{ .{ .seq = 12, .kind = .merge }, .{ .seq = 8, .kind = .merge }, .{ .seq = 5, .kind = .set } }, 10);
        defer gpa.free(kept);
        try std.testing.expectEqualSlices(usize, &.{ 0, 1, 2 }, kept);
    }
    // Tombstone terminates: DEL@9, SET@5 -> tombstone only.
    {
        const kept = try gcKept(gpa, &.{ .{ .seq = 9, .kind = .del }, .{ .seq = 5, .kind = .set } }, 10);
        defer gpa.free(kept);
        try std.testing.expectEqualSlices(usize, &.{0}, kept);
    }
    // Newer merge + tombstone below: MERGE@12, DEL@9, SET@5 -> [0,1].
    {
        const kept = try gcKept(gpa, &.{ .{ .seq = 12, .kind = .merge }, .{ .seq = 9, .kind = .del }, .{ .seq = 5, .kind = .set } }, 10);
        defer gpa.free(kept);
        try std.testing.expectEqualSlices(usize, &.{ 0, 1 }, kept);
    }
    // Boundary: SET@10 == oldest is visible, SET@5 drops.
    {
        const kept = try gcKept(gpa, &.{ .{ .seq = 10, .kind = .set }, .{ .seq = 5, .kind = .set } }, 10);
        defer gpa.free(kept);
        try std.testing.expectEqualSlices(usize, &.{0}, kept);
    }
    // All newer: nothing drops.
    {
        const kept = try gcKept(gpa, &.{ .{ .seq = 12, .kind = .set }, .{ .seq = 11, .kind = .set } }, 10);
        defer gpa.free(kept);
        try std.testing.expectEqualSlices(usize, &.{ 0, 1 }, kept);
    }
    // Newer tombstone + older base: DEL@12, SET@5 -> both kept.
    {
        const kept = try gcKept(gpa, &.{ .{ .seq = 12, .kind = .del }, .{ .seq = 5, .kind = .set } }, 10);
        defer gpa.free(kept);
        try std.testing.expectEqualSlices(usize, &.{ 0, 1 }, kept);
    }
    // Merge-only history below horizon stays whole.
    {
        const kept = try gcKept(gpa, &.{ .{ .seq = 8, .kind = .merge }, .{ .seq = 6, .kind = .merge } }, 10);
        defer gpa.free(kept);
        try std.testing.expectEqualSlices(usize, &.{ 0, 1 }, kept);
    }
}
