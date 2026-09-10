//! Metamorphic conformance runner: deterministic seeded workloads checked
//! against an in-memory reference model. Exercises writes, batches, merges,
//! range dels/keys, snapshots, flush, compaction, iterators and reopen
//! recovery. zig-modern: explicit allocators, no globals, xorshift PRNG.

const std = @import("std");
const keys = @import("keys.zig");
const db_mod = @import("db.zig");

const ModelVer = struct {
    seq: keys.SequenceNum,
    kind: keys.Kind,
    value: []u8, // owned; empty for tombstones
};

const Model = struct {
    allocator: std.mem.Allocator,
    // user key -> versions newest-first (we prepend).
    table: std.StringHashMapUnmanaged(std.ArrayList(ModelVer)),
    range_keys: std.ArrayList(RangeKeyVer),
    next_seq: keys.SequenceNum,

    const RangeKeyVer = struct {
        start: []u8,
        end: []u8,
        suffix: []u8,
        value: []u8,
        seq: keys.SequenceNum,
        kind: u8,
    };

    fn init(allocator: std.mem.Allocator) Model {
        return .{ .allocator = allocator, .table = .empty, .range_keys = .empty, .next_seq = 1 };
    }

    fn deinit(self: *Model) void {
        var it = self.table.iterator();
        while (it.next()) |kv| {
            self.allocator.free(kv.key_ptr.*);
            for (kv.value_ptr.items) |*v| self.allocator.free(v.value);
            kv.value_ptr.deinit(self.allocator);
        }
        self.table.deinit(self.allocator);
        for (self.range_keys.items) |*r| {
            self.allocator.free(r.start);
            self.allocator.free(r.end);
            self.allocator.free(r.suffix);
            self.allocator.free(r.value);
        }
        self.range_keys.deinit(self.allocator);
    }

    fn versionsFor(self: *Model, key: []const u8) !*std.ArrayList(ModelVer) {
        if (self.table.getPtr(key)) |p| return p;
        const kd = try self.allocator.dupe(u8, key);
        errdefer self.allocator.free(kd);
        try self.table.put(self.allocator, kd, .empty);
        return self.table.getPtr(kd).?;
    }

    fn putPoint(self: *Model, seq: keys.SequenceNum, kind: keys.Kind, key: []const u8, value: []const u8) !void {
        const list = try self.versionsFor(key);
        try list.insert(self.allocator, 0, .{ .seq = seq, .kind = kind, .value = try self.allocator.dupe(u8, value) });
    }

    /// Mirror DB.apply seq assignment: points, then range dels (with eager
    /// point-DEL materialization using the tombstone's own seq), then keys.
    fn applyBatch(self: *Model, b: *db_mod.Batch, base: keys.SequenceNum) !void {
        for (b.ops.items, 0..) |*op, idx| {
            const s = base + @as(u64, @intCast(idx));
            try self.putPoint(s, op.kind, op.key, op.value);
        }
        var rseq = base + @as(u64, @intCast(b.pointLen()));
        for (b.range_dels.items) |*rd| {
            // Eager materialization over keys present in the model.
            var kit = self.table.iterator();
            while (kit.next()) |kv| {
                const uk = kv.key_ptr.*;
                if (keys.compareUser(uk, rd.start) != .lt and keys.compareUser(uk, rd.end) == .lt) {
                    try self.putPoint(rseq, .del, uk, &.{});
                }
            }
            rseq += 1;
        }
        for (b.range_keys.items) |*rk| {
            try self.range_keys.append(self.allocator, .{
                .start = try self.allocator.dupe(u8, rk.start),
                .end = try self.allocator.dupe(u8, rk.end),
                .suffix = try self.allocator.dupe(u8, rk.suffix),
                .value = try self.allocator.dupe(u8, rk.value),
                .seq = rseq,
                .kind = rk.kind,
            });
            rseq += 1;
        }
    }

    /// Point read with merge accumulation + tombstones at snapshot.
    fn read(self: *Model, gpa: std.mem.Allocator, key: []const u8, snapshot: keys.SequenceNum) !?[]u8 {
        const list = self.table.get(key) orelse return null;
        var parts: std.ArrayList([]const u8) = .empty;
        defer parts.deinit(gpa);
        for (list.items) |*v| {
            if (v.seq > snapshot) continue;
            switch (v.kind) {
                .set => {
                    if (parts.items.len == 0) return try gpa.dupe(u8, v.value);
                    var total: usize = v.value.len;
                    for (parts.items) |p| total += 1 + p.len;
                    const out = try gpa.alloc(u8, total);
                    @memcpy(out[0..v.value.len], v.value);
                    var off = v.value.len;
                    var m = parts.items.len;
                    while (m > 0) {
                        m -= 1;
                        out[off] = ',';
                        off += 1;
                        @memcpy(out[off .. off + parts.items[m].len], parts.items[m]);
                        off += parts.items[m].len;
                    }
                    return out;
                },
                .merge => try parts.append(gpa, v.value),
                .del, .singledel, .deletesized => return null,
                .rangedel, _ => continue,
            }
        }
        if (parts.items.len == 0) return null;
        var total: usize = 0;
        for (parts.items, 0..) |p, idx| {
            total += p.len;
            if (idx + 1 < parts.items.len) total += 1;
        }
        const out = try gpa.alloc(u8, total);
        var off: usize = 0;
        var m = parts.items.len;
        while (m > 0) {
            m -= 1;
            @memcpy(out[off .. off + parts.items[m].len], parts.items[m]);
            off += parts.items[m].len;
            if (m > 0) {
                out[off] = ',';
                off += 1;
            }
        }
        return out;
    }

    /// All visible (user,value) pairs sorted, for iterator comparison.
    fn visibleAll(self: *Model, gpa: std.mem.Allocator, snapshot: keys.SequenceNum) !std.ArrayList([2][]u8) {
        var out: std.ArrayList([2][]u8) = .empty;
        errdefer {
            for (out.items) |*kv| {
                gpa.free(kv[0]);
                gpa.free(kv[1]);
            }
            out.deinit(gpa);
        }
        var kit = self.table.iterator();
        while (kit.next()) |kv| {
            if (try self.read(gpa, kv.key_ptr.*, snapshot)) |v| {
                errdefer gpa.free(v);
                try out.append(gpa, .{ try gpa.dupe(u8, kv.key_ptr.*), v });
            }
        }
        // insertion sort by user key (tiny keyspace).
        var i: usize = 1;
        while (i < out.items.len) : (i += 1) {
            var j = i;
            while (j > 0 and keys.compareUser(out.items[j][0], out.items[j - 1][0]) == .lt) {
                const t = out.items[j];
                out.items[j] = out.items[j - 1];
                out.items[j - 1] = t;
                j -= 1;
            }
        }
        return out;
    }
};

const Prng = struct {
    state: u64,
    fn next(self: *Prng) u64 {
        var x = self.state;
        x ^= x >> 12;
        x ^= x << 25;
        x ^= x >> 27;
        self.state = x;
        return x *% 2685821657736338717;
    }
    fn below(self: *Prng, n: usize) usize {
        if (n == 0) return 0;
        return @as(usize, @intCast(self.next() % @as(u64, @intCast(n))));
    }
};

fn keyAt(gpa: std.mem.Allocator, nkeys: usize, prng: *Prng) ![]u8 {
    return std.fmt.allocPrint(gpa, "k{d:0>2}", .{prng.below(nkeys)});
}

const HeldSnap = struct {
    snap: db_mod.Snapshot,
    seq: keys.SequenceNum,
};

/// Compare one key between the model and the DB at `snapshot`.
fn checkKey(
    gpa: std.mem.Allocator,
    db: *db_mod.DB,
    model: *Model,
    key: []const u8,
    snapshot: keys.SequenceNum,
) !void {
    const want = try model.read(gpa, key, snapshot);
    defer if (want) |w| gpa.free(w);
    const got = try db.getAt(key, snapshot);
    defer if (got) |x| gpa.free(x);
    if (want) |w| {
        try std.testing.expect(got != null);
        try std.testing.expectEqualStrings(w, got.?);
    } else {
        try std.testing.expect(got == null);
    }
}

/// Compare the full visible keyspace between the model and the DB.
fn checkAll(
    gpa: std.mem.Allocator,
    db: *db_mod.DB,
    model: *Model,
    snapshot: keys.SequenceNum,
) !void {
    var want_all = try model.visibleAll(gpa, snapshot);
    defer {
        for (want_all.items) |*kv| {
            gpa.free(kv[0]);
            gpa.free(kv[1]);
        }
        want_all.deinit(gpa);
    }
    var it = try db.newIter(.{});
    defer it.deinit();
    it.seekToFirst();
    var idx: usize = 0;
    while (it.valid()) : (it.next()) {
        try std.testing.expect(idx < want_all.items.len);
        try std.testing.expectEqualStrings(want_all.items[idx][0], it.key());
        try std.testing.expectEqualStrings(want_all.items[idx][1], it.value());
        idx += 1;
    }
    try std.testing.expectEqual(want_all.items.len, idx);
}

fn runSeed(gpa: std.mem.Allocator, io: std.Io, dirname: []const u8, seed: u64, opts: db_mod.Options, nops: usize) !void {
    const dir = std.Io.Dir.cwd();
    dir.deleteTree(io, dirname) catch {};
    try dir.createDirPath(io, dirname);
    defer dir.deleteTree(io, dirname) catch {};

    var model = Model.init(gpa);
    defer model.deinit();
    var prng = Prng{ .state = seed | 1 };
    const nkeys = 16;

    var db = try db_mod.DB.open(gpa, io, dirname, opts);
    errdefer db.close(); // error paths only; success path closes explicitly
    // Snapshots held open (seqs), max 2.
    var snaps: std.ArrayList(HeldSnap) = .empty;
    defer snaps.deinit(gpa);

    for (0..nops) |op| {
        const r = prng.below(100);
        switch (r) {
            0...31 => {
                // set (sometimes big value for blob path)
                const k = try keyAt(gpa, nkeys, &prng);
                defer gpa.free(k);
                if (prng.below(10) == 0 and opts.blob_threshold_bytes > 0) {
                    var big: [160]u8 = undefined;
                    @memset(&big, @truncate(65 + prng.below(26)));
                    var b = db.newBatch();
                    defer b.deinit();
                    try b.set(k, &big);
                    const base = model.next_seq;
                    try db.apply(&b);
                    try model.applyBatch(&b, base);
                    model.next_seq += @as(u64, @intCast(b.len()));
                } else {
                    var vb: [24]u8 = undefined;
                    const v = try std.fmt.bufPrint(&vb, "v{d}", .{model.next_seq});
                    var b = db.newBatch();
                    defer b.deinit();
                    try b.set(k, v);
                    const base = model.next_seq;
                    try db.apply(&b);
                    try model.applyBatch(&b, base);
                    model.next_seq += @as(u64, @intCast(b.len()));
                }
                // verify the written key
                try checkKey(gpa, db, &model, k, model.next_seq - 1);
            },
            32...41 => {
                const k = try keyAt(gpa, nkeys, &prng);
                defer gpa.free(k);
                var b = db.newBatch();
                defer b.deinit();
                try b.delete(k);
                const base = model.next_seq;
                try db.apply(&b);
                try model.applyBatch(&b, base);
                model.next_seq += @as(u64, @intCast(b.len()));
            },
            42...51 => {
                const k = try keyAt(gpa, nkeys, &prng);
                defer gpa.free(k);
                var vb: [16]u8 = undefined;
                const v = try std.fmt.bufPrint(&vb, "m{d}", .{model.next_seq});
                var b = db.newBatch();
                defer b.deinit();
                try b.merge(k, v);
                const base = model.next_seq;
                try db.apply(&b);
                try model.applyBatch(&b, base);
                model.next_seq += @as(u64, @intCast(b.len()));
            },
            52...54 => {
                const k = try keyAt(gpa, nkeys, &prng);
                defer gpa.free(k);
                var b = db.newBatch();
                defer b.deinit();
                try b.singleDelete(k);
                const base = model.next_seq;
                try db.apply(&b);
                try model.applyBatch(&b, base);
                model.next_seq += @as(u64, @intCast(b.len()));
            },
            55...59 => {
                // deleteRange over random span
                const a = prng.below(nkeys);
                const b2 = a + 1 + prng.below(nkeys - a);
                var ab: [8]u8 = undefined;
                var bb: [8]u8 = undefined;
                const sa = try std.fmt.bufPrint(&ab, "k{d:0>2}", .{a});
                const sb = try std.fmt.bufPrint(&bb, "k{d:0>2}", .{@min(b2, nkeys)});
                var b = db.newBatch();
                defer b.deinit();
                try b.deleteRange(sa, sb);
                const base = model.next_seq;
                try db.apply(&b);
                try model.applyBatch(&b, base);
                model.next_seq += @as(u64, @intCast(b.len()));
            },
            60...65 => {
                // small mixed batch
                var b = db.newBatch();
                defer b.deinit();
                const cnt = 2 + prng.below(3);
                for (0..cnt) |c| {
                    const k = try keyAt(gpa, nkeys, &prng);
                    defer gpa.free(k);
                    var vb: [16]u8 = undefined;
                    const v = try std.fmt.bufPrint(&vb, "b{d}", .{model.next_seq + c});
                    switch (prng.below(6)) {
                        0 => try b.delete(k),
                        1 => try b.singleDelete(k),
                        2 => try b.deleteSized(k, v.len),
                        else => try b.set(k, v),
                    }
                }
                const base = model.next_seq;
                try db.apply(&b);
                try model.applyBatch(&b, base);
                model.next_seq += @as(u64, @intCast(b.len()));
            },
            66...69 => {
                try db.flush();
            },
            70...72 => {
                try db.compact(null, null);
            },
            73...75 => {
                if (snaps.items.len >= 2) continue;
                const s = try db.newSnapshot();
                try snaps.append(gpa, .{ .snap = s, .seq = s.seq });
                try std.testing.expectEqual(model.next_seq - 1, s.seq);
            },
            76...78 => {
                if (snaps.items.len == 0) continue;
                const idx = prng.below(snaps.items.len);
                var holder = snaps.orderedRemove(idx);
                // verify snapshot reads before release
                const k = try keyAt(gpa, nkeys, &prng);
                defer gpa.free(k);
                try checkKey(gpa, db, &model, k, holder.seq);
                db.releaseSnapshot(&holder.snap);
            },
            79...81 => {
                // range keys
                const a = prng.below(nkeys);
                const b2 = a + 1 + prng.below(nkeys - a);
                var ab: [8]u8 = undefined;
                var bb: [8]u8 = undefined;
                const sa = try std.fmt.bufPrint(&ab, "k{d:0>2}", .{a});
                const sb = try std.fmt.bufPrint(&bb, "k{d:0>2}", .{@min(b2, nkeys)});
                var b = db.newBatch();
                defer b.deinit();
                const which = prng.below(3);
                switch (which) {
                    0 => try b.rangeKeySet(sa, sb, "@1", "rv"),
                    1 => try b.rangeKeyUnset(sa, sb, "@1"),
                    else => try b.rangeKeyDelete(sa, sb),
                }
                const base = model.next_seq;
                try db.apply(&b);
                try model.applyBatch(&b, base);
                model.next_seq += @as(u64, @intCast(b.len()));
            },
            else => {
                // random point read verify
                const k = try keyAt(gpa, nkeys, &prng);
                defer gpa.free(k);
                try checkKey(gpa, db, &model, k, model.next_seq - 1);
            },
        }

        if (op % 200 == 199) {
            // Full iterator comparison.
            try checkAll(gpa, db, &model, model.next_seq - 1);
        }
    }

    // Final full compare + reopen recovery compare.
    try checkAll(gpa, db, &model, model.next_seq - 1);
    for (snaps.items) |*s| db.releaseSnapshot(&s.snap);
    snaps.clearRetainingCapacity();
    const last = model.next_seq - 1;
    db.close();
    var db2 = try db_mod.DB.open(gpa, io, dirname, opts);
    defer db2.close();
    try checkAll(gpa, db2, &model, last);
}

test "metamorphic seed 12345 (plain)" {
    const gpa = std.testing.allocator;
    var opts = db_mod.Options.forTests();
    opts.memtable_size_bytes = 4096;
    opts.target_file_size = 4096;
    try runSeed(gpa, std.testing.io, "test-meta-12345-001", 12345, opts, 600);
}

test "metamorphic seed 999 (snappy+blob)" {
    const gpa = std.testing.allocator;
    var opts = db_mod.Options.forTests();
    opts.memtable_size_bytes = 4096;
    opts.target_file_size = 4096;
    opts.compression = .snappy;
    opts.blob_threshold_bytes = 64;
    try runSeed(gpa, std.testing.io, "test-meta-999-001", 999, opts, 600);
}

test "metamorphic seed 31337 (universal+lz4+blob)" {
    const gpa = std.testing.allocator;
    var opts = db_mod.Options.forTests();
    opts.memtable_size_bytes = 4096;
    opts.target_file_size = 4096;
    opts.compression = .lz4;
    opts.blob_threshold_bytes = 48;
    opts.compaction_style = .universal;
    try runSeed(gpa, std.testing.io, "test-meta-31337-001", 31337, opts, 600);
}

test "metamorphic seed 777 (parallel subcompactions)" {
    const gpa = std.testing.allocator;
    var opts = db_mod.Options.forTests();
    opts.memtable_size_bytes = 4096;
    opts.target_file_size = 4096;
    opts.subcompaction_concurrency = 4;
    try runSeed(gpa, std.testing.io, "test-meta-777-001", 777, opts, 600);
}

test "metamorphic seed 4242 (rbtree memtable)" {
    const gpa = std.testing.allocator;
    var opts = db_mod.Options.forTests();
    opts.memtable_size_bytes = 4096;
    opts.target_file_size = 4096;
    opts.memtable_backend = .rbtree;
    try runSeed(gpa, std.testing.io, "test-meta-4242-001", 4242, opts, 600);
}
