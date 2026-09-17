//! Deterministic hostile-input battery: seeded mutations over valid WAL /
//! SST / op-decoder inputs. Every case must end in a clean error or a valid
//! result — never a panic, never a leak (the testing allocator enforces
//! both). This is the deterministic half of fuzzing: no libfuzzer harness
//! needed, runs inside `zig build test`; sweep `FURNACE_SEED` for variety.
//!
//! What it does NOT prove: absence of logic bugs on valid inputs (that is
//! what the conformance/chaos suites are for). What it proves: hostile
//! bytes cannot crash the process or leak memory.

const std = @import("std");
const keys = @import("kv/keys.zig");
const util = @import("kv/util.zig");
const wal = @import("kv/wal.zig");
const sstable = @import("kv/sstable.zig");
const db_mod = @import("kv/db.zig");
const store_mod = @import("raft/raft_store.zig");
const kv_mod = @import("kv/kv.zig");
const snappy = @import("kv/snappy.zig");
const lz4 = @import("kv/lz4.zig");
const zstd = @import("kv/zstd.zig");
const sql_exec = @import("sql/sql_exec.zig");
const vec_codec = @import("vec/vec_codec.zig");
const vec_index = @import("vec/vec_index.zig");

/// Deterministic xorshift64* stream (same family as the skiplist heights).
const Mut = struct {
    s: u64,
    fn next(self: *@This()) u64 {
        var x = self.s;
        x ^= x >> 12;
        x ^= x << 25;
        x ^= x >> 27;
        self.s = x;
        return x *% 2685821657736338717;
    }
    fn below(self: *@This(), n: usize) usize {
        if (n == 0) return 0;
        return @as(usize, @intCast(self.next() % @as(u64, @intCast(n))));
    }
    /// Owned copy with 1..3 random bytes flipped.
    fn flip(self: *@This(), gpa: std.mem.Allocator, buf: []const u8) ![]u8 {
        const out = try gpa.dupe(u8, buf);
        if (out.len == 0) return out;
        const n = 1 + self.below(3);
        var i: usize = 0;
        while (i < n) : (i += 1) {
            const at = self.below(out.len);
            out[at] ^= @as(u8, @truncate(1 + self.below(255)));
        }
        return out;
    }
    /// Owned random garbage, 0..max_len bytes.
    fn garbage(self: *@This(), gpa: std.mem.Allocator, max_len: usize) ![]u8 {
        const n = self.below(max_len + 1);
        const out = try gpa.alloc(u8, n);
        for (out) |*b| b.* = @truncate(self.next());
        return out;
    }
};

fn mutSeed(io: std.Io) u64 {
    const s = util.testSeed(io, std.testing.allocator);
    return if (s == 0) 0x4057113 else s *% 0x9e3779b97f4a7c15;
}

test "hostile wal records: bounded output, no panic, no leak" {
    const gpa = std.testing.allocator;
    var w = wal.WalWriter.init(gpa);
    defer w.deinit();
    try w.addRecord("hello");
    var big: [513]u8 = undefined;
    for (&big, 0..) |*b, i| b.* = @truncate(i * 31 + 7);
    try w.addRecord(&big);
    try w.addRecord("tail");
    const valid = w.buf.items;
    var m = Mut{ .s = mutSeed(std.testing.io) };
    var i: usize = 0;
    while (i < 300) : (i += 1) {
        const input: []const u8 = switch (m.below(4)) {
            0 => valid, // control: must roundtrip 3 records
            1 => valid[0..m.below(valid.len + 1)], // truncation (borrowed)
            2 => { // flipped copy (owned, freed below)
                const f = try m.flip(gpa, valid);
                defer gpa.free(f);
                var recs = try wal.readRecords(gpa, f);
                defer wal.freeRecords(gpa, &recs);
                var total: usize = 0;
                for (recs.items) |r| total += r.len;
                try std.testing.expect(total <= f.len);
                continue;
            },
            else => { // pure garbage (owned)
                const g = try m.garbage(gpa, 96);
                defer gpa.free(g);
                var recs = try wal.readRecords(gpa, g);
                defer wal.freeRecords(gpa, &recs);
                var total: usize = 0;
                for (recs.items) |r| total += r.len;
                try std.testing.expect(total <= g.len);
                continue;
            },
        };
        // readRecords only fails on OOM (corruption truncates/skips by
        // design), so hostile bytes must still decode to *something*.
        var recs = try wal.readRecords(gpa, input);
        defer wal.freeRecords(gpa, &recs);
        if (input.ptr == valid.ptr and input.len == valid.len) {
            try std.testing.expectEqual(@as(usize, 3), recs.items.len);
        }
        var total: usize = 0;
        for (recs.items) |r| total += r.len;
        try std.testing.expect(total <= input.len);
    }
}

fn buildTestTable(gpa: std.mem.Allocator) ![]u8 {
    var b = try sstable.TableBuilder.init(gpa, 256);
    defer b.deinit();
    var i: usize = 0;
    while (i < 10) : (i += 1) {
        var kb: [32]u8 = undefined;
        const uk = try std.fmt.bufPrint(&kb, "hk{d:0>2}", .{i});
        var ek: std.ArrayList(u8) = .empty;
        defer ek.deinit(gpa);
        try ek.appendSlice(gpa, uk);
        var tr: [8]u8 = undefined;
        keys.encodeTrailer(&tr, @intCast(i + 1), .set);
        try ek.appendSlice(gpa, &tr);
        var vb: [32]u8 = undefined;
        const vv = try std.fmt.bufPrint(&vb, "hv{d}", .{i});
        try b.add(ek.items, vv);
    }
    return b.finish();
}

test "hostile wal truncation: every offset yields a record prefix" {
    const gpa = std.testing.allocator;
    // A kill -9 can land mid-byte: truncating a WAL image at ANY offset
    // must decode to a prefix of the record stream (torn tail dropped),
    // never panic, never leak, never reorder.
    var w = wal.WalWriter.init(gpa);
    defer w.deinit();
    try w.addRecord("a");
    try w.addRecord("bb");
    try w.addRecord("ccc");
    const valid = w.buf.items;
    var cut: usize = 0;
    while (cut <= valid.len) : (cut += 1) {
        var recs = try wal.readRecords(gpa, valid[0..cut]);
        defer wal.freeRecords(gpa, &recs);
        try std.testing.expect(recs.items.len <= 3);
        const want = [_][]const u8{ "a", "bb", "ccc" };
        var i: usize = 0;
        while (i < recs.items.len) : (i += 1) {
            try std.testing.expectEqualStrings(want[i], recs.items[i]);
        }
    }
}

test "hostile sstable open: clean error or valid reader, never panic/leak" {
    const gpa = std.testing.allocator;
    const valid = try buildTestTable(gpa);
    defer gpa.free(valid);
    // Control: the unmutated image always opens (header/index only) and
    // yields 10 entries once fully decoded.
    {
        const img = try gpa.dupe(u8, valid);
        var r = try sstable.TableReader.open(gpa, img);
        defer r.deinit();
        try std.testing.expect(r.index.items.len > 0); // parsed...
        try std.testing.expectEqual(@as(usize, 0), r.num_entries); // ...not decoded
        try r.ensureEntries();
        try std.testing.expectEqual(@as(usize, 10), r.num_entries);
    }
    var m = Mut{ .s = mutSeed(std.testing.io) };
    var i: usize = 0;
    while (i < 200) : (i += 1) {
        const img: []u8 = switch (m.below(4)) {
            0 => try gpa.dupe(u8, valid[0..m.below(valid.len + 1)]), // truncate
            1 => try m.flip(gpa, valid), // bit flips
            2 => try m.garbage(gpa, 128), // pure garbage
            else => blk: { // valid prefix + garbage tail
                const cut = m.below(valid.len + 1);
                const g = try m.garbage(gpa, 32);
                defer gpa.free(g);
                var out: std.ArrayList(u8) = .empty;
                errdefer out.deinit(gpa);
                try out.appendSlice(gpa, valid[0..cut]);
                try out.appendSlice(gpa, g);
                break :blk try out.toOwnedSlice(gpa);
            },
        };
        // Contract (db.zig:1533 precedent): open takes ownership on
        // success (reader frees), caller frees on failure.
        var r = sstable.TableReader.open(gpa, img) catch {
            gpa.free(img);
            continue;
        };
        r.deinit();
    }
}

test "hostile op decode: must-fail inputs error cleanly, index untouched" {
    const gpa = std.testing.allocator;
    const io = std.testing.io;
    const dir = std.Io.Dir.cwd();
    const dirname = "test-hostile-op-001";
    dir.deleteTree(io, dirname) catch {};
    try dir.createDirPath(io, dirname);
    defer dir.deleteTree(io, dirname) catch {};
    var database = try db_mod.DB.open(gpa, io, dirname, db_mod.Options.forTests());
    defer database.close();
    var store = try store_mod.FurnaceStateMachine.open(gpa, kv_mod.fromDb(database));
    defer store.close();
    var sm = store.stateMachine();

    // Every single byte as a whole command must fail (1 byte can never be
    // a well-formed set/del: kinds need key_len + key at minimum, so the
    // uvarint decode hits Truncated).
    var kind: usize = 0;
    while (kind < 256) : (kind += 1) {
        var cmd = [_]u8{@truncate(kind)};
        if (sm.apply(sm.ctx, &.{ .index = 1, .term = 1, .command = &cmd })) |x| {
            gpa.free(x);
            try std.testing.expect(false); // hostile byte executed a write!
        } else |_| {}
        try std.testing.expectEqual(@as(store_mod.Index, 0), sm.getAppliedIndex(sm.ctx));
    }

    // Every strict prefix of a valid set op must fail (a strict prefix of
    // a set op can never itself be complete: kind=set always demands more).
    const good = try store_mod.encodeSet(gpa, "hk", "hv");
    defer gpa.free(good);
    var cut: usize = 0;
    while (cut < good.len) : (cut += 1) {
        if (sm.apply(sm.ctx, &.{ .index = 1, .term = 1, .command = good[0..cut] })) |x| {
            gpa.free(x);
            try std.testing.expect(false);
        } else |_| {}
        try std.testing.expectEqual(@as(store_mod.Index, 0), sm.getAppliedIndex(sm.ctx));
    }
    // Valid op + trailing junk must fail (pos != len guard).
    {
        var tainted: std.ArrayList(u8) = .empty;
        defer tainted.deinit(gpa);
        try tainted.appendSlice(gpa, good);
        try tainted.append(gpa, 0xAA);
        if (sm.apply(sm.ctx, &.{ .index = 1, .term = 1, .command = tainted.items })) |x| {
            gpa.free(x);
            try std.testing.expect(false);
        } else |_| {}
        try std.testing.expectEqual(@as(store_mod.Index, 0), sm.getAppliedIndex(sm.ctx));
    }
    // Uvarint overflow tails and absurd declared lengths.
    {
        var evil: [12]u8 = .{ 1, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0x7F };
        if (sm.apply(sm.ctx, &.{ .index = 1, .term = 1, .command = &evil })) |x| {
            gpa.free(x);
            try std.testing.expect(false);
        } else |_| {}
        try std.testing.expectEqual(@as(store_mod.Index, 0), sm.getAppliedIndex(sm.ctx));
    }
}

test "hostile varint decode: bounded, no panic" {
    const gpa = std.testing.allocator;
    var m = Mut{ .s = mutSeed(std.testing.io) };
    var i: usize = 0;
    while (i < 300) : (i += 1) {
        const g = try m.garbage(gpa, 12);
        defer gpa.free(g);
        if (util.decodeUvarint(g)) |d| {
            try std.testing.expect(d.len <= 10);
            try std.testing.expect(d.len <= g.len);
            try std.testing.expect(d.len > 0);
        } else |e| {
            try std.testing.expect(e == error.Truncated or e == error.Overflow);
        }
    }
    // Empty input is truncated, never panics.
    try std.testing.expectError(error.Truncated, util.decodeUvarint(&.{}));
}

test "hostile codecs: garbage in, clean error out" {
    const gpa = std.testing.allocator;
    // Control: valid encodings roundtrip.
    const payload = "hello snappy world hello lz4 world hello";
    const senc = try snappy.encode(gpa, payload);
    defer gpa.free(senc);
    const sdec = try snappy.decode(gpa, senc);
    defer gpa.free(sdec);
    try std.testing.expectEqualStrings(payload, sdec);
    const lenc = try lz4.encode(gpa, payload);
    defer gpa.free(lenc);
    const ldec = try lz4.decode(gpa, lenc);
    defer gpa.free(ldec);
    try std.testing.expectEqualStrings(payload, ldec);
    // zstd participates only where the runtime library exists.
    var zenc: ?[]u8 = null;
    defer if (zenc) |z| gpa.free(z);
    if (zstd.available()) {
        zenc = try zstd.encode(gpa, payload);
        const zdec = try zstd.decode(gpa, zenc.?);
        defer gpa.free(zdec);
        try std.testing.expectEqualStrings(payload, zdec);
    }

    var m = Mut{ .s = mutSeed(std.testing.io) };
    var i: usize = 0;
    while (i < 300) : (i += 1) {
        // Mutated valid encodings (exercises preamble + tag paths) and
        // pure garbage (exercises the length guards). Any codec, either
        // outcome — but never a panic, never a leak, and never a success
        // larger than the 1GB hostile-input bound.
        const which = m.below(if (zenc != null) 3 else 2);
        const src = if (which == 0) senc else if (which == 1 or zenc == null) lenc else zenc.?;
        const input: []u8 = switch (m.below(3)) {
            0 => try m.flip(gpa, src),
            1 => try gpa.dupe(u8, src[0..m.below(src.len + 1)]),
            else => try m.garbage(gpa, 160),
        };
        defer gpa.free(input);
        const decoded: ?[]u8 = if (which == 0)
            snappy.decode(gpa, input) catch null
        else if (which == 1 or zenc == null)
            lz4.decode(gpa, input) catch null
        else
            zstd.decode(gpa, input) catch null;
        if (decoded) |out| {
            defer gpa.free(out);
            try std.testing.expect(out.len <= (1 << 30));
        }
    }
}

test "hostile sql: garbage statements error cleanly, never panic/leak" {
    const gpa = std.testing.allocator;
    const io = std.testing.io;
    const dir = std.Io.Dir.cwd();
    const dirname = "test-hostile-sql-001";
    dir.deleteTree(io, dirname) catch {};
    try dir.createDirPath(io, dirname);
    defer dir.deleteTree(io, dirname) catch {};
    var database = try db_mod.DB.open(gpa, io, dirname, db_mod.Options.forTests());
    defer database.close();
    var s = sql_exec.SQL.init(database);
    // A working table so some garbage resolves far into execution.
    _ = try s.execScript(gpa, "CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT); INSERT INTO t VALUES (1, 'a');");

    const frags = [_][]const u8{
        "SELECT ", " FROM t",                    " WHERE ", "INSERT INTO t VALUES (", "x'",       "''",     "(",        ")",        ",",         "*",        "=",  "<>",
        "NULL",    "99999999999999999999999999", "1.5",     "JOIN",                   "GROUP BY", "HAVING", "ORDER BY", "LIMIT -1", "'unclosed", "\"quoted", "/*", "--",
        ";",       ".",                          " OR 1=1", "' OR '1'='1",
    };
    var m = Mut{ .s = mutSeed(std.testing.io) };
    var i: usize = 0;
    while (i < 400) : (i += 1) {
        // Random splice of 1..4 fragments + occasional raw garbage.
        var stmt: std.ArrayList(u8) = .empty;
        defer stmt.deinit(gpa);
        const n = 1 + m.below(4);
        var k: usize = 0;
        while (k < n) : (k += 1) {
            if (m.below(4) == 0) {
                const g = try m.garbage(gpa, 12);
                defer gpa.free(g);
                try stmt.appendSlice(gpa, g);
            } else {
                try stmt.appendSlice(gpa, frags[m.below(frags.len)]);
            }
        }
        // Any outcome is fine (rows / count / clean error) except panic
        // and leak. SELECT results are always consumed.
        var rs = s.query(gpa, stmt.items) catch continue;
        defer rs.deinit();
    }
}

test "hostile internal key decode: short inputs rejected" {
    const gpa = std.testing.allocator;
    var m = Mut{ .s = mutSeed(std.testing.io) };
    var i: usize = 0;
    while (i < 200) : (i += 1) {
        const g = try m.garbage(gpa, 24);
        defer gpa.free(g);
        if (keys.InternalKey.decodeBorrowed(g)) |d| {
            // Borrowed slices must sit inside the input.
            try std.testing.expect(d.user_key.len + keys.trailer_len == g.len);
            try std.testing.expect(@intFromPtr(d.user_key.ptr) >= @intFromPtr(g.ptr));
        } else |e| {
            try std.testing.expect(e == error.InvalidKey);
        }
    }
}

test "hostile vectors: garbage bytes never panic or leak" {
    const gpa = std.testing.allocator;
    var m = Mut{ .s = mutSeed(std.testing.io) };
    var i: usize = 0;
    while (i < 400) : (i += 1) {
        // Byte level: accepted iff structurally intact (exact length for
        // the declared dims); every float readable without panic.
        const g = try m.garbage(gpa, 40);
        defer gpa.free(g);
        if (vec_codec.decode(g)) |d| {
            try std.testing.expectEqual(vec_codec.encodedLen(d.dims), g.len);
            var j: usize = 0;
            while (j < d.dims) : (j += 1) {
                try std.testing.expect(std.math.isFinite(d.at(j)) or !std.math.isFinite(d.at(j)));
            }
        } else |e| {
            try std.testing.expect(e == error.Corruption);
        }
        // Text level: random bytes either parse (they happened to form a
        // bracketed float list) or fail with BadVector — nothing else.
        if (vec_codec.parseText(gpa, g, null)) |v| {
            gpa.free(v);
        } else |e| {
            try std.testing.expect(e == error.BadVector);
        }
    }
    // Pair level: two hostile buffers feed every metric; only the
    // documented error subset may surface (plus valid finite results).
    i = 0;
    while (i < 200) : (i += 1) {
        const a = try m.garbage(gpa, 32);
        defer gpa.free(a);
        const b = try m.garbage(gpa, 32);
        defer gpa.free(b);
        for ([_]vec_codec.Metric{ .l2, .cosine, .ip }) |metric| {
            if (metric.distance(a, b)) |d| {
                try std.testing.expect(std.math.isFinite(d));
            } else |e| {
                try std.testing.expect(e == error.Corruption or e == error.DimensionMismatch or e == error.ZeroNorm);
            }
        }
    }
    // Centroid images: garbage decodes or Corruption, never panic/leak.
    i = 0;
    while (i < 100) : (i += 1) {
        const g = try m.garbage(gpa, 64);
        defer gpa.free(g);
        if (vec_index.decodeCentroids(gpa, g, 2, 2, .none)) |c| {
            vec_index.freeCentroids(gpa, c);
        } else |e| {
            try std.testing.expect(e == error.Corruption);
        }
    }
}

test "hostile vector sql: garbage statements error cleanly, never panic/leak" {
    const gpa = std.testing.allocator;
    const io = std.testing.io;
    const dir = std.Io.Dir.cwd();
    const dirname = "test-hostile-vecsql-001";
    dir.deleteTree(io, dirname) catch {};
    try dir.createDirPath(io, dirname);
    defer dir.deleteTree(io, dirname) catch {};
    var database = try db_mod.DB.open(gpa, io, dirname, db_mod.Options.forTests());
    defer database.close();
    var s = sql_exec.SQL.init(database);
    _ = try s.execScript(gpa,
        \\CREATE TABLE docs (id INTEGER PRIMARY KEY, emb VECTOR(2));
        \\INSERT INTO docs VALUES (1, '[1, 0]'), (2, '[0, 1]');
        \\CREATE VECTOR INDEX iv ON docs (emb) LISTS 2;
    );

    const frags = [_][]const u8{
        "SELECT id FROM docs ORDER BY ", "l2_distance(",  "cosine_distance(", "inner_product(", "emb, ",                                 "'[1, 0]')",
        " LIMIT 1",                      " DESC",         "VECTOR(2)",        "VECTOR(",        "VECTOR",                                "[",
        "]",                             "1.5",           "-inf",             "nan",            "CREATE VECTOR INDEX iv2 ON docs (emb)", "LISTS ",
        "NPROBE ",                       "METRIC ",       "cosine",           "l2",             "manhattan",                             "INSERT INTO docs VALUES (3, '",
        "')",                            "DROP INDEX iv", "REINDEX",          "NULL",           "99999999999999999999999999",            "(",
        ")",                             ",",             "'",                ";",              " OR 1=1",
    };
    var m = Mut{ .s = mutSeed(std.testing.io) };
    var i: usize = 0;
    while (i < 400) : (i += 1) {
        var stmt: std.ArrayList(u8) = .empty;
        defer stmt.deinit(gpa);
        const n = 1 + m.below(5);
        var k: usize = 0;
        while (k < n) : (k += 1) {
            if (m.below(4) == 0) {
                const g = try m.garbage(gpa, 12);
                defer gpa.free(g);
                try stmt.appendSlice(gpa, g);
            } else {
                try stmt.appendSlice(gpa, frags[m.below(frags.len)]);
            }
        }
        // Any outcome is fine except panic and leak. Both paths consumed.
        if (s.query(gpa, stmt.items)) |rs| {
            var r = rs;
            r.deinit();
        } else |_| {
            _ = s.exec(gpa, stmt.items) catch {};
        }
    }
}
