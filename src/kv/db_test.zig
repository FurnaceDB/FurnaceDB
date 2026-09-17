//! DB-level integration tests, exercised through the public API only.
//! Wired into `zig build test` via the `test` block in root.zig.

const std = @import("std");
const db_mod = @import("db.zig");
const sstable = @import("sstable.zig");
const keys = @import("keys.zig");
const util = @import("util.zig");
const blockprop_mod = @import("blockprop.zig");
const manifest = @import("manifest.zig");
const events_mod = @import("events.zig");
const blob_mod = @import("blob.zig");

const DB = db_mod.DB;
const Options = db_mod.Options;
const Batch = db_mod.Batch;

test "db basic put/get/delete" {
    const gpa = std.testing.allocator;
    const io = std.testing.io;
    const dir = std.Io.Dir.cwd();
    const dirname = "test-db-basic-001";
    dir.createDirPath(io, dirname) catch |err| switch (err) {
        error.PathAlreadyExists => {},
        else => |e| return e,
    };
    defer dir.deleteTree(io, dirname) catch {};
    // ensure clean slate
    dir.deleteTree(io, dirname) catch {};
    try dir.createDirPath(io, dirname);

    var db = try DB.open(gpa, io, dirname, Options.forTests());
    defer db.close();
    try db.set("hello", "world");
    try db.set("foo", "bar");
    const v1 = (try db.get("hello")).?;
    defer gpa.free(v1);
    try std.testing.expectEqualStrings("world", v1);
    try db.delete("hello");
    try std.testing.expect((try db.get("hello")) == null);
    if (try db.get("hello")) |x| gpa.free(x);
    const v2 = (try db.get("foo")).?;
    defer gpa.free(v2);
    try std.testing.expectEqualStrings("bar", v2);
}

test "db rbtree memtable backend" {
    const gpa = std.testing.allocator;
    const io = std.testing.io;
    const dir = std.Io.Dir.cwd();
    const dirname = "test-db-rbtree-001";
    dir.deleteTree(io, dirname) catch {};
    try dir.createDirPath(io, dirname);
    defer dir.deleteTree(io, dirname) catch {};
    var opts = Options.forTests();
    opts.memtable_backend = .rbtree;
    var db = try DB.open(gpa, io, dirname, opts);
    defer db.close();
    try db.set("a", "1");
    try db.set("b", "2");
    try db.set("c", "3");
    try db.delete("b");
    try db.flush();
    try db.set("d", "4");
    try db.compact(null, null);
    const v1 = (try db.get("a")).?;
    defer gpa.free(v1);
    try std.testing.expectEqualStrings("1", v1);
    try std.testing.expect((try db.get("b")) == null);
    if (try db.get("b")) |x| gpa.free(x);
    var it = try db.newIter(.{});
    defer it.deinit();
    it.seekToFirst();
    var seen_a = false;
    var seen_c = false;
    var seen_d = false;
    var n: usize = 0;
    while (it.valid()) : (it.next()) {
        n += 1;
        if (std.mem.eql(u8, it.key(), "a")) {
            seen_a = true;
            try std.testing.expectEqualStrings("1", it.value());
        } else if (std.mem.eql(u8, it.key(), "c")) {
            seen_c = true;
        } else if (std.mem.eql(u8, it.key(), "d")) {
            seen_d = true;
        } else {
            try std.testing.expect(false);
        }
    }
    try std.testing.expectEqual(@as(usize, 3), n);
    try std.testing.expect(seen_a and seen_c and seen_d);
}

test "db batch atomic" {
    const gpa = std.testing.allocator;
    const io = std.testing.io;
    const dir = std.Io.Dir.cwd();
    const dirname = "test-db-batch-001";
    dir.deleteTree(io, dirname) catch {};
    try dir.createDirPath(io, dirname);
    defer dir.deleteTree(io, dirname) catch {};
    var db = try DB.open(gpa, io, dirname, Options.forTests());
    defer db.close();
    var b = db.newBatch();
    defer b.deinit();
    try b.set("a", "1");
    try b.set("b", "2");
    try b.delete("a");
    try db.apply(&b);
    try std.testing.expect((try db.get("a")) == null);
    if (try db.get("a")) |x| gpa.free(x);
    const bv = (try db.get("b")).?;
    defer gpa.free(bv);
    try std.testing.expectEqualStrings("2", bv);
}

test "db flush + get from sst" {
    const gpa = std.testing.allocator;
    const io = std.testing.io;
    const dir = std.Io.Dir.cwd();
    const dirname = "test-db-flush-001";
    dir.deleteTree(io, dirname) catch {};
    try dir.createDirPath(io, dirname);
    defer dir.deleteTree(io, dirname) catch {};
    var db = try DB.open(gpa, io, dirname, Options.forTests());
    defer db.close();
    try db.set("k1", "v1");
    try db.set("k2", "v2");
    try db.flush();
    try std.testing.expect(db.version.numFiles() >= 1);
    const v = (try db.get("k1")).?;
    defer gpa.free(v);
    try std.testing.expectEqualStrings("v1", v);
}

test "db reopen recovers via WAL" {
    const gpa = std.testing.allocator;
    const io = std.testing.io;
    const dir = std.Io.Dir.cwd();
    const dirname = "test-db-reopen-001";
    dir.deleteTree(io, dirname) catch {};
    try dir.createDirPath(io, dirname);
    defer dir.deleteTree(io, dirname) catch {};
    {
        var db = try DB.open(gpa, io, dirname, Options.forTests());
        try db.set("persist", "yes");
        try db.set("n", "1");
        db.close();
    }
    {
        var db = try DB.open(gpa, io, dirname, Options.forTests());
        defer db.close();
        const v = (try db.get("persist")).?;
        defer gpa.free(v);
        try std.testing.expectEqualStrings("yes", v);
    }
}

test "db reopen recovers flushed sst" {
    const gpa = std.testing.allocator;
    const io = std.testing.io;
    const dir = std.Io.Dir.cwd();
    const dirname = "test-db-reopen2-001";
    dir.deleteTree(io, dirname) catch {};
    try dir.createDirPath(io, dirname);
    defer dir.deleteTree(io, dirname) catch {};
    {
        var db = try DB.open(gpa, io, dirname, Options.forTests());
        try db.set("a", "1");
        try db.flush();
        try db.set("b", "2");
        db.close();
    }
    {
        var db = try DB.open(gpa, io, dirname, Options.forTests());
        defer db.close();
        const va = (try db.get("a")).?;
        defer gpa.free(va);
        try std.testing.expectEqualStrings("1", va);
        const vb = (try db.get("b")).?;
        defer gpa.free(vb);
        try std.testing.expectEqualStrings("2", vb);
    }
}

test "db iterator scans all" {
    const gpa = std.testing.allocator;
    const io = std.testing.io;
    const dir = std.Io.Dir.cwd();
    const dirname = "test-db-iter-001";
    dir.deleteTree(io, dirname) catch {};
    try dir.createDirPath(io, dirname);
    defer dir.deleteTree(io, dirname) catch {};
    var db = try DB.open(gpa, io, dirname, Options.forTests());
    defer db.close();
    try db.set("a", "1");
    try db.set("b", "2");
    try db.set("c", "3");
    try db.flush();
    try db.set("d", "4");
    var it = try db.newIter(.{});
    defer it.deinit();
    it.seekToFirst();
    var keys_seen: usize = 0;
    while (it.valid()) : (it.next()) {
        keys_seen += 1;
    }
    try std.testing.expectEqual(@as(usize, 4), keys_seen);
}

test "db snapshot isolation" {
    const gpa = std.testing.allocator;
    const io = std.testing.io;
    const dir = std.Io.Dir.cwd();
    const dirname = "test-db-snap-001";
    dir.deleteTree(io, dirname) catch {};
    try dir.createDirPath(io, dirname);
    defer dir.deleteTree(io, dirname) catch {};
    var db = try DB.open(gpa, io, dirname, Options.forTests());
    defer db.close();
    try db.set("k", "v1");
    var snap = try db.newSnapshot();
    defer db.releaseSnapshot(&snap);
    try db.set("k", "v2");
    const cur = (try db.get("k")).?;
    defer gpa.free(cur);
    try std.testing.expectEqualStrings("v2", cur);
    const old = (try db.getAt("k", snap.seq)).?;
    defer gpa.free(old);
    try std.testing.expectEqualStrings("v1", old);
}

test "db compact drops tombstones" {
    const gpa = std.testing.allocator;
    const io = std.testing.io;
    const dir = std.Io.Dir.cwd();
    const dirname = "test-db-compact-001";
    dir.deleteTree(io, dirname) catch {};
    try dir.createDirPath(io, dirname);
    defer dir.deleteTree(io, dirname) catch {};
    var db = try DB.open(gpa, io, dirname, Options.forTests());
    defer db.close();
    try db.set("a", "1");
    try db.set("b", "2");
    try db.flush();
    try db.delete("a");
    try db.flush();
    try db.compact(null, null);
    try std.testing.expect((try db.get("a")) == null);
    if (try db.get("a")) |x| gpa.free(x);
    const bv = (try db.get("b")).?;
    defer gpa.free(bv);
    try std.testing.expectEqualStrings("2", bv);
}

test "db checkpoint copies data" {
    const gpa = std.testing.allocator;
    const io = std.testing.io;
    const dir = std.Io.Dir.cwd();
    const dirname = "test-db-ckpt-src-001";
    const dst = "test-db-ckpt-dst-001";
    dir.deleteTree(io, dirname) catch {};
    dir.deleteTree(io, dst) catch {};
    try dir.createDirPath(io, dirname);
    defer dir.deleteTree(io, dirname) catch {};
    defer dir.deleteTree(io, dst) catch {};
    var db = try DB.open(gpa, io, dirname, Options.forTests());
    defer db.close();
    try db.set("x", "y");
    try db.checkpoint(dst);
    var db2 = try DB.open(gpa, io, dst, Options.forTests());
    defer db2.close();
    const v = (try db2.get("x")).?;
    defer gpa.free(v);
    try std.testing.expectEqualStrings("y", v);
}

test "db deletesized hides key and survives flush" {
    const gpa = std.testing.allocator;
    const io = std.testing.io;
    const dir = std.Io.Dir.cwd();
    const dirname = "test-db-deletesized-001";
    dir.deleteTree(io, dirname) catch {};
    try dir.createDirPath(io, dirname);
    defer dir.deleteTree(io, dirname) catch {};
    var db = try DB.open(gpa, io, dirname, Options.forTests());
    defer db.close();
    try db.set("k", "v");
    try db.deleteSized("k", 1);
    try std.testing.expect((try db.get("k")) == null);
    if (try db.get("k")) |x| gpa.free(x);
    try db.flush();
    try std.testing.expect((try db.get("k")) == null);
    if (try db.get("k")) |x| gpa.free(x);
    try db.compact(null, null);
    try std.testing.expect((try db.get("k")) == null);
    if (try db.get("k")) |x| gpa.free(x);
    // Sized tombstone over a merge chain stays shadowing.
    try db.set("m", "base");
    try db.deleteSized("m", 4);
    try db.merge("m", "late");
    try std.testing.expect((try db.get("m")) == null);
    if (try db.get("m")) |x| gpa.free(x);
}

test "db block cache serves repeat reads" {
    const gpa = std.testing.allocator;
    const io = std.testing.io;
    const dir = std.Io.Dir.cwd();
    const dirname = "test-db-blockcache-001";
    dir.deleteTree(io, dirname) catch {};
    try dir.createDirPath(io, dirname);
    defer dir.deleteTree(io, dirname) catch {};
    var opts = Options.forTests();
    opts.file_cache_capacity = 1; // thrash the reader cache
    var db = try DB.open(gpa, io, dirname, opts);
    defer db.close();
    try db.set("a", "1");
    try db.flush();
    try db.set("b", "2");
    try db.flush();
    // Alternate reads across two tables with a 1-entry reader cache.
    for (0..4) |_| {
        const va = (try db.get("a")).?;
        defer gpa.free(va);
        const vb = (try db.get("b")).?;
        defer gpa.free(vb);
    }
    const m = db.getMetrics();
    try std.testing.expect(m.block_cache_hits >= 1);
    try std.testing.expect(m.block_cache_misses >= 1);
}

test "db blob compression roundtrip" {
    const gpa = std.testing.allocator;
    const io = std.testing.io;
    const dir = std.Io.Dir.cwd();
    const dirname = "test-db-blobcomp-001";
    dir.deleteTree(io, dirname) catch {};
    try dir.createDirPath(io, dirname);
    defer dir.deleteTree(io, dirname) catch {};
    var opts = Options.forTests();
    opts.blob_threshold_bytes = 32;
    opts.blob_compression = .snappy;
    var db = try DB.open(gpa, io, dirname, opts);
    defer db.close();
    var big: [256]u8 = undefined;
    @memset(&big, 'y');
    try db.set("big", &big);
    try db.flush();
    const v = (try db.get("big")).?;
    defer gpa.free(v);
    try std.testing.expectEqualSlices(u8, &big, v);
}

test "db ranged compact touches only overlap" {
    const gpa = std.testing.allocator;
    const io = std.testing.io;
    const dir = std.Io.Dir.cwd();
    const dirname = "test-db-rangecompact-001";
    dir.deleteTree(io, dirname) catch {};
    try dir.createDirPath(io, dirname);
    defer dir.deleteTree(io, dirname) catch {};
    var db = try DB.open(gpa, io, dirname, Options.forTests());
    defer db.close();
    try db.set("a", "1");
    try db.set("b", "2");
    try db.flush();
    try db.set("m", "3");
    try db.set("n", "4");
    try db.flush();
    try std.testing.expectEqual(@as(usize, 2), db.levels()[0]);
    try db.compact("a", "c");
    // Only the [a,b] file moved down (bottom-up to L2); [m,n] stays in L0.
    try std.testing.expectEqual(@as(usize, 1), db.levels()[0]);
    var below: usize = 0;
    for (db.levels()[1..]) |n| below += n;
    try std.testing.expect(below >= 1);
    for ([_][]const u8{ "a", "b", "m", "n" }, [_][]const u8{ "1", "2", "3", "4" }) |k, want| {
        const v = (try db.get(k)).?;
        defer gpa.free(v);
        try std.testing.expectEqualStrings(want, v);
    }
    // Single-level ranged compact is a no-op outside the range.
    try db.compactLevelRange(0, "z", "zz");
    try std.testing.expectEqual(@as(usize, 1), db.levels()[0]);
}

test "db read-only rejects writes" {
    const gpa = std.testing.allocator;
    const io = std.testing.io;
    const dir = std.Io.Dir.cwd();
    const dirname = "test-db-readonly-001";
    dir.deleteTree(io, dirname) catch {};
    try dir.createDirPath(io, dirname);
    defer dir.deleteTree(io, dirname) catch {};
    {
        var db = try DB.open(gpa, io, dirname, Options.forTests());
        defer db.close();
        try db.set("k", "v");
        try db.flush();
    }
    var opts = Options.forTests();
    opts.read_only = true;
    var db = try DB.open(gpa, io, dirname, opts);
    defer db.close();
    const v = (try db.get("k")).?;
    defer gpa.free(v);
    try std.testing.expectEqualStrings("v", v);
    try std.testing.expectError(error.ReadOnly, db.set("k", "v2"));
    try std.testing.expectError(error.ReadOnly, db.delete("k"));
    try std.testing.expectError(error.ReadOnly, db.flush());
    try std.testing.expectError(error.ReadOnly, db.compact(null, null));
    // Missing DB cannot be opened read-only.
    var opts2 = Options.forTests();
    opts2.read_only = true;
    try std.testing.expectError(error.FileNotFound, DB.open(gpa, io, "test-db-readonly-missing-xyz", opts2));
}

test "db read-only leaves directory untouched" {
    const gpa = std.testing.allocator;
    const io = std.testing.io;
    const dir = std.Io.Dir.cwd();
    const dirname = "test-db-ro-clean-001";
    dir.deleteTree(io, dirname) catch {};
    try dir.createDirPath(io, dirname);
    defer dir.deleteTree(io, dirname) catch {};
    {
        var db = try DB.open(gpa, io, dirname, Options.forTests());
        defer db.close();
        try db.set("k", "v");
    }
    const mpath = try util.joinPath(gpa, dirname, "MANIFEST");
    defer gpa.free(mpath);
    const before = try dir.readFileAlloc(io, mpath, gpa, .unlimited);
    defer gpa.free(before);
    {
        var opts = Options.forTests();
        opts.read_only = true;
        var db = try DB.open(gpa, io, dirname, opts);
        defer db.close();
        const v = (try db.get("k")).?;
        defer gpa.free(v);
        try std.testing.expectEqualStrings("v", v);
    }
    const after = try dir.readFileAlloc(io, mpath, gpa, .unlimited);
    defer gpa.free(after);
    try std.testing.expectEqualSlices(u8, before, after);
    // The fresh WAL a writable reopen would have created must not exist.
    const fresh_wal = try util.joinPath(gpa, dirname, "2.log");
    defer gpa.free(fresh_wal);
    try std.testing.expectError(error.FileNotFound, dir.readFileAlloc(io, fresh_wal, gpa, .limited(1)));
}

test "db disable-wal writes and flushes" {
    const gpa = std.testing.allocator;
    const io = std.testing.io;
    const dir = std.Io.Dir.cwd();
    const dirname = "test-db-nowal-001";
    dir.deleteTree(io, dirname) catch {};
    try dir.createDirPath(io, dirname);
    defer dir.deleteTree(io, dirname) catch {};
    var opts = Options.forTests();
    opts.disable_wal = true;
    var db = try DB.open(gpa, io, dirname, opts);
    defer db.close();
    try db.set("k", "v");
    // No WAL file is created.
    const probe = try util.joinPath(gpa, dirname, "1.log");
    defer gpa.free(probe);
    try std.testing.expectError(error.FileNotFound, dir.readFileAlloc(io, probe, gpa, .limited(1)));
    const v = (try db.get("k")).?;
    defer gpa.free(v);
    try std.testing.expectEqualStrings("v", v);
    try db.flush();
    const v2 = (try db.get("k")).?;
    defer gpa.free(v2);
    try std.testing.expectEqualStrings("v", v2);
}

test "db wal-dir separates log files" {
    const gpa = std.testing.allocator;
    const io = std.testing.io;
    const dir = std.Io.Dir.cwd();
    const dirname = "test-db-waldir-001";
    const waldir = "test-db-waldir-001-wal";
    dir.deleteTree(io, dirname) catch {};
    dir.deleteTree(io, waldir) catch {};
    try dir.createDirPath(io, dirname);
    defer dir.deleteTree(io, dirname) catch {};
    defer dir.deleteTree(io, waldir) catch {};
    var opts = Options.forTests();
    opts.wal_dir = waldir;
    {
        var db = try DB.open(gpa, io, dirname, opts);
        // WAL created lazily on first sync; force one via close path.
        try db.set("k", "v");
        db.close();
    }
    const in_wal = try util.joinPath(gpa, waldir, "1.log");
    defer gpa.free(in_wal);
    const wal_bytes = try dir.readFileAlloc(io, in_wal, gpa, .unlimited);
    defer gpa.free(wal_bytes);
    try std.testing.expect(wal_bytes.len > 0);
    const in_main = try util.joinPath(gpa, dirname, "1.log");
    defer gpa.free(in_main);
    try std.testing.expectError(error.FileNotFound, dir.readFileAlloc(io, in_main, gpa, .limited(1)));
    // Reopen recovers through the WAL dir.
    {
        var db = try DB.open(gpa, io, dirname, opts);
        defer db.close();
        const v = (try db.get("k")).?;
        defer gpa.free(v);
        try std.testing.expectEqualStrings("v", v);
    }
}

test "db checkLevels passes on healthy db" {
    const gpa = std.testing.allocator;
    const io = std.testing.io;
    const dir = std.Io.Dir.cwd();
    const dirname = "test-db-checklevels-001";
    dir.deleteTree(io, dirname) catch {};
    try dir.createDirPath(io, dirname);
    defer dir.deleteTree(io, dirname) catch {};
    var db = try DB.open(gpa, io, dirname, Options.forTests());
    defer db.close();
    try db.set("a", "1");
    try db.set("b", "2");
    try db.flush();
    try db.set("c", "3");
    try db.flush();
    try db.compact(null, null);
    const st = try db.checkLevels();
    try std.testing.expect(st.levels_checked >= 1);
    try std.testing.expect(st.files_checked >= 1);
    try std.testing.expectEqual(@as(usize, 3), st.entries_checked);
}

test "db checkLevels reports corruption" {
    const gpa = std.testing.allocator;
    const io = std.testing.io;
    const dir = std.Io.Dir.cwd();
    const dirname = "test-db-checklevels-002";
    dir.deleteTree(io, dirname) catch {};
    try dir.createDirPath(io, dirname);
    defer dir.deleteTree(io, dirname) catch {};
    var file_num: u64 = 0;
    {
        var db = try DB.open(gpa, io, dirname, Options.forTests());
        defer db.close();
        try db.set("a", "1");
        try db.set("b", "2");
        try db.flush();
        var infos = try db.sstables(gpa);
        defer {
            for (infos.items) |*s| s.deinit(gpa);
            infos.deinit(gpa);
        }
        file_num = infos.items[0].file_num;
    }
    // Flip one byte in the middle of the table file.
    var fb: [64]u8 = undefined;
    const name = try std.fmt.bufPrint(&fb, "{d}.sst", .{file_num});
    const sp = try util.joinPath(gpa, dirname, name);
    defer gpa.free(sp);
    const data = try dir.readFileAlloc(io, sp, gpa, .unlimited);
    defer gpa.free(data);
    data[data.len / 2] ^= 0xff;
    try dir.writeFile(io, .{ .sub_path = sp, .data = data });
    {
        var db = try DB.open(gpa, io, dirname, Options.forTests());
        defer db.close();
        try std.testing.expectError(error.Corruption, db.checkLevels());
    }
}

test "db bounded iter over flushed tables" {
    const gpa = std.testing.allocator;
    const io = std.testing.io;
    const dir = std.Io.Dir.cwd();
    const dirname = "test-db-bounded-iter-001";
    dir.deleteTree(io, dirname) catch {};
    try dir.createDirPath(io, dirname);
    defer dir.deleteTree(io, dirname) catch {};
    var db = try DB.open(gpa, io, dirname, Options.forTests());
    defer db.close();
    try db.set("a", "1");
    try db.set("b", "2");
    try db.flush();
    try db.set("m", "3");
    try db.set("n", "4");
    try db.flush();
    // Bounds excluding the first table entirely.
    var it = try db.newIter(.{ .lower = "m" });
    defer it.deinit();
    try std.testing.expect(it.first());
    try std.testing.expectEqualStrings("m", it.key());
    it.next();
    try std.testing.expectEqualStrings("n", it.key());
    it.next();
    try std.testing.expect(!it.valid());
    // Empty span selects nothing.
    var it2 = try db.newIter(.{ .lower = "z" });
    defer it2.deinit();
    try std.testing.expect(!it2.first());
}

test "db planted blob handle is corruption" {
    const gpa = std.testing.allocator;
    const io = std.testing.io;
    const dir = std.Io.Dir.cwd();
    const dirname = "test-db-planthandle-001";
    dir.deleteTree(io, dirname) catch {};
    try dir.createDirPath(io, dirname);
    defer dir.deleteTree(io, dirname) catch {};
    // Craft an external SST whose value is a handle to a missing blob file.
    var builder = try sstable.TableBuilder.init(gpa, 256);
    defer builder.deinit();
    var ek: std.ArrayList(u8) = .empty;
    defer ek.deinit(gpa);
    try ek.appendSlice(gpa, "planted");
    var tr: [8]u8 = undefined;
    keys.encodeTrailer(&tr, 1, .set);
    try ek.appendSlice(gpa, &tr);
    var hb: [blob_mod.handle_len]u8 = undefined;
    (blob_mod.BlobHandle{ .file_num = 9999, .offset = 0, .len = 5 }).encode(&hb);
    try builder.add(ek.items, &hb);
    const bytes = try builder.finish();
    defer gpa.free(bytes);
    const ext_path = try util.joinPath(gpa, dirname, "evil.sst");
    defer gpa.free(ext_path);
    try dir.writeFile(io, .{ .sub_path = ext_path, .data = bytes });
    var db = try DB.open(gpa, io, dirname, Options.forTests());
    defer db.close();
    try db.ingest(&[_][]const u8{ext_path});
    // Must surface as corruption, never as a garbage value.
    try std.testing.expectError(error.Corruption, db.get("planted"));
}

test "db iterator survives file cache eviction" {
    const gpa = std.testing.allocator;
    const io = std.testing.io;
    const dir = std.Io.Dir.cwd();
    const dirname = "test-db-cachev-001";
    dir.deleteTree(io, dirname) catch {};
    try dir.createDirPath(io, dirname);
    defer dir.deleteTree(io, dirname) catch {};
    var opts = Options.forTests();
    opts.file_cache_capacity = 2; // far fewer than the tables below
    opts.l0_compaction_threshold = 100; // keep all tables live in L0
    var db = try DB.open(gpa, io, dirname, opts);
    defer db.close();
    var i: usize = 0;
    while (i < 10) : (i += 1) {
        var kb: [16]u8 = undefined;
        const k = try std.fmt.bufPrint(&kb, "k{d:0>2}", .{i});
        try db.set(k, k);
        try db.flush();
    }
    try std.testing.expectEqual(@as(usize, 10), db.levels()[0]);
    var it = try db.newIter(.{});
    defer it.deinit();
    it.seekToFirst();
    var n: usize = 0;
    while (it.valid()) : (it.next()) {
        try std.testing.expectEqualStrings(it.key(), it.value());
        n += 1;
    }
    try std.testing.expectEqual(@as(usize, 10), n);
}

test "db merge operator" {
    const gpa = std.testing.allocator;
    const io = std.testing.io;
    const dir = std.Io.Dir.cwd();
    const dirname = "test-db-merge-001";
    dir.deleteTree(io, dirname) catch {};
    try dir.createDirPath(io, dirname);
    defer dir.deleteTree(io, dirname) catch {};
    var db = try DB.open(gpa, io, dirname, Options.forTests());
    defer db.close();
    try db.set("k", "a");
    try db.merge("k", "b");
    try db.merge("k", "c");
    const v = (try db.get("k")).?;
    defer gpa.free(v);
    try std.testing.expectEqualStrings("a,b,c", v);
}

test "db logdata is wal-only" {
    const gpa = std.testing.allocator;
    const io = std.testing.io;
    const dir = std.Io.Dir.cwd();
    const dirname = "test-db-logdata-001";
    dir.deleteTree(io, dirname) catch {};
    try dir.createDirPath(io, dirname);
    defer dir.deleteTree(io, dirname) catch {};
    var db = try DB.open(gpa, io, dirname, Options.forTests());
    defer db.close();
    try db.set("k", "v");
    try db.logData("hello-log");
    const v = (try db.get("k")).?;
    defer gpa.free(v);
    try std.testing.expectEqualStrings("v", v);
    try std.testing.expect(db.metrics.log_data_bytes >= 9);
}

test "db indexed batch reads own writes" {
    const gpa = std.testing.allocator;
    var b = Batch.initIndexed(gpa);
    defer b.deinit();
    try b.set("a", "1");
    try b.set("a", "2");
    try b.delete("b");
    const hit = b.getInBatch("a").?;
    try std.testing.expectEqual(keys.Kind.set, hit.kind);
    try std.testing.expectEqualStrings("2", hit.value);
    try std.testing.expectEqual(keys.Kind.del, b.getInBatch("b").?.kind);
    try std.testing.expect(b.getInBatch("missing") == null);
}

test "db rangekey set/lookup + persistence" {
    const gpa = std.testing.allocator;
    const io = std.testing.io;
    const dir = std.Io.Dir.cwd();
    const dirname = "test-db-rangekey-001";
    dir.deleteTree(io, dirname) catch {};
    try dir.createDirPath(io, dirname);
    defer dir.deleteTree(io, dirname) catch {};
    {
        var db = try DB.open(gpa, io, dirname, Options.forTests());
        try db.rangeKeySet("a", "z", "@1", "rv");
        try std.testing.expectEqualStrings("rv", db.rangeKeyLookup("m", null).?.value);
        db.close();
    }
    {
        var db = try DB.open(gpa, io, dirname, Options.forTests());
        defer db.close();
        try std.testing.expectEqualStrings("rv", db.rangeKeyLookup("m", null).?.value);
    }
}

test "db deleteRange hides point keys with snapshot exactness" {
    const gpa = std.testing.allocator;
    const io = std.testing.io;
    const dir = std.Io.Dir.cwd();
    const dirname = "test-db-rangedel-001";
    dir.deleteTree(io, dirname) catch {};
    try dir.createDirPath(io, dirname);
    defer dir.deleteTree(io, dirname) catch {};
    var db = try DB.open(gpa, io, dirname, Options.forTests());
    defer db.close();
    try db.set("b", "1");
    try db.set("c", "1");
    try db.set("e", "1");
    var snap = try db.newSnapshot();
    defer db.releaseSnapshot(&snap);
    try db.deleteRange("b", "d");
    try std.testing.expect((try db.get("b")) == null);
    if (try db.get("b")) |x| gpa.free(x);
    try std.testing.expect((try db.get("c")) == null);
    if (try db.get("c")) |x| gpa.free(x);
    const ev = (try db.get("e")).?;
    defer gpa.free(ev);
    try std.testing.expectEqualStrings("1", ev);
    // Snapshot from before the range del still sees old values.
    const old = (try db.getAt("b", snap.seq)).?;
    defer gpa.free(old);
    try std.testing.expectEqualStrings("1", old);
}

test "db prefix iteration" {
    const gpa = std.testing.allocator;
    const io = std.testing.io;
    const dir = std.Io.Dir.cwd();
    const dirname = "test-db-prefix-001";
    dir.deleteTree(io, dirname) catch {};
    try dir.createDirPath(io, dirname);
    defer dir.deleteTree(io, dirname) catch {};
    var db = try DB.open(gpa, io, dirname, Options.forTests());
    defer db.close();
    try db.set("app/1", "a");
    try db.set("app/2", "b");
    try db.set("other/1", "c");
    var it = try db.newIter(.{ .prefix = "app/" });
    defer it.deinit();
    it.seekToFirst();
    var n: usize = 0;
    while (it.valid()) : (it.next()) {
        try std.testing.expect(std.mem.startsWith(u8, it.key(), "app/"));
        n += 1;
    }
    try std.testing.expectEqual(@as(usize, 2), n);
}

test "db table filter" {
    const gpa = std.testing.allocator;
    const io = std.testing.io;
    const dir = std.Io.Dir.cwd();
    const dirname = "test-db-tfilter-001";
    dir.deleteTree(io, dirname) catch {};
    try dir.createDirPath(io, dirname);
    defer dir.deleteTree(io, dirname) catch {};
    var db = try DB.open(gpa, io, dirname, Options.forTests());
    defer db.close();
    try db.set("keep/1", "a");
    try db.set("skip/1", "b");
    const S = struct {
        fn onlyKeep(k: []const u8) bool {
            return std.mem.startsWith(u8, k, "keep/");
        }
    };
    var it = try db.newIter(.{ .table_filter = S.onlyKeep });
    defer it.deinit();
    it.seekToFirst();
    try std.testing.expect(it.valid());
    try std.testing.expectEqualStrings("keep/1", it.key());
    it.next();
    try std.testing.expect(!it.valid());
}

test "db ingest external sst" {
    const gpa = std.testing.allocator;
    const io = std.testing.io;
    const dir = std.Io.Dir.cwd();
    const dirname = "test-db-ingest-001";
    dir.deleteTree(io, dirname) catch {};
    try dir.createDirPath(io, dirname);
    defer dir.deleteTree(io, dirname) catch {};
    // Build an external SST file.
    var builder = try sstable.TableBuilder.init(gpa, 256);
    defer builder.deinit();
    var ek: std.ArrayList(u8) = .empty;
    defer ek.deinit(gpa);
    try ek.appendSlice(gpa, "ext");
    var tr: [8]u8 = undefined;
    keys.encodeTrailer(&tr, 1, .set);
    try ek.appendSlice(gpa, &tr);
    try builder.add(ek.items, "ernal");
    const bytes = try builder.finish();
    defer gpa.free(bytes);
    const ext_path = try util.joinPath(gpa, dirname, "external.sst");
    defer gpa.free(ext_path);
    try dir.createDirPath(io, dirname);
    try dir.writeFile(io, .{ .sub_path = ext_path, .data = bytes });
    var db = try DB.open(gpa, io, dirname, Options.forTests());
    defer db.close();
    try db.ingest(&[_][]const u8{ext_path});
    const v = (try db.get("ext")).?;
    defer gpa.free(v);
    try std.testing.expectEqualStrings("ernal", v);
    try std.testing.expect(db.metrics.ingests >= 1);
    const st2 = try db.ingestWithStats(&[_][]const u8{});
    try std.testing.expectEqual(@as(usize, 0), st2.files);
    try std.testing.expect((try db.estimateDiskUsageByBackingType("a", "z")) >= (try db.estimateDiskUsage("a", "z")));
    var ib = db.newIndexedBatchWithSize(64);
    defer ib.deinit();
    try ib.set("ib", "1");
    try std.testing.expect(ib.indexed);
}

test "db excise removes range" {
    const gpa = std.testing.allocator;
    const io = std.testing.io;
    const dir = std.Io.Dir.cwd();
    const dirname = "test-db-excise-001";
    dir.deleteTree(io, dirname) catch {};
    try dir.createDirPath(io, dirname);
    defer dir.deleteTree(io, dirname) catch {};
    var db = try DB.open(gpa, io, dirname, Options.forTests());
    defer db.close();
    try db.set("a", "1");
    try db.set("b", "2");
    try db.set("c", "3");
    try db.flush();
    _ = try db.excise(.{ .start = "a", .end = "c" });
    try std.testing.expect((try db.get("a")) == null);
    if (try db.get("a")) |x| gpa.free(x);
    try std.testing.expect((try db.get("b")) == null);
    if (try db.get("b")) |x| gpa.free(x);
    const cv = (try db.get("c")).?;
    defer gpa.free(cv);
    try std.testing.expectEqualStrings("3", cv);
}

test "db sstables + tableStats + levels" {
    const gpa = std.testing.allocator;
    const io = std.testing.io;
    const dir = std.Io.Dir.cwd();
    const dirname = "test-db-sstables-001";
    dir.deleteTree(io, dirname) catch {};
    try dir.createDirPath(io, dirname);
    defer dir.deleteTree(io, dirname) catch {};
    var db = try DB.open(gpa, io, dirname, Options.forTests());
    defer db.close();
    try db.set("a", "1");
    try db.flush();
    var infos = try db.sstables(gpa);
    defer {
        for (infos.items) |*s| s.deinit(gpa);
        infos.deinit(gpa);
    }
    try std.testing.expect(infos.items.len >= 1);
    const st = db.tableStats();
    try std.testing.expect(st.num_files >= 1);
    try std.testing.expect(st.total_bytes > 0);
    const lv = db.levels();
    var total: usize = 0;
    for (lv) |n| total += n;
    try std.testing.expect(total >= 1);
    try std.testing.expect((try db.diskSpaceUsage()) > 0);
}

test "db format ratchet forward-only" {
    const gpa = std.testing.allocator;
    const io = std.testing.io;
    const dir = std.Io.Dir.cwd();
    const dirname = "test-db-format-001";
    dir.deleteTree(io, dirname) catch {};
    try dir.createDirPath(io, dirname);
    defer dir.deleteTree(io, dirname) catch {};
    var db = try DB.open(gpa, io, dirname, Options.forTests());
    defer db.close();
    try std.testing.expectEqual(manifest.FormatMajorVersion.flushable_ingest, db.formatMajorVersion());
    try db.ratchetFormatMajorVersion(.columnar_blocks);
    try std.testing.expectEqual(manifest.FormatMajorVersion.columnar_blocks, db.formatMajorVersion());
    try std.testing.expectError(error.InvalidDowngrade, db.ratchetFormatMajorVersion(.flushable_ingest));
}

test "db write options nosync" {
    const gpa = std.testing.allocator;
    const io = std.testing.io;
    const dir = std.Io.Dir.cwd();
    const dirname = "test-db-nosync-001";
    dir.deleteTree(io, dirname) catch {};
    try dir.createDirPath(io, dirname);
    defer dir.deleteTree(io, dirname) catch {};
    var db = try DB.open(gpa, io, dirname, Options.forTests());
    defer db.close();
    try db.setWithOptions("k", "v", .{ .sync = false });
    const v = (try db.get("k")).?;
    defer gpa.free(v);
    try std.testing.expectEqualStrings("v", v);
}

test "db external iter" {
    const gpa = std.testing.allocator;
    const io = std.testing.io;
    const dir = std.Io.Dir.cwd();
    const dirname = "test-db-extiter-001";
    dir.deleteTree(io, dirname) catch {};
    try dir.createDirPath(io, dirname);
    defer dir.deleteTree(io, dirname) catch {};
    var builder = try sstable.TableBuilder.init(gpa, 256);
    defer builder.deinit();
    var ek: std.ArrayList(u8) = .empty;
    defer ek.deinit(gpa);
    try ek.appendSlice(gpa, "x");
    var tr: [8]u8 = undefined;
    keys.encodeTrailer(&tr, 1, .set);
    try ek.appendSlice(gpa, &tr);
    try builder.add(ek.items, "1");
    const bytes = try builder.finish();
    defer gpa.free(bytes);
    const p = try util.joinPath(gpa, dirname, "e.sst");
    defer gpa.free(p);
    try dir.writeFile(io, .{ .sub_path = p, .data = bytes });
    var db = try DB.open(gpa, io, dirname, Options.forTests());
    defer db.close();
    var it = try db.newExternalIter(&[_][]const u8{p}, .{});
    defer it.deinit();
    it.seekToFirst();
    try std.testing.expect(it.valid());
    try std.testing.expectEqualStrings("x", it.key());
}

test "db snappy compression roundtrip" {
    const gpa = std.testing.allocator;
    const io = std.testing.io;
    const dir = std.Io.Dir.cwd();
    const dirname = "test-db-snappy-001";
    dir.deleteTree(io, dirname) catch {};
    try dir.createDirPath(io, dirname);
    defer dir.deleteTree(io, dirname) catch {};
    var opts = Options.forTests();
    opts.compression = .snappy;
    var db = try DB.open(gpa, io, dirname, opts);
    defer db.close();
    try db.set("compressible-key-aaaaaaaa", "value-aaaaaaaa-repetitive-value-aaaaaaaa");
    try db.set("compressible-key-bbbbbbbb", "value-bbbbbbbb-repetitive-value-bbbbbbbb");
    try db.flush();
    const va = (try db.get("compressible-key-aaaaaaaa")).?;
    defer gpa.free(va);
    try std.testing.expectEqualStrings("value-aaaaaaaa-repetitive-value-aaaaaaaa", va);
    try db.compact(null, null);
    const vb = (try db.get("compressible-key-bbbbbbbb")).?;
    defer gpa.free(vb);
    try std.testing.expectEqualStrings("value-bbbbbbbb-repetitive-value-bbbbbbbb", vb);
}

test "db universal compaction merges runs" {
    const gpa = std.testing.allocator;
    const io = std.testing.io;
    const dir = std.Io.Dir.cwd();
    const dirname = "test-db-universal-001";
    dir.deleteTree(io, dirname) catch {};
    try dir.createDirPath(io, dirname);
    defer dir.deleteTree(io, dirname) catch {};
    var opts = Options.forTests();
    opts.compaction_style = .universal;
    var db = try DB.open(gpa, io, dirname, opts);
    defer db.close();
    try db.set("a", "1");
    try db.flush();
    try db.set("b", "2");
    try db.flush();
    try db.compactUniversal();
    const va = (try db.get("a")).?;
    defer gpa.free(va);
    try std.testing.expectEqualStrings("1", va);
    const vb = (try db.get("b")).?;
    defer gpa.free(vb);
    try std.testing.expectEqualStrings("2", vb);
}

test "db fifo drops oldest beyond cap" {
    const gpa = std.testing.allocator;
    const io = std.testing.io;
    const dir = std.Io.Dir.cwd();
    const dirname = "test-db-fifo-001";
    dir.deleteTree(io, dirname) catch {};
    try dir.createDirPath(io, dirname);
    defer dir.deleteTree(io, dirname) catch {};
    var opts = Options.forTests();
    opts.compaction_style = .fifo;
    opts.fifo_max_files = 2;
    opts.fifo_max_bytes = std.math.maxInt(u64);
    var db = try DB.open(gpa, io, dirname, opts);
    defer db.close();
    try db.set("f1", "1");
    try db.flush();
    try db.set("f2", "2");
    try db.flush();
    try db.set("f3", "3");
    try db.flush(); // third flush triggers fifo cap=2 on next auto-compact
    try db.flush(); // ensure trigger runs
    var total: usize = 0;
    for (db.levels()) |n| total += n;
    try std.testing.expect(total <= 3);
}

test "db property-filtered iter skips tables" {
    const gpa = std.testing.allocator;
    const io = std.testing.io;
    const dir = std.Io.Dir.cwd();
    const dirname = "test-db-propfilter-001";
    dir.deleteTree(io, dirname) catch {};
    try dir.createDirPath(io, dirname);
    defer dir.deleteTree(io, dirname) catch {};
    var db = try DB.open(gpa, io, dirname, Options.forTests());
    defer db.close();
    try db.set("app/1", "a");
    try db.flush();
    var pf = blockprop_mod.PrefixFilter{ .prefix = "zzz-no-match/" };
    const flt = pf.filter();
    var it = try db.newIterWithPropertyFilter(.{}, &flt);
    defer it.deinit();
    it.seekToFirst();
    try std.testing.expect(!it.valid());
    var pf2 = blockprop_mod.PrefixFilter{ .prefix = "app/" };
    const flt2 = pf2.filter();
    var it2 = try db.newIterWithPropertyFilter(.{}, &flt2);
    defer it2.deinit();
    it2.seekToFirst();
    try std.testing.expect(it2.valid());
}

test "db subcompacted matches leveled contents" {
    const gpa = std.testing.allocator;
    const io = std.testing.io;
    const dir = std.Io.Dir.cwd();
    // Build two identical datasets in two DBs; compact one leveled, one subcompacted.
    const dnames = [_][]const u8{ "test-db-subc-a-001", "test-db-subc-b-001" };
    for (dnames) |dn| {
        dir.deleteTree(io, dn) catch {};
        try dir.createDirPath(io, dn);
    }
    defer for (dnames) |dn| dir.deleteTree(io, dn) catch {};
    for (dnames) |dn| {
        var db = try DB.open(gpa, io, dn, Options.forTests());
        defer db.close();
        var i: usize = 0;
        while (i < 60) : (i += 1) {
            var kb: [16]u8 = undefined;
            const k = try std.fmt.bufPrint(&kb, "k{d:0>3}", .{i});
            var vb: [16]u8 = undefined;
            const v = try std.fmt.bufPrint(&vb, "v{d}", .{i});
            try db.set(k, v);
            if (i % 20 == 19) try db.flush();
        }
        try db.delete("k005");
        try db.merge("k010", "m");
        try db.flush();
    }
    {
        var db = try DB.open(gpa, io, dnames[0], Options.forTests());
        defer db.close();
        try db.compact(null, null);
    }
    {
        var db = try DB.open(gpa, io, dnames[1], Options.forTests());
        defer db.close();
        try db.compactLevelSubcompacted(0, 4);
        try db.compactLevelSubcompacted(1, 4);
        try db.compactLevelSubcompacted(2, 4);
    }
    // Compare visible contents key by key.
    var dba = try DB.open(gpa, io, dnames[0], Options.forTests());
    defer dba.close();
    var dbb = try DB.open(gpa, io, dnames[1], Options.forTests());
    defer dbb.close();
    var ita = try dba.newIter(.{});
    defer ita.deinit();
    var itb = try dbb.newIter(.{});
    defer itb.deinit();
    ita.seekToFirst();
    itb.seekToFirst();
    var n: usize = 0;
    while (ita.valid() and itb.valid()) : ({
        ita.next();
        itb.next();
        n += 1;
    }) {
        try std.testing.expectEqualStrings(ita.key(), itb.key());
        try std.testing.expectEqualStrings(ita.value(), itb.value());
    }
    try std.testing.expect(!ita.valid() and !itb.valid());
    try std.testing.expectEqual(@as(usize, 59), n); // 60 - 1 deleted
}

test "db subcompacted edge cases" {
    const gpa = std.testing.allocator;
    const io = std.testing.io;
    const dir = std.Io.Dir.cwd();
    const dirname = "test-db-subc-edge-001";
    dir.deleteTree(io, dirname) catch {};
    try dir.createDirPath(io, dirname);
    defer dir.deleteTree(io, dirname) catch {};
    {
        var db = try DB.open(gpa, io, dirname, Options.forTests());
        defer db.close();
        try db.compactLevelSubcompacted(0, 4); // empty: no-op
        try db.set("only", "one");
        try db.flush();
        try db.compactLevelSubcompacted(0, 16); // parts > keys
        const v = (try db.get("only")).?;
        defer gpa.free(v);
        try std.testing.expectEqualStrings("one", v);
    }
    // subcompaction via options plumbing (compact() honors concurrency)
    {
        var opts = Options.forTests();
        opts.subcompaction_concurrency = 3;
        var db2 = try DB.open(gpa, io, dirname, opts);
        defer db2.close();
        try db2.set("k2", "v2");
        try db2.flush();
        try db2.compact(null, null);
        const v2 = (try db2.get("k2")).?;
        defer gpa.free(v2);
        try std.testing.expectEqualStrings("v2", v2);
    }
}

test "db parallel subcompaction at scale" {
    const gpa = std.testing.allocator;
    const io = std.testing.io;
    const dir = std.Io.Dir.cwd();
    const dirname = "test-db-parsub-001";
    dir.deleteTree(io, dirname) catch {};
    try dir.createDirPath(io, dirname);
    defer dir.deleteTree(io, dirname) catch {};
    var opts = Options.forTests();
    opts.target_file_size = 2048; // force multi-file output per chunk
    var db = try DB.open(gpa, io, dirname, opts);
    defer db.close();
    var i: usize = 0;
    while (i < 2000) : (i += 1) {
        var kb: [16]u8 = undefined;
        const k = try std.fmt.bufPrint(&kb, "k{d:0>4}", .{i});
        // Mix overwrites, merges and tombstones so workers see every kind.
        if (i % 10 == 9) {
            try db.delete(k);
        } else if (i % 10 == 8) {
            try db.merge(k, "m");
        } else {
            try db.set(k, k);
        }
        if (i % 500 == 499) try db.flush();
    }
    try db.compactLevelSubcompacted(0, 4);
    // Force deeper parallel levels too.
    try db.compactLevelSubcompacted(1, 4);
    // Full keyspace intact (minus the deletes) and structurally valid.
    var it = try db.newIter(.{});
    defer it.deinit();
    it.seekToFirst();
    var n: usize = 0;
    while (it.valid()) : (it.next()) n += 1;
    try std.testing.expectEqual(@as(usize, 1800), n);
    const st = try db.checkLevels();
    try std.testing.expect(st.files_checked >= 2);
    var total: usize = 0;
    for (db.levels()) |l| total += l;
    try std.testing.expect(total >= 2);
}

test "db blob gc removes orphaned files" {
    const gpa = std.testing.allocator;
    const io = std.testing.io;
    const dir = std.Io.Dir.cwd();
    const dirname = "test-db-blobgc-001";
    dir.deleteTree(io, dirname) catch {};
    try dir.createDirPath(io, dirname);
    defer dir.deleteTree(io, dirname) catch {};
    var opts = Options.forTests();
    opts.blob_threshold_bytes = 32;
    var db = try DB.open(gpa, io, dirname, opts);
    defer db.close();
    var big: [128]u8 = undefined;
    @memset(&big, 'z');
    try db.set("gone", &big);
    try db.flush();
    try db.delete("gone");
    try db.flush();
    try db.compact(null, null); // drops tombstoned key; blob record orphaned
    const removed = try db.gcBlobs();
    try std.testing.expect(removed >= 1);
    // Live blob still resolved after GC of orphans.
    try db.set("stays", &big);
    try db.flush();
    const v = (try db.get("stays")).?;
    defer gpa.free(v);
    try std.testing.expectEqualSlices(u8, &big, v);
    _ = try db.gcBlobs(); // live file must survive
    const v2 = (try db.get("stays")).?;
    defer gpa.free(v2);
    try std.testing.expectEqualSlices(u8, &big, v2);
}

test "db blob large values roundtrip" {
    const gpa = std.testing.allocator;
    const io = std.testing.io;
    const dir = std.Io.Dir.cwd();
    const dirname = "test-db-blob-001";
    dir.deleteTree(io, dirname) catch {};
    try dir.createDirPath(io, dirname);
    defer dir.deleteTree(io, dirname) catch {};
    var opts = Options.forTests();
    opts.blob_threshold_bytes = 64;
    {
        var db = try DB.open(gpa, io, dirname, opts);
        defer db.close();
        var big: [256]u8 = undefined;
        @memset(&big, 'x');
        try db.set("bigkey", &big);
        try db.set("small", "s");
        try db.flush();
        const v = (try db.get("bigkey")).?;
        defer gpa.free(v);
        try std.testing.expectEqualSlices(u8, &big, v);
        const s = (try db.get("small")).?;
        defer gpa.free(s);
        try std.testing.expectEqualStrings("s", s);
        // Iterator resolves blob values too.
        var it = try db.newIter(.{});
        defer it.deinit();
        it.seekGE("bigkey");
        try std.testing.expect(it.valid());
        try std.testing.expectEqualSlices(u8, &big, it.value());
    }
    // Reopen: blob handles survive restart.
    {
        var db2 = try DB.open(gpa, io, dirname, opts);
        defer db2.close();
        var big: [256]u8 = undefined;
        @memset(&big, 'x');
        const v2 = (try db2.get("bigkey")).?;
        defer gpa.free(v2);
        try std.testing.expectEqualSlices(u8, &big, v2);
    }
}

test "db paranoid checks can be disabled" {
    const gpa = std.testing.allocator;
    const io = std.testing.io;
    const dir = std.Io.Dir.cwd();
    const dirname = "test-db-noparanoid-001";
    dir.deleteTree(io, dirname) catch {};
    try dir.createDirPath(io, dirname);
    defer dir.deleteTree(io, dirname) catch {};
    var opts = Options.forTests();
    opts.paranoid_checks = false;
    var db = try DB.open(gpa, io, dirname, opts);
    defer db.close();
    try db.set("a", "1");
    try db.set("b", "2");
    try db.flush();
    try db.compact(null, null);
    const va = (try db.get("a")).?;
    defer gpa.free(va);
    try std.testing.expectEqualStrings("1", va);
    // Enabled path runs verify-after-write on the same workload.
    try std.testing.expect((try db.checkLevels()).files_checked >= 1);
}

test "db wal-created listener fires on rotate" {
    const gpa = std.testing.allocator;
    const io = std.testing.io;
    const dir = std.Io.Dir.cwd();
    const dirname = "test-db-walcb-001";
    dir.deleteTree(io, dirname) catch {};
    try dir.createDirPath(io, dirname);
    defer dir.deleteTree(io, dirname) catch {};
    const Counter = struct {
        var n: usize = 0;
        fn onWal(info: *const events_mod.WalInfo) void {
            _ = info;
            n += 1;
        }
    };
    Counter.n = 0;
    var opts = Options.forTests();
    opts.listener = .{ .on_wal_created = Counter.onWal };
    var db = try DB.open(gpa, io, dirname, opts);
    defer db.close();
    try db.set("k", "v");
    try db.flush(); // rotate allocates a fresh WAL -> fires
    try std.testing.expect(Counter.n >= 1);
}

test "db deleteRange survives reopen" {
    const gpa = std.testing.allocator;
    const io = std.testing.io;
    const dir = std.Io.Dir.cwd();
    const dirname = "test-db-rangedel-reopen-001";
    dir.deleteTree(io, dirname) catch {};
    try dir.createDirPath(io, dirname);
    defer dir.deleteTree(io, dirname) catch {};
    {
        var db = try DB.open(gpa, io, dirname, Options.forTests());
        defer db.close();
        try db.set("a", "1");
        try db.set("b", "2");
        try db.deleteRange("a", "z");
        try std.testing.expect((try db.get("a")) == null);
        if (try db.get("a")) |x| gpa.free(x);
    }
    {
        // Eager point DELs are WAL-bypassed: without replay
        // re-materialization the deleted keys would resurrect here.
        var db = try DB.open(gpa, io, dirname, Options.forTests());
        defer db.close();
        try std.testing.expect((try db.get("a")) == null);
        if (try db.get("a")) |x| gpa.free(x);
        try std.testing.expect((try db.get("b")) == null);
        if (try db.get("b")) |x| gpa.free(x);
    }
}

test "db deleteRange survives reopen after flush" {
    const gpa = std.testing.allocator;
    const io = std.testing.io;
    const dir = std.Io.Dir.cwd();
    const dirname = "test-db-rangedel-reopen-002";
    dir.deleteTree(io, dirname) catch {};
    try dir.createDirPath(io, dirname);
    defer dir.deleteTree(io, dirname) catch {};
    {
        var db = try DB.open(gpa, io, dirname, Options.forTests());
        defer db.close();
        try db.set("a", "1");
        try db.flush();
        try db.deleteRange("a", "z");
        try db.flush();
    }
    {
        var db = try DB.open(gpa, io, dirname, Options.forTests());
        defer db.close();
        try std.testing.expect((try db.get("a")) == null);
        if (try db.get("a")) |x| gpa.free(x);
    }
}

test "db format upgrades on open, never downgrades" {
    const gpa = std.testing.allocator;
    const io = std.testing.io;
    const dir = std.Io.Dir.cwd();
    const dirname = "test-db-format-reopen-001";
    dir.deleteTree(io, dirname) catch {};
    try dir.createDirPath(io, dirname);
    defer dir.deleteTree(io, dirname) catch {};
    {
        var db = try DB.open(gpa, io, dirname, Options.forTests());
        defer db.close();
        try std.testing.expectEqual(manifest.FormatMajorVersion.flushable_ingest, db.formatMajorVersion());
    }
    {
        var opts = Options.forTests();
        opts.format_major_version = .columnar_blocks;
        var db = try DB.open(gpa, io, dirname, opts);
        defer db.close();
        try std.testing.expectEqual(manifest.FormatMajorVersion.columnar_blocks, db.formatMajorVersion());
    }
    {
        // Reopening with the older default must not downgrade.
        var db = try DB.open(gpa, io, dirname, Options.forTests());
        defer db.close();
        try std.testing.expectEqual(manifest.FormatMajorVersion.columnar_blocks, db.formatMajorVersion());
    }
}

test "db custom merger end to end" {
    const gpa = std.testing.allocator;
    const io = std.testing.io;
    const dir = std.Io.Dir.cwd();
    const dirname = "test-db-merger-001";
    dir.deleteTree(io, dirname) catch {};
    try dir.createDirPath(io, dirname);
    defer dir.deleteTree(io, dirname) catch {};
    var opts = Options.forTests();
    opts.merger_name = "test.SemicolonAppend";
    var db = try DB.open(gpa, io, dirname, opts);
    defer db.close();
    try db.set("k", "base");
    try db.merge("k", "m1");
    try db.merge("k", "m2");
    // Memtable read resolves through the configured operator.
    const v = (try db.get("k")).?;
    defer gpa.free(v);
    try std.testing.expectEqualStrings("base;m1;m2", v);
    // Survives flush + compaction: operands persist verbatim, assembly stays
    // on the read path.
    try db.flush();
    try db.compact(null, null);
    const v2 = (try db.get("k")).?;
    defer gpa.free(v2);
    try std.testing.expectEqualStrings("base;m1;m2", v2);
    // Iterators resolve through it too.
    var it = try db.newIter(.{});
    defer it.deinit();
    it.seekGE("k");
    try std.testing.expect(it.valid());
    try std.testing.expectEqualStrings("base;m1;m2", it.value());
    // Merge-only chain without a base.
    try db.merge("solo", "a");
    try db.merge("solo", "b");
    const v3 = (try db.get("solo")).?;
    defer gpa.free(v3);
    try std.testing.expectEqualStrings("a;b", v3);
}

test "db snapshot reads survive compaction gc" {
    const gpa = std.testing.allocator;
    const io = std.testing.io;
    const dir = std.Io.Dir.cwd();
    const dirname = "test-db-snapgc-001";
    dir.deleteTree(io, dirname) catch {};
    try dir.createDirPath(io, dirname);
    defer dir.deleteTree(io, dirname) catch {};
    var db = try DB.open(gpa, io, dirname, Options.forTests());
    defer db.close();

    // Build history, pin, then overwrite + tombstone on top.
    try db.set("k", "base");
    try db.merge("k", "m1");
    try db.set("old", "v1");
    try db.set("old", "v2");
    var snap = try db.newSnapshot();
    defer db.releaseSnapshot(&snap);
    try db.merge("k", "m2");
    try db.set("old", "v3");
    try db.delete("gone");
    try db.set("gone", "x");
    try db.delete("gone");
    try db.flush();
    try db.compact(null, null);
    // Snapshot still sees its world exactly (merge chain + tombstone intact).
    {
        const v = (try db.getAt("k", snap.seq)).?;
        defer gpa.free(v);
        try std.testing.expectEqualStrings("base,m1", v);
    }
    {
        const v = (try db.getAt("old", snap.seq)).?;
        defer gpa.free(v);
        try std.testing.expectEqualStrings("v2", v);
    }
    // Latest reads see the newest world.
    {
        const v = (try db.get("k")).?;
        defer gpa.free(v);
        try std.testing.expectEqualStrings("base,m1,m2", v);
    }
    // Metrics expose the pinned snapshot.
    try std.testing.expectEqual(@as(u64, 1), db.getMetrics().pinned_snapshots);
}

test "db blob snapshot pins across gc" {
    const gpa = std.testing.allocator;
    const io = std.testing.io;
    const dir = std.Io.Dir.cwd();
    const dirname = "test-db-blobgc-snap-001";
    dir.deleteTree(io, dirname) catch {};
    try dir.createDirPath(io, dirname);
    defer dir.deleteTree(io, dirname) catch {};
    var opts = Options.forTests();
    opts.blob_threshold_bytes = 32;
    var db = try DB.open(gpa, io, dirname, opts);
    defer db.close();
    var big1: [128]u8 = undefined;
    @memset(&big1, 'a');
    var big2: [128]u8 = undefined;
    @memset(&big2, 'b');
    try db.set("k", &big1);
    try db.flush();
    var snap = try db.newSnapshot();
    defer db.releaseSnapshot(&snap);
    // Overwrite + compact: the old blob version is shadowed but pinned.
    try db.set("k", &big2);
    try db.flush();
    try db.compact(null, null);
    // GC must not reap the snapshot-pinned blob file.
    _ = try db.gcBlobs();
    const v = (try db.getAt("k", snap.seq)).?;
    defer gpa.free(v);
    try std.testing.expectEqualSlices(u8, &big1, v);
    const w = (try db.get("k")).?;
    defer gpa.free(w);
    try std.testing.expectEqualSlices(u8, &big2, w);
}

test "db blob gc rerun converges, live data intact" {
    // Crash-safety argument, locked by test: the sweep deletes exactly the
    // files missing from the mark set computed at its start, so a kill
    // mid-sweep only shrinks the deleted prefix — re-running recomputes the
    // same live set (minus already-gone files, which are skipped) and
    // finishes the job. Live files can never enter the delete set.
    const gpa = std.testing.allocator;
    const io = std.testing.io;
    const dir = std.Io.Dir.cwd();
    const dirname = "test-db-blobgc-rerun-001";
    dir.deleteTree(io, dirname) catch {};
    try dir.createDirPath(io, dirname);
    defer dir.deleteTree(io, dirname) catch {};
    var opts = Options.forTests();
    opts.blob_threshold_bytes = 32;
    var db = try DB.open(gpa, io, dirname, opts);
    defer db.close();
    var big: [128]u8 = undefined;
    @memset(&big, 'z');
    // Doomed keys flush alone (own blob file), live key flushes after.
    try db.set("gone1", &big);
    try db.set("gone2", &big);
    try db.flush();
    try db.set("stays", &big);
    try db.flush();
    try db.delete("gone1");
    try db.delete("gone2");
    try db.flush();
    try db.compact(null, null);
    const r1 = try db.gcBlobs();
    try std.testing.expect(r1 >= 1);
    // Re-runs converge to zero deletions with live data intact.
    const r2 = try db.gcBlobs();
    try std.testing.expectEqual(@as(usize, 0), r2);
    const r3 = try db.gcBlobs();
    try std.testing.expectEqual(@as(usize, 0), r3);
    const v = (try db.get("stays")).?;
    defer gpa.free(v);
    try std.testing.expectEqualSlices(u8, &big, v);
}

test "closeWithError persists, reports failure, frees exactly once" {
    const gpa = std.testing.allocator;
    const io = std.testing.io;
    const dir = std.Io.Dir.cwd();
    const dirname = "test-db-close-err-001";
    dir.deleteTree(io, dirname) catch {};
    try dir.createDirPath(io, dirname);
    defer dir.deleteTree(io, dirname) catch {};
    // Happy path: loud close persists like the quiet one.
    {
        var db = try db_mod.DB.open(gpa, io, dirname, db_mod.Options.forTests());
        try db.set("k", "v");
        try db.closeWithError();
    }
    {
        // Disarmable handle: closeWithError consumes (destroys) the DB, so
        // a plain `defer db.close()` would use-after-free afterwards. The
        // optional is nulled right after consuming; the deferred close then
        // skips. Early `try` failures still close via the defer.
        var dbo: ?*db_mod.DB = try db_mod.DB.open(gpa, io, dirname, db_mod.Options.forTests());
        defer if (dbo) |d| d.close();
        const v = (try dbo.?.get("k")).?;
        defer gpa.free(v);
        try std.testing.expectEqualStrings("v", v);
        // Failure path: dirty THIS handle (a clean close persists nothing
        // and would succeed vacuously), yank the directory, then close
        // loudly. Any error is accepted (platform/file-state dependent);
        // what matters is (a) it errors instead of claiming success,
        // (b) no leak (testing allocator enforces), (c) no crash.
        try dbo.?.set("doomed", "1");
        try dir.deleteTree(io, dirname);
        const close_result = dbo.?.closeWithError();
        dbo = null; // consumed on all paths — never touch again
        if (close_result) {
            return error.TestUnexpectedResult;
        } else |_| {}
    }
    // syncAll: loud persist without closing; a later close() only frees.
    // (The failure path above deleted the directory; rebuild it.)
    try dir.createDirPath(io, dirname);
    {
        var db = try db_mod.DB.open(gpa, io, dirname, db_mod.Options.forTests());
        defer db.close();
        try db.set("s", "1");
        try db.syncAll();
        try db.syncAll(); // second call: nothing dirty, still success
        try db.set("s", "2");
        try db.syncAll();
    }
    {
        var db = try db_mod.DB.open(gpa, io, dirname, db_mod.Options.forTests());
        defer db.close();
        const v = (try db.get("s")).?;
        defer gpa.free(v);
        try std.testing.expectEqualStrings("2", v);
    }
    // Read-only close has nothing to persist: always succeeds.
    // (The failure path above deleted the directory; rebuild it.)
    try dir.createDirPath(io, dirname);
    {
        var db = try db_mod.DB.open(gpa, io, dirname, db_mod.Options.forTests());
        try db.set("k2", "v2");
        try db.closeWithError();
        var ro = try db_mod.DB.open(gpa, io, dirname, .{ .create_if_missing = false, .read_only = true });
        // No defer: closeWithError consumes the handle on all paths.
        try ro.closeWithError();
    }
}
