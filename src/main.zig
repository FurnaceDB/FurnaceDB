//! furnacedb CLI: subset of `pebble tool db`.
//! The command implementations live in `run()`, which writes exclusively
//! through the injected `out` writer: under `zig build test` the test
//! runner owns stdout as its IPC channel, so tests must never touch it
//! directly (they pass a discarding writer). `main` wires stdout.
//! zig-modern Juicy Main (std.process.Init).
//!
//! Usage:
//!   furnacedb put <dir> <key> <value>
//!   furnacedb get <dir> <key>
//!   furnacedb delete <dir> <key>
//!   furnacedb scan <dir> [prefix]
//!   furnacedb compact <dir> [start] [end]
//!   furnacedb checkpoint <dir> <dst>
//!   furnacedb ingest <dir> <file> [file...]
//!   furnacedb verify <dir>
//!   furnacedb dump <dir>
//!   furnacedb bench <dir> [n]
//!   furnacedb check <dir>

const std = @import("std");
const furnace = @import("furnace");

const Command = enum {
    put,
    get,
    delete,
    scan,
    compact,
    checkpoint,
    ingest,
    verify,
    dump,
    bench,
    vecbench,
    check,
    sql,
};

fn parseCommand(s: []const u8) ?Command {
    return std.meta.stringToEnum(Command, s);
}

fn usageAndExit(io: std.Io) noreturn {
    std.Io.File.stderr().writeStreamingAll(io,
        \\usage:
        \\  furnacedb put <dir> <key> <value>
        \\  furnacedb get <dir> <key>
        \\  furnacedb delete <dir> <key>
        \\  furnacedb scan <dir> [prefix]
        \\  furnacedb compact <dir> [start] [end]
        \\  furnacedb checkpoint <dir> <dst>
        \\  furnacedb ingest <dir> <file> [file...]
        \\  furnacedb verify <dir>
        \\  furnacedb dump <dir>
        \\  furnacedb bench <dir> [n]
        \\  furnacedb check <dir>
        \\  furnacedb sql <dir> <statement...>
        \\
    ) catch {};
    std.process.exit(2);
}

/// Process entrypoint (Juicy Main): wire stdout and delegate to `run`; map Usage/KeyNotFound to exit codes.
pub fn main(init: std.process.Init) !void {
    const args = try init.minimal.args.toSlice(init.arena.allocator());
    var wbuf: [8192]u8 = undefined;
    var stdout = std.Io.File.stdout().writer(init.io, &wbuf);
    run(init.gpa, init.io, args, &stdout.interface) catch |err| switch (err) {
        error.Usage => usageAndExit(init.io),
        error.KeyNotFound => {
            stdout.interface.writeAll("not found\n") catch {};
            stdout.interface.flush() catch {};
            std.process.exit(1);
        },
        else => |e| return e,
    };
    stdout.interface.flush() catch {};
}

/// Execute one CLI invocation. `args` includes argv[0] like a real argv.
/// All human-readable output goes through `out` (never stdout directly).
pub fn run(gpa: std.mem.Allocator, io: std.Io, args: []const []const u8, out: *std.Io.Writer) !void {
    if (args.len < 3) return error.Usage;
    const cmd = parseCommand(args[1]) orelse return error.Usage;
    const dir = args[2];

    switch (cmd) {
        .put => {
            if (args.len != 5) return error.Usage;
            var db = try furnace.DB.open(gpa, io, dir, furnace.Options.default());
            defer db.close();
            try db.set(args[3], args[4]);
            try out.writeAll("ok\n");
            try db.syncAll();
        },
        .get => {
            if (args.len != 4) return error.Usage;
            var db = try furnace.DB.open(gpa, io, dir, furnace.Options.default());
            defer db.close();
            if (try db.get(args[3])) |v| {
                defer gpa.free(v);
                try out.writeAll(v);
                try out.writeAll("\n");
            } else {
                return error.KeyNotFound;
            }
            try db.syncAll();
        },
        .delete => {
            if (args.len != 4) return error.Usage;
            var db = try furnace.DB.open(gpa, io, dir, furnace.Options.default());
            defer db.close();
            try db.delete(args[3]);
            try out.writeAll("ok\n");
            try db.syncAll();
        },
        .scan => {
            if (args.len > 4) return error.Usage;
            const prefix: ?[]const u8 = if (args.len >= 4) args[3] else null;
            var db = try furnace.DB.open(gpa, io, dir, furnace.Options.default());
            defer db.close();
            var it = try db.newIter(.{ .prefix = prefix });
            defer it.deinit();
            it.seekToFirst();
            var n: usize = 0;
            while (it.valid()) : (it.next()) {
                try out.print("{s}\t{s}\n", .{ it.key(), it.value() });
                n += 1;
            }
            std.log.info("scanned {d} keys", .{n});
            try db.syncAll();
        },
        .compact => {
            if (args.len != 3 and args.len != 5) return error.Usage;
            const start: ?[]const u8 = if (args.len == 5) args[3] else null;
            const end: ?[]const u8 = if (args.len == 5) args[4] else null;
            var db = try furnace.DB.open(gpa, io, dir, furnace.Options.default());
            defer db.close();
            try db.compact(start, end);
            try out.writeAll("ok\n");
            try db.syncAll();
        },
        .checkpoint => {
            if (args.len != 4) return error.Usage;
            var db = try furnace.DB.open(gpa, io, dir, furnace.Options.default());
            defer db.close();
            try db.checkpoint(args[3]);
            try out.writeAll("ok\n");
            try db.syncAll();
        },
        .ingest => {
            if (args.len < 4) return error.Usage;
            var db = try furnace.DB.open(gpa, io, dir, furnace.Options.default());
            defer db.close();
            try db.ingest(args[3..]);
            try out.writeAll("ok\n");
            try db.syncAll();
        },
        .verify => {
            if (args.len != 3) return error.Usage;
            var db = try furnace.DB.open(gpa, io, dir, furnace.Options.default());
            defer db.close();
            const st = try db.checkLevels();
            try out.print("ok: {d} levels, {d} files, {d} entries\n", .{ st.levels_checked, st.files_checked, st.entries_checked });
            try db.syncAll();
        },
        .dump => {
            if (args.len != 3) return error.Usage;
            var db = try furnace.DB.open(gpa, io, dir, furnace.Options.default());
            defer db.close();
            var infos = try db.sstables(gpa);
            defer {
                for (infos.items) |*s| s.deinit(gpa);
                infos.deinit(gpa);
            }
            for (infos.items) |*s| {
                try out.print("L{d} #{d} entries={d} bytes={d} [{s}..{s}]\n", .{
                    s.level, s.file_num, s.num_entries, s.size_bytes, s.smallest_user, s.largest_user,
                });
            }
            try db.syncAll();
        },
        .bench => {
            const n: usize = if (args.len >= 4) try std.fmt.parseInt(usize, args[3], 10) else 10000;
            var db = try furnace.DB.open(gpa, io, dir, furnace.Options.default());
            defer db.close();
            const t0 = std.Io.Clock.awake.now(io).nanoseconds;
            for (0..n) |i| {
                var kb: [32]u8 = undefined;
                const k = try std.fmt.bufPrint(&kb, "bench-{d:0>8}", .{i});
                try db.set(k, "bench-value-padding-1234567890");
            }
            const t1 = std.Io.Clock.awake.now(io).nanoseconds;
            const write_ns: i96 = t1 - t0;
            for (0..n) |i| {
                var kb: [32]u8 = undefined;
                const k = try std.fmt.bufPrint(&kb, "bench-{d:0>8}", .{i});
                if (try db.get(k)) |v| gpa.free(v);
            }
            const t2 = std.Io.Clock.awake.now(io).nanoseconds;
            const read_ns: i96 = t2 - t1;
            const nn: i96 = @intCast(@max(n, 1));
            try out.print("writes: {d} ops in {d}ns ({d}ns/op)\nreads: {d} ops in {d}ns ({d}ns/op)\n", .{
                n, write_ns, @divTrunc(write_ns, nn),
                n, read_ns,  @divTrunc(read_ns, nn),
            });
            try db.syncAll();
        },
        .vecbench => {
            // Deterministic vector recall/latency matrix (fixed seed: runs
            // are comparable across machines and commits). Builds clustered
            // data, measures exact KNN, builds an IVF index, re-measures:
            // CSV on stdout: config, recall@k, per-query latency, candidates.
            const n: usize = if (args.len >= 4) try std.fmt.parseInt(usize, args[3], 10) else 2000;
            if (n == 0 or n > 100000) return error.Usage;
            const dims: usize = 8;
            const lists: u32 = 8;
            const k: usize = 10;
            const nq: usize = 20;
            var db = try furnace.DB.open(gpa, io, dir, furnace.Options.default());
            defer db.close();
            var sqldb = furnace.sql_exec.SQL.init(db);
            _ = try sqldb.exec(gpa, "CREATE TABLE docs (id INTEGER PRIMARY KEY, emb VECTOR(8));");
            var prng = std.Random.DefaultPrng.init(0xBE4C4);
            var rnd = prng.random();
            // 8 well-separated centroids on the axes (recall-friendly).
            var cents: [8][8]f32 = undefined;
            for (&cents, 0..) |*c, ci| {
                for (c, 0..) |*x, j| x.* = if (j == ci % 8) 10.0 else 0;
            }
            var inserted: usize = 0;
            while (inserted < n) {
                var stmt: std.ArrayList(u8) = .empty;
                defer stmt.deinit(gpa);
                try stmt.appendSlice(gpa, "INSERT INTO docs VALUES ");
                const batch = @min(n - inserted, 200);
                var b: usize = 0;
                while (b < batch) : (b += 1) {
                    if (b > 0) try stmt.appendSlice(gpa, ", ");
                    const c = &cents[rnd.intRangeLessThan(usize, 0, 8)];
                    try stmt.print(gpa, "({d}, '[", .{inserted + b});
                    for (c, 0..) |*x, j| {
                        if (j > 0) try stmt.appendSlice(gpa, ", ");
                        try stmt.print(gpa, "{d}", .{x.* + (rnd.float(f32) - 0.5)});
                    }
                    try stmt.appendSlice(gpa, "]')");
                }
                try stmt.append(gpa, ';');
                _ = try sqldb.exec(gpa, stmt.items);
                inserted += batch;
            }
            // Fixed probe set (same literals for both rounds → identical
            // parsed vectors; formatting error is shared, recall unaffected).
            var probes: std.ArrayList([]u8) = .empty;
            defer {
                for (probes.items) |p| gpa.free(p);
                probes.deinit(gpa);
            }
            var q: usize = 0;
            while (q < nq) : (q += 1) {
                var pb: std.ArrayList(u8) = .empty;
                errdefer pb.deinit(gpa);
                try pb.append(gpa, '[');
                var j: usize = 0;
                while (j < dims) : (j += 1) {
                    if (j > 0) try pb.appendSlice(gpa, ", ");
                    try pb.print(gpa, "{d}", .{rnd.float(f32) * 20 - 10});
                }
                try pb.append(gpa, ']');
                try probes.append(gpa, try pb.toOwnedSlice(gpa));
            }
            // Round 1: exact baseline (id sets per query).
            var baseline: std.ArrayList([]i64) = .empty;
            defer {
                for (baseline.items) |r| gpa.free(r);
                baseline.deinit(gpa);
            }
            const t0 = std.Io.Clock.awake.now(io).nanoseconds;
            for (probes.items) |p| {
                var qb: std.ArrayList(u8) = .empty;
                defer qb.deinit(gpa);
                try qb.print(gpa, "SELECT id FROM docs ORDER BY l2_distance(emb, '{s}') LIMIT {d};", .{ p, k });
                var rs = try sqldb.query(gpa, qb.items);
                defer rs.deinit();
                const ids = try gpa.alloc(i64, rs.rows.len);
                errdefer gpa.free(ids);
                for (rs.rows, 0..) |row, ri| ids[ri] = row[0].integer;
                try baseline.append(gpa, ids);
            }
            const t1 = std.Io.Clock.awake.now(io).nanoseconds;
            _ = try sqldb.exec(gpa, "CREATE VECTOR INDEX iv ON docs (emb) LISTS 8;");
            // Round 2: IVF; recall vs baseline. Denominator honors short
            // tables (n < k): recall divides by what exact search returned,
            // not by k — otherwise small-n runs can never reach 1.0.
            var hits: usize = 0;
            var denom: usize = 0;
            const t2 = std.Io.Clock.awake.now(io).nanoseconds;
            for (probes.items, 0..) |p, qi| {
                denom += @min(k, baseline.items[qi].len);
                var qb: std.ArrayList(u8) = .empty;
                defer qb.deinit(gpa);
                try qb.print(gpa, "SELECT id FROM docs ORDER BY l2_distance(emb, '{s}') LIMIT {d};", .{ p, k });
                var rs = try sqldb.query(gpa, qb.items);
                defer rs.deinit();
                for (rs.rows) |row| {
                    for (baseline.items[qi]) |want| {
                        if (row[0].integer == want) {
                            hits += 1;
                            break;
                        }
                    }
                }
            }
            const t3 = std.Io.Clock.awake.now(io).nanoseconds;
            const m = db.getMetrics();
            // Sanity: the planner must actually have accelerated (else the
            // comparison is exact-vs-exact and recall is vacuous).
            if (m.vec_index_scans < nq) return error.VectorIndexUnused;
            const exact_us = @divTrunc(t1 - t0, @as(i96, nq) * 1000);
            const ivf_us = @divTrunc(t3 - t2, @as(i96, nq) * 1000);
            try out.print("n,dims,lists,k,queries,recall_at_k,exact_us_per_q,ivf_us_per_q,candidates_per_q\n", .{});
            try out.print("{d},{d},{d},{d},{d},{d:.4},{d},{d},{d}\n", .{
                n,
                dims,
                lists,
                k,
                nq,
                @as(f64, @floatFromInt(hits)) / @as(f64, @floatFromInt(@max(denom, 1))),
                exact_us,
                ivf_us,
                m.vec_candidates / @as(u64, @intCast(@max(m.vec_index_scans, 1))),
            });
            try db.syncAll();
        },
        .check => {
            if (args.len != 3) return error.Usage;
            var db = try furnace.DB.open(gpa, io, dir, furnace.Options.default());
            defer db.close();
            const m = db.getMetrics();
            var it = try db.newIter(.{});
            defer it.deinit();
            it.seekToFirst();
            var n: usize = 0;
            while (it.valid()) : (it.next()) n += 1;
            try out.print("keys: {d}\nsst_files: {d}\nflushes: {d}\ncompactions: {d}\nformat: {s}\n", .{
                n, m.live_sst_files, m.flushes, m.compactions, db.formatMajorVersion().name(),
            });
            try db.syncAll();
        },
        .sql => {
            if (args.len < 4) return error.Usage;
            var stmt: std.ArrayList(u8) = .empty;
            defer stmt.deinit(gpa);
            for (args[3..], 0..) |a, i| {
                if (i > 0) try stmt.append(gpa, ' ');
                try stmt.appendSlice(gpa, a);
            }
            var db = try furnace.DB.open(gpa, io, dir, furnace.Options.default());
            defer db.close();
            var sqldb = furnace.sql_exec.SQL.init(db);
            // Single SELECT prints a header + v|v rows; anything else runs
            // as an autocommit script printing the affected total.
            var rs: ?furnace.sql_exec.ResultSet = sqldb.query(gpa, stmt.items) catch |err| ret: {
                if (err == error.NotAQuery) {
                    const n2 = try sqldb.execScript(gpa, stmt.items);
                    try out.print("ok: {d}\n", .{n2});
                    break :ret null;
                }
                return err;
            };
            if (rs) |*r| {
                defer r.deinit();
                for (r.cols, 0..) |*c, i| {
                    if (i > 0) try out.writeAll("|");
                    try out.writeAll(c.name);
                }
                try out.writeAll("\n");
                for (r.rows) |row| {
                    for (row, 0..) |*v, i| {
                        if (i > 0) try out.writeAll("|");
                        switch (v.*) {
                            .null => try out.writeAll("NULL"),
                            .integer => |x| try out.print("{d}", .{x}),
                            .real => |x| try out.print("{d}", .{x}),
                            .text => |s| try out.writeAll(s),
                            .blob => |s| {
                                for (s) |c| try out.print("{X:0>2}", .{c});
                            },
                            .vec => |s| {
                                const t = try furnace.sql_value.renderVec(gpa, s);
                                defer gpa.free(t);
                                try out.writeAll(t);
                            },
                        }
                    }
                    try out.writeAll("\n");
                }
            }
            try db.syncAll();
        },
    }
}

/// Test helper: run a command with output discarded (never touches stdout,
// whose ownership belongs to the test runner under `zig build test`).
fn runQuiet(gpa: std.mem.Allocator, io: std.Io, args: []const []const u8) !void {
    var dbuf: [4096]u8 = undefined;
    var discarding: std.Io.Writer.Discarding = .init(&dbuf);
    return run(gpa, io, args, &discarding.writer);
}

test "cli put/get/delete roundtrip" {
    const gpa = std.testing.allocator;
    const io = std.testing.io;
    const dir = std.Io.Dir.cwd();
    const dirname = "test-cli-001";
    dir.deleteTree(io, dirname) catch {};
    defer dir.deleteTree(io, dirname) catch {};
    try runQuiet(gpa, io, &.{ "furnacedb", "put", dirname, "hello", "world" });
    try runQuiet(gpa, io, &.{ "furnacedb", "put", dirname, "foo", "bar" });
    try runQuiet(gpa, io, &.{ "furnacedb", "delete", dirname, "foo" });
    try std.testing.expectError(error.KeyNotFound, runQuiet(gpa, io, &.{ "furnacedb", "get", dirname, "foo" }));
    // State asserted directly (stdout chatter is not captured).
    var db = try furnace.DB.open(gpa, io, dirname, furnace.Options.default());
    defer db.close();
    const v = (try db.get("hello")).?;
    defer gpa.free(v);
    try std.testing.expectEqualStrings("world", v);
    try runQuiet(gpa, io, &.{ "furnacedb", "scan", dirname });
    try runQuiet(gpa, io, &.{ "furnacedb", "check", dirname });
    try runQuiet(gpa, io, &.{ "furnacedb", "verify", dirname });
    try runQuiet(gpa, io, &.{ "furnacedb", "dump", dirname });
}

test "cli sql verb" {
    const gpa = std.testing.allocator;
    const io = std.testing.io;
    const dir = std.Io.Dir.cwd();
    const dirname = "test-cli-sql-001";
    dir.deleteTree(io, dirname) catch {};
    defer dir.deleteTree(io, dirname) catch {};
    try runQuiet(gpa, io, &.{ "furnacedb", "sql", dirname, "CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT);" });
    try runQuiet(gpa, io, &.{ "furnacedb", "sql", dirname, "INSERT INTO t VALUES (1, 'a'), (2, 'b');" });
    // State asserted directly (stdout chatter is not captured).
    var db = try furnace.DB.open(gpa, io, dirname, furnace.Options.default());
    defer db.close();
    var sqldb = furnace.sql_exec.SQL.init(db);
    var rs = try sqldb.query(gpa, "SELECT COUNT(*) FROM t");
    defer rs.deinit();
    try std.testing.expectEqual(@as(usize, 1), rs.rows.len);
    try runQuiet(gpa, io, &.{ "furnacedb", "sql", dirname, "SELECT v FROM t WHERE id = 2;" });
    try std.testing.expectError(error.Usage, runQuiet(gpa, io, &.{ "furnacedb", "sql", dirname }));
}

test "cli usage errors" {
    const gpa = std.testing.allocator;
    const io = std.testing.io;
    try std.testing.expectError(error.Usage, runQuiet(gpa, io, &.{"furnacedb"}));
    try std.testing.expectError(error.Usage, runQuiet(gpa, io, &.{ "furnacedb", "bogus", "d" }));
    try std.testing.expectError(error.Usage, runQuiet(gpa, io, &.{ "furnacedb", "put", "d" }));
    try std.testing.expectError(error.Usage, runQuiet(gpa, io, &.{ "furnacedb", "ingest", "test-cli-002" }));
}

test "cli compact/checkpoint/ingest flow" {
    const gpa = std.testing.allocator;
    const io = std.testing.io;
    const dir = std.Io.Dir.cwd();
    const dirname = "test-cli-003";
    const dst = "test-cli-003-ckpt";
    dir.deleteTree(io, dirname) catch {};
    dir.deleteTree(io, dst) catch {};
    defer dir.deleteTree(io, dirname) catch {};
    defer dir.deleteTree(io, dst) catch {};
    try runQuiet(gpa, io, &.{ "furnacedb", "put", dirname, "a", "1" });
    try runQuiet(gpa, io, &.{ "furnacedb", "put", dirname, "b", "2" });
    try runQuiet(gpa, io, &.{ "furnacedb", "compact", dirname });
    try runQuiet(gpa, io, &.{ "furnacedb", "compact", dirname, "a", "z" });
    try runQuiet(gpa, io, &.{ "furnacedb", "checkpoint", dirname, dst });
    // Checkpoint carries the data.
    try runQuiet(gpa, io, &.{ "furnacedb", "get", dst, "a" });
    // Build an external SST and ingest it through the CLI.
    {
        var db = try furnace.DB.open(gpa, io, dirname, furnace.Options.default());
        defer db.close();
        try db.flush();
    }
    var b = try furnace.sstable.TableBuilder.init(gpa, 256);
    defer b.deinit();
    var ek: std.ArrayList(u8) = .empty;
    defer ek.deinit(gpa);
    try ek.appendSlice(gpa, "ext");
    var tr: [8]u8 = undefined;
    furnace.keys.encodeTrailer(&tr, 1, .set);
    try ek.appendSlice(gpa, &tr);
    try b.add(ek.items, "ernal");
    const bytes = try b.finish();
    defer gpa.free(bytes);
    const ext_path = try std.fmt.allocPrint(gpa, "{s}/external.sst", .{dirname});
    defer gpa.free(ext_path);
    try dir.writeFile(io, .{ .sub_path = ext_path, .data = bytes });
    try runQuiet(gpa, io, &.{ "furnacedb", "ingest", dirname, ext_path });
    try runQuiet(gpa, io, &.{ "furnacedb", "get", dirname, "ext" });
}

test "cli vecbench verb prints recall matrix" {
    const gpa = std.testing.allocator;
    const io = std.testing.io;
    const dir = std.Io.Dir.cwd();
    const dirname = "test-cli-vecbench-001";
    dir.deleteTree(io, dirname) catch {};
    defer dir.deleteTree(io, dirname) catch {};
    // Small deterministic run through the same runQuiet harness.
    try runQuiet(gpa, io, &.{ "furnacedb", "vecbench", dirname, "120" });
    // Index and data survive the run (verb closed loudly). Metrics are
    // per-handle memory state, so this handle cannot see the verb's
    // counters — assert planning + results instead (the verb itself
    // already asserted vec_index_scans >= queries internally).
    var db = try furnace.DB.open(gpa, io, dirname, furnace.Options.default());
    defer db.close();
    var sqldb = furnace.sql_exec.SQL.init(db);
    var ex = try sqldb.query(gpa, "EXPLAIN SELECT id FROM docs ORDER BY l2_distance(emb, '[1, 1, 1, 1, 1, 1, 1, 1]') LIMIT 3;");
    defer ex.deinit();
    try std.testing.expectEqual(@as(usize, 1), ex.rows.len);
    try std.testing.expect(std.mem.startsWith(u8, ex.rows[0][0].text, "Vector IVF"));
    var rs = try sqldb.query(gpa, "SELECT id FROM docs ORDER BY l2_distance(emb, '[1, 1, 1, 1, 1, 1, 1, 1]') LIMIT 3;");
    defer rs.deinit();
    try std.testing.expectEqual(@as(usize, 3), rs.rows.len);
}
