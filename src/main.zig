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
