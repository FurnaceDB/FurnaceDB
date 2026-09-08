//! pebble-zig CLI: subset of `pebble tool db`.
//! Usage:
//!   pebble-zig put <dir> <key> <value>
//!   pebble-zig get <dir> <key>
//!   pebble-zig delete <dir> <key>
//!   pebble-zig scan <dir> [prefix]
//!   pebble-zig bench <dir> [n]
//!   pebble-zig check <dir>
//! zig-modern Juicy Main (std.process.Init).

const std = @import("std");
const pebble = @import("pebble");

const Command = enum { put, get, delete, scan, bench, check };

fn parseCommand(s: []const u8) ?Command {
    return std.meta.stringToEnum(Command, s);
}

fn usageAndExit(io: std.Io) noreturn {
    std.Io.File.stderr().writeStreamingAll(io,
        \\usage:
        \\  pebble-zig put <dir> <key> <value>
        \\  pebble-zig get <dir> <key>
        \\  pebble-zig delete <dir> <key>
        \\  pebble-zig scan <dir> [prefix]
        \\  pebble-zig bench <dir> [n]
        \\  pebble-zig check <dir>
        \\
    ) catch {};
    std.process.exit(2);
}

pub fn main(init: std.process.Init) !void {
    const gpa = init.gpa;
    const io = init.io;
    const arena = init.arena.allocator();
    const args = try init.minimal.args.toSlice(arena);
    if (args.len < 3) usageAndExit(io);

    const cmd = parseCommand(args[1]) orelse usageAndExit(io);
    const dir = args[2];

    switch (cmd) {
        .put => {
            if (args.len != 5) usageAndExit(io);
            var db = try pebble.DB.open(gpa, io, dir, pebble.Options.default());
            defer db.close();
            try db.set(args[3], args[4]);
            try std.Io.File.stdout().writeStreamingAll(io, "ok\n");
        },
        .get => {
            if (args.len != 4) usageAndExit(io);
            var db = try pebble.DB.open(gpa, io, dir, pebble.Options.default());
            defer db.close();
            if (try db.get(args[3])) |v| {
                defer gpa.free(v);
                try std.Io.File.stdout().writeStreamingAll(io, v);
                try std.Io.File.stdout().writeStreamingAll(io, "\n");
            } else {
                try std.Io.File.stdout().writeStreamingAll(io, "not found\n");
                std.process.exit(1);
            }
        },
        .delete => {
            if (args.len != 4) usageAndExit(io);
            var db = try pebble.DB.open(gpa, io, dir, pebble.Options.default());
            defer db.close();
            try db.delete(args[3]);
            try std.Io.File.stdout().writeStreamingAll(io, "ok\n");
        },
        .scan => {
            const prefix: ?[]const u8 = if (args.len >= 4) args[3] else null;
            var db = try pebble.DB.open(gpa, io, dir, pebble.Options.default());
            defer db.close();
            var it = try db.newIter(.{ .prefix = prefix });
            defer it.deinit();
            it.seekToFirst();
            var n: usize = 0;
            var wbuf: [4096]u8 = undefined;
            var w = std.Io.File.stdout().writer(io, &wbuf);
            while (it.valid()) : (it.next()) {
                try w.interface.print("{s}\t{s}\n", .{ it.key(), it.value() });
                n += 1;
            }
            try w.interface.flush();
            std.log.info("scanned {d} keys", .{n});
        },
        .bench => {
            const n: usize = if (args.len >= 4) try std.fmt.parseInt(usize, args[3], 10) else 10000;
            var db = try pebble.DB.open(gpa, io, dir, pebble.Options.default());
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
            var wbuf2: [4096]u8 = undefined;
            var w = std.Io.File.stdout().writer(io, &wbuf2);
            const nn: i96 = @intCast(@max(n, 1));
            try w.interface.print("writes: {d} ops in {d}ns ({d}ns/op)\nreads: {d} ops in {d}ns ({d}ns/op)\n", .{
                n, write_ns, @divTrunc(write_ns, nn),
                n, read_ns,  @divTrunc(read_ns, nn),
            });
            try w.interface.flush();
        },
        .check => {
            var db = try pebble.DB.open(gpa, io, dir, pebble.Options.default());
            defer db.close();
            const m = db.getMetrics();
            var it = try db.newIter(.{});
            defer it.deinit();
            it.seekToFirst();
            var n: usize = 0;
            while (it.valid()) : (it.next()) n += 1;
            var wbuf3: [4096]u8 = undefined;
            var w = std.Io.File.stdout().writer(io, &wbuf3);
            try w.interface.print("keys: {d}\nsst_files: {d}\nflushes: {d}\ncompactions: {d}\nformat: {s}\n", .{
                n, m.live_sst_files, m.flushes, m.compactions, db.formatMajorVersion().name(),
            });
            try w.interface.flush();
        },
    }
}
