//! VFS: virtual filesystem abstraction over zig-modern std.Io.
//! Mirrors Pebble's vfs package (FS interface, DiskFS + MemFS).
//! DiskVFS delegates to std.Io.Dir.cwd(); MemFS is an in-memory map
//! for hermetic tests. Both share the same interface via tagged union.

const std = @import("std");

pub const VfsKind = enum { disk, mem };

/// In-memory filesystem for hermetic tests.
pub const MemFS = struct {
    allocator: std.mem.Allocator,
    files: std.StringHashMapUnmanaged([]u8),
    dirs: std.StringHashMapUnmanaged(void),

    /// Empty in-memory filesystem.
    pub fn init(allocator: std.mem.Allocator) MemFS {
        return .{ .allocator = allocator, .files = .empty, .dirs = .empty };
    }

    pub fn deinit(self: *MemFS) void {
        var it = self.files.iterator();
        while (it.next()) |kv| {
            self.allocator.free(kv.key_ptr.*);
            self.allocator.free(kv.value_ptr.*);
        }
        self.files.deinit(self.allocator);
        var dit = self.dirs.iterator();
        while (dit.next()) |kv| self.allocator.free(kv.key_ptr.*);
        self.dirs.deinit(self.allocator);
    }

    /// Record a directory (parents implied).
    pub fn mkdirAll(self: *MemFS, path: []const u8) !void {
        if (self.dirs.contains(path)) return;
        const kd = try self.allocator.dupe(u8, path);
        try self.dirs.put(self.allocator, kd, {});
    }

    /// Create or replace a file's contents.
    pub fn writeFile(self: *MemFS, path: []const u8, data: []const u8) !void {
        if (self.files.getPtr(path)) |slot| {
            const nd = try self.allocator.dupe(u8, data);
            self.allocator.free(slot.*);
            slot.* = nd;
            return;
        }
        const kd = try self.allocator.dupe(u8, path);
        errdefer self.allocator.free(kd);
        const vd = try self.allocator.dupe(u8, data);
        errdefer self.allocator.free(vd);
        try self.files.put(self.allocator, kd, vd);
    }

    /// Owned copy of a file's contents.
    pub fn readFile(self: *MemFS, path: []const u8) ![]u8 {
        const v = self.files.get(path) orelse return error.FileNotFound;
        return self.allocator.dupe(u8, v);
    }

    /// Remove one file.
    pub fn deleteFile(self: *MemFS, path: []const u8) !void {
        const kv = self.files.fetchRemove(path) orelse return error.FileNotFound;
        self.allocator.free(kv.key);
        self.allocator.free(kv.value);
    }

    /// True iff a file exists at `path`.
    pub fn exists(self: *MemFS, path: []const u8) bool {
        return self.files.contains(path);
    }
};

/// Unified VFS handle. Disk operations need an Io; mem operations don't.
pub const VFS = struct {
    kind: VfsKind,
    io: std.Io = undefined,
    mem_fs: *MemFS = undefined,

    /// VFS backed by the real filesystem via `io`.
    pub fn disk(io: std.Io) VFS {
        return .{ .kind = .disk, .io = io };
    }

    /// VFS backed by an in-memory filesystem.
    pub fn initMem(fs: *MemFS) VFS {
        return .{ .kind = .mem, .mem_fs = fs };
    }

    /// Create a directory hierarchy (existing paths are fine).
    pub fn mkdirAll(self: *VFS, path: []const u8) !void {
        switch (self.kind) {
            .disk => std.Io.Dir.cwd().createDirPath(self.io, path) catch |err| switch (err) {
                error.PathAlreadyExists => {},
                else => |e| return e,
            },
            .mem => return self.mem_fs.mkdirAll(path),
        }
    }

    /// Create or replace a file's contents.
    pub fn writeFile(self: *VFS, path: []const u8, data: []const u8) !void {
        switch (self.kind) {
            .disk => return std.Io.Dir.cwd().writeFile(self.io, .{ .sub_path = path, .data = data }),
            .mem => return self.mem_fs.writeFile(path, data),
        }
    }

    /// Owned copy of a file's contents (always allocated with `allocator`,
    /// even for the mem backend, so the caller frees with the same one).
    pub fn readFile(self: *VFS, allocator: std.mem.Allocator, path: []const u8) ![]u8 {
        switch (self.kind) {
            .disk => return std.Io.Dir.cwd().readFileAlloc(self.io, path, allocator, .unlimited),
            .mem => {
                const v = try self.mem_fs.readFile(path);
                defer self.mem_fs.allocator.free(v);
                return try allocator.dupe(u8, v);
            },
        }
    }

    /// Remove one file.
    pub fn deleteFile(self: *VFS, path: []const u8) !void {
        switch (self.kind) {
            .disk => return std.Io.Dir.cwd().deleteFile(self.io, path),
            .mem => return self.mem_fs.deleteFile(path),
        }
    }

    /// Recursively remove everything under `path`.
    pub fn deleteTree(self: *VFS, path: []const u8) !void {
        switch (self.kind) {
            .disk => return std.Io.Dir.cwd().deleteTree(self.io, path),
            .mem => {
                // remove the exact path plus everything strictly under
                // `path + "/"` (a bare prefix would also match "db2/...").
                var to_del: std.ArrayList([]const u8) = .empty;
                defer to_del.deinit(self.mem_fs.allocator);
                var it = self.mem_fs.files.iterator();
                while (it.next()) |kv| {
                    const k = kv.key_ptr.*;
                    const exact = std.mem.eql(u8, k, path);
                    const under = k.len > path.len and std.mem.startsWith(u8, k, path) and k[path.len] == '/';
                    if (exact or under) try to_del.append(self.mem_fs.allocator, k);
                }
                for (to_del.items) |k| {
                    const kd = try self.mem_fs.allocator.dupe(u8, k);
                    defer self.mem_fs.allocator.free(kd);
                    self.deleteFile(kd) catch {};
                }
                var dit = self.mem_fs.dirs.iterator();
                var ddel: std.ArrayList([]const u8) = .empty;
                defer ddel.deinit(self.mem_fs.allocator);
                while (dit.next()) |kv| {
                    const k = kv.key_ptr.*;
                    const exact = std.mem.eql(u8, k, path);
                    const under = k.len > path.len and std.mem.startsWith(u8, k, path) and k[path.len] == '/';
                    if (exact or under) try ddel.append(self.mem_fs.allocator, k);
                }
                for (ddel.items) |k| {
                    if (self.mem_fs.dirs.fetchRemove(k)) |kv| self.mem_fs.allocator.free(kv.key);
                }
                return;
            },
        }
    }
};

test "memfs roundtrip" {
    const gpa = std.testing.allocator;
    var m = MemFS.init(gpa);
    defer m.deinit();
    try m.mkdirAll("db");
    try m.writeFile("db/a", "hello");
    const d = try m.readFile("db/a");
    defer gpa.free(d);
    try std.testing.expectEqualStrings("hello", d);
    try m.deleteFile("db/a");
    try std.testing.expectError(error.FileNotFound, m.readFile("db/a"));
}

test "vfs mem read returns owned copy" {
    const gpa = std.testing.allocator;
    var m = MemFS.init(gpa);
    defer m.deinit();
    var v = VFS.initMem(&m);
    try v.writeFile("f", "data");
    const d = try v.readFile(gpa, "f");
    defer gpa.free(d);
    // Mutating the copy must not affect the stored file.
    d[0] = 'X';
    const again = try m.readFile("f");
    defer gpa.free(again);
    try std.testing.expectEqualStrings("data", again);
}

test "vfs mem deleteTree respects boundaries" {
    const gpa = std.testing.allocator;
    var m = MemFS.init(gpa);
    defer m.deinit();
    var v = VFS.initMem(&m);
    try v.writeFile("db/a", "1");
    try v.writeFile("db2/b", "2");
    try v.deleteTree("db");
    try std.testing.expectError(error.FileNotFound, m.readFile("db/a"));
    const kept = try m.readFile("db2/b");
    defer gpa.free(kept);
    try std.testing.expectEqualStrings("2", kept);
}

test "vfs mem roundtrip" {
    const gpa = std.testing.allocator;
    var m = MemFS.init(gpa);
    defer m.deinit();
    var v = VFS.initMem(&m);
    try v.mkdirAll("x");
    try v.writeFile("x/f", "data");
    const d = try v.readFile(gpa, "x/f");
    defer gpa.free(d);
    try std.testing.expectEqualStrings("data", d);
}
