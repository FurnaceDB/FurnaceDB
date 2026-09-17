//! Pluggable merge operators (Pebble Merger analogue).
//!
//! A merge chain is one SET base (possibly absent) plus operands collected
//! newest-first, matching how `getChain` accumulates them. `assemble` folds
//! them oldest-first into the visible value and must be deterministic:
//! every replica runs it over identical inputs.
//!
//! The default operator comma-appends (`base,m1,m2`); custom operators plug
//! in through `Options.merger_name`. Compaction never assembles — it keeps
//! operands verbatim — so operator changes apply retroactively on read.

const std = @import("std");

/// Merge operator: folds one chain into the visible value (owned, or null
/// when both base and operands are empty).
pub const Merger = struct {
    name: []const u8,
    assemble: *const fn (
        gpa: std.mem.Allocator,
        base: ?[]const u8,
        merges_newest_first: []const []const u8,
    ) std.mem.Allocator.Error!?[]u8,
};

fn appendComma(
    gpa: std.mem.Allocator,
    base: ?[]const u8,
    merges_newest_first: []const []const u8,
) std.mem.Allocator.Error!?[]u8 {
    if (base) |b| {
        if (merges_newest_first.len == 0) return try gpa.dupe(u8, b);
        var total: usize = b.len;
        for (merges_newest_first) |p| total += 1 + p.len;
        const out = try gpa.alloc(u8, total);
        @memcpy(out[0..b.len], b);
        var off = b.len;
        var i = merges_newest_first.len;
        while (i > 0) {
            i -= 1;
            out[off] = ',';
            off += 1;
            @memcpy(out[off .. off + merges_newest_first[i].len], merges_newest_first[i]);
            off += merges_newest_first[i].len;
        }
        return out;
    }
    if (merges_newest_first.len == 0) return null;
    var total: usize = 0;
    for (merges_newest_first, 0..) |p, idx| {
        total += p.len;
        if (idx + 1 < merges_newest_first.len) total += 1;
    }
    const out = try gpa.alloc(u8, total);
    var off: usize = 0;
    var i = merges_newest_first.len;
    while (i > 0) {
        i -= 1;
        @memcpy(out[off .. off + merges_newest_first[i].len], merges_newest_first[i]);
        off += merges_newest_first[i].len;
        if (i > 0) {
            out[off] = ',';
            off += 1;
        }
    }
    return out;
}

/// Default comma-append operator (`base,m1,m2`, operands oldest-first).
pub const default_merger: Merger = .{
    .name = "furnace.DefaultAppend",
    .assemble = appendComma,
};

fn appendSemicolon(
    gpa: std.mem.Allocator,
    base: ?[]const u8,
    merges_newest_first: []const []const u8,
) std.mem.Allocator.Error!?[]u8 {
    const joined = try appendComma(gpa, base, merges_newest_first);
    const buf = joined orelse return null;
    defer gpa.free(buf);
    for (buf) |*b| {
        if (b.* == ',') b.* = ';';
    }
    return try gpa.dupe(u8, buf);
}

/// Example/test operator: same as default but `;`-separated.
pub const semicolon_merger: Merger = .{
    .name = "test.SemicolonAppend",
    .assemble = appendSemicolon,
};

/// Resolve an operator by name. Unknown names fail open to the default
/// operator (keeps old data readable even with a typo'd config); use
/// `tryResolve` + `Options.validate` when you want typos to fail loudly.
/// Single source of truth: `Options.merger()` delegates here, so adding an
/// operator only touches this file.
pub fn resolve(name: []const u8) *const Merger {
    return tryResolve(name) orelse &default_merger;
}

/// Strict lookup: null when `name` matches no known operator.
pub fn tryResolve(name: []const u8) ?*const Merger {
    if (std.mem.eql(u8, name, semicolon_merger.name)) return &semicolon_merger;
    if (std.mem.eql(u8, name, default_merger.name)) return &default_merger;
    return null;
}

/// Assemble one merge-operator value with the default operator.
/// `merges_newest_first` is ordered newest-first. Returns an owned buffer,
/// or null when there is neither base nor operands. Canonical home of the
/// default-chain fold (storage layers call this directly; it used to live
/// as `util.assembleMergeChain`, which forced the low-level util module to
/// depend on merge policy).
pub fn assembleDefault(
    gpa: std.mem.Allocator,
    base: ?[]const u8,
    merges_newest_first: []const []const u8,
) std.mem.Allocator.Error!?[]u8 {
    return default_merger.assemble(gpa, base, merges_newest_first);
}

test "default merger assembles oldest-first" {
    const gpa = std.testing.allocator;
    try std.testing.expect(try default_merger.assemble(gpa, null, &.{}) == null);
    const solo = (try default_merger.assemble(gpa, "base", &.{})) orelse unreachable;
    defer gpa.free(solo);
    try std.testing.expectEqualStrings("base", solo);
    const full = (try default_merger.assemble(gpa, "base", &.{ "m2", "m1" })) orelse unreachable;
    defer gpa.free(full);
    try std.testing.expectEqualStrings("base,m1,m2", full);
    const partial = (try default_merger.assemble(gpa, null, &.{ "m2", "m1" })) orelse unreachable;
    defer gpa.free(partial);
    try std.testing.expectEqualStrings("m1,m2", partial);
}

test "semicolon merger differs observably" {
    const gpa = std.testing.allocator;
    const got = (try semicolon_merger.assemble(gpa, "b", &.{ "m2", "m1" })) orelse unreachable;
    defer gpa.free(got);
    try std.testing.expectEqualStrings("b;m1;m2", got);
}

test "resolve is the single source of truth" {
    try std.testing.expectEqualStrings("furnace.DefaultAppend", resolve("furnace.DefaultAppend").name);
    try std.testing.expectEqualStrings("test.SemicolonAppend", resolve("test.SemicolonAppend").name);
    // Fail-open for old-data readability; validate() is the loud path.
    try std.testing.expectEqualStrings("furnace.DefaultAppend", resolve("bogus.Unknown").name);
    try std.testing.expect(tryResolve("bogus.Unknown") == null);
    try std.testing.expect(tryResolve("test.SemicolonAppend") == &semicolon_merger);
}

test "assembleDefault folds oldest-first" {
    const gpa = std.testing.allocator;
    try std.testing.expect(try assembleDefault(gpa, null, &.{}) == null);
    const solo = (try assembleDefault(gpa, "base", &.{})) orelse unreachable;
    defer gpa.free(solo);
    try std.testing.expectEqualStrings("base", solo);
    const full = (try assembleDefault(gpa, "base", &.{ "m2", "m1" })) orelse unreachable;
    defer gpa.free(full);
    try std.testing.expectEqualStrings("base,m1,m2", full);
}
