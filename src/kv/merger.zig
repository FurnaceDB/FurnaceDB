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
//!
//! # 为什么 merge 要与 compaction 解耦
//!
//! merge 是“读时语义”：把 base + 一组 MERGE operand 折叠成可见值。
//! 如果 compaction 在写 SST 时就折叠，那么换 operator 或修 bug 后，
//! 旧数据永远按旧语义固化，无法回溯。保持 operand 原样落盘，读时再
//! assemble，让 operator 升级/修正 retroactively 生效；compaction 只做
//! 物理整理，不改变逻辑。
//!
//! # 比喻
//!
//! 像草稿纸：每次追加都只记“在 base 上再加一条”，真正“合并成
//! 最终稿”只在有人读时进行。整理档案（compaction）只把草稿按顺序
//! 重新装订，不替你做算术，所以公式变了也能重算。
//!
//! # 明确不做
//!
//! - 不在 compaction 中 assemble：operand 原样保留。
//! - 不保证并发 operator 注册：resolve 表是编译期固定的，运行时不可
//!   注册新 operator。
//! - 不做增量/流式 assemble：每次读整链重算；链长受 memtable/SST 限制。
//! - 不处理 tombstone 语义：shadowing 由 skiplist/iterator 层决定。
//!
//! # 不变量
//!
//! - operand 输入顺序 newest-first；assemble 输出 oldest-first 折叠。
//! - assemble 必须确定性：相同输入在任何副本上产生相同输出。
//! - 无 base 且无 operand => null；无 operand 但有 base => base 副本。
//! - `resolve` 对未知名 fail-open 到 default，保证旧数据可读；
//!   `tryResolve` 用于严格校验。
//! - operator 名写入 manifest/选项，打开时校验。
//!
//! # Merge chain 布局 (ASCII)
//!
//!    MemTable/SST 中按 internal-key 顺序 (seq desc) 存储:
//!    +--------+--------+--------+--------+
//!    | MERGE  | MERGE  | SET    | (older)|
//!    | seq=3  | seq=2  | seq=1  |        |
//!    +--------+--------+--------+--------+
//!    getChain 收集: operands newest-first = [m(seq3), m(seq2)],
//!                  base = SET(seq1) value
//!
//!    assemble(base, [m2, m1])  (m2 newest)
//!      => "base,m1,m2"  (operands oldest-first)
//!
//!    Merger 结构
//!    +------+----------------------------------+
//!    | name | []const u8 (身份, 持久化)        |
//!    | assemble | *const fn(gpa, base, ops) !?[]u8 |
//!    +------+----------------------------------+

const std = @import("std");

/// Merge operator: folds one chain into the visible value (owned, or null
/// when both base and operands are empty).
pub const Merger = struct {
    /// Stable identity name; persisted via options/manifest.
    name: []const u8,
    /// Fold one chain into an owned value (or null when empty).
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
