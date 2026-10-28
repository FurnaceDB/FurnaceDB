//! 可插拔的 merge operator（Pebble Merger 对应物）。
//!
//! 一条 merge chain 是一个 SET base（可能缺失）加上按 newest-first 收集的
//! operands，与 `getChain` 的累积方式一致。`assemble` 将它们按 oldest-first
//! 折叠成可见值，且必须确定性：每个副本在相同输入上运行结果相同。
//!
//! 默认 operator 用逗号追加（`base,m1,m2`）；自定义 operator 通过
//! `Options.merger_name` 接入。Compaction 从不 assemble——operand 原样保留——
//! 因此 operator 变更在读时 retroactively 生效。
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

/// Merge operator：将一条 chain 折叠为可见值（owned，或当 base 与 operands
/// 都为空时为 null）。
pub const Merger = struct {
    /// 稳定的身份名称；经 options/manifest 持久化。
    name: []const u8,
    /// 将一条 chain 折叠为 owned value（空时为 null）。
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

/// 默认逗号追加 operator（`base,m1,m2`，operands oldest-first）。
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

/// 示例/测试 operator：与默认相同但用 `;` 分隔。
pub const semicolon_merger: Merger = .{
    .name = "test.SemicolonAppend",
    .assemble = appendSemicolon,
};

/// 按名称解析 operator。未知名称 fail-open 到默认 operator
/// （即使配置拼写错误也能读旧数据）；希望拼写错误大声失败时使用
/// `tryResolve` + `Options.validate`。单一事实来源：`Options.merger()`
/// 委托到这里，因此新增 operator 只动此文件。
pub fn resolve(name: []const u8) *const Merger {
    return tryResolve(name) orelse &default_merger;
}

/// 严格查找：`name` 不匹配任何已知 operator 时返回 null。
pub fn tryResolve(name: []const u8) ?*const Merger {
    if (std.mem.eql(u8, name, semicolon_merger.name)) return &semicolon_merger;
    if (std.mem.eql(u8, name, default_merger.name)) return &default_merger;
    return null;
}

/// 用默认 operator 组装一个 merge-operator 值。
/// `merges_newest_first` 按 newest-first 排序。返回 owned buffer，
/// 或当既无 base 也无 operands 时返回 null。默认 chain fold 的
/// 规范归属地（存储层直接调用；此前位于 `util.assembleMergeChain`，
/// 迫使底层 util 模块依赖 merge 策略）。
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
    // 为旧数据可读性 fail-open；validate() 是大声失败路径。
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
