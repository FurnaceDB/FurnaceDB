//! 比较器：可插拔的键排序 + 前缀提取。
//! 对应 Pebble 的 comparer.go（DefaultComparer + 自定义比较器）。
//! zig-modern：函数指针结构体，无全局变量，显式 allocator。
//!
//! # 为什么键顺序要可插拔
//!
//! LSM 的所有结构（memtable、SST、manifest 版本）都依赖“键的全序”。
//! 默认按字节序就能工作，但应用可能希望按前缀/数值/大小写规则排序，
//! 或者把 user key 与 trailer 的比较拆开。把比较器做成函数指针结构，
//! 可以在不改存储代码的情况下切换顺序，同时让不同 DB 实例使用不同
//! 比较器。比较器名会写入 manifest，打开 DB 时校验一致性，避免用
//! 错顺序读出乱序数据。
//!
//! # 比喻
//!
//! 像图书馆的编目规则：书架物理位置由“排序规则”决定，规则换了，
//! 同一本书的摆放位置就全变了。比较器就是那本编目手册；打开旧馆
//! 藏时必须确认手册没换。
//!
//! # 明确不做
//!
//! - 不比较 internal trailer 的语义：`Comparer.compare` 比较的是完整
//!   encoded key（含 trailer）的字节/规则；internal-key 的“user asc,
//!   seq desc” 由 keys 层在 encoded 形式上保证，不交给比较器。
//! - 不做内存分配以外的 I/O：比较器必须纯函数、确定性、无副作用。
//! - 不提供运行时注册表 beyond resolve/tryResolve：新增比较器要改代码
//!   并重新编译，避免动态加载带来的 ABI/安全问题。
//!
//! # 不变量
//!
//! - `compare` 定义全序：自反、反对称、传递；相等键返回 `.eq`。
//! - `split` 返回 user key 与 trailer 的分界（默认整键长度 = 无 trailer
//!   视角）；`prefix` 返回用于 bloom/前缀块的前缀。
//! - `separator`/`successor` 可选；缺省时索引块退化为直接存键。
//! - `name` 是身份标识；`resolve` 对未知名 fail-open 到默认，`tryResolve`
//!   用于严格校验。
//!
//! # Comparer 布局 (ASCII)
//!
//!    Comparer (函数指针结构, 无状态, 可按值复制)
//!    +----------------+----------------------------------+
//!    | name: []const u8 | "leveldb.BytewiseComparator" ... |
//!    | compare        | *const fn(a,b) Order             |
//!    | split          | *const fn(key) usize             |
//!    | prefix         | *const fn(key) []const u8        |
//!    | separator      | ?*const fn(a,b,dst,gpa) !void    |
//!    | successor      | ?*const fn(key,dst,gpa) !void    |
//!    +----------------+----------------------------------+
//!
//!    fixed-N prefix comparer: split/prefix 截断到 N 字节, compare 仍
//!    按字节序, 适合“前 N 字节是分片键”的场景。

const std = @import("std");

/// 可插拔的键排序 + 前缀提取（Pebble Comparer 对应物）。
pub const Comparer = struct {
    /// 稳定的身份名称；持久化到 manifest 用于打开时校验。
    name: []const u8,
    /// 编码键上的全序。
    compare: *const fn (a: []const u8, b: []const u8) std.math.Order,
    /// 编码键内 trailer 边界的索引。
    split: *const fn (key: []const u8) usize,
    /// 用于 bloom filter / 前缀压缩的前缀。
    prefix: *const fn (key: []const u8) []const u8,
    /// 可选的索引分隔符生成器（null => 原样存键）。
    separator: ?*const fn (a: []const u8, b: []const u8, dst: *std.ArrayList(u8), gpa: std.mem.Allocator) std.mem.Allocator.Error!void = null,
    /// 可选的 successor 生成器用于 seek（null => 不支持）。
    successor: ?*const fn (key: []const u8, dst: *std.ArrayList(u8), gpa: std.mem.Allocator) std.mem.Allocator.Error!void = null,

    /// 在此比较器顺序下的相等。
    pub fn equal(self: *const Comparer, a: []const u8, b: []const u8) bool {
        return self.compare(a, b) == .eq;
    }

    /// 在此比较器顺序下的严格小于。
    pub fn less(self: *const Comparer, a: []const u8, b: []const u8) bool {
        return self.compare(a, b) == .lt;
    }
};

fn bytewiseCompare(a: []const u8, b: []const u8) std.math.Order {
    return std.mem.order(u8, a, b);
}

fn fullSplit(key: []const u8) usize {
    return key.len;
}

fn fullPrefix(key: []const u8) []const u8 {
    return key;
}

/// 默认选用的字节序比较器（`comparer_name` 未设置/未知时）。
pub const default_comparer: Comparer = .{
    .name = "leveldb.BytewiseComparator",
    .compare = bytewiseCompare,
    .split = fullSplit,
    .prefix = fullPrefix,
};

/// 固定 N 字节前缀比较器的 split 函数。
pub fn fixedPrefixSplit(comptime n: usize) *const fn ([]const u8) usize {
    const S = struct {
        fn f(key: []const u8) usize {
            return @min(n, key.len);
        }
    };
    return S.f;
}

/// 固定 N 字节前缀比较器的前缀提取器。
pub fn fixedPrefixFn(comptime n: usize) *const fn ([]const u8) []const u8 {
    const S = struct {
        fn f(key: []const u8) []const u8 {
            return key[0..@min(n, key.len)];
        }
    };
    return S.f;
}

/// 示例：4 字节固定前缀比较器。
pub const fixed4_comparer: Comparer = .{
    .name = "test.Fixed4Prefix",
    .compare = bytewiseCompare,
    .split = fixedPrefixSplit(4),
    .prefix = fixedPrefixFn(4),
};

/// 按名称解析比较器。未知名称 fail-open 到默认比较器
/// （与 `merger.resolve` 同策略）；若希望拼写错误大声失败，
/// 使用 `tryResolve` + `Options.validate`。单一事实来源：
/// `Options.comparer()` 委托到这里。
pub fn resolve(name: []const u8) *const Comparer {
    return tryResolve(name) orelse &default_comparer;
}

/// 严格查找：`name` 不匹配任何已知比较器时返回 null。
pub fn tryResolve(name: []const u8) ?*const Comparer {
    if (std.mem.eql(u8, name, fixed4_comparer.name)) return &fixed4_comparer;
    if (std.mem.eql(u8, name, default_comparer.name)) return &default_comparer;
    return null;
}

test "default comparer orders bytewise" {
    try std.testing.expect(default_comparer.compare("a", "b") == .lt);
    try std.testing.expect(default_comparer.compare("b", "a") == .gt);
    try std.testing.expect(default_comparer.compare("a", "a") == .eq);
    try std.testing.expectEqualStrings("leveldb.BytewiseComparator", default_comparer.name);
}

test "fixed prefix comparer" {
    const p = fixed4_comparer.prefix("abcdefgh");
    try std.testing.expectEqualStrings("abcd", p);
    try std.testing.expectEqual(@as(usize, 4), fixed4_comparer.split("abcdefgh"));
    try std.testing.expectEqual(@as(usize, 2), fixed4_comparer.split("ab"));
}
