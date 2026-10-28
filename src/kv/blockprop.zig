//! Block properties: per-table collectors + filters.
//! Mirrors Pebble's block-property collector/filter API at the table level.
//! Collectors observe KVs at build time; filters skip whole tables whose
//! properties prove they hold no relevant keys. (Our eager SST reader
//! derives standard properties on demand; custom collectors plug in here.)
//!
//! # 为什么要有表级属性与过滤器
//!
//! 读路径上最浪费的是“打开一个表、扫一遍才发现没有目标键”。如果在
//! build 时收集表的粗粒度属性（键数、字节数、最小/最大 user key），
//! 读时就能用过滤器快速否定整表，避免 I/O 与解压。属性是“表的摘要”，
//! 过滤器是“摘要上的谓词”；两者分离让同一份摘要服务多种查询。
//!
//! # 比喻
//!
//! 像图书馆书脊上的分类标签：不打开书，先看标签决定是否值得取下
//! 来。Collector 是写标签的人，Filter 是按标签挑书的人。
//!
//! # 明确不做
//!
//! - 不是精确索引：属性只支持“可能包含”，不能证明“一定包含”；假
//!   阳性仍要读表。
//! - 不持久化自定义 collector 的二进制格式：本端口的 reader 按需派生
//!   标准属性；自定义 collector 是插件接口，序列化由调用方约定。
//! - 不做跨表聚合：每个 TableProperties 只描述一张表。
//!
//! # 不变量
//!
//! - `Filter.intersects` 是 fail-open：属性缺失 (null smallest/largest)
//!   时返回 true，宁可多读也不漏数据。
//! - `PrefixFilter` 只利用 min/max 范围做保守重叠判断；范围为空时
//!   视为可能匹配。
//! - Collector 回调在 build 时按 K/V 顺序调用，`finish` 产出 owned blob。
//! - 属性中的 `smallest_user`/`largest_user` 借用构建期缓冲，生命周期
//!   由表所有者管理。
//!
//! # 布局 (ASCII)
//!
//!    TableProperties (表摘要)
//!    +------------------+------------------+
//!    | num_entries: usize | 0 默认         |
//!    | data_bytes: u64    | 0 默认         |
//!    | smallest_user: ?[]u8 | null 默认    |
//!    | largest_user: ?[]u8  | null 默认    |
//!    +------------------+------------------+
//!
//!    Collector (vtable 式函数指针)
//!    +----------+------------------------------+
//!    | ctx      | ?*anyopaque                  |
//!    | name_fn  | *const fn() []const u8       |
//!    | add_fn   | *const fn(ctx,key,value) !void|
//!    | finish_fn| *const fn(ctx,out,gpa) !void  |
//!    | reset_fn | ?*const fn(ctx) void         |
//!    +----------+------------------------------+
//!
//!    Filter
//!    +--------------+----------------------------------+
//!    | ctx          | ?*anyopaque                      |
//!    | name_fn      | *const fn() []const u8           |
//!    | intersects_fn| *const fn(ctx,props) bool        |
//!    +--------------+----------------------------------+

const std = @import("std");

/// Aggregate properties of one table used by `Filter` decisions.
pub const TableProperties = struct {
    /// Number of entries in the table.
    num_entries: usize = 0,
    /// User-data bytes in the table.
    data_bytes: u64 = 0,
    /// Smallest user key (borrowed, optional).
    smallest_user: ?[]const u8 = null,
    /// Largest user key (borrowed, optional).
    largest_user: ?[]const u8 = null,
};

pub const CollectorError = std.mem.Allocator.Error;

/// Observes KVs at build time and emits a property blob.
pub const Collector = struct {
    /// Opaque collector state.
    ctx: ?*anyopaque = null,
    /// Collector identity.
    name_fn: *const fn () []const u8,
    /// Observe one KV.
    add_fn: *const fn (ctx: ?*anyopaque, key: []const u8, value: []const u8) CollectorError!void,
    /// Finalize into an owned property blob.
    finish_fn: *const fn (ctx: ?*anyopaque, out: *std.ArrayList(u8), gpa: std.mem.Allocator) CollectorError!void,
    /// Optional reset between tables.
    reset_fn: ?*const fn (ctx: ?*anyopaque) void = null,

    /// Collector identity name.
    pub fn name(self: *const Collector) []const u8 {
        return self.name_fn();
    }
};

/// Property filter: return true if the table MAY contain relevant keys.
pub const Filter = struct {
    /// Opaque filter state.
    ctx: ?*anyopaque = null,
    /// Filter identity.
    name_fn: *const fn () []const u8,
    /// Conservative intersection predicate.
    intersects_fn: *const fn (ctx: ?*anyopaque, props: *const TableProperties) bool,

    /// True when the table may hold relevant keys (fail-open).
    pub fn intersects(self: *const Filter, props: *const TableProperties) bool {
        return self.intersects_fn(self.ctx, props);
    }
};

/// Prefix filter: only tables whose [smallest,largest] overlaps the prefix
/// range can match. Built over TableProperties min/max.
pub const PrefixFilter = struct {
    /// Prefix to test against table key span.
    prefix: []const u8,

    /// Filter matching tables whose key span can contain the prefix.
    pub fn filter(self: *PrefixFilter) Filter {
        return .{
            .ctx = self,
            .name_fn = struct {
                fn f() []const u8 {
                    return "test.PrefixFilter";
                }
            }.f,
            .intersects_fn = struct {
                fn f(ctx: ?*anyopaque, props: *const TableProperties) bool {
                    const pf: *PrefixFilter = @ptrCast(@alignCast(ctx.?));
                    const lo = props.smallest_user orelse return true;
                    const hi = props.largest_user orelse return true;
                    // Overlap [lo,hi] with prefix range [prefix, prefix+0xff..]?
                    // Conservative: table matches if hi >= prefix and lo <= prefix_end.
                    if (std.mem.order(u8, hi, pf.prefix) == .lt) return false;
                    // prefix_end = prefix with last byte incremented (approx upper bound).
                    // If lo > prefix and doesn't start with prefix, it may still be
                    // beyond the prefix range; check startsWith on bounds.
                    if (std.mem.startsWith(u8, lo, pf.prefix)) return true;
                    if (std.mem.startsWith(u8, hi, pf.prefix)) return true;
                    // lo < prefix <= hi (straddles) => may contain.
                    if (std.mem.order(u8, lo, pf.prefix) == .lt) return true;
                    return false;
                }
            }.f,
        };
    }
};

test "prefix filter intersects" {
    var pf = PrefixFilter{ .prefix = "app/" };
    const f = pf.filter();
    var props = TableProperties{ .smallest_user = "app/1", .largest_user = "app/9" };
    try std.testing.expect(f.intersects(&props));
    props = .{ .smallest_user = "zzz", .largest_user = "zzz/9" };
    try std.testing.expect(!f.intersects(&props));
    props = .{};
    try std.testing.expect(f.intersects(&props));
}
