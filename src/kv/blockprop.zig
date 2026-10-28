//! Block 属性：每表的 collector + filter。
//! 对应 Pebble 的表级 block-property collector/filter API。
//! Collector 在 build 时观察 KV；filter 跳过整表，当其属性证明不含
//! 相关键。（本端口的 eager SST reader 按需派生标准属性；自定义
//! collector 在此接入。）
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

/// 供 `Filter` 决策使用的单表聚合属性。
pub const TableProperties = struct {
    /// 表中的条目数。
    num_entries: usize = 0,
    /// 表中的用户数据字节数。
    data_bytes: u64 = 0,
    /// 最小 user key（借用，可选）。
    smallest_user: ?[]const u8 = null,
    /// 最大 user key（借用，可选）。
    largest_user: ?[]const u8 = null,
};

pub const CollectorError = std.mem.Allocator.Error;

/// 在 build 时观察 KV 并产出属性 blob。
pub const Collector = struct {
    /// 不透明的 collector 状态。
    ctx: ?*anyopaque = null,
    /// Collector 身份。
    name_fn: *const fn () []const u8,
    /// 观察一个 KV。
    add_fn: *const fn (ctx: ?*anyopaque, key: []const u8, value: []const u8) CollectorError!void,
    /// 定稿为拥有所有权的属性 blob。
    finish_fn: *const fn (ctx: ?*anyopaque, out: *std.ArrayList(u8), gpa: std.mem.Allocator) CollectorError!void,
    /// 表间可选重置。
    reset_fn: ?*const fn (ctx: ?*anyopaque) void = null,

    /// Collector 身份名称。
    pub fn name(self: *const Collector) []const u8 {
        return self.name_fn();
    }
};

/// 属性 filter：表可能包含相关键时返回 true。
pub const Filter = struct {
    /// 不透明的 filter 状态。
    ctx: ?*anyopaque = null,
    /// Filter 身份。
    name_fn: *const fn () []const u8,
    /// 保守的相交谓词。
    intersects_fn: *const fn (ctx: ?*anyopaque, props: *const TableProperties) bool,

    /// 表可能持有相关键时为 true（fail-open）。
    pub fn intersects(self: *const Filter, props: *const TableProperties) bool {
        return self.intersects_fn(self.ctx, props);
    }
};

/// 前缀 filter：仅 [smallest,largest] 与前缀范围重叠的表才能匹配。
/// 基于 TableProperties 的 min/max 构建。
pub const PrefixFilter = struct {
    /// 待测的表键跨度前缀。
    prefix: []const u8,

    /// 匹配键跨度可能包含该前缀的表的 filter。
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
                    // [lo,hi] 与前缀范围 [prefix, prefix+0xff..] 重叠？
                    // 保守：表匹配条件为 hi >= prefix 且 lo <= prefix_end。
                    if (std.mem.order(u8, hi, pf.prefix) == .lt) return false;
                    // prefix_end = prefix 最后一个字节递增（近似上界）。
                    // 若 lo > prefix 且不以 prefix 开头，它仍可能
                    // 超出前缀范围；按边界检查 startsWith。
                    if (std.mem.startsWith(u8, lo, pf.prefix)) return true;
                    if (std.mem.startsWith(u8, hi, pf.prefix)) return true;
                    // lo < prefix <= hi（跨接）=> 可能包含。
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
