//! Block properties: per-table collectors + filters.
//! Mirrors Pebble's block-property collector/filter API at the table level.
//! Collectors observe KVs at build time; filters skip whole tables whose
//! properties prove they hold no relevant keys. (Our eager SST reader
//! derives standard properties on demand; custom collectors plug in here.)

const std = @import("std");

/// Aggregate properties of one table used by `Filter` decisions.
pub const TableProperties = struct {
    num_entries: usize = 0,
    data_bytes: u64 = 0,
    smallest_user: ?[]const u8 = null,
    largest_user: ?[]const u8 = null,
};

pub const CollectorError = std.mem.Allocator.Error;

/// Observes KVs at build time and emits a property blob.
pub const Collector = struct {
    ctx: ?*anyopaque = null,
    name_fn: *const fn () []const u8,
    add_fn: *const fn (ctx: ?*anyopaque, key: []const u8, value: []const u8) CollectorError!void,
    finish_fn: *const fn (ctx: ?*anyopaque, out: *std.ArrayList(u8), gpa: std.mem.Allocator) CollectorError!void,
    reset_fn: ?*const fn (ctx: ?*anyopaque) void = null,

    pub fn name(self: *const Collector) []const u8 {
        return self.name_fn();
    }
};

/// Property filter: return true if the table MAY contain relevant keys.
pub const Filter = struct {
    ctx: ?*anyopaque = null,
    name_fn: *const fn () []const u8,
    intersects_fn: *const fn (ctx: ?*anyopaque, props: *const TableProperties) bool,

    /// True when the table may hold relevant keys (fail-open).
    pub fn intersects(self: *const Filter, props: *const TableProperties) bool {
        return self.intersects_fn(self.ctx, props);
    }
};

/// Prefix filter: only tables whose [smallest,largest] overlaps the prefix
/// range can match. Built over TableProperties min/max.
pub const PrefixFilter = struct {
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
