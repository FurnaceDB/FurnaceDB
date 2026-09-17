//! Events: listener callbacks for flush, compaction, WAL and manifest.
//! Mirrors Pebble's event.go. Logging goes through `std.log`; the default
//! listener (`.noop`) ignores everything.

const std = @import("std");

/// Arguments for flush begin/end listener callbacks.
pub const FlushInfo = struct {
    file_num: u64,
    num_entries: usize,
    size_bytes: usize,
};

/// Arguments for compaction begin/end listener callbacks.
pub const CompactionInfo = struct {
    level_from: usize,
    level_to: usize,
    num_inputs: usize,
    num_outputs: usize,
    input_bytes: u64,
    output_bytes: u64,
};

/// Arguments for the WAL-created listener callback.
pub const WalInfo = struct {
    file_num: u64,
    bytes: usize,
};

/// Callback bundle for flush/compaction/WAL/manifest events; `.noop` ignores all.
pub const EventListener = struct {
    on_flush_begin: ?*const fn (info: *const FlushInfo) void = null,
    on_flush_end: ?*const fn (info: *const FlushInfo) void = null,
    on_compaction_begin: ?*const fn (info: *const CompactionInfo) void = null,
    on_compaction_end: ?*const fn (info: *const CompactionInfo) void = null,
    on_wal_created: ?*const fn (info: *const WalInfo) void = null,
    on_manifest_created: ?*const fn (next_file: u64) void = null,

    pub const noop: EventListener = .{};

    /// Fire the flush-begin hook, if set.
    pub fn flushBegin(self: *const EventListener, info: *const FlushInfo) void {
        if (self.on_flush_begin) |f| f(info);
    }
    /// Fire the flush-end hook, if set.
    pub fn flushEnd(self: *const EventListener, info: *const FlushInfo) void {
        if (self.on_flush_end) |f| f(info);
    }
    /// Fire the compaction-begin hook, if set.
    pub fn compactionBegin(self: *const EventListener, info: *const CompactionInfo) void {
        if (self.on_compaction_begin) |f| f(info);
    }
    /// Fire the compaction-end hook, if set.
    pub fn compactionEnd(self: *const EventListener, info: *const CompactionInfo) void {
        if (self.on_compaction_end) |f| f(info);
    }
};

test "noop listener does not crash" {
    const l = EventListener.noop;
    l.flushBegin(&.{ .file_num = 1, .num_entries = 2, .size_bytes = 3 });
    l.flushEnd(&.{ .file_num = 1, .num_entries = 2, .size_bytes = 3 });
    l.compactionBegin(&.{ .level_from = 0, .level_to = 1, .num_inputs = 1, .num_outputs = 1, .input_bytes = 10, .output_bytes = 9 });
    l.compactionEnd(&.{ .level_from = 0, .level_to = 1, .num_inputs = 1, .num_outputs = 1, .input_bytes = 10, .output_bytes = 9 });
    try std.testing.expect(true);
}

test "callback fires" {
    const S = struct {
        var count: usize = 0;
        fn onFlush(info: *const FlushInfo) void {
            _ = info;
            count += 1;
        }
    };
    S.count = 0;
    const l = EventListener{ .on_flush_end = S.onFlush };
    l.flushEnd(&.{ .file_num = 1, .num_entries = 1, .size_bytes = 1 });
    try std.testing.expectEqual(@as(usize, 1), S.count);
}
