//! Events: listener callbacks for flush, compaction, WAL and manifest.
//! Mirrors Pebble's event.go. Logging goes through `std.log`; the default
//! listener (`.noop`) ignores everything.
//!
//! # 为什么要有事件监听器
//!
//! 存储引擎内部会发生 flush、compaction、WAL 轮转、manifest 创建等
//! “后台副作用”，但引擎本身不应该知道这些事件要被谁消费（日志、
//! 指标、测试断言、运维告警）。把它们抽象成一组可选回调，让调用方
//! 按需挂接，引擎只在关键点“发射”事件，保持核心路径与观测解耦。
//!
//! # 比喻
//!
//! 像工厂流水线上的“指示灯”：机器只负责亮灯，灯亮了谁在看、记不
//! 记录、要不要停机都由外部决定。默认 `.noop` 就是所有灯都不接线，
//! 零开销。
//!
//! # 明确不做
//!
//! - 不是异步消息队列：回调在触发线程同步执行，不能阻塞或重入
//!   引擎（回调里再调 DB 可能死锁）。
//! - 不保证顺序/持久化：没有缓冲、没有重放，进程崩溃后事件丢失。
//! - 不是指标系统：只给“发生了什么”的事实，计数/聚合由监听方做。
//! - 不覆盖读路径：只报告写/后台任务，Get/迭代不发事件。
//!
//! # 不变量
//!
//! - 所有回调字段默认 `null`；`.noop` 是全 null 的单例。
//! - 回调函数指针不可变（`*const fn`），监听器可按值复制。
//! - `flushBegin`/`flushEnd` 等发射函数对 null 回调直接返回，无分配。
//! - 事件结构体只借出已存在的数据（file_num、字节数），不转移所有权。
//!
//! # EventListener 内存布局 (ASCII)
//!
//!    EventListener (值类型, 可按值复制)
//!    +------------------+------------------+
//!    | on_flush_begin   | ?*const fn(...)  |  null => 不触发
//!    | on_flush_end     | ?*const fn(...)  |
//!    | on_compaction_begin | ?*const fn(...) |
//!    | on_compaction_end   | ?*const fn(...) |
//!    | on_wal_created   | ?*const fn(...)  |
//!    | on_manifest_created | ?*const fn(u64) |
//!    +------------------+------------------+
//!
//!    FlushInfo / CompactionInfo / WalInfo 是纯数据参数，由发射方在
//!    栈上构造并以 `*const` 借给回调。

const std = @import("std");

/// Arguments for flush begin/end listener callbacks.
pub const FlushInfo = struct {
    /// SSTable file number being flushed.
    file_num: u64,
    /// Number of entries flushed.
    num_entries: usize,
    /// Approximate output size in bytes.
    size_bytes: usize,
};

/// Arguments for compaction begin/end listener callbacks.
pub const CompactionInfo = struct {
    /// Source level.
    level_from: usize,
    /// Destination level.
    level_to: usize,
    /// Number of input files.
    num_inputs: usize,
    /// Number of output files.
    num_outputs: usize,
    /// Total input bytes.
    input_bytes: u64,
    /// Total output bytes.
    output_bytes: u64,
};

/// Arguments for the WAL-created listener callback.
pub const WalInfo = struct {
    /// WAL file number.
    file_num: u64,
    /// Bytes written/rotated.
    bytes: usize,
};

/// Callback bundle for flush/compaction/WAL/manifest events; `.noop` ignores all.
pub const EventListener = struct {
    /// Called before a flush starts.
    on_flush_begin: ?*const fn (info: *const FlushInfo) void = null,
    /// Called after a flush completes.
    on_flush_end: ?*const fn (info: *const FlushInfo) void = null,
    /// Called before a compaction starts.
    on_compaction_begin: ?*const fn (info: *const CompactionInfo) void = null,
    /// Called after a compaction completes.
    on_compaction_end: ?*const fn (info: *const CompactionInfo) void = null,
    /// Called when a new WAL is created.
    on_wal_created: ?*const fn (info: *const WalInfo) void = null,
    /// Called when a new manifest is created.
    on_manifest_created: ?*const fn (next_file: u64) void = null,

    /// All callbacks null: ignores every event with zero overhead.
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
