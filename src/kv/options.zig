//! Database configuration and observability types (Pebble options.go analogue).
//! 比喻：Options 是装修图纸——开工前定好,施工中别改。
//! Leaf types only: nothing here imports the DB, so `db.zig` and consumers
//! can share them without cycles. Extend by adding fields with defaults.
//!
//! # 为什么把全部可调参数收成纯数据结构
//!
//! 配置是“纯数据”,与 DB 解耦:DB 与消费者共享同一份类型,避免循环
//! 依赖;单测可以构造最小 Options 而不必拉起整个 DB。默认值与 Pebble
//! 对齐,这些数字是折中,不是拍脑袋:
//!   - 4 MiB memtable: 写放大与刷盘频率的平衡;
//!   - 1000 open files: 常见 ulimit 之下留出余量;
//!   - 8 MiB block cache: 嵌入式默认, 能覆盖热数据;
//!   - 4 KiB block / 16 restart: 块内压缩率与随机读的经典平衡;
//!   - 2 MiB SSTable: 压缩输出不会太大, 便于并行/分层。
//!
//! # 拧错后果 (字段契约)
//!
//!   - comparator_name 必须与建库时一致: 一旦建库不可更换, Open 时会
//!     用 MANIFEST 记录的名字校验。运行中更换会导致 SSTable 与 memtable
//!     排序不一致,读到乱序/丢键,旧库也无法打开。
//!   - create_if_missing / error_if_exists 同为 true 时 Open 失败; 在已
//!     有库上打开不会覆盖数据。
//!   - paranoid_checks: 生产关掉时,磁盘比特翻转可能读到脏数据;打开则
//!     每次读多一次 CRC,吞吐下降。
//!   - memtable_size_bytes 是“近似值”: MemTable 只统计 Arena,不含跳表
//!     结点开销。拧太小 compaction 频繁、写放大上升;拧太大刷盘前崩溃
//!     丢失更多、内存峰值更高。
//!   - max open files: 表缓存会预留 10 个名额给日志/MANIFEST 等,实际
//!     缓存上限是它减 10。拧太小频繁 open/close,吞吐下降;拧太大可能
//!     撞 ulimit,打开失败。
//!   - block_size: 拧小索引膨胀、随机读次数上升;拧大一次读入过多,
//!     内存与 IO 浪费。
//!   - block_restart_interval: 拧大前缀压缩率上升但 Seek 二分更慢;拧小
//!     Seek 快但块体积膨胀。
//!   - target_file_size: 拧大 compaction 峰值与单文件恢复时间上升;拧小
//!     文件数爆炸,先耗尽打开文件数。
//!   - compression: 默认 None;拧成 Snappy 降 IO 但升 CPU,在 CPU 受限
//!     场景反而变慢。
//!   - disable_wal: 跳过 WAL 写入 (memtable 仍更新)。崩溃恢复丢失未
//!     flush 数据;已 flush 的 SST 不受影响。
//!   - read_only: 打开后拒绝所有写入 (error.ReadOnly); WAL replay 仍运行,
//!     读看到一致视图。
//!   - snapshot 不 Release 会导致版本与内存无法回收,库膨胀。
//!
//! # 为什么提供 default() / forTests()
//!
//! Go 用显式函数表达 C++ 构造器的默认值,因此零值不可直接用。
//! forTests() 缩小阈值,让测试快速且确定性。validate() 在 Open 前运行,
//! 把“拼错名字/非法尺寸”变成显式错误,而不是静默退化到默认。

const std = @import("std");
const keys = @import("keys.zig");
const manifest = @import("manifest.zig");
const comparer_mod = @import("comparer.zig");
const compression_mod = @import("compression.zig");
const events_mod = @import("events.zig");
const merger_mod = @import("merger.zig");
const backend_mod = @import("backend.zig");

/// Re-exported from the leaf `backend.zig` so existing
/// `Options.memtable_backend` / `MemtableBackend` uses keep compiling while
/// storage code (`memtable.zig`) depends only on the leaf.
pub const MemtableBackend = backend_mod.MemtableBackend;

/// Per-write durability options (Pebble WriteOptions analogue).
pub const WriteOptions = struct {
    sync: bool = true,
};

/// Half-open key span [start, end) for excise operations.
pub const ExciseSpan = struct {
    start: []const u8,
    end: []const u8,
};

/// Compaction strategy selector.
pub const CompactionStyle = enum {
    leveled,
    universal,
    fifo,
};

/// Narrow configuration views. `Options` stays the single construction
/// site (all existing field accesses keep working), but subsystem code
/// should accept only the view it needs — a compaction change then cannot
/// accidentally depend on WAL settings, and unit tests build tiny views
/// instead of a whole `Options`.
pub const MemtableOptions = struct {
    backend: MemtableBackend = .skiplist,
    size_bytes: usize = 4 * 1024 * 1024,
};

pub const CompactionOptions = struct {
    style: CompactionStyle = .leveled,
    l0_compaction_threshold: usize = 4,
    l0_stop_writes_threshold: usize = 12,
    target_file_size: usize = 2 * 1024 * 1024,
    subcompaction_concurrency: usize = 1,
    fifo_max_files: usize = 8,
    fifo_max_bytes: u64 = 64 * 1024 * 1024,
};

pub const BlobOptions = struct {
    threshold_bytes: usize = 0, // 0 = disabled
    compression: compression_mod.Compression = .none,
};

pub const WalOptions = struct {
    disabled: bool = false,
    dir: ?[]const u8 = null,
};

pub const CacheOptions = struct {
    block_cache_capacity: usize = 8 * 1024 * 1024,
    file_cache_capacity: usize = 32,
};

/// Database configuration. `default()` suits production-ish use,
/// `forTests()` shrinks thresholds for fast deterministic tests.
pub const Options = struct {
    memtable_size_bytes: usize = 4 * 1024 * 1024,
    block_size: usize = 4096,
    l0_compaction_threshold: usize = 4,
    l0_stop_writes_threshold: usize = 12,
    target_file_size: usize = 2 * 1024 * 1024,
    create_if_missing: bool = true,
    error_if_exists: bool = false,
    paranoid_checks: bool = true,
    block_cache_capacity: usize = 8 * 1024 * 1024,
    file_cache_capacity: usize = 32,
    format_major_version: manifest.FormatMajorVersion = .flushable_ingest,
    comparer_name: []const u8 = "leveldb.BytewiseComparator",
    merger_name: []const u8 = "furnace.DefaultAppend",
    compression: compression_mod.Compression = .none,
    listener: events_mod.EventListener = .noop,
    compaction_style: CompactionStyle = .leveled,
    /// Which ordered index backs MemTables (see MemtableBackend).
    memtable_backend: MemtableBackend = .skiplist,
    fifo_max_files: usize = 8,
    fifo_max_bytes: u64 = 64 * 1024 * 1024,
    /// Skip WAL writes entirely (memtable still updated). Crash recovery of
    /// unflushed data is lost; flushed SSTs are unaffected.
    disable_wal: bool = false,
    /// Optional separate directory for WAL files (created if missing).
    /// Manifest/SSTs stay in the main directory.
    wal_dir: ?[]const u8 = null,
    /// Open without creating and reject all mutations with error.ReadOnly.
    /// WAL replay still runs so reads see a consistent view.
    read_only: bool = false,
    /// >1 partitions compaction output by key range and builds chunks
    /// concurrently on Io workers (deterministic: publish stays ordered).
    subcompaction_concurrency: usize = 1,
    blob_threshold_bytes: usize = 0, // 0 = disabled; else values >= threshold go to blob files
    blob_compression: compression_mod.Compression = .none,
    /// zstd level for SST blocks + blob values (clamped to [1, 22] at encode).
    zstd_level: i32 = 3,

    /// Production-ish defaults.
    pub fn default() Options {
        return .{};
    }

    /// Small thresholds for fast deterministic tests.
    pub fn forTests() Options {
        return .{
            .memtable_size_bytes = 32 * 1024,
            .block_size = 1024,
            .l0_compaction_threshold = 4,
            .target_file_size = 16 * 1024,
        };
    }

    /// Active comparer selected by `comparer_name` (see `comparer.resolve`).
    pub fn comparer(self: *const Options) *const comparer_mod.Comparer {
        return comparer_mod.resolve(self.comparer_name);
    }

    /// Active merge operator selected by `merger_name` (see `merger.resolve`).
    pub fn merger(self: *const Options) *const merger_mod.Merger {
        return merger_mod.resolve(self.merger_name);
    }

    /// Project the memtable view of this config.
    pub fn memtableOptions(self: *const Options) MemtableOptions {
        return .{ .backend = self.memtable_backend, .size_bytes = self.memtable_size_bytes };
    }

    /// Project the compaction view of this config.
    pub fn compactionOptions(self: *const Options) CompactionOptions {
        return .{
            .style = self.compaction_style,
            .l0_compaction_threshold = self.l0_compaction_threshold,
            .l0_stop_writes_threshold = self.l0_stop_writes_threshold,
            .target_file_size = self.target_file_size,
            .subcompaction_concurrency = self.subcompaction_concurrency,
            .fifo_max_files = self.fifo_max_files,
            .fifo_max_bytes = self.fifo_max_bytes,
        };
    }

    /// Project the blob-value view of this config.
    pub fn blobOptions(self: *const Options) BlobOptions {
        return .{ .threshold_bytes = self.blob_threshold_bytes, .compression = self.blob_compression };
    }

    /// Project the WAL view of this config.
    pub fn walOptions(self: *const Options) WalOptions {
        return .{ .disabled = self.disable_wal, .dir = self.wal_dir };
    }

    /// Project the cache view of this config.
    pub fn cacheOptions(self: *const Options) CacheOptions {
        return .{ .block_cache_capacity = self.block_cache_capacity, .file_cache_capacity = self.file_cache_capacity };
    }

    /// Fail-loud config check. `resolve()` helpers fail open to defaults by
    /// design (old data stays readable), so a typo'd `merger_name` would
    /// otherwise boot fine and silently change merge semantics. `DB.open`
    /// runs this first; flag it in tests for hand-built configs too.
    pub fn validate(self: *const Options) !void {
        if (merger_mod.tryResolve(self.merger_name) == null) return error.UnknownMerger;
        if (comparer_mod.tryResolve(self.comparer_name) == null) return error.UnknownComparer;
        if (!self.compression.isSupported()) return error.UnsupportedCompression;
        if (!self.blob_compression.isSupported()) return error.UnsupportedCompression;
        if (self.memtable_size_bytes == 0) return error.InvalidOptions;
        if (self.block_size == 0) return error.InvalidOptions;
        if (self.target_file_size == 0) return error.InvalidOptions;
        if (self.subcompaction_concurrency == 0) return error.InvalidOptions;
    }
};

/// Cumulative counters; `getMetrics` fills in the live gauges.
pub const Metrics = struct {
    memtable_hits: u64 = 0,
    memtable_misses: u64 = 0,
    sst_reads: u64 = 0,
    file_cache_hits: u64 = 0,
    file_cache_misses: u64 = 0,
    block_cache_hits: u64 = 0,
    block_cache_misses: u64 = 0,
    flushes: u64 = 0,
    compactions: u64 = 0,
    wal_bytes: u64 = 0,
    live_sst_files: u64 = 0,
    live_memtable_bytes: u64 = 0,
    keys_written: u64 = 0,
    keys_read: u64 = 0,
    ingests: u64 = 0,
    excises: u64 = 0,
    range_dels: u64 = 0,
    range_keys: u64 = 0,
    log_data_bytes: u64 = 0,
    write_conflicts: u64 = 0,
    pinned_snapshots: u64 = 0,
    /// Accelerated IVF scans (planner took the vector path).
    vec_index_scans: u64 = 0,
    /// Candidate rows fetched from posting lists (recall/cost profiling:
    /// compare against result size and against exact-scan row counts).
    vec_candidates: u64 = 0,
};

/// Pinned read timestamp; release with `DB.releaseSnapshot`.
pub const Snapshot = struct {
    seq: keys.SequenceNum,
    closed: bool = false,
};

/// Owned per-table summary returned by `DB.sstables` (free with `deinit`).
pub const SstableInfo = struct {
    file_num: u64,
    level: usize,
    size_bytes: u64,
    num_entries: usize,
    smallest_user: []u8,
    largest_user: []u8,

    /// Free owned bound copies.
    pub fn deinit(self: *SstableInfo, gpa: std.mem.Allocator) void {
        gpa.free(self.smallest_user);
        gpa.free(self.largest_user);
    }
};

/// `DB.checkLevels` result counts.
pub const CheckLevelsStats = struct {
    levels_checked: usize = 0,
    files_checked: usize = 0,
    entries_checked: usize = 0,
};

/// `DB.ingestWithStats` result counts.
pub const IngestStats = struct {
    files: usize = 0,
    bytes: u64 = 0,
};

test "options defaults are sane" {
    const o = Options.default();
    try std.testing.expect(o.memtable_size_bytes > 0);
    try std.testing.expect(o.create_if_missing);
    try std.testing.expect(!o.read_only);
    try std.testing.expect(!o.disable_wal);
    const t = Options.forTests();
    try std.testing.expect(t.memtable_size_bytes < o.memtable_size_bytes);
    try std.testing.expect(t.target_file_size < o.target_file_size);
}

test "options merger selection" {
    var o = Options.default();
    try std.testing.expectEqualStrings("furnace.DefaultAppend", o.merger().name);
    o.merger_name = "test.SemicolonAppend";
    try std.testing.expectEqualStrings("test.SemicolonAppend", o.merger().name);
    o.merger_name = "bogus.Unknown";
    try std.testing.expectEqualStrings("furnace.DefaultAppend", o.merger().name);
}

test "options comparer selection" {
    var o = Options.default();
    try std.testing.expectEqualStrings("leveldb.BytewiseComparator", o.comparer().name);
    o.comparer_name = "test.Fixed4Prefix";
    try std.testing.expectEqualStrings("test.Fixed4Prefix", o.comparer().name);
}

test "options validate catches typos and bad sizes" {
    var o = Options.default();
    try o.validate();
    o.merger_name = "bogus.Unknown";
    try std.testing.expectError(error.UnknownMerger, o.validate());
    o.merger_name = "furnace.DefaultAppend";
    o.comparer_name = "bogus.Unknown";
    try std.testing.expectError(error.UnknownComparer, o.validate());
    o.comparer_name = "leveldb.BytewiseComparator";
    o.block_size = 0;
    try std.testing.expectError(error.InvalidOptions, o.validate());
    o.block_size = 4096;
    o.subcompaction_concurrency = 0;
    try std.testing.expectError(error.InvalidOptions, o.validate());
}

test "options views project matching fields" {
    var o = Options.default();
    o.memtable_backend = .rbtree;
    o.compaction_style = .fifo;
    try std.testing.expectEqual(MemtableBackend.rbtree, o.memtableOptions().backend);
    try std.testing.expectEqual(o.memtable_size_bytes, o.memtableOptions().size_bytes);
    try std.testing.expectEqual(CompactionStyle.fifo, o.compactionOptions().style);
    try std.testing.expectEqual(o.target_file_size, o.compactionOptions().target_file_size);
    try std.testing.expectEqual(o.disable_wal, o.walOptions().disabled);
    try std.testing.expectEqual(o.block_cache_capacity, o.cacheOptions().block_cache_capacity);
    try std.testing.expectEqual(o.blob_threshold_bytes, o.blobOptions().threshold_bytes);
}
