//! Database configuration and observability types (Pebble options.go analogue).
//! Leaf types only: nothing here imports the DB, so `db.zig` and consumers
//! can share them without cycles. Extend by adding fields with defaults.

const std = @import("std");
const keys = @import("keys.zig");
const manifest = @import("manifest.zig");
const comparer_mod = @import("comparer.zig");
const compression_mod = @import("compression.zig");
const events_mod = @import("events.zig");
const merger_mod = @import("merger.zig");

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

/// In-memory index backing MemTables. Both backends share the exact same
/// contract (encoded internal-key order, owned copies, snapshot reads);
/// skiplist is the default, rbtree is the stricter-space alternative
/// (no per-node tower-pointer array, no PRNG state).
pub const MemtableBackend = enum {
    skiplist,
    rbtree,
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

    /// Active comparer selected by `comparer_name`.
    pub fn comparer(self: *const Options) *const comparer_mod.Comparer {
        if (std.mem.eql(u8, self.comparer_name, "test.Fixed4Prefix")) return &comparer_mod.fixed4_comparer;
        return &comparer_mod.default_comparer;
    }

    /// Active merge operator selected by `merger_name`.
    pub fn merger(self: *const Options) *const merger_mod.Merger {
        if (std.mem.eql(u8, self.merger_name, "test.SemicolonAppend")) return &merger_mod.semicolon_merger;
        return &merger_mod.default_merger;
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
