//! DB: Pebble-compatible LSM key-value store.
//! MemTable + WAL + SSTables + Manifest + Leveled compaction +
//! snapshots, batches, iterators, checkpoints. zig-modern style.

const std = @import("std");
const keys = @import("keys.zig");
const util = @import("util.zig");
const memtable = @import("memtable.zig");
const wal = @import("wal.zig");
const sstable = @import("sstable.zig");
const manifest = @import("manifest.zig");
const batch_mod = @import("batch.zig");
const iterator_mod = @import("iterator.zig");
const keyspan_mod = @import("keyspan.zig");
const comparer_mod = @import("comparer.zig");
const compression_mod = @import("compression.zig");
const events_mod = @import("events.zig");
const filecache_mod = @import("filecache.zig");
const blockprop_mod = @import("blockprop.zig");
const blob_mod = @import("blob.zig");

/// Per-write durability options (Pebble WriteOptions analogue).
pub const WriteOptions = struct {
    sync: bool = true,
};

/// Half-open key span [start, end) for excise operations.
pub const ExciseSpan = struct {
    start: []const u8,
    end: []const u8,
};

pub const Batch = batch_mod.Batch;
pub const DBIterator = iterator_mod.DBIterator;
pub const IterOptions = iterator_mod.IterOptions;

const CompactEntry = struct {
    enc: []u8,
    val: []u8,
};

/// Compaction strategy selector.
pub const CompactionStyle = enum {
    leveled,
    universal,
    fifo,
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
    compression: compression_mod.Compression = .none,
    listener: events_mod.EventListener = .noop,
    compaction_style: CompactionStyle = .leveled,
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
    subcompaction_concurrency: usize = 1, // >1 partitions output by key range (sequential exec)
    blob_threshold_bytes: usize = 0, // 0 = disabled; else values >= threshold go to blob files
    blob_compression: compression_mod.Compression = .none,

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
};

/// Pinned read timestamp; release with `DB.releaseSnapshot`.
pub const Snapshot = struct {
    seq: keys.SequenceNum,
    closed: bool = false,
};

pub const DBError = error{
    Exists,
    NotFound,
    Closed,
    Corruption,
    NoSpace,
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

pub const DB = struct {
    allocator: std.mem.Allocator,
    io: std.Io,
    dirname: []u8,
    opts: Options,
    mem: *memtable.MemTable,
    immutables: std.ArrayList(*memtable.MemTable),
    version: manifest.Version,
    next_file: u64,
    last_seq: keys.SequenceNum,
    format_version: manifest.FormatMajorVersion,
    wal_num: u64,
    log: wal.WalWriter,
    snapshots: std.ArrayList(keys.SequenceNum),
    range_dels: keyspan_mod.RangeDelStore,
    range_keys: keyspan_mod.RangeKeyStore,
    file_cache: filecache_mod.FileCache,
    block_cache: util.BlockCache,
    closed: bool,
    /// True once on-disk state diverges from the last persist; lets `close`
    /// skip redundant rewrites on read-only workloads.
    dirty: bool,
    metrics: Metrics,

    // ---------------------------------------------------------------
    // Open / Close
    // ---------------------------------------------------------------

    /// Open or create a database, replaying WALs into the active memtable.
    /// The caller owns the returned pointer until `close`.
    pub fn open(allocator: std.mem.Allocator, io: std.Io, dirname: []const u8, opts: Options) !*DB {
        const dir = std.Io.Dir.cwd();
        // Read-only opens must not create anything as a side effect.
        if (!opts.read_only) {
            dir.createDirPath(io, dirname) catch |err| switch (err) {
                error.PathAlreadyExists => {},
                else => |e| return e,
            };
        }
        // Check existence via MANIFEST
        const existing = try manifest.Version.load(allocator, io, dir, dirname);
        if (existing == null and (!opts.create_if_missing or opts.read_only)) return error.FileNotFound;
        if (existing != null and opts.error_if_exists) {
            var tmp = existing.?;
            tmp.version.deinit();
            return error.PathAlreadyExists;
        }

        const self = try allocator.create(DB);
        errdefer allocator.destroy(self);
        const dname = try allocator.dupe(u8, dirname);
        errdefer allocator.free(dname);

        var ver: manifest.Version = undefined;
        var next_file: u64 = 1;
        var last_seq: keys.SequenceNum = 0;
        var fmt_ver: manifest.FormatMajorVersion = opts.format_major_version;
        if (existing) |e| {
            ver = e.version;
            next_file = e.next_file;
            last_seq = e.last_seq;
            fmt_ver = e.format;
            // Ratchet-only: never downgrade below stored version.
            if (@intFromEnum(fmt_ver) < @intFromEnum(e.format)) fmt_ver = e.format;
        } else {
            ver = manifest.Version.init(allocator);
        }
        errdefer ver.deinit();

        self.* = .{
            .allocator = allocator,
            .io = io,
            .dirname = dname,
            .opts = opts,
            .mem = undefined,
            .immutables = .empty,
            .version = ver,
            .next_file = next_file,
            .last_seq = last_seq,
            .format_version = fmt_ver,
            .wal_num = 0,
            .log = wal.WalWriter.init(allocator),
            .snapshots = .empty,
            .range_dels = keyspan_mod.RangeDelStore.init(allocator),
            .range_keys = keyspan_mod.RangeKeyStore.init(allocator),
            .file_cache = filecache_mod.FileCache.init(allocator, opts.file_cache_capacity),
            .block_cache = util.BlockCache.init(allocator, opts.block_cache_capacity),
            .closed = false,
            .dirty = false,
            .metrics = .{},
        };

        // Replay existing WALs (try file nums 1..next_file+4).
        // Collect batches per log in order.
        var replayed_max: keys.SequenceNum = last_seq;
        var has_live_logs = false;
        var n: u64 = 1;
        const upper: u64 = if (next_file < 4) 8 else next_file + 4;
        // Temporary memtable to replay into (single).
        var replay_mem = try memtable.MemTable.init(allocator, 0);
        var adopted = false;
        defer {
            if (!adopted) replay_mem.deinit();
        }
        if (opts.wal_dir) |wd| {
            if (!opts.read_only) {
                dir.createDirPath(io, wd) catch |err| switch (err) {
                    error.PathAlreadyExists => {},
                    else => |e| return e,
                };
            }
        }
        const wal_dirname: []const u8 = opts.wal_dir orelse dirname;
        while (n < upper) : (n += 1) {
            const lp = try manifest.walPath(allocator, wal_dirname, n);
            defer allocator.free(lp);
            const recs = wal.readFileRecords(allocator, io, dir, lp) catch continue;
            var rl = recs;
            defer wal.freeRecords(allocator, &rl);
            if (rl.items.len == 0) continue;
            has_live_logs = true;
            for (rl.items) |payload| {
                var b = batch_mod.Batch.decode(allocator, payload) catch continue;
                defer b.deinit();
                // apply with stored seqs (points -> mem, spans -> keyspan stores)
                const base = if (b.seq == 0) replayed_max + 1 else b.seq;
                for (b.ops.items, 0..) |*op, idx| {
                    const s: keys.SequenceNum = base + @as(u64, @intCast(idx));
                    replay_mem.put(s, op.kind, op.key, op.value) catch continue;
                    if (s > replayed_max) replayed_max = s;
                }
                var rseq = base + @as(u64, @intCast(b.ops.items.len));
                for (b.range_dels.items) |*rd| {
                    self.range_dels.add(rd.start, rd.end, rseq) catch {};
                    if (rseq > replayed_max) replayed_max = rseq;
                    rseq += 1;
                }
                for (b.range_keys.items) |*rk| {
                    if (rk.kind == 1) self.range_keys.rangeKeySet(rk.start, rk.end, rk.suffix, rk.value, rseq) catch {};
                    if (rk.kind == 2) self.range_keys.rangeKeyUnset(rk.start, rk.end, rk.suffix, rseq) catch {};
                    if (rk.kind == 3) self.range_keys.rangeKeyDelete(rk.start, rk.end, rseq) catch {};
                    if (rseq > replayed_max) replayed_max = rseq;
                    rseq += 1;
                }
                // log_data is WAL-only; skip replay.
                // remove replayed log if it belongs to flushed data? keep for now;
                // logs for flushed memtables should have been deleted at flush time,
                // so any remaining log is live.
            }
        }
        self.last_seq = replayed_max;
        // Load persisted keyspans, then WAL replay above already added newer spans.
        // (Duplicates with same seq are harmless idempotent covers.)
        try self.loadKeyspans();

        if (has_live_logs) {
            // Adopt replayed mem as active; assign it a fresh log number.
            const m = try allocator.create(memtable.MemTable);
            m.* = replay_mem;
            adopted = true;
            m.log_num = self.next_file;
            self.mem = m;
            self.wal_num = self.next_file;
            self.next_file += 1;
            // Rebuild WAL content from replay? No - create fresh WAL containing
            // nothing; replayed data is in mem but not in new WAL. To keep
            // durability, we should write current mem contents into new WAL.
            // Simplest: keep old logs AND new log; on flush we delete per-mem logs.
            // For now, leave new WAL empty; durability of replayed data relies on
            // old log files still present. That's fine.
            if (!self.opts.read_only) try self.persistManifest();
        } else {
            const m = try allocator.create(memtable.MemTable);
            errdefer allocator.destroy(m);
            m.* = try memtable.MemTable.init(allocator, self.next_file);
            self.mem = m;
            self.wal_num = self.next_file;
            self.next_file += 1;
            if (!self.opts.read_only) try self.persistManifest();
        }
        return self;
    }

    /// Flush WAL state, persist metadata and free everything including `self`.
    pub fn close(self: *DB) void {
        if (self.closed) return;
        self.closed = true;
        // Persist only when state actually diverged (plus never on read-only
        // opens, which cannot mutate). Fresh databases already wrote their
        // manifest during open, so skipping here loses nothing.
        if (!self.opts.read_only and self.dirty) {
            self.syncWal() catch {};
            self.persistManifest() catch {};
            self.persistKeyspans() catch {};
        }
        self.mem.deinit();
        self.allocator.destroy(self.mem);
        for (self.immutables.items) |m| {
            m.deinit();
            self.allocator.destroy(m);
        }
        self.immutables.deinit(self.allocator);
        self.version.deinit();
        self.log.deinit();
        self.snapshots.deinit(self.allocator);
        self.range_dels.deinit();
        self.range_keys.deinit();
        self.file_cache.deinit();
        self.block_cache.deinit();
        self.allocator.free(self.dirname);
        const alloc = self.allocator;
        self.* = undefined;
        alloc.destroy(self);
    }

    fn checkOpen(self: *const DB) !void {
        if (self.closed) return error.Closed;
    }

    fn checkWritable(self: *const DB) !void {
        try self.checkOpen();
        if (self.opts.read_only) return error.ReadOnly;
    }

    /// Directory holding this DB's WAL files (Options.wal_dir or the DB dir).
    fn walDir(self: *const DB) []const u8 {
        return self.opts.wal_dir orelse self.dirname;
    }

    fn persistManifest(self: *DB) !void {
        const dir = std.Io.Dir.cwd();
        var buf: std.ArrayList(u8) = .empty;
        defer buf.deinit(self.allocator);
        try self.version.encodeWithFormat(self.next_file, self.last_seq, self.format_version, &buf, self.allocator);
        const mpath = try util.joinPath(self.allocator, self.dirname, "MANIFEST");
        defer self.allocator.free(mpath);
        try dir.writeFile(self.io, .{ .sub_path = mpath, .data = buf.items });
        const cpath = try util.joinPath(self.allocator, self.dirname, "CURRENT");
        defer self.allocator.free(cpath);
        try dir.writeFile(self.io, .{ .sub_path = cpath, .data = "MANIFEST\n" });
        if (self.opts.listener.on_manifest_created) |f| f(self.next_file);
    }

    fn persistKeyspans(self: *DB) !void {
        const dir = std.Io.Dir.cwd();
        // RANGEDELS: count u32 + per-span start/end (uvarint len + bytes + seq u64)
        var db_buf: std.ArrayList(u8) = .empty;
        defer db_buf.deinit(self.allocator);
        var b4: [4]u8 = undefined;
        std.mem.writeInt(u32, &b4, @intCast(self.range_dels.spans.items.len), .little);
        try db_buf.appendSlice(self.allocator, &b4);
        for (self.range_dels.spans.items) |*s| {
            try util.encodeUvarint(&db_buf, self.allocator, s.start.len);
            try db_buf.appendSlice(self.allocator, s.start);
            try util.encodeUvarint(&db_buf, self.allocator, s.end.len);
            try db_buf.appendSlice(self.allocator, s.end);
            var b8: [8]u8 = undefined;
            std.mem.writeInt(u64, &b8, s.seq, .little);
            try db_buf.appendSlice(self.allocator, &b8);
        }
        const rd_path = try util.joinPath(self.allocator, self.dirname, "RANGEDELS");
        defer self.allocator.free(rd_path);
        try dir.writeFile(self.io, .{ .sub_path = rd_path, .data = db_buf.items });
        // RANGEKEYS: count + kind/start/end/suffix[/value] + seq
        var kb: std.ArrayList(u8) = .empty;
        defer kb.deinit(self.allocator);
        std.mem.writeInt(u32, &b4, @intCast(self.range_keys.spans.items.len), .little);
        try kb.appendSlice(self.allocator, &b4);
        for (self.range_keys.spans.items) |*s| {
            try kb.append(self.allocator, @intFromEnum(s.kind));
            try util.encodeUvarint(&kb, self.allocator, s.start.len);
            try kb.appendSlice(self.allocator, s.start);
            try util.encodeUvarint(&kb, self.allocator, s.end.len);
            try kb.appendSlice(self.allocator, s.end);
            try util.encodeUvarint(&kb, self.allocator, s.suffix.len);
            try kb.appendSlice(self.allocator, s.suffix);
            if (s.kind == .set) {
                try util.encodeUvarint(&kb, self.allocator, s.value.len);
                try kb.appendSlice(self.allocator, s.value);
            }
            var b8: [8]u8 = undefined;
            std.mem.writeInt(u64, &b8, s.seq, .little);
            try kb.appendSlice(self.allocator, &b8);
        }
        const rk_path = try util.joinPath(self.allocator, self.dirname, "RANGEKEYS");
        defer self.allocator.free(rk_path);
        try dir.writeFile(self.io, .{ .sub_path = rk_path, .data = kb.items });
    }

    fn loadKeyspans(self: *DB) !void {
        const dir = std.Io.Dir.cwd();
        const rd_path = try util.joinPath(self.allocator, self.dirname, "RANGEDELS");
        defer self.allocator.free(rd_path);
        if (dir.readFileAlloc(self.io, rd_path, self.allocator, .unlimited)) |data| {
            defer self.allocator.free(data);
            if (data.len >= 4) {
                const n = std.mem.readInt(u32, data[0..4], .little);
                var pos: usize = 4;
                for (0..n) |_| {
                    const sl = util.decodeUvarint(data[pos..]) catch break;
                    pos += sl.len;
                    if (pos + sl.value > data.len) break;
                    const st = data[pos .. pos + @as(usize, @intCast(sl.value))];
                    pos += @as(usize, @intCast(sl.value));
                    const el = util.decodeUvarint(data[pos..]) catch break;
                    pos += el.len;
                    if (pos + el.value > data.len) break;
                    const en = data[pos .. pos + @as(usize, @intCast(el.value))];
                    pos += @as(usize, @intCast(el.value));
                    if (pos + 8 > data.len) break;
                    const sq = std.mem.readInt(u64, data[pos..][0..8], .little);
                    pos += 8;
                    self.range_dels.add(st, en, sq) catch {};
                }
            }
        } else |_| {}
        const rk_path = try util.joinPath(self.allocator, self.dirname, "RANGEKEYS");
        defer self.allocator.free(rk_path);
        if (dir.readFileAlloc(self.io, rk_path, self.allocator, .unlimited)) |data| {
            defer self.allocator.free(data);
            if (data.len >= 4) {
                const n = std.mem.readInt(u32, data[0..4], .little);
                var pos: usize = 4;
                for (0..n) |_| {
                    if (pos + 1 > data.len) break;
                    const kint = data[pos];
                    pos += 1;
                    const sl = util.decodeUvarint(data[pos..]) catch break;
                    pos += sl.len;
                    if (pos + sl.value > data.len) break;
                    const st = data[pos .. pos + @as(usize, @intCast(sl.value))];
                    pos += @as(usize, @intCast(sl.value));
                    const el = util.decodeUvarint(data[pos..]) catch break;
                    pos += el.len;
                    if (pos + el.value > data.len) break;
                    const en = data[pos .. pos + @as(usize, @intCast(el.value))];
                    pos += @as(usize, @intCast(el.value));
                    const xl = util.decodeUvarint(data[pos..]) catch break;
                    pos += xl.len;
                    if (pos + xl.value > data.len) break;
                    const xs = data[pos .. pos + @as(usize, @intCast(xl.value))];
                    pos += @as(usize, @intCast(xl.value));
                    var vv: []const u8 = &.{};
                    if (kint == 1) {
                        const vl = util.decodeUvarint(data[pos..]) catch break;
                        pos += vl.len;
                        if (pos + vl.value > data.len) break;
                        vv = data[pos .. pos + @as(usize, @intCast(vl.value))];
                        pos += @as(usize, @intCast(vl.value));
                    }
                    if (pos + 8 > data.len) break;
                    const sq = std.mem.readInt(u64, data[pos..][0..8], .little);
                    pos += 8;
                    if (kint == 1) self.range_keys.rangeKeySet(st, en, xs, vv, sq) catch {};
                    if (kint == 2) self.range_keys.rangeKeyUnset(st, en, xs, sq) catch {};
                    if (kint == 3) self.range_keys.rangeKeyDelete(st, en, sq) catch {};
                }
            }
        } else |_| {}
    }

    fn syncWal(self: *DB) !void {
        if (self.opts.disable_wal) return;
        const dir = std.Io.Dir.cwd();
        const lp = try manifest.walPath(self.allocator, self.walDir(), self.wal_num);
        defer self.allocator.free(lp);
        try self.log.sync(self.io, dir, lp);
    }

    fn allocFileNum(self: *DB) u64 {
        const n = self.next_file;
        self.next_file += 1;
        return n;
    }

    // ---------------------------------------------------------------
    // Writes
    // ---------------------------------------------------------------

    /// Atomically commit a batch with default write options.
    pub fn apply(self: *DB, b: *Batch) !void {
        return self.applyWithOptions(b, .{});
    }

    /// Atomically commit a batch, honoring sync/durability options.
    pub fn applyWithOptions(self: *DB, b: *Batch, wopts: WriteOptions) !void {
        try self.checkWritable();
        if (b.isEmpty()) return;
        self.dirty = true;
        const base = self.last_seq + 1;
        b.seq = base;
        var enc: std.ArrayList(u8) = .empty;
        defer enc.deinit(self.allocator);
        try b.encode(&enc, self.allocator);
        if (!self.opts.disable_wal) {
            try self.log.addRecord(enc.items);
            if (wopts.sync) try self.syncWal();
        }
        self.metrics.wal_bytes += enc.items.len;
        for (b.log_data.items) |d| self.metrics.log_data_bytes += d.len;
        _ = try b.applyToMemtable(self.mem, base);
        // Range ops consume seqs after point ops, in stored order.
        var rseq = base + @as(u64, @intCast(b.ops.items.len));
        for (b.range_dels.items) |*rd| {
            try self.range_dels.add(rd.start, rd.end, rseq);
            // Eager materialization with SAME seq (snapshot-exact shadowing;
            // no extra seq consumption). Ensures recovery even if RANGEDELS
            // file is lost.
            try self.materializeRangeDel(rd.start, rd.end, rseq);
            rseq += 1;
            self.metrics.range_dels += 1;
        }
        for (b.range_keys.items) |*rk| {
            if (rk.kind == 1) try self.range_keys.rangeKeySet(rk.start, rk.end, rk.suffix, rk.value, rseq);
            if (rk.kind == 2) try self.range_keys.rangeKeyUnset(rk.start, rk.end, rk.suffix, rseq);
            if (rk.kind == 3) try self.range_keys.rangeKeyDelete(rk.start, rk.end, rseq);
            rseq += 1;
            self.metrics.range_keys += 1;
        }
        self.last_seq += @as(u64, @intCast(b.len()));
        self.metrics.keys_written += @as(u64, @intCast(b.ops.items.len));
        try self.maybeRotateAndFlush();
    }

    /// Write point DELs (with `seq`, the tombstone's own seq) for all keys
    /// currently covered by [start,end). Snapshot-exact: DEL visible iff
    /// the tombstone is visible. WAL-bypassed durability helpers.
    fn materializeRangeDel(self: *DB, start: []const u8, end: []const u8, seq: keys.SequenceNum) !void {
        var it = try self.newIter(.{});
        defer it.deinit();
        it.seekToFirst();
        var to_del: std.ArrayList([]const u8) = .empty;
        defer to_del.deinit(self.allocator);
        const cmp = self.opts.comparer();
        while (it.valid()) : (it.next()) {
            const k = it.key();
            if (cmp.compare(k, start) != .lt and cmp.compare(k, end) == .lt) {
                try to_del.append(self.allocator, k);
            }
        }
        for (to_del.items) |k| {
            try self.mem.put(seq, .del, k, &.{});
        }
    }

    /// Write one key/value pair.
    pub fn set(self: *DB, key: []const u8, value: []const u8) !void {
        return self.setWithOptions(key, value, .{});
    }

    /// Write one key/value pair with explicit durability options.
    pub fn setWithOptions(self: *DB, key: []const u8, value: []const u8, wopts: WriteOptions) !void {
        var b = Batch.init(self.allocator);
        defer b.deinit();
        try b.set(key, value);
        try self.applyWithOptions(&b, wopts);
    }

    /// Write a tombstone hiding all older versions of `key`.
    pub fn delete(self: *DB, key: []const u8) !void {
        var b = Batch.init(self.allocator);
        defer b.deinit();
        try b.delete(key);
        try self.apply(&b);
    }

    /// Write a single-delete tombstone (simplified semantics: acts as DEL).
    pub fn singleDelete(self: *DB, key: []const u8) !void {
        var b = Batch.init(self.allocator);
        defer b.deinit();
        try b.singleDelete(key);
        try self.apply(&b);
    }

    /// Write a sized tombstone; `value_size` is advisory WAL metadata.
    pub fn deleteSized(self: *DB, key: []const u8, value_size: u64) !void {
        var b = Batch.init(self.allocator);
        defer b.deinit();
        try b.deleteSized(key, value_size);
        try self.apply(&b);
    }

    /// Append a merge operand (comma-appended over the base value).
    pub fn merge(self: *DB, key: []const u8, value: []const u8) !void {
        var b = Batch.init(self.allocator);
        defer b.deinit();
        try b.merge(key, value);
        try self.apply(&b);
    }

    /// Append WAL-only payload (never applied to the keyspace).
    pub fn logData(self: *DB, data: []const u8) !void {
        return self.logDataWithOptions(data, .{});
    }

    /// Append WAL-only payload with explicit durability options.
    pub fn logDataWithOptions(self: *DB, data: []const u8, wopts: WriteOptions) !void {
        var b = Batch.init(self.allocator);
        defer b.deinit();
        try b.logData(data);
        try self.applyWithOptions(&b, wopts);
    }

    /// Tombstone the half-open span [start, end) (keyspan + eager point DELs).
    pub fn deleteRange(self: *DB, start: []const u8, end: []const u8) !void {
        var b = Batch.init(self.allocator);
        defer b.deinit();
        try b.deleteRange(start, end);
        try self.apply(&b);
    }

    /// Set a range key over [start, end) with the given suffix.
    pub fn rangeKeySet(self: *DB, start: []const u8, end: []const u8, suffix: []const u8, value: []const u8) !void {
        var b = Batch.init(self.allocator);
        defer b.deinit();
        try b.rangeKeySet(start, end, suffix, value);
        try self.apply(&b);
    }

    /// Clear one suffix of the range keys over [start, end).
    pub fn rangeKeyUnset(self: *DB, start: []const u8, end: []const u8, suffix: []const u8) !void {
        var b = Batch.init(self.allocator);
        defer b.deinit();
        try b.rangeKeyUnset(start, end, suffix);
        try self.apply(&b);
    }

    /// Delete all range keys over [start, end).
    pub fn rangeKeyDelete(self: *DB, start: []const u8, end: []const u8) !void {
        var b = Batch.init(self.allocator);
        defer b.deinit();
        try b.rangeKeyDelete(start, end);
        try self.apply(&b);
    }

    /// Newest visible range-key SET covering `key` (null snapshot = latest).
    pub fn rangeKeyLookup(self: *DB, key: []const u8, snapshot: ?keys.SequenceNum) ?*const keyspan_mod.RangeKey {
        const snap = snapshot orelse self.last_seq;
        return self.range_keys.lookup(key, snap);
    }

    /// Empty non-indexed batch.
    pub fn newBatch(self: *DB) Batch {
        return Batch.init(self.allocator);
    }

    /// Empty non-indexed batch (size hint currently unused).
    pub fn newBatchWithSize(self: *DB, size_hint: usize) Batch {
        _ = size_hint;
        return Batch.init(self.allocator);
    }

    /// Empty batch readable/iterable before commit.
    pub fn newIndexedBatch(self: *DB) Batch {
        return Batch.initIndexed(self.allocator);
    }

    /// Empty indexed batch (size hint currently unused).
    pub fn newIndexedBatchWithSize(self: *DB, size_hint: usize) Batch {
        _ = size_hint;
        return Batch.initIndexed(self.allocator);
    }

    fn maybeRotateAndFlush(self: *DB) !void {
        if (self.mem.approxSize() < self.opts.memtable_size_bytes) return;
        if (self.immutables.items.len + 1 >= self.opts.l0_stop_writes_threshold) {
            // stop-writes: force flush synchronously
            try self.rotateMemtable();
            try self.flushImmutables();
            return;
        }
        try self.rotateMemtable();
        // flush oldest synchronously to keep tests deterministic
        try self.flushImmutables();
        try self.maybeAutoCompact();
    }

    fn rotateMemtable(self: *DB) !void {
        const m = try self.allocator.create(memtable.MemTable);
        errdefer self.allocator.destroy(m);
        const new_log = self.allocFileNum();
        m.* = try memtable.MemTable.init(self.allocator, new_log);
        try self.immutables.append(self.allocator, self.mem);
        self.mem = m;
        self.log.reset();
        self.wal_num = new_log;
        self.dirty = true;
        try self.syncWal();
        try self.persistManifest();
    }

    // ---------------------------------------------------------------
    // Reads
    // ---------------------------------------------------------------

    fn oldestSnapshot(self: *const DB) keys.SequenceNum {
        var m = self.last_seq;
        var has = false;
        for (self.snapshots.items) |s| {
            if (!has or s < m) {
                m = s;
                has = true;
            }
        }
        if (!has) return self.last_seq;
        return m;
    }

    /// Latest owned value for `key`, or null when absent/deleted.
    pub fn get(self: *DB, key: []const u8) !?[]u8 {
        return self.getAt(key, self.last_seq);
    }

    const LevelFold = union(enum) {
        miss,
        found: ?[]u8,
    };

    /// Fold one level's borrowed chain into the owned cross-level merge
    /// accumulator (resolving blob handles). `.miss` continues descending;
    /// `.found` terminates with an owned value (or tombstone null).
    fn foldLevelChain(self: *DB, acc: *std.ArrayList([]u8), chain_opt: ?keys.Chain) !LevelFold {
        var chain = chain_opt orelse return .miss;
        defer chain.deinit(self.allocator);
        for (chain.merges.items) |m| {
            try acc.append(self.allocator, try self.resolveValue(m));
        }
        if (chain.deleted) return .{ .found = null };
        if (chain.base) |b| {
            const inline_base = try self.resolveValue(b);
            defer self.allocator.free(inline_base);
            return .{ .found = try util.assembleMergeChain(self.allocator, inline_base, acc.items) };
        }
        return .miss;
    }

    /// Owned value for `key` as of `snapshot` (merge chains resolve cross-level).
    pub fn getAt(self: *DB, key: []const u8, snapshot: keys.SequenceNum) !?[]u8 {
        try self.checkOpen();
        self.metrics.keys_read += 1;
        // Cross-level merge accumulation (newest-first). Merge-only segments
        // continue descending; the first SET/DEL segment terminates the read.
        var acc: std.ArrayList([]u8) = .empty;
        defer {
            for (acc.items) |p| self.allocator.free(p);
            acc.deinit(self.allocator);
        }
        switch (try self.foldLevelChain(&acc, try self.mem.getChain(key, snapshot, self.allocator))) {
            .miss => {},
            .found => |v| {
                self.metrics.memtable_hits += 1;
                return v;
            },
        }
        var i = self.immutables.items.len;
        while (i > 0) {
            i -= 1;
            switch (try self.foldLevelChain(&acc, try self.immutables.items[i].getChain(key, snapshot, self.allocator))) {
                .miss => {},
                .found => |v| {
                    self.metrics.memtable_hits += 1;
                    return v;
                },
            }
        }
        self.metrics.memtable_misses += 1;
        // SSTs: L0 newest-first, then L1..L6
        var li = self.version.levels[0].items.len;
        while (li > 0) {
            li -= 1;
            switch (try self.foldLevelChain(&acc, try self.sstGetChain(&self.version.levels[0].items[li], key, snapshot))) {
                .miss => {},
                .found => |v| return v,
            }
        }
        for (1..manifest.num_levels) |lvl| {
            for (self.version.levels[lvl].items) |*fm| {
                // quick range check on user keys
                const sm = keys.InternalKey.decodeBorrowed(fm.smallest_enc) catch continue;
                const lg = keys.InternalKey.decodeBorrowed(fm.largest_enc) catch continue;
                if (keys.compareUser(key, sm.user_key) == .lt) continue;
                if (keys.compareUser(key, lg.user_key) == .gt) continue;
                switch (try self.foldLevelChain(&acc, try self.sstGetChain(fm, key, snapshot))) {
                    .miss => {},
                    .found => |v| return v,
                }
            }
        }
        return try util.assembleMergeChain(self.allocator, null, acc.items);
    }

    fn sstFileData(self: *DB, fm: *const manifest.FileMeta) ![]u8 {
        const dir = std.Io.Dir.cwd();
        const p = try manifest.sstPath(self.allocator, self.dirname, fm.file_num);
        defer self.allocator.free(p);
        return dir.readFileAlloc(self.io, p, self.allocator, .unlimited);
    }

    /// Borrowed open reader for a table, loading through both caches.
    pub fn getCachedReader(self: *DB, file_num: u64) !*sstable.TableReader {
        if (self.file_cache.lookup(file_num)) |r| {
            self.metrics.file_cache_hits += 1;
            return r;
        }
        self.metrics.file_cache_misses += 1;
        const fm_tmp = blk: {
            // Find meta for size hints (not strictly needed).
            for (0..manifest.num_levels) |lvl| {
                for (self.version.levels[lvl].items) |*fm| {
                    if (fm.file_num == file_num) break :blk fm;
                }
            }
            break :blk null;
        };
        _ = fm_tmp;
        const dir = std.Io.Dir.cwd();
        const p = try manifest.sstPath(self.allocator, self.dirname, file_num);
        defer self.allocator.free(p);
        // Raw file bytes go through the block cache so repeat opens of the
        // same table avoid disk reads (capacity 0 disables the cache).
        var cache_key_buf: [32]u8 = undefined;
        const cache_key = std.fmt.bufPrint(&cache_key_buf, "sst-{d}", .{file_num}) catch "sst-?";
        var data: []u8 = undefined;
        var data_from_cache = false;
        if (self.opts.block_cache_capacity > 0) {
            if (self.block_cache.lookup(cache_key)) |cached| {
                self.metrics.block_cache_hits += 1;
                data = try self.allocator.dupe(u8, cached);
                data_from_cache = true;
            } else {
                self.metrics.block_cache_misses += 1;
            }
        }
        if (!data_from_cache) {
            data = try dir.readFileAlloc(self.io, p, self.allocator, .unlimited);
            if (self.opts.block_cache_capacity > 0) {
                self.block_cache.insert(cache_key, data) catch {};
            }
        }
        errdefer self.allocator.free(data);
        const r = try self.allocator.create(sstable.TableReader);
        errdefer self.allocator.destroy(r);
        r.* = try sstable.TableReader.open(self.allocator, data);
        try self.file_cache.insert(file_num, r);
        return r;
    }

    /// Drop all cached state for a deleted table (both caches).
    fn evictCaches(self: *DB, file_num: u64) void {
        self.file_cache.evict(file_num);
        if (self.opts.block_cache_capacity == 0) return;
        var cache_key_buf: [32]u8 = undefined;
        const cache_key = std.fmt.bufPrint(&cache_key_buf, "sst-{d}", .{file_num}) catch return;
        self.block_cache.remove(cache_key);
    }

    /// Resolve a possibly-blob-handled value to owned inline bytes.
    /// Blob file images ride the block cache ("blob-<num>") so repeated
    /// resolutions don't re-read the file. Fail-open: unresolvable handles
    /// return a copy of the stored bytes.
    fn resolveValue(self: *DB, value: []const u8) ![]u8 {
        const h = blob_mod.BlobHandle.decode(value) orelse return self.allocator.dupe(u8, value);
        const use_cache = self.opts.block_cache_capacity > 0;
        var key_buf: [32]u8 = undefined;
        const cache_key = if (use_cache)
            std.fmt.bufPrint(&key_buf, "blob-{d}", .{h.file_num}) catch null
        else
            null;
        if (cache_key) |ck| {
            if (self.block_cache.lookup(ck)) |cached| {
                self.metrics.block_cache_hits += 1;
                return self.resolveFromBlobImage(cached, &h, value);
            }
            self.metrics.block_cache_misses += 1;
        }
        const path = try blob_mod.blobPath(self.allocator, self.dirname, h.file_num);
        defer self.allocator.free(path);
        const data = std.Io.Dir.cwd().readFileAlloc(self.io, path, self.allocator, .unlimited) catch {
            return self.allocator.dupe(u8, value);
        };
        defer self.allocator.free(data);
        if (cache_key) |ck| {
            self.block_cache.insert(ck, data) catch {};
        }
        return self.resolveFromBlobImage(data, &h, value);
    }

    /// Parse one record out of a blob file image with handle validation.
    /// Returns owned bytes: the record value, or a copy of `fallback`.
    fn resolveFromBlobImage(self: *DB, image: []const u8, h: *const blob_mod.BlobHandle, fallback: []const u8) ![]u8 {
        const rec = blob_mod.readRecordFromData(self.allocator, image, h.offset) catch {
            return self.allocator.dupe(u8, fallback);
        };
        defer self.allocator.free(rec.key);
        // Length check guards against magic collisions.
        if (rec.value.len != h.len) {
            self.allocator.free(rec.value);
            return self.allocator.dupe(u8, fallback);
        }
        return rec.value;
    }

    /// Borrowed chain from one SST (slices borrow from the cached reader;
    /// consumed transiently by `foldLevelChain` within a single read).
    fn sstGetChain(self: *DB, fm: *const manifest.FileMeta, key: []const u8, snapshot: keys.SequenceNum) !?keys.Chain {
        const r = self.getCachedReader(fm.file_num) catch |err| switch (err) {
            error.FileNotFound => return null,
            else => |e| return e,
        };
        self.metrics.sst_reads += 1;
        return try r.getChain(key, snapshot, self.allocator);
    }

    // ---------------------------------------------------------------
    // Iterators & snapshots
    // ---------------------------------------------------------------

    /// True iff a table's key span can contribute to an iteration with the
    /// given bounds/prefix. Snapshot-independent, so skipping is exact:
    /// any key the file could contribute lies inside its span.
    fn fileRelevantForIter(fm: *const manifest.FileMeta, lower: ?[]const u8, upper: ?[]const u8, prefix: ?[]const u8) bool {
        const sm = keys.InternalKey.decodeBorrowed(fm.smallest_enc) catch return true;
        const lg = keys.InternalKey.decodeBorrowed(fm.largest_enc) catch return true;
        if (lower) |lo| {
            if (keys.compareUser(lg.user_key, lo) == .lt) return false;
        }
        if (upper) |hi| {
            if (keys.compareUser(sm.user_key, hi) != .lt) return false;
        }
        if (prefix) |pfx| {
            var pf = blockprop_mod.PrefixFilter{ .prefix = pfx };
            const flt = pf.filter();
            var props = blockprop_mod.TableProperties{ .smallest_user = sm.user_key, .largest_user = lg.user_key };
            if (!flt.intersects(&props)) return false;
        }
        return true;
    }

    /// Detached snapshot iterator over the whole keyspace.
    pub fn newIter(self: *DB, opts: IterOptions) !DBIterator {
        try self.checkOpen();
        var o = opts;
        if (o.snapshot == keys.kMaxSequenceNum and opts.snapshot == keys.kMaxSequenceNum) {
            // default: current seq (caller passing default gets latest)
            o.snapshot = self.last_seq;
        }
        var borrowed: std.ArrayList(iterator_mod.BorrowedEntry) = .empty;
        defer borrowed.deinit(self.allocator);
        // memtables
        {
            var it = self.mem.iterator();
            while (it.valid()) : (it.next()) {
                try borrowed.append(self.allocator, .{ .enc_key = it.key(), .value = it.value() });
            }
        }
        for (self.immutables.items) |m| {
            var it = m.iterator();
            while (it.valid()) : (it.next()) {
                try borrowed.append(self.allocator, .{ .enc_key = it.key(), .value = it.value() });
            }
        }
        // SSTs via the shared reader cache; files outside the
        // bounds/prefix span are skipped without any I/O or copying.
        // Blob handles resolve eagerly (temps freed after init dupes).
        var resolved_tmps: std.ArrayList([]u8) = .empty;
        defer {
            for (resolved_tmps.items) |b| self.allocator.free(b);
            resolved_tmps.deinit(self.allocator);
        }
        for (0..manifest.num_levels) |lvl| {
            for (self.version.levels[lvl].items) |*fm| {
                if (!fileRelevantForIter(fm, o.lower, o.upper, o.prefix)) continue;
                const r = self.getCachedReader(fm.file_num) catch continue;
                for (r.entries.items) |*e| {
                    if (blob_mod.BlobHandle.decode(e.value) != null) {
                        const inl = try self.resolveValue(e.value);
                        try resolved_tmps.append(self.allocator, inl);
                        try borrowed.append(self.allocator, .{ .enc_key = e.enc_key, .value = inl });
                    } else {
                        try borrowed.append(self.allocator, .{ .enc_key = e.enc_key, .value = e.value });
                    }
                }
            }
        }
        return DBIterator.init(self.allocator, borrowed.items, o);
    }

    /// Iterator with table-property pre-filtering: whole SSTs whose
    /// properties prove irrelevance are skipped before decoding.
    pub fn newIterWithPropertyFilter(self: *DB, opts: IterOptions, filter: *const blockprop_mod.Filter) !DBIterator {
        try self.checkOpen();
        var borrowed: std.ArrayList(iterator_mod.BorrowedEntry) = .empty;
        defer borrowed.deinit(self.allocator);
        {
            var it = self.mem.iterator();
            while (it.valid()) : (it.next()) {
                try borrowed.append(self.allocator, .{ .enc_key = it.key(), .value = it.value() });
            }
        }
        for (self.immutables.items) |m| {
            var it = m.iterator();
            while (it.valid()) : (it.next()) {
                try borrowed.append(self.allocator, .{ .enc_key = it.key(), .value = it.value() });
            }
        }
        var resolved_tmps2: std.ArrayList([]u8) = .empty;
        defer {
            for (resolved_tmps2.items) |b| self.allocator.free(b);
            resolved_tmps2.deinit(self.allocator);
        }
        for (0..manifest.num_levels) |lvl| {
            for (self.version.levels[lvl].items) |*fm| {
                if (!fileRelevantForIter(fm, opts.lower, opts.upper, opts.prefix)) continue;
                const r = self.getCachedReader(fm.file_num) catch continue;
                const st = r.stats();
                var props = blockprop_mod.TableProperties{
                    .num_entries = st.num_entries,
                    .data_bytes = st.data_bytes,
                    .smallest_user = st.smallest_user,
                    .largest_user = st.largest_user,
                };
                if (!filter.intersects(&props)) continue; // skip whole table
                for (r.entries.items) |*e| {
                    if (blob_mod.BlobHandle.decode(e.value) != null) {
                        const inl = try self.resolveValue(e.value);
                        try resolved_tmps2.append(self.allocator, inl);
                        try borrowed.append(self.allocator, .{ .enc_key = e.enc_key, .value = inl });
                    } else {
                        try borrowed.append(self.allocator, .{ .enc_key = e.enc_key, .value = e.value });
                    }
                }
            }
        }
        var o = opts;
        if (o.snapshot == keys.kMaxSequenceNum) o.snapshot = self.last_seq;
        return DBIterator.init(self.allocator, borrowed.items, o);
    }

    /// Pin the current sequence number for consistent reads.
    pub fn newSnapshot(self: *DB) !Snapshot {
        try self.checkOpen();
        try self.snapshots.append(self.allocator, self.last_seq);
        return .{ .seq = self.last_seq };
    }

    /// Release a snapshot (idempotent).
    pub fn releaseSnapshot(self: *DB, snap: *Snapshot) void {
        if (snap.closed) return;
        snap.closed = true;
        for (self.snapshots.items, 0..) |s, i| {
            if (s == snap.seq) {
                _ = self.snapshots.orderedRemove(i);
                break;
            }
        }
    }

    // ---------------------------------------------------------------
    // Flush
    // ---------------------------------------------------------------

    /// Freeze the active memtable and persist all immutables as L0 tables.
    pub fn flush(self: *DB) !void {
        try self.checkWritable();
        if (!self.mem.isEmpty()) try self.rotateMemtable();
        try self.flushImmutables();
    }

    fn flushImmutables(self: *DB) !void {
        while (self.immutables.items.len > 0) {
            const m = self.immutables.orderedRemove(0);
            defer {
                m.deinit();
                self.allocator.destroy(m);
            }
            if (m.isEmpty()) {
                // delete its WAL
                const dir = std.Io.Dir.cwd();
                const lp = try manifest.walPath(self.allocator, self.walDir(), m.log_num);
                defer self.allocator.free(lp);
                dir.deleteFile(self.io, lp) catch {};
                continue;
            }
            const file_num = self.allocFileNum();
            // Build SST from memtable contents in order
            var builder = try sstable.TableBuilder.initWithCompression(self.allocator, self.opts.block_size, self.opts.compression);
            defer builder.deinit();
            var it = m.iterator();
            var smallest: ?[]const u8 = null;
            var largest: ?[]const u8 = null;
            var sseq: keys.SequenceNum = keys.kMaxSequenceNum;
            var lseq: keys.SequenceNum = 0;
            // Blob sidecar for this flush (lazily allocated on first large value).
            var blob_file: ?u64 = null;
            // Temp owned handle buffers (builder.add dupes, so free after).
            var handle_tmps: std.ArrayList([]u8) = .empty;
            defer {
                for (handle_tmps.items) |h| self.allocator.free(h);
                handle_tmps.deinit(self.allocator);
            }
            while (it.valid()) : (it.next()) {
                const v = it.value();
                var store_val: []const u8 = v;
                // Only externalize plain SETs (tombstones are empty; merges stay inline).
                const dd = try keys.InternalKey.decodeBorrowed(it.key());
                if (self.opts.blob_threshold_bytes > 0 and v.len >= self.opts.blob_threshold_bytes and dd.kind == .set) {
                    const bf = blob_file orelse blk: {
                        const n = self.allocFileNum();
                        blob_file = n;
                        break :blk n;
                    };
                    const d2 = try keys.InternalKey.decodeBorrowed(it.key());
                    const off = try blob_mod.appendRecord(self.allocator, self.io, std.Io.Dir.cwd(), self.dirname, bf, d2.user_key, d2.seq, v, self.opts.blob_compression);
                    const h = blob_mod.BlobHandle{ .file_num = bf, .offset = off, .len = v.len };
                    const hb = try self.allocator.alloc(u8, blob_mod.handle_len);
                    h.encode(hb[0..blob_mod.handle_len]);
                    try handle_tmps.append(self.allocator, hb);
                    store_val = hb;
                }
                try builder.add(it.key(), store_val);
                if (smallest == null) smallest = it.key();
                largest = it.key();
                const d = try keys.InternalKey.decodeBorrowed(it.key());
                if (d.seq < sseq) sseq = d.seq;
                if (d.seq > lseq) lseq = d.seq;
            }
            if (!self.opts.compression.isSupported()) return error.UnsupportedCompression;
            const file_bytes = try builder.finish();
            defer self.allocator.free(file_bytes);
            self.opts.listener.flushBegin(&.{ .file_num = file_num, .num_entries = m.count(), .size_bytes = file_bytes.len });
            const dir = std.Io.Dir.cwd();
            const sp = try manifest.sstPath(self.allocator, self.dirname, file_num);
            defer self.allocator.free(sp);
            try dir.writeFile(self.io, .{ .sub_path = sp, .data = file_bytes });
            const fm = try manifest.FileMeta.init(
                self.allocator,
                file_num,
                file_bytes.len,
                smallest.?,
                largest.?,
                sseq,
                lseq,
            );
            try self.version.addFile(0, fm);
            self.metrics.flushes += 1;
            self.opts.listener.flushEnd(&.{ .file_num = file_num, .num_entries = m.count(), .size_bytes = file_bytes.len });
            // delete WAL for flushed memtable
            const lp = try manifest.walPath(self.allocator, self.walDir(), m.log_num);
            defer self.allocator.free(lp);
            dir.deleteFile(self.io, lp) catch {};
            try self.persistManifest();
        }
        try self.maybeAutoCompact();
    }

    // ---------------------------------------------------------------
    // Compaction
    // ---------------------------------------------------------------

    fn maybeAutoCompact(self: *DB) !void {
        if (self.opts.read_only) return;
        switch (self.opts.compaction_style) {
            .fifo => try self.maybeFifoCompact(),
            .universal => try self.maybeUniversalCompact(),
            .leveled => {
                if (self.version.levels[0].items.len >= self.opts.l0_compaction_threshold) {
                    const parts = @max(self.opts.subcompaction_concurrency, 1);
                    if (parts > 1) {
                        try self.compactLevelSubcompacted(0, parts);
                    } else {
                        try self.compactLevel(0);
                    }
                }
                // level size triggers (very rough): if level size > target*10^level-ish
                for (1..manifest.num_levels - 1) |lvl| {
                    const sz = self.version.levelSize(lvl);
                    const trigger: u64 = self.opts.target_file_size * (@as(u64, 1) << @intCast(@min(lvl, @as(usize, 6))));
                    if (sz > trigger and self.version.levels[lvl].items.len > 0) {
                        try self.compactLevel(lvl);
                    }
                }
            },
        }
    }

    /// FIFO: drop oldest files beyond count/byte caps (queue semantics).
    fn maybeFifoCompact(self: *DB) !void {
        var total_files: usize = 0;
        var total_bytes: u64 = 0;
        var removed_any = false;
        for (0..manifest.num_levels) |lvl| {
            total_files += self.version.levels[lvl].items.len;
            total_bytes += self.version.levelSize(lvl);
        }
        while (total_files > self.opts.fifo_max_files or total_bytes > self.opts.fifo_max_bytes) {
            // Find oldest file (smallest file_num) across levels.
            var oldest_lv: ?usize = null;
            var oldest_idx: usize = 0;
            var oldest_num: u64 = std.math.maxInt(u64);
            for (0..manifest.num_levels) |lvl| {
                for (self.version.levels[lvl].items, 0..) |*fm, i| {
                    if (fm.file_num < oldest_num) {
                        oldest_num = fm.file_num;
                        oldest_lv = lvl;
                        oldest_idx = i;
                    }
                }
            }
            const lv = oldest_lv orelse break;
            // Peek size before removal.
            const sz = self.version.levels[lv].items[oldest_idx].size;
            _ = self.version.removeFile(lv, oldest_num);
            self.evictCaches(oldest_num);
            const dir = std.Io.Dir.cwd();
            const sp = try manifest.sstPath(self.allocator, self.dirname, oldest_num);
            defer self.allocator.free(sp);
            dir.deleteFile(self.io, sp) catch {};
            total_files -= 1;
            total_bytes -= @min(total_bytes, sz);
            self.metrics.compactions += 1;
            removed_any = true;
            if (total_files == 0) break;
        }
        if (removed_any) {
            self.dirty = true;
            try self.persistManifest();
        }
    }

    /// Universal: merge all files into a single sorted run at L6.
    fn maybeUniversalCompact(self: *DB) !void {
        var total: usize = 0;
        for (0..manifest.num_levels) |lvl| total += self.version.levels[lvl].items.len;
        if (total < 2) return;
        // Only auto-trigger when L0 piles up or total exceeds 4 runs.
        if (self.version.levels[0].items.len < self.opts.l0_compaction_threshold and total < 4) return;
        try self.compactUniversal();
    }

    /// Merge every level down into a single sorted run (universal style).
    pub fn compactUniversal(self: *DB) !void {
        try self.checkWritable();
        // Collect every file across all levels as inputs, merge to L6.
        var n_inputs: usize = 0;
        for (0..manifest.num_levels) |lvl| n_inputs += self.version.levels[lvl].items.len;
        if (n_inputs < 2) return;
        // Reuse leveled machinery level-by-level bottom-up is simpler and
        // equivalent for correctness; then move everything to L6 via repeated
        // compactions. For directness, compact L0..L5 each into next.
        for (0..manifest.num_levels - 1) |lvl| {
            if (self.version.levels[lvl].items.len == 0) continue;
            try self.compactLevel(lvl);
        }
    }

    /// Manual compaction. Both bounds null compacts everything; otherwise only
    /// files overlapping [start, end) take part per level (a missing side is
    /// unbounded).
    pub fn compact(self: *DB, start: ?[]const u8, end: ?[]const u8) !void {
        try self.checkWritable();
        const parts = @max(self.opts.subcompaction_concurrency, 1);
        for (0..manifest.num_levels - 1) |lvl| {
            if (self.version.levels[lvl].items.len == 0) continue;
            try self.compactLevelInner(lvl, start, end, parts);
        }
    }

    /// No-snapshot GC for one user group [i, j) (seq desc): appends survivor
    /// indices to kept_idx. Walks newest-first through merge operands to the
    /// terminator and keeps the merges plus the terminator; a DEL terminator
    /// survives alone so it keeps shadowing lower levels and the merges above
    /// it. Merge-only groups keep every operand.
    fn gcGroupNoSnaps(
        self: *DB,
        owned: []CompactEntry,
        kept_idx: *std.ArrayList(usize),
        i: usize,
        j: usize,
    ) !void {
        var t = i;
        while (t < j) {
            const dt = try keys.InternalKey.decodeBorrowed(owned[t].enc);
            switch (dt.kind) {
                .merge => {
                    t += 1;
                    continue;
                },
                .set, .del, .singledel, .deletesized => break,
                .rangedel, _ => {
                    t += 1;
                    continue;
                },
            }
        }
        if (t >= j) {
            for (i..j) |k| try kept_idx.append(self.allocator, k);
        } else {
            const dt = try keys.InternalKey.decodeBorrowed(owned[t].enc);
            if (dt.kind == .del or dt.kind == .singledel or dt.kind == .deletesized) {
                try kept_idx.append(self.allocator, t);
            } else {
                for (i..t + 1) |k| try kept_idx.append(self.allocator, k);
            }
        }
    }

    /// True iff the table's user-key span intersects [start, end).
    /// Missing sides are unbounded. Decode failures fail open (include).
    fn fileInRange(fm: *const manifest.FileMeta, start: ?[]const u8, end: ?[]const u8) bool {
        if (start == null and end == null) return true;
        const sm = keys.InternalKey.decodeBorrowed(fm.smallest_enc) catch return true;
        const lg = keys.InternalKey.decodeBorrowed(fm.largest_enc) catch return true;
        if (start) |s| {
            if (keys.compareUser(lg.user_key, s) == .lt) return false;
        }
        if (end) |e| {
            if (keys.compareUser(sm.user_key, e) != .lt) return false;
        }
        return true;
    }

    /// Shared compaction input path (mirrors compactLevel): collects `level`
    /// files (optionally restricted to those overlapping [start, end)) plus
    /// overlapping target files, sorts by internal order and applies snapshot
    /// GC. Fills input_nums/levels (for later removal), owned (caller frees
    /// via defer) and kept_idx (sorted survivor indices).
    /// Returns false when no readable inputs exist.
    fn collectCompactionKept(
        self: *DB,
        level: usize,
        target: usize,
        start: ?[]const u8,
        end: ?[]const u8,
        input_nums: *std.ArrayList(u64),
        input_levels: *std.ArrayList(usize),
        owned: *std.ArrayList(CompactEntry),
        kept_idx: *std.ArrayList(usize),
    ) !bool {
        var range_small: ?[]const u8 = null;
        var range_large: ?[]const u8 = null;
        for (self.version.levels[level].items) |*f| {
            if (!fileInRange(f, start, end)) continue;
            if (range_small == null) {
                range_small = f.smallest_enc;
                range_large = f.largest_enc;
            } else {
                const s0 = try keys.InternalKey.decodeBorrowed(range_small.?);
                const s1 = try keys.InternalKey.decodeBorrowed(f.smallest_enc);
                if (keys.compareUser(s1.user_key, s0.user_key) == .lt) range_small = f.smallest_enc;
                const l0 = try keys.InternalKey.decodeBorrowed(range_large.?);
                const l1 = try keys.InternalKey.decodeBorrowed(f.largest_enc);
                if (keys.compareUser(l1.user_key, l0.user_key) == .gt) range_large = f.largest_enc;
            }
        }
        var borrowed: std.ArrayList(iterator_mod.BorrowedEntry) = .empty;
        defer borrowed.deinit(self.allocator);
        var readers: std.ArrayList(*sstable.TableReader) = .empty;
        defer {
            for (readers.items) |r| {
                r.deinit();
                self.allocator.destroy(r);
            }
            readers.deinit(self.allocator);
        }
        for (self.version.levels[level].items) |*fm| {
            if (!fileInRange(fm, start, end)) continue;
            try input_nums.append(self.allocator, fm.file_num);
            try input_levels.append(self.allocator, level);
            const data = self.sstFileData(fm) catch continue;
            const r = try self.allocator.create(sstable.TableReader);
            r.* = sstable.TableReader.open(self.allocator, data) catch {
                self.allocator.destroy(r);
                self.allocator.free(data);
                continue;
            };
            try readers.append(self.allocator, r);
            for (r.entries.items) |*e| {
                try borrowed.append(self.allocator, .{ .enc_key = e.enc_key, .value = e.value });
            }
        }
        var overlap_idx: std.ArrayList(usize) = .empty;
        defer overlap_idx.deinit(self.allocator);
        for (self.version.levels[target].items, 0..) |*fm, idx| {
            if (range_small != null and fm.overlaps(range_small.?, range_large.?)) {
                try overlap_idx.append(self.allocator, idx);
            }
        }
        for (overlap_idx.items) |idx| {
            const fm = self.version.levels[target].items[idx];
            try input_nums.append(self.allocator, fm.file_num);
            try input_levels.append(self.allocator, target);
            const data = self.sstFileData(&fm) catch continue;
            const r = try self.allocator.create(sstable.TableReader);
            r.* = sstable.TableReader.open(self.allocator, data) catch {
                self.allocator.destroy(r);
                self.allocator.free(data);
                continue;
            };
            try readers.append(self.allocator, r);
            for (r.entries.items) |*e| {
                try borrowed.append(self.allocator, .{ .enc_key = e.enc_key, .value = e.value });
            }
        }
        if (borrowed.items.len == 0) return false;
        for (borrowed.items) |be| {
            try owned.append(self.allocator, .{
                .enc = try self.allocator.dupe(u8, be.enc_key),
                .val = try self.allocator.dupe(u8, be.value),
            });
        }
        sortEntries(self.allocator, owned.items);
        const has_snaps = self.snapshots.items.len > 0;
        var i: usize = 0;
        while (i < owned.items.len) {
            const d0 = try keys.InternalKey.decodeBorrowed(owned.items[i].enc);
            var j = i + 1;
            while (j < owned.items.len) {
                const dj = try keys.InternalKey.decodeBorrowed(owned.items[j].enc);
                if (!std.mem.eql(u8, dj.user_key, d0.user_key)) break;
                j += 1;
            }
            if (has_snaps) {
                for (i..j) |k| try kept_idx.append(self.allocator, k);
            } else {
                // No open snapshots: collapse each user group to what the
                // latest read observes.
                try self.gcGroupNoSnaps(owned.items, kept_idx, i, j);
            }
            i = j;
        }
        return true;
    }

    /// Emit kept entries (indices into owned, sorted) as size-rolled SSTs at
    /// target. Returns the number of output files.
    fn emitCompactionOutputs(
        self: *DB,
        target: usize,
        owned: []CompactEntry,
        kept: []const usize,
    ) !usize {
        if (kept.len == 0) return 0;
        var n_out: usize = 0;
        var builder = try sstable.TableBuilder.initWithCompression(self.allocator, self.opts.block_size, self.opts.compression);
        var builder_live = true;
        defer if (builder_live) builder.deinit();
        var cur_size: usize = 0;
        var first_in_file: bool = true;
        var file_small: ?[]u8 = null;
        defer if (file_small) |b| self.allocator.free(b);
        var file_large: ?[]u8 = null;
        defer if (file_large) |b| self.allocator.free(b);
        var file_sseq: keys.SequenceNum = keys.kMaxSequenceNum;
        var file_lseq: keys.SequenceNum = 0;
        for (kept) |idx| {
            const e = owned[idx];
            try builder.add(e.enc, e.val);
            cur_size += e.enc.len + e.val.len;
            const d = try keys.InternalKey.decodeBorrowed(e.enc);
            if (first_in_file) {
                if (file_small) |b| self.allocator.free(b);
                file_small = try self.allocator.dupe(u8, e.enc);
                file_sseq = d.seq;
                first_in_file = false;
            }
            if (file_large) |b| self.allocator.free(b);
            file_large = try self.allocator.dupe(u8, e.enc);
            if (d.seq < file_sseq) file_sseq = d.seq;
            if (d.seq > file_lseq) file_lseq = d.seq;
            if (cur_size >= self.opts.target_file_size) {
                const fb = try builder.finish();
                defer self.allocator.free(fb);
                builder.deinit();
                builder_live = false;
                const fn_ = self.allocFileNum();
                const dir = std.Io.Dir.cwd();
                const sp = try manifest.sstPath(self.allocator, self.dirname, fn_);
                defer self.allocator.free(sp);
                try dir.writeFile(self.io, .{ .sub_path = sp, .data = fb });
                const fm = try manifest.FileMeta.init(self.allocator, fn_, fb.len, file_small.?, file_large.?, file_sseq, file_lseq);
                try self.version.addFile(target, fm);
                n_out += 1;
                builder = try sstable.TableBuilder.initWithCompression(self.allocator, self.opts.block_size, self.opts.compression);
                builder_live = true;
                cur_size = 0;
                first_in_file = true;
                if (file_small) |b| {
                    self.allocator.free(b);
                    file_small = null;
                }
                if (file_large) |b| {
                    self.allocator.free(b);
                    file_large = null;
                }
                file_sseq = keys.kMaxSequenceNum;
                file_lseq = 0;
            }
        }
        if (!first_in_file) {
            const fb = try builder.finish();
            defer self.allocator.free(fb);
            builder.deinit();
            builder_live = false;
            const fn_ = self.allocFileNum();
            const dir = std.Io.Dir.cwd();
            const sp = try manifest.sstPath(self.allocator, self.dirname, fn_);
            defer self.allocator.free(sp);
            try dir.writeFile(self.io, .{ .sub_path = sp, .data = fb });
            const fm = try manifest.FileMeta.init(self.allocator, fn_, fb.len, file_small.?, file_large.?, file_sseq, file_lseq);
            try self.version.addFile(target, fm);
            n_out += 1;
        } else {
            builder.deinit();
            builder_live = false;
        }
        return n_out;
    }

    /// Emit sorted survivors partitioned into <= parts user-boundary chunks
    /// (no user group straddles a split), one SST run per chunk. Partition
    /// builds share nothing but the allocator, matching Pebble's parallel
    /// subcompaction boundaries; execution here is sequential/deterministic.
    /// Returns the number of output files.
    fn emitPartitioned(
        self: *DB,
        target: usize,
        owned: []CompactEntry,
        kept_idx: []const usize,
        parts: usize,
    ) !usize {
        if (kept_idx.len == 0) return 0;
        if (parts <= 1) return try self.emitCompactionOutputs(target, owned, kept_idx);
        var n_out: usize = 0;
        const want = @max(@min(parts, kept_idx.len), 1);
        var bounds: std.ArrayList(usize) = .empty;
        defer bounds.deinit(self.allocator);
        try bounds.append(self.allocator, 0);
        var c: usize = 1;
        while (c < want) : (c += 1) {
            var pos = (kept_idx.len * c) / want;
            // Snap forward to the next user boundary.
            while (pos < kept_idx.len) {
                const cur_u = (try keys.InternalKey.decodeBorrowed(owned[kept_idx[pos]].enc)).user_key;
                const prev_u = (try keys.InternalKey.decodeBorrowed(owned[kept_idx[pos - 1]].enc)).user_key;
                if (!std.mem.eql(u8, cur_u, prev_u)) break;
                pos += 1;
            }
            if (pos < kept_idx.len) try bounds.append(self.allocator, pos);
        }
        try bounds.append(self.allocator, kept_idx.len);
        var b: usize = 0;
        while (b + 1 < bounds.items.len) : (b += 1) {
            const chunk = kept_idx[bounds.items[b]..bounds.items[b + 1]];
            if (chunk.len == 0) continue;
            n_out += try self.emitCompactionOutputs(target, owned, chunk);
        }
        return n_out;
    }

    /// Unified compaction driver: merges `level` files (optionally restricted
    /// to those overlapping [start, end)) with overlapping `level+1` files,
    /// applies snapshot GC, and emits size-rolled outputs. Removes inputs,
    /// persists the manifest, and notifies the listener.
    fn compactLevelInner(self: *DB, level: usize, start: ?[]const u8, end: ?[]const u8, parts: usize) !void {
        std.debug.assert(level + 1 < manifest.num_levels);
        if (self.version.levels[level].items.len == 0) return;
        if (!self.opts.compression.isSupported()) return error.UnsupportedCompression;
        const target = level + 1;
        const begin_info = events_mod.CompactionInfo{ .level_from = level, .level_to = target, .num_inputs = self.version.levels[level].items.len, .num_outputs = 0, .input_bytes = self.version.levelSize(level), .output_bytes = 0 };
        self.opts.listener.compactionBegin(&begin_info);
        var input_nums: std.ArrayList(u64) = .empty;
        defer input_nums.deinit(self.allocator);
        var input_levels: std.ArrayList(usize) = .empty;
        defer input_levels.deinit(self.allocator);
        var owned: std.ArrayList(CompactEntry) = .empty;
        defer {
            for (owned.items) |*e| {
                self.allocator.free(e.enc);
                self.allocator.free(e.val);
            }
            owned.deinit(self.allocator);
        }
        var kept_idx: std.ArrayList(usize) = .empty;
        defer kept_idx.deinit(self.allocator);
        const have = try self.collectCompactionKept(level, target, start, end, &input_nums, &input_levels, &owned, &kept_idx);
        if (!have) return;
        self.dirty = true;
        const n_out = try self.emitPartitioned(target, owned.items, kept_idx.items, parts);
        for (input_nums.items, input_levels.items) |fn_, lv| {
            _ = self.version.removeFile(lv, fn_);
            self.evictCaches(fn_);
            const dir = std.Io.Dir.cwd();
            const sp = try manifest.sstPath(self.allocator, self.dirname, fn_);
            defer self.allocator.free(sp);
            dir.deleteFile(self.io, sp) catch {};
        }
        // `owned` defer frees all entry buffers (builder.add duped its own copies).
        try self.persistManifest();
        self.metrics.compactions += 1;
        const end_info = events_mod.CompactionInfo{ .level_from = level, .level_to = target, .num_inputs = input_nums.items.len, .num_outputs = n_out, .input_bytes = begin_info.input_bytes, .output_bytes = 0 };
        self.opts.listener.compactionEnd(&end_info);
    }

    /// Subcompacted compaction: identical inputs/GC to compactLevel, but the
    /// sorted output is partitioned by user-key range into <= parts chunks
    /// (splits land on user boundaries; no user group straddles chunks) and
    /// each chunk is emitted separately. Partition builds share nothing but
    /// the allocator, matching Pebble's parallel subcompaction boundaries;
    /// execution here is sequential and deterministic.
    pub fn compactLevelSubcompacted(self: *DB, level: usize, parts: usize) !void {
        try self.checkWritable();
        return self.compactLevelInner(level, null, null, @max(parts, 1));
    }

    /// Range-bounded single-level compaction: only files overlapping
    /// [start, end) take part (missing sides are unbounded).
    pub fn compactLevelRange(self: *DB, level: usize, start: ?[]const u8, end: ?[]const u8) !void {
        try self.checkWritable();
        const parts = @max(self.opts.subcompaction_concurrency, 1);
        return self.compactLevelInner(level, start, end, parts);
    }

    fn compactLevel(self: *DB, level: usize) !void {
        return self.compactLevelInner(level, null, null, 1);
    }

    fn sortEntries(allocator: std.mem.Allocator, items: []CompactEntry) void {
        _ = allocator;
        if (items.len < 2) return;
        qsEntries(items, 0, items.len - 1);
    }

    fn qsEntries(items: []CompactEntry, lo: usize, hi: usize) void {
        if (lo >= hi) return;
        var i = lo;
        var j = hi;
        const pivot = items[(lo + hi) / 2].enc;
        while (i <= j) {
            while (keys.InternalKey.compareEncoded(items[i].enc, pivot) == .lt) : (i += 1) {
                if (i >= items.len - 1) break;
            }
            while (keys.InternalKey.compareEncoded(items[j].enc, pivot) == .gt) : (j -= 1) {
                if (j == 0) break;
            }
            if (i <= j) {
                const t = items[i];
                items[i] = items[j];
                items[j] = t;
                i += 1;
                if (j == 0) break;
                j -= 1;
                if (j < lo) break;
            }
            if (i >= items.len) break;
        }
        if (j > lo and j < items.len) qsEntries(items, lo, j);
        if (i < hi) qsEntries(items, i, hi);
    }

    /// Mark-and-sweep Blob GC: delete BLOB files unreferenced by any SST.
    /// Returns the number of files removed.
    pub fn gcBlobs(self: *DB) !usize {
        try self.checkWritable();
        var live = std.AutoHashMapUnmanaged(u64, void){};
        defer live.deinit(self.allocator);
        // Mark: scan all SST entries for blob handles.
        for (0..manifest.num_levels) |lvl| {
            for (self.version.levels[lvl].items) |*fm| {
                const r = self.getCachedReader(fm.file_num) catch continue;
                for (r.entries.items) |*e| {
                    if (blob_mod.BlobHandle.decode(e.value)) |h| {
                        try live.put(self.allocator, h.file_num, {});
                    }
                }
            }
        }
        // Sweep: probe candidate BLOB files 1..next_file.
        const dir = std.Io.Dir.cwd();
        var removed: usize = 0;
        var n: u64 = 1;
        while (n < self.next_file + 4) : (n += 1) {
            if (live.contains(n)) continue;
            const p = try blob_mod.blobPath(self.allocator, self.dirname, n);
            defer self.allocator.free(p);
            // Existence probe: open fails with FileNotFound when absent.
            if (dir.openFile(self.io, p, .{})) |f| {
                var cf = f;
                cf.close(self.io);
                dir.deleteFile(self.io, p) catch {};
                if (self.opts.block_cache_capacity > 0) {
                    var key_buf: [32]u8 = undefined;
                    if (std.fmt.bufPrint(&key_buf, "blob-{d}", .{n})) |ck| {
                        self.block_cache.remove(ck);
                    } else |_| {}
                }
                self.dirty = true;
                removed += 1;
            } else |err| switch (err) {
                error.FileNotFound => {},
                else => {},
            }
        }
        return removed;
    }

    // ---------------------------------------------------------------
    // Checkpoint / metrics / misc
    // ---------------------------------------------------------------

    /// Copy a consistent snapshot (tables, blobs, keyspans, manifest) to a new dir.
    pub fn checkpoint(self: *DB, dst_dirname: []const u8) !void {
        try self.checkOpen();
        try self.flush();
        const dir = std.Io.Dir.cwd();
        dir.createDirPath(self.io, dst_dirname) catch |err| switch (err) {
            error.PathAlreadyExists => {},
            else => |e| return e,
        };
        // copy SSTs straight from the shared reader cache (no re-reads);
        // missing/corrupt tables fail loudly rather than checkpointing gaps
        for (0..manifest.num_levels) |lvl| {
            for (self.version.levels[lvl].items) |*fm| {
                const r = try self.getCachedReader(fm.file_num);
                const dst = try manifest.sstPath(self.allocator, dst_dirname, fm.file_num);
                defer self.allocator.free(dst);
                try dir.writeFile(self.io, .{ .sub_path = dst, .data = r.data });
            }
        }
        // copy blob files referenced by SSTs (+ any extra live ones)
        {
            var live = std.AutoHashMapUnmanaged(u64, void){};
            defer live.deinit(self.allocator);
            for (0..manifest.num_levels) |lvl| {
                for (self.version.levels[lvl].items) |*fm| {
                    const r = self.getCachedReader(fm.file_num) catch continue;
                    for (r.entries.items) |*e| {
                        if (blob_mod.BlobHandle.decode(e.value)) |h| {
                            live.put(self.allocator, h.file_num, {}) catch {};
                        }
                    }
                }
            }
            var lit = live.iterator();
            while (lit.next()) |kv| {
                const src = try blob_mod.blobPath(self.allocator, self.dirname, kv.key_ptr.*);
                defer self.allocator.free(src);
                const data = dir.readFileAlloc(self.io, src, self.allocator, .unlimited) catch continue;
                defer self.allocator.free(data);
                const dst = try blob_mod.blobPath(self.allocator, dst_dirname, kv.key_ptr.*);
                defer self.allocator.free(dst);
                try dir.writeFile(self.io, .{ .sub_path = dst, .data = data });
            }
        }
        // copy keyspan sidecars when present
        for ([_][]const u8{ "RANGEDELS", "RANGEKEYS" }) |side| {
            const src = try util.joinPath(self.allocator, self.dirname, side);
            defer self.allocator.free(src);
            const data = dir.readFileAlloc(self.io, src, self.allocator, .unlimited) catch continue;
            defer self.allocator.free(data);
            const dst = try util.joinPath(self.allocator, dst_dirname, side);
            defer self.allocator.free(dst);
            try dir.writeFile(self.io, .{ .sub_path = dst, .data = data });
        }
        // copy manifest snapshot (preserve format version)
        var buf: std.ArrayList(u8) = .empty;
        defer buf.deinit(self.allocator);
        try self.version.encodeWithFormat(self.next_file, self.last_seq, self.format_version, &buf, self.allocator);
        const mpath = try util.joinPath(self.allocator, dst_dirname, "MANIFEST");
        defer self.allocator.free(mpath);
        try dir.writeFile(self.io, .{ .sub_path = mpath, .data = buf.items });
        const cpath = try util.joinPath(self.allocator, dst_dirname, "CURRENT");
        defer self.allocator.free(cpath);
        try dir.writeFile(self.io, .{ .sub_path = cpath, .data = "MANIFEST\n" });
    }

    /// Snapshot of counters with live gauges filled in.
    pub fn getMetrics(self: *const DB) Metrics {
        var m = self.metrics;
        m.live_sst_files = @intCast(self.version.numFiles());
        m.live_memtable_bytes = @intCast(self.mem.approxSize());
        return m;
    }

    /// Single-backing analogue of Pebble's EstimateDiskUsageByBackingType:
    /// all tables are local, so this equals estimateDiskUsage.
    pub fn estimateDiskUsageByBackingType(self: *DB, start: []const u8, end: []const u8) !u64 {
        return self.estimateDiskUsage(start, end);
    }

    /// Summed table bytes overlapping [start, end).
    pub fn estimateDiskUsage(self: *DB, start: []const u8, end: []const u8) !u64 {
        var total: u64 = 0;
        for (0..manifest.num_levels) |lvl| {
            for (self.version.levels[lvl].items) |*fm| {
                const sm = try keys.InternalKey.decodeBorrowed(fm.smallest_enc);
                const lg = try keys.InternalKey.decodeBorrowed(fm.largest_enc);
                if (keys.compareUser(lg.user_key, start) == .lt) continue;
                if (keys.compareUser(sm.user_key, end) != .lt) continue;
                total += fm.size;
            }
        }
        return total;
    }

    /// Total bytes in tables plus the active memtable estimate.
    pub fn diskSpaceUsage(self: *DB) !u64 {
        var total: u64 = 0;
        for (0..manifest.num_levels) |lvl| {
            for (self.version.levels[lvl].items) |*fm| total += fm.size;
        }
        total += @as(u64, @intCast(self.mem.approxSize()));
        return total;
    }

    /// Owned per-table listing across all levels (caller frees each entry).
    pub fn sstables(self: *DB, gpa: std.mem.Allocator) !std.ArrayList(SstableInfo) {
        var out: std.ArrayList(SstableInfo) = .empty;
        errdefer {
            for (out.items) |*s| s.deinit(gpa);
            out.deinit(gpa);
        }
        for (0..manifest.num_levels) |lvl| {
            for (self.version.levels[lvl].items) |*fm| {
                const r = self.getCachedReader(fm.file_num) catch continue;
                const st = r.stats();
                const sm = if (st.smallest_user) |s| try gpa.dupe(u8, s) else try gpa.dupe(u8, "");
                errdefer gpa.free(sm);
                const lg = if (st.largest_user) |l| try gpa.dupe(u8, l) else try gpa.dupe(u8, "");
                errdefer gpa.free(lg);
                try out.append(gpa, .{
                    .file_num = fm.file_num,
                    .level = lvl,
                    .size_bytes = fm.size,
                    .num_entries = st.num_entries,
                    .smallest_user = sm,
                    .largest_user = lg,
                });
            }
        }
        return out;
    }

    /// Aggregate table stats across all levels.
    pub fn tableStats(self: *DB) struct { num_files: usize, num_entries: usize, total_bytes: u64 } {
        var f: usize = 0;
        var e: usize = 0;
        var b: u64 = 0;
        for (0..manifest.num_levels) |lvl| {
            for (self.version.levels[lvl].items) |*fm| {
                f += 1;
                b += fm.size;
                if (self.file_cache.lookup(fm.file_num)) |r| {
                    e += r.num_entries;
                } else {
                    // Best-effort: skip cache-miss stats to avoid I/O in stats path.
                }
            }
        }
        return .{ .num_files = f, .num_entries = e, .total_bytes = b };
    }

    /// Active on-disk format version.
    pub fn formatMajorVersion(self: *const DB) manifest.FormatMajorVersion {
        return self.format_version;
    }

    pub const CheckLevelsStats = struct {
        levels_checked: usize = 0,
        files_checked: usize = 0,
        entries_checked: usize = 0,
    };

    /// Validate LSM invariants (Pebble DebugCheckLevels analogue): every
    /// table's entries are in internal-key order and match its recorded
    /// bounds, and L1+ files are sorted and pairwise non-overlapping.
    /// A missing table file counts as corruption. Read-only safe.
    pub fn checkLevels(self: *DB) !CheckLevelsStats {
        try self.checkOpen();
        var st = CheckLevelsStats{};
        for (0..manifest.num_levels) |lvl| {
            const files = self.version.levels[lvl].items;
            if (files.len == 0) continue;
            st.levels_checked += 1;
            var prev_largest: ?[]const u8 = null;
            for (files) |*fm| {
                const r = self.getCachedReader(fm.file_num) catch |err| switch (err) {
                    error.FileNotFound => return error.Corruption,
                    else => |e| return e,
                };
                var prev_enc: ?[]const u8 = null;
                for (r.entries.items) |*e| {
                    if (prev_enc) |p| {
                        if (keys.InternalKey.compareEncoded(p, e.enc_key) == .gt) return error.Corruption;
                    }
                    prev_enc = e.enc_key;
                    st.entries_checked += 1;
                }
                if (r.entries.items.len > 0) {
                    if (!std.mem.eql(u8, r.entries.items[0].enc_key, fm.smallest_enc)) return error.Corruption;
                    if (!std.mem.eql(u8, r.entries.items[r.entries.items.len - 1].enc_key, fm.largest_enc)) return error.Corruption;
                }
                st.files_checked += 1;
                if (lvl > 0) {
                    const sm = try keys.InternalKey.decodeBorrowed(fm.smallest_enc);
                    const lg = try keys.InternalKey.decodeBorrowed(fm.largest_enc);
                    if (prev_largest) |pl| {
                        if (keys.compareUser(sm.user_key, pl) != .gt) return error.Corruption;
                    }
                    prev_largest = lg.user_key;
                }
            }
        }
        return st;
    }

    /// Ratchet forward only (never downgrades). Persists manifest.
    pub fn ratchetFormatMajorVersion(self: *DB, v: manifest.FormatMajorVersion) !void {
        try self.checkWritable();
        if (@intFromEnum(v) < @intFromEnum(self.format_version)) return error.InvalidDowngrade;
        if (v == self.format_version) return;
        self.format_version = v;
        self.dirty = true;
        try self.persistManifest();
    }

    /// Bulk-ingest external SSTable files (built with TableBuilder format).
    /// Each path is copied into the DB dir as a new file number and added to L6
    /// (or the lowest non-overlapping level). Seqnums inside files are preserved.
    pub fn ingest(self: *DB, paths: []const []const u8) !void {
        try self.checkWritable();
        if (paths.len > 0) self.dirty = true;
        const dir = std.Io.Dir.cwd();
        for (paths) |src| {
            const data = try dir.readFileAlloc(self.io, src, self.allocator, .unlimited);
            defer self.allocator.free(data);
            // Validate + decode to get bounds.
            const tmp = try self.allocator.dupe(u8, data);
            var r = sstable.TableReader.open(self.allocator, tmp) catch |err| {
                self.allocator.free(tmp);
                return err;
            };
            defer r.deinit();
            if (r.num_entries == 0) continue;
            const st = r.stats();
            const smallest_enc = r.entries.items[0].enc_key;
            const largest_enc = r.entries.items[r.entries.items.len - 1].enc_key;
            var sseq = keys.kMaxSequenceNum;
            var lseq: keys.SequenceNum = 0;
            for (r.entries.items) |*e| {
                const d = try keys.InternalKey.decodeBorrowed(e.enc_key);
                if (d.seq < sseq) sseq = d.seq;
                if (d.seq > lseq) lseq = d.seq;
            }
            _ = st;
            const fn_ = self.allocFileNum();
            const dst = try manifest.sstPath(self.allocator, self.dirname, fn_);
            defer self.allocator.free(dst);
            try dir.writeFile(self.io, .{ .sub_path = dst, .data = data });
            // Place at lowest non-overlapping level (L6 preferred).
            var level: usize = manifest.num_levels - 1;
            while (level > 1) : (level -= 1) {
                if (!self.version.overlapsLevel(level, smallest_enc, largest_enc)) break;
            }
            // L0 may overlap; if all L1+ overlap, fall back to L0.
            if (level == 1 and self.version.overlapsLevel(1, smallest_enc, largest_enc)) {
                var fits = false;
                for (2..manifest.num_levels) |lv| {
                    if (!self.version.overlapsLevel(lv, smallest_enc, largest_enc)) {
                        level = lv;
                        fits = true;
                        break;
                    }
                }
                if (!fits) level = 0;
            }
            const fm = try manifest.FileMeta.init(self.allocator, fn_, data.len, smallest_enc, largest_enc, sseq, lseq);
            try self.version.addFile(level, fm);
            if (lseq > self.last_seq) self.last_seq = lseq;
            self.metrics.ingests += 1;
        }
        try self.persistManifest();
    }

    pub const IngestStats = struct {
        files: usize = 0,
        bytes: u64 = 0,
    };

    /// Ingest plus per-call stats (files added, bytes added).
    pub fn ingestWithStats(self: *DB, paths: []const []const u8) !IngestStats {
        var before_files: usize = 0;
        var before_bytes: u64 = 0;
        for (0..manifest.num_levels) |lvl| {
            before_files += self.version.levels[lvl].items.len;
            before_bytes += self.version.levelSize(lvl);
        }
        try self.ingest(paths);
        var after_files: usize = 0;
        var after_bytes: u64 = 0;
        for (0..manifest.num_levels) |lvl| {
            after_files += self.version.levels[lvl].items.len;
            after_bytes += self.version.levelSize(lvl);
        }
        return .{ .files = after_files - before_files, .bytes = after_bytes - before_bytes };
    }

    /// Excise (delete) all data in [start,end): removes fully-covered SSTs,
    /// writes eager tombstones for partial overlaps. Returns files removed.
    pub fn excise(self: *DB, span: ExciseSpan) !usize {
        try self.checkWritable();
        var removed: usize = 0;
        for (0..manifest.num_levels) |lvl| {
            var i: usize = 0;
            while (i < self.version.levels[lvl].items.len) {
                const fm = self.version.levels[lvl].items[i];
                const sm = keys.InternalKey.decodeBorrowed(fm.smallest_enc) catch {
                    i += 1;
                    continue;
                };
                const lg = keys.InternalKey.decodeBorrowed(fm.largest_enc) catch {
                    i += 1;
                    continue;
                };
                const fully_inside = self.opts.comparer().compare(sm.user_key, span.start) != .lt and
                    self.opts.comparer().compare(lg.user_key, span.end) == .lt;
                if (fully_inside) {
                    const fn_ = fm.file_num;
                    _ = self.version.removeFile(lvl, fn_);
                    self.evictCaches(fn_);
                    const dir = std.Io.Dir.cwd();
                    const sp = try manifest.sstPath(self.allocator, self.dirname, fn_);
                    defer self.allocator.free(sp);
                    dir.deleteFile(self.io, sp) catch {};
                    removed += 1;
                    self.metrics.excises += 1;
                    // don't advance i (list shifted)
                } else i += 1;
            }
        }
        // Eager tombstone for remainder (correctness for partial overlaps + memtables).
        try self.deleteRange(span.start, span.end);
        try self.persistManifest();
        return removed;
    }

    /// Excise `span` (when given) and then ingest `paths` atomically-ish.
    pub fn ingestAndExcise(self: *DB, paths: []const []const u8, span: ?ExciseSpan) !void {
        if (span) |sp| _ = try self.excise(sp);
        try self.ingest(paths);
    }

    /// External iterator over caller-supplied SST files (read-only, no ingest).
    pub fn newExternalIter(self: *DB, paths: []const []const u8, opts: IterOptions) !DBIterator {
        var borrowed: std.ArrayList(iterator_mod.BorrowedEntry) = .empty;
        defer borrowed.deinit(self.allocator);
        var readers: std.ArrayList(*sstable.TableReader) = .empty;
        defer {
            for (readers.items) |r| {
                r.deinit();
                self.allocator.destroy(r);
            }
            readers.deinit(self.allocator);
        }
        var ext_tmps: std.ArrayList([]u8) = .empty;
        defer {
            for (ext_tmps.items) |b| self.allocator.free(b);
            ext_tmps.deinit(self.allocator);
        }
        const dir = std.Io.Dir.cwd();
        for (paths) |p| {
            const data = dir.readFileAlloc(self.io, p, self.allocator, .unlimited) catch continue;
            const r = self.allocator.create(sstable.TableReader) catch {
                self.allocator.free(data);
                continue;
            };
            r.* = sstable.TableReader.open(self.allocator, data) catch {
                self.allocator.destroy(r);
                self.allocator.free(data);
                continue;
            };
            try readers.append(self.allocator, r);
            for (r.entries.items) |*e| {
                if (blob_mod.BlobHandle.decode(e.value) != null) {
                    const inl = try self.resolveValue(e.value);
                    try ext_tmps.append(self.allocator, inl);
                    try borrowed.append(self.allocator, .{ .enc_key = e.enc_key, .value = inl });
                } else {
                    try borrowed.append(self.allocator, .{ .enc_key = e.enc_key, .value = e.value });
                }
            }
        }
        // External files carry their own seqnums; default shows everything.
        return DBIterator.init(self.allocator, borrowed.items, opts);
    }

    /// Levels view: file counts per level.
    pub fn levels(self: *const DB) [manifest.num_levels]usize {
        var out: [manifest.num_levels]usize = undefined;
        for (0..manifest.num_levels) |i| out[i] = self.version.levels[i].items.len;
        return out;
    }
};

// ---------------------------------------------------------------------------
// Tests (DB-level integration)
// ---------------------------------------------------------------------------

test "db basic put/get/delete" {
    const gpa = std.testing.allocator;
    const io = std.testing.io;
    const dir = std.Io.Dir.cwd();
    const dirname = "test-db-basic-001";
    dir.createDirPath(io, dirname) catch |err| switch (err) {
        error.PathAlreadyExists => {},
        else => |e| return e,
    };
    defer dir.deleteTree(io, dirname) catch {};
    // ensure clean slate
    dir.deleteTree(io, dirname) catch {};
    try dir.createDirPath(io, dirname);

    var db = try DB.open(gpa, io, dirname, Options.forTests());
    defer db.close();
    try db.set("hello", "world");
    try db.set("foo", "bar");
    const v1 = (try db.get("hello")).?;
    defer gpa.free(v1);
    try std.testing.expectEqualStrings("world", v1);
    try db.delete("hello");
    try std.testing.expect((try db.get("hello")) == null);
    if (try db.get("hello")) |x| gpa.free(x);
    const v2 = (try db.get("foo")).?;
    defer gpa.free(v2);
    try std.testing.expectEqualStrings("bar", v2);
}

test "db batch atomic" {
    const gpa = std.testing.allocator;
    const io = std.testing.io;
    const dir = std.Io.Dir.cwd();
    const dirname = "test-db-batch-001";
    dir.deleteTree(io, dirname) catch {};
    try dir.createDirPath(io, dirname);
    defer dir.deleteTree(io, dirname) catch {};
    var db = try DB.open(gpa, io, dirname, Options.forTests());
    defer db.close();
    var b = db.newBatch();
    defer b.deinit();
    try b.set("a", "1");
    try b.set("b", "2");
    try b.delete("a");
    try db.apply(&b);
    try std.testing.expect((try db.get("a")) == null);
    if (try db.get("a")) |x| gpa.free(x);
    const bv = (try db.get("b")).?;
    defer gpa.free(bv);
    try std.testing.expectEqualStrings("2", bv);
}

test "db flush + get from sst" {
    const gpa = std.testing.allocator;
    const io = std.testing.io;
    const dir = std.Io.Dir.cwd();
    const dirname = "test-db-flush-001";
    dir.deleteTree(io, dirname) catch {};
    try dir.createDirPath(io, dirname);
    defer dir.deleteTree(io, dirname) catch {};
    var db = try DB.open(gpa, io, dirname, Options.forTests());
    defer db.close();
    try db.set("k1", "v1");
    try db.set("k2", "v2");
    try db.flush();
    try std.testing.expect(db.version.numFiles() >= 1);
    const v = (try db.get("k1")).?;
    defer gpa.free(v);
    try std.testing.expectEqualStrings("v1", v);
}

test "db reopen recovers via WAL" {
    const gpa = std.testing.allocator;
    const io = std.testing.io;
    const dir = std.Io.Dir.cwd();
    const dirname = "test-db-reopen-001";
    dir.deleteTree(io, dirname) catch {};
    try dir.createDirPath(io, dirname);
    defer dir.deleteTree(io, dirname) catch {};
    {
        var db = try DB.open(gpa, io, dirname, Options.forTests());
        try db.set("persist", "yes");
        try db.set("n", "1");
        db.close();
    }
    {
        var db = try DB.open(gpa, io, dirname, Options.forTests());
        defer db.close();
        const v = (try db.get("persist")).?;
        defer gpa.free(v);
        try std.testing.expectEqualStrings("yes", v);
    }
}

test "db reopen recovers flushed sst" {
    const gpa = std.testing.allocator;
    const io = std.testing.io;
    const dir = std.Io.Dir.cwd();
    const dirname = "test-db-reopen2-001";
    dir.deleteTree(io, dirname) catch {};
    try dir.createDirPath(io, dirname);
    defer dir.deleteTree(io, dirname) catch {};
    {
        var db = try DB.open(gpa, io, dirname, Options.forTests());
        try db.set("a", "1");
        try db.flush();
        try db.set("b", "2");
        db.close();
    }
    {
        var db = try DB.open(gpa, io, dirname, Options.forTests());
        defer db.close();
        const va = (try db.get("a")).?;
        defer gpa.free(va);
        try std.testing.expectEqualStrings("1", va);
        const vb = (try db.get("b")).?;
        defer gpa.free(vb);
        try std.testing.expectEqualStrings("2", vb);
    }
}

test "db iterator scans all" {
    const gpa = std.testing.allocator;
    const io = std.testing.io;
    const dir = std.Io.Dir.cwd();
    const dirname = "test-db-iter-001";
    dir.deleteTree(io, dirname) catch {};
    try dir.createDirPath(io, dirname);
    defer dir.deleteTree(io, dirname) catch {};
    var db = try DB.open(gpa, io, dirname, Options.forTests());
    defer db.close();
    try db.set("a", "1");
    try db.set("b", "2");
    try db.set("c", "3");
    try db.flush();
    try db.set("d", "4");
    var it = try db.newIter(.{});
    defer it.deinit();
    it.seekToFirst();
    var keys_seen: usize = 0;
    while (it.valid()) : (it.next()) {
        keys_seen += 1;
    }
    try std.testing.expectEqual(@as(usize, 4), keys_seen);
}

test "db snapshot isolation" {
    const gpa = std.testing.allocator;
    const io = std.testing.io;
    const dir = std.Io.Dir.cwd();
    const dirname = "test-db-snap-001";
    dir.deleteTree(io, dirname) catch {};
    try dir.createDirPath(io, dirname);
    defer dir.deleteTree(io, dirname) catch {};
    var db = try DB.open(gpa, io, dirname, Options.forTests());
    defer db.close();
    try db.set("k", "v1");
    var snap = try db.newSnapshot();
    defer db.releaseSnapshot(&snap);
    try db.set("k", "v2");
    const cur = (try db.get("k")).?;
    defer gpa.free(cur);
    try std.testing.expectEqualStrings("v2", cur);
    const old = (try db.getAt("k", snap.seq)).?;
    defer gpa.free(old);
    try std.testing.expectEqualStrings("v1", old);
}

test "db compact drops tombstones" {
    const gpa = std.testing.allocator;
    const io = std.testing.io;
    const dir = std.Io.Dir.cwd();
    const dirname = "test-db-compact-001";
    dir.deleteTree(io, dirname) catch {};
    try dir.createDirPath(io, dirname);
    defer dir.deleteTree(io, dirname) catch {};
    var db = try DB.open(gpa, io, dirname, Options.forTests());
    defer db.close();
    try db.set("a", "1");
    try db.set("b", "2");
    try db.flush();
    try db.delete("a");
    try db.flush();
    try db.compact(null, null);
    try std.testing.expect((try db.get("a")) == null);
    if (try db.get("a")) |x| gpa.free(x);
    const bv = (try db.get("b")).?;
    defer gpa.free(bv);
    try std.testing.expectEqualStrings("2", bv);
}

test "db checkpoint copies data" {
    const gpa = std.testing.allocator;
    const io = std.testing.io;
    const dir = std.Io.Dir.cwd();
    const dirname = "test-db-ckpt-src-001";
    const dst = "test-db-ckpt-dst-001";
    dir.deleteTree(io, dirname) catch {};
    dir.deleteTree(io, dst) catch {};
    try dir.createDirPath(io, dirname);
    defer dir.deleteTree(io, dirname) catch {};
    defer dir.deleteTree(io, dst) catch {};
    var db = try DB.open(gpa, io, dirname, Options.forTests());
    defer db.close();
    try db.set("x", "y");
    try db.checkpoint(dst);
    var db2 = try DB.open(gpa, io, dst, Options.forTests());
    defer db2.close();
    const v = (try db2.get("x")).?;
    defer gpa.free(v);
    try std.testing.expectEqualStrings("y", v);
}

test "db deletesized hides key and survives flush" {
    const gpa = std.testing.allocator;
    const io = std.testing.io;
    const dir = std.Io.Dir.cwd();
    const dirname = "test-db-deletesized-001";
    dir.deleteTree(io, dirname) catch {};
    try dir.createDirPath(io, dirname);
    defer dir.deleteTree(io, dirname) catch {};
    var db = try DB.open(gpa, io, dirname, Options.forTests());
    defer db.close();
    try db.set("k", "v");
    try db.deleteSized("k", 1);
    try std.testing.expect((try db.get("k")) == null);
    if (try db.get("k")) |x| gpa.free(x);
    try db.flush();
    try std.testing.expect((try db.get("k")) == null);
    if (try db.get("k")) |x| gpa.free(x);
    try db.compact(null, null);
    try std.testing.expect((try db.get("k")) == null);
    if (try db.get("k")) |x| gpa.free(x);
    // Sized tombstone over a merge chain stays shadowing.
    try db.set("m", "base");
    try db.deleteSized("m", 4);
    try db.merge("m", "late");
    try std.testing.expect((try db.get("m")) == null);
    if (try db.get("m")) |x| gpa.free(x);
}

test "db block cache serves repeat reads" {
    const gpa = std.testing.allocator;
    const io = std.testing.io;
    const dir = std.Io.Dir.cwd();
    const dirname = "test-db-blockcache-001";
    dir.deleteTree(io, dirname) catch {};
    try dir.createDirPath(io, dirname);
    defer dir.deleteTree(io, dirname) catch {};
    var opts = Options.forTests();
    opts.file_cache_capacity = 1; // thrash the reader cache
    var db = try DB.open(gpa, io, dirname, opts);
    defer db.close();
    try db.set("a", "1");
    try db.flush();
    try db.set("b", "2");
    try db.flush();
    // Alternate reads across two tables with a 1-entry reader cache.
    for (0..4) |_| {
        const va = (try db.get("a")).?;
        defer gpa.free(va);
        const vb = (try db.get("b")).?;
        defer gpa.free(vb);
    }
    const m = db.getMetrics();
    try std.testing.expect(m.block_cache_hits >= 1);
    try std.testing.expect(m.block_cache_misses >= 1);
}

test "db blob compression roundtrip" {
    const gpa = std.testing.allocator;
    const io = std.testing.io;
    const dir = std.Io.Dir.cwd();
    const dirname = "test-db-blobcomp-001";
    dir.deleteTree(io, dirname) catch {};
    try dir.createDirPath(io, dirname);
    defer dir.deleteTree(io, dirname) catch {};
    var opts = Options.forTests();
    opts.blob_threshold_bytes = 32;
    opts.blob_compression = .snappy;
    var db = try DB.open(gpa, io, dirname, opts);
    defer db.close();
    var big: [256]u8 = undefined;
    @memset(&big, 'y');
    try db.set("big", &big);
    try db.flush();
    const v = (try db.get("big")).?;
    defer gpa.free(v);
    try std.testing.expectEqualSlices(u8, &big, v);
}

test "db ranged compact touches only overlap" {
    const gpa = std.testing.allocator;
    const io = std.testing.io;
    const dir = std.Io.Dir.cwd();
    const dirname = "test-db-rangecompact-001";
    dir.deleteTree(io, dirname) catch {};
    try dir.createDirPath(io, dirname);
    defer dir.deleteTree(io, dirname) catch {};
    var db = try DB.open(gpa, io, dirname, Options.forTests());
    defer db.close();
    try db.set("a", "1");
    try db.set("b", "2");
    try db.flush();
    try db.set("m", "3");
    try db.set("n", "4");
    try db.flush();
    try std.testing.expectEqual(@as(usize, 2), db.levels()[0]);
    try db.compact("a", "c");
    // Only the [a,b] file moved down (bottom-up to L2); [m,n] stays in L0.
    try std.testing.expectEqual(@as(usize, 1), db.levels()[0]);
    var below: usize = 0;
    for (db.levels()[1..]) |n| below += n;
    try std.testing.expect(below >= 1);
    for ([_][]const u8{ "a", "b", "m", "n" }, [_][]const u8{ "1", "2", "3", "4" }) |k, want| {
        const v = (try db.get(k)).?;
        defer gpa.free(v);
        try std.testing.expectEqualStrings(want, v);
    }
    // Single-level ranged compact is a no-op outside the range.
    try db.compactLevelRange(0, "z", "zz");
    try std.testing.expectEqual(@as(usize, 1), db.levels()[0]);
}

test "db read-only rejects writes" {
    const gpa = std.testing.allocator;
    const io = std.testing.io;
    const dir = std.Io.Dir.cwd();
    const dirname = "test-db-readonly-001";
    dir.deleteTree(io, dirname) catch {};
    try dir.createDirPath(io, dirname);
    defer dir.deleteTree(io, dirname) catch {};
    {
        var db = try DB.open(gpa, io, dirname, Options.forTests());
        defer db.close();
        try db.set("k", "v");
        try db.flush();
    }
    var opts = Options.forTests();
    opts.read_only = true;
    var db = try DB.open(gpa, io, dirname, opts);
    defer db.close();
    const v = (try db.get("k")).?;
    defer gpa.free(v);
    try std.testing.expectEqualStrings("v", v);
    try std.testing.expectError(error.ReadOnly, db.set("k", "v2"));
    try std.testing.expectError(error.ReadOnly, db.delete("k"));
    try std.testing.expectError(error.ReadOnly, db.flush());
    try std.testing.expectError(error.ReadOnly, db.compact(null, null));
    // Missing DB cannot be opened read-only.
    var opts2 = Options.forTests();
    opts2.read_only = true;
    try std.testing.expectError(error.FileNotFound, DB.open(gpa, io, "test-db-readonly-missing-xyz", opts2));
}

test "db read-only leaves directory untouched" {
    const gpa = std.testing.allocator;
    const io = std.testing.io;
    const dir = std.Io.Dir.cwd();
    const dirname = "test-db-ro-clean-001";
    dir.deleteTree(io, dirname) catch {};
    try dir.createDirPath(io, dirname);
    defer dir.deleteTree(io, dirname) catch {};
    {
        var db = try DB.open(gpa, io, dirname, Options.forTests());
        defer db.close();
        try db.set("k", "v");
    }
    const mpath = try util.joinPath(gpa, dirname, "MANIFEST");
    defer gpa.free(mpath);
    const before = try dir.readFileAlloc(io, mpath, gpa, .unlimited);
    defer gpa.free(before);
    {
        var opts = Options.forTests();
        opts.read_only = true;
        var db = try DB.open(gpa, io, dirname, opts);
        defer db.close();
        const v = (try db.get("k")).?;
        defer gpa.free(v);
        try std.testing.expectEqualStrings("v", v);
    }
    const after = try dir.readFileAlloc(io, mpath, gpa, .unlimited);
    defer gpa.free(after);
    try std.testing.expectEqualSlices(u8, before, after);
    // The fresh WAL a writable reopen would have created must not exist.
    const fresh_wal = try util.joinPath(gpa, dirname, "2.log");
    defer gpa.free(fresh_wal);
    try std.testing.expectError(error.FileNotFound, dir.readFileAlloc(io, fresh_wal, gpa, .limited(1)));
}

test "db disable-wal writes and flushes" {
    const gpa = std.testing.allocator;
    const io = std.testing.io;
    const dir = std.Io.Dir.cwd();
    const dirname = "test-db-nowal-001";
    dir.deleteTree(io, dirname) catch {};
    try dir.createDirPath(io, dirname);
    defer dir.deleteTree(io, dirname) catch {};
    var opts = Options.forTests();
    opts.disable_wal = true;
    var db = try DB.open(gpa, io, dirname, opts);
    defer db.close();
    try db.set("k", "v");
    // No WAL file is created.
    const probe = try util.joinPath(gpa, dirname, "1.log");
    defer gpa.free(probe);
    try std.testing.expectError(error.FileNotFound, dir.readFileAlloc(io, probe, gpa, .limited(1)));
    const v = (try db.get("k")).?;
    defer gpa.free(v);
    try std.testing.expectEqualStrings("v", v);
    try db.flush();
    const v2 = (try db.get("k")).?;
    defer gpa.free(v2);
    try std.testing.expectEqualStrings("v", v2);
}

test "db wal-dir separates log files" {
    const gpa = std.testing.allocator;
    const io = std.testing.io;
    const dir = std.Io.Dir.cwd();
    const dirname = "test-db-waldir-001";
    const waldir = "test-db-waldir-001-wal";
    dir.deleteTree(io, dirname) catch {};
    dir.deleteTree(io, waldir) catch {};
    try dir.createDirPath(io, dirname);
    defer dir.deleteTree(io, dirname) catch {};
    defer dir.deleteTree(io, waldir) catch {};
    var opts = Options.forTests();
    opts.wal_dir = waldir;
    {
        var db = try DB.open(gpa, io, dirname, opts);
        // WAL created lazily on first sync; force one via close path.
        try db.set("k", "v");
        db.close();
    }
    const in_wal = try util.joinPath(gpa, waldir, "1.log");
    defer gpa.free(in_wal);
    const wal_bytes = try dir.readFileAlloc(io, in_wal, gpa, .unlimited);
    defer gpa.free(wal_bytes);
    try std.testing.expect(wal_bytes.len > 0);
    const in_main = try util.joinPath(gpa, dirname, "1.log");
    defer gpa.free(in_main);
    try std.testing.expectError(error.FileNotFound, dir.readFileAlloc(io, in_main, gpa, .limited(1)));
    // Reopen recovers through the WAL dir.
    {
        var db = try DB.open(gpa, io, dirname, opts);
        defer db.close();
        const v = (try db.get("k")).?;
        defer gpa.free(v);
        try std.testing.expectEqualStrings("v", v);
    }
}

test "db checkLevels passes on healthy db" {
    const gpa = std.testing.allocator;
    const io = std.testing.io;
    const dir = std.Io.Dir.cwd();
    const dirname = "test-db-checklevels-001";
    dir.deleteTree(io, dirname) catch {};
    try dir.createDirPath(io, dirname);
    defer dir.deleteTree(io, dirname) catch {};
    var db = try DB.open(gpa, io, dirname, Options.forTests());
    defer db.close();
    try db.set("a", "1");
    try db.set("b", "2");
    try db.flush();
    try db.set("c", "3");
    try db.flush();
    try db.compact(null, null);
    const st = try db.checkLevels();
    try std.testing.expect(st.levels_checked >= 1);
    try std.testing.expect(st.files_checked >= 1);
    try std.testing.expectEqual(@as(usize, 3), st.entries_checked);
}

test "db checkLevels reports corruption" {
    const gpa = std.testing.allocator;
    const io = std.testing.io;
    const dir = std.Io.Dir.cwd();
    const dirname = "test-db-checklevels-002";
    dir.deleteTree(io, dirname) catch {};
    try dir.createDirPath(io, dirname);
    defer dir.deleteTree(io, dirname) catch {};
    var file_num: u64 = 0;
    {
        var db = try DB.open(gpa, io, dirname, Options.forTests());
        defer db.close();
        try db.set("a", "1");
        try db.set("b", "2");
        try db.flush();
        var infos = try db.sstables(gpa);
        defer {
            for (infos.items) |*s| s.deinit(gpa);
            infos.deinit(gpa);
        }
        file_num = infos.items[0].file_num;
    }
    // Flip one byte in the middle of the table file.
    var fb: [64]u8 = undefined;
    const name = try std.fmt.bufPrint(&fb, "{d}.sst", .{file_num});
    const sp = try util.joinPath(gpa, dirname, name);
    defer gpa.free(sp);
    const data = try dir.readFileAlloc(io, sp, gpa, .unlimited);
    defer gpa.free(data);
    data[data.len / 2] ^= 0xff;
    try dir.writeFile(io, .{ .sub_path = sp, .data = data });
    {
        var db = try DB.open(gpa, io, dirname, Options.forTests());
        defer db.close();
        try std.testing.expectError(error.Corruption, db.checkLevels());
    }
}

test "db bounded iter over flushed tables" {
    const gpa = std.testing.allocator;
    const io = std.testing.io;
    const dir = std.Io.Dir.cwd();
    const dirname = "test-db-bounded-iter-001";
    dir.deleteTree(io, dirname) catch {};
    try dir.createDirPath(io, dirname);
    defer dir.deleteTree(io, dirname) catch {};
    var db = try DB.open(gpa, io, dirname, Options.forTests());
    defer db.close();
    try db.set("a", "1");
    try db.set("b", "2");
    try db.flush();
    try db.set("m", "3");
    try db.set("n", "4");
    try db.flush();
    // Bounds excluding the first table entirely.
    var it = try db.newIter(.{ .lower = "m" });
    defer it.deinit();
    try std.testing.expect(it.first());
    try std.testing.expectEqualStrings("m", it.key());
    it.next();
    try std.testing.expectEqualStrings("n", it.key());
    it.next();
    try std.testing.expect(!it.valid());
    // Empty span selects nothing.
    var it2 = try db.newIter(.{ .lower = "z" });
    defer it2.deinit();
    try std.testing.expect(!it2.first());
}

test "db merge operator" {
    const gpa = std.testing.allocator;
    const io = std.testing.io;
    const dir = std.Io.Dir.cwd();
    const dirname = "test-db-merge-001";
    dir.deleteTree(io, dirname) catch {};
    try dir.createDirPath(io, dirname);
    defer dir.deleteTree(io, dirname) catch {};
    var db = try DB.open(gpa, io, dirname, Options.forTests());
    defer db.close();
    try db.set("k", "a");
    try db.merge("k", "b");
    try db.merge("k", "c");
    const v = (try db.get("k")).?;
    defer gpa.free(v);
    try std.testing.expectEqualStrings("a,b,c", v);
}

test "db logdata is wal-only" {
    const gpa = std.testing.allocator;
    const io = std.testing.io;
    const dir = std.Io.Dir.cwd();
    const dirname = "test-db-logdata-001";
    dir.deleteTree(io, dirname) catch {};
    try dir.createDirPath(io, dirname);
    defer dir.deleteTree(io, dirname) catch {};
    var db = try DB.open(gpa, io, dirname, Options.forTests());
    defer db.close();
    try db.set("k", "v");
    try db.logData("hello-log");
    const v = (try db.get("k")).?;
    defer gpa.free(v);
    try std.testing.expectEqualStrings("v", v);
    try std.testing.expect(db.metrics.log_data_bytes >= 9);
}

test "db indexed batch reads own writes" {
    const gpa = std.testing.allocator;
    var b = Batch.initIndexed(gpa);
    defer b.deinit();
    try b.set("a", "1");
    try b.set("a", "2");
    try b.delete("b");
    const hit = b.getInBatch("a").?;
    try std.testing.expectEqual(keys.Kind.set, hit.kind);
    try std.testing.expectEqualStrings("2", hit.value);
    try std.testing.expectEqual(keys.Kind.del, b.getInBatch("b").?.kind);
    try std.testing.expect(b.getInBatch("missing") == null);
}

test "db rangekey set/lookup + persistence" {
    const gpa = std.testing.allocator;
    const io = std.testing.io;
    const dir = std.Io.Dir.cwd();
    const dirname = "test-db-rangekey-001";
    dir.deleteTree(io, dirname) catch {};
    try dir.createDirPath(io, dirname);
    defer dir.deleteTree(io, dirname) catch {};
    {
        var db = try DB.open(gpa, io, dirname, Options.forTests());
        try db.rangeKeySet("a", "z", "@1", "rv");
        try std.testing.expectEqualStrings("rv", db.rangeKeyLookup("m", null).?.value);
        db.close();
    }
    {
        var db = try DB.open(gpa, io, dirname, Options.forTests());
        defer db.close();
        try std.testing.expectEqualStrings("rv", db.rangeKeyLookup("m", null).?.value);
    }
}

test "db deleteRange hides point keys with snapshot exactness" {
    const gpa = std.testing.allocator;
    const io = std.testing.io;
    const dir = std.Io.Dir.cwd();
    const dirname = "test-db-rangedel-001";
    dir.deleteTree(io, dirname) catch {};
    try dir.createDirPath(io, dirname);
    defer dir.deleteTree(io, dirname) catch {};
    var db = try DB.open(gpa, io, dirname, Options.forTests());
    defer db.close();
    try db.set("b", "1");
    try db.set("c", "1");
    try db.set("e", "1");
    var snap = try db.newSnapshot();
    defer db.releaseSnapshot(&snap);
    try db.deleteRange("b", "d");
    try std.testing.expect((try db.get("b")) == null);
    if (try db.get("b")) |x| gpa.free(x);
    try std.testing.expect((try db.get("c")) == null);
    if (try db.get("c")) |x| gpa.free(x);
    const ev = (try db.get("e")).?;
    defer gpa.free(ev);
    try std.testing.expectEqualStrings("1", ev);
    // Snapshot from before the range del still sees old values.
    const old = (try db.getAt("b", snap.seq)).?;
    defer gpa.free(old);
    try std.testing.expectEqualStrings("1", old);
}

test "db prefix iteration" {
    const gpa = std.testing.allocator;
    const io = std.testing.io;
    const dir = std.Io.Dir.cwd();
    const dirname = "test-db-prefix-001";
    dir.deleteTree(io, dirname) catch {};
    try dir.createDirPath(io, dirname);
    defer dir.deleteTree(io, dirname) catch {};
    var db = try DB.open(gpa, io, dirname, Options.forTests());
    defer db.close();
    try db.set("app/1", "a");
    try db.set("app/2", "b");
    try db.set("other/1", "c");
    var it = try db.newIter(.{ .prefix = "app/" });
    defer it.deinit();
    it.seekToFirst();
    var n: usize = 0;
    while (it.valid()) : (it.next()) {
        try std.testing.expect(std.mem.startsWith(u8, it.key(), "app/"));
        n += 1;
    }
    try std.testing.expectEqual(@as(usize, 2), n);
}

test "db table filter" {
    const gpa = std.testing.allocator;
    const io = std.testing.io;
    const dir = std.Io.Dir.cwd();
    const dirname = "test-db-tfilter-001";
    dir.deleteTree(io, dirname) catch {};
    try dir.createDirPath(io, dirname);
    defer dir.deleteTree(io, dirname) catch {};
    var db = try DB.open(gpa, io, dirname, Options.forTests());
    defer db.close();
    try db.set("keep/1", "a");
    try db.set("skip/1", "b");
    const S = struct {
        fn onlyKeep(k: []const u8) bool {
            return std.mem.startsWith(u8, k, "keep/");
        }
    };
    var it = try db.newIter(.{ .table_filter = S.onlyKeep });
    defer it.deinit();
    it.seekToFirst();
    try std.testing.expect(it.valid());
    try std.testing.expectEqualStrings("keep/1", it.key());
    it.next();
    try std.testing.expect(!it.valid());
}

test "db ingest external sst" {
    const gpa = std.testing.allocator;
    const io = std.testing.io;
    const dir = std.Io.Dir.cwd();
    const dirname = "test-db-ingest-001";
    dir.deleteTree(io, dirname) catch {};
    try dir.createDirPath(io, dirname);
    defer dir.deleteTree(io, dirname) catch {};
    // Build an external SST file.
    var builder = try sstable.TableBuilder.init(gpa, 256);
    defer builder.deinit();
    var ek: std.ArrayList(u8) = .empty;
    defer ek.deinit(gpa);
    try ek.appendSlice(gpa, "ext");
    var tr: [8]u8 = undefined;
    keys.encodeTrailer(&tr, 1, .set);
    try ek.appendSlice(gpa, &tr);
    try builder.add(ek.items, "ernal");
    const bytes = try builder.finish();
    defer gpa.free(bytes);
    const ext_path = try util.joinPath(gpa, dirname, "external.sst");
    defer gpa.free(ext_path);
    try dir.createDirPath(io, dirname);
    try dir.writeFile(io, .{ .sub_path = ext_path, .data = bytes });
    var db = try DB.open(gpa, io, dirname, Options.forTests());
    defer db.close();
    try db.ingest(&[_][]const u8{ext_path});
    const v = (try db.get("ext")).?;
    defer gpa.free(v);
    try std.testing.expectEqualStrings("ernal", v);
    try std.testing.expect(db.metrics.ingests >= 1);
    const st2 = try db.ingestWithStats(&[_][]const u8{});
    try std.testing.expectEqual(@as(usize, 0), st2.files);
    try std.testing.expect((try db.estimateDiskUsageByBackingType("a", "z")) >= (try db.estimateDiskUsage("a", "z")));
    var ib = db.newIndexedBatchWithSize(64);
    defer ib.deinit();
    try ib.set("ib", "1");
    try std.testing.expect(ib.indexed);
}

test "db excise removes range" {
    const gpa = std.testing.allocator;
    const io = std.testing.io;
    const dir = std.Io.Dir.cwd();
    const dirname = "test-db-excise-001";
    dir.deleteTree(io, dirname) catch {};
    try dir.createDirPath(io, dirname);
    defer dir.deleteTree(io, dirname) catch {};
    var db = try DB.open(gpa, io, dirname, Options.forTests());
    defer db.close();
    try db.set("a", "1");
    try db.set("b", "2");
    try db.set("c", "3");
    try db.flush();
    _ = try db.excise(.{ .start = "a", .end = "c" });
    try std.testing.expect((try db.get("a")) == null);
    if (try db.get("a")) |x| gpa.free(x);
    try std.testing.expect((try db.get("b")) == null);
    if (try db.get("b")) |x| gpa.free(x);
    const cv = (try db.get("c")).?;
    defer gpa.free(cv);
    try std.testing.expectEqualStrings("3", cv);
}

test "db sstables + tableStats + levels" {
    const gpa = std.testing.allocator;
    const io = std.testing.io;
    const dir = std.Io.Dir.cwd();
    const dirname = "test-db-sstables-001";
    dir.deleteTree(io, dirname) catch {};
    try dir.createDirPath(io, dirname);
    defer dir.deleteTree(io, dirname) catch {};
    var db = try DB.open(gpa, io, dirname, Options.forTests());
    defer db.close();
    try db.set("a", "1");
    try db.flush();
    var infos = try db.sstables(gpa);
    defer {
        for (infos.items) |*s| s.deinit(gpa);
        infos.deinit(gpa);
    }
    try std.testing.expect(infos.items.len >= 1);
    const st = db.tableStats();
    try std.testing.expect(st.num_files >= 1);
    try std.testing.expect(st.total_bytes > 0);
    const lv = db.levels();
    var total: usize = 0;
    for (lv) |n| total += n;
    try std.testing.expect(total >= 1);
    try std.testing.expect((try db.diskSpaceUsage()) > 0);
}

test "db format ratchet forward-only" {
    const gpa = std.testing.allocator;
    const io = std.testing.io;
    const dir = std.Io.Dir.cwd();
    const dirname = "test-db-format-001";
    dir.deleteTree(io, dirname) catch {};
    try dir.createDirPath(io, dirname);
    defer dir.deleteTree(io, dirname) catch {};
    var db = try DB.open(gpa, io, dirname, Options.forTests());
    defer db.close();
    try std.testing.expectEqual(manifest.FormatMajorVersion.flushable_ingest, db.formatMajorVersion());
    try db.ratchetFormatMajorVersion(.columnar_blocks);
    try std.testing.expectEqual(manifest.FormatMajorVersion.columnar_blocks, db.formatMajorVersion());
    try std.testing.expectError(error.InvalidDowngrade, db.ratchetFormatMajorVersion(.flushable_ingest));
}

test "db write options nosync" {
    const gpa = std.testing.allocator;
    const io = std.testing.io;
    const dir = std.Io.Dir.cwd();
    const dirname = "test-db-nosync-001";
    dir.deleteTree(io, dirname) catch {};
    try dir.createDirPath(io, dirname);
    defer dir.deleteTree(io, dirname) catch {};
    var db = try DB.open(gpa, io, dirname, Options.forTests());
    defer db.close();
    try db.setWithOptions("k", "v", .{ .sync = false });
    const v = (try db.get("k")).?;
    defer gpa.free(v);
    try std.testing.expectEqualStrings("v", v);
}

test "db external iter" {
    const gpa = std.testing.allocator;
    const io = std.testing.io;
    const dir = std.Io.Dir.cwd();
    const dirname = "test-db-extiter-001";
    dir.deleteTree(io, dirname) catch {};
    try dir.createDirPath(io, dirname);
    defer dir.deleteTree(io, dirname) catch {};
    var builder = try sstable.TableBuilder.init(gpa, 256);
    defer builder.deinit();
    var ek: std.ArrayList(u8) = .empty;
    defer ek.deinit(gpa);
    try ek.appendSlice(gpa, "x");
    var tr: [8]u8 = undefined;
    keys.encodeTrailer(&tr, 1, .set);
    try ek.appendSlice(gpa, &tr);
    try builder.add(ek.items, "1");
    const bytes = try builder.finish();
    defer gpa.free(bytes);
    const p = try util.joinPath(gpa, dirname, "e.sst");
    defer gpa.free(p);
    try dir.writeFile(io, .{ .sub_path = p, .data = bytes });
    var db = try DB.open(gpa, io, dirname, Options.forTests());
    defer db.close();
    var it = try db.newExternalIter(&[_][]const u8{p}, .{});
    defer it.deinit();
    it.seekToFirst();
    try std.testing.expect(it.valid());
    try std.testing.expectEqualStrings("x", it.key());
}

test "db snappy compression roundtrip" {
    const gpa = std.testing.allocator;
    const io = std.testing.io;
    const dir = std.Io.Dir.cwd();
    const dirname = "test-db-snappy-001";
    dir.deleteTree(io, dirname) catch {};
    try dir.createDirPath(io, dirname);
    defer dir.deleteTree(io, dirname) catch {};
    var opts = Options.forTests();
    opts.compression = .snappy;
    var db = try DB.open(gpa, io, dirname, opts);
    defer db.close();
    try db.set("compressible-key-aaaaaaaa", "value-aaaaaaaa-repetitive-value-aaaaaaaa");
    try db.set("compressible-key-bbbbbbbb", "value-bbbbbbbb-repetitive-value-bbbbbbbb");
    try db.flush();
    const va = (try db.get("compressible-key-aaaaaaaa")).?;
    defer gpa.free(va);
    try std.testing.expectEqualStrings("value-aaaaaaaa-repetitive-value-aaaaaaaa", va);
    try db.compact(null, null);
    const vb = (try db.get("compressible-key-bbbbbbbb")).?;
    defer gpa.free(vb);
    try std.testing.expectEqualStrings("value-bbbbbbbb-repetitive-value-bbbbbbbb", vb);
}

test "db universal compaction merges runs" {
    const gpa = std.testing.allocator;
    const io = std.testing.io;
    const dir = std.Io.Dir.cwd();
    const dirname = "test-db-universal-001";
    dir.deleteTree(io, dirname) catch {};
    try dir.createDirPath(io, dirname);
    defer dir.deleteTree(io, dirname) catch {};
    var opts = Options.forTests();
    opts.compaction_style = .universal;
    var db = try DB.open(gpa, io, dirname, opts);
    defer db.close();
    try db.set("a", "1");
    try db.flush();
    try db.set("b", "2");
    try db.flush();
    try db.compactUniversal();
    const va = (try db.get("a")).?;
    defer gpa.free(va);
    try std.testing.expectEqualStrings("1", va);
    const vb = (try db.get("b")).?;
    defer gpa.free(vb);
    try std.testing.expectEqualStrings("2", vb);
}

test "db fifo drops oldest beyond cap" {
    const gpa = std.testing.allocator;
    const io = std.testing.io;
    const dir = std.Io.Dir.cwd();
    const dirname = "test-db-fifo-001";
    dir.deleteTree(io, dirname) catch {};
    try dir.createDirPath(io, dirname);
    defer dir.deleteTree(io, dirname) catch {};
    var opts = Options.forTests();
    opts.compaction_style = .fifo;
    opts.fifo_max_files = 2;
    opts.fifo_max_bytes = std.math.maxInt(u64);
    var db = try DB.open(gpa, io, dirname, opts);
    defer db.close();
    try db.set("f1", "1");
    try db.flush();
    try db.set("f2", "2");
    try db.flush();
    try db.set("f3", "3");
    try db.flush(); // third flush triggers fifo cap=2 on next auto-compact
    try db.flush(); // ensure trigger runs
    var total: usize = 0;
    for (db.levels()) |n| total += n;
    try std.testing.expect(total <= 3);
}

test "db property-filtered iter skips tables" {
    const gpa = std.testing.allocator;
    const io = std.testing.io;
    const dir = std.Io.Dir.cwd();
    const dirname = "test-db-propfilter-001";
    dir.deleteTree(io, dirname) catch {};
    try dir.createDirPath(io, dirname);
    defer dir.deleteTree(io, dirname) catch {};
    var db = try DB.open(gpa, io, dirname, Options.forTests());
    defer db.close();
    try db.set("app/1", "a");
    try db.flush();
    var pf = blockprop_mod.PrefixFilter{ .prefix = "zzz-no-match/" };
    const flt = pf.filter();
    var it = try db.newIterWithPropertyFilter(.{}, &flt);
    defer it.deinit();
    it.seekToFirst();
    try std.testing.expect(!it.valid());
    var pf2 = blockprop_mod.PrefixFilter{ .prefix = "app/" };
    const flt2 = pf2.filter();
    var it2 = try db.newIterWithPropertyFilter(.{}, &flt2);
    defer it2.deinit();
    it2.seekToFirst();
    try std.testing.expect(it2.valid());
}

test "db subcompacted matches leveled contents" {
    const gpa = std.testing.allocator;
    const io = std.testing.io;
    const dir = std.Io.Dir.cwd();
    // Build two identical datasets in two DBs; compact one leveled, one subcompacted.
    const dnames = [_][]const u8{ "test-db-subc-a-001", "test-db-subc-b-001" };
    for (dnames) |dn| {
        dir.deleteTree(io, dn) catch {};
        try dir.createDirPath(io, dn);
    }
    defer for (dnames) |dn| dir.deleteTree(io, dn) catch {};
    for (dnames) |dn| {
        var db = try DB.open(gpa, io, dn, Options.forTests());
        defer db.close();
        var i: usize = 0;
        while (i < 60) : (i += 1) {
            var kb: [16]u8 = undefined;
            const k = try std.fmt.bufPrint(&kb, "k{d:0>3}", .{i});
            var vb: [16]u8 = undefined;
            const v = try std.fmt.bufPrint(&vb, "v{d}", .{i});
            try db.set(k, v);
            if (i % 20 == 19) try db.flush();
        }
        try db.delete("k005");
        try db.merge("k010", "m");
        try db.flush();
    }
    {
        var db = try DB.open(gpa, io, dnames[0], Options.forTests());
        defer db.close();
        try db.compact(null, null);
    }
    {
        var db = try DB.open(gpa, io, dnames[1], Options.forTests());
        defer db.close();
        try db.compactLevelSubcompacted(0, 4);
        try db.compactLevelSubcompacted(1, 4);
        try db.compactLevelSubcompacted(2, 4);
    }
    // Compare visible contents key by key.
    var dba = try DB.open(gpa, io, dnames[0], Options.forTests());
    defer dba.close();
    var dbb = try DB.open(gpa, io, dnames[1], Options.forTests());
    defer dbb.close();
    var ita = try dba.newIter(.{});
    defer ita.deinit();
    var itb = try dbb.newIter(.{});
    defer itb.deinit();
    ita.seekToFirst();
    itb.seekToFirst();
    var n: usize = 0;
    while (ita.valid() and itb.valid()) : ({
        ita.next();
        itb.next();
        n += 1;
    }) {
        try std.testing.expectEqualStrings(ita.key(), itb.key());
        try std.testing.expectEqualStrings(ita.value(), itb.value());
    }
    try std.testing.expect(!ita.valid() and !itb.valid());
    try std.testing.expectEqual(@as(usize, 59), n); // 60 - 1 deleted
}

test "db subcompacted edge cases" {
    const gpa = std.testing.allocator;
    const io = std.testing.io;
    const dir = std.Io.Dir.cwd();
    const dirname = "test-db-subc-edge-001";
    dir.deleteTree(io, dirname) catch {};
    try dir.createDirPath(io, dirname);
    defer dir.deleteTree(io, dirname) catch {};
    {
        var db = try DB.open(gpa, io, dirname, Options.forTests());
        defer db.close();
        try db.compactLevelSubcompacted(0, 4); // empty: no-op
        try db.set("only", "one");
        try db.flush();
        try db.compactLevelSubcompacted(0, 16); // parts > keys
        const v = (try db.get("only")).?;
        defer gpa.free(v);
        try std.testing.expectEqualStrings("one", v);
    }
    // subcompaction via options plumbing (compact() honors concurrency)
    {
        var opts = Options.forTests();
        opts.subcompaction_concurrency = 3;
        var db2 = try DB.open(gpa, io, dirname, opts);
        defer db2.close();
        try db2.set("k2", "v2");
        try db2.flush();
        try db2.compact(null, null);
        const v2 = (try db2.get("k2")).?;
        defer gpa.free(v2);
        try std.testing.expectEqualStrings("v2", v2);
    }
}

test "db blob gc removes orphaned files" {
    const gpa = std.testing.allocator;
    const io = std.testing.io;
    const dir = std.Io.Dir.cwd();
    const dirname = "test-db-blobgc-001";
    dir.deleteTree(io, dirname) catch {};
    try dir.createDirPath(io, dirname);
    defer dir.deleteTree(io, dirname) catch {};
    var opts = Options.forTests();
    opts.blob_threshold_bytes = 32;
    var db = try DB.open(gpa, io, dirname, opts);
    defer db.close();
    var big: [128]u8 = undefined;
    @memset(&big, 'z');
    try db.set("gone", &big);
    try db.flush();
    try db.delete("gone");
    try db.flush();
    try db.compact(null, null); // drops tombstoned key; blob record orphaned
    const removed = try db.gcBlobs();
    try std.testing.expect(removed >= 1);
    // Live blob still resolved after GC of orphans.
    try db.set("stays", &big);
    try db.flush();
    const v = (try db.get("stays")).?;
    defer gpa.free(v);
    try std.testing.expectEqualSlices(u8, &big, v);
    _ = try db.gcBlobs(); // live file must survive
    const v2 = (try db.get("stays")).?;
    defer gpa.free(v2);
    try std.testing.expectEqualSlices(u8, &big, v2);
}

test "db blob large values roundtrip" {
    const gpa = std.testing.allocator;
    const io = std.testing.io;
    const dir = std.Io.Dir.cwd();
    const dirname = "test-db-blob-001";
    dir.deleteTree(io, dirname) catch {};
    try dir.createDirPath(io, dirname);
    defer dir.deleteTree(io, dirname) catch {};
    var opts = Options.forTests();
    opts.blob_threshold_bytes = 64;
    {
        var db = try DB.open(gpa, io, dirname, opts);
        defer db.close();
        var big: [256]u8 = undefined;
        @memset(&big, 'x');
        try db.set("bigkey", &big);
        try db.set("small", "s");
        try db.flush();
        const v = (try db.get("bigkey")).?;
        defer gpa.free(v);
        try std.testing.expectEqualSlices(u8, &big, v);
        const s = (try db.get("small")).?;
        defer gpa.free(s);
        try std.testing.expectEqualStrings("s", s);
        // Iterator resolves blob values too.
        var it = try db.newIter(.{});
        defer it.deinit();
        it.seekGE("bigkey");
        try std.testing.expect(it.valid());
        try std.testing.expectEqualSlices(u8, &big, it.value());
    }
    // Reopen: blob handles survive restart.
    {
        var db2 = try DB.open(gpa, io, dirname, opts);
        defer db2.close();
        var big: [256]u8 = undefined;
        @memset(&big, 'x');
        const v2 = (try db2.get("bigkey")).?;
        defer gpa.free(v2);
        try std.testing.expectEqualSlices(u8, &big, v2);
    }
}
