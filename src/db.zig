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
const events_mod = @import("events.zig");
const filecache_mod = @import("filecache.zig");
const blockprop_mod = @import("blockprop.zig");
const blob_mod = @import("blob.zig");
const compression_mod = @import("compression.zig");
const options_mod = @import("options.zig");

pub const WriteOptions = options_mod.WriteOptions;
pub const ExciseSpan = options_mod.ExciseSpan;

pub const Batch = batch_mod.Batch;
pub const DBIterator = iterator_mod.DBIterator;
pub const IterOptions = iterator_mod.IterOptions;

const CompactEntry = struct {
    enc: []u8,
    val: []u8,
};

/// One finished SSTable image plus its file-metadata inputs, all owned by
/// the allocator passed to `buildChunkFiles`. `publishBuiltFiles` consumes
/// these: bounds are duped into the version, bytes are freed after writing.
const BuiltFile = struct {
    bytes: []u8,
    smallest: []u8,
    largest: []u8,
    sseq: keys.SequenceNum,
    lseq: keys.SequenceNum,

    fn deinit(self: *BuiltFile, gpa: std.mem.Allocator) void {
        gpa.free(self.bytes);
        gpa.free(self.smallest);
        gpa.free(self.largest);
        self.* = undefined;
    }
};

/// Build size-rolled SSTable images for a sorted survivor slice (pure CPU:
/// no file numbers, no I/O, no version edits — safe to run on a worker).
/// Appends to `out`; on error, entries appended by this call are freed.
fn buildChunkFiles(
    alloc: std.mem.Allocator,
    block_size: usize,
    compression: compression_mod.Compression,
    zstd_level: i32,
    target_file_size: usize,
    owned: []CompactEntry,
    kept: []const usize,
    out: *std.ArrayList(BuiltFile),
) !void {
    if (kept.len == 0) return;
    const start = out.items.len;
    errdefer {
        for (out.items[start..]) |*f| f.deinit(alloc);
        out.items.len = start;
    }
    var builder = try sstable.TableBuilder.initWithCompressionLevel(alloc, block_size, compression, zstd_level);
    var builder_live = true;
    defer if (builder_live) builder.deinit();
    var cur_size: usize = 0;
    var first_in_file: bool = true;
    var file_small: ?[]u8 = null;
    defer if (file_small) |b| alloc.free(b);
    var file_large: ?[]u8 = null;
    defer if (file_large) |b| alloc.free(b);
    var file_sseq: keys.SequenceNum = keys.kMaxSequenceNum;
    var file_lseq: keys.SequenceNum = 0;
    for (kept) |idx| {
        const e = owned[idx];
        try builder.add(e.enc, e.val);
        cur_size += e.enc.len + e.val.len;
        const d = try keys.InternalKey.decodeBorrowed(e.enc);
        if (first_in_file) {
            if (file_small) |b| alloc.free(b);
            file_small = try alloc.dupe(u8, e.enc);
            file_sseq = d.seq;
            first_in_file = false;
        }
        if (file_large) |b| alloc.free(b);
        file_large = try alloc.dupe(u8, e.enc);
        if (d.seq < file_sseq) file_sseq = d.seq;
        if (d.seq > file_lseq) file_lseq = d.seq;
        if (cur_size >= target_file_size) {
            const fb = try builder.finish();
            builder.deinit();
            builder_live = false;
            try out.append(alloc, .{
                .bytes = fb,
                .smallest = file_small.?,
                .largest = file_large.?,
                .sseq = file_sseq,
                .lseq = file_lseq,
            });
            file_small = null;
            file_large = null;
            builder = try sstable.TableBuilder.initWithCompressionLevel(alloc, block_size, compression, zstd_level);
            builder_live = true;
            cur_size = 0;
            first_in_file = true;
            file_sseq = keys.kMaxSequenceNum;
            file_lseq = 0;
        }
    }
    if (!first_in_file) {
        const fb = try builder.finish();
        builder.deinit();
        builder_live = false;
        try out.append(alloc, .{
            .bytes = fb,
            .smallest = file_small.?,
            .largest = file_large.?,
            .sseq = file_sseq,
            .lseq = file_lseq,
        });
        file_small = null;
        file_large = null;
    } else {
        builder.deinit();
        builder_live = false;
    }
}

/// Split sorted survivor indices into <= parts contiguous chunks, snapping
/// splits forward to user boundaries so no user group straddles files.
/// Returns owned bound offsets starting with 0 and ending with kept.len.
fn chunkBounds(
    allocator: std.mem.Allocator,
    owned: []CompactEntry,
    kept: []const usize,
    parts: usize,
) !std.ArrayList(usize) {
    var bounds: std.ArrayList(usize) = .empty;
    errdefer bounds.deinit(allocator);
    try bounds.append(allocator, 0);
    const want = @max(@min(parts, kept.len), 1);
    var c: usize = 1;
    while (c < want) : (c += 1) {
        var pos = (kept.len * c) / want;
        while (pos < kept.len) {
            const cur_u = (try keys.InternalKey.decodeBorrowed(owned[kept[pos]].enc)).user_key;
            const prev_u = (try keys.InternalKey.decodeBorrowed(owned[kept[pos - 1]].enc)).user_key;
            if (!std.mem.eql(u8, cur_u, prev_u)) break;
            pos += 1;
        }
        if (pos < kept.len) try bounds.append(allocator, pos);
    }
    try bounds.append(allocator, kept.len);
    return bounds;
}

pub const CompactionStyle = options_mod.CompactionStyle;

pub const Options = options_mod.Options;
pub const Metrics = options_mod.Metrics;
pub const Snapshot = options_mod.Snapshot;
pub const SstableInfo = options_mod.SstableInfo;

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
    /// First-committer-wins index: user key -> last point-commit seq.
    /// Populated only while transactions are active (zero-cost autocommit
    /// fast path otherwise); pruned to the oldest active txn begin.
    recent_writes: std.StringHashMapUnmanaged(keys.SequenceNum),
    /// Live transactions for FCW + row locks (ids unique, begins dupable).
    active_txns: std.ArrayList(ActiveTxn),
    /// Next transaction id (0 = none).
    next_txn_id: u64,
    /// Row locks: user key -> holder txn id (strict 2PL holding: released
    /// at commit/rollback only; stale holders impossible by construction).
    row_locks: std.StringHashMapUnmanaged(u64),
    /// Pending unique-index prefixes: colenc prefix bytes -> {owner, cursor}.
    /// A UNIQUE insert registers its prefix before writing; concurrent
    /// same-value inserts fail fast (NOWAIT) instead of slipping past each
    /// other into a commit-time duplicate neither FCW key check can see
    /// (different PKs => different keys). Released with the owner's locks.
    pending_unique: std.StringHashMapUnmanaged(PendingUnique),
    /// Last seq consumed by a committed range op batch (0 if none).
    /// A concurrent range write conservatively conflicts with every active
    /// point txn (ranges are not point-indexed).
    last_range_seq: keys.SequenceNum,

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
            // Ratchet-only: adopt the requested version when newer, but never
            // downgrade below the stored one. The branches below persist it.
            if (@intFromEnum(e.format) > @intFromEnum(fmt_ver)) fmt_ver = e.format;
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
            .recent_writes = .empty,
            .active_txns = .empty,
            .next_txn_id = 1,
            .row_locks = .empty,
            .pending_unique = .empty,
            .last_range_seq = 0,
        };

        // Replay existing WALs (try file nums 1..next_file+4).
        // Collect batches per log in order.
        const ReplaySpan = struct { start: []u8, end: []u8, seq: keys.SequenceNum };
        var replay_spans: std.ArrayList(ReplaySpan) = .empty;
        defer {
            for (replay_spans.items) |*sp| {
                allocator.free(sp.start);
                allocator.free(sp.end);
            }
            replay_spans.deinit(allocator);
        }
        var replayed_max: keys.SequenceNum = last_seq;
        var has_live_logs = false;
        var n: u64 = 1;
        const upper: u64 = if (next_file < 4) 8 else next_file + 4;
        // Temporary memtable to replay into (single).
        var replay_mem = try memtable.MemTable.init(allocator, 0, opts.memtable_backend);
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
                var rseq = base + @as(u64, @intCast(b.pointLen()));
                for (b.range_dels.items) |*rd| {
                    self.range_dels.add(rd.start, rd.end, rseq) catch {};
                    if (rseq > replayed_max) replayed_max = rseq;
                    // Remember for eager-DEL re-materialization below: point
                    // DELs are WAL-bypassed, so the spans alone would not
                    // shadow SST-resident keys after a restart.
                    const sd = try allocator.dupe(u8, rd.start);
                    errdefer allocator.free(sd);
                    const ed = try allocator.dupe(u8, rd.end);
                    errdefer allocator.free(ed);
                    try replay_spans.append(allocator, .{ .start = sd, .end = ed, .seq = rseq });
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
            errdefer {
                // open() failing after adoption must not leak the memtable:
                // self is destroyed without close(), so free it here.
                // (The `adopted` flag keeps the outer replay_mem defer off.)
                m.deinit();
                allocator.destroy(m);
            }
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
            // Re-materialize eager point DELs at their original tombstone seqs
            // (snapshot-exact, no last_seq change needed).
            for (replay_spans.items) |*sp| {
                try self.materializeRangeDel(sp.start, sp.end, sp.seq);
            }
            if (!self.opts.read_only) try self.persistManifest();
        } else {
            const m = try allocator.create(memtable.MemTable);
            var m_init = false;
            errdefer {
                // init() cleans itself on failure (see MemTable.init), so only
                // deinit once the table was actually constructed.
                if (m_init) m.deinit();
                allocator.destroy(m);
            }
            m.* = try memtable.MemTable.init(allocator, self.next_file, self.opts.memtable_backend);
            m_init = true;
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
        var rit = self.recent_writes.iterator();
        while (rit.next()) |kv| self.allocator.free(kv.key_ptr.*);
        self.recent_writes.deinit(self.allocator);
        self.active_txns.deinit(self.allocator);
        var lit = self.row_locks.iterator();
        while (lit.next()) |kv| self.allocator.free(kv.key_ptr.*);
        self.row_locks.deinit(self.allocator);
        var pit = self.pending_unique.iterator();
        while (pit.next()) |kv| self.allocator.free(kv.key_ptr.*);
        self.pending_unique.deinit(self.allocator);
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

    /// fsync an existing file by path (durability for just-written data).
    fn fsyncPath(io: std.Io, dir: std.Io.Dir, path: []const u8) !void {
        var f = try dir.openFile(io, path, .{ .mode = .write_only });
        defer f.close(io);
        try f.sync(io);
    }

    fn persistManifest(self: *DB) !void {
        const dir = std.Io.Dir.cwd();
        var buf: std.ArrayList(u8) = .empty;
        defer buf.deinit(self.allocator);
        try self.version.encodeWithFormat(self.next_file, self.last_seq, self.format_version, &buf, self.allocator);
        // Crash-safe replace: fsync a temp file, then atomically rename over
        // MANIFEST (a torn in-place write would leave the DB unopenable).
        // NOTE: no dir fsync available on this std version; a directory-entry
        // loss on OS crash could hide the rename (file data itself is safe).
        const mpath = try util.joinPath(self.allocator, self.dirname, "MANIFEST");
        defer self.allocator.free(mpath);
        const tpath = try util.joinPath(self.allocator, self.dirname, "MANIFEST.tmp");
        defer self.allocator.free(tpath);
        try dir.writeFile(self.io, .{ .sub_path = tpath, .data = buf.items });
        try fsyncPath(self.io, dir, tpath);
        try std.Io.Dir.rename(dir, tpath, dir, mpath, self.io);
        const cpath = try util.joinPath(self.allocator, self.dirname, "CURRENT");
        defer self.allocator.free(cpath);
        try dir.writeFile(self.io, .{ .sub_path = cpath, .data = "MANIFEST\n" });
        if (self.opts.listener.on_manifest_created) |f| f(self.next_file);
        if (self.opts.paranoid_checks) try self.verifyManifest();
    }

    /// Re-load the just-written manifest and compare watermarks (paranoid).
    fn verifyManifest(self: *DB) !void {
        const dir = std.Io.Dir.cwd();
        var check = (try manifest.Version.load(self.allocator, self.io, dir, self.dirname)) orelse return error.Corruption;
        defer check.version.deinit();
        if (check.next_file != self.next_file) return error.Corruption;
        if (check.last_seq != self.last_seq) return error.Corruption;
        if (check.version.numFiles() != self.version.numFiles()) return error.Corruption;
    }

    /// Re-open a just-written table to verify magic/CRC/parse integrity.
    /// Only runs with `paranoid_checks` (default on); bypasses the caches
    /// for an independent read path.
    fn paranoidVerifyTable(self: *DB, file_num: u64) !void {
        if (!self.opts.paranoid_checks) return;
        const sp = try manifest.sstPath(self.allocator, self.dirname, file_num);
        defer self.allocator.free(sp);
        const data = try std.Io.Dir.cwd().readFileAlloc(self.io, sp, self.allocator, .unlimited);
        errdefer self.allocator.free(data);
        var r = try sstable.TableReader.open(self.allocator, data);
        r.deinit();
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
                    const st = util.checkedSlice(data, pos, sl.value) catch break;
                    pos += st.len;
                    const el = util.decodeUvarint(data[pos..]) catch break;
                    pos += el.len;
                    const en = util.checkedSlice(data, pos, el.value) catch break;
                    pos += en.len;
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
                    const st = util.checkedSlice(data, pos, sl.value) catch break;
                    pos += st.len;
                    const el = util.decodeUvarint(data[pos..]) catch break;
                    pos += el.len;
                    const en = util.checkedSlice(data, pos, el.value) catch break;
                    pos += en.len;
                    const xl = util.decodeUvarint(data[pos..]) catch break;
                    pos += xl.len;
                    const xs = util.checkedSlice(data, pos, xl.value) catch break;
                    pos += xs.len;
                    var vv: []const u8 = &.{};
                    if (kint == 1) {
                        const vl = util.decodeUvarint(data[pos..]) catch break;
                        pos += vl.len;
                        vv = util.checkedSlice(data, pos, vl.value) catch break;
                        pos += vv.len;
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
        var rseq = base + @as(u64, @intCast(b.pointLen()));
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
        self.metrics.keys_written += @as(u64, @intCast(b.pointLen()));
        // Conflict-index bookkeeping AFTER durability (records exact seqs;
        // no-ops entirely when no transaction is active).
        try self.recordCommit(b, base);
        self.pruneRecentWrites();
        try self.maybeRotateAndFlush();
    }

    /// Write point DELs (with `seq`, the tombstone's own seq) for all keys
    /// currently covered by [start,end). Snapshot-exact: DEL visible iff
    /// the tombstone is visible. WAL-bypassed durability helpers.
    fn materializeRangeDel(self: *DB, start: []const u8, end: []const u8, seq: keys.SequenceNum) !void {
        // Bounded scan: files outside [start, end) are pruned before any
        // I/O or copying, so small ranges over big DBs stay cheap.
        var it = try self.newIter(.{ .lower = start, .upper = end });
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
        m.* = try memtable.MemTable.init(self.allocator, new_log, self.opts.memtable_backend);
        try self.immutables.append(self.allocator, self.mem);
        self.mem = m;
        self.log.reset();
        self.wal_num = new_log;
        self.dirty = true;
        // A new WAL identity is allocated here; the file materializes on
        // first sync (incremental WAL writes).
        if (self.opts.listener.on_wal_created) |f| f(&.{ .file_num = new_log, .bytes = 0 });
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
    fn foldLevelChain(self: *DB, key: []const u8, acc: *std.ArrayList([]u8), chain_opt: ?keys.Chain) !LevelFold {
        var chain = chain_opt orelse return .miss;
        defer chain.deinit(self.allocator);
        for (chain.merges.items) |m| {
            try acc.append(self.allocator, try self.resolveValue(key, m));
        }
        if (chain.deleted) return .{ .found = null };
        if (chain.base) |b| {
            const inline_base = try self.resolveValue(key, b);
            defer self.allocator.free(inline_base);
            return .{ .found = try self.opts.merger().assemble(self.allocator, inline_base, acc.items) };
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
        switch (try self.foldLevelChain(key, &acc, try self.mem.getChain(key, snapshot, self.allocator))) {
            .miss => {},
            .found => |v| {
                self.metrics.memtable_hits += 1;
                return v;
            },
        }
        var i = self.immutables.items.len;
        while (i > 0) {
            i -= 1;
            switch (try self.foldLevelChain(key, &acc, try self.immutables.items[i].getChain(key, snapshot, self.allocator))) {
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
            switch (try self.foldLevelChain(key, &acc, try self.sstGetChain(&self.version.levels[0].items[li], key, snapshot))) {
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
                switch (try self.foldLevelChain(key, &acc, try self.sstGetChain(fm, key, snapshot))) {
                    .miss => {},
                    .found => |v| return v,
                }
            }
        }
        return try self.opts.merger().assemble(self.allocator, null, acc.items);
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
    /// resolutions don't re-read the file. Non-handles pass through as-is;
    /// a handle that fails to resolve (missing file, bad record, key or
    /// length mismatch) is corruption, never a silent garbage value.
    fn resolveValue(self: *DB, key: []const u8, value: []const u8) ![]u8 {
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
                return self.resolveFromBlobImage(key, cached, &h);
            }
            self.metrics.block_cache_misses += 1;
        }
        const path = try blob_mod.blobPath(self.allocator, self.dirname, h.file_num);
        defer self.allocator.free(path);
        // A missing blob file behind a live handle is a dangling reference.
        const data = std.Io.Dir.cwd().readFileAlloc(self.io, path, self.allocator, .unlimited) catch |err| switch (err) {
            error.FileNotFound => return error.Corruption,
            else => |e| return e,
        };
        defer self.allocator.free(data);
        if (cache_key) |ck| {
            self.block_cache.insert(ck, data) catch {};
        }
        return self.resolveFromBlobImage(key, data, &h);
    }

    /// Parse one record out of a blob file image with handle validation
    /// (key + length). Any mismatch is corruption.
    fn resolveFromBlobImage(self: *DB, key: []const u8, image: []const u8, h: *const blob_mod.BlobHandle) ![]u8 {
        const rec = try blob_mod.readRecordFromData(self.allocator, image, h.offset);
        defer self.allocator.free(rec.key);
        if (rec.value.len != h.len) {
            self.allocator.free(rec.value);
            return error.Corruption;
        }
        if (!std.mem.eql(u8, rec.key, key)) {
            self.allocator.free(rec.value);
            return error.Corruption;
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
    /// Cost is O(matching entries): file spans outside the bounds/prefix are
    /// skipped without I/O, but everything retained is duped and sorted up
    /// front (no lazy merge iterator yet).
    pub fn newIter(self: *DB, opts: IterOptions) !DBIterator {
        try self.checkOpen();
        var o = opts;
        // Reads always resolve through the configured operator.
        o.merger = self.opts.merger();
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
        // Every entry is duped into `tmps` immediately: a later cache lookup
        // in this same loop may evict an earlier file, so borrowing reader
        // memory across iterations would dangle (use-after-free).
        // Blob handles resolve eagerly (temps freed after init dupes).
        var tmps: std.ArrayList([]u8) = .empty;
        defer {
            for (tmps.items) |b| self.allocator.free(b);
            tmps.deinit(self.allocator);
        }
        for (0..manifest.num_levels) |lvl| {
            for (self.version.levels[lvl].items) |*fm| {
                if (!fileRelevantForIter(fm, o.lower, o.upper, o.prefix)) continue;
                const r = self.getCachedReader(fm.file_num) catch continue;
                r.ensureEntries() catch continue;
                for (r.all_entries.items) |*e| {
                    const kd = try self.allocator.dupe(u8, e.enc_key);
                    tmps.append(self.allocator, kd) catch |err| {
                        self.allocator.free(kd);
                        return err;
                    };
                    const vd: []u8 = if (blob_mod.BlobHandle.decode(e.value) != null) blk: {
                        const ed = try keys.InternalKey.decodeBorrowed(e.enc_key);
                        break :blk try self.resolveValue(ed.user_key, e.value);
                    } else try self.allocator.dupe(u8, e.value);
                    tmps.append(self.allocator, vd) catch |err| {
                        self.allocator.free(vd);
                        return err;
                    };
                    try borrowed.append(self.allocator, .{ .enc_key = kd, .value = vd });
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
        // See newIter: entries are duped per file because later cache
        // lookups in this loop may evict earlier borrowed readers.
        var tmps2: std.ArrayList([]u8) = .empty;
        defer {
            for (tmps2.items) |b| self.allocator.free(b);
            tmps2.deinit(self.allocator);
        }
        for (0..manifest.num_levels) |lvl| {
            for (self.version.levels[lvl].items) |*fm| {
                if (!fileRelevantForIter(fm, opts.lower, opts.upper, opts.prefix)) continue;
                const r = self.getCachedReader(fm.file_num) catch continue;
                const st = try r.stats();
                var props = blockprop_mod.TableProperties{
                    .num_entries = st.num_entries,
                    .data_bytes = st.data_bytes,
                    .smallest_user = st.smallest_user,
                    .largest_user = st.largest_user,
                };
                if (!filter.intersects(&props)) continue; // skip whole table
                for (r.all_entries.items) |*e| {
                    const kd = try self.allocator.dupe(u8, e.enc_key);
                    tmps2.append(self.allocator, kd) catch |err| {
                        self.allocator.free(kd);
                        return err;
                    };
                    const vd: []u8 = if (blob_mod.BlobHandle.decode(e.value) != null) blk: {
                        const ed = try keys.InternalKey.decodeBorrowed(e.enc_key);
                        break :blk try self.resolveValue(ed.user_key, e.value);
                    } else try self.allocator.dupe(u8, e.value);
                    tmps2.append(self.allocator, vd) catch |err| {
                        self.allocator.free(vd);
                        return err;
                    };
                    try borrowed.append(self.allocator, .{ .enc_key = kd, .value = vd });
                }
            }
        }
        var o = opts;
        o.merger = self.opts.merger();
        if (o.snapshot == keys.kMaxSequenceNum) o.snapshot = self.last_seq;
        return DBIterator.init(self.allocator, borrowed.items, o);
    }

    /// Active merge operator (for transaction merge-folding, etc.).
    pub fn merger(self: *const DB) *const @import("merger.zig").Merger {
        return self.opts.merger();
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

    /// Live transaction record (id unique per DB lifetime).
    pub const ActiveTxn = struct {
        id: u64,
        begin_seq: keys.SequenceNum,
    };

    /// One pending UNIQUE prefix registration.
    pub const PendingUnique = struct {
        owner: u64, // holder txn id
        cursor: usize, // holder batch length at registration (rollback cursor)
    };

    /// Allocate a fresh transaction id.
    pub fn nextTxnId(self: *DB) u64 {
        const id = self.next_txn_id;
        self.next_txn_id += 1;
        return id;
    }

    /// Register a transaction for first-committer-wins tracking.
    pub fn registerTxn(self: *DB, id: u64, begin_seq: keys.SequenceNum) !void {
        try self.active_txns.append(self.allocator, .{ .id = id, .begin_seq = begin_seq });
    }

    /// Unregister a transaction: drops its FCW entry and releases all row
    /// locks it still holds (commit/rollback/deinit all funnel here, so a
    /// lock can never outlive its holder — stale-holder checks unneeded).
    pub fn unregisterTxn(self: *DB, id: u64) void {
        for (self.active_txns.items, 0..) |t, i| {
            if (t.id == id) {
                _ = self.active_txns.orderedRemove(i);
                break;
            }
        }
        // Two-phase (map mutation invalidates live iterators). OOM here
        // releases what was collected and still prunes: cleanup paths must
        // not abort midway leaving stale locks behind.
        var held: std.ArrayList([]const u8) = .empty;
        defer held.deinit(self.allocator);
        var lit = self.row_locks.iterator();
        while (lit.next()) |kv| {
            if (kv.value_ptr.* == id) {
                held.append(self.allocator, kv.key_ptr.*) catch break;
            }
        }
        for (held.items) |k| {
            _ = self.row_locks.remove(k);
            self.allocator.free(k);
        }
        self.removePendsOf(id);
        self.pruneRecentWrites();
    }

    /// True iff `id` belongs to a live transaction.
    fn txnLive(self: *const DB, id: u64) bool {
        for (self.active_txns.items) |t| {
            if (t.id == id) return true;
        }
        return false;
    }

    /// Take the row lock for `id` (fail-fast NOWAIT): locked by another
    /// live txn -> `error.LockConflict`. Own locks re-enter freely.
    /// Stale entries (holder gone) are treated as free — they cannot occur
    /// (unregister releases), the check is defense in depth.
    pub fn tryLock(self: *DB, key: []const u8, id: u64) !void {
        if (self.row_locks.get(key)) |holder| {
            if (holder != id and self.txnLive(holder)) return error.LockConflict;
        }
        const gop = try self.row_locks.getOrPut(self.allocator, key);
        if (!gop.found_existing) {
            gop.key_ptr.* = try self.allocator.dupe(u8, key);
        }
        gop.value_ptr.* = id;
    }

    /// True iff `key` is locked by a live txn other than `id`.
    pub fn lockedByOther(self: *const DB, key: []const u8, id: u64) bool {
        // Fast path: no locks anywhere (common case) costs one branch.
        if (self.row_locks.count() == 0) return false;
        const holder = self.row_locks.get(key) orelse return false;
        if (holder == id) return false;
        return self.txnLive(holder);
    }

    /// Fail iff a *live other* txn pends the same unique prefix (fail-fast
    /// NOWAIT; own entries and dead owners pass). Zero means "no txn".
    pub fn checkUniquePending(self: *const DB, prefix: []const u8, me: u64) !void {
        if (self.pending_unique.count() == 0) return;
        const pend = self.pending_unique.get(prefix) orelse return;
        if (pend.owner == me) return;
        if (self.txnLive(pend.owner)) return error.LockConflict;
    }

    /// Claim a unique prefix for `owner`: fail-fast on other live owners,
    /// first-wins on re-claim (a re-claimed prefix keeps its earliest cursor
    /// so savepoint truncation cannot strand a still-buffered row
    /// unprotected). Call only after the prefix passed all other checks.
    pub fn claimUnique(self: *DB, prefix: []const u8, owner: u64, cursor: usize) !void {
        try self.checkUniquePending(prefix, owner);
        if (self.pending_unique.contains(prefix)) return;
        const kd = try self.allocator.dupe(u8, prefix);
        errdefer self.allocator.free(kd);
        try self.pending_unique.put(self.allocator, kd, .{ .owner = owner, .cursor = cursor });
    }

    /// Drop our pending prefixes registered at/after `cursor` (savepoint
    /// rollback; cursors compare only within one owner). `>=` because the
    /// first statement after the savepoint registers exactly at its length
    /// (checks run before that statement's sink writes). OOM mid-collect
    /// keeps the leftovers: they over-block (fail-safe) until the owner's
    /// commit/rollback sweeps them — never under-block.
    pub fn truncateUniquePending(self: *DB, owner: u64, cursor: usize) void {
        var drop: std.ArrayList([]const u8) = .empty;
        defer drop.deinit(self.allocator);
        var it = self.pending_unique.iterator();
        while (it.next()) |kv| {
            if (kv.value_ptr.owner == owner and kv.value_ptr.cursor >= cursor) {
                drop.append(self.allocator, kv.key_ptr.*) catch return;
            }
        }
        for (drop.items) |k| {
            _ = self.pending_unique.remove(k);
            self.allocator.free(k);
        }
    }

    /// Drop everything owned by `id` (commit/rollback/deinit path; same
    /// OOM caveat as above — leftovers over-block, never under-block).
    fn removePendsOf(self: *DB, id: u64) void {
        var drop: std.ArrayList([]const u8) = .empty;
        defer drop.deinit(self.allocator);
        var it = self.pending_unique.iterator();
        while (it.next()) |kv| {
            if (kv.value_ptr.owner == id) {
                drop.append(self.allocator, kv.key_ptr.*) catch return;
            }
        }
        for (drop.items) |k| {
            _ = self.pending_unique.remove(k);
            self.allocator.free(k);
        }
    }

    /// True iff `key` was point-committed after `begin_seq` (concurrent
    /// with a transaction that began then).
    pub fn hasConflict(self: *const DB, begin_seq: keys.SequenceNum, key: []const u8) bool {
        const s = self.recent_writes.get(key) orelse return false;
        return s > begin_seq;
    }

    /// True iff any range op committed after `begin_seq` (conservative:
    /// ranges are not point-indexed, so they conflict with everything).
    pub fn rangeConflicted(self: *const DB, begin_seq: keys.SequenceNum) bool {
        return self.last_range_seq > begin_seq;
    }

    /// Count a write conflict (aborted commit).
    pub fn noteWriteConflict(self: *DB) void {
        self.metrics.write_conflicts += 1;
    }

    /// Drop conflict-index entries no active transaction can observe:
    /// anything at or below the oldest active begin (with no active txn,
    /// everything is stale). Keeps the index bounded by concurrent-txn
    /// write volume, not total history.
    fn pruneRecentWrites(self: *DB) void {
        if (self.recent_writes.count() == 0) return;
        var floor = self.last_seq + 1;
        for (self.active_txns.items) |t| {
            if (t.begin_seq < floor) floor = t.begin_seq;
        }
        // Two-phase: hash-map modification invalidates live iterators, so
        // collect first, remove after (a skipped stale entry would cause a
        // false WriteConflict later).
        var stale: std.ArrayList([]const u8) = .empty;
        defer stale.deinit(self.allocator);
        var it = self.recent_writes.iterator();
        while (it.next()) |kv| {
            if (kv.value_ptr.* <= floor) {
                stale.append(self.allocator, kv.key_ptr.*) catch return;
            }
        }
        for (stale.items) |k| {
            _ = self.recent_writes.remove(k);
            self.allocator.free(k);
        }
    }

    /// Record a committed batch in the conflict index (point ops with
    /// their exact seqs; range presence bumps the range fence). Skipped
    /// entirely when no transaction is active.
    fn recordCommit(self: *DB, b: *const Batch, base: keys.SequenceNum) !void {
        if (self.active_txns.items.len == 0) return;
        var i: usize = 0;
        while (i < b.ops.items.len) : (i += 1) {
            const seq = base + @as(u64, @intCast(i));
            const gop = try self.recent_writes.getOrPut(self.allocator, b.ops.items[i].key);
            if (!gop.found_existing) {
                gop.key_ptr.* = try self.allocator.dupe(u8, b.ops.items[i].key);
            }
            gop.value_ptr.* = seq;
        }
        if (b.range_dels.items.len + b.range_keys.items.len > 0) {
            self.last_range_seq = base + @as(u64, @intCast(b.len())) - 1;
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
            var builder = try sstable.TableBuilder.initWithCompressionLevel(self.allocator, self.opts.block_size, self.opts.compression, self.opts.zstd_level);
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
                    const off = try blob_mod.appendRecord(self.allocator, self.io, std.Io.Dir.cwd(), self.dirname, bf, d2.user_key, d2.seq, v, self.opts.blob_compression, self.opts.zstd_level);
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
            // Durable before the manifest may reference it.
            try fsyncPath(self.io, dir, sp);
            try self.paranoidVerifyTable(file_num);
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
    /// Snapshot-aware group GC for one user-key version chain [i..j)
    /// (newest-first). Keeps every version newer than `oldest`, plus the
    /// visible chain at `oldest` (newest SET/DEL-terminated run at or below
    /// it, merges included); drops the rest.
    ///
    /// Soundness: a dropped version sits below a terminator visible to the
    /// oldest snapshot, hence invisible to every snapshot >= oldest (chain
    /// reads always terminate at it first). Merge chains stay intact
    /// because the whole visible chain is kept; tombstone shadowing matches
    /// `gcGroupNoSnaps` (merges above a tombstone stay dropped). Rangedel
    /// records are never terminators (same as the no-snapshot path).
    fn gcGroupWithSnap(
        self: *DB,
        owned: []CompactEntry,
        kept_idx: *std.ArrayList(usize),
        i: usize,
        j: usize,
        oldest: keys.SequenceNum,
    ) !void {
        try gcGroupWithSnapFree(self.allocator, owned, kept_idx, i, j, oldest);
    }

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
            r.ensureEntries() catch {
                _ = readers.pop();
                r.deinit();
                self.allocator.destroy(r);
                continue;
            };
            for (r.all_entries.items) |*e| {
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
            r.ensureEntries() catch {
                _ = readers.pop();
                r.deinit();
                self.allocator.destroy(r);
                continue;
            };
            for (r.all_entries.items) |*e| {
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
                // Snapshots pinned: keep everything newer than the oldest
                // snapshot plus its visible chain (oldestSnapshot() finally
                // has a caller); shadowed history below is reclaimed.
                try self.gcGroupWithSnap(owned.items, kept_idx, i, j, self.oldestSnapshot());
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
    /// Publish built images: allocate file numbers in order, write + fsync +
    /// verify each table, then install its metadata. Consumes `built`
    /// (bounds are duped into the version). Buffers belong to `free_gpa`
    /// (pass null when an arena owns them and dies elsewhere); partial
    /// failures propagate with already-published files installed, matching
    /// the previous inline behavior.
    fn publishBuiltFiles(self: *DB, target: usize, built: []BuiltFile, free_gpa: ?std.mem.Allocator) !usize {
        const dir = std.Io.Dir.cwd();
        // On error everything is still owned here (published ones too:
        // FileMeta duped, bytes on disk), so one errdefer covers the slice.
        errdefer {
            if (free_gpa) |g| {
                for (built) |*f| f.deinit(g);
            }
        }
        var n_out: usize = 0;
        for (built) |*f| {
            const fn_ = self.allocFileNum();
            const sp = try manifest.sstPath(self.allocator, self.dirname, fn_);
            defer self.allocator.free(sp);
            try dir.writeFile(self.io, .{ .sub_path = sp, .data = f.bytes });
            // Durable before the manifest may reference it.
            try fsyncPath(self.io, dir, sp);
            try self.paranoidVerifyTable(fn_);
            const fm = try manifest.FileMeta.init(self.allocator, fn_, f.bytes.len, f.smallest, f.largest, f.sseq, f.lseq);
            try self.version.addFile(target, fm);
            n_out += 1;
        }
        if (free_gpa) |g| {
            for (built) |*f| f.deinit(g);
        }
        return n_out;
    }

    fn emitCompactionOutputs(
        self: *DB,
        target: usize,
        owned: []CompactEntry,
        kept: []const usize,
    ) !usize {
        if (kept.len == 0) return 0;
        var built: std.ArrayList(BuiltFile) = .empty;
        defer built.deinit(self.allocator);
        try buildChunkFiles(
            self.allocator,
            self.opts.block_size,
            self.opts.compression,
            self.opts.zstd_level,
            self.opts.target_file_size,
            owned,
            kept,
            &built,
        );
        return try self.publishBuiltFiles(target, built.items, self.allocator);
    }

    /// One subcompaction work item: everything the worker needs is borrowed
    /// (alive across `await`); everything it produces is arena-owned.
    /// File numbers, I/O and version edits stay on the main thread, so chunk
    /// outputs publish in chunk order deterministically.
    const PartitionSlot = struct {
        arena: std.heap.ArenaAllocator,
        block_size: usize,
        compression: compression_mod.Compression,
        zstd_level: i32,
        target_file_size: usize,
        owned: []CompactEntry,
        kept: []const usize,
        outputs: std.ArrayList(BuiltFile),
        err: ?anyerror = null,
    };

    /// Worker body: build one chunk's SST images. Never throws outward —
    /// real errors land in `slot.err` (the group swallows error unions).
    /// Runs on an Io worker thread: touches only the slot arena plus
    /// read-only shared slices, never the caller's allocator or the DB.
    fn buildPartitionJob(slot: *PartitionSlot) std.Io.Cancelable!void {
        buildChunkFiles(
            slot.arena.allocator(),
            slot.block_size,
            slot.compression,
            slot.zstd_level,
            slot.target_file_size,
            slot.owned,
            slot.kept,
            &slot.outputs,
        ) catch |err| {
            slot.err = err;
        };
    }

    /// Emit sorted survivors partitioned into <= parts user-boundary chunks
    /// (no user group straddles a split), one SST run per chunk.
    fn emitPartitioned(
        self: *DB,
        target: usize,
        owned: []CompactEntry,
        kept_idx: []const usize,
        parts: usize,
    ) !usize {
        if (kept_idx.len == 0) return 0;
        if (parts <= 1) return try self.emitCompactionOutputs(target, owned, kept_idx);
        return try self.emitParallel(target, owned, kept_idx, parts);
    }

    /// Parallel subcompactions over `std.Io.Group`: one task per chunk builds
    /// SST images into a thread-local arena; the main thread then publishes
    /// in chunk order (file numbers, writes, version edits), so output is
    /// identical to the sequential path for the same input.
    fn emitParallel(
        self: *DB,
        target: usize,
        owned: []CompactEntry,
        kept_idx: []const usize,
        parts: usize,
    ) !usize {
        var bounds = try chunkBounds(self.allocator, owned, kept_idx, parts);
        defer bounds.deinit(self.allocator);
        var nchunks: usize = 0;
        var b: usize = 0;
        while (b + 1 < bounds.items.len) : (b += 1) {
            if (bounds.items[b] < bounds.items[b + 1]) nchunks += 1;
        }
        if (nchunks == 0) return 0;
        var slots: std.ArrayList(PartitionSlot) = .empty;
        defer slots.deinit(self.allocator);
        // Reserve first: task pointers must stay stable across spawns.
        try slots.ensureTotalCapacity(self.allocator, nchunks);
        b = 0;
        while (b + 1 < bounds.items.len) : (b += 1) {
            const chunk = kept_idx[bounds.items[b]..bounds.items[b + 1]];
            if (chunk.len == 0) continue;
            slots.appendAssumeCapacity(.{
                .arena = std.heap.ArenaAllocator.init(std.heap.page_allocator),
                .block_size = self.opts.block_size,
                .compression = self.opts.compression,
                .zstd_level = self.opts.zstd_level,
                .target_file_size = self.opts.target_file_size,
                .owned = owned,
                .kept = chunk,
                .outputs = .empty,
                .err = null,
            });
        }
        std.debug.assert(slots.items.len == nchunks);
        // Single ownership point for arenas: every image is published first
        // (FileMeta dupes bounds, bytes hit disk), then arenas die together
        // on all paths — success, worker error, or publish failure.
        defer {
            for (slots.items) |*slot| slot.arena.deinit();
        }
        const io = self.io;
        var g: std.Io.Group = .init;
        errdefer g.cancel(io);
        for (slots.items) |*slot| g.async(io, buildPartitionJob, .{slot});
        try g.await(io);
        for (slots.items) |*slot| {
            if (slot.err) |e| return e;
        }
        var n_out: usize = 0;
        for (slots.items) |*slot| {
            // Buffers are arena-owned; the deferred arena deinits free them
            // after FileMeta duped the bounds and bytes hit disk.
            n_out += try self.publishBuiltFiles(target, slot.outputs.items, null);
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
    /// each chunk builds concurrently on an Io worker with a thread-local
    /// arena. Publishing stays on the calling thread in chunk order, so the
    /// result is deterministic.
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
        // Mark: scan all SST entries for blob handles. Fail closed on
        // unreadable tables: sweeping with an incomplete mark set could
        // delete live blob files (a transient IO error is not proof of
        // death). Memtables need no scan: separation happens at flush, so
        // unflushed values are inline and reference no blob files.
        for (0..manifest.num_levels) |lvl| {
            for (self.version.levels[lvl].items) |*fm| {
                const r = try self.getCachedReader(fm.file_num);
                try r.ensureEntries();
                for (r.all_entries.items) |*e| {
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
        // Read-only checkpoints reflect flushed state only: flushing would
        // be a mutation and is refused on read-only handles.
        if (!self.opts.read_only) try self.flush();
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
                    r.ensureEntries() catch continue;
                    for (r.all_entries.items) |*e| {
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
        // Transaction snapshots pin through the same list (Txn.begin calls
        // newSnapshot), so this covers both readers and transactions.
        m.pinned_snapshots = @intCast(self.snapshots.items.len);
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
                const st = r.stats() catch continue;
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

    /// Aggregate table stats across all levels. Entry counts only cover
    /// tables currently resident in the file cache (best-effort by design,
    /// so stats never trigger I/O); use `sstables` for exact per-table data.
    pub fn tableStats(self: *DB) struct { num_files: usize, num_entries: usize, total_bytes: u64 } {
        var f: usize = 0;
        var e: usize = 0;
        var b: u64 = 0;
        for (0..manifest.num_levels) |lvl| {
            for (self.version.levels[lvl].items) |*fm| {
                f += 1;
                b += fm.size;
                if (self.file_cache.lookup(fm.file_num)) |r| {
                    // Best-effort and I/O-free (bytes already resident), but
                    // decoding is CPU work: a reader that never served a full
                    // scan decodes here for exact counts, once.
                    r.ensureEntries() catch continue;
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

    pub const CheckLevelsStats = options_mod.CheckLevelsStats;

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
                try r.ensureEntries();
                var prev_enc: ?[]const u8 = null;
                for (r.all_entries.items) |*e| {
                    if (prev_enc) |p| {
                        if (keys.InternalKey.compareEncoded(p, e.enc_key) == .gt) return error.Corruption;
                    }
                    prev_enc = e.enc_key;
                    st.entries_checked += 1;
                }
                if (r.all_entries.items.len > 0) {
                    if (!std.mem.eql(u8, r.all_entries.items[0].enc_key, fm.smallest_enc)) return error.Corruption;
                    if (!std.mem.eql(u8, r.all_entries.items[r.all_entries.items.len - 1].enc_key, fm.largest_enc)) return error.Corruption;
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
            try r.ensureEntries();
            if (r.num_entries == 0) continue;
            const st = try r.stats();
            const smallest_enc = r.all_entries.items[0].enc_key;
            const largest_enc = r.all_entries.items[r.all_entries.items.len - 1].enc_key;
            var sseq = keys.kMaxSequenceNum;
            var lseq: keys.SequenceNum = 0;
            for (r.all_entries.items) |*e| {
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

    pub const IngestStats = options_mod.IngestStats;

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
            r.ensureEntries() catch {
                _ = readers.pop();
                r.deinit();
                self.allocator.destroy(r);
                continue;
            };
            for (r.all_entries.items) |*e| {
                if (blob_mod.BlobHandle.decode(e.value) != null) {
                    const ed = try keys.InternalKey.decodeBorrowed(e.enc_key);
                    const inl = try self.resolveValue(ed.user_key, e.value);
                    try ext_tmps.append(self.allocator, inl);
                    try borrowed.append(self.allocator, .{ .enc_key = e.enc_key, .value = inl });
                } else {
                    try borrowed.append(self.allocator, .{ .enc_key = e.enc_key, .value = e.value });
                }
            }
        }
        // External files carry their own seqnums; default shows everything.
        // Merge chains still resolve through the configured operator.
        var o = opts;
        o.merger = self.opts.merger();
        return DBIterator.init(self.allocator, borrowed.items, o);
    }

    /// Levels view: file counts per level.
    pub fn levels(self: *const DB) [manifest.num_levels]usize {
        var out: [manifest.num_levels]usize = undefined;
        for (0..manifest.num_levels) |i| out[i] = self.version.levels[i].items.len;
        return out;
    }
};

/// Free-function core of `DB.gcGroupWithSnap` (pure over the entry slice;
/// unit-testable without a database).
fn gcGroupWithSnapFree(
    gpa: std.mem.Allocator,
    owned: []CompactEntry,
    kept_idx: *std.ArrayList(usize),
    i: usize,
    j: usize,
    oldest: keys.SequenceNum,
) !void {
    var k = i;
    while (k < j) {
        const d = try keys.InternalKey.decodeBorrowed(owned[k].enc);
        if (d.seq <= oldest) break;
        k += 1;
    }
    for (i..k) |t| try kept_idx.append(gpa, t);
    var t = k;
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
        for (k..j) |x| try kept_idx.append(gpa, x);
    } else {
        const dt = try keys.InternalKey.decodeBorrowed(owned[t].enc);
        if (dt.kind == .del or dt.kind == .singledel or dt.kind == .deletesized) {
            try kept_idx.append(gpa, t);
        } else {
            for (k..t + 1) |x| try kept_idx.append(gpa, x);
        }
    }
}

const GcCase = struct {
    seq: keys.SequenceNum,
    kind: keys.Kind,
};

/// Build a newest-first test group (all owned; caller frees via list).
fn gcTestGroup(gpa: std.mem.Allocator, cases: []const GcCase) !std.ArrayList(CompactEntry) {
    var out: std.ArrayList(CompactEntry) = .empty;
    errdefer {
        for (out.items) |*e| {
            gpa.free(e.enc);
            gpa.free(e.val);
        }
        out.deinit(gpa);
    }
    for (cases) |c| {
        var enc: std.ArrayList(u8) = .empty;
        defer enc.deinit(gpa);
        try enc.appendSlice(gpa, "k");
        var tr: [8]u8 = undefined;
        keys.encodeTrailer(&tr, c.seq, c.kind);
        try enc.appendSlice(gpa, &tr);
        try out.append(gpa, .{
            .enc = try enc.toOwnedSlice(gpa),
            .val = try gpa.dupe(u8, "v"),
        });
    }
    return out;
}

fn gcKept(gpa: std.mem.Allocator, cases: []const GcCase, oldest: keys.SequenceNum) ![]usize {
    var owned = try gcTestGroup(gpa, cases);
    defer {
        for (owned.items) |*e| {
            gpa.free(e.enc);
            gpa.free(e.val);
        }
        owned.deinit(gpa);
    }
    var kept: std.ArrayList(usize) = .empty;
    errdefer kept.deinit(gpa);
    try gcGroupWithSnapFree(gpa, owned.items, &kept, 0, owned.items.len, oldest);
    return kept.toOwnedSlice(gpa);
}

test "gc with snap drops shadowed history, keeps visible chain" {
    const gpa = std.testing.allocator;
    // SET@12, SET@8, SET@5, oldest 10: keep 12 + visible 8, drop 5.
    {
        const kept = try gcKept(gpa, &.{ .{ .seq = 12, .kind = .set }, .{ .seq = 8, .kind = .set }, .{ .seq = 5, .kind = .set } }, 10);
        defer gpa.free(kept);
        try std.testing.expectEqualSlices(usize, &.{ 0, 1 }, kept);
    }
    // Merge chain intact: MERGE@12, MERGE@8, SET@5 -> all kept.
    {
        const kept = try gcKept(gpa, &.{ .{ .seq = 12, .kind = .merge }, .{ .seq = 8, .kind = .merge }, .{ .seq = 5, .kind = .set } }, 10);
        defer gpa.free(kept);
        try std.testing.expectEqualSlices(usize, &.{ 0, 1, 2 }, kept);
    }
    // Tombstone terminates: DEL@9, SET@5 -> tombstone only.
    {
        const kept = try gcKept(gpa, &.{ .{ .seq = 9, .kind = .del }, .{ .seq = 5, .kind = .set } }, 10);
        defer gpa.free(kept);
        try std.testing.expectEqualSlices(usize, &.{0}, kept);
    }
    // Newer merge + tombstone below: MERGE@12, DEL@9, SET@5 -> [0,1].
    {
        const kept = try gcKept(gpa, &.{ .{ .seq = 12, .kind = .merge }, .{ .seq = 9, .kind = .del }, .{ .seq = 5, .kind = .set } }, 10);
        defer gpa.free(kept);
        try std.testing.expectEqualSlices(usize, &.{ 0, 1 }, kept);
    }
    // Boundary: SET@10 == oldest is visible, SET@5 drops.
    {
        const kept = try gcKept(gpa, &.{ .{ .seq = 10, .kind = .set }, .{ .seq = 5, .kind = .set } }, 10);
        defer gpa.free(kept);
        try std.testing.expectEqualSlices(usize, &.{0}, kept);
    }
    // All newer: nothing drops.
    {
        const kept = try gcKept(gpa, &.{ .{ .seq = 12, .kind = .set }, .{ .seq = 11, .kind = .set } }, 10);
        defer gpa.free(kept);
        try std.testing.expectEqualSlices(usize, &.{ 0, 1 }, kept);
    }
    // Newer tombstone + older base: DEL@12, SET@5 -> both kept.
    {
        const kept = try gcKept(gpa, &.{ .{ .seq = 12, .kind = .del }, .{ .seq = 5, .kind = .set } }, 10);
        defer gpa.free(kept);
        try std.testing.expectEqualSlices(usize, &.{ 0, 1 }, kept);
    }
    // Merge-only history below horizon stays whole.
    {
        const kept = try gcKept(gpa, &.{ .{ .seq = 8, .kind = .merge }, .{ .seq = 6, .kind = .merge } }, 10);
        defer gpa.free(kept);
        try std.testing.expectEqualSlices(usize, &.{ 0, 1 }, kept);
    }
}
