//! DB：Pebble 兼容的 LSM key-value store。
//! MemTable + WAL + SSTables + Manifest + Leveled compaction +
//! snapshots、batches、iterators、checkpoints。zig-modern 风格。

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
const compaction_mod = @import("compaction.zig");

pub const WriteOptions = options_mod.WriteOptions;
pub const ExciseSpan = options_mod.ExciseSpan;

pub const Batch = batch_mod.Batch;
pub const DBIterator = iterator_mod.DBIterator;
pub const IterOptions = iterator_mod.IterOptions;

// Compaction 文件构建类型位于 `compaction.zig`（纯辅助，
// 可独立测试）。别名让下方 orchestrator 代码
// 不必每行加前缀即可读。
const CompactEntry = compaction_mod.Entry;
const BuiltFile = compaction_mod.BuiltFile;

fn buildOptsOf(opts: Options) compaction_mod.BuildOptions {
    return .{
        .block_size = opts.block_size,
        .compression = opts.compression,
        .zstd_level = opts.zstd_level,
        .target_file_size = opts.target_file_size,
    };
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
    /// 磁盘状态与上次持久化分叉后为 true；让 `close`
    /// 在只读 workload 上跳过冗余重写。
    dirty: bool,
    metrics: Metrics,
    /// First-committer-wins 索引：user key -> last point-commit seq。
    /// 仅在 transaction 活跃时填充（否则零成本 autocommit
    /// 快速路径）；裁剪到最老活跃 txn begin。
    recent_writes: std.StringHashMapUnmanaged(keys.SequenceNum),
    /// FCW + 行锁的 live transactions（id 唯一，begin 可重复）。
    active_txns: std.ArrayList(ActiveTxn),
    /// 下一个 transaction id（0 = none）。
    next_txn_id: u64,
    /// 行锁：user key -> holder txn id（严格 2PL 持有：仅在
    /// commit/rollback 时释放；构造上不可能有 stale holder）。
    row_locks: std.StringHashMapUnmanaged(u64),
    /// 待处理的 unique-index 前缀：colenc 前缀字节 -> {owner, cursor}。
    /// UNIQUE insert 在写入前注册其前缀；并发同值 insert
    /// fast-fail（NOWAIT）而非滑过彼此进入 commit-time 重复——
    /// FCW key 检查看不到（不同 PK => 不同 key）。随 owner 的锁释放。
    /// （不同 PK => 不同 key）。随 owner 的锁释放。
    pending_unique: std.StringHashMapUnmanaged(PendingUnique),
    /// 已提交 range op batch 消费的 last seq（无则 0）。
    /// 并发 range 写保守地与所有活跃 point txn 冲突
    /// （range 不按 point 索引）。
    last_range_seq: keys.SequenceNum,

    // ---------------------------------------------------------------
    // 打开 / 关闭
    // ---------------------------------------------------------------

    /// 打开或创建数据库，把 WAL replay 进活跃 memtable。
    /// 调用方拥有返回的指针直到 `close`。
    pub fn open(allocator: std.mem.Allocator, io: std.Io, dirname: []const u8, opts: Options) !*DB {
        // 先做大声配置检查：拼写错的 merger/comparer 名字必须在这里失败，
        // 而非静默以不同 merge 语义启动。
        try opts.validate();
        const dir = std.Io.Dir.cwd();
        // 只读打开不得产生任何副作用。
        if (!opts.read_only) {
            dir.createDirPath(io, dirname) catch |err| switch (err) {
                error.PathAlreadyExists => {},
                else => |e| return e,
            };
        }
        // 通过 MANIFEST 检查存在性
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
            // 仅 ratchet：请求版本更新时采纳，但绝不
            // 低于已存储版本。下方分支持久化它。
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

        // Replay 现有 WAL（尝试文件号 1..next_file+4）。
        // 按顺序收集每个 log 的 batch。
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
        // Replay 用的临时 memtable（单个）。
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
                // 用存储的 seq 应用（points -> mem，spans -> keyspan stores）
                const base = if (b.seq == 0) replayed_max + 1 else b.seq;
                for (b.ops.items, 0..) |*op, idx| {
                    const s: keys.SequenceNum = base + @as(u64, @intCast(idx));
                    // 此处 OOM 必须大声 fail open：跳过一个 op 会
                    // 静默丢失 WAL 声称 durable 的写入。
                    try replay_mem.put(s, op.kind, op.key, op.value);
                    if (s > replayed_max) replayed_max = s;
                }
                var rseq = base + @as(u64, @intCast(b.pointLen()));
                for (b.range_dels.items) |*rd| {
                    // 同样规则：丢弃的 tombstone 会复活已删除数据。
                    try self.range_dels.add(rd.start, rd.end, rseq);
                    if (rseq > replayed_max) replayed_max = rseq;
                    // 记住下方 eager-DEL 重物化：point DEL 是 WAL-bypassed，
                    // 因此仅 spans 在重启后不会遮蔽 SST 中的 key。
                    // 仅 spans 在重启后不会遮蔽 SST 中的 key。
                    const sd = try allocator.dupe(u8, rd.start);
                    errdefer allocator.free(sd);
                    const ed = try allocator.dupe(u8, rd.end);
                    errdefer allocator.free(ed);
                    try replay_spans.append(allocator, .{ .start = sd, .end = ed, .seq = rseq });
                    rseq += 1;
                }
                for (b.range_keys.items) |*rk| {
                    if (rk.kind == 1) try self.range_keys.rangeKeySet(rk.start, rk.end, rk.suffix, rk.value, rseq);
                    if (rk.kind == 2) try self.range_keys.rangeKeyUnset(rk.start, rk.end, rk.suffix, rseq);
                    if (rk.kind == 3) try self.range_keys.rangeKeyDelete(rk.start, rk.end, rseq);
                    if (rseq > replayed_max) replayed_max = rseq;
                    rseq += 1;
                }
                // log_data 仅 WAL；跳过 replay。
                // 若 replayed log 属于已 flush 数据则移除？暂保留；
                // 已 flush memtable 的 log 应在 flush 时删除，
                // 因此剩余 log 都是 live 的。
            }
        }
        self.last_seq = replayed_max;
        // 加载持久化的 keyspan，上方 WAL replay 已加入更新的 spans。
        // （相同 seq 的重复是无害的幂等覆盖。）
        try self.loadKeyspans();

        if (has_live_logs) {
            // 把 replayed mem 采纳为活跃；分配新的 log number。
            const m = try allocator.create(memtable.MemTable);
            errdefer {
                // 采纳后 open() 失败不得泄漏 memtable：
                // self 在无 close() 的情况下被销毁，因此这里释放。
                // （`adopted` 标志使外层 replay_mem defer 失效。）
                m.deinit();
                allocator.destroy(m);
            }
            m.* = replay_mem;
            adopted = true;
            m.log_num = self.next_file;
            self.mem = m;
            self.wal_num = self.next_file;
            self.next_file += 1;
            // 从 replay 重建 WAL 内容？不——创建空的新 WAL；
            // replayed 数据在 mem 中但不在新 WAL。为保持 durable，
            // 应把当前 mem 内容写入新 WAL。
            // 最简单：保留旧 logs 与新 log；flush 时按 mem 删除。
            // 目前新 WAL 留空；replayed 数据的 durable 依赖
            // 旧 log 文件仍存在。可以。
            // 在原始 tombstone seq 处重物化 eager point DEL
            // （snapshot-exact，无需改变 last_seq）。
            for (replay_spans.items) |*sp| {
                try self.materializeRangeDel(sp.start, sp.end, sp.seq);
            }
            if (!self.opts.read_only) try self.persistManifest();
        } else {
            const m = try allocator.create(memtable.MemTable);
            var m_init = false;
            errdefer {
                // init() 失败时自行清理（见 MemTable.init），因此仅
                // 在表确实构造后 deinit。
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

    /// Flush WAL 状态，持久化元数据并释放一切包括 `self`。
    /// 尽力 durable：持久化失败被吞掉（这里没有 logger）。
    /// 仅在调用方无法传播错误的路径使用（plain `defer`）；
    /// durable 重要的地方调用 `closeWithError`。
    /// durable 重要的地方调用 `closeWithError`。
    pub fn close(self: *DB) void {
        self.closeWithError() catch {};
    }

    /// 可失败的 close：持久化 dirty 状态并报告失败，而非
    /// 吞掉（磁盘满、目录消失、权限丢失——
    /// 全部大声）。所有路径都释放资源：持久化失败
    /// 返回错误并仍释放一切（错误关乎数据，
    /// 绝不关乎泄漏）。所有权说明：与 `close` 一样，此调用
    /// 消耗 handle（`self` 被销毁）——之后绝不触碰 `db`，
    /// 成功或失败都是。推荐调用模式：
    /// `defer db.close()` 作安全网，加上尾随
    /// 成功路径的 `try db.syncAll()`（deferred close 此时
    /// 发现无 dirty 只释放；早期错误返回净额
    /// 仍尽力释放）。
    pub fn closeWithError(self: *DB) !void {
        if (self.closed) return;
        self.closed = true;
        // 先持久化，以便失败时仍释放下方一切。
        if (!self.opts.read_only and self.dirty) {
            errdefer self.freeResources();
            try self.syncWal();
            try self.persistManifest();
            try self.persistKeyspans();
        }
        self.freeResources();
    }

    /// 在不关闭的情况下持久化所有 dirty 状态（close 的可失败半边）。
    /// 成功时 `dirty` 清除，因此后续 `close()` 只释放。让调用方
    /// 大声报告 durable 失败，同时保留 plain
    /// `defer db.close()` 安全网（它单独无法传播错误）。
    pub fn syncAll(self: *DB) !void {
        if (self.closed) return;
        if (self.opts.read_only or !self.dirty) return;
        try self.syncWal();
        try self.persistManifest();
        try self.persistKeyspans();
        self.dirty = false;
    }

    /// 释放所有 owned 状态并销毁 `self`（close 的不可失败半边）。
    fn freeResources(self: *DB) void {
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

    /// 保存此 DB 的 WAL 文件的目录（Options.wal_dir 或 DB 目录）。
    fn walDir(self: *const DB) []const u8 {
        return self.opts.wal_dir orelse self.dirname;
    }

    /// 按路径 fsync 已存在的文件（为刚写入数据 durable）。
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
        // crash-safe 替换：fsync 临时文件，然后原子 rename 覆盖
        // MANIFEST（原地 torn 写会使 DB 不可打开）。
        // 注意：此 std 版本无 dir fsync；OS 崩溃时目录项
        // 丢失可能隐藏 rename（文件数据本身安全）。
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

    /// 重新加载刚写入的 manifest 并比较 watermark（paranoid）。
    fn verifyManifest(self: *DB) !void {
        const dir = std.Io.Dir.cwd();
        var check = (try manifest.Version.load(self.allocator, self.io, dir, self.dirname)) orelse return error.Corruption;
        defer check.version.deinit();
        if (check.next_file != self.next_file) return error.Corruption;
        if (check.last_seq != self.last_seq) return error.Corruption;
        if (check.version.numFiles() != self.version.numFiles()) return error.Corruption;
    }

    /// 重新打开刚写入的表以校验 magic/CRC/解析完整性。
    /// 仅在 `paranoid_checks` 时运行（默认开）；绕过缓存
    /// 以获得独立读取路径。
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
                    // 解码错误中断（torn 文件）；OOM 传播（
                    // 丢弃的 span 会复活已删除数据）。
                    try self.range_dels.add(st, en, sq);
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
                    if (kint == 1) try self.range_keys.rangeKeySet(st, en, xs, vv, sq);
                    if (kint == 2) try self.range_keys.rangeKeyUnset(st, en, xs, sq);
                    if (kint == 3) try self.range_keys.rangeKeyDelete(st, en, sq);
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
    // 写入
    // ---------------------------------------------------------------

    /// 用默认写选项原子提交 batch。
    pub fn apply(self: *DB, b: *Batch) !void {
        return self.applyWithOptions(b, .{});
    }

    /// 原子提交 batch，遵守 sync/durability 选项。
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
        _ = try self.mem.applyBatch(b, base);
        // Range ops 在 point ops 之后、按存储顺序消费 seq。
        var rseq = base + @as(u64, @intCast(b.pointLen()));
        for (b.range_dels.items) |*rd| {
            try self.range_dels.add(rd.start, rd.end, rseq);
            // Eager 物化使用相同 seq（snapshot-exact 遮蔽；
            // 不消耗额外 seq）。即使 RANGEDELS 文件丢失也
            // 能恢复。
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
        // durable 之后的 conflict-index 记账（记录精确 seq；
        // 无 transaction 活跃时完全 no-op）。
        try self.recordCommit(b, base);
        self.pruneRecentWrites();
        try self.maybeRotateAndFlush();
    }

    /// 为 [start,end) 当前覆盖的所有 key 写 point DEL（带 `seq`，
    /// tombstone 自身的 seq）。Snapshot-exact：DEL 可见 iff
    /// tombstone 可见。WAL-bypassed durable 辅助。
    fn materializeRangeDel(self: *DB, start: []const u8, end: []const u8, seq: keys.SequenceNum) !void {
        // 有界扫描：边界/前缀之外的文件在任何 I/O 或拷贝前
        // 被裁剪，因此大 DB 上的小 range 仍便宜。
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

    /// 写一个 key/value 对。
    pub fn set(self: *DB, key: []const u8, value: []const u8) !void {
        return self.setWithOptions(key, value, .{});
    }

    /// 写一个 key/value 对，带显式 durability 选项。
    pub fn setWithOptions(self: *DB, key: []const u8, value: []const u8, wopts: WriteOptions) !void {
        var b = Batch.init(self.allocator);
        defer b.deinit();
        try b.set(key, value);
        try self.applyWithOptions(&b, wopts);
    }

    /// 写 tombstone 隐藏 `key` 的所有旧版本。
    pub fn delete(self: *DB, key: []const u8) !void {
        var b = Batch.init(self.allocator);
        defer b.deinit();
        try b.delete(key);
        try self.apply(&b);
    }

    /// 写 single-delete tombstone（简化语义：表现为 DEL）。
    pub fn singleDelete(self: *DB, key: []const u8) !void {
        var b = Batch.init(self.allocator);
        defer b.deinit();
        try b.singleDelete(key);
        try self.apply(&b);
    }

    /// 写 sized tombstone；`value_size` 是建议性 WAL 元数据。
    pub fn deleteSized(self: *DB, key: []const u8, value_size: u64) !void {
        var b = Batch.init(self.allocator);
        defer b.deinit();
        try b.deleteSized(key, value_size);
        try self.apply(&b);
    }

    /// 追加 merge operand（在 base value 上逗号追加）。
    pub fn merge(self: *DB, key: []const u8, value: []const u8) !void {
        var b = Batch.init(self.allocator);
        defer b.deinit();
        try b.merge(key, value);
        try self.apply(&b);
    }

    /// 追加 WAL-only payload（绝不应用到 keyspace）。
    pub fn logData(self: *DB, data: []const u8) !void {
        return self.logDataWithOptions(data, .{});
    }

    /// 追加 WAL-only payload，带显式 durability 选项。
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

    /// 在 [start,end) 上设置带给定 suffix 的 range key。
    pub fn rangeKeySet(self: *DB, start: []const u8, end: []const u8, suffix: []const u8, value: []const u8) !void {
        var b = Batch.init(self.allocator);
        defer b.deinit();
        try b.rangeKeySet(start, end, suffix, value);
        try self.apply(&b);
    }

    /// 清除 [start,end) 上 range keys 的一个 suffix。
    pub fn rangeKeyUnset(self: *DB, start: []const u8, end: []const u8, suffix: []const u8) !void {
        var b = Batch.init(self.allocator);
        defer b.deinit();
        try b.rangeKeyUnset(start, end, suffix);
        try self.apply(&b);
    }

    /// 删除 [start,end) 上的所有 range keys。
    pub fn rangeKeyDelete(self: *DB, start: []const u8, end: []const u8) !void {
        var b = Batch.init(self.allocator);
        defer b.deinit();
        try b.rangeKeyDelete(start, end);
        try self.apply(&b);
    }

    /// 覆盖 `key` 的最新可见 range-key SET（null snapshot = latest）。
    pub fn rangeKeyLookup(self: *DB, key: []const u8, snapshot: ?keys.SequenceNum) ?*const keyspan_mod.RangeKey {
        const snap = snapshot orelse self.last_seq;
        return self.range_keys.lookup(key, snap);
    }

    /// 空的非索引 batch。
    pub fn newBatch(self: *DB) Batch {
        return Batch.init(self.allocator);
    }

    /// 空的非索引 batch（size hint 当前未用）。
    pub fn newBatchWithSize(self: *DB, size_hint: usize) Batch {
        _ = size_hint;
        return Batch.init(self.allocator);
    }

    /// 提交前可读/可迭代的空 batch。
    pub fn newIndexedBatch(self: *DB) Batch {
        return Batch.initIndexed(self.allocator);
    }

    /// 空的索引 batch（size hint 当前未用）。
    pub fn newIndexedBatchWithSize(self: *DB, size_hint: usize) Batch {
        _ = size_hint;
        return Batch.initIndexed(self.allocator);
    }

    fn maybeRotateAndFlush(self: *DB) !void {
        // 窄视图：flush/compact 决策只看到自己的旋钮。
        const mem_opts = self.opts.memtableOptions();
        const cmp_opts = self.opts.compactionOptions();
        if (self.mem.approxSize() < mem_opts.size_bytes) return;
        if (self.immutables.items.len + 1 >= cmp_opts.l0_stop_writes_threshold) {
            // stop-writes：同步强制 flush
            try self.rotateMemtable();
            try self.flushImmutables();
            return;
        }
        try self.rotateMemtable();
        // 同步 flush 最老以保持测试确定性
        try self.flushImmutables();
        try self.maybeAutoCompact();
    }

    fn rotateMemtable(self: *DB) !void {
        const m = try self.allocator.create(memtable.MemTable);
        errdefer self.allocator.destroy(m);
        const new_log = self.allocFileNum();
        m.* = try memtable.MemTable.init(self.allocator, new_log, self.opts.memtableOptions().backend);
        try self.immutables.append(self.allocator, self.mem);
        self.mem = m;
        self.log.reset();
        self.wal_num = new_log;
        self.dirty = true;
        // 这里分配新的 WAL 身份；文件在
        // 首次 sync 时物化（增量 WAL 写）。
        if (self.opts.listener.on_wal_created) |f| f(&.{ .file_num = new_log, .bytes = 0 });
        try self.syncWal();
        try self.persistManifest();
    }

    // ---------------------------------------------------------------
    // 读取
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

    /// `key` 的最新 owned value，或不存在/已删除时 null。
    pub fn get(self: *DB, key: []const u8) !?[]u8 {
        return self.getAt(key, self.last_seq);
    }

    const LevelFold = union(enum) {
        miss,
        found: ?[]u8,
    };

    /// 把一个 level 的借用 chain 折叠进 owned 跨 level merge
    /// 累加器（解析 blob 句柄）。`.miss` 继续下降；
    /// `.found` 以 owned value（或 tombstone null）终止。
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

    /// `snapshot` 时 `key` 的 owned value（merge chains 跨 level 解析）。
    pub fn getAt(self: *DB, key: []const u8, snapshot: keys.SequenceNum) !?[]u8 {
        try self.checkOpen();
        self.metrics.keys_read += 1;
        // 跨 level merge 累积（newest-first）。仅 merge 的段
        // 继续下降；第一个 SET/DEL 段终止读取。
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
        // SSTs：L0 newest-first，然后 L1..L6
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
                // user keys 上的快速 range 检查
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

    /// 表的借用打开 reader，经双缓存加载。
    pub fn getCachedReader(self: *DB, file_num: u64) !*sstable.TableReader {
        if (self.file_cache.lookup(file_num)) |r| {
            self.metrics.file_cache_hits += 1;
            return r;
        }
        self.metrics.file_cache_misses += 1;
        const fm_tmp = blk: {
            // 查找 meta 以获取 size hints（非严格需要）。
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
        // 原始文件字节经 block cache，因此重复打开同一
        // 表避免磁盘读（capacity 0 禁用缓存）。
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

    /// 为已删除表丢弃所有缓存状态（双缓存）。
    fn evictCaches(self: *DB, file_num: u64) void {
        self.file_cache.evict(file_num);
        if (self.opts.block_cache_capacity == 0) return;
        var cache_key_buf: [32]u8 = undefined;
        const cache_key = std.fmt.bufPrint(&cache_key_buf, "sst-{d}", .{file_num}) catch return;
        self.block_cache.remove(cache_key);
    }

    /// 把可能带 blob 句柄的值解析为 owned inline 字节。
    /// Blob 文件镜像经 block cache（'blob-<num>'），因此重复
    /// 解析不重读文件。非句柄原样通过；
    /// 无法解析的句柄（文件缺失、坏记录、key 或
    /// 长度不匹配）是损坏，绝不静默垃圾值。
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
        // live 句柄背后的缺失 blob 文件是悬空引用。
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

    /// 从 blob 文件镜像按句柄校验解析一条记录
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

    /// 一个 SST 的借用 chain（切片借用缓存 reader；
    /// 由单次读中的 `foldLevelChain` 瞬时消费）。
    fn sstGetChain(self: *DB, fm: *const manifest.FileMeta, key: []const u8, snapshot: keys.SequenceNum) !?keys.Chain {
        const r = self.getCachedReader(fm.file_num) catch |err| switch (err) {
            error.FileNotFound => return null,
            else => |e| return e,
        };
        self.metrics.sst_reads += 1;
        return try r.getChain(key, snapshot, self.allocator);
    }

    // ---------------------------------------------------------------
    // 迭代器与 snapshots
    // ---------------------------------------------------------------

    /// 当且仅当表的 key span 能为给定 bounds/prefix 的迭代
    /// 贡献。与 snapshot 无关，因此跳过是精确的：
    /// 文件可能贡献的任何 key 都在其 span 内。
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

    /// 整个 keyspace 的 detached snapshot 迭代器。
    /// 成本 O(匹配条目)：边界/前缀之外的文件跨度
    /// 无需 I/O 即跳过，但保留的全部 dup 并 upfront 排序
    /// （尚无惰性 merge 迭代器）。
    pub fn newIter(self: *DB, opts: IterOptions) !DBIterator {
        try self.checkOpen();
        var o = opts;
        // 读取始终通过配置的 operator 解析。
        o.merger = self.opts.merger();
        if (o.snapshot == keys.kMaxSequenceNum and opts.snapshot == keys.kMaxSequenceNum) {
            // 默认：当前 seq（调用方传默认得到最新）
            o.snapshot = self.last_seq;
        }
        var borrowed: std.ArrayList(iterator_mod.BorrowedEntry) = .empty;
        defer borrowed.deinit(self.allocator);
        // memtables（内存表）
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
        // SST 通过共享 reader cache；边界/前缀跨度之外的
        // 文件无需任何 I/O 或拷贝即跳过。
        // 每条条目立即 dup 进 `tmps`：本循环中后续 cache 查找
        // 可能淘汰更早的文件，因此跨迭代借用 reader
        // 内存会悬空（use-after-free）。
        // Blob 句柄 eager 解析（init dup 后释放 temps）。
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

    /// 带表属性预过滤的迭代器：整张 SST 若属性证明
    /// 无关则在解码前跳过。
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
        // 见 newIter：每文件 dup 条目，因为本循环中后续 cache
        // 查找可能淘汰更早借用的 reader。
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
                if (!filter.intersects(&props)) continue; // 跳过整表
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

    /// 活跃 merge operator（用于 transaction merge-folding 等）。
    pub fn merger(self: *const DB) *const @import("merger.zig").Merger {
        return self.opts.merger();
    }

    /// 钉住当前序号以获得一致读。
    pub fn newSnapshot(self: *DB) !Snapshot {
        try self.checkOpen();
        try self.snapshots.append(self.allocator, self.last_seq);
        return .{ .seq = self.last_seq };
    }

    /// 释放 snapshot（幂等）。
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

    /// Live transaction 记录（DB 生命周期内 id 唯一）。
    pub const ActiveTxn = struct {
        id: u64,
        begin_seq: keys.SequenceNum,
    };

    /// 一个待处理的 UNIQUE 前缀注册。
    pub const PendingUnique = struct {
        owner: u64, // holder txn id
        cursor: usize, // 注册时 holder batch 长度（rollback 游标）
    };

    /// 分配新的 transaction id。
    pub fn nextTxnId(self: *DB) u64 {
        const id = self.next_txn_id;
        self.next_txn_id += 1;
        return id;
    }

    /// 注册 transaction 以跟踪 first-committer-wins。
    pub fn registerTxn(self: *DB, id: u64, begin_seq: keys.SequenceNum) !void {
        try self.active_txns.append(self.allocator, .{ .id = id, .begin_seq = begin_seq });
    }

    /// 注销 transaction：丢弃其 FCW 条目并释放它仍持有的
    /// 所有行锁（commit/rollback/deinit 都汇集这里，因此锁
    /// 绝不会比 holder 存活得更久——stale-holder 检查不必）。
    pub fn unregisterTxn(self: *DB, id: u64) void {
        for (self.active_txns.items, 0..) |t, i| {
            if (t.id == id) {
                _ = self.active_txns.orderedRemove(i);
                break;
            }
        }
        // 两阶段（map 变更使 live 迭代器失效）。此处 OOM
        // 释放已收集的并仍裁剪：清理路径不得中途
        // 中止留下 stale 锁。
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

    /// 当且仅当 `id` 属于 live transaction。
    fn txnLive(self: *const DB, id: u64) bool {
        for (self.active_txns.items) |t| {
            if (t.id == id) return true;
        }
        return false;
    }

    /// 为 `id` 取行锁（fail-fast NOWAIT）：被其它
    /// live txn -> `error.LockConflict`. Own locks re-enter freely.
    /// Stale 条目（holder 已消失）视为 free——不可能发生
    /// （unregister 会释放），此检查是纵深防御。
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

    /// 当且仅当 `key` 被 `id` 之外的 live txn 锁定。
    pub fn lockedByOther(self: *const DB, key: []const u8, id: u64) bool {
        // 快速路径：任何地方都无锁（常见情况）只需一个分支。
        if (self.row_locks.count() == 0) return false;
        const holder = self.row_locks.get(key) orelse return false;
        if (holder == id) return false;
        return self.txnLive(holder);
    }

    /// 当 *其它 live* txn 挂起相同 unique 前缀时失败（fail-fast
    /// NOWAIT；自身条目与 dead owner 通过）。0 表示“无 txn”。
    pub fn checkUniquePending(self: *const DB, prefix: []const u8, me: u64) !void {
        if (self.pending_unique.count() == 0) return;
        const pend = self.pending_unique.get(prefix) orelse return;
        if (pend.owner == me) return;
        if (self.txnLive(pend.owner)) return error.LockConflict;
    }

    /// 为 `owner` 声明 unique 前缀：对其它 live owner fail-fast，
    /// 重声明 first-wins（重声明的前缀保留最早游标，
    /// 以便 savepoint 截断不能让仍缓冲的行
    /// 失去保护）。仅在前缀通过所有其它检查后调用。
    pub fn claimUnique(self: *DB, prefix: []const u8, owner: u64, cursor: usize) !void {
        try self.checkUniquePending(prefix, owner);
        if (self.pending_unique.contains(prefix)) return;
        const kd = try self.allocator.dupe(u8, prefix);
        errdefer self.allocator.free(kd);
        try self.pending_unique.put(self.allocator, kd, .{ .owner = owner, .cursor = cursor });
    }

    /// 丢弃在 `cursor` at/after 注册的我们自己的待处理前缀（savepoint
    /// 回滚；游标仅在同一 owner 内比较）。用 `>=` 因为
    /// savepoint 之后的第一条语句恰好在其长度处注册
    /// （检查在该语句的 sink 写入前运行）。收集中途 OOM
    /// 保留 leftovers：它们过度阻塞（fail-safe）直到 owner 的
    /// commit/rollback 清扫——绝不 under-block。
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

    /// 丢弃 `id` 拥有的全部（commit/rollback/deinit 路径；同
    /// 上 OOM 说明——leftovers over-block，绝不 under-block）。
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

    /// 当且仅当 `key` 在 `begin_seq` 之后 point-committed（与
    /// 此时开始的 transaction 并发）。
    pub fn hasConflict(self: *const DB, begin_seq: keys.SequenceNum, key: []const u8) bool {
        const s = self.recent_writes.get(key) orelse return false;
        return s > begin_seq;
    }

    /// 当且仅当 `begin_seq` 之后有 range op 提交（保守：
    /// range 不按 point 索引，因此与一切冲突）。
    pub fn rangeConflicted(self: *const DB, begin_seq: keys.SequenceNum) bool {
        return self.last_range_seq > begin_seq;
    }

    /// 计数一次写冲突（aborted commit）。
    pub fn noteWriteConflict(self: *DB) void {
        self.metrics.write_conflicts += 1;
    }

    /// 丢弃没有活跃 transaction 可观察的 conflict-index 条目：
    /// 任何 <= 最老活跃 begin 的（无活跃 txn 时，
    /// 全部 stale）。使 index 受并发 txn
    /// 写入量而非总历史限制。
    fn pruneRecentWrites(self: *DB) void {
        if (self.recent_writes.count() == 0) return;
        var floor = self.last_seq + 1;
        for (self.active_txns.items) |t| {
            if (t.begin_seq < floor) floor = t.begin_seq;
        }
        // 两阶段：hash-map 修改使 live 迭代器失效，因此
        // 先收集，后移除（跳过的 stale 条目会
        // 导致后续 false WriteConflict）。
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

    /// 在 conflict index 记录已提交 batch（point ops 带
    /// 其精确 seq；range 存在时 bump range fence）。当无
    /// transaction 活跃时完全跳过。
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
    // Flush（刷盘）
    // ---------------------------------------------------------------

    /// 冻结活跃 memtable 并把所有 immutable 持久化为 L0 表。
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
                // 删除其 WAL
                const dir = std.Io.Dir.cwd();
                const lp = try manifest.walPath(self.allocator, self.walDir(), m.log_num);
                defer self.allocator.free(lp);
                dir.deleteFile(self.io, lp) catch {};
                continue;
            }
            const file_num = self.allocFileNum();
            // 按顺序从 memtable 内容构建 SST
            var builder = try sstable.TableBuilder.initWithCompressionLevel(self.allocator, self.opts.block_size, self.opts.compression, self.opts.zstd_level);
            defer builder.deinit();
            var it = m.iterator();
            var smallest: ?[]const u8 = null;
            var largest: ?[]const u8 = null;
            var sseq: keys.SequenceNum = keys.kMaxSequenceNum;
            var lseq: keys.SequenceNum = 0;
            // Blob sidecar for this flush（首次大值时惰性分配）。
            var blob_file: ?u64 = null;
            // 临时 owned 句柄缓冲区（builder.add 会 dup，因此用后释放）。
            var handle_tmps: std.ArrayList([]u8) = .empty;
            defer {
                for (handle_tmps.items) |h| self.allocator.free(h);
                handle_tmps.deinit(self.allocator);
            }
            while (it.valid()) : (it.next()) {
                const v = it.value();
                var store_val: []const u8 = v;
                // 仅 externalize plain SET（tombstone 为空；merge 保持 inline）。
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
            // manifest 可引用它之前先 durable。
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
            // 删除已 flush memtable 的 WAL
            const lp = try manifest.walPath(self.allocator, self.walDir(), m.log_num);
            defer self.allocator.free(lp);
            dir.deleteFile(self.io, lp) catch {};
            try self.persistManifest();
        }
        try self.maybeAutoCompact();
    }

    // ---------------------------------------------------------------
    // Compaction（压缩）
    // ---------------------------------------------------------------

    fn maybeAutoCompact(self: *DB) !void {
        if (self.opts.read_only) return;
        const cmp_opts = self.opts.compactionOptions();
        switch (self.opts.compaction_style) {
            .fifo => try self.maybeFifoCompact(),
            .universal => try self.maybeUniversalCompact(),
            .leveled => {
                if (self.version.levels[0].items.len >= cmp_opts.l0_compaction_threshold) {
                    const parts = @max(cmp_opts.subcompaction_concurrency, 1);
                    if (parts > 1) {
                        try self.compactLevelSubcompacted(0, parts);
                    } else {
                        try self.compactLevel(0);
                    }
                }
                // level size 触发（很粗）：若 level size > target*10^level-ish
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

    /// FIFO：丢弃超出 count/byte 上限的最老文件（队列语义）。
    fn maybeFifoCompact(self: *DB) !void {
        const cmp_opts = self.opts.compactionOptions();
        var total_files: usize = 0;
        var total_bytes: u64 = 0;
        var removed_any = false;
        for (0..manifest.num_levels) |lvl| {
            total_files += self.version.levels[lvl].items.len;
            total_bytes += self.version.levelSize(lvl);
        }
        while (total_files > cmp_opts.fifo_max_files or total_bytes > cmp_opts.fifo_max_bytes) {
            // 在所有 level 中找最老文件（最小 file_num）。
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
            // 移除前窥探大小。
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

    /// Universal：把所有文件合并为 L6 上的单个 sorted run。
    fn maybeUniversalCompact(self: *DB) !void {
        var total: usize = 0;
        for (0..manifest.num_levels) |lvl| total += self.version.levels[lvl].items.len;
        if (total < 2) return;
        // 仅在 L0 堆积或总数超过 4 runs 时自动触发。
        if (self.version.levels[0].items.len < self.opts.compactionOptions().l0_compaction_threshold and total < 4) return;
        try self.compactUniversal();
    }

    /// 把每个 level 都合并成单个 sorted run（universal 风格）。
    pub fn compactUniversal(self: *DB) !void {
        try self.checkWritable();
        // 收集所有 level 的所有文件作为输入，合并到 L6。
        var n_inputs: usize = 0;
        for (0..manifest.num_levels) |lvl| n_inputs += self.version.levels[lvl].items.len;
        if (n_inputs < 2) return;
        // 逐 level 自底向上复用 leveled 机制更简单，
        // 且对正确性等价；然后通过重复 compaction
        // 把一切移到 L6。为直接起见，把 L0..L5 各压入下一级。
        for (0..manifest.num_levels - 1) |lvl| {
            if (self.version.levels[lvl].items.len == 0) continue;
            try self.compactLevel(lvl);
        }
    }

    /// 手动 compaction。两侧 bound 都为 null 则压全部；否则每 level
    /// 只有与 [start, end) 重叠的文件参与（缺失侧
    /// 无界）。
    pub fn compact(self: *DB, start: ?[]const u8, end: ?[]const u8) !void {
        try self.checkWritable();
        const parts = @max(self.opts.compactionOptions().subcompaction_concurrency, 1);
        for (0..manifest.num_levels - 1) |lvl| {
            if (self.version.levels[lvl].items.len == 0) continue;
            try self.compactLevelInner(lvl, start, end, parts);
        }
    }

    /// 当且仅当表的 user-key span 与 [start, end) 相交。
    /// 缺失侧无界。解码失败 fail-open（包含）。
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

    /// 共享的 compaction 输入路径（镜像 compactLevel）：收集 `level`
    /// 文件（可选限制为与 [start,end) 重叠的）加上
    /// 重叠的 target 文件，按 internal 顺序排序并应用 snapshot
    /// GC。填充 input_nums/levels（供后续移除）、owned（调用方通过
    /// defer 释放）与 kept_idx（排序后的 survivor 索引）。
    /// 无可用可读输入时返回 false。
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
                // Snapshots 钉住：保留比最老 snapshot 更新的所有版本
                // 加上其可见链（oldestSnapshot() 最终
                // 有调用方）；下方被遮蔽的历史被回收。
                try compaction_mod.gcGroupWithSnap(self.allocator, owned.items, kept_idx, i, j, self.oldestSnapshot());
            } else {
                // 无打开的 snapshot：把每个 user 组塌缩为
                // 最新读观察到的内容。
                try compaction_mod.gcGroupNoSnaps(self.allocator, owned.items, kept_idx, i, j);
            }
            i = j;
        }
        return true;
    }

    /// 把 kept 条目（owned 中的索引，已排序）作为 size-rolled SST
    /// 发射到 target。返回输出文件数。
    /// Publish built images: allocate file numbers in order, write + fsync +
    /// 校验每张表，然后安装其元数据。消耗 `built`
    /// （bounds dup 进 version）。缓冲区属于 `free_gpa`
    /// （arena 拥有并别处死亡时传 null）；部分
    /// 失败传播时已发布的文件仍已安装，与
    /// 之前的 inline 行为一致。
    fn publishBuiltFiles(self: *DB, target: usize, built: []BuiltFile, free_gpa: ?std.mem.Allocator) !usize {
        const dir = std.Io.Dir.cwd();
        // 出错时一切仍在此 owned（包括已发布的：
        // FileMeta duped，字节已在磁盘），因此一个 errdefer 覆盖切片。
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
            // manifest 可引用它之前先 durable。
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
        try compaction_mod.buildChunkFiles(self.allocator, buildOptsOf(self.opts), owned, kept, &built);
        return try self.publishBuiltFiles(target, built.items, self.allocator);
    }

    /// 一个 subcompaction 工作项：worker 需要的一切都被借用
    /// （跨 `await` 存活）；它产出的一切都是 arena-owned。
    /// 文件号、I/O 与 version edits 留在主线程，因此 chunk
    /// 输出按 chunk 顺序确定性发布。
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

    /// Worker 体：构建一个 chunk 的 SST 镜像。绝不向外抛——
    /// 真实错误进入 `slot.err`（group 吞掉 error union）。
    /// 在 Io worker 线程运行：只触碰 slot arena 加
    /// 只读共享切片，绝不触碰调用方 allocator 或 DB。
    fn buildPartitionJob(slot: *PartitionSlot) std.Io.Cancelable!void {
        compaction_mod.buildChunkFiles(
            slot.arena.allocator(),
            .{
                .block_size = slot.block_size,
                .compression = slot.compression,
                .zstd_level = slot.zstd_level,
                .target_file_size = slot.target_file_size,
            },
            slot.owned,
            slot.kept,
            &slot.outputs,
        ) catch |err| {
            slot.err = err;
        };
    }

    /// 把排序后的 survivors 按 user-boundary 切分为 <= parts 个
    /// chunk（无 user 组跨切分），每 chunk 一个 SST run。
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

    /// 通过 `std.Io.Group` 的并行 subcompaction：每 chunk 一个 task
    /// 把 SST 镜像构建进 thread-local arena；主线程随后按
    /// chunk 顺序发布（文件号、写入、version edits），因此输出
    /// 与相同输入的顺序路径完全相同。
    fn emitParallel(
        self: *DB,
        target: usize,
        owned: []CompactEntry,
        kept_idx: []const usize,
        parts: usize,
    ) !usize {
        var bounds = try compaction_mod.chunkBounds(self.allocator, owned, kept_idx, parts);
        defer bounds.deinit(self.allocator);
        var nchunks: usize = 0;
        var b: usize = 0;
        while (b + 1 < bounds.items.len) : (b += 1) {
            if (bounds.items[b] < bounds.items[b + 1]) nchunks += 1;
        }
        if (nchunks == 0) return 0;
        var slots: std.ArrayList(PartitionSlot) = .empty;
        defer slots.deinit(self.allocator);
        // 先预留：task 指针必须在 spawn 间保持稳定。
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
        // arenas 的单一所有权点：所有镜像先发布
        // （FileMeta dup bounds，字节落盘），然后 arenas 在所有
        // 路径上共同死亡——成功、worker 错误或发布失败。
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
            // 缓冲区是 arena-owned；deferred arena deinit 在
            // FileMeta dup 了 bounds 且字节落盘后释放它们。
            n_out += try self.publishBuiltFiles(target, slot.outputs.items, null);
        }
        return n_out;
    }

    /// 统一的 compaction 驱动：合并 `level` 文件（可选限制为
    /// to those overlapping [start, end)) with overlapping `level+1` files,
    /// 应用 snapshot GC，并发射 size-rolled 输出。移除输入，
    /// 持久化 manifest，并通知 listener。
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
        // `owned` 的 defer 释放所有 entry 缓冲区（builder.add dup 了自有拷贝）。
        try self.persistManifest();
        self.metrics.compactions += 1;
        const end_info = events_mod.CompactionInfo{ .level_from = level, .level_to = target, .num_inputs = input_nums.items.len, .num_outputs = n_out, .input_bytes = begin_info.input_bytes, .output_bytes = 0 };
        self.opts.listener.compactionEnd(&end_info);
    }

    /// Subcompacted compaction：与 compactLevel 相同的输入/GC，但
    /// 排序输出按 user-key range 分区为 <= parts 个 chunk
    /// （切分落在 user 边界；无 user 组跨 chunk）且
    /// 每个 chunk 在 Io worker 上用 thread-local
    /// arena 并发构建。发布留在调用线程按 chunk 顺序，因此
    /// 结果确定性。
    pub fn compactLevelSubcompacted(self: *DB, level: usize, parts: usize) !void {
        try self.checkWritable();
        return self.compactLevelInner(level, null, null, @max(parts, 1));
    }

    /// Range-bounded 单 level compaction：仅与 [start, end)
    /// 重叠的文件参与（缺失侧无界）。
    pub fn compactLevelRange(self: *DB, level: usize, start: ?[]const u8, end: ?[]const u8) !void {
        try self.checkWritable();
        const parts = @max(self.opts.compactionOptions().subcompaction_concurrency, 1);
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

    /// Mark-and-sweep Blob GC：删除任何 SST 都不引用的 BLOB 文件。
    /// 返回移除的文件数。
    pub fn gcBlobs(self: *DB) !usize {
        try self.checkWritable();
        var live = std.AutoHashMapUnmanaged(u64, void){};
        defer live.deinit(self.allocator);
        // Mark：扫描所有 SST 条目找 blob 句柄。对
        // unreadable tables：不完整 mark set 时 sweep 可能
        // 删除 live blob 文件（瞬时 IO 错误不是死亡
        // 证明）。Memtable 无需扫描：分离发生在 flush，因此
        // 未 flush 的值是 inline 且不引用 blob 文件。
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
        // Sweep：探测候选 BLOB 文件 1..next_file。
        const dir = std.Io.Dir.cwd();
        var removed: usize = 0;
        var n: u64 = 1;
        while (n < self.next_file + 4) : (n += 1) {
            if (live.contains(n)) continue;
            const p = try blob_mod.blobPath(self.allocator, self.dirname, n);
            defer self.allocator.free(p);
            // 存在性探测：文件不存在时 open 以 FileNotFound 失败。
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
    // Checkpoint / metrics / misc（检查点/指标/杂项）
    // ---------------------------------------------------------------

    /// 把一致的 snapshot（tables、blobs、keyspans、manifest）拷贝到新目录。
    pub fn checkpoint(self: *DB, dst_dirname: []const u8) !void {
        try self.checkOpen();
        // 只读 checkpoint 只反映 flushed 状态：flushing 是
        // 变更，只读 handle 拒绝。
        if (!self.opts.read_only) try self.flush();
        const dir = std.Io.Dir.cwd();
        dir.createDirPath(self.io, dst_dirname) catch |err| switch (err) {
            error.PathAlreadyExists => {},
            else => |e| return e,
        };
        // 直接从共享 reader cache 拷贝 SST（无重读）；
        // 缺失/损坏的表大声失败而非 checkpointing 缺口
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
        // 存在时拷贝 keyspan sidecars
        for ([_][]const u8{ "RANGEDELS", "RANGEKEYS" }) |side| {
            const src = try util.joinPath(self.allocator, self.dirname, side);
            defer self.allocator.free(src);
            const data = dir.readFileAlloc(self.io, src, self.allocator, .unlimited) catch continue;
            defer self.allocator.free(data);
            const dst = try util.joinPath(self.allocator, dst_dirname, side);
            defer self.allocator.free(dst);
            try dir.writeFile(self.io, .{ .sub_path = dst, .data = data });
        }
        // 拷贝 manifest snapshot（保留 format version）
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

    /// 带 live gauges 填充的计数器 snapshot。
    /// 记录一次加速的 IVF 扫描（候选行数）；SQL 从 scanTable 的
    /// 向量分支调用。普通计数器，无锁：引擎单线程。
    /// locking：引擎单线程。
    pub fn noteVectorScan(self: *DB, candidates: usize) void {
        self.metrics.vec_index_scans += 1;
        self.metrics.vec_candidates += @as(u64, @intCast(candidates));
    }

    /// 墙钟纳秒（用于 EXPLAIN ANALYZE 与 CLI 计时）。
    /// 窄访问器，使上层绝不触碰 raw Io handle。
    pub fn nowNs(self: *const DB) i128 {
        return std.Io.Clock.awake.now(self.io).nanoseconds;
    }

    /// 引擎 metrics snapshot（填充 live file/memtable/snapshot 计数）。契约：只读；调用方不得变更返回结构的借用切片（无）。
    pub fn getMetrics(self: *const DB) Metrics {
        var m = self.metrics;
        m.live_sst_files = @intCast(self.version.numFiles());
        m.live_memtable_bytes = @intCast(self.mem.approxSize());
        // Transaction snapshots 通过同一列表钉住（Txn.begin 调用
        // newSnapshot），因此这覆盖 readers 与 transactions。
        m.pinned_snapshots = @intCast(self.snapshots.items.len);
        return m;
    }

    /// Pebble 的 EstimateDiskUsageByBackingType 的单 backing 类比：
    /// 所有表都是 local，因此等于 estimateDiskUsage。
    pub fn estimateDiskUsageByBackingType(self: *DB, start: []const u8, end: []const u8) !u64 {
        return self.estimateDiskUsage(start, end);
    }

    /// 与 [start, end) 重叠的表字节总和。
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

    /// 表字节总和加上活跃 memtable 估算。
    pub fn diskSpaceUsage(self: *DB) !u64 {
        var total: u64 = 0;
        for (0..manifest.num_levels) |lvl| {
            for (self.version.levels[lvl].items) |*fm| total += fm.size;
        }
        total += @as(u64, @intCast(self.mem.approxSize()));
        return total;
    }

    /// 所有 level 的 owned 每表列表（调用方释放每项）。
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

    /// 所有 level 的聚合表 stats。条目计数仅覆盖
    /// 当前驻留在文件缓存中的表（设计上 best-effort，
    /// 因此 stats 绝不触发 I/O）；精确每表数据用 `sstables`。
    pub fn tableStats(self: *DB) struct { num_files: usize, num_entries: usize, total_bytes: u64 } {
        var f: usize = 0;
        var e: usize = 0;
        var b: u64 = 0;
        for (0..manifest.num_levels) |lvl| {
            for (self.version.levels[lvl].items) |*fm| {
                f += 1;
                b += fm.size;
                if (self.file_cache.lookup(fm.file_num)) |r| {
                    // best-effort 且 I/O-free（字节已驻留），但
                    // 解码是 CPU 工作：从未 served 过完整扫描的
                    // reader 在此解码以获得精确计数，一次。
                    r.ensureEntries() catch continue;
                    e += r.num_entries;
                } else {
                    // best-effort：跳过 cache-miss stats 以避免 stats 路径 I/O。
                }
            }
        }
        return .{ .num_files = f, .num_entries = e, .total_bytes = b };
    }

    /// 活跃的磁盘格式版本。
    pub fn formatMajorVersion(self: *const DB) manifest.FormatMajorVersion {
        return self.format_version;
    }

    pub const CheckLevelsStats = options_mod.CheckLevelsStats;

    /// 校验 LSM 不变量（Pebble DebugCheckLevels 类比）：每张
    /// 表的条目按 internal-key 顺序且匹配其记录
    /// bounds, and L1+ files are sorted and pairwise non-overlapping.
    /// 缺失的表文件计为损坏。只读安全。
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

    /// 仅向前 ratchet（绝不降级）。持久化 manifest。
    pub fn ratchetFormatMajorVersion(self: *DB, v: manifest.FormatMajorVersion) !void {
        try self.checkWritable();
        if (@intFromEnum(v) < @intFromEnum(self.format_version)) return error.InvalidDowngrade;
        if (v == self.format_version) return;
        self.format_version = v;
        self.dirty = true;
        try self.persistManifest();
    }

    /// 批量摄入外部 SSTable 文件（用 TableBuilder 格式构建）。
    /// 每个路径作为新文件号拷贝进 DB 目录并加入 L6
    /// （或最低的非重叠 level）。文件内 seqnum 保留。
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
            // 放置在最低的非重叠 level（优先 L6）。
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

    /// 摄入加每调用 stats（新增文件数、新增字节数）。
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

    /// Excise（删除）[start,end) 中的所有数据：移除完全覆盖的 SST，
    /// 为部分重叠写 eager tombstones。返回移除的文件数。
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
                    // 不前进 i（列表已移位）
                } else i += 1;
            }
        }
        // Eager tombstone for remainder (correctness for partial overlaps + memtables).
        try self.deleteRange(span.start, span.end);
        try self.persistManifest();
        return removed;
    }

    /// Excise `span`（若给定）然后原子-ish 地摄入 `paths`。
    pub fn ingestAndExcise(self: *DB, paths: []const []const u8, span: ?ExciseSpan) !void {
        if (span) |sp| _ = try self.excise(sp);
        try self.ingest(paths);
    }

    /// 调用方提供的 SST 文件的外部迭代器（只读，无 ingest）。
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
        // 外部文件携带自己的 seqnum；默认显示一切。
        // Merge chains 仍通过配置的 operator 解析。
        var o = opts;
        o.merger = self.opts.merger();
        return DBIterator.init(self.allocator, borrowed.items, o);
    }

    /// Levels 视图：每 level 的文件数。
    pub fn levels(self: *const DB) [manifest.num_levels]usize {
        var out: [manifest.num_levels]usize = undefined;
        for (0..manifest.num_levels) |i| out[i] = self.version.levels[i].items.len;
        return out;
    }
};
