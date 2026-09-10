//! SSTable: Pebble/LevelDB-inspired sorted string table.
//! File layout: data blocks [+trailer] ... filter block [+trailer]
//!              index block [+trailer] footer(40B).
//! Block = entries with prefix compression + restarts + trailer.
//! Trailer = compression(1B=0) ++ masked_crc32c(block_data + compression)(4B).
//! Footer = index_off u64 ++ index_len u64 ++ filter_off u64 ++ filter_len u64 ++ magic u64.
//! Reader eagerly decodes (simple + correct for tests); format stays compatible.

const std = @import("std");
const keys = @import("keys.zig");
const util = @import("util.zig");
const compression_mod = @import("compression.zig");

/// Default data-block target size.
pub const default_block_size: usize = 4096;
/// Entries between restart points in a block.
pub const restart_interval: usize = 16;
/// Encoded footer length in bytes.
pub const footer_len: usize = 8 + 8 + 8 + 8 + 8;
/// File magic (custom format, not Pebble/RocksDB compatible).
pub const magic: u64 = 0x5a47454c42424550; // "PPEBLEGZ"-ish
/// Block trailer codec tags.
pub const compression_none: u8 = 0;
pub const compression_snappy: u8 = 1;
pub const compression_zstd: u8 = 2;
pub const compression_lz4: u8 = 3;
/// Bloom filter size in bytes and probe count.
pub const filter_bytes: usize = 1024;
pub const filter_probes: u8 = 7;

fn sharedPrefix(a: []const u8, b: []const u8) usize {
    var i: usize = 0;
    const n = @min(a.len, b.len);
    while (i < n and a[i] == b[i]) : (i += 1) {}
    return i;
}

/// (offset, size) pointer to a block within the file.
pub const BlockHandle = struct {
    offset: u64,
    size: u64, // block data len WITHOUT trailer

    /// Append the uvarint pair (offset, size).
    pub fn encode(self: *const BlockHandle, list: *std.ArrayList(u8), gpa: std.mem.Allocator) !void {
        try util.encodeUvarint(list, gpa, self.offset);
        try util.encodeUvarint(list, gpa, self.size);
    }

    /// Split one handle off the front, reporting consumed bytes.
    pub fn decode(buf: []const u8) !struct { h: BlockHandle, len: usize } {
        const a = try util.decodeUvarint(buf);
        const b = try util.decodeUvarint(buf[a.len..]);
        return .{ .h = .{ .offset = a.value, .size = b.value }, .len = a.len + b.len };
    }
};

fn writeBlockWithTrailer(file: *std.ArrayList(u8), gpa: std.mem.Allocator, block_data: []const u8) !BlockHandle {
    return writeBlockWithTrailerCompressed(file, gpa, block_data, .none);
}

fn writeBlockWithTrailerCompressed(file: *std.ArrayList(u8), gpa: std.mem.Allocator, block_data: []const u8, comp: compression_mod.Compression) !BlockHandle {
    const off: u64 = @intCast(file.items.len);
    const ctype: u8 = comp.toU8();
    const payload = try compression_mod.compress(gpa, comp, block_data);
    defer gpa.free(payload);
    try file.appendSlice(gpa, payload);
    try file.append(gpa, ctype);
    var c: u32 = util.crc32c(payload, 0);
    c = util.crc32c(&[_]u8{ctype}, c);
    var crcb: [4]u8 = undefined;
    std.mem.writeInt(u32, &crcb, util.maskCrc(c), .little);
    try file.appendSlice(gpa, &crcb);
    return .{ .offset = off, .size = payload.len };
}

fn verifyBlock(gpa: std.mem.Allocator, data: []const u8) ![]u8 {
    // data includes trailer (last 5 bytes). Returns OWNED decompressed block.
    if (data.len < 5) return error.Corruption;
    const stored = data[0 .. data.len - 5];
    const ctype = data[data.len - 5];
    const want = std.mem.readInt(u32, data[data.len - 4 ..][0..4], .little);
    var c: u32 = util.crc32c(stored, 0);
    c = util.crc32c(&[_]u8{ctype}, c);
    if (util.maskCrc(c) != want) return error.Corruption;
    const comp = compression_mod.Compression.fromU8(ctype);
    // Unknown trailing-enum values map to .none via fromU8; guard raw byte.
    // zstd tables decode only where the runtime library exists; elsewhere
    // decompress() reports UnsupportedCompression (never silent garbage).
    if (ctype != compression_none and ctype != compression_snappy and
        ctype != compression_zstd and ctype != compression_lz4) return error.UnsupportedCompression;
    return compression_mod.decompress(gpa, comp, stored);
}

// Decode a data/index block (with restarts) into lists. Caller owns copies.
/// Owned key/value lists decoded from one block.
pub const DecodedBlock = struct {
    keys: std.ArrayList([]u8),
    values: std.ArrayList([]u8),

    /// Free decoded key/value copies.
    pub fn deinit(self: *DecodedBlock, gpa: std.mem.Allocator) void {
        for (self.keys.items) |k| gpa.free(k);
        for (self.values.items) |v| gpa.free(v);
        self.keys.deinit(gpa);
        self.values.deinit(gpa);
    }
};

/// Decode one prefix-compressed block with restart points (caller owns).
pub fn decodeBlock(gpa: std.mem.Allocator, block_data: []const u8) !DecodedBlock {
    var out_keys: std.ArrayList([]u8) = .empty;
    errdefer {
        for (out_keys.items) |k| gpa.free(k);
        out_keys.deinit(gpa);
    }
    var out_vals: std.ArrayList([]u8) = .empty;
    errdefer {
        for (out_vals.items) |v| gpa.free(v);
        out_vals.deinit(gpa);
    }
    if (block_data.len < 4) return error.Corruption;
    const num_restarts = std.mem.readInt(u32, block_data[block_data.len - 4 ..][0..4], .little);
    // Overflow-checked bounds first: crafted counts must yield Corruption,
    // never an underflowing subtraction.
    const restarts_bytes = std.math.mul(u64, num_restarts, 4) catch return error.Corruption;
    if (restarts_bytes + 4 > block_data.len) return error.Corruption;
    const restarts_off: usize = block_data.len - 4 - @as(usize, @intCast(restarts_bytes));
    var pos: usize = 0;
    var last_key: std.ArrayList(u8) = .empty;
    defer last_key.deinit(gpa);
    while (pos < restarts_off) {
        const s = try util.decodeUvarint(block_data[pos..]);
        pos += s.len;
        const ns = try util.decodeUvarint(block_data[pos..]);
        pos += ns.len;
        const vl = try util.decodeUvarint(block_data[pos..]);
        pos += vl.len;
        const shared: usize = std.math.cast(usize, s.value) orelse return error.Corruption;
        const non_shared: usize = std.math.cast(usize, ns.value) orelse return error.Corruption;
        const vlen: usize = std.math.cast(usize, vl.value) orelse return error.Corruption;
        if (shared > last_key.items.len) return error.Corruption;
        const need = std.math.add(usize, non_shared, vlen) catch return error.Corruption;
        if (need > restarts_off - pos) return error.Corruption;
        // reconstruct key
        var full: std.ArrayList(u8) = .empty;
        errdefer full.deinit(gpa);
        try full.appendSlice(gpa, last_key.items[0..shared]);
        try full.appendSlice(gpa, block_data[pos .. pos + non_shared]);
        pos += non_shared;
        const vd = try gpa.dupe(u8, block_data[pos .. pos + vlen]);
        pos += vlen;
        const kd = try full.toOwnedSlice(gpa);
        try out_keys.append(gpa, kd);
        try out_vals.append(gpa, vd);
        last_key.clearRetainingCapacity();
        try last_key.appendSlice(gpa, kd);
    }
    return .{ .keys = out_keys, .values = out_vals };
}

// ---------------------------------------------------------------------------
// Builder
// ---------------------------------------------------------------------------

/// Builds a complete table file from entries added in internal-key order.
pub const TableBuilder = struct {
    allocator: std.mem.Allocator,
    block_size: usize,
    compression: compression_mod.Compression = .none,
    file: std.ArrayList(u8),
    block_buf: std.ArrayList(u8),
    restarts: std.ArrayList(u32),
    block_entries: usize,
    last_key: std.ArrayList(u8),
    block_first_key: ?[]u8,
    block_last_key: ?[]u8,
    index_keys: std.ArrayList([]u8),
    index_vals: std.ArrayList([]u8), // encoded handles
    filter_bits: []u8,
    num_entries: usize,
    smallest: ?[]u8,
    largest: ?[]u8,
    last_added: ?[]u8,
    finished: bool,

    /// Builder with uncompressed blocks.
    pub fn init(allocator: std.mem.Allocator, block_size: usize) !TableBuilder {
        return initWithCompression(allocator, block_size, .none);
    }

    /// Builder compressing every block with `comp`.
    pub fn initWithCompression(allocator: std.mem.Allocator, block_size: usize, comp: compression_mod.Compression) !TableBuilder {
        const fb = try allocator.alloc(u8, filter_bytes);
        @memset(fb, 0);
        return .{
            .allocator = allocator,
            .block_size = if (block_size == 0) default_block_size else block_size,
            .compression = comp,
            .file = .empty,
            .block_buf = .empty,
            .restarts = .empty,
            .block_entries = 0,
            .last_key = .empty,
            .block_first_key = null,
            .block_last_key = null,
            .index_keys = .empty,
            .index_vals = .empty,
            .filter_bits = fb,
            .num_entries = 0,
            .smallest = null,
            .largest = null,
            .last_added = null,
            .finished = false,
        };
    }

    /// Release unfinished build state (do not call after `finish`).
    pub fn deinit(self: *TableBuilder) void {
        const gpa = self.allocator;
        self.file.deinit(gpa);
        self.block_buf.deinit(gpa);
        self.restarts.deinit(gpa);
        self.last_key.deinit(gpa);
        if (self.block_first_key) |k| gpa.free(k);
        if (self.block_last_key) |k| gpa.free(k);
        for (self.index_keys.items) |k| gpa.free(k);
        self.index_keys.deinit(gpa);
        for (self.index_vals.items) |v| gpa.free(v);
        self.index_vals.deinit(gpa);
        gpa.free(self.filter_bits);
        if (self.smallest) |k| gpa.free(k);
        if (self.largest) |k| gpa.free(k);
        if (self.last_added) |k| gpa.free(k);
        self.* = undefined;
    }

    fn filterAdd(self: *TableBuilder, user_key: []const u8) void {
        const nbits: u32 = filter_bytes * 8;
        var h: u32 = @truncate(std.hash.Wyhash.hash(0, user_key) & 0xffffffff);
        // fold
        const h64 = std.hash.Wyhash.hash(0, user_key);
        h = @truncate(h64 ^ (h64 >> 32));
        const delta = (h >> 17) | (h << 15);
        for (0..filter_probes) |_| {
            const bitpos = h % nbits;
            self.filter_bits[bitpos >> 3] |= @as(u8, 1) << @truncate(bitpos & 7);
            h +%= delta;
        }
    }

    fn encodeEntry(self: *TableBuilder, enc_key: []const u8, value: []const u8) !void {
        var shared: usize = 0;
        if (self.block_entries % restart_interval == 0) {
            try self.restarts.append(self.allocator, @intCast(self.block_buf.items.len));
            shared = 0;
        } else {
            shared = sharedPrefix(self.last_key.items, enc_key);
        }
        const non_shared = enc_key.len - shared;
        try util.encodeUvarint(&self.block_buf, self.allocator, shared);
        try util.encodeUvarint(&self.block_buf, self.allocator, non_shared);
        try util.encodeUvarint(&self.block_buf, self.allocator, value.len);
        try self.block_buf.appendSlice(self.allocator, enc_key[shared..]);
        try self.block_buf.appendSlice(self.allocator, value);
        self.last_key.clearRetainingCapacity();
        try self.last_key.appendSlice(self.allocator, enc_key);
        self.block_entries += 1;
    }

    /// Append one entry; keys must arrive in internal-key order.
    pub fn add(self: *TableBuilder, enc_key: []const u8, value: []const u8) !void {
        std.debug.assert(!self.finished);
        if (self.last_added) |prev| {
            std.debug.assert(keys.InternalKey.compareEncoded(prev, enc_key) != .gt);
        }
        // track smallest/largest
        if (self.smallest == null) {
            self.smallest = try self.allocator.dupe(u8, enc_key);
        }
        if (self.largest) |l| self.allocator.free(l);
        self.largest = try self.allocator.dupe(u8, enc_key);
        if (self.last_added) |l| self.allocator.free(l);
        self.last_added = try self.allocator.dupe(u8, enc_key);

        if (self.block_first_key == null) {
            self.block_first_key = try self.allocator.dupe(u8, enc_key);
        } else {
            if (self.block_last_key) |l| self.allocator.free(l);
            self.block_last_key = null;
        }
        if (self.block_last_key) |l| self.allocator.free(l);
        self.block_last_key = try self.allocator.dupe(u8, enc_key);

        try self.encodeEntry(enc_key, value);
        // user key for filter
        const d = try keys.InternalKey.decodeBorrowed(enc_key);
        self.filterAdd(d.user_key);
        self.num_entries += 1;

        if (self.block_buf.items.len >= self.block_size) {
            try self.flushBlock();
        }
    }

    fn flushBlock(self: *TableBuilder) !void {
        if (self.block_entries == 0) return;
        // append restarts
        for (self.restarts.items) |r| {
            var b: [4]u8 = undefined;
            std.mem.writeInt(u32, &b, r, .little);
            try self.block_buf.appendSlice(self.allocator, &b);
        }
        var nb: [4]u8 = undefined;
        std.mem.writeInt(u32, &nb, @intCast(self.restarts.items.len), .little);
        try self.block_buf.appendSlice(self.allocator, &nb);
        const h = try writeBlockWithTrailerCompressed(&self.file, self.allocator, self.block_buf.items, self.compression);
        // index entry: last key of block -> handle
        const lk = self.block_last_key.?;
        var hb: std.ArrayList(u8) = .empty;
        defer hb.deinit(self.allocator);
        try h.encode(&hb, self.allocator);
        try self.index_keys.append(self.allocator, try self.allocator.dupe(u8, lk));
        try self.index_vals.append(self.allocator, try hb.toOwnedSlice(self.allocator));
        // reset block
        self.block_buf.clearRetainingCapacity();
        self.restarts.clearRetainingCapacity();
        self.block_entries = 0;
        self.last_key.clearRetainingCapacity();
        if (self.block_first_key) |k| self.allocator.free(k);
        self.block_first_key = null;
        if (self.block_last_key) |k| self.allocator.free(k);
        self.block_last_key = null;
    }

    /// Seal filter/index/footer and return the owned file image.
    pub fn finish(self: *TableBuilder) ![]u8 {
        std.debug.assert(!self.finished);
        try self.flushBlock();
        const gpa = self.allocator;
        // filter block: bits_len u32 + bits + probes u8  (raw, then trailer)
        var fbuf: std.ArrayList(u8) = .empty;
        defer fbuf.deinit(gpa);
        var lb: [4]u8 = undefined;
        std.mem.writeInt(u32, &lb, filter_bytes, .little);
        try fbuf.appendSlice(gpa, &lb);
        try fbuf.appendSlice(gpa, self.filter_bits);
        try fbuf.append(gpa, filter_probes);
        const fhandle = try writeBlockWithTrailerCompressed(&self.file, gpa, fbuf.items, self.compression);
        // index block
        var ibuf: std.ArrayList(u8) = .empty;
        defer ibuf.deinit(gpa);
        var irestarts: std.ArrayList(u32) = .empty;
        defer irestarts.deinit(gpa);
        // Encode index entries with prefix compression:
        {
            var count: usize = 0;
            var last: std.ArrayList(u8) = .empty;
            defer last.deinit(gpa);
            for (self.index_keys.items, self.index_vals.items) |ik, iv| {
                var shared: usize = 0;
                if (count % restart_interval == 0) {
                    try irestarts.append(gpa, @intCast(ibuf.items.len));
                    shared = 0;
                } else {
                    shared = sharedPrefix(last.items, ik);
                }
                try util.encodeUvarint(&ibuf, gpa, shared);
                try util.encodeUvarint(&ibuf, gpa, ik.len - shared);
                try util.encodeUvarint(&ibuf, gpa, iv.len);
                try ibuf.appendSlice(gpa, ik[shared..]);
                try ibuf.appendSlice(gpa, iv);
                last.clearRetainingCapacity();
                try last.appendSlice(gpa, ik);
                count += 1;
            }
        }
        for (irestarts.items) |r| {
            var b: [4]u8 = undefined;
            std.mem.writeInt(u32, &b, r, .little);
            try ibuf.appendSlice(gpa, &b);
        }
        var nib: [4]u8 = undefined;
        std.mem.writeInt(u32, &nib, @intCast(irestarts.items.len), .little);
        try ibuf.appendSlice(gpa, &nib);
        const ihandle = try writeBlockWithTrailerCompressed(&self.file, gpa, ibuf.items, self.compression);
        // footer
        var footer: [footer_len]u8 = undefined;
        std.mem.writeInt(u64, footer[0..8], ihandle.offset, .little);
        std.mem.writeInt(u64, footer[8..16], ihandle.size, .little);
        std.mem.writeInt(u64, footer[16..24], fhandle.offset, .little);
        std.mem.writeInt(u64, footer[24..32], fhandle.size, .little);
        std.mem.writeInt(u64, footer[32..40], magic, .little);
        try self.file.appendSlice(gpa, &footer);
        self.finished = true;
        return self.file.toOwnedSlice(gpa);
    }
};

// ---------------------------------------------------------------------------
// Reader (eager decode)
// ---------------------------------------------------------------------------

/// One decoded table entry with owned buffers.
pub const Entry = struct {
    enc_key: []u8,
    value: []u8,
};

/// Eager table reader: parses the whole file at `open` time.
/// True iff [off, off+size+trailer) lies inside a buffer of `total` bytes.
/// Overflow-safe: crafted offsets/sizes fail closed, never wrap or panic.
fn rangeIn(total: usize, off: usize, size: usize, trailer: usize) bool {
    if (off > total) return false;
    const rem = total - off;
    if (size > rem) return false;
    return trailer <= rem - size;
}

pub const TableReader = struct {
    allocator: std.mem.Allocator,
    data: []u8, // owned file bytes
    entries: std.ArrayList(Entry),
    filter_bits: []u8,
    filter_probes_n: u8,
    num_entries: usize,
    // O(1) stats rollup accumulated during parse(); bounds borrow entries.
    cached_data_bytes: usize = 0,
    cached_smallest: ?[]const u8 = null,
    cached_largest: ?[]const u8 = null,

    /// Take ownership of `file_data` and eagerly decode the whole table.
    /// Ownership split (established contract, see `DB` callers): on success
    /// the reader owns everything (freed by `deinit`); on failure the caller
    /// still owns `file_data` (must free it) while all partial decode state
    /// (entry copies, filter) is released here. A bare list-deinit would
    /// leak entry slices and the filter on corrupt inputs.
    pub fn open(allocator: std.mem.Allocator, file_data: []u8) !TableReader {
        // file_data owned; reader takes ownership (frees on deinit).
        var self = TableReader{
            .allocator = allocator,
            .data = file_data,
            .entries = .empty,
            .filter_bits = &.{},
            .filter_probes_n = filter_probes,
            .num_entries = 0,
        };
        errdefer {
            for (self.entries.items) |*e| {
                allocator.free(e.enc_key);
                allocator.free(e.value);
            }
            self.entries.deinit(allocator);
            if (self.filter_bits.len > 0) allocator.free(self.filter_bits);
        }
        try self.parse();
        return self;
    }

    /// Free decoded entries, filter and the owned file image.
    pub fn deinit(self: *TableReader) void {
        for (self.entries.items) |*e| {
            self.allocator.free(e.enc_key);
            self.allocator.free(e.value);
        }
        self.entries.deinit(self.allocator);
        if (self.filter_bits.len > 0) self.allocator.free(self.filter_bits);
        self.allocator.free(self.data);
        self.* = undefined;
    }

    fn parse(self: *TableReader) !void {
        const gpa = self.allocator;
        if (self.data.len < footer_len) return error.Corruption;
        const foff = self.data.len - footer_len;
        const ioff: usize = std.math.cast(usize, std.mem.readInt(u64, self.data[foff..][0..8], .little)) orelse return error.Corruption;
        const ilen: usize = std.math.cast(usize, std.mem.readInt(u64, self.data[foff + 8 ..][0..8], .little)) orelse return error.Corruption;
        const foff2: usize = std.math.cast(usize, std.mem.readInt(u64, self.data[foff + 16 ..][0..8], .little)) orelse return error.Corruption;
        const flen: usize = std.math.cast(usize, std.mem.readInt(u64, self.data[foff + 24 ..][0..8], .little)) orelse return error.Corruption;
        const mg = std.mem.readInt(u64, self.data[foff + 32 ..][0..8], .little);
        if (mg != magic) return error.Corruption;
        // filter block (with 5B trailer)
        if (!rangeIn(self.data.len, foff2, flen, 5)) return error.Corruption;
        const fraw = self.data[foff2 .. foff2 + flen + 5];
        const fdata = try verifyBlock(gpa, fraw);
        defer gpa.free(fdata);
        if (fdata.len < 5) return error.Corruption;
        const blen: usize = std.math.cast(usize, std.mem.readInt(u32, fdata[0..4], .little)) orelse return error.Corruption;
        if (!rangeIn(fdata.len, 4, blen, 1)) return error.Corruption;
        self.filter_bits = try gpa.dupe(u8, fdata[4 .. 4 + blen]);
        self.filter_probes_n = fdata[4 + blen];
        // index block
        if (!rangeIn(self.data.len, ioff, ilen, 5)) return error.Corruption;
        const iraw = self.data[ioff .. ioff + ilen + 5];
        const idata = try verifyBlock(gpa, iraw);
        defer gpa.free(idata);
        var idx = try decodeBlock(gpa, idata);
        defer idx.deinit(gpa);
        // for each index entry, decode handle and read data block
        for (idx.keys.items, idx.values.items) |_, hv| {
            const dh = try BlockHandle.decode(hv);
            const h = dh.h;
            const hoff: usize = std.math.cast(usize, h.offset) orelse return error.Corruption;
            const hlen: usize = std.math.cast(usize, h.size) orelse return error.Corruption;
            if (!rangeIn(self.data.len, hoff, hlen, 5)) return error.Corruption;
            const braw = self.data[hoff .. hoff + hlen + 5];
            const bdata = try verifyBlock(gpa, braw);
            defer gpa.free(bdata);
            var blk = try decodeBlock(gpa, bdata);
            defer blk.deinit(gpa);
            for (blk.keys.items, blk.values.items) |bk, bv| {
                const kd = try gpa.dupe(u8, bk);
                errdefer gpa.free(kd);
                const vd = try gpa.dupe(u8, bv);
                errdefer gpa.free(vd);
                self.cached_data_bytes += kd.len + vd.len;
                try self.entries.append(gpa, .{ .enc_key = kd, .value = vd });
            }
        }
        self.num_entries = self.entries.items.len;
        if (self.entries.items.len > 0) {
            // Entries arrive in internal-key order: first/last bound the span.
            const first = keys.InternalKey.decodeBorrowed(self.entries.items[0].enc_key) catch return error.Corruption;
            const last = keys.InternalKey.decodeBorrowed(self.entries.items[self.entries.items.len - 1].enc_key) catch return error.Corruption;
            self.cached_smallest = first.user_key;
            self.cached_largest = last.user_key;
        }
    }

    /// Bloom pre-check (no false negatives; empty filter allows all).
    pub fn mayContain(self: *const TableReader, user_key: []const u8) bool {
        if (self.filter_bits.len == 0) return true;
        const nbits: u32 = @intCast(self.filter_bits.len * 8);
        var h: u32 = @truncate(std.hash.Wyhash.hash(0, user_key) ^ (std.hash.Wyhash.hash(0, user_key) >> 32));
        const h64 = std.hash.Wyhash.hash(0, user_key);
        h = @truncate(h64 ^ (h64 >> 32));
        const delta = (h >> 17) | (h << 15);
        for (0..self.filter_probes_n) |_| {
            const bitpos = h % nbits;
            if ((self.filter_bits[bitpos >> 3] >> @truncate(bitpos & 7) & 1) == 0) return false;
            h +%= delta;
        }
        return true;
    }

    /// Visible version chain for `user_key` within this table (borrowed).
    /// Returns null when no version is visible at `snapshot`. A merge-only
    /// chain is unterminated: cross-level reads must continue descending.
    pub fn getChain(self: *const TableReader, user_key: []const u8, snapshot: keys.SequenceNum, gpa: std.mem.Allocator) !?keys.Chain {
        if (!self.mayContain(user_key)) return null;
        // Binary search for the first entry with user >= key, then linear
        // scan while the user matches (entries are seq desc per user).
        var lo: usize = 0;
        var hi: usize = self.entries.items.len;
        while (lo < hi) {
            const mid = (lo + hi) / 2;
            const d = try keys.InternalKey.decodeBorrowed(self.entries.items[mid].enc_key);
            const c = keys.compareUser(d.user_key, user_key);
            if (c == .lt) lo = mid + 1 else hi = mid;
        }
        var chain = keys.Chain{};
        errdefer chain.deinit(gpa);
        var idx = lo;
        var cur_seq = snapshot;
        var guard: usize = 0;
        outer: while (idx < self.entries.items.len and guard < self.entries.items.len + 5) : ({
            idx += 1;
            guard += 1;
        }) {
            const e = self.entries.items[idx];
            const d = try keys.InternalKey.decodeBorrowed(e.enc_key);
            if (!std.mem.eql(u8, d.user_key, user_key)) break;
            if (d.seq > cur_seq) continue;
            switch (d.kind) {
                .set => {
                    chain.base = e.value;
                    chain.terminated = true;
                    break :outer;
                },
                .merge => {
                    try chain.merges.append(gpa, e.value);
                    if (d.seq == 0) break :outer;
                    cur_seq = d.seq - 1;
                },
                .del, .singledel, .deletesized => {
                    chain.deleted = true;
                    chain.terminated = true;
                    break :outer;
                },
                .rangedel, _ => {
                    if (d.seq == 0) break :outer;
                    cur_seq = d.seq - 1;
                },
            }
        }
        if (!chain.terminated and chain.merges.items.len == 0) {
            chain.deinit(gpa);
            return null;
        }
        return chain;
    }

    /// Point lookup with snapshot visibility + merge assembly.
    /// Returns owned copy or null. Convenience helper using the default
    /// merger; cross-level production reads go through `getChain` plus the
    /// configured operator instead.
    pub fn get(self: *const TableReader, user_key: []const u8, snapshot: keys.SequenceNum, gpa: std.mem.Allocator) !?[]u8 {
        var chain = try self.getChain(user_key, snapshot, gpa) orelse return null;
        defer chain.deinit(gpa);
        if (chain.deleted) return null;
        return try util.assembleMergeChain(gpa, chain.base, chain.merges.items);
    }

    /// Chain-aware tombstone shadowing: walks visible versions newest-first,
    /// through merge operands, until a SET (false) or DEL/SINGLEDEL (true).
    pub fn isShadowed(self: *const TableReader, user_key: []const u8, snapshot: keys.SequenceNum) bool {
        if (!self.mayContain(user_key)) return false;
        var lo: usize = 0;
        var hi: usize = self.entries.items.len;
        while (lo < hi) {
            const mid = (lo + hi) / 2;
            const d = keys.InternalKey.decodeBorrowed(self.entries.items[mid].enc_key) catch return false;
            const c = keys.compareUser(d.user_key, user_key);
            if (c == .lt) lo = mid + 1 else hi = mid;
        }
        var idx = lo;
        while (idx < self.entries.items.len) : (idx += 1) {
            const e = self.entries.items[idx];
            const d = keys.InternalKey.decodeBorrowed(e.enc_key) catch return false;
            if (!std.mem.eql(u8, d.user_key, user_key)) break;
            if (d.seq > snapshot) continue;
            switch (d.kind) {
                .set => return false,
                .merge => continue,
                .del, .singledel, .deletesized => return true,
                .rangedel, _ => continue,
            }
        }
        return false;
    }

    /// Raw internal-order cursor over decoded entries.
    pub const Iterator = struct {
        reader: *const TableReader,
        pos: usize,
        valid_flag: bool,

        pub fn seekToFirst(self: *Iterator) void {
            self.pos = 0;
            self.valid_flag = self.reader.entries.items.len > 0;
        }

        pub fn seekToLast(self: *Iterator) void {
            if (self.reader.entries.items.len == 0) {
                self.valid_flag = false;
                return;
            }
            self.pos = self.reader.entries.items.len - 1;
            self.valid_flag = true;
        }

        pub fn seekGE(self: *Iterator, enc_key: []const u8) void {
            var lo: usize = 0;
            var hi: usize = self.reader.entries.items.len;
            while (lo < hi) {
                const mid = (lo + hi) / 2;
                if (keys.InternalKey.compareEncoded(self.reader.entries.items[mid].enc_key, enc_key) == .lt) {
                    lo = mid + 1;
                } else hi = mid;
            }
            self.pos = lo;
            self.valid_flag = lo < self.reader.entries.items.len;
        }

        pub fn valid(self: *const Iterator) bool {
            return self.valid_flag;
        }

        pub fn next(self: *Iterator) void {
            if (!self.valid_flag) return;
            self.pos += 1;
            if (self.pos >= self.reader.entries.items.len) self.valid_flag = false;
        }

        pub fn prev(self: *Iterator) void {
            if (!self.valid_flag) return;
            if (self.pos == 0) {
                self.valid_flag = false;
                return;
            }
            self.pos -= 1;
        }

        pub fn key(self: *const Iterator) []const u8 {
            return self.reader.entries.items[self.pos].enc_key;
        }

        pub fn value(self: *const Iterator) []const u8 {
            return self.reader.entries.items[self.pos].value;
        }
    };

    /// Raw internal-order cursor over all entries.
    pub fn iterator(self: *const TableReader) Iterator {
        return .{ .reader = self, .pos = 0, .valid_flag = self.entries.items.len > 0 };
    }

    /// Borrowed rollup over decoded entries (see `stats`).
    pub const Stats = struct {
        num_entries: usize,
        data_bytes: usize,
        file_bytes: usize,
        smallest_user: ?[]const u8 = null,
        largest_user: ?[]const u8 = null,
    };

    /// Aggregate table stats (borrowed smallest/largest; do not free).
    /// O(1): accumulated once during `parse`.
    pub fn stats(self: *const TableReader) Stats {
        return .{
            .num_entries = self.entries.items.len,
            .data_bytes = self.cached_data_bytes,
            .file_bytes = self.data.len,
            .smallest_user = self.cached_smallest,
            .largest_user = self.cached_largest,
        };
    }

    /// Prefix-aware filter check: exact bloom first, then prefix fallback.
    /// If `prefix_extractor` is null, behaves like mayContain.
    pub fn mayContainPrefix(self: *const TableReader, user_key: []const u8, prefix_extractor: ?*const fn ([]const u8) []const u8) bool {
        if (self.mayContain(user_key)) return true;
        // Prefix bloom analogue: if any stored key shares the prefix, allow.
        // Eager tables are small in tests; linear scan is acceptable fallback.
        const pfx = if (prefix_extractor) |f| f(user_key) else return false;
        for (self.entries.items) |*e| {
            const d = keys.InternalKey.decodeBorrowed(e.enc_key) catch continue;
            const ep = if (prefix_extractor) |f| f(d.user_key) else d.user_key;
            if (std.mem.eql(u8, ep, pfx)) return true;
        }
        return false;
    }
};

test "sstable build/read roundtrip" {
    const gpa = std.testing.allocator;
    var b = try TableBuilder.init(gpa, 256);
    defer b.deinit();
    // must add in internal order: user asc, seq desc
    const entries = [_]struct { k: []const u8, seq: u64, v: []const u8 }{
        .{ .k = "a", .seq = 3, .v = "va3" },
        .{ .k = "b", .seq = 2, .v = "vb2" },
        .{ .k = "c", .seq = 1, .v = "vc1" },
        .{ .k = "d", .seq = 5, .v = "vd5" },
    };
    for (entries) |e| {
        var ek: std.ArrayList(u8) = .empty;
        defer ek.deinit(gpa);
        try ek.appendSlice(gpa, e.k);
        var tr: [8]u8 = undefined;
        keys.encodeTrailer(&tr, e.seq, .set);
        try ek.appendSlice(gpa, &tr);
        try b.add(ek.items, e.v);
    }
    const file_bytes = try b.finish();
    // reader takes ownership
    var r = try TableReader.open(gpa, file_bytes);
    defer r.deinit();
    try std.testing.expectEqual(@as(usize, 4), r.num_entries);
    try std.testing.expect(r.mayContain("a"));
    try std.testing.expect(!r.mayContain("zzz-missing-qqq-12345"));
    const v = try r.get("b", keys.kMaxSequenceNum, gpa);
    defer if (v) |x| gpa.free(x);
    try std.testing.expectEqualStrings("vb2", v.?);
    // snapshot visibility
    try std.testing.expect((try r.get("d", 4, gpa)) == null);
    if (try r.get("d", 4, gpa)) |x| gpa.free(x);
    // cached stats match the decoded contents
    const st = r.stats();
    try std.testing.expectEqual(@as(usize, 4), st.num_entries);
    try std.testing.expectEqualStrings("a", st.smallest_user.?);
    try std.testing.expectEqualStrings("d", st.largest_user.?);
    try std.testing.expect(st.data_bytes > 0);
    try std.testing.expectEqual(r.data.len, st.file_bytes);
}

test "sstable corrupt restart count is Corruption not panic" {
    const gpa = std.testing.allocator;
    var bad: [16]u8 = undefined;
    @memset(&bad, 0);
    // Claim 0xFFFFFFFF restarts in a 16-byte block (u32 multiply overflow).
    std.mem.writeInt(u32, bad[12..16], 0xFFFFFFFF, .little);
    var blk = decodeBlock(gpa, &bad);
    if (blk) |*b| {
        b.deinit(gpa);
        return error.TestUnexpectedResult;
    } else |err| {
        try std.testing.expectEqual(error.Corruption, err);
    }
}

test "sstable tombstone" {
    const gpa = std.testing.allocator;
    var b = try TableBuilder.init(gpa, 256);
    defer b.deinit();
    {
        var ek: std.ArrayList(u8) = .empty;
        defer ek.deinit(gpa);
        try ek.appendSlice(gpa, "k");
        var tr: [8]u8 = undefined;
        keys.encodeTrailer(&tr, 10, .del);
        try ek.appendSlice(gpa, &tr);
        try b.add(ek.items, "");
    }
    const fb = try b.finish();
    var r = try TableReader.open(gpa, fb);
    defer r.deinit();
    try std.testing.expect((try r.get("k", 99, gpa)) == null);
    if (try r.get("k", 99, gpa)) |x| gpa.free(x);
    try std.testing.expect(r.isShadowed("k", 99));
}

test "sstable iterator seek" {
    const gpa = std.testing.allocator;
    var b = try TableBuilder.init(gpa, 64);
    defer b.deinit();
    const ks = [_][]const u8{ "a", "b", "c", "d", "e" };
    for (ks, 0..) |k, i| {
        var ek: std.ArrayList(u8) = .empty;
        defer ek.deinit(gpa);
        try ek.appendSlice(gpa, k);
        var tr: [8]u8 = undefined;
        keys.encodeTrailer(&tr, @intCast(i + 1), .set);
        try ek.appendSlice(gpa, &tr);
        try b.add(ek.items, k);
    }
    const fb = try b.finish();
    var r = try TableReader.open(gpa, fb);
    defer r.deinit();
    var it = r.iterator();
    it.seekToFirst();
    var n: usize = 0;
    while (it.valid()) : (it.next()) {
        n += 1;
    }
    try std.testing.expectEqual(@as(usize, 5), n);
}

test "sstable lz4 roundtrip" {
    const gpa = std.testing.allocator;
    var b = try TableBuilder.initWithCompression(gpa, 256, .lz4);
    defer b.deinit();
    const entries = [_]struct { k: []const u8, seq: u64, v: []const u8 }{
        .{ .k = "k1", .seq = 2, .v = "repetitive-value-0123456789-repetitive" },
        .{ .k = "k2", .seq = 1, .v = "another-repetitive-value-abcdef-another" },
    };
    for (entries) |e| {
        var ek: std.ArrayList(u8) = .empty;
        defer ek.deinit(gpa);
        try ek.appendSlice(gpa, e.k);
        var tr: [8]u8 = undefined;
        keys.encodeTrailer(&tr, e.seq, .set);
        try ek.appendSlice(gpa, &tr);
        try b.add(ek.items, e.v);
    }
    const file_bytes = try b.finish();
    var r = try TableReader.open(gpa, file_bytes);
    defer r.deinit();
    const v = try r.get("k1", keys.kMaxSequenceNum, gpa);
    defer if (v) |x| gpa.free(x);
    try std.testing.expectEqualStrings("repetitive-value-0123456789-repetitive", v.?);
}

test "sstable zstd roundtrip when available" {
    const gpa = std.testing.allocator;
    const zstd = @import("zstd.zig");
    if (!zstd.available()) return error.SkipZigTest;
    var b = try TableBuilder.initWithCompression(gpa, 256, .zstd);
    defer b.deinit();
    const entries = [_]struct { k: []const u8, seq: u64, v: []const u8 }{
        .{ .k = "k1", .seq = 2, .v = "repetitive-value-0123456789-repetitive" },
        .{ .k = "k2", .seq = 1, .v = "another-repetitive-value-abcdef-another" },
    };
    for (entries) |e| {
        var ek: std.ArrayList(u8) = .empty;
        defer ek.deinit(gpa);
        try ek.appendSlice(gpa, e.k);
        var tr: [8]u8 = undefined;
        keys.encodeTrailer(&tr, e.seq, .set);
        try ek.appendSlice(gpa, &tr);
        try b.add(ek.items, e.v);
    }
    const file_bytes = try b.finish();
    var r = try TableReader.open(gpa, file_bytes);
    defer r.deinit();
    const v = try r.get("k1", keys.kMaxSequenceNum, gpa);
    defer if (v) |x| gpa.free(x);
    try std.testing.expectEqualStrings("repetitive-value-0123456789-repetitive", v.?);
}

test "sstable snappy roundtrip" {
    const gpa = std.testing.allocator;
    var b = try TableBuilder.initWithCompression(gpa, 256, .snappy);
    defer b.deinit();
    const entries = [_]struct { k: []const u8, seq: u64, v: []const u8 }{
        .{ .k = "alpha", .seq = 3, .v = "value-alpha-repetitive-value-alpha" },
        .{ .k = "beta", .seq = 2, .v = "value-beta-repetitive-value-beta" },
        .{ .k = "gamma", .seq = 1, .v = "value-gamma-repetitive-value-gamma" },
    };
    for (entries) |e| {
        var ek: std.ArrayList(u8) = .empty;
        defer ek.deinit(gpa);
        try ek.appendSlice(gpa, e.k);
        var tr: [8]u8 = undefined;
        keys.encodeTrailer(&tr, e.seq, .set);
        try ek.appendSlice(gpa, &tr);
        try b.add(ek.items, e.v);
    }
    const file_bytes = try b.finish();
    var r = try TableReader.open(gpa, file_bytes);
    defer r.deinit();
    try std.testing.expectEqual(@as(usize, 3), r.num_entries);
    const v = try r.get("beta", keys.kMaxSequenceNum, gpa);
    defer if (v) |x| gpa.free(x);
    try std.testing.expectEqualStrings("value-beta-repetitive-value-beta", v.?);
}
