//! Shared utilities: varint, fixed-width ints, CRC32C, Bloom filter,
//! simple LRU block cache and sorting helpers. zig-modern style:
//! unmanaged ArrayLists, explicit allocators, no global state.

const std = @import("std");

// ---------------------------------------------------------------------------
// Varint (LEB128 unsigned, compatible with LevelDB/Pebble)
// ---------------------------------------------------------------------------

/// Append `v` as LEB128 unsigned varint.
pub fn encodeUvarint(list: *std.ArrayList(u8), gpa: std.mem.Allocator, v: u64) !void {
    var x = v;
    while (x >= 0x80) {
        try list.append(gpa, @as(u8, @truncate(x & 0x7f)) | 0x80);
        x >>= 7;
    }
    try list.append(gpa, @as(u8, @truncate(x)));
}

/// Encoded length of `v` as LEB128 unsigned varint.
pub fn varintLen(v: u64) usize {
    var x = v;
    var n: usize = 1;
    while (x >= 0x80) {
        x >>= 7;
        n += 1;
    }
    return n;
}

/// Decoded varint value plus consumed byte count.
pub const DecodeResult = struct { value: u64, len: usize };

/// Bounds-checked slice of `len` bytes at `pos`, or `error.Corruption`.
/// Overflow-safe where a naive `pos + len > data.len` check would wrap.
pub fn checkedSlice(data: []const u8, pos: usize, len: u64) ![]const u8 {
    const n: usize = std.math.cast(usize, len) orelse return error.Corruption;
    if (pos > data.len or n > data.len - pos) return error.Corruption;
    return data[pos .. pos + n];
}

/// Decode one LEB128 unsigned varint (`error.Truncated`/`error.Overflow`).
/// Fail-closed on hostile input: an 11th byte never exists (`Overflow`),
/// and a 10th byte carrying bits past u64 is `Overflow`, not silent
/// truncation (a truncated length would misparse the rest of the buffer).
pub fn decodeUvarint(buf: []const u8) !DecodeResult {
    var x: u64 = 0;
    var s: u6 = 0;
    for (buf, 0..) |b, i| {
        if (i >= 10) return error.Overflow;
        if (b < 0x80) {
            // 10th byte contributes bits 63..69: only bit 0 fits u64.
            if (i == 9 and b > 1) return error.Overflow;
            x |= @as(u64, b) << s;
            return .{ .value = x, .len = i + 1 };
        }
        // A continuation 10th byte would need an 11th byte: no shift
        // happens here, and `s` must not advance past 63 (u6 overflow).
        if (i == 9) return error.Overflow;
        x |= @as(u64, b & 0x7f) << s;
        s += 7;
    }
    return error.Truncated;
}

// ---------------------------------------------------------------------------
// CRC32C (Castagnoli, polynomial 0x1EDC6F41 reflected 0x82F63B78)
// ---------------------------------------------------------------------------

const crc_table: [256]u32 = blk: {
    @setEvalBranchQuota(100000);
    var t: [256]u32 = undefined;
    const poly: u32 = 0x82F63B78;
    for (0..256) |i| {
        var c: u32 = @intCast(i);
        for (0..8) |_| {
            if (c & 1 != 0) {
                c = poly ^ (c >> 1);
            } else {
                c >>= 1;
            }
        }
        t[i] = c;
    }
    break :blk t;
};

/// CRC32C (Castagnoli) folded over `prev` for chained checksums.
pub fn crc32c(data: []const u8, prev: u32) u32 {
    var crc: u32 = ~prev;
    for (data) |b| {
        crc = crc_table[(crc ^ b) & 0xff] ^ (crc >> 8);
    }
    return ~crc;
}

/// LevelDB-style masking for storing CRCs in logs/tables.
pub fn maskCrc(c: u32) u32 {
    return ((c >> 15) | (c << 17)) +% 0xa282ead8;
}

/// Inverse of `maskCrc`.
pub fn unmaskCrc(m: u32) u32 {
    const rot = m -% 0xa282ead8;
    return ((rot >> 17) | (rot << 15));
}

// ---------------------------------------------------------------------------
// Bloom filter (Pebble/Table filter compatible approach)
// ---------------------------------------------------------------------------

/// Double-hashing Bloom filter over user keys.
pub const BloomFilter = struct {
    bits: []u8,
    num_probes: u8,
    allocator: std.mem.Allocator,

    pub fn bitsPerKeyToProbes(bits_per_key: u32) u8 {
        // k = bits_per_key * ln2 ~= bits_per_key * 0.69
        const k: u32 = (bits_per_key * 69) / 100;
        if (k < 1) return 1;
        if (k > 30) return 30;
        return @intCast(k);
    }

    /// Filter sized for `num_keys` at `bits_per_key` bits each.
    pub fn initForKeys(allocator: std.mem.Allocator, num_keys: usize, bits_per_key: u32) !BloomFilter {
        const bpk: usize = if (bits_per_key < 1) 10 else bits_per_key;
        var nbits = num_keys * bpk;
        if (nbits < 64) nbits = 64;
        // round up to bytes
        const nbytes = (nbits + 7) / 8;
        const bits = try allocator.alloc(u8, nbytes);
        @memset(bits, 0);
        return .{
            .bits = bits,
            .num_probes = bitsPerKeyToProbes(@intCast(bpk)),
            .allocator = allocator,
        };
    }

    /// Filter with explicit backing size and probe count.
    pub fn initWithBytes(allocator: std.mem.Allocator, nbytes: usize, num_probes: u8) !BloomFilter {
        const bits = try allocator.alloc(u8, nbytes);
        @memset(bits, 0);
        return .{ .bits = bits, .num_probes = num_probes, .allocator = allocator };
    }

    pub fn deinit(self: *BloomFilter) void {
        self.allocator.free(self.bits);
        self.* = undefined;
    }

    fn hashKey(key: []const u8) u32 {
        // Use Wyhash 64 -> fold to 32 (stable across Zig versions).
        const h = std.hash.Wyhash.hash(0, key);
        return @truncate(h ^ (h >> 32));
    }

    /// Insert a key's probes.
    pub fn add(self: *BloomFilter, key: []const u8) void {
        const nbits: u32 = @intCast(self.bits.len * 8);
        if (nbits == 0) return;
        var h = hashKey(key);
        const delta = (h >> 17) | (h << 15); // rotate 15
        for (0..self.num_probes) |_| {
            const bitpos = h % nbits;
            self.bits[bitpos >> 3] |= @as(u8, 1) << @truncate(bitpos & 7);
            h +%= delta;
        }
    }

    /// True when the key may be present (no false negatives).
    pub fn mayContain(self: *const BloomFilter, key: []const u8) bool {
        const nbits: u32 = @intCast(self.bits.len * 8);
        if (nbits == 0) return true; // empty filter => allow
        var h = hashKey(key);
        const delta = (h >> 17) | (h << 15);
        for (0..self.num_probes) |_| {
            const bitpos = h % nbits;
            if ((self.bits[bitpos >> 3] >> @truncate(bitpos & 7) & 1) == 0) return false;
            h +%= delta;
        }
        return true;
    }
};

// ---------------------------------------------------------------------------
// Simple LRU-ish block cache (FIFO-clock). Keys owned by caller.
// ---------------------------------------------------------------------------

/// Tiny FIFO byte cache keyed by caller-chosen strings.
pub const BlockCache = struct {
    const Entry = struct {
        key: []u8,
        value: []u8,
    };

    allocator: std.mem.Allocator,
    capacity_bytes: usize,
    used_bytes: usize,
    map: std.StringHashMapUnmanaged(usize),
    entries: std.ArrayList(Entry),
    clock_hand: usize,
    hits: u64,
    misses: u64,

    /// Cache bounded by `capacity_bytes` of keys+values.
    pub fn init(allocator: std.mem.Allocator, capacity_bytes: usize) BlockCache {
        return .{
            .allocator = allocator,
            .capacity_bytes = capacity_bytes,
            .used_bytes = 0,
            .map = .empty,
            .entries = .empty,
            .clock_hand = 0,
            .hits = 0,
            .misses = 0,
        };
    }

    pub fn deinit(self: *BlockCache) void {
        for (self.entries.items) |*e| {
            self.allocator.free(e.key);
            self.allocator.free(e.value);
        }
        self.entries.deinit(self.allocator);
        self.map.deinit(self.allocator);
        self.* = undefined;
    }

    /// Borrowed value, if cached.
    pub fn lookup(self: *BlockCache, key: []const u8) ?[]const u8 {
        if (self.map.get(key)) |idx| {
            self.hits += 1;
            return self.entries.items[idx].value;
        }
        self.misses += 1;
        return null;
    }

    /// Insert (or replace), evicting oldest entries past capacity.
    pub fn insert(self: *BlockCache, key: []const u8, value: []const u8) !void {
        if (value.len > self.capacity_bytes and self.capacity_bytes > 0) return; // too big
        if (self.map.get(key)) |idx| {
            // replace (dupe first so OOM keeps state; capture len before free)
            const e = &self.entries.items[idx];
            const nv = try self.allocator.dupe(u8, value);
            const old_len = e.value.len;
            self.allocator.free(e.value);
            self.used_bytes -= old_len;
            e.value = nv;
            self.used_bytes += nv.len;
            return;
        }
        // evict until fit (simple FIFO from clock_hand)
        while (self.used_bytes + key.len + value.len > self.capacity_bytes and self.entries.items.len > 0) {
            const idx = self.clock_hand % self.entries.items.len;
            const e = self.entries.items[idx];
            _ = self.map.remove(e.key);
            self.used_bytes -= (e.key.len + e.value.len);
            self.allocator.free(e.key);
            self.allocator.free(e.value);
            _ = self.entries.orderedRemove(idx);
            if (self.entries.items.len == 0) {
                self.clock_hand = 0;
                break;
            }
            // fix indices in map for shifted entries
            var it = self.map.iterator();
            while (it.next()) |kv| {
                if (kv.value_ptr.* > idx) kv.value_ptr.* -= 1;
            }
        }
        const kd = try self.allocator.dupe(u8, key);
        errdefer self.allocator.free(kd);
        const vd = try self.allocator.dupe(u8, value);
        errdefer self.allocator.free(vd);
        const idx = self.entries.items.len;
        try self.entries.append(self.allocator, .{ .key = kd, .value = vd });
        try self.map.put(self.allocator, kd, idx);
        self.used_bytes += kd.len + vd.len;
    }

    pub fn remove(self: *BlockCache, key: []const u8) void {
        const kv = self.map.fetchRemove(key) orelse return;
        const idx = kv.value;
        const e = self.entries.items[idx];
        // NOTE: kv.key and e.key are the same allocation (insert stores one
        // dupe in both places), so free it exactly once via e.key.
        self.used_bytes -= e.key.len + e.value.len;
        self.allocator.free(e.key);
        self.allocator.free(e.value);
        _ = self.entries.orderedRemove(idx);
        var it = self.map.iterator();
        while (it.next()) |entry| {
            if (entry.value_ptr.* > idx) entry.value_ptr.* -= 1;
        }
        if (self.clock_hand > 0) self.clock_hand -= 1;
    }
};

// ---------------------------------------------------------------------------
// Tiny sort helper (deterministic quicksort on index arrays to avoid
// depending on std.sort API churn across 0.16/0.17).
// ---------------------------------------------------------------------------

/// In-place deterministic quicksort for `u64` slices.
pub fn sortU64(a: []u64) void {
    if (a.len < 2) return;
    quickU64(a, 0, a.len - 1);
}

fn quickU64(a: []u64, lo: usize, hi: usize) void {
    if (lo >= hi) return;
    var i = lo;
    var j = hi;
    const pivot = a[(lo + hi) / 2];
    while (i <= j) {
        while (a[i] < pivot) : (i += 1) {}
        while (a[j] > pivot) : (j -= 1) {
            if (j == 0) break;
        }
        if (i <= j) {
            const t = a[i];
            a[i] = a[j];
            a[j] = t;
            i += 1;
            if (j == 0) break;
            j -= 1;
            if (j < lo) break;
        }
        if (i >= a.len) break;
    }
    if (j > lo and j < a.len) quickU64(a, lo, j);
    if (i < hi) quickU64(a, i, hi);
}

// ---------------------------------------------------------------------------
// Path helpers (avoid std.fs.path churn; simple join)
// ---------------------------------------------------------------------------

/// Owned `dir/file` join with exactly one separator (caller frees).
pub fn joinPath(gpa: std.mem.Allocator, dir: []const u8, file: []const u8) ![]u8 {
    if (dir.len == 0) return gpa.dupe(u8, file);
    var out: std.ArrayList(u8) = .empty;
    errdefer out.deinit(gpa);
    try out.appendSlice(gpa, dir);
    if (dir[dir.len - 1] != '/') try out.append(gpa, '/');
    try out.appendSlice(gpa, file);
    return out.toOwnedSlice(gpa);
}

test "varint roundtrip" {
    const gpa = std.testing.allocator;
    const vals = [_]u64{ 0, 1, 127, 128, 255, 300, 16384, std.math.maxInt(u32), std.math.maxInt(u64) };
    for (vals) |v| {
        var list: std.ArrayList(u8) = .empty;
        defer list.deinit(gpa);
        try encodeUvarint(&list, gpa, v);
        const d = try decodeUvarint(list.items);
        try std.testing.expectEqual(v, d.value);
        try std.testing.expectEqual(list.items.len, d.len);
    }
}

test "crc32c known vector" {
    // CRC32C("123456789") = 0xE3069283
    const got = crc32c("123456789", 0);
    try std.testing.expectEqual(@as(u32, 0xE3069283), got);
    // mask/unmask roundtrip
    const m = maskCrc(got);
    try std.testing.expectEqual(got, unmaskCrc(m));
}

test "bloom basic" {
    const gpa = std.testing.allocator;
    var f = try BloomFilter.initForKeys(gpa, 100, 10);
    defer f.deinit();
    f.add("hello");
    f.add("world");
    try std.testing.expect(f.mayContain("hello"));
    try std.testing.expect(f.mayContain("world"));
    // almost certainly not contained
    try std.testing.expect(!f.mayContain("xyz-not-inserted-qwerty-12345"));
}

test "block cache insert/lookup/evict" {
    const gpa = std.testing.allocator;
    var c = BlockCache.init(gpa, 128);
    defer c.deinit();
    try c.insert("k1", "v1-value");
    try std.testing.expectEqualStrings("v1-value", c.lookup("k1").?);
    try std.testing.expect(c.lookup("missing") == null);
    // force eviction with big values
    var i: usize = 0;
    while (i < 20) : (i += 1) {
        var kb: [16]u8 = undefined;
        const ks = try std.fmt.bufPrint(&kb, "key-{d}", .{i});
        try c.insert(ks, "some-long-value-padding-1234567890");
    }
    // cache still functional
    try std.testing.expect(c.hits + c.misses > 0);
}

test "block cache replace frees old value" {
    const gpa = std.testing.allocator;
    var c = BlockCache.init(gpa, 1024);
    defer c.deinit();
    try c.insert("k", "11111111");
    try c.insert("k", "22");
    try std.testing.expectEqualStrings("22", c.lookup("k").?);
    try std.testing.expectEqual(@as(usize, 1 + 2), c.used_bytes);
}

test "block cache remove" {
    const gpa = std.testing.allocator;
    var c = BlockCache.init(gpa, 1024);
    defer c.deinit();
    try c.insert("a", "1");
    try c.insert("b", "2");
    try std.testing.expectEqualStrings("1", c.lookup("a").?);
    c.remove("a");
    try std.testing.expect(c.lookup("a") == null);
    try std.testing.expectEqualStrings("2", c.lookup("b").?);
    c.remove("missing"); // no-op
}

test "sortU64" {
    var a = [_]u64{ 5, 3, 8, 1, 9, 2, 7 };
    sortU64(&a);
    const exp = [_]u64{ 1, 2, 3, 5, 7, 8, 9 };
    try std.testing.expectEqualSlices(u64, &exp, &a);
}

test "joinPath" {
    const gpa = std.testing.allocator;
    const p = try joinPath(gpa, "mydb", "000001.sst");
    defer gpa.free(p);
    try std.testing.expectEqualStrings("mydb/000001.sst", p);
}

/// Assemble one merge-operator value with the default operator
/// (`merger.default_merger` is the single source of truth; this stays as a
/// thin alias for existing callers). `merges` is ordered newest-first.
/// Returns an owned buffer, or null when there is neither base nor operands.
pub fn assembleMergeChain(
    allocator: std.mem.Allocator,
    base: ?[]const u8,
    merges_newest_first: []const []const u8,
) !?[]u8 {
    const merger = @import("merger.zig");
    return merger.default_merger.assemble(allocator, base, merges_newest_first);
}

/// Chaos seed override for tests, from `FURNACE_SEED=N`; 0 (unset,
/// unreadable or unparsable) means "run the baked-in default scenario".
/// Lets CI sweep many seeds (`FURNACE_SEED=1..N zig build test`) without
/// slowing the default suite. Callers map 0 to their hardcoded constants
/// so the default path stays bit-identical.
///
/// Implemented over `/proc/self/environ` (Linux-only; other platforms
/// always get 0) because this toolchain exposes no stable env-var helper:
/// `std.process.getEnvVarOwned` is gone and the new `Environ` block API is
/// still churning. Every failure mode returns 0 — a seed override must
/// never fail a test run.
pub fn testSeed(io: std.Io, gpa: std.mem.Allocator) u64 {
    if (comptime @import("builtin").os.tag != .linux) return 0;
    var f = std.Io.Dir.openFileAbsolute(io, "/proc/self/environ", .{ .mode = .read_only }) catch return 0;
    defer f.close(io);
    var rbuf: [4096]u8 = undefined;
    var fr = f.reader(io, &rbuf);
    var aw: std.Io.Writer.Allocating = .init(gpa);
    defer aw.deinit();
    _ = fr.interface.streamRemaining(&aw.writer) catch return 0;
    const data = aw.toOwnedSlice() catch return 0;
    defer gpa.free(data);
    const prefix = "FURNACE_SEED=";
    var it = std.mem.splitScalar(u8, data, 0);
    while (it.next()) |e| {
        if (std.mem.startsWith(u8, e, prefix)) {
            return std.fmt.parseInt(u64, e[prefix.len..], 0) catch 0;
        }
    }
    return 0;
}

test "assembleMergeChain" {
    const gpa = std.testing.allocator;
    try std.testing.expect(try assembleMergeChain(gpa, null, &.{}) == null);
    const solo = (try assembleMergeChain(gpa, "base", &.{})) orelse unreachable;
    defer gpa.free(solo);
    try std.testing.expectEqualStrings("base", solo);
    const full = (try assembleMergeChain(gpa, "base", &.{ "m2", "m1" })) orelse unreachable;
    defer gpa.free(full);
    try std.testing.expectEqualStrings("base,m1,m2", full);
    const partial = (try assembleMergeChain(gpa, null, &.{ "m2", "m1" })) orelse unreachable;
    defer gpa.free(partial);
    try std.testing.expectEqualStrings("m1,m2", partial);
}
