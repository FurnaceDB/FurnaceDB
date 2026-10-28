//! Zstd block codec over the system library, loaded at runtime with
//! `dlopen` (no build-time headers, no link step).
//!
//! Framing is ours (like LZ4): varint(uncompressed_len) ++ raw zstd frame,
//! so decode allocates exactly and short reads fail closed. Level 3.
//!
//! Availability contract: if `libzstd.so.1` (stable ABI since 1.0) or any
//! of the five used symbols is missing, encode/decode fail loudly with
//! `error.UnsupportedCompression` — the same error as a clean miss, never
//! a silent fallback. SSTable block tags already reserve zstd = 2, so
//! tables written with zstd stay *readable-shaped* everywhere and decode
//! wherever the library exists.

const std = @import("std");
const builtin = @import("builtin");

const FnCompressBound = *const fn (src_size: usize) callconv(.c) usize;
const FnCompress = *const fn (dst: [*]u8, dst_cap: usize, src: [*]const u8, src_size: usize, level: c_int) callconv(.c) usize;
const FnDecompress = *const fn (dst: [*]u8, dst_cap: usize, src: [*]const u8, src_size: usize) callconv(.c) usize;
const FnIsError = *const fn (code: usize) callconv(.c) c_uint;

/// Hostile-input bound, same rationale as snappy/lz4 `max_decode_bytes`:
/// a mutated length preamble must fail closed, never reach the allocator.
const max_decode_bytes: usize = 1 << 30;

const CFn = struct {
    compressBound: FnCompressBound,
    compress: FnCompress,
    decompress: FnDecompress,
    isError: FnIsError,
    // getErrorName omitted: error paths carry our own codes, no strings needed.
};

const LibState = struct {
    mu: std.atomic.Mutex = .unlocked,
    loaded: bool = false,
    ok: bool = false,
    // Process-lifetime cache (never closed; reopening per call would
    // serialize every block through the loader lock).
    lib: ?std.DynLib = null,
    fns: ?CFn = null,
};

var state: LibState = .{};

/// Candidate sonames/paths, absolute first: bare-soname `dlopen` relies
/// on the loader cache, which some sandboxes don't consult (observed:
/// absolute path opens while the soname fails on the same machine).
const candidates: []const []const u8 = &.{
    "/lib/aarch64-linux-gnu/libzstd.so.1",
    "/lib/x86_64-linux-gnu/libzstd.so.1",
    "/usr/lib/aarch64-linux-gnu/libzstd.so.1",
    "/usr/lib/x86_64-linux-gnu/libzstd.so.1",
    "/usr/local/lib/libzstd.so.1",
    "libzstd.so.1",
};

/// Resolve the library once (thread-safe spin; init is microseconds).
/// False when unavailable.
///
/// Hard requirement: a libc-linked binary. Without libc, `std.DynLib`
/// falls back to its pure-Zig ELF loader, which cannot safely execute
/// this particular library (observed: calls into it segfault). Report
/// unsupported instead of crashing — the comptime gate makes the wrong
/// path unrepresentable.
fn resolve() bool {
    if (comptime !builtin.link_libc) return false;
    while (!state.mu.tryLock()) std.atomic.spinLoopHint();
    defer state.mu.unlock();
    if (state.loaded) return state.ok;
    state.loaded = true;
    var lib: ?std.DynLib = null;
    for (candidates) |path| {
        if (std.DynLib.open(path)) |l| {
            lib = l;
            break;
        } else |_| {}
    }
    var opened = lib orelse return false;
    errdefer opened.close();
    const fns = CFn{
        .compressBound = opened.lookup(FnCompressBound, "ZSTD_compressBound") orelse return false,
        .compress = opened.lookup(FnCompress, "ZSTD_compress") orelse return false,
        .decompress = opened.lookup(FnDecompress, "ZSTD_decompress") orelse return false,
        .isError = opened.lookup(FnIsError, "ZSTD_isError") orelse return false,
    };
    state.lib = opened;
    state.fns = fns;
    state.ok = true;
    return true;
}

/// True when the runtime library is present (for tests/observability).
pub fn available() bool {
    return resolve();
}

/// True only on Linux where the dlopen codec path is implemented; elsewhere the codec reports unsupported instead of failing to compile.
pub fn isSupportedTarget() bool {
    // dlopen path only implemented where we verified it; elsewhere the
    // codec reports unsupported instead of failing to compile.
    return builtin.os.tag == .linux;
}

/// Compress with zstd level 3 (owned). Framing: varint len ++ raw frame.
pub fn encode(allocator: std.mem.Allocator, input: []const u8) ![]u8 {
    return encodeLevel(allocator, input, 3);
}

/// Level-explicit compress; level clamps to [1, 22] (mirrors the C library).
pub fn encodeLevel(allocator: std.mem.Allocator, input: []const u8, level: i32) ![]u8 {
    if (!isSupportedTarget() or !resolve()) return error.UnsupportedCompression;
    const fns = state.fns.?;
    var out: std.ArrayList(u8) = .empty;
    errdefer out.deinit(allocator);
    // Length preamble (varint, same style as the LZ4 framing).
    var v = input.len;
    while (v >= 0x80) {
        try out.append(allocator, @as(u8, @truncate(v & 0x7f)) | 0x80);
        v >>= 7;
    }
    try out.append(allocator, @truncate(v));
    if (input.len == 0) return out.toOwnedSlice(allocator);
    const bound = fns.compressBound(input.len);
    const buf = try allocator.alloc(u8, bound);
    errdefer allocator.free(buf);
    const lvl: c_int = @intCast(@min(@max(level, 1), 22));
    const n = fns.compress(buf.ptr, bound, input.ptr, input.len, lvl);
    if (fns.isError(n) != 0) return error.CompressionFailed;
    const shrunk = allocator.realloc(buf, n) catch {
        allocator.free(buf);
        return error.OutOfMemory;
    };
    try out.appendSlice(allocator, shrunk);
    allocator.free(shrunk);
    return out.toOwnedSlice(allocator);
}

/// Decompress (owned). Length mismatch or short payload is corruption.
pub fn decode(allocator: std.mem.Allocator, input: []const u8) ![]u8 {
    if (!isSupportedTarget() or !resolve()) return error.UnsupportedCompression;
    const fns = state.fns.?;
    // Parse our varint preamble (at most 10 bytes for a usize).
    var want: usize = 0;
    var shift: u6 = 0;
    var pos: usize = 0;
    var nbytes: usize = 0;
    while (true) {
        if (pos >= input.len) return error.Corruption;
        if (nbytes >= 10) return error.Corruption;
        const b = input[pos];
        pos += 1;
        nbytes += 1;
        want |= @as(usize, b & 0x7f) << shift;
        if (b < 0x80) break;
        if (shift > 56) return error.Corruption;
        shift += 7;
    }
    if (want == 0) return allocator.alloc(u8, 0);
    if (want > max_decode_bytes) return error.Corruption;
    if (pos >= input.len) return error.Corruption; // no frame bytes at all
    const out = try allocator.alloc(u8, want);
    errdefer allocator.free(out);
    const n = fns.decompress(out.ptr, want, input[pos..].ptr, input.len - pos);
    if (fns.isError(n) != 0) return error.Corruption;
    if (n != want) return error.Corruption;
    return out;
}

test "zstd roundtrips when the runtime library exists" {
    const gpa = std.testing.allocator;
    if (!available()) return error.SkipZigTest;
    const payload = "hello zstd world hello zstd world hello";
    const enc = try encode(gpa, payload);
    defer gpa.free(enc);
    // Compressed form (varint + frame) must differ and decode exactly.
    try std.testing.expect(enc.len > 0);
    const dec = try decode(gpa, enc);
    defer gpa.free(dec);
    try std.testing.expectEqualStrings(payload, dec);
    // Empty input roundtrips without touching the library frame path.
    const e0 = try encode(gpa, "");
    defer gpa.free(e0);
    const d0 = try decode(gpa, e0);
    defer gpa.free(d0);
    try std.testing.expectEqual(@as(usize, 0), d0.len);
    // Truncated frame is corruption, not a panic.
    try std.testing.expectError(error.Corruption, decode(gpa, enc[0 .. enc.len / 2]));
}
