//! 基于系统库的 Zstd block 编解码器，运行时用 `dlopen` 加载
//! （无构建时头文件，无链接步骤）。
//!
//! Framing 为本端口所有（类似 LZ4）：varint(uncompressed_len) ++ raw zstd frame，
//! 因此 decode 精确分配且短读 fail closed。Level 3。
//!
//! 可用性契约：若 `libzstd.so.1`（自 1.0 起稳定 ABI）或五个使用符号中的
//! 任一个缺失，encode/decode 以 `error.UnsupportedCompression` 大声失败——
//! 与干净 miss 相同错误，绝不静默回退。SSTable block tag 已预留 zstd = 2，
//! 因此用 zstd 写出的表在所有地方保持 *可读形状*，只要有库就能解码。

const std = @import("std");
const builtin = @import("builtin");

const FnCompressBound = *const fn (src_size: usize) callconv(.c) usize;
const FnCompress = *const fn (dst: [*]u8, dst_cap: usize, src: [*]const u8, src_size: usize, level: c_int) callconv(.c) usize;
const FnDecompress = *const fn (dst: [*]u8, dst_cap: usize, src: [*]const u8, src_size: usize) callconv(.c) usize;
const FnIsError = *const fn (code: usize) callconv(.c) c_uint;

/// hostile 输入上界，理由同 snappy/lz4 的 `max_decode_bytes`：
/// 被篡改的长度前缀必须 fail closed，绝不到达 allocator。
const max_decode_bytes: usize = 1 << 30;

const CFn = struct {
    compressBound: FnCompressBound,
    compress: FnCompress,
    decompress: FnDecompress,
    isError: FnIsError,
    // 省略 getErrorName：错误路径携带我们自己的 code，无需字符串。
};

const LibState = struct {
    mu: std.atomic.Mutex = .unlocked,
    loaded: bool = false,
    ok: bool = false,
    // 进程生命周期缓存（从不关闭；每次调用重开会
    // 通过 loader 锁串行化每个 block）。
    lib: ?std.DynLib = null,
    fns: ?CFn = null,
};

var state: LibState = .{};

/// 候选 soname/路径，绝对路径优先：裸 soname 的 `dlopen` 依赖 loader cache，
/// 某些沙箱不查询它（观测到：绝对路径能打开而 soname 在同一机器失败）。
const candidates: []const []const u8 = &.{
    "/lib/aarch64-linux-gnu/libzstd.so.1",
    "/lib/x86_64-linux-gnu/libzstd.so.1",
    "/usr/lib/aarch64-linux-gnu/libzstd.so.1",
    "/usr/lib/x86_64-linux-gnu/libzstd.so.1",
    "/usr/local/lib/libzstd.so.1",
    "libzstd.so.1",
};

/// 解析库一次（线程安全 spin；初始化为微秒级）。
/// 不可用时为 false。
///
/// 硬性要求：libc 链接的二进制。无 libc 时，`std.DynLib` 回退到纯 Zig ELF loader，
/// 无法安全执行此库（观测到：调用时 segfault）。报告 unsupported 而非崩溃——
/// comptime 门使错误路径不可表示。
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

/// 运行时库存在时为 true（用于测试/可观测性）。
pub fn available() bool {
    return resolve();
}

/// 仅在实现 dlopen 编解码路径的 Linux 上为 true；其它平台编解码器报告 unsupported 而非编译失败。
pub fn isSupportedTarget() bool {
    // dlopen 路径仅在我们验证过的平台实现；其它地方编解码器报告 unsupported 而非编译失败。
    return builtin.os.tag == .linux;
}

/// 用 zstd level 3 压缩（owned）。Framing：varint len ++ raw frame。
pub fn encode(allocator: std.mem.Allocator, input: []const u8) ![]u8 {
    return encodeLevel(allocator, input, 3);
}

/// 显式 level 压缩；level 钳制到 [1, 22]（镜像 C 库）。
pub fn encodeLevel(allocator: std.mem.Allocator, input: []const u8, level: i32) ![]u8 {
    if (!isSupportedTarget() or !resolve()) return error.UnsupportedCompression;
    const fns = state.fns.?;
    var out: std.ArrayList(u8) = .empty;
    errdefer out.deinit(allocator);
    // 长度前导（varint，与 LZ4 framing 同风格）。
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

/// 解压（owned）。长度不匹配或 payload 过短视为损坏。
pub fn decode(allocator: std.mem.Allocator, input: []const u8) ![]u8 {
    if (!isSupportedTarget() or !resolve()) return error.UnsupportedCompression;
    const fns = state.fns.?;
    // 解析我们的 varint 前导（usize 最多 10 字节）。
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
    if (pos >= input.len) return error.Corruption; // 完全没有 frame 字节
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
    // 压缩形式（varint + frame）必须不同且能精确解码。
    try std.testing.expect(enc.len > 0);
    const dec = try decode(gpa, enc);
    defer gpa.free(dec);
    try std.testing.expectEqualStrings(payload, dec);
    // 空输入 roundtrip，不触碰库的 frame 路径。
    const e0 = try encode(gpa, "");
    defer gpa.free(e0);
    const d0 = try decode(gpa, e0);
    defer gpa.free(d0);
    try std.testing.expectEqual(@as(usize, 0), d0.len);
    // 截断的 frame 是损坏，而非 panic。
    try std.testing.expectError(error.Corruption, decode(gpa, enc[0 .. enc.len / 2]));
}
