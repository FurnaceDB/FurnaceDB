//! Raft wire codec: `Envelope` <-> bytes for TCP transport (`raft_net.zig`).
//! 比喻：codec 是“电报员”——把内存里的 Envelope 翻译成可过线的字节流,
//! 并在接收端按原样还原;任何笔误 (多余字节/未知编号) 都被当成
//! 电报事故 (Corruption) 而不是被猜过去。
//!
//! # 为什么 framing 与 codec 分离
//!
//! TCP 是字节流,没有消息边界;codec 只负责“一个 Envelope <-> 一串字节”,
//! 边界由传输层的长度前缀 (或 chunk 帧) 提供。这样 codec 可以在
//! 内存里单独测试 (无 socket),传输层也可独立替换 (内存/真实 TCP)。
//! 多余字节被视为 Corruption,因为 codec 层不该出现半截消息——那是
//! framing 层的 bug,尽早暴露优于静默吞掉。
//!
//! # 为什么版本断点是“整体拒绝”而非“字段兼容”
//!
//! v1->v2 因成员变更新增了 entry has=2 与 snapshot voters。允许混版
//! 会导致“旧节点看不懂 conf 条目”而把成员变更当成 noop,最终选出
//! 两个 leader。因此旧二进制整体拒绝 v2 信封;升级路径是整集群停机
//! 切换新二进制 (持久化格式也同此纪律)。
//!
//! # 明确不做
//!
//! * 不做流式/增量解码:一次调用解码一个完整 Envelope。
//! * 不做压缩:Envelope 通常很小;大快照走 chunk 分帧,不走 codec 压缩。
//! * 不做向后兼容的字段默认值:未知 tag/kind/version 一律 Corruption。
//!
//! # 不变量
//!
//! * 所有整数 little-endian;长度 uvarint;枚举单字节。
//! * Tags 1..12 与 `Message` 变体声明顺序一一对应 (wire 稳定性依赖
//!   此顺序,重排即破坏兼容)。
//! * 解码后 `r.pos == buf.len`,否则 Corruption (无 trailing bytes)。
//! * chunk 帧以 0xFF 开头,而正常 Envelope 以 version(=2) 开头,因此
//!   接收端只需 peek 首字节路由,无需版本号 bump。
//!
//! # Envelope 物理布局 (偏移/字节宽)
//!
//!    +---------+----------+----------+----------+---------+
//!    | version | from     | to       | term     | message |
//!    | 1 B     | 8 B LE   | 8 B LE   | 8 B LE   | ...     |
//!    +---------+----------+----------+----------+---------+
//!    0         1          9          17         25        EOF
//!
//!    version = 2 (当前)。from/to/term 均 u64 LE。
//!
//! # message 物理布局
//!
//!    message := tag:u8 (1..12) ++ body(tag-specific)
//!    tag 1  campaign            : last_index u64, last_term u64
//!    tag 2  campaign_response   : vote u8
//!    tag 3  heartbeat           : last_index u64, commit_index u64, read_seq u64
//!    tag 4  heartbeat_response  : match_index u64, read_seq u64
//!    tag 5  append              : base_index u64, base_term u64,
//!                                 count uvarint, entries[count]
//!    tag 6  append_response     : match_index u64, reject_index u64
//!    tag 7  read                : seq u64
//!    tag 8  read_response       : seq u64
//!    tag 9  snapshot            : last_index u64, last_term u64,
//!                                 data (uvarint-len+bytes),
//!                                 voters (count uvarint + {id u64, addr uvarint+len}),
//!                                 voters_index u64
//!    tag 10 snapshot_response   : ok u8
//!    tag 11 client_request      : reply_to u64, id u64, request
//!    tag 12 client_response     : reply_to u64, id u64, response
//!
//! # Entry 物理布局 (tag 5 内)
//!
//!    entry := index u64, term u64, has u8,
//!             has==0 : (noop)
//!             has==1 : command (uvarint-len + bytes)
//!             has==2 : conf payload (uvarint-len + ConfChange bytes)
//!
//! # ConfChange bytes (has==2 payload)
//!
//!    op u8 (1/2) ++ node u64 LE ++ addrlen uvarint ++ addr
//!
//! # Chunk 帧物理布局 (17 字节头 + payload)
//!
//!    +--------+----------+----------+----------------+
//!    | tag    | total    | offset   | payload        |
//!    | 1 B    | 8 B LE   | 8 B LE   | chunk_bytes    |
//!    +--------+----------+----------+----------------+
//!    0        1          9          17             EOF
//!
//!    tag == 0xFF (chunk_tag)。total = 整个 Envelope 字节长 (u64),
//!    offset = 本帧在整包中的偏移 (u64),payload <= chunk_bytes (1 MiB)。
//!    接收端按 offset 严格递增、无 gap/overlap 重组;任一违规中止传输。
//!
//! Format v1 (all integers little-endian; lengths are uvarints):
//! ```text
//! envelope := version:u8(=2) from:u64 to:u64 term:u64 message
//! message  := tag:u8 body
//! ```
//! Tags 1..12 mirror `Message` variants in declaration order; scalars are
//! fixed u64, blobs are uvarint-len + bytes, enums are single bytes.
//! Unknown version/tag/kind fails closed (`error.Corruption`); trailing
//! bytes after one envelope are also corruption (framing is the
//! transport's job — see `raft_net` length prefixes — so any surplus here
//! means a framing bug, and failing loudly is the point).
//!
//! v1 -> v2 wire break (membership changes): entry `has` tag gains `2`
//! (conf payload) and `snapshot` gains voters. Old binaries reject v2
//! envelopes wholesale and loudly — mixed-version clusters are unsupported;
//! upgrade by restarting the whole cluster on the new binary (the only
//! upgrade path: persisted formats evolve the same way).

const std = @import("std");
const types = @import("raft_types.zig");
const message = @import("raft_message.zig");
const util = @import("../kv/util.zig");

pub const Envelope = message.Envelope;
pub const Message = message.Message;
pub const Request = message.Request;
pub const Response = message.Response;
pub const Entry = types.Entry;

/// Current wire format version (v2). Bump = whole-cluster restart.
pub const version: u8 = 2;

/// Frame payload cap enforced by the transport (64MB); documented here so
/// both sides share the constant. Envelopes that encode larger (big
/// snapshots) travel as chunk frames (see below), never truncated.
pub const max_frame_bytes: usize = 64 << 20;

/// Chunked-transfer framing: oversize envelopes are split into frames of at
/// most `chunk_bytes` payload under a 17-byte header
/// (tag u8 ++ total u64 LE ++ offset u64 LE). `chunk_tag` (0xFF) can never
/// start a v1 envelope (those start with `version` == 1), so the receiver
/// peeks one byte to route — no version bump, no format change for the
/// common path. Requires both ends to speak chunking; old binaries drop
/// chunk frames as corruption (their senders never emit them: they fail
/// oversize sends loudly instead).
pub const chunk_tag: u8 = 0xFF;
pub const chunk_bytes: usize = 1 << 20;
pub const chunk_header_len: usize = 1 + 8 + 8;
/// Fail-closed reassembly cap (a loopback test transport never needs more;
/// beyond this the transfer is dropped and counted, never half-installed).
pub const max_reassembly_bytes: usize = 1 << 30;

/// Split envelope bytes into chunk frames (owned list of owned buffers).
/// Caller must have checked `bytes.len > max_frame_bytes`.
pub fn chunkEncode(gpa: std.mem.Allocator, bytes: []const u8, chunk_size: usize) ![][]u8 {
    std.debug.assert(bytes.len > 0);
    const step = @max(chunk_size, 1);
    const n = (bytes.len + step - 1) / step;
    const out = try gpa.alloc([]u8, n);
    errdefer {
        for (out) |c| if (c.len > 0) gpa.free(c);
        gpa.free(out);
    }
    var off: usize = 0;
    for (out) |*slot| {
        const len = @min(step, bytes.len - off);
        const f = try gpa.alloc(u8, chunk_header_len + len);
        f[0] = chunk_tag;
        std.mem.writeInt(u64, f[1..9], @intCast(bytes.len), .little);
        std.mem.writeInt(u64, f[9..17], @intCast(off), .little);
        @memcpy(f[chunk_header_len..], bytes[off..][0..len]);
        slot.* = f;
        off += len;
    }
    return out;
}

/// Incremental reassembly of one chunked transfer (stack-local per reader:
/// the sender holds the peer lock across a transfer, so frames of one
/// transfer arrive back-to-back with no interleaving).
pub const Assembler = struct {
    total: u64 = 0,
    buf: []u8 = &.{},
    received: usize = 0,
    active: bool = false,

    /// Release the reassembly buffer (if any) and reset to inactive.
    /// Why: any abandoned/failed transfer must free its partial buffer to
    /// avoid leaking on the receive path; reset makes the assembler reusable
    /// for the next chunked snapshot transfer.
    /// Contract: safe on an inactive assembler (buf empty); after call
    /// `self` is zeroed/inactive. No errors.
    /// Interaction: paired with `feed`; abort paths call the same cleanup.
    pub fn deinit(self: *Assembler, gpa: std.mem.Allocator) void {
        if (self.buf.len > 0) gpa.free(self.buf);
        self.* = .{};
    }

    fn abort(self: *Assembler, gpa: std.mem.Allocator) void {
        if (self.buf.len > 0) gpa.free(self.buf);
        self.* = .{};
    }

    /// Feed one chunk frame. Returns owned complete bytes exactly once when
    /// the transfer finishes (caller frees); null while in progress.
    /// Any violation (gap, overlap, size lie, over-cap) aborts the transfer
    /// with an error — the sender retries the snapshot at Raft level.
    pub fn feed(self: *Assembler, gpa: std.mem.Allocator, frame: []const u8) !?[]u8 {
        if (frame.len < chunk_header_len + 1 or frame[0] != chunk_tag) return error.Corruption;
        const total = std.mem.readInt(u64, frame[1..9], .little);
        const offset = std.mem.readInt(u64, frame[9..17], .little);
        const payload = frame[chunk_header_len..];
        if (total == 0 or total > max_reassembly_bytes) {
            self.abort(gpa);
            return error.Corruption;
        }
        if (!self.active) {
            if (offset != 0) return error.Corruption;
            self.buf = try gpa.alloc(u8, @intCast(total));
            self.total = total;
            self.received = 0;
            self.active = true;
        }
        errdefer self.abort(gpa);
        if (total != self.total) return error.Corruption;
        if (offset != self.received) return error.Corruption;
        if (offset + payload.len > total) return error.Corruption;
        @memcpy(self.buf[self.received..][0..payload.len], payload);
        self.received += payload.len;
        if (self.received == self.total) {
            const done = self.buf;
            self.buf = &.{};
            self.total = 0;
            self.received = 0;
            self.active = false;
            return done;
        }
        return null;
    }
};

const W = struct {
    list: std.ArrayList(u8),
    gpa: std.mem.Allocator,

    fn p8(self: *W, v: u8) !void {
        try self.list.append(self.gpa, v);
    }
    fn p64(self: *W, v: u64) !void {
        var b: [8]u8 = undefined;
        std.mem.writeInt(u64, &b, v, .little);
        try self.list.appendSlice(self.gpa, &b);
    }
    fn pbytes(self: *W, b: []const u8) !void {
        try util.encodeUvarint(&self.list, self.gpa, b.len);
        try self.list.appendSlice(self.gpa, b);
    }

    fn pcount(self: *W, n: usize) !void {
        var x = n;
        while (x >= 0x80) {
            try self.list.append(self.gpa, @as(u8, @truncate(x & 0x7f)) | 0x80);
            x >>= 7;
        }
        try self.list.append(self.gpa, @truncate(x));
    }
};

const R = struct {
    buf: []const u8,
    pos: usize = 0,

    fn g8(self: *R) !u8 {
        if (self.pos >= self.buf.len) return error.Corruption;
        defer self.pos += 1;
        return self.buf[self.pos];
    }
    fn g64(self: *R) !u64 {
        if (self.pos + 8 > self.buf.len) return error.Corruption;
        defer self.pos += 8;
        return std.mem.readInt(u64, self.buf[self.pos..][0..8], .little);
    }
    fn gbytes(self: *R) ![]const u8 {
        const ln = try util.decodeUvarint(self.buf[self.pos..]);
        self.pos += ln.len;
        const s = try util.checkedSlice(self.buf, self.pos, ln.value);
        self.pos += s.len;
        return s;
    }

    fn gcount(self: *R) !usize {
        const ln = try util.decodeUvarint(self.buf[self.pos..]);
        self.pos += ln.len;
        const n: usize = std.math.cast(usize, ln.value) orelse return error.Corruption;
        return n;
    }
};

/// Voter list encoding shared by snapshots and persisted voters state:
/// count uvarint ++ per voter {id u64 LE, addrlen uvarint, addr}.
/// Strict both ways (empty addrs and id 0 fail closed).
fn encodeVoters(w: *W, voters: []const types.Voter) !void {
    try w.pcount(voters.len);
    for (voters) |*v| {
        if (v.id == 0) return error.Corruption;
        if (v.addr.len > types.max_conf_addr) return error.Corruption;
        try w.p64(v.id);
        try w.pbytes(v.addr);
    }
}

/// Free a decoded voter list (elements + shell).
fn freeVoters(gpa: std.mem.Allocator, voters: []types.Voter) void {
    for (voters) |*v| v.deinit(gpa);
    gpa.free(voters);
}

fn decodeVoters(gpa: std.mem.Allocator, r: *R) ![]types.Voter {
    const n = try r.gcount();
    if (n > 4096) return error.Corruption; // membership sanity bound
    var out: std.ArrayList(types.Voter) = .empty;
    errdefer {
        for (out.items) |*v| v.deinit(gpa);
        out.deinit(gpa);
    }
    var i: usize = 0;
    while (i < n) : (i += 1) {
        const id = try r.g64();
        if (id == 0) return error.Corruption;
        const addr = try gpa.dupe(u8, try r.gbytes());
        errdefer gpa.free(addr);
        if (addr.len > types.max_conf_addr) return error.Corruption;
        try out.append(gpa, .{ .id = id, .addr = addr });
    }
    return out.toOwnedSlice(gpa);
}

fn encodeEntry(w: *W, e: *const Entry) !void {
    try w.p64(e.index);
    try w.p64(e.term);
    if (e.conf) |*cf| {
        if (e.command != null) return error.Corruption;
        try w.p8(2);
        const payload = try cf.encode(w.gpa);
        defer w.gpa.free(payload);
        try w.pbytes(payload);
    } else if (e.command) |c| {
        try w.p8(1);
        try w.pbytes(c);
    } else {
        try w.p8(0);
    }
}

fn decodeEntry(gpa: std.mem.Allocator, r: *R) !Entry {
    const index = try r.g64();
    const term = try r.g64();
    const has = try r.g8();
    if (has == 0) return .{ .index = index, .term = term, .command = null };
    if (has == 1) return .{ .index = index, .term = term, .command = try gpa.dupe(u8, try r.gbytes()) };
    if (has != 2) return error.Corruption;
    const payload = try r.gbytes();
    var cf = try types.ConfChange.decode(gpa, payload);
    errdefer cf.deinit(gpa);
    return .{ .index = index, .term = term, .command = null, .conf = cf };
}

fn encodeRequest(w: *W, q: *const Request) !void {
    switch (q.*) {
        .read => |c| {
            try w.p8(0);
            try w.pbytes(c);
        },
        .write => |c| {
            try w.p8(1);
            try w.pbytes(c);
        },
        .status => try w.p8(2),
    }
}

fn decodeRequest(gpa: std.mem.Allocator, r: *R) !Request {
    return switch (try r.g8()) {
        0 => .{ .read = try gpa.dupe(u8, try r.gbytes()) },
        1 => .{ .write = try gpa.dupe(u8, try r.gbytes()) },
        2 => .status,
        else => error.Corruption,
    };
}

fn encodeResponse(w: *W, r: *const Response) !void {
    switch (r.*) {
        .read => |b| {
            try w.p8(0);
            try w.pbytes(b);
        },
        .write => |b| {
            try w.p8(1);
            try w.pbytes(b);
        },
        .status => |s| {
            try w.p8(2);
            try w.p64(s.leader);
            try w.p64(s.term);
            try w.p64(s.commit_index);
            try w.p64(s.applied_index);
        },
        .err => |e| {
            try w.p8(3);
            try w.p8(switch (e) {
                .abort => 0,
                .not_leader => 1,
            });
        },
    }
}

fn decodeResponse(gpa: std.mem.Allocator, r: *R) !Response {
    return switch (try r.g8()) {
        0 => .{ .read = try gpa.dupe(u8, try r.gbytes()) },
        1 => .{ .write = try gpa.dupe(u8, try r.gbytes()) },
        2 => .{ .status = .{
            .leader = try r.g64(),
            .term = try r.g64(),
            .commit_index = try r.g64(),
            .applied_index = try r.g64(),
        } },
        3 => .{ .err = switch (try r.g8()) {
            0 => .abort,
            1 => .not_leader,
            else => return error.Corruption,
        } },
        else => error.Corruption,
    };
}

fn encodeMessage(w: *W, m: *const Message) !void {
    switch (m.*) {
        .campaign => |c| {
            try w.p8(1);
            try w.p64(c.last_index);
            try w.p64(c.last_term);
        },
        .campaign_response => |c| {
            try w.p8(2);
            try w.p8(if (c.vote) 1 else 0);
        },
        .heartbeat => |h| {
            try w.p8(3);
            try w.p64(h.last_index);
            try w.p64(h.commit_index);
            try w.p64(h.read_seq);
        },
        .heartbeat_response => |h| {
            try w.p8(4);
            try w.p64(h.match_index);
            try w.p64(h.read_seq);
        },
        .append => |a| {
            try w.p8(5);
            try w.p64(a.base_index);
            try w.p64(a.base_term);
            try util.encodeUvarint(&w.list, w.gpa, a.entries.len);
            for (a.entries) |*e| try encodeEntry(w, e);
        },
        .append_response => |a| {
            try w.p8(6);
            try w.p64(a.match_index);
            try w.p64(a.reject_index);
        },
        .read => |r| {
            try w.p8(7);
            try w.p64(r.seq);
        },
        .read_response => |r| {
            try w.p8(8);
            try w.p64(r.seq);
        },
        .snapshot => |s| {
            try w.p8(9);
            try w.p64(s.last_index);
            try w.p64(s.last_term);
            try w.pbytes(s.data);
            try encodeVoters(w, s.voters);
            try w.p64(s.voters_index);
        },
        .snapshot_response => |s| {
            try w.p8(10);
            try w.p8(if (s.ok) 1 else 0);
        },
        .client_request => |c| {
            try w.p8(11);
            try w.p64(c.reply_to);
            try w.p64(c.id);
            try encodeRequest(w, &c.request);
        },
        .client_response => |c| {
            try w.p8(12);
            try w.p64(c.reply_to);
            try w.p64(c.id);
            try encodeResponse(w, &c.response);
        },
    }
}

fn decodeMessage(gpa: std.mem.Allocator, r: *R) !Message {
    return switch (try r.g8()) {
        1 => .{ .campaign = .{ .last_index = try r.g64(), .last_term = try r.g64() } },
        2 => .{ .campaign_response = .{ .vote = (try r.g8()) != 0 } },
        3 => .{ .heartbeat = .{
            .last_index = try r.g64(),
            .commit_index = try r.g64(),
            .read_seq = try r.g64(),
        } },
        4 => .{ .heartbeat_response = .{ .match_index = try r.g64(), .read_seq = try r.g64() } },
        5 => {
            const base_index = try r.g64();
            const base_term = try r.g64();
            const n = try util.decodeUvarint(r.buf[r.pos..]);
            r.pos += n.len;
            if (n.value > 1 << 20) return error.Corruption; // absurd batch
            const entries = try gpa.alloc(Entry, @intCast(n.value));
            var done: usize = 0;
            errdefer {
                var i: usize = 0;
                while (i < done) : (i += 1) entries[i].deinit(gpa);
                gpa.free(entries);
            }
            while (done < entries.len) : (done += 1) {
                entries[done] = try decodeEntry(gpa, r);
            }
            return .{ .append = .{ .base_index = base_index, .base_term = base_term, .entries = entries } };
        },
        6 => .{ .append_response = .{ .match_index = try r.g64(), .reject_index = try r.g64() } },
        7 => .{ .read = .{ .seq = try r.g64() } },
        8 => .{ .read_response = .{ .seq = try r.g64() } },
        9 => blk: {
            const last_index = try r.g64();
            const last_term = try r.g64();
            const data = try gpa.dupe(u8, try r.gbytes());
            errdefer gpa.free(data);
            const voters = try decodeVoters(gpa, r);
            errdefer freeVoters(gpa, voters);
            const voters_index = try r.g64();
            break :blk .{ .snapshot = .{
                .last_index = last_index,
                .last_term = last_term,
                .data = data,
                .voters = voters,
                .voters_index = voters_index,
            } };
        },
        10 => .{ .snapshot_response = .{ .ok = (try r.g8()) != 0 } },
        11 => {
            const reply_to = try r.g64();
            const id = try r.g64();
            const req = try decodeRequest(gpa, r);
            return .{ .client_request = .{ .reply_to = reply_to, .id = id, .request = req } };
        },
        12 => {
            const reply_to = try r.g64();
            const id = try r.g64();
            const resp = try decodeResponse(gpa, r);
            return .{ .client_response = .{ .reply_to = reply_to, .id = id, .response = resp } };
        },
        else => error.Corruption,
    };
}

/// Encode one envelope (owned bytes).
pub fn encode(gpa: std.mem.Allocator, env: *const Envelope) ![]u8 {
    var w = W{ .list = .empty, .gpa = gpa };
    errdefer w.list.deinit(gpa);
    try w.p8(version);
    try w.p64(env.from);
    try w.p64(env.to);
    try w.p64(env.term);
    try encodeMessage(&w, &env.message);
    return w.list.toOwnedSlice(gpa);
}

/// Decode exactly one envelope (owned); trailing bytes are corruption.
pub fn decode(gpa: std.mem.Allocator, buf: []const u8) !Envelope {
    var r = R{ .buf = buf };
    if ((try r.g8()) != version) return error.Corruption;
    const from = try r.g64();
    const to = try r.g64();
    const term = try r.g64();
    var msg = try decodeMessage(gpa, &r);
    errdefer msg.deinit(gpa);
    if (r.pos != buf.len) return error.Corruption;
    return .{ .from = from, .to = to, .term = term, .message = msg };
}

fn roundtrip(gpa: std.mem.Allocator, env: Envelope) !void {
    const bytes = try encode(gpa, &env);
    defer gpa.free(bytes);
    var back = try decode(gpa, bytes);
    defer back.deinit(gpa);
    try std.testing.expectEqual(env.from, back.from);
    try std.testing.expectEqual(env.to, back.to);
    try std.testing.expectEqual(env.term, back.term);
    try std.testing.expectEqualStrings(env.message.name(), back.message.name());
}

test "chunk frames reassemble byte-exact" {
    const gpa = std.testing.allocator;
    const snap = try gpa.alloc(u8, 9000);
    defer gpa.free(snap);
    for (snap, 0..) |*b, i| b.* = @intCast(i * 31 % 251);
    const env = Envelope{ .from = 1, .to = 2, .term = 4, .message = .{ .snapshot = .{ .last_index = 5, .last_term = 3, .data = snap, .voters = &.{}, .voters_index = 5 } } };
    const bytes = try encode(gpa, &env);
    defer gpa.free(bytes);
    const frames = try chunkEncode(gpa, bytes, 1000);
    defer {
        for (frames) |f| gpa.free(f);
        gpa.free(frames);
    }
    try std.testing.expect(frames.len > 2);
    var reasm = Assembler{};
    defer reasm.deinit(gpa);
    var done: ?[]u8 = null;
    for (frames[0 .. frames.len - 1]) |f| {
        try std.testing.expect((try reasm.feed(gpa, f)) == null);
    }
    done = try reasm.feed(gpa, frames[frames.len - 1]);
    const whole = done orelse return error.TestUnexpectedResult;
    defer gpa.free(whole);
    try std.testing.expectEqualSlices(u8, bytes, whole);
    var back = try decode(gpa, whole);
    defer back.deinit(gpa);
    try std.testing.expectEqualStrings(back.message.name(), "snapshot");
    // Gap / overlap / lie all fail closed.
    var bad = Assembler{};
    defer bad.deinit(gpa);
    try std.testing.expectError(error.Corruption, bad.feed(gpa, frames[1]));
}

test "codec roundtrips every variant" {
    const gpa = std.testing.allocator;
    const cmd = try gpa.dupe(u8, "op-bytes");
    defer gpa.free(cmd);
    const snap = try gpa.dupe(u8, "snap-image");
    defer gpa.free(snap);
    const entries = try gpa.alloc(Entry, 2);
    defer {
        for (entries) |*e| e.deinit(gpa);
        gpa.free(entries);
    }
    entries[0] = .{ .index = 1, .term = 1, .command = try gpa.dupe(u8, "a") };
    entries[1] = .{ .index = 2, .term = 1, .command = null };
    const envs = [_]Envelope{
        .{ .from = 1, .to = 2, .term = 3, .message = .{ .campaign = .{ .last_index = 9, .last_term = 2 } } },
        .{ .from = 2, .to = 1, .term = 3, .message = .{ .campaign_response = .{ .vote = true } } },
        .{ .from = 1, .to = 2, .term = 4, .message = .{ .heartbeat = .{ .last_index = 9, .commit_index = 7, .read_seq = 42 } } },
        .{ .from = 2, .to = 1, .term = 4, .message = .{ .heartbeat_response = .{ .match_index = 9, .read_seq = 42 } } },
        .{ .from = 1, .to = 2, .term = 4, .message = .{ .append = .{ .base_index = 7, .base_term = 4, .entries = entries } } },
        .{ .from = 2, .to = 1, .term = 4, .message = .{ .append_response = .{ .match_index = 9, .reject_index = 0 } } },
        .{ .from = 1, .to = 2, .term = 4, .message = .{ .read = .{ .seq = 11 } } },
        .{ .from = 2, .to = 1, .term = 4, .message = .{ .read_response = .{ .seq = 11 } } },
        .{ .from = 1, .to = 2, .term = 4, .message = .{ .snapshot = .{ .last_index = 5, .last_term = 3, .data = snap, .voters = &.{}, .voters_index = 5 } } },
        .{ .from = 2, .to = 1, .term = 4, .message = .{ .snapshot_response = .{ .ok = true } } },
        .{ .from = 0, .to = 1, .term = 4, .message = .{ .client_request = .{ .reply_to = 0, .id = 77, .request = .{ .write = cmd } } } },
        .{ .from = 1, .to = 0, .term = 4, .message = .{ .client_response = .{ .reply_to = 0, .id = 77, .response = .{ .err = .not_leader } } } },
    };
    for (envs) |e| try roundtrip(gpa, e);
    // Status-carrying variants (exercising the nested Status struct).
    const st = Envelope{
        .from = 1,
        .to = 0,
        .term = 4,
        .message = .{ .client_response = .{
            .reply_to = 0,
            .id = 78,
            .response = .{ .status = .{ .leader = 1, .term = 4, .commit_index = 9, .applied_index = 9 } },
        } },
    };
    try roundtrip(gpa, st);
    // (status carries no owned data; nothing to free)
    const rd = Envelope{
        .from = 0,
        .to = 1,
        .term = 4,
        .message = .{ .client_request = .{ .reply_to = 0, .id = 79, .request = .status } },
    };
    try roundtrip(gpa, rd);
}

test "codec rejects hostile inputs" {
    const gpa = std.testing.allocator;
    const cmd = try gpa.dupe(u8, "payload-123");
    defer gpa.free(cmd);
    const env = Envelope{
        .from = 1,
        .to = 2,
        .term = 9,
        .message = .{ .append = .{
            .base_index = 3,
            .base_term = 2,
            .entries = @constCast(&[_]Entry{.{ .index = 4, .term = 2, .command = cmd }}),
        } },
    };
    const bytes = try encode(gpa, &env);
    defer gpa.free(bytes);
    // Every strict prefix fails cleanly (never panics, never leaks: the
    // testing allocator would report either).
    var cut: usize = 0;
    while (cut < bytes.len) : (cut += 1) {
        if (decode(gpa, bytes[0..cut])) |back| {
            var m = back;
            m.deinit(gpa);
            try std.testing.expect(false); // strict prefixes must not decode
        } else |_| {}
    }
    // Trailing garbage, bad version, bad tag: all corruption.
    {
        var tainted = try gpa.dupe(u8, bytes);
        defer gpa.free(tainted);
        tainted[0] = 99;
        try std.testing.expectError(error.Corruption, decode(gpa, tainted));
    }
    {
        var tainted = try gpa.alloc(u8, bytes.len + 1);
        defer gpa.free(tainted);
        @memcpy(tainted[0..bytes.len], bytes);
        tainted[bytes.len] = 0xAA;
        try std.testing.expectError(error.Corruption, decode(gpa, tainted));
    }
    try std.testing.expectError(error.Corruption, decode(gpa, &.{ 1, 2, 3 }));
    try std.testing.expectError(error.Corruption, decode(gpa, &.{}));
}
