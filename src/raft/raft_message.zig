//! Raft wire 协议（toydb `raft/message.rs` 对应物）。
//! 比喻：Message 是节点之间递送的“信封”——Envelope 是信封,Message 是信纸,
//! 节点只认信封上的 from/to/term,信纸内容由各 handler 解读。
//!
//! # 为什么消息是内存移动而非 TCP 序列化
//!
//! 本端口面向确定性仿真:所有节点在同一进程,消息以所有权转移方式
//! 递送,从不走网络。这样 crash/replay 可以按消息顺序回放,故障注入
//! 也只需丢弃消息而非模拟丢包。真正的 TCP 序列化在 `raft_codec.zig`
//! 单独实现,与内存消息同构 (Envelope <-> bytes 双向无损),仿真通过
//! 后再切到网络层。
//!
//! # 为什么 reply_to 要被转发者改写
//!
//! 客户端请求可能被非 leader 转发:转发者把 reply_to 改成自己并记录
//! 请求,保证响应“直线返回、恰好完成一次”;未跟踪的响应被丢弃
//! (发起者永远有 abort/retry 路径)。这避免了“响应绕回原始客户端”
//! 时的多跳路由与重复完成。
//!
//! # 为什么额外加 snapshot/snapshot_response
//!
//! toydb 无日志压缩;本端口为长寿命集群加入快照,避免日志无限增长。
//! 快照消息把“缺失的压缩前缀”一次性推给落后 follower,并顺带携带
//! 成员表 (voters + voters_index),否则重加入节点会永远保留旧配置。
//!
//! # 明确不做
//!
//! * 不做消息加密/鉴权:仿真环境可信;生产层 (TLS) 在传输层处理。
//! * 不做消息去重:Raft 用 term+index 幂等,重复消息 harmless。
//! * Envelope 不携带 CRC:内存移动无损坏;TCP 路径由 `raft_codec` +
//!   传输层 framing 负责完整性。
//!
//! # 不变量
//!
//! * Envelope 的 payloads 全部 owned:接收方处理后必须 `deinit`,否则泄漏
//!   (testing allocator 会报)。
//! * `reply_to == 0` 表示本地测试客户端,永不是真实节点。
//! * 快照消息的 voters/voters_index 只在“比接收方更新”时被采用
//!   (见 Node 安装路径),避免 adopted 旧配置。
//!
//! # Envelope 物理布局 (内存)
//!
//! Envelope { 从：u64，到：u64，term：u64，message：Message }
//!    Message 是带 tag 的联合体 (tag 1..12 对应变体声明顺序);
//!    具体字节布局见 `raft_codec.zig` (wire v2)。

const std = @import("std");
const types = @import("raft_types.zig");

pub const NodeID = types.NodeID;
pub const Term = types.Term;
pub const Index = types.Index;
pub const ReadSequence = types.ReadSequence;
pub const RequestID = types.RequestID;
pub const Entry = types.Entry;

/// 在节点间路由消息的 Envelope。发送方把所有权转移给
/// 传输层；接收方拥有并在处理后必须 `deinit`。
pub const Envelope = struct {
    /// 发送方节点 id。
    from: NodeID,
    /// 接收方节点 id。
    to: NodeID,
    /// 发送方的当前任期（用于 stale-reply 检测）。
    term: Term,
    /// owned 载荷；接收方处理后必须 `deinit`。
    message: Message,

    /// 释放 owned 消息载荷并 poison self。
    pub fn deinit(self: *Envelope, allocator: std.mem.Allocator) void {
        self.message.deinit(allocator);
        self.* = undefined;
    }
};

/// 客户端请求类型（toydb `Request`）。
pub const Request = union(enum) {
    read: []u8, // 拥有的读取命令，仅leader，从不复制
    write: []u8, // 拥有的写入命令，复制然后应用到任何地方
    status: void,

    /// 释放 owned command 字节并 poison self。
    pub fn deinit(self: *Request, allocator: std.mem.Allocator) void {
        switch (self.*) {
            .read => |c| allocator.free(c),
            .write => |c| allocator.free(c),
            .status => {},
        }
        self.* = undefined;
    }

    /// 深拷贝（owned command 字节）。
    pub fn clone(self: *const Request, allocator: std.mem.Allocator) !Request {
        return switch (self.*) {
            .read => |c| .{ .read = try allocator.dupe(u8, c) },
            .write => |c| .{ .write = try allocator.dupe(u8, c) },
            .status => .status,
        };
    }
};

/// 为 `Request.status` 提供的 leader 状态快照。
pub const Status = struct {
    /// 当前 leader id（无则为 0）。
    leader: NodeID,
    /// leader 的任期。
    term: Term,
    /// 最高已提交 index。
    commit_index: Index,
    /// 最高已应用 index（状态机进度）。
    applied_index: Index,
};

/// 客户端可见的失败（toydb 通过 `Err(Abort)` 等暴露）。
pub const ClientError = enum {
    /// 飞行途中 leadership/term 变更；客户端必须重试。
    abort,
    /// 提交到非 leader 且没有已知 leader 可转发。
    not_leader,
};

/// 客户端响应类型（toydb `Response`，加上错误）。
pub const Response = union(enum) {
    read: []u8, // 拥有的读取结果
    write: []u8, // 拥有apply 结果
    status: Status,
    err: ClientError,

    /// 释放 owned read/write 字节并 poison self。
    pub fn deinit(self: *Response, allocator: std.mem.Allocator) void {
        switch (self.*) {
            .read => |c| allocator.free(c),
            .write => |c| allocator.free(c),
            .status, .err => {},
        }
        self.* = undefined;
    }

    /// 深拷贝（用于 dedup 缓存，拥有自己的响应拷贝）。
    /// 深拷贝（owned read/write 字节）。
    pub fn clone(self: *const Response, allocator: std.mem.Allocator) !Response {
        return switch (self.*) {
            .read => |c| .{ .read = try allocator.dupe(u8, c) },
            .write => |c| .{ .write = try allocator.dupe(u8, c) },
            .status => |s| .{ .status = s },
            .err => |e| .{ .err = e },
        };
    }
};

/// 完成的客户端请求路由回 `reply_to`。
pub const ClientResponse = struct {
    id: RequestID,
    response: Response,

    /// 释放 owned response 并 poison self。
    pub fn deinit(self: *ClientResponse, allocator: std.mem.Allocator) void {
        self.response.deinit(allocator);
        self.* = undefined;
    }
};

/// Raft 节点间交换的消息。载荷 owned；见 `deinit`。
pub const Message = union(enum) {
    /// candidate 征求投票；仅当其日志至少与 voter 一样新时才授予（toydb `Campaign`）。
    campaign: struct {
        last_index: Index,
        last_term: Term,
    },
    /// 投票授予（仅 follower；candidate/leader 总是拒绝）。
    campaign_response: struct {
        vote: bool,
    },
    /// leader 心跳：存活 + commit 推进 + 读 quorum。
    /// `last_index` 暗示 leader 的任期（选举获胜时的 noop 条目）。
    heartbeat: struct {
        last_index: Index,
        commit_index: Index,
        read_seq: ReadSequence,
    },
    /// follower 心跳回复；非零 `match_index` 证明日志匹配。
    heartbeat_response: struct {
        match_index: Index,
        read_seq: ReadSequence,
    },
    /// `base_index`/`base_term` 之后的日志复制（空 = 探测）。
    append: struct {
        base_index: Index,
        base_term: Term,
        entries: []Entry, // 拥有的
    },
    /// Append 结果：非零 `match_index` 表示接受，非零
    /// `reject_index` 要求 leader 更早重试。
    append_response: struct {
        match_index: Index,
        reject_index: Index,
    },
    /// 线性化读取的 read-index 探测。
    read: struct {
        seq: ReadSequence,
    },
    /// read-index 确认。
    read_response: struct {
        seq: ReadSequence,
    },
    /// 为缺失压缩前缀的 follower 安装快照。`voters`
    /// + `voters_index` 携带 `last_index` 时的成员表：follower
    /// 安装此快照时，仅当比自身更新才采用它们（见
    /// Node 安装路径）——否则重加入节点会永远保留陈旧配置
    /// （其 conf 条目已被压缩掉）并 campaign/vote
    /// 导致永久 churn。
    snapshot: struct {
        last_index: Index,
        last_term: Term,
        data: []u8, // 拥有不透明状态字节
        voters: []types.Voter, // 拥有voter列表（地址拥有）
        voters_index: Index, // log index 产生 `voters`（0 = 初始值）
    },
    /// 快照安装结果。
    snapshot_response: struct {
        ok: bool,
    },
    /// 客户端请求（harness 以 `reply_to == 0` 发出，或转发）。
    client_request: struct {
        reply_to: NodeID,
        id: RequestID,
        request: Request,
    },
    /// 客户端响应路由向 `reply_to`。
    client_response: struct {
        reply_to: NodeID,
        id: RequestID,
        response: Response,
    },

    /// 释放当前消息变体的所有 owned 载荷并 poison
    /// 自己。
    /// 原因：`Envelope` 载荷由接收方拥有；deinit 是
    /// 唯一的释放路径，必须按变体分发（append 条目、
    /// 快照 data/voters、客户端 request/response）以避免泄漏
    /// owned slices。无载荷的变体 harmless。
    /// 契约：调用后 `self` 为 undefined；不得调用两次。
    /// 交互：由 `Envelope.deinit` 与 `raft_net` 中的传输丢弃
    /// 路径调用；绝不触碰节点状态机。
    pub fn deinit(self: *Message, allocator: std.mem.Allocator) void {
        switch (self.*) {
            .append => |*a| {
                for (a.entries) |*e| e.deinit(allocator);
                allocator.free(a.entries);
            },
            .snapshot => |*s| {
                allocator.free(s.data);
                for (s.voters) |*v| v.deinit(allocator);
                allocator.free(s.voters);
            },
            .client_request => |*c| c.request.deinit(allocator),
            .client_response => |*c| c.response.deinit(allocator),
            .campaign, .campaign_response, .heartbeat, .heartbeat_response, .read, .read_response, .append_response, .snapshot_response => {},
        }
        self.* = undefined;
    }

    /// 消息变体名称，用于日志/调试。
    pub fn name(self: *const Message) []const u8 {
        return switch (self.*) {
            .campaign => "campaign",
            .campaign_response => "campaign_response",
            .heartbeat => "heartbeat",
            .heartbeat_response => "heartbeat_response",
            .append => "append",
            .append_response => "append_response",
            .read => "read",
            .read_response => "read_response",
            .snapshot => "snapshot",
            .snapshot_response => "snapshot_response",
            .client_request => "client_request",
            .client_response => "client_response",
        };
    }
};

test "envelope deinit frees payloads" {
    const gpa = std.testing.allocator;
    var entries = try gpa.alloc(Entry, 1);
    entries[0] = .{ .index = 1, .term = 1, .command = try gpa.dupe(u8, "cmd") };
    var env = Envelope{
        .from = 1,
        .to = 2,
        .term = 3,
        .message = .{ .append = .{ .base_index = 0, .base_term = 0, .entries = entries } },
    };
    try std.testing.expectEqualStrings("append", env.message.name());
    env.deinit(gpa);
}

test "request/response clone" {
    const gpa = std.testing.allocator;
    var req = Request{ .write = try gpa.dupe(u8, "op") };
    defer req.deinit(gpa);
    var dup = try req.clone(gpa);
    defer dup.deinit(gpa);
    try std.testing.expectEqualStrings("op", dup.write);
    var resp = ClientResponse{ .id = 9, .response = .{ .err = .abort } };
    defer resp.deinit(gpa);
    try std.testing.expect(resp.response == .err);
}
