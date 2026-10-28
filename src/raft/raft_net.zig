//! Raft 的 TCP 传输：静态上的长度前缀 `Envelope` 帧
//! 对等网格。镜像确定性模拟器的交付合同，结束
//! 真正的环回套接字：每个envelope至多一次，可容忍丢失（Raft
//! 超时+重试已经假设网络不可靠），成帧
//! 腐败使连接失败，而不是进程失败。
//!
//! 连接模型（无需握手）：id 拨号越低，越高
//! id 接受；竞赛在每个对等体一个互斥体下解决最后写入者的胜利。
//! 每个直播 1 个侦听器线程 + 1 个拨号器线程 + 1 个读取器线程
//! 每个node 的连接。 Raft `Node` 本身只被触及
//! 驱动程序线程 (`pump`)：套接字与互斥锁收件箱队列通信，从不与
//! 直接node——通过构造而不是通过审计来实现线程安全。
//!
//! 超出范围 v1（已记录，未隐藏）：TLS，动态成员资格。
//! 发送反压 IS 处理：泵编码 + 排队（每个对等点有界）
//! 队列，丢弃最旧的 + 计数器），每个对等发送者线程将消耗到
//! 套接字 - 慢速对等点仅停止其自身，而不会停止泵或其他对等点。
//!
//! #为什么需要真实TCP传输层
//!
//! 模拟器再确定也不能覆盖真实socket的半开连接、线程调度、帧边界与
//! 丢包；NetNode把Node捕获环回TCP，同时严格遵守"Node
//! 只在驱动程序线程被冲突的纪律，真正让网络下的活跃性/安全性可测。
//! 传输层只搬运字节：它从不替换Node做决定，帧损坏只断连、不崩溃进程，
//! 因为Raft已把网络视为不可靠并自带超时重试。
//!
//! # 比喻
//!
//! 像一个"外交邮局"：每个节点有自己的邮差线程收发信，但真正读信并
//! 决定回信的只有馆长（泵）；邮差永远不替馆长做，决定只把信葫芦
//! 收件箱。这样线程安全靠构造保证，而不是靠事后审计。
//!
//! # 明确不做
//!
//! - 不做TLS/认证/加密（v1超出范围，文档化节点）隐藏。
//! - 不做动态成员变更的网络引导：地址来自conf条目，NetNode需
//! 外部`addPeer`/`syncMembership`。
//! - 不保证消息顺序或不丢：Raft自愈；帧损坏直接断连。
//! - 不在socket线程里调用Node方法（inbox是唯一线程安全入口）。
//! - 不做0拷贝/零优化分配：正确性与差异性优先。
//!
//! # 不变量
//!
//! - Node 只在`pump()` 上下文被访问；`Inbox.push` 是线程安全的唯一
//!   入口。
//! - 每个 Peer 最多一个拨号套接字 + 一个发送线程；已接受
//! socket无状态、不入peers表（最多两个TCP/节点对）。
//! - 帧长度 u32 LE，范围`1..max_frame_bytes`；0 或超限 => Corruption
//!   => 断连。
//! - `running`原子标志是所有线程的退出条件；`stop()`先停止发送者重新
//! 关socket，避免writer竞争扫。
//! - client port协议与peer协议占用帧长度，同样受
//! `max_frame_bytes`约束。
//! - `peers_mu` 只保护peer映射结构；peer内容各有自己的互斥体。
//!
//! # 布局 (ASCII)
//!
//! 对等帧（TCP 流上）：
//!    +-------------+---------------------------+
//! |伦 u32 LE |有效负载（编解码器Envelope）|
//!    +-------------+---------------------------+
//! 1 <= len <= max_frame_bytes；payload 由raft_codec 编解码。
//!
//! 客户端请求帧（通过对等成帧包装）：
//! 标签(1)=0xC1 | ID u64LE |种类(1) |伦u32LE |身体
//! 种类：0=读，1=写，2=状态
//!
//! 客户端响应帧：
//! 标签(1)=0xC2 | ID u64LE |结果(1) |伦u32LE |身体
//! 结果：0=ok，1=err（主体=1字节ClientError）
//!
//! NetNode (内存状态)
//!    +------------------+----------------------------------+
//! | id/分配器/io |端口，client_port |
//! | node/商店/db |目录名（拥有）|
//! |配置 |对等点：HashMap<NodeID，*对等点> |
//! | peers_mu | synced_voters（版本）|
//! |收件箱 |线程安全到达队列|
//! |跑步|监听器/拨号器/线程|
//! | client_inbox | client_waiters / client_mu |
//! |康恩斯/读者 |接受套接字生命周期 |
//!    +------------------+----------------------------------+

const std = @import("std");
const types = @import("raft_types.zig");
const message = @import("raft_message.zig");
const node_mod = @import("raft_node.zig");
const store_mod = @import("raft_store.zig");
const persist = @import("raft_persist.zig");
const kv_mod = @import("../kv/kv.zig");
const db_mod = @import("../kv/db.zig");
const util = @import("../kv/util.zig");
const codec = @import("raft_codec.zig");
const cluster_mod = @import("raft_cluster.zig");

pub const NodeID = types.NodeID;
pub const Index = types.Index;
pub const Node = node_mod.Node;
pub const Config = node_mod.Config;

const Io = std.Io;
const Net = Io.net;

/// 与编解码器共享的帧上限（过大=发送方错误，大声失败）。
pub const max_frame_bytes: usize = codec.max_frame_bytes;

/// 以毫秒为单位的挂钟（截止日期和拨号回退）。
fn nowMs(io: Io) i64 {
    const ns = Io.Clock.awake.now(io).nanoseconds;
    return @intCast(@divTrunc(ns, std.time.ns_per_ms));
}

/// 合作睡眠（仅测试起搏，绝不在热路径上）。
fn sleepMs(io: Io, ms: u64) void {
    const dur = Io.Clock.Duration{
        .raw = .{ .nanoseconds = @as(i96, @intCast(ms)) * std.time.ns_per_ms },
        .clock = .awake,
    };
    dur.sleep(io) catch {};
}

/// 固定环回底座；每个测试都会添加自己的偏移量，因此并行运行并且
/// TIME_WAIT 剩余部分永远不会碰撞（加上SO_REUSEADDR）。
pub const test_port_base: u16 = 24800;

/// 拨号退避计划（纯粹的、经过单元测试的）：从 100 毫秒开始呈指数增长，
/// 上限为5秒。抖动由调用者应用（请参阅dialLoop）：没有它
/// 整个网格重新启动将按步调重试并进行雷鸣般的集群
/// 听众。固定 200 毫秒是旧行为 — 环回良好，敌对
/// 其他地方（针对下降的对等体的热旋转，同步风暴）。
pub const dial_base_ms: u64 = 100;
pub const dial_cap_ms: u64 = 5000;

/// 拨号重试的指数退避 (ms)，固定为`dial_cap_ms`。
/// 原因：不能对出现故障的对等点进行打击（CPU 风暴 / log 垃圾邮件）；生长
/// 然后封顶可以在限制成本的同时保持快速恢复。纯粹如此
/// 分发无需套接字即可测试。
/// 合约：`fails`的纯函数；永远不会失败或分配。 `fails`
/// 高于 6 在上限处饱和。
/// 交互：由`dialSleepMs` 和`NetNode` 中的拨号器循环消耗。
pub fn dialBackoffMs(fails: u32) u64 {
    const shift: u6 = @intCast(@min(fails, 6));
    return @min(dial_cap_ms, dial_base_ms << shift);
}

/// 一次失败计数的全抖动睡眠：统一为 [0，退避]。
/// `rand` 是调用者提供的（dialLoop 的异或移位）；将其传递到保留中
/// 这个纯粹且分布可测试。
pub fn dialSleepMs(fails: u32, rand: u64) u64 {
    const cap = dialBackoffMs(fails);
    return rand % (cap + 1);
}

/// 一条网状边缘（我们与对等方的拨号连接）。恰好一个互斥锁
/// 保护插座；拨号器是唯一的创建者。接受的连接
/// 仅接收且从不存储（它们的读取器线程直接推动
/// 到收件箱并与插座一起死亡） - 所以不存在更换竞赛
/// 并且没有握手：每对最多有两个 TCP 连接，每侧
/// 自行发送拨打的电话。
const Peer = struct {
    id: NodeID,
    addr: Net.IpAddress,
    mu: std.atomic.Mutex = .unlocked,
    stream: ?Net.Stream = null,
    /// 连续拨号失败（饱和）；成功后重置。驱动器
    /// 上面的退避时间表。
    dial_fails: u32 = 0,
    next_dial_ms: i64 = 0, // 0 = 立即拨号（第一次尝试，无需等待）
    /// 由该对等方的发送者线程清空的出站队列（见下文）。
    /// 让泵保持无阻塞：慢速对等点仅停止自己的泵
    /// 发送者，从不向其他人发送心跳。
    queue: SendQueue = .{},
    sender_thread: ?std.Thread = null,
    sent: u64 = 0,
    dropped: u64 = 0,
};

/// 有界的每对等发送队列：泵编码 + 排队（快速，无 I/O
/// 在任何锁定下），专用的发送者线程将数据消耗到套接字。
///
/// 语义：FIFO（块运行保持连续，就像旧的一样）
/// 保持锁定批量发送）；满（按 OR 字节计数，始终保持 >= 1）
/// 首先删除 OLDEST 并报告有多少个 — 安全，因为每个 message
/// 这里的类在Raft级别重试（追加/心跳重新生成；
/// 客户端回答乘坐客户端超时+重复数据删除）。封闭队列自由输入
/// 并报告其掉落，因此泵停止后不会泄漏。
const SendQueue = struct {
    mu: std.atomic.Mutex = .unlocked,
    wake: std.Io.Semaphore = .{},
    items: std.ArrayList([]u8) = .empty, // 拥有的编码信封
    bytes: usize = 0,
    closed: bool = false,
    max_items: usize = 1024,
    max_bytes: usize = 64 << 20,

    fn init(max_items: usize, max_bytes: usize) SendQueue {
        return .{ .max_items = max_items, .max_bytes = max_bytes };
    }

    /// 将拥有的字节入队； ALWAYS 消耗它们（在关闭/OOM 时释放）。
    /// 返回为腾出空间而丢弃的旧项目的数量。
    fn push(self: *SendQueue, gpa: std.mem.Allocator, io: Io, bytes: []u8) usize {
        var dropped: usize = 0;
        while (!self.mu.tryLock()) std.atomic.spinLoopHint();
        defer self.mu.unlock();
        if (self.closed) {
            gpa.free(bytes);
            return 1;
        }
        self.items.append(gpa, bytes) catch {
            // OOM 排队：释放输入（所有权总是转移）
            // 并把它算作掉落，就像任何其他损失一样。
            gpa.free(bytes);
            return 1;
        };
        self.bytes += bytes.len;
        // 超过任何一个上限时都会抛弃最旧的，总是保留新来的：
        // 最新的heartbeat/append 会取代掉下来的内容。
        while ((self.items.items.len > self.max_items or self.bytes > self.max_bytes) and self.items.items.len > 1) {
            const old = self.items.orderedRemove(0);
            self.bytes -= old.len;
            gpa.free(old);
            dropped += 1;
        }
        self.wake.post(io);
        return dropped;
    }

    /// 阻塞 pop；null 当且仅当已关闭 AND 已耗尽（发送者退出）。锁定：
    /// 在等待过程中从不持有`mu`（仅唤醒信号量，不会错过
    /// 唤醒：每次转换时每次推送和关闭都会发布一次）。
    fn pop(self: *SendQueue, gpa: std.mem.Allocator, io: Io) ?[]u8 {
        _ = gpa;
        while (true) {
            self.wake.waitUncancelable(io);
            while (!self.mu.tryLock()) std.atomic.spinLoopHint();
            if (self.items.items.len > 0) {
                const out = self.items.orderedRemove(0);
                self.bytes -= out.len;
                self.mu.unlock();
                return out;
            }
            const done = self.closed;
            self.mu.unlock();
            if (done) return null;
            // 虚假唤醒（在没有物品的情况下丢弃消耗的许可证 - 请参阅
            // Push)：循环返回等待。不可能错过唤醒：
            // 空只能通过推送（发布）变成非空。
        }
    }

    /// 幂等：唤醒所有服务员；服务员沥干然后退出。
    fn close(self: *SendQueue, io: Io) void {
        while (!self.mu.tryLock()) std.atomic.spinLoopHint();
        self.closed = true;
        self.mu.unlock();
        self.wake.post(io);
    }

    /// 释放仍在排队的所有内容（停止/关闭路径；幂等）。
    fn drain(self: *SendQueue, gpa: std.mem.Allocator) void {
        while (!self.mu.tryLock()) std.atomic.spinLoopHint();
        defer self.mu.unlock();
        for (self.items.items) |b| gpa.free(b);
        self.items.clearRetainingCapacity();
        self.bytes = 0;
    }

    fn deinit(self: *SendQueue, gpa: std.mem.Allocator) void {
        std.debug.assert(self.items.items.len == 0);
        self.items.deinit(gpa);
    }
};

/// 解码到达等待驱动程序线程。
const Inbox = struct {
    mu: std.atomic.Mutex = .unlocked,
    list: std.ArrayList(message.Envelope) = .empty,

    /// 将拥有的 envelope 线程安全地排队到到达队列中。
    /// 为什么：套接字读取器线程永远不会接触`Node`；推是唯一的
    /// 跨线程入口点，将所有权转移到互斥锁保护中
    /// 列表。在 OOM 上，envelope 被丢弃（Raft 容忍丢失）
    /// 展开读者的中框。
    /// 合约：`env`在成功或OOM掉落时消耗；来电者必须
    /// 之后不要使用它。读者可以安全地同时调用。
    /// 互动：`Node.pump`通过`drain`引流；仅收件箱触及
    /// 互斥体，保持Node单线程。
    pub fn push(self: *Inbox, gpa: std.mem.Allocator, env: message.Envelope) void {
        while (!self.mu.tryLock()) std.atomic.spinLoopHint();
        defer self.mu.unlock();
        self.list.append(gpa, env) catch {
            // OOM 在接收路径上：删除envelope（Raft-宽容
            // 损失）而不是在帧中展开读取器线程。
            var m = env;
            m.deinit(gpa);
        };
    }

    /// 以原子方式将所有排队的信封从收件箱中取出。
    /// 为什么：驱动程序线程（`pump`）需要一个稳定的、无锁的snapshot
    /// 处理；在互斥体下排空可以让读者在没有
    /// 阻止 node 工作。
    /// 合约：返回之前的列表（可能为空）；收件箱是
    /// 留空。调用者拥有并且必须取消初始化返回的列表/条目。
    /// 交互：与`push`相对应；仅在驱动程序线程上调用。
    pub fn drain(self: *Inbox) std.ArrayList(message.Envelope) {
        while (!self.mu.tryLock()) std.atomic.spinLoopHint();
        defer self.mu.unlock();
        const out = self.list;
        self.list = .empty;
        return out;
    }
};

/// 从流中读取一个精确的帧（u32 LE 长度 + 有效负载）。
/// 短读取循环（在流上合法）；超大关闭失败。
fn readFrame(gpa: std.mem.Allocator, io: Io, stream: *const Net.Stream) ![]u8 {
    var rbuf: [8192]u8 = undefined;
    var r = stream.reader(io, &rbuf);
    var lb: [4]u8 = undefined;
    try r.interface.readSliceAll(&lb);
    const len = std.mem.readInt(u32, &lb, .little);
    if (len == 0 or len > max_frame_bytes) return error.Corruption;
    const out = try gpa.alloc(u8, len);
    errdefer gpa.free(out);
    try r.interface.readSliceAll(out);
    return out;
}

/// 写入一帧（尽力而为；任何错误都会丢弃message）。
fn writeFrame(io: Io, stream: *const Net.Stream, payload: []const u8) !void {
    if (payload.len == 0 or payload.len > max_frame_bytes) return error.Corruption;
    var wbuf: [8192]u8 = undefined;
    var w = stream.writer(io, &wbuf);
    var lb: [4]u8 = undefined;
    std.mem.writeInt(u32, &lb, @intCast(payload.len), .little);
    try w.interface.writeAll(&lb);
    try w.interface.writeAll(payload);
    try w.interface.flush();
}

// -- 客户端端口协议------------------------------------------------
//
// 客户端是 NOT 和 Raft node：它使用一个小型专用帧协议
// node 的客户端端口（绝不是对等端口），并且可以连接到 ANY node
// （关注者通过Raft转发，就像处理中的请求一样）。
//
// 请求：标签(1)=0xC1 | ID u64LE |种类(1) |伦u32LE |身体
// 响应：标签（1）=0xC2 | ID u64LE |结果(1) |伦u32LE |身体
//
// 种类：0=读，1=写，2=状态
// 结果：0=ok（主体=状态机字节/index/状态），1=err
// （主体 = 1 字节ClientError 代码）
//
// 帧重用对等帧（通过 readFrame/writeFrame 的 u32 长度前缀）
// 所以max_frame_bytes 也限制了它们。一个请求只会得到一个响应；
// 处理程序超时应答中止，以便客户端可以重试 SAME id —
// 然后 dedup 最多重试一次（请参阅Node.dedupBegin）。
const client_req_tag: u8 = 0xC1;
const client_resp_tag: u8 = 0xC2;
const client_header_len: usize = 1 + 8 + 1 + 4;

const ClientKind = enum(u8) { read = 0, write = 1, status = 2, _ };

const ErrCode = enum(u8) {
    abort = 1,
    not_leader = 2,
    invalid = 3, // 请求格式错误/不受支持

    fn from(e: message.ClientError) ErrCode {
        return switch (e) {
            .abort => .abort,
            .not_leader => .not_leader,
        };
    }
};

const ClientRequestFrame = struct {
    id: u64,
    kind: u8,
    body: []const u8, // 借用框架
};

fn parseClientRequest(frame: []const u8) ?ClientRequestFrame {
    if (frame.len < client_header_len) return null;
    if (frame[0] != client_req_tag) return null;
    const id = std.mem.readInt(u64, frame[1..9], .little);
    const kind = frame[9];
    if (kind > @intFromEnum(ClientKind.status)) return null;
    const len = std.mem.readInt(u32, frame[10..14], .little);
    if (len != frame.len - client_header_len) return null;
    return .{ .id = id, .kind = kind, .body = frame[client_header_len..] };
}

/// 构建一个拥有的响应框架。
fn clientResponseFrame(gpa: std.mem.Allocator, id: u64, result: u8, body: []const u8) ![]u8 {
    if (body.len > codec.max_frame_bytes - client_header_len) return error.Corruption;
    const out = try gpa.alloc(u8, client_header_len + body.len);
    errdefer gpa.free(out);
    out[0] = client_resp_tag;
    std.mem.writeInt(u64, out[1..9], id, .little);
    out[9] = result;
    std.mem.writeInt(u32, out[10..14], @intCast(body.len), .little);
    @memcpy(out[client_header_len..], body);
    return out;
}

/// 连接的客户端的响应槽，由其处理程序线程拥有堆栈
/// 并发表于泵的`client_waiters`。 `frame` 所有权变动
/// 一旦设置了 `has`（泵将两者写入 `client_mu` 下），就将其发送给处理程序。
const ClientSlot = struct {
    req_id: u64,
    has: bool = false,
    frame: []u8 = &.{},
};

const PendingClient = struct {
    id: u64,
    kind: u8,
    body: []u8, // 拥有直到泵将其移动到请求中
};

/// 一个 Raft node 连接到真实的 TCP：监听器/拨号器/发送器线程，
/// 客户端端口和线程安全收件箱。 Node仅触及了pump()。
pub const NetNode = struct {
    id: NodeID,
    allocator: std.mem.Allocator,
    io: Io,
    port: u16,
    node: *Node,
    store: *store_mod.FurnaceStateMachine,
    db: *db_mod.DB,
    dirname: []u8,
    /// node 配置的自己的副本（像队列上限这样的传输旋钮必须
    /// 在这里生存：可以在运行时（打开后很长时间）添加对等点）。
    config: Config,
    peers: std.AutoHashMapUnmanaged(NodeID, *Peer),
    /// 仅保护PEERS MAP STRUCTURE（对等内容有自己的
    /// mu)：拨号器将其保留为整轮、泵端成员资格
    /// 同步 tryLocks 它（竞争锁会跳过同步 — 接下来重试
    /// 泵——因此泵永远不会阻塞在楔形转盘后面）。
    peers_mu: std.atomic.Mutex = .unlocked,
    /// 最后的会员版本已协调（null = 从不）。会员资格是
    /// 由 Node.voters_index 进行版本控制，因此同步仅在更改时运行。
    synced_voters: ?u64 = null,
    /// Conf 无法解析的地址（不可拨号的对等点）。算过，没有
    /// 无声：操作员看到警告+此计数器。
    addr_rejects: u64 = 0,
    inbox: Inbox,
    running: std.atomic.Value(bool),
    listener: ?Net.Server = null,
    listener_thread: ?std.Thread = null,
    dialer_thread: ?std.Thread = null,
    /// 客户端端口侦听器（0 禁用整个客户端路径）。
    client_port: u16,
    client_listener: ?Net.Server = null,
    client_thread: ?std.Thread = null,
    /// 客户端请求由处理程序线程解析，由泵排出。
    client_inbox: std.ArrayListUnmanaged(PendingClient) = .empty,
    /// 守卫`client_inbox` + `client_waiters` + 槽内容。从未举办过
    /// 跨 I/O 或睡眠（处理程序轮询）。
    client_mu: std.atomic.Mutex = .unlocked,
    /// 正在进行的 TCP 客户端请求 id -> 处理程序的槽。一
    /// 每个连接的未完成请求；重复的实时 ID 来自
    /// 另一个连接被拒绝。
    client_waiters: std.AutoHashMapUnmanaged(u64, *ClientSlot) = .empty,
    /// 接受连接生命周期（两个列表一个互斥体）：每个
    /// 接受的套接字将被跟踪，直到其读者退出，并且每个读者
    /// 线程加入`stop`。没有这个，读者就会比node活得更久
    /// 拆卸并触摸释放内存（观察到的段错误）。只有
    /// 移除器关闭套接字：通过构造一次性关闭。
    tmu: std.atomic.Mutex = .unlocked,
    conns: std.ArrayList(Net.Stream),
    readers: std.ArrayList(std.Thread),
    next_req_id: u64 = 1,
    /// 分块传输在接收时中止失败关闭（计数；发送方重试）。
    rx_chunk_drops: std.atomic.Value(u64),

    /// 分配并连接NetNode：其Raft Node、存储、DB、对等映射和
    /// 收件箱，但尚未启动侦听器/线程（调用 `start`）。
    /// 原因：施工必须先完成所有可能出错的分配
    /// 线程观察`self`；拆分打开/启动会保留部分故障
    /// 干净（errdefer 摧毁了自我）。
    /// 合约：返回一个拥有的`*NetNode`，调用者必须`close`；在
    /// 错误没有泄漏。 `peer_addrs` 是借用一生的。
    /// 交互：创建`raft_node.Node` + `raft_store.FurnaceStateMachine`
    /// +`dirname`下的熔炉DB；稍后通过同步添加对等点。
    pub fn open(
        gpa: std.mem.Allocator,
        io: Io,
        id: NodeID,
        dirname: []const u8,
        port: u16,
        client_port: u16,
        peer_addrs: *const std.AutoHashMapUnmanaged(NodeID, Net.IpAddress),
        config: Config,
        seed: u64,
    ) !*NetNode {
        const self = try gpa.create(NetNode);
        errdefer gpa.destroy(self);
        self.* = .{
            .id = id,
            .allocator = gpa,
            .io = io,
            .port = port,
            .client_port = client_port,
            .node = undefined,
            .store = undefined,
            .db = undefined,
            .dirname = try gpa.dupe(u8, dirname),
            .config = config,
            .peers = .empty,
            .inbox = .{},
            .running = std.atomic.Value(bool).init(false),
            .conns = .empty,
            .readers = .empty,
            .rx_chunk_drops = std.atomic.Value(u64).init(0),
        };
        errdefer {
            // 仅 dirname：peers 在这里仍然为空（下面的循环有
            // 它自己的清理），并且再次 deiniting 它会加倍
            // 释放支持阵列。
            gpa.free(self.dirname);
        }
        const dir = Io.Dir.cwd();
        dir.createDirPath(io, dirname) catch |err| switch (err) {
            error.PathAlreadyExists => {},
            else => |e| return e,
        };
        const db = try db_mod.DB.open(gpa, io, self.dirname, db_mod.Options.forTests());
        errdefer db.close();
        self.db = db;
        const store = try store_mod.FurnaceStateMachine.open(gpa, kv_mod.fromDb(db));
        errdefer store.close();
        self.store = store;
        var pit = peer_addrs.iterator();
        while (pit.next()) |kv| {
            if (kv.key_ptr.* == id) continue;
            const p = try gpa.create(Peer);
            errdefer gpa.destroy(p);
            p.* = .{ .id = kv.key_ptr.*, .addr = kv.value_ptr.* };
            // 队列上限来自配置（与运行时添加的值相同）
            // 同行会得到——没有特权的第一代）。
            p.queue = SendQueue.init(config.send_queue_items, config.send_queue_bytes);
            try self.peers.put(gpa, kv.key_ptr.*, p);
        }
        errdefer {
            var it = self.peers.valueIterator();
            while (it.next()) |pp| gpa.destroy(pp.*);
            self.peers.deinit(gpa);
        }
        var peer_ids: std.ArrayList(NodeID) = .empty;
        defer peer_ids.deinit(gpa);
        var it2 = self.peers.iterator();
        while (it2.next()) |kv| try peer_ids.append(gpa, kv.key_ptr.*);
        // Node.open 在内部欺骗对等列表（与模拟器相同）。
        const node = try Node.open(gpa, id, peer_ids.items, config, store.stateMachine(), kv_mod.fromDb(db), seed, nowMs(self.io));
        errdefer node.close();
        self.node = node;
        return self;
    }

    /// 启动监听器+拨号器线程（幂等：调用一次）。
    pub fn start(self: *NetNode) !void {
        self.running.store(true, .release);
        var addr = Net.IpAddress{ .ip4 = .loopback(self.port) };
        self.listener = try Net.IpAddress.listen(&addr, self.io, .{ .reuse_address = true });
        errdefer {
            if (self.listener) |*l| l.deinit(self.io);
            self.listener = null;
        }
        self.listener_thread = try std.Thread.spawn(.{}, listenLoop, .{self});
        errdefer {
            self.running.store(false, .release);
            if (self.listener) |*l| l.deinit(self.io);
            self.listener = null;
            self.listener_thread.?.join();
            self.listener_thread = null;
        }
        self.dialer_thread = try std.Thread.spawn(.{}, dialLoop, .{self});
        if (self.client_port != 0) {
            var caddr = Net.IpAddress{ .ip4 = .loopback(self.client_port) };
            self.client_listener = try Net.IpAddress.listen(&caddr, self.io, .{ .reuse_address = true });
            errdefer {
                if (self.client_listener) |*l| l.deinit(self.io);
                self.client_listener = null;
            }
            self.client_thread = try std.Thread.spawn(.{}, clientListenLoop, .{self});
        }
        // 每个对等点一个发送者（以 node 开头；运行时添加的对等点
        // 在addPeer中生成自己的）。产卵失败让那些失败的人放松下来
        // 已经开始了，所以 start() 保持全有或全无。空检查
        // 是承重的，而不是防御性的：一个插座上有两个写入器
        // 交错块运行和损坏重组。
        errdefer self.stopSenders();
        var sit = self.peers.valueIterator();
        while (sit.next()) |pp| {
            const p = pp.*;
            if (p.sender_thread == null) {
                p.sender_thread = try std.Thread.spawn(.{}, senderLoop, .{ self, p });
            }
        }
    }

    /// 停止所有发送者线程（幂等）：关闭队列，以便服务员耗尽
    /// 然后退出，然后加入。在套接字拆卸之前由 stop() 调用，并由
    /// start() 的展开路径。
    fn stopSenders(self: *NetNode) void {
        var it = self.peers.valueIterator();
        while (it.next()) |pp| pp.*.queue.close(self.io);
        var jt = self.peers.valueIterator();
        while (jt.next()) |pp| {
            const p = pp.*;
            if (p.sender_thread) |t| {
                t.join();
                p.sender_thread = null;
            }
        }
    }

    /// 停止线程并关闭套接字/DB（保留用于重新启动的目录）。
    /// 唤醒规则（测量：普通 close() 是否 NOT 解锁
    /// Threaded Io 下的 Parked Accept）：监听器被唤醒
    /// 自拨号（真实的连接事件，始终观察到），对等读取
    /// with shutdown()+close （关闭是记录的并发
    /// 取消流）。
    pub fn stop(self: *NetNode) void {
        self.running.store(false, .release);
        // 用虚拟的自连接唤醒听众。
        var self_addr = Net.IpAddress{ .ip4 = .loopback(self.port) };
        if (Net.IpAddress.connect(&self_addr, self.io, .{ .mode = .stream })) |*c| {
            c.close(self.io);
        } else |_| {}
        if (self.listener) |*l| {
            l.deinit(self.io);
            self.listener = null;
        }
        // 客户端端口：相同的唤醒技巧（真正的连接事件），然后
        // 取消初始化侦听器并加入接受循环。现场处理员公园
        // on readFrame：下面的 conns 扫描关闭它们的套接字，这
        // 是什么让他们退出；他们在请求之间轮询`running`。
        if (self.client_port != 0) {
            var caddr = Net.IpAddress{ .ip4 = .loopback(self.client_port) };
            if (Net.IpAddress.connect(&caddr, self.io, .{ .mode = .stream })) |*c| {
                c.close(self.io);
            } else |_| {}
            if (self.client_listener) |*l| {
                l.deinit(self.io);
                self.client_listener = null;
            }
        }
        // 发件人优先：关闭队列（服务员耗尽并退出），加入他们，
        // 丢弃所有留在队列中的内容 — 所有Raft-宽容 — BEFORE 触摸
        // 套接字，因此没有作家会竞争下面的扫描。
        self.stopSenders();
        var qit = self.peers.valueIterator();
        while (qit.next()) |pp| pp.*.queue.drain(self.allocator);
        var it = self.peers.valueIterator();
        while (it.next()) |pp| {
            const p = pp.*;
            while (!p.mu.tryLock()) std.atomic.spinLoopHint();
            if (p.stream) |*s| {
                s.shutdown(self.io, .both) catch {};
                s.close(self.io);
                p.stream = null;
            }
            p.mu.unlock();
        }
        if (self.listener_thread) |t| {
            t.join();
            self.listener_thread = null;
        }
        if (self.dialer_thread) |t| {
            t.join();
            self.dialer_thread = null;
        }
        if (self.client_thread) |t| {
            t.join();
            self.client_thread = null;
        }
        // 耗尽接受的套接字+读取器直到静止。听
        // 上面的协议保证一旦观察到就不会出现新的轨迹，所以
        // 这将终止（实际上是一轮）：扫描关闭唤醒间隔
        // 停放的阅读器，加入收割它们，然后重新检查捕获任何
        // 落后者在扫掠中跟踪。清算（不仅仅是加入）保留
        // 第二个 stop() （杀死然后关闭）加入两次。
        while (true) {
            while (!self.tmu.tryLock()) std.atomic.spinLoopHint();
            if (self.conns.items.len == 0 and self.readers.items.len == 0) {
                self.tmu.unlock();
                break;
            }
            for (self.conns.items) |*s| {
                s.shutdown(self.io, .both) catch {};
                s.close(self.io);
            }
            self.conns.clearRetainingCapacity();
            const threads = self.readers.toOwnedSlice(self.allocator) catch {
                // OOM 中途拆解：重试（下一轮重新窃取）。
                self.tmu.unlock();
                continue;
            };
            self.tmu.unlock();
            defer self.allocator.free(threads);
            for (threads) |t| t.join();
        }
        // 清空网络收件箱（自有信封）。
        var left = self.inbox.drain();
        defer left.deinit(self.allocator);
        for (left.items) |*e| e.deinit(self.allocator);
        // 客户的请求从未到达泵：释放他们的身体。
        // （上面的处理程序槽消失了：扫描加入了每个处理程序，
        // 并且每个处理程序在退出之前都会注销自己。）
        var pending = self.takeClientRequests();
        defer pending.deinit(self.allocator);
        for (pending.items) |*p| self.allocator.free(p.body);
    }

    /// 停止线程/套接字，关闭node/store/db，并释放NetNode。
    /// 原因：close 是唯一的发布路径，必须先运行`stop`，所以不行
    /// 读取器线程触及已释放的内存；然后撕掉Raft状态。
    /// 合约：关闭后`self`中毒；可以安全拨打一次。做
    /// 不删除`dirname`（调用者拥有磁盘清理）。
    /// 交互：停止发送者/套接字，关闭`raft_node.Node` 和
    /// `FurnaceStateMachine`，释放对等地图和收件箱。
    pub fn close(self: *NetNode) void {
        const gpa = self.allocator;
        self.stop();
        self.node.close();
        self.store.close();
        self.db.close();
        var it = self.peers.valueIterator();
        while (it.next()) |pp| {
            // 队列由 stop() 清空；在这里取消初始化存储。无发件人
            // 线程可能存在于停止点之后（在那里加入）——断言它。
            std.debug.assert(pp.*.sender_thread == null);
            pp.*.queue.deinit(gpa);
            gpa.destroy(pp.*);
        }
        self.peers.deinit(gpa);
        self.client_inbox.deinit(gpa);
        self.client_waiters.deinit(gpa);
        // 停止后这些不保留活动线程/套接字（停止连接和
        // 清除两个列表）；仅取消初始化后备数组。
        std.debug.assert(self.conns.items.len == 0);
        std.debug.assert(self.readers.items.len == 0);
        self.conns.deinit(gpa);
        self.readers.deinit(gpa);
        gpa.free(self.dirname);
        gpa.destroy(self);
    }

    /// 从跟踪中删除套接字； true iff 我们删除了它（因此拥有
    /// 其关闭）。停止扫描和退出读者通过协调
    /// 这：正好接近一，从来没有零，从来没有两。
    fn untrackConn(self: *NetNode, conn: *const Net.Stream) bool {
        while (!self.tmu.tryLock()) std.atomic.spinLoopHint();
        defer self.tmu.unlock();
        for (self.conns.items, 0..) |*s, i| {
            if (s.socket.handle == conn.socket.handle) {
                _ = self.conns.orderedRemove(i);
                return true;
            }
        }
        return false;
    }

    fn listenLoop(self: *NetNode) void {
        while (self.running.load(.acquire)) {
            var srv = self.listener orelse break;
            const conn = srv.accept(self.io) catch break;
            // 在停止扫描使用的同一锁下重新检查：在此之后
            // 点 stop() 要么已经过去（标志可见→关闭并且
            // 不追踪任何内容）或者仍会在扫描中看到该轨迹。
            // 无论哪种方式，都没有连接可以逃脱这两条拆卸路径。
            while (!self.tmu.tryLock()) std.atomic.spinLoopHint();
            if (!self.running.load(.acquire)) {
                self.tmu.unlock();
                var c = conn;
                c.close(self.io);
                break;
            }
            // 在生成之前跟踪套接字：stop() 每隔
            // 跟踪套接字，因此没有读者可以在拆卸后存活。
            self.conns.append(self.allocator, conn) catch {
                self.tmu.unlock();
                var c = conn;
                c.close(self.io);
                continue;
            };
            const t = std.Thread.spawn(.{}, readLoop, .{ self, conn }) catch {
                _ = self.conns.pop();
                self.tmu.unlock();
                var c = conn;
                c.close(self.io);
                continue;
            };
            self.readers.append(self.allocator, t) catch {
                self.tmu.unlock();
                t.detach();
                continue;
            };
            self.tmu.unlock();
        }
    }

    /// 接受客户端端口的循环。产卵前相同的赛道规则
    /// 作为对等侦听器（停止的扫描会关闭每个跟踪的套接字，因此
    /// 处理程序永远不会比拆卸更长久）。
    fn clientListenLoop(self: *NetNode) void {
        while (self.running.load(.acquire)) {
            var srv = self.client_listener orelse break;
            const conn = srv.accept(self.io) catch break;
            while (!self.tmu.tryLock()) std.atomic.spinLoopHint();
            if (!self.running.load(.acquire)) {
                self.tmu.unlock();
                var c = conn;
                c.close(self.io);
                break;
            }
            self.conns.append(self.allocator, conn) catch {
                self.tmu.unlock();
                var c = conn;
                c.close(self.io);
                continue;
            };
            const t = std.Thread.spawn(.{}, clientConnection, .{ self, conn }) catch {
                _ = self.conns.pop();
                self.tmu.unlock();
                var c = conn;
                c.close(self.io);
                continue;
            };
            self.readers.append(self.allocator, t) catch {
                self.tmu.unlock();
                t.detach();
                continue;
            };
            self.tmu.unlock();
        }
    }

    /// 一个客户端连接：严格请求->等待->响应，一
    /// 一次未完成的请求。处理程序永远不会接触node
    /// （仅限泵规则）：它注册一个槽，对请求进行排队，并且
    /// 民意调查。超时应答中止，因此客户端重试 SAME id
    /// （重复数据删除安全）。停止时的套接字扫描会关闭流，即
    /// 什么可以解锁readFrame。
    fn clientConnection(self: *NetNode, conn0: Net.Stream) void {
        const gpa = self.allocator;
        var conn = conn0;
        defer if (self.untrackConn(&conn)) conn.close(self.io);
        while (self.running.load(.acquire)) {
            const frame = readFrame(gpa, self.io, &conn) catch break;
            defer gpa.free(frame);
            const req = parseClientRequest(frame) orelse break;
            const body = gpa.dupe(u8, req.body) catch break;
            var slot = ClientSlot{ .req_id = req.id };
            // 在一个关键部分下注册+入队：泵必须
            // 永远不会看到响应无处可去的请求。
            var accepted = true;
            while (!self.client_mu.tryLock()) std.atomic.spinLoopHint();
            if (self.client_waiters.contains(req.id)) {
                accepted = false; // 客户端错误：id 已经在其他地方了
            } else {
                self.client_waiters.put(gpa, req.id, &slot) catch {
                    accepted = false;
                };
                if (accepted) {
                    self.client_inbox.append(gpa, .{ .id = req.id, .kind = req.kind, .body = body }) catch {
                        _ = self.client_waiters.remove(req.id);
                        accepted = false;
                    };
                }
            }
            self.client_mu.unlock();
            if (!accepted) {
                gpa.free(body);
                const bad = clientResponseFrame(gpa, req.id, 1, &.{@intFromEnum(ErrCode.invalid)}) catch break;
                defer gpa.free(bad);
                writeFrame(self.io, &conn, bad) catch break;
                continue;
            }
            // 等待泵的编码答案（有界；轮询而不是
            // condvar 因此 stop() 不需要额外的唤醒协议）。
            const deadline = nowMs(self.io) + @as(i64, @intCast(self.config.client_timeout_ms));
            var answer: ?[]u8 = null;
            while (self.running.load(.acquire)) {
                while (!self.client_mu.tryLock()) std.atomic.spinLoopHint();
                if (slot.has) {
                    answer = slot.frame;
                    slot.frame = &.{};
                    self.client_mu.unlock();
                    break;
                }
                self.client_mu.unlock();
                if (nowMs(self.io) >= deadline) break;
                sleepMs(self.io, 2);
            }
            if (answer == null) {
                // 超时或停止：取消注册，除非泵赢得了比赛。
                while (!self.client_mu.tryLock()) std.atomic.spinLoopHint();
                if (slot.has) {
                    answer = slot.frame;
                    slot.frame = &.{};
                } else {
                    _ = self.client_waiters.remove(req.id);
                }
                self.client_mu.unlock();
            }
            if (answer) |resp| {
                defer gpa.free(resp);
                writeFrame(self.io, &conn, resp) catch break;
            } else {
                const late = clientResponseFrame(gpa, req.id, 1, &.{@intFromEnum(ErrCode.abort)}) catch break;
                defer gpa.free(late);
                writeFrame(self.io, &conn, late) catch break;
            }
        }
    }

    /// 原子地窃取排队的客户端请求（泵端）。
    fn takeClientRequests(self: *NetNode) std.ArrayList(PendingClient) {
        while (!self.client_mu.tryLock()) std.atomic.spinLoopHint();
        const out = self.client_inbox;
        self.client_inbox = .empty;
        self.client_mu.unlock();
        return out;
    }

    /// 将排队的客户端请求注入node（仅限泵线程）。一个
    /// 发送失败的请求会立即被客户端可见的中止。
    fn pumpClientRequests(self: *NetNode) void {
        var pending = self.takeClientRequests();
        defer pending.deinit(self.allocator);
        for (pending.items) |*p| {
            var req = switch (p.kind) {
                @intFromEnum(ClientKind.read) => message.Request{ .read = p.body },
                @intFromEnum(ClientKind.write) => message.Request{ .write = p.body },
                @intFromEnum(ClientKind.status) => message.Request{ .status = {} },
                else => {
                    // parseClientRequest 已经拒绝了这些；防御性的。
                    self.allocator.free(p.body);
                    self.node.abortClient(p.id) catch {};
                    p.body = &.{};
                    continue;
                },
            };
            defer req.deinit(self.allocator);
            self.node.localClientRequest(p.id, &req) catch {
                self.node.abortClient(p.id) catch {};
            };
        }
    }

    /// 对线路编码 node 响应（结果 + 正文），否则失败。
    fn encodeClientResponse(gpa: std.mem.Allocator, id: u64, response: *const message.Response) ![]u8 {
        var scratch: [32]u8 = undefined;
        return switch (response.*) {
            .read => |b| clientResponseFrame(gpa, id, 0, b),
            .write => |b| clientResponseFrame(gpa, id, 0, b),
            .status => |st| blk: {
                std.mem.writeInt(u64, scratch[0..8], st.leader, .little);
                std.mem.writeInt(u64, scratch[8..16], st.term, .little);
                std.mem.writeInt(u64, scratch[16..24], st.commit_index, .little);
                std.mem.writeInt(u64, scratch[24..32], st.applied_index, .little);
                break :blk clientResponseFrame(gpa, id, 0, &scratch);
            },
            .err => |e| blk: {
                scratch[0] = @intFromEnum(ErrCode.from(e));
                break :blk clientResponseFrame(gpa, id, 1, scratch[0..1]);
            },
        };
    }

    /// 将已完成的响应与等待的连接相匹配。要求不
    /// TCP 客户端正在等待（进程内线束调用者）被放回
    /// node 的回复列表中未更改。
    fn deliverClientResponses(self: *NetNode) void {
        var resps = self.node.takeResponses();
        defer resps.deinit(self.allocator);
        for (resps.items) |*r| {
            // 编码BEFORE占用服务员槽：下交接
            // 锁定必须在一个临界区中完成（帧 + 标志），
            // 因此轮询处理程序永远无法在没有 a 的情况下观察到 has=true
            // 框架。
            const frame = encodeClientResponse(self.allocator, r.id, &r.response) catch null;
            while (!self.client_mu.tryLock()) std.atomic.spinLoopHint();
            const waiter = self.client_waiters.fetchRemove(r.id);
            if (waiter) |kv| {
                if (frame) |f| {
                    kv.value.frame = f;
                    kv.value.has = true;
                }
                // 编码失败 (OOM)：处理程序超时并应答
                // 中止；客户端重试，重复数据删除缓存重播
                // 真正的答案。这里没有什么可以交出的。
                self.client_mu.unlock();
                r.response.deinit(self.allocator);
                continue;
            }
            self.client_mu.unlock();
            if (frame) |f| self.allocator.free(f);
            // 不是客户端端口请求：恢复进程内线束。
            self.node.responses.append(self.allocator, r.*) catch {
                r.response.deinit(self.allocator);
            };
        }
    }

    /// 每个对等发送者：`peer.stream` 的ONLY 作者。清空队列
    /// FIFO（块运行保持连续，保留旧的原子块
    /// 保证重新组装）并拥有一次性的严格纪律
    /// 使用拨号器并停止扫描（见下文）。泵永远不会阻塞这里：
    /// 一个停滞的套接字会停放 THIS 线程，从不向其他线程发送心跳。
    fn senderLoop(self: *NetNode, peer: *Peer) void {
        const gpa = self.allocator;
        while (true) {
            const bytes = peer.queue.pop(gpa, self.io) orelse break; // 封闭+排空
            defer gpa.free(bytes);
            while (!peer.mu.tryLock()) std.atomic.spinLoopHint();
            const s = peer.stream orelse {
                // 连接之间（拨号器重拨）：掉线，计数。
                // Raft 重新生成这里携带的每个类。
                peer.dropped += 1;
                peer.mu.unlock();
                continue;
            };
            peer.mu.unlock();
            if (bytes.len > max_frame_bytes) {
                const chunks = codec.chunkEncode(gpa, bytes, codec.chunk_bytes) catch {
                    self.countDrop(peer);
                    continue;
                };
                defer {
                    for (chunks) |ch| gpa.free(ch);
                    gpa.free(chunks);
                }
                var ok = true;
                var c = s;
                for (chunks) |ch| {
                    writeFrame(self.io, &c, ch) catch {
                        ok = false;
                        break;
                    };
                }
                if (!ok) {
                    self.replaceStream(peer, &c);
                    self.countDrop(peer);
                    continue;
                }
            } else {
                var c = s;
                writeFrame(self.io, &c, bytes) catch {
                    self.replaceStream(peer, &c);
                    self.countDrop(peer);
                    continue;
                };
            }
            while (!peer.mu.tryLock()) std.atomic.spinLoopHint();
            peer.sent += 1;
            peer.mu.unlock();
        }
    }

    /// 发送者结果共享的套接字错误路径：close + null 流
    /// ONLY 如果仍然是失败的那一个（重拨可能已经有
    /// 取代它——永远不要取消一个健康的继任者）。
    fn replaceStream(self: *NetNode, peer: *Peer, failed: *Net.Stream) void {
        while (!peer.mu.tryLock()) std.atomic.spinLoopHint();
        defer peer.mu.unlock();
        if (peer.stream) |*cur| {
            if (cur.socket.handle == failed.socket.handle) {
                var c = cur.*;
                c.close(self.io);
                peer.stream = null;
            }
        }
    }

    fn countDrop(self: *NetNode, peer: *Peer) void {
        _ = self;
        while (!peer.mu.tryLock()) std.atomic.spinLoopHint();
        defer peer.mu.unlock();
        peer.dropped += 1;
    }

    fn dialLoop(self: *NetNode) void {
        // 用于退避的抖动源（xorshift64*；每个 node 播种，所以两个
        // 节点从不共享重试阶段；挂钟混合在这样两个
        // 重新启动相同的node也不会——决定论不是
        // 这里需要的是去同步）。
        var rng: u64 = @as(u64, self.id) *% 0x9E3779B97F4A7C15 ^ @as(u64, @bitCast(nowMs(self.io)));
        if (rng == 0) rng = 0x853C49E6748FEA9B;
        while (self.running.load(.acquire)) {
            // 地图全方位稳定：泵端会员移除等待
            // 在此锁上（它 tryLocks 并延迟而不是阻塞）。
            while (!self.peers_mu.tryLock()) std.atomic.spinLoopHint();
            var it = self.peers.valueIterator();
            while (it.next()) |pp| {
                if (!self.running.load(.acquire)) break;
                const p = pp.*;
                while (!p.mu.tryLock()) std.atomic.spinLoopHint();
                const need = p.stream == null;
                const now = nowMs(self.io);
                const due = now >= p.next_dial_ms;
                p.mu.unlock();
                if (!need or !due) continue;
                const s = Net.IpAddress.connect(&p.addr, self.io, .{ .mode = .stream }) catch {
                    // 完全抖动后退（雷群安全）；
                    // 使计数器饱和（没有回绕到零延迟）。
                    rng ^= rng << 13;
                    rng ^= rng >> 7;
                    rng ^= rng << 17;
                    while (!p.mu.tryLock()) std.atomic.spinLoopHint();
                    p.dial_fails = @min(p.dial_fails + 1, std.math.maxInt(u32) - 1);
                    p.next_dial_ms = nowMs(self.io) + @as(i64, @intCast(dialSleepMs(p.dial_fails, rng)));
                    p.mu.unlock();
                    continue;
                };
                while (!p.mu.tryLock()) std.atomic.spinLoopHint();
                if (p.stream != null) {
                    // 与我们自己的重拨比赛失败了（单个拨号器，所以
                    // 仅通过停止/重新启动重叠）：保留旧的。
                    p.mu.unlock();
                    var c = s;
                    c.close(self.io);
                } else {
                    // 成功重置日程（下一次失败重新开始
                    // 在基本延迟，而不是上限延迟）。
                    p.stream = s;
                    p.dial_fails = 0;
                    p.next_dial_ms = now;
                    p.mu.unlock();
                }
            }
            self.peers_mu.unlock();
            sleepMs(self.io, 50);
        }
    }

    /// 已接受连接的读取器：仅接收，通过 envelope 路由，
    /// 因连接而死亡。仅当仍被跟踪时才关闭其套接字
    /// （参见`untrackConn`）：停止扫描可能已经将其关闭。
    fn readLoop(self: *NetNode, conn: Net.Stream) void {
        var c = conn;
        defer if (self.untrackConn(&c)) c.close(self.io);
        var reasm = codec.Assembler{};
        defer reasm.deinit(self.allocator);
        while (self.running.load(.acquire)) {
            const frame = readFrame(self.allocator, self.io, &c) catch break;
            defer self.allocator.free(frame);
            if (frame.len > 0 and frame[0] == codec.chunk_tag) {
                const done = reasm.feed(self.allocator, frame) catch {
                    _ = self.rx_chunk_drops.fetchAdd(1, .monotonic);
                    continue;
                };
                const whole = done orelse continue;
                defer self.allocator.free(whole);
                var env = codec.decode(self.allocator, whole) catch continue;
                if (env.to != self.id) {
                    env.deinit(self.allocator);
                    continue;
                }
                self.inbox.push(self.allocator, env);
                continue;
            }
            var env = codec.decode(self.allocator, frame) catch continue;
            if (env.to != self.id) {
                env.deinit(self.allocator);
                continue;
            }
            self.inbox.push(self.allocator, env);
        }
    }

    /// 驱动端泵：网络收件箱->node、node勾选，发件箱->网络。
    /// ONLY 接触node 的地方（通过构造实现线程安全）。
    /// 时序契约：无论谁驱动这个循环，都必须至少调用它
    /// 每个`Config.tick_ms`（这里是挂钟）——选举/heartbeat
    /// 截止时间为 wall-ms，因此较慢的泵每次超时都会延长
    /// 差距（活性下降，安全性保持）。下面是试驾者
    /// 泵处于紧密循环状态（远远快于任何截止日期）。
    pub fn pump(self: *NetNode) !void {
        var arrived = self.inbox.drain();
        defer arrived.deinit(self.allocator);
        for (arrived.items) |*e| {
            // 将所有权移至node；过载时 (OOM) 删除
            // envelope（Raft-容忍丢失，通过重试隐式计数）。
            self.node.receive(e.*) catch {
                var m = e.*;
                m.deinit(self.allocator);
            };
        }
        // TCP 客户端请求进入node 与网络请求完全相同
        // （leader 发球，follower 转发）BEFORE 勾选，以便他们
        // 效果和答案都集中在同一轮抽奖中。
        self.pumpClientRequests();
        try self.node.tick(nowMs(self.io));
        // 成员资格AFTER勾选（提交移动voters_index），BEFORE
        // 发件箱耗尽（必须路由发送至新voter 的第一条消息）。
        try self.syncMembership();
        var out = self.node.takeOutbox();
        defer out.deinit(self.allocator);
        for (out.items) |*e| {
            self.send(e);
        }
        // 手工完成等待客户端连接的答案；进行中
        // 线束响应将恢复到node 不变。
        self.deliverClientResponses();
    }

    /// 将conf-change addr 解析为可拨号套接字地址。格式为
    /// `host:port`（最后一个冒号分隔；主机是 IPv4 点或
    /// 不带括号的IPv6，由 stdlib 解析）。别的什么都是响亮的
    /// 操作员错误（被拒绝+在同步时计数，从不停止）。
    fn parsePeerAddr(text: []const u8) !Net.IpAddress {
        const ci = std.mem.lastIndexOfScalar(u8, text, ':') orelse return error.InvalidPeerAddr;
        if (ci == 0 or ci + 1 >= text.len) return error.InvalidPeerAddr;
        const port = std.fmt.parseInt(u16, text[ci + 1 ..], 10) catch return error.InvalidPeerAddr;
        return Net.IpAddress.parse(text[0..ci], port) catch return error.InvalidPeerAddr;
    }

    /// 将传输对等点与node 的成员资格表进行协调。运行于
    /// 泵（唯一的node-触摸上下文），在刻度之后（移动
    /// voters_index）并且在发件箱耗尽之前（所以第一条消息发给
    /// 立即新建voter路线）。新选民获得 Peer + 发送者
    /// 线程（dialLoop 下一轮接他们）；删除选民失去
    /// 发送者、套接字和映射槽，按照 stop() 的拆卸顺序。一个楔形的
    /// 仅拨DEFERS 同步（tryLock 跳过，重试下一个泵）；
    /// OOM/生成失败会大声传播并重试（synced_voters
    /// 只有完全成功才能进步）。
    fn syncMembership(self: *NetNode) !void {
        const n = self.node;
        if (self.synced_voters != null and self.synced_voters.? == n.voters_index) return;
        if (!self.peers_mu.tryLock()) return; // 拨号器中轮；重试下一个泵
        defer self.peers_mu.unlock();
        const gpa = self.allocator;
        // 添加我们没有交通工具的选民（从来没有自己）。
        var it = n.voter_addrs.iterator();
        while (it.next()) |kv| {
            const id = kv.key_ptr.*;
            if (id == self.id) continue;
            if (self.peers.contains(id)) continue;
            const addr = parsePeerAddr(kv.value_ptr.*) catch {
                self.addr_rejects += 1;
                std.log.warn("node {d}: unparsable conf addr for voter {d}, peer not added", .{ self.id, id });
                continue;
            };
            const p = try gpa.create(Peer);
            errdefer gpa.destroy(p);
            p.* = .{ .id = id, .addr = addr };
            p.queue = SendQueue.init(self.config.send_queue_items, self.config.send_queue_bytes);
            try self.peers.put(gpa, id, p);
            errdefer _ = self.peers.remove(id);
            p.sender_thread = try std.Thread.spawn(.{}, senderLoop, .{ self, p });
        }
        // 为被罢免的选民提供交通服务。发送者在套接字之前加入
        // 拆解（没有作家竞相结束）；拨号器被排除在外
        // peers_mu，发送者不接触地图——没有线程可以容纳
        // this 指针之后，所以销毁是立即的。
        var drop: std.ArrayList(NodeID) = .empty;
        defer drop.deinit(gpa);
        var pit = self.peers.keyIterator();
        while (pit.next()) |pid| {
            if (!n.voter_addrs.contains(pid.*)) try drop.append(gpa, pid.*);
        }
        for (drop.items) |pid| {
            const p = self.peers.fetchRemove(pid).?.value;
            p.queue.close(self.io);
            if (p.sender_thread) |t| {
                t.join();
                p.sender_thread = null;
            }
            while (!p.mu.tryLock()) std.atomic.spinLoopHint();
            if (p.stream) |*s| {
                s.shutdown(self.io, .both) catch {};
                s.close(self.io);
                p.stream = null;
            }
            p.mu.unlock();
            p.queue.drain(gpa);
            p.queue.deinit(gpa);
            gpa.destroy(p);
        }
        self.synced_voters = n.voters_index;
    }

    /// 泵端发送：编码+入队，从不接触套接字。全部
    /// 成帧、分块和写入发生在对等方的发送者线程中，因此
    /// 慢速对等点永远无法阻止其他人的心跳（预队列
    /// 设计在批量写入时保持对等锁）。未知的同行和
    /// 编码失败下降 + 计数，与以前完全相同。
    fn send(self: *NetNode, env: *message.Envelope) void {
        const gpa = self.allocator;
        const peer = self.peers.get(env.to) orelse {
            var m = env.*;
            m.deinit(gpa);
            return;
        };
        const bytes = codec.encode(gpa, env) catch {
            // 仅OOM（内部无尺寸检查）；算一下，摊位是
            // 可见而不是沉默。
            while (!peer.mu.tryLock()) std.atomic.spinLoopHint();
            peer.dropped += 1;
            peer.mu.unlock();
            var m = env.*;
            m.deinit(gpa);
            return;
        };
        // Push() 总是消耗字节（在关闭时释放/OOM）并报告
        // 减轻负荷；不管怎样，envelope shell 都是我们的（编码被欺骗）。
        const shed = peer.queue.push(gpa, self.io, bytes);
        if (shed > 0) {
            while (!peer.mu.tryLock()) std.atomic.spinLoopHint();
            peer.dropped += shed;
            peer.mu.unlock();
        }
        var m = env.*;
        m.deinit(gpa);
    }
};

fn clientRequestFrame(gpa: std.mem.Allocator, id: u64, kind: u8, body: []const u8) ![]u8 {
    if (body.len > max_frame_bytes - client_header_len) return error.Corruption;
    const out = try gpa.alloc(u8, client_header_len + body.len);
    errdefer gpa.free(out);
    out[0] = client_req_tag;
    std.mem.writeInt(u64, out[1..9], id, .little);
    out[9] = kind;
    std.mem.writeInt(u32, out[10..14], @intCast(body.len), .little);
    @memcpy(out[client_header_len..], body);
    return out;
}

const ClientResponseFrame = struct {
    id: u64,
    result: u8,
    body: []const u8, // 借用框架
};

fn parseClientResponse(frame: []const u8) ?ClientResponseFrame {
    if (frame.len < client_header_len) return null;
    if (frame[0] != client_resp_tag) return null;
    const id = std.mem.readInt(u64, frame[1..9], .little);
    const result = frame[9];
    if (result > 1) return null;
    const len = std.mem.readInt(u32, frame[10..14], .little);
    if (len != frame.len - client_header_len) return null;
    return .{ .id = id, .result = result, .body = frame[client_header_len..] };
}

/// TCP 客户端用于客户端端口协议。连接到ANYnode；追随者
/// 通过Raft转发。传输失败或 `abort` 应答时
/// 调用者重试（参见`request`），始终使用SAME请求ID -
/// leader 重复数据删除缓存最多重试一次。值类型：`deinit`。
/// TCP 客户端助手：连接到 node 的客户端端口并进行交换
/// 带有超时+重试的请求/响应帧。
pub const Client = struct {
    allocator: std.mem.Allocator,
    io: Io,
    addr: Net.IpAddress,
    stream: ?Net.Stream = null,
    next_id: u64,

    /// `id_base` 每个客户端必须是唯一的 SESSION：ids 是重复数据删除密钥，
    /// 因此共享一个的两个客户端在 leader 的缓存中发生冲突，并且可以
    /// 互相提供了答案。不同的碱基（或随机的 u64）保留
    /// 会议分开；挂钟播种单独碰撞为客户打开
    /// 在同一毫秒内。
    pub fn open(allocator: std.mem.Allocator, io: Io, addr: Net.IpAddress, id_base: u64) !Client {
        std.debug.assert(id_base != 0);
        return .{ .allocator = allocator, .io = io, .addr = addr, .next_id = id_base *% 0x9E3779B97F4A7C15 | 1 };
    }

    /// 删除缓存的套接字并毒害客户端句柄。
    /// 原因：重新连接时重复使用过时的套接字会破坏帧；
    /// deinit 在下次使用时强制建立新连接并释放 OS fd。
    /// 合约：调用`self`后未定义；飞行中的请求必须
    /// 已经完成或被调用者放弃。
    /// 交互：仅触及TCP流；不涉及Raft 状态。
    pub fn deinit(self: *Client) void {
        self.drop();
        self.* = undefined;
    }

    fn drop(self: *Client) void {
        if (self.stream) |*s| {
            s.shutdown(self.io, .both) catch {};
            s.close(self.io);
            self.stream = null;
        }
    }

    /// 通过新的或重用的连接发出一个请求，并使用
    /// SAME id 最多 `attempts` 轮（包括重新连接）并返回
    /// 拥有的解码响应。 `abort` 答案算作可重试：
    /// 未应用任何内容或重复数据删除缓存已产生结果。
    pub fn request(self: *Client, kind: ClientKind, body: []const u8, attempts: usize) !message.Response {
        std.debug.assert(attempts > 0);
        const id = self.next_id;
        self.next_id +%= 2; // 奇怪的一步：id 永远不会与我们自己发生冲突
        var attempt: usize = 0;
        while (attempt < attempts) : (attempt += 1) {
            if (self.stream == null) {
                self.stream = Net.IpAddress.connect(&self.addr, self.io, .{ .mode = .stream }) catch continue;
            }
            const frame = try clientRequestFrame(self.allocator, id, @intFromEnum(kind), body);
            defer self.allocator.free(frame);
            var s = self.stream.?;
            writeFrame(self.io, &s, frame) catch {
                self.drop();
                continue;
            };
            const rframe = readFrame(self.allocator, self.io, &s) catch {
                self.drop();
                continue;
            };
            defer self.allocator.free(rframe);
            const parsed = parseClientResponse(rframe) orelse {
                self.drop();
                continue;
            };
            if (parsed.id != id) {
                self.drop();
                continue;
            }
            const resp = self.decode(kind, parsed) catch {
                self.drop();
                continue;
            };
            if (resp == .err and resp.err == .abort and attempt + 1 < attempts) {
                // 退出触摸：原来的操作可能仍在执行，并且
                // 立即重新请求只会导致另一次中止。
                sleepMs(self.io, 10);
                continue;
            }
            return resp;
        }
        return error.ClientExhausted;
    }

    /// 根据WE请求的类型进行解码（电线上没有类型
    /// 回应；客户端总是知道它发送的内容）。
    fn decode(self: *Client, kind: ClientKind, f: ClientResponseFrame) !message.Response {
        if (f.result == 1) {
            if (f.body.len != 1) return error.Corruption;
            const e: message.ClientError = switch (f.body[0]) {
                1 => .abort,
                2 => .not_leader,
                else => return error.Corruption,
            };
            return .{ .err = e };
        }
        if (f.result != 0) return error.Corruption;
        return switch (kind) {
            .read => .{ .read = try self.allocator.dupe(u8, f.body) }, // 调用者定义
            .write => .{ .write = try self.allocator.dupe(u8, f.body) },
            .status => blk: {
                if (f.body.len != 32) return error.Corruption;
                break :blk .{ .status = .{
                    .leader = std.mem.readInt(u64, f.body[0..8], .little),
                    .term = std.mem.readInt(u64, f.body[8..16], .little),
                    .commit_index = std.mem.readInt(u64, f.body[16..24], .little),
                    .applied_index = std.mem.readInt(u64, f.body[24..32], .little),
                } };
            },
            _ => error.Corruption,
        };
    }
};

/// Index 嵌入`.write` 响应正文（应用条目index）。
pub fn writeResponseIndex(response: *const message.Response) ?Index {
    if (response.* != .write or response.write.len < 8) return null;
    return std.mem.readInt(u64, response.write[0..8], .little);
}

/// 通过环回 TCP 的挂钟驱动集群：与以下场景相同
/// 确定性模拟器，具有真实的套接字、线程和超时。
/// 脆弱的预算：慷慨的最后期限（数十秒）、顺序
/// 测试，每个测试的不同端口/目录，SO_REUSEADDR 无处不在。
/// 多node TCP 网状线束：端口、生命周期和泵调度
/// 通过真实的套接字（Cluster 的生产形状对应物）。
pub const NetCluster = struct {
    allocator: std.mem.Allocator,
    io: Io,
    base_dir: []u8, // 拥有的
    seed: u64,
    config: Config,
    size: usize,
    port_base: u16,
    nodes: std.AutoHashMapUnmanaged(NodeID, *NetNode),
    dirs: std.AutoHashMapUnmanaged(NodeID, []u8),
    down: std.AutoHashMapUnmanaged(NodeID, void),
    next_req_id: u64,
    /// 用于纯客户端端口测试的专用泵线程（测试线程
    /// 套接字 I/O 中的块）。 EXCLUSIVE 与harness mutators（建议，
    /// 终止、重新启动、runUntilLeader)：这些共享泵线程
    /// node——感人的契约。 leader选举后启动；停止它
    /// 在做其他事情之前。
    pump_thread: ?std.Thread = null,
    pump_stop: std.atomic.Value(bool) = std.atomic.Value(bool).init(false),

    /// 在`port_base+1..=port_base+n` 上打开`n` 节点(`1..=n`)。
    /// node `id` 的客户端端口（对等端口 + 偏移量；不相交范围）。
    pub const client_port_offset: u16 = 500;

    /// node `id` 的客户端端口号（对等端口 + 固定偏移量）。
    /// 原因：客户端流量使用与 Raft 对等端口不相交的端口范围
    /// 因此每个 node 的单个侦听器可以通过端口进行解复用；确定性的
    /// 映射使线束接线变得简单。
    /// 契约：纯查找； `id` 必须是实时会员 ID。永远不会失败。
    /// 交互：由`clientAddr` 和`open`/harness 设置消耗。
    pub fn clientPort(self: *const NetCluster, id: NodeID) u16 {
        return self.port_base + client_port_offset + @as(u16, @intCast(id));
    }

    /// node `id` 的环回客户端地址。
    /// 原因：客户端通过 id 连接而不知道端口；集中化
    /// 端口->地址映射，使线束与`clientPort`保持同步。
    /// 契约：纯查找；永远不会失败或分配。
    /// 交互：由`Client.open`调用者和测试使用。
    pub fn clientAddr(self: *const NetCluster, id: NodeID) Net.IpAddress {
        return .{ .ip4 = .loopback(self.clientPort(id)) };
    }

    /// 在端口 `port_base+1..` 上分配 `n` NetNodes 集群
    /// 共享配置/种子，但不启动泵（调用`startPumps`）。
    /// 原因：打开必须完成所有可能出错的设置（目录、商店、节点）
    /// 在任何线程/侦听器运行之前，因此部分故障可以通过以下方式清除
    /// errdefer 没有活动线程。
    /// 合约：返回拥有的`*NetCluster`；呼叫者必须`close`。 `n>=1`。
    /// 交互：创建N个`NetNode`s及其下的熔炉DBs
    /// `base_dir`；连接静态网格的对等地址。
    pub fn open(
        allocator: std.mem.Allocator,
        io: Io,
        base_dir: []const u8,
        n: usize,
        port_base: u16,
        config: Config,
        seed: u64,
    ) !*NetCluster {
        std.debug.assert(n >= 1);
        const self = try allocator.create(NetCluster);
        errdefer allocator.destroy(self);
        self.* = .{
            .allocator = allocator,
            .io = io,
            .base_dir = try allocator.dupe(u8, base_dir),
            .seed = seed,
            .config = config,
            .size = n,
            .port_base = port_base,
            .nodes = .empty,
            .dirs = .empty,
            .down = .empty,
            .next_req_id = 1,
        };
        errdefer {
            self.closeParts();
            allocator.free(self.base_dir);
            allocator.destroy(self);
        }
        const dir = Io.Dir.cwd();
        dir.createDirPath(io, base_dir) catch |err| switch (err) {
            error.PathAlreadyExists => {},
            else => |e| return e,
        };
        var addrs = std.AutoHashMapUnmanaged(NodeID, Io.net.IpAddress){};
        defer addrs.deinit(allocator);
        var id: NodeID = 1;
        while (id <= n) : (id += 1) {
            try addrs.put(allocator, id, .{ .ip4 = .loopback(port_base + @as(u16, @intCast(id))) });
        }
        id = 1;
        while (id <= n) : (id += 1) {
            try self.addNode(id, &addrs);
        }
        return self;
    }

    fn nodeDirName(self: *NetCluster, id: NodeID) ![]u8 {
        var fb: [64]u8 = undefined;
        const name = try std.fmt.bufPrint(&fb, "n{d}", .{id});
        return util.joinPath(self.allocator, self.base_dir, name);
    }

    fn addNode(
        self: *NetCluster,
        id: NodeID,
        addrs: *const std.AutoHashMapUnmanaged(NodeID, Io.net.IpAddress),
    ) !void {
        const gpa = self.allocator;
        const dirname = try self.nodeDirName(id);
        errdefer gpa.free(dirname);
        try self.dirs.put(gpa, id, dirname);
        errdefer _ = self.dirs.fetchRemove(id);
        const node = try NetNode.open(gpa, self.io, id, dirname, self.port_base + @as(u16, @intCast(id)), self.clientPort(id), addrs, self.config, self.seed + id);
        errdefer node.close();
        try self.nodes.put(gpa, id, node);
        errdefer _ = self.nodes.fetchRemove(id);
        try node.start();
    }

    /// 启动专用泵回路（参见`pump_thread`）。
    pub fn startPumps(self: *NetCluster) !void {
        self.pump_stop.store(false, .release);
        self.pump_thread = try std.Thread.spawn(.{}, pumpLoop, .{self});
    }

    /// 向泵线程发出信号以停止并加入它。
    /// 原因：泵触及每一个node；在关闭之前停止它们可以防止
    /// 通过运行中的泵迭代释放node/存储内存后使用。
    /// 契约：幂等（仅当线程存在时才加入）；永远不会失败。
    /// 交互：设置原子 `pump_stop` 标志
    /// `pumpLoop`；与`startPumps`配对。
    pub fn stopPumps(self: *NetCluster) void {
        self.pump_stop.store(true, .release);
        if (self.pump_thread) |t| {
            t.join();
            self.pump_thread = null;
        }
    }

    fn pumpLoop(self: *NetCluster) void {
        while (!self.pump_stop.load(.acquire)) {
            self.pumpAll() catch break;
            sleepMs(self.io, 2);
        }
    }

    fn closeParts(self: *NetCluster) void {
        self.stopPumps();
        var nit = self.nodes.valueIterator();
        while (nit.next()) |np| np.*.close();
        self.nodes.deinit(self.allocator);
        var dit = self.dirs.valueIterator();
        while (dit.next()) |dp| self.allocator.free(dp.*);
        self.dirs.deinit(self.allocator);
        self.down.deinit(self.allocator);
    }

    /// 停止泵，关闭每个node，并释放集群分配。
    /// 为什么：close 是 NetCluster 的单一释放路径；必须停止
    /// 在释放节点/存储之前泵并连接线程。
    /// 合约：关闭后`self`中毒；隐式调用`stopPumps`。
    /// 不删除磁盘上的`base_dir`。
    /// 交互：关闭每个`NetNode`（关闭`raft_node.Node`），
    /// 释放目录/同级/收件箱和分配器拥有的base_dir。
    pub fn close(self: *NetCluster) void {
        const alloc = self.allocator;
        self.closeParts();
        alloc.free(self.base_dir);
        alloc.destroy(self);
    }

    fn isUp(self: *NetCluster, id: NodeID) bool {
        return !self.down.contains(id) and self.nodes.contains(id);
    }

    /// 将每个实时node泵送一次（网络输入、勾选、网络输出）。
    pub fn pumpAll(self: *NetCluster) !void {
        var it = self.nodes.iterator();
        while (it.next()) |kv| {
            if (!self.isUp(kv.key_ptr.*)) continue;
            try kv.value_ptr.*.pump();
        }
    }

    /// 实时leader id，如果恰好有一个node 认为自己是leader。
    pub fn leader(self: *NetCluster) ?NodeID {
        var found: ?NodeID = null;
        var it = self.nodes.iterator();
        while (it.next()) |kv| {
            if (!self.isUp(kv.key_ptr.*)) continue;
            if (!kv.value_ptr.*.node.isLeader()) continue;
            if (found != null) return null;
            found = kv.key_ptr.*;
        }
        return found;
    }

    /// 轮询直至出现单个leader 或截止日期已过。
    pub fn runUntilLeader(self: *NetCluster, deadline_ms: u64) !NodeID {
        const end = nowMs(self.io) + @as(i64, @intCast(deadline_ms));
        while (nowMs(self.io) < end) {
            if (self.leader()) |id| return id;
            try self.pumpAll();
            sleepMs(self.io, 2);
        }
        return error.NoLeader;
    }

    /// 建议对当前leader 执行写入命令。
    pub fn propose(self: *NetCluster, command: []const u8) !struct { leader: NodeID, index: Index, id: u64 } {
        const lid = self.leader() orelse return error.NoLeader;
        const node = self.nodes.get(lid).?;
        const id = self.next_req_id;
        self.next_req_id += 1;
        const idx = node.node.propose(command, types.local_client, id) catch |err| switch (err) {
            error.NotLeader => return error.NoLeader,
            else => |e| return e,
        };
        return .{ .leader = lid, .index = idx, .id = id };
    }

    /// 进行民意调查，直到某些node 已提交`index`。
    pub fn waitCommitted(self: *NetCluster, index: Index, deadline_ms: u64) !void {
        const end = nowMs(self.io) + @as(i64, @intCast(deadline_ms));
        while (nowMs(self.io) < end) {
            var it = self.nodes.iterator();
            while (it.next()) |kv| {
                if (!self.isUp(kv.key_ptr.*)) continue;
                if (kv.value_ptr.*.node.log.commit_index >= index) return;
            }
            try self.pumpAll();
            sleepMs(self.io, 2);
        }
        return error.Timeout;
    }

    /// 轮询直到应用leader 的CURRENT 配置的quorum `index`
    /// （成员意识：已删除的节点停止接收和加入节点
    /// 还不是选民——请参阅Cluster.waitApplied了解理由）。
    pub fn waitApplied(self: *NetCluster, index: Index, deadline_ms: u64) !void {
        const end = nowMs(self.io) + @as(i64, @intCast(deadline_ms));
        while (nowMs(self.io) < end) {
            if (self.leader()) |leader_id| {
                const ldr = self.nodes.get(leader_id).?;
                const quorum = ldr.node.clusterSize() / 2 + 1;
                var checked: usize = 0;
                var done = true;
                var it = self.nodes.iterator();
                while (it.next()) |kv| {
                    const id = kv.key_ptr.*;
                    if (!self.isUp(id)) continue;
                    if (!ldr.node.voter_addrs.contains(id)) continue;
                    checked += 1;
                    if (kv.value_ptr.*.node.applied_index < index) done = false;
                }
                if (checked >= quorum and done) return;
            }
            try self.pumpAll();
            sleepMs(self.io, 2);
        }
        return error.Timeout;
    }

    /// 成员资格提案的结果（名为：匿名结构返回为
    /// 不同的类型并且不能跨包装器统一）。
    pub const ConfResult = struct { leader: NodeID, index: Index };

    /// 建议在当前 leader 上添加单步 voter（连接新的
    /// node 的传输优先 - 请参阅`joinNode`）。
    pub fn proposeConfAdd(self: *NetCluster, node: NodeID, addr: []const u8) !ConfResult {
        return self.proposeConf(.add, node, addr);
    }

    /// 建议对当前leader进行单步voter删除。
    pub fn proposeConfRemove(self: *NetCluster, node: NodeID) !ConfResult {
        return self.proposeConf(.remove, node, "");
    }

    fn proposeConf(self: *NetCluster, op: types.ConfOp, node: NodeID, addr: []const u8) !ConfResult {
        const lid = self.leader() orelse return error.NoLeader;
        const ldr = self.nodes.get(lid).?;
        const id = self.next_req_id;
        self.next_req_id += 1;
        const idx = ldr.node.proposeConfChange(op, node, addr, types.local_client, id) catch |err| switch (err) {
            error.NotLeader => return error.NoLeader,
            else => |e| return e,
        };
        return .{ .leader = lid, .index = idx };
    }

    /// 当前leader 的voter 列表的Snapshot（拥有）。
    pub fn currentVoters(self: *NetCluster, gpa: std.mem.Allocator) ![]types.Voter {
        const lid = self.leader() orelse return error.NoLeader;
        return self.nodes.get(lid).?.node.voters(gpa);
    }

    /// 打开传输node作为NON-VOTER，以`initial_voters`为种子
    /// （实时配置），端口`port_base + id`。它被动地跟随
    /// 直到提交的 conf 更改承认它；那么现在的选民
    /// 拨打该条目携带的地址（Node.syncMembership）。
    pub fn joinNode(self: *NetCluster, id: NodeID, initial_voters: []const types.Voter) !void {
        if (self.nodes.contains(id)) return error.AlreadyUp;
        _ = self.down.fetchRemove(id);
        const gpa = self.allocator;
        const dir = Io.Dir.cwd();
        const dirname = try self.nodeDirName(id);
        errdefer gpa.free(dirname);
        dir.createDirPath(self.io, dirname) catch |err| switch (err) {
            error.PathAlreadyExists => {},
            else => |e| return e,
        };
        try self.dirs.put(gpa, id, dirname);
        errdefer _ = self.dirs.fetchRemove(id);
        // 首先在磁盘上为 voter 表播种：Node.open 更喜欢持久化
        // 选民对其传输参数进行投票，因此它打开WITHOUT自投票。
        {
            const db = try db_mod.DB.open(gpa, self.io, dirname, db_mod.Options.forTests());
            defer db.close();
            try persist.saveVoters(kv_mod.fromDb(db), gpa, 0, initial_voters);
        }
        var addrs = std.AutoHashMapUnmanaged(NodeID, Io.net.IpAddress){};
        defer addrs.deinit(gpa);
        {
            var it = self.nodes.iterator();
            while (it.next()) |kv| {
                try addrs.put(gpa, kv.key_ptr.*, .{ .ip4 = .loopback(self.port_base + @as(u16, @intCast(kv.key_ptr.*))) });
            }
        }
        const node = try NetNode.open(gpa, self.io, id, dirname, self.port_base + @as(u16, @intCast(id)), self.clientPort(id), &addrs, self.config, self.seed + id);
        errdefer node.close();
        try self.nodes.put(gpa, id, node);
        errdefer _ = self.nodes.fetchRemove(id);
        try node.start();
    }

    /// 从一个node 的状态机直接（可能是过时的）读取。
    pub fn readLocal(self: *NetCluster, id: NodeID, command: []const u8) ![]u8 {
        const n = self.nodes.get(id) orelse return error.UnknownNode;
        var sm = n.store.stateMachine();
        return sm.read(sm.ctx, command);
    }

    /// 从当前leader 进行完全线性化读取。
    pub fn readOnLeader(self: *NetCluster, command: []const u8, deadline_ms: u64) ![]u8 {
        const lid = self.leader() orelse return error.NoLeader;
        const node = self.nodes.get(lid).?;
        const id = self.next_req_id;
        self.next_req_id += 1;
        node.node.clientRead(command, types.local_client, id) catch |err| switch (err) {
            error.NotLeader => return error.NoLeader,
            else => |e| return e,
        };
        const end = nowMs(self.io) + @as(i64, @intCast(deadline_ms));
        while (nowMs(self.io) < end) {
            try self.pumpAll();
            sleepMs(self.io, 2);
            var it = self.nodes.iterator();
            while (it.next()) |kv| {
                if (!self.isUp(kv.key_ptr.*)) continue;
                var resps = kv.value_ptr.*.node.takeResponses();
                defer resps.deinit(self.allocator);
                for (resps.items) |*r| {
                    defer r.deinit(self.allocator);
                    if (r.id != id) continue;
                    switch (r.response) {
                        .read => |b| return try self.allocator.dupe(u8, b),
                        .err => return error.Aborted,
                        else => return error.UnexpectedResponse,
                    }
                }
            }
        }
        return error.Timeout;
    }

    /// 使 node 崩溃：停止线程，关闭句柄，保留其目录。
    pub fn kill(self: *NetCluster, id: NodeID) !void {
        const kv = self.nodes.fetchRemove(id) orelse return error.UnknownNode;
        kv.value.close();
        try self.down.put(self.allocator, id, {});
    }

    /// 从磁盘状态（相同端口）重新启动被杀死的node。
    pub fn restart(self: *NetCluster, id: NodeID) !void {
        if (self.nodes.contains(id)) return error.AlreadyUp;
        _ = self.down.fetchRemove(id);
        const gpa = self.allocator;
        var addrs = std.AutoHashMapUnmanaged(NodeID, Io.net.IpAddress){};
        defer addrs.deinit(gpa);
        var pid: NodeID = 1;
        while (pid <= self.size) : (pid += 1) {
            try addrs.put(gpa, pid, .{ .ip4 = .loopback(self.port_base + @as(u16, @intCast(pid))) });
        }
        const dirname = self.dirs.get(id) orelse return error.UnknownNode;
        const node = try NetNode.open(gpa, self.io, id, dirname, self.port_base + @as(u16, @intCast(id)), self.clientPort(id), &addrs, self.config, self.seed + id);
        errdefer node.close();
        try self.nodes.put(gpa, id, node);
        errdefer _ = self.nodes.fetchRemove(id);
        try node.start();
    }
};

const net_test_config: Config = .{
    .election_timeout_min_ms = 40,
    .election_timeout_max_ms = 80,
    .heartbeat_interval_ms = 10,
    .max_append_entries = 100,
    .snapshot_threshold = 0,
    // 这里的挂钟：保持 snapshot 在测试截止日期内重新发送。
    .snapshot_retry_ms = 200,
    // 客户端处理程序在这么长的时间（快速测试失败）后回答中止。
    .client_timeout_ms = 500,
};

fn openNetCluster(gpa: std.mem.Allocator, io: Io, base: []const u8, n: usize, port_base: u16) !*NetCluster {
    const dir = Io.Dir.cwd();
    dir.deleteTree(io, base) catch {};
    return NetCluster.open(gpa, io, base, n, port_base, net_test_config, 9000);
}

test "net three nodes elect, replicate and read" {
    const gpa = std.testing.allocator;
    const io = std.testing.io;
    const base = "test-raft-n1-001";
    var c = try openNetCluster(gpa, io, base, 3, test_port_base + 1);
    defer {
        c.close();
        Io.Dir.cwd().deleteTree(io, base) catch {};
    }
    const lid = try c.runUntilLeader(30000);
    try std.testing.expect(lid >= 1 and lid <= 3);
    var i: usize = 0;
    while (i < 5) : (i += 1) {
        var kb: [32]u8 = undefined;
        var vb: [32]u8 = undefined;
        const k = try std.fmt.bufPrint(&kb, "nk{d:0>3}", .{i});
        const v = try std.fmt.bufPrint(&vb, "nv{d}", .{i});
        const op = try store_mod.encodeSet(gpa, k, v);
        defer gpa.free(op);
        const p = try c.propose(op);
        try c.waitCommitted(p.index, 30000);
        try c.waitApplied(p.index, 30000);
        const q = try store_mod.encodeGet(gpa, k);
        defer gpa.free(q);
        const got = try c.readOnLeader(q, 30000);
        defer gpa.free(got);
        try std.testing.expect(got[0] == 1);
    }
}

test "net leader kill fails over without losing committed writes" {
    const gpa = std.testing.allocator;
    const io = std.testing.io;
    const base = "test-raft-n2-001";
    var c = try openNetCluster(gpa, io, base, 3, test_port_base + 101);
    defer {
        c.close();
        Io.Dir.cwd().deleteTree(io, base) catch {};
    }
    const p0 = try c.runUntilLeader(30000);
    const op = try store_mod.encodeSet(gpa, "fk", "fv");
    defer gpa.free(op);
    const p = try c.propose(op);
    try c.waitCommitted(p.index, 30000);
    try c.waitApplied(p.index, 30000);
    try c.kill(p0);
    const p1 = try c.runUntilLeader(30000);
    try std.testing.expect(p1 != p0);
    // 提交的写入在新的leader 上保留。
    const q = try store_mod.encodeGet(gpa, "fk");
    defer gpa.free(q);
    const got = try c.readOnLeader(q, 30000);
    defer gpa.free(got);
    try std.testing.expect(got[0] == 1);
    // 旧leader 重新启动并作为follower 重新加入。
    try c.restart(p0);
    const p2 = try c.runUntilLeader(30000);
    try std.testing.expect(p2 == p1);
}

test "net conf change adds a voter over the wire" {
    const gpa = std.testing.allocator;
    const io = std.testing.io;
    const base = "test-raft-n3-001";
    const port_base = test_port_base + 201;
    var c = try openNetCluster(gpa, io, base, 3, port_base);
    defer {
        c.close();
        Io.Dir.cwd().deleteTree(io, base) catch {};
    }
    _ = try c.runUntilLeader(30000);
    const op = try store_mod.encodeSet(gpa, "mk", "mv");
    defer gpa.free(op);
    const p = try c.propose(op);
    try c.waitCommitted(p.index, 30000);
    try c.waitApplied(p.index, 30000);
    // Node 4 作为非voter 种子加入实时配置。
    const voters = try c.currentVoters(gpa);
    defer node_mod.Node.freeVoters(gpa, voters);
    try c.joinNode(4, voters);
    const joiner = c.nodes.get(4).?;
    try std.testing.expect(!joiner.node.isVoter());
    // 通过Raft添加：conf条目携带其拨号地址；这
    // leader 通过syncMembership 拾取它并复制log。
    var ab: [64]u8 = undefined;
    const addr = try std.fmt.bufPrint(&ab, "127.0.0.1:{d}", .{port_base + 4});
    const add = try c.proposeConfAdd(4, addr);
    try c.waitCommitted(add.index, 30000);
    const end = nowMs(io) + 30000;
    while (!joiner.node.isVoter() and nowMs(io) < end) {
        try c.pumpAll();
        sleepMs(io, 2);
    }
    try std.testing.expect(joiner.node.isVoter());
    // 新写入到达新的voter；它提供来自其自身状态的读取。
    const op2 = try store_mod.encodeSet(gpa, "mk2", "mv2");
    defer gpa.free(op2);
    const p2 = try c.propose(op2);
    try c.waitCommitted(p2.index, 30000);
    try c.waitApplied(p2.index, 30000);
    const q = try store_mod.encodeGet(gpa, "mk2");
    defer gpa.free(q);
    const got = try c.readLocal(4, q);
    defer gpa.free(got);
    try std.testing.expect(got.len > 0 and got[0] == 1);
    // 新node重新启动后，成员资格仍然有效（坚持投票的人获胜）。
    try c.kill(4);
    try c.restart(4);
    _ = try c.runUntilLeader(30000);
    try std.testing.expect(c.nodes.get(4).?.node.isVoter());
}

test "net conf change removes a voter and tears down its transport" {
    const gpa = std.testing.allocator;
    const io = std.testing.io;
    const base = "test-raft-n4-001";
    var c = try openNetCluster(gpa, io, base, 3, test_port_base + 221);
    defer {
        c.close();
        Io.Dir.cwd().deleteTree(io, base) catch {};
    }
    const lid = try c.runUntilLeader(30000);
    var fid: NodeID = 1;
    while (fid <= 3) : (fid += 1) {
        if (fid != lid) break;
    }
    const rm = try c.proposeConfRemove(fid);
    try c.waitCommitted(rm.index, 30000);
    try c.waitApplied(rm.index, 30000);
    // 泵端成员资格同步会删除已删除对等方的传输（套接字
    // + 发送者线程）在幸存者上； leader 停止跟踪它。
    const end = nowMs(io) + 30000;
    while (nowMs(io) < end) {
        const ldr = c.nodes.get(c.leader() orelse return error.NoLeader).?;
        while (!ldr.peers_mu.tryLock()) std.atomic.spinLoopHint();
        const still_there = ldr.peers.contains(fid);
        ldr.peers_mu.unlock();
        if (!still_there) break;
        try c.pumpAll();
        sleepMs(io, 2);
    }
    const ldr = c.nodes.get(c.leader().?) orelse return error.NoLeader;
    while (!ldr.peers_mu.tryLock()) std.atomic.spinLoopHint();
    const still_there = ldr.peers.contains(fid);
    ldr.peers_mu.unlock();
    try std.testing.expect(!still_there);
    // 剩下的一对仍然承诺。
    const op = try store_mod.encodeSet(gpa, "rk", "rv");
    defer gpa.free(op);
    const p = try c.propose(op);
    try c.waitCommitted(p.index, 30000);
    try c.waitApplied(p.index, 30000);
    // 操作员停用已删除的node。
    try c.kill(fid);
    try std.testing.expect(c.leader() != null);
}

test "net node lifecycle starts pumps stops cleanly" {
    const gpa = std.testing.allocator;
    const io = std.testing.io;
    const base = "test-raft-ndebug-001";
    const dir = Io.Dir.cwd();
    dir.deleteTree(io, base) catch {};
    defer dir.deleteTree(io, base) catch {};
    var addrs = std.AutoHashMapUnmanaged(NodeID, Io.net.IpAddress){};
    defer addrs.deinit(gpa);
    var n = try NetNode.open(gpa, io, 1, "test-raft-ndebug-001/n1", test_port_base + 191, 0, &addrs, net_test_config, 777);
    defer n.close();
    try n.start();
    var i: usize = 0;
    while (i < 50) : (i += 1) {
        try n.pump();
    }
}

test "net client port serves writes, reads and status with forwarding" {
    const gpa = std.testing.allocator;
    const io = std.testing.io;
    const base = "test-raft-nc1-001";
    var c = try openNetCluster(gpa, io, base, 3, test_port_base + 241);
    defer {
        c.close();
        Io.Dir.cwd().deleteTree(io, base) catch {};
    }
    const lid = try c.runUntilLeader(30000);
    // 测试线程在客户端 I/O 中阻塞，因此泵线程驱动
    // 从这里开始集群（仅包含harness mutators）。
    try c.startPumps();
    defer c.stopPumps();
    var lead_cli = try Client.open(gpa, io, c.clientAddr(lid), @as(u64, @intCast(nowMs(io))));
    defer lead_cli.deinit();
    const set = try store_mod.encodeSet(gpa, "ck", "cv");
    defer gpa.free(set);
    var w = try lead_cli.request(.write, set, 200);
    defer w.deinit(gpa);
    try std.testing.expect(writeResponseIndex(&w).? > 0);
    const getq = try store_mod.encodeGet(gpa, "ck");
    defer gpa.free(getq);
    var r = try lead_cli.request(.read, getq, 200);
    defer r.deinit(gpa);
    try std.testing.expect(r == .read);
    try std.testing.expect(r.read.len > 0 and r.read[0] == 1);
    var st = try lead_cli.request(.status, "", 200);
    defer st.deinit(gpa);
    try std.testing.expect(st == .status);
    try std.testing.expectEqual(lid, st.status.leader);
    // follower 的客户端端口通过Raft 转发。
    var fid: NodeID = 1;
    while (fid <= 3) : (fid += 1) {
        if (fid != lid) break;
    }
    var fcli = try Client.open(gpa, io, c.clientAddr(fid), @as(u64, @intCast(nowMs(io))) ^ 0xA5A5_A5A5_A5A5_A5A5);
    defer fcli.deinit();
    const set2 = try store_mod.encodeSet(gpa, "fk2", "fv2");
    defer gpa.free(set2);
    var w2 = try fcli.request(.write, set2, 200);
    defer w2.deinit(gpa);
    try std.testing.expect(writeResponseIndex(&w2) != null);
    const q2 = try store_mod.encodeGet(gpa, "fk2");
    defer gpa.free(q2);
    var r2 = try fcli.request(.read, q2, 200);
    defer r2.deinit(gpa);
    try std.testing.expect(r2 == .read);
    try std.testing.expect(r2.read.len > 0 and r2.read[0] == 1);
}

test "dial backoff schedule is exponential and capped" {
    try std.testing.expectEqual(@as(u64, 100), dialBackoffMs(0));
    try std.testing.expectEqual(@as(u64, 200), dialBackoffMs(1));
    try std.testing.expectEqual(@as(u64, 400), dialBackoffMs(2));
    try std.testing.expectEqual(@as(u64, 3200), dialBackoffMs(5));
    try std.testing.expectEqual(@as(u64, 5000), dialBackoffMs(6));
    try std.testing.expectEqual(@as(u64, 5000), dialBackoffMs(100));
    try std.testing.expectEqual(@as(u64, 5000), dialBackoffMs(std.math.maxInt(u32)));
    // 对于输入扫描，完全抖动保持在 [0，退避] 范围内。
    var i: u32 = 0;
    while (i < 8) : (i += 1) {
        const cap = dialBackoffMs(i);
        var r: u64 = 0;
        while (r < 50) : (r += 1) {
            const s = dialSleepMs(i, r *% 0x9E3779B97F4A7C15 +% i);
            try std.testing.expect(s <= cap);
        }
    }
    // 零随机边缘：sleep 0 是合法的（立即重试，仍然正确）。
    try std.testing.expectEqual(@as(u64, 0), dialSleepMs(0, 0));
}

test "send queue fifo, drop-oldest, close semantics" {
    const gpa = std.testing.allocator;
    const io = std.testing.io;
    var q = SendQueue.init(3, 1 << 20);
    defer q.deinit(gpa);
    // FIFO 订单。
    for ([_][]const u8{ "a", "bb", "ccc" }) |s| {
        try std.testing.expectEqual(@as(usize, 0), q.push(gpa, io, try gpa.dupe(u8, s)));
    }
    // 按计数完整：最旧的（“a”）棚子，新来者保留。
    try std.testing.expectEqual(@as(usize, 1), q.push(gpa, io, try gpa.dupe(u8, "dddd")));
    q.close(io); // pop 耗尽，然后报告 null（永远不会阻塞空）
    var got: std.ArrayList([]const u8) = .empty;
    defer got.deinit(gpa);
    while (q.pop(gpa, io)) |b| {
        try got.append(gpa, b);
    }
    defer {
        for (got.items) |b| gpa.free(b);
    }
    try std.testing.expectEqual(@as(usize, 3), got.items.len);
    try std.testing.expectEqualStrings("bb", got.items[0]);
    try std.testing.expectEqualStrings("ccc", got.items[1]);
    try std.testing.expectEqualStrings("dddd", got.items[2]);
    // 关闭队列释放输入，丢弃报告，然后弹出空值。
    try std.testing.expectEqual(@as(usize, 1), q.push(gpa, io, try gpa.dupe(u8, "x")));
    q.close(io);
    q.close(io); // 幂等的
    try std.testing.expect(q.pop(gpa, io) == null);
    q.drain(gpa); // 幂等，空
}

test "send queue byte cap sheds oldest" {
    const gpa = std.testing.allocator;
    const io = std.testing.io;
    var q = SendQueue.init(1024, 10);
    defer q.deinit(gpa);
    try std.testing.expectEqual(@as(usize, 0), q.push(gpa, io, try gpa.dupe(u8, "12345")));
    // 5 + 8 > 10 字节：最旧的棚屋，尽管计数允许更多。
    try std.testing.expectEqual(@as(usize, 1), q.push(gpa, io, try gpa.dupe(u8, "12345678")));
    const first = q.pop(gpa, io).?;
    defer gpa.free(first);
    try std.testing.expectEqualStrings("12345678", first);
    q.close(io);
    try std.testing.expect(q.pop(gpa, io) == null);
}
