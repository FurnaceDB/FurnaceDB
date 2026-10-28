//! Raft node 状态机（toydb `raft/node.rs` + `mod.rs` 驱动程序模拟）。
//!
//! 角色、选举、复制、commit/apply、ReadIndex 读取、快照。
//! 与传输无关：消息流经耗尽的`inbox`/`outbox`列表
//! 通过安全带 (`raft_cluster.zig`)；计时基于滴答，镜像
//! toydb（`heartbeat` 每 4 个刻度，每 10..20 个刻度进行选举）。
//!
//! Deltas 与 toydb，均在使用站点记录：
//! * 相同-term leader *声明* (heartbeat/append/snapshot) 让我们下台
//! 而不是惊慌失措； Same-term 活动被快速拒绝（领导者和
//! 候选人已经为自己投票，不能再投票）。
//! * 客户端请求携带`reply_to`用于直接响应路由。
//! * 快照存在（toydb 没有）：安装/服务/压缩log。
//! * 状态机apply错误前进`applied`并回复`abort`
//! （确定性机器必须是绝对可靠的；我们的机器是）。
//!
//! 所有权：飞行中的信封属于持有者；处理程序
//! 借用并必须欺骗保留的任何东西。回复累积在
//! `responses`直到安全带将它们耗尽。
//!
//! #为什么把Raft核心抽成与传输无关的Node
//!
//! Raft 的安全性依赖“单个节点按社区完全推进term/vote/log/commit”。
//! 如果把网络、时钟、持久化揉进Node，同一个逻辑则需写两遍：重复
//! 给确定性模拟器、一路给真实插座，两轨不可避免地，“测试绿”
//! 了生产挂”。Node只通过`inbox`/`outbox`交换`Envelope`，时钟只
//! 读外部格式化的`now_ms`，持久化只经`store`句柄，同一个相应代码
//! 同时跑在`raft_cluster`（确定性）与`raft_net`（真实TCP）上，崩溃
//! 恢复、成员变更、快照都能在内存里单步调试。传输只是"搬运字节"，
//! 永远不能替Node做决定。
//!
//! # 比喻
//!
//! 像一个自治的“选民登记处 + 抄书员”：Node 是单个公务员，不直接
//! 打电话时，所有公文进入收件箱/发件箱；时钟由外部发号施令；它只按大象
//! 更新登记簿（term/vote/log）与档案（store）。网络、磁盘、线程都是
//! 它的"外部办事员"，不参与决策。
//!
//! # 明确不做
//!
//! - 不拥有网络/线程/时钟：不监听、不拨号、不睡眠；pump/tick
//! 由外层驱动，Node只响应。
//! - 不直接理解SQL/KV语义：状态机通过`StateMachine` vtable注入，
//! Node只推进`commit_index`/`applied_index`。
//! - 不做多Raft组/动态分片：一个Node = 一个复制组。
//! - 不保证客户端exactly-once跨领导切换：dedup服务器是leader-local
//! 内存，故障转移后重试可能重复apply（已隐藏文档化，非）。
//! - 不在Node内做认证/TLS/加密。
//!
//! # 不变量
//!
//! - `term`单调不减；`voted_for`仅对当前term有效；相同term至多
//!   投一票。
//! - log条目从`base_index + 1`起连续；致力于远方永不中断/
//! 覆盖；term非递减。
//! -`commit_index <= lastIndex()`；`applied_index <= commit_index`
//! （snapshot安装瞬间，然后立即对齐）。
//! - 任一时刻`role` 只能是follower/candidate/leader 之一；leader 只
//! 在当前voter集合内。
//! - majority基于`voter_addrs`，移除了节点不计入；移除了节点
//! 永不campaign、永不投票。
//! - `now_ms`单调由调用方保证；所有期限比较仅用`now_ms`。
//! - `inbox`/`outbox`/`responses` 的号码：Envelope 在飞行中属于持有
//! 者；handler 借用，保留必须欺骗。
//!
//! # 布局 (ASCII)
//!
//! Node (内存状态)
//!    +------------------+----------------------------------+
//! | 身份/配置 | id, 同行[], voter_addrs, |
//! |                  | voters_index，配置|
//! | 角色 (已标记) | follower | candidate | leader |
//! | term / 投票 | term、voted_for |
//! | 日志 | base_index、base_term、|
//! |                  |条目[]，commit_index |
//! | applied_index |                                  |
//! | 时钟 | now_ms，rng |
//! | 传输胶水 |收件箱[]、发件箱[]、回复[] |
//! | 状态机/持久化 | sm（vtable），存储（借用）|
//! |指标| RaftMetrics |
//!    +------------------+----------------------------------+
//!
//! 耐用（经存储）：term、voted_for、log 条目、commit_index、
//! snapshot (last_index/last_term/data/voters)，选民表。
//!
//! Role = union(enum) { follower, candidate, leader } —— 类型层就
//! 排除“同时是candidate和leader”的非法组合。

const std = @import("std");
const types = @import("raft_types.zig");
const message = @import("raft_message.zig");
const rlog = @import("raft_log.zig");
const persist = @import("raft_persist.zig");
const kv_mod = @import("../kv/kv.zig");
const util = @import("../kv/util.zig");

pub const NodeID = types.NodeID;
pub const Term = types.Term;
pub const Index = types.Index;
pub const ReadSequence = types.ReadSequence;
pub const RequestID = types.RequestID;
pub const Entry = types.Entry;
pub const Envelope = message.Envelope;
pub const Message = message.Message;
pub const Request = message.Request;
pub const Response = message.Response;
pub const ClientResponse = message.ClientResponse;
pub const RaftLog = rlog.RaftLog;

pub const Config = struct {
    /// 所有超时均为WALL-CLOCK MILLISECONDS（不是刻度线）：node
    /// 将它们与传递给每个 `tick()` 调用的 `now_ms` 进行比较。
    /// 模拟器传递一个逻辑时钟（确定性）； TCP 驱动程序
    /// 过去了墙上的时间。生产必须至少每 `tick_ms` 进行一次泵送
    /// （见下文）或超时有效地延长了泵间隙。
    election_timeout_min_ms: u32 = 150,
    election_timeout_max_ms: u32 = 300, // 排他性上限
    heartbeat_interval_ms: u32 = 30,
    /// 每个模拟器的逻辑步骤勾选 AND 最大产量泵
    /// 间隔：泵的速度比这个慢，并且每个截止日期都会流逝
    /// 差异（活性降低，安全性永远不会降低 - Raft 超时
    /// 仅限于活性）。
    tick_ms: u32 = 10,
    max_append_entries: usize = 100,
    /// 一旦snapshot之外的条目达到此值，则自动snapshot； 0 禁用。
    snapshot_threshold: usize = 1024,
    /// 为 snapshot 重新发送节奏，其响应从未到达（a
    /// 否则，丢弃的图像将永远楔入落后的对等点：
    /// 飞行中标记仅在响应时清除）。接收者对待一个
    /// 重复安装为幂等（已经覆盖的快照 ack
    /// 立即地）。必须是积极的。
    snapshot_retry_ms: u32 = 30000,
    /// 客户端请求的重复数据删除缓存大小 (FIFO)：重试携带已知的
    /// RequestID 从缓存中应答而不是被应用
    /// 两次。限制记忆；驱逐会跳过正在进行的条目。必须是
    /// 积极且舒适地大于并发飞行请求。
    dedup_capacity: usize = 4096,
    /// TCP 客户端端口：连接处理程序等待泵的时间
    /// 在回复 abort 之前产生一个答案（客户端重试
    /// 相同的 ID；重复数据删除可以确保安全）。交通旋钮，住在这里就像
    /// 发送队列上限。必须是积极的。
    client_timeout_ms: u32 = 10000,
    /// 承认的最大单个客户端命令（大声`error.CommandTooLarge`
    /// 在提议时间）。必须舒适地安装在一个运输框架内
    /// 有envelope开销；批量命令是单独绑定的
    /// 下面，所以这只限制了原子单元。
    max_command_bytes: usize = 8 << 20,
    /// 每个 AppendEntries message 的字节预算（在计数上限之上）。
    /// 如果没有它，100 个大但合法的命令将编码超过 64MB 帧
    /// 上限，传输编码失败，并永远重试 - follower
    /// 停滞不前，commit 永远不会前进。拆分是按整个条目进行的
    /// （永不撕裂），始终至少发送一封以保证进度。
    /// 必须 >= max_command_bytes（在打开时验证）。
    max_append_bytes: usize = 32 << 20,
    /// 每对等发送队列深度（信封）。泵永远不会堵塞
    /// 套接字：它进行编码和排队，每个对等发送者线程耗尽。
    /// 满队列首先删除OLDEST（Raft-宽容：较新的附加
    /// 取代，心跳是周期性的）并计数`Peer.dropped`。
    send_queue_items: usize = 1024,
    /// 每个对等方发送队列字节上限（相同的 drop-oldest 策略）。始终保持
    /// 至少一张envelope（单个snapshot图​​像可能超出上限；
    /// 它仍然可以运送——暂时的）。
    send_queue_bytes: usize = 64 << 20,
};

/// 状态机边界（vtable 样式，如 `Comparer`）。
/// `anyerror` 在这里很诚实：故障模式是实现者定义的。
/// Apply 必须是确定性的；出错时，该条目仍算作已应用
/// （toydb 语义）并且客户端收到 `abort` 回复。
pub const StateMachine = struct {
    ctx: ?*anyopaque,
    getAppliedIndex: *const fn (?*anyopaque) Index,
    apply: *const fn (?*anyopaque, *const Entry) anyerror![]u8,
    read: *const fn (?*anyopaque, []const u8) anyerror![]u8,
    takeSnapshot: *const fn (?*anyopaque, std.mem.Allocator) anyerror![]u8,
    installSnapshot: *const fn (?*anyopaque, []const u8) anyerror!void,
};

const Follower = struct {
    leader: ?NodeID,
    /// 下一次选举开始的挂钟截止日期（每次重新绘制
    /// heartbeat/投票/角色变更）。与`Node.now_ms` 相比。
    election_deadline_ms: i64,
    /// 本地注入的请求转发到 leader: id -> ms
    /// 最后的前锋。兼作中止设置和重新转发
    /// 窗口（假定在飞行中在 `client_timeout_ms` 内重试；
    /// 之后转发可能已丢失，因此会再次发送 -
    /// leader 的 dedup 是应用或不应用的唯一权威）。
    forwarded: std.AutoHashMapUnmanaged(RequestID, i64),
};

const Candidate = struct {
    votes: std.AutoHashMapUnmanaged(NodeID, void),
    /// 下一次选举重试的挂钟截止日期。
    election_deadline_ms: i64,
};

const Progress = struct {
    match_index: Index,
    next_index: Index,
    read_ack: ReadSequence,
};

const PendingWrite = struct {
    reply_to: NodeID,
    id: RequestID,
};

const PendingRead = struct {
    seq: ReadSequence,
    reply_to: NodeID,
    id: RequestID,
    command: []u8, // 拥有的
};

/// 一个重复数据删除缓存槽：仍在执行的请求或其最终结果
/// （拥有响应，重播以重试）。
const DedupEntry = union(enum) {
    in_flight,
    done: Response,
};

/// 客户端请求结果的有限 FIFO 缓存。飞行中的副本
/// 重试次数为DROPPED（原始完成回答了请求者）；
/// 已完成的重试以字节相同的方式进行重试。驱逐跳过
/// 正在运行的条目——驱逐一个条目会让稍后重试重新apply。
/// Leader-本地，内存中：领导层变更会丢失缓存，因此
/// 跨越故障转移的重试可能仍会 apply 两次。复制客户端
/// 会议（完整修复）是后续行动；请参阅设计说明。
const Dedup = struct {
    map: std.AutoHashMapUnmanaged(RequestID, DedupEntry) = .empty,
    order: std.ArrayListUnmanaged(RequestID) = .empty, // 插入顺序
    capacity: usize = 0,

    fn deinit(self: *Dedup, gpa: std.mem.Allocator) void {
        var it = self.map.valueIterator();
        while (it.next()) |e| switch (e.*) {
            .in_flight => {},
            .done => |*r| r.deinit(gpa),
        };
        self.map.deinit(gpa);
        self.order.deinit(gpa);
        self.* = undefined;
    }
};

/// 传入客户端请求 ID 的分类（请参阅Node.dedupBegin）。
const DedupOutcome = union(enum) {
    fresh,
    in_flight,
    done: Response, // 归调用者所有
};

/// 一位同行的飞行中 snapshot 簿记：图像的最后一个index
/// （确认时前进到什么匹配）以及何时发送（重试节奏）。
const SnapshotInflight = struct {
    last_index: Index,
    sent_ms: i64,
};

const Leader = struct {
    progress: std.AutoHashMapUnmanaged(NodeID, Progress),
    pending_writes: std.AutoHashMapUnmanaged(Index, PendingWrite),
    pending_reads: std.ArrayList(PendingRead),
    snapshot_inflight: std.AutoHashMapUnmanaged(NodeID, SnapshotInflight),
    read_seq: ReadSequence,
    /// 最后heartbeat 广播的挂钟毫秒数。
    last_heartbeat_ms: i64,
};

/// 每个node Raft 计数器的累积（尽最大努力可观察性，例如
/// Pebble 的 `Metrics` 在引擎旁边）。能够承受角色变化；重置为
/// 重新启动（唯一持久状态是term/vote/log/commit/snapshot）。
pub const RaftMetrics = struct {
    elections_started: u64 = 0,
    elections_won: u64 = 0,
    heartbeats_sent: u64 = 0,
    appends_sent: u64 = 0,
    snapshots_sent: u64 = 0,
    snapshots_installed: u64 = 0,
    entries_applied: u64 = 0,
    reads_served: u64 = 0,
    client_aborts: u64 = 0,
    requests_deduped: u64 = 0,

    /// 将这个node的计数器累加到`acc`（求和，而不是替换）。
    /// 原因：集群级可观测性需要跨节点求和计数器；
    /// addInto 保持聚合位点明确并避免重复计算
    /// 通过使累加器突变可见。
    /// 合约：`acc`就地变异； `self` 不变。永远不会失败。
    /// 交互：通过`Cluster.raftMetrics` / NetCluster 等价物调用
    /// 通过活动节点；被杀死的节点的计数器被丢弃（不求和）。
    pub fn addInto(self: *const RaftMetrics, acc: *RaftMetrics) void {
        acc.elections_started += self.elections_started;
        acc.elections_won += self.elections_won;
        acc.heartbeats_sent += self.heartbeats_sent;
        acc.appends_sent += self.appends_sent;
        acc.snapshots_sent += self.snapshots_sent;
        acc.snapshots_installed += self.snapshots_installed;
        acc.entries_applied += self.entries_applied;
        acc.reads_served += self.reads_served;
        acc.client_aborts += self.client_aborts;
        acc.requests_deduped += self.requests_deduped;
    }
};

pub const RoleTag = enum { follower, candidate, leader };

/// 标记角色：任何时候最多follower/candidate/leader之一。
pub const Role = union(enum) {
    follower: Follower,
    candidate: Candidate,
    leader: Leader,
};

/// 一个Raft node：term/vote/log/角色状态机加上借用
/// 持久性和状态机句柄。与传输无关。
pub const Node = struct {
    allocator: std.mem.Allocator,
    id: NodeID,
    peers: []NodeID, // 拥有，排除自我；从conf apply 上的voter_addrs 重建
    /// Voter id -> 拨号地址（拥有的值，不透明`ip:port` 文本
    /// 司机）。包括 self（地址为空 — node 永远不会
    /// 自己拨号），而voter；自删除会删除自条目。
    /// 会员资格的单一事实来源：`peers` 和 `isVoter`
    /// 从这个表推导出来，而不是相反。
    voter_addrs: std.AutoHashMapUnmanaged(NodeID, []u8) = .empty,
    /// Log index 产生当前voter 集（0 = 初始/静态）。
    /// 进行快照，因此重新安装关注者采用更新的配置
    /// 比他们压缩的conf条目。
    voters_index: Index = 0,
    /// 客户端请求重复数据删除缓存（请参阅重复数据删除）。生活在角色之外：
    /// follower 转发请求也需要它，并且完成可能
    /// 角色转换后到达。
    dedup: Dedup = .{},
    config: Config,
    role: Role,
    term: Term,
    voted_for: ?NodeID,
    log: RaftLog,
    commit_index: Index,
    applied_index: Index,
    rng: u64,
    /// 当前时间（以毫秒为单位），由每个 `tick()` 在任何工作之前设置。 Message
    /// 处理程序读取此内容而不是使用自己的时钟：一个时间戳
    /// 每个刻度保持一个刻度内决策的一致性。
    now_ms: i64,
    inbox: std.ArrayList(Envelope),
    outbox: std.ArrayList(Envelope),
    responses: std.ArrayList(ClientResponse),
    sm: StateMachine,
    store: kv_mod.KvStore, // 借用持久化句柄；楼主关闭后台
    metrics: RaftMetrics,

    /// 打开node，恢复持久状态（term/vote/log/commit/snapshot）。
    /// `peers` 必须排除`id`。 `now_ms` 为初次选举播种
    /// 截止日期（模拟器逻辑时钟，TCP 上的挂钟）。后端
    /// 状态机仍由调用者拥有； `close` 仅释放
    /// node-内部状态。生产通过`kv.fromDb(db)`；测试可以
    /// 通过一个内存存储。
    pub fn open(
        allocator: std.mem.Allocator,
        id: NodeID,
        peers: []const NodeID,
        config: Config,
        sm: StateMachine,
        store: kv_mod.KvStore,
        seed: u64,
        now_ms: i64,
    ) !*Node {
        for (peers) |p| std.debug.assert(p != id);
        // 面向操作员的验证声音很大（不是断言）：时机不好或
        // size 配置必须在启动时失败，切勿在运行时停止。定时
        // 规则：几个心跳必须适合最短的选举
        // 超时，或追随者campaign 中间领导（参见配置）。
        if (config.election_timeout_max_ms <= config.election_timeout_min_ms) return error.InvalidConfig;
        if (config.election_timeout_min_ms < 3 * config.heartbeat_interval_ms) return error.InvalidConfig;
        // 小于一个最大大小命令的字节预算永远不可能
        // 进度（每批次都会超过）；大声地让操作员失望
        // 而不是在运行时停止复制。
        if (config.max_append_bytes < config.max_command_bytes) return error.InvalidConfig;
        if (config.snapshot_retry_ms == 0) return error.InvalidConfig;
        if (config.dedup_capacity == 0) return error.InvalidConfig;
        if (config.client_timeout_ms == 0) return error.InvalidConfig;
        const self = try allocator.create(Node);
        errdefer allocator.destroy(self);
        // 会员来源（按优先顺序排列）：
        // 1. 持久投票者（conf 更改后重新启动将恢复
        // CURRENT set — 回归到启动时参数将分叉
        // 集群，所以坚持默默地但大声地获胜（记录））；
        // 2. static open args（新鲜集群）。
        // 所有权：maddrs/mpeers 当地人拥有，直到字面意思打动他们
        // 进入自我；他们的 errdefers 是错误移动后的清理
        // 路径（自我在那里被原始破坏）——通过构造仅一次。
        var maddrs = std.AutoHashMapUnmanaged(NodeID, []u8){};
        errdefer {
            var mit = maddrs.iterator();
            while (mit.next()) |kv| allocator.free(kv.value_ptr.*);
            maddrs.deinit(allocator);
        }
        var mpeers: std.ArrayList(NodeID) = .empty;
        errdefer mpeers.deinit(allocator);
        var init_voters_index: Index = 0;
        if (try persist.loadVoters(store, allocator)) |vs| {
            defer persist.freeVoters(allocator, vs.voters);
            init_voters_index = vs.voters_index;
            for (vs.voters) |*v| {
                // 敌对数据中的重复 ID：先胜（从重建
                // 地图键可以自我修复下游所有位置的集合）。
                if (!maddrs.contains(v.id)) {
                    try maddrs.put(allocator, v.id, try allocator.dupe(u8, v.addr));
                }
            }
        } else {
            try maddrs.put(allocator, id, try allocator.dupe(u8, ""));
            for (peers) |p| {
                if (!maddrs.contains(p)) try maddrs.put(allocator, p, try allocator.dupe(u8, ""));
            }
        }
        var ait = maddrs.keyIterator();
        while (ait.next()) |pid| {
            if (pid.* == id) continue;
            try mpeers.append(allocator, pid.*);
        }
        std.mem.sort(NodeID, mpeers.items, {}, struct {
            fn lt(_: void, a: NodeID, b: NodeID) bool {
                return a < b;
            }
        }.lt);
        self.* = .{
            .allocator = allocator,
            .id = id,
            .peers = try mpeers.toOwnedSlice(allocator),
            .voter_addrs = maddrs,
            .voters_index = init_voters_index,
            .dedup = .{ .capacity = config.dedup_capacity },
            .config = config,
            .role = undefined,
            .term = 0,
            .voted_for = null,
            .log = RaftLog.init(allocator),
            .commit_index = 0,
            .applied_index = 0,
            // NOTE：永远不要折叠种子（e.g。`| 1`）：相邻的种子必须折叠
            // 产生不同的流派或选举永远保持一致。
            .rng = if (seed == 0) 0x9E3779B97F4A7C15 else seed,
            .now_ms = now_ms,
            .inbox = .empty,
            .outbox = .empty,
            .responses = .empty,
            .sm = sm,
            .store = store,
            .metrics = .{},
        };
        // 恢复持久状态。
        const hs = try persist.loadHardState(store, allocator);
        self.term = hs.term;
        self.voted_for = hs.voted_for;
        if (try persist.loadSnapshot(store, allocator)) |snap| {
            defer {
                var s = snap;
                s.deinit(allocator);
            }
            self.log.base_index = snap.last_index;
            self.log.base_term = snap.last_term;
        }
        var loaded = try persist.loadLogEntries(store, allocator, self.log.base_index + 1);
        defer {
            for (loaded.items) |*e| e.deinit(allocator);
            loaded.deinit(allocator);
        }
        errdefer self.log.deinit();
        for (loaded.items) |*e| {
            // 深度克隆（包括conf）：删除的仅命令副本
            // 重新启动时重播成员资格条目 — 保留node
            // 过时的配置，同时还泄漏了解码的conf。
            var cloned = try e.clone(allocator);
            errdefer cloned.deinit(allocator);
            try self.log.entries.append(allocator, cloned);
        }
        const commit = try persist.loadCommit(store, allocator);
        const last = self.log.lastIndex();
        std.debug.assert(commit.index <= @max(last, self.log.base_index));
        self.commit_index = @min(commit.index, last);
        const sm_applied = sm.getAppliedIndex(sm.ctx);
        self.applied_index = @max(sm_applied, self.log.base_index);
        self.role = .{
            .follower = .{
                .leader = null,
                .election_deadline_ms = 0, // 下面绘制，相对于now_ms
                .forwarded = .empty,
            },
        };
        self.resetElectionTimer();
        return self;
    }

    /// 释放收件箱/发件箱/响应并拥有node状态，然后毒害自己。
    /// 为什么：Node 拥有排队的信封和欺骗的voter 地址；接近的是
    /// 单一释放路径，并且必须释放它们以避免重新启动时泄漏/
    /// 拆解。持久性（存储）由所有者借用并关闭。
    /// 合约：关闭后`self`未定义；不得重复使用。
    /// 互动：通过`raft_message.Envelope.deinit`释放信封；做
    /// 不关闭借用的KvStore 或状态机（所有者的工作）。
    pub fn close(self: *Node) void {
        for (self.inbox.items) |*e| e.deinit(self.allocator);
        self.inbox.deinit(self.allocator);
        for (self.outbox.items) |*e| e.deinit(self.allocator);
        self.outbox.deinit(self.allocator);
        for (self.responses.items) |*r| r.deinit(self.allocator);
        self.responses.deinit(self.allocator);
        self.deinitRole();
        self.log.deinit();
        self.allocator.free(self.peers);
        var ait = self.voter_addrs.iterator();
        while (ait.next()) |kv| self.allocator.free(kv.value_ptr.*);
        self.voter_addrs.deinit(self.allocator);
        self.dedup.deinit(self.allocator);
        const alloc = self.allocator;
        self.* = undefined;
        alloc.destroy(self);
    }

    /// 当前voter集包括自身（完全拥有：每个地址都被欺骗）。
    pub fn voters(self: *const Node, gpa: std.mem.Allocator) ![]types.Voter {
        var out: std.ArrayList(types.Voter) = .empty;
        errdefer {
            for (out.items) |*v| v.deinit(gpa);
            out.deinit(gpa);
        }
        var it = self.voter_addrs.iterator();
        while (it.next()) |kv| {
            try out.append(gpa, .{ .id = kv.key_ptr.*, .addr = try gpa.dupe(u8, kv.value_ptr.*) });
        }
        std.mem.sort(types.Voter, out.items, {}, struct {
            fn lt(_: void, a: types.Voter, b: types.Voter) bool {
                return a.id < b.id;
            }
        }.lt);
        return out.toOwnedSlice(gpa);
    }

    /// 释放 `voters()` 生成的 voter 切片（取消初始化每个地址，然后
    /// 释放后备数组）。
    /// 为什么：`voters()` 欺骗每个地址，所以调用者必须通过释放
    /// 这个避免泄漏的帮手；集中化可以避免自由不匹配。
    /// 契约：`vs`必须来自`voters()`（或空切片）；通话后
    /// 该切片无效。没有错误。
    /// 交互：与`Node.voters`相对应；由集群包装器使用。
    pub fn freeVoters(gpa: std.mem.Allocator, vs: []types.Voter) void {
        for (vs) |*v| v.deinit(gpa);
        gpa.free(vs);
    }

    /// 对传入的客户端请求 ID 进行分类。
    /// - `.fresh`：不存在条目；插入飞行中标记并且
    /// 调用者 MUST 解决它（dedupFinish 完成时，dedupCancel 如果
    /// 请求被同步拒绝）。
    /// - `.in_flight`：有人已经在执行它；呼叫者丢弃
    /// 重复（原始完成回答了请求者）。
    /// - `.done`：缓存的结果（由调用者拥有）- 重播它。
    fn dedupBegin(self: *Node, id: RequestID) !DedupOutcome {
        if (self.dedup.map.getPtr(id)) |e| {
            self.metrics.requests_deduped += 1;
            return switch (e.*) {
                .in_flight => .in_flight,
                .done => |*r| .{ .done = try r.clone(self.allocator) },
            };
        }
        if (self.dedup.map.count() >= self.dedup.capacity) {
            var i: usize = 0;
            var evicted = false;
            while (i < self.dedup.order.items.len) : (i += 1) {
                const victim = self.dedup.order.items[i];
                const e = self.dedup.map.getPtr(victim) orelse continue;
                switch (e.*) {
                    .in_flight => continue, // 永远不要驱逐实时请求
                    .done => |*r| {
                        r.deinit(self.allocator);
                        _ = self.dedup.map.remove(victim);
                        _ = self.dedup.order.orderedRemove(i);
                        evicted = true;
                    },
                }
                break;
            }
            // 所有插槽均处于运行状态：并发的不同请求比
            // 操作员的尺寸。大声地、从不默默地双apply。
            if (!evicted) return error.TooManyPendingRequests;
        }
        try self.dedup.map.put(self.allocator, id, .in_flight);
        errdefer _ = self.dedup.map.remove(id);
        try self.dedup.order.append(self.allocator, id);
        return .fresh;
    }

    /// 解析正在进行的 id 及其最终结果（取得所有权）。
    /// 该条目必须存在（dedupBegin 插入它）并变为`.done`。
    fn dedupFinish(self: *Node, id: RequestID, response: Response) !void {
        const e = self.dedup.map.getPtr(id).?;
        switch (e.*) {
            .in_flight => {},
            .done => |*old| old.deinit(self.allocator),
        }
        e.* = .{ .done = response };
    }

    /// 同步拒绝后删除正在进行的标记：调用者
    /// 回复客户端错误，因此不会缓存任何内容，并且
    /// 重试必须可以自由地重试。
    fn dedupCancel(self: *Node, id: RequestID) void {
        if (self.dedup.map.fetchRemove(id)) |kv| {
            var e = kv.value;
            switch (e) {
                .in_flight => {},
                .done => |*r| r.deinit(self.allocator),
            }
        }
        for (self.dedup.order.items, 0..) |oid, i| {
            if (oid == id) {
                _ = self.dedup.order.orderedRemove(i);
                return;
            }
        }
    }

    /// 完成一个客户端请求：缓存结果以供重试，然后
    /// 接听这个来电者。 `response` 的所有权移至此处（与
    /// `respond`）。
    ///
    /// ABORTS ARE NEVER CACHED：中止意味着尝试失败（term
    /// 更改、自我删除）并且重试必须可以自由地再次执行 -
    /// 缓存它会毒害ID并立即进行每次重试
    /// 永远中止（通过种子 6 下的客户端端口测试发现，其中
    /// 连接和提议之间的领导权分歧正是做到了这一点）。
    fn completeClient(self: *Node, reply_to: NodeID, id: RequestID, response: Response) !void {
        if (self.dedup.map.contains(id)) {
            switch (response) {
                .err => self.dedupCancel(id),
                else => try self.dedupFinish(id, try response.clone(self.allocator)),
            }
        }
        try self.respond(reply_to, id, response);
    }

    /// 深度欺骗 voter 列表（完全拥有的结果）。当 message 时使用
    /// 必须拥有来自借用的 snapshot 图像的选民。
    fn dupeVoters(gpa: std.mem.Allocator, src: []const types.Voter) ![]types.Voter {
        var out: std.ArrayList(types.Voter) = .empty;
        errdefer {
            for (out.items) |*v| v.deinit(gpa);
            out.deinit(gpa);
        }
        for (src) |*v| {
            try out.append(gpa, .{ .id = v.id, .addr = try gpa.dupe(u8, v.addr) });
        }
        return out.toOwnedSlice(gpa);
    }

    /// 我现在是voter吗？源自会员表（单个
    /// 真相来源）：只有在 node 自己删除之后才为 false
    /// 承诺并应用。非投票者从不 campaign 也从不授予
    /// 投票 — 已删除的node 继续投票可以通过陈旧的方式当选
    /// 同行并恢复领先，这恰恰可以防止灾难发生。
    /// 已删除的node可能永远不会LEARN将其删除（commit信息仅流动
    /// 一旦 leader 删除它，就向当前选民发送），因此运营商必须
    /// 退役它：活的剩余物是没有牙齿的（最新的
    /// 一旦任何 voter 应用了删除，规则就会拒绝每次投票，因为
    /// voter 的 log 严格来说更长），但在运行时会颠倒条款。
    pub fn isVoter(self: *const Node) bool {
        return self.voter_addrs.contains(self.id);
    }

    /// 从成员资格表中重建`peers`（已排序，排除自身）。
    /// 打开后`peers`的ONLY作者。
    fn rebuildPeers(self: *Node) !void {
        var list: std.ArrayList(NodeID) = .empty;
        errdefer list.deinit(self.allocator);
        var it = self.voter_addrs.keyIterator();
        while (it.next()) |id| {
            if (id.* == self.id) continue;
            try list.append(self.allocator, id.*);
        }
        std.mem.sort(NodeID, list.items, {}, struct {
            fn lt(_: void, a: NodeID, b: NodeID) bool {
                return a < b;
            }
        }.lt);
        const next = try list.toOwnedSlice(self.allocator);
        self.allocator.free(self.peers);
        self.peers = next;
    }

    fn deinitRole(self: *Node) void {
        switch (self.role) {
            .follower => |*f| f.forwarded.deinit(self.allocator),
            .candidate => |*c| c.votes.deinit(self.allocator),
            .leader => |*l| {
                l.progress.deinit(self.allocator);
                l.pending_writes.deinit(self.allocator);
                for (l.pending_reads.items) |*r| self.allocator.free(r.command);
                l.pending_reads.deinit(self.allocator);
                l.snapshot_inflight.deinit(self.allocator);
            },
        }
    }

    /// 用于日志记录/调试的标记角色鉴别器（follower/candidate/
    /// leader) 而不暴露角色有效负载。
    /// 原因：调用者（指标、集群包装器）需要一个便宜、稳定的标签
    /// 用于断言和日志；暴露工会的完整角色会泄露
    /// 内部结构并导致误用。
    /// 合约：只读；反映当前的角色。永远不会失败。
    /// 互动：源自`Node.role`；无状态突变。
    pub fn roleTag(self: *const Node) RoleTag {
        return self.role;
    }

    /// 此node当前是否认为自己是leader。
    /// 为什么：集群包装器和测试需要单个谓词而不是
    /// 匹配角色联盟；领导力是提出建议和提出建议的大门
    /// 线性化读取。
    /// 合约：只读； true iff 角色 == .leader。永远不会失败。
    /// 交互：被`Cluster.leader()`用来检测裂脑。
    pub fn isLeader(self: *const Node) bool {
        return self.role == .leader;
    }

    /// 已知leader id，如果有的话（前导时为self）。
    pub fn leaderId(self: *const Node) ?NodeID {
        return switch (self.role) {
            .follower => |f| f.leader,
            .candidate => null,
            .leader => self.id,
        };
    }

    /// Voter THIS node 当前配置的计数。仅当
    /// 它实际上是一个voter：删除/加入node不得使
    /// majority 它计算（或簇大小参考助手使用）。
    pub fn clusterSize(self: *const Node) usize {
        return self.peers.len + @intFromBool(self.voter_addrs.contains(self.id));
    }

    fn majority(self: *const Node) usize {
        return self.clusterSize() / 2 + 1;
    }

    fn randBelow(self: *Node, n: u32) u32 {
        std.debug.assert(n > 0);
        var x = self.rng;
        x ^= x >> 12;
        x ^= x << 25;
        x ^= x >> 27;
        self.rng = x;
        const v = x *% 2685821657736338717;
        return @intCast(v % n);
    }

    fn drawElectionTimeout(self: *Node) u32 {
        const span = self.config.election_timeout_max_ms - self.config.election_timeout_min_ms;
        return self.config.election_timeout_min_ms + self.randBelow(span);
    }

    fn resetElectionTimer(self: *Node) void {
        switch (self.role) {
            .follower => |*f| {
                f.election_deadline_ms = self.now_ms + @as(i64, self.drawElectionTimeout());
            },
            .candidate => |*c| {
                c.election_deadline_ms = self.now_ms + @as(i64, self.drawElectionTimeout());
            },
            .leader => {},
        }
    }

    fn send(self: *Node, to: NodeID, msg: Message) !void {
        try self.outbox.append(self.allocator, .{ .from = self.id, .to = to, .term = self.term, .message = msg });
    }

    fn broadcast(self: *Node, msg_fn: anytype) !void {
        for (self.peers) |p| try self.send(p, try msg_fn(p));
    }

    /// 将发件箱移出以便运输； node 开始了一个新的。
    pub fn takeOutbox(self: *Node) std.ArrayList(Envelope) {
        const out = self.outbox;
        self.outbox = .empty;
        return out;
    }

    /// 将已完成的客户响应移出以供使用。
    pub fn takeResponses(self: *Node) std.ArrayList(ClientResponse) {
        const out = self.responses;
        self.responses = .empty;
        return out;
    }

    /// 将一个远程 envelope 发送到收件箱（传输移动所有权）。
    pub fn receive(self: *Node, env: Envelope) !void {
        try self.inbox.append(self.allocator, env);
    }

    /// 回复客户端：本地完成，或发送至`reply_to`。
    fn respond(self: *Node, reply_to: NodeID, id: RequestID, response: Response) !void {
        if (reply_to == types.local_client or reply_to == self.id) {
            try self.responses.append(self.allocator, .{ .id = id, .response = response });
        } else {
            try self.send(reply_to, .{ .client_response = .{ .reply_to = reply_to, .id = id, .response = response } });
        }
    }

    /// 一个确定性步骤：清空收件箱，然后运行角色计时器。
    /// 在墙壁/逻辑时间 `now_ms` 上前进一步（每
    /// 调用者：模拟器逻辑时钟，TCP驱动程序挂钟）。全部
    /// 选举/heartbeat 决策与此进行比较——绝不与
    /// 滴答计数器 - 因此生产时间仅取决于泵的节奏
    /// 遇见`Config.tick_ms`，永远不会以循环速度。
    pub fn tick(self: *Node, now_ms: i64) !void {
        self.now_ms = now_ms;
        while (self.inbox.items.len > 0) {
            var env = self.inbox.orderedRemove(0);
            defer env.deinit(self.allocator);
            try self.onMessage(&env);
        }
        switch (self.role) {
            .follower => {
                const f = &self.role.follower;
                // 删除的节点从不campaign（参见isVoter）：重绘
                // 截止日期，而不是开始只能搅动的选举。
                if (now_ms >= f.election_deadline_ms) {
                    if (!self.isVoter()) {
                        self.resetElectionTimer();
                    } else {
                        try self.startElection();
                    }
                }
            },
            .candidate => {
                const c = &self.role.candidate;
                if (now_ms >= c.election_deadline_ms) {
                    // 删除了中期候选资格（conf 条目在
                    // 活动）：活动只会影响条款和
                    // 破坏此node不再属于的集群。
                    if (!self.isVoter()) {
                        try self.stepDownSameTerm();
                    } else {
                        try self.startElection();
                    }
                }
            },
            .leader => {
                const l = &self.role.leader;
                if (now_ms - l.last_heartbeat_ms >= self.config.heartbeat_interval_ms) {
                    l.last_heartbeat_ms = now_ms;
                    try self.broadcastHeartbeat();
                }
            },
        }
    }

    fn onMessage(self: *Node, env: *Envelope) !void {
        // 客户端流量是应用程序级中继，而不是 Raft term
        // 声明：转发器的陈旧term绝不能默默地丢弃它（
        // 原始错误搁浅转发请求，直到客户端给出
        // 向上），并且继电器上较高的 term 不得丢弃接收器。
        // 下面的角色调度还是决定谁来回答；陈旧的领导者
        // 无论如何都无法完成quorum工作（参见advanceCommit/ReadIndex）。
        switch (env.message) {
            .client_request, .client_response => {},
            else => {
                if (env.term < self.term) return; // 陈旧：掉落
                if (env.term > self.term) try self.stepDown(env.term);
            },
        }
        switch (self.role) {
            .follower => try self.onFollowerMessage(env),
            .candidate => try self.onCandidateMessage(env),
            .leader => try self.onLeaderMessage(env),
        }
    }

    /// 在新的term中退到无领导的follower，中止一切
    /// 与旧的 term 绑定（挂起的写入/读取、转发的请求）。
    fn stepDown(self: *Node, term: Term) !void {
        std.debug.assert(term >= self.term);
        self.term = term;
        self.voted_for = null;
        try persist.saveHardState(self.store, self.allocator, term, null);
        try self.abortPending();
        self.deinitRole();
        self.role = .{
            .follower = .{ .leader = null, .election_deadline_ms = 0, .forwarded = .empty },
        };
        self.resetElectionTimer();
    }

    /// 在同一 term 内对竞争的 leader/candidate 主张下台。
    /// Term 和投票被保留（我们可能已经对此term 进行了投票）。
    fn stepDownSameTerm(self: *Node) !void {
        try self.abortPending();
        self.deinitRole();
        self.role = .{
            .follower = .{ .leader = null, .election_deadline_ms = 0, .forwarded = .empty },
        };
        self.resetElectionTimer();
    }

    /// 通过客户端可见的中止来中止与当前角色/term 相关的所有内容。
    fn abortPending(self: *Node) !void {
        switch (self.role) {
            .follower => |*f| {
                var it = f.forwarded.keyIterator();
                while (it.next()) |id| {
                    try self.completeClient(types.local_client, id.*, .{ .err = .abort });
                    self.metrics.client_aborts += 1;
                }
                f.forwarded.clearRetainingCapacity();
            },
            .candidate => {},
            .leader => |*l| {
                var wit = l.pending_writes.iterator();
                while (wit.next()) |kv| {
                    try self.completeClient(kv.value_ptr.reply_to, kv.value_ptr.id, .{ .err = .abort });
                    self.metrics.client_aborts += 1;
                }
                l.pending_writes.clearRetainingCapacity();
                for (l.pending_reads.items) |*r| {
                    try self.completeClient(r.reply_to, r.id, .{ .err = .abort });
                    self.metrics.client_aborts += 1;
                    self.allocator.free(r.command);
                }
                l.pending_reads.clearRetainingCapacity();
                l.snapshot_inflight.clearRetainingCapacity();
            },
        }
    }

    /// Campaign 领导力：碰撞term、自我投票、征求同行投票。
    fn startElection(self: *Node) !void {
        try self.abortPending();
        self.metrics.elections_started += 1;
        self.term += 1;
        self.voted_for = self.id;
        try persist.saveHardState(self.store, self.allocator, self.term, self.id);
        self.deinitRole();
        self.role = .{
            .candidate = .{ .votes = .empty, .election_deadline_ms = 0 },
        };
        try self.role.candidate.votes.put(self.allocator, self.id, {});
        self.resetElectionTimer();
        for (self.peers) |p| {
            try self.send(p, .{ .campaign = .{ .last_index = self.log.lastIndex(), .last_term = self.log.lastTerm() } });
        }
        try self.checkElectionWon();
    }

    fn checkElectionWon(self: *Node) !void {
        const votes = switch (self.role) {
            .candidate => |*c| c.votes.count(),
            else => return,
        };
        // 被删除的 candidate 绝不能凭借过时的选票获胜（同级
        // 尚未应用删除可能仍已投票）：获胜
        // 门检查当前的会员资格，而不仅仅是计数。投票保留
        // 清除后，tick() 将其恢复为follower。
        if (!self.isVoter()) return;
        if (votes >= self.majority()) try self.becomeLeader();
    }

    fn becomeLeader(self: *Node) !void {
        std.debug.assert(self.role == .candidate);
        self.metrics.elections_won += 1;
        var progress = std.AutoHashMapUnmanaged(NodeID, Progress){};
        errdefer progress.deinit(self.allocator);
        for (self.peers) |p| {
            try progress.put(self.allocator, p, .{
                .match_index = 0,
                .next_index = self.log.lastIndex() + 1,
                .read_ack = 0,
            });
        }
        self.deinitRole();
        self.role = .{
            .leader = .{
                .progress = progress,
                .pending_writes = .empty,
                .pending_reads = .empty,
                .snapshot_inflight = .empty,
                .read_seq = 0,
                .last_heartbeat_ms = 0,
            },
        };
        // Commit 新term (§5.4.2) 中的noop 并立即宣布。
        _ = try self.appendAndReplicate(null);
        try self.advanceCommit();
        try self.broadcastHeartbeat();
        // 刚刚宣布：下一个 heartbeat 从现在起整整间隔一次。
        self.role.leader.last_heartbeat_ms = self.now_ms;
    }

    /// 在当前term处追加一个条目，持久化它，并急切地推送它
    /// 给每一个同行。返回条目index。
    ///
    /// 准入控制（所有客户端的单一阻塞点写入 -
    /// 直接提议和转发请求汇聚于此）：过大或
    /// 保留前缀命令在执行任何操作之前都会被拒绝 LOUDLY
    /// 附加或保留。另一种选择——追加然后失败
    /// 复制 — 永远停止 commit index 且客户端不可见
    /// 错误。
    fn appendAndReplicate(self: *Node, command: ?[]const u8) !Index {
        std.debug.assert(self.role == .leader);
        if (command) |c| {
            if (c.len > self.config.max_command_bytes) return error.CommandTooLarge;
            // 第一个字节保留用于内部log 记录（成员资格）。
            // 伪造的前缀重启后会被误读，所以拒绝
            // 在唯一的门处，用户字节进入。
            if (c.len > 0 and c[0] == types.reserved_cmd_byte) return error.ReservedCommand;
        }
        const idx = try self.log.append(self.term, command);
        const stored = self.log.get(idx).?;
        try persist.writeLogEntry(self.store, self.allocator, stored);
        for (self.peers) |p| try self.replicateTo(p);
        // 故意NOT 提前commit index：呼叫者必须
        // 注册挂起的客户端状态FIRST，因为单个node（或
        // 已经达到法定人数) commit 在内部同步应用
        // advanceCommit - 并且应用可以降低leader（它自己的
        // 已提交删除）。先注册再提前留住每一位客户
        // 完全按照完成它的路径回答。
        return idx;
    }

    /// Apply COMMITTED conf 条目：改变成员资格，保留它，修复
    /// leader 跟踪。在每个 node（leader 和关注者）上运行
    /// 相同的 log 位置，因此配置确定性地收敛。绝不
    /// 触及用户状态机（配置为Raft级状态）。
    fn applyConfChange(self: *Node, index: Index, cf: *const types.ConfChange) !void {
        // 单调性守卫：snapshot可能已经携带了NEWER
        // 配置比此条目（在安装时采用更高的
        // voters_index);之后重播旧条目不得
        // 回归成员资格（e.g。重新删除重新添加的node）。适用
        // 否则严格向前，所以这只会触发
        // snapshot-混合路径 - 并使重新应用成为安全的无操作。
        if (index <= self.voters_index) return;
        switch (cf.op) {
            .add => {
                const gop = try self.voter_addrs.getOrPut(self.allocator, cf.node);
                if (!gop.found_existing) {
                    gop.value_ptr.* = try self.allocator.dupe(u8, cf.addr);
                } else {
                    // 通过单调性守卫（leader
                    // 拒绝AlreadyVoter，相同-index 重播跳过上面) —
                    // 幂等刷新而不是出错，所以未来
                    // 呼叫者放松任一检查保持完整。
                    self.allocator.free(gop.value_ptr.*);
                    gop.value_ptr.* = try self.allocator.dupe(u8, cf.addr);
                }
            },
            .remove => {
                if (self.voter_addrs.fetchRemove(cf.node)) |kv| {
                    self.allocator.free(kv.value);
                }
                // 出于相同的重播原因，幂等（删除此 node
                // 已经应用的是无操作，而不是损坏）。
            },
        }
        try self.rebuildPeers();
        self.voters_index = index;
        // 坚持BEFORE修复leader跟踪：两者之间的崩溃
        // 恢复选民（权威）并重建其余的。
        {
            const vs = try self.voters(self.allocator);
            defer freeVoters(self.allocator, vs);
            try persist.saveVoters(self.store, self.allocator, index, vs);
        }
        // Candidate 票是在旧配置下投的：全部放弃
        // （被删除的 node 的剩余选票绝不能选举任何人，并且
        // 新鲜的majority必须重新证明）。领导人不持有选票。
        if (self.role == .candidate) {
            var c = &self.role.candidate;
            c.votes.clearRetainingCapacity();
        }
        if (self.role == .leader) {
            const l = &self.role.leader;
            // 删除对已删除同伴的跟踪（他们的响应，如果有的话）
            // 仍然到达，通过 getPtr-miss 被忽略 - 与未知相同）。
            var it = l.progress.keyIterator();
            var drop: std.ArrayList(NodeID) = .empty;
            defer drop.deinit(self.allocator);
            while (it.next()) |pid| {
                if (!self.voter_addrs.contains(pid.*)) try drop.append(self.allocator, pid.*);
            }
            for (drop.items) |pid| {
                _ = l.progress.remove(pid);
                _ = l.snapshot_inflight.remove(pid);
            }
            // 新选民的种子跟踪（以前从未复制过）：
            // 从 log 基地开始，这样他们就可以接收 FULL 历史记录 — 通过
            // snapshot 当前缀被压缩时（replicateTo 需要
            // snapshot 分支用于下一个 <= 基础），否则通过条目
            // （基数 0 锚定在 index 1；下一个 0 将触发 snapshot
            // 没有图像的分支和损坏 - 复制失败）。
            // 现有的同行保持他们的进度（永远不会重置：那会
            // 重新发送整个log并停止commit中值）。
            const fresh_next: Index = if (self.log.base_index == 0) 1 else self.log.base_index;
            for (self.peers) |p| {
                if (!l.progress.contains(p)) {
                    try l.progress.put(self.allocator, p, .{
                        .match_index = 0,
                        .next_index = fresh_next,
                        .read_ack = 0,
                    });
                }
            }
            // 刚刚删除ITSELF的leader立即下台：它
            // 不再是voter并且不能再次领导（或campaign）。
            // 剩余的客户端工作被客户端可见地中止（条目
            // 完成此删除的内容由 applyCommitted 取出
            // BEFORE 这个调用，所以它的提议者仍然获得成功）。
            if (!self.isVoter()) {
                try self.abortPending();
                self.deinitRole();
                self.role = .{
                    .follower = .{ .leader = null, .election_deadline_ms = 0, .forwarded = .empty },
                };
                self.resetElectionTimer();
            }
        }
    }

    /// 客户端写入入口点（本地）。非领导拒绝；安全带
    /// 路线。由 RequestID 进行重复数据删除：重试已完成的请求重播
    /// 缓存的结果（相同index）而不附加；重试，同时
    /// 原件正在飞行中被大声拒绝（参见`dedupBegin`）。
    pub fn propose(self: *Node, command: []const u8, reply_to: NodeID, id: RequestID) !Index {
        if (self.role != .leader) return error.NotLeader;
        switch (try self.dedupBegin(id)) {
            .fresh => {},
            .in_flight => return error.RequestInFlight,
            .done => |r| {
                switch (r) {
                    .write => |b| {
                        const idx: Index = if (b.len >= 8) std.mem.readInt(u64, b[0..8], .little) else 0;
                        try self.respond(reply_to, id, r);
                        return idx;
                    },
                    .err => |e| {
                        try self.respond(reply_to, id, r);
                        return switch (e) {
                            .abort => error.Aborted,
                            .not_leader => error.NotLeader,
                        };
                    },
                    .read, .status => {
                        var m = r;
                        m.deinit(self.allocator);
                        return error.RequestIdReused;
                    },
                }
            },
        }
        errdefer self.dedupCancel(id);
        const idx = try self.appendAndReplicate(command);
        try self.role.leader.pending_writes.put(self.allocator, idx, .{ .reply_to = reply_to, .id = id });
        try self.advanceCommit();
        return idx;
    }

    /// 成员资格更改入口点（仅leader）：仅附加一个
    /// voter 作为复制的 log 条目添加/删除。单步纪律
    /// （etcd 风格）：任何地方最多可以存在一个 UNAPPLIED conf 条目 —
    /// 否则，重叠多数可以选出两名领导人。所有其他
    /// 拒绝是客户可见的响亮错误（绝不是无声的分歧）：
    /// - NotLeader / NotVoter（leader 在飞行途中自行移除，仍然存在
    /// leader 直到删除提交 - 允许同时提议）
    /// - AlreadyVoter / NotVoter(目标) / LastVoter / InvalidNode
    /// - ConfChangeInFlight（之前的conf条目尚未应用）
    /// 该条目像任何其他条目一样提交（旧majority首先 - 连续
    /// 单步配置总是重叠，因此可以保证进度），
    /// 然后在`applyConfChange` 中激活。
    pub fn proposeConfChange(self: *Node, op: types.ConfOp, node: NodeID, addr: []const u8, reply_to: NodeID, id: RequestID) !Index {
        if (self.role != .leader) return error.NotLeader;
        if (node == 0) return error.InvalidNode;
        if (addr.len > types.max_conf_addr) return error.InvalidNode;
        const member = node == self.id or self.isVoterMember(node);
        switch (op) {
            .add => {
                if (member) return error.AlreadyVoter;
                if (addr.len == 0) return error.InvalidNode;
            },
            .remove => {
                if (!member) return error.NotVoter;
                if (addr.len != 0) return error.InvalidNode;
                // 最后一个 voter 无法删除（零-voter 簇
                // 永远不能再次选择——拆卸是手动的）。
                if (self.voterCount() <= 1) return error.LastVoter;
            },
        }
        if (try self.unappliedConf()) |_| return error.ConfChangeInFlight;
        // `addr` 的所有权转移到appendConfEntry 内的log
        // 成功时（失败时由被调用者链释放）——所以，就像
        // 那里，NO errdefer 在这里：每条路径只拥有一次。
        const cf = types.ConfChange{
            .op = op,
            .node = node,
            .addr = try self.allocator.dupe(u8, addr),
        };
        const idx = try self.appendConfEntry(cf);
        try self.role.leader.pending_writes.put(self.allocator, idx, .{ .reply_to = reply_to, .id = id });
        // 可以apply 同步（已经法定）：如果此更改被删除
        // 我们，applyConfChange 下台并中止了我们未决的写入 —
        // 提议者会得到明显的中止，而不是无声的挂起。
        try self.advanceCommit();
        return idx;
    }

    /// 正确，当且仅当 `node` 当前是 voter（自计数）。
    fn isVoterMember(self: *const Node, node: NodeID) bool {
        if (node == self.id) return self.isVoter();
        for (self.peers) |p| {
            if (p == node) return true;
        }
        return false;
    }

    /// 当前voter 计数（自包含当且仅当voter）。
    fn voterCount(self: *const Node) usize {
        return self.voter_addrs.count();
    }

    /// Index 最旧的未应用 conf 条目（如果有）（单次航班
    /// 检查proposeConfChange）。
    fn unappliedConf(self: *Node) !?Index {
        var idx = self.applied_index + 1;
        const last = self.log.lastIndex();
        while (idx <= last) : (idx += 1) {
            const e = self.log.get(idx) orelse return error.Corruption;
            if (e.conf != null) return idx;
        }
        return null;
    }

    /// 在当前term处追加conf条目（入场双胞胎
    /// appendAndReplicate 表示配置路径）。所有权转移至
    /// log 表示成功；失败时，被调用者会自行释放所有内容 -
    /// 所以NO调用者errdefer在这里（它会双重释放）。已经成型
    /// 由调用者验证并在编码时重新验证。
    fn appendConfEntry(self: *Node, cf: types.ConfChange) !Index {
        std.debug.assert(self.role == .leader);
        const idx = try self.log.appendConf(self.term, cf);
        const stored = self.log.get(idx).?;
        try persist.writeLogEntry(self.store, self.allocator, stored);
        for (self.peers) |p| try self.replicateTo(p);
        return idx;
    }

    /// 客户端读取入口点（本地）：ReadIndex流。非领导拒绝。
    /// 像 `propose` 一样进行重复数据删除（重试读取会重播其缓存的字节）。
    pub fn clientRead(self: *Node, command: []const u8, reply_to: NodeID, id: RequestID) !void {
        if (self.role != .leader) return error.NotLeader;
        switch (try self.dedupBegin(id)) {
            .fresh => {},
            .in_flight => return error.RequestInFlight,
            .done => |r| {
                try self.respond(reply_to, id, r);
                return;
            },
        }
        errdefer self.dedupCancel(id);
        const l = &self.role.leader;
        l.read_seq += 1;
        const cmd = try self.allocator.dupe(u8, command);
        errdefer self.allocator.free(cmd);
        try l.pending_reads.append(self.allocator, .{ .seq = l.read_seq, .reply_to = reply_to, .id = id, .command = cmd });
        for (self.peers) |p| try self.send(p, .{ .read = .{ .seq = l.read_seq } });
        if (self.peers.len == 0) try self.advanceReads();
    }

    /// 客户端状态入口点（本地）：由leader 立即提供服务。
    pub fn clientStatus(self: *Node, reply_to: NodeID, id: RequestID) !void {
        if (self.role != .leader) return error.NotLeader;
        try self.respond(reply_to, id, .{ .status = .{
            .leader = self.id,
            .term = self.term,
            .commit_index = self.log.commit_index,
            .applied_index = self.applied_index,
        } });
    }

    fn broadcastHeartbeat(self: *Node) !void {
        std.debug.assert(self.role == .leader);
        std.debug.assert(self.log.lastTerm() == self.term or self.log.lastIndex() == self.log.base_index);
        self.metrics.heartbeats_sent += @as(u64, self.peers.len);
        const l = &self.role.leader;
        for (self.peers) |p| {
            try self.send(p, .{ .heartbeat = .{
                .last_index = self.log.lastIndex(),
                .commit_index = self.log.commit_index,
                .read_seq = l.read_seq,
            } });
        }
    }

    /// 将条目（或snapshot）推送到一个对等点的`next_index`。
    fn replicateTo(self: *Node, peer: NodeID) !void {
        const l = &self.role.leader;
        const prog = l.progress.getPtr(peer) orelse return;
        // 仅当对等方滞后或需要探测时才发送；心跳覆盖了其余的部分。
        if (prog.next_index > self.log.lastIndex() + 1) prog.next_index = self.log.lastIndex() + 1;
        const caught_up = prog.next_index == self.log.lastIndex() + 1 and prog.match_index == self.log.lastIndex();
        if (caught_up) return;
        if (prog.next_index <= self.log.base_index) {
            // 重试过时的飞行快照：标记仅在
            // 响应，因此丢失的图像将永远楔入该对等点。
            // 实时传输保持不变（没有重复的洪水）。
            if (l.snapshot_inflight.get(peer)) |inflight| {
                if (self.now_ms - inflight.sent_ms < self.config.snapshot_retry_ms) return;
            }
            var snap = (try persist.loadSnapshot(self.store, self.allocator)) orelse return error.Corruption;
            defer snap.deinit(self.allocator);
            try l.snapshot_inflight.put(self.allocator, peer, .{ .last_index = snap.last_index, .sent_ms = self.now_ms });
            const data = try self.allocator.dupe(u8, snap.data);
            errdefer self.allocator.free(data);
            // 会员资格不断增加：更喜欢图像自己的选民
            // （生成于 voters_index <= snap.last — 正是配置
            // 产生这种状态）；预会员图像包含
            // 无，因此回退到 leader 的当前集合而不是
            // 将 follower 搁浅在空配置上。
            const send_voters: []types.Voter = if (snap.voters.len > 0)
                try dupeVoters(self.allocator, snap.voters)
            else blk: {
                const vs = try self.voters(self.allocator);
                break :blk vs;
            };
            errdefer {
                for (send_voters) |*v| v.deinit(self.allocator);
                self.allocator.free(send_voters);
            }
            const send_voters_index: Index = if (snap.voters.len > 0) snap.voters_index else self.voters_index;
            try self.send(peer, .{ .snapshot = .{
                .last_index = snap.last_index,
                .last_term = snap.last_term,
                .data = data,
                .voters = send_voters,
                .voters_index = send_voters_index,
            } });
            self.metrics.snapshots_sent += 1;
            return;
        }
        const base_idx = prog.next_index - 1;
        const base_term: Term = if (base_idx == 0)
            0
        else if (base_idx == self.log.base_index)
            self.log.base_term
        else if (self.log.get(base_idx)) |e|
            e.term
        else
            return error.Corruption;
        const end = @min(prog.next_index + self.config.max_append_entries, self.log.lastIndex() + 1);
        var entries: std.ArrayList(Entry) = .empty;
        errdefer {
            for (entries.items) |*e| e.deinit(self.allocator);
            entries.deinit(self.allocator);
        }
        // 字节预算以及计数上限（请参阅配置）：估计为
        // 有效负载+固定的每个条目开销（index/term/标签/长度）。这
        // 即使超出预算，第一个条目也总是会发货——入场控制
        // 保证它适合单独的框架，并且进步决不能停滞。
        // （确切的编码大小只有在编码后才知道；估计是
        // 故意保守，所以真实的帧保持在上限之下。）
        const entry_overhead: usize = 64;
        var budgeted: usize = 0;
        var idx = prog.next_index;
        while (idx < end) : (idx += 1) {
            const e = self.log.get(idx) orelse return error.Corruption;
            const e_size = (if (e.command) |c| c.len else 0) + entry_overhead;
            if (idx > prog.next_index and budgeted + e_size > self.config.max_append_bytes) break;
            budgeted += e_size;
            try entries.append(self.allocator, try e.clone(self.allocator));
        }
        try self.send(peer, .{ .append = .{
            .base_index = base_idx,
            .base_term = base_term,
            .entries = try entries.toOwnedSlice(self.allocator),
        } });
        self.metrics.appends_sent += 1;
        // 乐观地看到 ACTUALLY 发送的内容（idx，不是计数
        // 上限结束：字节预算分割发送更少）；拒绝后回归。
        prog.next_index = idx;
    }

    /// 将commit index 前进至majority 中位数（仅限当前-term）。
    fn advanceCommit(self: *Node) !void {
        std.debug.assert(self.role == .leader);
        const l = &self.role.leader;
        var matches: std.ArrayList(Index) = .empty;
        defer matches.deinit(self.allocator);
        try matches.append(self.allocator, self.log.lastIndex());
        var it = l.progress.valueIterator();
        while (it.next()) |p| try matches.append(self.allocator, p.match_index);
        util.sortU64(matches.items);
        // 中位数下限：存在于majority（中位数上限过度提交
        // 对于偶数簇大小，e.g。两个node“quorum”）。
        const median = matches.items[(matches.items.len - 1) / 2];
        if (median > self.log.commit_index) {
            const e = self.log.get(median) orelse return;
            if (e.term != self.term) return; // §5.4.2：仅当前term条目
            self.log.commit(median);
            try persist.saveCommit(self.store, self.allocator, median, self.term);
        }
        try self.applyCommitted();
    }

    /// Apply 按顺序新提交的条目，完成客户端写入。
    fn applyCommitted(self: *Node) !void {
        while (self.applied_index < self.log.commit_index) {
            const next = self.applied_index + 1;
            const e = self.log.get(next) orelse break; // 压实； snapshot 覆盖它
            // 成员资格将 apply 更改为 node 本身，而不是更改为
            // 用户状态机（并完成提议者的写入
            // Applied-index 结果，就像普通写入一样）。
            if (e.conf) |*cf| {
                try e.validate();
                // 获取待处理的写入BEFORE应用：a leader
                // 移除ITSELF在applyConfChange内部的台阶，撕裂
                // leader 角色（及其待定的地图）向下 — 它自己的
                // 提议者仍必须获得承诺的-index 成功。
                const own = if (self.role == .leader)
                    self.role.leader.pending_writes.fetchRemove(next)
                else
                    null;
                try self.applyConfChange(next, cf);
                self.applied_index = next;
                self.metrics.entries_applied += 1;
                if (own) |kv| {
                    var out: [8]u8 = undefined;
                    std.mem.writeInt(u64, &out, next, .little);
                    const res = try self.allocator.dupe(u8, &out);
                    errdefer self.allocator.free(res);
                    try self.completeClient(kv.value.reply_to, kv.value.id, .{ .write = res });
                }
                continue;
            }
            const res = self.sm.apply(self.sm.ctx, e) catch |err| {
                // 确定性机器一定不能失败；失败仍然算数
                // 应用（toydb）并中止客户端（防御性）。
                std.log.warn("state machine apply failed at index {d}: {s}", .{ next, @errorName(err) });
                self.applied_index = next;
                self.metrics.entries_applied += 1;
                if (self.role == .leader) {
                    if (self.role.leader.pending_writes.fetchRemove(next)) |kv| {
                        try self.completeClient(kv.value.reply_to, kv.value.id, .{ .err = .abort });
                    }
                }
                continue;
            };
            self.applied_index = next;
            self.metrics.entries_applied += 1;
            if (self.role == .leader) {
                if (self.role.leader.pending_writes.fetchRemove(next)) |kv| {
                    try self.completeClient(kv.value.reply_to, kv.value.id, .{ .write = res });
                } else {
                    self.allocator.free(res);
                }
            } else {
                self.allocator.free(res);
            }
        }
        try self.maybeSnapshot();
    }

    /// 确认序列达到quorum (ReadIndex) 的排队读取。
    fn advanceReads(self: *Node) !void {
        const l = &self.role.leader;
        var acks: std.ArrayList(ReadSequence) = .empty;
        defer acks.deinit(self.allocator);
        try acks.append(self.allocator, l.read_seq); // leader 本身计数
        var it = l.progress.valueIterator();
        while (it.next()) |p| try acks.append(self.allocator, p.read_ack);
        util.sortU64(acks.items);
        // 中位数较低，majority 参数与 advanceCommit 相同。
        const quorum = acks.items[(acks.items.len - 1) / 2];
        var kept: std.ArrayList(PendingRead) = .empty;
        defer kept.deinit(self.allocator);
        for (l.pending_reads.items) |*r| {
            if (r.seq > quorum) {
                try kept.append(self.allocator, .{ .seq = r.seq, .reply_to = r.reply_to, .id = r.id, .command = r.command });
                continue;
            }
            // 仅当commit属于此term并被应用时才服务。
            const commit_term: Term = if (self.log.commit_index == 0)
                self.term
            else if (self.log.get(self.log.commit_index)) |e|
                e.term
            else
                self.term;
            if (commit_term != self.term or self.applied_index < self.log.commit_index) {
                try kept.append(self.allocator, .{ .seq = r.seq, .reply_to = r.reply_to, .id = r.id, .command = r.command });
                continue;
            }
            const out = self.sm.read(self.sm.ctx, r.command) catch |err| {
                std.log.warn("state machine read failed: {s}", .{@errorName(err)});
                try self.completeClient(r.reply_to, r.id, .{ .err = .abort });
                self.allocator.free(r.command);
                continue;
            };
            try self.completeClient(r.reply_to, r.id, .{ .read = out });
            self.metrics.reads_served += 1;
            self.allocator.free(r.command);
        }
        l.pending_reads.clearRetainingCapacity();
        try l.pending_reads.appendSlice(self.allocator, kept.items);
    }

    /// Snapshot 应用的前缀一旦超过阈值。
    fn maybeSnapshot(self: *Node) !void {
        const threshold = self.config.snapshot_threshold;
        if (threshold == 0) return;
        if (self.log.lastIndex() - self.log.base_index < threshold) return;
        if (self.applied_index <= self.log.base_index) return;
        const data = try self.sm.takeSnapshot(self.sm.ctx, self.allocator);
        defer self.allocator.free(data);
        const term_at: Term = if (self.applied_index == self.log.base_index)
            self.log.base_term
        else if (self.log.get(self.applied_index)) |e|
            e.term
        else
            return; // 同时压实；稍后重试
        var snap = persist.Snapshot{ .last_index = self.applied_index, .last_term = term_at, .data = data };
        // 该图像带有CURRENT 选民（在voters_index 制作，
        // 总是<=应用==snap.last这里）：一个重新加入的follower，其
        // conf 压缩后的条目仍然集中在实时配置上
        // 而不是在陈旧的产品上翻来覆去（请参阅安装路径）。
        // saveSnapshot 同步编码并且不保留任何内容。
        snap.voters = try self.voters(self.allocator);
        defer persist.freeVoters(self.allocator, snap.voters);
        snap.voters_index = self.voters_index;
        try persist.saveSnapshot(self.store, self.allocator, &snap);
        const old_base = self.log.base_index;
        self.log.compact(self.applied_index, term_at);
        try persist.deleteLogRange(self.store, self.allocator, old_base + 1, self.applied_index);
    }

    // -- 角色派遣----------------------------------------------------------------

    fn onFollowerMessage(self: *Node, env: *Envelope) !void {
        const f = &self.role.follower;
        switch (env.message) {
            .campaign => |c| {
                // 被删除的节点永远不会授予投票权（过时的节点可能会
                // 否则选举他们重新担任领导职务）。快速否认
                // 不触及硬状态（否认不会持续）。
                const grant = self.isVoter() and (self.voted_for == null or self.voted_for.? == env.from) and
                    (c.last_term > self.log.lastTerm() or
                        (c.last_term == self.log.lastTerm() and c.last_index >= self.log.lastIndex()));
                if (grant) {
                    self.voted_for = env.from;
                    try persist.saveHardState(self.store, self.allocator, self.term, env.from);
                    self.resetElectionTimer();
                    try self.send(env.from, .{ .campaign_response = .{ .vote = true } });
                } else {
                    try self.send(env.from, .{ .campaign_response = .{ .vote = false } });
                }
            },
            .heartbeat => |h| {
                if (f.leader) |known| {
                    if (known != env.from) return; // 竞争相同-term leader：忽略
                } else {
                    f.leader = env.from;
                }
                self.resetElectionTimer();
                if (!self.log.has(h.last_index, self.term)) {
                    // 发散或滞后：报告不匹配（leader 会赶上我们）。
                    try self.send(env.from, .{ .heartbeat_response = .{ .match_index = 0, .read_seq = h.read_seq } });
                    return;
                }
                const commit_to = @min(h.commit_index, h.last_index);
                if (commit_to > self.log.commit_index) {
                    self.log.commit(commit_to);
                    try persist.saveCommit(self.store, self.allocator, commit_to, self.term);
                }
                try self.applyCommitted();
                try self.send(env.from, .{ .heartbeat_response = .{ .match_index = h.last_index, .read_seq = h.read_seq } });
            },
            .append => |*a| {
                if (f.leader) |known| {
                    if (known != env.from) return;
                } else {
                    f.leader = env.from;
                }
                self.resetElectionTimer();
                if (a.base_index != 0 and !self.log.has(a.base_index, a.base_term)) {
                    const reject = @min(a.base_index, self.log.lastIndex() + 1);
                    try self.send(env.from, .{ .append_response = .{ .match_index = 0, .reject_index = reject } });
                    return;
                }
                const old_last = self.log.lastIndex();
                try self.log.splice(a.base_index + 1, a.entries);
                if (self.log.lastIndex() > old_last) {
                    try persist.writeLogEntries(self.store, self.allocator, self.log.entries.items[old_last - self.log.base_index ..]);
                }
                if (self.log.lastIndex() < old_last) {
                    try persist.deleteLogRange(self.store, self.allocator, self.log.lastIndex() + 1, old_last);
                }
                try self.send(env.from, .{ .append_response = .{ .match_index = self.log.lastIndex(), .reject_index = 0 } });
            },
            .read => |r| {
                // 只有后面的 leader 才会得到确认。
                if (f.leader != null and f.leader.? == env.from) {
                    try self.send(env.from, .{ .read_response = .{ .seq = r.seq } });
                }
            },
            .snapshot => |*s| {
                if (f.leader) |known| {
                    if (known != env.from) return;
                } else {
                    f.leader = env.from;
                }
                self.resetElectionTimer();
                if (s.last_index <= self.log.commit_index) {
                    try self.send(env.from, .{ .snapshot_response = .{ .ok = true } });
                    return;
                }
                var snap = persist.Snapshot{ .last_index = s.last_index, .last_term = s.last_term, .data = s.data };
                try persist.saveSnapshot(self.store, self.allocator, &snap);
                const old_base = self.log.base_index;
                // 重置 snapshot 基数周围的内存中 log。
                for (self.log.entries.items) |*e| e.deinit(self.allocator);
                self.log.entries.clearRetainingCapacity();
                self.log.base_index = s.last_index;
                self.log.base_term = s.last_term;
                if (self.log.commit_index < s.last_index) {
                    self.log.commit_index = s.last_index;
                    try persist.saveCommit(self.store, self.allocator, s.last_index, s.last_term);
                }
                try persist.deleteLogRange(self.store, self.allocator, old_base + 1, s.last_index);
                try self.sm.installSnapshot(self.sm.ctx, s.data);
                self.applied_index = s.last_index;
                // 采纳 snapshot 的会员资格，前提是它是实时的且位于
                // 至少像我们的一样新：安装旧的配置会
                // 回归（并重新选择流失）；空列表意味着
                // 预会员形象 — 保留我们自己的一套（切勿采用
                // 空配置：零voter node 永远不会再投票）。
                // 较新的本地提交配置随后以 log 形式到达
                // 条目仍然按顺序apply（除了单调性保护之外，
                // 相同-index 重播无害地跳过）。
                if (s.voters.len > 0 and s.voters_index >= self.voters_index) {
                    var it = self.voter_addrs.iterator();
                    while (it.next()) |kv| self.allocator.free(kv.value_ptr.*);
                    self.voter_addrs.clearRetainingCapacity();
                    for (s.voters) |*v| {
                        if (!self.voter_addrs.contains(v.id)) {
                            try self.voter_addrs.put(self.allocator, v.id, try self.allocator.dupe(u8, v.addr));
                        }
                    }
                    try self.rebuildPeers();
                    self.voters_index = s.voters_index;
                    const vs = try self.voters(self.allocator);
                    defer freeVoters(self.allocator, vs);
                    try persist.saveVoters(self.store, self.allocator, s.voters_index, vs);
                }
                self.metrics.snapshots_installed += 1;
                try self.send(env.from, .{ .snapshot_response = .{ .ok = true } });
            },
            .client_request => |*c| {
                try self.onClientRequest(c.reply_to, c.id, &c.request);
            },
            .client_response => |*c| {
                // 仅完成我们实际转发的请求（消耗
                // 追踪）;其他任何内容都是陈旧或混乱的路由，并且是
                // 已丢弃 - 发起者已获得中止或重试路径。
                // 多跳传输永远不会出现：转发器重写reply_to
                // 他们自己，所以答案总是直接回来。
                if (f.forwarded.fetchRemove(c.id) != null) {
                    const moved = c.response;
                    c.response = .{ .err = .abort };
                    try self.completeClient(types.local_client, c.id, moved);
                }
            },
            .campaign_response, .heartbeat_response, .append_response, .read_response, .snapshot_response => {},
        }
    }

    fn onCandidateMessage(self: *Node, env: *Envelope) !void {
        switch (env.message) {
            .campaign_response => |r| {
                if (!r.vote) return;
                const c = &self.role.candidate;
                try c.votes.put(self.allocator, env.from, {});
                try self.checkElectionWon();
            },
            // 相同的term campaign 不会改变任何内容（我们已经投票支持
            // 我们自己，所以快速否认并继续等待我们自己的投票）。
            .campaign => {
                try self.send(env.from, .{ .campaign_response = .{ .vote = false } });
            },
            // 任何相同的term leader 声明都会终止候选资格。
            .heartbeat, .append, .snapshot => {
                try self.stepDownSameTerm();
                try self.onFollowerMessage(env);
            },
            .client_request => |*c| {
                try self.onClientRequest(c.reply_to, c.id, &c.request);
            },
            // 候选人什么也没完成：候选前的前锋
            // 已经中止了，现在到达的任何东西都已经过时了。
            .client_response => {},
            .heartbeat_response, .append_response, .read_response, .snapshot_response, .read => {},
        }
    }

    fn onLeaderMessage(self: *Node, env: *Envelope) !void {
        switch (env.message) {
            // 相同的term campaign 不是领导力主张（candidate
            // 赢不了：我们这次投票给自己term)，所以快否认
            // 而不是屈服于不必要的选举。
            .campaign => {
                try self.send(env.from, .{ .campaign_response = .{ .vote = false } });
            },
            // 一个相互竞争的相同term leader 主张：下台，然后跟随。
            .heartbeat, .append, .snapshot => {
                try self.stepDownSameTerm();
                try self.onFollowerMessage(env);
            },
            .heartbeat_response => |h| {
                const l = &self.role.leader;
                const prog = l.progress.getPtr(env.from) orelse return;
                if (h.read_seq > prog.read_ack) prog.read_ack = h.read_seq;
                if (h.match_index > prog.match_index) {
                    prog.match_index = h.match_index;
                    if (prog.next_index < h.match_index + 1) prog.next_index = h.match_index + 1;
                }
                try self.advanceCommit();
                if (self.role != .leader) return; // 应用我们自己的删除
                try self.advanceReads();
                try self.replicateTo(env.from);
            },
            .append_response => |r| {
                const l = &self.role.leader;
                const prog = l.progress.getPtr(env.from) orelse return;
                if (r.match_index > 0) {
                    if (r.match_index > prog.match_index) prog.match_index = r.match_index;
                    if (prog.next_index < r.match_index + 1) prog.next_index = r.match_index + 1;
                    try self.advanceCommit();
                    if (self.role != .leader) return; // 应用我们自己的删除
                    try self.advanceReads();
                    try self.replicateTo(env.from);
                } else if (r.reject_index > 0 and r.reject_index > prog.match_index) {
                    prog.next_index = @min(r.reject_index, self.log.lastIndex() + 1);
                    try self.replicateTo(env.from);
                }
            },
            .read_response => |r| {
                const l = &self.role.leader;
                const prog = l.progress.getPtr(env.from) orelse return;
                if (r.seq > prog.read_ack) prog.read_ack = r.seq;
                try self.advanceReads();
            },
            .snapshot_response => |r| {
                if (!r.ok) return; // follower 通过 heartbeat 探针重试
                const l = &self.role.leader;
                const inflight = (l.snapshot_inflight.fetchRemove(env.from) orelse return).value;
                const prog = l.progress.getPtr(env.from) orelse return;
                prog.match_index = inflight.last_index;
                prog.next_index = inflight.last_index + 1;
                try self.advanceCommit();
                if (self.role != .leader) return; // 应用我们自己的删除
                try self.advanceReads();
                try self.replicateTo(env.from);
            },
            .client_request => |*c| {
                try self.onClientRequest(c.reply_to, c.id, &c.request);
            },
            // 领导者永远不会收到合法的回应（本地完成
            // 绕过消息；转发的答案返回给转发者）。
            .client_response => {},
            .campaign_response, .read => {},
        }
    }

    /// 按角色路由一个客户端请求：leader 为其提供服务，follower 为其提供服务
    /// 使用已知的 leader 转发它（在转发器上进行重复数据删除，因此重试
    /// 在飞行中永远不会到达leader两次），其他人都会中止。
    /// 由网络message路径和本地客户端端口共享
    /// 注射器，因此两者的行为相同。
    fn onClientRequest(self: *Node, reply_to: NodeID, id: RequestID, request: *Request) !void {
        switch (self.role) {
            .leader => try self.serveClientRequest(reply_to, id, request),
            .candidate => try self.completeClient(reply_to, id, .{ .err = .abort }),
            .follower => |*f| {
                const leader = f.leader orelse {
                    try self.completeClient(reply_to, id, .{ .err = .abort });
                    return;
                };
                // 中继，而不是缓存：转发窗口内的重试是
                // 推测在飞行中并掉落（第一个答案将
                // 来）;在窗口之后它被再次转发，因为
                // 原件可能已丢失（陈旧term/丢弃
                // message) 和 leader 的 dedup 是唯一权威
                // 应用或不应用。相反，在这里缓存会破坏 id
                // 直到角色改变。将reply_to重写为我们自己：
                // leader 回答我们，我们在本地完成。
                if (f.forwarded.get(id)) |sent_ms| {
                    if (self.now_ms - sent_ms < self.config.client_timeout_ms) {
                        self.metrics.requests_deduped += 1; // 飞行中重试
                        return;
                    }
                }
                var duped = try request.clone(self.allocator);
                errdefer duped.deinit(self.allocator);
                try self.send(leader, .{ .client_request = .{ .reply_to = self.id, .id = id, .request = duped } });
                try f.forwarded.put(self.allocator, id, self.now_ms);
            },
        }
    }

    /// 本地（进程内/TCP客户端端口）入口点：行为完全相同
    /// 通过网络从`reply_to`（本地客户端）收到的请求。
    pub fn localClientRequest(self: *Node, id: RequestID, request: *Request) !void {
        try self.onClientRequest(types.local_client, id, request);
    }

    /// 本地注入请求客户端可见失败（泵端传递
    /// 失败）。重复数据删除缓存将其标记为已完成，因此重试会中止
    /// 立即返回而不是悬挂。
    pub fn abortClient(self: *Node, id: RequestID) !void {
        try self.completeClient(types.local_client, id, .{ .err = .abort });
    }

    /// 将一个客户端请求作为 leader 提供服务，并保留回复的来源。
    /// 重复的 ID 永远不会到达 log 两次：飞行中的重试是
    /// 默默地掉下来（原来的完成答案），完成的
    /// 从重复数据删除缓存重播。
    fn serveClientRequest(self: *Node, reply_to: NodeID, id: RequestID, request: *Request) !void {
        switch (request.*) {
            .write => |cmd| {
                _ = self.propose(cmd, reply_to, id) catch |err| switch (err) {
                    // 在原始执行时复制：回答a
                    // 可立即重试中止（客户端重新请求；
                    // 重复数据删除缓存最终会重播真实结果）。
                    // 无声丢弃会使 TCP 处理程序陷入困境，直到其
                    // 无故超时。
                    error.RequestInFlight => try self.respond(reply_to, id, .{ .err = .abort }),
                    else => return err,
                };
            },
            .read => |cmd| {
                self.clientRead(cmd, reply_to, id) catch |err| switch (err) {
                    error.RequestInFlight => try self.respond(reply_to, id, .{ .err = .abort }),
                    else => return err,
                };
            },
            .status => {
                try self.respond(reply_to, id, .{ .status = .{
                    .leader = self.id,
                    .term = self.term,
                    .commit_index = self.log.commit_index,
                    .applied_index = self.applied_index,
                } });
            },
        }
    }
};
