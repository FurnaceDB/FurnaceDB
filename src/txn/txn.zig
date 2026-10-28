//! Snapshot-通过公共DBAPI隔离交易（对
//! `db.zig` 只读合并访问器除外）。
//!
//! #为什么快照隔离(snapshot隔离)
//!
//! BEGIN锁住一个seq（可重复读），只写缓冲在mirror + Batch里，
//! COMMIT 一次性看到apply。这样读永远一致的过去，写不阻塞读；冲突只在
//! 提交时判定（第一个提交者获胜），而不是每次写都加锁。代价是写冲突
//! 要中止重试——但中止比死锁便宜，也比阻止吞吐高。
//!
//! # 比喻:草稿纸
//!
//! 事务是一张草稿纸：读看已提交的底稿（snapshot），只记在草稿（镜子）
//! 上;提交就是把草稿盖章归档(apply),回滚就是撕掉草稿。别人永远看不到
//! 你的草稿,直到盖章。
//!
//! 型号：BEGIN 引脚snapshot（可重复读取）；将缓冲区写入
//! 索引镜像+Batch； COMMIT 以原子方式应用批处理；
//! ROLLBACK（或删除活动`Txn`而不commit - RAII回滚）
//! 丢弃所有内容并释放snapshot。
//!
//! # 物理布局:Txn 内部状态
//!
//! 发送{
//! snap.seq : BEGIN时的DB序号（可重复读取基线）
//! batch.ops : 缓冲的点写 (set/del/merge), COMMIT 时 apply
//! 镜像： key -> MirrorOp { 基础？, 删除, 合并[] }
//! savepoints : 命名回滚点 (batch_len + 镜像深拷贝)
//! schema_seen : 表 -> 第一次看到的目录值 (DDL 冲突检测)
//! rows_written : 写过行的表集合
//!    }
//!
//! MirrorOp 折叠（具体化）：
//! 已删除=true → null (墓碑隐藏snapshot行)
//! 基 + 合并[] → 基再折叠合并（最旧的在前）
//! merges[] 无基础 → 合并 独立 assemble
//!
//! Read-your-writes：点读首先检查镜像（合并操作数
//! 将 snapshot 基与 DB 自己的合并折叠起来）；前缀扫描
//! 将镜子覆盖到snapshot 行上。未提交的数据是不可见的
//! 给其他人。
//!
//! 第一个提交者获胜：commit 检查 txn 的写入集
//! 在开始 seq 之后提交的所有内容（通过 DB 进行点精确）
//! 冲突index，加上保守的范围围栏）。冲突时 txn
//! 自动回滚和commit返回`error.WriteConflict`（Postgres
//! 以同样的方式中止）。只读事务永远不会发生冲突。
//!
//! 不支持 txn 内的范围删除/合并（镜像折叠
//! 仅点操作； range APIs 不存在，因此误用会出现编译错误，
//! 不是运行时的惊喜）。不支持嵌套事务。
//! 只读 -DB 写入缓冲区正常，但 COMMIT 因 DB 自己的缓冲区而失败
//! `error.ReadOnly`。
//!
//! 明确不做
//!   - 不做嵌套事务;
//! - 不做txn范围内删除/合并（镜像只折点操作）；
//! - 不做自动重试（冲突就是中止，调用方重跑）；
//! - 不做多元化事务 / 2PC；
//! - 不做txn间锁升级（锁是NOWAIT快速失败）。
//!
//! 不变量
//! - snap.seq 固定，可重复读取永不；
//! - COMMIT 或全部apply、或自动回滚；
//! - pinned_snapshots 每条出口路径归零 (commit/rollback/abort/deinit);
//! - 只读 txn (空写集) 永不冲突；
//! - 镜内钥匙园？ 无——scanPrefix 索引索引。

const std = @import("std");
const db_mod = @import("../kv/db.zig");
const merger_mod = @import("../kv/merger.zig");

/// 折叠每键写入状态（按调用顺序应用的操作）。
const MirrorOp = struct {
    base: ?[]u8, // 拥有SET值（空=无）
    deleted: bool, // 终端墓碑（通过删除设置，通过设置清除）
    merges: std.ArrayList([]u8), // 按调用顺序拥有的操作数

    /// 释放拥有的基础/合并。
    pub fn deinit(self: *MirrorOp, gpa: std.mem.Allocator) void {
        if (self.base) |b| gpa.free(b);
        for (self.merges.items) |m| gpa.free(m);
        self.merges.deinit(gpa);
    }
};

/// 拥有的键/值对（扫描结果）。
pub const KV = struct {
    key: []u8, // 拥有的
    value: []u8, // 拥有的

    /// 释放拥有的键/值。
    pub fn deinit(self: *KV, gpa: std.mem.Allocator) void {
        gpa.free(self.key);
        gpa.free(self.value);
    }
};

/// 释放 KV 对的切片。
pub fn freeKVs(gpa: std.mem.Allocator, kvs: []KV) void {
    for (kvs) |*kv| kv.deinit(gpa);
    gpa.free(kvs);
}

const State = enum {
    active,
    committed,
    rolledback,
};

/// 命名部分回滚点：批量长度+深度镜像克隆。
/// 锁和模式注释NOT回滚（保持超集失败安全：
/// 过度锁定会大声中止，模式重新检查仍然有效）。
const Savepoint = struct {
    name: []u8, // 拥有的
    batch_len: usize,
    mirror: std.StringHashMapUnmanaged(MirrorOp),

    /// 发布名称和镜像。
    pub fn deinit(self: *Savepoint, gpa: std.mem.Allocator) void {
        gpa.free(self.name);
        var it = self.mirror.iterator();
        while (it.next()) |kv| {
            gpa.free(kv.key_ptr.*);
            kv.value_ptr.deinit(gpa);
        }
        self.mirror.deinit(gpa);
    }
};

/// 深度克隆镜像映射（用于保存点）。
fn cloneMirror(gpa: std.mem.Allocator, src: *const std.StringHashMapUnmanaged(MirrorOp)) !std.StringHashMapUnmanaged(MirrorOp) {
    var out: std.StringHashMapUnmanaged(MirrorOp) = .empty;
    errdefer {
        var it = out.iterator();
        while (it.next()) |kv| {
            gpa.free(kv.key_ptr.*);
            kv.value_ptr.deinit(gpa);
        }
        out.deinit(gpa);
    }
    var it = src.iterator();
    while (it.next()) |kv| {
        const nk = try gpa.dupe(u8, kv.key_ptr.*);
        errdefer gpa.free(nk);
        var merges: std.ArrayList([]u8) = .empty;
        errdefer {
            for (merges.items) |m| gpa.free(m);
            merges.deinit(gpa);
        }
        for (kv.value_ptr.merges.items) |m| {
            try merges.append(gpa, try gpa.dupe(u8, m));
        }
        const base = if (kv.value_ptr.base) |b| try gpa.dupe(u8, b) else null;
        errdefer if (base) |b| gpa.free(b);
        try out.put(gpa, nk, .{ .base = base, .deleted = kv.value_ptr.deleted, .merges = merges });
    }
    return out;
}

/// 用于模式冲突检测的目录观察（全部拥有）。
const SeenSchema = struct {
    catkey: []u8, // 目录键字节（调用者层拥有的布局）
    bytes: ?[]u8, // 一见钟情的承诺目录值（空 = 不存在）

    /// 释放目录密钥/字节。
    pub fn deinit(self: *SeenSchema, gpa: std.mem.Allocator) void {
        gpa.free(self.catkey);
        if (self.bytes) |b| gpa.free(b);
    }
};

/// Snapshot-隔离事务（单次：开始 -> commit/回滚）。
///
/// 依赖项说明：此类型采用具体的`*db.DB`，而不是`KvStore`
/// 界面，故意的。一笔交易需要snapshot读取，
/// 第一个提交者获胜冲突index、行锁和 live-txn 注册表
/// —MVCC 有意将狭义的 `KvStore` (get/apply/scan) 基元化
/// 不提供。将该接口扩展得足够远意味着
/// 在每个假后端中重新实现MVCC：要保留的第二个数据库
/// 正确，i.e。一个昆虫农场。仅当存在第二个真实后端时才迁移。
pub const Txn = struct {
    db: *db_mod.DB,
    gpa: std.mem.Allocator,
    /// 行锁所有权的唯一 ID（请参阅`lock`）。
    id: u64,
    snap: db_mod.Snapshot,
    batch: db_mod.Batch,
    mirror: std.StringHashMapUnmanaged(MirrorOp),
    savepoints: std.ArrayList(Savepoint),
    /// 每个表的首次提交模式目击（SQL 记录通过
    /// `noteSchema`；先胜——后来的陈述可能会观察到更多）。
    schema_seen: std.StringHashMapUnmanaged(SeenSchema),
    /// 接收行的表写入此 txn（SQL 记录）。
    rows_written: std.StringHashMapUnmanaged(void),
    state: State,

    /// 开始：固定当前序列号并注册
    /// 第一个提交者获胜跟踪。仅在OOM/已关闭DB 上失败。
    pub fn begin(db: *db_mod.DB, gpa: std.mem.Allocator) !Txn {
        const snap = try db.newSnapshot();
        errdefer {
            var s = snap;
            db.releaseSnapshot(&s);
        }
        const id = db.nextTxnId();
        try db.registerTxn(id, snap.seq);
        return .{
            .db = db,
            .gpa = gpa,
            .id = id,
            .snap = snap,
            .batch = db_mod.Batch.init(gpa),
            .mirror = .empty,
            .savepoints = .empty,
            .schema_seen = .empty,
            .rows_written = .empty,
            .state = .active,
        };
    }

    /// 删除交易：活动的 txn 会自动回滚（永远不会）
    /// 泄漏固定的snapshot，因为有人忘记了`rollback`）。
    pub fn deinit(self: *Txn) void {
        if (self.state == .active) self.abortActive();
        self.batch.deinit();
        var it = self.mirror.iterator();
        while (it.next()) |kv| {
            self.gpa.free(kv.key_ptr.*);
            kv.value_ptr.deinit(self.gpa);
        }
        self.mirror.deinit(self.gpa);
        for (self.savepoints.items) |*sp| sp.deinit(self.gpa);
        self.savepoints.deinit(self.gpa);
        var sit = self.schema_seen.iterator();
        while (sit.next()) |kv| {
            self.gpa.free(kv.key_ptr.*);
            kv.value_ptr.deinit(self.gpa);
        }
        self.schema_seen.deinit(self.gpa);
        var rit = self.rows_written.iterator();
        while (rit.next()) |kv| self.gpa.free(kv.key_ptr.*);
        self.rows_written.deinit(self.gpa);
        self.* = undefined;
    }

    fn checkActive(self: *Txn) !void {
        if (self.state != .active) return error.TxnClosed;
    }

    fn mirrorFor(self: *Txn, key: []const u8) !*MirrorOp {
        const gop = try self.mirror.getOrPut(self.gpa, key);
        if (!gop.found_existing) {
            gop.key_ptr.* = try self.gpa.dupe(u8, key);
            gop.value_ptr.* = .{ .base = null, .deleted = false, .merges = .empty };
        }
        return gop.value_ptr;
    }

    /// 缓冲一个点写入（此交易立即可见，对其他人可见
    /// 仅在commit之后）。
    /// 获取行锁（快速失败NOWAIT）：被另一个实时交易锁定
    /// ->`error.LockConflict`。自己的锁重新进入；发布于commit /
    /// 与其他一切一起回滚（严格持有，不租赁）。
    pub fn lock(self: *Txn, key: []const u8) !void {
        try self.checkActive();
        try self.db.tryLock(key, self.id);
    }

    /// 点写锁门：活的外部锁使写入失败
    /// 立即（比commit-时间FCW更早且更响亮）。自己的锁
    /// 并解锁钥匙通过。
    fn checkWriteLock(self: *Txn, key: []const u8) !void {
        if (self.db.lockedByOther(key, self.id)) return error.LockConflict;
    }

    /// 缓冲一个点写入（对此 txn 立即可见；其他仅在 commit 之后）。
    pub fn set(self: *Txn, key: []const u8, value: []const u8) !void {
        try self.checkActive();
        try self.checkWriteLock(key);
        try self.batch.set(key, value);
        const m = try self.mirrorFor(key);
        if (m.base) |b| self.gpa.free(b);
        m.base = try self.gpa.dupe(u8, value);
        m.deleted = false;
        for (m.merges.items) |op| self.gpa.free(op);
        m.merges.clearRetainingCapacity();
    }

    /// 缓冲一个点墓碑。
    pub fn delete(self: *Txn, key: []const u8) !void {
        try self.checkActive();
        try self.checkWriteLock(key);
        try self.batch.delete(key);
        const m = try self.mirrorFor(key);
        if (m.base) |b| self.gpa.free(b);
        m.base = null;
        m.deleted = true;
        for (m.merges.items) |op| self.gpa.free(op);
        m.merges.clearRetainingCapacity();
    }

    /// 缓冲合并操作数（折叠 set-base 或 snapshot base）。
    pub fn merge(self: *Txn, key: []const u8, value: []const u8) !void {
        try self.checkActive();
        try self.checkWriteLock(key);
        try self.batch.merge(key, value);
        const m = try self.mirrorFor(key);
        try m.merges.append(self.gpa, try self.gpa.dupe(u8, value));
    }

    /// 在可选的 snapshot 基础上实现一个镜像条目：
    /// 墓碑 -> null; set-base 或 snapshot base + 合并折叠
    /// 最旧优先与 DB 自己的合并（按调用顺序存储的合并，
    /// 对于最新的第一个 `assemble` 合约则相反）。仅合并
    /// 没有任何底座的条目单独组装。
    fn materialize(self: *Txn, snap_base: ?[]const u8, m: *const MirrorOp) !?[]u8 {
        if (m.deleted) return null;
        if (m.merges.items.len == 0) {
            const b = m.base orelse return null;
            return try self.gpa.dupe(u8, b);
        }
        var rev: std.ArrayList([]const u8) = .empty;
        defer rev.deinit(self.gpa);
        var i = m.merges.items.len;
        while (i > 0) {
            i -= 1;
            try rev.append(self.gpa, m.merges.items[i]);
        }
        const base: ?[]const u8 = m.base orelse snap_base;
        if (try self.db.merger().assemble(self.gpa, base, rev.items)) |out| {
            return out;
        }
        return null;
    }

    /// 使用 read-your-writes 点读取（拥有值或 null）。
    pub fn get(self: *Txn, key: []const u8) !?[]u8 {
        try self.checkActive();
        if (self.mirror.getPtr(key)) |m| {
            // 仅合并条目需要 snapshot 基进行折叠。
            if (m.base == null and !m.deleted and m.merges.items.len > 0) {
                const base = try self.db.getAt(key, self.snap.seq);
                defer if (base) |b| self.gpa.free(b);
                return self.materialize(base, m);
            }
            return self.materialize(null, m);
        }
        return self.db.getAt(key, self.snap.seq);
    }

    /// 使用“读你所写”覆盖进行前缀扫描，按键排序（拥有）。
    /// 镜子套装替换、镜子墓碑隐藏、镜子合并折叠
    /// 在snapshot基地之上；全新的镜像按键按顺序出现。
    pub fn scanPrefix(self: *Txn, prefix: []const u8) ![]KV {
        try self.checkActive();
        var list: std.ArrayList(KV) = .empty;
        errdefer {
            for (list.items) |*kv| kv.deinit(self.gpa);
            list.deinit(self.gpa);
        }
        var index = std.StringHashMapUnmanaged(usize){};
        defer index.deinit(self.gpa);
        // 首先Snapshot 行。
        var it = try self.db.newIter(.{ .prefix = prefix, .snapshot = self.snap.seq });
        defer it.deinit();
        it.seekToFirst();
        while (it.valid()) : (it.next()) {
            const k = try self.gpa.dupe(u8, it.key());
            errdefer self.gpa.free(k);
            const v = try self.gpa.dupe(u8, it.value());
            errdefer self.gpa.free(v);
            try index.put(self.gpa, k, list.items.len);
            // NOTE：`k` 为地图键起别名（地图借用了我们的副本）。
            try list.append(self.gpa, .{ .key = k, .value = v });
        }
        // 前缀下的覆盖镜像条目 (snapshot rows double
        // 作为合并基地（如果存在）。
        var mit = self.mirror.iterator();
        while (mit.next()) |kv| {
            if (!std.mem.startsWith(u8, kv.key_ptr.*, prefix)) continue;
            const slot = index.get(kv.key_ptr.*);
            const snap_base: ?[]const u8 = if (slot) |pos| list.items[pos].value else null;
            const built = try self.materialize(snap_base, kv.value_ptr);
            if (index.get(kv.key_ptr.*)) |pos| {
                if (built) |b| {
                    self.gpa.free(list.items[pos].value);
                    list.items[pos].value = b;
                } else {
                    // 墓碑隐藏snapshot行：交换删除，然后
                    // 重新指向已移动尾部的index 条目（如果有）。
                    const dead = list.swapRemove(pos);
                    self.gpa.free(dead.key);
                    self.gpa.free(dead.value);
                    if (pos < list.items.len) {
                        const moved = try index.getOrPut(self.gpa, list.items[pos].key);
                        moved.value_ptr.* = pos;
                    }
                    _ = index.remove(kv.key_ptr.*);
                }
            } else if (built) |b| {
                try list.append(self.gpa, .{
                    .key = try self.gpa.dupe(u8, kv.key_ptr.*),
                    .value = b,
                });
                try index.put(self.gpa, list.items[list.items.len - 1].key, list.items.len - 1);
            }
            // 缺席行上的墓碑：无事可做。
        }
        // 按键排序（DB顺序+镜像任意插入交错）。
        std.mem.sort(KV, list.items, {}, struct {
            fn lt(_: void, a: KV, b: KV) bool {
                return std.mem.order(u8, a.key, b.key) == .lt;
            }
        }.lt);
        return list.toOwnedSlice(self.gpa);
    }

    /// Commit：apply 原子地缓冲批次，然后释放
    /// snapshot。最后编写者战胜并发提交者。
    /// 中止一个活动的交易：取消注册，释放snapshot，标记为死亡。
    /// 由回滚路径使用（显式、failed-commit 和 deinit all）
    /// 漏斗在这里，这样三个清理步骤就不会分开）。
    fn abortActive(self: *Txn) void {
        std.debug.assert(self.state == .active);
        self.db.unregisterTxn(self.id);
        self.db.releaseSnapshot(&self.snap);
        self.state = .rolledback;
    }

    /// 记录第一个提交的模式目击事件（首先获胜：稍后
    /// 语句可能会观察到较新的模式，但最早的观察
    /// 是早期声明所反对的）。 `committed` 是直接的
    /// 提交状态读取（从不镜像感知），缺席时为 null。
    pub fn noteSchema(self: *Txn, table: []const u8, catkey: []const u8, committed: ?[]const u8) !void {
        try self.checkActive();
        if (self.schema_seen.contains(table)) return;
        const ck = try self.gpa.dupe(u8, catkey);
        errdefer self.gpa.free(ck);
        const cb = if (committed) |b| try self.gpa.dupe(u8, b) else null;
        errdefer if (cb) |b| self.gpa.free(b);
        const tk = try self.gpa.dupe(u8, table);
        errdefer self.gpa.free(tk);
        try self.schema_seen.put(self.gpa, tk, .{ .catkey = ck, .bytes = cb });
    }

    /// 记录该行写入目标`table`（用于commit处的架构检查）。
    pub fn noteRowWrite(self: *Txn, table: []const u8) !void {
        try self.checkActive();
        if (self.rows_written.contains(table)) return;
        try self.rows_written.put(self.gpa, try self.gpa.dupe(u8, table), {});
    }

    /// Commit 与第一个提交者获胜：写入集中的每个键都必须是
    /// 不受并发提交者的影响（在我们的 begin seq 之后提交），
    /// 没有范围操作可以同时提交（保守的栅栏），
    /// 并且每个行写入表的提交目录必须仍然等于其
    /// 第一次发现（捕获关键检查看不到的并发DDL：
    /// 同名删除、重新创建、列更改）。关于冲突——或者关于
    /// apply failure — txn 自动回滚（就像 Postgres 中止
    /// txn) 并返回原始错误。只读交易
    /// （空写集）始终干净地commit。
    pub fn commit(self: *Txn) !void {
        try self.checkActive();
        errdefer self.abortActive();
        var it = self.mirror.iterator();
        var writes: usize = 0;
        while (it.next()) |kv| {
            writes += 1;
            if (self.db.hasConflict(self.snap.seq, kv.key_ptr.*)) {
                self.db.noteWriteConflict();
                return error.WriteConflict;
            }
        }
        if (writes > 0 and self.db.rangeConflicted(self.snap.seq)) {
            self.db.noteWriteConflict();
            return error.WriteConflict;
        }
        var rit = self.rows_written.iterator();
        while (rit.next()) |kv| {
            const seen = self.schema_seen.get(kv.key_ptr.*) orelse return error.SchemaUntracked;
            const cur = try self.db.get(seen.catkey);
            defer if (cur) |x| self.gpa.free(x);
            const same = if (seen.bytes) |b| (cur != null and std.mem.eql(u8, b, cur.?)) else (cur == null);
            if (!same) {
                self.db.noteWriteConflict();
                return error.WriteConflict;
            }
        }
        try self.db.apply(&self.batch);
        self.db.unregisterTxn(self.id);
        self.db.releaseSnapshot(&self.snap);
        self.state = .committed;
    }

    /// 回滚：丢弃该批次，释放snapshot。
    pub fn rollback(self: *Txn) void {
        if (self.state != .active) return;
        self.abortActive();
    }

    fn findSavepoint(self: *Txn, name: []const u8) ?usize {
        for (self.savepoints.items, 0..) |*sp, i| {
            if (std.mem.eql(u8, sp.name, name)) return i;
        }
        return null;
    }

    /// 标记部分回滚点（深度镜像克隆+批处理长度）。
    /// 重复的名称被拒绝（大声，而不是 Postgres 风格
    /// 影子游戏）。
    pub fn savepoint(self: *Txn, name: []const u8) !void {
        try self.checkActive();
        if (self.findSavepoint(name) != null) return error.DuplicateSavepoint;
        const nm = try self.gpa.dupe(u8, name);
        errdefer self.gpa.free(nm);
        const mc = try cloneMirror(self.gpa, &self.mirror);
        errdefer {
            var it = mc.iterator();
            while (it.next()) |kv| {
                self.gpa.free(kv.key_ptr.*);
                kv.value_ptr.deinit(self.gpa);
            }
            var m = mc;
            m.deinit(self.gpa);
        }
        try self.savepoints.append(self.gpa, .{
            .name = nm,
            .batch_len = self.batch.ops.items.len,
            .mirror = mc,
        });
    }

    /// 声明此 txn 将要写入的 UNIQUE 前缀（当
    /// 另一个实时交易挂起相同的值；重新声称的首胜）。
    /// 光标是当前批长度，因此保存点回滚缩回
    /// 正是之后发生的事情。
    pub fn registerUnique(self: *Txn, prefix: []const u8) !void {
        try self.checkActive();
        try self.db.claimUnique(prefix, self.id, self.batch.ops.items.len);
    }

    /// 回滚到保存点：截断批尾（删除其操作）
    /// 并恢复镜像克隆。保存点存活（可重新滚动）；
    /// 保留锁和模式注释（故障安全超集），但待处理
    /// 唯一前缀缩回到保存点光标（否则回滚
    /// 价值观会幽灵阻止其他人）。
    pub fn rollbackTo(self: *Txn, name: []const u8) !void {
        try self.checkActive();
        const idx = self.findSavepoint(name) orelse return error.NoSuchSavepoint;
        // Txn 批次仅持有点操作（不存在范围/log APIs
        // TXn）；这里的任何其他内容都是内部不变性违规。
        if (self.batch.range_dels.items.len + self.batch.range_keys.items.len + self.batch.log_data.items.len > 0) {
            return error.InternalError;
        }
        const sp = &self.savepoints.items[idx];
        while (self.batch.ops.items.len > sp.batch_len) {
            var op = self.batch.ops.pop() orelse break;
            op.deinit(self.batch.allocator);
        }
        self.db.truncateUniquePending(self.id, sp.batch_len);
        // 交换实时镜像，将保存点克隆回来（保持
        // 保存点本身完好无损，可以重复回滚）。
        var live = self.mirror;
        self.mirror = try cloneMirror(self.gpa, &sp.mirror);
        var it = live.iterator();
        while (it.next()) |kv| {
            self.gpa.free(kv.key_ptr.*);
            kv.value_ptr.deinit(self.gpa);
        }
        live.deinit(self.gpa);
    }

    /// 销毁保存点（未知名称是错误，例如 Postgres）。
    pub fn releaseSavepoint(self: *Txn, name: []const u8) !void {
        try self.checkActive();
        const idx = self.findSavepoint(name) orelse return error.NoSuchSavepoint;
        var sp = self.savepoints.orderedRemove(idx);
        sp.deinit(self.gpa);
    }
};

test "txn read-your-writes, invisible until commit" {
    const gpa = std.testing.allocator;
    const io = std.testing.io;
    const dir = std.Io.Dir.cwd();
    const dirname = "test-txn-basic-001";
    dir.deleteTree(io, dirname) catch {};
    try dir.createDirPath(io, dirname);
    defer dir.deleteTree(io, dirname) catch {};
    var db = try db_mod.DB.open(gpa, io, dirname, db_mod.Options.forTests());
    defer db.close();
    try db.set("k", "v0");

    var tx = try Txn.begin(db, gpa);
    defer tx.deinit();
    // Snapshot 看到 v0；未提交的写入仅在内部可见。
    {
        const v = (try tx.get("k")).?;
        defer gpa.free(v);
        try std.testing.expectEqualStrings("v0", v);
    }
    try tx.set("k", "v1");
    try tx.set("new", "n");
    {
        const v = (try tx.get("k")).?;
        defer gpa.free(v);
        try std.testing.expectEqualStrings("v1", v);
    }
    // 外面仍然看到旧世界。
    {
        const v = (try db.get("k")).?;
        defer gpa.free(v);
        try std.testing.expectEqualStrings("v0", v);
        try std.testing.expect(try db.get("new") == null);
    }
    try tx.commit();
    {
        const v = (try db.get("k")).?;
        defer gpa.free(v);
        try std.testing.expectEqualStrings("v1", v);
    }
    // 关闭的 txn 拒绝进一步的工作。
    try std.testing.expectError(error.TxnClosed, tx.set("k", "v2"));
    try std.testing.expectError(error.TxnClosed, tx.get("k"));
}

test "txn rollback discards, repeatable read holds" {
    const gpa = std.testing.allocator;
    const io = std.testing.io;
    const dir = std.Io.Dir.cwd();
    const dirname = "test-txn-rollback-001";
    dir.deleteTree(io, dirname) catch {};
    try dir.createDirPath(io, dirname);
    defer dir.deleteTree(io, dirname) catch {};
    var db = try db_mod.DB.open(gpa, io, dirname, db_mod.Options.forTests());
    defer db.close();
    try db.set("k", "v0");

    var tx = try Txn.begin(db, gpa);
    defer tx.deinit();
    try tx.set("k", "v1");
    try tx.delete("gone");
    // 外部写入位于 BEGIN 之后：内部不可见 (snapshot)。
    try db.set("k", "v2");
    try db.set("other", "o");
    {
        const v = (try tx.get("k")).?;
        defer gpa.free(v);
        try std.testing.expectEqualStrings("v1", v); // 自己写的胜出
    }
    tx.rollback();
    // 回滚：外部世界未受 txn 影响，保留其自己的写入。
    {
        const v = (try db.get("k")).?;
        defer gpa.free(v);
        try std.testing.expectEqualStrings("v2", v);
    }
    try std.testing.expectError(error.TxnClosed, tx.commit());
}

test "txn scan merges snapshot rows with buffered writes" {
    const gpa = std.testing.allocator;
    const io = std.testing.io;
    const dir = std.Io.Dir.cwd();
    const dirname = "test-txn-scan-001";
    dir.deleteTree(io, dirname) catch {};
    try dir.createDirPath(io, dirname);
    defer dir.deleteTree(io, dirname) catch {};
    var db = try db_mod.DB.open(gpa, io, dirname, db_mod.Options.forTests());
    defer db.close();
    try db.set("a", "1");
    try db.set("b", "2");
    try db.set("c", "3");

    var tx = try Txn.begin(db, gpa);
    defer tx.deinit();
    try tx.set("b", "20"); // 覆盖
    try tx.delete("c"); // 隐藏
    try tx.set("d", "4"); // 添加
    const rows = try tx.scanPrefix("");
    defer freeKVs(gpa, rows);
    try std.testing.expectEqual(@as(usize, 3), rows.len);
    try std.testing.expectEqualStrings("a", rows[0].key);
    try std.testing.expectEqualStrings("1", rows[0].value);
    try std.testing.expectEqualStrings("b", rows[1].key);
    try std.testing.expectEqualStrings("20", rows[1].value);
    try std.testing.expectEqualStrings("d", rows[2].key);
    try std.testing.expectEqualStrings("4", rows[2].value);
    tx.rollback();
}

test "txn merge folds over snapshot base" {
    const gpa = std.testing.allocator;
    const io = std.testing.io;
    const dir = std.Io.Dir.cwd();
    const dirname = "test-txn-merge-001";
    dir.deleteTree(io, dirname) catch {};
    try dir.createDirPath(io, dirname);
    defer dir.deleteTree(io, dirname) catch {};
    var db = try db_mod.DB.open(gpa, io, dirname, db_mod.Options.forTests());
    defer db.close();
    try db.set("k", "base");

    var tx = try Txn.begin(db, gpa);
    defer tx.deinit();
    try tx.merge("k", "m1");
    try tx.merge("k", "m2");
    {
        const v = (try tx.get("k")).?;
        defer gpa.free(v);
        try std.testing.expectEqualStrings("base,m1,m2", v);
    }
    // 外面只能看到底座，直到commit。
    {
        const v = (try db.get("k")).?;
        defer gpa.free(v);
        try std.testing.expectEqualStrings("base", v);
    }
    try tx.commit();
    {
        const v = (try db.get("k")).?;
        defer gpa.free(v);
        try std.testing.expectEqualStrings("base,m1,m2", v);
    }
}

test "txn write-write conflict aborts the loser" {
    const gpa = std.testing.allocator;
    const io = std.testing.io;
    const dir = std.Io.Dir.cwd();
    const dirname = "test-txn-fcw-001";
    dir.deleteTree(io, dirname) catch {};
    try dir.createDirPath(io, dirname);
    defer dir.deleteTree(io, dirname) catch {};
    var db = try db_mod.DB.open(gpa, io, dirname, db_mod.Options.forTests());
    defer db.close();

    var t1 = try Txn.begin(db, gpa);
    defer t1.deinit();
    var t2 = try Txn.begin(db, gpa);
    defer t2.deinit();
    try t1.set("k", "from-t1");
    try t2.set("k", "from-t2");
    try t1.commit();
    // t2 在“k”上与 t1 重叠：第一个提交者获胜，失败者中止。
    try std.testing.expectError(error.WriteConflict, t2.commit());
    // 中止的 txn 已关闭（其缓冲工作消失）。
    try std.testing.expectError(error.TxnClosed, t2.set("k", "late"));
    const v = (try db.get("k")).?;
    defer gpa.free(v);
    try std.testing.expectEqualStrings("from-t1", v);
    try std.testing.expectEqual(@as(u64, 1), db.getMetrics().write_conflicts);
}

test "txn disjoint writes both commit, readers never conflict" {
    const gpa = std.testing.allocator;
    const io = std.testing.io;
    const dir = std.Io.Dir.cwd();
    const dirname = "test-txn-fcw-002";
    dir.deleteTree(io, dirname) catch {};
    try dir.createDirPath(io, dirname);
    defer dir.deleteTree(io, dirname) catch {};
    var db = try db_mod.DB.open(gpa, io, dirname, db_mod.Options.forTests());
    defer db.close();

    var t1 = try Txn.begin(db, gpa);
    defer t1.deinit();
    var t2 = try Txn.begin(db, gpa);
    defer t2.deinit();
    var ro = try Txn.begin(db, gpa);
    defer ro.deinit();
    try t1.set("a", "1");
    try t2.set("b", "2");
    try t1.commit();
    try t2.commit(); // 不相交的键：无冲突
    try ro.commit(); // 只读：即使并发写入也不会发生冲突
    try std.testing.expectEqual(@as(u64, 0), db.getMetrics().write_conflicts);
    const va = (try db.get("a")).?;
    defer gpa.free(va);
    try std.testing.expectEqualStrings("1", va);
}

test "txn concurrent range write conflicts conservatively" {
    const gpa = std.testing.allocator;
    const io = std.testing.io;
    const dir = std.Io.Dir.cwd();
    const dirname = "test-txn-fcw-003";
    dir.deleteTree(io, dirname) catch {};
    try dir.createDirPath(io, dirname);
    defer dir.deleteTree(io, dirname) catch {};
    var db = try db_mod.DB.open(gpa, io, dirname, db_mod.Options.forTests());
    defer db.close();
    try db.set("k", "v0");

    var tx = try Txn.begin(db, gpa);
    defer tx.deinit();
    try tx.set("k", "v1");
    // 范围操作在 DISJOINT 范围内同时提交（在任何范围之外）
    // txn)：保守围栏仍然中止点 txn。
    var rb = db.newBatch();
    defer rb.deinit();
    try rb.deleteRange("m", "z");
    try db.apply(&rb);
    try std.testing.expectError(error.WriteConflict, tx.commit());
    // 失败者中止：写入点从未落地，基地幸存。
    const v = (try db.get("k")).?;
    defer gpa.free(v);
    try std.testing.expectEqualStrings("v0", v);
}

test "txn concurrent schema change aborts row writer" {
    const gpa = std.testing.allocator;
    const io = std.testing.io;
    const dir = std.Io.Dir.cwd();
    const dirname = "test-txn-schema-001";
    dir.deleteTree(io, dirname) catch {};
    try dir.createDirPath(io, dirname);
    defer dir.deleteTree(io, dirname) catch {};
    var db = try db_mod.DB.open(gpa, io, dirname, db_mod.Options.forTests());
    defer db.close();
    try db.set("cat/T", "schema-v1");

    var tx = try Txn.begin(db, gpa);
    defer tx.deinit();
    // 模拟loadSchema：记录提交的字节，然后写入一行。
    {
        const c = try db.get("cat/T");
        defer if (c) |x| gpa.free(x);
        try tx.noteSchema("T", "cat/T", c);
    }
    try tx.set("row/1", "v");
    try tx.noteRowWrite("T");
    // 并发DDL 位于我们的commit 之前。
    try db.set("cat/T", "schema-v2");
    try std.testing.expectError(error.WriteConflict, tx.commit());
    try std.testing.expect(try db.get("row/1") == null);
}

test "txn own ddl does not self-conflict, concurrent create does" {
    const gpa = std.testing.allocator;
    const io = std.testing.io;
    const dir = std.Io.Dir.cwd();
    const dirname = "test-txn-schema-002";
    dir.deleteTree(io, dirname) catch {};
    try dir.createDirPath(io, dirname);
    defer dir.deleteTree(io, dirname) catch {};
    var db = try db_mod.DB.open(gpa, io, dirname, db_mod.Options.forTests());
    defer db.close();

    var t1 = try Txn.begin(db, gpa);
    defer t1.deinit();
    var t2 = try Txn.begin(db, gpa);
    defer t2.deinit();
    // 两者同时创建同一个表（尚未提交任何内容）。
    try t1.set("cat/T", "schema-v1");
    try t1.noteSchema("T", "cat/T", null);
    try t2.set("cat/T", "schema-v1");
    try t2.noteSchema("T", "cat/T", null);
    try t1.commit();
    // t2 的目录写入与 t1 的已提交目录发生冲突。
    try std.testing.expectError(error.WriteConflict, t2.commit());
}

test "txn row lock fail-fast, released on commit" {
    const gpa = std.testing.allocator;
    const io = std.testing.io;
    const dir = std.Io.Dir.cwd();
    const dirname = "test-txn-lock-001";
    dir.deleteTree(io, dirname) catch {};
    try dir.createDirPath(io, dirname);
    defer dir.deleteTree(io, dirname) catch {};
    var db = try db_mod.DB.open(gpa, io, dirname, db_mod.Options.forTests());
    defer db.close();
    try db.set("k", "v0");

    var t1 = try Txn.begin(db, gpa);
    defer t1.deinit();
    var t2 = try Txn.begin(db, gpa);
    defer t2.deinit();
    try t1.lock("k");
    // 外部锁会立即失败写入（不仅仅是在 commit 处）。
    try std.testing.expectError(error.LockConflict, t2.set("k", "vX"));
    try std.testing.expectError(error.LockConflict, t2.delete("k"));
    try std.testing.expectError(error.LockConflict, t2.merge("k", "m"));
    try std.testing.expectError(error.LockConflict, t2.lock("k"));
    // 自己的写操作在自己的锁下传递；不相关的键不受影响。
    try t1.set("k", "v1");
    try t2.set("other", "o");
    try t1.commit();
    // 不相交的写入集：t2 仍然提交（仅锁定保护“k”）。
    try t2.commit();
    // 发布于 commit：新的 txn 锁定并干净地写入密钥。
    var t3 = try Txn.begin(db, gpa);
    defer t3.deinit();
    try t3.lock("k");
    try t3.set("k", "v2");
    try t3.commit();
    const v = (try db.get("k")).?;
    defer gpa.free(v);
    try std.testing.expectEqualStrings("v2", v);
}

test "txn row lock released on rollback" {
    const gpa = std.testing.allocator;
    const io = std.testing.io;
    const dir = std.Io.Dir.cwd();
    const dirname = "test-txn-lock-002";
    dir.deleteTree(io, dirname) catch {};
    try dir.createDirPath(io, dirname);
    defer dir.deleteTree(io, dirname) catch {};
    var db = try db_mod.DB.open(gpa, io, dirname, db_mod.Options.forTests());
    defer db.close();

    var t1 = try Txn.begin(db, gpa);
    defer t1.deinit();
    try t1.lock("k");
    t1.rollback();
    var t2 = try Txn.begin(db, gpa);
    defer t2.deinit();
    // 没有过时的锁能够在回滚后幸存下来。
    try t2.lock("k");
    try t2.set("k", "v");
    try t2.commit();
}

test "txn savepoint partial rollback" {
    const gpa = std.testing.allocator;
    const io = std.testing.io;
    const dir = std.Io.Dir.cwd();
    const dirname = "test-txn-sp-001";
    dir.deleteTree(io, dirname) catch {};
    try dir.createDirPath(io, dirname);
    defer dir.deleteTree(io, dirname) catch {};
    var db = try db_mod.DB.open(gpa, io, dirname, db_mod.Options.forTests());
    defer db.close();

    var tx = try Txn.begin(db, gpa);
    defer tx.deinit();
    try tx.set("a", "1");
    try tx.savepoint("sp1");
    try tx.set("b", "2");
    try tx.delete("a");
    // 回滚到 sp1：“b”消失，“a”返回。
    try tx.rollbackTo("sp1");
    {
        const v = (try tx.get("a")).?;
        defer gpa.free(v);
        try std.testing.expectEqualStrings("1", v);
    }
    try std.testing.expect(try tx.get("b") == null);
    // 保存点仍然存在：在更多写入后再次回滚到它。
    try tx.set("c", "3");
    try tx.rollbackTo("sp1");
    try std.testing.expect(try tx.get("c") == null);
    try tx.commit();
    // 承诺状态正好有“a”。
    {
        const v = (try db.get("a")).?;
        defer gpa.free(v);
        try std.testing.expectEqualStrings("1", v);
    }
    try std.testing.expect(try db.get("b") == null);
    try std.testing.expect(try db.get("c") == null);
}

test "txn savepoint errors" {
    const gpa = std.testing.allocator;
    const io = std.testing.io;
    const dir = std.Io.Dir.cwd();
    const dirname = "test-txn-sp-002";
    dir.deleteTree(io, dirname) catch {};
    try dir.createDirPath(io, dirname);
    defer dir.deleteTree(io, dirname) catch {};
    var db = try db_mod.DB.open(gpa, io, dirname, db_mod.Options.forTests());
    defer db.close();

    var tx = try Txn.begin(db, gpa);
    defer tx.deinit();
    try tx.savepoint("sp1");
    try std.testing.expectError(error.DuplicateSavepoint, tx.savepoint("sp1"));
    try std.testing.expectError(error.NoSuchSavepoint, tx.rollbackTo("nope"));
    try std.testing.expectError(error.NoSuchSavepoint, tx.releaseSavepoint("nope"));
    try tx.releaseSavepoint("sp1");
    try std.testing.expectError(error.NoSuchSavepoint, tx.rollbackTo("sp1"));
    try tx.commit();
    try std.testing.expectError(error.TxnClosed, tx.savepoint("late"));
}

test "txn snapshot pin released on every exit path" {
    // 泄露的 pin 会永远停止版本 GC（oldestSnapshot 永远不会
    // 前进），所以每次退出 — commit、回滚、冲突中止、
    // deinit-drop — 必须将 pinned_snapshots 返回零。
    const gpa = std.testing.allocator;
    const io = std.testing.io;
    const dir = std.Io.Dir.cwd();
    const dirname = "test-txn-pin-001";
    dir.deleteTree(io, dirname) catch {};
    try dir.createDirPath(io, dirname);
    defer dir.deleteTree(io, dirname) catch {};
    var db = try db_mod.DB.open(gpa, io, dirname, db_mod.Options.forTests());
    defer db.close();
    try db.set("k", "v0");
    try std.testing.expectEqual(@as(u64, 0), db.getMetrics().pinned_snapshots);

    var t1 = try Txn.begin(db, gpa);
    try std.testing.expectEqual(@as(u64, 1), db.getMetrics().pinned_snapshots);
    try t1.set("k", "v1");
    try t1.commit();
    try std.testing.expectEqual(@as(u64, 0), db.getMetrics().pinned_snapshots);
    t1.deinit();

    var t2 = try Txn.begin(db, gpa);
    try t2.set("k", "v2");
    t2.rollback();
    try std.testing.expectEqual(@as(u64, 0), db.getMetrics().pinned_snapshots);
    t2.deinit();

    // 冲突中止路径。
    var t3 = try Txn.begin(db, gpa);
    var t4 = try Txn.begin(db, gpa);
    try t3.set("k", "w3");
    try t4.set("k", "w4");
    try t3.commit();
    try std.testing.expectError(error.WriteConflict, t4.commit());
    try std.testing.expectEqual(@as(u64, 0), db.getMetrics().pinned_snapshots);
    t3.deinit();
    t4.deinit();

    // 忘记回滚：deinit 必须自动中止。
    {
        var t5 = try Txn.begin(db, gpa);
        defer t5.deinit();
        try t5.set("k", "dropped");
        try std.testing.expectEqual(@as(u64, 1), db.getMetrics().pinned_snapshots);
    }
    try std.testing.expectEqual(@as(u64, 0), db.getMetrics().pinned_snapshots);
}
