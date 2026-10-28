//! SQL executor: catalog, three-valued evaluation, statement execution.
//!
//! Orchestrates `sql_parse`/`sql_eval`/`sql_scope`/`sql_value` over the KV DB and
//! txn layer; re-exports the shared value types for callers (sql_test, main,
//! hostile). Owns transaction poisoning, planning, index maintenance.
//!
//! Storage layout under reserved prefix `\x00__sql__/` (never valid user
//! data; user keys starting with `\x00` share the keyspace at their own
//! risk, same rule as the raft prefix):
//! * `c/<table>` -> schema (ncols + per-col name/type/flags/default).
//! * `d/<table>/<pk>` -> row (values in schema order).
//!
//! 每张表都需要显式的单列 PRIMARY KEY（没有隐藏 rowid：隐式列是 bug 温床）。
//! PK 按顺序保留编码，因此前缀扫描遵循 PK 顺序。
//!
//! Semantics (Postgres-strict where SQLite is loose, to avoid silent wrong
//! answers): mismatched-type comparisons are `error.TypeMismatch` (except
//! int<->real, which compare numerically); `NULL` propagates through
//! three-valued logic; division by zero and integer overflow are errors,
//! not NULLs. Each write statement applies atomically via one `Batch`.
//! Statements are autocommit; multi-statement transactions are out of
//! scope (see the SQL doc).

const std = @import("std");
const parse = @import("sql_parse.zig");
const db_mod = @import("../kv/db.zig");
const txn_mod = @import("../txn/txn.zig");
const util = @import("../kv/util.zig");
const vec_codec = @import("../vec/vec_codec.zig");
const vec_index = @import("../vec/vec_index.zig");

const value_mod = @import("sql_value.zig");
const scope_mod = @import("sql_scope.zig");
const eval_mod = @import("sql_eval.zig");

// Re-exports / aliases for names now owned by sql_value.zig.
// `pub` ones preserve the external API (sql_test, main, hostile);
// private ones keep the executor body compiling unchanged.
pub const Value = value_mod.Value;
const OutType = value_mod.OutType;
const Column = value_mod.Column;
pub const ResultSet = value_mod.ResultSet;
pub const TableSchema = value_mod.TableSchema;
pub const ColSchema = value_mod.ColSchema;
const Scope = scope_mod.Scope;
const Binding = scope_mod.Binding;
const IndexDef = value_mod.IndexDef;
const VectorDef = value_mod.VectorDef;
const BuiltEntry = value_mod.BuiltEntry;

/// UNIQUE enforcement: no *other* row may hold these indexed values.
/// Checks this statement's seen prefixes plus committed/own-uncommitted
/// entries under the prefix (`ignore_key`, when given, is our own entry
/// being moved away — UPDATE PK/column moves must not self-collide).
fn checkUnique(
    self: *SQL,
    gpa: std.mem.Allocator,
    be: *const BuiltEntry,
    ignore_key: ?[]const u8,
    seen: *std.ArrayList([]u8),
) !void {
    const pfx = be.key[0..be.pfxlen];
    for (seen.items) |prev| {
        if (std.mem.eql(u8, prev, pfx)) return error.DuplicateKey;
    }
    const hits = try self.sScan(gpa, pfx);
    defer txn_mod.freeKVs(gpa, hits);
    for (hits) |*h| {
        if (std.mem.eql(u8, h.key, be.key)) continue;
        if (ignore_key) |ig| {
            if (std.mem.eql(u8, h.key, ig)) continue;
        }
        return error.DuplicateKey;
    }
    // Concurrent live txns holding the same values (invisible to the scan
    // above): fail fast here; our own claim is registered by the caller.
    const me: u64 = if (self.txn) |*t| t.id else 0;
    try self.db.checkUniquePending(pfx, me);
    try seen.append(gpa, try gpa.dupe(u8, pfx));
}

// ---- SQL facade ----

/// Write sink: buffered txn batch while a transaction is active, else a
/// local batch applied immediately. Lets every DML path share one flow.
const Sink = struct {
    sql: *SQL,
    local: ?db_mod.Batch,

    fn init(sql: *SQL) Sink {
        if (sql.txn != null) return .{ .sql = sql, .local = null };
        return .{ .sql = sql, .local = sql.db.newBatch() };
    }

    fn deinit(self: *Sink) void {
        if (self.local) |*b| b.deinit();
    }

    fn set(self: *Sink, k: []const u8, v: []const u8) !void {
        if (self.sql.txn) |*t| {
            try t.set(k, v);
        } else {
            try self.local.?.set(k, v);
        }
    }

    fn delete(self: *Sink, k: []const u8) !void {
        if (self.sql.txn) |*t| {
            try t.delete(k);
        } else {
            try self.local.?.delete(k);
        }
    }

    /// Persist (no-op inside a transaction: COMMIT persists).
    fn apply(self: *Sink) !void {
        if (self.local) |*b| try self.sql.db.apply(b);
    }
};

pub const SQL = struct {
    db: *db_mod.DB,
    txn: ?txn_mod.Txn = null,
    /// First statement error inside the active txn, if any. A poisoned txn
    /// replays this error for every non-recovery statement (Postgres
    /// "current transaction is aborted"); only ROLLBACK (full) and
    /// ROLLBACK TO (savepoint recovery) clear it. Txn-control misuse never
    /// poisons: it buffers nothing.
    txn_err: ?anyerror = null,

    /// Create an SQL facade over an open DB with no active transaction.
    /// The DB must outlive this facade; deinit releases any open txn.
    pub fn init(db: *db_mod.DB) SQL {
        return .{ .db = db };
    }

    /// Release an active transaction (auto-rollback). No-op otherwise;
    /// call it whenever BEGIN was used.
    pub fn deinit(self: *SQL) void {
        if (self.txn) |*t| t.deinit();
        self.* = undefined;
    }

    /// True while a BEGIN transaction is active and uncommitted.
    pub fn inTransaction(self: *SQL) bool {
        return self.txn != null;
    }

    fn beginTxn(self: *SQL, gpa: std.mem.Allocator) !void {
        if (self.txn != null) return error.AlreadyInTransaction;
        self.txn = try txn_mod.Txn.begin(self.db, gpa);
    }

    fn commitTxn(self: *SQL) !void {
        if (self.txn == null) return error.NoTransaction;
        // Aborted txn: roll back and report the root cause (Postgres ends
        // the same way, with a warning where we return the error).
        if (self.txn_err) |e| {
            var t = self.txn.?;
            self.txn = null;
            self.txn_err = null;
            t.rollback();
            t.deinit();
            return e;
        }
        var t = self.txn.?;
        self.txn = null;
        defer t.deinit();
        try t.commit();
    }

    fn rollbackTxn(self: *SQL) !void {
        var t = self.txn orelse return error.NoTransaction;
        self.txn = null;
        self.txn_err = null;
        t.rollback();
        t.deinit();
    }

    /// Record a statement failure against the active txn (first wins).
    /// Recovery-capable statements (begin/commit/rollback/rollback-to)
    /// never call this: they buffer nothing partial.
    fn poison(self: *SQL, e: anyerror) void {
        if (self.txn != null and self.txn_err == null) self.txn_err = e;
    }

    /// Recovery-capable statements bypass the poison gate (they end or
    /// heal the transaction instead of doing more work in it).
    fn recoversTxn(stmt: *const parse.Stmt) bool {
        return switch (stmt.*) {
            .begin, .commit, .rollback, .rollback_to => true,
            else => false,
        };
    }

    /// Snapshot-aware point read (txn mirror first when active).
    fn sGet(self: *SQL, gpa: std.mem.Allocator, key: []const u8) !?[]u8 {
        _ = gpa;
        if (self.txn) |*t| return t.get(key);
        return self.db.get(key);
    }

    /// Snapshot-aware prefix scan (owned, key-sorted).
    fn sScan(self: *SQL, gpa: std.mem.Allocator, pfx: []const u8) ![]txn_mod.KV {
        if (self.txn) |*t| return t.scanPrefix(pfx);
        var out: std.ArrayList(txn_mod.KV) = .empty;
        errdefer {
            for (out.items) |*kv| kv.deinit(gpa);
            out.deinit(gpa);
        }
        var it = try self.db.newIter(.{ .prefix = pfx });
        defer it.deinit();
        it.seekToFirst();
        while (it.valid()) : (it.next()) {
            try out.append(gpa, .{
                .key = try gpa.dupe(u8, it.key()),
                .value = try gpa.dupe(u8, it.value()),
            });
        }
        return out.toOwnedSlice(gpa);
    }

    /// Execute a DDL/DML statement; returns affected rows. SELECT is
    /// rejected here (use `query`).
    pub fn exec(self: *SQL, gpa: std.mem.Allocator, sql: []const u8) !u64 {
        var parsed = try parse.parse(gpa, sql);
        defer parsed.deinit();
        if (parsed.stmt == .select or parsed.stmt == .explain) return error.IsQuery;
        if (!recoversTxn(&parsed.stmt)) {
            if (self.txn_err) |e| return e;
        }
        return self.execStmt(gpa, &parsed.stmt) catch |e| {
            if (!isControlStmt(&parsed.stmt)) self.poison(e);
            return e;
        };
    }

    /// Run a SELECT (or EXPLAIN); returns the owned result set.
    pub fn query(self: *SQL, gpa: std.mem.Allocator, sql: []const u8) !ResultSet {
        var parsed = try parse.parse(gpa, sql);
        defer parsed.deinit();
        // Poisoned txns replay the root error (recovery via ROLLBACK or
        // ROLLBACK TO only); EXPLAIN stays available as introspection.
        if (self.txn_err) |e| {
            if (parsed.stmt == .select) return e;
        }
        return switch (parsed.stmt) {
            .select => |*s| self.execSelect(gpa, s) catch |e| {
                self.poison(e);
                return e;
            },
            .explain => |e| self.execExplain(gpa, &e),
            else => error.NotAQuery,
        };
    }

    /// True for statements that never buffer partial state (txn-control and
    /// savepoints are atomic; their errors must NOT nuke the transaction).
    fn isControlStmt(stmt: *const parse.Stmt) bool {
        return switch (stmt.*) {
            .begin, .commit, .rollback, .savepoint, .rollback_to, .release_sp => true,
            else => false,
        };
    }

    /// Run `;`-separated statements (each autocommit); SELECT results are
    /// computed and discarded. Returns total affected rows.
    pub fn execScript(self: *SQL, gpa: std.mem.Allocator, sql: []const u8) !u64 {
        const lexmod = @import("sql_lex.zig");
        var toks: std.ArrayList(lexmod.Token) = .empty;
        defer toks.deinit(gpa);
        try lexmod.lex(gpa, sql, &toks);
        var pos: usize = 0;
        var total: u64 = 0;
        while (pos < toks.items.len and toks.items[pos].kind != .eof) {
            while (pos < toks.items.len and toks.items[pos].kind == .semicolon) pos += 1;
            if (pos < toks.items.len and toks.items[pos].kind == .eof) break;
            var parsed = try parse.parseOne(gpa, toks.items, &pos);
            defer parsed.deinit();
            while (pos < toks.items.len and toks.items[pos].kind == .semicolon) pos += 1;
            if (!recoversTxn(&parsed.stmt)) {
                if (self.txn_err) |e| return e;
            }
            if (parsed.stmt == .select) {
                var rs = self.execSelect(gpa, &parsed.stmt.select) catch |e| {
                    self.poison(e);
                    return e;
                };
                rs.deinit();
            } else if (parsed.stmt == .explain) {
                var rs = try self.execExplain(gpa, &parsed.stmt.explain);
                rs.deinit();
            } else {
                total += self.execStmt(gpa, &parsed.stmt) catch |e| {
                    if (!isControlStmt(&parsed.stmt)) self.poison(e);
                    return e;
                };
            }
        }
        return total;
    }

    /// Locate the table owning index `name` (global namespace).
    fn findIndexTable(self: *SQL, gpa: std.mem.Allocator, name: []const u8) !?[]u8 {
        const kvs = try self.sScan(gpa, value_mod.catalog_pfx);
        defer txn_mod.freeKVs(gpa, kvs);
        for (kvs) |*kv| {
            const full = kv.key;
            if (!std.mem.startsWith(u8, full, value_mod.catalog_pfx)) continue;
            const tname = full[value_mod.catalog_pfx.len..];
            var schema = value_mod.decodeSchema(gpa, tname, kv.value) catch |e| return e;
            defer schema.deinit();
            for (schema.indexes) |*ix| {
                if (std.mem.eql(u8, ix.name, name)) return try gpa.dupe(u8, tname);
            }
        }
        return null;
    }

    fn execCreateIndex(self: *SQL, gpa: std.mem.Allocator, ci: *parse.CreateIndex) !u64 {
        if (try self.findIndexTable(gpa, ci.name)) |t| {
            gpa.free(t);
            if (ci.if_not_exists) return 0;
            return error.IndexExists;
        }
        var schema = try self.loadSchema(gpa, ci.table);
        defer schema.deinit();
        for (ci.cols) |c| {
            if (schema.colIndex(c) == null) return error.NoSuchColumn;
        }
        // Plain (ordered) indexes cannot hold vectors — byte order is
        // meaningless for similarity. Use CREATE VECTOR INDEX (P2).
        for (ci.cols) |c| {
            const ti = schema.colIndex(c).?;
            if (schema.cols[ti].ctype == .vector) return error.VectorPlainIndex;
        }
        var def = IndexDef{
            .name = try gpa.dupe(u8, ci.name),
            .cols = try gpa.alloc([]u8, ci.cols.len),
            .unique = ci.unique,
            .vector = null,
        };
        var def_live = true;
        errdefer if (def_live) def.deinit(gpa);
        for (ci.cols, 0..) |c, i| def.cols[i] = try gpa.dupe(u8, c);
        // Backfill: scan rows, build entries, enforce uniqueness up front
        // so a violation aborts with zero partial effects.
        var rows = try self.scanTable(gpa, &schema, null, null);
        defer {
            for (rows.items) |*s| s.deinit(gpa);
            rows.deinit(gpa);
        }
        var seen: std.ArrayList([]u8) = .empty;
        defer {
            for (seen.items) |s| gpa.free(s);
            seen.deinit(gpa);
        }
        var entries: std.ArrayList(BuiltEntry) = .empty;
        defer {
            for (entries.items) |*be| be.deinit(gpa);
            entries.deinit(gpa);
        }
        for (rows.items) |*scope| {
            const row = try scopeRow(gpa, schema.cols.len, scope);
            defer freeRow(gpa, row);
            var be = try value_mod.buildIndexEntry(gpa, schema.name, &schema, &def, row) orelse continue;
            var be_live = true;
            errdefer if (be_live) be.deinit(gpa);
            if (def.unique) {
                const pfx = be.key[0..be.pfxlen];
                for (seen.items) |prev| {
                    if (std.mem.eql(u8, prev, pfx)) return error.DuplicateKey;
                }
                // Live-txn pending peers (fail-fast) + our own claim.
                const me: u64 = if (self.txn) |*t| t.id else 0;
                try self.db.checkUniquePending(pfx, me);
                try seen.append(gpa, try gpa.dupe(u8, pfx));
                if (self.txn) |*t| try t.registerUnique(pfx);
            }
            try entries.append(gpa, be);
            be_live = false;
        }
        // Rewrite the schema with the new def + write entries, atomically.
        // (*_moved flags disarm each errdefer once ownership transfers into
        // `newschema`, whose own deinit then covers failures below.)
        const cloned_cols = try cloneCols(gpa, schema.cols);
        var cols_moved = false;
        errdefer if (!cols_moved) freeCols(gpa, cloned_cols);
        const newidx = try gpa.alloc(IndexDef, schema.indexes.len + 1);
        var nfilled: usize = 0;
        var idx_moved = false;
        errdefer if (!idx_moved) {
            var ii: usize = 0;
            while (ii < nfilled) : (ii += 1) newidx[ii].deinit(gpa);
            gpa.free(newidx);
        };
        for (schema.indexes) |*ix| {
            var nc: std.ArrayList([]u8) = .empty;
            errdefer {
                for (nc.items) |c| gpa.free(c);
                nc.deinit(gpa);
            }
            for (ix.cols) |c| try nc.append(gpa, try gpa.dupe(u8, c));
            newidx[nfilled] = .{ .name = try gpa.dupe(u8, ix.name), .cols = try nc.toOwnedSlice(gpa), .unique = ix.unique };
            nfilled += 1;
        }
        newidx[nfilled] = def;
        def_live = false;
        nfilled += 1;
        var newschema = TableSchema{
            .name = try gpa.dupe(u8, schema.name),
            .cols = cloned_cols,
            .pk_index = schema.pk_index,
            .indexes = newidx,
            .allocator = gpa,
        };
        cols_moved = true;
        idx_moved = true;
        defer newschema.deinit();
        const ck = try value_mod.catalogKey(gpa, schema.name);
        defer gpa.free(ck);
        const enc = try value_mod.encodeSchema(gpa, &newschema);
        defer gpa.free(enc);
        var sink = Sink.init(self);
        defer sink.deinit();
        try sink.set(ck, enc);
        for (entries.items) |*be| try sink.set(be.key, be.rowkey);
        try sink.apply();
        return 0;
    }

    /// CREATE VECTOR INDEX: validate, train IVF centroids over existing
    /// rows, backfill postings, persist everything atomically. All writes
    /// ride one Sink (txn-safe); training reads see the txn overlay via
    /// scanTable, centroids are visible to same-txn follow-up writes via
    /// sGet. Empty tables train deterministic pseudo-centroids (documented
    /// bulk-load guidance in vec_index).
    fn execCreateVectorIndex(self: *SQL, gpa: std.mem.Allocator, ci: *parse.CreateVectorIndex) !u64 {
        if (ci.name.len == 0 or std.mem.indexOfScalar(u8, ci.name, '/') != null) return error.BadIndexName;
        if (try self.findIndexTable(gpa, ci.name)) |t| {
            gpa.free(t);
            if (ci.if_not_exists) return 0;
            return error.IndexExists;
        }
        var schema = try self.loadSchema(gpa, ci.table);
        defer schema.deinit();
        const ti = schema.colIndex(ci.col) orelse return error.NoSuchColumn;
        const cs = &schema.cols[ti];
        if (cs.ctype != .vector) return error.TypeMismatch;
        // Defensive re-validation (the parser is the only constructor
        // today, but catalog invariants must not trust a single layer).
        if (ci.lists == 0 or ci.lists > vec_index.max_lists) return error.BadVectorIndex;
        if (ci.nprobe == 0 or ci.nprobe > ci.lists) return error.BadVectorIndex;
        const vd = VectorDef{ .lists = ci.lists, .nprobe = ci.nprobe, .metric = ci.metric, .quant = ci.quant };
        // Shared train + backfill (also used by REINDEX).
        var built = try self.trainVectorIndex(gpa, &schema, ci.name, ci.col, vd);
        defer {
            gpa.free(built.image);
            for (built.postings.items) |*vp| vp.deinit(gpa);
            built.postings.deinit(gpa);
        }
        // Rewrite the schema with the new def (ownership-flag pattern from
        // execCreateIndex: transfers disarm errdefers one by one).
        const cloned_cols = try cloneCols(gpa, schema.cols);
        var cols_moved = false;
        errdefer if (!cols_moved) freeCols(gpa, cloned_cols);
        const newidx = try gpa.alloc(IndexDef, schema.indexes.len + 1);
        var nfilled: usize = 0;
        var idx_moved = false;
        errdefer if (!idx_moved) {
            var ii: usize = 0;
            while (ii < nfilled) : (ii += 1) newidx[ii].deinit(gpa);
            gpa.free(newidx);
        };
        for (schema.indexes) |*ix| {
            newidx[nfilled] = try cloneIndexDef(gpa, ix);
            nfilled += 1;
        }
        newidx[nfilled] = .{
            .name = try gpa.dupe(u8, ci.name),
            .cols = blk: {
                var c = try gpa.alloc([]u8, 1);
                c[0] = try gpa.dupe(u8, ci.col);
                break :blk c;
            },
            .unique = false,
            .vector = vd,
        };
        nfilled += 1;
        var newschema = TableSchema{
            .name = try gpa.dupe(u8, schema.name),
            .cols = cloned_cols,
            .pk_index = schema.pk_index,
            .indexes = newidx,
            .allocator = gpa,
        };
        cols_moved = true;
        idx_moved = true;
        defer newschema.deinit();
        const ck = try value_mod.catalogKey(gpa, schema.name);
        defer gpa.free(ck);
        const enc = try value_mod.encodeSchema(gpa, &newschema);
        defer gpa.free(enc);
        const ckc = try vec_index.centroidsKey(gpa, schema.name, ci.name);
        defer gpa.free(ckc);
        var sink = Sink.init(self);
        defer sink.deinit();
        try sink.set(ck, enc);
        try sink.set(ckc, built.image);
        for (built.postings.items) |*vp| try sink.set(vp.key, vp.rowkey);
        try sink.apply();
        return 0;
    }

    /// Shared train + backfill for one vector index over current rows.
    /// Used by CREATE (fresh def) and REINDEX (existing def, same params).
    /// Returns owned centroids image + posting list; the caller sinks them
    /// (atomically, with whatever else the statement needs). NULL vectors
    /// are skipped, like plain index entries.
    fn trainVectorIndex(
        self: *SQL,
        gpa: std.mem.Allocator,
        schema: *const TableSchema,
        name: []const u8, // 索引名（借用）
        col: []const u8, // 向量列（借用）
        vd: VectorDef, // plain 数据，按值
    ) !struct { image: []u8, postings: std.ArrayList(VectorPosting) } {
        const ti = schema.colIndex(col) orelse return error.NoSuchColumn;
        const cs = &schema.cols[ti];
        if (cs.ctype != .vector) return error.TypeMismatch;
        var rows = try self.scanTable(gpa, schema, null, null);
        defer {
            for (rows.items) |*s| s.deinit(gpa);
            rows.deinit(gpa);
        }
        var vecs: std.ArrayList([]u8) = .empty;
        defer {
            for (vecs.items) |v| gpa.free(v);
            vecs.deinit(gpa);
        }
        for (rows.items) |*scope| {
            const row = try scopeRow(gpa, schema.cols.len, scope);
            defer freeRow(gpa, row);
            const v = row[ti];
            if (v == .null) continue;
            if (v != .vec) return error.Corruption;
            const d = try vec_codec.decode(v.vec);
            if (d.dims != cs.vec_dims) return error.Corruption;
            // Owned copy: `row` dies at iteration end, train runs later.
            try vecs.append(gpa, try gpa.dupe(u8, v.vec));
        }
        // train borrows vecs (alive through the call below).
        const vconst: []const []const u8 = vecs.items;
        const cents = try vec_index.train(gpa, vd.metric, cs.vec_dims, vconst, vd.lists);
        defer vec_index.freeCentroids(gpa, cents);
        const cc: []const []const f32 = cents;
        // One shared def (built once with explicit cleanup, reused rows).
        // NOTE: the element dupe runs inside a block with its own errdefer:
        // a function-scope defer armed before the element exists would free
        // uninitialized memory if the dupe throws (UAF, not just a leak).
        const tmpname = try gpa.dupe(u8, name);
        defer gpa.free(tmpname);
        const tmpcols: [][]u8 = blk: {
            const arr = try gpa.alloc([]u8, 1);
            errdefer gpa.free(arr);
            arr[0] = try gpa.dupe(u8, col);
            break :blk arr;
        };
        defer {
            gpa.free(tmpcols[0]);
            gpa.free(tmpcols);
        }
        var def_tmp = IndexDef{ .name = tmpname, .cols = tmpcols, .unique = false, .vector = vd };
        var postings: std.ArrayList(VectorPosting) = .empty;
        errdefer {
            for (postings.items) |*vp| vp.deinit(gpa);
            postings.deinit(gpa);
        }
        for (rows.items) |*scope| {
            const row = try scopeRow(gpa, schema.cols.len, scope);
            defer freeRow(gpa, row);
            var live = try buildVectorPosting(gpa, schema, &def_tmp, cc, row);
            postings.append(gpa, live) catch |e| {
                live.deinit(gpa);
                return e;
            };
        }
        const image = try vec_index.encodeCentroids(gpa, cs.vec_dims, cc, vd.quant);
        errdefer gpa.free(image);
        return .{ .image = image, .postings = postings };
    }

    /// REINDEX INDEX name: re-train one vector index's centroids over
    /// current rows and rebuild its postings, atomically (old postings
    /// deleted + new image + new postings in one Sink). Params come from
    /// the catalog def (REINDEX keeps them; change params via DROP +
    /// CREATE). Plain indexes track writes exactly and need no rebuild:
    /// rejected loudly.
    fn execReindex(self: *SQL, gpa: std.mem.Allocator, name: []const u8) !u64 {
        const owner = try self.findIndexTable(gpa, name);
        defer if (owner) |t| gpa.free(t);
        const tname = owner orelse return error.NoSuchIndex;
        var schema = try self.loadSchema(gpa, tname);
        defer schema.deinit();
        var vd: ?VectorDef = null;
        var col: ?[]const u8 = null;
        for (schema.indexes) |*def| {
            if (!std.mem.eql(u8, def.name, name)) continue;
            const v = def.vector orelse return error.NotAVectorIndex;
            vd = v;
            col = def.cols[0];
        }
        const vdef = vd orelse return error.NoSuchIndex;
        const vcol = col orelse return error.Corruption;
        var built = try self.trainVectorIndex(gpa, &schema, name, vcol, vdef);
        defer {
            gpa.free(built.image);
            for (built.postings.items) |*vp| vp.deinit(gpa);
            built.postings.deinit(gpa);
        }
        var sink = Sink.init(self);
        defer sink.deinit();
        // Delete the whole old posting family first (same-name keys would
        // otherwise linger when the new training assigns differently).
        const vfam = try vec_index.postingFamily(gpa, tname, name);
        defer gpa.free(vfam);
        const stale = try self.sScan(gpa, vfam);
        defer txn_mod.freeKVs(gpa, stale);
        for (stale) |*kv| try sink.delete(kv.key);
        const ckc = try vec_index.centroidsKey(gpa, tname, name);
        defer gpa.free(ckc);
        try sink.set(ckc, built.image);
        for (built.postings.items) |*vp| try sink.set(vp.key, vp.rowkey);
        try sink.apply();
        return 0;
    }

    /// Scope bindings (schema order) -> owned row values.
    fn scopeRow(gpa: std.mem.Allocator, ncols: usize, scope: *const Scope) ![]Value {
        if (scope.bindings.len != ncols) return error.Corruption;
        const row = try gpa.alloc(Value, ncols);
        var n: usize = 0;
        errdefer {
            var i: usize = 0;
            while (i < n) : (i += 1) row[i].deinit(gpa);
            gpa.free(row);
        }
        for (scope.bindings) |*bd| {
            row[n] = try bd.val.clone(gpa);
            n += 1;
        }
        return row;
    }

    /// Free a cloned column list.
    fn freeCols(gpa: std.mem.Allocator, cols: []ColSchema) void {
        for (cols) |*c| c.deinit(gpa);
        gpa.free(cols);
    }

    /// Deep-clone one index definition.
    fn cloneIndexDef(gpa: std.mem.Allocator, ix: *const IndexDef) !IndexDef {
        const name = try gpa.dupe(u8, ix.name);
        errdefer gpa.free(name);
        const cols = try gpa.alloc([]u8, ix.cols.len);
        errdefer gpa.free(cols);
        var n: usize = 0;
        errdefer {
            var i: usize = 0;
            while (i < n) : (i += 1) gpa.free(cols[i]);
        }
        for (ix.cols) |c| {
            cols[n] = try gpa.dupe(u8, c);
            n += 1;
        }
        // VectorDef is plain data (no heap): copies by value.
        return .{ .name = name, .cols = cols, .unique = ix.unique, .vector = ix.vector };
    }

    /// Clone column schemas (for schema-rewrite DDL).
    fn cloneCols(gpa: std.mem.Allocator, cols: []const ColSchema) ![]ColSchema {
        const out = try gpa.alloc(ColSchema, cols.len);
        errdefer gpa.free(out);
        for (cols, 0..) |*c, i| {
            out[i] = .{
                .name = try gpa.dupe(u8, c.name),
                .ctype = c.ctype,
                .vec_dims = c.vec_dims,
                .not_null = c.not_null,
                .pk = c.pk,
                .default = if (c.default) |*d| try d.clone(gpa) else null,
            };
        }
        return out;
    }

    fn execDropIndex(self: *SQL, gpa: std.mem.Allocator, name: []const u8, if_exists: bool) !u64 {
        const owner = try self.findIndexTable(gpa, name);
        defer if (owner) |t| gpa.free(t);
        const tname = owner orelse {
            if (if_exists) return 0;
            return error.NoSuchIndex;
        };
        var schema = try self.loadSchema(gpa, tname);
        defer schema.deinit();
        var keep: std.ArrayList(IndexDef) = .empty;
        defer {
            for (keep.items) |*ix| ix.deinit(gpa);
            keep.deinit(gpa);
        }
        var found = false;
        var dropped_vector = false;
        for (schema.indexes) |*ix| {
            if (std.mem.eql(u8, ix.name, name)) {
                found = true;
                dropped_vector = ix.vector != null;
                continue;
            }
            // Explicit handoff (append OOM must not strand the clone).
            const one = try cloneIndexDef(gpa, ix);
            keep.append(gpa, one) catch |e| {
                var m = one;
                m.deinit(gpa);
                return e;
            };
        }
        if (!found) return error.NoSuchIndex;
        var newschema = TableSchema{
            .name = try gpa.dupe(u8, schema.name),
            .cols = try cloneCols(gpa, schema.cols),
            .pk_index = schema.pk_index,
            .indexes = try keep.toOwnedSlice(gpa),
            .allocator = gpa,
        };
        defer newschema.deinit();
        const ck = try value_mod.catalogKey(gpa, tname);
        defer gpa.free(ck);
        const enc = try value_mod.encodeSchema(gpa, &newschema);
        defer gpa.free(enc);
        // Delete every entry key under x/<table>/<name>/.
        var xpfx: std.ArrayList(u8) = .empty;
        defer xpfx.deinit(gpa);
        try xpfx.appendSlice(gpa, value_mod.index_pfx);
        try xpfx.appendSlice(gpa, tname);
        try xpfx.append(gpa, '/');
        try xpfx.appendSlice(gpa, name);
        try xpfx.append(gpa, '/');
        const stale = try self.sScan(gpa, xpfx.items);
        defer txn_mod.freeKVs(gpa, stale);
        var sink = Sink.init(self);
        defer sink.deinit();
        try sink.set(ck, enc);
        for (stale) |*kv| try sink.delete(kv.key);
        // Vector droppings live under a separate prefix (plus the centroids
        // image): without this a same-name re-CREATE would resurrect stale
        // postings. Same atomic sink, so drop is all-or-nothing.
        if (dropped_vector) {
            const vfam = try vec_index.postingFamily(gpa, tname, name);
            defer gpa.free(vfam);
            const vstale = try self.sScan(gpa, vfam);
            defer txn_mod.freeKVs(gpa, vstale);
            for (vstale) |*kv| try sink.delete(kv.key);
            const ckc = try vec_index.centroidsKey(gpa, tname, name);
            defer gpa.free(ckc);
            try sink.delete(ckc);
        }
        try sink.apply();
        // DDL convention: 0 affected (DROP TABLE's row count is the legacy
        // exception, kept for its mass-delete reading).
        return 0;
    }

    fn execStmt(self: *SQL, gpa: std.mem.Allocator, stmt: *parse.Stmt) !u64 {
        return switch (stmt.*) {
            .create_table => |*ct| self.execCreate(gpa, ct),
            .drop_table => |*dt| self.execDrop(gpa, dt.name, dt.if_exists),
            .insert => |*ins| self.execInsert(gpa, ins),
            .update => |*u| self.execUpdate(gpa, u),
            .delete => |*d| self.execDelete(gpa, d),
            .begin => {
                try self.beginTxn(gpa);
                return 0;
            },
            .commit => {
                try self.commitTxn();
                return 0;
            },
            .rollback => {
                try self.rollbackTxn();
                return 0;
            },
            .savepoint => |name| {
                const t = &(self.txn orelse return error.NoTransaction);
                try t.savepoint(name);
                return 0;
            },
            .rollback_to => |name| {
                const t = &(self.txn orelse return error.NoTransaction);
                try t.rollbackTo(name);
                // Savepoint recovery heals a poisoned txn (Postgres-compatible).
                self.txn_err = null;
                return 0;
            },
            .release_sp => |name| {
                const t = &(self.txn orelse return error.NoTransaction);
                try t.releaseSavepoint(name);
                return 0;
            },
            .create_index => |*ci| return self.execCreateIndex(gpa, ci),
            .create_vector_index => |*ci| return self.execCreateVectorIndex(gpa, ci),
            .reindex => |*ri| return self.execReindex(gpa, ri.name),
            .drop_index => |*di| return self.execDropIndex(gpa, di.name, di.if_exists),
            .select => error.IsQuery,
            .explain => error.IsQuery,
        };
    }

    /// Load one vector index's centroids (owned matrix, free with
    /// `vec_index.freeCentroids`). Snapshot-aware via sGet, so
    /// create-then-write inside one transaction just works. A missing or
    /// malformed image means maintenance diverged: loud, like the plain
    /// rowkey-missing invariant in scanTable.
    fn loadVectorCentroids(
        self: *SQL,
        gpa: std.mem.Allocator,
        schema: *const TableSchema,
        def: *const IndexDef,
    ) ![][]f32 {
        const vd = def.vector orelse return error.Corruption;
        const ci = schema.colIndex(def.cols[0]) orelse return error.Corruption;
        const dims = schema.cols[ci].vec_dims;
        const ck = try vec_index.centroidsKey(gpa, schema.name, def.name);
        defer gpa.free(ck);
        const raw = try self.sGet(gpa, ck);
        defer if (raw) |x| gpa.free(x);
        const img = raw orelse return error.Corruption;
        return vec_index.decodeCentroids(gpa, img, dims, vd.lists, vd.quant);
    }

    /// Load a table schema (error.TableNotFound when absent; the
    /// `sql_catalog` view has no stored schema). Sees uncommitted DDL
    /// inside a transaction via the snapshot-aware read, and records the
    /// COMMITTED bytes for commit-time schema-conflict detection (concurrent
    /// DDL vs our row writes aborts with WriteConflict instead of silently
    /// poisoning rows with a stale column count).
    fn loadSchema(self: *SQL, gpa: std.mem.Allocator, table: []const u8) !TableSchema {
        if (std.mem.eql(u8, table, "sql_catalog")) return error.TableNotFound;
        if (std.mem.eql(u8, table, "sql_indexes")) return error.TableNotFound;
        const k = try value_mod.catalogKey(gpa, table);
        defer gpa.free(k);
        if (self.txn) |*t| {
            const committed = try self.db.get(k);
            defer if (committed) |x| gpa.free(x);
            try t.noteSchema(table, k, committed);
        }
        const v = try self.sGet(gpa, k);
        defer if (v) |x| gpa.free(x);
        const raw = v orelse return error.TableNotFound;
        return value_mod.decodeSchema(gpa, table, raw);
    }

    fn execCreate(self: *SQL, gpa: std.mem.Allocator, ct: *parse.CreateTable) !u64 {
        if (ct.name.len == 0 or std.mem.indexOfScalar(u8, ct.name, '/') != null) return error.BadTableName;
        if (std.mem.eql(u8, ct.name, "sql_catalog")) return error.ReservedName;
        const k = try value_mod.catalogKey(gpa, ct.name);
        defer gpa.free(k);
        if (try self.db.get(k)) |v| {
            gpa.free(v);
            if (ct.if_not_exists) return 0;
            return error.TableExists;
        }
        var cols: std.ArrayList(ColSchema) = .empty;
        defer {
            // On success ownership moves into `schema` + catalog write;
            // on failure everything built so far is released. Track via
            // explicit length: only elements are valid.
            for (cols.items) |*c| c.deinit(gpa);
            cols.deinit(gpa);
        }
        var pk_index: ?usize = null;
        for (ct.cols) |*c| {
            if (c.pk) {
                if (pk_index != null) return error.MultiPrimaryKey;
                pk_index = cols.items.len;
            }
            // Vectors are never PKs (no meaningful total order) and never
            // carry non-NULL defaults (literals would need DDL-time parsing;
            // DEFAULT NULL stays allowed).
            if (c.ctype == .vector and c.pk) return error.VectorPrimaryKey;
            if (c.ctype == .vector) {
                if (c.default) |*d| {
                    if (d.* != .null) return error.VectorDefault;
                }
            }
            // Defaults must be storable in the column (checked now, not
            // rows later — fail fast at DDL time).
            if (c.default) |*d| {
                var dv = try eval_mod.valueFromLiteral(gpa, d);
                defer dv.deinit(gpa);
                try checkStorable(c.ctype, &dv);
                if (dv.isNull() and c.not_null) return error.NotNullViolation;
            }
            const name = try gpa.dupe(u8, c.name);
            errdefer gpa.free(name);
            var def: ?Value = null;
            if (c.default) |*d| {
                def = try eval_mod.valueFromLiteral(gpa, d);
            }
            errdefer if (def) |*x| x.deinit(gpa);
            // Duplicate column names rejected.
            for (cols.items) |*prev| {
                if (std.mem.eql(u8, prev.name, name)) return error.DuplicateColumn;
            }
            try cols.append(gpa, .{
                .name = name,
                .ctype = c.ctype,
                .vec_dims = c.vec_dims,
                .not_null = c.not_null,
                .pk = c.pk,
                .default = def,
            });
        }
        if (pk_index == null) return error.NoPrimaryKey;
        // 表级 PRIMARY KEY 折叠发生在上方；以该方式折叠的向量在此被拒绝
        // （与列级检查相同规则）。
        for (cols.items) |*c| {
            if (c.ctype == .vector and c.pk) return error.VectorPrimaryKey;
        }
        // `toOwnedSlice` 将 `cols` 重置为空，因此上方清理 defer 从此 no-op；
        // 所有权位于 `schema`。
        var schema = TableSchema{
            .name = try gpa.dupe(u8, ct.name),
            .cols = try cols.toOwnedSlice(gpa),
            .pk_index = pk_index.?,
            .indexes = try gpa.alloc(IndexDef, 0),
            .allocator = gpa,
        };
        defer schema.deinit();
        const enc = try value_mod.encodeSchema(gpa, &schema);
        defer gpa.free(enc);
        var sink = Sink.init(self);
        defer sink.deinit();
        try sink.set(k, enc);
        try sink.apply();
        return 0;
    }

    fn execDrop(self: *SQL, gpa: std.mem.Allocator, name: []const u8, if_exists: bool) !u64 {
        var schema = self.loadSchema(gpa, name) catch |err| switch (err) {
            error.TableNotFound => if (if_exists) return 0 else return err,
            else => |e| return e,
        };
        defer schema.deinit();
        var sink = Sink.init(self);
        defer sink.deinit();
        const ck = try value_mod.catalogKey(gpa, name);
        defer gpa.free(ck);
        try sink.delete(ck);
        const pfx = try value_mod.rowPrefix(gpa, name);
        defer gpa.free(pfx);
        const rows = try self.sScan(gpa, pfx);
        defer txn_mod.freeKVs(gpa, rows);
        var n: u64 = 0;
        for (rows) |*kv| {
            try sink.delete(kv.key);
            n += 1;
        }
        // 次级索引条目位于独立前缀；也删除它们（返回行数仅含数据行）。
        // 向量 key 位于更另一前缀：在此删除防止后续同名表继承陈旧 postings。
        if (schema.indexes.len > 0) {
            const xpfx = try value_mod.indexRowPrefix(gpa, name);
            defer gpa.free(xpfx);
            const xrows = try self.sScan(gpa, xpfx);
            defer txn_mod.freeKVs(gpa, xrows);
            for (xrows) |*kv| try sink.delete(kv.key);
            for (schema.indexes) |*ix| {
                if (ix.vector == null) continue;
                const vfam = try vec_index.postingFamily(gpa, name, ix.name);
                defer gpa.free(vfam);
                const vstale = try self.sScan(gpa, vfam);
                defer txn_mod.freeKVs(gpa, vstale);
                for (vstale) |*kv| try sink.delete(kv.key);
                const ckc = try vec_index.centroidsKey(gpa, name, ix.name);
                defer gpa.free(ckc);
                try sink.delete(ckc);
            }
        }
        try sink.apply();
        return n;
    }

    /// 解析 INSERT 的目标列索引（显式列表或全部）。
    fn insertTargets(self: *SQL, gpa: std.mem.Allocator, schema: *const TableSchema, cols: ?[][]u8) ![]usize {
        _ = self;
        if (cols) |list| {
            const out = try gpa.alloc(usize, list.len);
            errdefer gpa.free(out);
            for (list, 0..) |c, i| {
                out[i] = schema.colIndex(c) orelse return error.NoSuchColumn;
            }
            var a: usize = 0;
            while (a < out.len) : (a += 1) {
                var b2: usize = a + 1;
                while (b2 < out.len) : (b2 += 1) {
                    if (out[a] == out[b2]) return error.DuplicateColumn;
                }
            }
            return out;
        }
        const out = try gpa.alloc(usize, schema.cols.len);
        for (out, 0..) |*o, i| o.* = i;
        return out;
    }

    fn execInsert(self: *SQL, gpa: std.mem.Allocator, ins: *parse.Insert) !u64 {
        var schema = try self.loadSchema(gpa, ins.table);
        defer schema.deinit();
        if (self.txn) |*t| try t.noteRowWrite(ins.table);
        const targets = try self.insertTargets(gpa, &schema, ins.cols);
        defer gpa.free(targets);
        var rows: std.ArrayList([]Value) = .empty;
        defer {
            for (rows.items) |row| {
                for (row) |*v| v.deinit(gpa);
                gpa.free(row);
            }
            rows.deinit(gpa);
        }
        if (ins.select) |sel| {
            var rs = try self.execSelect(gpa, sel);
            defer rs.deinit();
            for (rs.rows) |srow| {
                if (srow.len != targets.len) return error.ColumnCountMismatch;
                const row = try buildRowFromValues(gpa, &schema, targets, srow);
                errdefer freeRow(gpa, row);
                try rows.append(gpa, row);
            }
        } else {
            const scope = Scope{ .bindings = &.{} };
            for (ins.rows) |vrow| {
                if (vrow.len != targets.len) return error.ColumnCountMismatch;
                var evaled: std.ArrayList(Value) = .empty;
                defer {
                    for (evaled.items) |*v| v.deinit(gpa);
                    evaled.deinit(gpa);
                }
                // INSERT 表达式为常量（此处无 columns/aggregates 作用域，
                // eval 中大声失败）。
                for (vrow) |e| try evaled.append(gpa, try eval_mod.evalExpr(gpa, e, &scope));
                const row = try buildRowFromValues(gpa, &schema, targets, evaled.items);
                errdefer freeRow(gpa, row);
                try rows.append(gpa, row);
            }
        }
        // 唯一性：对 DB 与本语句内。
        var pks: std.ArrayList([]u8) = .empty;
        defer {
            for (pks.items) |kk| gpa.free(kk);
            pks.deinit(gpa);
        }
        for (rows.items) |row| {
            const kk = try value_mod.rowKey(gpa, ins.table, &row[schema.pk_index]);
            errdefer gpa.free(kk);
            if (try self.sGet(gpa, kk)) |v| {
                gpa.free(v);
                return error.DuplicateKey;
            }
            for (pks.items) |prev| {
                if (std.mem.eql(u8, prev, kk)) return error.DuplicateKey;
            }
            try pks.append(gpa, kk);
        }
        // 次级索引写入（+ 对 DB 与语句的 UNIQUE 检查）。
        var idx_seen: std.ArrayList([]u8) = .empty;
        defer {
            for (idx_seen.items) |s| gpa.free(s);
            idx_seen.deinit(gpa);
        }
        var idx_writes: std.ArrayList(BuiltEntry) = .empty;
        defer {
            for (idx_writes.items) |*be| be.deinit(gpa);
            idx_writes.deinit(gpa);
        }
        // 向量 postings 与 plain 条目同行（相同原子 sink）。
        // Centroids 每语句加载一次，而非每行。
        var vec_cents: std.ArrayList(struct {
            def: *IndexDef,
            cents: [][]f32,
        }) = .empty;
        defer {
            for (vec_cents.items) |*vm| vec_index.freeCentroids(gpa, vm.cents);
            vec_cents.deinit(gpa);
        }
        for (schema.indexes) |*def| {
            if (def.vector != null) {
                const cents = try self.loadVectorCentroids(gpa, &schema, def);
                errdefer vec_index.freeCentroids(gpa, cents);
                try vec_cents.append(gpa, .{ .def = def, .cents = cents });
            }
        }
        var vec_writes: std.ArrayList(VectorPosting) = .empty;
        defer {
            for (vec_writes.items) |*vp| vp.deinit(gpa);
            vec_writes.deinit(gpa);
        }
        for (rows.items) |row| {
            for (schema.indexes) |*def| {
                if (def.vector != null) continue; // 下方处理
                // 显式所有权交接（转移时无 errdefer：后续失败不得释放已移动条目）。
                var be = try value_mod.buildIndexEntry(gpa, ins.table, &schema, def, row) orelse continue;
                if (def.unique) {
                    checkUnique(self, gpa, &be, null, &idx_seen) catch |e| {
                        be.deinit(gpa);
                        return e;
                    };
                    // 并发 txn 声明（fail-fast NOWAIT）。
                    if (self.txn) |*t| t.registerUnique(be.key[0..be.pfxlen]) catch |e| {
                        be.deinit(gpa);
                        return e;
                    };
                }
                idx_writes.append(gpa, be) catch |e| {
                    be.deinit(gpa);
                    return e;
                };
            }
            for (vec_cents.items) |*vm| {
                // 显式交接，与上方 plain 条目相同纪律：
                // 列表成功时拥有，仅 append 失败时释放。
                var live = try buildVectorPosting(gpa, &schema, vm.def, vm.cents, row);
                vec_writes.append(gpa, live) catch |e| {
                    live.deinit(gpa);
                    return e;
                };
            }
        }
        var sink = Sink.init(self);
        defer sink.deinit();
        for (rows.items, 0..) |row, i| {
            var vb: std.ArrayList(u8) = .empty;
            defer vb.deinit(gpa);
            try util.encodeUvarint(&vb, gpa, row.len);
            for (row) |*v| try value_mod.encodeValue(&vb, gpa, v);
            try sink.set(pks.items[i], vb.items);
        }
        for (idx_writes.items) |*be| {
            try sink.set(be.key, be.rowkey);
        }
        for (vec_writes.items) |*vp| {
            try sink.set(vp.key, vp.rowkey);
        }
        try sink.apply();
        return @intCast(rows.items.len);
    }

    /// 将存储的行镜像解码为拥有的作用域（schema 顺序）。
    fn decodeScope(gpa: std.mem.Allocator, schema: *const TableSchema, raw: []const u8) !Scope {
        var pos: usize = 0;
        const n = try util.decodeUvarint(raw);
        pos += n.len;
        if (n.value != schema.cols.len) return error.Corruption;
        var blist: std.ArrayList(Binding) = .empty;
        var blen: usize = 0; // errdefer 的已初始化前缀长度
        errdefer {
            var bi: usize = 0;
            while (bi < blen) : (bi += 1) {
                gpa.free(blist.items[bi].table);
                gpa.free(blist.items[bi].col);
                blist.items[bi].val.deinit(gpa);
            }
            blist.deinit(gpa);
        }
        var i: usize = 0;
        while (i < n.value) : (i += 1) {
            const v = try value_mod.decodeValue(gpa, raw, &pos);
            const t = gpa.dupe(u8, schema.name) catch |e| {
                var m = v;
                m.deinit(gpa);
                return e;
            };
            const cn = gpa.dupe(u8, schema.cols[i].name) catch |e| {
                var m = v;
                m.deinit(gpa);
                gpa.free(t);
                return e;
            };
            blist.append(gpa, .{ .table = t, .col = cn, .val = v }) catch |e| {
                var m = v;
                m.deinit(gpa);
                gpa.free(t);
                gpa.free(cn);
                return e;
            };
            blen += 1;
        }
        return .{ .bindings = try blist.toOwnedSlice(gpa) };
    }

    /// 将一个表扫描为拥有的行作用域（值克隆，schema 顺序）。
    /// 快照感知：事务内看到 txn 自身写入。
    /// 有 `use` 时 seek 索引前缀而非全表扫描；有 `vuse` 时仅扫描 IVF
    /// 候选列表；调用方的 WHERE 仍随后过滤（规划是建议性的）。两者同时
    /// 存在时 `use` 胜出（精确前缀胜过近似列表）。
    fn scanTable(
        self: *SQL,
        gpa: std.mem.Allocator,
        schema: *const TableSchema,
        use: ?*const IndexUse,
        vuse: ?*const VectorUse,
    ) !std.ArrayList(Scope) {
        var out: std.ArrayList(Scope) = .empty;
        errdefer {
            for (out.items) |*s| s.deinit(gpa);
            out.deinit(gpa);
        }
        if (use) |u| {
            const def = &schema.indexes[u.def_index];
            const pfx = try value_mod.indexPrefix(gpa, schema.name, def, u.prefix);
            defer gpa.free(pfx);
            const hits = try self.sScan(gpa, pfx);
            defer txn_mod.freeKVs(gpa, hits);
            for (hits) |*h| {
                // 条目值携带完整行 key：单一真相来源，通过相同读路径快照一致。
                // 无行的条目意味着维护发散：大声失败，从不静默跳过
                // （那会隐藏索引损坏）。
                const row = try self.sGet(gpa, h.value);
                defer if (row) |x| gpa.free(x);
                const raw = row orelse return error.Corruption;
                try out.append(gpa, try decodeScope(gpa, schema, raw));
            }
            return out;
        }
        if (vuse) |vu| {
            // IVF 候选扫描：null 列表 + nprobe 列表 -> rowkeys -> rows。
            // null 列表是强制的（NULL 在 ORDER BY 中排序在前；省略会丢掉
            // 精确路径返回的前几行）。与上方相同的 rowkey-missing 规则；
            // 无需去重（每个行每个向量索引恰好拥有一个 posting）。
            const def = &schema.indexes[vu.def_index];
            const vd = def.vector orelse return error.Corruption;
            const cents = try self.loadVectorCentroids(gpa, schema, def);
            defer vec_index.freeCentroids(gpa, cents);
            const qd = try vec_codec.decode(vu.query);
            var qrow = try gpa.alloc(f32, qd.dims);
            defer gpa.free(qrow);
            var qi: usize = 0;
            while (qi < qd.dims) : (qi += 1) qrow[qi] = qd.at(qi);
            const cc: []const []const f32 = cents;
            const lists = try vec_index.nearestLists(gpa, vd.metric, cc, qrow, vd.nprobe);
            defer gpa.free(lists);
            const null_pfx = try vec_index.postingPrefix(gpa, schema.name, def.name, vec_index.null_list);
            defer gpa.free(null_pfx);
            const null_hits = try self.sScan(gpa, null_pfx);
            defer txn_mod.freeKVs(gpa, null_hits);
            for (null_hits) |*h| {
                const row = try self.sGet(gpa, h.value);
                defer if (row) |x| gpa.free(x);
                const raw = row orelse return error.Corruption;
                try out.append(gpa, try decodeScope(gpa, schema, raw));
            }
            for (lists) |li| {
                const pfx = try vec_index.postingPrefix(gpa, schema.name, def.name, li);
                defer gpa.free(pfx);
                const hits = try self.sScan(gpa, pfx);
                defer txn_mod.freeKVs(gpa, hits);
                for (hits) |*h| {
                    const row = try self.sGet(gpa, h.value);
                    defer if (row) |x| gpa.free(x);
                    const raw = row orelse return error.Corruption;
                    try out.append(gpa, try decodeScope(gpa, schema, raw));
                }
            }
            // 剖析钩子：此加速扫描为多少输出行获取了多少候选
            // （见 vec_candidates）。
            self.db.noteVectorScan(out.items.len);
            return out;
        }
        const pfx = try value_mod.rowPrefix(gpa, schema.name);
        defer gpa.free(pfx);
        const kvs = try self.sScan(gpa, pfx);
        defer txn_mod.freeKVs(gpa, kvs);
        for (kvs) |*kv| {
            try out.append(gpa, try decodeScope(gpa, schema, kv.value));
        }
        return out;
    }

    fn execUpdate(self: *SQL, gpa: std.mem.Allocator, u: *parse.Update) !u64 {
        var schema = try self.loadSchema(gpa, u.table);
        defer schema.deinit();
        if (self.txn) |*t| try t.noteRowWrite(u.table);
        const alias = u.alias orelse u.table;
        var rows = try self.scanTable(gpa, &schema, null, null);
        defer {
            for (rows.items) |*s| s.deinit(gpa);
            rows.deinit(gpa);
        }
        for (u.sets) |*s| {
            if (schema.colIndex(s.col) == null) return error.NoSuchColumn;
        }
        var ops: std.ArrayList(UpdateOp) = .empty;
        defer {
            for (ops.items) |*o| o.deinit(gpa);
            ops.deinit(gpa);
        }
        for (rows.items) |*scope| {
            if (!std.mem.eql(u8, alias, u.table)) try scope_mod.rescopeAlias(gpa, scope, alias);
            if (u.where_clause) |w| {
                if (!(try eval_mod.evalWhere(gpa, w, scope))) continue;
            }
            const new_row = try gpa.alloc(Value, schema.cols.len);
            errdefer gpa.free(new_row);
            for (schema.cols, 0..) |_, i| new_row[i] = try scope.bindings[i].val.clone(gpa);
            errdefer freeRow(gpa, new_row);
            for (u.sets) |*s| {
                const ti = schema.colIndex(s.col).?;
                const cs = &schema.cols[ti];
                var v = try eval_mod.evalExpr(gpa, s.e, scope);
                defer v.deinit(gpa);
                var cv = try coerceForStore(gpa, cs, &v);
                if (cv.isNull() and cs.not_null) {
                    cv.deinit(gpa);
                    return error.NotNullViolation;
                }
                new_row[ti].deinit(gpa);
                new_row[ti] = cv;
            }
            var old_pk = try scope.bindings[schema.pk_index].val.clone(gpa);
            errdefer old_pk.deinit(gpa);
            var new_pk = try new_row[schema.pk_index].clone(gpa);
            errdefer new_pk.deinit(gpa);
            if (scope.bindings.len != schema.cols.len) return error.Corruption;
            const old_row = try gpa.alloc(Value, schema.cols.len);
            var filled_old: usize = 0;
            errdefer {
                var ci: usize = 0;
                while (ci < filled_old) : (ci += 1) old_row[ci].deinit(gpa);
                gpa.free(old_row);
            }
            for (scope.bindings, 0..) |*bd, bi| {
                old_row[bi] = try bd.val.clone(gpa);
                filled_old += 1;
            }
            try ops.append(gpa, .{ .old_pk = old_pk, .new_pk = new_pk, .row = new_row, .old_row = old_row });
        }
        if (ops.items.len == 0) return 0;
        // PK 移动对未触动行与 batch 内的唯一性。
        // PK 链（A->B 而 B->C 在一条语句内）大声拒绝：
        // batch 顺序非我们的语义，因此拒绝猜测。
        // 次级索引 delta（+ UNIQUE 检查）。在任何 sink 写入前构建，
        // 使违例以零部分效果中止。
        var idx_seen: std.ArrayList([]u8) = .empty;
        defer {
            for (idx_seen.items) |s| gpa.free(s);
            idx_seen.deinit(gpa);
        }
        var idx_dels: std.ArrayList(BuiltEntry) = .empty;
        defer {
            for (idx_dels.items) |*be| be.deinit(gpa);
            idx_dels.deinit(gpa);
        }
        var idx_sets: std.ArrayList(BuiltEntry) = .empty;
        defer {
            for (idx_sets.items) |*be| be.deinit(gpa);
            idx_sets.deinit(gpa);
        }
        // 向量 posting delta，相同的构建先于写入纪律。
        var vec_cents: std.ArrayList(struct {
            def: *IndexDef,
            cents: [][]f32,
        }) = .empty;
        defer {
            for (vec_cents.items) |*vm| vec_index.freeCentroids(gpa, vm.cents);
            vec_cents.deinit(gpa);
        }
        for (schema.indexes) |*def| {
            if (def.vector != null) {
                const cents = try self.loadVectorCentroids(gpa, &schema, def);
                errdefer vec_index.freeCentroids(gpa, cents);
                try vec_cents.append(gpa, .{ .def = def, .cents = cents });
            }
        }
        var vec_dels: std.ArrayList(VectorPosting) = .empty;
        defer {
            for (vec_dels.items) |*vp| vp.deinit(gpa);
            vec_dels.deinit(gpa);
        }
        var vec_sets: std.ArrayList(VectorPosting) = .empty;
        defer {
            for (vec_sets.items) |*vp| vp.deinit(gpa);
            vec_sets.deinit(gpa);
        }
        for (ops.items) |*o| {
            for (schema.indexes) |*def| {
                if (def.vector != null) continue; // 下方向量 delta
                // 显式交接标志：一旦条目移入列表，其 errdefer 解除
                // （后续失败不得释放它）。
                var obe = try value_mod.buildIndexEntry(gpa, u.table, &schema, def, o.old_row);
                var obe_live = obe != null;
                errdefer if (obe_live) {
                    if (obe) |*x| x.deinit(gpa);
                };
                var nbe = try value_mod.buildIndexEntry(gpa, u.table, &schema, def, o.row);
                var nbe_live = nbe != null;
                errdefer if (nbe_live) {
                    if (nbe) |*x| x.deinit(gpa);
                };
                if (obe != null and nbe != null and std.mem.eql(u8, obe.?.key, nbe.?.key)) {
                    // 被索引值（与 PK）未变：无事可做。
                    if (obe) |*x| x.deinit(gpa);
                    if (nbe) |*x| x.deinit(gpa);
                    obe_live = false;
                    nbe_live = false;
                    continue;
                }
                if (nbe) |*x| {
                    if (def.unique) {
                        // 忽略正在移走的自身条目（PK/列移动不得自冲突；
                        // 真实冲突仍通过前缀 mates 触发）。
                        const ignore = if (obe) |*ox| ox.key else null;
                        try checkUnique(self, gpa, x, ignore, &idx_seen);
                        if (self.txn) |*t| try t.registerUnique(x.key[0..x.pfxlen]);
                    }
                    try idx_sets.append(gpa, x.*);
                    nbe_live = false;
                }
                if (obe) |*x| {
                    try idx_dels.append(gpa, x.*);
                    obe_live = false;
                }
            }
            // 每 op 的向量 delta：相同 key 意味着没有移动。
            // （postings 从不跳过——NULL 行拥有 null-list key——因此 old/new
            // 始终存在并直接比较。交接标志在所有权转入列表后解除每个 errdefer；
            // 没有它们，后续失败会双重释放。）
            for (vec_cents.items) |*vm| {
                var op_old = try buildVectorPosting(gpa, &schema, vm.def, vm.cents, o.old_row);
                var old_live = true;
                errdefer if (old_live) op_old.deinit(gpa);
                var op_new = try buildVectorPosting(gpa, &schema, vm.def, vm.cents, o.row);
                var new_live = true;
                errdefer if (new_live) op_new.deinit(gpa);
                if (std.mem.eql(u8, op_old.key, op_new.key)) {
                    op_old.deinit(gpa);
                    old_live = false;
                    op_new.deinit(gpa);
                    new_live = false;
                    continue;
                }
                try vec_sets.append(gpa, op_new);
                new_live = false;
                try vec_dels.append(gpa, op_old);
                old_live = false;
            }
        }
        var sink = Sink.init(self);
        defer sink.deinit();
        for (ops.items) |*o| {
            const old_k = try value_mod.rowKey(gpa, u.table, &o.old_pk);
            defer gpa.free(old_k);
            const new_k = try value_mod.rowKey(gpa, u.table, &o.new_pk);
            defer gpa.free(new_k);
            if (!std.mem.eql(u8, old_k, new_k)) {
                if (try self.sGet(gpa, new_k)) |v| {
                    gpa.free(v);
                    return error.DuplicateKey;
                }
                for (ops.items) |*o2| {
                    if (o2 == o) continue;
                    const k2 = try value_mod.rowKey(gpa, u.table, &o2.new_pk);
                    defer gpa.free(k2);
                    if (std.mem.eql(u8, new_k, k2)) return error.DuplicateKey;
                    const s2 = try value_mod.rowKey(gpa, u.table, &o2.old_pk);
                    defer gpa.free(s2);
                    if (std.mem.eql(u8, new_k, s2)) return error.DuplicateKey;
                }
                try sink.delete(old_k);
            }
            var vb: std.ArrayList(u8) = .empty;
            defer vb.deinit(gpa);
            try util.encodeUvarint(&vb, gpa, o.row.len);
            for (o.row) |*v| try value_mod.encodeValue(&vb, gpa, v);
            try sink.set(new_k, vb.items);
        }
        for (idx_dels.items) |*be| try sink.delete(be.key);
        for (idx_sets.items) |*be| try sink.set(be.key, be.rowkey);
        for (vec_dels.items) |*vp| try sink.delete(vp.key);
        for (vec_sets.items) |*vp| try sink.set(vp.key, vp.rowkey);
        try sink.apply();
        return @intCast(ops.items.len);
    }

    fn execDelete(self: *SQL, gpa: std.mem.Allocator, d: *parse.Delete) !u64 {
        var schema = try self.loadSchema(gpa, d.table);
        defer schema.deinit();
        if (self.txn) |*t| try t.noteRowWrite(d.table);
        const alias = d.alias orelse d.table;
        var rows = try self.scanTable(gpa, &schema, null, null);
        defer {
            for (rows.items) |*s| s.deinit(gpa);
            rows.deinit(gpa);
        }
        var sink = Sink.init(self);
        defer sink.deinit();
        var n: u64 = 0;
        // 向量 centroids 每语句一次（缺失镜像 = Corruption，与 scanTable 中
        // rowkey-missing 相同规则）。
        var vec_cents: std.ArrayList(struct {
            def: *IndexDef,
            cents: [][]f32,
        }) = .empty;
        defer {
            for (vec_cents.items) |*vm| vec_index.freeCentroids(gpa, vm.cents);
            vec_cents.deinit(gpa);
        }
        for (schema.indexes) |*def| {
            if (def.vector != null) {
                const cents = try self.loadVectorCentroids(gpa, &schema, def);
                errdefer vec_index.freeCentroids(gpa, cents);
                try vec_cents.append(gpa, .{ .def = def, .cents = cents });
            }
        }
        for (rows.items) |*scope| {
            if (!std.mem.eql(u8, alias, d.table)) try scope_mod.rescopeAlias(gpa, scope, alias);
            if (d.where_clause) |w| {
                if (!(try eval_mod.evalWhere(gpa, w, scope))) continue;
            }
            var pk = try scope.bindings[schema.pk_index].val.clone(gpa);
            defer pk.deinit(gpa);
            const kk = try value_mod.rowKey(gpa, d.table, &pk);
            defer gpa.free(kk);
            try sink.delete(kk);
            // 被删除行的次级索引条目。
            if (schema.indexes.len > 0) {
                if (scope.bindings.len != schema.cols.len) return error.Corruption;
                const tmp = try gpa.alloc(Value, schema.cols.len);
                defer gpa.free(tmp);
                for (scope.bindings, 0..) |*bd, bi| tmp[bi] = bd.val;
                for (schema.indexes) |*def| {
                    if (def.vector != null) continue; // 下方向量删除
                    // 显式交接（仅下方无 append 路径）。
                    if (try value_mod.buildIndexEntry(gpa, d.table, &schema, def, tmp)) |be| {
                        var entry = be;
                        defer entry.deinit(gpa);
                        try sink.delete(entry.key);
                    }
                }
                for (vec_cents.items) |*vm| {
                    // 此处无转移（sink.delete 借用 key；batch 复制它）：
                    // plain defer 恰好释放一次。
                    var live = try buildVectorPosting(gpa, &schema, vm.def, vm.cents, tmp);
                    defer live.deinit(gpa);
                    try sink.delete(live.key);
                }
            }
            n += 1;
        }
        if (n > 0) try sink.apply();
        return n;
    }

    // ---- SELECT ----

    fn execSelect(self: *SQL, gpa: std.mem.Allocator, sel: *parse.Select) !ResultSet {
        var tables: std.ArrayList(BoundTable) = .empty;
        defer {
            for (tables.items) |*t| t.deinit(gpa);
            tables.deinit(gpa);
        }
        // v1 planner：无 join 的单表可 seek；其它情况 seq-scan（未限定列在
        // 多表间歧义，且错表 seek 会丢行——因此多表从不 seek）。
        for (sel.from, 0..) |*tr, ti| {
            const seek_ok = sel.from.len == 1 and ti == 0 and tr.joins.len == 0;
            try self.bindTable(gpa, tr, &tables, if (seek_ok) sel.where_clause else null, if (seek_ok) sel else null);
        }
        var rows = try self.buildRows(gpa, sel, &tables);
        defer {
            for (rows.items) |*s| s.deinit(gpa);
            rows.deinit(gpa);
        }
        var rw = Rewriter{ .gpa = gpa, .nodes = .empty, .lists = .empty };
        defer rw.deinit();
        var out = try self.project(gpa, sel, &tables, rows.items, &rw);
        defer out.deinit();
        return self.finish(gpa, sel, &out);
    }

    fn bindTable(
        self: *SQL,
        gpa: std.mem.Allocator,
        tr: *parse.TableRef,
        tables: *std.ArrayList(BoundTable),
        where_clause: ?*parse.Expr,
        vsel: ?*const parse.Select,
    ) !void {
        const new_alias = tr.alias orelse tr.table;
        for (tables.items) |*t| {
            if (std.mem.eql(u8, t.alias, new_alias)) return error.DuplicateAlias;
        }
        if (std.mem.eql(u8, tr.table, "sql_catalog")) {
            if (tr.joins.len > 0) return error.UnsupportedJoin;
            const rows = try self.catalogRows(gpa, new_alias);
            errdefer {
                for (rows) |*s| s.deinit(gpa);
                gpa.free(rows);
            }
            try tables.append(gpa, .{
                .alias = try gpa.dupe(u8, new_alias),
                .schema = null,
                .view_cols = catalog_view_cols,
                .rows = rows,
            });
            return;
        }
        if (std.mem.eql(u8, tr.table, "sql_indexes")) {
            if (tr.joins.len > 0) return error.UnsupportedJoin;
            // 视图从不 seek（构造上很小）。
            const rows = try self.indexViewRows(gpa, new_alias);
            errdefer {
                for (rows) |*s| s.deinit(gpa);
                gpa.free(rows);
            }
            try tables.append(gpa, .{
                .alias = try gpa.dupe(u8, new_alias),
                .schema = null,
                .view_cols = indexes_view_cols,
                .rows = rows,
            });
            return;
        }
        var schema = try self.loadSchema(gpa, tr.table);
        errdefer schema.deinit();
        // 计划 seek（仅单表；WHERE 过滤仍随后运行，因此规划只能跳过行，
        // 永不编造）。向量规划同样收窄，并在两者都匹配时败给相等 seek
        // （精确前缀胜过近似列表）。
        var use: ?IndexUse = null;
        defer if (use) |*u| u.deinit(gpa);
        if (where_clause) |w| {
            const alias = tr.alias orelse tr.table;
            use = try planTableUse(gpa, &schema, alias, w);
        }
        var vuse: ?VectorUse = null;
        defer if (vuse) |*v| v.deinit(gpa);
        if (use == null) {
            if (vsel) |s| {
                const alias = tr.alias orelse tr.table;
                vuse = try planVectorUse(gpa, &schema, alias, s);
            }
        }
        var rows = try self.scanTable(
            gpa,
            &schema,
            if (use) |*u| u else null,
            if (vuse) |*v| v else null,
        );
        errdefer {
            for (rows.items) |*s| s.deinit(gpa);
            rows.deinit(gpa);
        }
        for (rows.items) |*s| {
            for (s.bindings) |*bd| {
                gpa.free(bd.table);
                bd.table = try gpa.dupe(u8, new_alias);
            }
        }
        for (tr.joins) |*j| {
            const jalias = j.alias orelse j.table;
            if (std.mem.eql(u8, jalias, new_alias)) return error.DuplicateAlias;
            for (tables.items) |*t| {
                if (std.mem.eql(u8, t.alias, jalias)) return error.DuplicateAlias;
            }
            if (std.mem.eql(u8, j.table, "sql_catalog")) return error.UnsupportedJoin;
            var jschema = try self.loadSchema(gpa, j.table);
            defer jschema.deinit();
            var jrows = try self.scanTable(gpa, &jschema, null, null);
            defer {
                for (jrows.items) |*s| s.deinit(gpa);
                jrows.deinit(gpa);
            }
            for (jrows.items) |*s| {
                for (s.bindings) |*bd| {
                    gpa.free(bd.table);
                    bd.table = try gpa.dupe(u8, jalias);
                }
            }
            var combined: std.ArrayList(Scope) = .empty;
            errdefer {
                for (combined.items) |*s| s.deinit(gpa);
                combined.deinit(gpa);
            }
            for (rows.items) |*l| {
                for (jrows.items) |*rr| {
                    var m = try scope_mod.mergeScopes(gpa, l, rr);
                    errdefer m.deinit(gpa);
                    if (try eval_mod.evalWhere(gpa, j.on, &m)) {
                        try combined.append(gpa, m);
                    } else {
                        m.deinit(gpa);
                    }
                }
            }
            for (rows.items) |*s| s.deinit(gpa);
            rows.deinit(gpa);
            rows = combined;
        }
        try tables.append(gpa, .{
            .alias = try gpa.dupe(u8, new_alias),
            .schema = schema,
            .view_cols = null,
            .rows = try rows.toOwnedSlice(gpa),
        });
    }

    /// 追加一个绑定并精确清理（errdefer 不得跨越转移：后续失败不得释放
    /// 已移入部分）。
    fn appendBinding(
        gpa: std.mem.Allocator,
        blist: *std.ArrayList(Binding),
        table: []const u8,
        col: []const u8,
        val: Value,
    ) !void {
        const t = try gpa.dupe(u8, table);
        errdefer gpa.free(t);
        const c = try gpa.dupe(u8, col);
        errdefer gpa.free(c);
        // `val` 成功时移入；仅 append 失败时在此释放。
        blist.append(gpa, .{ .table = t, .col = c, .val = val }) catch |e| {
            gpa.free(t);
            gpa.free(c);
            var m = val;
            m.deinit(gpa);
            return e;
        };
    }

    /// 只读 catalog 视图行（name TEXT, sql TEXT），重新标记到别名。
    fn catalogRows(self: *SQL, gpa: std.mem.Allocator, alias: []const u8) ![]Scope {
        var out: std.ArrayList(Scope) = .empty;
        errdefer {
            for (out.items) |*s| s.deinit(gpa);
            out.deinit(gpa);
        }
        const kvs = try self.sScan(gpa, value_mod.catalog_pfx);
        defer txn_mod.freeKVs(gpa, kvs);
        for (kvs) |*kv| {
            const full = kv.key;
            if (!std.mem.startsWith(u8, full, value_mod.catalog_pfx)) continue;
            const tname = full[value_mod.catalog_pfx.len..];
            var schema = value_mod.decodeSchema(gpa, tname, kv.value) catch continue;
            defer schema.deinit();
            var blist: std.ArrayList(Binding) = .empty;
            var blen: usize = 0;
            errdefer {
                var bi: usize = 0;
                while (bi < blen) : (bi += 1) {
                    gpa.free(blist.items[bi].table);
                    gpa.free(blist.items[bi].col);
                    blist.items[bi].val.deinit(gpa);
                }
                blist.deinit(gpa);
            }
            // 值直接移入绑定（无具名临时值带 errdefer，那会在移动后双重释放）。
            try appendBinding(gpa, &blist, alias, "name", .{ .text = try gpa.dupe(u8, tname) });
            blen += 1;
            try appendBinding(gpa, &blist, alias, "sql", .{ .text = try renderCreate(gpa, &schema) });
            blen += 1;
            try out.append(gpa, .{ .bindings = try blist.toOwnedSlice(gpa) });
        }
        return out.toOwnedSlice(gpa);
    }

    /// 只读索引视图行（name/is_unique/tbl/cols），重新标记。
    fn indexViewRows(self: *SQL, gpa: std.mem.Allocator, alias: []const u8) ![]Scope {
        var out: std.ArrayList(Scope) = .empty;
        errdefer {
            for (out.items) |*s| s.deinit(gpa);
            out.deinit(gpa);
        }
        const kvs = try self.sScan(gpa, value_mod.catalog_pfx);
        defer txn_mod.freeKVs(gpa, kvs);
        for (kvs) |*kv| {
            const full = kv.key;
            if (!std.mem.startsWith(u8, full, value_mod.catalog_pfx)) continue;
            const tname = full[value_mod.catalog_pfx.len..];
            var schema = value_mod.decodeSchema(gpa, tname, kv.value) catch continue;
            defer schema.deinit();
            for (schema.indexes) |*ix| {
                var colcsv: std.ArrayList(u8) = .empty;
                errdefer colcsv.deinit(gpa);
                for (ix.cols, 0..) |c, i| {
                    if (i > 0) try colcsv.append(gpa, ',');
                    try colcsv.appendSlice(gpa, c);
                }
                var blist: std.ArrayList(Binding) = .empty;
                var blen: usize = 0;
                errdefer {
                    var bi: usize = 0;
                    while (bi < blen) : (bi += 1) {
                        gpa.free(blist.items[bi].table);
                        gpa.free(blist.items[bi].col);
                        blist.items[bi].val.deinit(gpa);
                    }
                    blist.deinit(gpa);
                }
                try appendBinding(gpa, &blist, alias, "name", .{ .text = try gpa.dupe(u8, ix.name) });
                blen += 1;
                try appendBinding(gpa, &blist, alias, "tbl", .{ .text = try gpa.dupe(u8, tname) });
                blen += 1;
                try appendBinding(gpa, &blist, alias, "is_unique", .{ .integer = if (ix.unique) 1 else 0 });
                blen += 1;
                // appendBinding 成功时取值，失败时释放：无论哪种方式 errdefer
                // 都不得跨越移动。
                try appendBinding(gpa, &blist, alias, "cols", .{ .text = try colcsv.toOwnedSlice(gpa) });
                blen += 1;
                // 向量参数（NULL = 非向量索引）：kind/vmetric 文本，
                // vlists/vnprobe 整数。
                if (ix.vector) |vd| {
                    try appendBinding(gpa, &blist, alias, "kind", .{ .text = try gpa.dupe(u8, "ivf") });
                    blen += 1;
                    try appendBinding(gpa, &blist, alias, "vmetric", .{ .text = try gpa.dupe(u8, vd.metric.name()) });
                    blen += 1;
                    try appendBinding(gpa, &blist, alias, "vlists", .{ .integer = @intCast(vd.lists) });
                    blen += 1;
                    try appendBinding(gpa, &blist, alias, "vnprobe", .{ .integer = @intCast(vd.nprobe) });
                    blen += 1;
                    try appendBinding(gpa, &blist, alias, "vquant", .{ .text = try gpa.dupe(u8, vd.quant.name()) });
                    blen += 1;
                } else {
                    try appendBinding(gpa, &blist, alias, "kind", .{ .text = try gpa.dupe(u8, "btree") });
                    blen += 1;
                    try appendBinding(gpa, &blist, alias, "vmetric", .null);
                    blen += 1;
                    try appendBinding(gpa, &blist, alias, "vlists", .null);
                    blen += 1;
                    try appendBinding(gpa, &blist, alias, "vnprobe", .null);
                    blen += 1;
                    try appendBinding(gpa, &blist, alias, "vquant", .null);
                    blen += 1;
                }
                try out.append(gpa, .{ .bindings = try blist.toOwnedSlice(gpa) });
            }
        }
        return out.toOwnedSlice(gpa);
    }

    /// EXPLAIN：每表一个 TEXT 列（"plan"）描述访问路径。共享真实 planner，
    /// 因此描述不能与执行漂移。
    fn execExplain(self: *SQL, gpa: std.mem.Allocator, ex: *const parse.Explain) !ResultSet {
        const sel = ex.sel;
        var lines: std.ArrayList([]u8) = .empty;
        errdefer {
            for (lines.items) |l| gpa.free(l);
            lines.deinit(gpa);
        }
        // ANALYZE 先执行 SELECT（语法上只读；事务内的 FOR UPDATE 像普通
        // SELECT 一样锁）。执行错误在没有任何 plan 行的情况下传播：actuals
        // 仅在查询实际运行时存在。
        var actual_rows: usize = 0;
        var actual_us: i128 = 0;
        var vec_scans0: u64 = 0;
        var vec_cand0: u64 = 0;
        if (ex.analyze) {
            const m0 = self.db.getMetrics();
            vec_scans0 = m0.vec_index_scans;
            vec_cand0 = m0.vec_candidates;
            const t0 = self.db.nowNs();
            var rs = try self.execSelect(gpa, sel);
            defer rs.deinit();
            const t1 = self.db.nowNs();
            actual_rows = rs.rows.len;
            // 钳制时钟偏移（NTP 步进）而非打印负 us。
            actual_us = @divTrunc(@max(t1 - t0, 0), 1000);
        }
        if (sel.from.len == 0) {
            try lines.append(gpa, try gpa.dupe(u8, "Result"));
        }
        for (sel.from) |*tr| {
            const alias = tr.alias orelse tr.table;
            const seek_ok = sel.from.len == 1 and tr.joins.len == 0 and
                !std.mem.eql(u8, tr.table, "sql_catalog") and
                !std.mem.eql(u8, tr.table, "sql_indexes");
            if (seek_ok) {
                var schema = try self.loadSchema(gpa, tr.table);
                defer schema.deinit();
                var use = try planTableUse(gpa, &schema, alias, sel.where_clause);
                defer if (use) |*u| u.deinit(gpa);
                if (use) |*u| {
                    const def = &schema.indexes[u.def_index];
                    var line: std.ArrayList(u8) = .empty;
                    errdefer line.deinit(gpa);
                    try line.appendSlice(gpa, "Index Seek ");
                    try line.appendSlice(gpa, def.name);
                    try line.appendSlice(gpa, " ON ");
                    try line.appendSlice(gpa, alias);
                    try line.appendSlice(gpa, " (");
                    var i: usize = 0;
                    while (i < u.nprefix) : (i += 1) {
                        if (i > 0) try line.appendSlice(gpa, ", ");
                        try line.appendSlice(gpa, def.cols[i]);
                    }
                    try line.append(gpa, ')');
                    try lines.append(gpa, try line.toOwnedSlice(gpa));
                } else if (try planVectorUse(gpa, &schema, alias, sel)) |*vu| {
                    var v = vu.*;
                    defer v.deinit(gpa);
                    const def = &schema.indexes[v.def_index];
                    const vd = def.vector.?;
                    var line: std.ArrayList(u8) = .empty;
                    errdefer line.deinit(gpa);
                    try line.appendSlice(gpa, "Vector IVF ");
                    try line.appendSlice(gpa, def.name);
                    try line.appendSlice(gpa, " ON ");
                    try line.appendSlice(gpa, alias);
                    try line.print(gpa, " ({s}, metric {s}, nprobe {d}/{d}", .{
                        def.cols[0], vd.metric.name(), vd.nprobe, vd.lists,
                    });
                    // 仅在活跃时显示 Quant（保持现有测试与肉眼的通用 plan 行
                    // 稳定）。
                    if (vd.quant != .none) {
                        try line.print(gpa, ", quant {s}", .{vd.quant.name()});
                    }
                    try line.append(gpa, ')');
                    try lines.append(gpa, try line.toOwnedSlice(gpa));
                } else {
                    var buf: std.ArrayList(u8) = .empty;
                    errdefer buf.deinit(gpa);
                    try buf.appendSlice(gpa, "Seq Scan on ");
                    try buf.appendSlice(gpa, alias);
                    try lines.append(gpa, try buf.toOwnedSlice(gpa));
                }
            } else {
                var buf: std.ArrayList(u8) = .empty;
                errdefer buf.deinit(gpa);
                try buf.appendSlice(gpa, "Seq Scan on ");
                try buf.appendSlice(gpa, alias);
                try lines.append(gpa, try buf.toOwnedSlice(gpa));
            }
            for (tr.joins) |*j| {
                var buf: std.ArrayList(u8) = .empty;
                errdefer buf.deinit(gpa);
                try buf.appendSlice(gpa, "  Nested Loop Join ");
                try buf.appendSlice(gpa, j.alias orelse j.table);
                try lines.append(gpa, try buf.toOwnedSlice(gpa));
            }
        }
        if (ex.analyze) {
            var sb: std.ArrayList(u8) = .empty;
            errdefer sb.deinit(gpa);
            try sb.print(gpa, "Execution: {d} rows in {d}us", .{ actual_rows, actual_us });
            try lines.append(gpa, try sb.toOwnedSlice(gpa));
            const m1 = self.db.getMetrics();
            if (m1.vec_index_scans > vec_scans0) {
                var vb: std.ArrayList(u8) = .empty;
                errdefer vb.deinit(gpa);
                try vb.print(gpa, "Vector: {d} candidates in {d} scans", .{ m1.vec_candidates - vec_cand0, m1.vec_index_scans - vec_scans0 });
                try lines.append(gpa, try vb.toOwnedSlice(gpa));
            }
        }
        var cols = try gpa.alloc(Column, 1);
        errdefer {
            for (cols) |*c| c.deinit(gpa);
            gpa.free(cols);
        }
        cols[0] = .{ .name = try gpa.dupe(u8, "plan"), .otype = .text };
        var rows = try gpa.alloc([]Value, lines.items.len);
        errdefer {
            for (rows) |row| freeRow(gpa, row);
            gpa.free(rows);
        }
        for (lines.items, 0..) |l, i| {
            const row = try gpa.alloc(Value, 1);
            row[0] = .{ .text = l };
            rows[i] = row;
        }
        lines.deinit(gpa);
        return .{ .cols = cols, .rows = rows, .allocator = gpa };
    }

    /// 绑定表的笛卡尔积 + WHERE（逗号 join 为 cross）。
    fn buildRows(
        self: *SQL,
        gpa: std.mem.Allocator,
        sel: *parse.Select,
        tables: *std.ArrayList(BoundTable),
    ) !std.ArrayList(Scope) {
        _ = self;
        var out: std.ArrayList(Scope) = .empty;
        errdefer {
            for (out.items) |*s| s.deinit(gpa);
            out.deinit(gpa);
        }
        try out.append(gpa, .{ .bindings = try gpa.alloc(Binding, 0) });
        for (tables.items) |*t| {
            var next: std.ArrayList(Scope) = .empty;
            errdefer {
                for (next.items) |*s| s.deinit(gpa);
                next.deinit(gpa);
            }
            for (out.items) |*base| {
                for (t.rows) |*r| {
                    try next.append(gpa, try scope_mod.mergeScopes(gpa, base, r));
                }
            }
            for (out.items) |*s| s.deinit(gpa);
            out.deinit(gpa);
            out = next;
        }
        if (sel.where_clause) |w| {
            var kept: std.ArrayList(Scope) = .empty;
            errdefer {
                for (kept.items) |*s| s.deinit(gpa);
                kept.deinit(gpa);
            }
            for (out.items) |*s| {
                if (try eval_mod.evalWhere(gpa, w, s)) {
                    try kept.append(gpa, s.*);
                } else {
                    var m = s.*;
                    m.deinit(gpa);
                }
            }
            out.deinit(gpa);
            out = kept;
        }
        return out;
    }

    /// 投影或聚合 -> 工作输出。Star 展开在有行时用行样本，否则用表 schema
    /// （空表仍暴露列）。ORDER BY key 在此解析（select items 与别名在作用域）；
    /// `rw` 拥有 GROUP BY / HAVING / ORDER BY 的重写别名替换树。
    fn project(
        self: *SQL,
        gpa: std.mem.Allocator,
        sel: *parse.Select,
        tables: *std.ArrayList(BoundTable),
        rows: []Scope,
        rw: *Rewriter,
    ) !WorkOut {
        const sample: ?*const Scope = if (rows.len > 0) &rows[0] else null;
        var exp: std.ArrayList(ExpItem) = .empty;
        defer {
            for (exp.items) |*e| e.deinit(gpa);
            exp.deinit(gpa);
        }
        for (sel.items) |*item| {
            switch (item.*) {
                .star => try expandStar(gpa, &exp, tables, sample, null),
                .table_star => |tname| try expandStar(gpa, &exp, tables, sample, tname),
                .expr => |*ex| {
                    const alias = if (ex.alias) |a| try gpa.dupe(u8, a) else null;
                    errdefer if (alias) |a| gpa.free(a);
                    try exp.append(gpa, .{ .e = ex.e, .alias = alias, .from_col = null });
                },
            }
        }
        var out_names: std.ArrayList([]u8) = .empty;
        errdefer {
            for (out_names.items) |n| gpa.free(n);
            out_names.deinit(gpa);
        }
        for (exp.items) |*e| {
            if (e.alias) |a| {
                try out_names.append(gpa, try gpa.dupe(u8, a));
            } else if (e.from_col) |*fc| {
                try out_names.append(gpa, try gpa.dupe(u8, fc.name));
            } else if (e.e != null and e.e.?.* == .column) {
                try out_names.append(gpa, try gpa.dupe(u8, e.e.?.column.name));
            } else {
                try out_names.append(gpa, try gpa.dupe(u8, "?column?"));
            }
        }
        // 用于 GROUP BY / HAVING / ORDER BY 替换的别名表。
        var aliases: std.ArrayList(AliasDef) = .empty;
        defer aliases.deinit(gpa);
        for (exp.items, 0..) |*e, i| {
            if (e.alias) |_| {
                if (e.from_col) |*fc| {
                    try aliases.append(gpa, .{ .name = out_names.items[i], .target = .{ .passthrough = fc } });
                } else {
                    try aliases.append(gpa, .{ .name = out_names.items[i], .target = .{ .expr = e.e.? } });
                }
            }
        }
        // 用别名替换重写 GROUP BY / HAVING / ORDER BY。
        var gkeys: std.ArrayList(*parse.Expr) = .empty;
        defer gkeys.deinit(gpa);
        for (sel.group_by) |gk| try gkeys.append(gpa, try rw.subst(gk, aliases.items));
        var having: ?*parse.Expr = null;
        if (sel.having) |h| having = try rw.subst(h, aliases.items);
        var ob_exprs: std.ArrayList(*parse.Expr) = .empty;
        defer ob_exprs.deinit(gpa);
        var ob_descs: std.ArrayList(bool) = .empty;
        defer ob_descs.deinit(gpa);
        for (sel.order_by) |*ob| {
            try ob_exprs.append(gpa, try rw.subst(ob.e, aliases.items));
            try ob_descs.append(gpa, ob.desc);
        }

        var need_agg = false;
        for (exp.items) |*e| {
            if (e.e) |ex| {
                if (exprHasAgg(ex)) need_agg = true;
            }
        }
        if (having) |h| {
            if (exprHasAgg(h)) need_agg = true;
        }
        // FOR UPDATE：仅事务内的单表 plain SELECT。
        // 无 join/聚合/DISTINCT/catalog（行身份会模糊；Postgres 也限制这些）。
        // 锁住 LIMIT 前每个 WHERE 存活行——返回行的保守超集；过度锁是安全失败
        // （LockConflict 中止，从不静默少锁）。事务外无锁可持：拒绝。
        const LockTarget = struct {
            table: []const u8, // 借用（schema）
            pk: usize,
        };
        var lock_target: ?LockTarget = null;
        if (sel.for_update) {
            if (self.txn == null) return error.NoTransaction;
            if (sel.distinct) return error.ForUpdateUnsupported;
            if (tables.items.len != 1) return error.ForUpdateUnsupported;
            if (sel.from.len != 1 or sel.from[0].joins.len > 0) return error.ForUpdateUnsupported;
            const bt = &tables.items[0];
            const sch = &(bt.schema orelse return error.ForUpdateUnsupported);
            if (need_agg) return error.ForUpdateUnsupported;
            lock_target = .{ .table = sch.name, .pk = sch.pk_index };
        }
        const names = try out_names.toOwnedSlice(gpa);
        if (!need_agg) {
            // `names` 所有权在成功时移入 WorkOut。
            errdefer {
                for (names) |n| gpa.free(n);
                gpa.free(names);
            }
            var wrows: std.ArrayList(WorkRow) = .empty;
            errdefer {
                for (wrows.items) |*w| w.deinit(gpa);
                wrows.deinit(gpa);
            }
            for (rows) |*scope| {
                // 求值前快速失败锁（单表作用域携带 schema 顺序绑定，
                // 因此 pk 索引精确）。
                if (lock_target) |lt| {
                    const t = &(self.txn orelse return error.NoTransaction);
                    const kk = try value_mod.rowKey(gpa, lt.table, &scope.bindings[lt.pk].val);
                    defer gpa.free(kk);
                    try t.lock(kk);
                }
                var vals: std.ArrayList(Value) = .empty;
                errdefer {
                    for (vals.items) |*v| v.deinit(gpa);
                    vals.deinit(gpa);
                }
                for (exp.items) |*e| {
                    if (e.from_col) |*fc| {
                        try vals.append(gpa, try scope_mod.resolveCol(gpa, scope, fc.table, fc.name));
                    } else {
                        try vals.append(gpa, try eval_mod.evalExpr(gpa, e.e.?, scope));
                    }
                }
                try wrows.append(gpa, .{
                    .scope = try scope.clone(gpa),
                    .vals = try vals.toOwnedSlice(gpa),
                });
            }
            const okeys = try resolveOrderKeys(gpa, ob_exprs.items, ob_descs.items, names, exp.items, false);
            errdefer {
                gpa.free(okeys.keys);
                gpa.free(okeys.descs);
            }
            return .{
                .names = names,
                .rows = try wrows.toOwnedSlice(gpa),
                .agg = false,
                .order_keys = okeys.keys,
                .order_descs = okeys.descs,
                .allocator = gpa,
            };
        }
        var agg_out = try aggregate(gpa, &exp, names, gkeys.items, having, rows);
        errdefer agg_out.deinit();
        const okeys = try resolveOrderKeys(gpa, ob_exprs.items, ob_descs.items, agg_out.names, exp.items, true);
        errdefer {
            gpa.free(okeys.keys);
            gpa.free(okeys.descs);
        }
        // 将 names/rows 从 agg_out 移出（避免双重释放）。
        const final = WorkOut{
            .names = agg_out.names,
            .rows = agg_out.rows,
            .agg = true,
            .order_keys = okeys.keys,
            .order_descs = okeys.descs,
            .allocator = gpa,
        };
        // 解除 agg_out（所有权已移动）。
        agg_out.names = &.{};
        agg_out.rows = &.{};
        return final;
    }

    /// ORDER BY / DISTINCT / LIMIT-OFFSET -> 最终 ResultSet。
    fn finish(self: *SQL, gpa: std.mem.Allocator, sel: *parse.Select, out: *WorkOut) !ResultSet {
        _ = self;
        if (sel.distinct) {
            var seen = std.StringHashMapUnmanaged(void){};
            defer {
                var it = seen.iterator();
                while (it.next()) |kv| gpa.free(kv.key_ptr.*);
                seen.deinit(gpa);
            }
            var kept: std.ArrayList(WorkRow) = .empty;
            errdefer {
                for (kept.items) |*w| w.deinit(gpa);
                kept.deinit(gpa);
            }
            for (out.rows) |*w| {
                var enc: std.ArrayList(u8) = .empty;
                defer enc.deinit(gpa);
                for (w.vals) |*v| try v.hash(gpa, &enc);
                const gop = try seen.getOrPut(gpa, enc.items);
                if (!gop.found_existing) {
                    gop.key_ptr.* = try gpa.dupe(u8, enc.items);
                    gop.value_ptr.* = {};
                    try kept.append(gpa, w.*);
                    // 中和源（所有权已移动）。
                    w.vals = &.{};
                    w.scope.bindings = &.{};
                    w.order = &.{};
                } else {
                    var m = w.*;
                    m.deinit(gpa);
                    w.vals = &.{};
                    w.scope.bindings = &.{};
                    w.order = &.{};
                }
            }
            gpa.free(out.rows);
            out.rows = try kept.toOwnedSlice(gpa);
        }
        if (out.order_keys.len > 0) {
            // 循环中途 OOM 不得搁浅更早行的 key 数组（调用方仍拥有 `out`
            // 并将 deinit 它；中和的行作为空释放）。
            var nordered: usize = 0;
            errdefer {
                for (out.rows[0..nordered]) |*w| {
                    for (w.order) |*v| v.deinit(gpa);
                    gpa.free(w.order);
                    w.order = &.{};
                }
            }
            for (out.rows) |*w| {
                var kv: std.ArrayList(Value) = .empty;
                errdefer {
                    for (kv.items) |*v| v.deinit(gpa);
                    kv.deinit(gpa);
                }
                for (out.order_keys) |*k| {
                    switch (k.*) {
                        .output => |idx| try kv.append(gpa, try w.vals[idx].clone(gpa)),
                        .scope => |e| try kv.append(gpa, try eval_mod.evalExpr(gpa, e, &w.scope)),
                    }
                }
                w.order = try kv.toOwnedSlice(gpa);
                nordered += 1;
            }
            const ctx = OrderCtx{ .keys = out.order_keys, .descs = out.order_descs };
            // Top-K 门的 LIMIT 窗口（与下方 slicer 重算的值相同；提升以便门
            // 在排序前看到它们）。
            const w_offset = sel.offset orelse 0;
            const w_end: usize = w_end_blk: {
                if (w_offset < 0) break :w_end_blk out.rows.len;
                const st: usize = @intCast(w_offset);
                if (st >= out.rows.len) break :w_end_blk out.rows.len;
                if (sel.limit) |l| {
                    if (l < 0) break :w_end_blk out.rows.len;
                    break :w_end_blk @min(out.rows.len, st +| @as(usize, @intCast(l)));
                }
                break :w_end_blk out.rows.len;
            };
            // 有界 Top-K：当所需窗口至多为行数的四分之一时，heap-select
            // O(n log k) 而非全排序 O(n log n)——KNN 情形（小 LIMIT，大表）。
            // 前 w_end 行最终有序；尾部未指定（slicer 仅读 [start, end)）。
            // 平局注意：此处相同 key 按输入位置排序，而全排序路径在 pdqsort
            // 顺序中保留平局——两者顺序都未指定，但并不相同。有序输出测试
            // 必须避免平局（它们确实避免）；无平局数据排序相同。
            if (w_end > 0 and w_end <= out.rows.len / 4) {
                try topKSelect(gpa, out.rows, ctx, w_end);
            } else {
                std.mem.sort(WorkRow, out.rows, ctx, OrderCtx.lessThan);
            }
            for (out.rows) |*w| {
                for (w.order) |*v| v.deinit(gpa);
                gpa.free(w.order);
                w.order = &.{};
            }
        }
        const offset = sel.offset orelse 0;
        if (offset < 0) return error.BadLimit;
        if (sel.limit != null and sel.limit.? < 0) return error.BadLimit;
        var start: usize = @intCast(offset);
        if (start > out.rows.len) start = out.rows.len;
        var end = out.rows.len;
        if (sel.limit) |l| {
            const ll: usize = @intCast(l);
            end = @min(end, start +| ll);
        }
        var cols = try gpa.alloc(Column, out.names.len);
        errdefer {
            for (cols) |*c| c.deinit(gpa);
            gpa.free(cols);
        }
        for (out.names, 0..) |n, i| cols[i] = .{ .name = try gpa.dupe(u8, n), .otype = .null };
        var frows: std.ArrayList([]Value) = .empty;
        errdefer {
            for (frows.items) |row| freeRow(gpa, row);
            frows.deinit(gpa);
        }
        var i = start;
        while (i < end) : (i += 1) {
            const w = &out.rows[i];
            try frows.append(gpa, w.vals);
            w.vals = &.{};
        }
        if (frows.items.len > 0) {
            var ci: usize = 0;
            while (ci < cols.len) : (ci += 1) {
                var ot: ?OutType = null;
                var mixed = false;
                for (frows.items) |row| {
                    const t = outTypeOf(&row[ci]);
                    if (ot == null) {
                        ot = t;
                    } else if (t != .null and ot.? != t) {
                        if (ot.? == .null) {
                            ot = t;
                        } else mixed = true;
                    }
                }
                cols[ci].otype = if (mixed) .mixed else ot orelse .null;
            }
        }
        return .{ .cols = cols, .rows = try frows.toOwnedSlice(gpa), .allocator = gpa };
    }
};

// ---- 作用域、绑定、工作行 ----

const catalog_view_cols: []const []const u8 = &.{ "name", "sql" };
const indexes_view_cols: []const []const u8 = &.{ "name", "tbl", "is_unique", "cols", "kind", "vmetric", "vlists", "vnprobe", "vquant" };

/// 计划索引 seek：索引前导列的相等值。
/// executor 之后仍应用完整 WHERE（双保险：即使 planner bug 也不能改变结果，
/// 只能改变速度）。
pub const IndexUse = struct {
    def_index: usize, // 进入 TableSchema.indexes
    nprefix: usize, // 绑定的前导列（>= 1）
    prefix: []Value, // 拥有的相等值（非 null）

    /// 释放拥有的前缀值；使结构体 undefined。
    pub fn deinit(self: *IndexUse, gpa: std.mem.Allocator) void {
        value_mod.freeValues(gpa, self.prefix);
        self.* = undefined;
    }
};

const BoundTable = struct {
    alias: []u8, // 拥有
    schema: ?TableSchema, // 视图为 null
    view_cols: ?[]const []const u8, // 视图借用的静态列
    rows: []Scope, // 拥有 row scopes

    /// 释放别名、schema 与所有拥有的行作用域。
    pub fn deinit(self: *BoundTable, gpa: std.mem.Allocator) void {
        gpa.free(self.alias);
        if (self.schema) |*s| {
            var m = s.*;
            m.deinit();
        }
        for (self.rows) |*r| r.deinit(gpa);
        gpa.free(self.rows);
    }
};

/// 展开的 select item：透传列或计算表达式。
const ExpItem = struct {
    e: ?*parse.Expr, // 透传为 null
    alias: ?[]u8, // 拥有 display name (null until named)
    from_col: ?FromCol,

    /// 释放拥有的 alias 与 from_col 字符串（expr 为 arena 借用）。
    pub fn deinit(self: *ExpItem, gpa: std.mem.Allocator) void {
        if (self.alias) |a| gpa.free(a);
        if (self.from_col) |*fc| {
            gpa.free(fc.table);
            gpa.free(fc.name);
        }
    }
};

const FromCol = struct {
    table: []u8, // 拥有 (alias)
    name: []u8, // 拥有
};

/// 展开 item 的输出表达式（用于别名替换）。
fn expItemExpr(e: *ExpItem) *parse.Expr {
    // 仅对非透传 item 调用（e != null）。透传由调用方通过 from_col 处理。
    return e.e.?;
}

const WorkRow = struct {
    scope: Scope, // 求值作用域（拥有；plain 模式 ORDER BY 使用）
    vals: []Value, // 输出值（拥有）
    order: []Value = &.{}, // order key（拥有，瞬态）

    /// 释放作用域、输出值与 order key。
    pub fn deinit(self: *WorkRow, gpa: std.mem.Allocator) void {
        self.scope.deinit(gpa);
        for (self.vals) |*v| v.deinit(gpa);
        gpa.free(self.vals);
        for (self.order) |*v| v.deinit(gpa);
        gpa.free(self.order);
    }
};

const OrderKey = union(enum) {
    output: usize, // WorkRow.vals 的索引
    scope: *parse.Expr, // 在 WorkRow.scope 上求值（仅 plain 模式）
    // 方向存储在并行的 `order_descs` 数组中。
};

/// ORDER BY 比较上下文（全排序与 Top-K 选择共享，使两路径不能漂移）。
const OrderCtx = struct {
    keys: []OrderKey,
    descs: []bool,

    /// 按 ORDER BY key 比较两个工作行（完全平局时 false）。
    /// 全排序与 top-k 共享，使排序不能漂移。
    pub fn lessThan(ctx: @This(), a: WorkRow, b: WorkRow) bool {
        for (0..ctx.keys.len) |i| {
            const c = eval_mod.compareValues(&a.order[i], &b.order[i]);
            if (c == .eq) continue;
            if (ctx.descs[i]) return c == .gt;
            return c == .lt;
        }
        return false;
    }

    /// 带确定性输入位置平局打破的索引级比较。
    /// 仅 topKSelect 使用（全排序保持其历史平局行为）；见调用点 caveat。
    pub fn lessIdx(self: @This(), rows: []WorkRow, a: usize, b: usize) bool {
        std.debug.assert(rows[a].order.len == self.keys.len);
        std.debug.assert(rows[b].order.len == self.keys.len);
        const ra = &rows[a];
        const rb = &rows[b];
        for (0..self.keys.len) |i| {
            const c = eval_mod.compareValues(&ra.order[i], &rb.order[i]);
            if (c == .eq) continue;
            if (self.descs[i]) return c == .gt;
            return c == .lt;
        }
        return a < b;
    }
};

/// 对预计算 `order` key 的有界 Top-K 选择：置换 `rows` 使前 `k` 个按最终
/// 顺序持有最小元素；尾部未指定。O(n log k) 时间，O(n) 临时空间。要求
/// 0 < k < rows.len（调用方门控：否则全排序胜出）。
fn topKSelect(gpa: std.mem.Allocator, rows: []WorkRow, ctx: OrderCtx, k: usize) !void {
    std.debug.assert(k > 0 and k < rows.len);
    const n = rows.len;
    // k 个索引的最大堆，根为当前最差。
    var heap = try gpa.alloc(usize, k);
    defer gpa.free(heap);
    for (heap, 0..) |*h, i| h.* = i;
    var i = k / 2;
    while (i > 0) {
        i -= 1;
        siftDownIdx(ctx, rows, heap, i);
    }
    var j = k;
    while (j < n) : (j += 1) {
        if (ctx.lessIdx(rows, j, heap[0])) {
            heap[0] = j;
            siftDownIdx(ctx, rows, heap, 0);
        }
    }
    // 胜者升序，然后 leftovers 按原顺序（确定性）。
    const TKSort = struct {
        ctx: OrderCtx,
        rows: []WorkRow,
        /// top-k 排序索引堆的索引级比较适配器。
        pub fn lt(self: @This(), a: usize, b: usize) bool {
            return self.ctx.lessIdx(self.rows, a, b);
        }
    };
    std.mem.sort(usize, heap, TKSort{ .ctx = ctx, .rows = rows }, TKSort.lt);
    var taken = try gpa.alloc(bool, n);
    defer gpa.free(taken);
    @memset(taken, false);
    for (heap) |si| taken[si] = true;
    var tmp = try gpa.alloc(WorkRow, n);
    defer gpa.free(tmp);
    var pos: usize = 0;
    for (heap) |si| {
        tmp[pos] = rows[si];
        pos += 1;
    }
    for (rows, 0..) |*r, si| {
        if (!taken[si]) {
            tmp[pos] = r.*;
            pos += 1;
        }
    }
    std.debug.assert(pos == n);
    @memcpy(rows, tmp);
}

/// topKSelect 最大堆的 sift-down（"max" = 排序最后）。
fn siftDownIdx(ctx: OrderCtx, rows: []WorkRow, heap: []usize, root: usize) void {
    var i = root;
    while (true) {
        const l = 2 * i + 1;
        const r = l + 1;
        var worst = i;
        if (l < heap.len and ctx.lessIdx(rows, heap[worst], heap[l])) worst = l;
        if (r < heap.len and ctx.lessIdx(rows, heap[worst], heap[r])) worst = r;
        if (worst == i) break;
        std.mem.swap(usize, &heap[i], &heap[worst]);
        i = worst;
    }
}

const WorkOut = struct {
    names: [][]u8, // 拥有
    rows: []WorkRow, // 拥有
    agg: bool,
    order_keys: []OrderKey,
    order_descs: []bool,
    allocator: std.mem.Allocator,

    /// 释放 names、rows 与 order key 数组。
    pub fn deinit(self: *WorkOut) void {
        for (self.names) |n| self.allocator.free(n);
        self.allocator.free(self.names);
        for (self.rows) |*w| w.deinit(self.allocator);
        self.allocator.free(self.rows);
        self.allocator.free(self.order_keys);
        self.allocator.free(self.order_descs);
    }
};

/// 替换用的输出别名定义（均借用；`exp` 比任何语句执行活得长，
/// 因此指针全程有效）。
const AliasDef = struct {
    name: []const u8, // 借用（out_names）
    target: union(enum) {
        expr: *parse.Expr,
        passthrough: *const FromCol,
    },
};

/// 重写器：别名替换，生成 gpa 拥有的 shell，内容为 arena 借用。
/// 语句后整体释放。
const Rewriter = struct {
    gpa: std.mem.Allocator,
    nodes: std.ArrayList(*parse.Expr),
    lists: std.ArrayList([]*parse.Expr),

    /// 释放所有分配的表达式 shell 与列表。
    pub fn deinit(self: *Rewriter) void {
        for (self.nodes.items) |n| self.gpa.destroy(n);
        self.nodes.deinit(self.gpa);
        for (self.lists.items) |l| self.gpa.free(l);
        self.lists.deinit(self.gpa);
    }

    fn box(self: *Rewriter, e: parse.Expr) !*parse.Expr {
        const p = try self.gpa.create(parse.Expr);
        errdefer self.gpa.destroy(p);
        p.* = e;
        try self.nodes.append(self.gpa, p);
        return p;
    }

    fn boxList(self: *Rewriter, n: usize) ![]*parse.Expr {
        const s = try self.gpa.alloc(*parse.Expr, n);
        errdefer self.gpa.free(s);
        try self.lists.append(self.gpa, s);
        return s;
    }

    /// 替换输出别名（`WHERE` 风格作用域规则不适用：
    /// 仅 GROUP BY / HAVING / ORDER BY 调用此函数）。循环是错误。
    pub fn subst(self: *Rewriter, e: *parse.Expr, aliases: []const AliasDef) !*parse.Expr {
        var stack: std.ArrayList([]const u8) = .empty;
        defer stack.deinit(self.gpa);
        return self.substInner(e, aliases, &stack);
    }

    fn substInner(
        self: *Rewriter,
        e: *parse.Expr,
        aliases: []const AliasDef,
        stack: *std.ArrayList([]const u8),
    ) !*parse.Expr {
        switch (e.*) {
            .column => |*c| {
                if (c.table != null) return e;
                const def = findAlias(aliases, c.name) orelse return e;
                for (stack.items) |s| {
                    if (std.mem.eql(u8, s, c.name)) return error.CyclicAlias;
                }
                try stack.append(self.gpa, c.name);
                defer _ = stack.pop();
                switch (def.target) {
                    .passthrough => |fc| {
                        return self.box(.{ .column = .{ .table = fc.table, .name = fc.name } });
                    },
                    .expr => |ex| return self.substInner(ex, aliases, stack),
                }
            },
            .unary => |*u| {
                const ne = try self.substInner(u.e, aliases, stack);
                if (ne == u.e) return e;
                return self.box(.{ .unary = .{ .op = u.op, .e = ne } });
            },
            .binary => |*b| {
                const nl = try self.substInner(b.l, aliases, stack);
                const nr = try self.substInner(b.r, aliases, stack);
                if (nl == b.l and nr == b.r) return e;
                return self.box(.{ .binary = .{ .op = b.op, .l = nl, .r = nr } });
            },
            .between => |*bw| {
                const ne = try self.substInner(bw.e, aliases, stack);
                const nlo = try self.substInner(bw.lo, aliases, stack);
                const nhi = try self.substInner(bw.hi, aliases, stack);
                if (ne == bw.e and nlo == bw.lo and nhi == bw.hi) return e;
                return self.box(.{ .between = .{ .e = ne, .lo = nlo, .hi = nhi, .not = bw.not } });
            },
            .in_list => |*il| {
                const ne = try self.substInner(il.e, aliases, stack);
                var changed = ne != il.e;
                const nl = try self.boxList(il.list.len);
                for (il.list, 0..) |x, i| {
                    nl[i] = try self.substInner(x, aliases, stack);
                    if (nl[i] != x) changed = true;
                }
                if (!changed) return e;
                return self.box(.{ .in_list = .{ .e = ne, .list = nl, .not = il.not } });
            },
            .func => |*f| {
                var changed = false;
                const nl = try self.boxList(f.args.len);
                for (f.args, 0..) |x, i| {
                    nl[i] = try self.substInner(x, aliases, stack);
                    if (nl[i] != x) changed = true;
                }
                if (!changed) return e;
                return self.box(.{ .func = .{ .name = f.name, .args = nl } });
            },
            .agg => |*a| {
                if (a.arg) |arg| {
                    const na = try self.substInner(arg, aliases, stack);
                    if (na == arg) return e;
                    return self.box(.{ .agg = .{ .func = a.func, .arg = na, .star = a.star } });
                }
                return e;
            },
            .is_null => |x| {
                const nx = try self.substInner(x, aliases, stack);
                if (nx == x) return e;
                return self.box(.{ .is_null = nx });
            },
            .is_not_null => |x| {
                const nx = try self.substInner(x, aliases, stack);
                if (nx == x) return e;
                return self.box(.{ .is_not_null = nx });
            },
            else => return e,
        }
    }
};

fn findAlias(aliases: []const AliasDef, name: []const u8) ?*const AliasDef {
    for (aliases) |*a| {
        if (std.mem.eql(u8, a.name, name)) return a;
    }
    return null;
}

// ---- 表达式求值（三值）----

// ---- 聚合 ----

fn exprHasAgg(e: *parse.Expr) bool {
    switch (e.*) {
        .agg => return true,
        .unary => |*u| return exprHasAgg(u.e),
        .binary => |*b| return exprHasAgg(b.l) or exprHasAgg(b.r),
        .between => |*bw| return exprHasAgg(bw.e) or exprHasAgg(bw.lo) or exprHasAgg(bw.hi),
        .in_list => |*il| {
            if (exprHasAgg(il.e)) return true;
            for (il.list) |x| if (exprHasAgg(x)) return true;
            return false;
        },
        .func => |*f| {
            for (f.args) |x| if (exprHasAgg(x)) return true;
            return false;
        },
        .is_null => |x| return exprHasAgg(x),
        .is_not_null => |x| return exprHasAgg(x),
        else => return false,
    }
}

/// 完整结构相等（字面量按值，列按名，调用按名+arity+递归）。
/// 用于 GROUP BY 匹配、ORDER BY select-item 匹配与重复聚合折叠。
fn exprEql(a: *parse.Expr, b: *parse.Expr) bool {
    const ta = std.meta.activeTag(a.*);
    if (ta != std.meta.activeTag(b.*)) return false;
    switch (a.*) {
        .literal => |*x| {
            const y = &b.literal;
            const tx = std.meta.activeTag(x.*);
            if (tx != std.meta.activeTag(y.*)) return false;
            return switch (x.*) {
                .null => true,
                .integer => |v| v == y.integer,
                .real => |v| v == y.real,
                .text => |v| std.mem.eql(u8, v, y.text),
                .blob => |v| std.mem.eql(u8, v, y.blob),
            };
        },
        .column => |*x| {
            const y = &b.column;
            if ((x.table == null) != (y.table == null)) return false;
            if (x.table != null and !std.mem.eql(u8, x.table.?, y.table.?)) return false;
            return std.mem.eql(u8, x.name, y.name);
        },
        .star => return true,
        .table_star => |x| return std.mem.eql(u8, x, b.table_star),
        .unary => |*x| {
            const y = &b.unary;
            return x.op == y.op and exprEql(x.e, y.e);
        },
        .binary => |*x| {
            const y = &b.binary;
            return x.op == y.op and exprEql(x.l, y.l) and exprEql(x.r, y.r);
        },
        .is_null => |x| return exprEql(x, b.is_null),
        .is_not_null => |x| return exprEql(x, b.is_not_null),
        .between => |*x| {
            const y = &b.between;
            return x.not == y.not and exprEql(x.e, y.e) and exprEql(x.lo, y.lo) and exprEql(x.hi, y.hi);
        },
        .in_list => |*x| {
            const y = &b.in_list;
            if (x.not != y.not or x.list.len != y.list.len) return false;
            if (!exprEql(x.e, y.e)) return false;
            for (x.list, y.list) |p, q| {
                if (!exprEql(p, q)) return false;
            }
            return true;
        },
        .func => |*x| {
            const y = &b.func;
            if (!std.ascii.eqlIgnoreCase(x.name, y.name)) return false;
            if (x.args.len != y.args.len) return false;
            for (x.args, y.args) |p, q| {
                if (!exprEql(p, q)) return false;
            }
            return true;
        },
        .agg => |*x| {
            const y = &b.agg;
            if (x.func != y.func or x.star != y.star) return false;
            if ((x.arg == null) != (y.arg == null)) return false;
            if (x.arg) |xa| return exprEql(xa, y.arg.?);
            return true;
        },
    }
}

const AggState = struct {
    count: u64 = 0, // 已见非 null 参数
    rows: u64 = 0, // 已见行（用于 COUNT(*)）
    sum: f64 = 0,
    has_minmax: bool = false,
    min: Value = .null,
    max: Value = .null,

    /// 释放 min/max 值（sum/count 为标量）。
    pub fn deinit(self: *AggState, gpa: std.mem.Allocator) void {
        self.min.deinit(gpa);
        self.max.deinit(gpa);
    }
};

const Group = struct {
    keys: []Value, // 拥有 group-key values
    members: std.ArrayList(*const Scope), // 借用
    states: []AggState, // 每个 agg item 一个，agg_items 顺序

    /// 释放分组 key、成员列表与聚合状态。
    pub fn deinit(self: *Group, gpa: std.mem.Allocator) void {
        for (self.keys) |*v| v.deinit(gpa);
        gpa.free(self.keys);
        self.members.deinit(gpa);
        for (self.states) |*s| s.deinit(gpa);
        gpa.free(self.states);
    }
};

/// 运行分组 + 聚合。`names` 所有权移入结果。
fn aggregate(
    gpa: std.mem.Allocator,
    exp: *std.ArrayList(ExpItem),
    names: [][]u8,
    gkeys: []*parse.Expr,
    having: ?*parse.Expr,
    rows: []Scope,
) !WorkOut {
    errdefer {
        for (names) |n| gpa.free(n);
        gpa.free(names);
    }
    // 按 select-list 顺序收集 agg 节点，然后 HAVING 顺序。
    var agg_items: std.ArrayList(*parse.Expr) = .empty;
    defer agg_items.deinit(gpa);
    for (exp.items) |*e| {
        if (e.e) |ex| try collectAggs(gpa, ex, &agg_items);
    }
    if (having) |h| try collectAggs(gpa, h, &agg_items);

    // 将 GROUP BY 序数解析到 select items（必须非 agg）。
    var keys: std.ArrayList(*parse.Expr) = .empty;
    defer keys.deinit(gpa);
    for (gkeys) |gk| {
        if (gk.* == .literal and gk.literal == .integer) {
            const ord = gk.literal.integer;
            if (ord < 1 or ord > exp.items.len) return error.BadGroupBy;
            const tgt = expItemSelectExpr(&exp.items[@intCast(ord - 1)]) orelse return error.BadGroupBy;
            if (exprHasAgg(tgt)) return error.BadGroupBy;
            try keys.append(gpa, tgt);
        } else {
            if (exprHasAgg(gk)) return error.NestedAggregate;
            try keys.append(gpa, gk);
        }
    }

    // 校验 select items：agg 可，star 展开的裸列与组合 expr 必须可分组
    // （字面量/keys 中的列/agg）。
    for (exp.items) |*e| {
        if (e.from_col) |*fc| {
            var tmp = parse.Expr{ .column = .{ .table = fc.table, .name = fc.name } };
            try requireGroupedExpr(&tmp, keys.items);
        } else if (e.e) |ex| {
            try requireGroupedExpr(ex, keys.items);
        }
    }

    var groups: std.ArrayList(Group) = .empty;
    defer {
        for (groups.items) |*gr| gr.deinit(gpa);
        groups.deinit(gpa);
    }
    var gindex = std.StringHashMapUnmanaged(usize){};
    defer {
        var it = gindex.iterator();
        while (it.next()) |kv| gpa.free(kv.key_ptr.*);
        gindex.deinit(gpa);
    }
    for (rows) |*scope| {
        var kv: std.ArrayList(Value) = .empty;
        defer {
            for (kv.items) |*v| v.deinit(gpa);
            kv.deinit(gpa);
        }
        for (keys.items) |gk| try kv.append(gpa, try eval_mod.evalExpr(gpa, gk, scope));
        var enc: std.ArrayList(u8) = .empty;
        defer enc.deinit(gpa);
        for (kv.items) |*v| try v.hash(gpa, &enc);
        const gop = try gindex.getOrPut(gpa, enc.items);
        if (!gop.found_existing) {
            gop.key_ptr.* = try gpa.dupe(u8, enc.items);
            gop.value_ptr.* = groups.items.len;
            var owned: std.ArrayList(Value) = .empty;
            errdefer {
                for (owned.items) |*v| v.deinit(gpa);
                owned.deinit(gpa);
            }
            for (kv.items) |*v| try owned.append(gpa, try v.clone(gpa));
            const states = try gpa.alloc(AggState, agg_items.items.len);
            errdefer gpa.free(states);
            for (states) |*s| s.* = .{};
            try groups.append(gpa, .{
                .keys = try owned.toOwnedSlice(gpa),
                .members = .empty,
                .states = states,
            });
        }
        try groups.items[gop.value_ptr.*].members.append(gpa, scope);
    }

    // 无 GROUP BY + 聚合 + 空输入仍产生一行（COUNT(*)=0，其它 NULL）。
    if (groups.items.len == 0 and keys.items.len == 0 and agg_items.items.len > 0) {
        const states = try gpa.alloc(AggState, agg_items.items.len);
        errdefer gpa.free(states);
        for (states) |*s| s.* = .{};
        try groups.append(gpa, .{ .keys = try gpa.alloc(Value, 0), .members = .empty, .states = states });
    }

    for (groups.items) |*gr| {
        for (agg_items.items, 0..) |ae, ai| {
            try accumAgg(gpa, &ae.agg, &gr.states[ai], gr.members.items);
        }
    }

    var wrows: std.ArrayList(WorkRow) = .empty;
    errdefer {
        for (wrows.items) |*w| w.deinit(gpa);
        wrows.deinit(gpa);
    }
    for (groups.items) |*gr| {
        var vals: std.ArrayList(Value) = .empty;
        errdefer {
            for (vals.items) |*v| v.deinit(gpa);
            vals.deinit(gpa);
        }
        for (exp.items) |*e| {
            if (e.from_col) |*fc| {
                var tmp = parse.Expr{ .column = .{ .table = fc.table, .name = fc.name } };
                const gi = groupKeyIndex(&tmp, keys.items) orelse return error.NotGrouped;
                try vals.append(gpa, try gr.keys[gi].clone(gpa));
            } else {
                try vals.append(gpa, try evalGroupExpr(gpa, e.e.?, gr, keys.items, agg_items.items));
            }
        }
        if (having) |h| {
            var hv = try evalGroupExpr(gpa, h, gr, keys.items, agg_items.items);
            defer hv.deinit(gpa);
            if (!((try eval_mod.toBool(&hv)) orelse false)) {
                for (vals.items) |*v| v.deinit(gpa);
                vals.deinit(gpa);
                continue;
            }
        }
        try wrows.append(gpa, .{
            .scope = .{ .bindings = try gpa.alloc(Binding, 0) },
            .vals = try vals.toOwnedSlice(gpa),
        });
    }
    return .{
        .names = names,
        .rows = try wrows.toOwnedSlice(gpa),
        .agg = true,
        .order_keys = &.{},
        .order_descs = &.{},
        .allocator = gpa,
    };
}

/// 将一个聚合折叠到分组成员上。
fn accumAgg(gpa: std.mem.Allocator, a: *const parse.AggExpr, st: *AggState, members: []*const Scope) !void {
    if (a.star) {
        st.rows += members.len;
        return;
    }
    for (members) |scope| {
        var v = try eval_mod.evalExpr(gpa, a.arg.?, scope);
        if (v == .null) {
            v.deinit(gpa);
            continue;
        }
        st.count += 1;
        switch (a.func) {
            .count => v.deinit(gpa),
            .sum, .avg => {
                const f: f64 = switch (v) {
                    .integer => |x| @floatFromInt(x),
                    .real => |x| x,
                    else => {
                        v.deinit(gpa);
                        return error.TypeMismatch;
                    },
                };
                st.sum += f;
                v.deinit(gpa);
            },
            .min => {
                if (!st.has_minmax or eval_mod.compareValues(&v, &st.min) == .lt) {
                    st.min.deinit(gpa);
                    st.min = v;
                } else v.deinit(gpa);
                st.has_minmax = true;
            },
            .max => {
                if (!st.has_minmax or eval_mod.compareValues(&v, &st.max) == .gt) {
                    st.max.deinit(gpa);
                    st.max = v;
                } else v.deinit(gpa);
                st.has_minmax = true;
            },
        }
    }
}

fn aggResult(a: *const parse.AggExpr, st: *const AggState, gpa: std.mem.Allocator) !Value {
    return switch (a.func) {
        .count => if (a.star) .{ .integer = @intCast(st.rows) } else .{ .integer = @intCast(st.count) },
        .sum => if (st.count == 0) .null else .{ .real = st.sum },
        .avg => if (st.count == 0) .null else .{ .real = st.sum / @as(f64, @floatFromInt(st.count)) },
        .min => if (!st.has_minmax) .null else try st.min.clone(gpa),
        .max => if (!st.has_minmax) .null else try st.max.clone(gpa),
    };
}

/// 按访问顺序收集聚合节点。可能失败：OOM 时丢弃 agg 会静默计算错误结果，
/// 因此分配失败传播。
fn collectAggs(gpa: std.mem.Allocator, e: *parse.Expr, out: *std.ArrayList(*parse.Expr)) !void {
    switch (e.*) {
        .agg => try out.append(gpa, e),
        .unary => |*u| try collectAggs(gpa, u.e, out),
        .binary => |*b| {
            try collectAggs(gpa, b.l, out);
            try collectAggs(gpa, b.r, out);
        },
        .between => |*bw| {
            try collectAggs(gpa, bw.e, out);
            try collectAggs(gpa, bw.lo, out);
            try collectAggs(gpa, bw.hi, out);
        },
        .in_list => |*il| {
            try collectAggs(gpa, il.e, out);
            for (il.list) |x| try collectAggs(gpa, x, out);
        },
        .func => |*f| {
            for (f.args) |x| try collectAggs(gpa, x, out);
        },
        .is_null => |x| try collectAggs(gpa, x, out),
        .is_not_null => |x| try collectAggs(gpa, x, out),
        else => {},
    }
}

/// 裸列的分组 key 位置（若结构匹配）。
fn groupKeyIndex(e: *parse.Expr, gkeys: []*parse.Expr) ?usize {
    for (gkeys, 0..) |gk, i| {
        if (exprEql(e, gk)) return i;
    }
    return null;
}

/// 校验分组查询的一个 select 表达式。
fn requireGroupedExpr(e: *parse.Expr, gkeys: []*parse.Expr) !void {
    switch (e.*) {
        .agg => return,
        .column => {
            if (groupKeyIndex(e, gkeys) == null) return error.NotGrouped;
        },
        .literal => {},
        .unary => |*u| try requireGroupedExpr(u.e, gkeys),
        .binary => |*b| {
            try requireGroupedExpr(b.l, gkeys);
            try requireGroupedExpr(b.r, gkeys);
        },
        .between => |*bw| {
            try requireGroupedExpr(bw.e, gkeys);
            try requireGroupedExpr(bw.lo, gkeys);
            try requireGroupedExpr(bw.hi, gkeys);
        },
        .in_list => |*il| {
            try requireGroupedExpr(il.e, gkeys);
            for (il.list) |x| try requireGroupedExpr(x, gkeys);
        },
        .func => |*f| {
            for (f.args) |x| try requireGroupedExpr(x, gkeys);
        },
        .is_null => |x| try requireGroupedExpr(x, gkeys),
        .is_not_null => |x| try requireGroupedExpr(x, gkeys),
        else => return error.NotGrouped,
    }
}

fn requireGrouped(e: *parse.Expr, gkeys: []*parse.Expr) !void {
    return requireGroupedExpr(e, gkeys);
}

/// 在分组上下文中求值表达式：裸分组列来自 keys，agg 节点来自 states，
/// 字面量/算术/逻辑基于这些；任何行级内容被拒绝。
fn evalGroupExpr(
    gpa: std.mem.Allocator,
    e: *parse.Expr,
    gr: *Group,
    gkeys: []*parse.Expr,
    agg_items: []*parse.Expr,
) !Value {
    switch (e.*) {
        .agg => {
            for (agg_items, 0..) |ae, i| {
                if (ae == e) return aggResult(&ae.agg, &gr.states[i], gpa);
            }
            return error.InternalError;
        },
        .column => {
            const gi = groupKeyIndex(e, gkeys) orelse return error.NotGrouped;
            return gr.keys[gi].clone(gpa);
        },
        .literal => |*lit| return eval_mod.valueFromLiteral(gpa, lit),
        .unary => |*u| {
            var v = try evalGroupExpr(gpa, u.e, gr, gkeys, agg_items);
            defer v.deinit(gpa);
            switch (u.op) {
                .not => {
                    const b = try eval_mod.toBool(&v);
                    if (b == null) return .null;
                    return .{ .integer = if (b.?) 0 else 1 };
                },
                .neg => switch (v) {
                    .integer => |x| return .{ .integer = try std.math.negate(x) },
                    .real => |x| return .{ .real = -x },
                    .null => return .null,
                    else => return error.TypeMismatch,
                },
            }
        },
        .binary => |*b| {
            if (b.op == .and_op or b.op == .or_op) {
                var lv = try evalGroupExpr(gpa, b.l, gr, gkeys, agg_items);
                defer lv.deinit(gpa);
                var rv = try evalGroupExpr(gpa, b.r, gr, gkeys, agg_items);
                defer rv.deinit(gpa);
                const out = if (b.op == .and_op) eval_mod.and3(try eval_mod.toBool(&lv), try eval_mod.toBool(&rv)) else eval_mod.or3(try eval_mod.toBool(&lv), try eval_mod.toBool(&rv));
                if (out == null) return .null;
                return .{ .integer = if (out.?) 1 else 0 };
            }
            var lv = try evalGroupExpr(gpa, b.l, gr, gkeys, agg_items);
            defer lv.deinit(gpa);
            var rv = try evalGroupExpr(gpa, b.r, gr, gkeys, agg_items);
            defer rv.deinit(gpa);
            switch (b.op) {
                .add, .sub, .mul, .div, .mod => return eval_mod.evalArith(b.op, &lv, &rv),
                .concat => {
                    if (lv == .null or rv == .null) return .null;
                    if (lv != .text or rv != .text) return error.TypeMismatch;
                    var out: std.ArrayList(u8) = .empty;
                    errdefer out.deinit(gpa);
                    try out.appendSlice(gpa, lv.text);
                    try out.appendSlice(gpa, rv.text);
                    return .{ .text = try out.toOwnedSlice(gpa) };
                },
                .eq, .neq, .lt, .lte, .gt, .gte => {
                    const r = try eval_mod.cmpValues(&lv, &rv, b.op);
                    if (r == null) return .null;
                    return .{ .integer = if (r.?) 1 else 0 };
                },
                .like, .not_like => {
                    if (lv == .null or rv == .null) return .null;
                    if (lv != .text or rv != .text) return error.TypeMismatch;
                    const m = eval_mod.likeMatch(lv.text, rv.text);
                    return .{ .integer = if ((b.op == .like) == m) 1 else 0 };
                },
                else => return error.UnsupportedOperator,
            }
        },
        .is_null => |inner| {
            var v = try evalGroupExpr(gpa, inner, gr, gkeys, agg_items);
            defer v.deinit(gpa);
            return .{ .integer = if (v == .null) 1 else 0 };
        },
        .is_not_null => |inner| {
            var v = try evalGroupExpr(gpa, inner, gr, gkeys, agg_items);
            defer v.deinit(gpa);
            return .{ .integer = if (v == .null) 0 else 1 };
        },
        .between => |*bw| {
            var v = try evalGroupExpr(gpa, bw.e, gr, gkeys, agg_items);
            defer v.deinit(gpa);
            var lo = try evalGroupExpr(gpa, bw.lo, gr, gkeys, agg_items);
            defer lo.deinit(gpa);
            var hi = try evalGroupExpr(gpa, bw.hi, gr, gkeys, agg_items);
            defer hi.deinit(gpa);
            const r = eval_mod.and3(try eval_mod.cmpValues(&v, &lo, .gte), try eval_mod.cmpValues(&v, &hi, .lte));
            if (r == null) return .null;
            return .{ .integer = if (r.? != bw.not) 1 else 0 };
        },
        .in_list => |*il| {
            var v = try evalGroupExpr(gpa, il.e, gr, gkeys, agg_items);
            defer v.deinit(gpa);
            var null_seen = (v == .null);
            for (il.list) |item| {
                var iv = try evalGroupExpr(gpa, item, gr, gkeys, agg_items);
                defer iv.deinit(gpa);
                if (iv == .null) {
                    null_seen = true;
                    continue;
                }
                if (v == .null) continue;
                const eq = try eval_mod.cmpValues(&v, &iv, .eq);
                if (eq != null and eq.?) return .{ .integer = if (il.not) 0 else 1 };
            }
            if (null_seen) return .null;
            return .{ .integer = if (il.not) 1 else 0 };
        },
        .func => |*f| {
            var evaled: std.ArrayList(Value) = .empty;
            defer {
                for (evaled.items) |*v| v.deinit(gpa);
                evaled.deinit(gpa);
            }
            for (f.args) |a| try evaled.append(gpa, try evalGroupExpr(gpa, a, gr, gkeys, agg_items));
            return eval_mod.evalScalarFunc(gpa, f.name, evaled.items);
        },
        else => return error.UnsupportedInAggregate,
    }
}

// ---- star 展开 + order keys ----

/// 将 `*` / `t.*` 展开为透传 item。有行时样本作用域定义列；无行时（空表）
/// 由 schema 定义——因此空表仍暴露列（且坏的 `t.*` 仍报错）。
fn expandStar(
    gpa: std.mem.Allocator,
    exp: *std.ArrayList(ExpItem),
    tables: *std.ArrayList(BoundTable),
    sample: ?*const Scope,
    only_table: ?[]const u8,
) !void {
    if (sample) |s| {
        for (s.bindings) |*bd| {
            if (only_table) |t| {
                if (!std.mem.eql(u8, bd.table, t)) continue;
            }
            // 重复的 (table, col) 对不会发生：别名唯一。
            try exp.append(gpa, .{
                .e = null,
                .alias = null,
                .from_col = .{ .table = try gpa.dupe(u8, bd.table), .name = try gpa.dupe(u8, bd.col) },
            });
        }
        if (only_table) |t| {
            var found = false;
            for (s.bindings) |*bd| {
                if (std.mem.eql(u8, bd.table, t)) {
                    found = true;
                    break;
                }
            }
            if (!found) return error.NoSuchTable;
        }
        return;
    }
    // 由 schema 驱动的展开（无行）。
    var any = false;
    for (tables.items) |*t| {
        if (only_table) |ot| {
            if (!std.mem.eql(u8, t.alias, ot)) continue;
        }
        if (t.schema) |*s| {
            for (s.cols) |*c| {
                try exp.append(gpa, .{
                    .e = null,
                    .alias = null,
                    .from_col = .{ .table = try gpa.dupe(u8, t.alias), .name = try gpa.dupe(u8, c.name) },
                });
                any = true;
            }
        } else {
            // 视图列按视图固定。
            for (t.view_cols orelse catalog_view_cols) |cn| {
                try exp.append(gpa, .{
                    .e = null,
                    .alias = null,
                    .from_col = .{ .table = try gpa.dupe(u8, t.alias), .name = try gpa.dupe(u8, cn) },
                });
                any = true;
            }
        }
    }
    if (only_table != null and !any) return error.NoSuchTable;
}

/// 展开 item 的表达式（透传列时 null）。
fn expItemSelectExpr(e: *ExpItem) ?*parse.Expr {
    return e.e;
}

/// 将顶层 AND 链扁平化为合取项（其它 = 一项）。
fn conjuncts(e: *parse.Expr, out: *std.ArrayList(*parse.Expr), gpa: std.mem.Allocator) !void {
    if (e.* == .binary and e.binary.op == .and_op) {
        try conjuncts(e.binary.l, out, gpa);
        try conjuncts(e.binary.r, out, gpa);
        return;
    }
    try out.append(gpa, e);
}

/// 计划向量索引使用：KNN 查询的候选收窄。
/// IVF 扫描仅选择 CANDIDATES（nprobe posting 列表）；WHERE、ORDER BY、
/// DISTINCT、LIMIT 之后仍对真实行运行，因此规划只能丢失召回，从不编造
/// 或错序行。
pub const VectorUse = struct {
    def_index: usize, // 进入 TableSchema.indexes
    query: []u8, // 拥有 canonical probe vector

    /// 释放拥有的规范 probe vector。
    pub fn deinit(self: *VectorUse, gpa: std.mem.Allocator) void {
        gpa.free(self.query);
        self.* = undefined;
    }
};

/// 为 KNN 形状的 SELECT 计划向量索引候选扫描：
/// 单表，无 DISTINCT/GROUP BY/HAVING/FOR UPDATE，首个 ORDER BY key 为
/// `dist(vec_col, 'const literal')` ASC，存在 LIMIT。其它情况——join、DESC、
/// 列-列距离、metric/索引不匹配、坏 limit——返回 null，改为精确路径运行
/// （相同结果）。
fn planVectorUse(
    gpa: std.mem.Allocator,
    schema: *const TableSchema,
    alias: []const u8,
    sel: *const parse.Select,
) !?VectorUse {
    if (sel.from.len != 1) return null;
    if (sel.distinct or sel.group_by.len > 0 or sel.having != null or sel.for_update) return null;
    if (sel.order_by.len == 0) return null;
    // LIMIT 门控规划（没有它需要每行：无物可修剪）。前置检查：下方 def
    // 循环在晚 `return null` 时不得泄漏已解析 probe。
    const lim = sel.limit orelse return null;
    if (lim < 0) return null; // 精确路径同样报告 BadLimit
    const ob = &sel.order_by[0];
    if (ob.desc) return null;
    if (ob.e.* != .func) return null;
    const metric = eval_mod.vecDistanceFunc(ob.e.func.name) orelse return null;
    if (ob.e.func.args.len != 2) return null;
    // 一侧必须为本表的 plain 列，另一侧为常量。
    const empty_scope = Scope{ .bindings = &.{} };
    var col_name: ?[]const u8 = null;
    var probe: ?[]u8 = null;
    for (ob.e.func.args) |a| {
        if (a.* == .column) {
            if (a.column.table != null and !std.mem.eql(u8, a.column.table.?, alias)) return null;
            if (col_name != null) return null; // 列-列：精确路径
            col_name = a.column.name;
        }
    }
    const cn = col_name orelse return null;
    const ci = schema.colIndex(cn) orelse return null;
    if (schema.cols[ci].ctype != .vector) return null;
    // 常量侧：现在求值一次（失败回退；精确路径在排序时重现相同错误）。
    for (ob.e.func.args) |a| {
        if (a.* == .column) continue;
        var cv = eval_mod.evalExpr(gpa, a, &empty_scope) catch return null;
        defer cv.deinit(gpa);
        if (cv != .text) return null;
        const enc = vec_codec.parseText(gpa, cv.text, schema.cols[ci].vec_dims) catch return null;
        probe = enc;
    }
    const q = probe orelse return null;
    errdefer gpa.free(q);
    // 该列上首个 metric 匹配的向量 def 胜出。
    for (schema.indexes, 0..) |*def, di| {
        const vd = def.vector orelse continue;
        if (vd.metric != metric) continue;
        if (def.cols.len != 1) continue;
        if (schema.colIndex(def.cols[0]) orelse continue != ci) continue;
        return .{ .def_index = di, .query = q };
    }
    gpa.free(q);
    return null;
}
/// `col = <non-null constant>` 合取覆盖任意索引（schema 顺序
/// 一个 IVF posting：key 位于 `v/<table>/<iname>/<list>/<pkenc>`，
/// value 携带完整 rowkey（与 plain 索引条目相同的单一真相来源规则：无行的
/// posting 为 Corruption）。
pub const VectorPosting = struct {
    key: []u8,
    rowkey: []u8,

    /// 释放拥有的 key 与行 key。
    pub fn deinit(self: *VectorPosting, gpa: std.mem.Allocator) void {
        gpa.free(self.key);
        gpa.free(self.rowkey);
    }
};

/// 为某行在某向量索引下构建 posting。NULL 向量进入保留的 null list
/// （见 vec_index.null_list）：它们无距离，但 ORDER BY 将它们排序在前，
/// 因此索引扫描必须包含它们以逐行匹配精确路径。在 (vector, pk, centroids)
/// 上确定性：delete/update 重新计算相同 key。从不跳过：每个行每个向量索引
/// 恰好拥有一个 posting。
fn buildVectorPosting(
    gpa: std.mem.Allocator,
    schema: *const TableSchema,
    def: *const IndexDef,
    centroids: []const []const f32,
    row: []const Value,
) !VectorPosting {
    const vd = def.vector orelse return error.Corruption;
    const ci = schema.colIndex(def.cols[0]) orelse return error.Corruption;
    const v = row[ci];
    if (v != .null and v != .vec) return error.Corruption;
    var pkbuf: std.ArrayList(u8) = .empty;
    defer pkbuf.deinit(gpa);
    try value_mod.encodeOrdered(&pkbuf, gpa, &row[schema.pk_index]);
    const pkenc = try pkbuf.toOwnedSlice(gpa);
    defer gpa.free(pkenc);
    const rowkey = try value_mod.rowKey(gpa, schema.name, &row[schema.pk_index]);
    errdefer gpa.free(rowkey);
    if (v == .null) {
        const key = try vec_index.postingKey(gpa, schema.name, def.name, vec_index.null_list, pkenc);
        return .{ .key = key, .rowkey = rowkey };
    }
    const d = try vec_codec.decode(v.vec);
    if (d.dims != schema.cols[ci].vec_dims) return error.DimensionMismatch;
    var frow = try gpa.alloc(f32, d.dims);
    defer gpa.free(frow);
    var i: usize = 0;
    while (i < d.dims) : (i += 1) frow[i] = d.at(i);
    const cc: []const []const f32 = centroids;
    const list = try vec_index.assign(vd.metric, cc, frow);
    const key = try vec_index.postingKey(gpa, schema.name, def.name, list, pkenc);
    return .{ .key = key, .rowkey = rowkey };
}

/// 为单表计划索引 seek：任意索引上 `col = <non-null constant>` 合取的最长
/// 前导运行（schema 顺序打破平局）。全扫描返回 null。常量在空作用域求值，
/// 因此任何失败（列引用、聚合、类型错误）仅将该合取标记为不可用——永不致命。
fn planTableUse(
    gpa: std.mem.Allocator,
    schema: *const TableSchema,
    alias: []const u8,
    where_clause: ?*parse.Expr,
) !?IndexUse {
    const w = where_clause orelse return null;
    if (schema.indexes.len == 0) return null;
    var list: std.ArrayList(*parse.Expr) = .empty;
    defer list.deinit(gpa);
    try conjuncts(w, &list, gpa);
    var eq: std.StringHashMapUnmanaged(Value) = .empty;
    defer {
        var it = eq.iterator();
        while (it.next()) |kv| {
            gpa.free(kv.key_ptr.*);
            kv.value_ptr.deinit(gpa);
        }
        eq.deinit(gpa);
    }
    const empty_scope = Scope{ .bindings = &.{} };
    for (list.items) |c| {
        if (c.* != .binary or c.binary.op != .eq) continue;
        const sides = [_]*parse.Expr{ c.binary.l, c.binary.r };
        for (sides, 0..) |s, si| {
            if (s.* != .column) continue;
            const cref = &s.column;
            if (cref.table != null and !std.mem.eql(u8, cref.table.?, alias)) continue;
            const other = sides[1 - si];
            const v = eval_mod.evalExpr(gpa, other, &empty_scope) catch continue;
            if (v == .null) {
                var m = v;
                m.deinit(gpa);
                continue; // NULL 从不相等匹配：不可 seek
            }
            if (eq.contains(cref.name)) {
                var m = v;
                m.deinit(gpa);
                continue; // 首个常量胜出；其余由 filter 决定
            }
            const k = try gpa.dupe(u8, cref.name);
            errdefer gpa.free(k);
            var vv = v;
            errdefer vv.deinit(gpa);
            try eq.put(gpa, k, vv);
        }
    }
    var best_def: ?usize = null;
    var best_k: usize = 0;
    for (schema.indexes, 0..) |*def, di| {
        var k: usize = 0;
        while (k < def.cols.len) : (k += 1) {
            if (!eq.contains(def.cols[k])) break;
        }
        if (k > best_k) {
            best_k = k;
            best_def = di;
        }
    }
    const di = best_def orelse return null;
    const def = &schema.indexes[di];
    var prefix: std.ArrayList(Value) = .empty;
    errdefer {
        for (prefix.items) |*v| v.deinit(gpa);
        prefix.deinit(gpa);
    }
    var i: usize = 0;
    while (i < best_k) : (i += 1) {
        const v = eq.get(def.cols[i]).?;
        try prefix.append(gpa, try v.clone(gpa));
    }
    return .{ .def_index = di, .nprefix = best_k, .prefix = try prefix.toOwnedSlice(gpa) };
}

/// 将 ORDER BY item 解析为输出索引或作用域表达式。
/// 序数 > 输出别名 > select-item 结构匹配 >（plain 模式）作用域表达式。
/// 聚合模式禁止作用域表达式。
fn resolveOrderKeys(
    gpa: std.mem.Allocator,
    ob_exprs: []*parse.Expr,
    ob_descs: []bool,
    names: [][]u8,
    exp: []ExpItem,
    agg_mode: bool,
) !struct {
    keys: []OrderKey,
    descs: []bool,
} {
    var keys: std.ArrayList(OrderKey) = .empty;
    errdefer keys.deinit(gpa);
    var descs: std.ArrayList(bool) = .empty;
    errdefer descs.deinit(gpa);
    for (ob_exprs, ob_descs) |ob, desc| {
        if (ob.* == .literal and ob.literal == .integer) {
            const ord = ob.literal.integer;
            if (ord < 1 or ord > names.len) return error.BadOrderBy;
            try keys.append(gpa, .{ .output = @intCast(ord - 1) });
            try descs.append(gpa, desc);
            continue;
        }
        var matched: ?usize = null;
        if (ob.* == .column and ob.column.table == null) {
            for (names, 0..) |n, i| {
                if (std.mem.eql(u8, n, ob.column.name)) {
                    matched = i;
                    break;
                }
            }
        }
        if (matched == null) {
            var i: usize = 0;
            while (i < exp.len) : (i += 1) {
                if (exp[i].e) |ex| {
                    if (exprEql(ob, ex)) {
                        matched = i;
                        break;
                    }
                } else if (exp[i].from_col) |*fc| {
                    // 透传列：按文本匹配列引用。
                    if (ob.* == .column and std.mem.eql(u8, ob.column.name, fc.name) and
                        (ob.column.table == null or std.mem.eql(u8, ob.column.table.?, fc.table)))
                    {
                        matched = i;
                        break;
                    }
                }
            }
        }
        if (matched) |idx| {
            try keys.append(gpa, .{ .output = idx });
            try descs.append(gpa, desc);
            continue;
        }
        if (agg_mode) return error.BadOrderBy;
        if (exprHasAgg(ob)) return error.BadOrderBy;
        if (ob.* == .star or ob.* == .table_star) return error.BadOrderBy;
        try keys.append(gpa, .{ .scope = ob });
        try descs.append(gpa, desc);
    }
    return .{ .keys = try keys.toOwnedSlice(gpa), .descs = try descs.toOwnedSlice(gpa) };
}

// ---- 小助手 ----

fn freeRow(gpa: std.mem.Allocator, row: []Value) void {
    for (row) |*v| v.deinit(gpa);
    gpa.free(row);
}

fn outTypeOf(v: *const Value) OutType {
    return switch (v.*) {
        .null => .null,
        .integer => .integer,
        .real => .real,
        .text => .text,
        .blob => .blob,
        .vec => .vec,
    };
}

fn checkStorable(ctype: parse.ColType, v: *const Value) !void {
    switch (v.*) {
        .null => return,
        .integer => {
            if (ctype != .integer and ctype != .real) return error.TypeMismatch;
        },
        .real => {
            if (ctype != .real) return error.TypeMismatch;
        },
        .text => {
            // 文本也是向量字面量形式（'[1,2]'）；实际解析 + 维度检查在
            // coerceForStore 中发生。
            if (ctype != .text and ctype != .vector) return error.TypeMismatch;
        },
        .blob => {
            if (ctype != .blob) return error.TypeMismatch;
        },
        .vec => {
            if (ctype != .vector) return error.TypeMismatch;
        },
    }
}

/// 将求值后的值强制转换为存储：允许 int->real；拒绝非有限 real（NaN/inf
/// 会毒化排序与 PK 编码）。
fn coerceForStore(gpa: std.mem.Allocator, cs: *const ColSchema, v: *const Value) !Value {
    try checkStorable(cs.ctype, v);
    switch (v.*) {
        .real => |x| if (!std.math.isFinite(x)) return error.NonFinite,
        else => {},
    }
    if (v.* == .integer and cs.ctype == .real) {
        return .{ .real = @floatFromInt(v.integer) };
    }
    // 向量列接受 '[1,2]' 文本字面量（在此解析 + 维度检查）与已编码 vec
    // （重新校验：跨表 INSERT..SELECT 可携带不匹配维度）。
    if (cs.ctype == .vector) {
        if (v.* == .text) {
            const enc = try vec_codec.parseText(gpa, v.text, cs.vec_dims);
            return .{ .vec = enc };
        }
        if (v.* == .vec) {
            const d = try vec_codec.decode(v.vec);
            if (d.dims != cs.vec_dims) return error.DimensionMismatch;
            return v.clone(gpa);
        }
    }
    return v.clone(gpa);
}

fn buildRowFromValues(
    gpa: std.mem.Allocator,
    schema: *const TableSchema,
    targets: []const usize,
    vals: []const Value,
) ![]Value {
    if (targets.len != vals.len) return error.ColumnCountMismatch;
    const row = try gpa.alloc(Value, schema.cols.len);
    var filled = try gpa.alloc(bool, schema.cols.len);
    defer gpa.free(filled);
    @memset(filled, false);
    errdefer {
        var i: usize = 0;
        while (i < schema.cols.len) : (i += 1) {
            if (filled[i]) row[i].deinit(gpa);
        }
        gpa.free(row);
    }
    for (targets, vals) |ti, *v| {
        const cs = &schema.cols[ti];
        var cv = try coerceForStore(gpa, cs, v);
        if (cv.isNull() and cs.not_null) {
            cv.deinit(gpa);
            return error.NotNullViolation;
        }
        row[ti] = cv;
        filled[ti] = true;
    }
    for (schema.cols, 0..) |*cs, i| {
        if (filled[i]) continue;
        if (cs.default) |*d| {
            row[i] = try d.clone(gpa);
            if (row[i].isNull() and cs.not_null) return error.NotNullViolation;
        } else if (cs.not_null) {
            return error.NotNullViolation;
        } else {
            row[i] = .null;
        }
        filled[i] = true;
    }
    return row;
}

/// 为 catalog 文本渲染字面量（text 用 '' 加倍引号，blob 为 X'..'，
/// 匹配 lexer 使输出可重新解析）。
fn renderLiteral(gpa: std.mem.Allocator, out: *std.ArrayList(u8), v: *const Value) !void {
    switch (v.*) {
        .null => try out.appendSlice(gpa, "NULL"),
        .integer => |x| try out.print(gpa, "{d}", .{x}),
        .real => |x| try out.print(gpa, "{d}", .{x}),
        .text => |s| {
            try out.append(gpa, '\'');
            for (s) |c| {
                if (c == '\'') try out.append(gpa, '\'');
                try out.append(gpa, c);
            }
            try out.append(gpa, '\'');
        },
        .blob => |s| {
            try out.appendSlice(gpa, "X'");
            const hex = "0123456789ABCDEF";
            for (s) |c| {
                try out.append(gpa, hex[c >> 4]);
                try out.append(gpa, hex[c & 0xF]);
            }
            try out.append(gpa, '\'');
        },
        // 规范 '[f, f]' 文本形式（通过 parseText 重新解析）。
        .vec => |s| {
            const d = try vec_codec.decode(s);
            try out.append(gpa, '\'');
            try out.append(gpa, '[');
            var i: usize = 0;
            while (i < d.dims) : (i += 1) {
                if (i > 0) try out.appendSlice(gpa, ", ");
                try out.print(gpa, "{d}", .{d.at(i)});
            }
            try out.appendSlice(gpa, "]'");
        },
    }
}

/// 为 sql_catalog 视图渲染规范 CREATE TABLE 文本。
fn renderCreate(gpa: std.mem.Allocator, schema: *const TableSchema) ![]u8 {
    var out: std.ArrayList(u8) = .empty;
    errdefer out.deinit(gpa);
    try out.appendSlice(gpa, "CREATE TABLE ");
    try out.appendSlice(gpa, schema.name);
    try out.appendSlice(gpa, " (");
    for (schema.cols, 0..) |*c, i| {
        if (i > 0) try out.appendSlice(gpa, ", ");
        try out.appendSlice(gpa, c.name);
        try out.append(gpa, ' ');
        try out.appendSlice(gpa, switch (c.ctype) {
            .integer => "INTEGER",
            .real => "REAL",
            .text => "TEXT",
            .blob => "BLOB",
            .vector => "VECTOR",
        });
        if (c.ctype == .vector) {
            var dimbuf: [8]u8 = undefined;
            const dims = std.fmt.bufPrint(&dimbuf, "({d})", .{c.vec_dims}) catch unreachable;
            try out.appendSlice(gpa, dims);
        }
        if (c.pk) try out.appendSlice(gpa, " PRIMARY KEY");
        if (c.not_null and !c.pk) try out.appendSlice(gpa, " NOT NULL");
        if (c.default) |*d| {
            try out.appendSlice(gpa, " DEFAULT ");
            try renderLiteral(gpa, &out, d);
        }
    }
    try out.append(gpa, ')');
    return out.toOwnedSlice(gpa);
}

const UpdateOp = struct {
    old_pk: Value,
    new_pk: Value,
    row: []Value, // 新的完整行
    old_row: []Value, // 更新前的完整行（用于索引维护）

    /// 释放 PK 值与 old/new 行。
    pub fn deinit(self: *UpdateOp, gpa: std.mem.Allocator) void {
        self.old_pk.deinit(gpa);
        self.new_pk.deinit(gpa);
        freeRow(gpa, self.row);
        freeRow(gpa, self.old_row);
    }
};
