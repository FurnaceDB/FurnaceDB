//! SQL execution engine core: session lifecycle, statement dispatch and the
//! narrow write/read seams used by DDL, DML and query planning.
//!
//! Layering under this module:
//! - [`session`]: transaction/poison/serializable state machine (`TxnSession`)
//! - [`lock`]: SQL lock policy → txn/KV resource acquisition wrappers
//! - [`table`]: catalog reads, schema loading, table scans and schema decoding
//! - [`row`]: row/value codecs and the `Sink` transaction-or-batch write seam
//! - [`ddl`]: CREATE/DROP INDEX/TABLE and REINDEX
//! - [`dml`]: INSERT/UPDATE/DELETE and unique-index reservations
//!
//! 对应 Go: `sql/sql_exec.go`
//! 对应 Zig: `src/sql/sql_exec.zig`

use std::time::Instant;

use std::sync::{Arc, RwLock};

use furnacedb_kv as kv;
use furnacedb_txn as txn;

use crate::colstats;
use crate::error::{translate_txn_err, Error, Result};
use crate::lex::lex;
use crate::parse::{parse, parse_one, Stmt};
use crate::query::{CancelToken, QueryLimits, QueryOptions, QueryProfile, Resource};
use crate::scope::Scope;
use crate::select::{BlockPruneStats, QueryPlan, RowVerifier, VerifyOutcome};
use crate::value::row_key;

pub(crate) mod batch;
pub(crate) use batch::BatchConfig;
mod ddl;
mod dml;
mod lock;
mod row;
pub(crate) mod scan;
mod session;
mod table;

#[cfg(test)]
pub(crate) use row::{build_vector_posting, scope_row};
use session::TxnSession;

/// A statement executor bound to one database handle. It carries the optional
/// active transaction and poison state (the first statement error inside that
/// transaction).
///
/// 对应 Go: `SQL`.
pub struct SQL {
    pub(crate) db: kv::DB,
    session: TxnSession,
    pub(crate) batch_cfg: BatchConfig,
    limits: QueryLimits,
    active_limits: QueryLimits,
    active_cancel: CancelToken,
    active_deadline: Option<Instant>,
    last_profile: Option<QueryProfile>,
    skip_config: Arc<RwLock<colstats::SkipConfig>>,
    skip_index_enabled: bool,
    block_stats: Arc<BlockPruneStats>,
    /// Autocommit read snapshot pinned while a pruned scan is active.
    active_snapshot: Option<kv::Snapshot>,
    /// Candidate verification context for the active pruned scan.
    active_verifier: Option<RowVerifier>,
    select_depth: usize,
    last_query_plan: Option<QueryPlan>,
    force_pipeline: bool,
}

/// Lazy KV scan iterator over either an autocommit DB iterator or an owned
/// transaction snapshot+overlay iterator.
pub(crate) enum KvScanIter {
    Db(kv::DbIterator),
    Txn(txn::TxnScanIter),
}

impl KvScanIter {
    pub(crate) fn next(&mut self) -> Result<Option<KvEntry>> {
        match self {
            KvScanIter::Db(it) => {
                if !it.valid() {
                    if let Some(err) = it.err() {
                        return Err(Error::Kv(err.clone()));
                    }
                    return Ok(None);
                }
                let entry = KvEntry {
                    key: it.key().to_vec(),
                    value: it.value().to_vec(),
                };
                it.next().map_err(Error::Kv)?;
                if !it.valid() {
                    if let Some(err) = it.err() {
                        return Err(Error::Kv(err.clone()));
                    }
                }
                Ok(Some(entry))
            }
            KvScanIter::Txn(it) => match it.next() {
                Some(Ok(kv)) => Ok(Some(KvEntry {
                    key: kv.key,
                    value: kv.value,
                })),
                Some(Err(err)) => Err(translate_txn_err(err)),
                None => Ok(None),
            },
        }
    }
}

/// Rolls back and releases any active transaction.
///
/// 对应 Go: `SQL.Deinit` / `SQL.Close`。
impl Drop for SQL {
    fn drop(&mut self) {
        self.session.close();
    }
}

impl SQL {
    /// Creates a SQL executor for `db`.
    ///
    /// 对应 Go: `New`.
    pub fn new(db: kv::DB) -> SQL {
        let skip_config = Arc::new(RwLock::new(colstats::load_skip_config(&db)));
        colstats::register_factory(&db, &skip_config);
        SQL {
            db,
            session: TxnSession::new(),
            batch_cfg: BatchConfig::default(),
            limits: QueryLimits::default(),
            active_limits: QueryLimits::default(),
            active_cancel: CancelToken::new(),
            active_deadline: None,
            last_profile: None,
            skip_config,
            skip_index_enabled: true,
            block_stats: Arc::new(BlockPruneStats::new()),
            active_snapshot: None,
            active_verifier: None,
            select_depth: 0,
            last_query_plan: None,
            force_pipeline: false,
        }
    }

    /// Alias for [`SQL::new`].
    ///
    /// 对应 Go: `NewSQL`.
    pub fn new_sql(db: kv::DB) -> SQL {
        Self::new(db)
    }

    /// Sets the internal row-batch size (used by tests and later query options).
    #[allow(dead_code)]
    pub(crate) fn set_batch_config(&mut self, cfg: BatchConfig) {
        self.batch_cfg = cfg;
    }

    /// Sets the session default query limits (used by `SQL::query`).
    pub fn set_limits(&mut self, limits: QueryLimits) {
        self.limits = limits;
    }

    /// Returns the session default query limits.
    pub fn limits(&self) -> &QueryLimits {
        &self.limits
    }

    /// Returns the profile of the last successful `query` /
    /// `query_with_options` call, if any.
    pub fn last_profile(&self) -> Option<&QueryProfile> {
        self.last_profile.as_ref()
    }

    /// Snapshot of active limits for the current query execution.
    pub(crate) fn active_limits(&self) -> QueryLimits {
        self.active_limits.clone()
    }

    /// Snapshot of the active cancellation token for the current query.
    pub(crate) fn active_cancel(&self) -> CancelToken {
        self.active_cancel.clone()
    }

    /// Active query deadline (if `max_execution_time` was configured).
    pub(crate) fn active_deadline(&self) -> Option<Instant> {
        self.active_deadline
    }

    /// True when no query guard is active; the fast stream path may be used.
    pub(crate) fn guards_unlimited(&self) -> bool {
        self.active_limits.is_unlimited()
            && self.active_deadline.is_none()
            && !self.active_cancel.is_cancelled()
    }

    /// Cooperative cancel/deadline check for non-pipeline query paths.
    pub(crate) fn query_checkpoint(&self) -> Result<()> {
        if self.active_cancel.is_cancelled() {
            return Err(Error::QueryCancelled);
        }
        if let Some(deadline) = self.active_deadline {
            if Instant::now() >= deadline {
                let limit_ms = self
                    .active_limits
                    .max_execution_time
                    .map(|d| u64::try_from(d.as_millis()).unwrap_or(u64::MAX))
                    .unwrap_or(0);
                return Err(Error::QueryTimeout { limit_ms });
            }
        }
        Ok(())
    }

    /// Stores a profile produced by the pipeline.
    pub(crate) fn set_last_profile(&mut self, profile: QueryProfile) {
        self.last_profile = Some(profile);
    }

    /// Rolls back and releases any active transaction and clears state.
    pub fn close(&mut self) {
        self.session.close();
    }

    /// Reports whether an explicit transaction is active.
    ///
    /// 对应 Go: `InTransaction`.
    pub fn in_transaction(&self) -> bool {
        self.session.is_active()
    }

    /// Access the active transaction for query/DML helpers.
    pub(crate) fn txn_mut(&mut self) -> Option<&mut txn::Txn> {
        self.session.txn_mut()
    }

    fn begin_txn(&mut self, serializable: bool) -> Result<()> {
        self.session.begin(&self.db, serializable)
    }

    fn commit_txn(&mut self) -> Result<()> {
        let res = self.session.commit();
        if res.is_ok() {
            // Refresh the collector-factory config from committed definitions
            // (fail-open; never lets metadata refresh break commit).
            self.refresh_skip_config();
        }
        res
    }

    /// Reloads committed skip-index definitions and reinstalls this session's
    /// block-property factory. Read/write failures fail open.
    pub(crate) fn refresh_skip_config(&self) {
        let cfg = colstats::load_skip_config(&self.db);
        match self.skip_config.write() {
            Ok(mut guard) => *guard = cfg,
            Err(poisoned) => *poisoned.into_inner() = cfg,
        }
        colstats::register_factory(&self.db, &self.skip_config);
    }

    /// Read-only snapshot of this session's skip-index collector config.
    pub(crate) fn skip_config_snapshot(&self) -> colstats::SkipConfig {
        match self.skip_config.read() {
            Ok(g) => g.clone(),
            Err(poisoned) => poisoned.into_inner().clone(),
        }
    }

    /// Enables or disables skip-index block pruning for subsequent queries.
    ///
    /// Intended for differential testing and diagnostics: disabling pruning
    /// keeps collection/metadata intact but forces every scan to read all
    /// candidate blocks.
    pub fn set_skip_index_enabled(&mut self, enabled: bool) {
        self.skip_index_enabled = enabled;
    }

    /// Reports whether skip-index block pruning is enabled for this session.
    pub fn skip_index_enabled(&self) -> bool {
        self.skip_index_enabled
    }

    pub(crate) fn block_stats_handle(&self) -> Arc<BlockPruneStats> {
        self.block_stats.clone()
    }

    pub(crate) fn block_stats_snapshot(&self) -> (u64, u64) {
        self.block_stats.snapshot()
    }

    pub(crate) fn set_last_query_plan(&mut self, plan: QueryPlan) {
        self.last_query_plan = Some(plan);
    }

    pub(crate) fn take_last_query_plan(&mut self) -> Option<QueryPlan> {
        self.last_query_plan.take()
    }

    pub(crate) fn set_force_pipeline(&mut self, force: bool) {
        self.force_pipeline = force;
    }

    pub(crate) fn force_pipeline(&self) -> bool {
        self.force_pipeline
    }

    /// Enters a SELECT execution scope, resetting per-query scan state on the
    /// outermost call. Returns whether this is the outer scope.
    pub(crate) fn enter_select_scope(&mut self) -> bool {
        let outer = self.select_depth == 0;
        if outer {
            self.active_snapshot = None;
            self.active_verifier = None;
            self.last_query_plan = None;
            self.block_stats.reset();
        }
        self.select_depth += 1;
        outer
    }

    /// Leaves a SELECT execution scope, dropping the pinned read snapshot and
    /// verifier on the outermost exit (success or error).
    pub(crate) fn leave_select_scope(&mut self, outer: bool) {
        self.select_depth = self.select_depth.saturating_sub(1);
        if outer {
            self.active_snapshot = None;
            self.active_verifier = None;
        }
    }

    /// Registers the schema/alias used to verify rows after block pruning.
    pub(crate) fn set_active_verifier(&mut self, schema: &crate::value::TableSchema, alias: &str) {
        self.active_verifier = Some(RowVerifier {
            schema: schema.clone(),
            alias: alias.to_string(),
        });
    }

    /// Pins (once per SELECT) the autocommit read snapshot used by pruned
    /// scans and their verification lookups. Transactions already pin their
    /// snapshot through `Txn`, so this returns `None` inside a transaction.
    fn ensure_query_snapshot(&mut self) -> Result<Option<u64>> {
        if self.session.is_active() {
            return Ok(None);
        }
        if self.active_snapshot.is_none() {
            let snap = self.db.new_snapshot().map_err(Error::Kv)?;
            self.active_snapshot = Some(snap);
        }
        Ok(self.active_snapshot.as_ref().map(|s| s.seq()))
    }

    /// Fetches the latest visible row for the scanned row's primary key at the
    /// query snapshot after a block was pruned.
    ///
    /// The caller re-evaluates `WHERE` on a replacement row. When no block has
    /// been pruned this is a cheap no-op check; when audit is unnecessary the
    /// original scanned scope is kept without a point lookup.
    pub(crate) fn verify_active_candidate(&mut self, scope: &Scope) -> Result<VerifyOutcome> {
        let (_, pruned) = self.block_stats_snapshot();
        if pruned == 0 {
            return Ok(VerifyOutcome::Unchanged);
        }
        let Some(verifier) = self.active_verifier.clone() else {
            return Ok(VerifyOutcome::Unchanged);
        };
        if verifier.schema.pk_index < 0
            || verifier.schema.pk_index as usize >= verifier.schema.cols.len()
        {
            return Err(Error::Corruption);
        }
        let Some(binding) = scope.bindings.get(verifier.schema.pk_index as usize) else {
            return Err(Error::Corruption);
        };
        let key = row_key(&verifier.schema.name, &binding.val)?;
        let raw = if let Some(t) = self.session.txn() {
            match t.get(&key) {
                Ok(v) => Some(v),
                Err(txn::Error::Kv(kv::Error::NotFound)) => None,
                Err(e) => return Err(translate_txn_err(e)),
            }
        } else if let Some(seq) = self.active_snapshot.as_ref().map(|s| s.seq()) {
            match self.db.get_at(&key, seq) {
                Ok(v) => Some(v),
                Err(kv::Error::NotFound) => None,
                Err(e) => return Err(Error::Kv(e)),
            }
        } else {
            match self.db.get(&key) {
                Ok(v) => Some(v),
                Err(kv::Error::NotFound) => None,
                Err(e) => return Err(Error::Kv(e)),
            }
        };
        let Some(raw) = raw else {
            return Ok(VerifyOutcome::Dropped);
        };
        let mut verified = row::decode_scope(&verifier.schema, &raw)?;
        for b in &mut verified.bindings {
            b.table = verifier.alias.clone();
        }
        Ok(VerifyOutcome::Replaced(verified))
    }

    fn rollback_txn(&mut self) -> Result<()> {
        self.session.rollback()
    }

    fn poison(&mut self, err: Error) {
        self.session.poison(err);
    }

    pub(crate) fn s_get(&mut self, key: &[u8]) -> Result<Option<Vec<u8>>> {
        self.session.note_read_key(key)?;
        if let Some(t) = self.session.txn() {
            match t.get(key) {
                Ok(v) => Ok(Some(v)),
                Err(txn::Error::Kv(kv::Error::NotFound)) => Ok(None),
                Err(e) => Err(translate_txn_err(e)),
            }
        } else {
            match self.db.get(key) {
                Ok(v) => Ok(Some(v)),
                Err(kv::Error::NotFound) => Ok(None),
                Err(e) => Err(Error::Kv(e)),
            }
        }
    }

    pub(crate) fn s_scan(&mut self, prefix: &[u8]) -> Result<Vec<KvEntry>> {
        self.session.note_read_prefix(prefix)?;
        if let Some(t) = self.session.txn() {
            let kvs = t.scan_prefix(prefix).map_err(translate_txn_err)?;
            let out = kvs
                .into_iter()
                .map(|kv| KvEntry {
                    key: kv.key,
                    value: kv.value,
                })
                .collect();
            return Ok(out);
        }
        let opts = kv::IterOptions {
            prefix: Some(prefix.to_vec()),
            ..Default::default()
        };
        let mut it = self.db.new_iter(opts)?;
        it.seek_to_first()?;
        let mut out: Vec<KvEntry> = Vec::new();
        while it.valid() {
            out.push(KvEntry {
                key: it.key().to_vec(),
                value: it.value().to_vec(),
            });
            it.next()?;
        }
        if let Some(e) = it.err() {
            return Err(Error::Kv(e.clone()));
        }
        Ok(out)
    }

    /// Records a conservative read-prefix dependency for strict-serializable
    /// scans (no-op outside `SERIALIZABLE` transactions).
    pub(crate) fn note_read_prefix(&mut self, prefix: &[u8]) -> Result<()> {
        self.session.note_read_prefix(prefix)
    }

    /// Opens a lazy ordered KV scan over `[lower, upper)` and optional prefix,
    /// registering `read_prefix` as a strict-serializable dependency.
    ///
    /// Used by streaming SELECT row sources and range scans; the returned
    /// iterator owns any transaction snapshot pin it needs.
    pub(crate) fn open_scan_iter(
        &mut self,
        lower: Option<&[u8]>,
        upper: Option<&[u8]>,
        prefix: Option<&[u8]>,
        read_prefix: &[u8],
        block_filter: Option<kv::BlockFilterFn>,
    ) -> Result<KvScanIter> {
        self.session.note_read_prefix(read_prefix)?;
        if let Some(t) = self.session.txn() {
            let bounds = txn::ScanBounds {
                lower: lower.map(|b| b.to_vec()),
                upper: upper.map(|b| b.to_vec()),
                prefix: prefix.map(|p| p.to_vec()),
            };
            let iter = t
                .scan_bounds_iter_with_filter(&bounds, block_filter)
                .map_err(translate_txn_err)?;
            return Ok(KvScanIter::Txn(iter));
        }
        let snapshot = if block_filter.is_some() {
            self.ensure_query_snapshot()?
        } else {
            None
        };
        let opts = kv::IterOptions {
            lower: lower.map(|b| b.to_vec()),
            upper: upper.map(|b| b.to_vec()),
            prefix: prefix.map(|p| p.to_vec()),
            block_filter,
            snapshot,
            ..Default::default()
        };
        let mut it = self.db.new_iter(opts)?;
        it.seek_to_first()?;
        if let Some(e) = it.err() {
            return Err(Error::Kv(e.clone()));
        }
        Ok(KvScanIter::Db(it))
    }

    /// Scans `[lower, upper)` (both byte bounds optional) in ascending key
    /// order, using the transaction overlay when a transaction is active.
    ///
    /// The caller is responsible for registering the appropriate conservative
    /// read-prefix dependency; this helper is deliberately lower-level than
    /// [`SQL::s_scan`] so range/index plans can keep the same prefix
    /// granularity as the legacy scan without re-implementing overlay merge.
    pub(crate) fn s_scan_range(
        &mut self,
        lower: Option<&[u8]>,
        upper: Option<&[u8]>,
    ) -> Result<Vec<KvEntry>> {
        if let Some(t) = self.session.txn() {
            let bounds = txn::ScanBounds {
                lower: lower.map(|b| b.to_vec()),
                upper: upper.map(|b| b.to_vec()),
                prefix: None,
            };
            let kvs = t.scan_bounds(&bounds).map_err(translate_txn_err)?;
            return Ok(kvs
                .into_iter()
                .map(|kv| KvEntry {
                    key: kv.key,
                    value: kv.value,
                })
                .collect());
        }
        let opts = kv::IterOptions {
            lower: lower.map(|b| b.to_vec()),
            upper: upper.map(|b| b.to_vec()),
            ..Default::default()
        };
        let mut it = self.db.new_iter(opts)?;
        it.seek_to_first()?;
        let mut out: Vec<KvEntry> = Vec::new();
        while it.valid() {
            out.push(KvEntry {
                key: it.key().to_vec(),
                value: it.value().to_vec(),
            });
            it.next()?;
        }
        if let Some(e) = it.err() {
            return Err(Error::Kv(e.clone()));
        }
        Ok(out)
    }

    pub fn exec(&mut self, query: &str) -> Result<u64> {
        let parsed = parse(query)?;
        let stmt = &parsed.stmt;
        if matches!(stmt, Stmt::Select(_) | Stmt::Explain(_)) {
            return Err(Error::IsQuery);
        }
        if !recovers_txn(stmt) {
            if let Some(e) = self.session.poison_error() {
                return Err(e);
            }
        }
        let n = self.exec_stmt_autocommit(stmt);
        match n {
            Ok(n) => Ok(n),
            Err(err) => {
                if !is_control_stmt(stmt) {
                    self.poison(err.clone());
                }
                Err(err)
            }
        }
    }

    /// Parses and executes a `SELECT` or `EXPLAIN` / `EXPLAIN ANALYZE`
    /// statement using the session limits and a fresh cancellation token.
    ///
    /// 对应 Go: `Query`.
    pub fn query(&mut self, query: &str) -> Result<crate::value::ResultSet> {
        let opts = QueryOptions {
            limits: self.limits.clone(),
            cancel: CancelToken::new(),
        };
        self.query_with_options(query, opts)
    }

    /// Executes a query with explicit limits and cancellation token.
    ///
    /// Limits apply to `SELECT` / `EXPLAIN` (`EXPLAIN ANALYZE` executes the
    /// pipeline under the same budget). Pre-cancelled tokens or zero-duration
    /// timeouts fail before reading any row.
    pub fn query_with_options(
        &mut self,
        query: &str,
        opts: QueryOptions,
    ) -> Result<crate::value::ResultSet> {
        let prev_limits = std::mem::replace(&mut self.active_limits, opts.limits);
        let prev_cancel = std::mem::replace(&mut self.active_cancel, opts.cancel);
        let prev_deadline = self.active_deadline;
        self.active_deadline = self
            .active_limits
            .max_execution_time
            .and_then(|d| Instant::now().checked_add(d));
        self.last_profile = None;
        self.last_query_plan = None;
        self.block_stats.reset();
        let start = Instant::now();
        let result = (|| -> Result<crate::value::ResultSet> {
            self.query_checkpoint()?;
            let rs = self.query_inner(query)?;
            if let Some(limit) = self.active_limits.max_result_rows {
                let observed = rs.rows.len() as u64;
                if observed > limit {
                    return Err(Error::ResourceExhausted {
                        resource: Resource::ResultRows,
                        limit,
                        observed,
                    });
                }
            }
            Ok(rs)
        })();
        self.active_limits = prev_limits;
        self.active_cancel = prev_cancel;
        self.active_deadline = prev_deadline;
        match result {
            Ok(rs) => {
                if self.last_profile.is_none() {
                    let (blocks_checked, blocks_pruned) = self.block_stats_snapshot();
                    self.last_profile = Some(QueryProfile {
                        elapsed_us: u64::try_from(start.elapsed().as_micros()).unwrap_or(u64::MAX),
                        rows_read: 0,
                        result_rows: rs.rows.len() as u64,
                        peak_memory_bytes: 0,
                        operators: Vec::new(),
                        blocks_checked,
                        blocks_pruned,
                    });
                }
                Ok(rs)
            }
            Err(err) => {
                self.last_profile = None;
                Err(err)
            }
        }
    }

    fn query_inner(&mut self, query: &str) -> Result<crate::value::ResultSet> {
        let parsed = parse(query)?;
        let stmt = &parsed.stmt;
        // Poisoned transactions replay the root error; EXPLAIN stays available.
        if let Some(e) = self.session.poison_error() {
            if matches!(stmt, Stmt::Select(_)) {
                return Err(e);
            }
        }
        match stmt {
            Stmt::Select(sel) => match self.exec_select(sel) {
                Ok(rs) => Ok(rs),
                Err(err) => {
                    self.poison(err.clone());
                    Err(err)
                }
            },
            Stmt::Explain(ex) => self.exec_explain(ex),
            _ => Err(Error::NotAQuery),
        }
    }

    /// Runs semicolon-separated statements, each independently autocommit (or
    /// inside a transaction opened by the script). `SELECT` results are
    /// computed and discarded. Returns the total affected row count.
    ///
    /// 对应 Go: `ExecScript`.
    pub fn exec_script(&mut self, script: &str) -> Result<u64> {
        let toks = lex(script)?;
        let mut total: u64 = 0;
        let mut pos = 0usize;
        while pos < toks.len() && toks[pos].kind != crate::lex::TokenKind::Eof {
            while pos < toks.len() && toks[pos].kind == crate::lex::TokenKind::Semicolon {
                pos += 1;
            }
            if pos < toks.len() && toks[pos].kind == crate::lex::TokenKind::Eof {
                break;
            }
            let parsed = parse_one(&toks, &mut pos)?;
            let stmt = &parsed.stmt;
            while pos < toks.len() && toks[pos].kind == crate::lex::TokenKind::Semicolon {
                pos += 1;
            }
            if !recovers_txn(stmt) {
                if let Some(e) = self.session.poison_error() {
                    return Err(e);
                }
            }
            match stmt {
                Stmt::Select(sel) => match self.exec_select(sel) {
                    Ok(_rs) => {}
                    Err(err) => {
                        self.poison(err.clone());
                        return Err(err);
                    }
                },
                Stmt::Explain(ex) => {
                    let _rs = self.exec_explain(ex)?;
                }
                _ => match self.exec_stmt_autocommit(stmt) {
                    Ok(n) => total += n,
                    Err(err) => {
                        if !is_control_stmt(stmt) {
                            self.poison(err.clone());
                        }
                        return Err(err);
                    }
                },
            }
        }
        Ok(total)
    }

    /// Execute a mutating statement inside an implicit transaction when the
    /// session is in autocommit mode, so table/row/range locks, schema checks
    /// and unique-pending claims apply uniformly to explicit and single-
    /// statement writers. Explicit transactions keep their own lifecycle;
    /// `LOCK TABLE` intentionally still requires an explicit transaction.
    fn exec_stmt_autocommit(&mut self, stmt: &Stmt) -> Result<u64> {
        if self.session.is_active() || !needs_implicit_txn(stmt) {
            return self.exec_stmt(stmt);
        }
        self.begin_txn(false)?;
        let result = self.exec_stmt(stmt);
        match result {
            Ok(n) => match self.commit_txn() {
                Ok(()) => Ok(n),
                Err(err) => {
                    self.session.close();
                    Err(err)
                }
            },
            Err(err) => {
                self.session.close();
                Err(err)
            }
        }
    }

    fn exec_stmt(&mut self, stmt: &Stmt) -> Result<u64> {
        match stmt {
            Stmt::CreateTable(ct) => self.exec_create(ct),
            Stmt::DropTable(dt) => self.exec_drop(&dt.name, dt.if_exists),
            Stmt::Insert(ins) => self.exec_insert(ins),
            Stmt::Update(u) => self.exec_update(u),
            Stmt::Delete(d) => self.exec_delete(d),
            Stmt::Begin => {
                self.begin_txn(false)?;
                Ok(0)
            }
            Stmt::BeginSerializable => {
                self.begin_txn(true)?;
                Ok(0)
            }
            Stmt::LockTable(lt) => self.exec_lock_table(lt),
            Stmt::Commit => {
                self.commit_txn()?;
                Ok(0)
            }
            Stmt::Rollback => {
                self.rollback_txn()?;
                Ok(0)
            }
            Stmt::Savepoint(name) => {
                self.session.savepoint(name)?;
                Ok(0)
            }
            Stmt::RollbackTo(name) => {
                // Savepoint recovery heals a poisoned transaction.
                self.session.rollback_to(name)?;
                Ok(0)
            }
            Stmt::ReleaseSp(name) => {
                self.session.release_savepoint(name)?;
                Ok(0)
            }
            Stmt::CreateIndex(ci) => self.exec_create_index(ci),
            Stmt::CreateVectorIndex(ci) => self.exec_create_vector_index(ci),
            Stmt::CreateSkipIndex(ci) => self.exec_create_skip_index(ci),
            Stmt::Reindex(r) => self.exec_reindex(&r.name),
            Stmt::DropIndex(di) => self.exec_drop_index(&di.name, di.if_exists),
            Stmt::DropSkipIndex(di) => self.exec_drop_skip_index(di),
            Stmt::Select(_) | Stmt::Explain(_) => Err(Error::IsQuery),
        }
    }
}

/// One scanned key/value pair.
#[derive(Debug, Clone)]
pub(crate) struct KvEntry {
    pub(crate) key: Vec<u8>,
    pub(crate) value: Vec<u8>,
}

fn needs_implicit_txn(stmt: &Stmt) -> bool {
    matches!(
        stmt,
        Stmt::CreateTable(_)
            | Stmt::DropTable(_)
            | Stmt::Insert(_)
            | Stmt::Update(_)
            | Stmt::Delete(_)
            | Stmt::CreateIndex(_)
            | Stmt::CreateVectorIndex(_)
            | Stmt::CreateSkipIndex(_)
            | Stmt::Reindex(_)
            | Stmt::DropIndex(_)
            | Stmt::DropSkipIndex(_)
    )
}

fn recovers_txn(stmt: &Stmt) -> bool {
    matches!(
        stmt,
        Stmt::Begin | Stmt::BeginSerializable | Stmt::Commit | Stmt::Rollback | Stmt::RollbackTo(_)
    )
}

fn is_control_stmt(stmt: &Stmt) -> bool {
    matches!(
        stmt,
        Stmt::Begin
            | Stmt::BeginSerializable
            | Stmt::Commit
            | Stmt::Rollback
            | Stmt::Savepoint(_)
            | Stmt::RollbackTo(_)
            | Stmt::ReleaseSp(_)
    )
}

fn map_kv_lock_err(err: kv::Error) -> Error {
    match err {
        kv::Error::LockConflict | kv::Error::UniqueConflict => Error::LockConflict,
        kv::Error::LockTimeout => Error::LockTimeout,
        kv::Error::Deadlock => Error::Deadlock,
        kv::Error::TxnConflict => Error::WriteConflict,
        other => Error::Kv(other),
    }
}
