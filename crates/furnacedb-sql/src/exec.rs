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

use furnacedb_kv as kv;
use furnacedb_txn as txn;

use crate::error::{translate_txn_err, Error, Result};
use crate::lex::lex;
use crate::parse::{parse, parse_one, Stmt};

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
        SQL {
            db,
            session: TxnSession::new(),
            batch_cfg: BatchConfig::default(),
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
        self.session.commit()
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
    ) -> Result<KvScanIter> {
        self.session.note_read_prefix(read_prefix)?;
        if let Some(t) = self.session.txn() {
            let bounds = txn::ScanBounds {
                lower: lower.map(|b| b.to_vec()),
                upper: upper.map(|b| b.to_vec()),
                prefix: prefix.map(|p| p.to_vec()),
            };
            let iter = t.scan_bounds_iter(&bounds).map_err(translate_txn_err)?;
            return Ok(KvScanIter::Txn(iter));
        }
        let opts = kv::IterOptions {
            lower: lower.map(|b| b.to_vec()),
            upper: upper.map(|b| b.to_vec()),
            prefix: prefix.map(|p| p.to_vec()),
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
    /// statement.
    ///
    /// 对应 Go: `Query`.
    pub fn query(&mut self, query: &str) -> Result<crate::value::ResultSet> {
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
            Stmt::Reindex(r) => self.exec_reindex(&r.name),
            Stmt::DropIndex(di) => self.exec_drop_index(&di.name, di.if_exists),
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
            | Stmt::Reindex(_)
            | Stmt::DropIndex(_)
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
