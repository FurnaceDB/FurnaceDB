//! SQL execution engine core: statement dispatch, transactions, DDL/DML,
//! catalog/row/index/vector helpers and persistence sinks.
//!
//! 对应 Go: `sql/sql_exec.go`
//! 对应 Zig: `src/sql/sql_exec.zig`
//! 对应 Zig: `src/sql/sql_exec.zig`

use std::collections::HashSet;

use furnacedb_kv as kv;
use furnacedb_txn as txn;

use crate::error::{translate_txn_err, Error, Result};
use crate::eval::eval_expr;
use crate::lex::lex;
use crate::parse::{
    parse, parse_one, ColType, CreateIndex, CreateTable, CreateVectorIndex, Delete, Insert,
    Literal, Stmt, Update,
};
use crate::scope::{rescope_alias, Scope};
use crate::value::{
    catalog_key, decode_schema, decode_value, encode_ordered, encode_schema, encode_value,
    index_prefix, index_row_prefix, read_uvarint, row_key, row_prefix, value_from_literal,
    BuiltEntry, ColSchema, IndexDef, TableSchema, Value, VectorDef, CATALOG_PFX, INDEX_PFX,
};
use crate::vec_glue::{self, MAX_LISTS, NULL_LIST};

/// A statement executor bound to one database handle. It carries the optional
/// active transaction and poison state (the first statement error inside that
/// transaction).
///
/// 对应 Go: `SQL`.
pub struct SQL {
    pub(crate) db: kv::DB,
    pub(crate) txn: Option<txn::Txn>,
    pub(crate) txn_err: Option<Error>,
}

/// Rolls back and releases any active transaction.
///
/// 对应 Go: `SQL.Deinit` / `SQL.Close`。
impl Drop for SQL {
    fn drop(&mut self) {
        if let Some(t) = self.txn.take() {
            t.rollback();
        }
        self.txn_err = None;
    }
}

impl SQL {
    /// Creates a SQL executor for `db`.
    ///
    /// 对应 Go: `New`.
    pub fn new(db: kv::DB) -> SQL {
        SQL {
            db,
            txn: None,
            txn_err: None,
        }
    }

    /// Alias for [`SQL::new`].
    ///
    /// 对应 Go: `NewSQL`.
    pub fn new_sql(db: kv::DB) -> SQL {
        Self::new(db)
    }

    /// Rolls back and releases any active transaction and clears state.
    pub fn close(&mut self) {
        if let Some(t) = self.txn.take() {
            t.rollback();
        }
        self.txn_err = None;
    }

    /// Reports whether an explicit transaction is active.
    ///
    /// 对应 Go: `InTransaction`.
    pub fn in_transaction(&self) -> bool {
        self.txn.is_some()
    }

    fn begin_txn(&mut self) -> Result<()> {
        if self.txn.is_some() {
            return Err(Error::AlreadyInTransaction);
        }
        let t = txn::Txn::begin(&self.db).map_err(translate_txn_err)?;
        self.txn = Some(t);
        Ok(())
    }

    fn commit_txn(&mut self) -> Result<()> {
        if self.txn.is_none() {
            return Err(Error::NoTransaction);
        }
        // A poisoned transaction is rolled back and reports its root cause.
        if let Some(e) = self.txn_err.take() {
            if let Some(t) = self.txn.take() {
                t.rollback();
            }
            return Err(e);
        }
        let t = self.txn.take().ok_or(Error::NoTransaction)?;
        t.commit().map_err(translate_txn_err)
    }

    fn rollback_txn(&mut self) -> Result<()> {
        let Some(t) = self.txn.take() else {
            return Err(Error::NoTransaction);
        };
        self.txn_err = None;
        t.rollback();
        Ok(())
    }

    fn poison(&mut self, err: Error) {
        if self.txn.is_some() && self.txn_err.is_none() {
            self.txn_err = Some(err);
        }
    }

    pub(crate) fn s_get(&self, key: &[u8]) -> Result<Option<Vec<u8>>> {
        if let Some(t) = &self.txn {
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

    pub(crate) fn s_scan(&self, prefix: &[u8]) -> Result<Vec<KvEntry>> {
        if let Some(t) = &self.txn {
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

    /// Prefix scan returning only values (index/postings/row scans never need
    /// the scanned key), avoiding an extra key allocation per entry.
    pub(crate) fn s_scan_values(&self, prefix: &[u8]) -> Result<Vec<Vec<u8>>> {
        if let Some(t) = &self.txn {
            let kvs = t.scan_prefix(prefix).map_err(translate_txn_err)?;
            return Ok(kvs.into_iter().map(|kv| kv.value).collect());
        }
        let opts = kv::IterOptions {
            prefix: Some(prefix.to_vec()),
            ..Default::default()
        };
        let mut it = self.db.new_iter(opts)?;
        it.seek_to_first()?;
        let mut out: Vec<Vec<u8>> = Vec::new();
        while it.valid() {
            out.push(it.value().to_vec());
            it.next()?;
        }
        if let Some(e) = it.err() {
            return Err(Error::Kv(e.clone()));
        }
        Ok(out)
    }

    /// Scan several prefixes inside one `family` with a single lazy iterator in
    /// autocommit mode. Results are concatenated in the caller's requested
    /// prefix order (duplicates are preserved), which lets IVF fetch all
    /// selected posting lists without rebuilding an iterator per list.
    pub(crate) fn s_scan_values_many(
        &self,
        family: &[u8],
        prefixes: &[Vec<u8>],
    ) -> Result<Vec<Vec<u8>>> {
        if prefixes.is_empty() {
            return Ok(Vec::new());
        }
        if self.txn.is_some() {
            let mut out = Vec::new();
            for pfx in prefixes {
                out.extend(self.s_scan_values(pfx)?);
            }
            return Ok(out);
        }
        let mut sorted: Vec<(&[u8], usize)> = prefixes
            .iter()
            .enumerate()
            .map(|(idx, pfx)| (pfx.as_slice(), idx))
            .collect();
        sorted.sort_by(|a, b| a.0.cmp(b.0));
        let mut groups: Vec<(Vec<u8>, Vec<usize>)> = Vec::new();
        let mut group_of = vec![0usize; prefixes.len()];
        for (pfx, idx) in sorted {
            if let Some(gi) = groups.len().checked_sub(1) {
                if groups[gi].0.as_slice() == pfx {
                    groups[gi].1.push(idx);
                    group_of[idx] = gi;
                    continue;
                }
            }
            let gi = groups.len();
            groups.push((pfx.to_vec(), vec![idx]));
            group_of[idx] = gi;
        }
        let opts = kv::IterOptions {
            prefix: Some(family.to_vec()),
            ..Default::default()
        };
        let mut it = self.db.new_iter(opts)?;
        let mut scanned: Vec<Vec<Vec<u8>>> = Vec::with_capacity(groups.len());
        for (pfx, _) in &groups {
            it.seek_ge(pfx)?;
            let mut vals = Vec::new();
            while it.valid() && it.key().starts_with(pfx.as_slice()) {
                vals.push(it.value().to_vec());
                it.next()?;
            }
            if let Some(e) = it.err() {
                return Err(Error::Kv(e.clone()));
            }
            scanned.push(vals);
        }
        let mut counts = vec![0usize; groups.len()];
        for gi in &group_of {
            counts[*gi] += 1;
        }
        let mut out = Vec::new();
        for gi in group_of {
            if counts[gi] == 1 {
                out.append(&mut scanned[gi]);
            } else {
                out.extend(scanned[gi].iter().cloned());
            }
        }
        Ok(out)
    }

    /// Batch point fetches with transaction overlay awareness; one DB lock is
    /// acquired for the whole batch in autocommit mode.
    pub(crate) fn s_get_many(&self, keys: &[Vec<u8>]) -> Result<Vec<Option<Vec<u8>>>> {
        if keys.is_empty() {
            return Ok(Vec::new());
        }
        let mut out = Vec::with_capacity(keys.len());
        if let Some(t) = &self.txn {
            for r in t.get_many(keys) {
                match r {
                    Ok(v) => out.push(Some(v)),
                    Err(txn::Error::Kv(kv::Error::NotFound)) => out.push(None),
                    Err(e) => return Err(translate_txn_err(e)),
                }
            }
        } else {
            for r in self.db.get_many(keys) {
                match r {
                    Ok(v) => out.push(Some(v)),
                    Err(kv::Error::NotFound) => out.push(None),
                    Err(e) => return Err(Error::Kv(e)),
                }
            }
        }
        Ok(out)
    }

    /// Parses and executes one DDL/DML or transaction-control statement,
    /// returning the affected row count. `SELECT` and `EXPLAIN` are rejected
    /// with [`Error::IsQuery`].
    ///
    /// 对应 Go: `Exec`.
    pub fn exec(&mut self, query: &str) -> Result<u64> {
        let parsed = parse(query)?;
        let stmt = &parsed.stmt;
        if matches!(stmt, Stmt::Select(_) | Stmt::Explain(_)) {
            return Err(Error::IsQuery);
        }
        if !recovers_txn(stmt) {
            if let Some(e) = &self.txn_err {
                return Err(e.clone());
            }
        }
        let n = self.exec_stmt(stmt);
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
        if let Some(e) = &self.txn_err {
            if matches!(stmt, Stmt::Select(_)) {
                return Err(e.clone());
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
                if let Some(e) = &self.txn_err {
                    return Err(e.clone());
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
                _ => match self.exec_stmt(stmt) {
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

    fn exec_stmt(&mut self, stmt: &Stmt) -> Result<u64> {
        match stmt {
            Stmt::CreateTable(ct) => self.exec_create(ct),
            Stmt::DropTable(dt) => self.exec_drop(&dt.name, dt.if_exists),
            Stmt::Insert(ins) => self.exec_insert(ins),
            Stmt::Update(u) => self.exec_update(u),
            Stmt::Delete(d) => self.exec_delete(d),
            Stmt::Begin => {
                self.begin_txn()?;
                Ok(0)
            }
            Stmt::Commit => {
                self.commit_txn()?;
                Ok(0)
            }
            Stmt::Rollback => {
                self.rollback_txn()?;
                Ok(0)
            }
            Stmt::Savepoint(name) => {
                let Some(t) = self.txn.as_mut() else {
                    return Err(Error::NoTransaction);
                };
                t.savepoint(name.as_bytes()).map_err(translate_txn_err)?;
                Ok(0)
            }
            Stmt::RollbackTo(name) => {
                let Some(t) = self.txn.as_mut() else {
                    return Err(Error::NoTransaction);
                };
                t.rollback_to(name.as_bytes()).map_err(translate_txn_err)?;
                // Savepoint recovery heals a poisoned transaction.
                self.txn_err = None;
                Ok(0)
            }
            Stmt::ReleaseSp(name) => {
                let Some(t) = self.txn.as_mut() else {
                    return Err(Error::NoTransaction);
                };
                t.release_savepoint(name.as_bytes())
                    .map_err(translate_txn_err)?;
                Ok(0)
            }
            Stmt::CreateIndex(ci) => self.exec_create_index(ci),
            Stmt::CreateVectorIndex(ci) => self.exec_create_vector_index(ci),
            Stmt::Reindex(r) => self.exec_reindex(&r.name),
            Stmt::DropIndex(di) => self.exec_drop_index(&di.name, di.if_exists),
            Stmt::Select(_) | Stmt::Explain(_) => Err(Error::IsQuery),
        }
    }

    fn check_unique(
        &mut self,
        be: &BuiltEntry,
        ignore_key: Option<&[u8]>,
        seen: &mut HashSet<Vec<u8>>,
    ) -> Result<()> {
        if be.pfx_len > be.key.len() {
            return Err(Error::Corruption);
        }
        let pfx = &be.key[..be.pfx_len];
        if seen.contains(pfx) {
            return Err(Error::DuplicateKey);
        }
        let hits = self.s_scan(pfx)?;
        for hit in &hits {
            if hit.key == be.key {
                continue;
            }
            if let Some(ignore) = ignore_key {
                if hit.key == ignore {
                    continue;
                }
            }
            return Err(Error::DuplicateKey);
        }
        if let Some(t) = self.txn.as_mut() {
            t.register_unique(pfx).map_err(translate_txn_err)?;
        } else {
            self.db
                .check_unique_pending(pfx, 0)
                .map_err(map_kv_lock_err)?;
        }
        seen.insert(pfx.to_vec());
        Ok(())
    }

    fn find_index_table(&self, name: &str) -> Result<Option<String>> {
        let kvs = self.s_scan(CATALOG_PFX)?;
        for entry in &kvs {
            if !entry.key.starts_with(CATALOG_PFX) {
                continue;
            }
            let tname = String::from_utf8_lossy(&entry.key[CATALOG_PFX.len()..]).into_owned();
            let schema = decode_schema(&tname, &entry.value)?;
            if schema.indexes.iter().any(|ix| ix.name == name) {
                return Ok(Some(tname));
            }
        }
        Ok(None)
    }

    // ---- DDL ----

    fn exec_create(&mut self, ct: &CreateTable) -> Result<u64> {
        if ct.name.is_empty() || ct.name.contains('/') {
            return Err(Error::BadTableName);
        }
        if ct.name == "sql_catalog" {
            return Err(Error::ReservedName);
        }
        let k = catalog_key(&ct.name);
        if self.s_get(&k)?.is_some() {
            if ct.if_not_exists {
                return Ok(0);
            }
            return Err(Error::TableExists);
        }
        let mut cols: Vec<ColSchema> = Vec::with_capacity(ct.cols.len());
        let mut pk_index: i32 = -1;
        for c in &ct.cols {
            if c.pk {
                if pk_index >= 0 {
                    return Err(Error::MultiPrimaryKey);
                }
                pk_index = cols.len() as i32;
            }
            if c.ctype == ColType::Vector && c.pk {
                return Err(Error::VectorPrimaryKey);
            }
            if c.ctype == ColType::Vector
                && c.default.is_some()
                && !matches!(c.default.as_ref(), Some(Literal::Null))
            {
                return Err(Error::VectorDefault);
            }
            if let Some(lit) = &c.default {
                let dv = value_from_literal(lit);
                check_storable(c.ctype, &dv)?;
                if dv.is_null() && c.not_null {
                    return Err(Error::NotNullViolation);
                }
            }
            for prev in &cols {
                if prev.name == c.name {
                    return Err(Error::DuplicateColumn);
                }
            }
            let def = c.default.as_ref().map(value_from_literal);
            cols.push(ColSchema {
                name: c.name.clone(),
                ctype: c.ctype,
                vec_dims: c.vec_dims,
                not_null: c.not_null,
                pk: c.pk,
                default: def,
            });
        }
        if pk_index < 0 {
            return Err(Error::NoPrimaryKey);
        }
        for c in &cols {
            if c.ctype == ColType::Vector && c.pk {
                return Err(Error::VectorPrimaryKey);
            }
        }
        let schema = TableSchema {
            name: ct.name.clone(),
            cols,
            pk_index,
            indexes: Vec::new(),
        };
        let enc = encode_schema(&schema)?;
        let mut sk = Sink::new();
        sk.set(&k, &enc);
        sk.apply(self)?;
        Ok(0)
    }

    fn fence_table_rows(&mut self, table: &str) -> Result<()> {
        let Some(t) = self.txn.as_mut() else {
            return Ok(());
        };
        let pfx = row_prefix(table);
        t.fence_rows(table.as_bytes(), &pfx)
            .map_err(translate_txn_err)?;
        Ok(())
    }

    fn exec_drop(&mut self, name: &str, if_exists: bool) -> Result<u64> {
        let schema = match self.load_schema(name) {
            Ok(s) => s,
            Err(Error::TableNotFound) if if_exists => return Ok(0),
            Err(e) => return Err(e),
        };
        self.fence_table_rows(name)?;
        let mut sk = Sink::new();
        let ck = catalog_key(name);
        sk.delete(&ck);
        let pfx = row_prefix(name);
        let rows = self.s_scan(&pfx)?;
        let mut n: u64 = 0;
        for row in &rows {
            sk.delete(&row.key);
            n += 1;
        }
        if !schema.indexes.is_empty() {
            let xpfx = index_row_prefix(name);
            let xrows = self.s_scan(&xpfx)?;
            for row in &xrows {
                sk.delete(&row.key);
            }
            for ix in &schema.indexes {
                if ix.vector.is_none() {
                    continue;
                }
                let vfam = vec_glue::posting_family(name, &ix.name);
                let vstale = self.s_scan(&vfam)?;
                for row in &vstale {
                    sk.delete(&row.key);
                }
                let ckc = vec_glue::centroids_key(name, &ix.name);
                sk.delete(&ckc);
            }
        }
        sk.apply(self)?;
        Ok(n)
    }

    fn exec_create_index(&mut self, ci: &CreateIndex) -> Result<u64> {
        if self.find_index_table(&ci.name)?.is_some() {
            if ci.if_not_exists {
                return Ok(0);
            }
            return Err(Error::IndexExists);
        }
        let schema = self.load_schema(&ci.table)?;
        self.fence_table_rows(&ci.table)?;
        for c in &ci.cols {
            if schema.col_index(c).is_none() {
                return Err(Error::NoSuchColumn);
            }
        }
        for c in &ci.cols {
            let ti = schema.col_index(c).ok_or(Error::NoSuchColumn)?;
            if schema.cols[ti].ctype == ColType::Vector {
                return Err(Error::VectorPlainIndex);
            }
        }
        let def = IndexDef {
            name: ci.name.clone(),
            cols: ci.cols.clone(),
            unique: ci.unique,
            vector: None,
        };
        let rows = self.scan_table(&schema, None, None)?;
        let mut seen: HashSet<Vec<u8>> = HashSet::new();
        let mut entries: Vec<BuiltEntry> = Vec::new();
        for r in &rows {
            let row = scope_row(r, schema.cols.len())?;
            let Some(be) = build_index_entry(&ci.table, &schema, &def, &row)? else {
                continue;
            };
            if def.unique {
                self.check_unique(&be, None, &mut seen)?;
            }
            entries.push(be);
        }
        let mut newschema = schema.clone();
        newschema.indexes.push(def);
        let ck = catalog_key(&schema.name);
        let enc = encode_schema(&newschema)?;
        let mut sk = Sink::new();
        sk.set(&ck, &enc);
        for be in &entries {
            sk.set(&be.key, &be.row_key);
        }
        sk.apply(self)?;
        Ok(0)
    }

    fn exec_create_vector_index(&mut self, ci: &CreateVectorIndex) -> Result<u64> {
        if ci.name.is_empty() || ci.name.contains('/') {
            return Err(Error::BadIndexName);
        }
        if self.find_index_table(&ci.name)?.is_some() {
            if ci.if_not_exists {
                return Ok(0);
            }
            return Err(Error::IndexExists);
        }
        let schema = self.load_schema(&ci.table)?;
        let Some(ti) = schema.col_index(&ci.col) else {
            return Err(Error::NoSuchColumn);
        };
        let cs = &schema.cols[ti];
        if cs.ctype != ColType::Vector {
            return Err(Error::TypeMismatch);
        }
        if ci.lists == 0 || ci.lists > MAX_LISTS {
            return Err(Error::BadVectorIndex);
        }
        if ci.nprobe == 0 || ci.nprobe > ci.lists {
            return Err(Error::BadVectorIndex);
        }
        let vd = VectorDef {
            lists: ci.lists,
            nprobe: ci.nprobe,
            metric: ci.metric,
            quant: ci.quant,
        };
        let built = self.train_vector_index(&schema, &ci.name, &ci.col, vd)?;
        let mut newschema = schema.clone();
        newschema.indexes.push(IndexDef {
            name: ci.name.clone(),
            cols: vec![ci.col.clone()],
            unique: false,
            vector: Some(vd),
        });
        let ck = catalog_key(&schema.name);
        let enc = encode_schema(&newschema)?;
        let ckc = vec_glue::centroids_key(&schema.name, &ci.name);
        let mut sk = Sink::new();
        sk.set(&ck, &enc);
        sk.set(&ckc, &built.image);
        for p in &built.postings {
            sk.set(&p.key, &p.row_key);
        }
        sk.apply(self)?;
        Ok(0)
    }

    /// Trains IVF centroids over current rows and builds all postings for
    /// `name`/`col` with parameter set `vd`.
    fn train_vector_index(
        &mut self,
        schema: &TableSchema,
        name: &str,
        col: &str,
        vd: VectorDef,
    ) -> Result<BuiltVectorIndex> {
        let ti = schema.col_index(col).ok_or(Error::NoSuchColumn)?;
        let cs = &schema.cols[ti];
        if cs.ctype != ColType::Vector {
            return Err(Error::TypeMismatch);
        }
        self.fence_table_rows(&schema.name)?;
        let rows = self.scan_table(schema, None, None)?;
        let mut vecs: Vec<Vec<u8>> = Vec::with_capacity(rows.len());
        for r in &rows {
            let row = scope_row(r, schema.cols.len())?;
            let v = &row[ti];
            if v.is_null() {
                continue;
            }
            let Value::Vec(bytes) = v else {
                return Err(Error::Corruption);
            };
            let (dims, _) = vec_glue::decode_vec(bytes)?;
            if dims != cs.vec_dims {
                return Err(Error::Corruption);
            }
            vecs.push(bytes.clone());
        }
        let cents = vec_glue::train(vd.metric, cs.vec_dims, &vecs, vd.lists)?;
        let def_tmp = IndexDef {
            name: name.to_string(),
            cols: vec![col.to_string()],
            unique: false,
            vector: Some(vd),
        };
        let image = vec_glue::encode_centroids(cs.vec_dims, &cents, vd.quant)?;
        // Queries and later maintenance load centroids through the stored
        // image. Assign backfill with those decoded centroids too so SQ8
        // rounding cannot put a row in a different list at CREATE than at
        // INSERT/UPDATE/DELETE.
        let effective_cents = vec_glue::decode_centroids(&image, cs.vec_dims, vd.lists, vd.quant)?;
        let mut postings: Vec<VectorPosting> = Vec::with_capacity(rows.len());
        for r in &rows {
            let row = scope_row(r, schema.cols.len())?;
            let vp = build_vector_posting(schema, &def_tmp, &effective_cents, &row)?;
            postings.push(vp);
        }
        Ok(BuiltVectorIndex { image, postings })
    }

    fn exec_reindex(&mut self, name: &str) -> Result<u64> {
        let Some(tname) = self.find_index_table(name)? else {
            return Err(Error::NoSuchIndex);
        };
        let schema = self.load_schema(&tname)?;
        let mut vd: Option<VectorDef> = None;
        let mut col = String::new();
        let mut col_set = false;
        for def in &schema.indexes {
            if def.name != name {
                continue;
            }
            let Some(v) = def.vector else {
                return Err(Error::NotAVectorIndex);
            };
            vd = Some(v);
            if let Some(c) = def.cols.first() {
                col = c.clone();
                col_set = true;
            }
        }
        let Some(vd) = vd else {
            return Err(Error::NoSuchIndex);
        };
        if !col_set {
            return Err(Error::Corruption);
        }
        let built = self.train_vector_index(&schema, name, &col, vd)?;
        let mut sk = Sink::new();
        let vfam = vec_glue::posting_family(&tname, name);
        let stale = self.s_scan(&vfam)?;
        for row in &stale {
            sk.delete(&row.key);
        }
        let ckc = vec_glue::centroids_key(&tname, name);
        sk.set(&ckc, &built.image);
        for p in &built.postings {
            sk.set(&p.key, &p.row_key);
        }
        sk.apply(self)?;
        Ok(0)
    }

    fn exec_drop_index(&mut self, name: &str, if_exists: bool) -> Result<u64> {
        let Some(tname) = self.find_index_table(name)? else {
            if if_exists {
                return Ok(0);
            }
            return Err(Error::NoSuchIndex);
        };
        let schema = self.load_schema(&tname)?;
        self.fence_table_rows(&tname)?;
        let mut keep: Vec<IndexDef> = Vec::with_capacity(schema.indexes.len());
        let mut found_def = false;
        let mut dropped_vector = false;
        for ix in &schema.indexes {
            if ix.name == name {
                found_def = true;
                dropped_vector = ix.vector.is_some();
                continue;
            }
            keep.push(ix.clone());
        }
        if !found_def {
            return Err(Error::NoSuchIndex);
        }
        let mut newschema = schema.clone();
        newschema.indexes = keep;
        let ck = catalog_key(&tname);
        let enc = encode_schema(&newschema)?;
        let mut sk = Sink::new();
        sk.set(&ck, &enc);
        let mut xpfx: Vec<u8> = Vec::new();
        xpfx.extend_from_slice(INDEX_PFX);
        xpfx.extend_from_slice(tname.as_bytes());
        xpfx.push(b'/');
        xpfx.extend_from_slice(name.as_bytes());
        xpfx.push(b'/');
        let stale = self.s_scan(&xpfx)?;
        for row in &stale {
            sk.delete(&row.key);
        }
        if dropped_vector {
            let vfam = vec_glue::posting_family(&tname, name);
            let vstale = self.s_scan(&vfam)?;
            for row in &vstale {
                sk.delete(&row.key);
            }
            let ckc = vec_glue::centroids_key(&tname, name);
            sk.delete(&ckc);
        }
        sk.apply(self)?;
        Ok(0)
    }

    /// Reads and decodes a table's catalog schema. In a transaction it notes
    /// the committed catalog bytes for commit-time schema conflict checks and
    /// reads through the transaction overlay.
    pub(crate) fn load_schema(&mut self, table: &str) -> Result<TableSchema> {
        if table == "sql_catalog" || table == "sql_indexes" {
            return Err(Error::TableNotFound);
        }
        let k = catalog_key(table);
        if self.txn.is_some() {
            let committed = match self.db.get(&k) {
                Ok(v) => Some(v),
                Err(kv::Error::NotFound) => None,
                Err(e) => return Err(Error::Kv(e)),
            };
            if let Some(t) = self.txn.as_mut() {
                t.note_schema(table.as_bytes(), &k, committed.as_deref())
                    .map_err(translate_txn_err)?;
            }
        }
        let Some(v) = self.s_get(&k)? else {
            return Err(Error::TableNotFound);
        };
        decode_schema(table, &v)
    }

    // ---- DML ----

    fn insert_targets(&self, schema: &TableSchema, cols: Option<&[String]>) -> Result<Vec<usize>> {
        if let Some(cols) = cols {
            let mut out = Vec::with_capacity(cols.len());
            for c in cols {
                let Some(ti) = schema.col_index(c) else {
                    return Err(Error::NoSuchColumn);
                };
                out.push(ti);
            }
            for a in 0..out.len() {
                for b in (a + 1)..out.len() {
                    if out[a] == out[b] {
                        return Err(Error::DuplicateColumn);
                    }
                }
            }
            return Ok(out);
        }
        Ok((0..schema.cols.len()).collect())
    }

    fn load_vector_defs(&mut self, schema: &TableSchema) -> Result<Vec<VecCent>> {
        let mut out: Vec<VecCent> = Vec::new();
        for (i, def) in schema.indexes.iter().enumerate() {
            if def.vector.is_none() {
                continue;
            }
            let cents = self.load_vector_centroids(schema, def)?;
            out.push(VecCent {
                def_index: i,
                cents,
            });
        }
        Ok(out)
    }

    fn exec_insert(&mut self, ins: &Insert) -> Result<u64> {
        let schema = self.load_schema(&ins.table)?;
        if self.txn.is_some() {
            if let Some(t) = self.txn.as_mut() {
                t.note_row_write(ins.table.as_bytes())
                    .map_err(translate_txn_err)?;
            }
        }
        let targets = self.insert_targets(&schema, ins.cols.as_deref())?;
        let mut rows: Vec<Vec<Value>> = Vec::new();
        if let Some(sel) = &ins.select {
            let rs = self.exec_select(sel)?;
            for srow in &rs.rows {
                if srow.len() != targets.len() {
                    return Err(Error::ColumnCountMismatch);
                }
                let row = build_row_from_values(&schema, &targets, srow)?;
                rows.push(row);
            }
        } else {
            let empty = Scope::new();
            for vrow in &ins.rows {
                if vrow.len() != targets.len() {
                    return Err(Error::ColumnCountMismatch);
                }
                let mut evaled: Vec<Value> = Vec::with_capacity(vrow.len());
                for e in vrow {
                    evaled.push(eval_expr(e, &empty)?);
                }
                let row = build_row_from_values(&schema, &targets, &evaled)?;
                rows.push(row);
            }
        }
        // Primary keys: against the DB (snapshot-aware) and within the statement.
        let mut pks: Vec<Vec<u8>> = Vec::with_capacity(rows.len());
        let mut pk_seen: HashSet<Vec<u8>> = HashSet::with_capacity(rows.len());
        for row in &rows {
            if schema.pk_index < 0 || schema.pk_index as usize >= row.len() {
                return Err(Error::Corruption);
            }
            let kk = row_key(&ins.table, &row[schema.pk_index as usize])?;
            if self.s_get(&kk)?.is_some() {
                return Err(Error::DuplicateKey);
            }
            if !pk_seen.insert(kk.clone()) {
                return Err(Error::DuplicateKey);
            }
            pks.push(kk);
        }
        // Secondary-index entries and vector postings.
        let mut idx_seen: HashSet<Vec<u8>> = HashSet::new();
        let mut idx_writes: Vec<BuiltEntry> = Vec::new();
        let vec_cents = self.load_vector_defs(&schema)?;
        let mut vec_writes: Vec<VectorPosting> = Vec::new();
        for row in &rows {
            for def in &schema.indexes {
                if def.vector.is_some() {
                    continue;
                }
                let Some(be) = build_index_entry(&ins.table, &schema, def, row)? else {
                    continue;
                };
                if def.unique {
                    self.check_unique(&be, None, &mut idx_seen)?;
                }
                idx_writes.push(be);
            }
            for vc in &vec_cents {
                let vp =
                    build_vector_posting(&schema, &schema.indexes[vc.def_index], &vc.cents, row)?;
                vec_writes.push(vp);
            }
        }
        let mut sk = Sink::new();
        for (i, row) in rows.iter().enumerate() {
            let vb = encode_row(row)?;
            sk.set(&pks[i], &vb);
        }
        for be in &idx_writes {
            sk.set(&be.key, &be.row_key);
        }
        for vp in &vec_writes {
            sk.set(&vp.key, &vp.row_key);
        }
        sk.apply(self)?;
        Ok(rows.len() as u64)
    }

    fn exec_update(&mut self, u: &Update) -> Result<u64> {
        let schema = self.load_schema(&u.table)?;
        if self.txn.is_some() {
            if let Some(t) = self.txn.as_mut() {
                t.note_row_write(u.table.as_bytes())
                    .map_err(translate_txn_err)?;
            }
        }
        let alias = u.alias.clone().unwrap_or_else(|| u.table.clone());
        let mut rows = self.scan_table(&schema, None, None)?;
        let mut set_targets: Vec<usize> = Vec::with_capacity(u.sets.len());
        for set in &u.sets {
            let Some(ti) = schema.col_index(&set.col) else {
                return Err(Error::NoSuchColumn);
            };
            set_targets.push(ti);
        }
        let mut ops: Vec<UpdateOp> = Vec::new();
        for row in rows.iter_mut() {
            let (scope, old_scope_vals) = {
                let scope = &mut *row;
                if alias != u.table {
                    rescope_alias(scope, &alias);
                }
                if let Some(w) = &u.where_clause {
                    if !crate::eval::eval_where(w, scope)? {
                        continue;
                    }
                }
                if scope.bindings.len() != schema.cols.len() {
                    return Err(Error::Corruption);
                }
                let new_row: Vec<Value> = scope.bindings.iter().map(|b| b.val.clone()).collect();
                let old_row: Vec<Value> = scope.bindings.iter().map(|b| b.val.clone()).collect();
                (new_row, old_row)
            };
            let mut new_row = scope;
            let old_row = old_scope_vals;
            // Re-borrow the immutable scope bindings for SET expression reads.
            let scope_ref = &*row;
            for (si, set) in u.sets.iter().enumerate() {
                let ti = set_targets[si];
                let cs = &schema.cols[ti];
                let v = eval_expr(&set.expr, scope_ref)?;
                let cv = coerce_for_store(cs, &v)?;
                if cv.is_null() && cs.not_null {
                    return Err(Error::NotNullViolation);
                }
                new_row[ti] = cv;
            }
            if schema.pk_index < 0 || schema.pk_index as usize >= scope_ref.bindings.len() {
                return Err(Error::Corruption);
            }
            let old_pk = scope_ref.bindings[schema.pk_index as usize].val.clone();
            let new_pk = new_row[schema.pk_index as usize].clone();
            ops.push(UpdateOp {
                old_pk,
                new_pk,
                row: new_row,
                old_row,
            });
        }
        if ops.is_empty() {
            return Ok(0);
        }
        let mut idx_seen: HashSet<Vec<u8>> = HashSet::new();
        let mut idx_dels: Vec<BuiltEntry> = Vec::new();
        let mut idx_sets: Vec<BuiltEntry> = Vec::new();
        let vec_cents = self.load_vector_defs(&schema)?;
        let mut vec_dels: Vec<VectorPosting> = Vec::new();
        let mut vec_sets: Vec<VectorPosting> = Vec::new();
        for op in &ops {
            for def in &schema.indexes {
                if def.vector.is_some() {
                    continue;
                }
                let obe = build_index_entry(&u.table, &schema, def, &op.old_row)?;
                let nbe = build_index_entry(&u.table, &schema, def, &op.row)?;
                if let (Some(obe), Some(nbe)) = (&obe, &nbe) {
                    if obe.key == nbe.key {
                        continue;
                    }
                }
                if let Some(nbe) = &nbe {
                    if def.unique {
                        let ignore = obe.as_ref().map(|o| o.key.as_slice());
                        self.check_unique(nbe, ignore, &mut idx_seen)?;
                    }
                    idx_sets.push(nbe.clone());
                }
                if let Some(obe) = &obe {
                    idx_dels.push(obe.clone());
                }
            }
            for vc in &vec_cents {
                let def = &schema.indexes[vc.def_index];
                let op_old = build_vector_posting(&schema, def, &vc.cents, &op.old_row)?;
                let op_new = build_vector_posting(&schema, def, &vc.cents, &op.row)?;
                if op_old.key == op_new.key {
                    continue;
                }
                vec_sets.push(op_new);
                vec_dels.push(op_old);
            }
        }
        let mut sk = Sink::new();
        for (oi, op) in ops.iter().enumerate() {
            let old_k = row_key(&u.table, &op.old_pk)?;
            let new_k = row_key(&u.table, &op.new_pk)?;
            if old_k != new_k {
                if self.s_get(&new_k)?.is_some() {
                    return Err(Error::DuplicateKey);
                }
                for (oj, op2) in ops.iter().enumerate() {
                    if oj == oi {
                        continue;
                    }
                    let k2 = row_key(&u.table, &op2.new_pk)?;
                    if new_k == k2 {
                        return Err(Error::DuplicateKey);
                    }
                    let s2 = row_key(&u.table, &op2.old_pk)?;
                    if new_k == s2 {
                        return Err(Error::DuplicateKey);
                    }
                }
                sk.delete(&old_k);
            }
            let vb = encode_row(&op.row)?;
            sk.set(&new_k, &vb);
        }
        for be in &idx_dels {
            sk.delete(&be.key);
        }
        for be in &idx_sets {
            sk.set(&be.key, &be.row_key);
        }
        for vp in &vec_dels {
            sk.delete(&vp.key);
        }
        for vp in &vec_sets {
            sk.set(&vp.key, &vp.row_key);
        }
        sk.apply(self)?;
        Ok(ops.len() as u64)
    }

    fn exec_delete(&mut self, d: &Delete) -> Result<u64> {
        let schema = self.load_schema(&d.table)?;
        if self.txn.is_some() {
            if let Some(t) = self.txn.as_mut() {
                t.note_row_write(d.table.as_bytes())
                    .map_err(translate_txn_err)?;
            }
        }
        let alias = d.alias.clone().unwrap_or_else(|| d.table.clone());
        let mut rows = self.scan_table(&schema, None, None)?;
        let mut sk = Sink::new();
        let vec_cents = self.load_vector_defs(&schema)?;
        let mut n: u64 = 0;
        for row in rows.iter_mut() {
            let scope = &mut *row;
            if alias != d.table {
                rescope_alias(scope, &alias);
            }
            if let Some(w) = &d.where_clause {
                if !crate::eval::eval_where(w, scope)? {
                    continue;
                }
            }
            if schema.pk_index < 0 || schema.pk_index as usize >= scope.bindings.len() {
                return Err(Error::Corruption);
            }
            let pk = scope.bindings[schema.pk_index as usize].val.clone();
            let kk = row_key(&d.table, &pk)?;
            sk.delete(&kk);
            if !schema.indexes.is_empty() {
                if scope.bindings.len() != schema.cols.len() {
                    return Err(Error::Corruption);
                }
                let tmp: Vec<Value> = scope.bindings.iter().map(|b| b.val.clone()).collect();
                for def in &schema.indexes {
                    if def.vector.is_some() {
                        continue;
                    }
                    if let Some(be) = build_index_entry(&d.table, &schema, def, &tmp)? {
                        sk.delete(&be.key);
                    }
                }
                for vc in &vec_cents {
                    let vp = build_vector_posting(
                        &schema,
                        &schema.indexes[vc.def_index],
                        &vc.cents,
                        &tmp,
                    )?;
                    sk.delete(&vp.key);
                }
            }
            n += 1;
        }
        if n > 0 {
            sk.apply(self)?;
        }
        Ok(n)
    }

    // ---- scanning / vector helpers ----

    pub(crate) fn scan_table(
        &mut self,
        schema: &TableSchema,
        use_idx: Option<&crate::select::IndexUse>,
        vuse: Option<&crate::select::VectorUse>,
    ) -> Result<Vec<Scope>> {
        let mut out: Vec<Scope> = Vec::new();
        if let Some(use_idx) = use_idx {
            if use_idx.def_index >= schema.indexes.len() {
                return Err(Error::Corruption);
            }
            let def = &schema.indexes[use_idx.def_index];
            let pfx = index_prefix(&schema.name, def, &use_idx.prefix)?;
            let row_keys = self.s_scan_values(&pfx)?;
            let fetched = self.s_get_many(&row_keys)?;
            for row in fetched {
                let Some(row) = row else {
                    return Err(Error::Corruption);
                };
                out.push(decode_scope(schema, &row)?);
            }
            if out.is_empty() {
                // No rows matched the seek. Run the sequential scan instead so
                // residual WHERE predicates (type errors, divide-by-zero, ...)
                // are still evaluated rather than hidden by an empty index path.
                return self.scan_table(schema, None, None);
            }
            return Ok(out);
        }
        if let Some(vuse) = vuse {
            if vuse.def_index >= schema.indexes.len() {
                return Err(Error::Corruption);
            }
            let def = &schema.indexes[vuse.def_index];
            let Some(vd) = &def.vector else {
                return Err(Error::Corruption);
            };
            let cents = self.load_vector_centroids(schema, def)?;
            let (_, qfloats) = vec_glue::decode_vec(&vuse.query)?;
            let lists = vec_glue::nearest_lists(vd.metric, &cents, &qfloats, vd.nprobe)?;
            // Prefetch all posting hits for the selected lists (plus the NULL
            // posting list) in one multi-prefix iterator, then batch-fetch
            // every referenced row under one DB lock and decode each row once.
            let family = vec_glue::posting_family(&schema.name, &def.name);
            let mut prefixes: Vec<Vec<u8>> = Vec::with_capacity(lists.len() + 1);
            prefixes.push(vec_glue::posting_prefix(&schema.name, &def.name, NULL_LIST));
            for li in lists {
                prefixes.push(vec_glue::posting_prefix(&schema.name, &def.name, li));
            }
            let row_keys = self.s_scan_values_many(&family, &prefixes)?;
            let fetched = self.s_get_many(&row_keys)?;
            for row in fetched {
                let Some(row) = row else {
                    return Err(Error::Corruption);
                };
                out.push(decode_scope(schema, &row)?);
            }
            self.db.note_vector_scan(out.len());
            return Ok(out);
        }
        let pfx = row_prefix(&schema.name);
        let values = self.s_scan_values(&pfx)?;
        for value in &values {
            out.push(decode_scope(schema, value)?);
        }
        Ok(out)
    }

    pub(crate) fn load_vector_centroids(
        &mut self,
        schema: &TableSchema,
        def: &IndexDef,
    ) -> Result<Vec<Vec<f32>>> {
        let Some(vd) = &def.vector else {
            return Err(Error::Corruption);
        };
        let Some(first_col) = def.cols.first() else {
            return Err(Error::Corruption);
        };
        let Some(ci) = schema.col_index(first_col) else {
            return Err(Error::Corruption);
        };
        let dims = schema.cols[ci].vec_dims;
        let ck = vec_glue::centroids_key(&schema.name, &def.name);
        if let Some(t) = self.txn.as_mut() {
            t.note_read_key(&ck).map_err(translate_txn_err)?;
        }
        let Some(raw) = self.s_get(&ck)? else {
            return Err(Error::Corruption);
        };
        vec_glue::decode_centroids(&raw, dims, vd.lists, vd.quant)
    }
}

/// One scanned key/value pair.
#[derive(Debug, Clone)]
pub(crate) struct KvEntry {
    pub(crate) key: Vec<u8>,
    pub(crate) value: Vec<u8>,
}

/// One IVF posting entry.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct VectorPosting {
    pub(crate) key: Vec<u8>,
    pub(crate) row_key: Vec<u8>,
}

struct BuiltVectorIndex {
    image: Vec<u8>,
    postings: Vec<VectorPosting>,
}

struct VecCent {
    def_index: usize,
    cents: Vec<Vec<f32>>,
}

struct UpdateOp {
    old_pk: Value,
    new_pk: Value,
    row: Vec<Value>,
    old_row: Vec<Value>,
}

enum WriteOp {
    Set(Vec<u8>, Vec<u8>),
    Delete(Vec<u8>),
}

/// Buffers writes for the active transaction or a local autocommit batch
/// applied atomically when the statement finishes.
struct Sink {
    ops: Vec<WriteOp>,
}

impl Sink {
    fn new() -> Sink {
        Sink { ops: Vec::new() }
    }

    fn set(&mut self, k: &[u8], v: &[u8]) {
        self.ops.push(WriteOp::Set(k.to_vec(), v.to_vec()));
    }

    fn delete(&mut self, k: &[u8]) {
        self.ops.push(WriteOp::Delete(k.to_vec()));
    }

    fn apply(self, sql: &mut SQL) -> Result<()> {
        if let Some(t) = sql.txn.as_mut() {
            for op in self.ops {
                match op {
                    WriteOp::Set(k, v) => t.set(&k, &v).map_err(translate_txn_err)?,
                    WriteOp::Delete(k) => t.delete(&k).map_err(translate_txn_err)?,
                }
            }
            return Ok(());
        }
        if self.ops.is_empty() {
            return Ok(());
        }
        let mut batch = sql.db.new_batch();
        for op in self.ops {
            match op {
                WriteOp::Set(k, v) => {
                    batch.set(&k, &v);
                }
                WriteOp::Delete(k) => {
                    batch.delete(&k);
                }
            }
        }
        sql.db.apply(&mut batch)?;
        Ok(())
    }
}

fn recovers_txn(stmt: &Stmt) -> bool {
    matches!(
        stmt,
        Stmt::Begin | Stmt::Commit | Stmt::Rollback | Stmt::RollbackTo(_)
    )
}

fn is_control_stmt(stmt: &Stmt) -> bool {
    matches!(
        stmt,
        Stmt::Begin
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
        kv::Error::TxnConflict => Error::WriteConflict,
        other => Error::Kv(other),
    }
}

fn encode_row(row: &[Value]) -> Result<Vec<u8>> {
    let mut vb = Vec::with_capacity(16 + row.len() * 9);
    furnacedb_kv::append_uvarint(&mut vb, row.len() as u64);
    for v in row {
        encode_value(&mut vb, v)?;
    }
    Ok(vb)
}

fn check_storable(ctype: ColType, v: &Value) -> Result<()> {
    match v {
        Value::Null => Ok(()),
        Value::Integer(_) => {
            if ctype != ColType::Integer && ctype != ColType::Real {
                return Err(Error::TypeMismatch);
            }
            Ok(())
        }
        Value::Real(_) => {
            if ctype != ColType::Real {
                return Err(Error::TypeMismatch);
            }
            Ok(())
        }
        Value::Text(_) => {
            // Text is also the literal form for vectors; parsing happens in
            // coerce_for_store.
            if ctype != ColType::Text && ctype != ColType::Vector {
                return Err(Error::TypeMismatch);
            }
            Ok(())
        }
        Value::Blob(_) => {
            if ctype != ColType::Blob {
                return Err(Error::TypeMismatch);
            }
            Ok(())
        }
        Value::Vec(_) => {
            if ctype != ColType::Vector {
                return Err(Error::TypeMismatch);
            }
            Ok(())
        }
    }
}

fn coerce_for_store(cs: &ColSchema, v: &Value) -> Result<Value> {
    check_storable(cs.ctype, v)?;
    if let Value::Real(x) = v {
        if !x.is_finite() {
            return Err(Error::NonFinite);
        }
    }
    if let Value::Integer(i) = v {
        if cs.ctype == ColType::Real {
            return Ok(Value::Real(*i as f64));
        }
    }
    if cs.ctype == ColType::Vector {
        match v {
            Value::Text(bytes) => {
                let s = std::str::from_utf8(bytes).map_err(|_| Error::BadVector)?;
                let enc = vec_glue::parse_text(s, Some(cs.vec_dims))?;
                return Ok(Value::Vec(enc));
            }
            Value::Vec(bytes) => {
                let (dims, _) = vec_glue::decode_vec(bytes)?;
                if dims != cs.vec_dims {
                    return Err(Error::DimensionMismatch);
                }
                return Ok(v.clone());
            }
            _ => {}
        }
    }
    Ok(v.clone())
}

fn build_row_from_values(
    schema: &TableSchema,
    targets: &[usize],
    vals: &[Value],
) -> Result<Vec<Value>> {
    if targets.len() != vals.len() {
        return Err(Error::ColumnCountMismatch);
    }
    let mut row = vec![Value::Null; schema.cols.len()];
    let mut filled = vec![false; schema.cols.len()];
    for (i, &ti) in targets.iter().enumerate() {
        if ti >= schema.cols.len() {
            return Err(Error::Corruption);
        }
        let cs = &schema.cols[ti];
        let cv = coerce_for_store(cs, &vals[i])?;
        if cv.is_null() && cs.not_null {
            return Err(Error::NotNullViolation);
        }
        row[ti] = cv;
        filled[ti] = true;
    }
    for i in 0..schema.cols.len() {
        if filled[i] {
            continue;
        }
        let cs = &schema.cols[i];
        if let Some(def) = &cs.default {
            row[i] = def.clone();
            if row[i].is_null() && cs.not_null {
                return Err(Error::NotNullViolation);
            }
        } else if cs.not_null {
            return Err(Error::NotNullViolation);
        } else {
            row[i] = Value::Null;
        }
        filled[i] = true;
    }
    Ok(row)
}

/// Builds one row's index entry under `def`, or `None` for UNIQUE-skipped
/// NULLs.
pub(crate) fn build_index_entry(
    table: &str,
    schema: &TableSchema,
    def: &IndexDef,
    row: &[Value],
) -> Result<Option<BuiltEntry>> {
    crate::value::build_index_entry(table, schema, def, row)
}

pub(crate) fn decode_scope(schema: &TableSchema, raw: &[u8]) -> Result<Scope> {
    let mut pos = 0usize;
    let n = read_uvarint(raw, &mut pos)?;
    if n != schema.cols.len() as u64 {
        return Err(Error::Corruption);
    }
    let mut bindings = Vec::with_capacity(n as usize);
    for i in 0..n as usize {
        let v = decode_value(raw, &mut pos)?;
        bindings.push(crate::scope::Binding {
            table: schema.name.clone(),
            col: schema.cols[i].name.clone(),
            val: v,
        });
    }
    Ok(Scope { bindings })
}

pub(crate) fn scope_row(scope: &Scope, ncols: usize) -> Result<Vec<Value>> {
    if scope.bindings.len() != ncols {
        return Err(Error::Corruption);
    }
    Ok(scope.bindings.iter().map(|b| b.val.clone()).collect())
}

pub(crate) fn build_vector_posting(
    schema: &TableSchema,
    def: &IndexDef,
    centroids: &[Vec<f32>],
    row: &[Value],
) -> Result<VectorPosting> {
    let Some(vd) = &def.vector else {
        return Err(Error::Corruption);
    };
    let Some(first_col) = def.cols.first() else {
        return Err(Error::Corruption);
    };
    let Some(ci) = schema.col_index(first_col) else {
        return Err(Error::Corruption);
    };
    if schema.pk_index < 0 || schema.pk_index as usize >= row.len() || ci >= row.len() {
        return Err(Error::Corruption);
    }
    let v = &row[ci];
    if !matches!(v, Value::Null | Value::Vec(_)) {
        return Err(Error::Corruption);
    }
    let pk_index = schema.pk_index as usize;
    let mut pkenc = Vec::new();
    encode_ordered(&mut pkenc, &row[pk_index])?;
    let rowkey = row_key(&schema.name, &row[pk_index])?;
    if v.is_null() {
        let key = vec_glue::posting_key(&schema.name, &def.name, NULL_LIST, &pkenc);
        return Ok(VectorPosting {
            key,
            row_key: rowkey,
        });
    }
    let Value::Vec(bytes) = v else {
        return Err(Error::Corruption);
    };
    let (dims, floats) = vec_glue::decode_vec(bytes)?;
    if dims != schema.cols[ci].vec_dims {
        return Err(Error::DimensionMismatch);
    }
    let list = vec_glue::assign(vd.metric, centroids, &floats)?;
    let key = vec_glue::posting_key(&schema.name, &def.name, list, &pkenc);
    Ok(VectorPosting {
        key,
        row_key: rowkey,
    })
}
