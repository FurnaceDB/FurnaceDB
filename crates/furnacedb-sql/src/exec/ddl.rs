//! DDL statements: CREATE/DROP TABLE, INDEX and VECTOR INDEX, REINDEX.

use std::collections::HashSet;

use crate::colstats::{self, SkipDef};
use crate::error::{Error, Result};
use crate::parse::{
    ColType, CreateIndex, CreateSkipIndex, CreateTable, CreateVectorIndex, DropSkipIndex, Literal,
};
use crate::value::{
    build_index_entry, catalog_key, encode_schema, index_row_prefix, row_prefix,
    value_from_literal, BuiltEntry, ColSchema, IndexDef, TableSchema, Value, VectorDef, INDEX_PFX,
};
use crate::vec_glue::{self, MAX_LISTS};

use super::row::{build_vector_posting, check_storable, scope_row, Sink, VectorPosting};
use super::SQL;

struct BuiltVectorIndex {
    image: Vec<u8>,
    postings: Vec<VectorPosting>,
}

impl SQL {
    pub(super) fn exec_create(&mut self, ct: &CreateTable) -> Result<u64> {
        if ct.name.is_empty() || ct.name.contains('/') {
            return Err(Error::BadTableName);
        }
        if crate::select::is_reserved_view(&ct.name) {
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
        if self.session.is_active() {
            self.lock_ddl_metadata(&ct.name)?;
        }
        let enc = encode_schema(&schema)?;
        let mut sk = Sink::new();
        sk.set(&k, &enc);
        sk.apply(self)?;
        Ok(0)
    }

    pub(super) fn exec_drop(&mut self, name: &str, if_exists: bool) -> Result<u64> {
        let schema = match self.load_schema(name) {
            Ok(s) => s,
            Err(Error::TableNotFound) if if_exists => return Ok(0),
            Err(e) => return Err(e),
        };
        self.lock_ddl_table(name)?;
        self.fence_table_rows(name)?;
        let mut sk = Sink::new();
        let ck = catalog_key(name);
        sk.delete(&ck);
        // Skip-index definitions live in their own keyspace; drop them with
        // the table so no orphan definitions survive a later same-name table.
        let spfx = colstats::skip_table_prefix(name);
        for srow in self.s_scan(&spfx)? {
            sk.delete(&srow.key);
        }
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

    pub(super) fn exec_create_index(&mut self, ci: &CreateIndex) -> Result<u64> {
        if self.find_index_table(&ci.name)?.is_some() {
            if ci.if_not_exists {
                return Ok(0);
            }
            return Err(Error::IndexExists);
        }
        let schema = self.load_schema(&ci.table)?;
        self.lock_ddl_table(&ci.table)?;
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

    pub(super) fn exec_create_vector_index(&mut self, ci: &CreateVectorIndex) -> Result<u64> {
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
        self.lock_ddl_table(&ci.table)?;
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
            let (dims, _) = vec_glue::decode_vec(bytes.as_slice())?;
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

    pub(super) fn exec_reindex(&mut self, name: &str) -> Result<u64> {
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
        self.lock_ddl_table(&tname)?;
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

    pub(super) fn exec_drop_index(&mut self, name: &str, if_exists: bool) -> Result<u64> {
        let Some(tname) = self.find_index_table(name)? else {
            if if_exists {
                return Ok(0);
            }
            return Err(Error::NoSuchIndex);
        };
        let schema = self.load_schema(&tname)?;
        self.lock_ddl_table(&tname)?;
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

    pub(super) fn exec_create_skip_index(&mut self, ci: &CreateSkipIndex) -> Result<u64> {
        if !colstats::valid_ident(&ci.name) {
            return Err(Error::BadIndexName);
        }
        let schema = self.load_schema(&ci.table)?;
        let key = colstats::skip_def_key(&ci.table, &ci.name);
        if self.s_get(&key)?.is_some() {
            if ci.if_not_exists {
                return Ok(0);
            }
            return Err(Error::IndexExists);
        }
        let Some(ti) = schema.col_index(&ci.column) else {
            return Err(Error::NoSuchColumn);
        };
        let col_type = schema.cols[ti].ctype;
        if !colstats::kind_supports(ci.kind, col_type) {
            return Err(Error::TypeMismatch);
        }
        self.lock_ddl_table(&ci.table)?;
        self.fence_table_rows(&ci.table)?;
        if self.s_get(&key)?.is_some() {
            if ci.if_not_exists {
                return Ok(0);
            }
            return Err(Error::IndexExists);
        }
        let def = SkipDef {
            name: ci.name.clone(),
            table: ci.table.clone(),
            column: ci.column.clone(),
            ordinal: u32::try_from(ti).map_err(|_| Error::InternalError)?,
            col_type,
            kind: ci.kind,
        };
        let enc = colstats::encode_skip_def(&def)?;
        let mut sk = Sink::new();
        sk.set(&key, &enc);
        sk.apply(self)?;
        Ok(0)
    }

    pub(super) fn exec_drop_skip_index(&mut self, di: &DropSkipIndex) -> Result<u64> {
        let key = colstats::skip_def_key(&di.table, &di.name);
        if self.s_get(&key)?.is_none() {
            if di.if_exists {
                return Ok(0);
            }
            return Err(Error::NoSuchIndex);
        }
        // Metadata-only change: track the table schema for commit validation,
        // but do not fence row data (existing sidecars/rows are untouched).
        self.load_schema(&di.table)?;
        self.lock_ddl_table(&di.table)?;
        let mut sk = Sink::new();
        sk.delete(&key);
        sk.apply(self)?;
        Ok(0)
    }
}
