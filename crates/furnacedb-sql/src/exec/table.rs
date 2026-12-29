//! Table/catalog access and table-level locking for SQL sessions.
//!
//! This module is the SQL executor's read-only bridge into KV catalog rows,
//! index lookups and table/schema locks. It never builds row writes.

use furnacedb_kv as kv;

use crate::error::{translate_txn_err, Error, Result};
use crate::parse::{kv_lock_wait, LockTable, TableLockMode};
use crate::scope::Scope;
use crate::value::{
    catalog_key, decode_schema, index_prefix, row_prefix, IndexDef, TableSchema, CATALOG_PFX,
};
use crate::vec_glue::{self, NULL_LIST};

use super::row::decode_scope;
use super::SQL;

impl SQL {
    pub(super) fn find_index_table(&mut self, name: &str) -> Result<Option<String>> {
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

    pub(super) fn exec_lock_table(&mut self, lt: &LockTable) -> Result<u64> {
        if !self.session.is_active() {
            return Err(Error::NoTransaction);
        }
        self.load_schema(&lt.table)?;
        let mode = match lt.mode {
            TableLockMode::Share => kv::LockMode::Shared,
            TableLockMode::Exclusive => kv::LockMode::Exclusive,
        };
        let wait = kv_lock_wait(lt.wait);
        let Some(t) = self.session.txn_mut() else {
            return Err(Error::NoTransaction);
        };
        t.lock_table(lt.table.as_bytes(), mode, wait)
            .map_err(translate_txn_err)?;
        Ok(0)
    }

    pub(super) fn lock_ddl_table(&mut self, table: &str) -> Result<()> {
        if !self.session.is_active() {
            return Ok(());
        }
        let Some(t) = self.session.txn_mut() else {
            return Ok(());
        };
        t.lock_metadata(
            table.as_bytes(),
            kv::LockMode::Exclusive,
            kv::LockWait::NoWait,
        )
        .map_err(translate_txn_err)?;
        t.lock_table(
            table.as_bytes(),
            kv::LockMode::Exclusive,
            kv::LockWait::NoWait,
        )
        .map_err(translate_txn_err)?;
        Ok(())
    }

    pub(super) fn lock_ddl_metadata(&mut self, name: &str) -> Result<()> {
        let Some(t) = self.session.txn_mut() else {
            return Ok(());
        };
        t.lock_metadata(
            name.as_bytes(),
            kv::LockMode::Exclusive,
            kv::LockWait::NoWait,
        )
        .map_err(translate_txn_err)?;
        Ok(())
    }

    pub(super) fn begin_table_write(&mut self, table: &str) -> Result<()> {
        let Some(t) = self.session.txn_mut() else {
            return Ok(());
        };
        t.lock_table(
            table.as_bytes(),
            kv::LockMode::IntentionExclusive,
            kv::LockWait::NoWait,
        )
        .map_err(translate_txn_err)?;
        Ok(())
    }

    pub(super) fn fence_table_rows(&mut self, table: &str) -> Result<()> {
        let Some(t) = self.session.txn_mut() else {
            return Ok(());
        };
        let pfx = row_prefix(table);
        t.fence_rows(table.as_bytes(), &pfx)
            .map_err(translate_txn_err)?;
        Ok(())
    }

    pub(crate) fn load_schema(&mut self, table: &str) -> Result<TableSchema> {
        if table == "sql_catalog" || table == "sql_indexes" {
            return Err(Error::TableNotFound);
        }
        let k = catalog_key(table);
        if self.session.is_active() {
            let committed = match self.db.get(&k) {
                Ok(v) => Some(v),
                Err(kv::Error::NotFound) => None,
                Err(e) => return Err(Error::Kv(e)),
            };
            if let Some(t) = self.session.txn_mut() {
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
            let hits = self.s_scan(&pfx)?;
            for hit in &hits {
                let Some(row) = self.s_get(&hit.value)? else {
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
            let null_pfx = vec_glue::posting_prefix(&schema.name, &def.name, NULL_LIST);
            let null_hits = self.s_scan(&null_pfx)?;
            for hit in &null_hits {
                let Some(row) = self.s_get(&hit.value)? else {
                    return Err(Error::Corruption);
                };
                out.push(decode_scope(schema, &row)?);
            }
            for li in lists {
                let pfx = vec_glue::posting_prefix(&schema.name, &def.name, li);
                let hits = self.s_scan(&pfx)?;
                for hit in &hits {
                    let Some(row) = self.s_get(&hit.value)? else {
                        return Err(Error::Corruption);
                    };
                    out.push(decode_scope(schema, &row)?);
                }
            }
            self.db.note_vector_scan(out.len());
            return Ok(out);
        }
        let pfx = row_prefix(&schema.name);
        let kvs = self.s_scan(&pfx)?;
        for entry in &kvs {
            out.push(decode_scope(schema, &entry.value)?);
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
        if let Some(t) = self.session.txn_mut() {
            t.note_read_key(&ck).map_err(translate_txn_err)?;
        }
        let Some(raw) = self.s_get(&ck)? else {
            return Err(Error::Corruption);
        };
        vec_glue::decode_centroids(&raw, dims, vd.lists, vd.quant)
    }
}
