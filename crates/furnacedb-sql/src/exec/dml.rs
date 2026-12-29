//! DML statements: INSERT, UPDATE, DELETE and unique-index coordination.

use std::collections::HashSet;

use crate::error::{translate_txn_err, Error, Result};
use crate::eval::eval_expr;
use crate::parse::{Delete, Insert, Update};
use crate::scope::{rescope_alias, Scope};
use crate::value::{build_index_entry, row_key, BuiltEntry, TableSchema, Value};

use super::row::{
    build_row_from_values, build_vector_posting, coerce_for_store, encode_row, Sink, VectorPosting,
};
use super::{map_kv_lock_err, SQL};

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

impl SQL {
    pub(super) fn check_unique(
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
        if let Some(t) = self.session.txn_mut() {
            t.register_unique(pfx).map_err(translate_txn_err)?;
        } else {
            self.db
                .check_unique_pending(pfx, 0)
                .map_err(map_kv_lock_err)?;
        }
        seen.insert(pfx.to_vec());
        Ok(())
    }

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

    pub(super) fn exec_insert(&mut self, ins: &Insert) -> Result<u64> {
        let schema = self.load_schema(&ins.table)?;
        self.begin_table_write(&ins.table)?;
        if self.session.is_active() {
            if let Some(t) = self.session.txn_mut() {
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
        for row in &rows {
            if schema.pk_index < 0 || schema.pk_index as usize >= row.len() {
                return Err(Error::Corruption);
            }
            let kk = row_key(&ins.table, &row[schema.pk_index as usize])?;
            if self.s_get(&kk)?.is_some() {
                return Err(Error::DuplicateKey);
            }
            if pks.iter().any(|p| p == &kk) {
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
        let mut sk = Sink::for_table(&ins.table);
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

    pub(super) fn exec_update(&mut self, u: &Update) -> Result<u64> {
        let schema = self.load_schema(&u.table)?;
        self.begin_table_write(&u.table)?;
        if self.session.is_active() {
            if let Some(t) = self.session.txn_mut() {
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
        let mut sk = Sink::for_table(&u.table);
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

    pub(super) fn exec_delete(&mut self, d: &Delete) -> Result<u64> {
        let schema = self.load_schema(&d.table)?;
        self.begin_table_write(&d.table)?;
        if self.session.is_active() {
            if let Some(t) = self.session.txn_mut() {
                t.note_row_write(d.table.as_bytes())
                    .map_err(translate_txn_err)?;
            }
        }
        let alias = d.alias.clone().unwrap_or_else(|| d.table.clone());
        let mut rows = self.scan_table(&schema, None, None)?;
        let mut sk = Sink::for_table(&d.table);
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
}
