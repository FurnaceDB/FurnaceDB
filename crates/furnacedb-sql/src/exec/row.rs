//! SQL row/value codecs and the write-buffering `Sink` seam.
//!
//! Everything that converts between SQL `Value`/`Scope` and KV bytes lives
//! here, together with `Sink`: inside a transaction writes are buffered into
//! `Txn`; in autocommit mode they collapse into one atomic `kv::Batch`.

use crate::error::{translate_txn_err, Error, Result};
use crate::parse::ColType;
use crate::scope::Scope;
use crate::value::{
    decode_value, encode_ordered, encode_value, read_uvarint, row_key, ColSchema, IndexDef,
    TableSchema, Value,
};
use crate::vec_glue::{self, NULL_LIST};

use super::SQL;

/// One IVF posting entry.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct VectorPosting {
    pub(crate) key: Vec<u8>,
    pub(crate) row_key: Vec<u8>,
}

pub(super) enum WriteOp {
    Set(Vec<u8>, Vec<u8>),
    Delete(Vec<u8>),
}

/// Buffers writes for the active transaction or a local autocommit batch
/// applied atomically when the statement finishes.
pub(super) struct Sink {
    table: Option<String>,
    ops: Vec<WriteOp>,
}

impl Sink {
    pub(super) fn new() -> Sink {
        Sink {
            table: None,
            ops: Vec::new(),
        }
    }

    pub(super) fn for_table(table: &str) -> Sink {
        Sink {
            table: Some(table.to_string()),
            ops: Vec::new(),
        }
    }

    pub(super) fn set(&mut self, k: &[u8], v: &[u8]) {
        self.ops.push(WriteOp::Set(k.to_vec(), v.to_vec()));
    }

    pub(super) fn delete(&mut self, k: &[u8]) {
        self.ops.push(WriteOp::Delete(k.to_vec()));
    }

    pub(super) fn apply(self, sql: &mut SQL) -> Result<()> {
        let Sink { table, ops } = self;
        if let Some(t) = sql.txn_mut() {
            for op in ops {
                match (op, table.as_deref()) {
                    (WriteOp::Set(k, v), Some(tbl)) => t
                        .set_in_table(tbl.as_bytes(), &k, &v)
                        .map_err(translate_txn_err)?,
                    (WriteOp::Set(k, v), None) => t.set(&k, &v).map_err(translate_txn_err)?,
                    (WriteOp::Delete(k), Some(tbl)) => t
                        .delete_in_table(tbl.as_bytes(), &k)
                        .map_err(translate_txn_err)?,
                    (WriteOp::Delete(k), None) => t.delete(&k).map_err(translate_txn_err)?,
                }
            }
            return Ok(());
        }
        if ops.is_empty() {
            return Ok(());
        }
        let mut batch = sql.db.new_batch();
        for op in ops {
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

pub(super) fn encode_row(row: &[Value]) -> Result<Vec<u8>> {
    let mut vb = Vec::with_capacity(16 + row.len() * 9);
    furnacedb_kv::append_uvarint(&mut vb, row.len() as u64);
    for v in row {
        encode_value(&mut vb, v)?;
    }
    Ok(vb)
}

pub(super) fn check_storable(ctype: ColType, v: &Value) -> Result<()> {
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

pub(super) fn coerce_for_store(cs: &ColSchema, v: &Value) -> Result<Value> {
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

pub(super) fn build_row_from_values(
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

pub(super) fn decode_scope(schema: &TableSchema, raw: &[u8]) -> Result<Scope> {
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
