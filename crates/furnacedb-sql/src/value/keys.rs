//! Primary-key, secondary-index and catalog keyspace encoding.

use crate::error::{Error, Result};

use super::codec::{encode_index_cols, encode_ordered, encode_pk};
use super::model::Value;
use super::schema::{IndexDef, TableSchema, CATALOG_PFX, DATA_PFX, INDEX_PFX};

/// Builds `x/<table>/<iname>/<tagged col vals>/<pkenc>`.
///
/// 对应 Go: `IndexEntryKey`.
pub fn index_entry_key(
    table: &str,
    def: &IndexDef,
    colvals: &[Value],
    pkenc: &[u8],
) -> Result<Vec<u8>> {
    if colvals.len() != def.cols.len() {
        return Err(Error::Corruption);
    }
    let mut out = Vec::with_capacity(
        INDEX_PFX.len()
            + table.len()
            + 1
            + def.name.len()
            + 1
            + pkenc.len()
            + colvals.len() * 9
            + 1,
    );
    out.extend_from_slice(INDEX_PFX);
    out.extend_from_slice(table.as_bytes());
    out.push(b'/');
    out.extend_from_slice(def.name.as_bytes());
    out.push(b'/');
    encode_index_cols(&mut out, colvals)?;
    out.push(b'/');
    out.extend_from_slice(pkenc);
    Ok(out)
}

/// Builds the seek prefix for leading indexed columns. NULL has no equality
/// matches under three-valued logic, so NULL is rejected.
///
/// 对应 Go: `IndexPrefix`.
pub fn index_prefix(table: &str, def: &IndexDef, colvals: &[Value]) -> Result<Vec<u8>> {
    if colvals.len() > def.cols.len() {
        return Err(Error::Corruption);
    }
    let mut out = Vec::with_capacity(
        INDEX_PFX.len() + table.len() + 1 + def.name.len() + 1 + colvals.len() * 9,
    );
    out.extend_from_slice(INDEX_PFX);
    out.extend_from_slice(table.as_bytes());
    out.push(b'/');
    out.extend_from_slice(def.name.as_bytes());
    out.push(b'/');
    for v in colvals {
        if matches!(v, Value::Null) {
            return Err(Error::NullInPrefix);
        }
        out.push(0x01);
        encode_ordered(&mut out, v)?;
    }
    Ok(out)
}

/// Returns the key prefix covering all index entries of `table`.
///
/// 对应 Go: `IndexRowPrefix`.
pub fn index_row_prefix(table: &str) -> Vec<u8> {
    let mut out = Vec::with_capacity(INDEX_PFX.len() + table.len() + 1);
    out.extend_from_slice(INDEX_PFX);
    out.extend_from_slice(table.as_bytes());
    out.push(b'/');
    out
}

/// Reports whether a row occupies an entry under `def`: always, except
/// UNIQUE rows with any NULL indexed column (Postgres rule).
///
/// 对应 Go: `IndexHasEntry`.
pub fn index_has_entry(def: &IndexDef, colvals: &[Value]) -> bool {
    if !def.unique {
        return true;
    }
    for v in colvals {
        if matches!(v, Value::Null) {
            return false;
        }
    }
    true
}

/// Gathers a row's values for an index's columns (schema order to
/// index-definition order), cloning each value.
///
/// 对应 Go: `IndexColVals`.
pub fn index_col_vals(schema: &TableSchema, def: &IndexDef, row: &[Value]) -> Result<Vec<Value>> {
    let mut out = Vec::with_capacity(def.cols.len());
    for c in &def.cols {
        let Some(ci) = schema.col_index(c) else {
            return Err(Error::Corruption);
        };
        if ci >= row.len() {
            return Err(Error::Corruption);
        }
        out.push(row[ci].clone());
    }
    Ok(out)
}

/// One built index entry: full key, row key (entry value) and the tagged
/// column-encoding prefix length inside the key.
///
/// 对应 Go: `BuiltEntry`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BuiltEntry {
    pub key: Vec<u8>,
    pub row_key: Vec<u8>,
    pub pfx_len: usize,
}

/// Builds one row's entry under a def, or `None` for UNIQUE-skipped NULLs.
/// Deterministic: insert and delete paths share it.
///
/// 对应 Go: `BuildIndexEntry`.
pub fn build_index_entry(
    table: &str,
    schema: &TableSchema,
    def: &IndexDef,
    row: &[Value],
) -> Result<Option<BuiltEntry>> {
    let cvals = index_col_vals(schema, def, row)?;
    if !index_has_entry(def, &cvals) {
        return Ok(None);
    }
    if schema.pk_index < 0 || schema.pk_index as usize >= row.len() {
        return Err(Error::Corruption);
    }
    let rowkey = row_key(table, &row[schema.pk_index as usize])?;
    let pkenc_start = DATA_PFX.len() + table.len() + 1;
    if pkenc_start > rowkey.len() {
        return Err(Error::Corruption);
    }
    let pkenc = &rowkey[pkenc_start..];
    let mut out = Vec::with_capacity(
        INDEX_PFX.len() + table.len() + 1 + def.name.len() + 1 + pkenc.len() + cvals.len() * 9 + 1,
    );
    out.extend_from_slice(INDEX_PFX);
    out.extend_from_slice(table.as_bytes());
    out.push(b'/');
    out.extend_from_slice(def.name.as_bytes());
    out.push(b'/');
    encode_index_cols(&mut out, &cvals)?;
    let pfx_len = out.len();
    out.push(b'/');
    out.extend_from_slice(pkenc);
    Ok(Some(BuiltEntry {
        key: out,
        row_key: rowkey,
        pfx_len,
    }))
}

/// Builds `d/<table>/<pk encoding>`.
///
/// 对应 Go: `RowKey`.
pub fn row_key(table: &str, pk: &Value) -> Result<Vec<u8>> {
    let mut out = Vec::with_capacity(DATA_PFX.len() + table.len() + 1 + 9);
    out.extend_from_slice(DATA_PFX);
    out.extend_from_slice(table.as_bytes());
    out.push(b'/');
    encode_pk(&mut out, pk)?;
    Ok(out)
}

/// Returns the key prefix covering all rows of `table`.
///
/// 对应 Go: `RowPrefix`.
pub fn row_prefix(table: &str) -> Vec<u8> {
    let mut out = Vec::with_capacity(DATA_PFX.len() + table.len() + 1);
    out.extend_from_slice(DATA_PFX);
    out.extend_from_slice(table.as_bytes());
    out.push(b'/');
    out
}

/// Lexicographically next byte string after all keys starting with `prefix`.
///
/// Returns `None` when every byte is `0xFF` (no finite successor): the upper
/// bound is then unbounded for that prefix family. Used for half-open scan
/// bounds and inclusive upper ranges. Kept in SQL rather than importing a
/// private KV helper because both crates need the same pure byte logic.
pub(crate) fn prefix_successor(prefix: &[u8]) -> Option<Vec<u8>> {
    for i in (0..prefix.len()).rev() {
        if prefix[i] != 0xff {
            let mut out = prefix[..=i].to_vec();
            out[i] += 1;
            return Some(out);
        }
    }
    None
}

/// Returns the catalog key for a table's schema row.
///
/// 对应 Go: `CatalogKey`.
pub fn catalog_key(table: &str) -> Vec<u8> {
    let mut out = Vec::with_capacity(CATALOG_PFX.len() + table.len());
    out.extend_from_slice(CATALOG_PFX);
    out.extend_from_slice(table.as_bytes());
    out
}
