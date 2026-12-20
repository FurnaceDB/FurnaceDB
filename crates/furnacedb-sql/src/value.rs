//! Runtime SQL values, result sets, catalog schema and byte-compatible codecs.
//!
//! 对应 Go: `sql/sql_value.go`
//! 对应 Zig: `src/sql/sql_value.zig`

use std::fmt;

use furnacedb_kv as kv;

use crate::error::{Error, Result};
use crate::parse::{ColType, Literal};
use crate::vec_glue::{self, Metric, Quant, MAX_DIMS, MAX_LISTS};

/// A runtime SQL value: NULL, i64, f64, text, blob or canonical vector bytes
/// (dims u16 LE ++ f32 LE, validated at construction).
///
/// 对应 Go: `Value`（Go 用 Kind + 并列字段；Rust 用枚举）。
#[derive(Debug, Clone, PartialEq)]
pub enum Value {
    /// SQL NULL / unknown.
    Null,
    /// Signed 64-bit integer.
    Integer(i64),
    /// IEEE-754 double-precision real.
    Real(f64),
    /// Text payload (raw UTF-8 bytes from SQL literals).
    Text(Vec<u8>),
    /// Binary blob payload.
    Blob(Vec<u8>),
    /// Canonical vector bytes (`dims u16 LE ++ f32 LE`).
    Vec(Vec<u8>),
}

impl Value {
    /// Reports whether this is SQL NULL.
    pub fn is_null(&self) -> bool {
        matches!(self, Value::Null)
    }

    /// Exact value equality: same kind and payload (vectors compared bitwise
    /// as canonical finite-only bytes).
    ///
    /// 对应 Go: `Value.Eql`.
    pub fn eql(&self, other: &Value) -> bool {
        self == other
    }

    /// Appends the canonical hashing encoding (tag + fixed payload form) of
    /// this value to `dst`.
    ///
    /// 对应 Go: `Value.Hash`.
    pub fn hash_into(&self, dst: &mut Vec<u8>) {
        match self {
            Value::Null => dst.push(0),
            Value::Integer(x) => {
                dst.push(1);
                dst.extend_from_slice(&(*x as u64).to_be_bytes());
            }
            Value::Real(x) => {
                dst.push(2);
                dst.extend_from_slice(&x.to_bits().to_be_bytes());
            }
            Value::Text(bytes) => {
                dst.push(3);
                kv::append_uvarint(dst, bytes.len() as u64);
                dst.extend_from_slice(bytes);
            }
            Value::Blob(bytes) => {
                dst.push(4);
                kv::append_uvarint(dst, bytes.len() as u64);
                dst.extend_from_slice(bytes);
            }
            Value::Vec(bytes) => {
                dst.push(5);
                kv::append_uvarint(dst, bytes.len() as u64);
                dst.extend_from_slice(bytes);
            }
        }
    }

    /// Human-readable rendering used by helpers/CLI (NULL, decimal numbers,
    /// text, uppercase hex blob, or rendered vector).
    pub fn render(&self) -> Result<String> {
        match self {
            Value::Null => Ok("NULL".to_string()),
            Value::Integer(x) => Ok(x.to_string()),
            Value::Real(x) => Ok(format!("{x}")),
            Value::Text(bytes) => Ok(String::from_utf8_lossy(bytes).into_owned()),
            Value::Blob(bytes) => {
                let mut s = String::with_capacity(bytes.len() * 2);
                const HEX: &[u8; 16] = b"0123456789ABCDEF";
                for &b in bytes {
                    s.push(HEX[(b >> 4) as usize] as char);
                    s.push(HEX[(b & 0xF) as usize] as char);
                }
                Ok(s)
            }
            Value::Vec(bytes) => render_vec(bytes),
        }
    }
}

/// Deferred display type for a result column.
///
/// 对应 Go: `OutType`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum OutType {
    /// All non-NULL values in the column are integers.
    Integer,
    /// All non-NULL values in the column are reals.
    Real,
    /// All non-NULL values in the column are text.
    Text,
    /// All non-NULL values in the column are blobs.
    Blob,
    /// All non-NULL values in the column are vectors.
    Vec,
    /// Column contains only NULL values (or has no rows).
    Null,
    /// Column contains values of more than one non-NULL type.
    Mixed,
}

/// One column header of a query result.
///
/// 对应 Go: `Column`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Column {
    /// Output column name (alias, column name, or `?column?`).
    pub name: String,
    /// Inferred display type across the result rows.
    pub otype: OutType,
}

/// An owned query result.
///
/// 对应 Go: `ResultSet`.
#[derive(Debug, Clone, PartialEq)]
pub struct ResultSet {
    /// Column headers in projection order.
    pub cols: Vec<Column>,
    /// Result rows; each row has exactly `cols.len()` values.
    pub rows: Vec<Vec<Value>>,
}

/// Renders canonical vector bytes as `[f, f]` text (matching `parse_text`,
/// so CLI/test output round-trips back into queries).
///
/// 对应 Go: `RenderVec`。Go 返回 `[]byte`；Rust 返回 `String`。
pub fn render_vec(vec_bytes: &[u8]) -> Result<String> {
    let (dims, floats) = vec_glue::decode_vec(vec_bytes)?;
    let mut out = String::with_capacity(2 + dims as usize * 10);
    out.push('[');
    for (i, f) in floats.iter().enumerate().take(dims as usize) {
        if i > 0 {
            out.push_str(", ");
        }
        // Rust Display for f32 is the shortest round-tripping fixed decimal,
        // matching Go `strconv.AppendFloat(..., 'f', -1, 32)`.
        out.push_str(&format!("{f}"));
    }
    out.push(']');
    Ok(out)
}

/// Catalog, row-data and index keyspace prefixes.
///
/// 对应 Go: `CatalogPfx`, `DataPfx`, `IndexPfx`.
pub const CATALOG_PFX: &[u8] = b"\x00__sql__/c/";
/// Row data keyspace prefix (`d/<table>/<pk>`).
pub const DATA_PFX: &[u8] = b"\x00__sql__/d/";
/// Secondary index keyspace prefix (`x/<table>/<index>/...`).
pub const INDEX_PFX: &[u8] = b"\x00__sql__/x/";

/// In-memory schema of one table, secondary indexes included.
///
/// 对应 Go: `TableSchema`.
#[derive(Debug, Clone, PartialEq)]
pub struct TableSchema {
    pub name: String,
    pub cols: Vec<ColSchema>,
    pub pk_index: i32,
    pub indexes: Vec<IndexDef>,
}

impl TableSchema {
    /// Returns the index of the named column, if present.
    ///
    /// 对应 Go: `TableSchema.ColIndex`.
    pub fn col_index(&self, name: &str) -> Option<usize> {
        self.cols.iter().position(|c| c.name == name)
    }
}

/// Declared schema of one column.
///
/// 对应 Go: `ColSchema`.
#[derive(Debug, Clone, PartialEq)]
pub struct ColSchema {
    pub name: String,
    pub ctype: ColType,
    /// `> 0` iff `ctype == ColType::Vector`.
    pub vec_dims: u16,
    pub not_null: bool,
    pub pk: bool,
    pub default: Option<Value>,
}

/// IVF option set attached to a vector index.
///
/// 对应 Go: `VectorDef`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct VectorDef {
    pub lists: u32,
    pub nprobe: u32,
    pub metric: Metric,
    pub quant: Quant,
}

impl VectorDef {
    /// Returns the metric tag byte for the catalog image.
    pub fn metric_tag(&self) -> u8 {
        vec_glue::metric_tag(self.metric)
    }

    /// Maps a catalog metric tag to a metric.
    pub fn metric_from_tag(tag: u8) -> Result<Metric> {
        vec_glue::metric_from_tag(tag)
    }

    /// Returns the quantization tag byte for the catalog image.
    pub fn quant_tag(&self) -> u8 {
        vec_glue::quant_tag(self.quant)
    }

    /// Maps a catalog quantization tag to a quantizer.
    pub fn quant_from_tag(tag: u8) -> Result<Quant> {
        vec_glue::quant_from_tag(tag)
    }
}

/// One secondary index definition. `vector` is `Some` iff this is a vector
/// (IVF) index; vector indexes are never unique.
///
/// 对应 Go: `IndexDef`.
#[derive(Debug, Clone, PartialEq)]
pub struct IndexDef {
    pub name: String,
    pub cols: Vec<String>,
    pub unique: bool,
    pub vector: Option<VectorDef>,
}

impl IndexDef {
    /// Returns the position of `col` in this index's column list.
    ///
    /// 对应 Go: `IndexDef.ColIndex`.
    pub fn col_index(&self, col: &str) -> Option<usize> {
        self.cols.iter().position(|c| c == col)
    }
}

// ---- value codec (tag + payload) ----

/// On-disk type tags for a tagged [`Value`] encoding.
pub const TAG_NULL: u8 = 0;
/// Tagged-value tag for an integer payload (8 bytes LE).
pub const TAG_INTEGER: u8 = 1;
/// Tagged-value tag for a real payload (8 bytes IEEE-754 LE).
pub const TAG_REAL: u8 = 2;
/// Tagged-value tag for a length-prefixed text payload.
pub const TAG_TEXT: u8 = 3;
/// Tagged-value tag for a length-prefixed blob payload.
pub const TAG_BLOB: u8 = 4;
/// Tagged-value tag for a length-prefixed canonical vector payload.
pub const TAG_VEC: u8 = 5;

/// Appends the tagged value encoding of `v` to `dst`.
///
/// 对应 Go: `EncodeValue`.
pub fn encode_value(dst: &mut Vec<u8>, v: &Value) -> Result<()> {
    match v {
        Value::Null => dst.push(TAG_NULL),
        Value::Integer(x) => {
            dst.push(TAG_INTEGER);
            dst.extend_from_slice(&x.to_le_bytes());
        }
        Value::Real(x) => {
            dst.push(TAG_REAL);
            dst.extend_from_slice(&x.to_bits().to_le_bytes());
        }
        Value::Text(bytes) => {
            dst.push(TAG_TEXT);
            kv::append_uvarint(dst, bytes.len() as u64);
            dst.extend_from_slice(bytes);
        }
        Value::Blob(bytes) => {
            dst.push(TAG_BLOB);
            kv::append_uvarint(dst, bytes.len() as u64);
            dst.extend_from_slice(bytes);
        }
        Value::Vec(bytes) => {
            dst.push(TAG_VEC);
            kv::append_uvarint(dst, bytes.len() as u64);
            dst.extend_from_slice(bytes);
        }
    }
    Ok(())
}

/// Decodes one tagged value at `*pos`, advancing `*pos`. Any malformed input
/// returns [`Error::Corruption`].
///
/// 对应 Go: `DecodeValue`.
pub fn decode_value(buf: &[u8], pos: &mut usize) -> Result<Value> {
    if *pos >= buf.len() {
        return Err(Error::Corruption);
    }
    let tag = buf[*pos];
    *pos += 1;
    match tag {
        TAG_NULL => Ok(Value::Null),
        TAG_INTEGER => {
            if *pos + 8 > buf.len() {
                return Err(Error::Corruption);
            }
            let mut b = [0u8; 8];
            b.copy_from_slice(&buf[*pos..*pos + 8]);
            *pos += 8;
            Ok(Value::Integer(i64::from_le_bytes(b)))
        }
        TAG_REAL => {
            if *pos + 8 > buf.len() {
                return Err(Error::Corruption);
            }
            let mut b = [0u8; 8];
            b.copy_from_slice(&buf[*pos..*pos + 8]);
            *pos += 8;
            Ok(Value::Real(f64::from_bits(u64::from_le_bytes(b))))
        }
        TAG_TEXT | TAG_BLOB => {
            let ln = read_uvarint(buf, pos)?;
            let s = read_checked(buf, pos, ln)?;
            if tag == TAG_TEXT {
                Ok(Value::Text(s.to_vec()))
            } else {
                Ok(Value::Blob(s.to_vec()))
            }
        }
        TAG_VEC => {
            // Vector bytes are re-validated (dims + length): a hostile or
            // torn row must fail here, never produce a malformed vec.
            let ln = read_uvarint(buf, pos)?;
            let s = read_checked(buf, pos, ln)?;
            vec_glue::decode_vec(s).map_err(|_| Error::Corruption)?;
            Ok(Value::Vec(s.to_vec()))
        }
        _ => Err(Error::Corruption),
    }
}

// ---- primary-key order-preserving encoding ----

/// Appends the order-preserving encoding of `v` to `dst`. Shared by primary
/// keys and secondary-index columns.
///
/// 对应 Go: `EncodeOrdered`（含 REAL `-0.0` 规范化为 `+0.0` 修复）。
pub fn encode_ordered(dst: &mut Vec<u8>, v: &Value) -> Result<()> {
    match v {
        Value::Integer(x) => {
            let u = (*x as u64) ^ (1u64 << 63);
            dst.extend_from_slice(&u.to_be_bytes());
        }
        Value::Real(x) => {
            let mut x = *x;
            if x.is_nan() || x.is_infinite() {
                return Err(Error::NonFinite);
            }
            if x == 0.0 {
                x = 0.0; // canonicalize -0.0 to +0.0 (SQL numeric equality)
            }
            let mut u = x.to_bits();
            if u >> 63 == 1 {
                u = !u;
            } else {
                u ^= 1u64 << 63;
            }
            dst.extend_from_slice(&u.to_be_bytes());
        }
        Value::Text(bytes) => {
            kv::append_uvarint(dst, bytes.len() as u64);
            dst.extend_from_slice(bytes);
        }
        Value::Blob(bytes) => {
            kv::append_uvarint(dst, bytes.len() as u64);
            dst.extend_from_slice(bytes);
        }
        Value::Vec(_) => {
            // Vectors are never order-encoded (no vector PKs, no vector plain
            // indexes): reaching here is an internal invariant violation.
            return Err(Error::TypeMismatch);
        }
        Value::Null => return Err(Error::NullPk),
    }
    Ok(())
}

/// Appends a primary-key value so byte order equals value order.
///
/// 对应 Go: `EncodePk`.
pub fn encode_pk(dst: &mut Vec<u8>, v: &Value) -> Result<()> {
    encode_ordered(dst, v)
}

/// Appends tagged column-value bytes shared by full index keys and prefixes:
/// NULL is tag `0x00` alone (sorts first); non-null is `0x01` followed by the
/// order-preserving body.
///
/// 对应 Go: `EncodeIndexCols`.
pub fn encode_index_cols(dst: &mut Vec<u8>, colvals: &[Value]) -> Result<()> {
    for v in colvals {
        if matches!(v, Value::Null) {
            dst.push(0x00);
        } else {
            dst.push(0x01);
            encode_ordered(dst, v)?;
        }
    }
    Ok(())
}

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

/// Returns the catalog key for a table's schema row.
///
/// 对应 Go: `CatalogKey`.
pub fn catalog_key(table: &str) -> Vec<u8> {
    let mut out = Vec::with_capacity(CATALOG_PFX.len() + table.len());
    out.extend_from_slice(CATALOG_PFX);
    out.extend_from_slice(table.as_bytes());
    out
}

// ---- schema codec ----

fn col_type_tag(ct: ColType) -> Result<u8> {
    match ct {
        ColType::Integer => Ok(1),
        ColType::Real => Ok(2),
        ColType::Text => Ok(3),
        ColType::Blob => Ok(4),
        ColType::Vector => Ok(5),
    }
}

fn col_type_from_tag(tag: u8) -> Result<ColType> {
    match tag {
        1 => Ok(ColType::Integer),
        2 => Ok(ColType::Real),
        3 => Ok(ColType::Text),
        4 => Ok(ColType::Blob),
        5 => Ok(ColType::Vector),
        _ => Err(Error::Corruption),
    }
}

/// Encodes a table schema (columns, defaults, indexes and the optional
/// trailing vector-index section) into catalog bytes.
///
/// 对应 Go: `EncodeSchema`（字节兼容 Zig/Go）。
pub fn encode_schema(s: &TableSchema) -> Result<Vec<u8>> {
    let mut out = Vec::with_capacity(64);
    kv::append_uvarint(&mut out, s.cols.len() as u64);
    for c in &s.cols {
        kv::append_uvarint(&mut out, c.name.len() as u64);
        out.extend_from_slice(c.name.as_bytes());
        out.push(col_type_tag(c.ctype)?);
        if c.ctype == ColType::Vector {
            kv::append_uvarint(&mut out, c.vec_dims as u64);
        }
        let mut flags = 0u8;
        if c.not_null {
            flags |= 1;
        }
        if c.pk {
            flags |= 2;
        }
        out.push(flags);
        if let Some(def) = &c.default {
            out.push(1);
            encode_value(&mut out, def)?;
        } else {
            out.push(0);
        }
    }
    // Trailing index section (absent in pre-index databases, which decode
    // as zero indexes below - backward compatible by construction).
    kv::append_uvarint(&mut out, s.indexes.len() as u64);
    for ix in &s.indexes {
        kv::append_uvarint(&mut out, ix.name.len() as u64);
        out.extend_from_slice(ix.name.as_bytes());
        out.push(if ix.unique { 1 } else { 0 });
        kv::append_uvarint(&mut out, ix.cols.len() as u64);
        for c in &ix.cols {
            kv::append_uvarint(&mut out, c.len() as u64);
            out.extend_from_slice(c.as_bytes());
        }
    }
    // Trailing vector section, written only when at least one vector index
    // exists (otherwise new rows stay byte-identical to old ones).
    let nvec = s.indexes.iter().filter(|ix| ix.vector.is_some()).count();
    if nvec > 0 {
        kv::append_uvarint(&mut out, nvec as u64);
        for ix in &s.indexes {
            let Some(vd) = &ix.vector else { continue };
            kv::append_uvarint(&mut out, ix.name.len() as u64);
            out.extend_from_slice(ix.name.as_bytes());
            kv::append_uvarint(&mut out, vd.lists as u64);
            kv::append_uvarint(&mut out, vd.nprobe as u64);
            out.push(vd.metric_tag());
            // Quant tag is mandatory (a trailing-optional byte would be
            // ambiguous with the next entry's uvarint).
            out.push(vd.quant_tag());
        }
    }
    Ok(out)
}

/// Decodes catalog bytes into a [`TableSchema`] for `table`. All malformed,
/// truncated or hostile inputs return [`Error::Corruption`].
///
/// 对应 Go: `DecodeSchema`。
pub fn decode_schema(table: &str, buf: &[u8]) -> Result<TableSchema> {
    let mut pos = 0usize;
    let n = read_uvarint(buf, &mut pos)?;
    let mut cols: Vec<ColSchema> = Vec::with_capacity(4);
    let mut has_pk = false;
    let mut pk_index = 0i32;
    for _ in 0..n {
        let nl = read_uvarint(buf, &mut pos)?;
        let nm = read_checked(buf, &mut pos, nl)?;
        if pos + 3 > buf.len() {
            return Err(Error::Corruption);
        }
        let ct = buf[pos];
        pos += 1;
        let ctype = col_type_from_tag(ct)?;
        // Dims ride immediately behind the tag (old rows, tags 1-4, have no
        // dims field).
        let mut vec_dims = 0u16;
        if ctype == ColType::Vector {
            let dl = read_uvarint(buf, &mut pos)?;
            if dl == 0 || dl > MAX_DIMS as u64 {
                return Err(Error::Corruption);
            }
            vec_dims = dl as u16;
        }
        if pos + 2 > buf.len() {
            return Err(Error::Corruption);
        }
        let flags = buf[pos];
        pos += 1;
        let has_def = buf[pos];
        pos += 1;
        let def = if has_def == 1 {
            Some(decode_value(buf, &mut pos)?)
        } else if has_def != 0 {
            return Err(Error::Corruption);
        } else {
            None
        };
        let pk = flags & 2 != 0;
        if pk {
            if has_pk {
                return Err(Error::Corruption);
            }
            has_pk = true;
            pk_index = cols.len() as i32;
        }
        let name = String::from_utf8(nm.to_vec()).map_err(|_| Error::Corruption)?;
        cols.push(ColSchema {
            name,
            ctype,
            vec_dims,
            not_null: flags & 1 != 0,
            pk,
            default: def,
        });
    }
    // Optional trailing index section (missing = zero indexes).
    let mut indexes: Vec<IndexDef> = Vec::new();
    if pos != buf.len() {
        let ni = read_uvarint(buf, &mut pos)?;
        for _ in 0..ni {
            let nl = read_uvarint(buf, &mut pos)?;
            let nm = read_checked(buf, &mut pos, nl)?;
            if pos + 1 > buf.len() {
                return Err(Error::Corruption);
            }
            if buf[pos] != 0 && buf[pos] != 1 {
                return Err(Error::Corruption);
            }
            let unique = buf[pos] == 1;
            pos += 1;
            let nc = read_uvarint(buf, &mut pos)?;
            if nc == 0 || nc > 32 {
                return Err(Error::Corruption);
            }
            let mut icols: Vec<String> = Vec::with_capacity(nc as usize);
            for _ in 0..nc {
                let cl = read_uvarint(buf, &mut pos)?;
                let cn = read_checked(buf, &mut pos, cl)?;
                if cn.is_empty() {
                    return Err(Error::Corruption);
                }
                icols.push(String::from_utf8(cn.to_vec()).map_err(|_| Error::Corruption)?);
            }
            // Duplicate columns inside one hostile index: reject.
            for a in 0..icols.len() {
                for b in (a + 1)..icols.len() {
                    if icols[a] == icols[b] {
                        return Err(Error::Corruption);
                    }
                }
            }
            indexes.push(IndexDef {
                name: String::from_utf8(nm.to_vec()).map_err(|_| Error::Corruption)?,
                cols: icols,
                unique,
                vector: None,
            });
        }
        // Optional trailing vector section (missing = no vector indexes).
        if pos != buf.len() {
            let nv = read_uvarint(buf, &mut pos)?;
            if nv > ni {
                return Err(Error::Corruption);
            }
            for _ in 0..nv {
                let vnl = read_uvarint(buf, &mut pos)?;
                let vnm = read_checked(buf, &mut pos, vnl)?;
                let vl = read_uvarint(buf, &mut pos)?;
                let vn = read_uvarint(buf, &mut pos)?;
                if pos + 1 > buf.len() {
                    return Err(Error::Corruption);
                }
                let metric = VectorDef::metric_from_tag(buf[pos])?;
                pos += 1;
                // Quant tag is mandatory (see encode_schema).
                if pos + 1 > buf.len() {
                    return Err(Error::Corruption);
                }
                let quant = VectorDef::quant_from_tag(buf[pos])?;
                pos += 1;
                if vl == 0 || vl > MAX_LISTS as u64 {
                    return Err(Error::Corruption);
                }
                if vn == 0 || vn > vl {
                    return Err(Error::Corruption);
                }
                let vname = String::from_utf8(vnm.to_vec()).map_err(|_| Error::Corruption)?;
                // Exactly one match by name (unknown/duplicate = corruption).
                let mut matched = false;
                for ix in indexes.iter_mut() {
                    if ix.name != vname {
                        continue;
                    }
                    if matched || ix.vector.is_some() || ix.unique {
                        return Err(Error::Corruption);
                    }
                    ix.vector = Some(VectorDef {
                        lists: vl as u32,
                        nprobe: vn as u32,
                        metric,
                        quant,
                    });
                    matched = true;
                }
                if !matched {
                    return Err(Error::Corruption);
                }
            }
        }
        if pos != buf.len() {
            return Err(Error::Corruption);
        }
    }
    // Duplicate index names in hostile data: reject.
    for i in 0..indexes.len() {
        for j in (i + 1)..indexes.len() {
            if indexes[i].name == indexes[j].name {
                return Err(Error::Corruption);
            }
        }
    }
    if !has_pk {
        return Err(Error::Corruption);
    }
    Ok(TableSchema {
        name: table.to_string(),
        cols,
        pk_index,
        indexes,
    })
}

pub(crate) fn read_uvarint(buf: &[u8], pos: &mut usize) -> Result<u64> {
    if *pos > buf.len() {
        return Err(Error::Corruption);
    }
    let (v, n) = kv::decode_uvarint(&buf[*pos..]).map_err(|_| Error::Corruption)?;
    *pos += n;
    Ok(v)
}

pub(crate) fn read_checked<'a>(buf: &'a [u8], pos: &mut usize, n: u64) -> Result<&'a [u8]> {
    if *pos > buf.len() {
        return Err(Error::Corruption);
    }
    let s = kv::checked_slice(buf, *pos, n).map_err(|_| Error::Corruption)?;
    *pos += s.len();
    Ok(s)
}

/// Renders a runtime value as a SQL literal (used by `sql_catalog`).
///
/// 对应 Go: `renderLiteral`.
pub(crate) fn render_literal(v: &Value) -> Result<String> {
    match v {
        Value::Null => Ok("NULL".to_string()),
        Value::Integer(x) => Ok(x.to_string()),
        Value::Real(x) => Ok(format!("{x}")),
        Value::Text(bytes) => {
            let mut out = Vec::with_capacity(bytes.len() + 2);
            out.push(b'\'');
            for &c in bytes {
                if c == b'\'' {
                    out.push(b'\'');
                }
                out.push(c);
            }
            out.push(b'\'');
            Ok(String::from_utf8_lossy(&out).into_owned())
        }
        Value::Blob(bytes) => {
            const HEX: &[u8; 16] = b"0123456789ABCDEF";
            let mut s = String::from("X'");
            for &c in bytes {
                s.push(HEX[(c >> 4) as usize] as char);
                s.push(HEX[(c & 0xF) as usize] as char);
            }
            s.push('\'');
            Ok(s)
        }
        Value::Vec(bytes) => {
            let rendered = render_vec(bytes)?;
            Ok(format!("'{rendered}'"))
        }
    }
}

/// Converts an AST literal to a runtime value.
///
/// 对应 Go: `ValueFromLiteral`.
pub fn value_from_literal(lit: &Literal) -> Value {
    match lit {
        Literal::Null => Value::Null,
        Literal::Integer(x) => Value::Integer(*x),
        Literal::Real(x) => Value::Real(*x),
        Literal::Text(s) => Value::Text(s.as_bytes().to_vec()),
        Literal::Blob(b) => Value::Blob(b.clone()),
    }
}

impl fmt::Display for Value {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.render() {
            Ok(s) => f.write_str(&s),
            Err(e) => write!(f, "<{e}>"),
        }
    }
}

impl fmt::Display for OutType {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            OutType::Integer => "integer",
            OutType::Real => "real",
            OutType::Text => "text",
            OutType::Blob => "blob",
            OutType::Vec => "vec",
            OutType::Null => "null",
            OutType::Mixed => "mixed",
        })
    }
}
