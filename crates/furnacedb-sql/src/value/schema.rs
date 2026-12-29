//! SQL catalog schema types and byte-compatible schema codec.

use furnacedb_kv as kv;

use crate::error::{Error, Result};
use crate::parse::ColType;
use crate::vec_glue::{self, Metric, Quant, MAX_DIMS, MAX_LISTS};

use super::codec::{decode_value, encode_value, read_checked, read_uvarint};
use super::model::Value;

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
