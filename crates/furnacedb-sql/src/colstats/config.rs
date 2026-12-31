//! Skip-index definitions: catalog keyspace codec and factory registration.
//!
//! Definitions live in an independent catalog keyspace (`\x00__sql__/k/`) so
//! `TableSchema` catalog bytes stay untouched for old readers and fixtures.
//! The whole skip-index config is a fail-open layer: unreadable or malformed
//! definitions only lose collection/pruning, never query correctness.

use std::collections::HashMap;
use std::sync::{Arc, RwLock};

use furnacedb_kv as kv;
use kv::{BlockPropertyCollectorInstance, BlockPropertyFactory};

use crate::error::{Error, Result};
use crate::parse::{ColType, SkipIndexKind};

use super::collector::SqlColStatsCollector;

/// Independent catalog keyspace for skip-index definitions.
pub(crate) const SKIP_PFX: &[u8] = b"\x00__sql__/k/";
/// Maximum encoded skip-index definition value size.
const MAX_SKIP_DEF_BYTES: usize = 4096;
const MAX_IDENT_BYTES: usize = 1024;

/// One persisted `CREATE SKIP INDEX` definition.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct SkipDef {
    pub(crate) name: String,
    pub(crate) table: String,
    pub(crate) column: String,
    pub(crate) ordinal: u32,
    pub(crate) col_type: ColType,
    pub(crate) kind: SkipIndexKind,
}

pub(crate) fn kind_tag(kind: SkipIndexKind) -> u8 {
    match kind {
        SkipIndexKind::MinMax => 1,
        SkipIndexKind::BloomFilter => 2,
    }
}

pub(crate) fn kind_from_tag(tag: u8) -> Option<SkipIndexKind> {
    match tag {
        1 => Some(SkipIndexKind::MinMax),
        2 => Some(SkipIndexKind::BloomFilter),
        _ => None,
    }
}

/// Whether `kind` is valid for a column of type `col_type`.
pub(crate) fn kind_supports(kind: SkipIndexKind, col_type: ColType) -> bool {
    match kind {
        SkipIndexKind::MinMax => matches!(col_type, ColType::Integer | ColType::Real),
        SkipIndexKind::BloomFilter => matches!(col_type, ColType::Text | ColType::Blob),
    }
}

/// In-memory snapshot of registered skip-index definitions, grouped by table.
#[derive(Clone, Debug, Default)]
pub(crate) struct SkipConfig {
    pub(crate) by_table: HashMap<String, Vec<SkipDef>>,
}

impl SkipConfig {
    pub(crate) fn insert(&mut self, def: SkipDef) {
        let v = self.by_table.entry(def.table.clone()).or_default();
        if let Some(pos) = v.iter().position(|d| d.name == def.name) {
            v[pos] = def;
        } else {
            v.push(def);
        }
    }

    pub(crate) fn defs_for(&self, table: &str) -> &[SkipDef] {
        self.by_table.get(table).map(Vec::as_slice).unwrap_or(&[])
    }
}

pub(crate) fn skip_table_prefix(table: &str) -> Vec<u8> {
    let mut out = Vec::with_capacity(SKIP_PFX.len() + table.len() + 1);
    out.extend_from_slice(SKIP_PFX);
    out.extend_from_slice(table.as_bytes());
    out.push(b'/');
    out
}

pub(crate) fn skip_def_key(table: &str, name: &str) -> Vec<u8> {
    let mut out = skip_table_prefix(table);
    out.extend_from_slice(name.as_bytes());
    out
}

fn type_tag(t: ColType) -> u8 {
    match t {
        ColType::Integer => 1,
        ColType::Real => 2,
        ColType::Text => 3,
        ColType::Blob => 4,
        ColType::Vector => 5,
    }
}

fn type_from_tag(t: u8) -> Result<ColType> {
    match t {
        1 => Ok(ColType::Integer),
        2 => Ok(ColType::Real),
        3 => Ok(ColType::Text),
        4 => Ok(ColType::Blob),
        5 => Ok(ColType::Vector),
        _ => Err(Error::Corruption),
    }
}

pub(crate) fn valid_ident(s: &str) -> bool {
    !s.is_empty() && s.len() <= MAX_IDENT_BYTES && !s.contains('/')
}

fn valid_column(s: &str) -> bool {
    !s.is_empty() && s.len() <= MAX_IDENT_BYTES
}

/// Encodes a skip-index definition value: version, kind tag, column type tag,
/// ordinal uvarint, column name bytes.
pub(crate) fn encode_skip_def(def: &SkipDef) -> Result<Vec<u8>> {
    if !valid_ident(&def.name)
        || !valid_ident(&def.table)
        || !valid_column(&def.column)
        || !kind_supports(def.kind, def.col_type)
    {
        return Err(Error::Corruption);
    }
    let mut out = Vec::new();
    out.push(1u8); // version
    out.push(kind_tag(def.kind));
    out.push(type_tag(def.col_type));
    kv::append_uvarint(&mut out, u64::from(def.ordinal));
    kv::append_uvarint(&mut out, def.column.len() as u64);
    out.extend_from_slice(def.column.as_bytes());
    if out.len() > MAX_SKIP_DEF_BYTES {
        return Err(Error::Corruption);
    }
    Ok(out)
}

pub(crate) fn decode_skip_def(table: &str, name: &str, buf: &[u8]) -> Result<SkipDef> {
    if buf.len() < 3 || buf.len() > MAX_SKIP_DEF_BYTES || buf[0] != 1 {
        return Err(Error::Corruption);
    }
    let kind = kind_from_tag(buf[1]).ok_or(Error::Corruption)?;
    let col_type = type_from_tag(buf[2])?;
    if !kind_supports(kind, col_type) {
        return Err(Error::Corruption);
    }
    let mut pos = 3usize;
    let (ordinal, used) = kv::decode_uvarint(&buf[pos..]).map_err(|_| Error::Corruption)?;
    pos += used;
    let ordinal = u32::try_from(ordinal).map_err(|_| Error::Corruption)?;
    if pos >= buf.len() {
        return Err(Error::Corruption);
    }
    let (clen, used) = kv::decode_uvarint(&buf[pos..]).map_err(|_| Error::Corruption)?;
    pos += used;
    let clen = usize::try_from(clen).map_err(|_| Error::Corruption)?;
    if clen == 0 || clen > MAX_IDENT_BYTES || buf.len().saturating_sub(pos) != clen {
        return Err(Error::Corruption);
    }
    let column = String::from_utf8(buf[pos..].to_vec()).map_err(|_| Error::Corruption)?;
    if !valid_column(&column) || !valid_ident(table) || !valid_ident(name) {
        return Err(Error::Corruption);
    }
    Ok(SkipDef {
        name: name.to_string(),
        table: table.to_string(),
        column,
        ordinal,
        col_type,
        kind,
    })
}

/// Loads all committed definitions from the independent catalog keyspace.
///
/// Fail-open: iteration or decode errors keep whatever prefix was readable (a
/// missing definition only loses pruning/collection for that index).
pub(crate) fn load_skip_config(db: &kv::DB) -> SkipConfig {
    let mut cfg = SkipConfig::default();
    let Ok(mut it) = db.new_iter(kv::IterOptions {
        prefix: Some(SKIP_PFX.to_vec()),
        ..Default::default()
    }) else {
        return cfg;
    };
    if it.seek_to_first().is_err() {
        return cfg;
    }
    while it.valid() {
        let key = it.key();
        let val = it.value();
        if let Some(rest) = key.strip_prefix(SKIP_PFX) {
            if let Some(slash) = rest.iter().position(|b| *b == b'/') {
                if let (Ok(table), Ok(name)) = (
                    std::str::from_utf8(&rest[..slash]),
                    std::str::from_utf8(&rest[slash + 1..]),
                ) {
                    if let Ok(def) = decode_skip_def(table, name, val) {
                        cfg.insert(def);
                    }
                }
            }
        }
        if it.next().is_err() {
            break;
        }
    }
    cfg
}

/// Registered producer of SQL column-stat collectors.
pub(crate) struct SqlColStatsFactory {
    config: Arc<RwLock<SkipConfig>>,
}

impl SqlColStatsFactory {
    pub(crate) fn new(config: Arc<RwLock<SkipConfig>>) -> SqlColStatsFactory {
        SqlColStatsFactory { config }
    }
}

impl BlockPropertyFactory for SqlColStatsFactory {
    fn name(&self) -> &'static str {
        super::COLSTATS_PROPERTY
    }

    fn new_collector(&self) -> Box<dyn BlockPropertyCollectorInstance> {
        let cfg = match self.config.read() {
            Ok(g) => g.clone(),
            Err(poisoned) => poisoned.into_inner().clone(),
        };
        Box::new(SqlColStatsCollector::new(cfg))
    }
}

/// Best-effort registration/overwrite of the `sql.colstats.v1` factory.
///
/// Registration failures never fail SQL execution; they only disable future
/// collection until the next successful refresh.
pub(crate) fn register_factory(db: &kv::DB, config: &Arc<RwLock<SkipConfig>>) {
    let factory: Arc<dyn BlockPropertyFactory> = Arc::new(SqlColStatsFactory::new(config.clone()));
    let _ = db.register_block_property_factory(factory);
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn skip_def_roundtrip_and_rejects_malformed() {
        let d = SkipDef {
            name: "ix".into(),
            table: "t".into(),
            column: "v".into(),
            ordinal: 2,
            col_type: ColType::Integer,
            kind: SkipIndexKind::MinMax,
        };
        let enc = encode_skip_def(&d).unwrap();
        assert_eq!(decode_skip_def("t", "ix", &enc).unwrap(), d);
        for cut in 0..enc.len() {
            assert!(decode_skip_def("t", "ix", &enc[..cut]).is_err());
        }
        let mut bad = enc.clone();
        bad.push(0);
        assert!(decode_skip_def("t", "ix", &bad).is_err());
        let mut bad_kind = enc.clone();
        bad_kind[1] = 9;
        assert!(decode_skip_def("t", "ix", &bad_kind).is_err());
        let mut bad_type = enc.clone();
        bad_type[2] = 3; // text is not valid for minmax
        assert!(decode_skip_def("t", "ix", &bad_type).is_err());
        assert!(!valid_ident(""));
        assert!(!valid_ident("a/b"));
        assert!(SkipConfig::default().defs_for("t").is_empty());
    }
}
