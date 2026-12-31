//! Streaming row source for simple single-table SELECT queries.
//!
//! `TableRowStream` lazily decodes table rows from a primary-key point/range,
//! secondary-index range, or sequential scan plan. It exists so `LIMIT` can
//! stop pulling rows instead of materializing the entire table first. Each
//! source owns its KV iterator / snapshot pin and registers the same
//! conservative read-prefix dependency as the legacy materialized scan.

use furnacedb_kv::BlockFilterFn;

use crate::error::{Error, Result};
use crate::scope::Scope;
use crate::select::{ScanAccess, TableScanPlan};
use crate::value::{index_prefix, row_prefix, TableSchema};

use super::row::decode_scope;
use super::{KvScanIter, SQL};

pub(crate) struct TableRowStream {
    schema: TableSchema,
    alias: String,
    kind: StreamKind,
}

enum StreamKind {
    Points {
        keys: Vec<Vec<u8>>,
        pos: usize,
    },
    Ranges {
        ranges: Vec<RangeSpec>,
        next_range: usize,
        current: Option<Box<KvScanIter>>,
        read_prefix: Vec<u8>,
        prefix: Option<Vec<u8>>,
        index_rows: bool,
        block_filter: Option<BlockFilterFn>,
    },
}

struct RangeSpec {
    lower: Option<Vec<u8>>,
    upper: Option<Vec<u8>>,
}

impl SQL {
    /// Opens a lazy row stream for `plan` (or a full table scan when `None`).
    pub(crate) fn open_row_stream(
        &mut self,
        schema: &TableSchema,
        alias: &str,
        plan: Option<&TableScanPlan>,
        block_filter: Option<BlockFilterFn>,
    ) -> Result<TableRowStream> {
        let read_prefix = row_prefix(&schema.name);
        if block_filter.is_some() {
            self.set_active_verifier(schema, alias);
        }
        let kind = match plan.map(|p| &p.access) {
            None => {
                self.note_read_prefix(&read_prefix)?;
                StreamKind::Ranges {
                    ranges: vec![RangeSpec {
                        lower: None,
                        upper: None,
                    }],
                    next_range: 0,
                    current: None,
                    read_prefix,
                    prefix: Some(row_prefix(&schema.name)),
                    index_rows: false,
                    block_filter: block_filter.clone(),
                }
            }
            Some(ScanAccess::PkPoints(keys)) => {
                self.note_read_prefix(&read_prefix)?;
                StreamKind::Points {
                    keys: keys.clone(),
                    pos: 0,
                }
            }
            Some(ScanAccess::PkRanges(ranges)) => {
                self.note_read_prefix(&read_prefix)?;
                StreamKind::Ranges {
                    ranges: ranges
                        .iter()
                        .map(|r| RangeSpec {
                            lower: r.lower.clone(),
                            upper: r.upper.clone(),
                        })
                        .collect(),
                    next_range: 0,
                    current: None,
                    read_prefix,
                    prefix: None,
                    index_rows: false,
                    block_filter: block_filter.clone(),
                }
            }
            Some(ScanAccess::IndexRanges {
                def_index,
                equality_prefix,
                bounds,
            }) => {
                let def = schema.indexes.get(*def_index).ok_or(Error::Corruption)?;
                if def.vector.is_some() {
                    return Err(Error::Corruption);
                }
                let read_prefix = index_prefix(&schema.name, def, equality_prefix)?;
                self.note_read_prefix(&read_prefix)?;
                StreamKind::Ranges {
                    ranges: bounds
                        .iter()
                        .map(|r| RangeSpec {
                            lower: r.lower.clone(),
                            upper: r.upper.clone(),
                        })
                        .collect(),
                    next_range: 0,
                    current: None,
                    read_prefix,
                    prefix: None,
                    index_rows: true,
                    block_filter: None,
                }
            }
        };
        Ok(TableRowStream {
            schema: schema.clone(),
            alias: alias.to_string(),
            kind,
        })
    }
}

impl TableRowStream {
    /// Pulls the next decoded row, retagging bindings to the table alias.
    pub(crate) fn next_row(&mut self, sql: &mut SQL) -> Result<Option<Scope>> {
        let TableRowStream {
            schema,
            alias,
            kind,
        } = self;
        match kind {
            StreamKind::Points { keys, pos } => loop {
                if *pos >= keys.len() {
                    return Ok(None);
                }
                let key = keys[*pos].clone();
                *pos += 1;
                let Some(raw) = sql.s_get(&key)? else {
                    // A missing primary-key row simply does not exist; point
                    // lookups never require the key to be present.
                    continue;
                };
                let mut scope = decode_scope(schema, &raw)?;
                retag(&mut scope, alias);
                return Ok(Some(scope));
            },
            StreamKind::Ranges {
                ranges,
                next_range,
                current,
                read_prefix,
                prefix,
                index_rows,
                block_filter,
            } => loop {
                if current.is_none() {
                    if *next_range >= ranges.len() {
                        return Ok(None);
                    }
                    let spec = &ranges[*next_range];
                    *next_range += 1;
                    let iter = sql.open_scan_iter(
                        spec.lower.as_deref(),
                        spec.upper.as_deref(),
                        prefix.as_deref(),
                        read_prefix,
                        block_filter.clone(),
                    )?;
                    *current = Some(Box::new(iter));
                }
                let iter = current.as_mut().ok_or(Error::InternalError)?;
                match iter.next()? {
                    None => {
                        *current = None;
                    }
                    Some(entry) => {
                        let raw = if *index_rows {
                            match sql.s_get(&entry.value)? {
                                Some(raw) => raw,
                                None => return Err(Error::Corruption),
                            }
                        } else {
                            entry.value
                        };
                        let mut scope = decode_scope(schema, &raw)?;
                        retag(&mut scope, alias);
                        return Ok(Some(scope));
                    }
                }
            },
        }
    }
}

fn retag(scope: &mut Scope, alias: &str) {
    for binding in &mut scope.bindings {
        binding.table = alias.to_string();
    }
}
