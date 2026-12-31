//! Equality-prefix secondary-index planning (existing `IndexUse` behavior).

use crate::error::{Error, Result};
use crate::exec::SQL;
use crate::parse::Expr;
use crate::value::{TableSchema, Value};

use super::predicates::extract_equalities;

pub(crate) struct IndexUse {
    pub(crate) def_index: usize,
    pub(crate) nprefix: usize,
    pub(crate) prefix: Vec<Value>,
}

impl SQL {
    pub(crate) fn plan_table_use(
        &self,
        schema: &TableSchema,
        alias: &str,
        where_clause: Option<&Expr>,
    ) -> Result<Option<IndexUse>> {
        let Some(where_clause) = where_clause else {
            return Ok(None);
        };
        if schema.indexes.is_empty() {
            return Ok(None);
        }
        let (eq, _blocked) = extract_equalities(schema, alias, where_clause);
        let mut best_def: Option<usize> = None;
        let mut best_k = 0usize;
        for (di, def) in schema.indexes.iter().enumerate() {
            // Vector indexes store postings under their own keyspace and have no
            // ordered entries for equality seeks.
            if def.vector.is_some() {
                continue;
            }
            let mut k = 0usize;
            while k < def.cols.len() {
                if !eq.contains_key(&def.cols[k]) {
                    break;
                }
                k += 1;
            }
            if k > best_k {
                best_k = k;
                best_def = Some(di);
            }
        }
        let Some(best_def) = best_def else {
            return Ok(None);
        };
        let def = &schema.indexes[best_def];
        let mut prefix: Vec<Value> = Vec::with_capacity(best_k);
        for i in 0..best_k {
            let v = eq.get(&def.cols[i]).ok_or(Error::Corruption)?;
            prefix.push(v.clone());
        }
        Ok(Some(IndexUse {
            def_index: best_def,
            nprefix: best_k,
            prefix,
        }))
    }
}
