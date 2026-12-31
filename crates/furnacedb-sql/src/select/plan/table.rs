//! Equality-prefix secondary-index planning (existing `IndexUse` behavior).

use std::collections::{HashMap, HashSet};

use crate::error::{Error, Result};
use crate::exec::SQL;
use crate::parse::{BinOp, Expr};
use crate::value::{TableSchema, Value};

use super::predicates::{conjuncts, eval_const, normalize_seek_value};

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
        let mut list: Vec<Expr> = Vec::new();
        conjuncts(where_clause, &mut list);
        let mut eq: HashMap<String, Value> = HashMap::new();
        let mut blocked: HashSet<String> = HashSet::new();
        for c in &list {
            let Expr::Binary {
                op: BinOp::Eq,
                left,
                right,
            } = c
            else {
                continue;
            };
            let sides = [left.as_ref(), right.as_ref()];
            for si in 0..2 {
                let side = sides[si];
                let Expr::Column(cref) = side else {
                    continue;
                };
                if let Some(t) = &cref.table {
                    if t != alias {
                        continue;
                    }
                }
                if blocked.contains(&cref.name) {
                    continue;
                }
                let other = sides[1 - si];
                let Some(v) = eval_const(other) else {
                    continue;
                };
                if v.is_null() {
                    continue;
                }
                match normalize_seek_value(schema, &cref.name, &v) {
                    Some(norm) => {
                        if eq.contains_key(&cref.name) {
                            continue;
                        }
                        eq.insert(cref.name.clone(), norm);
                    }
                    None => {
                        // A non-seekable/type-mismatched predicate forces the
                        // sequential path so its error is not hidden by an empty seek.
                        blocked.insert(cref.name.clone());
                        eq.remove(&cref.name);
                    }
                }
            }
        }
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
