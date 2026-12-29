//! Query planning: equality-index prefix selection and vector IVF usage.

use std::collections::{HashMap, HashSet};

use crate::error::{Error, Result};
use crate::eval::{eval_expr, vec_distance_func};
use crate::exec::SQL;
use crate::parse::{BinOp, Expr, Select};
use crate::scope::Scope;
use crate::value::{TableSchema, Value};
use crate::vec_glue::{self};

pub(crate) struct IndexUse {
    pub(crate) def_index: usize,
    pub(crate) nprefix: usize,
    pub(crate) prefix: Vec<Value>,
}

/// Vector IVF query plan chosen from ORDER BY distance() LIMIT.
pub(crate) struct VectorUse {
    pub(crate) def_index: usize,
    pub(crate) query: Vec<u8>,
}

impl SQL {
    pub(super) fn plan_table_use(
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
        let empty = Scope::new();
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
                let Ok(v) = eval_expr(other, &empty) else {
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

    pub(super) fn plan_vector_use(
        &self,
        schema: &TableSchema,
        alias: &str,
        sel: &Select,
    ) -> Result<Option<VectorUse>> {
        if sel.from.len() != 1 {
            return Ok(None);
        }
        if sel.distinct
            || !sel.group_by.is_empty()
            || sel.having.is_some()
            || sel.for_update
            || sel.lock.is_some()
        {
            return Ok(None);
        }
        if sel.order_by.is_empty() {
            return Ok(None);
        }
        let Some(limit) = sel.limit else {
            return Ok(None);
        };
        if limit < 0 {
            return Ok(None);
        }
        let ob = &sel.order_by[0];
        if ob.desc {
            return Ok(None);
        }
        let Expr::Func(f) = &ob.expr else {
            return Ok(None);
        };
        let Some(metric) = vec_distance_func(&f.name) else {
            return Ok(None);
        };
        if f.args.len() != 2 {
            return Ok(None);
        }
        let mut col_name: Option<String> = None;
        for a in &f.args {
            if let Expr::Column(c) = a {
                if let Some(t) = &c.table {
                    if t != alias {
                        return Ok(None);
                    }
                }
                if col_name.is_some() {
                    return Ok(None);
                }
                col_name = Some(c.name.clone());
            }
        }
        let Some(col_name) = col_name else {
            return Ok(None);
        };
        let Some(ci) = schema.col_index(&col_name) else {
            return Ok(None);
        };
        if schema.cols[ci].ctype != crate::parse::ColType::Vector {
            return Ok(None);
        }
        let mut probe: Option<Vec<u8>> = None;
        let empty = Scope::new();
        for a in &f.args {
            if matches!(a, Expr::Column(_)) {
                continue;
            }
            let Ok(cv) = eval_expr(a, &empty) else {
                return Ok(None);
            };
            let Value::Text(bytes) = cv else {
                return Ok(None);
            };
            let Ok(s) = std::str::from_utf8(&bytes) else {
                return Ok(None);
            };
            let dims = schema.cols[ci].vec_dims;
            let Ok(enc) = vec_glue::parse_text(s, Some(dims)) else {
                return Ok(None);
            };
            probe = Some(enc);
        }
        let Some(probe) = probe else {
            return Ok(None);
        };
        for (di, def) in schema.indexes.iter().enumerate() {
            let Some(vd) = &def.vector else {
                continue;
            };
            if vd.metric != metric {
                continue;
            }
            if def.cols.len() != 1 {
                continue;
            }
            let Some(dci) = schema.col_index(&def.cols[0]) else {
                continue;
            };
            if dci != ci {
                continue;
            }
            return Ok(Some(VectorUse {
                def_index: di,
                query: probe,
            }));
        }
        Ok(None)
    }
}

fn conjuncts(e: &Expr, out: &mut Vec<Expr>) {
    if let Expr::Binary {
        op: BinOp::And,
        left,
        right,
    } = e
    {
        conjuncts(left, out);
        conjuncts(right, out);
        return;
    }
    out.push(e.clone());
}

/// Converts an equality constant to the value kind stored in `col`
/// (int<->real numeric equivalence with signed-zero canonicalization) so index
/// seeks cannot miss rows or silently hide strict type errors.
fn normalize_seek_value(schema: &TableSchema, col: &str, v: &Value) -> Option<Value> {
    let ci = schema.col_index(col)?;
    match schema.cols[ci].ctype {
        crate::parse::ColType::Integer => match v {
            Value::Integer(x) => Some(Value::Integer(*x)),
            Value::Real(x) => {
                if !x.is_finite() || x.trunc() != *x {
                    return None;
                }
                const EXACT_LIMIT: f64 = 9007199254740992.0; // 2^53
                if *x <= -EXACT_LIMIT || *x >= EXACT_LIMIT {
                    return None;
                }
                Some(Value::Integer(*x as i64))
            }
            _ => None,
        },
        crate::parse::ColType::Real => match v {
            Value::Real(x) => {
                if !x.is_finite() {
                    return None;
                }
                let mut x = *x;
                if x == 0.0 {
                    x = 0.0; // canonicalize -0.0 to +0.0
                }
                Some(Value::Real(x))
            }
            Value::Integer(x) => Some(Value::Real(*x as f64)),
            _ => None,
        },
        crate::parse::ColType::Text => match v {
            Value::Text(t) => Some(Value::Text(t.clone())),
            _ => None,
        },
        crate::parse::ColType::Blob => match v {
            Value::Blob(b) => Some(Value::Blob(b.clone())),
            _ => None,
        },
        crate::parse::ColType::Vector => None,
    }
}
