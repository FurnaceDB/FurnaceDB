//! Vector IVF plan selection (`ORDER BY distance(...) LIMIT`).

use crate::error::Result;
use crate::eval::{eval_expr, vec_distance_func};
use crate::exec::SQL;
use crate::parse::{Expr, Select};
use crate::scope::Scope;
use crate::value::{TableSchema, Value};
use crate::vec_glue;

pub(crate) struct VectorUse {
    pub(crate) def_index: usize,
    pub(crate) query: Vec<u8>,
}

impl SQL {
    pub(crate) fn plan_vector_use(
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
