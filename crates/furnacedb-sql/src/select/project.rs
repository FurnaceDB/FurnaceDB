//! SELECT projection, aliases, ORDER BY, DISTINCT and LIMIT handling.
//!
//! Metadata planning (`build_projection_plan`), per-row projection
//! (`eval_project_vals`) and final `ResultSet` materialization are shared with
//! the pull pipeline so legacy and pipelined execution agree exactly on names,
//! alias substitution, ordering keys and column type inference.

use std::cmp::Ordering;
use std::collections::HashSet;

use crate::error::{Error, Result};
use crate::eval::{compare_values, eval_expr};
use crate::exec::SQL;
use crate::parse::{AggExpr, ColumnRef, Expr, FuncCall, Literal, Select, SelectItem};
use crate::scope::{resolve_col, Scope};
use crate::value::{Column, OutType, ResultSet, Value};

use super::aggregate::{aggregate, expr_eql, expr_has_agg};
use super::model::{AliasDef, BoundTable, ExpItem, FromCol, OrderKey, WorkOut, WorkRow};
use super::CATALOG_VIEW_COLS;

/// Metadata for one SELECT projection, independent of the input row source.
pub(crate) struct ProjectionPlan {
    pub(crate) exp: Vec<ExpItem>,
    pub(crate) names: Vec<String>,
    pub(crate) gkeys: Vec<Expr>,
    pub(crate) having: Option<Expr>,
    pub(crate) ob_exprs: Vec<Expr>,
    pub(crate) ob_descs: Vec<bool>,
    pub(crate) need_agg: bool,
}

/// Builds projection names, alias substitutions and ORDER/GROUP metadata.
///
/// `sample` preserves the legacy row-based `*` expansion when a first row is
/// available; the pipeline calls it with `None`, expanding from table schemas
/// / view columns in `tables`.
pub(crate) fn build_projection_plan(
    sel: &Select,
    tables: &[BoundTable],
    sample: Option<&Scope>,
) -> Result<ProjectionPlan> {
    let mut exp: Vec<ExpItem> = Vec::with_capacity(sel.items.len());
    for item in &sel.items {
        match item {
            SelectItem::Star => expand_star(&mut exp, tables, sample, None)?,
            SelectItem::TableStar(t) => expand_star(&mut exp, tables, sample, Some(t))?,
            SelectItem::Expr { expr, alias } => exp.push(ExpItem {
                expr: Some(expr.clone()),
                alias: alias.clone(),
                from_col: None,
            }),
        }
    }
    let mut out_names: Vec<String> = Vec::with_capacity(exp.len());
    for e in &exp {
        let name = if let Some(a) = &e.alias {
            a.clone()
        } else if let Some(fc) = &e.from_col {
            fc.name.clone()
        } else if let Some(Expr::Column(c)) = &e.expr {
            c.name.clone()
        } else {
            "?column?".to_string()
        };
        out_names.push(name);
    }
    let mut aliases: Vec<AliasDef> = Vec::new();
    for (i, e) in exp.iter().enumerate() {
        if e.alias.is_none() {
            continue;
        }
        if let Some(fc) = &e.from_col {
            aliases.push(AliasDef {
                name: out_names[i].clone(),
                passthrough: Some(fc.clone()),
                expr: None,
            });
        } else {
            aliases.push(AliasDef {
                name: out_names[i].clone(),
                passthrough: None,
                expr: e.expr.clone(),
            });
        }
    }
    let mut gkeys: Vec<Expr> = Vec::with_capacity(sel.group_by.len());
    for gk in &sel.group_by {
        gkeys.push(subst_expr(gk, &aliases)?);
    }
    let having = match &sel.having {
        Some(h) => Some(subst_expr(h, &aliases)?),
        None => None,
    };
    let mut ob_exprs: Vec<Expr> = Vec::with_capacity(sel.order_by.len());
    let mut ob_descs: Vec<bool> = Vec::with_capacity(sel.order_by.len());
    for ob in &sel.order_by {
        ob_exprs.push(subst_expr(&ob.expr, &aliases)?);
        ob_descs.push(ob.desc);
    }
    // GROUP BY and HAVING enter the grouping pipeline even without a
    // select-list aggregate: a grouped query without aggregates yields one
    // row per group (and HAVING filters groups).
    let mut need_agg = !sel.group_by.is_empty() || having.is_some();
    if !need_agg {
        for e in &exp {
            if let Some(expr) = &e.expr {
                if expr_has_agg(expr) {
                    need_agg = true;
                    break;
                }
            }
        }
    }
    Ok(ProjectionPlan {
        exp,
        names: out_names,
        gkeys,
        having,
        ob_exprs,
        ob_descs,
        need_agg,
    })
}

/// Evaluates one row's SELECT list in projection order.
pub(crate) fn eval_project_vals(exp: &[ExpItem], scope: &Scope) -> Result<Vec<Value>> {
    let mut vals: Vec<Value> = Vec::with_capacity(exp.len());
    for e in exp {
        if let Some(fc) = &e.from_col {
            vals.push(resolve_col(scope, Some(&fc.table), &fc.name)?);
        } else {
            let expr = e.expr.as_ref().ok_or(Error::InternalError)?;
            vals.push(eval_expr(expr, scope)?);
        }
    }
    Ok(vals)
}

/// Builds the final ResultSet from already ordered/sliced rows.
///
/// Column display type is inferred from the final result rows exactly like
/// the legacy `finish` path (including `OutType::Null` for zero rows).
pub(crate) fn build_result_rows(
    names: Vec<String>,
    rows: &mut [WorkRow],
    start: usize,
    end: usize,
) -> Result<ResultSet> {
    if start > end || end > rows.len() {
        return Err(Error::InternalError);
    }
    let mut cols: Vec<Column> = Vec::with_capacity(names.len());
    for name in names {
        cols.push(Column {
            name,
            otype: OutType::Null,
        });
    }
    let mut frows: Vec<Vec<Value>> = Vec::with_capacity(end - start);
    for row in rows
        .get_mut(start..end)
        .ok_or(Error::InternalError)?
        .iter_mut()
    {
        frows.push(std::mem::take(&mut row.vals));
    }
    if !frows.is_empty() {
        for (ci, col) in cols.iter_mut().enumerate() {
            let mut ot = OutType::Null;
            let mut has_ot = false;
            let mut mixed = false;
            for row in &frows {
                let v = row.get(ci).ok_or(Error::InternalError)?;
                let t = out_type_of(v);
                if !has_ot {
                    ot = t;
                    has_ot = true;
                } else if t != OutType::Null && ot != t {
                    if ot == OutType::Null {
                        ot = t;
                    } else {
                        mixed = true;
                    }
                }
            }
            col.otype = if mixed {
                OutType::Mixed
            } else if has_ot {
                ot
            } else {
                OutType::Null
            };
        }
    }
    Ok(ResultSet { cols, rows: frows })
}

impl SQL {
    pub(super) fn project(
        &mut self,
        sel: &Select,
        tables: &[BoundTable],
        rows: Vec<Scope>,
    ) -> Result<WorkOut> {
        let ProjectionPlan {
            exp,
            names: out_names,
            gkeys,
            having,
            ob_exprs,
            ob_descs,
            need_agg,
        } = build_projection_plan(sel, tables, rows.first())?;
        let lock = self.resolve_select_lock(sel, tables, need_agg)?;
        if !need_agg {
            let skip_range = self.acquire_range_lock(lock.as_ref())?;
            let mut wrows: Vec<WorkRow> = Vec::with_capacity(rows.len());
            for scope in &rows {
                if skip_range {
                    continue;
                }
                if let Some(lock) = &lock {
                    if self.acquire_row_lock(lock, scope)? {
                        continue;
                    }
                }
                let vals = eval_project_vals(&exp, scope)?;
                wrows.push(WorkRow {
                    scope: scope.clone(),
                    vals,
                    order: Vec::new(),
                });
            }
            let (keys, descs) = resolve_order_keys(&ob_exprs, &ob_descs, &out_names, &exp, false)?;
            return Ok(WorkOut {
                names: out_names,
                rows: wrows,
                agg: false,
                order_keys: keys,
                order_descs: descs,
            });
        }
        let mut agg_out = aggregate(&exp, out_names.clone(), &gkeys, having.as_ref(), &rows)?;
        let (keys, descs) = resolve_order_keys(&ob_exprs, &ob_descs, &agg_out.names, &exp, true)?;
        agg_out.agg = true;
        agg_out.order_keys = keys;
        agg_out.order_descs = descs;
        Ok(agg_out)
    }

    pub(super) fn finish(&self, sel: &Select, out: WorkOut) -> Result<ResultSet> {
        let WorkOut {
            names,
            mut rows,
            agg: _,
            order_keys,
            order_descs,
        } = out;
        if sel.distinct {
            let mut seen: HashSet<Vec<u8>> = HashSet::new();
            let mut kept: Vec<WorkRow> = Vec::with_capacity(rows.len());
            for w in rows {
                let mut enc = Vec::new();
                for v in &w.vals {
                    v.hash_into(&mut enc);
                }
                if seen.insert(enc) {
                    kept.push(w);
                }
            }
            rows = kept;
        }
        if !order_keys.is_empty() {
            for w in rows.iter_mut() {
                let mut order: Vec<Value> = Vec::with_capacity(order_keys.len());
                for k in &order_keys {
                    match k {
                        OrderKey::Output(idx) => {
                            let v = w.vals.get(*idx).ok_or(Error::InternalError)?;
                            order.push(v.clone());
                        }
                        OrderKey::ScopeExpr(expr) => {
                            order.push(eval_expr(expr, &w.scope)?);
                        }
                    }
                }
                w.order = order;
            }
            let n = rows.len();
            let w_offset = sel.offset.unwrap_or(0);
            let mut w_end = n;
            if w_offset >= 0 {
                let st = w_offset;
                if st >= n as i64 {
                    w_end = n;
                } else if let Some(limit) = sel.limit {
                    if limit < 0 {
                        w_end = n;
                    } else {
                        let rem = n as i64 - st;
                        if limit > rem {
                            w_end = n;
                        } else {
                            w_end = (st + limit) as usize;
                        }
                    }
                } else {
                    w_end = n;
                }
            }
            if w_end > 0 && w_end <= n / 4 {
                top_k_select(&mut rows, &order_descs, w_end);
            } else {
                rows.sort_by(|a, b| order_compare(a, b, &order_descs));
            }
            for w in rows.iter_mut() {
                w.order.clear();
            }
        }
        let offset = sel.offset.unwrap_or(0);
        if offset < 0 {
            return Err(Error::BadLimit);
        }
        if let Some(limit) = sel.limit {
            if limit < 0 {
                return Err(Error::BadLimit);
            }
        }
        let start = if offset < rows.len() as i64 {
            offset as usize
        } else {
            rows.len()
        };
        let mut end = rows.len();
        if let Some(limit) = sel.limit {
            let rem = (end - start) as i64;
            if limit < rem {
                end = start + limit as usize;
            }
        }
        build_result_rows(names, &mut rows, start, end)
    }
}

pub(crate) mod helpers;
use helpers::{
    expand_star, order_compare, out_type_of, resolve_order_keys, subst_expr, top_k_select,
};
