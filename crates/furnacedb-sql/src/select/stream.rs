//! Streaming early-stop path for simple single-table LIMIT queries.
//!
//! Why: the generic executor materializes every matching row in `BoundTable`
//! before projection and only truncates at `finish`. For a simple
//! `SELECT ... WHERE ... LIMIT k` over a primary/index range we can stream
//! rows, filter `WHERE`, skip `OFFSET`, and stop once `k` rows are collected.
//!
//! Safety gates:
//! - no JOIN / view / DISTINCT / GROUP BY / HAVING / lock clause;
//! - WHERE, SELECT-list expressions (and ORDER BY, which must be the numeric
//!   PRIMARY KEY ascending) pass the conservative `expr_may_error` /
//!   `scalar_may_error` checks, so skipping evaluation of rows beyond the
//!   window cannot hide any evaluation error;
//! - secondary equality and vector plans keep the legacy path (for now).
//!
//! When any gate fails, `try_exec_select_stream` returns `Ok(None)` and the
//! existing materialized pipeline handles the query unchanged.

use crate::error::Result;
use crate::eval::eval_where;
use crate::exec::SQL;
use crate::parse::{ColType, Expr, Select, SelectItem};
use crate::value::{ResultSet, TableSchema};

use super::model::BoundTable;
use super::plan::{expr_may_error, scalar_may_error};
use super::{ScanAccess, TableScanPlan};

fn pk_order_allowed(sel: &Select, schema: &TableSchema, alias: &str) -> bool {
    if sel.order_by.is_empty() {
        return true;
    }
    if sel.order_by.len() != 1 {
        return false;
    }
    let ob = &sel.order_by[0];
    if ob.desc {
        return false;
    }
    let Expr::Column(col) = &ob.expr else {
        return false;
    };
    if col.table.as_deref().is_some_and(|t| t != alias) {
        return false;
    }
    if schema.pk_index < 0 || schema.pk_index as usize >= schema.cols.len() {
        return false;
    }
    let pk = &schema.cols[schema.pk_index as usize];
    if col.name != pk.name || !matches!(pk.ctype, ColType::Integer | ColType::Real) {
        return false;
    }
    // An output alias with the same name would shadow the column in ORDER BY
    // substitution; conservatively fall back in that ambiguous case.
    if sel
        .items
        .iter()
        .any(|item| matches!(item, SelectItem::Expr { alias: Some(a), .. } if a == &pk.name))
    {
        return false;
    }
    true
}

impl SQL {
    pub(super) fn try_exec_select_stream(&mut self, sel: &Select) -> Result<Option<ResultSet>> {
        // Active limits/cancel/timeout need pipeline checkpoints; leave the
        // fast stream path for unguarded queries (it still polls cancel).
        if !self.guards_unlimited() {
            return Ok(None);
        }
        if sel.from.len() != 1 {
            return Ok(None);
        }
        let tr = &sel.from[0];
        if !tr.joins.is_empty() || tr.table == "sql_catalog" || tr.table == "sql_indexes" {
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
        let Some(limit) = sel.limit else {
            return Ok(None);
        };
        let offset = sel.offset.unwrap_or(0);
        if limit < 0 || offset < 0 {
            // Let the legacy path report BadLimit with its original timing.
            return Ok(None);
        }
        let alias = tr.alias.clone().unwrap_or_else(|| tr.table.clone());
        let schema = self.load_schema(&tr.table)?;
        if !pk_order_allowed(sel, &schema, &alias) {
            return Ok(None);
        }
        for item in &sel.items {
            match item {
                SelectItem::Star | SelectItem::TableStar(_) => {}
                SelectItem::Expr { expr, .. } => {
                    if scalar_may_error(&schema, &alias, expr) {
                        return Ok(None);
                    }
                }
            }
        }
        if let Some(w) = &sel.where_clause {
            if expr_may_error(&schema, &alias, w) {
                return Ok(None);
            }
        }
        let access =
            self.plan_single_table_access(&schema, &alias, sel.where_clause.as_ref(), Some(sel))?;
        if access.index.is_some() || access.vector.is_some() {
            return Ok(None);
        }
        let Some(plan) = access.scan else {
            // Sequential full-table scan is streamable too.
            return self.run_stream(sel, &schema, &alias, None, limit, offset);
        };
        if matches!(plan.access, ScanAccess::IndexRanges { .. }) && !sel.order_by.is_empty() {
            // Index-range traversal order is index order, not PRIMARY KEY order.
            return Ok(None);
        }
        self.run_stream(sel, &schema, &alias, Some(&plan), limit, offset)
    }

    fn run_stream(
        &mut self,
        sel: &Select,
        schema: &TableSchema,
        alias: &str,
        plan: Option<&TableScanPlan>,
        limit: i64,
        offset: i64,
    ) -> Result<Option<ResultSet>> {
        let mut stream = self.open_row_stream(schema, alias, plan)?;
        let capacity = usize::try_from(limit).unwrap_or(usize::MAX);
        let mut window = Vec::new();
        let mut skipped: i64 = 0;
        while window.len() < capacity {
            self.query_checkpoint()?;
            let Some(scope) = stream.next_row(self)? else {
                break;
            };
            if let Some(w) = &sel.where_clause {
                if !eval_where(w, &scope)? {
                    continue;
                }
            }
            if skipped < offset {
                skipped += 1;
                continue;
            }
            window.push(scope);
        }
        let bound = BoundTable {
            alias: alias.to_string(),
            schema: Some(schema.clone()),
            view_cols: Vec::new(),
            rows: Vec::new(),
            lock_range: None,
        };
        // Window already skipped OFFSET and holds at most LIMIT rows; keep the
        // original ORDER BY (PK ASC) for `finish`, but neutralize OFFSET so it
        // is not applied twice.
        let mut finish_sel = sel.clone();
        finish_sel.offset = None;
        finish_sel.limit = Some(limit);
        let out = self.project(&finish_sel, std::slice::from_ref(&bound), window)?;
        let rs = self.finish(&finish_sel, out)?;
        Ok(Some(rs))
    }
}
