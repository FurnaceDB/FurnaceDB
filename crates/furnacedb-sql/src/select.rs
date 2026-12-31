//! SELECT execution entry points and table binding.
//!
//! Layering under this module:
//! - [`plan`]: equality-index and vector IVF plan selection
//! - [`lock`]: SELECT locking validation, range/gap lock and row lock calls
//! - [`project`]: projection, aliases, grouping/aggregation, ORDER BY/LIMIT
//! - [`explain`]: EXPLAIN [ANALYZE] plan rendering
//! - [`views`]: read-only `sql_catalog` / `sql_indexes` virtual tables
//!
//! 对应 Go: `sql/sql_exec.go` 的 SELECT / 聚合 / 规划 / 渲染部分
//! 对应 Zig: `src/sql/sql_exec.zig`

use crate::error::{Error, Result};
use crate::eval::eval_where;
use crate::exec::SQL;
use crate::parse::{Expr, Select, TableRef};
use crate::scope::{merge_scopes, Scope};
use crate::value::{index_prefix, ResultSet};

const CATALOG_VIEW_COLS: &[&str] = &["name", "sql"];
const INDEXES_VIEW_COLS: &[&str] = &[
    "name",
    "tbl",
    "is_unique",
    "cols",
    "kind",
    "vmetric",
    "vlists",
    "vnprobe",
    "vquant",
];

mod aggregate;
mod explain;
mod lock;
mod model;
mod pipeline;
mod plan;
mod project;
mod stream;
mod views;

use model::BoundTable;
pub(crate) use model::WorkRow;
pub(crate) use plan::{
    conjuncts, expr_may_error, BlockPruneStats, IndexUse, RowVerifier, ScanAccess, TableScanPlan,
    VectorUse, VerifyOutcome,
};

impl SQL {
    pub(crate) fn exec_select(&mut self, sel: &Select) -> Result<ResultSet> {
        let outer = self.enter_select_scope();
        let res = self.exec_select_inner(sel);
        self.leave_select_scope(outer);
        res
    }

    fn exec_select_inner(&mut self, sel: &Select) -> Result<ResultSet> {
        if let Some(rs) = self.try_exec_select_stream(sel)? {
            return Ok(rs);
        }
        if let Some(rs) = self.try_exec_select_pipeline(sel)? {
            return Ok(rs);
        }
        let mut tables: Vec<BoundTable> = Vec::with_capacity(sel.from.len());
        for (ti, tr) in sel.from.iter().enumerate() {
            let seek_ok = sel.from.len() == 1 && ti == 0 && tr.joins.is_empty();
            let (where_clause, vsel) = if seek_ok {
                (sel.where_clause.as_ref(), Some(sel))
            } else {
                (None, None)
            };
            self.bind_table(tr, &mut tables, where_clause, vsel)?;
        }
        let rows = self.build_rows(sel, &tables)?;
        let out = self.project(sel, &tables, rows)?;
        self.finish(sel, out)
    }

    fn bind_table(
        &mut self,
        tr: &TableRef,
        tables: &mut Vec<BoundTable>,
        where_clause: Option<&Expr>,
        vsel: Option<&Select>,
    ) -> Result<()> {
        let new_alias = tr.alias.clone().unwrap_or_else(|| tr.table.clone());
        for t in tables.iter() {
            if t.alias == new_alias {
                return Err(Error::DuplicateAlias);
            }
        }
        if tr.table == "sql_catalog" {
            if !tr.joins.is_empty() {
                return Err(Error::UnsupportedJoin);
            }
            let rows = self.catalog_rows(&new_alias)?;
            tables.push(BoundTable {
                alias: new_alias,
                schema: None,
                view_cols: CATALOG_VIEW_COLS.iter().map(|s| s.to_string()).collect(),
                rows,
                lock_range: None,
            });
            return Ok(());
        }
        if tr.table == "sql_indexes" {
            if !tr.joins.is_empty() {
                return Err(Error::UnsupportedJoin);
            }
            let rows = self.index_view_rows(&new_alias)?;
            tables.push(BoundTable {
                alias: new_alias,
                schema: None,
                view_cols: INDEXES_VIEW_COLS.iter().map(|s| s.to_string()).collect(),
                rows,
                lock_range: None,
            });
            return Ok(());
        }
        let schema = self.load_schema(&tr.table)?;
        let access = self.plan_single_table_access(&schema, &new_alias, where_clause, vsel)?;
        let scan_plan = access.scan;
        let use_idx = access.index;
        let vuse = access.vector;
        let locking = vsel.is_some_and(|s| s.for_update || s.lock.is_some());
        let block_filter = if locking || use_idx.is_some() || vuse.is_some() {
            None
        } else {
            self.plan_block_filter(&schema, &new_alias, scan_plan.as_ref(), false, where_clause)
        };
        if block_filter.is_some() {
            self.set_active_verifier(&schema, &new_alias);
        }
        let lock_range = match (vsel, use_idx.as_ref(), scan_plan.as_ref()) {
            (Some(sel), _, _) if sel.lock.is_some() || sel.for_update => {
                if let Some(u) = use_idx.as_ref() {
                    let def = schema.indexes.get(u.def_index).ok_or(Error::Corruption)?;
                    Some(index_prefix(&schema.name, def, &u.prefix)?)
                } else if let Some(TableScanPlan {
                    access:
                        ScanAccess::IndexRanges {
                            def_index,
                            equality_prefix,
                            ..
                        },
                }) = scan_plan.as_ref()
                {
                    if equality_prefix.is_empty() {
                        None
                    } else {
                        let def = schema.indexes.get(*def_index).ok_or(Error::Corruption)?;
                        Some(index_prefix(&schema.name, def, equality_prefix)?)
                    }
                } else {
                    None
                }
            }
            _ => None,
        };
        let mut rows = self.scan_table_with_plan(
            &schema,
            scan_plan.as_ref(),
            use_idx.as_ref(),
            vuse.as_ref(),
            block_filter,
        )?;
        for row in rows.iter_mut() {
            for b in row.bindings.iter_mut() {
                b.table = new_alias.clone();
            }
        }
        for j in &tr.joins {
            let jalias = j.alias.clone().unwrap_or_else(|| j.table.clone());
            if jalias == new_alias {
                return Err(Error::DuplicateAlias);
            }
            for t in tables.iter() {
                if t.alias == jalias {
                    return Err(Error::DuplicateAlias);
                }
            }
            if j.table == "sql_catalog" || j.table == "sql_indexes" {
                return Err(Error::UnsupportedJoin);
            }
            let jschema = self.load_schema(&j.table)?;
            let mut jrows = self.scan_table(&jschema, None, None)?;
            for row in jrows.iter_mut() {
                for b in row.bindings.iter_mut() {
                    b.table = jalias.clone();
                }
            }
            let mut combined: Vec<Scope> = Vec::new();
            for lrow in &rows {
                for rrow in &jrows {
                    let m = merge_scopes(lrow, rrow);
                    if eval_where(&j.on, &m)? {
                        combined.push(m);
                    }
                }
            }
            rows = combined;
        }
        tables.push(BoundTable {
            alias: new_alias,
            schema: Some(schema),
            view_cols: Vec::new(),
            rows,
            lock_range,
        });
        Ok(())
    }

    fn build_rows(&mut self, sel: &Select, tables: &[BoundTable]) -> Result<Vec<Scope>> {
        let mut out: Vec<Scope> = vec![Scope::new()];
        for t in tables {
            let mut next: Vec<Scope> = Vec::new();
            for b in &out {
                for r in &t.rows {
                    next.push(merge_scopes(b, r));
                }
            }
            out = next;
        }
        if let Some(w) = &sel.where_clause {
            let mut kept: Vec<Scope> = Vec::with_capacity(out.len());
            for row in &out {
                if eval_where(w, row)? {
                    match self.verify_active_candidate(row)? {
                        VerifyOutcome::Unchanged => kept.push(row.clone()),
                        VerifyOutcome::Dropped => {}
                        VerifyOutcome::Replaced(scope) => {
                            if eval_where(w, &scope)? {
                                kept.push(scope);
                            }
                        }
                    }
                }
            }
            out = kept;
        }
        Ok(out)
    }
}
