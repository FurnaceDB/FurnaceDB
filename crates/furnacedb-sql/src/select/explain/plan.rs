//! Plan rendering helpers: shared pipeline plan capture and legacy fallback.

use crate::error::Result;
use crate::exec::SQL;
use crate::parse::Select;
use crate::select::QueryPlan;

/// Renders the plan lines for one SELECT. `captured` is the exact plan used by
/// an already-executed pipeline run (`EXPLAIN ANALYZE`); `None` builds the
/// shared pipeline plan without executing, falling back to the legacy plan
/// form for locking/error-sensitive shapes.
pub(super) fn render_plan_lines(
    sql: &mut SQL,
    sel: &Select,
    captured: Option<QueryPlan>,
) -> Result<Vec<String>> {
    if let Some(plan) = captured {
        return Ok(plan.render_lines());
    }
    if let Some(planned) = sql.build_pipeline_plan(sel)? {
        return Ok(planned.plan.render_lines());
    }
    legacy_plan_lines(sql, sel)
}

fn legacy_plan_lines(sql: &mut SQL, sel: &Select) -> Result<Vec<String>> {
    let mut lines = Vec::new();
    if sel.from.is_empty() {
        lines.push("Result".to_string());
    }
    for tr in &sel.from {
        let alias = tr.alias.clone().unwrap_or_else(|| tr.table.clone());
        let seek_ok =
            sel.from.len() == 1 && tr.joins.is_empty() && !super::super::views::is_view(&tr.table);
        if seek_ok {
            let schema = sql.load_schema(&tr.table)?;
            let access = sql.plan_single_table_access(
                &schema,
                &alias,
                sel.where_clause.as_ref(),
                Some(sel),
            )?;
            lines.push(super::super::scan_access_line(
                &schema,
                &alias,
                &access,
                sel.where_clause.as_ref(),
            )?);
            if let Some(skip) = sql.skip_index_plan_line(
                &schema,
                &alias,
                access.scan.as_ref(),
                access.index.is_some() || access.vector.is_some(),
                sel.where_clause.as_ref(),
            ) {
                lines.push(skip);
            }
        } else {
            lines.push(format!("Seq Scan on {alias}"));
        }
        for j in &tr.joins {
            let ja = j.alias.clone().unwrap_or_else(|| j.table.clone());
            lines.push(format!("  Nested Loop Join {ja}"));
        }
    }
    Ok(lines)
}
