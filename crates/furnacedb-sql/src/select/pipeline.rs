//! Pull-based batch pipeline for non-lock SELECT execution.
//!
//! Planning is factored into [`SQL::build_pipeline_plan`] so `EXPLAIN`,
//! `EXPLAIN ANALYZE` and actual execution share one logical [`QueryPlan`].
//! Locking queries and error-sensitive legacy fallbacks return `Ok(None)` and
//! continue through the materialized path.

use std::time::Instant;

use furnacedb_kv::BlockFilterFn;

use crate::error::{Error, Result};
use crate::exec::batch::{estimate_workrow_bytes, BatchConfig};
use crate::exec::SQL;
use crate::parse::{Expr, Select, SelectItem};
use crate::query::OperatorKind;
use crate::scope::Scope;
use crate::value::{index_prefix, prefix_successor, ResultSet, TableSchema};

use super::aggregate::{build_aggregate_plan, AggregateOperator, AggregatePlan};
use super::model::{BoundTable, OrderKey, WorkRow};
use super::plan::{
    expr_may_error, plan_join, render_column, render_expr, scalar_may_error, scan_access_line,
    IndexUse, JoinPlan, KeyRange, PlanNode, QueryPlan, ScanAccess, ScanNode, SingleTableAccess,
    TableScanPlan,
};
use super::project::helpers::resolve_order_keys;
use super::project::{build_projection_plan, build_result_rows, ProjectionPlan};
use super::views::{self, ViewDef};

mod context;
mod distinct;
mod filter;
mod hash_join;
mod join;
mod limit;
mod operator;
mod order;
mod project;
mod source;

pub(crate) use context::ExecCtx;
use context::OpDescriptor;
use distinct::DistinctOperator;
use filter::FilterOperator;
use hash_join::HashJoinOperator;
use join::NestedLoopJoinOperator;
use limit::LimitOperator;
pub(crate) use operator::Operator;
use operator::ProfiledOperator;
use order::OrderOperator;
use project::ProjectOperator;
use source::{SingleEmptySource, TableStreamSource, VecSource};

struct BoundJoin {
    alias: String,
    schema: TableSchema,
    on: Expr,
}

struct BoundTableRef {
    alias: String,
    schema: Option<TableSchema>,
    view: Option<&'static ViewDef>,
    access: Option<SingleTableAccess>,
    joins: Vec<BoundJoin>,
    join_plans: Vec<JoinPlan>,
    block_filter: Option<BlockFilterFn>,
    skip_line: Option<String>,
}

/// Complete planning result shared by execution and EXPLAIN.
pub(crate) struct QueryExecutionPlan {
    refs: Vec<BoundTableRef>,
    project_plan: ProjectionPlan,
    aggregate_plan: Option<AggregatePlan>,
    order_keys: Vec<OrderKey>,
    order_descs: Vec<bool>,
    offset: u64,
    limit: Option<u64>,
    early_stop: bool,
    pub(crate) plan: QueryPlan,
}

fn retag_rows(rows: &mut [Scope], alias: &str) {
    for scope in rows {
        for binding in &mut scope.bindings {
            binding.table = alias.to_string();
        }
    }
}

fn wrap_op(
    inner: Box<dyn Operator>,
    kind: OperatorKind,
    name: impl Into<String>,
    nodes: &mut Vec<OpDescriptor>,
) -> Box<dyn Operator> {
    let node_id = nodes.len();
    nodes.push(OpDescriptor {
        kind,
        name: name.into(),
    });
    Box::new(ProfiledOperator::new(inner, node_id))
}

impl SQL {
    /// Builds the logical pipeline plan, returning `Ok(None)` when this query
    /// must stay on the legacy path (locking, invalid/overflowing limits,
    /// error-sensitive index fallback, or planning errors whose legacy
    /// ordering matters).
    pub(crate) fn build_pipeline_plan(
        &mut self,
        sel: &Select,
    ) -> Result<Option<QueryExecutionPlan>> {
        if sel.for_update || sel.lock.is_some() {
            return Ok(None);
        }
        let offset_i = sel.offset.unwrap_or(0);
        let limit_i = sel.limit;
        if offset_i < 0 || limit_i.is_some_and(|l| l < 0) {
            return Ok(None);
        }
        let offset = offset_i as u64;
        let limit = limit_i.map(|l| l as u64);
        if let Some(lim) = limit {
            if offset.checked_add(lim).is_none() {
                return Ok(None);
            }
        }

        let mut refs: Vec<BoundTableRef> = Vec::new();
        let mut descriptors: Vec<BoundTable> = Vec::new();
        let mut top_aliases: Vec<String> = Vec::new();

        for (ti, tr) in sel.from.iter().enumerate() {
            let new_alias = tr.alias.clone().unwrap_or_else(|| tr.table.clone());
            if top_aliases.iter().any(|a| a == &new_alias) {
                return Err(Error::DuplicateAlias);
            }
            let view = views::find_view(&tr.table);
            if let Some(v) = view {
                if !tr.joins.is_empty() {
                    return Err(Error::UnsupportedJoin);
                }
                descriptors.push(BoundTable {
                    alias: new_alias.clone(),
                    schema: None,
                    view_cols: v.cols.iter().map(|s| (*s).to_string()).collect(),
                    rows: Vec::new(),
                    lock_range: None,
                });
                refs.push(BoundTableRef {
                    alias: new_alias.clone(),
                    schema: None,
                    view: Some(v),
                    access: None,
                    joins: Vec::new(),
                    join_plans: Vec::new(),
                    block_filter: None,
                    skip_line: None,
                });
                top_aliases.push(new_alias);
                continue;
            }

            let schema = self.load_schema(&tr.table)?;
            let seek_ok = sel.from.len() == 1 && ti == 0 && tr.joins.is_empty();
            let where_clause = if seek_ok {
                sel.where_clause.as_ref()
            } else {
                None
            };
            let vsel = if seek_ok { Some(sel) } else { None };
            let access = self.plan_single_table_access(&schema, &new_alias, where_clause, vsel)?;
            let block_filter = if seek_ok && access.index.is_none() && access.vector.is_none() {
                self.plan_block_filter(
                    &schema,
                    &new_alias,
                    access.scan.as_ref(),
                    false,
                    where_clause,
                )
            } else {
                None
            };
            let skip_line = if block_filter.is_some() {
                self.skip_index_plan_line(
                    &schema,
                    &new_alias,
                    access.scan.as_ref(),
                    access.index.is_some() || access.vector.is_some(),
                    where_clause,
                )
            } else {
                None
            };
            if access.index.is_some() {
                if let Some(wc) = where_clause {
                    if expr_may_error(&schema, &new_alias, wc) {
                        // Legacy `scan_table` retries a full scan on an empty
                        // index seek specifically to surface residual errors.
                        return Ok(None);
                    }
                }
            }

            descriptors.push(BoundTable {
                alias: new_alias.clone(),
                schema: Some(schema.clone()),
                view_cols: Vec::new(),
                rows: Vec::new(),
                lock_range: None,
            });
            let mut joins = Vec::new();
            for j in &tr.joins {
                let jalias = j.alias.clone().unwrap_or_else(|| j.table.clone());
                if jalias == new_alias || top_aliases.iter().any(|a| a == &jalias) {
                    return Err(Error::DuplicateAlias);
                }
                if views::is_view(&j.table) {
                    return Err(Error::UnsupportedJoin);
                }
                let jschema = self.load_schema(&j.table)?;
                descriptors.push(BoundTable {
                    alias: jalias.clone(),
                    schema: Some(jschema.clone()),
                    view_cols: Vec::new(),
                    rows: Vec::new(),
                    lock_range: None,
                });
                joins.push(BoundJoin {
                    alias: jalias,
                    schema: jschema,
                    on: j.on.clone(),
                });
            }
            let mut join_plans = Vec::with_capacity(joins.len());
            {
                let mut left_schemas: Vec<(&str, &TableSchema)> = vec![(&new_alias, &schema)];
                for j in &joins {
                    join_plans.push(plan_join(&left_schemas, &j.alias, &j.schema, &j.on));
                    left_schemas.push((&j.alias, &j.schema));
                }
            }
            refs.push(BoundTableRef {
                alias: new_alias.clone(),
                schema: Some(schema),
                view: None,
                access: Some(access),
                joins,
                join_plans,
                block_filter,
                skip_line,
            });
            top_aliases.push(new_alias);
        }

        let project_plan = match build_projection_plan(sel, &descriptors, None) {
            Ok(plan) => plan,
            Err(_) => return Ok(None),
        };
        let need_agg = project_plan.need_agg;
        let aggregate_plan = if need_agg {
            match build_aggregate_plan(
                &project_plan.exp,
                &project_plan.gkeys,
                project_plan.having.as_ref(),
            ) {
                Ok(plan) => Some(plan),
                Err(_) => return Ok(None),
            }
        } else {
            None
        };
        let (order_keys, order_descs) = match resolve_order_keys(
            &project_plan.ob_exprs,
            &project_plan.ob_descs,
            &project_plan.names,
            &project_plan.exp,
            need_agg,
        ) {
            Ok(keys) => keys,
            Err(_) => return Ok(None),
        };

        let early_stop = limit.is_some()
            && !need_agg
            && order_keys.is_empty()
            && refs.len() == 1
            && refs[0].joins.is_empty()
            && refs[0].view.is_none()
            && refs[0].schema.as_ref().is_some_and(|schema| {
                let alias = &refs[0].alias;
                let select_safe = sel.items.iter().all(|item| match item {
                    SelectItem::Star | SelectItem::TableStar(_) => true,
                    SelectItem::Expr { expr, .. } => !scalar_may_error(schema, alias, expr),
                });
                let where_safe = sel
                    .where_clause
                    .as_ref()
                    .is_none_or(|w| !expr_may_error(schema, alias, w));
                select_safe && where_safe
            });

        // Build the shared logical plan tree. Scan details include the
        // predicate boundaries used by the access planner.
        let mut chain: Option<PlanNode> = None;
        for bound in &refs {
            let access_where = if refs.len() == 1 && bound.joins.is_empty() {
                sel.where_clause.as_ref()
            } else {
                None
            };
            let scan_node = if let Some(view) = bound.view {
                let _ = view;
                PlanNode::Scan(ScanNode {
                    line: format!("Seq Scan on {}", bound.alias),
                    skip_index: None,
                })
            } else {
                let schema = bound.schema.as_ref().ok_or(Error::InternalError)?;
                let access = bound.access.as_ref().ok_or(Error::InternalError)?;
                let line = if matches!(
                    access.scan.as_ref().map(|p| &p.access),
                    Some(ScanAccess::PkRanges(_)) | Some(ScanAccess::IndexRanges { .. })
                ) {
                    scan_access_line(schema, &bound.alias, access, access_where)?
                } else {
                    scan_access_line(schema, &bound.alias, access, None)?
                };
                PlanNode::Scan(ScanNode {
                    line,
                    skip_index: bound.skip_line.clone(),
                })
            };
            let mut current = scan_node;
            for (join, plan) in bound.joins.iter().zip(bound.join_plans.iter()) {
                let right = PlanNode::Scan(ScanNode {
                    line: format!("Seq Scan on {}", join.alias),
                    skip_index: None,
                });
                let label = match plan {
                    JoinPlan::HashEqui(hp) => {
                        let keys = hp
                            .keys
                            .iter()
                            .map(|k| {
                                format!("{} = {}", render_column(&k.left), render_column(&k.right))
                            })
                            .collect::<Vec<_>>()
                            .join(", ");
                        format!("Hash Join {} [keys={keys}]", join.alias)
                    }
                    JoinPlan::NestedLoop => format!("Nested Loop Join {}", join.alias),
                };
                current = PlanNode::Join {
                    label,
                    left: Box::new(current),
                    right: Box::new(right),
                };
            }
            chain = Some(match chain {
                None => current,
                Some(left) => PlanNode::Join {
                    label: "Nested Loop Join (cross)".to_string(),
                    left: Box::new(left),
                    right: Box::new(current),
                },
            });
        }
        let mut root = chain.unwrap_or_else(|| {
            PlanNode::Scan(ScanNode {
                line: "Result".to_string(),
                skip_index: None,
            })
        });
        if let Some(w) = &sel.where_clause {
            root = PlanNode::Filter {
                predicate: render_expr(w),
                input: Box::new(root),
            };
        }
        if let Some(agg) = aggregate_plan.as_ref() {
            let groups = agg
                .keys
                .iter()
                .map(render_expr)
                .collect::<Vec<_>>()
                .join(", ");
            root = PlanNode::Aggregate {
                groups,
                input: Box::new(root),
            };
        } else {
            root = PlanNode::Project {
                cols: project_plan.names.join(", "),
                input: Box::new(root),
            };
        }
        if sel.distinct {
            root = PlanNode::Distinct {
                input: Box::new(root),
            };
        }
        if !order_keys.is_empty() {
            let keys = project_plan
                .ob_exprs
                .iter()
                .zip(project_plan.ob_descs.iter())
                .map(|(e, desc)| {
                    if *desc {
                        format!("{} DESC", render_expr(e))
                    } else {
                        render_expr(e)
                    }
                })
                .collect::<Vec<_>>()
                .join(", ");
            root = PlanNode::Sort {
                keys,
                input: Box::new(root),
            };
        }
        if offset != 0 || limit.is_some() {
            root = PlanNode::Limit {
                limit,
                offset,
                input: Box::new(root),
            };
        }

        Ok(Some(QueryExecutionPlan {
            refs,
            project_plan,
            aggregate_plan,
            order_keys,
            order_descs,
            offset,
            limit,
            early_stop,
            plan: QueryPlan { root },
        }))
    }

    /// Attempts to execute `sel` through the batch pipeline.
    ///
    /// Returns `Ok(None)` when the query shape must stay on the legacy path.
    pub(super) fn try_exec_select_pipeline(&mut self, sel: &Select) -> Result<Option<ResultSet>> {
        let Some(planned) = self.build_pipeline_plan(sel)? else {
            return Ok(None);
        };
        self.set_last_query_plan(planned.plan.clone());
        let QueryExecutionPlan {
            refs,
            project_plan,
            aggregate_plan,
            order_keys,
            order_descs,
            offset,
            limit,
            early_stop,
            plan: _,
        } = planned;

        let cfg = self.batch_cfg;
        let mut nodes: Vec<OpDescriptor> = Vec::new();
        let mut chain: Option<Box<dyn Operator>> = None;
        for bound in refs {
            let source = self.build_table_source(&bound, &cfg)?;
            let mut current = wrap_op(
                source,
                OperatorKind::Scan,
                format!("Scan {}", bound.alias),
                &mut nodes,
            );
            for (join, plan) in bound.joins.into_iter().zip(bound.join_plans) {
                let right_stream = self.open_row_stream(&join.schema, &join.alias, None, None)?;
                let right = wrap_op(
                    Box::new(TableStreamSource::new(right_stream)),
                    OperatorKind::Scan,
                    format!("Scan {}", join.alias),
                    &mut nodes,
                );
                match plan {
                    JoinPlan::HashEqui(hash_plan) => {
                        current = wrap_op(
                            Box::new(HashJoinOperator::new(current, right, hash_plan)),
                            OperatorKind::Join,
                            format!("Hash Join {}", join.alias),
                            &mut nodes,
                        );
                    }
                    JoinPlan::NestedLoop => {
                        current = wrap_op(
                            Box::new(NestedLoopJoinOperator::new(current, right, Some(join.on))),
                            OperatorKind::Join,
                            format!("Nested Loop Join {}", join.alias),
                            &mut nodes,
                        );
                    }
                }
            }
            chain = Some(match chain {
                None => current,
                Some(left) => wrap_op(
                    Box::new(NestedLoopJoinOperator::new(left, current, None)),
                    OperatorKind::Join,
                    "Nested Loop Join (cross)".to_string(),
                    &mut nodes,
                ),
            });
        }
        let mut op: Box<dyn Operator> = match chain {
            Some(op) => op,
            None => wrap_op(
                Box::new(SingleEmptySource::new()),
                OperatorKind::Scan,
                "Scan (empty)".to_string(),
                &mut nodes,
            ),
        };
        if let Some(w) = &sel.where_clause {
            op = wrap_op(
                Box::new(FilterOperator::new(op, w.clone())),
                OperatorKind::Filter,
                "Filter".to_string(),
                &mut nodes,
            );
        }
        let ProjectionPlan {
            exp, names, having, ..
        } = project_plan;
        if let Some(agg_plan) = aggregate_plan {
            op = wrap_op(
                Box::new(AggregateOperator::new(op, exp, agg_plan, having)),
                OperatorKind::Aggregate,
                "Aggregate".to_string(),
                &mut nodes,
            );
        } else {
            op = wrap_op(
                Box::new(ProjectOperator::new(op, exp)),
                OperatorKind::Project,
                "Project".to_string(),
                &mut nodes,
            );
        }
        if sel.distinct {
            op = wrap_op(
                Box::new(DistinctOperator::new(op)),
                OperatorKind::Distinct,
                "Distinct".to_string(),
                &mut nodes,
            );
        }
        if !order_keys.is_empty() {
            op = wrap_op(
                Box::new(OrderOperator::new(op, order_keys, order_descs)),
                OperatorKind::Sort,
                "Sort".to_string(),
                &mut nodes,
            );
        }
        if offset != 0 || limit.is_some() {
            op = wrap_op(
                Box::new(LimitOperator::new(op, offset, limit, early_stop)),
                OperatorKind::Limit,
                "Limit".to_string(),
                &mut nodes,
            );
        }

        let limits = self.active_limits();
        let cancel = self.active_cancel();
        let deadline = self.active_deadline();
        let start = Instant::now();
        let mut rows: Vec<WorkRow> = Vec::new();
        let mut result_bytes: usize = 0;
        let profile = {
            let mut ctx = ExecCtx::new(self, cfg, limits, cancel, deadline, nodes);
            while let Some(batch) = op.next_batch(&mut ctx)? {
                for row in batch.into_rows() {
                    ctx.note_result_row()?;
                    result_bytes = result_bytes.saturating_add(estimate_workrow_bytes(&row));
                    ctx.report_memory(result_bytes)?;
                    rows.push(row);
                }
            }
            ctx.build_profile(start.elapsed())
        };
        self.set_last_profile(profile);
        let n_rows = rows.len();
        let rs = build_result_rows(names, &mut rows, 0, n_rows)?;
        Ok(Some(rs))
    }

    fn build_table_source(
        &mut self,
        bound: &BoundTableRef,
        cfg: &BatchConfig,
    ) -> Result<Box<dyn Operator>> {
        if let Some(view) = bound.view {
            let rows = (view.rows)(self, &bound.alias)?;
            return Ok(Box::new(VecSource::from_scopes(rows, cfg)));
        }
        let schema = bound.schema.as_ref().ok_or(Error::InternalError)?;
        let access = bound.access.as_ref().ok_or(Error::InternalError)?;
        if let Some(vuse) = &access.vector {
            let mut rows = self.scan_table(schema, None, Some(vuse))?;
            retag_rows(&mut rows, &bound.alias);
            return Ok(Box::new(VecSource::from_scopes(rows, cfg)));
        }
        let plan: Option<TableScanPlan> = if let Some(plan) = &access.scan {
            Some(plan.clone())
        } else if let Some(use_idx) = &access.index {
            Some(index_use_plan(schema, use_idx)?)
        } else {
            None
        };
        let stream = self.open_row_stream(
            schema,
            &bound.alias,
            plan.as_ref(),
            bound.block_filter.clone(),
        )?;
        Ok(Box::new(TableStreamSource::new(stream)))
    }
}

/// Converts an equality-prefix `IndexUse` into an equivalent bounded index
/// range plan so the pipeline can stream it lazily.
fn index_use_plan(schema: &TableSchema, use_idx: &IndexUse) -> Result<TableScanPlan> {
    let def = schema
        .indexes
        .get(use_idx.def_index)
        .ok_or(Error::Corruption)?;
    if def.vector.is_some() {
        return Err(Error::Corruption);
    }
    let lower = index_prefix(&schema.name, def, &use_idx.prefix)?;
    let upper = prefix_successor(&lower);
    Ok(TableScanPlan {
        access: ScanAccess::IndexRanges {
            def_index: use_idx.def_index,
            equality_prefix: use_idx.prefix.clone(),
            bounds: vec![KeyRange {
                lower: Some(lower),
                upper,
            }],
        },
    })
}
