//! Shared logical query plan nodes and stable EXPLAIN rendering.
//!
//! The pipeline plans and renders through this single tree so `EXPLAIN`,
//! `EXPLAIN ANALYZE` and actual execution cannot drift. Simple single-table
//! scan plans retain the compact one-line access format; plans with joins or
//! blocking/limit/aggregate operators render as a root-first tree with two
//! spaces per nesting level.

use crate::error::{Error, Result};
use crate::parse::{AggExpr, AggFunc, BinOp, ColumnRef, Expr, FuncCall, Literal, UnOp};
use crate::value::{render_literal, value_from_literal, TableSchema};
use crate::vec_glue::{self, Quant};

use super::scan::{ScanAccess, SingleTableAccess};

/// One rendered scan leaf: access line plus optional skip-index line.
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct ScanNode {
    pub(crate) line: String,
    pub(crate) skip_index: Option<String>,
}

/// Logical operator tree (root first when rendered).
#[derive(Clone, Debug, PartialEq)]
pub(crate) enum PlanNode {
    Scan(ScanNode),
    Filter {
        predicate: String,
        input: Box<PlanNode>,
    },
    Project {
        cols: String,
        input: Box<PlanNode>,
    },
    Aggregate {
        groups: String,
        input: Box<PlanNode>,
    },
    Sort {
        keys: String,
        input: Box<PlanNode>,
    },
    Distinct {
        input: Box<PlanNode>,
    },
    Limit {
        limit: Option<u64>,
        offset: u64,
        input: Box<PlanNode>,
    },
    Join {
        label: String,
        left: Box<PlanNode>,
        right: Box<PlanNode>,
    },
}

/// Complete logical plan for one SELECT.
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct QueryPlan {
    pub(crate) root: PlanNode,
}

impl QueryPlan {
    pub(crate) fn render_lines(&self) -> Vec<String> {
        let mut out = Vec::new();
        if let Some((line, skip)) = compact_scan(&self.root) {
            out.push(line);
            if let Some(skip) = skip {
                out.push(skip);
            }
            return out;
        }
        self.root.render_at(0, &mut out);
        out
    }
}

/// Collapses chains of Filter/Project over one Scan into the legacy compact
/// access format (no joins/blocking/limit operators).
fn compact_scan(node: &PlanNode) -> Option<(String, Option<String>)> {
    match node {
        PlanNode::Scan(scan) => Some((scan.line.clone(), scan.skip_index.clone())),
        PlanNode::Filter { input, .. } | PlanNode::Project { input, .. } => compact_scan(input),
        _ => None,
    }
}

impl PlanNode {
    fn render_at(&self, indent: usize, out: &mut Vec<String>) {
        let pad = " ".repeat(indent);
        match self {
            PlanNode::Scan(scan) => {
                out.push(format!("{pad}{}", scan.line));
                if let Some(skip) = &scan.skip_index {
                    out.push(format!("{pad}  {skip}"));
                }
            }
            PlanNode::Filter { predicate, input } => {
                out.push(format!("{pad}Filter [{predicate}]"));
                input.render_at(indent + 2, out);
            }
            PlanNode::Project { cols, input } => {
                out.push(format!("{pad}Project [{cols}]"));
                input.render_at(indent + 2, out);
            }
            PlanNode::Aggregate { groups, input } => {
                out.push(format!("{pad}Aggregate [groups={groups}]"));
                input.render_at(indent + 2, out);
            }
            PlanNode::Sort { keys, input } => {
                out.push(format!("{pad}Sort [keys={keys}]"));
                input.render_at(indent + 2, out);
            }
            PlanNode::Distinct { input } => {
                out.push(format!("{pad}Distinct"));
                input.render_at(indent + 2, out);
            }
            PlanNode::Limit {
                limit,
                offset,
                input,
            } => {
                let lim = limit
                    .map(|v| v.to_string())
                    .unwrap_or_else(|| "ALL".to_string());
                out.push(format!("{pad}Limit [limit={lim} offset={offset}]"));
                input.render_at(indent + 2, out);
            }
            PlanNode::Join { label, left, right } => {
                out.push(format!("{pad}{label}"));
                left.render_at(indent + 2, out);
                right.render_at(indent + 2, out);
            }
        }
    }
}

fn binary_op_str(op: BinOp) -> &'static str {
    match op {
        BinOp::Add => "+",
        BinOp::Sub => "-",
        BinOp::Mul => "*",
        BinOp::Div => "/",
        BinOp::Mod => "%",
        BinOp::Concat => "||",
        BinOp::Eq => "=",
        BinOp::Neq => "!=",
        BinOp::Lt => "<",
        BinOp::Lte => "<=",
        BinOp::Gt => ">",
        BinOp::Gte => ">=",
        BinOp::And => "AND",
        BinOp::Or => "OR",
        BinOp::Like => "LIKE",
        BinOp::NotLike => "NOT LIKE",
    }
}

/// Stable, readable rendering of expressions used in plan nodes.
pub(crate) fn render_column(c: &ColumnRef) -> String {
    match &c.table {
        Some(t) => format!("{t}.{}", c.name),
        None => c.name.clone(),
    }
}

fn render_func(f: &FuncCall) -> String {
    let args: Vec<String> = f.args.iter().map(render_expr).collect();
    format!("{}({})", f.name, args.join(", "))
}

fn render_agg(a: &AggExpr) -> String {
    let name = match a.func {
        AggFunc::Count => "COUNT",
        AggFunc::Sum => "SUM",
        AggFunc::Min => "MIN",
        AggFunc::Max => "MAX",
        AggFunc::Avg => "AVG",
    };
    if a.star {
        return format!("{name}(*)");
    }
    match &a.arg {
        Some(arg) => format!("{name}({})", render_expr(arg)),
        None => format!("{name}()"),
    }
}

/// Renders an expression to a stable, single-line SQL-ish representation.
pub(crate) fn render_expr(e: &Expr) -> String {
    match e {
        Expr::Literal(lit) => match lit {
            Literal::Null => "NULL".to_string(),
            Literal::Integer(x) => x.to_string(),
            Literal::Real(x) => format!("{x}"),
            Literal::Text(s) => {
                render_literal(&value_from_literal(lit)).unwrap_or_else(|_| s.clone())
            }
            Literal::Blob(b) => render_literal(&value_from_literal(lit))
                .unwrap_or_else(|_| format!("X'{}'", b.len())),
        },
        Expr::Column(c) => render_column(c),
        Expr::Star => "*".to_string(),
        Expr::TableStar(t) => format!("{t}.*"),
        Expr::Unary { op, expr } => match op {
            UnOp::Neg => format!("-{}", render_expr(expr)),
            UnOp::Not => format!("NOT {}", render_expr(expr)),
        },
        Expr::Binary { op, left, right } => format!(
            "{} {} {}",
            render_expr(left),
            binary_op_str(*op),
            render_expr(right)
        ),
        Expr::IsNull(inner) => format!("{} IS NULL", render_expr(inner)),
        Expr::IsNotNull(inner) => format!("{} IS NOT NULL", render_expr(inner)),
        Expr::Between { expr, lo, hi, not } => format!(
            "{} {}BETWEEN {} AND {}",
            render_expr(expr),
            if *not { "NOT " } else { "" },
            render_expr(lo),
            render_expr(hi)
        ),
        Expr::InList { expr, list, not } => {
            let items: Vec<String> = list.iter().map(render_expr).collect();
            format!(
                "{} {}IN ({})",
                render_expr(expr),
                if *not { "NOT " } else { "" },
                items.join(", ")
            )
        }
        Expr::Func(f) => render_func(f),
        Expr::Agg(a) => render_agg(a),
    }
}

/// Formats the access-path line shared by the pipeline plan and EXPLAIN.
pub(crate) fn scan_access_line(
    schema: &TableSchema,
    alias: &str,
    access: &SingleTableAccess,
    where_clause: Option<&Expr>,
) -> Result<String> {
    if let Some(plan) = &access.scan {
        match &plan.access {
            ScanAccess::PkPoints(keys) => {
                if keys.len() == 1 {
                    return Ok(format!("PkPointScan ON {alias}"));
                }
                return Ok(format!("PkPointScan ON {alias} ({} keys)", keys.len()));
            }
            ScanAccess::PkRanges(_) => {
                return Ok(match where_clause {
                    Some(w) => format!("PkRangeScan ON {alias} [{}]", render_expr(w)),
                    None => format!("PkRangeScan ON {alias}"),
                });
            }
            ScanAccess::IndexRanges { def_index, .. } => {
                let def = schema.indexes.get(*def_index).ok_or(Error::InternalError)?;
                return Ok(match where_clause {
                    Some(w) => format!(
                        "IndexRangeScan {} ON {alias} [{}]",
                        def.name,
                        render_expr(w)
                    ),
                    None => format!("IndexRangeScan {} ON {alias}", def.name),
                });
            }
        }
    }
    if let Some(use_idx) = &access.index {
        let def = schema
            .indexes
            .get(use_idx.def_index)
            .ok_or(Error::InternalError)?;
        let cols = def
            .cols
            .iter()
            .take(use_idx.nprefix)
            .cloned()
            .collect::<Vec<_>>()
            .join(", ");
        return Ok(format!("Index Seek {} ON {} ({})", def.name, alias, cols));
    }
    if let Some(vu) = &access.vector {
        let def = schema
            .indexes
            .get(vu.def_index)
            .ok_or(Error::InternalError)?;
        let vd = def.vector.as_ref().ok_or(Error::InternalError)?;
        let col0 = def.cols.first().cloned().unwrap_or_default();
        let mut line = format!(
            "Vector IVF {} ON {} ({}, metric {}, nprobe {}/{}",
            def.name,
            alias,
            col0,
            vec_glue::metric_name(vd.metric),
            vd.nprobe,
            vd.lists
        );
        if vd.quant != Quant::None {
            line.push_str(", quant ");
            line.push_str(vec_glue::quant_name(vd.quant));
        }
        line.push(')');
        return Ok(line);
    }
    Ok(format!("Seq Scan on {alias}"))
}
