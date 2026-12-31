//! Grouping and aggregate evaluation (`GROUP BY`, `HAVING`, COUNT/SUM/MIN/MAX/AVG).

use std::cmp::Ordering;
use std::collections::HashMap;

use crate::error::{Error, Result};
use crate::eval::{
    and3, cmp_values, compare_values, eval_arith, eval_expr, eval_scalar_func, like_match, or3,
    to_bool,
};
use crate::lex::ascii_equal_fold;
use crate::parse::{AggExpr, AggFunc, BinOp, ColumnRef, Expr, Literal, UnOp};
use crate::scope::Scope;
use crate::value::Value;

use super::model::{ExpItem, WorkOut, WorkRow};

mod operator;
pub(crate) use operator::AggregateOperator;

pub(super) fn expr_has_agg(e: &Expr) -> bool {
    match e {
        Expr::Agg(_) => true,
        Expr::Unary { expr, .. } => expr_has_agg(expr),
        Expr::Binary { left, right, .. } => expr_has_agg(left) || expr_has_agg(right),
        Expr::Between { expr, lo, hi, .. } => {
            expr_has_agg(expr) || expr_has_agg(lo) || expr_has_agg(hi)
        }
        Expr::InList { expr, list, .. } => expr_has_agg(expr) || list.iter().any(expr_has_agg),
        Expr::Func(f) => f.args.iter().any(expr_has_agg),
        Expr::IsNull(x) => expr_has_agg(x),
        Expr::IsNotNull(x) => expr_has_agg(x),
        Expr::Literal(_) | Expr::Column(_) | Expr::Star | Expr::TableStar(_) => false,
    }
}

pub(super) fn expr_eql(a: &Expr, b: &Expr) -> bool {
    match (a, b) {
        (Expr::Literal(x), Expr::Literal(y)) => match (x, y) {
            (Literal::Null, Literal::Null) => true,
            (Literal::Integer(x), Literal::Integer(y)) => x == y,
            (Literal::Real(x), Literal::Real(y)) => x == y,
            (Literal::Text(x), Literal::Text(y)) => x == y,
            (Literal::Blob(x), Literal::Blob(y)) => x == y,
            _ => false,
        },
        (Expr::Column(x), Expr::Column(y)) => x.table == y.table && x.name == y.name,
        (Expr::Star, Expr::Star) => true,
        (Expr::TableStar(x), Expr::TableStar(y)) => x == y,
        (Expr::Unary { op: ox, expr: ex }, Expr::Unary { op: oy, expr: ey }) => {
            ox == oy && expr_eql(ex, ey)
        }
        (
            Expr::Binary {
                op: ox,
                left: lx,
                right: rx,
            },
            Expr::Binary {
                op: oy,
                left: ly,
                right: ry,
            },
        ) => ox == oy && expr_eql(lx, ly) && expr_eql(rx, ry),
        (Expr::IsNull(x), Expr::IsNull(y)) => expr_eql(x, y),
        (Expr::IsNotNull(x), Expr::IsNotNull(y)) => expr_eql(x, y),
        (
            Expr::Between {
                expr: ex,
                lo: lx,
                hi: hx,
                not: nx,
            },
            Expr::Between {
                expr: ey,
                lo: ly,
                hi: hy,
                not: ny,
            },
        ) => nx == ny && expr_eql(ex, ey) && expr_eql(lx, ly) && expr_eql(hx, hy),
        (
            Expr::InList {
                expr: ex,
                list: lx,
                not: nx,
            },
            Expr::InList {
                expr: ey,
                list: ly,
                not: ny,
            },
        ) => {
            nx == ny
                && lx.len() == ly.len()
                && expr_eql(ex, ey)
                && lx.iter().zip(ly.iter()).all(|(a, b)| expr_eql(a, b))
        }
        (Expr::Func(x), Expr::Func(y)) => {
            ascii_equal_fold(&x.name, &y.name)
                && x.args.len() == y.args.len()
                && x.args
                    .iter()
                    .zip(y.args.iter())
                    .all(|(a, b)| expr_eql(a, b))
        }
        (Expr::Agg(x), Expr::Agg(y)) => {
            if x.func != y.func || x.star != y.star {
                return false;
            }
            match (&x.arg, &y.arg) {
                (None, None) => true,
                (Some(ax), Some(ay)) => expr_eql(ax, ay),
                _ => false,
            }
        }
        _ => false,
    }
}

// ---- aggregation ----

#[derive(Clone)]
pub(crate) struct AggState {
    count: u64,
    rows: u64,
    sum: f64,
    has_min_max: bool,
    min: Value,
    max: Value,
}

fn new_agg_state() -> AggState {
    AggState {
        count: 0,
        rows: 0,
        sum: 0.0,
        has_min_max: false,
        min: Value::Null,
        max: Value::Null,
    }
}

pub(crate) struct Group {
    pub(crate) keys: Vec<Value>,
    pub(crate) members: Vec<usize>,
    pub(crate) states: Vec<AggState>,
}

fn collect_aggs(e: &Expr, out: &mut Vec<Expr>) {
    match e {
        Expr::Agg(_) => out.push(e.clone()),
        Expr::Unary { expr, .. } => collect_aggs(expr, out),
        Expr::Binary { left, right, .. } => {
            collect_aggs(left, out);
            collect_aggs(right, out);
        }
        Expr::Between { expr, lo, hi, .. } => {
            collect_aggs(expr, out);
            collect_aggs(lo, out);
            collect_aggs(hi, out);
        }
        Expr::InList { expr, list, .. } => {
            collect_aggs(expr, out);
            for x in list {
                collect_aggs(x, out);
            }
        }
        Expr::Func(f) => {
            for x in &f.args {
                collect_aggs(x, out);
            }
        }
        Expr::IsNull(x) => collect_aggs(x, out),
        Expr::IsNotNull(x) => collect_aggs(x, out),
        _ => {}
    }
}

fn group_key_index(e: &Expr, gkeys: &[Expr]) -> Option<usize> {
    gkeys.iter().position(|k| expr_eql(e, k))
}

fn require_grouped_expr(e: &Expr, gkeys: &[Expr]) -> Result<()> {
    match e {
        Expr::Agg(_) => Ok(()),
        Expr::Column(_) => {
            if group_key_index(e, gkeys).is_none() {
                return Err(Error::NotGrouped);
            }
            Ok(())
        }
        Expr::Literal(_) => Ok(()),
        Expr::Unary { expr, .. } => require_grouped_expr(expr, gkeys),
        Expr::Binary { left, right, .. } => {
            require_grouped_expr(left, gkeys)?;
            require_grouped_expr(right, gkeys)
        }
        Expr::Between { expr, lo, hi, .. } => {
            require_grouped_expr(expr, gkeys)?;
            require_grouped_expr(lo, gkeys)?;
            require_grouped_expr(hi, gkeys)
        }
        Expr::InList { expr, list, .. } => {
            require_grouped_expr(expr, gkeys)?;
            for x in list {
                require_grouped_expr(x, gkeys)?;
            }
            Ok(())
        }
        Expr::Func(f) => {
            for x in &f.args {
                require_grouped_expr(x, gkeys)?;
            }
            Ok(())
        }
        Expr::IsNull(x) => require_grouped_expr(x, gkeys),
        Expr::IsNotNull(x) => require_grouped_expr(x, gkeys),
        Expr::Star | Expr::TableStar(_) => Err(Error::NotGrouped),
    }
}

/// Validated aggregate metadata reused by legacy and streaming paths.
pub(crate) struct AggregatePlan {
    pub(crate) keys: Vec<Expr>,
    pub(crate) agg_items: Vec<Expr>,
}

/// Validates GROUP BY keys/aggregate placement and collects aggregate calls.
///
/// Mirrors the legacy validation order: collect aggregates from the select
/// list then HAVING, normalize ordinal GROUP BY keys, reject nested/ungrouped
/// expressions. Returns an error rather than partially mutating state.
pub(crate) fn build_aggregate_plan(
    exp: &[ExpItem],
    gkeys: &[Expr],
    having: Option<&Expr>,
) -> Result<AggregatePlan> {
    let mut agg_items: Vec<Expr> = Vec::new();
    for e in exp {
        if let Some(expr) = &e.expr {
            collect_aggs(expr, &mut agg_items);
        }
    }
    if let Some(h) = having {
        collect_aggs(h, &mut agg_items);
    }
    let mut keys: Vec<Expr> = Vec::with_capacity(gkeys.len());
    for gk in gkeys {
        if let Expr::Literal(Literal::Integer(ord)) = gk {
            if *ord < 1 || *ord > exp.len() as i64 {
                return Err(Error::BadGroupBy);
            }
            let Some(tgt) = exp[(*ord - 1) as usize].expr.as_ref() else {
                return Err(Error::BadGroupBy);
            };
            if expr_has_agg(tgt) {
                return Err(Error::BadGroupBy);
            }
            keys.push(tgt.clone());
        } else {
            if expr_has_agg(gk) {
                return Err(Error::NestedAggregate);
            }
            keys.push(gk.clone());
        }
    }
    for e in exp {
        if let Some(fc) = &e.from_col {
            let tmp = Expr::Column(ColumnRef {
                table: Some(fc.table.clone()),
                name: fc.name.clone(),
            });
            require_grouped_expr(&tmp, &keys)?;
        } else if let Some(expr) = &e.expr {
            require_grouped_expr(expr, &keys)?;
        }
    }
    Ok(AggregatePlan { keys, agg_items })
}

/// Emits one WorkRow per surviving group (applying HAVING in group order).
pub(crate) fn emit_group_rows(
    exp: &[ExpItem],
    having: Option<&Expr>,
    keys: &[Expr],
    agg_items: &[Expr],
    groups: &[Group],
) -> Result<Vec<WorkRow>> {
    let mut wrows: Vec<WorkRow> = Vec::with_capacity(groups.len());
    for gr in groups {
        let mut vals: Vec<Value> = Vec::with_capacity(exp.len());
        for e in exp {
            if let Some(fc) = &e.from_col {
                let tmp = Expr::Column(ColumnRef {
                    table: Some(fc.table.clone()),
                    name: fc.name.clone(),
                });
                let Some(keyi) = group_key_index(&tmp, keys) else {
                    return Err(Error::NotGrouped);
                };
                vals.push(gr.keys[keyi].clone());
            } else {
                let expr = e.expr.as_ref().ok_or(Error::UnsupportedInAggregate)?;
                vals.push(eval_group_expr(expr, gr, keys, agg_items)?);
            }
        }
        if let Some(h) = having {
            let hv = eval_group_expr(h, gr, keys, agg_items)?;
            let b = to_bool(&hv)?;
            if !b.unwrap_or(false) {
                continue;
            }
        }
        wrows.push(WorkRow {
            scope: Scope::new(),
            vals,
            order: Vec::new(),
        });
    }
    Ok(wrows)
}

pub(super) fn aggregate(
    exp: &[ExpItem],
    names: Vec<String>,
    gkeys: &[Expr],
    having: Option<&Expr>,
    rows: &[Scope],
) -> Result<WorkOut> {
    let AggregatePlan { keys, agg_items } = build_aggregate_plan(exp, gkeys, having)?;
    let mut groups: Vec<Group> = Vec::new();
    let mut gindex: HashMap<Vec<u8>, usize> = HashMap::new();
    for (ri, scope) in rows.iter().enumerate() {
        let mut kv: Vec<Value> = Vec::with_capacity(keys.len());
        for gk in &keys {
            kv.push(eval_expr(gk, scope)?);
        }
        let mut enc = Vec::new();
        for v in &kv {
            v.hash_into(&mut enc);
        }
        let gi = if let Some(&g) = gindex.get(&enc) {
            g
        } else {
            let gi = groups.len();
            gindex.insert(enc, gi);
            let states = (0..agg_items.len()).map(|_| new_agg_state()).collect();
            groups.push(Group {
                keys: kv,
                members: Vec::new(),
                states,
            });
            gi
        };
        groups[gi].members.push(ri);
    }
    if groups.is_empty() && keys.is_empty() && !agg_items.is_empty() {
        let states = (0..agg_items.len()).map(|_| new_agg_state()).collect();
        groups.push(Group {
            keys: Vec::new(),
            members: Vec::new(),
            states,
        });
    }
    for gr in groups.iter_mut() {
        for (ai, agg_expr) in agg_items.iter().enumerate() {
            let Expr::Agg(a) = agg_expr else {
                continue;
            };
            let (states, members) = (&mut gr.states, &gr.members);
            accum_agg(a, &mut states[ai], members, rows)?;
        }
    }
    let rows = emit_group_rows(exp, having, &keys, &agg_items, &groups)?;
    Ok(WorkOut {
        names,
        rows,
        agg: true,
        order_keys: Vec::new(),
        order_descs: Vec::new(),
    })
}

fn accumulate_value(a: &AggExpr, st: &mut AggState, v: Value) -> Result<()> {
    if v.is_null() {
        return Ok(());
    }
    st.count += 1;
    match a.func {
        AggFunc::Count => {}
        AggFunc::Sum | AggFunc::Avg => {
            let f = match &v {
                Value::Integer(x) => *x as f64,
                Value::Real(x) => *x,
                _ => return Err(Error::TypeMismatch),
            };
            st.sum += f;
        }
        AggFunc::Min => {
            if !st.has_min_max || compare_values(&v, &st.min) == Ordering::Less {
                st.min = v;
            }
            st.has_min_max = true;
        }
        AggFunc::Max => {
            if !st.has_min_max || compare_values(&v, &st.max) == Ordering::Greater {
                st.max = v;
            }
            st.has_min_max = true;
        }
    }
    Ok(())
}

/// Incrementally accumulates one row into one aggregate state (pipeline path).
pub(crate) fn accumulate_row_agg(a: &AggExpr, st: &mut AggState, scope: &Scope) -> Result<()> {
    if a.star {
        st.rows += 1;
        return Ok(());
    }
    let arg = a.arg.as_ref().ok_or(Error::InternalError)?;
    let v = eval_expr(arg, scope)?;
    accumulate_value(a, st, v)
}

fn accum_agg(a: &AggExpr, st: &mut AggState, members: &[usize], rows: &[Scope]) -> Result<()> {
    if a.star {
        st.rows += members.len() as u64;
        return Ok(());
    }
    let arg = a.arg.as_ref().ok_or(Error::InternalError)?;
    for &mi in members {
        let v = eval_expr(arg, &rows[mi])?;
        accumulate_value(a, st, v)?;
    }
    Ok(())
}

fn agg_result(a: &AggExpr, st: &AggState) -> Result<Value> {
    match a.func {
        AggFunc::Count => {
            if a.star {
                Ok(Value::Integer(st.rows as i64))
            } else {
                Ok(Value::Integer(st.count as i64))
            }
        }
        AggFunc::Sum => {
            if st.count == 0 {
                Ok(Value::Null)
            } else {
                Ok(Value::Real(st.sum))
            }
        }
        AggFunc::Avg => {
            if st.count == 0 {
                Ok(Value::Null)
            } else {
                Ok(Value::Real(st.sum / st.count as f64))
            }
        }
        AggFunc::Min => {
            if !st.has_min_max {
                Ok(Value::Null)
            } else {
                Ok(st.min.clone())
            }
        }
        AggFunc::Max => {
            if !st.has_min_max {
                Ok(Value::Null)
            } else {
                Ok(st.max.clone())
            }
        }
    }
}

fn eval_group_expr(e: &Expr, gr: &Group, gkeys: &[Expr], agg_items: &[Expr]) -> Result<Value> {
    match e {
        Expr::Agg(a) => {
            let Some(i) = agg_items.iter().position(|it| expr_eql(it, e)) else {
                return Err(Error::InternalError);
            };
            agg_result(a, &gr.states[i])
        }
        Expr::Column(_) => {
            let Some(gi) = group_key_index(e, gkeys) else {
                return Err(Error::NotGrouped);
            };
            Ok(gr.keys[gi].clone())
        }
        Expr::Literal(lit) => Ok(crate::value::value_from_literal(lit)),
        Expr::Unary { op, expr } => {
            let v = eval_group_expr(expr, gr, gkeys, agg_items)?;
            match op {
                UnOp::Not => {
                    let b = to_bool(&v)?;
                    match b {
                        None => Ok(Value::Null),
                        Some(true) => Ok(Value::Integer(0)),
                        Some(false) => Ok(Value::Integer(1)),
                    }
                }
                UnOp::Neg => match v {
                    Value::Integer(x) => {
                        if x == i64::MIN {
                            Err(Error::Overflow)
                        } else {
                            Ok(Value::Integer(-x))
                        }
                    }
                    Value::Real(x) => Ok(Value::Real(-x)),
                    Value::Null => Ok(Value::Null),
                    _ => Err(Error::TypeMismatch),
                },
            }
        }
        Expr::Binary { op, left, right } => {
            if *op == BinOp::And || *op == BinOp::Or {
                let lv = eval_group_expr(left, gr, gkeys, agg_items)?;
                let rv = eval_group_expr(right, gr, gkeys, agg_items)?;
                let lb = to_bool(&lv)?;
                let rb = to_bool(&rv)?;
                let out = if *op == BinOp::And {
                    and3(lb, rb)
                } else {
                    or3(lb, rb)
                };
                return Ok(match out {
                    None => Value::Null,
                    Some(true) => Value::Integer(1),
                    Some(false) => Value::Integer(0),
                });
            }
            let lv = eval_group_expr(left, gr, gkeys, agg_items)?;
            let rv = eval_group_expr(right, gr, gkeys, agg_items)?;
            match op {
                BinOp::Add | BinOp::Sub | BinOp::Mul | BinOp::Div | BinOp::Mod => {
                    eval_arith(*op, &lv, &rv)
                }
                BinOp::Concat => {
                    if lv.is_null() || rv.is_null() {
                        return Ok(Value::Null);
                    }
                    match (&lv, &rv) {
                        (Value::Text(a), Value::Text(b)) => {
                            let mut out = Vec::with_capacity(a.len() + b.len());
                            out.extend_from_slice(a);
                            out.extend_from_slice(b);
                            Ok(Value::Text(out))
                        }
                        _ => Err(Error::TypeMismatch),
                    }
                }
                BinOp::Eq | BinOp::Neq | BinOp::Lt | BinOp::Lte | BinOp::Gt | BinOp::Gte => {
                    let r = cmp_values(&lv, &rv, *op)?;
                    Ok(match r {
                        None => Value::Null,
                        Some(true) => Value::Integer(1),
                        Some(false) => Value::Integer(0),
                    })
                }
                BinOp::Like | BinOp::NotLike => {
                    if lv.is_null() || rv.is_null() {
                        return Ok(Value::Null);
                    }
                    match (&lv, &rv) {
                        (Value::Text(s), Value::Text(pat)) => {
                            let m = like_match(s, pat);
                            let res = if *op == BinOp::NotLike { !m } else { m };
                            Ok(Value::Integer(if res { 1 } else { 0 }))
                        }
                        _ => Err(Error::TypeMismatch),
                    }
                }
                _ => Err(Error::UnsupportedOperator),
            }
        }
        Expr::IsNull(inner) => {
            let v = eval_group_expr(inner, gr, gkeys, agg_items)?;
            Ok(Value::Integer(if v.is_null() { 1 } else { 0 }))
        }
        Expr::IsNotNull(inner) => {
            let v = eval_group_expr(inner, gr, gkeys, agg_items)?;
            Ok(Value::Integer(if v.is_null() { 0 } else { 1 }))
        }
        Expr::Between { expr, lo, hi, not } => {
            let v = eval_group_expr(expr, gr, gkeys, agg_items)?;
            let lo = eval_group_expr(lo, gr, gkeys, agg_items)?;
            let hi = eval_group_expr(hi, gr, gkeys, agg_items)?;
            let ge = cmp_values(&v, &lo, BinOp::Gte)?;
            let le = cmp_values(&v, &hi, BinOp::Lte)?;
            let r = and3(ge, le);
            match r {
                None => Ok(Value::Null),
                Some(b) => Ok(Value::Integer(if b != *not { 1 } else { 0 })),
            }
        }
        Expr::InList { expr, list, not } => {
            let v = eval_group_expr(expr, gr, gkeys, agg_items)?;
            let mut null_seen = v.is_null();
            for item in list {
                let iv = eval_group_expr(item, gr, gkeys, agg_items)?;
                if iv.is_null() {
                    null_seen = true;
                    continue;
                }
                if v.is_null() {
                    continue;
                }
                let eq = cmp_values(&v, &iv, BinOp::Eq)?;
                if eq == Some(true) {
                    return Ok(Value::Integer(if *not { 0 } else { 1 }));
                }
            }
            if null_seen {
                return Ok(Value::Null);
            }
            Ok(Value::Integer(if *not { 1 } else { 0 }))
        }
        Expr::Func(f) => {
            let mut evaled: Vec<Value> = Vec::with_capacity(f.args.len());
            for a in &f.args {
                evaled.push(eval_group_expr(a, gr, gkeys, agg_items)?);
            }
            eval_scalar_func(&f.name, &evaled)
        }
        Expr::Star | Expr::TableStar(_) => Err(Error::UnsupportedInAggregate),
    }
}
