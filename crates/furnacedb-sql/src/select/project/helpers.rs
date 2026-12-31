//! Pure projection helpers: star expansion, alias substitution, ordering and Top-K.

use super::*;
use crate::select::views::CATALOG_COLS;

pub(super) fn expand_star(
    exp: &mut Vec<ExpItem>,
    tables: &[BoundTable],
    sample: Option<&Scope>,
    only_table: Option<&str>,
) -> Result<()> {
    if let Some(sample) = sample {
        for b in &sample.bindings {
            if let Some(ot) = only_table {
                if b.table != ot {
                    continue;
                }
            }
            exp.push(ExpItem {
                expr: None,
                alias: None,
                from_col: Some(FromCol {
                    table: b.table.clone(),
                    name: b.col.clone(),
                }),
            });
        }
        if let Some(ot) = only_table {
            if !sample.bindings.iter().any(|b| b.table == ot) {
                return Err(Error::NoSuchTable);
            }
        }
        return Ok(());
    }
    let mut any = false;
    for t in tables {
        if let Some(ot) = only_table {
            if t.alias != ot {
                continue;
            }
        }
        if let Some(schema) = &t.schema {
            for c in &schema.cols {
                exp.push(ExpItem {
                    expr: None,
                    alias: None,
                    from_col: Some(FromCol {
                        table: t.alias.clone(),
                        name: c.name.clone(),
                    }),
                });
                any = true;
            }
        } else {
            let cols: Vec<String> = if t.view_cols.is_empty() {
                CATALOG_COLS.iter().map(|s| s.to_string()).collect()
            } else {
                t.view_cols.clone()
            };
            for cn in cols {
                exp.push(ExpItem {
                    expr: None,
                    alias: None,
                    from_col: Some(FromCol {
                        table: t.alias.clone(),
                        name: cn,
                    }),
                });
                any = true;
            }
        }
    }
    if only_table.is_some() && !any {
        return Err(Error::NoSuchTable);
    }
    Ok(())
}

fn find_alias<'a>(aliases: &'a [AliasDef], name: &str) -> Option<&'a AliasDef> {
    aliases.iter().find(|a| a.name == name)
}

const MAX_ALIAS_DEPTH: usize = 64;
const MAX_SUBST_NODES: usize = 4096;

pub(super) fn subst_expr(e: &Expr, aliases: &[AliasDef]) -> Result<Expr> {
    let mut stack: Vec<String> = Vec::new();
    let mut budget = MAX_SUBST_NODES;
    subst_inner(e, aliases, &mut stack, &mut budget)
}

/// Substitute output aliases into GROUP BY / HAVING / ORDER BY expressions.
/// `budget` bounds the total number of nodes produced so a branching alias
/// definition (`a1 = a0 + a0`, `a2 = a1 + a1`, ...) cannot expand
/// exponentially, and `stack` bounds alias-chain recursion depth.
fn subst_inner(
    e: &Expr,
    aliases: &[AliasDef],
    stack: &mut Vec<String>,
    budget: &mut usize,
) -> Result<Expr> {
    if *budget == 0 {
        return Err(Error::NestingTooDeep);
    }
    *budget -= 1;
    match e {
        Expr::Column(c) => {
            if c.table.is_some() {
                return Ok(e.clone());
            }
            let Some(def) = find_alias(aliases, &c.name) else {
                return Ok(e.clone());
            };
            if stack.iter().any(|s| s == &c.name) {
                return Err(Error::CyclicAlias);
            }
            if stack.len() >= MAX_ALIAS_DEPTH {
                return Err(Error::NestingTooDeep);
            }
            stack.push(c.name.clone());
            let out = if let Some(pt) = &def.passthrough {
                Expr::Column(ColumnRef {
                    table: Some(pt.table.clone()),
                    name: pt.name.clone(),
                })
            } else {
                let inner = def.expr.as_ref().ok_or(Error::InternalError)?;
                let r = subst_inner(inner, aliases, stack, budget);
                match r {
                    Ok(v) => v,
                    Err(err) => {
                        stack.pop();
                        return Err(err);
                    }
                }
            };
            stack.pop();
            Ok(out)
        }
        Expr::Unary { op, expr } => Ok(Expr::Unary {
            op: *op,
            expr: Box::new(subst_inner(expr, aliases, stack, budget)?),
        }),
        Expr::Binary { op, left, right } => Ok(Expr::Binary {
            op: *op,
            left: Box::new(subst_inner(left, aliases, stack, budget)?),
            right: Box::new(subst_inner(right, aliases, stack, budget)?),
        }),
        Expr::Between { expr, lo, hi, not } => Ok(Expr::Between {
            expr: Box::new(subst_inner(expr, aliases, stack, budget)?),
            lo: Box::new(subst_inner(lo, aliases, stack, budget)?),
            hi: Box::new(subst_inner(hi, aliases, stack, budget)?),
            not: *not,
        }),
        Expr::InList { expr, list, not } => {
            let ne = subst_inner(expr, aliases, stack, budget)?;
            let mut nl: Vec<Expr> = Vec::with_capacity(list.len());
            for x in list {
                nl.push(subst_inner(x, aliases, stack, budget)?);
            }
            Ok(Expr::InList {
                expr: Box::new(ne),
                list: nl,
                not: *not,
            })
        }
        Expr::Func(f) => {
            let mut nl: Vec<Expr> = Vec::with_capacity(f.args.len());
            for x in &f.args {
                nl.push(subst_inner(x, aliases, stack, budget)?);
            }
            Ok(Expr::Func(FuncCall {
                name: f.name.clone(),
                args: nl,
            }))
        }
        Expr::Agg(a) => match &a.arg {
            None => Ok(e.clone()),
            Some(arg) => Ok(Expr::Agg(AggExpr {
                func: a.func,
                arg: Some(Box::new(subst_inner(arg, aliases, stack, budget)?)),
                star: a.star,
            })),
        },
        Expr::IsNull(inner) => Ok(Expr::IsNull(Box::new(subst_inner(
            inner, aliases, stack, budget,
        )?))),
        Expr::IsNotNull(inner) => Ok(Expr::IsNotNull(Box::new(subst_inner(
            inner, aliases, stack, budget,
        )?))),
        _ => Ok(e.clone()),
    }
}

pub(crate) fn resolve_order_keys(
    ob_exprs: &[Expr],
    ob_descs: &[bool],
    names: &[String],
    exp: &[ExpItem],
    agg_mode: bool,
) -> Result<(Vec<OrderKey>, Vec<bool>)> {
    let mut keys: Vec<OrderKey> = Vec::with_capacity(ob_exprs.len());
    let mut descs: Vec<bool> = Vec::with_capacity(ob_descs.len());
    for (i, ob) in ob_exprs.iter().enumerate() {
        let desc = ob_descs[i];
        if let Expr::Literal(Literal::Integer(ord)) = ob {
            if *ord < 1 || *ord > names.len() as i64 {
                return Err(Error::BadOrderBy);
            }
            keys.push(OrderKey::Output((*ord - 1) as usize));
            descs.push(desc);
            continue;
        }
        let mut matched: Option<usize> = None;
        if let Expr::Column(c) = ob {
            if c.table.is_none() {
                if let Some(ni) = names.iter().position(|n| n == &c.name) {
                    matched = Some(ni);
                }
            }
        }
        if matched.is_none() {
            for (ei, e) in exp.iter().enumerate() {
                if let Some(ee) = &e.expr {
                    if expr_eql(ob, ee) {
                        matched = Some(ei);
                        break;
                    }
                } else if let Some(fc) = &e.from_col {
                    if let Expr::Column(c) = ob {
                        if c.name == fc.name
                            && (c.table.is_none() || c.table.as_deref() == Some(fc.table.as_str()))
                        {
                            matched = Some(ei);
                            break;
                        }
                    }
                }
            }
        }
        if let Some(m) = matched {
            keys.push(OrderKey::Output(m));
            descs.push(desc);
            continue;
        }
        if agg_mode {
            return Err(Error::BadOrderBy);
        }
        if expr_has_agg(ob) {
            return Err(Error::BadOrderBy);
        }
        if matches!(ob, Expr::Star | Expr::TableStar(_)) {
            return Err(Error::BadOrderBy);
        }
        keys.push(OrderKey::ScopeExpr(ob.clone()));
        descs.push(desc);
    }
    Ok((keys, descs))
}

pub(super) fn out_type_of(v: &Value) -> OutType {
    match v {
        Value::Null => OutType::Null,
        Value::Integer(_) => OutType::Integer,
        Value::Real(_) => OutType::Real,
        Value::Text(_) => OutType::Text,
        Value::Blob(_) => OutType::Blob,
        Value::Vec(_) => OutType::Vec,
    }
}

pub(crate) fn order_compare(a: &WorkRow, b: &WorkRow, descs: &[bool]) -> Ordering {
    for ((ao, bo), &desc) in a.order.iter().zip(&b.order).zip(descs) {
        let c = compare_values(ao, bo);
        if c == Ordering::Equal {
            continue;
        }
        if desc {
            return c.reverse();
        }
        return c;
    }
    Ordering::Equal
}

fn less_idx(rows: &[WorkRow], descs: &[bool], a: usize, b: usize) -> bool {
    let ra = &rows[a];
    let rb = &rows[b];
    for ((ao, bo), &desc) in ra.order.iter().zip(&rb.order).zip(descs) {
        let c = compare_values(ao, bo);
        if c == Ordering::Equal {
            continue;
        }
        if desc {
            return c == Ordering::Greater;
        }
        return c == Ordering::Less;
    }
    a < b
}

pub(super) fn top_k_select(rows: &mut Vec<WorkRow>, descs: &[bool], k: usize) {
    let n = rows.len();
    if k == 0 || k >= n {
        return;
    }
    let mut heap: Vec<usize> = (0..k).collect();
    let mut i = k / 2;
    while i > 0 {
        i -= 1;
        sift_down_idx(rows, descs, &mut heap, i);
    }
    for j in k..n {
        if less_idx(rows, descs, j, heap[0]) {
            heap[0] = j;
            sift_down_idx(rows, descs, &mut heap, 0);
        }
    }
    heap.sort_by(|&a, &b| {
        if less_idx(rows, descs, a, b) {
            Ordering::Less
        } else if less_idx(rows, descs, b, a) {
            Ordering::Greater
        } else {
            Ordering::Equal
        }
    });
    let mut taken = vec![false; n];
    for &si in &heap {
        taken[si] = true;
    }
    let old = std::mem::take(rows);
    let mut opts: Vec<Option<WorkRow>> = old.into_iter().map(Some).collect();
    let mut tmp: Vec<WorkRow> = Vec::with_capacity(n);
    for &si in &heap {
        if let Some(w) = opts[si].take() {
            tmp.push(w);
        }
    }
    for (si, slot) in opts.iter_mut().enumerate() {
        if !taken[si] {
            if let Some(w) = slot.take() {
                tmp.push(w);
            }
        }
    }
    *rows = tmp;
}

fn sift_down_idx(rows: &[WorkRow], descs: &[bool], heap: &mut [usize], root: usize) {
    let mut i = root;
    loop {
        let l = i * 2 + 1;
        let r = l + 1;
        let mut worst = i;
        if l < heap.len() && less_idx(rows, descs, heap[worst], heap[l]) {
            worst = l;
        }
        if r < heap.len() && less_idx(rows, descs, heap[worst], heap[r]) {
            worst = r;
        }
        if worst == i {
            break;
        }
        heap.swap(i, worst);
        i = worst;
    }
}
