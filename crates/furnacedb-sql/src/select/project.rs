//! SELECT projection, aliases, ORDER BY, DISTINCT and LIMIT handling.

use std::cmp::Ordering;
use std::collections::HashSet;

use furnacedb_txn as txn;

use crate::error::{translate_txn_err, Error, Result};
use crate::eval::{compare_values, eval_expr};
use crate::exec::SQL;
use crate::parse::{
    AggExpr, ColumnRef, Expr, FuncCall, Literal, Select, SelectItem, SelectLock,
    SelectLockStrength, SelectLockWait,
};
use crate::scope::{resolve_col, Scope};
use crate::value::{row_key, Column, OutType, ResultSet, Value};

use super::aggregate::{aggregate, expr_eql, expr_has_agg};
use super::model::{
    AliasDef, BoundTable, ExpItem, FromCol, LockTarget, OrderKey, WorkOut, WorkRow,
};
use super::CATALOG_VIEW_COLS;

impl SQL {
    pub(super) fn project(
        &mut self,
        sel: &Select,
        tables: &[BoundTable],
        rows: Vec<Scope>,
    ) -> Result<WorkOut> {
        let mut exp: Vec<ExpItem> = Vec::with_capacity(sel.items.len());
        {
            let sample = rows.first();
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
        let mut lock: Option<LockTarget> = None;
        let lock_spec = sel.lock.or_else(|| {
            sel.for_update.then_some(SelectLock {
                strength: SelectLockStrength::Update,
                wait: SelectLockWait::NoWait,
            })
        });
        if let Some(spec) = lock_spec {
            if !self.in_transaction() {
                return Err(Error::NoTransaction);
            }
            if sel.distinct {
                return Err(Error::ForUpdateUnsupported);
            }
            if tables.len() != 1 {
                return Err(Error::ForUpdateUnsupported);
            }
            if sel.from.len() != 1 || !sel.from[0].joins.is_empty() {
                return Err(Error::ForUpdateUnsupported);
            }
            let bt = &tables[0];
            let Some(schema) = &bt.schema else {
                return Err(Error::ForUpdateUnsupported);
            };
            if need_agg {
                return Err(Error::ForUpdateUnsupported);
            }
            lock = Some(LockTarget {
                table: schema.name.clone(),
                pk: schema.pk_index,
                spec,
                range_prefix: bt.lock_range.clone(),
            });
        }
        if !need_agg {
            let mut skip_range = false;
            if let Some(lock) = &lock {
                if let Some(pfx) = &lock.range_prefix {
                    let wait = crate::parse::kv_lock_wait(lock.spec.wait);
                    let Some(t) = self.txn_mut() else {
                        return Err(Error::Corruption);
                    };
                    // Gap/predicate lock: shared range over the scanned index
                    // prefix, conflicting with writes/inserts whose index key
                    // falls inside this range.
                    match t.lock_table_prefix(
                        lock.table.as_bytes(),
                        pfx,
                        furnacedb_kv::LockMode::Shared,
                        wait,
                    ) {
                        Ok(()) => {}
                        Err(txn::Error::LockConflict)
                            if lock.spec.wait == SelectLockWait::SkipLocked =>
                        {
                            skip_range = true;
                        }
                        Err(err) => return Err(translate_txn_err(err)),
                    }
                }
            }
            let mut wrows: Vec<WorkRow> = Vec::with_capacity(rows.len());
            for scope in &rows {
                if let Some(lock) = &lock {
                    if skip_range {
                        continue;
                    }
                    if lock.pk < 0 || lock.pk as usize >= scope.bindings.len() {
                        return Err(Error::Corruption);
                    }
                    let kk = row_key(&lock.table, &scope.bindings[lock.pk as usize].val)?;
                    let Some(t) = self.txn_mut() else {
                        return Err(Error::Corruption);
                    };
                    let mode = match lock.spec.strength {
                        SelectLockStrength::Update => furnacedb_kv::LockMode::Exclusive,
                        SelectLockStrength::Share => furnacedb_kv::LockMode::Shared,
                    };
                    let wait = crate::parse::kv_lock_wait(lock.spec.wait);
                    match t.lock_table_row(lock.table.as_bytes(), &kk, mode, wait) {
                        Ok(()) => {}
                        Err(txn::Error::LockConflict)
                            if lock.spec.wait == SelectLockWait::SkipLocked =>
                        {
                            continue;
                        }
                        Err(err) => return Err(translate_txn_err(err)),
                    }
                }
                let mut vals: Vec<Value> = Vec::with_capacity(exp.len());
                for e in &exp {
                    if let Some(fc) = &e.from_col {
                        let v = resolve_col(scope, Some(&fc.table), &fc.name)?;
                        vals.push(v);
                    } else {
                        let expr = e.expr.as_ref().ok_or(Error::InternalError)?;
                        vals.push(eval_expr(expr, scope)?);
                    }
                }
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
        let mut cols: Vec<Column> = Vec::with_capacity(names.len());
        for name in names {
            cols.push(Column {
                name,
                otype: OutType::Null,
            });
        }
        let mut frows: Vec<Vec<Value>> = Vec::with_capacity(end - start);
        for row in rows.iter_mut().take(end).skip(start) {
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
}

fn expand_star(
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
                CATALOG_VIEW_COLS.iter().map(|s| s.to_string()).collect()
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

fn subst_expr(e: &Expr, aliases: &[AliasDef]) -> Result<Expr> {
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

fn resolve_order_keys(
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

fn out_type_of(v: &Value) -> OutType {
    match v {
        Value::Null => OutType::Null,
        Value::Integer(_) => OutType::Integer,
        Value::Real(_) => OutType::Real,
        Value::Text(_) => OutType::Text,
        Value::Blob(_) => OutType::Blob,
        Value::Vec(_) => OutType::Vec,
    }
}

fn order_compare(a: &WorkRow, b: &WorkRow, descs: &[bool]) -> Ordering {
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

fn top_k_select(rows: &mut Vec<WorkRow>, descs: &[bool], k: usize) {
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
