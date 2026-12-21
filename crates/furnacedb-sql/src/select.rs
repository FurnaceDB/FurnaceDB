//! SELECT execution: table binding, joins, projection, aliases, grouping,
//! aggregation, ordering/limits, planning, EXPLAIN and catalog views.
//!
//! 对应 Go: `sql/sql_exec.go` 的 SELECT / 聚合 / 规划 / 渲染部分
//! 对应 Zig: `src/sql/sql_exec.zig`
//! 对应 Zig: `src/sql/sql_exec.zig`

use std::cmp::Ordering;
use std::collections::{HashMap, HashSet};
use std::time::Instant;

use crate::error::{translate_txn_err, Error, Result};
use crate::eval::{
    and3, cmp_values, compare_values, eval_arith, eval_expr, eval_scalar_func, eval_where,
    like_match, or3, to_bool, vec_distance_func,
};
use crate::exec::SQL;
use crate::lex::ascii_equal_fold;
use crate::parse::{
    AggExpr, AggFunc, BinOp, ColType, ColumnRef, Explain, Expr, FuncCall, Literal, Select,
    SelectItem, TableRef, UnOp,
};
use crate::scope::{merge_scopes, resolve_col, Binding, Scope};
use crate::value::{
    decode_schema, render_literal, row_key, Column, OutType, ResultSet, TableSchema, Value,
    CATALOG_PFX,
};
use crate::vec_glue::{self, Quant};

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

struct BoundTable {
    alias: String,
    schema: Option<TableSchema>,
    view_cols: Vec<String>,
    rows: Vec<Scope>,
}

/// Index equality-seek plan chosen for a single-table WHERE clause.
pub(crate) struct IndexUse {
    pub(crate) def_index: usize,
    pub(crate) nprefix: usize,
    pub(crate) prefix: Vec<Value>,
}

/// Vector IVF query plan chosen from ORDER BY distance() LIMIT.
pub(crate) struct VectorUse {
    pub(crate) def_index: usize,
    pub(crate) query: Vec<u8>,
}

#[derive(Clone)]
struct FromCol {
    table: String,
    name: String,
}

struct ExpItem {
    expr: Option<Expr>,
    alias: Option<String>,
    from_col: Option<FromCol>,
}

struct WorkRow {
    scope: Scope,
    vals: Vec<Value>,
    order: Vec<Value>,
}

enum OrderKey {
    Output(usize),
    ScopeExpr(Expr),
}

struct WorkOut {
    names: Vec<String>,
    rows: Vec<WorkRow>,
    agg: bool,
    order_keys: Vec<OrderKey>,
    order_descs: Vec<bool>,
}

struct AliasDef {
    name: String,
    passthrough: Option<FromCol>,
    expr: Option<Expr>,
}

struct LockTarget {
    table: String,
    pk: i32,
}

impl SQL {
    pub(crate) fn exec_select(&mut self, sel: &Select) -> Result<ResultSet> {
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
        let rows = self.build_rows(sel, &mut tables)?;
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
            });
            return Ok(());
        }
        let schema = self.load_schema(&tr.table)?;
        let mut use_idx: Option<IndexUse> = None;
        if let Some(wc) = where_clause {
            use_idx = self.plan_table_use(&schema, &new_alias, Some(wc))?;
        }
        let mut vuse: Option<VectorUse> = None;
        if use_idx.is_none() {
            if let Some(vs) = vsel {
                vuse = self.plan_vector_use(&schema, &new_alias, vs)?;
            }
        }
        let mut rows = self.scan_table(&schema, use_idx.as_ref(), vuse.as_ref())?;
        if new_alias != schema.name {
            for row in rows.iter_mut() {
                for b in row.bindings.iter_mut() {
                    b.table = new_alias.clone();
                }
            }
        }
        let mut schemas_by_alias: HashMap<String, TableSchema> = HashMap::new();
        schemas_by_alias.insert(new_alias.clone(), schema.clone());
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
            if jalias != jschema.name {
                for row in jrows.iter_mut() {
                    for b in row.bindings.iter_mut() {
                        b.table = jalias.clone();
                    }
                }
            }
            let combined =
                match try_hash_join(&j.on, &rows, &jrows, &schemas_by_alias, &jalias, &jschema) {
                    Some(combined) => combined,
                    None => {
                        let mut combined: Vec<Scope> = Vec::new();
                        for lrow in &rows {
                            for rrow in &jrows {
                                let m = merge_scopes(lrow, rrow);
                                if eval_where(&j.on, &m)? {
                                    combined.push(m);
                                }
                            }
                        }
                        combined
                    }
                };
            rows = combined;
            schemas_by_alias.insert(jalias, jschema);
        }
        tables.push(BoundTable {
            alias: new_alias,
            schema: Some(schema),
            view_cols: Vec::new(),
            rows,
        });
        Ok(())
    }

    fn catalog_rows(&self, alias: &str) -> Result<Vec<Scope>> {
        let kvs = self.s_scan(CATALOG_PFX)?;
        let mut out: Vec<Scope> = Vec::with_capacity(kvs.len());
        for entry in &kvs {
            if !entry.key.starts_with(CATALOG_PFX) {
                continue;
            }
            let tname = String::from_utf8_lossy(&entry.key[CATALOG_PFX.len()..]).into_owned();
            let Ok(schema) = decode_schema(&tname, &entry.value) else {
                continue;
            };
            let sql_text = render_create(&schema)?;
            let mut blist: Vec<Binding> = Vec::with_capacity(2);
            append_text_binding(&mut blist, alias, "name", &tname);
            append_text_binding(&mut blist, alias, "sql", &sql_text);
            out.push(Scope { bindings: blist });
        }
        Ok(out)
    }

    fn index_view_rows(&self, alias: &str) -> Result<Vec<Scope>> {
        let kvs = self.s_scan(CATALOG_PFX)?;
        let mut out: Vec<Scope> = Vec::new();
        for entry in &kvs {
            if !entry.key.starts_with(CATALOG_PFX) {
                continue;
            }
            let tname = String::from_utf8_lossy(&entry.key[CATALOG_PFX.len()..]).into_owned();
            let Ok(schema) = decode_schema(&tname, &entry.value) else {
                continue;
            };
            for idx in &schema.indexes {
                let colcsv = idx.cols.join(",");
                let mut blist: Vec<Binding> = Vec::with_capacity(9);
                append_text_binding(&mut blist, alias, "name", &idx.name);
                append_text_binding(&mut blist, alias, "tbl", &tname);
                append_int_binding(
                    &mut blist,
                    alias,
                    "is_unique",
                    if idx.unique { 1 } else { 0 },
                );
                append_text_binding(&mut blist, alias, "cols", &colcsv);
                if let Some(vd) = &idx.vector {
                    append_text_binding(&mut blist, alias, "kind", "ivf");
                    append_text_binding(
                        &mut blist,
                        alias,
                        "vmetric",
                        vec_glue::metric_name(vd.metric),
                    );
                    append_int_binding(&mut blist, alias, "vlists", vd.lists as i64);
                    append_int_binding(&mut blist, alias, "vnprobe", vd.nprobe as i64);
                    append_text_binding(
                        &mut blist,
                        alias,
                        "vquant",
                        vec_glue::quant_name(vd.quant),
                    );
                } else {
                    append_text_binding(&mut blist, alias, "kind", "btree");
                    append_null_binding(&mut blist, alias, "vmetric");
                    append_null_binding(&mut blist, alias, "vlists");
                    append_null_binding(&mut blist, alias, "vnprobe");
                    append_null_binding(&mut blist, alias, "vquant");
                }
                out.push(Scope { bindings: blist });
            }
        }
        Ok(out)
    }

    pub(crate) fn exec_explain(&mut self, ex: &Explain) -> Result<ResultSet> {
        let sel = &ex.sel;
        let mut lines: Vec<String> = Vec::new();
        let mut actual_rows: usize = 0;
        let mut actual_us: i64 = 0;
        let mut vec_scans0: u64 = 0;
        let mut vec_cand0: u64 = 0;
        if ex.analyze {
            let m0 = self.db.get_metrics();
            vec_scans0 = m0.vec_index_scans;
            vec_cand0 = m0.vec_candidates;
            let start = Instant::now();
            let rs = self.exec_select(sel)?;
            let elapsed = start.elapsed();
            actual_rows = rs.rows.len();
            actual_us = elapsed.as_micros() as i64;
        }
        if sel.from.is_empty() {
            lines.push("Result".to_string());
        }
        for tr in &sel.from {
            let alias = tr.alias.clone().unwrap_or_else(|| tr.table.clone());
            let seek_ok = sel.from.len() == 1
                && tr.joins.is_empty()
                && tr.table != "sql_catalog"
                && tr.table != "sql_indexes";
            if seek_ok {
                let schema = self.load_schema(&tr.table)?;
                let use_idx = self.plan_table_use(&schema, &alias, sel.where_clause.as_ref())?;
                if let Some(use_idx) = use_idx {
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
                    lines.push(format!("Index Seek {} ON {} ({})", def.name, alias, cols));
                } else {
                    let vu = self.plan_vector_use(&schema, &alias, sel)?;
                    if let Some(vu) = vu {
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
                        lines.push(line);
                    } else {
                        lines.push(format!("Seq Scan on {alias}"));
                    }
                }
            } else {
                lines.push(format!("Seq Scan on {alias}"));
            }
            for j in &tr.joins {
                let ja = j.alias.clone().unwrap_or_else(|| j.table.clone());
                lines.push(format!("  Nested Loop Join {ja}"));
            }
        }
        if ex.analyze {
            lines.push(format!(
                "Execution: {} rows in {}us",
                actual_rows, actual_us
            ));
            let m1 = self.db.get_metrics();
            if m1.vec_index_scans > vec_scans0 {
                lines.push(format!(
                    "Vector: {} candidates in {} scans",
                    m1.vec_candidates.wrapping_sub(vec_cand0),
                    m1.vec_index_scans.wrapping_sub(vec_scans0)
                ));
            }
        }
        let cols = vec![Column {
            name: "plan".to_string(),
            otype: OutType::Text,
        }];
        let rows = lines
            .into_iter()
            .map(|line| vec![Value::Text(line.into_bytes())])
            .collect();
        Ok(ResultSet { cols, rows })
    }

    fn build_rows(&self, sel: &Select, tables: &mut [BoundTable]) -> Result<Vec<Scope>> {
        let mut out: Vec<Scope> = if tables.is_empty() {
            vec![Scope::new()]
        } else {
            std::mem::take(&mut tables[0].rows)
        };
        for t in tables.iter().skip(1) {
            if t.rows.is_empty() {
                out.clear();
                break;
            }
            let mut next: Vec<Scope> = Vec::with_capacity(out.len().saturating_mul(t.rows.len()));
            for b in &out {
                for r in &t.rows {
                    next.push(merge_scopes(b, r));
                }
            }
            out = next;
        }
        if let Some(w) = &sel.where_clause {
            let mut kept: Vec<Scope> = Vec::with_capacity(out.len());
            for row in out {
                if eval_where(w, &row)? {
                    kept.push(row);
                }
            }
            out = kept;
        }
        Ok(out)
    }

    fn project(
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
        if sel.for_update {
            if self.txn.is_none() {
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
            });
        }
        if !need_agg {
            let mut wrows: Vec<WorkRow> = Vec::with_capacity(rows.len());
            for scope in rows {
                if let Some(lock) = &lock {
                    if lock.pk < 0 || lock.pk as usize >= scope.bindings.len() {
                        return Err(Error::Corruption);
                    }
                    let kk = row_key(&lock.table, &scope.bindings[lock.pk as usize].val)?;
                    let Some(t) = self.txn.as_mut() else {
                        return Err(Error::Corruption);
                    };
                    t.lock(&kk).map_err(translate_txn_err)?;
                }
                let mut vals: Vec<Value> = Vec::with_capacity(exp.len());
                for e in &exp {
                    if let Some(fc) = &e.from_col {
                        let v = resolve_col(&scope, Some(&fc.table), &fc.name)?;
                        vals.push(v);
                    } else {
                        let expr = e.expr.as_ref().ok_or(Error::InternalError)?;
                        vals.push(eval_expr(expr, &scope)?);
                    }
                }
                wrows.push(WorkRow {
                    scope,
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

    fn finish(&self, sel: &Select, out: WorkOut) -> Result<ResultSet> {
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

    fn plan_table_use(
        &self,
        schema: &TableSchema,
        alias: &str,
        where_clause: Option<&Expr>,
    ) -> Result<Option<IndexUse>> {
        let Some(where_clause) = where_clause else {
            return Ok(None);
        };
        if schema.indexes.is_empty() {
            return Ok(None);
        }
        let mut list: Vec<Expr> = Vec::new();
        conjuncts(where_clause, &mut list);
        let mut eq: HashMap<String, Value> = HashMap::new();
        let mut blocked: HashSet<String> = HashSet::new();
        let empty = Scope::new();
        for c in &list {
            let Expr::Binary {
                op: BinOp::Eq,
                left,
                right,
            } = c
            else {
                continue;
            };
            let sides = [left.as_ref(), right.as_ref()];
            for si in 0..2 {
                let side = sides[si];
                let Expr::Column(cref) = side else {
                    continue;
                };
                if let Some(t) = &cref.table {
                    if t != alias {
                        continue;
                    }
                }
                if blocked.contains(&cref.name) {
                    continue;
                }
                let other = sides[1 - si];
                let Ok(v) = eval_expr(other, &empty) else {
                    continue;
                };
                if v.is_null() {
                    continue;
                }
                match normalize_seek_value(schema, &cref.name, &v) {
                    Some(norm) => {
                        if eq.contains_key(&cref.name) {
                            continue;
                        }
                        eq.insert(cref.name.clone(), norm);
                    }
                    None => {
                        // A non-seekable/type-mismatched predicate forces the
                        // sequential path so its error is not hidden by an empty seek.
                        blocked.insert(cref.name.clone());
                        eq.remove(&cref.name);
                    }
                }
            }
        }
        let mut best_def: Option<usize> = None;
        let mut best_k = 0usize;
        for (di, def) in schema.indexes.iter().enumerate() {
            // Vector indexes store postings under their own keyspace and have no
            // ordered entries for equality seeks.
            if def.vector.is_some() {
                continue;
            }
            let mut k = 0usize;
            while k < def.cols.len() {
                if !eq.contains_key(&def.cols[k]) {
                    break;
                }
                k += 1;
            }
            if k > best_k {
                best_k = k;
                best_def = Some(di);
            }
        }
        let Some(best_def) = best_def else {
            return Ok(None);
        };
        let def = &schema.indexes[best_def];
        let mut prefix: Vec<Value> = Vec::with_capacity(best_k);
        for i in 0..best_k {
            let v = eq.get(&def.cols[i]).ok_or(Error::Corruption)?;
            prefix.push(v.clone());
        }
        Ok(Some(IndexUse {
            def_index: best_def,
            nprefix: best_k,
            prefix,
        }))
    }

    fn plan_vector_use(
        &self,
        schema: &TableSchema,
        alias: &str,
        sel: &Select,
    ) -> Result<Option<VectorUse>> {
        if sel.from.len() != 1 {
            return Ok(None);
        }
        if sel.distinct || !sel.group_by.is_empty() || sel.having.is_some() || sel.for_update {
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

fn join_key(v: &Value, ctype: ColType) -> Option<Option<Vec<u8>>> {
    match (v, ctype) {
        (Value::Null, _) => Some(None),
        (Value::Integer(x), ColType::Integer) => Some(Some(x.to_be_bytes().to_vec())),
        (Value::Real(x), ColType::Real) => {
            if !x.is_finite() {
                return None;
            }
            let bits = if *x == 0.0 { 0u64 } else { x.to_bits() };
            Some(Some(bits.to_be_bytes().to_vec()))
        }
        (Value::Text(b), ColType::Text) => Some(Some(b.clone())),
        (Value::Blob(b), ColType::Blob) => Some(Some(b.clone())),
        _ => None,
    }
}

fn binding_index(scope: &Scope, table: &str, col: &str) -> Option<usize> {
    scope
        .bindings
        .iter()
        .position(|b| b.table == table && b.col == col)
}

/// Hash-join fast path for a plain `left.col = right.col` INNER JOIN ON clause.
///
/// Returns `None` for any non-equi/ambiguous/type-unsupported condition or a
/// row whose binding/type does not match the declared schema, so the caller
/// falls back to the exact nested-loop evaluator (including its error rules).
fn try_hash_join(
    on: &Expr,
    left_rows: &[Scope],
    right_rows: &[Scope],
    left_schemas: &HashMap<String, TableSchema>,
    right_alias: &str,
    right_schema: &TableSchema,
) -> Option<Vec<Scope>> {
    if left_rows.is_empty() || right_rows.is_empty() {
        return Some(Vec::new());
    }
    let Expr::Binary {
        op: BinOp::Eq,
        left,
        right,
    } = on
    else {
        return None;
    };
    let (Expr::Column(a), Expr::Column(b)) = (left.as_ref(), right.as_ref()) else {
        return None;
    };
    let atab = a.table.as_deref()?;
    let btab = b.table.as_deref()?;
    let (left_tab, left_col, right_col) =
        if atab == right_alias && btab != right_alias && left_schemas.contains_key(btab) {
            (btab, b.name.as_str(), a.name.as_str())
        } else if btab == right_alias && atab != right_alias && left_schemas.contains_key(atab) {
            (atab, a.name.as_str(), b.name.as_str())
        } else {
            return None;
        };
    let left_schema = left_schemas.get(left_tab)?;
    let li = left_schema.col_index(left_col)?;
    let ri = right_schema.col_index(right_col)?;
    let ltype = left_schema.cols[li].ctype;
    let rtype = right_schema.cols[ri].ctype;
    if ltype != rtype
        || !matches!(
            ltype,
            ColType::Integer | ColType::Real | ColType::Text | ColType::Blob
        )
    {
        return None;
    }
    let lpos = binding_index(&left_rows[0], left_tab, left_col)?;
    let rpos = binding_index(&right_rows[0], right_alias, right_col)?;

    let mut right_map: HashMap<Vec<u8>, Vec<usize>> = HashMap::new();
    for (ri, row) in right_rows.iter().enumerate() {
        let b = row.bindings.get(rpos)?;
        if b.table != right_alias || b.col != right_col {
            return None;
        }
        let Some(key) = join_key(&b.val, rtype)? else {
            continue;
        };
        right_map.entry(key).or_default().push(ri);
    }
    let mut left_keys: Vec<Option<Vec<u8>>> = Vec::with_capacity(left_rows.len());
    for row in left_rows {
        let b = row.bindings.get(lpos)?;
        if b.table != left_tab || b.col != left_col {
            return None;
        }
        left_keys.push(join_key(&b.val, ltype)?);
    }
    let mut combined: Vec<Scope> = Vec::new();
    for (lrow, key) in left_rows.iter().zip(left_keys) {
        let Some(key) = key else {
            continue;
        };
        if let Some(matches) = right_map.get(&key) {
            for &ri in matches {
                combined.push(merge_scopes(lrow, &right_rows[ri]));
            }
        }
    }
    Some(combined)
}

fn append_text_binding(bindings: &mut Vec<Binding>, table: &str, col: &str, text: &str) {
    bindings.push(Binding {
        table: table.to_string(),
        col: col.to_string(),
        val: Value::Text(text.as_bytes().to_vec()),
    });
}

fn append_int_binding(bindings: &mut Vec<Binding>, table: &str, col: &str, v: i64) {
    bindings.push(Binding {
        table: table.to_string(),
        col: col.to_string(),
        val: Value::Integer(v),
    });
}

fn append_null_binding(bindings: &mut Vec<Binding>, table: &str, col: &str) {
    bindings.push(Binding {
        table: table.to_string(),
        col: col.to_string(),
        val: Value::Null,
    });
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

fn subst_expr(e: &Expr, aliases: &[AliasDef]) -> Result<Expr> {
    let mut stack: Vec<String> = Vec::new();
    subst_inner(e, aliases, &mut stack)
}

fn subst_inner(e: &Expr, aliases: &[AliasDef], stack: &mut Vec<String>) -> Result<Expr> {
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
            stack.push(c.name.clone());
            let out = if let Some(pt) = &def.passthrough {
                Expr::Column(ColumnRef {
                    table: Some(pt.table.clone()),
                    name: pt.name.clone(),
                })
            } else {
                let inner = def.expr.as_ref().ok_or(Error::InternalError)?;
                let r = subst_inner(inner, aliases, stack);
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
            expr: Box::new(subst_inner(expr, aliases, stack)?),
        }),
        Expr::Binary { op, left, right } => Ok(Expr::Binary {
            op: *op,
            left: Box::new(subst_inner(left, aliases, stack)?),
            right: Box::new(subst_inner(right, aliases, stack)?),
        }),
        Expr::Between { expr, lo, hi, not } => Ok(Expr::Between {
            expr: Box::new(subst_inner(expr, aliases, stack)?),
            lo: Box::new(subst_inner(lo, aliases, stack)?),
            hi: Box::new(subst_inner(hi, aliases, stack)?),
            not: *not,
        }),
        Expr::InList { expr, list, not } => {
            let ne = subst_inner(expr, aliases, stack)?;
            let mut nl: Vec<Expr> = Vec::with_capacity(list.len());
            for x in list {
                nl.push(subst_inner(x, aliases, stack)?);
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
                nl.push(subst_inner(x, aliases, stack)?);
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
                arg: Some(Box::new(subst_inner(arg, aliases, stack)?)),
                star: a.star,
            })),
        },
        Expr::IsNull(inner) => Ok(Expr::IsNull(Box::new(subst_inner(inner, aliases, stack)?))),
        Expr::IsNotNull(inner) => Ok(Expr::IsNotNull(Box::new(subst_inner(
            inner, aliases, stack,
        )?))),
        _ => Ok(e.clone()),
    }
}

fn expr_has_agg(e: &Expr) -> bool {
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

fn expr_eql(a: &Expr, b: &Expr) -> bool {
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

// ---- aggregation ----

#[derive(Clone)]
struct AggState {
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

struct Group {
    keys: Vec<Value>,
    members: Vec<usize>,
    states: Vec<AggState>,
}

fn collect_aggs(e: &Expr, out: &mut Vec<Expr>) {
    match e {
        Expr::Agg(_) => {
            if !out.iter().any(|seen| expr_eql(seen, e)) {
                out.push(e.clone());
            }
        }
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

fn aggregate(
    exp: &[ExpItem],
    names: Vec<String>,
    gkeys: &[Expr],
    having: Option<&Expr>,
    rows: &[Scope],
) -> Result<WorkOut> {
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
    let mut wrows: Vec<WorkRow> = Vec::with_capacity(groups.len());
    for gr in &groups {
        let mut vals: Vec<Value> = Vec::with_capacity(exp.len());
        for e in exp {
            if let Some(fc) = &e.from_col {
                let tmp = Expr::Column(ColumnRef {
                    table: Some(fc.table.clone()),
                    name: fc.name.clone(),
                });
                let Some(keyi) = group_key_index(&tmp, &keys) else {
                    return Err(Error::NotGrouped);
                };
                vals.push(gr.keys[keyi].clone());
            } else {
                let expr = e.expr.as_ref().ok_or(Error::UnsupportedInAggregate)?;
                vals.push(eval_group_expr(expr, gr, &keys, &agg_items)?);
            }
        }
        if let Some(h) = having {
            let hv = eval_group_expr(h, gr, &keys, &agg_items)?;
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
    Ok(WorkOut {
        names,
        rows: wrows,
        agg: true,
        order_keys: Vec::new(),
        order_descs: Vec::new(),
    })
}

fn accum_agg(a: &AggExpr, st: &mut AggState, members: &[usize], rows: &[Scope]) -> Result<()> {
    if a.star {
        st.rows += members.len() as u64;
        return Ok(());
    }
    let arg = a.arg.as_ref().ok_or(Error::InternalError)?;
    for &mi in members {
        let scope = &rows[mi];
        let v = eval_expr(arg, scope)?;
        if v.is_null() {
            continue;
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
                    st.min = v.clone();
                }
                st.has_min_max = true;
            }
            AggFunc::Max => {
                if !st.has_min_max || compare_values(&v, &st.max) == Ordering::Greater {
                    st.max = v.clone();
                }
                st.has_min_max = true;
            }
        }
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

// ---- planning helpers ----

fn conjuncts(e: &Expr, out: &mut Vec<Expr>) {
    if let Expr::Binary {
        op: BinOp::And,
        left,
        right,
    } = e
    {
        conjuncts(left, out);
        conjuncts(right, out);
        return;
    }
    out.push(e.clone());
}

/// Converts an equality constant to the value kind stored in `col`
/// (int<->real numeric equivalence with signed-zero canonicalization) so index
/// seeks cannot miss rows or silently hide strict type errors.
fn normalize_seek_value(schema: &TableSchema, col: &str, v: &Value) -> Option<Value> {
    let ci = schema.col_index(col)?;
    match schema.cols[ci].ctype {
        crate::parse::ColType::Integer => match v {
            Value::Integer(x) => Some(Value::Integer(*x)),
            Value::Real(x) => {
                if !x.is_finite() || x.trunc() != *x {
                    return None;
                }
                const EXACT_LIMIT: f64 = 9007199254740992.0; // 2^53
                if *x <= -EXACT_LIMIT || *x >= EXACT_LIMIT {
                    return None;
                }
                Some(Value::Integer(*x as i64))
            }
            _ => None,
        },
        crate::parse::ColType::Real => match v {
            Value::Real(x) => {
                if !x.is_finite() {
                    return None;
                }
                let mut x = *x;
                if x == 0.0 {
                    x = 0.0; // canonicalize -0.0 to +0.0
                }
                Some(Value::Real(x))
            }
            Value::Integer(x) => Some(Value::Real(*x as f64)),
            _ => None,
        },
        crate::parse::ColType::Text => match v {
            Value::Text(t) => Some(Value::Text(t.clone())),
            _ => None,
        },
        crate::parse::ColType::Blob => match v {
            Value::Blob(b) => Some(Value::Blob(b.clone())),
            _ => None,
        },
        crate::parse::ColType::Vector => None,
    }
}

fn render_create(schema: &TableSchema) -> Result<String> {
    let mut b = String::new();
    b.push_str("CREATE TABLE ");
    b.push_str(&schema.name);
    b.push_str(" (");
    for (i, c) in schema.cols.iter().enumerate() {
        if i > 0 {
            b.push_str(", ");
        }
        b.push_str(&c.name);
        b.push(' ');
        match c.ctype {
            crate::parse::ColType::Integer => b.push_str("INTEGER"),
            crate::parse::ColType::Real => b.push_str("REAL"),
            crate::parse::ColType::Text => b.push_str("TEXT"),
            crate::parse::ColType::Blob => b.push_str("BLOB"),
            crate::parse::ColType::Vector => b.push_str("VECTOR"),
        }
        if c.ctype == crate::parse::ColType::Vector {
            b.push('(');
            b.push_str(&c.vec_dims.to_string());
            b.push(')');
        }
        if c.pk {
            b.push_str(" PRIMARY KEY");
        }
        if c.not_null && !c.pk {
            b.push_str(" NOT NULL");
        }
        if let Some(def) = &c.default {
            b.push_str(" DEFAULT ");
            b.push_str(&render_literal(def)?);
        }
    }
    b.push(')');
    Ok(b)
}
