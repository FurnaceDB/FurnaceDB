//! Conservative query-time block pruning from `sql.colstats.v1`.
//!
//! Only top-level `AND` conjuncts of the form `column op constant`,
//! `BETWEEN`, positive `IN`, `IS [NOT] NULL` participate. `OR`, negated forms,
//! expression columns and error-prone expressions disable pruning (the caller
//! also checks `expr_may_error`). Every decision is fail-open: missing,
//! malformed or mismatched metadata keeps the block.

use std::sync::Arc;

use furnacedb_kv::BlockFilterFn;

use crate::eval::{compare_values, eval_expr};
use crate::parse::{BinOp, ColType, Expr, SkipIndexKind};
use crate::scope::Scope;
use crate::select::{conjuncts, expr_may_error};
use crate::value::{TableSchema, Value};

use super::codec::{decode_colstats, ColStat, COLSTATS_PROPERTY};
use super::config::{kind_supports, kind_tag, SkipConfig, SkipDef};

/// Column predicate compiled for block pruning.
#[derive(Clone, Debug)]
enum ColPred {
    /// Numeric block range must overlap this interval. Bounds are inclusive
    /// (strict `>` / `<` use the same conservative overlap check).
    Range {
        lo: Option<Value>,
        hi: Option<Value>,
    },
    Eq(Value),
    In(Vec<Value>),
    IsNull,
    IsNotNull,
}

fn column_is(e: &Expr, alias: &str, name: &str) -> bool {
    matches!(
        e,
        Expr::Column(c)
            if c.name == name && c.table.as_deref().is_none_or(|t| t == alias)
    )
}

fn literal_value(e: &Expr) -> Option<Value> {
    match e {
        Expr::Literal(crate::parse::Literal::Null) => Some(Value::Null),
        Expr::Literal(crate::parse::Literal::Integer(x)) => Some(Value::Integer(*x)),
        Expr::Literal(crate::parse::Literal::Real(x)) => Some(Value::Real(*x)),
        Expr::Literal(crate::parse::Literal::Text(s)) => Some(Value::Text(s.as_bytes().to_vec())),
        Expr::Literal(crate::parse::Literal::Blob(b)) => Some(Value::Blob(b.clone())),
        _ => eval_expr(e, &Scope::new()).ok(),
    }
}

fn flip(op: BinOp) -> BinOp {
    match op {
        BinOp::Lt => BinOp::Gt,
        BinOp::Lte => BinOp::Gte,
        BinOp::Gt => BinOp::Lt,
        BinOp::Gte => BinOp::Lte,
        other => other,
    }
}

/// Normalizes a comparison constant to the column's stored type.
///
/// Integer columns never prune against REAL literals (f64 precision near 2^53
/// could otherwise shift a bound); REAL columns accept INTEGER literals using
/// the same f64 semantics as `compare_values`, canonicalizing `-0.0`.
fn normalize_for_col(col_type: ColType, v: &Value) -> Option<Value> {
    match (col_type, v) {
        (ColType::Integer, Value::Integer(x)) => Some(Value::Integer(*x)),
        (ColType::Real, Value::Real(x)) if x.is_finite() => {
            Some(Value::Real(if *x == 0.0 { 0.0 } else { *x }))
        }
        (ColType::Real, Value::Integer(x)) => {
            let f = *x as f64;
            if !f.is_finite() {
                return None;
            }
            Some(Value::Real(if f == 0.0 { 0.0 } else { f }))
        }
        (ColType::Text, Value::Text(b)) => Some(Value::Text(b.clone())),
        (ColType::Blob, Value::Blob(b)) => Some(Value::Blob(b.clone())),
        _ => None,
    }
}

fn build_predicates(alias: &str, where_clause: &Expr, def: &SkipDef) -> Vec<ColPred> {
    let mut out = Vec::new();
    let mut list = Vec::new();
    conjuncts(where_clause, &mut list);
    for c in &list {
        match c {
            Expr::Binary {
                op: BinOp::Eq,
                left,
                right,
            } => {
                let (col, other) = match (left.as_ref(), right.as_ref()) {
                    (Expr::Column(c), o) => (c, o),
                    (o, Expr::Column(c)) => (c, o),
                    _ => continue,
                };
                if col.name != def.column || col.table.as_deref().is_some_and(|t| t != alias) {
                    continue;
                }
                let Some(v) = literal_value(other) else {
                    continue;
                };
                let Some(v) = normalize_for_col(def.col_type, &v) else {
                    continue;
                };
                if def.kind == SkipIndexKind::MinMax
                    && !matches!(v, Value::Integer(_) | Value::Real(_))
                {
                    continue;
                }
                if def.kind == SkipIndexKind::BloomFilter
                    && !matches!(v, Value::Text(_) | Value::Blob(_))
                {
                    continue;
                }
                out.push(ColPred::Eq(v));
            }
            Expr::Binary { op, left, right }
                if matches!(op, BinOp::Lt | BinOp::Lte | BinOp::Gt | BinOp::Gte) =>
            {
                if def.kind != SkipIndexKind::MinMax {
                    continue;
                }
                let (col, cmp, other) = match (left.as_ref(), right.as_ref()) {
                    (Expr::Column(c), o) => (c, *op, o),
                    (o, Expr::Column(c)) => (c, flip(*op), o),
                    _ => continue,
                };
                if col.name != def.column || col.table.as_deref().is_some_and(|t| t != alias) {
                    continue;
                }
                let Some(v) = literal_value(other) else {
                    continue;
                };
                let Some(v) = normalize_for_col(def.col_type, &v) else {
                    continue;
                };
                match cmp {
                    BinOp::Gt | BinOp::Gte => out.push(ColPred::Range {
                        lo: Some(v),
                        hi: None,
                    }),
                    BinOp::Lt | BinOp::Lte => out.push(ColPred::Range {
                        lo: None,
                        hi: Some(v),
                    }),
                    _ => {}
                }
            }
            Expr::Between {
                expr,
                lo,
                hi,
                not: false,
            } if def.kind == SkipIndexKind::MinMax => {
                if !column_is(expr, alias, &def.column) {
                    continue;
                }
                let (Some(lo_v), Some(hi_v)) = (literal_value(lo), literal_value(hi)) else {
                    continue;
                };
                let (Some(lo_v), Some(hi_v)) = (
                    normalize_for_col(def.col_type, &lo_v),
                    normalize_for_col(def.col_type, &hi_v),
                ) else {
                    continue;
                };
                out.push(ColPred::Range {
                    lo: Some(lo_v),
                    hi: Some(hi_v),
                });
            }
            Expr::InList {
                expr,
                list,
                not: false,
            } => {
                if !column_is(expr, alias, &def.column) {
                    continue;
                }
                let mut vals = Vec::new();
                let mut ok = true;
                for item in list {
                    let Some(v) = literal_value(item) else {
                        ok = false;
                        break;
                    };
                    if v.is_null() {
                        continue;
                    }
                    let Some(v) = normalize_for_col(def.col_type, &v) else {
                        ok = false;
                        break;
                    };
                    vals.push(v);
                }
                if ok && !vals.is_empty() {
                    out.push(ColPred::In(vals));
                }
            }
            Expr::IsNull(inner) => {
                if column_is(inner, alias, &def.column) {
                    out.push(ColPred::IsNull);
                }
            }
            Expr::IsNotNull(inner) if column_is(inner, alias, &def.column) => {
                out.push(ColPred::IsNotNull);
            }
            _ => {}
        }
    }
    out
}

fn bytes_of(v: &Value) -> Option<&[u8]> {
    match v {
        Value::Text(b) | Value::Blob(b) => Some(b.as_slice()),
        _ => None,
    }
}

/// Returns `false` only when the decoded block statistic proves no row in the
/// block can satisfy `pred`.
fn pred_can_match(stat: &ColStat, pred: &ColPred) -> bool {
    match (stat, pred) {
        (ColStat::Unknown, _) => true,
        (
            ColStat::MinMax {
                has_non_null,
                min,
                max,
                ..
            },
            ColPred::Range { lo, hi },
        ) => {
            if !*has_non_null {
                return false;
            }
            if let Some(lo) = lo {
                if compare_values(max, lo).is_lt() {
                    return false;
                }
            }
            if let Some(hi) = hi {
                if compare_values(min, hi).is_gt() {
                    return false;
                }
            }
            true
        }
        (
            ColStat::MinMax {
                has_non_null,
                min,
                max,
                ..
            },
            ColPred::Eq(v),
        ) => *has_non_null && compare_values(v, min).is_ge() && compare_values(v, max).is_le(),
        (
            ColStat::MinMax {
                has_non_null,
                min,
                max,
                ..
            },
            ColPred::In(vals),
        ) => {
            *has_non_null
                && vals
                    .iter()
                    .any(|v| compare_values(v, min).is_ge() && compare_values(v, max).is_le())
        }
        (ColStat::MinMax { has_null, .. } | ColStat::Bloom { has_null, .. }, ColPred::IsNull) => {
            *has_null
        }
        (
            ColStat::MinMax {
                has_non_null,
                has_null,
                ..
            }
            | ColStat::Bloom {
                has_non_null,
                has_null,
                ..
            },
            ColPred::IsNotNull,
        ) => {
            let _ = has_null;
            *has_non_null
        }
        (
            ColStat::Bloom {
                has_non_null, bits, ..
            },
            ColPred::Eq(v),
        ) => {
            if !*has_non_null {
                return false;
            }
            match bytes_of(v) {
                Some(b) => super::codec::bloom_maybe(bits, b),
                None => true,
            }
        }
        (
            ColStat::Bloom {
                has_non_null, bits, ..
            },
            ColPred::In(vals),
        ) => {
            if !*has_non_null {
                return false;
            }
            vals.iter().any(|v| match bytes_of(v) {
                Some(b) => super::codec::bloom_maybe(bits, b),
                None => true,
            })
        }
        _ => true,
    }
}

fn stat_matches_def(stat: &ColStat, col_type: ColType, kind: SkipIndexKind) -> bool {
    matches!(
        (kind, col_type, stat),
        (
            SkipIndexKind::MinMax,
            ColType::Integer,
            ColStat::MinMax {
                min: Value::Integer(_),
                max: Value::Integer(_),
                ..
            },
        ) | (
            SkipIndexKind::MinMax,
            ColType::Real,
            ColStat::MinMax {
                min: Value::Real(_),
                max: Value::Real(_),
                ..
            },
        ) | (
            SkipIndexKind::BloomFilter,
            ColType::Text | ColType::Blob,
            ColStat::Bloom { .. },
        )
    )
}

fn def_matches_schema(schema: &TableSchema, def: &SkipDef) -> bool {
    if !kind_supports(def.kind, def.col_type) {
        return false;
    }
    let Some(ci) = schema.col_index(&def.column) else {
        return false;
    };
    ci as u32 == def.ordinal && schema.cols[ci].ctype == def.col_type
}

/// Lists configured skip-index names that contribute a safe pruning predicate
/// for `where_clause` on `schema` (used only for EXPLAIN rendering).
pub(crate) fn matching_skip_index_names(
    schema: &TableSchema,
    alias: &str,
    where_clause: &Expr,
    config: &SkipConfig,
) -> Vec<String> {
    if expr_may_error(schema, alias, where_clause) {
        return Vec::new();
    }
    let mut names = Vec::new();
    for def in config.defs_for(&schema.name) {
        if !def_matches_schema(schema, def) {
            continue;
        }
        if !build_predicates(alias, where_clause, def).is_empty() {
            names.push(def.name.clone());
        }
    }
    names
}

/// Builds a conservative block filter for one table scan, or `None` when no
/// configured skip index / safe predicate applies (zero query overhead).
pub(crate) fn build_block_filter(
    schema: &TableSchema,
    alias: &str,
    where_clause: Option<&Expr>,
    config: &SkipConfig,
) -> Option<BlockFilterFn> {
    let where_clause = where_clause?;
    let defs = config.defs_for(&schema.name);
    if defs.is_empty() {
        return None;
    }
    // Preserve residual error semantics: only prune when WHERE is total.
    if expr_may_error(schema, alias, where_clause) {
        return None;
    }
    let mut compiled: Vec<(u32, ColType, SkipIndexKind, u8, Vec<ColPred>)> = Vec::new();
    for def in defs {
        // Stale definitions from another session / recreated table are
        // ignored unless they still match the current schema column exactly.
        if !def_matches_schema(schema, def) {
            continue;
        }
        let preds = build_predicates(alias, where_clause, def);
        if preds.is_empty() {
            continue;
        }
        compiled.push((
            def.ordinal,
            def.col_type,
            def.kind,
            kind_tag(def.kind),
            preds,
        ));
    }
    if compiled.is_empty() {
        return None;
    }
    let table_name = schema.name.clone();
    Some(Arc::new(
        move |props: &[furnacedb_kv::SstBlockProperty]| -> bool {
            let Some(blob) = props.iter().find(|p| p.name == COLSTATS_PROPERTY) else {
                return true;
            };
            let tables = match decode_colstats(&blob.data) {
                Ok(t) => t,
                Err(_) => return true,
            };
            let Some(table) = tables.get(&table_name) else {
                return true;
            };
            if table.unknown {
                return true;
            }
            for (ord, col_type, kind, tag, preds) in &compiled {
                let Some(col) = table.cols.get(ord) else {
                    continue;
                };
                if col.kind != *tag || !stat_matches_def(&col.stat, *col_type, *kind) {
                    continue;
                }
                if matches!(col.stat, ColStat::Unknown) {
                    continue;
                }
                for pred in preds {
                    if !pred_can_match(&col.stat, pred) {
                        return false;
                    }
                }
            }
            true
        },
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::colstats::codec::{
        encode_colstats, ColStat, EncodedTableStats, KIND_BLOOM, KIND_MINMAX,
    };
    use crate::colstats::config::SkipDef;
    use crate::parse::{parse, Stmt};
    use crate::value::ColSchema;

    fn schema() -> TableSchema {
        TableSchema {
            name: "t".into(),
            cols: vec![
                ColSchema {
                    name: "i".into(),
                    ctype: ColType::Integer,
                    vec_dims: 0,
                    not_null: false,
                    pk: true,
                    default: None,
                },
                ColSchema {
                    name: "s".into(),
                    ctype: ColType::Text,
                    vec_dims: 0,
                    not_null: false,
                    pk: false,
                    default: None,
                },
            ],
            pk_index: 0,
            indexes: Vec::new(),
        }
    }

    fn config(kind: SkipIndexKind, column: &str, ordinal: u32) -> SkipConfig {
        let mut c = SkipConfig::default();
        c.insert(SkipDef {
            name: "ix".into(),
            table: "t".into(),
            column: column.into(),
            ordinal,
            col_type: if ordinal == 0 {
                ColType::Integer
            } else {
                ColType::Text
            },
            kind,
        });
        c
    }

    fn where_of(sql: &str) -> Expr {
        let p = parse(sql).unwrap();
        let Stmt::Select(s) = p.stmt else {
            panic!("select expected");
        };
        s.where_clause.unwrap()
    }

    fn stat_props() -> Vec<furnacedb_kv::SstBlockProperty> {
        let blob = encode_colstats(&[EncodedTableStats {
            table: "t".into(),
            unknown: false,
            cols: vec![(
                0,
                KIND_MINMAX,
                ColStat::MinMax {
                    has_null: false,
                    has_non_null: true,
                    min: Value::Integer(10),
                    max: Value::Integer(20),
                },
            )],
        }])
        .unwrap();
        vec![furnacedb_kv::SstBlockProperty {
            name: COLSTATS_PROPERTY.into(),
            data: blob,
        }]
    }

    #[test]
    fn minmax_filter_prunes_out_of_range_and_keeps_overlap() {
        let cfg = config(SkipIndexKind::MinMax, "i", 0);
        let props = stat_props();
        let f = build_block_filter(
            &schema(),
            "t",
            Some(&where_of("SELECT * FROM t WHERE i = 5")),
            &cfg,
        )
        .unwrap();
        assert!(!f(&props));
        let f = build_block_filter(
            &schema(),
            "t",
            Some(&where_of("SELECT * FROM t WHERE i = 15")),
            &cfg,
        )
        .unwrap();
        assert!(f(&props));
        let f = build_block_filter(
            &schema(),
            "t",
            Some(&where_of("SELECT * FROM t WHERE i > 25 AND i < 30")),
            &cfg,
        )
        .unwrap();
        assert!(!f(&props));
        let f = build_block_filter(
            &schema(),
            "t",
            Some(&where_of("SELECT * FROM t WHERE i BETWEEN 20 AND 40")),
            &cfg,
        )
        .unwrap();
        assert!(f(&props));
        let f = build_block_filter(
            &schema(),
            "t",
            Some(&where_of("SELECT * FROM t WHERE i IN (1, 2, 3)")),
            &cfg,
        )
        .unwrap();
        assert!(!f(&props));
        let f = build_block_filter(
            &schema(),
            "t",
            Some(&where_of("SELECT * FROM t WHERE i IS NULL")),
            &cfg,
        )
        .unwrap();
        assert!(!f(&props));
        let f = build_block_filter(
            &schema(),
            "t",
            Some(&where_of("SELECT * FROM t WHERE i IS NOT NULL")),
            &cfg,
        )
        .unwrap();
        assert!(f(&props));
    }

    #[test]
    fn filter_fails_open_on_missing_malformed_or_error_prone_inputs() {
        let cfg = config(SkipIndexKind::MinMax, "i", 0);
        let schema = schema();
        let w = where_of("SELECT * FROM t WHERE i = 5");
        let f = build_block_filter(&schema, "t", Some(&w), &cfg).unwrap();
        assert!(f(&[])); // no properties
        assert!(f(&[furnacedb_kv::SstBlockProperty {
            name: COLSTATS_PROPERTY.into(),
            data: vec![9, 9, 9],
        }]));

        // Error-prone predicate disables pruning.
        let w = where_of("SELECT * FROM t WHERE i = 5 AND 1 / 0 = 1");
        assert!(build_block_filter(&schema, "t", Some(&w), &cfg).is_none());

        // OR is not split into pruning predicates.
        let w = where_of("SELECT * FROM t WHERE i = 5 OR i = 6");
        assert!(build_block_filter(&schema, "t", Some(&w), &cfg).is_none());

        // Integer column vs REAL literal is conservatively not pruned.
        let w = where_of("SELECT * FROM t WHERE i = 5.0");
        assert!(build_block_filter(&schema, "t", Some(&w), &cfg).is_none());

        // Malformed blob fails open.
        let f = build_block_filter(
            &schema,
            "t",
            Some(&where_of("SELECT * FROM t WHERE i = 5")),
            &cfg,
        )
        .unwrap();
        assert!(f(&[furnacedb_kv::SstBlockProperty {
            name: COLSTATS_PROPERTY.into(),
            data: vec![1, 1],
        }]));
    }

    #[test]
    fn bloom_filter_prunes_only_on_definite_miss() {
        let mut bits = [0u8; crate::colstats::codec::BLOOM_BYTES];
        crate::colstats::codec::bloom_add(&mut bits, b"hello");
        let blob = encode_colstats(&[EncodedTableStats {
            table: "t".into(),
            unknown: false,
            cols: vec![(
                1,
                KIND_BLOOM,
                ColStat::Bloom {
                    has_null: false,
                    has_non_null: true,
                    bits,
                },
            )],
        }])
        .unwrap();
        let props = vec![furnacedb_kv::SstBlockProperty {
            name: COLSTATS_PROPERTY.into(),
            data: blob,
        }];
        let cfg = config(SkipIndexKind::BloomFilter, "s", 1);
        let f = build_block_filter(
            &schema(),
            "t",
            Some(&where_of("SELECT * FROM t WHERE s = 'absent'")),
            &cfg,
        )
        .unwrap();
        assert!(!f(&props));
        let f = build_block_filter(
            &schema(),
            "t",
            Some(&where_of("SELECT * FROM t WHERE s = 'hello'")),
            &cfg,
        )
        .unwrap();
        assert!(f(&props));
        let f = build_block_filter(
            &schema(),
            "t",
            Some(&where_of("SELECT * FROM t WHERE s IN ('x', 'absent')")),
            &cfg,
        )
        .unwrap();
        assert!(!f(&props));
    }
}
