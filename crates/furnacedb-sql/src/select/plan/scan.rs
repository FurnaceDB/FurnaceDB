//! Primary-key point/range planning over the ordered row key space.
//!
//! The row key layout is `DATA_PFX + table + "/" + encode_pk(pk)`. Only
//! `Integer`/`Real` `encode_pk` values are order-preserving relative to SQL
//! comparison; `Text`/`Blob` encode `len || bytes` and therefore support
//! equality/IN point lookups only, never byte-range bounds.
//!
//! All bounds are half-open `[lower, upper)` on complete row keys and are
//! clamped to the table's own key family so an unbounded side can never spill
//! into another table or keyspace.

use crate::error::Result;
use crate::exec::SQL;
use crate::parse::{BinOp, ColType, Expr};
use crate::value::{prefix_successor, row_key, row_prefix, TableSchema, Value};

use super::predicates::{conjuncts, eval_const, expr_may_error, normalize_seek_value};

const MAX_SCAN_POINTS: usize = 256;
const EXACT_LIMIT: f64 = 9_007_199_254_740_992.0; // 2^53

/// Half-open byte-key interval `[lower, upper)`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct KeyRange {
    pub(crate) lower: Option<Vec<u8>>,
    pub(crate) upper: Option<Vec<u8>>,
}

impl KeyRange {
    fn new(lower: Option<Vec<u8>>, upper: Option<Vec<u8>>) -> KeyRange {
        KeyRange { lower, upper }
    }
}

/// Planned physical access path for a single table scan.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum ScanAccess {
    /// Exact row keys, ascending and de-duplicated.
    PkPoints(Vec<Vec<u8>>),
    /// Disjoint ascending row-key intervals.
    PkRanges(Vec<KeyRange>),
}

/// Single-table scan plan. `select.rs` passes this to the table scan layer;
/// query projection/residual WHERE semantics stay unchanged.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct TableScanPlan {
    pub(crate) access: ScanAccess,
}

fn column_matches_pk(e: &Expr, alias: &str, pk_name: &str) -> bool {
    match e {
        Expr::Column(c) => c.name == pk_name && c.table.as_deref().is_none_or(|t| t == alias),
        _ => false,
    }
}

fn flip_op(op: BinOp) -> BinOp {
    match op {
        BinOp::Lt => BinOp::Gt,
        BinOp::Lte => BinOp::Gte,
        BinOp::Gt => BinOp::Lt,
        BinOp::Gte => BinOp::Lte,
        other => other,
    }
}

/// Converts a full row key + comparison op into a half-open range.
fn bound_for_key(key: Vec<u8>, op: BinOp) -> Option<KeyRange> {
    match op {
        BinOp::Gte => Some(KeyRange::new(Some(key), None)),
        BinOp::Gt => prefix_successor(&key).map(|next| KeyRange::new(Some(next), None)),
        BinOp::Lte => prefix_successor(&key).map(|next| KeyRange::new(None, Some(next))),
        BinOp::Lt => Some(KeyRange::new(None, Some(key))),
        _ => None,
    }
}

/// Returns an ordered key bound for `pk op value` when it is safe to derive
/// one. `None` means "do not use this predicate for pruning"; residual WHERE
/// still evaluates the original row, so ignoring it only widens the scan.
fn pk_op_bound(table: &str, pk_type: ColType, op: BinOp, v: &Value) -> Option<KeyRange> {
    match pk_type {
        ColType::Integer => integer_op_bound(table, op, v),
        ColType::Real => real_op_bound(table, op, v),
        // Text/Blob keys sort by (length, bytes), not SQL lexicographic order.
        ColType::Text | ColType::Blob | ColType::Vector => None,
    }
}

fn integer_op_bound(table: &str, op: BinOp, v: &Value) -> Option<KeyRange> {
    let key = match v {
        Value::Integer(x) => row_key(table, &Value::Integer(*x)).ok()?,
        Value::Real(r) => {
            if !r.is_finite() || r.abs() >= EXACT_LIMIT {
                // Near/above 2^53 an integer compared as f64 can round and
                // satisfy a predicate outside a naive integer bound. Ignore
                // this predicate instead of risking a false negative.
                return None;
            }
            let r = if *r == 0.0 { 0.0 } else { *r };
            // For `|r| < 2^53`, every integer in the bound's neighborhood is
            // exactly representable:
            //   gte: first included i = ceil(r)
            //   gt : first included i = floor(r) + 1
            //   lte: first excluded i = floor(r) + 1  (exclusive upper key)
            //   lt : first excluded i = ceil(r)       (exclusive upper key)
            let i: i64 = match op {
                BinOp::Gte | BinOp::Lt => r.ceil() as i64,
                BinOp::Gt | BinOp::Lte => (r.floor() as i64).checked_add(1)?,
                _ => return None,
            };
            let key = row_key(table, &Value::Integer(i)).ok()?;
            return match op {
                BinOp::Gte | BinOp::Gt => Some(KeyRange::new(Some(key), None)),
                BinOp::Lte | BinOp::Lt => Some(KeyRange::new(None, Some(key))),
                _ => None,
            };
        }
        _ => return None,
    };
    bound_for_key(key, op)
}

fn real_op_bound(table: &str, op: BinOp, v: &Value) -> Option<KeyRange> {
    let real = match v {
        Value::Real(r) => {
            if !r.is_finite() {
                return None;
            }
            if *r == 0.0 {
                0.0
            } else {
                *r
            }
        }
        Value::Integer(x) => *x as f64,
        _ => return None,
    };
    let key = row_key(table, &Value::Real(real)).ok()?;
    bound_for_key(key, op)
}

/// Clamps bounds to the table key family. Returns `None` when the clamped
/// interval is empty (caller skips this predicate rather than optimizing to
/// an empty result, preserving conservative error semantics).
fn clamp_range(table: &str, lower: Option<Vec<u8>>, upper: Option<Vec<u8>>) -> Option<KeyRange> {
    let base = row_prefix(table);
    let family_upper = prefix_successor(&base);
    let lower = match lower {
        Some(lo) if lo > base => Some(lo),
        _ => Some(base),
    };
    let upper = match (upper, family_upper) {
        (Some(up), Some(fam)) => Some(if up < fam { up } else { fam }),
        (Some(up), None) => Some(up),
        (None, Some(fam)) => Some(fam),
        (None, None) => None,
    };
    if let (Some(lo), Some(up)) = (&lower, &upper) {
        if lo >= up {
            return None;
        }
    }
    Some(KeyRange::new(lower, upper))
}

fn tighten(cur: &mut KeyRange, next: &KeyRange) {
    if let Some(lo) = &next.lower {
        if cur.lower.as_ref().is_none_or(|cur_lo| lo > cur_lo) {
            cur.lower = Some(lo.clone());
        }
    }
    if let Some(up) = &next.upper {
        if cur.upper.as_ref().is_none_or(|cur_up| up < cur_up) {
            cur.upper = Some(up.clone());
        }
    }
}

fn range_is_empty(r: &KeyRange) -> bool {
    matches!((&r.lower, &r.upper), (Some(lo), Some(up)) if lo >= up)
}

impl SQL {
    /// Plans a single-table scan from primary-key predicates in `WHERE`.
    ///
    /// Returns `Ok(None)` whenever the query should keep the existing
    /// sequential/equality-index path; `expr_may_error` gates the whole plan
    /// so pruning can never hide residual predicate errors.
    pub(crate) fn plan_table_scan(
        &self,
        schema: &TableSchema,
        alias: &str,
        where_clause: Option<&Expr>,
    ) -> Result<Option<TableScanPlan>> {
        let Some(where_clause) = where_clause else {
            return Ok(None);
        };
        if expr_may_error(schema, alias, where_clause) {
            return Ok(None);
        }
        if schema.pk_index < 0 || schema.pk_index as usize >= schema.cols.len() {
            return Ok(None);
        }
        let pk_col = &schema.cols[schema.pk_index as usize];
        if pk_col.ctype == ColType::Vector {
            return Ok(None);
        }
        let table = schema.name.as_str();
        let pk_name = pk_col.name.as_str();
        let pk_type = pk_col.ctype;

        let mut list = Vec::new();
        conjuncts(where_clause, &mut list);
        let mut points: Option<Vec<Value>> = None;
        let mut constraints: Vec<KeyRange> = Vec::new();

        for c in &list {
            match c {
                Expr::Binary { op, left, right }
                    if matches!(
                        op,
                        BinOp::Eq | BinOp::Lt | BinOp::Lte | BinOp::Gt | BinOp::Gte
                    ) =>
                {
                    // Find the PK column side; flip operator when it is on the
                    // right-hand side (`5 < id` == `id > 5`).
                    let (col, cmp, other) = match (left.as_ref(), right.as_ref()) {
                        (Expr::Column(col), other) => (col, *op, other),
                        (other, Expr::Column(col)) => (col, flip_op(*op), other),
                        _ => continue,
                    };
                    if col.name != pk_name || col.table.as_deref().is_some_and(|t| t != alias) {
                        continue;
                    }
                    let Some(v) = eval_const(other) else {
                        continue;
                    };
                    if cmp == BinOp::Eq {
                        if v.is_null() {
                            // `pk = NULL` matches no row; ignore for pruning
                            // (residual WHERE evaluates it on every row).
                            continue;
                        }
                        let Some(norm) = normalize_seek_value(schema, pk_name, &v) else {
                            return Ok(None);
                        };
                        match &mut points {
                            None => points = Some(vec![norm]),
                            Some(pts) => {
                                if !pts.contains(&norm) {
                                    // Conflicting equalities: do not optimize
                                    // an empty result (conservative semantics).
                                    return Ok(None);
                                }
                            }
                        }
                    } else if let Some(bound) = pk_op_bound(table, pk_type, cmp, &v) {
                        if let Some(clamped) = clamp_range(table, bound.lower, bound.upper) {
                            constraints.push(clamped);
                        }
                    }
                }
                Expr::Between {
                    expr,
                    lo,
                    hi,
                    not: false,
                } => {
                    if !column_matches_pk(expr, alias, pk_name) {
                        continue;
                    }
                    let Some(lo_v) = eval_const(lo) else { continue };
                    let Some(hi_v) = eval_const(hi) else { continue };
                    if let Some(b) = pk_op_bound(table, pk_type, BinOp::Gte, &lo_v) {
                        if let Some(clamped) = clamp_range(table, b.lower, b.upper) {
                            constraints.push(clamped);
                        }
                    }
                    if let Some(b) = pk_op_bound(table, pk_type, BinOp::Lte, &hi_v) {
                        if let Some(clamped) = clamp_range(table, b.lower, b.upper) {
                            constraints.push(clamped);
                        }
                    }
                }
                Expr::InList {
                    expr,
                    list: values,
                    not: false,
                } => {
                    if !column_matches_pk(expr, alias, pk_name) || values.len() > MAX_SCAN_POINTS {
                        continue;
                    }
                    let mut vals = Vec::new();
                    for item in values {
                        let Some(v) = eval_const(item) else {
                            return Ok(None);
                        };
                        if v.is_null() {
                            continue;
                        }
                        let Some(norm) = normalize_seek_value(schema, pk_name, &v) else {
                            // Type-mismatched IN may raise on non-null rows;
                            // fall back rather than risk hiding the error.
                            return Ok(None);
                        };
                        vals.push(norm);
                    }
                    if vals.is_empty() {
                        continue;
                    }
                    match &mut points {
                        None => points = Some(vals),
                        Some(pts) => {
                            pts.retain(|v| vals.contains(v));
                            if pts.is_empty() {
                                return Ok(None);
                            }
                        }
                    }
                }
                _ => {}
            }
        }

        // Build a half-open key interval from all range constraints.
        let base = row_prefix(table);
        let family_upper = prefix_successor(&base);
        let mut range = KeyRange::new(Some(base), family_upper);
        let mut has_range = false;
        for c in &constraints {
            tighten(&mut range, c);
            has_range = true;
        }

        if let Some(values) = points {
            let mut keys: Vec<Vec<u8>> = Vec::with_capacity(values.len());
            for v in &values {
                let key = match row_key(table, v) {
                    Ok(k) => k,
                    Err(_) => return Ok(None),
                };
                if has_range {
                    let in_lo = range.lower.as_ref().is_none_or(|lo| &key >= lo);
                    let in_hi = range.upper.as_ref().is_none_or(|up| &key < up);
                    if !(in_lo && in_hi) {
                        continue;
                    }
                }
                if !keys.contains(&key) {
                    keys.push(key);
                }
            }
            keys.sort();
            keys.dedup();
            if keys.is_empty() {
                return Ok(None);
            }
            return Ok(Some(TableScanPlan {
                access: ScanAccess::PkPoints(keys),
            }));
        }

        if has_range {
            if range_is_empty(&range) {
                return Ok(None);
            }
            return Ok(Some(TableScanPlan {
                access: ScanAccess::PkRanges(vec![range]),
            }));
        }

        Ok(None)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn prefix_successor_handles_ff_and_normal() {
        assert_eq!(prefix_successor(b"a"), Some(b"b".to_vec()));
        assert_eq!(prefix_successor(&[0xff]), None);
        assert_eq!(prefix_successor(&[0x01, 0xff]), Some(vec![0x02]));
    }

    #[test]
    fn integer_real_bounds_are_conservative_near_2_53() {
        let k = integer_op_bound("t", BinOp::Gte, &Value::Real(1.5)).expect("safe");
        assert!(k.lower.is_some());
        assert!(integer_op_bound("t", BinOp::Gte, &Value::Real(EXACT_LIMIT)).is_none());
        assert!(integer_op_bound("t", BinOp::Lte, &Value::Real(f64::NAN)).is_none());
    }
}
