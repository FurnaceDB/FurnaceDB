//! Pure predicate helpers shared by scan planning.
//!
//! The `expr_may_error` classifier is deliberately conservative: it only
//! returns `false` for expression shapes whose evaluation is proven not to
//! raise (typed column/literal comparisons, AND/OR/NOT of boolean-safe
//! expressions, IS [NOT] NULL, and same-kind LIKE). Anything else falls back
//! to the legacy scan path so existing residual-error semantics
//! (`sql_index_seek_zero_rows_still_raises_residual_errors`) are preserved.

use std::collections::{HashMap, HashSet};

use crate::eval::eval_expr;
use crate::parse::{BinOp, Expr, Literal};
use crate::scope::Scope;
use crate::value::{TableSchema, Value};

/// Splits top-level `AND` conjuncts; OR and other nodes stay whole.
pub(crate) fn conjuncts(e: &Expr, out: &mut Vec<Expr>) {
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

/// Evaluates a constant expression against an empty scope.
///
/// Returns `None` on any evaluation error; callers must fall back to the
/// sequential path instead of propagating a planning error (the legacy path
/// decides whether/when row predicates surface errors).
pub(super) fn eval_const(expr: &Expr) -> Option<Value> {
    eval_expr(expr, &Scope::new()).ok()
}

/// Converts an equality constant to the value kind stored in `col`
/// (int<->real numeric equivalence with signed-zero canonicalization) so index
/// seeks cannot miss rows or silently hide strict type errors.
pub(super) fn normalize_seek_value(schema: &TableSchema, col: &str, v: &Value) -> Option<Value> {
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

/// Static value kind of an expression that is proven to evaluate without
/// error. `None` means "could raise or is unsupported" (conservative).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ValueKind {
    Null,
    Integer,
    Real,
    Text,
    Blob,
    Vector,
}

impl ValueKind {
    /// Whether `to_bool` accepts values of this kind (NULL/INTEGER/REAL).
    pub(crate) fn predicate_safe(self) -> bool {
        matches!(self, ValueKind::Null | ValueKind::Integer | ValueKind::Real)
    }
}

fn column_kind_for(schema: &TableSchema, name: &str) -> Option<ValueKind> {
    let ci = schema.col_index(name)?;
    Some(match schema.cols[ci].ctype {
        crate::parse::ColType::Integer => ValueKind::Integer,
        crate::parse::ColType::Real => ValueKind::Real,
        crate::parse::ColType::Text => ValueKind::Text,
        crate::parse::ColType::Blob => ValueKind::Blob,
        crate::parse::ColType::Vector => ValueKind::Vector,
    })
}

fn comparable(a: ValueKind, b: ValueKind) -> bool {
    if a == ValueKind::Null || b == ValueKind::Null {
        // cmp_values checks NULL before type dispatch.
        return true;
    }
    matches!(
        (a, b),
        (
            ValueKind::Integer | ValueKind::Real,
            ValueKind::Integer | ValueKind::Real
        ) | (ValueKind::Text, ValueKind::Text)
            | (ValueKind::Blob, ValueKind::Blob)
    )
}

/// Returns the static result kind iff evaluating `e` cannot raise, using
/// `resolve(table, column)` to look up qualified/unqualified columns across
/// one or more tables.
fn value_kind_with<F>(e: &Expr, resolve: &F) -> Option<ValueKind>
where
    F: Fn(Option<&str>, &str) -> Option<ValueKind>,
{
    match e {
        Expr::Literal(lit) => Some(match lit {
            Literal::Null => ValueKind::Null,
            Literal::Integer(_) => ValueKind::Integer,
            Literal::Real(_) => ValueKind::Real,
            Literal::Text(_) => ValueKind::Text,
            Literal::Blob(_) => ValueKind::Blob,
        }),
        Expr::Column(c) => resolve(c.table.as_deref(), &c.name),
        Expr::Star | Expr::TableStar(_) | Expr::Func(_) | Expr::Agg(_) => None,
        Expr::Unary { op, expr } => match op {
            crate::parse::UnOp::Not => {
                let inner = value_kind_with(expr, resolve)?;
                if inner.predicate_safe() {
                    Some(ValueKind::Integer)
                } else {
                    None
                }
            }
            crate::parse::UnOp::Neg => None, // integer overflow is a possible error
        },
        Expr::Binary { op, left, right } => match op {
            BinOp::And | BinOp::Or => {
                let l = value_kind_with(left, resolve)?;
                let r = value_kind_with(right, resolve)?;
                if l.predicate_safe() && r.predicate_safe() {
                    Some(ValueKind::Integer)
                } else {
                    None
                }
            }
            BinOp::Eq | BinOp::Neq | BinOp::Lt | BinOp::Lte | BinOp::Gt | BinOp::Gte => {
                let l = value_kind_with(left, resolve)?;
                let r = value_kind_with(right, resolve)?;
                if comparable(l, r) {
                    Some(ValueKind::Integer)
                } else {
                    None
                }
            }
            BinOp::Like | BinOp::NotLike => {
                let l = value_kind_with(left, resolve)?;
                let r = value_kind_with(right, resolve)?;
                let ok = |k: ValueKind| matches!(k, ValueKind::Null | ValueKind::Text);
                if ok(l) && ok(r) {
                    Some(ValueKind::Integer)
                } else {
                    None
                }
            }
            BinOp::Add | BinOp::Sub | BinOp::Mul | BinOp::Div | BinOp::Mod | BinOp::Concat => None,
        },
        Expr::IsNull(inner) | Expr::IsNotNull(inner) => {
            let _ = value_kind_with(inner, resolve)?;
            Some(ValueKind::Integer)
        }
        Expr::Between {
            expr,
            lo,
            hi,
            not: _,
        } => {
            let v = value_kind_with(expr, resolve)?;
            let l = value_kind_with(lo, resolve)?;
            let h = value_kind_with(hi, resolve)?;
            if comparable(v, l) && comparable(v, h) {
                Some(ValueKind::Integer)
            } else {
                None
            }
        }
        Expr::InList { expr, list, not: _ } => {
            let v = value_kind_with(expr, resolve)?;
            for item in list {
                let k = value_kind_with(item, resolve)?;
                if !comparable(v, k) {
                    return None;
                }
            }
            Some(ValueKind::Integer)
        }
    }
}

fn value_kind(schema: &TableSchema, alias: &str, e: &Expr) -> Option<ValueKind> {
    let resolve = |table: Option<&str>, name: &str| -> Option<ValueKind> {
        if table.is_some_and(|t| t != alias) {
            return None;
        }
        column_kind_for(schema, name)
    };
    value_kind_with(e, &resolve)
}

/// Multi-table variant of `expr_may_error` used by join planning: resolves
/// columns through `resolve(table_alias, column_name)`; unqualified columns
/// must be handled conservatively by the caller's resolver.
pub(crate) fn expr_may_error_with<F>(e: &Expr, resolve: &F) -> bool
where
    F: Fn(Option<&str>, &str) -> Option<ValueKind>,
{
    match value_kind_with(e, resolve) {
        Some(kind) => !kind.predicate_safe(),
        None => true,
    }
}

/// `true` if evaluating `where_clause` (or any subexpression) could raise an
/// error, or if the predicate result is not boolean-convertible.
pub(crate) fn expr_may_error(schema: &TableSchema, alias: &str, e: &Expr) -> bool {
    match value_kind(schema, alias, e) {
        Some(kind) => !kind.predicate_safe(),
        None => true,
    }
}

/// `true` if evaluating a scalar SELECT-list expression could raise. Unlike
/// `expr_may_error`, any known non-erroring result kind (text/blob/vector) is
/// acceptable here; only the evaluation itself must be total.
pub(crate) fn scalar_may_error(schema: &TableSchema, alias: &str, e: &Expr) -> bool {
    value_kind(schema, alias, e).is_none()
}

/// Extracts normalized constant equalities from top-level AND conjuncts.
///
/// Returns `(eq, blocked)` where `blocked` names columns that had a
/// non-seekable/type-mismatched equality (legacy planner forces sequential
/// scan for those). This mirrors the existing `plan_table_use` rules so range
/// planning and equality-prefix planning agree on which predicates are usable.
pub(super) fn extract_equalities(
    schema: &TableSchema,
    alias: &str,
    where_clause: &Expr,
) -> (HashMap<String, Value>, HashSet<String>) {
    let mut list: Vec<Expr> = Vec::new();
    conjuncts(where_clause, &mut list);
    let mut eq: HashMap<String, Value> = HashMap::new();
    let mut blocked: HashSet<String> = HashSet::new();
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
            let Some(v) = eval_const(other) else {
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
                    blocked.insert(cref.name.clone());
                    eq.remove(&cref.name);
                }
            }
        }
    }
    (eq, blocked)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::parse::parse;

    fn schema() -> TableSchema {
        TableSchema {
            name: "t".to_string(),
            cols: vec![
                crate::value::ColSchema {
                    name: "id".into(),
                    ctype: crate::parse::ColType::Integer,
                    vec_dims: 0,
                    not_null: false,
                    pk: true,
                    default: None,
                },
                crate::value::ColSchema {
                    name: "name".into(),
                    ctype: crate::parse::ColType::Text,
                    vec_dims: 0,
                    not_null: false,
                    pk: false,
                    default: None,
                },
                crate::value::ColSchema {
                    name: "r".into(),
                    ctype: crate::parse::ColType::Real,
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

    fn where_expr(sql: &str) -> Expr {
        let p = parse(sql).expect("parse");
        let crate::parse::Stmt::Select(sel) = p.stmt else {
            panic!("not select");
        };
        sel.where_clause.expect("where")
    }

    #[test]
    fn safe_predicates_are_classified_conservatively() {
        let s = schema();
        assert!(!expr_may_error(
            &s,
            "t",
            &where_expr("SELECT * FROM t WHERE id = 5")
        ));
        assert!(!expr_may_error(
            &s,
            "t",
            &where_expr("SELECT * FROM t WHERE id > 1 AND r <= 2.5")
        ));
        assert!(!expr_may_error(
            &s,
            "t",
            &where_expr("SELECT * FROM t WHERE id BETWEEN 1 AND 5")
        ));
        assert!(!expr_may_error(
            &s,
            "t",
            &where_expr("SELECT * FROM t WHERE name LIKE 'a%'")
        ));
        assert!(!expr_may_error(
            &s,
            "t",
            &where_expr("SELECT * FROM t WHERE id IN (1, 2, NULL)")
        ));
        // Potential errors stay on the legacy path.
        assert!(expr_may_error(
            &s,
            "t",
            &where_expr("SELECT * FROM t WHERE 1/0 = 1")
        ));
        assert!(expr_may_error(
            &s,
            "t",
            &where_expr("SELECT * FROM t WHERE name = 10")
        ));
        assert!(expr_may_error(
            &s,
            "t",
            &where_expr("SELECT * FROM t WHERE name")
        ));
        assert!(expr_may_error(
            &s,
            "t",
            &where_expr("SELECT * FROM t WHERE id = unknown_col")
        ));
    }
}
