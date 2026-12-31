//! Hash equi-join planning and conservative bucket-key encoding.
//!
//! Bucket keys are only a coarse filter: they may place unequal values in the
//! same bucket (e.g. adjacent integers that round to the same f64), but equal
//! SQL values must always map to the same key. Candidate pairs therefore
//! always re-evaluate the complete original `ON` predicate.
#![allow(dead_code)]

use crate::error::Result;
use crate::parse::{BinOp, ColType, ColumnRef, Expr};
use crate::scope::resolve_col;
use crate::scope::Scope;
use crate::value::{TableSchema, Value};

use super::predicates::{conjuncts, expr_may_error_with, ValueKind};

/// Hash-bucket kind for one equi-join key pair.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub(crate) enum JoinKeyKind {
    /// Integer/Real columns share one canonical f64 bucket encoding.
    Numeric,
    Text,
    Blob,
}

/// One left-column = right-column pair.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct JoinKeyPair {
    pub(crate) left: ColumnRef,
    pub(crate) right: ColumnRef,
    pub(crate) kind: JoinKeyKind,
}

/// Hash join plan; `residual_on` is always the complete original `ON`.
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct HashJoinPlan {
    pub(crate) keys: Vec<JoinKeyPair>,
    pub(crate) residual_on: Expr,
}

/// Chosen join execution strategy.
#[derive(Clone, Debug, PartialEq)]
pub(crate) enum JoinPlan {
    HashEqui(HashJoinPlan),
    NestedLoop,
}

fn kind_of(ctype: ColType) -> Option<ValueKind> {
    match ctype {
        ColType::Integer => Some(ValueKind::Integer),
        ColType::Real => Some(ValueKind::Real),
        ColType::Text => Some(ValueKind::Text),
        ColType::Blob => Some(ValueKind::Blob),
        ColType::Vector => Some(ValueKind::Vector),
    }
}

fn find_col_type(schema: &TableSchema, name: &str) -> Option<ColType> {
    let ci = schema.col_index(name)?;
    Some(schema.cols[ci].ctype)
}

/// Plans a hash equi-join when every safety condition holds; otherwise
/// returns `JoinPlan::NestedLoop`.
///
/// `left_tables` holds `(alias, schema)` for the current left input (base
/// table plus previously joined tables); `right_alias`/`right_schema` is the
/// table being joined. Only qualified, directly indexed equi-column pairs are
/// used; unqualified or expression keys fall back to nested loop.
pub(crate) fn plan_join(
    left_tables: &[(&str, &TableSchema)],
    right_alias: &str,
    right_schema: &TableSchema,
    on: &Expr,
) -> JoinPlan {
    fn lookup<'a>(
        left_tables: &[(&str, &'a TableSchema)],
        right_alias: &str,
        right_schema: &'a TableSchema,
        alias: &str,
    ) -> Option<&'a TableSchema> {
        if alias == right_alias {
            Some(right_schema)
        } else {
            left_tables
                .iter()
                .find(|(a, _)| *a == alias)
                .map(|(_, s)| *s)
        }
    }

    let resolver = |table: Option<&str>, name: &str| -> Option<ValueKind> {
        let alias = table?;
        let schema = lookup(left_tables, right_alias, right_schema, alias)?;
        let ctype = find_col_type(schema, name)?;
        kind_of(ctype)
    };
    if expr_may_error_with(on, &resolver) {
        return JoinPlan::NestedLoop;
    }

    let is_left_alias = |alias: &str| left_tables.iter().any(|(a, _)| *a == alias);
    let mut list = Vec::new();
    conjuncts(on, &mut list);
    let mut keys: Vec<JoinKeyPair> = Vec::new();
    for c in &list {
        let Expr::Binary {
            op: BinOp::Eq,
            left,
            right,
        } = c
        else {
            continue;
        };
        let (Expr::Column(l), Expr::Column(r)) = (left.as_ref(), right.as_ref()) else {
            continue;
        };
        let (Some(la), Some(ra)) = (l.table.as_deref(), r.table.as_deref()) else {
            continue;
        };
        let (lcol, rcol) = if is_left_alias(la) && ra == right_alias {
            (l, r)
        } else if is_left_alias(ra) && la == right_alias {
            (r, l)
        } else {
            continue;
        };
        let Some(l_alias) = lcol.table.as_deref() else {
            continue;
        };
        let Some(r_alias) = rcol.table.as_deref() else {
            continue;
        };
        let Some(lschema) = lookup(left_tables, right_alias, right_schema, l_alias) else {
            continue;
        };
        let Some(rschema) = lookup(left_tables, right_alias, right_schema, r_alias) else {
            continue;
        };
        let (Some(lt), Some(rt)) = (
            find_col_type(lschema, &lcol.name),
            find_col_type(rschema, &rcol.name),
        ) else {
            continue;
        };
        let kind = match (lt, rt) {
            (ColType::Integer | ColType::Real, ColType::Integer | ColType::Real) => {
                JoinKeyKind::Numeric
            }
            (ColType::Text, ColType::Text) => JoinKeyKind::Text,
            (ColType::Blob, ColType::Blob) => JoinKeyKind::Blob,
            _ => continue,
        };
        keys.push(JoinKeyPair {
            left: lcol.clone(),
            right: rcol.clone(),
            kind,
        });
    }
    if keys.is_empty() {
        JoinPlan::NestedLoop
    } else {
        JoinPlan::HashEqui(HashJoinPlan {
            keys,
            residual_on: on.clone(),
        })
    }
}

/// Encodes one side's join key values into a canonical bucket key.
///
/// Returns `None` for NULL keys (SQL `=` never matches NULL) or values whose
/// runtime type/kind is incompatible (caller treats the row as non-matching;
/// direct column keys are schema-checked at planning time).
pub(crate) fn join_bucket_key(values: &[Value], kinds: &[JoinKeyKind]) -> Option<Vec<u8>> {
    if values.len() != kinds.len() {
        return None;
    }
    let mut out = Vec::with_capacity(values.len() * 10);
    for (v, kind) in values.iter().zip(kinds.iter()) {
        if v.is_null() {
            return None;
        }
        match kind {
            JoinKeyKind::Numeric => {
                let mut f = match v {
                    Value::Integer(x) => *x as f64,
                    Value::Real(r) => {
                        if !r.is_finite() {
                            return None;
                        }
                        *r
                    }
                    _ => return None,
                };
                if f == 0.0 {
                    f = 0.0; // canonicalize -0.0 to +0.0
                }
                out.push(1);
                out.extend_from_slice(&f.to_bits().to_be_bytes());
            }
            JoinKeyKind::Text => {
                let Value::Text(bytes) = v else {
                    return None;
                };
                out.push(2);
                out.extend_from_slice(&(bytes.len() as u64).to_be_bytes());
                out.extend_from_slice(bytes);
            }
            JoinKeyKind::Blob => {
                let Value::Blob(bytes) = v else {
                    return None;
                };
                out.push(3);
                out.extend_from_slice(&(bytes.len() as u64).to_be_bytes());
                out.extend_from_slice(bytes);
            }
        }
    }
    Some(out)
}

/// Evaluates a list of direct column references into a bucket key.
pub(crate) fn eval_join_key(
    scope: &Scope,
    cols: &[ColumnRef],
    kinds: &[JoinKeyKind],
) -> Result<Option<Vec<u8>>> {
    let mut values = Vec::with_capacity(cols.len());
    for col in cols {
        values.push(resolve_col(scope, col.table.as_deref(), &col.name)?);
    }
    Ok(join_bucket_key(&values, kinds))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::parse::parse;
    use crate::value::{ColSchema, IndexDef};

    fn col(name: &str, ctype: ColType, pk: bool) -> ColSchema {
        ColSchema {
            name: name.into(),
            ctype,
            vec_dims: 0,
            not_null: false,
            pk,
            default: None,
        }
    }

    fn schema(name: &str, cols: Vec<ColSchema>) -> TableSchema {
        let pk_index = cols.iter().position(|c| c.pk).unwrap_or(0) as i32;
        TableSchema {
            name: name.into(),
            cols,
            pk_index,
            indexes: Vec::<IndexDef>::new(),
        }
    }

    fn on_expr(sql: &str) -> Expr {
        let parsed = parse(sql).expect("parse");
        let crate::parse::Stmt::Select(sel) = parsed.stmt else {
            panic!("select expected");
        };
        sel.from[0].joins[0].on.clone()
    }

    #[test]
    fn bucket_keys_match_sql_equality_without_false_negatives() {
        assert_eq!(
            join_bucket_key(&[Value::Integer(1)], &[JoinKeyKind::Numeric]),
            join_bucket_key(&[Value::Real(1.0)], &[JoinKeyKind::Numeric])
        );
        assert_eq!(
            join_bucket_key(&[Value::Real(-0.0)], &[JoinKeyKind::Numeric]),
            join_bucket_key(&[Value::Real(0.0)], &[JoinKeyKind::Numeric])
        );
        assert_eq!(
            join_bucket_key(&[Value::Null], &[JoinKeyKind::Numeric]),
            None
        );
        assert_ne!(
            join_bucket_key(&[Value::Text(b"a".to_vec())], &[JoinKeyKind::Text]),
            join_bucket_key(&[Value::Blob(b"a".to_vec())], &[JoinKeyKind::Blob])
        );
        // Adjacent integers near 2^53 may collide in the f64 bucket; the
        // operator re-evaluates ON, so this is an allowed false positive.
        let a = join_bucket_key(
            &[Value::Integer(9_007_199_254_740_992)],
            &[JoinKeyKind::Numeric],
        );
        let b = join_bucket_key(
            &[Value::Integer(9_007_199_254_740_993)],
            &[JoinKeyKind::Numeric],
        );
        assert_eq!(a, b);
        // Multi-key framing prevents concatenation ambiguity.
        let k1 = join_bucket_key(
            &[Value::Text(b"a".to_vec()), Value::Text(b"bc".to_vec())],
            &[JoinKeyKind::Text, JoinKeyKind::Text],
        );
        let k2 = join_bucket_key(
            &[Value::Text(b"ab".to_vec()), Value::Text(b"c".to_vec())],
            &[JoinKeyKind::Text, JoinKeyKind::Text],
        );
        assert_ne!(k1, k2);
    }

    #[test]
    fn planner_extracts_only_safe_qualified_equi_keys() {
        let left = schema(
            "t",
            vec![
                col("id", ColType::Integer, true),
                col("a", ColType::Real, false),
                col("s", ColType::Text, false),
            ],
        );
        let right = schema(
            "u",
            vec![
                col("tid", ColType::Integer, true),
                col("x", ColType::Real, false),
                col("y", ColType::Text, false),
            ],
        );
        let left_tables = [("t", &left)];

        let plan = plan_join(
            &left_tables,
            "u",
            &right,
            &on_expr("SELECT * FROM t JOIN u ON t.id = u.tid AND t.a = u.x AND t.s = u.y;"),
        );
        let JoinPlan::HashEqui(plan) = plan else {
            panic!("expected hash plan");
        };
        assert_eq!(plan.keys.len(), 3);
        assert_eq!(plan.keys[0].kind, JoinKeyKind::Numeric);
        assert_eq!(plan.keys[2].kind, JoinKeyKind::Text);

        // Reversed operands still orient correctly.
        let plan = plan_join(
            &left_tables,
            "u",
            &right,
            &on_expr("SELECT * FROM t JOIN u ON u.tid = t.id;"),
        );
        assert!(matches!(plan, JoinPlan::HashEqui(_)));

        for bad in [
            "SELECT * FROM t JOIN u ON t.id < u.tid;",
            "SELECT * FROM t JOIN u ON id = u.tid;",
            "SELECT * FROM t JOIN u ON t.id = u.y;",
            "SELECT * FROM t JOIN u ON t.id = u.tid AND 1/0 = 1;",
            "SELECT * FROM t JOIN u ON t.id + 1 = u.tid;",
        ] {
            assert!(
                matches!(
                    plan_join(&left_tables, "u", &right, &on_expr(bad)),
                    JoinPlan::NestedLoop
                ),
                "{bad}"
            );
        }
    }
}
