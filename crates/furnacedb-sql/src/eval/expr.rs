//! Expression evaluation control flow, boolean logic and depth budget.

use crate::error::{Error, Result};
use crate::parse::{BinOp, Expr, UnOp};
use crate::scope::{resolve_col, Scope};
use crate::value::{value_from_literal, Value};

use super::funcs::eval_scalar_func;
use super::values::{cmp_values, eval_arith, like_match};
use super::MAX_EVAL_DEPTH;

pub(super) fn int_result(x: i64) -> Value {
    Value::Integer(x)
}

pub(super) fn real_result(x: f64) -> Value {
    Value::Real(x)
}

/// Evaluates a WHERE predicate: NULL is unknown (false).
///
/// 对应 Go: `EvalWhere`.
pub fn eval_where(e: &Expr, scope: &Scope) -> Result<bool> {
    let v = eval_expr(e, scope)?;
    let b = to_bool(&v)?;
    Ok(b.unwrap_or(false))
}

/// The WHERE truthiness rule: NULL is unknown (`None`); integers and reals
/// are true when non-zero. Text/blob/vec conditions are rejected.
///
/// 对应 Go: `ToBool`.
pub fn to_bool(v: &Value) -> Result<Option<bool>> {
    match v {
        Value::Null => Ok(None),
        Value::Integer(x) => Ok(Some(*x != 0)),
        Value::Real(x) => Ok(Some(*x != 0.0)),
        Value::Text(_) | Value::Blob(_) | Value::Vec(_) => Err(Error::TypeMismatch),
    }
}

/// Evaluates an expression against a row scope.
///
/// 对应 Go: `EvalExpr`.
pub fn eval_expr(e: &Expr, scope: &Scope) -> Result<Value> {
    eval_expr_at(e, scope, 0)
}

fn eval_expr_at(e: &Expr, scope: &Scope, depth: usize) -> Result<Value> {
    if depth >= MAX_EVAL_DEPTH {
        return Err(Error::NestingTooDeep);
    }
    match e {
        Expr::Literal(lit) => Ok(value_from_literal(lit)),
        Expr::Column(c) => resolve_col(scope, c.table.as_deref(), &c.name),
        Expr::Star | Expr::TableStar(_) => Err(Error::UnexpectedStar),
        Expr::Unary { op, expr } => {
            let v = eval_expr_at(expr, scope, depth + 1)?;
            match op {
                UnOp::Not => {
                    let b = to_bool(&v)?;
                    match b {
                        None => Ok(Value::Null),
                        Some(true) => Ok(int_result(0)),
                        Some(false) => Ok(int_result(1)),
                    }
                }
                UnOp::Neg => match v {
                    Value::Integer(x) => {
                        if x == i64::MIN {
                            Err(Error::Overflow)
                        } else {
                            Ok(int_result(-x))
                        }
                    }
                    Value::Real(x) => Ok(real_result(-x)),
                    Value::Null => Ok(Value::Null),
                    _ => Err(Error::TypeMismatch),
                },
            }
        }
        Expr::Binary { op, left, right } => eval_binary_at(*op, left, right, scope, depth),
        Expr::IsNull(inner) => {
            let v = eval_expr_at(inner, scope, depth + 1)?;
            Ok(int_result(if v.is_null() { 1 } else { 0 }))
        }
        Expr::IsNotNull(inner) => {
            let v = eval_expr_at(inner, scope, depth + 1)?;
            Ok(int_result(if v.is_null() { 0 } else { 1 }))
        }
        Expr::Between { expr, lo, hi, not } => {
            let v = eval_expr_at(expr, scope, depth + 1)?;
            let lo = eval_expr_at(lo, scope, depth + 1)?;
            let hi = eval_expr_at(hi, scope, depth + 1)?;
            let ge = cmp_values(&v, &lo, BinOp::Gte)?;
            let le = cmp_values(&v, &hi, BinOp::Lte)?;
            let r = and3(ge, le);
            match r {
                None => Ok(Value::Null),
                Some(b) => Ok(int_result(if b != *not { 1 } else { 0 })),
            }
        }
        Expr::InList { expr, list, not } => eval_in_at(expr, list, *not, scope, depth),
        Expr::Func(f) => eval_func_at(&f.name, &f.args, scope, depth),
        Expr::Agg(_) => Err(Error::UnexpectedAggregate),
    }
}

/// Kleene three-valued AND: `None` represents UNKNOWN.
///
/// 对应 Go: `And3`.
pub fn and3(a: Option<bool>, b: Option<bool>) -> Option<bool> {
    if a == Some(false) {
        return Some(false);
    }
    if b == Some(false) {
        return Some(false);
    }
    if a.is_none() || b.is_none() {
        return None;
    }
    Some(true)
}

/// Kleene three-valued OR: `None` represents UNKNOWN.
///
/// 对应 Go: `Or3`.
pub fn or3(a: Option<bool>, b: Option<bool>) -> Option<bool> {
    if a == Some(true) {
        return Some(true);
    }
    if b == Some(true) {
        return Some(true);
    }
    if a.is_none() || b.is_none() {
        return None;
    }
    Some(false)
}

/// Evaluates a binary operator. Both operands are pure, so both are evaluated
/// before combining; errors from either surface deterministically.
///
/// 对应 Go: `EvalBinary`.
pub fn eval_binary(op: BinOp, l: &Expr, r: &Expr, scope: &Scope) -> Result<Value> {
    eval_binary_at(op, l, r, scope, 0)
}

fn eval_binary_at(op: BinOp, l: &Expr, r: &Expr, scope: &Scope, depth: usize) -> Result<Value> {
    if depth >= MAX_EVAL_DEPTH {
        return Err(Error::NestingTooDeep);
    }
    if op == BinOp::And || op == BinOp::Or {
        let lv = eval_expr_at(l, scope, depth + 1)?;
        let rv = eval_expr_at(r, scope, depth + 1)?;
        let lb = to_bool(&lv)?;
        let rb = to_bool(&rv)?;
        let out = if op == BinOp::And {
            and3(lb, rb)
        } else {
            or3(lb, rb)
        };
        return Ok(match out {
            None => Value::Null,
            Some(true) => int_result(1),
            Some(false) => int_result(0),
        });
    }
    let lv = eval_expr_at(l, scope, depth + 1)?;
    let rv = eval_expr_at(r, scope, depth + 1)?;
    match op {
        BinOp::Add | BinOp::Sub | BinOp::Mul | BinOp::Div | BinOp::Mod => eval_arith(op, &lv, &rv),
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
            let b = cmp_values(&lv, &rv, op)?;
            Ok(match b {
                None => Value::Null,
                Some(true) => int_result(1),
                Some(false) => int_result(0),
            })
        }
        BinOp::Like | BinOp::NotLike => {
            if lv.is_null() || rv.is_null() {
                return Ok(Value::Null);
            }
            match (&lv, &rv) {
                (Value::Text(s), Value::Text(pat)) => {
                    let m = like_match(s, pat);
                    let res = if op == BinOp::NotLike { !m } else { m };
                    Ok(int_result(if res { 1 } else { 0 }))
                }
                _ => Err(Error::TypeMismatch),
            }
        }
        _ => Err(Error::UnsupportedOperator),
    }
}

/// Evaluates `e [NOT] IN (list...)` with three-valued logic.
///
/// 对应 Go: `EvalIn`.
pub fn eval_in(e: &Expr, list: &[Expr], not: bool, scope: &Scope) -> Result<Value> {
    eval_in_at(e, list, not, scope, 0)
}

fn eval_in_at(e: &Expr, list: &[Expr], not: bool, scope: &Scope, depth: usize) -> Result<Value> {
    if depth >= MAX_EVAL_DEPTH {
        return Err(Error::NestingTooDeep);
    }
    let v = eval_expr_at(e, scope, depth + 1)?;
    let mut null_seen = v.is_null();
    for item in list {
        let iv = eval_expr_at(item, scope, depth + 1)?;
        if iv.is_null() {
            null_seen = true;
            continue;
        }
        if v.is_null() {
            continue;
        }
        let eq = cmp_values(&v, &iv, BinOp::Eq)?;
        if eq == Some(true) {
            return Ok(int_result(if not { 0 } else { 1 }));
        }
    }
    // No definite match: NULL if any unknown participated, else the
    // opposite verdict.
    if null_seen {
        return Ok(Value::Null);
    }
    Ok(int_result(if not { 1 } else { 0 }))
}

/// Evaluates a scalar function call's arguments left-to-right and dispatches
/// on the function name.
///
/// 对应 Go: `EvalFunc`.
pub fn eval_func(name: &str, args: &[Expr], scope: &Scope) -> Result<Value> {
    eval_func_at(name, args, scope, 0)
}

fn eval_func_at(name: &str, args: &[Expr], scope: &Scope, depth: usize) -> Result<Value> {
    if depth >= MAX_EVAL_DEPTH {
        return Err(Error::NestingTooDeep);
    }
    let mut items = Vec::with_capacity(args.len());
    for a in args {
        items.push(eval_expr_at(a, scope, depth + 1)?);
    }
    eval_scalar_func(name, &items)
}
