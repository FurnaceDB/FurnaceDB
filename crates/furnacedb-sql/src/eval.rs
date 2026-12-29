//! Expression evaluation: strict typing, Kleene three-valued logic, checked
//! arithmetic, scalar functions and vector distances.
//!
//! 对应 Go: `sql/sql_eval.go`
//! 对应 Zig: `src/sql/sql_eval.zig`
//! 对应 Zig: `src/sql/sql_eval.zig`

use std::cmp::Ordering;

use crate::error::{Error, Result};
use crate::lex::ascii_equal_fold;
use crate::parse::{BinOp, Expr, UnOp};
use crate::scope::{resolve_col, Scope};
use crate::value::{value_from_literal, Value};
use crate::vec_glue::{self, Metric};

/// Maximum expression tree depth evaluated before returning
/// [`Error::NestingTooDeep`]. The parser bound (32 logical nesting levels) is
/// stricter than this tree-node bound, while direct API callers constructing
/// a deep AST are still protected from stack overflow.
pub(crate) const MAX_EVAL_DEPTH: usize = 128;

fn int_result(x: i64) -> Value {
    Value::Integer(x)
}

fn real_result(x: f64) -> Value {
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

/// Comparison with three-valued result: NULL input returns `None`.
/// int/real mix numerically; identical types compare natively; anything else
/// is [`Error::TypeMismatch`].
///
/// 对应 Go: `CmpValues`.
pub fn cmp_values(a: &Value, b: &Value, op: BinOp) -> Result<Option<bool>> {
    if a.is_null() || b.is_null() {
        return Ok(None);
    }

    let ord: i32 = match (a, b) {
        (Value::Integer(x), Value::Integer(y)) => {
            if x < y {
                -1
            } else if x > y {
                1
            } else {
                0
            }
        }
        (Value::Integer(_) | Value::Real(_), Value::Integer(_) | Value::Real(_)) => {
            let x = match a {
                Value::Integer(i) => *i as f64,
                Value::Real(r) => *r,
                _ => return Err(Error::TypeMismatch),
            };
            let y = match b {
                Value::Integer(i) => *i as f64,
                Value::Real(r) => *r,
                _ => return Err(Error::TypeMismatch),
            };
            // Matches Zig std.math.order: unordered (NaN) compares equal.
            if x < y {
                -1
            } else if x > y {
                1
            } else {
                0
            }
        }
        (Value::Text(x), Value::Text(y)) => match x.cmp(y) {
            Ordering::Less => -1,
            Ordering::Greater => 1,
            Ordering::Equal => 0,
        },
        (Value::Blob(x), Value::Blob(y)) => match x.cmp(y) {
            Ordering::Less => -1,
            Ordering::Greater => 1,
            Ordering::Equal => 0,
        },
        _ => return Err(Error::TypeMismatch),
    };
    let res = match op {
        BinOp::Eq => ord == 0,
        BinOp::Neq => ord != 0,
        BinOp::Lt => ord < 0,
        BinOp::Lte => ord <= 0,
        BinOp::Gt => ord > 0,
        BinOp::Gte => ord >= 0,
        _ => return Err(Error::UnsupportedOperator),
    };
    Ok(Some(res))
}

/// The ORDER BY / DISTINCT total order: NULL sorts first on ASC (SQLite
/// convention; DESC reverses at the sort site). Cross-type compares by
/// [`type_rank`]; same-type vec compares bytewise.
///
/// 对应 Go: `CompareValues`.
pub fn compare_values(a: &Value, b: &Value) -> Ordering {
    if matches!(a, Value::Null) && matches!(b, Value::Null) {
        return Ordering::Equal;
    }
    if matches!(a, Value::Null) {
        return Ordering::Less;
    }
    if matches!(b, Value::Null) {
        return Ordering::Greater;
    }
    match (a, b) {
        (Value::Integer(x), Value::Integer(y)) => x.cmp(y),
        (Value::Integer(_) | Value::Real(_), Value::Integer(_) | Value::Real(_)) => {
            let x = match a {
                Value::Integer(i) => *i as f64,
                Value::Real(r) => *r,
                _ => 0.0,
            };
            let y = match b {
                Value::Integer(i) => *i as f64,
                Value::Real(r) => *r,
                _ => 0.0,
            };
            if x < y {
                Ordering::Less
            } else if x > y {
                Ordering::Greater
            } else {
                Ordering::Equal
            }
        }
        (Value::Text(x), Value::Text(y)) => x.cmp(y),
        (Value::Blob(x), Value::Blob(y)) => x.cmp(y),
        (Value::Vec(x), Value::Vec(y)) => x.cmp(y),
        _ => {
            let ra = type_rank(a);
            let rb = type_rank(b);
            if ra < rb {
                Ordering::Less
            } else if ra > rb {
                Ordering::Greater
            } else {
                Ordering::Equal
            }
        }
    }
}

/// Orders value types for cross-type total ordering.
///
/// 对应 Go: `TypeRank`.
pub fn type_rank(v: &Value) -> u8 {
    match v {
        Value::Null => 0,
        Value::Integer(_) | Value::Real(_) => 1,
        Value::Text(_) => 2,
        Value::Blob(_) => 3,
        Value::Vec(_) => 4,
    }
}

/// Evaluates `+ - * / %` with checked i64 arithmetic and float64 promotion
/// when either operand is REAL.
///
/// 对应 Go: `EvalArith`.
pub fn eval_arith(op: BinOp, a: &Value, b: &Value) -> Result<Value> {
    if a.is_null() || b.is_null() {
        return Ok(Value::Null);
    }
    if !matches!(a, Value::Real(_)) && !matches!(b, Value::Real(_)) {
        let (Value::Integer(x), Value::Integer(y)) = (a, b) else {
            return Err(Error::TypeMismatch);
        };
        let (x, y) = (*x, *y);
        return match op {
            BinOp::Add => {
                if (y > 0 && x > i64::MAX - y) || (y < 0 && x < i64::MIN - y) {
                    return Err(Error::Overflow);
                }
                Ok(int_result(x + y))
            }
            BinOp::Sub => {
                if (y < 0 && x > i64::MAX + y) || (y > 0 && x < i64::MIN + y) {
                    return Err(Error::Overflow);
                }
                Ok(int_result(x - y))
            }
            BinOp::Mul => {
                if x == 0 || y == 0 {
                    return Ok(int_result(0));
                }
                if (x == i64::MIN && y == -1) || (y == i64::MIN && x == -1) {
                    return Err(Error::Overflow);
                }
                let z = x.wrapping_mul(y);
                if z / y != x {
                    return Err(Error::Overflow);
                }
                Ok(int_result(z))
            }
            BinOp::Div => {
                if y == 0 {
                    return Err(Error::DivisionByZero);
                }
                if x == i64::MIN && y == -1 {
                    return Err(Error::NumericOverflow);
                }
                Ok(int_result(x / y))
            }
            BinOp::Mod => {
                if y == 0 {
                    return Err(Error::DivisionByZero);
                }
                if x == i64::MIN && y == -1 {
                    return Err(Error::NumericOverflow);
                }
                // Zig @mod: floored modulo with the sign of the divisor.
                let mut r = x % y;
                if r != 0 && ((r < 0) != (y < 0)) {
                    r += y;
                }
                Ok(int_result(r))
            }
            _ => Err(Error::UnsupportedOperator),
        };
    }
    let x = match a {
        Value::Integer(i) => *i as f64,
        Value::Real(r) => *r,
        _ => return Err(Error::TypeMismatch),
    };
    let y = match b {
        Value::Integer(i) => *i as f64,
        Value::Real(r) => *r,
        _ => return Err(Error::TypeMismatch),
    };
    match op {
        BinOp::Add => Ok(real_result(x + y)),
        BinOp::Sub => Ok(real_result(x - y)),
        BinOp::Mul => Ok(real_result(x * y)),
        BinOp::Div => {
            if y == 0.0 {
                return Err(Error::DivisionByZero);
            }
            Ok(real_result(x / y))
        }
        BinOp::Mod => Err(Error::TypeMismatch),
        _ => Err(Error::UnsupportedOperator),
    }
}

/// Matches SQL LIKE: `%` matches any run of bytes, `_` matches one byte.
/// There is no ESCAPE clause.
///
/// 对应 Go: `LikeMatch`.
pub fn like_match(s: &[u8], pat: &[u8]) -> bool {
    let mut si = 0usize;
    let mut pi = 0usize;
    let mut star: i64 = -1;
    let mut match_idx = 0usize;
    while si < s.len() {
        if pi < pat.len() && (pat[pi] == b'_' || pat[pi] == s[si]) {
            si += 1;
            pi += 1;
        } else if pi < pat.len() && pat[pi] == b'%' {
            star = pi as i64;
            match_idx = si;
            pi += 1;
        } else if star >= 0 {
            pi = star as usize + 1;
            match_idx += 1;
            si = match_idx;
        } else {
            return false;
        }
    }
    while pi < pat.len() && pat[pi] == b'%' {
        pi += 1;
    }
    pi == pat.len()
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

/// Applies a pure scalar function to evaluated arguments (shared by row and
/// group evaluation).
///
/// 对应 Go: `EvalScalarFunc`.
pub fn eval_scalar_func(name: &str, items: &[Value]) -> Result<Value> {
    if ascii_equal_fold(name, "coalesce") {
        if items.is_empty() {
            return Err(Error::ArityMismatch);
        }
        for item in items {
            if !item.is_null() {
                return Ok(item.clone());
            }
        }
        return Ok(Value::Null);
    }
    if ascii_equal_fold(name, "length") {
        if items.len() != 1 {
            return Err(Error::ArityMismatch);
        }
        return match &items[0] {
            Value::Null => Ok(Value::Null),
            Value::Text(t) => Ok(int_result(t.len() as i64)),
            Value::Blob(b) => Ok(int_result(b.len() as i64)),
            _ => Err(Error::TypeMismatch),
        };
    }
    if ascii_equal_fold(name, "upper") || ascii_equal_fold(name, "lower") {
        if items.len() != 1 {
            return Err(Error::ArityMismatch);
        }
        if items[0].is_null() {
            return Ok(Value::Null);
        }
        let Value::Text(text) = &items[0] else {
            return Err(Error::TypeMismatch);
        };
        let lower = ascii_equal_fold(name, "lower");
        let mut out = text.clone();
        for c in out.iter_mut() {
            if lower {
                if c.is_ascii_uppercase() {
                    *c += b'a' - b'A';
                }
            } else if c.is_ascii_lowercase() {
                *c -= b'a' - b'A';
            }
        }
        return Ok(Value::Text(out));
    }
    if ascii_equal_fold(name, "abs") {
        if items.len() != 1 {
            return Err(Error::ArityMismatch);
        }
        return match &items[0] {
            Value::Null => Ok(Value::Null),
            Value::Integer(x) => {
                if *x < 0 {
                    if *x == i64::MIN {
                        return Err(Error::Overflow);
                    }
                    Ok(int_result(-x))
                } else {
                    Ok(int_result(*x))
                }
            }
            Value::Real(x) => Ok(real_result(x.abs())),
            _ => Err(Error::TypeMismatch),
        };
    }
    // Vector distances: l2_distance / cosine_distance / inner_product.
    // Operands are vec values or '[..]' text literals; NULL propagates; dim
    // mismatch, garbage bytes and zero-norm cosine all fail loudly. All
    // three are distances (smaller = closer), so ORDER BY ASC is uniform.
    if let Some(metric) = vec_distance_func(name) {
        if items.len() != 2 {
            return Err(Error::ArityMismatch);
        }
        if items[0].is_null() || items[1].is_null() {
            return Ok(Value::Null);
        }
        let a = vec_operand(&items[0], None)?;
        let (adims, _) = vec_glue::decode_vec(&a)?;
        let b = vec_operand(&items[1], Some(adims))?;
        let d = vec_glue::metric_distance(metric, &a, &b)?;
        if metric == Metric::L2 {
            return Ok(real_result(d.sqrt()));
        }
        return Ok(real_result(d));
    }
    Err(Error::UnknownFunction)
}

/// Maps a function name to its vector metric, or `None` when unrelated.
///
/// 对应 Go: `VecDistanceFunc`.
pub fn vec_distance_func(name: &str) -> Option<Metric> {
    if ascii_equal_fold(name, "l2_distance") || ascii_equal_fold(name, "l2sq_distance") {
        Some(Metric::L2)
    } else if ascii_equal_fold(name, "cosine_distance") {
        Some(Metric::Cosine)
    } else if ascii_equal_fold(name, "inner_product") || ascii_equal_fold(name, "dot_product") {
        Some(Metric::InnerProduct)
    } else {
        None
    }
}

/// Coerces one distance operand to canonical bytes: vec values pass through
/// (re-validated), text is parsed (dimensions checked against the peer when
/// known), anything else is [`Error::TypeMismatch`].
///
/// 对应 Go: `VecOperand`.
pub fn vec_operand(v: &Value, expect_dims: Option<u16>) -> Result<Vec<u8>> {
    match v {
        Value::Vec(bytes) => {
            let (dims, _) = vec_glue::decode_vec(bytes)?;
            if let Some(exp) = expect_dims {
                if dims != exp {
                    return Err(Error::DimensionMismatch);
                }
            }
            Ok(bytes.clone())
        }
        Value::Text(text) => {
            let s = std::str::from_utf8(text).map_err(|_| Error::BadVector)?;
            vec_glue::parse_text(s, expect_dims)
        }
        _ => Err(Error::TypeMismatch),
    }
}
