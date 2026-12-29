//! Value comparison/ordering, checked arithmetic and LIKE.

use std::cmp::Ordering;

use crate::error::{Error, Result};
use crate::parse::BinOp;
use crate::value::Value;

use super::expr::{int_result, real_result};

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
