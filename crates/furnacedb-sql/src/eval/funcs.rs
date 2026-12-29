//! Pure scalar built-ins and vector distance helpers.

use crate::error::{Error, Result};
use crate::lex::ascii_equal_fold;
use crate::value::Value;
use crate::vec_glue::{self, Metric};

use super::expr::{int_result, real_result};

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
