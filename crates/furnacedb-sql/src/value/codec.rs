//! Tagged value encoding, order-preserving key encoding and low-level readers.

use furnacedb_kv as kv;

use crate::error::{Error, Result};
use crate::vec_glue;

use super::model::Value;

// ---- value codec (tag + payload) ----

/// On-disk type tags for a tagged [`Value`] encoding.
pub const TAG_NULL: u8 = 0;
/// Tagged-value tag for an integer payload (8 bytes LE).
pub const TAG_INTEGER: u8 = 1;
/// Tagged-value tag for a real payload (8 bytes IEEE-754 LE).
pub const TAG_REAL: u8 = 2;
/// Tagged-value tag for a length-prefixed text payload.
pub const TAG_TEXT: u8 = 3;
/// Tagged-value tag for a length-prefixed blob payload.
pub const TAG_BLOB: u8 = 4;
/// Tagged-value tag for a length-prefixed canonical vector payload.
pub const TAG_VEC: u8 = 5;

/// Appends the tagged value encoding of `v` to `dst`.
///
/// 对应 Go: `EncodeValue`.
pub fn encode_value(dst: &mut Vec<u8>, v: &Value) -> Result<()> {
    match v {
        Value::Null => dst.push(TAG_NULL),
        Value::Integer(x) => {
            dst.push(TAG_INTEGER);
            dst.extend_from_slice(&x.to_le_bytes());
        }
        Value::Real(x) => {
            dst.push(TAG_REAL);
            dst.extend_from_slice(&x.to_bits().to_le_bytes());
        }
        Value::Text(bytes) => {
            dst.push(TAG_TEXT);
            kv::append_uvarint(dst, bytes.len() as u64);
            dst.extend_from_slice(bytes);
        }
        Value::Blob(bytes) => {
            dst.push(TAG_BLOB);
            kv::append_uvarint(dst, bytes.len() as u64);
            dst.extend_from_slice(bytes);
        }
        Value::Vec(bytes) => {
            dst.push(TAG_VEC);
            kv::append_uvarint(dst, bytes.len() as u64);
            dst.extend_from_slice(bytes);
        }
    }
    Ok(())
}

/// Decodes one tagged value at `*pos`, advancing `*pos`. Any malformed input
/// returns [`Error::Corruption`].
///
/// 对应 Go: `DecodeValue`.
pub fn decode_value(buf: &[u8], pos: &mut usize) -> Result<Value> {
    if *pos >= buf.len() {
        return Err(Error::Corruption);
    }
    let tag = buf[*pos];
    *pos += 1;
    match tag {
        TAG_NULL => Ok(Value::Null),
        TAG_INTEGER => {
            if *pos + 8 > buf.len() {
                return Err(Error::Corruption);
            }
            let mut b = [0u8; 8];
            b.copy_from_slice(&buf[*pos..*pos + 8]);
            *pos += 8;
            Ok(Value::Integer(i64::from_le_bytes(b)))
        }
        TAG_REAL => {
            if *pos + 8 > buf.len() {
                return Err(Error::Corruption);
            }
            let mut b = [0u8; 8];
            b.copy_from_slice(&buf[*pos..*pos + 8]);
            *pos += 8;
            Ok(Value::Real(f64::from_bits(u64::from_le_bytes(b))))
        }
        TAG_TEXT | TAG_BLOB => {
            let ln = read_uvarint(buf, pos)?;
            let s = read_checked(buf, pos, ln)?;
            if tag == TAG_TEXT {
                Ok(Value::Text(s.to_vec()))
            } else {
                Ok(Value::Blob(s.to_vec()))
            }
        }
        TAG_VEC => {
            // Vector bytes are re-validated (dims + length): a hostile or
            // torn row must fail here, never produce a malformed vec.
            let ln = read_uvarint(buf, pos)?;
            let s = read_checked(buf, pos, ln)?;
            vec_glue::decode_vec(s).map_err(|_| Error::Corruption)?;
            Ok(Value::Vec(s.to_vec()))
        }
        _ => Err(Error::Corruption),
    }
}

// ---- primary-key order-preserving encoding ----

/// Appends the order-preserving encoding of `v` to `dst`. Shared by primary
/// keys and secondary-index columns.
///
/// 对应 Go: `EncodeOrdered`（含 REAL `-0.0` 规范化为 `+0.0` 修复）。
pub fn encode_ordered(dst: &mut Vec<u8>, v: &Value) -> Result<()> {
    match v {
        Value::Integer(x) => {
            let u = (*x as u64) ^ (1u64 << 63);
            dst.extend_from_slice(&u.to_be_bytes());
        }
        Value::Real(x) => {
            let mut x = *x;
            if x.is_nan() || x.is_infinite() {
                return Err(Error::NonFinite);
            }
            if x == 0.0 {
                x = 0.0; // canonicalize -0.0 to +0.0 (SQL numeric equality)
            }
            let mut u = x.to_bits();
            if u >> 63 == 1 {
                u = !u;
            } else {
                u ^= 1u64 << 63;
            }
            dst.extend_from_slice(&u.to_be_bytes());
        }
        Value::Text(bytes) => {
            kv::append_uvarint(dst, bytes.len() as u64);
            dst.extend_from_slice(bytes);
        }
        Value::Blob(bytes) => {
            kv::append_uvarint(dst, bytes.len() as u64);
            dst.extend_from_slice(bytes);
        }
        Value::Vec(_) => {
            // Vectors are never order-encoded (no vector PKs, no vector plain
            // indexes): reaching here is an internal invariant violation.
            return Err(Error::TypeMismatch);
        }
        Value::Null => return Err(Error::NullPk),
    }
    Ok(())
}

/// Appends a primary-key value so byte order equals value order.
///
/// 对应 Go: `EncodePk`.
pub fn encode_pk(dst: &mut Vec<u8>, v: &Value) -> Result<()> {
    encode_ordered(dst, v)
}

/// Appends tagged column-value bytes shared by full index keys and prefixes:
/// NULL is tag `0x00` alone (sorts first); non-null is `0x01` followed by the
/// order-preserving body.
///
/// 对应 Go: `EncodeIndexCols`.
pub fn encode_index_cols(dst: &mut Vec<u8>, colvals: &[Value]) -> Result<()> {
    for v in colvals {
        if matches!(v, Value::Null) {
            dst.push(0x00);
        } else {
            dst.push(0x01);
            encode_ordered(dst, v)?;
        }
    }
    Ok(())
}

pub(crate) fn read_uvarint(buf: &[u8], pos: &mut usize) -> Result<u64> {
    if *pos > buf.len() {
        return Err(Error::Corruption);
    }
    let (v, n) = kv::decode_uvarint(&buf[*pos..]).map_err(|_| Error::Corruption)?;
    *pos += n;
    Ok(v)
}

pub(crate) fn read_checked<'a>(buf: &'a [u8], pos: &mut usize, n: u64) -> Result<&'a [u8]> {
    if *pos > buf.len() {
        return Err(Error::Corruption);
    }
    let s = kv::checked_slice(buf, *pos, n).map_err(|_| Error::Corruption)?;
    *pos += s.len();
    Ok(s)
}
