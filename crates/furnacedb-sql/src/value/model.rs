//! Runtime SQL value/result types and display conversion.

use std::fmt;

use furnacedb_kv as kv;

use crate::error::Result;
use crate::parse::Literal;
use crate::vec_glue;

/// A runtime SQL value: NULL, i64, f64, text, blob or canonical vector bytes
/// (dims u16 LE ++ f32 LE, validated at construction).
///
/// 对应 Go: `Value`（Go 用 Kind + 并列字段；Rust 用枚举）。
#[derive(Debug, Clone, PartialEq)]
pub enum Value {
    /// SQL NULL / unknown.
    Null,
    /// Signed 64-bit integer.
    Integer(i64),
    /// IEEE-754 double-precision real.
    Real(f64),
    /// Text payload (raw UTF-8 bytes from SQL literals).
    Text(Vec<u8>),
    /// Binary blob payload.
    Blob(Vec<u8>),
    /// Canonical vector bytes (`dims u16 LE ++ f32 LE`).
    Vec(Vec<u8>),
}

impl Value {
    /// Reports whether this is SQL NULL.
    pub fn is_null(&self) -> bool {
        matches!(self, Value::Null)
    }

    /// Exact value equality: same kind and payload (vectors compared bitwise
    /// as canonical finite-only bytes).
    ///
    /// 对应 Go: `Value.Eql`.
    pub fn eql(&self, other: &Value) -> bool {
        self == other
    }

    /// Appends the canonical hashing encoding (tag + fixed payload form) of
    /// this value to `dst`.
    ///
    /// 对应 Go: `Value.Hash`.
    pub fn hash_into(&self, dst: &mut Vec<u8>) {
        match self {
            Value::Null => dst.push(0),
            Value::Integer(x) => {
                dst.push(1);
                dst.extend_from_slice(&(*x as u64).to_be_bytes());
            }
            Value::Real(x) => {
                dst.push(2);
                dst.extend_from_slice(&x.to_bits().to_be_bytes());
            }
            Value::Text(bytes) => {
                dst.push(3);
                kv::append_uvarint(dst, bytes.len() as u64);
                dst.extend_from_slice(bytes);
            }
            Value::Blob(bytes) => {
                dst.push(4);
                kv::append_uvarint(dst, bytes.len() as u64);
                dst.extend_from_slice(bytes);
            }
            Value::Vec(bytes) => {
                dst.push(5);
                kv::append_uvarint(dst, bytes.len() as u64);
                dst.extend_from_slice(bytes);
            }
        }
    }

    /// Human-readable rendering used by helpers/CLI (NULL, decimal numbers,
    /// text, uppercase hex blob, or rendered vector).
    pub fn render(&self) -> Result<String> {
        match self {
            Value::Null => Ok("NULL".to_string()),
            Value::Integer(x) => Ok(x.to_string()),
            Value::Real(x) => Ok(format!("{x}")),
            Value::Text(bytes) => Ok(String::from_utf8_lossy(bytes).into_owned()),
            Value::Blob(bytes) => {
                let mut s = String::with_capacity(bytes.len() * 2);
                const HEX: &[u8; 16] = b"0123456789ABCDEF";
                for &b in bytes {
                    s.push(HEX[(b >> 4) as usize] as char);
                    s.push(HEX[(b & 0xF) as usize] as char);
                }
                Ok(s)
            }
            Value::Vec(bytes) => render_vec(bytes),
        }
    }
}

/// Deferred display type for a result column.
///
/// 对应 Go: `OutType`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum OutType {
    /// All non-NULL values in the column are integers.
    Integer,
    /// All non-NULL values in the column are reals.
    Real,
    /// All non-NULL values in the column are text.
    Text,
    /// All non-NULL values in the column are blobs.
    Blob,
    /// All non-NULL values in the column are vectors.
    Vec,
    /// Column contains only NULL values (or has no rows).
    Null,
    /// Column contains values of more than one non-NULL type.
    Mixed,
}

/// One column header of a query result.
///
/// 对应 Go: `Column`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Column {
    /// Output column name (alias, column name, or `?column?`).
    pub name: String,
    /// Inferred display type across the result rows.
    pub otype: OutType,
}

/// An owned query result.
///
/// 对应 Go: `ResultSet`.
#[derive(Debug, Clone, PartialEq)]
pub struct ResultSet {
    /// Column headers in projection order.
    pub cols: Vec<Column>,
    /// Result rows; each row has exactly `cols.len()` values.
    pub rows: Vec<Vec<Value>>,
}

/// Renders canonical vector bytes as `[f, f]` text (matching `parse_text`,
/// so CLI/test output round-trips back into queries).
///
/// 对应 Go: `RenderVec`。Go 返回 `[]byte`；Rust 返回 `String`。
pub fn render_vec(vec_bytes: &[u8]) -> Result<String> {
    let (dims, floats) = vec_glue::decode_vec(vec_bytes)?;
    let mut out = String::with_capacity(2 + dims as usize * 10);
    out.push('[');
    for (i, f) in floats.iter().enumerate().take(dims as usize) {
        if i > 0 {
            out.push_str(", ");
        }
        // Rust Display for f32 is the shortest round-tripping fixed decimal,
        // matching Go `strconv.AppendFloat(..., 'f', -1, 32)`.
        out.push_str(&format!("{f}"));
    }
    out.push(']');
    Ok(out)
}

/// Renders a runtime value as a SQL literal (used by `sql_catalog`).
///
/// 对应 Go: `renderLiteral`.
pub(crate) fn render_literal(v: &Value) -> Result<String> {
    match v {
        Value::Null => Ok("NULL".to_string()),
        Value::Integer(x) => Ok(x.to_string()),
        Value::Real(x) => Ok(format!("{x}")),
        Value::Text(bytes) => {
            let mut out = Vec::with_capacity(bytes.len() + 2);
            out.push(b'\'');
            for &c in bytes {
                if c == b'\'' {
                    out.push(b'\'');
                }
                out.push(c);
            }
            out.push(b'\'');
            Ok(String::from_utf8_lossy(&out).into_owned())
        }
        Value::Blob(bytes) => {
            const HEX: &[u8; 16] = b"0123456789ABCDEF";
            let mut s = String::from("X'");
            for &c in bytes {
                s.push(HEX[(c >> 4) as usize] as char);
                s.push(HEX[(c & 0xF) as usize] as char);
            }
            s.push('\'');
            Ok(s)
        }
        Value::Vec(bytes) => {
            let rendered = render_vec(bytes)?;
            Ok(format!("'{rendered}'"))
        }
    }
}

/// Converts an AST literal to a runtime value.
///
/// 对应 Go: `ValueFromLiteral`.
pub fn value_from_literal(lit: &Literal) -> Value {
    match lit {
        Literal::Null => Value::Null,
        Literal::Integer(x) => Value::Integer(*x),
        Literal::Real(x) => Value::Real(*x),
        Literal::Text(s) => Value::Text(s.as_bytes().to_vec()),
        Literal::Blob(b) => Value::Blob(b.clone()),
    }
}

impl fmt::Display for Value {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.render() {
            Ok(s) => f.write_str(&s),
            Err(e) => write!(f, "<{e}>"),
        }
    }
}

impl fmt::Display for OutType {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            OutType::Integer => "integer",
            OutType::Real => "real",
            OutType::Text => "text",
            OutType::Blob => "blob",
            OutType::Vec => "vec",
            OutType::Null => "null",
            OutType::Mixed => "mixed",
        })
    }
}
