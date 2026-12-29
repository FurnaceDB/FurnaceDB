//! SQL text payloads and typed `ResultSet`/`Value` codecs.
//!
//! Result set body:
//! `uvarint col_count, cols[uvarint name_len + name + u8 type_tag],
//!  uvarint row_count, rows[row[value_tag + payload]*]`.
//!
//! Encoding and decoding enforce identical column/row caps and refuse
//! impossible counts before allocating from untrusted input.

use furnacedb_sql::{Column, OutType, ResultSet, Value};

use super::codec::{ensure_cap, push_bytes_capped, push_uvarint, varint_len, Reader};
use crate::error::{Error, Result};
use crate::limits::{MAX_RESULT_COLS, MAX_RESULT_ROWS};

fn out_type_tag(out_type: OutType) -> u8 {
    match out_type {
        OutType::Integer => 0,
        OutType::Real => 1,
        OutType::Text => 2,
        OutType::Blob => 3,
        OutType::Vec => 4,
        OutType::Null => 5,
        OutType::Mixed => 6,
    }
}

fn out_type_from_tag(tag: u8) -> Result<OutType> {
    match tag {
        0 => Ok(OutType::Integer),
        1 => Ok(OutType::Real),
        2 => Ok(OutType::Text),
        3 => Ok(OutType::Blob),
        4 => Ok(OutType::Vec),
        5 => Ok(OutType::Null),
        6 => Ok(OutType::Mixed),
        _ => Err(Error::Protocol(format!("unknown column type tag {tag}"))),
    }
}

fn push_value_capped(out: &mut Vec<u8>, value: &Value, max: usize) -> Result<()> {
    match value {
        Value::Null => {
            ensure_cap(out, 1, max)?;
            out.push(0);
        }
        Value::Integer(v) => {
            ensure_cap(out, 9, max)?;
            out.push(1);
            out.extend_from_slice(&v.to_le_bytes());
        }
        Value::Real(v) => {
            ensure_cap(out, 9, max)?;
            out.push(2);
            out.extend_from_slice(&v.to_bits().to_le_bytes());
        }
        Value::Text(bytes) => {
            ensure_cap(out, 1, max)?;
            out.push(3);
            push_bytes_capped(out, bytes, max)?;
        }
        Value::Blob(bytes) => {
            ensure_cap(out, 1, max)?;
            out.push(4);
            push_bytes_capped(out, bytes, max)?;
        }
        Value::Vec(bytes) => {
            ensure_cap(out, 1, max)?;
            out.push(5);
            push_bytes_capped(out, bytes, max)?;
        }
    }
    Ok(())
}

fn decode_value(reader: &mut Reader<'_>) -> Result<Value> {
    match reader.u8()? {
        0 => Ok(Value::Null),
        1 => Ok(Value::Integer(reader.u64_le()? as i64)),
        2 => Ok(Value::Real(f64::from_bits(reader.u64_le()?))),
        3 => Ok(Value::Text(reader.bytes()?)),
        4 => Ok(Value::Blob(reader.bytes()?)),
        5 => {
            let bytes = reader.bytes()?;
            furnacedb_sql::render_vec(&bytes)
                .map_err(|_| Error::Protocol("invalid canonical vector value".into()))?;
            Ok(Value::Vec(bytes))
        }
        tag => Err(Error::Protocol(format!("unknown value tag {tag}"))),
    }
}

/// Encode a query result set with a hard body-size and row/column cap.
pub(crate) fn encode_result_set(rs: &ResultSet, max_body: usize) -> Result<Vec<u8>> {
    if rs.cols.len() > MAX_RESULT_COLS || rs.rows.len() > MAX_RESULT_ROWS {
        return Err(Error::FrameTooLarge);
    }
    let mut out = Vec::new();
    ensure_cap(&out, varint_len(rs.cols.len() as u64), max_body)?;
    push_uvarint(&mut out, rs.cols.len() as u64);
    for col in &rs.cols {
        push_bytes_capped(&mut out, col.name.as_bytes(), max_body)?;
        ensure_cap(&out, 1, max_body)?;
        out.push(out_type_tag(col.otype));
    }
    ensure_cap(&out, varint_len(rs.rows.len() as u64), max_body)?;
    push_uvarint(&mut out, rs.rows.len() as u64);
    for row in &rs.rows {
        if row.len() != rs.cols.len() {
            return Err(Error::Protocol("result row width mismatch".into()));
        }
        for value in row {
            push_value_capped(&mut out, value, max_body)?;
        }
    }
    Ok(out)
}

/// Decode a result set, validating tags/lengths and exact payload consumption.
pub(crate) fn decode_result_set(body: &[u8]) -> Result<ResultSet> {
    let mut reader = Reader::new(body);
    let col_count = reader.varint()?;
    // Every column needs at least a name-length varint and a type tag (2 B).
    if col_count > MAX_RESULT_COLS as u64 || col_count > (reader.remaining() as u64) / 2 {
        return Err(Error::Protocol("column count out of range".into()));
    }
    let col_count =
        usize::try_from(col_count).map_err(|_| Error::Protocol("column count overflow".into()))?;
    let mut cols = Vec::with_capacity(col_count);
    for _ in 0..col_count {
        let name = String::from_utf8(reader.bytes()?)
            .map_err(|_| Error::Protocol("column name is not valid UTF-8".into()))?;
        let otype = out_type_from_tag(reader.u8()?)?;
        cols.push(Column { name, otype });
    }
    let row_count = reader.varint()?;
    if row_count > MAX_RESULT_ROWS as u64 {
        return Err(Error::Protocol("row count out of range".into()));
    }
    let row_count =
        usize::try_from(row_count).map_err(|_| Error::Protocol("row count overflow".into()))?;
    if col_count == 0 {
        if row_count != 0 {
            return Err(Error::Protocol(
                "rows present without result columns".into(),
            ));
        }
    } else {
        // Each cell takes at least one byte; reject impossible row counts
        // before allocating or iterating over them.
        let min_bytes = (row_count as u64)
            .checked_mul(col_count as u64)
            .ok_or_else(|| Error::Protocol("row payload length overflow".into()))?;
        if min_bytes > reader.remaining() as u64 {
            return Err(Error::Protocol("row count exceeds payload capacity".into()));
        }
    }
    // Grow incrementally from untrusted counts; never reserve all rows up front.
    let mut rows = Vec::new();
    for _ in 0..row_count {
        let mut row = Vec::with_capacity(col_count);
        for _ in 0..col_count {
            row.push(decode_value(&mut reader)?);
        }
        rows.push(row);
    }
    reader.finish()?;
    Ok(ResultSet { cols, rows })
}
