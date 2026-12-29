//! Wire operations, status codes and bounded payload codecs.

use furnacedb_kv::Kv;
use furnacedb_sql::{Column, OutType, ResultSet, Value};

use crate::error::{Error, Result, ServerErrorKind};

pub(crate) const DEFAULT_MAX_FRAME_BYTES: usize = 8 * 1024 * 1024;
pub(crate) const MAX_FRAME_BYTES_LIMIT: usize = 64 * 1024 * 1024;
pub(crate) const MAX_SCAN_LIMIT: u32 = 4096;
pub(crate) const MAX_TOKEN_BYTES: usize = 4096;
pub(crate) const MAX_ERROR_MESSAGE_BYTES: usize = 2048;
pub(crate) const MAX_RESULT_COLS: usize = 4096;
pub(crate) const MAX_RESULT_ROWS: usize = 1_000_000;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub(crate) enum Op {
    Ping = 0,
    Auth = 1,
    KvGet = 2,
    KvPut = 3,
    KvDelete = 4,
    KvScan = 5,
    SqlExec = 6,
    SqlQuery = 7,
    SqlScript = 8,
}

impl Op {
    pub(crate) fn from_u8(value: u8) -> Result<Self> {
        match value {
            0 => Ok(Op::Ping),
            1 => Ok(Op::Auth),
            2 => Ok(Op::KvGet),
            3 => Ok(Op::KvPut),
            4 => Ok(Op::KvDelete),
            5 => Ok(Op::KvScan),
            6 => Ok(Op::SqlExec),
            7 => Ok(Op::SqlQuery),
            8 => Ok(Op::SqlScript),
            _ => Err(Error::Protocol(format!("unknown operation code {value}"))),
        }
    }

    pub(crate) fn as_u8(self) -> u8 {
        self as u8
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub(crate) enum Status {
    Ok = 0,
    NotFound = 1,
    InvalidRequest = 2,
    Sql = 3,
    Kv = 4,
    AuthRequired = 5,
    AuthFailed = 6,
    TooLarge = 7,
    Unsupported = 8,
    Internal = 9,
}

impl Status {
    pub(crate) fn from_u8(value: u8) -> Result<Self> {
        match value {
            0 => Ok(Status::Ok),
            1 => Ok(Status::NotFound),
            2 => Ok(Status::InvalidRequest),
            3 => Ok(Status::Sql),
            4 => Ok(Status::Kv),
            5 => Ok(Status::AuthRequired),
            6 => Ok(Status::AuthFailed),
            7 => Ok(Status::TooLarge),
            8 => Ok(Status::Unsupported),
            9 => Ok(Status::Internal),
            _ => Err(Error::Protocol(format!("unknown status code {value}"))),
        }
    }

    pub(crate) fn as_u8(self) -> u8 {
        self as u8
    }

    pub(crate) fn kind(self) -> Option<ServerErrorKind> {
        match self {
            Status::Ok => None,
            Status::NotFound => Some(ServerErrorKind::NotFound),
            Status::InvalidRequest => Some(ServerErrorKind::InvalidRequest),
            Status::Sql => Some(ServerErrorKind::Sql),
            Status::Kv => Some(ServerErrorKind::Kv),
            Status::AuthRequired => Some(ServerErrorKind::AuthRequired),
            Status::AuthFailed => Some(ServerErrorKind::AuthFailed),
            Status::TooLarge => Some(ServerErrorKind::TooLarge),
            Status::Unsupported => Some(ServerErrorKind::Unsupported),
            Status::Internal => Some(ServerErrorKind::Internal),
        }
    }
}

pub(crate) fn push_uvarint(dst: &mut Vec<u8>, mut value: u64) {
    while value >= 0x80 {
        dst.push((value as u8 & 0x7f) | 0x80);
        value >>= 7;
    }
    dst.push(value as u8);
}

fn varint_len(mut value: u64) -> usize {
    let mut n = 1;
    while value >= 0x80 {
        value >>= 7;
        n += 1;
    }
    n
}

struct Reader<'a> {
    buf: &'a [u8],
    pos: usize,
}

impl<'a> Reader<'a> {
    fn new(buf: &'a [u8]) -> Self {
        Reader { buf, pos: 0 }
    }

    fn remaining(&self) -> usize {
        self.buf.len().saturating_sub(self.pos)
    }

    fn take(&mut self, n: usize) -> Result<&'a [u8]> {
        if n > self.remaining() {
            return Err(Error::Protocol("truncated payload".into()));
        }
        let start = self.pos;
        self.pos += n;
        Ok(&self.buf[start..self.pos])
    }

    fn u8(&mut self) -> Result<u8> {
        Ok(self.take(1)?[0])
    }

    fn u32_le(&mut self) -> Result<u32> {
        let mut b = [0u8; 4];
        b.copy_from_slice(self.take(4)?);
        Ok(u32::from_le_bytes(b))
    }

    fn u64_le(&mut self) -> Result<u64> {
        let mut b = [0u8; 8];
        b.copy_from_slice(self.take(8)?);
        Ok(u64::from_le_bytes(b))
    }

    fn varint(&mut self) -> Result<u64> {
        let mut out = 0u64;
        for i in 0..10 {
            let b = self.u8()?;
            if i == 9 && b > 1 {
                return Err(Error::Protocol("varint overflow".into()));
            }
            out |= u64::from(b & 0x7f) << (7 * i);
            if b < 0x80 {
                return Ok(out);
            }
        }
        Err(Error::Protocol("varint too long".into()))
    }

    fn bytes(&mut self) -> Result<Vec<u8>> {
        let len = self.varint()?;
        let len = usize::try_from(len).map_err(|_| Error::Protocol("length overflow".into()))?;
        Ok(self.take(len)?.to_vec())
    }

    fn rest(&mut self) -> Vec<u8> {
        let out = self.buf[self.pos..].to_vec();
        self.pos = self.buf.len();
        out
    }

    fn finish(self) -> Result<()> {
        if self.pos != self.buf.len() {
            return Err(Error::Protocol("trailing payload bytes".into()));
        }
        Ok(())
    }
}

fn ensure_cap(out: &[u8], add: usize, max: usize) -> Result<()> {
    match out.len().checked_add(add) {
        Some(n) if n <= max => Ok(()),
        _ => Err(Error::FrameTooLarge),
    }
}

fn push_bytes_capped(out: &mut Vec<u8>, bytes: &[u8], max: usize) -> Result<()> {
    let need = varint_len(bytes.len() as u64)
        .checked_add(bytes.len())
        .ok_or(Error::FrameTooLarge)?;
    ensure_cap(out, need, max)?;
    push_uvarint(out, bytes.len() as u64);
    out.extend_from_slice(bytes);
    Ok(())
}

pub(crate) fn encode_put_body(key: &[u8], value: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(key.len() + value.len() + 10);
    push_uvarint(&mut out, key.len() as u64);
    out.extend_from_slice(key);
    out.extend_from_slice(value);
    out
}

pub(crate) fn decode_put_body(body: &[u8]) -> Result<(Vec<u8>, Vec<u8>)> {
    let mut r = Reader::new(body);
    let key = r.bytes()?;
    let value = r.rest();
    Ok((key, value))
}

pub(crate) fn encode_scan_body(prefix: &[u8], limit: u32) -> Result<Vec<u8>> {
    if limit == 0 || limit > MAX_SCAN_LIMIT {
        return Err(Error::InvalidInput(format!(
            "scan limit must be in 1..={MAX_SCAN_LIMIT}"
        )));
    }
    let mut out = Vec::with_capacity(prefix.len() + 14);
    push_uvarint(&mut out, prefix.len() as u64);
    out.extend_from_slice(prefix);
    out.extend_from_slice(&limit.to_le_bytes());
    Ok(out)
}

pub(crate) fn decode_scan_body(body: &[u8]) -> Result<(Vec<u8>, u32)> {
    let mut r = Reader::new(body);
    let prefix = r.bytes()?;
    let limit = r.u32_le()?;
    r.finish()?;
    if limit == 0 || limit > MAX_SCAN_LIMIT {
        return Err(Error::Protocol(format!(
            "invalid scan limit {limit} (max {MAX_SCAN_LIMIT})"
        )));
    }
    Ok((prefix, limit))
}

/// Build a scan response body with hard byte cap; entries are borrowed so an
/// oversized scan never materializes a large temporary clone.
pub(crate) fn encode_scan_page<'a, I>(
    entries: I,
    count: usize,
    has_more: bool,
    max_body: usize,
) -> Result<Vec<u8>>
where
    I: IntoIterator<Item = (&'a [u8], &'a [u8])>,
{
    if count > MAX_SCAN_LIMIT as usize {
        return Err(Error::Protocol("scan count exceeds protocol limit".into()));
    }
    let mut out = Vec::new();
    ensure_cap(&out, 1 + varint_len(count as u64), max_body)?;
    out.push(u8::from(has_more));
    push_uvarint(&mut out, count as u64);
    for (key, value) in entries {
        push_bytes_capped(&mut out, key, max_body)?;
        push_bytes_capped(&mut out, value, max_body)?;
    }
    Ok(out)
}

pub(crate) fn decode_scan_page(body: &[u8], max_entries: u32) -> Result<(Vec<Kv>, bool)> {
    let mut r = Reader::new(body);
    let has_more = match r.u8()? {
        0 => false,
        1 => true,
        _ => return Err(Error::Protocol("invalid has_more flag".into())),
    };
    let count = r.varint()?;
    if count > u64::from(max_entries) || count > body.len() as u64 {
        return Err(Error::Protocol("scan count out of range".into()));
    }
    let count =
        usize::try_from(count).map_err(|_| Error::Protocol("scan count overflow".into()))?;
    let mut entries = Vec::with_capacity(count);
    for _ in 0..count {
        let key = r.bytes()?;
        let value = r.bytes()?;
        entries.push(Kv { key, value });
    }
    r.finish()?;
    Ok((entries, has_more))
}

pub(crate) fn encode_u64_body(value: u64) -> Vec<u8> {
    value.to_le_bytes().to_vec()
}

pub(crate) fn decode_u64_body(body: &[u8]) -> Result<u64> {
    let mut r = Reader::new(body);
    let value = r.u64_le()?;
    r.finish()?;
    Ok(value)
}

pub(crate) fn encode_error_body(message: &str) -> Vec<u8> {
    encode_error_body_limited(message, MAX_ERROR_MESSAGE_BYTES)
}

/// Clip an error message to `max` bytes on a UTF-8 character boundary so even
/// a tiny configured frame limit still permits a best-effort error response.
pub(crate) fn encode_error_body_limited(message: &str, max: usize) -> Vec<u8> {
    let mut end = message.len().min(max);
    while end > 0 && !message.is_char_boundary(end) {
        end -= 1;
    }
    message.as_bytes()[..end].to_vec()
}

pub(crate) fn decode_error_body(body: &[u8]) -> Result<String> {
    if body.len() > MAX_ERROR_MESSAGE_BYTES {
        return Err(Error::Protocol("error message exceeds limit".into()));
    }
    String::from_utf8(body.to_vec()).map_err(|_| Error::Protocol("non-UTF-8 error message".into()))
}

pub(crate) fn decode_utf8_body(body: &[u8]) -> Result<String> {
    let s = String::from_utf8(body.to_vec())
        .map_err(|_| Error::Protocol("SQL payload is not valid UTF-8".into()))?;
    if s.is_empty() {
        return Err(Error::Protocol("SQL payload is empty".into()));
    }
    Ok(s)
}

fn out_type_tag(t: OutType) -> u8 {
    match t {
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

fn decode_value(r: &mut Reader<'_>) -> Result<Value> {
    match r.u8()? {
        0 => Ok(Value::Null),
        1 => Ok(Value::Integer(r.u64_le()? as i64)),
        2 => Ok(Value::Real(f64::from_bits(r.u64_le()?))),
        3 => Ok(Value::Text(r.bytes()?)),
        4 => Ok(Value::Blob(r.bytes()?)),
        5 => {
            let bytes = r.bytes()?;
            furnacedb_sql::render_vec(&bytes)
                .map_err(|_| Error::Protocol("invalid canonical vector value".into()))?;
            Ok(Value::Vec(bytes))
        }
        tag => Err(Error::Protocol(format!("unknown value tag {tag}"))),
    }
}

/// Encode a query result set with a hard body-size cap.
pub(crate) fn encode_result_set(rs: &ResultSet, max_body: usize) -> Result<Vec<u8>> {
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

/// Decode a result set, validating all tags/lengths and exact consumption.
pub(crate) fn decode_result_set(body: &[u8]) -> Result<ResultSet> {
    let mut r = Reader::new(body);
    let col_count = r.varint()?;
    // Every column needs at least a name-length varint and a type tag (2 B).
    if col_count > MAX_RESULT_COLS as u64 || col_count > (r.remaining() as u64) / 2 {
        return Err(Error::Protocol("column count out of range".into()));
    }
    let col_count =
        usize::try_from(col_count).map_err(|_| Error::Protocol("column count overflow".into()))?;
    let mut cols = Vec::with_capacity(col_count);
    for _ in 0..col_count {
        let name = String::from_utf8(r.bytes()?)
            .map_err(|_| Error::Protocol("column name is not valid UTF-8".into()))?;
        let otype = out_type_from_tag(r.u8()?)?;
        cols.push(Column { name, otype });
    }
    let row_count = r.varint()?;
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
        if min_bytes > r.remaining() as u64 {
            return Err(Error::Protocol("row count exceeds payload capacity".into()));
        }
    }
    // Grow incrementally from untrusted counts; never reserve all rows up front.
    let mut rows = Vec::new();
    for _ in 0..row_count {
        let mut row = Vec::with_capacity(col_count);
        for _ in 0..col_count {
            row.push(decode_value(&mut r)?);
        }
        rows.push(row);
    }
    r.finish()?;
    Ok(ResultSet { cols, rows })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn payload_codecs_reject_malformed_and_roundtrip() {
        let put = encode_put_body(b"k", b"value");
        assert_eq!(
            decode_put_body(&put).unwrap(),
            (b"k".to_vec(), b"value".to_vec())
        );
        assert!(decode_put_body(&[0x80]).is_err());
        let scan = encode_scan_body(b"p/", 10).unwrap();
        assert_eq!(decode_scan_body(&scan).unwrap(), (b"p/".to_vec(), 10));
        assert!(decode_scan_body(&scan[..scan.len() - 1]).is_err());
        assert!(encode_scan_body(b"", 0).is_err());
        assert!(encode_scan_body(b"", MAX_SCAN_LIMIT + 1).is_err());
        assert!(decode_u64_body(&[0u8; 7]).is_err());
        assert!(decode_utf8_body(b"").is_err());
        assert!(decode_utf8_body(&[0xff]).is_err());
        assert!(
            encode_error_body(&"x".repeat(MAX_ERROR_MESSAGE_BYTES + 1)).len()
                <= MAX_ERROR_MESSAGE_BYTES
        );
        assert_eq!(decode_error_body(b"ok").unwrap(), "ok");
        assert!(decode_error_body(&[0xff]).is_err());
    }

    #[test]
    fn result_set_codec_covers_all_types_and_rejects_bad_shapes() {
        let rs = ResultSet {
            cols: vec![
                Column {
                    name: "i".into(),
                    otype: OutType::Integer,
                },
                Column {
                    name: "r".into(),
                    otype: OutType::Real,
                },
                Column {
                    name: "t".into(),
                    otype: OutType::Text,
                },
                Column {
                    name: "b".into(),
                    otype: OutType::Blob,
                },
                Column {
                    name: "v".into(),
                    otype: OutType::Vec,
                },
                Column {
                    name: "n".into(),
                    otype: OutType::Null,
                },
            ],
            rows: vec![
                vec![
                    Value::Integer(-7),
                    Value::Real(1.5),
                    Value::Text(b"hi".to_vec()),
                    Value::Blob(vec![0, 1]),
                    Value::Vec({
                        let mut v = 2u16.to_le_bytes().to_vec();
                        v.extend_from_slice(&1.0f32.to_le_bytes());
                        v.extend_from_slice(&2.0f32.to_le_bytes());
                        v
                    }),
                    Value::Null,
                ],
                vec![
                    Value::Null,
                    Value::Null,
                    Value::Null,
                    Value::Null,
                    Value::Null,
                    Value::Null,
                ],
            ],
        };
        let bytes = encode_result_set(&rs, 1024).unwrap();
        assert_eq!(decode_result_set(&bytes).unwrap(), rs);
        // Trailing bytes, truncated body, bad tags, oversized encoding.
        let mut trailing = bytes.clone();
        trailing.push(0);
        assert!(decode_result_set(&trailing).is_err());
        assert!(decode_result_set(&bytes[..bytes.len() - 1]).is_err());
        assert!(encode_result_set(&rs, 4).is_err());
        // Hostile counts: columns without room, rows without columns or
        // cells, and counts beyond the hard row cap must fail without huge
        // allocations.
        assert!(decode_result_set(&[1]).is_err());
        assert!(decode_result_set(&[0, 1, 0]).is_err());
        assert!(decode_result_set(&[1, 0, 0, 1]).is_err());
        let mut too_many_rows = vec![1, 0, 0];
        push_uvarint(&mut too_many_rows, MAX_RESULT_ROWS as u64 + 1);
        assert!(decode_result_set(&too_many_rows).is_err());
        assert_eq!(encode_error_body_limited("hello", 2), b"he");
        assert_eq!(encode_error_body_limited("é", 1), b"");
        let (_, rs2) = encode_scan_page([(b"a".as_slice(), b"1".as_slice())], 1, false, 64)
            .map(|b| (b.clone(), decode_scan_page(&b, 10).unwrap()))
            .unwrap();
        assert_eq!(
            rs2.0,
            vec![Kv {
                key: b"a".to_vec(),
                value: b"1".to_vec()
            }]
        );
        assert!(!rs2.1);
    }
}
