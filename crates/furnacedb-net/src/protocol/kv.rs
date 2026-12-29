//! KV request bodies and bounded scan page codecs.
//!
//! Put body: `uvarint key_len + key + value` (value consumes the remainder).
//! Scan request: `uvarint prefix_len + prefix + u32LE limit`.
//! Scan page: `u8 has_more + uvarint count + (uvarint key_len + key +
//! uvarint value_len + value)*`.

use furnacedb_kv::Kv;

use super::codec::{ensure_cap, push_bytes_capped, push_uvarint, varint_len, Reader};
use crate::error::{Error, Result};
use crate::limits::MAX_SCAN_LIMIT;

pub(crate) fn encode_put_body(key: &[u8], value: &[u8]) -> Vec<u8> {
    let capacity = key.len().saturating_add(value.len()).saturating_add(10);
    let mut out = Vec::with_capacity(capacity);
    push_uvarint(&mut out, key.len() as u64);
    out.extend_from_slice(key);
    out.extend_from_slice(value);
    out
}

pub(crate) fn decode_put_body(body: &[u8]) -> Result<(Vec<u8>, Vec<u8>)> {
    let mut reader = Reader::new(body);
    let key = reader.bytes()?;
    let value = reader.rest();
    Ok((key, value))
}

pub(crate) fn encode_scan_body(prefix: &[u8], limit: u32) -> Result<Vec<u8>> {
    validate_scan_limit(limit)?;
    let mut out = Vec::with_capacity(prefix.len().saturating_add(14));
    push_uvarint(&mut out, prefix.len() as u64);
    out.extend_from_slice(prefix);
    out.extend_from_slice(&limit.to_le_bytes());
    Ok(out)
}

pub(crate) fn decode_scan_body(body: &[u8]) -> Result<(Vec<u8>, u32)> {
    let mut reader = Reader::new(body);
    let prefix = reader.bytes()?;
    let limit = reader.u32_le()?;
    reader.finish()?;
    validate_scan_limit(limit).map_err(|_| {
        Error::Protocol(format!("invalid scan limit {limit} (max {MAX_SCAN_LIMIT})"))
    })?;
    Ok((prefix, limit))
}

fn validate_scan_limit(limit: u32) -> Result<()> {
    if limit == 0 || limit > MAX_SCAN_LIMIT {
        return Err(Error::InvalidInput(format!(
            "scan limit must be in 1..={MAX_SCAN_LIMIT}"
        )));
    }
    Ok(())
}

/// Build a scan response body from `entries` with a hard byte cap.
pub(crate) fn encode_scan_page(entries: &[Kv], has_more: bool, max_body: usize) -> Result<Vec<u8>> {
    if entries.len() > MAX_SCAN_LIMIT as usize {
        return Err(Error::Protocol("scan page exceeds protocol limit".into()));
    }
    let mut out = Vec::new();
    ensure_cap(&out, 1 + varint_len(entries.len() as u64), max_body)?;
    out.push(u8::from(has_more));
    push_uvarint(&mut out, entries.len() as u64);
    for entry in entries {
        push_bytes_capped(&mut out, &entry.key, max_body)?;
        push_bytes_capped(&mut out, &entry.value, max_body)?;
    }
    Ok(out)
}

/// Decode a scan page, enforcing the caller's limit and the protocol hard
/// limit before allocating the entry vector.
pub(crate) fn decode_scan_page(body: &[u8], max_entries: u32) -> Result<(Vec<Kv>, bool)> {
    let mut reader = Reader::new(body);
    let has_more = match reader.u8()? {
        0 => false,
        1 => true,
        _ => return Err(Error::Protocol("invalid has_more flag".into())),
    };
    let count = reader.varint()?;
    let limit = u64::from(max_entries.min(MAX_SCAN_LIMIT));
    // Each entry needs at least a key length varint and a value length varint.
    let max_by_bytes = (reader.remaining() as u64) / 2;
    if count > limit || count > max_by_bytes {
        return Err(Error::Protocol("scan count out of range".into()));
    }
    let count =
        usize::try_from(count).map_err(|_| Error::Protocol("scan count overflow".into()))?;
    let mut entries = Vec::with_capacity(count);
    for _ in 0..count {
        let key = reader.bytes()?;
        let value = reader.bytes()?;
        entries.push(Kv { key, value });
    }
    reader.finish()?;
    Ok((entries, has_more))
}
