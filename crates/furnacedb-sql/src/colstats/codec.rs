//! Strict codec for `sql.colstats.v1` block-property blobs.
//!
//! The blob is self-describing per block: tables by name, then per-column
//! ordinal/kind/flags and either numeric min/max or a fixed-size Bloom bitset.
//! Decoding is intentionally strict (version, lengths, flags, UTF-8, value
//! types, trailing bytes) so corruption disables pruning instead of risking a
//! false negative; all bounds are checked before allocation.

use std::collections::HashMap;

use furnacedb_kv as kv;

use crate::error::{Error, Result};
use crate::value::Value;

/// Stable persisted block-property name.
pub(crate) const COLSTATS_PROPERTY: &str = "sql.colstats.v1";
/// Fixed Bloom bitset size in bytes (256 B = 2048 bits).
pub(crate) const BLOOM_BYTES: usize = 256;
/// Fixed number of Bloom probes per key.
pub(crate) const BLOOM_HASHES: u32 = 3;
/// Hard upper bound for one encoded block-property blob.
pub(crate) const COLSTATS_MAX_BYTES: usize = 64 * 1024;

const VERSION: u8 = 1;
const MAX_TABLES: usize = 4096;
const MAX_COLS: usize = 256;
const MAX_NAME_BYTES: usize = 512;
const MAX_TABLE_VALUE_BYTES: usize = 64;

pub(crate) const KIND_MINMAX: u8 = 1;
pub(crate) const KIND_BLOOM: u8 = 2;

/// Per-column block statistic.
#[derive(Clone, Debug, PartialEq)]
pub(crate) enum ColStat {
    Unknown,
    MinMax {
        has_null: bool,
        has_non_null: bool,
        min: Value,
        max: Value,
    },
    Bloom {
        has_null: bool,
        has_non_null: bool,
        bits: [u8; BLOOM_BYTES],
    },
}

/// Collector-side table snapshot handed to [`encode_colstats`].
#[derive(Clone, Debug)]
pub(crate) struct EncodedTableStats {
    pub(crate) table: String,
    pub(crate) unknown: bool,
    /// `(ordinal, kind_tag, state)` entries in rule order.
    pub(crate) cols: Vec<(u32, u8, ColStat)>,
}

/// One decoded column entry.
#[derive(Clone, Debug)]
pub(crate) struct DecodedCol {
    pub(crate) kind: u8,
    pub(crate) stat: ColStat,
}

/// Decoded per-table statistics for one block.
#[derive(Clone, Debug)]
pub(crate) struct DecodedTable {
    pub(crate) unknown: bool,
    pub(crate) cols: HashMap<u32, DecodedCol>,
}

fn append_uvarint(out: &mut Vec<u8>, v: u64) {
    kv::append_uvarint(out, v);
}

fn read_uvarint(buf: &[u8], pos: &mut usize) -> Result<u64> {
    if *pos > buf.len() {
        return Err(Error::Corruption);
    }
    let (v, n) = kv::decode_uvarint(&buf[*pos..]).map_err(|_| Error::Corruption)?;
    *pos += n;
    Ok(v)
}

fn read_slice<'a>(buf: &'a [u8], pos: &mut usize, len: usize) -> Result<&'a [u8]> {
    let end = pos.checked_add(len).ok_or(Error::Corruption)?;
    if end > buf.len() {
        return Err(Error::Corruption);
    }
    let s = &buf[*pos..end];
    *pos = end;
    Ok(s)
}

fn validate_table_name(name: &str) -> Result<()> {
    if name.is_empty() || name.len() > MAX_NAME_BYTES || name.contains('/') {
        return Err(Error::Corruption);
    }
    Ok(())
}

fn encode_state(out: &mut Vec<u8>, kind: u8, stat: &ColStat) -> Result<()> {
    match (kind, stat) {
        (KIND_MINMAX, ColStat::Unknown) | (KIND_BLOOM, ColStat::Unknown) => {
            out.push(1); // unknown flag
        }
        (
            KIND_MINMAX,
            ColStat::MinMax {
                has_null,
                has_non_null,
                min,
                max,
            },
        ) => {
            let mut flags = 0u8;
            if *has_null {
                flags |= 2;
            }
            if *has_non_null {
                flags |= 4;
            }
            out.push(flags);
            let mut enc = Vec::new();
            if *has_non_null {
                match (min, max) {
                    (Value::Integer(_), Value::Integer(_)) | (Value::Real(_), Value::Real(_)) => {}
                    _ => return Err(Error::Corruption),
                }
                crate::value::encode_value(&mut enc, min)?;
                crate::value::encode_value(&mut enc, max)?;
            }
            append_uvarint(out, enc.len() as u64);
            out.extend_from_slice(&enc);
        }
        (
            KIND_BLOOM,
            ColStat::Bloom {
                has_null,
                has_non_null,
                bits,
            },
        ) => {
            let mut flags = 0u8;
            if *has_null {
                flags |= 2;
            }
            if *has_non_null {
                flags |= 4;
            }
            out.push(flags);
            out.extend_from_slice(bits);
        }
        _ => return Err(Error::Corruption),
    }
    Ok(())
}

/// Encodes the block statistics for every table touched by one data block.
///
/// `tables` must already be sorted by table name so the output is
/// deterministic for identical block content.
pub(crate) fn encode_colstats(tables: &[EncodedTableStats]) -> Result<Vec<u8>> {
    if tables.len() > MAX_TABLES {
        return Err(Error::Corruption);
    }
    let mut out = Vec::new();
    out.push(VERSION);
    append_uvarint(&mut out, tables.len() as u64);
    for t in tables {
        validate_table_name(&t.table)?;
        if t.cols.len() > MAX_COLS {
            return Err(Error::Corruption);
        }
        append_uvarint(&mut out, t.table.len() as u64);
        out.extend_from_slice(t.table.as_bytes());
        out.push(u8::from(t.unknown));
        append_uvarint(&mut out, t.cols.len() as u64);
        for (ordinal, kind, stat) in &t.cols {
            if !matches!(*kind, KIND_MINMAX | KIND_BLOOM) {
                return Err(Error::Corruption);
            }
            append_uvarint(&mut out, u64::from(*ordinal));
            out.push(*kind);
            encode_state(&mut out, *kind, stat)?;
            if out.len() > COLSTATS_MAX_BYTES {
                return Err(Error::Corruption);
            }
        }
    }
    if out.len() > COLSTATS_MAX_BYTES {
        return Err(Error::Corruption);
    }
    Ok(out)
}

fn decode_minmax_value(slice: &[u8], pos: &mut usize) -> Result<Value> {
    let v = crate::value::decode_value(slice, pos)?;
    match &v {
        Value::Integer(_) => Ok(v),
        Value::Real(x) if x.is_finite() => Ok(v),
        _ => Err(Error::Corruption),
    }
}

/// Decodes one `sql.colstats.v1` blob. Any malformed input is an error; the
/// query-time caller treats errors as "keep block" (fail-open).
pub(crate) fn decode_colstats(data: &[u8]) -> Result<HashMap<String, DecodedTable>> {
    if data.len() > COLSTATS_MAX_BYTES || data.first().copied() != Some(VERSION) {
        return Err(Error::Corruption);
    }
    let mut pos = 1usize;
    let ntab = read_uvarint(data, &mut pos)?;
    if ntab > MAX_TABLES as u64 {
        return Err(Error::Corruption);
    }
    let mut out: HashMap<String, DecodedTable> = HashMap::new();
    for _ in 0..ntab {
        let tlen = read_uvarint(data, &mut pos)?;
        let tlen = usize::try_from(tlen).map_err(|_| Error::Corruption)?;
        if tlen == 0 || tlen > MAX_NAME_BYTES {
            return Err(Error::Corruption);
        }
        let tbytes = read_slice(data, &mut pos, tlen)?;
        let table = String::from_utf8(tbytes.to_vec()).map_err(|_| Error::Corruption)?;
        validate_table_name(&table)?;
        let unknown = match read_slice(data, &mut pos, 1)?[0] {
            0 => false,
            1 => true,
            _ => return Err(Error::Corruption),
        };
        let nrules = read_uvarint(data, &mut pos)?;
        if nrules > MAX_COLS as u64 {
            return Err(Error::Corruption);
        }
        let mut cols: HashMap<u32, DecodedCol> = HashMap::new();
        for _ in 0..nrules {
            let ord = read_uvarint(data, &mut pos)?;
            let ord = u32::try_from(ord).map_err(|_| Error::Corruption)?;
            let kind = read_slice(data, &mut pos, 1)?[0];
            if !matches!(kind, KIND_MINMAX | KIND_BLOOM) {
                return Err(Error::Corruption);
            }
            let flags = read_slice(data, &mut pos, 1)?[0];
            let stat = if flags == 1 {
                ColStat::Unknown
            } else {
                if flags & !6 != 0 {
                    return Err(Error::Corruption);
                }
                let has_null = flags & 2 != 0;
                let has_non_null = flags & 4 != 0;
                match kind {
                    KIND_MINMAX => {
                        let vlen = read_uvarint(data, &mut pos)?;
                        let vlen = usize::try_from(vlen).map_err(|_| Error::Corruption)?;
                        if vlen > MAX_TABLE_VALUE_BYTES * 2 {
                            return Err(Error::Corruption);
                        }
                        let slice = read_slice(data, &mut pos, vlen)?;
                        if has_non_null {
                            let mut vp = 0usize;
                            let min = decode_minmax_value(slice, &mut vp)?;
                            let max = decode_minmax_value(slice, &mut vp)?;
                            if vp != slice.len() {
                                return Err(Error::Corruption);
                            }
                            match (&min, &max) {
                                (Value::Integer(_), Value::Integer(_))
                                | (Value::Real(_), Value::Real(_)) => {}
                                _ => return Err(Error::Corruption),
                            }
                            ColStat::MinMax {
                                has_null,
                                has_non_null,
                                min,
                                max,
                            }
                        } else {
                            if !slice.is_empty() {
                                return Err(Error::Corruption);
                            }
                            ColStat::MinMax {
                                has_null,
                                has_non_null,
                                min: Value::Null,
                                max: Value::Null,
                            }
                        }
                    }
                    KIND_BLOOM => {
                        let slice = read_slice(data, &mut pos, BLOOM_BYTES)?;
                        let mut bits = [0u8; BLOOM_BYTES];
                        bits.copy_from_slice(slice);
                        ColStat::Bloom {
                            has_null,
                            has_non_null,
                            bits,
                        }
                    }
                    _ => return Err(Error::Corruption),
                }
            };
            cols.insert(ord, DecodedCol { kind, stat });
        }
        if out.insert(table, DecodedTable { unknown, cols }).is_some() {
            return Err(Error::Corruption);
        }
    }
    if pos != data.len() {
        return Err(Error::Corruption);
    }
    Ok(out)
}

fn bloom_hash(bytes: &[u8]) -> u64 {
    // FNV-1a 64-bit: deterministic, dependency-free, stable across platforms.
    let mut h: u64 = 0xcbf2_9ce4_8422_2325;
    for b in bytes {
        h ^= u64::from(*b);
        h = h.wrapping_mul(0x0000_0100_0000_01b3);
    }
    h
}

fn bloom_probe<F: FnMut(usize)>(bytes: &[u8], mut f: F) {
    let nbits = BLOOM_BYTES * 8;
    let mut h = bloom_hash(bytes);
    for _ in 0..BLOOM_HASHES {
        let bit = (h as usize) % nbits;
        f(bit);
        h = h
            .rotate_left(17)
            .wrapping_mul(0x9e37_79b9_7f4a_7c15)
            .wrapping_add(1);
    }
}

pub(crate) fn bloom_add(bits: &mut [u8; BLOOM_BYTES], bytes: &[u8]) {
    bloom_probe(bytes, |bit| {
        bits[bit / 8] |= 1 << (bit % 8);
    });
}

pub(crate) fn bloom_maybe(bits: &[u8; BLOOM_BYTES], bytes: &[u8]) -> bool {
    let mut hit = true;
    bloom_probe(bytes, |bit| {
        if bits[bit / 8] & (1 << (bit % 8)) == 0 {
            hit = false;
        }
    });
    hit
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample_tables() -> Vec<EncodedTableStats> {
        let mut bits = [0u8; BLOOM_BYTES];
        bloom_add(&mut bits, b"hello");
        vec![
            EncodedTableStats {
                table: "a".into(),
                unknown: false,
                cols: vec![
                    (
                        0,
                        KIND_MINMAX,
                        ColStat::MinMax {
                            has_null: false,
                            has_non_null: true,
                            min: Value::Integer(-5),
                            max: Value::Integer(9),
                        },
                    ),
                    (
                        1,
                        KIND_BLOOM,
                        ColStat::Bloom {
                            has_null: true,
                            has_non_null: true,
                            bits,
                        },
                    ),
                ],
            },
            EncodedTableStats {
                table: "b".into(),
                unknown: true,
                cols: Vec::new(),
            },
        ]
    }

    #[test]
    fn encode_decode_roundtrip() {
        let tables = sample_tables();
        let blob = encode_colstats(&tables).unwrap();
        let decoded = decode_colstats(&blob).unwrap();
        assert!(!decoded["a"].unknown);
        assert_eq!(decoded["a"].cols.len(), 2);
        assert_eq!(decoded["a"].cols[&0].kind, KIND_MINMAX);
        assert_eq!(decoded["b"].cols.len(), 0);
        assert!(decoded["b"].unknown);
    }

    #[test]
    fn decoder_rejects_truncated_trailing_and_corrupt_inputs() {
        let blob = encode_colstats(&sample_tables()).unwrap();
        for cut in 0..blob.len() {
            assert!(decode_colstats(&blob[..cut]).is_err(), "cut={cut}");
        }
        let mut extra = blob.clone();
        extra.push(0);
        assert!(decode_colstats(&extra).is_err());
        let mut bad = blob.clone();
        bad[0] = 2;
        assert!(decode_colstats(&bad).is_err());
    }

    #[test]
    fn bloom_probe_has_no_false_negatives() {
        let mut bits = [0u8; BLOOM_BYTES];
        bloom_add(&mut bits, b"hello");
        bloom_add(&mut bits, b"world");
        bloom_add(&mut bits, b"");
        assert!(bloom_maybe(&bits, b"hello"));
        assert!(bloom_maybe(&bits, b"world"));
        assert!(bloom_maybe(&bits, b""));
        assert!(!bloom_maybe(&bits, b"absent"));
    }
}
