//! Versioned sidecar metadata for SSTables (`<file_num>.sst.stats`).
//!
//! The canonical `.sst` bytes are never modified. A sidecar stores cheap
//! file-level/block summaries used by admin views, table filters and (later)
//! block-level skip properties. Unknown section tags are ignored for forward
//! extension; format/version/CRC/identity failures make runtime loading return
//! `None` (fail-open) so data correctness never depends on metadata.

use crate::blockprop::TableProperties;
use crate::errors::{Error, Result};
use crate::util::{append_uvarint, crc32c, decode_uvarint, get_u32_le, get_u64_le, mask_crc};

/// Sidecar magic ("FDBSSTAT").
pub const SST_STATS_MAGIC: &[u8; 8] = b"FDBSSTAT";
/// Current sidecar format version.
pub const SST_STATS_VERSION: u32 = 1;
/// Absolute upper bound for a sidecar file (defensive before allocation).
pub const SST_STATS_MAX_BYTES: usize = 64 * 1024 * 1024;

const TAG_FILE_PROPS: u16 = 1;
const TAG_BLOCK_SUMMARY: u16 = 2;
const TAG_BLOCK_PROPERTIES: u16 = 3;
const MAX_BLOCK_PROPERTY_BYTES: usize = 64 * 1024;
const MAX_BLOCK_PROPERTIES: usize = 64;
const FILE_PROPS_LEN: usize = 8 + 8 + 4;
const BLOCK_SUMMARY_ENTRY_LEN: usize = 4 + 8;

/// One opaque per-block property blob produced by a registered collector.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SstBlockProperty {
    pub name: String,
    pub data: Vec<u8>,
}

/// Cheap per-table summary collected while building an SST.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct SstTableSummary {
    pub num_entries: u64,
    pub data_bytes: u64,
    pub num_blocks: u32,
    pub smallest_user: Option<Vec<u8>>,
    pub largest_user: Option<Vec<u8>>,
    /// Entry count of each data block (same order as the SST index).
    pub block_entries: Vec<u32>,
    /// Sum of `enc_key.len() + stored_value.len()` per data block.
    pub block_data_bytes: Vec<u64>,
    /// Optional named block properties aligned with blocks (empty vec = none).
    pub block_properties: Vec<Vec<SstBlockProperty>>,
}

impl SstTableSummary {
    /// Converts to the legacy `TableProperties` shape used by table filters.
    pub fn table_properties(&self) -> TableProperties {
        TableProperties {
            num_entries: usize::try_from(self.num_entries).unwrap_or(usize::MAX),
            data_bytes: self.data_bytes,
            smallest_user: self.smallest_user.clone(),
            largest_user: self.largest_user.clone(),
        }
    }

    fn validate(&self) -> Result<()> {
        if self.block_entries.len() != self.block_data_bytes.len() {
            return Err(Error::Corruption);
        }
        if self.block_entries.len() != self.num_blocks as usize {
            return Err(Error::Corruption);
        }
        if !self.block_properties.is_empty()
            && self.block_properties.len() != self.num_blocks as usize
        {
            return Err(Error::Corruption);
        }
        for props in &self.block_properties {
            if props.len() > MAX_BLOCK_PROPERTIES {
                return Err(Error::TooLarge);
            }
            for p in props {
                if p.name.is_empty() || p.data.len() > MAX_BLOCK_PROPERTY_BYTES {
                    return Err(Error::TooLarge);
                }
            }
        }
        match (&self.smallest_user, &self.largest_user) {
            (None, None) if self.num_entries == 0 => {}
            (Some(_), Some(_)) if self.num_entries > 0 => {}
            _ => return Err(Error::Corruption),
        }
        Ok(())
    }
}

/// Complete sidecar payload written for one SST file.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SstFileStats {
    pub file_num: u64,
    pub sst_size: u64,
    pub summary: SstTableSummary,
}

impl SstFileStats {
    /// Convenience view for table-level property filters.
    pub fn table_properties(&self) -> TableProperties {
        self.summary.table_properties()
    }
}

fn append_bytes(out: &mut Vec<u8>, bytes: &[u8]) {
    append_uvarint(out, bytes.len() as u64);
    out.extend_from_slice(bytes);
}

fn append_opt_bytes(out: &mut Vec<u8>, bytes: Option<&[u8]>) {
    match bytes {
        None => out.push(0),
        Some(b) => {
            out.push(1);
            append_bytes(out, b);
        }
    }
}

fn append_section(out: &mut Vec<u8>, tag: u16, payload: &[u8]) {
    out.extend_from_slice(&tag.to_le_bytes());
    out.extend_from_slice(&(payload.len() as u32).to_le_bytes());
    out.extend_from_slice(payload);
}

/// Encodes sidecar bytes with magic, version, sections and trailing CRC32C.
pub fn encode_sst_stats(stats: &SstFileStats) -> Result<Vec<u8>> {
    stats.summary.validate()?;
    let mut body = Vec::new();
    body.extend_from_slice(SST_STATS_MAGIC);
    body.extend_from_slice(&SST_STATS_VERSION.to_le_bytes());
    body.extend_from_slice(&stats.file_num.to_le_bytes());
    body.extend_from_slice(&stats.sst_size.to_le_bytes());

    let mut props = Vec::with_capacity(FILE_PROPS_LEN + 16);
    props.extend_from_slice(&stats.summary.num_entries.to_le_bytes());
    props.extend_from_slice(&stats.summary.data_bytes.to_le_bytes());
    props.extend_from_slice(&stats.summary.num_blocks.to_le_bytes());
    append_opt_bytes(&mut props, stats.summary.smallest_user.as_deref());
    append_opt_bytes(&mut props, stats.summary.largest_user.as_deref());
    append_section(&mut body, TAG_FILE_PROPS, &props);

    if stats.summary.num_blocks > 0 {
        let mut blocks =
            Vec::with_capacity(stats.summary.block_entries.len() * BLOCK_SUMMARY_ENTRY_LEN);
        for (entries, bytes) in stats
            .summary
            .block_entries
            .iter()
            .zip(stats.summary.block_data_bytes.iter())
        {
            blocks.extend_from_slice(&entries.to_le_bytes());
            blocks.extend_from_slice(&bytes.to_le_bytes());
        }
        append_section(&mut body, TAG_BLOCK_SUMMARY, &blocks);
    }
    if !stats.summary.block_properties.is_empty() {
        let mut props = Vec::new();
        for block_props in &stats.summary.block_properties {
            append_uvarint(&mut props, block_props.len() as u64);
            for p in block_props {
                append_bytes(&mut props, p.name.as_bytes());
                append_bytes(&mut props, &p.data);
            }
        }
        append_section(&mut body, TAG_BLOCK_PROPERTIES, &props);
    }
    if body.len().saturating_add(4) > SST_STATS_MAX_BYTES {
        return Err(Error::TooLarge);
    }
    let crc = mask_crc(crc32c(&body, 0));
    body.extend_from_slice(&crc.to_le_bytes());
    Ok(body)
}

fn read_u32(buf: &[u8], pos: &mut usize) -> Result<u32> {
    if *pos + 4 > buf.len() {
        return Err(Error::Corruption);
    }
    let v = get_u32_le(buf, *pos).ok_or(Error::Corruption)?;
    *pos += 4;
    Ok(v)
}

fn read_u64(buf: &[u8], pos: &mut usize) -> Result<u64> {
    if *pos + 8 > buf.len() {
        return Err(Error::Corruption);
    }
    let v = get_u64_le(buf, *pos).ok_or(Error::Corruption)?;
    *pos += 8;
    Ok(v)
}

fn read_bytes(buf: &[u8], pos: &mut usize) -> Result<Vec<u8>> {
    if *pos > buf.len() {
        return Err(Error::Corruption);
    }
    let (len, consumed) = decode_uvarint(&buf[*pos..]).map_err(|_| Error::Corruption)?;
    let n = usize::try_from(len).map_err(|_| Error::Corruption)?;
    let start = pos.checked_add(consumed).ok_or(Error::Corruption)?;
    let end = start.checked_add(n).ok_or(Error::Corruption)?;
    if end > buf.len() {
        return Err(Error::Corruption);
    }
    *pos = end;
    Ok(buf[start..end].to_vec())
}

fn read_optional(buf: &[u8], pos: &mut usize) -> Result<Option<Vec<u8>>> {
    if *pos >= buf.len() {
        return Err(Error::Corruption);
    }
    let present = buf[*pos];
    *pos += 1;
    match present {
        0 => Ok(None),
        1 => Ok(Some(read_bytes(buf, pos)?)),
        _ => Err(Error::Corruption),
    }
}

/// Strictly decodes sidecar bytes. Any format/CRC/version/length error is
/// `Error::Corruption` (runtime callers treat it as absent/fail-open).
pub fn decode_sst_stats(data: &[u8]) -> Result<SstFileStats> {
    if data.len() < 8 + 4 + 8 + 8 + 4 {
        return Err(Error::Corruption);
    }
    if data.len() > SST_STATS_MAX_BYTES {
        return Err(Error::TooLarge);
    }
    let body_len = data.len() - 4;
    let want = get_u32_le(data, body_len).ok_or(Error::Corruption)?;
    if mask_crc(crc32c(&data[..body_len], 0)) != want {
        return Err(Error::Corruption);
    }
    let body = &data[..body_len];
    if &body[..8] != SST_STATS_MAGIC {
        return Err(Error::Corruption);
    }
    let mut pos = 8usize;
    let version = read_u32(body, &mut pos)?;
    if version != SST_STATS_VERSION {
        return Err(Error::Corruption);
    }
    let file_num = read_u64(body, &mut pos)?;
    let sst_size = read_u64(body, &mut pos)?;

    let mut summary = SstTableSummary::default();
    let mut have_props = false;
    let mut have_blocks = false;
    while pos < body.len() {
        if pos + 6 > body.len() {
            return Err(Error::Corruption);
        }
        let tag = u16::from_le_bytes([body[pos], body[pos + 1]]);
        pos += 2;
        let len = read_u32(body, &mut pos)? as usize;
        if pos + len > body.len() {
            return Err(Error::Corruption);
        }
        let section = &body[pos..pos + len];
        pos += len;
        match tag {
            TAG_FILE_PROPS => {
                if have_props || len < FILE_PROPS_LEN {
                    return Err(Error::Corruption);
                }
                let mut sp = 0usize;
                let num_entries = read_u64(section, &mut sp)?;
                let data_bytes = read_u64(section, &mut sp)?;
                let num_blocks = read_u32(section, &mut sp)?;
                let smallest_user = read_optional(section, &mut sp)?;
                let largest_user = read_optional(section, &mut sp)?;
                if sp != section.len() {
                    return Err(Error::Corruption);
                }
                summary.num_entries = num_entries;
                summary.data_bytes = data_bytes;
                summary.num_blocks = num_blocks;
                summary.smallest_user = smallest_user;
                summary.largest_user = largest_user;
                have_props = true;
            }
            TAG_BLOCK_SUMMARY => {
                if have_blocks || !have_props {
                    return Err(Error::Corruption);
                }
                let expected = summary.num_blocks as usize;
                if len != expected.saturating_mul(BLOCK_SUMMARY_ENTRY_LEN) {
                    return Err(Error::Corruption);
                }
                let mut sp = 0usize;
                for _ in 0..expected {
                    let entries = read_u32(section, &mut sp)?;
                    let bytes = read_u64(section, &mut sp)?;
                    summary.block_entries.push(entries);
                    summary.block_data_bytes.push(bytes);
                }
                have_blocks = true;
            }
            TAG_BLOCK_PROPERTIES => {
                if !summary.block_properties.is_empty() || !have_props {
                    return Err(Error::Corruption);
                }
                let blocks = summary.num_blocks as usize;
                let mut sp = 0usize;
                for _ in 0..blocks {
                    if sp >= section.len() {
                        return Err(Error::Corruption);
                    }
                    let (cnt, used) =
                        decode_uvarint(&section[sp..]).map_err(|_| Error::Corruption)?;
                    sp += used;
                    let cnt = usize::try_from(cnt).map_err(|_| Error::Corruption)?;
                    if cnt > MAX_BLOCK_PROPERTIES {
                        return Err(Error::TooLarge);
                    }
                    let mut block = Vec::with_capacity(cnt);
                    for _ in 0..cnt {
                        let name = read_bytes(section, &mut sp)?;
                        let name = String::from_utf8(name).map_err(|_| Error::Corruption)?;
                        let data = read_bytes(section, &mut sp)?;
                        if name.is_empty() || data.len() > MAX_BLOCK_PROPERTY_BYTES {
                            return Err(Error::TooLarge);
                        }
                        block.push(SstBlockProperty { name, data });
                    }
                    summary.block_properties.push(block);
                }
                if sp != section.len() {
                    return Err(Error::Corruption);
                }
            }
            _ => {
                // Forward-compatible extension section: length checked above.
            }
        }
    }
    if !have_props {
        return Err(Error::Corruption);
    }
    if summary.num_blocks > 0 && !have_blocks {
        return Err(Error::Corruption);
    }
    summary.validate()?;
    Ok(SstFileStats {
        file_num,
        sst_size,
        summary,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample() -> SstFileStats {
        SstFileStats {
            file_num: 7,
            sst_size: 1234,
            summary: SstTableSummary {
                num_entries: 5,
                data_bytes: 99,
                num_blocks: 2,
                smallest_user: Some(b"a".to_vec()),
                largest_user: Some(b"z".to_vec()),
                block_entries: vec![3, 2],
                block_data_bytes: vec![60, 39],
                block_properties: vec![
                    vec![SstBlockProperty {
                        name: "test.prop".to_string(),
                        data: vec![1, 2, 3],
                    }],
                    Vec::new(),
                ],
            },
        }
    }

    #[test]
    fn roundtrip_and_empty_table() {
        let s = sample();
        let enc = encode_sst_stats(&s).unwrap();
        assert_eq!(decode_sst_stats(&enc).unwrap(), s);
        let empty = SstFileStats {
            file_num: 1,
            sst_size: 40,
            summary: SstTableSummary::default(),
        };
        let enc = encode_sst_stats(&empty).unwrap();
        assert_eq!(decode_sst_stats(&enc).unwrap(), empty);
    }

    #[test]
    fn malformed_sidecars_are_rejected() {
        let s = sample();
        let enc = encode_sst_stats(&s).unwrap();
        // CRC flip
        let mut bad = enc.clone();
        bad[10] ^= 1;
        assert!(decode_sst_stats(&bad).is_err());
        // Truncation
        assert!(decode_sst_stats(&enc[..enc.len() - 1]).is_err());
        // Wrong magic
        let mut bad = enc.clone();
        bad[0] ^= 1;
        // Recompute CRC so magic check is what fails? CRC will fail first;
        // both must be rejected.
        assert!(decode_sst_stats(&bad).is_err());
        // Oversized declared section length
        let mut hdr = Vec::new();
        hdr.extend_from_slice(SST_STATS_MAGIC);
        hdr.extend_from_slice(&SST_STATS_VERSION.to_le_bytes());
        hdr.extend_from_slice(&7u64.to_le_bytes());
        hdr.extend_from_slice(&1234u64.to_le_bytes());
        hdr.extend_from_slice(&TAG_FILE_PROPS.to_le_bytes());
        hdr.extend_from_slice(&u32::MAX.to_le_bytes());
        let crc = mask_crc(crc32c(&hdr, 0));
        hdr.extend_from_slice(&crc.to_le_bytes());
        assert!(decode_sst_stats(&hdr).is_err());
    }

    #[test]
    fn properties_match_legacy_shape() {
        let p = sample().table_properties();
        assert_eq!(p.num_entries, 5);
        assert_eq!(p.data_bytes, 99);
        assert_eq!(p.smallest_user.as_deref(), Some(b"a".as_slice()));
        assert_eq!(p.largest_user.as_deref(), Some(b"z".as_slice()));
    }
}
