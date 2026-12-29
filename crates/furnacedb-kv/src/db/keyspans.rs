//! Crash-safe persistence for range tombstones (`RANGEDELS`) and range keys
//! (`RANGEKEYS`).
//!
//! WAL records are the primary durable source until their memtable is flushed;
//! once a flush removes those WAL files, these sidecars are the only durable
//! copy of range keys. They are therefore written with the same
//! temp-file + fsync + rename discipline as the manifest and parsed strictly:
//! a malformed, truncated or unreadable sidecar fails `DB::open` with
//! `Corruption`/I/O error instead of silently dropping range metadata.

use std::cmp::Ordering;
use std::fs;

use crate::errors::{Error, Result};
use crate::keys::compare_user;
use crate::keyspan::{RangeDel, RangeKey, RangeKeyKind};
use crate::util::{append_uvarint, checked_slice, decode_uvarint};

use super::helpers::{fsync_path, io_error, join_path, write_file};
use super::DbInner;

impl DbInner {
    /// Write the range sidecars if any range operation arrived since the last
    /// durable copy. Called before a flushed WAL is deleted and by explicit
    /// sync/close paths.
    pub(super) fn persist_keyspans_if_dirty_locked(&mut self) -> Result<()> {
        if self.keyspans_dirty {
            self.persist_keyspans_locked()?;
        }
        Ok(())
    }

    pub(super) fn persist_keyspans_locked(&mut self) -> Result<()> {
        let mut rd: Vec<u8> = Vec::new();
        let rd_n = u32::try_from(self.range_dels.spans.len()).map_err(|_| Error::TooLarge)?;
        rd.extend_from_slice(&rd_n.to_le_bytes());
        for s in self.range_dels.spans.iter() {
            append_uvarint(&mut rd, s.start.len() as u64);
            rd.extend_from_slice(&s.start);
            append_uvarint(&mut rd, s.end.len() as u64);
            rd.extend_from_slice(&s.end);
            rd.extend_from_slice(&s.seq.to_le_bytes());
        }
        write_atomic(&join_path(&self.dirname, "RANGEDELS"), &rd)?;

        let mut rk: Vec<u8> = Vec::new();
        let rk_n = u32::try_from(self.range_keys.spans.len()).map_err(|_| Error::TooLarge)?;
        rk.extend_from_slice(&rk_n.to_le_bytes());
        for s in self.range_keys.spans.iter() {
            rk.push(s.kind.0);
            append_uvarint(&mut rk, s.start.len() as u64);
            rk.extend_from_slice(&s.start);
            append_uvarint(&mut rk, s.end.len() as u64);
            rk.extend_from_slice(&s.end);
            append_uvarint(&mut rk, s.suffix.len() as u64);
            rk.extend_from_slice(&s.suffix);
            if s.kind.0 == RangeKeyKind::SET.0 {
                append_uvarint(&mut rk, s.value.len() as u64);
                rk.extend_from_slice(&s.value);
            }
            rk.extend_from_slice(&s.seq.to_le_bytes());
        }
        write_atomic(&join_path(&self.dirname, "RANGEKEYS"), &rk)?;
        self.keyspans_dirty = false;
        Ok(())
    }

    /// Load both sidecars strictly. Missing files are empty stores; any
    /// present file with a malformed header, truncated record, invalid range
    /// or trailing garbage yields `Error::Corruption`.
    pub(super) fn load_keyspans(&mut self) -> Result<()> {
        let rd_path = join_path(&self.dirname, "RANGEDELS");
        let rds = match read_optional_sidecar(&rd_path)? {
            Some(data) => parse_range_dels(&data)?,
            None => Vec::new(),
        };
        let rk_path = join_path(&self.dirname, "RANGEKEYS");
        let rks = match read_optional_sidecar(&rk_path)? {
            Some(data) => parse_range_keys(&data)?,
            None => Vec::new(),
        };
        self.range_dels.spans.extend(rds);
        self.range_keys.spans.extend(rks);
        Ok(())
    }
}

fn write_atomic(path: &str, data: &[u8]) -> Result<()> {
    let tmp = format!("{path}.tmp");
    write_file(&tmp, data)?;
    fsync_path(&tmp)?;
    fs::rename(&tmp, path).map_err(|e| io_error(&e))?;
    Ok(())
}

fn read_optional_sidecar(path: &str) -> Result<Option<Vec<u8>>> {
    match fs::read(path) {
        Ok(data) => Ok(Some(data)),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(e) => Err(io_error(&e)),
    }
}

struct SidecarReader<'a> {
    data: &'a [u8],
    pos: usize,
}

impl<'a> SidecarReader<'a> {
    fn after_header(data: &'a [u8]) -> Result<Self> {
        if data.len() < 4 {
            return Err(Error::Corruption);
        }
        Ok(SidecarReader { data, pos: 4 })
    }

    fn count(&self) -> u32 {
        u32::from_le_bytes([self.data[0], self.data[1], self.data[2], self.data[3]])
    }

    fn take(&mut self, len: u64) -> Result<&'a [u8]> {
        let bytes = checked_slice(self.data, self.pos, len).map_err(|_| Error::Corruption)?;
        self.pos += bytes.len();
        Ok(bytes)
    }

    fn u8(&mut self) -> Result<u8> {
        Ok(self.take(1)?[0])
    }

    fn u64_le(&mut self) -> Result<u64> {
        let b = self.take(8)?;
        let mut a = [0u8; 8];
        a.copy_from_slice(b);
        Ok(u64::from_le_bytes(a))
    }

    fn varint(&mut self) -> Result<u64> {
        let (value, used) =
            decode_uvarint(&self.data[self.pos..]).map_err(|_| Error::Corruption)?;
        self.pos += used;
        Ok(value)
    }

    fn bytes(&mut self) -> Result<Vec<u8>> {
        let len = self.varint()?;
        Ok(self.take(len)?.to_vec())
    }

    fn finish(self) -> Result<()> {
        if self.pos == self.data.len() {
            Ok(())
        } else {
            Err(Error::Corruption)
        }
    }
}

fn parse_range_dels(data: &[u8]) -> Result<Vec<RangeDel>> {
    let mut r = SidecarReader::after_header(data)?;
    let n = r.count();
    let mut out = Vec::new();
    for _ in 0..n {
        let start = r.bytes()?;
        let end = r.bytes()?;
        let seq = r.u64_le()?;
        if compare_user(&start, &end) != Ordering::Less {
            return Err(Error::Corruption);
        }
        out.push(RangeDel { start, end, seq });
    }
    r.finish()?;
    Ok(out)
}

fn parse_range_keys(data: &[u8]) -> Result<Vec<RangeKey>> {
    let mut r = SidecarReader::after_header(data)?;
    let n = r.count();
    let mut out = Vec::new();
    for _ in 0..n {
        let kind = r.u8()?;
        if !(RangeKeyKind::SET.0..=RangeKeyKind::DEL.0).contains(&kind) {
            return Err(Error::Corruption);
        }
        let start = r.bytes()?;
        let end = r.bytes()?;
        let suffix = r.bytes()?;
        let value = if kind == RangeKeyKind::SET.0 {
            r.bytes()?
        } else {
            Vec::new()
        };
        let seq = r.u64_le()?;
        if compare_user(&start, &end) != Ordering::Less {
            return Err(Error::Corruption);
        }
        out.push(RangeKey {
            start,
            end,
            suffix,
            value,
            seq,
            kind: RangeKeyKind(kind),
        });
    }
    r.finish()?;
    Ok(out)
}
