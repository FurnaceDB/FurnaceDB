//! Write-ahead log framing, sync and tolerant record replay.
//!
//! 对应 Zig: `src/kv/wal.zig`；对应 Go: `kv/wal.go`。

use std::fs::OpenOptions;
use std::io::{Seek, SeekFrom, Write};
use std::path::Path;

use crate::errors::{Error, Result};
use crate::util::{crc32c, get_u16_le, get_u32_le, mask_crc};

/// Physical WAL block size (32 KiB).
pub const WAL_BLOCK_SIZE: usize = 32 * 1024;

/// Record header length: masked CRC (4 LE) + length (2 LE) + type (1).
pub const WAL_HEADER_SIZE: usize = 7;

/// WAL record fragment type.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub enum WalRecordType {
    Zero = 0,
    Full = 1,
    First = 2,
    Middle = 3,
    Last = 4,
}

impl WalRecordType {
    fn from_u8(v: u8) -> Option<Self> {
        match v {
            0 => Some(WalRecordType::Zero),
            1 => Some(WalRecordType::Full),
            2 => Some(WalRecordType::First),
            3 => Some(WalRecordType::Middle),
            4 => Some(WalRecordType::Last),
            _ => None,
        }
    }
}

/// Buffered WAL writer that frames records until [`WalWriter::sync`].
#[derive(Clone, Debug, Default)]
pub struct WalWriter {
    pub buf: Vec<u8>,
    pub block_offset: usize,
    pub synced_len: usize,
}

impl WalWriter {
    /// Create an empty WAL writer.
    pub fn new() -> Self {
        WalWriter::default()
    }

    /// Number of framed bytes buffered in memory.
    pub fn bytes_buffered(&self) -> usize {
        self.buf.len()
    }

    fn emit(&mut self, typ: WalRecordType, payload: &[u8]) {
        let crc = crc32c(&[typ as u8], 0);
        let crc = crc32c(payload, crc);
        let masked = mask_crc(crc);
        let mut hdr = [0u8; WAL_HEADER_SIZE];
        hdr[0..4].copy_from_slice(&masked.to_le_bytes());
        hdr[4..6].copy_from_slice(&(payload.len() as u16).to_le_bytes());
        hdr[6] = typ as u8;
        self.buf.extend_from_slice(&hdr);
        self.buf.extend_from_slice(payload);
        self.block_offset += WAL_HEADER_SIZE + payload.len();
    }

    /// Append one logical record, fragmenting across 32 KiB block boundaries.
    pub fn add_record(&mut self, payload: &[u8]) {
        let mut remaining = payload;
        let mut first = true;
        while !remaining.is_empty() {
            let leftover = WAL_BLOCK_SIZE - self.block_offset;
            if leftover < WAL_HEADER_SIZE {
                self.buf.extend(std::iter::repeat_n(0u8, leftover));
                self.block_offset = 0;
            }
            let avail = WAL_BLOCK_SIZE - self.block_offset - WAL_HEADER_SIZE;
            let frag_len = avail.min(remaining.len());
            let last = frag_len == remaining.len();
            let typ = if first && last {
                WalRecordType::Full
            } else if first {
                WalRecordType::First
            } else if last {
                WalRecordType::Last
            } else {
                WalRecordType::Middle
            };
            self.emit(typ, &remaining[..frag_len]);
            remaining = &remaining[frag_len..];
            first = false;
        }
    }

    /// Persist bytes appended since the last sync and fsync the file.
    ///
    /// If the file size differs from `synced_len` (external truncation/torn
    /// tail), falls back to rewriting the whole file.
    pub fn sync(&mut self, path: impl AsRef<Path>) -> Result<()> {
        let path = path.as_ref();
        let existing_len = match std::fs::metadata(path) {
            Ok(meta) => Some(meta.len()),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => None,
            Err(e) => return Err(Error::from_io(&e)),
        };
        if self.buf.len() == self.synced_len {
            match existing_len {
                None if self.synced_len == 0 => return Ok(()),
                Some(len) if len == self.synced_len as u64 => return Ok(()),
                _ => {
                    rewrite_atomic(path, &self.buf)?;
                    self.synced_len = self.buf.len();
                    return Ok(());
                }
            }
        }
        if existing_len != Some(self.synced_len as u64) || self.buf.len() < self.synced_len {
            rewrite_atomic(path, &self.buf)?;
        } else {
            let mut f = OpenOptions::new()
                .write(true)
                .open(path)
                .map_err(|e| Error::from_io(&e))?;
            let tail = &self.buf[self.synced_len..];
            f.seek(SeekFrom::Start(self.synced_len as u64))
                .map_err(|e| Error::from_io(&e))?;
            f.write_all(tail).map_err(|e| Error::from_io(&e))?;
            f.sync_all().map_err(|e| Error::from_io(&e))?;
        }
        self.synced_len = self.buf.len();
        Ok(())
    }

    /// Discard buffered bytes and reset offset/sync markers.
    pub fn reset(&mut self) {
        self.buf.clear();
        self.block_offset = 0;
        self.synced_len = 0;
    }
}

fn rewrite_atomic(path: &Path, data: &[u8]) -> Result<()> {
    use std::sync::atomic::{AtomicU64, Ordering};
    static NEXT: AtomicU64 = AtomicU64::new(1);
    let id = NEXT.fetch_add(1, Ordering::Relaxed);
    let name = path.file_name().and_then(|n| n.to_str()).unwrap_or("wal");
    let parent = path.parent().unwrap_or_else(|| Path::new("."));
    let tmp = parent.join(format!(".{name}.tmp-{}-{id}", std::process::id()));
    let res = (|| -> Result<()> {
        let mut f = OpenOptions::new()
            .create(true)
            .write(true)
            .truncate(true)
            .open(&tmp)
            .map_err(|e| Error::from_io(&e))?;
        f.write_all(data).map_err(|e| Error::from_io(&e))?;
        f.sync_all().map_err(|e| Error::from_io(&e))?;
        drop(f);
        std::fs::rename(&tmp, path).map_err(|e| Error::from_io(&e))?;
        if let Ok(dir) = std::fs::File::open(parent) {
            let _ = dir.sync_all();
        }
        Ok(())
    })();
    if res.is_err() {
        let _ = std::fs::remove_file(&tmp);
    }
    res
}

/// Create an empty WAL writer.
pub fn new_wal_writer() -> WalWriter {
    WalWriter::new()
}

/// Reassemble logical records from a WAL file image.
///
/// On truncation/CRC failure stops and returns the previously complete
/// records (matching the Zig `break` behavior).
pub fn read_records(data: &[u8]) -> Vec<Vec<u8>> {
    let mut out: Vec<Vec<u8>> = Vec::new();
    let mut cur: Vec<u8> = Vec::new();
    let mut in_fragment = false;
    let mut off = 0usize;
    while off + WAL_HEADER_SIZE <= data.len() {
        let block_off = off % WAL_BLOCK_SIZE;
        if WAL_BLOCK_SIZE - block_off < WAL_HEADER_SIZE {
            off += WAL_BLOCK_SIZE - block_off;
            continue;
        }
        let hdr = &data[off..off + WAL_HEADER_SIZE];
        let Some(want_crc) = get_u32_le(hdr, 0) else {
            break;
        };
        let Some(length) = get_u16_le(hdr, 4) else {
            break;
        };
        let length = usize::from(length);
        let typ_int = hdr[6];
        if typ_int == 0 && length == 0 {
            off += WAL_BLOCK_SIZE - block_off;
            continue;
        }
        if data.len() - off < WAL_HEADER_SIZE + length {
            break;
        }
        let payload = &data[off + WAL_HEADER_SIZE..off + WAL_HEADER_SIZE + length];
        let crc = crc32c(&[typ_int], 0);
        let crc = crc32c(payload, crc);
        if mask_crc(crc) != want_crc {
            break;
        }
        // Unknown record types stop replay even when their CRC is valid
        // rather than skipping over bytes that may be corruption.
        if typ_int > 4 {
            break;
        }
        match WalRecordType::from_u8(typ_int) {
            Some(WalRecordType::Full) => {
                out.push(payload.to_vec());
                cur.clear();
                in_fragment = false;
            }
            Some(WalRecordType::First) => {
                cur.clear();
                cur.extend_from_slice(payload);
                in_fragment = true;
            }
            Some(WalRecordType::Middle) => {
                if in_fragment {
                    cur.extend_from_slice(payload);
                }
            }
            Some(WalRecordType::Last) => {
                if in_fragment {
                    cur.extend_from_slice(payload);
                    out.push(cur.clone());
                    cur.clear();
                    in_fragment = false;
                }
            }
            Some(WalRecordType::Zero) | None => {}
        }
        off += WAL_HEADER_SIZE + length;
    }
    out
}

/// Read and reassemble a WAL file; a missing file is treated as empty.
pub fn read_file_records(path: impl AsRef<Path>) -> Result<Vec<Vec<u8>>> {
    let data = match std::fs::read(path.as_ref()) {
        Ok(d) => d,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(e) => return Err(Error::from_io(&e)),
    };
    Ok(read_records(&data))
}

#[cfg(test)]
mod tests;
