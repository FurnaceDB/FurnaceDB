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
mod tests {
    use super::*;

    fn test_dir(name: &str) -> std::path::PathBuf {
        static COUNTER: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
        let n = COUNTER.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        let dir = std::env::temp_dir().join(format!(
            "furnacedb-kv-{}-{}-{}",
            name,
            std::process::id(),
            n
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    #[test]
    fn wal_roundtrip_fragmentation_and_truncation() {
        let mut w = WalWriter::new();
        w.add_record(b"hello");
        w.add_record(b"world-123");
        let recs = read_records(&w.buf);
        assert_eq!(recs.len(), 2);
        assert_eq!(recs[0], b"hello");
        assert_eq!(recs[1], b"world-123");

        let mut w2 = WalWriter::new();
        let big: Vec<u8> = (0..(WAL_BLOCK_SIZE * 2 + 123))
            .map(|i| (i * 31 + 7) as u8)
            .collect();
        w2.add_record(&big);
        w2.add_record(b"tail");
        let recs = read_records(&w2.buf);
        assert_eq!(recs.len(), 2);
        assert_eq!(recs[0], big);
        assert_eq!(recs[1], b"tail");

        let valid = &w.buf;
        for cut in 0..=valid.len() {
            let r = read_records(&valid[..cut]);
            assert!(r.len() <= 3);
        }

        let dir = test_dir("wal");
        let path = dir.join("1.log");
        let mut w3 = WalWriter::new();
        w3.add_record(b"one");
        w3.sync(&path).unwrap();
        let st1 = std::fs::metadata(&path).unwrap().len();
        w3.add_record(b"two");
        w3.sync(&path).unwrap();
        let st2 = std::fs::metadata(&path).unwrap().len();
        assert_eq!(st2, w3.buf.len() as u64);
        assert!(st2 > st1);
        let recs = read_file_records(&path).unwrap();
        assert_eq!(recs.len(), 2);
        assert_eq!(recs[0], b"one");
        assert_eq!(recs[1], b"two");

        // Repair when file has been truncated externally even with no new
        // buffered bytes.
        std::fs::write(&path, b"junk").unwrap();
        w3.sync(&path).unwrap();
        let recs = read_file_records(&path).unwrap();
        assert_eq!(recs.len(), 2);
        assert_eq!(recs[0], b"one");
        assert_eq!(recs[1], b"two");
        // Repair again while appending a new record.
        std::fs::write(&path, b"junk").unwrap();
        w3.add_record(b"three");
        w3.sync(&path).unwrap();
        let recs = read_file_records(&path).unwrap();
        assert_eq!(recs.len(), 3);
        assert_eq!(recs[2], b"three");
        assert!(read_file_records(dir.join("missing.log"))
            .unwrap()
            .is_empty());
        let _ = std::fs::remove_dir_all(&dir);
    }

    struct HostileMut {
        s: u64,
    }

    impl HostileMut {
        fn next(&mut self) -> u64 {
            let mut x = self.s;
            x ^= x >> 12;
            x ^= x << 25;
            x ^= x >> 27;
            self.s = x;
            x.wrapping_mul(2685821657736338717)
        }
        fn below(&mut self, n: usize) -> usize {
            if n == 0 {
                return 0;
            }
            (self.next() % n as u64) as usize
        }
        fn flip(&mut self, buf: &[u8]) -> Vec<u8> {
            let mut out = buf.to_vec();
            if out.is_empty() {
                return out;
            }
            let n = 1 + self.below(3);
            for _ in 0..n {
                let at = self.below(out.len());
                out[at] ^= (1 + self.below(255)) as u8;
            }
            out
        }
        fn garbage(&mut self, max_len: usize) -> Vec<u8> {
            let n = self.below(max_len + 1);
            (0..n).map(|_| self.next() as u8).collect()
        }
    }

    fn hostile_seed() -> u64 {
        let s = crate::util::test_seed();
        if s == 0 {
            0x4057113
        } else {
            s.wrapping_mul(0x9e37_79b9_7f4a_7c15)
        }
    }

    #[test]
    fn wal_unknown_type_with_valid_crc_stops_replay() {
        let mut w = WalWriter::new();
        w.add_record(b"valid-tail");
        let payload = b"evil";
        let mut bad = Vec::new();
        let crc = crc32c(payload, crc32c(&[9u8], 0));
        bad.extend_from_slice(&mask_crc(crc).to_le_bytes());
        bad.extend_from_slice(&(payload.len() as u16).to_le_bytes());
        bad.push(9);
        bad.extend_from_slice(payload);
        bad.extend_from_slice(&w.buf);
        assert!(read_records(&bad).is_empty());
    }

    #[test]
    fn hostile_wal_records_bounded() {
        let mut w = WalWriter::new();
        w.add_record(b"hello");
        let big: Vec<u8> = (0..513).map(|i| (i * 31 + 7) as u8).collect();
        w.add_record(&big);
        w.add_record(b"tail");
        let valid = w.buf.clone();
        let mut m = HostileMut { s: hostile_seed() };
        for _ in 0..300 {
            let input: Vec<u8>;
            let mut is_control = false;
            match m.below(4) {
                0 => {
                    input = valid.clone();
                    is_control = true;
                }
                1 => {
                    let cut = m.below(valid.len() + 1);
                    input = valid[..cut].to_vec();
                }
                2 => {
                    let f = m.flip(&valid);
                    let recs = read_records(&f);
                    let total: usize = recs.iter().map(|r| r.len()).sum();
                    assert!(total <= f.len());
                    continue;
                }
                _ => {
                    let g = m.garbage(96);
                    let recs = read_records(&g);
                    let total: usize = recs.iter().map(|r| r.len()).sum();
                    assert!(total <= g.len());
                    continue;
                }
            }
            let recs = read_records(&input);
            if is_control {
                assert_eq!(recs.len(), 3);
            }
            let total: usize = recs.iter().map(|r| r.len()).sum();
            assert!(total <= input.len());
        }
    }

    #[test]
    fn zig_vector_wal() {
        let path = format!(
            "{}/../../testdata/zigvec/wal.bin",
            env!("CARGO_MANIFEST_DIR")
        );
        let want = std::fs::read(&path).unwrap();
        let mut w = WalWriter::new();
        w.add_record(b"hello");
        w.add_record(b"world-123");
        let big: Vec<u8> = (0..(WAL_BLOCK_SIZE * 2 + 123))
            .map(|i| (i * 31 + 7) as u8)
            .collect();
        w.add_record(&big);
        assert_eq!(w.buf, want, "WAL bytes mismatch");
        let recs = read_records(&want);
        assert_eq!(recs.len(), 3);
        assert_eq!(recs[0], b"hello");
        assert_eq!(recs[1], b"world-123");
        assert_eq!(recs[2], big);
    }

    #[test]
    fn hostile_wal_every_truncation_prefix() {
        let mut w = WalWriter::new();
        w.add_record(b"a");
        w.add_record(b"bb");
        w.add_record(b"ccc");
        let valid = w.buf.clone();
        let want: [&[u8]; 3] = [b"a", b"bb", b"ccc"];
        for cut in 0..=valid.len() {
            let recs = read_records(&valid[..cut]);
            assert!(recs.len() <= 3);
            for (i, r) in recs.iter().enumerate() {
                assert_eq!(r.as_slice(), want[i], "cut={cut} rec={i}");
            }
        }
    }
}
