//! Blob handle encoding and blob record storage for large-value separation.
//!
//! 对应 Zig: `src/kv/blob.zig`；对应 Go: `kv/blob.go`。

use std::io::{BufReader, Read, Seek, SeekFrom, Write};
use std::path::Path;

use crate::compression::{compress_level, decompress, Compression};
use crate::errors::{Error, Result};
use crate::util::{
    append_uvarint, checked_slice, crc32c, decode_uvarint, get_u32_le, get_u64_le, mask_crc,
};

/// Magic prefix of an inline blob handle.
pub const BLOB_MAGIC: &[u8; 16] = b"\x00__furnace_blob1";

/// Fixed encoded blob handle length.
pub const BLOB_HANDLE_LEN: usize = 16 + 8 + 8 + 8 + 4;

/// Reference to an externalized large value stored in an SST inline slot.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct BlobHandle {
    pub file_num: u64,
    pub offset: u64,
    pub len: u64,
}

impl BlobHandle {
    /// Encode into a fixed 44-byte array.
    pub fn encode(&self) -> [u8; BLOB_HANDLE_LEN] {
        let mut out = [0u8; BLOB_HANDLE_LEN];
        out[0..16].copy_from_slice(BLOB_MAGIC);
        out[16..24].copy_from_slice(&self.file_num.to_le_bytes());
        out[24..32].copy_from_slice(&self.offset.to_le_bytes());
        out[32..40].copy_from_slice(&self.len.to_le_bytes());
        let c = mask_crc(crc32c(&out[0..40], 0));
        out[40..44].copy_from_slice(&c.to_le_bytes());
        out
    }

    /// Encode to a 44-byte `Vec`.
    pub fn encode_bytes(&self) -> Vec<u8> {
        self.encode().to_vec()
    }

    /// Decode a blob handle, validating magic and CRC.
    pub fn decode(value: &[u8]) -> Option<BlobHandle> {
        decode_blob_handle(value)
    }
}

/// Parse and CRC-check a blob handle; returns `None` for inline values.
pub fn decode_blob_handle(value: &[u8]) -> Option<BlobHandle> {
    if value.len() != BLOB_HANDLE_LEN {
        return None;
    }
    if &value[0..16] != BLOB_MAGIC {
        return None;
    }
    let want = get_u32_le(value, 40)?;
    if mask_crc(crc32c(&value[0..40], 0)) != want {
        return None;
    }
    Some(BlobHandle {
        file_num: get_u64_le(value, 16)?,
        offset: get_u64_le(value, 24)?,
        len: get_u64_le(value, 32)?,
    })
}

/// Path `<dirname>/BLOB-<num>.blob`.
pub fn blob_path(dirname: impl AsRef<Path>, file_num: u64) -> String {
    dirname
        .as_ref()
        .join(format!("BLOB-{file_num}.blob"))
        .to_string_lossy()
        .into_owned()
}

/// One validated blob record.
#[derive(Clone, Debug, PartialEq, Eq, Default)]
pub struct BlobRecord {
    pub key: Vec<u8>,
    pub seq: u64,
    pub value: Vec<u8>,
}

fn encode_blob_record(
    key: &[u8],
    seq: u64,
    value: &[u8],
    comp: Compression,
    zstd_level: i32,
) -> Result<Vec<u8>> {
    let mut buf = Vec::with_capacity(key.len() + value.len() + 32);
    append_uvarint(&mut buf, key.len() as u64);
    buf.extend_from_slice(key);
    buf.extend_from_slice(&seq.to_le_bytes());
    buf.push(comp.to_u8());
    let stored = compress_level(comp, value, zstd_level)?;
    append_uvarint(&mut buf, stored.len() as u64);
    buf.extend_from_slice(&stored);
    let c = mask_crc(crc32c(&buf, 0));
    buf.extend_from_slice(&c.to_le_bytes());
    Ok(buf)
}

/// Append a blob record, fsync it, and return its file offset.
///
/// Record format: `keylen uvarint + key + seq u64LE + codec u8 +
/// stored_len uvarint + stored + masked_crc32c u32LE`.
pub fn append_blob_record(
    dirname: impl AsRef<Path>,
    file_num: u64,
    key: &[u8],
    seq: u64,
    value: &[u8],
    comp: Compression,
    zstd_level: i32,
) -> Result<u64> {
    let rec = encode_blob_record(key, seq, value, comp, zstd_level)?;
    let path = blob_path(dirname, file_num);
    let mut f = std::fs::OpenOptions::new()
        .create(true)
        .write(true)
        .truncate(false)
        .open(&path)
        .map_err(|e| Error::from_io(&e))?;
    let off = f.seek(SeekFrom::End(0)).map_err(|e| Error::from_io(&e))?;
    f.write_all(&rec).map_err(|e| Error::from_io(&e))?;
    f.sync_all().map_err(|e| Error::from_io(&e))?;
    Ok(off)
}

fn read_exact_limited<R: Read>(reader: &mut R, remaining: &mut u64, buf: &mut [u8]) -> Result<()> {
    let len = buf.len() as u64;
    if len > *remaining {
        return Err(Error::Corruption);
    }
    reader.read_exact(buf).map_err(|e| {
        if e.kind() == std::io::ErrorKind::UnexpectedEof {
            Error::Corruption
        } else {
            Error::from_io(&e)
        }
    })?;
    *remaining -= len;
    Ok(())
}

fn read_uvarint_stream<R: Read>(reader: &mut R, remaining: &mut u64, crc: &mut u32) -> Result<u64> {
    let mut x: u64 = 0;
    let mut shift: u32 = 0;
    for i in 0..10 {
        let mut one = [0u8; 1];
        read_exact_limited(reader, remaining, &mut one)?;
        *crc = crc32c(&one, *crc);
        let b = one[0];
        if b < 0x80 {
            if i == 9 && b > 1 {
                return Err(Error::Corruption);
            }
            x |= u64::from(b) << shift;
            return Ok(x);
        }
        if i == 9 {
            return Err(Error::Corruption);
        }
        x |= u64::from(b & 0x7f) << shift;
        shift += 7;
    }
    Err(Error::Corruption)
}

/// Stream-parse, CRC-check and decompress one record at `offset` from `path`
/// without slurping the whole blob file into memory.
pub fn read_blob_record_from_path(path: impl AsRef<Path>, offset: u64) -> Result<BlobRecord> {
    let path = path.as_ref();
    let file = std::fs::File::open(path).map_err(|e| Error::from_io(&e))?;
    let file_len = file.metadata().map_err(|e| Error::from_io(&e))?.len();
    if offset >= file_len {
        return Err(Error::Corruption);
    }
    let mut remaining = file_len - offset;
    let mut reader = BufReader::new(file);
    reader
        .seek(SeekFrom::Start(offset))
        .map_err(|e| Error::from_io(&e))?;
    let mut crc: u32 = 0;

    let key_len = read_uvarint_stream(&mut reader, &mut remaining, &mut crc)?;
    if key_len > remaining || key_len > usize::MAX as u64 {
        return Err(Error::Corruption);
    }
    let mut key = vec![0u8; key_len as usize];
    read_exact_limited(&mut reader, &mut remaining, &mut key)?;
    crc = crc32c(&key, crc);

    let mut seq_bytes = [0u8; 8];
    read_exact_limited(&mut reader, &mut remaining, &mut seq_bytes)?;
    crc = crc32c(&seq_bytes, crc);
    let seq = u64::from_le_bytes(seq_bytes);

    let mut codec_byte = [0u8; 1];
    read_exact_limited(&mut reader, &mut remaining, &mut codec_byte)?;
    crc = crc32c(&codec_byte, crc);
    let codec = codec_byte[0];
    if codec > 3 {
        return Err(Error::Corruption);
    }

    let stored_len = read_uvarint_stream(&mut reader, &mut remaining, &mut crc)?;
    if stored_len > remaining || stored_len > usize::MAX as u64 {
        return Err(Error::Corruption);
    }
    let mut stored = vec![0u8; stored_len as usize];
    read_exact_limited(&mut reader, &mut remaining, &mut stored)?;
    crc = crc32c(&stored, crc);

    let mut want_bytes = [0u8; 4];
    read_exact_limited(&mut reader, &mut remaining, &mut want_bytes)?;
    let want = u32::from_le_bytes(want_bytes);
    if mask_crc(crc) != want {
        return Err(Error::Corruption);
    }
    let comp = Compression::from_u8(codec);
    let value = decompress(comp, &stored)?;
    Ok(BlobRecord { key, seq, value })
}

/// Read, CRC-check and decompress one record from a blob file.
///
/// Only the requested record (plus a small read buffer) is read; large blob
/// files no longer need to fit in memory just to fetch one value.
pub fn read_blob_record(
    dirname: impl AsRef<Path>,
    file_num: u64,
    offset: u64,
) -> Result<BlobRecord> {
    read_blob_record_from_path(blob_path(dirname, file_num), offset)
}

/// Parse one blob record from an in-memory file image.
pub fn read_blob_record_from_data(data: &[u8], offset: u64) -> Result<BlobRecord> {
    if offset >= data.len() as u64 {
        return Err(Error::Corruption);
    }
    let pos_start = offset as usize;
    let mut pos = pos_start;
    let (kl, kl_len) = decode_uvarint(&data[pos..]).map_err(|_| Error::Corruption)?;
    pos += kl_len;
    let ks = checked_slice(data, pos, kl).map_err(|_| Error::Corruption)?;
    pos += ks.len();
    let key = ks.to_vec();
    if pos + 8 > data.len() {
        return Err(Error::Corruption);
    }
    let seq = get_u64_le(data, pos).ok_or(Error::Corruption)?;
    pos += 8;
    if pos + 1 > data.len() {
        return Err(Error::Corruption);
    }
    let codec = data[pos];
    pos += 1;
    if codec > 3 {
        return Err(Error::Corruption);
    }
    let (vl, vl_len) = decode_uvarint(&data[pos..]).map_err(|_| Error::Corruption)?;
    pos += vl_len;
    let stored = checked_slice(data, pos, vl).map_err(|_| Error::Corruption)?;
    pos += stored.len();
    if pos + 4 > data.len() {
        return Err(Error::Corruption);
    }
    let want = get_u32_le(data, pos).ok_or(Error::Corruption)?;
    if mask_crc(crc32c(&data[pos_start..pos], 0)) != want {
        return Err(Error::Corruption);
    }
    let comp = Compression::from_u8(codec);
    let value = decompress(comp, stored)?;
    Ok(BlobRecord { key, seq, value })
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
    fn blob_record_roundtrip_all_codecs() {
        let dir = test_dir("blob");
        for comp in [
            Compression::None,
            Compression::Snappy,
            Compression::Zstd,
            Compression::Lz4,
        ] {
            if !comp.is_supported() {
                continue;
            }
            let val = b"blob-value-".repeat(20);
            let filenum = comp.to_u8() as u64 + 1;
            let off = append_blob_record(&dir, filenum, b"key", 42, &val, comp, 3).unwrap();
            let rec = read_blob_record(&dir, filenum, off).unwrap();
            assert_eq!(rec.key, b"key");
            assert_eq!(rec.seq, 42);
            assert_eq!(rec.value, val);
            // corrupt payload byte -> corruption
            let p = blob_path(&dir, filenum);
            let mut data = std::fs::read(&p).unwrap();
            let n = data.len();
            data[n - 5] ^= 0xff;
            assert!(read_blob_record_from_data(&data, off).is_err());
        }
        let h = BlobHandle {
            file_num: 7,
            offset: 1234,
            len: 56,
        };
        let enc = h.encode_bytes();
        assert_eq!(enc.len(), BLOB_HANDLE_LEN);
        assert_eq!(decode_blob_handle(&enc), Some(h));
        assert_eq!(decode_blob_handle(b"hello"), None);
        // Flip handle magic/CRC.
        let mut bad = enc.clone();
        bad[0] ^= 1;
        assert_eq!(decode_blob_handle(&bad), None);
        let mut bad = enc.clone();
        bad[43] ^= 1;
        assert_eq!(decode_blob_handle(&bad), None);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn blob_record_stream_reads_selected_record_and_rejects_truncation() {
        let dir = test_dir("blobstream");
        let v1 = b"first-value-".repeat(10);
        let v2 = b"second-value-".repeat(20);
        let off1 = append_blob_record(&dir, 3, b"k1", 11, &v1, Compression::None, 3).unwrap();
        let off2 = append_blob_record(&dir, 3, b"k2", 12, &v2, Compression::Snappy, 3).unwrap();
        let r1 = read_blob_record(&dir, 3, off1).unwrap();
        assert_eq!(r1.key, b"k1");
        assert_eq!(r1.seq, 11);
        assert_eq!(r1.value, v1);
        let r2 = read_blob_record(&dir, 3, off2).unwrap();
        assert_eq!(r2.key, b"k2");
        assert_eq!(r2.seq, 12);
        assert_eq!(r2.value, v2);

        let p = blob_path(&dir, 3);
        let original = std::fs::read(&p).unwrap();
        let mut flipped = original.clone();
        flipped[off2 as usize + 4] ^= 0x01;
        std::fs::write(&p, &flipped).unwrap();
        assert!(matches!(
            read_blob_record(&dir, 3, off2),
            Err(Error::Corruption)
        ));

        let mut truncated = original.clone();
        truncated.pop();
        std::fs::write(&p, &truncated).unwrap();
        assert!(matches!(
            read_blob_record(&dir, 3, off2),
            Err(Error::Corruption)
        ));
        assert!(matches!(
            read_blob_record(&dir, 3, truncated.len() as u64),
            Err(Error::Corruption)
        ));
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn blob_hostile_offsets() {
        assert_eq!(read_blob_record_from_data(&[], 0), Err(Error::Corruption));
        let data = [0u8; 1];
        assert_eq!(read_blob_record_from_data(&data, 0), Err(Error::Corruption));
        assert_eq!(read_blob_record_from_data(&data, 1), Err(Error::Corruption));
        assert_eq!(
            read_blob_record_from_data(&data, u64::MAX),
            Err(Error::Corruption)
        );
    }
}
