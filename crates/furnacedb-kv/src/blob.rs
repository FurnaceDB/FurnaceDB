//! Blob handle encoding and blob record storage for large-value separation.
//!
//! 对应 Zig: `src/kv/blob.zig`；对应 Go: `kv/blob.go`。

use std::fs::File;
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::Path;
use std::sync::Mutex;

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

/// Strictly classify a stored value as inline or blob handle.
///
/// Values that do not start with [`BLOB_MAGIC`] are inline. A value that
/// starts with the magic but has a truncated/extended length or bad CRC is a
/// corrupted handle and returns [`Error::Corruption`] instead of being
/// mistaken for user bytes.
pub fn decode_blob_handle_strict(value: &[u8]) -> Result<Option<BlobHandle>> {
    if value.len() != BLOB_HANDLE_LEN {
        if value.starts_with(BLOB_MAGIC) {
            return Err(Error::Corruption);
        }
        return Ok(None);
    }
    if !value.starts_with(BLOB_MAGIC) {
        return Ok(None);
    }
    let want = get_u32_le(value, 40).ok_or(Error::Corruption)?;
    if mask_crc(crc32c(&value[0..40], 0)) != want {
        return Err(Error::Corruption);
    }
    Ok(Some(BlobHandle {
        file_num: get_u64_le(value, 16).ok_or(Error::Corruption)?,
        offset: get_u64_le(value, 24).ok_or(Error::Corruption)?,
        len: get_u64_le(value, 32).ok_or(Error::Corruption)?,
    }))
}

/// Parse and CRC-check a blob handle; returns `None` for inline values or
/// corrupted handles. Internal read paths use [`decode_blob_handle_strict`]
/// so corrupt handles fail closed.
pub fn decode_blob_handle(value: &[u8]) -> Option<BlobHandle> {
    decode_blob_handle_strict(value).ok().flatten()
}

static BLOB_APPEND_LOCK: Mutex<()> = Mutex::new(());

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
    let _guard = BLOB_APPEND_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    let mut f = std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(&path)
        .map_err(|e| Error::from_io(&e))?;
    let off = f.metadata().map_err(|e| Error::from_io(&e))?.len();
    f.write_all(&rec).map_err(|e| Error::from_io(&e))?;
    f.sync_all().map_err(|e| Error::from_io(&e))?;
    Ok(off)
}

fn read_exact_stream(f: &mut File, pos: &mut u64, len: usize, file_len: u64) -> Result<Vec<u8>> {
    let end = pos.checked_add(len as u64).ok_or(Error::Corruption)?;
    if end > file_len {
        return Err(Error::Corruption);
    }
    let mut buf = vec![0u8; len];
    f.read_exact(&mut buf).map_err(|e| {
        if e.kind() == std::io::ErrorKind::UnexpectedEof {
            Error::Corruption
        } else {
            Error::from_io(&e)
        }
    })?;
    *pos = end;
    Ok(buf)
}

fn read_uvarint_stream(
    f: &mut File,
    pos: &mut u64,
    file_len: u64,
    raw: &mut Vec<u8>,
) -> Result<u64> {
    let mut value = 0u64;
    let mut shift = 0u32;
    loop {
        let byte = read_exact_stream(f, pos, 1, file_len)?[0];
        raw.push(byte);
        if shift >= 64 {
            return Err(Error::Corruption);
        }
        value |= u64::from(byte & 0x7f) << shift;
        if byte < 0x80 {
            return Ok(value);
        }
        shift += 7;
        if shift > 63 {
            return Err(Error::Corruption);
        }
    }
}

/// Read, CRC-check and decompress one record from a blob file using bounded
/// positional field reads (does not materialize the whole file).
pub fn read_blob_record(
    dirname: impl AsRef<Path>,
    file_num: u64,
    offset: u64,
) -> Result<BlobRecord> {
    let path = blob_path(dirname, file_num);
    let mut f = File::open(&path).map_err(|e| Error::from_io(&e))?;
    let file_len = f.metadata().map_err(|e| Error::from_io(&e))?.len();
    if offset >= file_len {
        return Err(Error::Corruption);
    }
    f.seek(SeekFrom::Start(offset))
        .map_err(|e| Error::from_io(&e))?;
    let mut pos = offset;
    let mut raw = Vec::new();
    let key_len = read_uvarint_stream(&mut f, &mut pos, file_len, &mut raw)?;
    let key_len = usize::try_from(key_len).map_err(|_| Error::Corruption)?;
    let key = read_exact_stream(&mut f, &mut pos, key_len, file_len)?;
    raw.extend_from_slice(&key);
    let seq_bytes = read_exact_stream(&mut f, &mut pos, 8, file_len)?;
    raw.extend_from_slice(&seq_bytes);
    let mut seq_arr = [0u8; 8];
    seq_arr.copy_from_slice(&seq_bytes);
    let seq = u64::from_le_bytes(seq_arr);
    let codec = read_exact_stream(&mut f, &mut pos, 1, file_len)?[0];
    raw.push(codec);
    let stored_len = read_uvarint_stream(&mut f, &mut pos, file_len, &mut raw)?;
    let stored_len = usize::try_from(stored_len).map_err(|_| Error::Corruption)?;
    let stored = read_exact_stream(&mut f, &mut pos, stored_len, file_len)?;
    raw.extend_from_slice(&stored);
    let crc_bytes = read_exact_stream(&mut f, &mut pos, 4, file_len)?;
    let mut crc_arr = [0u8; 4];
    crc_arr.copy_from_slice(&crc_bytes);
    let want = u32::from_le_bytes(crc_arr);
    if mask_crc(crc32c(&raw, 0)) != want {
        return Err(Error::Corruption);
    }
    if codec > 3 {
        return Err(Error::Corruption);
    }
    let comp = Compression::from_u8(codec);
    let value = decompress(comp, &stored)?;
    Ok(BlobRecord { key, seq, value })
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
mod tests;
