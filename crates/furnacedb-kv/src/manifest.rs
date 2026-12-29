//! Manifest/version encoding, decoding and persistence.
//!
//! 对应 Zig: `src/kv/manifest.zig`；对应 Go: `kv/manifest.go`。

use std::path::Path;

use crate::errors::{Error, Result};
use crate::filenames::{format_log, format_sst};
use crate::keys::{compare_user, decode_internal_parts, SequenceNum};
use crate::util::{
    append_uvarint, checked_slice, crc32c, decode_uvarint, get_u32_le, get_u64_le, join_path,
    mask_crc,
};

/// Number of LSM levels: L0 (overlapping) + L1..L6 (sorted runs).
pub const NUM_LEVELS: usize = 7;

const MANIFEST_MAGIC: u64 = 0x4d41_4e49_4645_5354; // "MANIFEST"

mod types;
pub use types::{overlaps_user, FileMeta, FormatMajorVersion};

/// One LSM version snapshot: visible table sets per level.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Version {
    pub levels: [Vec<FileMeta>; NUM_LEVELS],
}

impl Default for Version {
    fn default() -> Self {
        Version {
            levels: std::array::from_fn(|_| Vec::new()),
        }
    }
}

impl Version {
    /// Create an empty version.
    pub fn new() -> Self {
        Version::default()
    }

    /// Total number of tables across all levels.
    pub fn num_files(&self) -> usize {
        self.levels.iter().map(|v| v.len()).sum()
    }

    /// Sum of file sizes on `level`.
    pub fn level_size(&self, level: usize) -> u64 {
        self.levels
            .get(level)
            .map(|v| v.iter().map(|f| f.size).sum())
            .unwrap_or(0)
    }

    /// Add a file; L0 appends, L1+ keeps sorted by smallest user key.
    pub fn add_file(&mut self, level: usize, meta: FileMeta) -> Result<()> {
        if level >= NUM_LEVELS {
            return Err(Error::Corruption);
        }
        if level == 0 {
            self.levels[0].push(meta);
            return Ok(());
        }
        let sm_user = match decode_internal_parts(&meta.smallest_enc) {
            Ok((u, _, _)) => u.to_vec(),
            Err(_) => {
                self.levels[level].push(meta);
                return Ok(());
            }
        };
        let mut idx = 0usize;
        while idx < self.levels[level].len() {
            let cur = match decode_internal_parts(&self.levels[level][idx].smallest_enc) {
                Ok((u, _, _)) => u,
                Err(_) => break,
            };
            if compare_user(cur, &sm_user).is_lt() {
                idx += 1;
            } else {
                break;
            }
        }
        self.levels[level].insert(idx, meta);
        Ok(())
    }

    /// Remove a table by file number; returns `false` when absent.
    pub fn remove_file(&mut self, level: usize, file_num: u64) -> bool {
        let Some(files) = self.levels.get_mut(level) else {
            return false;
        };
        if let Some(pos) = files.iter().position(|f| f.file_num == file_num) {
            files.remove(pos);
            true
        } else {
            false
        }
    }

    /// Whether any file on `level` overlaps the given encoded span.
    pub fn overlaps_level(&self, level: usize, smallest_enc: &[u8], largest_enc: &[u8]) -> bool {
        let Some(files) = self.levels.get(level) else {
            return false;
        };
        files.iter().any(|f| f.overlaps(smallest_enc, largest_enc))
    }

    /// Encode a full version snapshot using the default format version.
    pub fn encode(&self, next_file: u64, last_seq: SequenceNum) -> Vec<u8> {
        self.encode_with_format(next_file, last_seq, FormatMajorVersion::FlushableIngest)
    }

    /// Encode a full version snapshot with an explicit format version.
    ///
    /// Layout: next_file u64LE, last_seq u64LE, fmt u64LE, "MANIFEST" u64LE,
    /// per-level u32 count + records `(file_num,size,sseq,lseq u64LE +
    /// uvarint len+bytes ×2)`, trailing masked CRC32C u32LE.
    pub fn encode_with_format(
        &self,
        next_file: u64,
        last_seq: SequenceNum,
        fmt_ver: FormatMajorVersion,
    ) -> Vec<u8> {
        let mut dst = Vec::new();
        self.encode_into(&mut dst, next_file, last_seq, fmt_ver);
        dst
    }

    /// Append an encoded snapshot to `dst` (CRC covers all of `dst`).
    pub fn encode_into(
        &self,
        dst: &mut Vec<u8>,
        next_file: u64,
        last_seq: SequenceNum,
        fmt_ver: FormatMajorVersion,
    ) {
        let start = dst.len();
        dst.extend_from_slice(&next_file.to_le_bytes());
        dst.extend_from_slice(&last_seq.to_le_bytes());
        dst.extend_from_slice(&fmt_ver.as_u64().to_le_bytes());
        dst.extend_from_slice(&MANIFEST_MAGIC.to_le_bytes());
        for level in 0..NUM_LEVELS {
            let files = &self.levels[level];
            dst.extend_from_slice(&(files.len() as u32).to_le_bytes());
            for f in files {
                dst.extend_from_slice(&f.file_num.to_le_bytes());
                dst.extend_from_slice(&f.size.to_le_bytes());
                dst.extend_from_slice(&f.smallest_seq.to_le_bytes());
                dst.extend_from_slice(&f.largest_seq.to_le_bytes());
                append_uvarint(dst, f.smallest_enc.len() as u64);
                dst.extend_from_slice(&f.smallest_enc);
                append_uvarint(dst, f.largest_enc.len() as u64);
                dst.extend_from_slice(&f.largest_enc);
            }
        }
        let c = mask_crc(crc32c(&dst[start..], 0));
        dst.extend_from_slice(&c.to_le_bytes());
    }

    /// Persist `MANIFEST` and `CURRENT` under `dirname` with temp+fsync+rename
    /// so a crash cannot leave a partially written manifest.
    pub fn persist(
        &self,
        dirname: impl AsRef<Path>,
        next_file: u64,
        last_seq: SequenceNum,
    ) -> Result<()> {
        let dir = dirname.as_ref();
        let buf = self.encode(next_file, last_seq);
        write_atomic_file(dir, "MANIFEST", &buf)?;
        write_atomic_file(dir, "CURRENT", b"MANIFEST\n")?;
        Ok(())
    }
}

fn write_atomic_file(dir: &Path, name: &str, data: &[u8]) -> Result<()> {
    use std::io::Write;
    use std::sync::atomic::{AtomicU64, Ordering};
    static NEXT_TMP: AtomicU64 = AtomicU64::new(1);
    let id = NEXT_TMP.fetch_add(1, Ordering::Relaxed);
    let tmp = dir.join(format!(".{name}.tmp-{}-{id}", std::process::id()));
    let res = (|| -> Result<()> {
        let mut f = std::fs::File::create(&tmp).map_err(|e| Error::from_io(&e))?;
        f.write_all(data).map_err(|e| Error::from_io(&e))?;
        f.sync_all().map_err(|e| Error::from_io(&e))?;
        drop(f);
        std::fs::rename(&tmp, dir.join(name)).map_err(|e| Error::from_io(&e))?;
        if let Ok(dirf) = std::fs::File::open(dir) {
            let _ = dirf.sync_all();
        }
        Ok(())
    })();
    if res.is_err() {
        let _ = std::fs::remove_file(&tmp);
    }
    res
}

/// Result of [`decode_version`]: version plus watermarks.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DecodedVersion {
    pub version: Version,
    pub next_file: u64,
    pub last_seq: SequenceNum,
    pub format: FormatMajorVersion,
}

/// Decode and CRC-check a version snapshot (accepts the old no-format layout).
pub fn decode_version(data: &[u8]) -> Result<DecodedVersion> {
    if data.len() < 8 + 8 + 8 + 4 {
        return Err(Error::Corruption);
    }
    let end = data.len() - 4;
    let want = get_u32_le(data, end).ok_or(Error::Corruption)?;
    if mask_crc(crc32c(&data[..end], 0)) != want {
        return Err(Error::Corruption);
    }
    let mut pos = 0usize;
    if pos + 8 > end {
        return Err(Error::Corruption);
    }
    let next_file = get_u64_le(data, pos).ok_or(Error::Corruption)?;
    pos += 8;
    if pos + 8 > end {
        return Err(Error::Corruption);
    }
    let last_seq = get_u64_le(data, pos).ok_or(Error::Corruption)?;
    pos += 8;
    let mut fmt_ver = FormatMajorVersion::FlushableIngest;
    if pos + 16 <= end {
        let maybe_magic = get_u64_le(data, pos).ok_or(Error::Corruption)?;
        if maybe_magic != MANIFEST_MAGIC {
            fmt_ver = FormatMajorVersion::from_u64(maybe_magic);
            pos += 8;
        }
    }
    if pos + 8 > end {
        return Err(Error::Corruption);
    }
    if get_u64_le(data, pos).ok_or(Error::Corruption)? != MANIFEST_MAGIC {
        return Err(Error::Corruption);
    }
    pos += 8;
    let mut v = Version::new();
    for level in 0..NUM_LEVELS {
        if pos + 4 > end {
            return Err(Error::Corruption);
        }
        let n = get_u32_le(data, pos).ok_or(Error::Corruption)?;
        pos += 4;
        for _ in 0..n {
            if pos + 32 > end {
                return Err(Error::Corruption);
            }
            let fn_ = get_u64_le(data, pos).ok_or(Error::Corruption)?;
            pos += 8;
            let sz = get_u64_le(data, pos).ok_or(Error::Corruption)?;
            pos += 8;
            let ss = get_u64_le(data, pos).ok_or(Error::Corruption)?;
            pos += 8;
            let ls = get_u64_le(data, pos).ok_or(Error::Corruption)?;
            pos += 8;
            let (sl, sl_len) = decode_uvarint(&data[pos..end]).map_err(|_| Error::Corruption)?;
            pos += sl_len;
            let small = checked_slice(&data[..end], pos, sl).map_err(|_| Error::Corruption)?;
            pos += small.len();
            let (ll, ll_len) = decode_uvarint(&data[pos..end]).map_err(|_| Error::Corruption)?;
            pos += ll_len;
            let large = checked_slice(&data[..end], pos, ll).map_err(|_| Error::Corruption)?;
            pos += large.len();
            v.levels[level].push(FileMeta::new(fn_, sz, small, large, ss, ls));
        }
    }
    if pos != end {
        return Err(Error::Corruption);
    }
    Ok(DecodedVersion {
        version: v,
        next_file,
        last_seq,
        format: fmt_ver,
    })
}

/// Read `CURRENT` + `MANIFEST`; returns `Ok(None)` only when neither exists.
/// A missing manifest while `CURRENT` exists, or a corrupt/mismatched
/// `CURRENT`, is [`Error::Corruption`].
pub fn load_version(dirname: impl AsRef<Path>) -> Result<Option<DecodedVersion>> {
    let dir = dirname.as_ref();
    let current_path = dir.join("CURRENT");
    let had_current = match std::fs::read(&current_path) {
        Ok(data) => {
            if data != b"MANIFEST\n" {
                return Err(Error::Corruption);
            }
            true
        }
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => false,
        Err(e) => return Err(Error::from_io(&e)),
    };
    let path = dir.join("MANIFEST");
    let data = match std::fs::read(&path) {
        Ok(d) => d,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
            if had_current {
                return Err(Error::Corruption);
            }
            return Ok(None);
        }
        Err(e) => return Err(Error::from_io(&e)),
    };
    decode_version(&data).map(Some)
}

/// Path of `<dirname>/<num>.sst`.
pub fn sst_path(dirname: impl AsRef<Path>, file_num: u64) -> String {
    let dir = dirname.as_ref().to_string_lossy();
    join_path(dir.as_ref(), &format_sst(file_num))
}

/// Path of `<dirname>/<num>.log`.
pub fn wal_path(dirname: impl AsRef<Path>, file_num: u64) -> String {
    let dir = dirname.as_ref().to_string_lossy();
    join_path(dir.as_ref(), &format_log(file_num))
}

#[cfg(test)]
mod tests;
