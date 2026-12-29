//! Manifest/version encoding, decoding and persistence.
//!
//! 对应 Zig: `src/kv/manifest.zig`；对应 Go: `kv/manifest.go`。

use std::cmp::Ordering;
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

/// Pebble-style format major version (monotonic subset).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Default)]
pub enum FormatMajorVersion {
    MostCompatible,
    Versioned,
    SetWithDelete,
    RangeKeys,
    ValueBlocks,
    #[default]
    FlushableIngest,
    VirtualSStables,
    ColumnarBlocks,
    /// Unknown version preserved from disk/options.
    Unknown(u64),
}

impl FormatMajorVersion {
    pub const MOST_COMPATIBLE: u64 = 1;
    pub const VERSIONED: u64 = 3;
    pub const SET_WITH_DELETE: u64 = 4;
    pub const RANGE_KEYS: u64 = 8;
    pub const VALUE_BLOCKS: u64 = 12;
    pub const FLUSHABLE_INGEST: u64 = 13;
    pub const VIRTUAL_SSTABLES: u64 = 16;
    pub const COLUMNAR_BLOCKS: u64 = 19;

    /// Readable name matching the Go implementation (CLI-compatible).
    pub fn name(self) -> &'static str {
        match self {
            FormatMajorVersion::MostCompatible => "FormatMostCompatible",
            FormatMajorVersion::Versioned => "FormatVersioned",
            FormatMajorVersion::SetWithDelete => "FormatSetWithDelete",
            FormatMajorVersion::RangeKeys => "FormatRangeKeys",
            FormatMajorVersion::ValueBlocks => "FormatSSTableValueBlocks",
            FormatMajorVersion::FlushableIngest => "FormatFlushableIngest",
            FormatMajorVersion::VirtualSStables => "FormatVirtualSSTables",
            FormatMajorVersion::ColumnarBlocks => "FormatColumnarBlocks",
            FormatMajorVersion::Unknown(_) => "Unknown",
        }
    }

    /// Numeric wire value.
    pub fn as_u64(self) -> u64 {
        match self {
            FormatMajorVersion::MostCompatible => Self::MOST_COMPATIBLE,
            FormatMajorVersion::Versioned => Self::VERSIONED,
            FormatMajorVersion::SetWithDelete => Self::SET_WITH_DELETE,
            FormatMajorVersion::RangeKeys => Self::RANGE_KEYS,
            FormatMajorVersion::ValueBlocks => Self::VALUE_BLOCKS,
            FormatMajorVersion::FlushableIngest => Self::FLUSHABLE_INGEST,
            FormatMajorVersion::VirtualSStables => Self::VIRTUAL_SSTABLES,
            FormatMajorVersion::ColumnarBlocks => Self::COLUMNAR_BLOCKS,
            FormatMajorVersion::Unknown(v) => v,
        }
    }

    /// Decode a numeric wire value, preserving unknown versions.
    pub fn from_u64(v: u64) -> Self {
        match v {
            Self::MOST_COMPATIBLE => FormatMajorVersion::MostCompatible,
            Self::VERSIONED => FormatMajorVersion::Versioned,
            Self::SET_WITH_DELETE => FormatMajorVersion::SetWithDelete,
            Self::RANGE_KEYS => FormatMajorVersion::RangeKeys,
            Self::VALUE_BLOCKS => FormatMajorVersion::ValueBlocks,
            Self::FLUSHABLE_INGEST => FormatMajorVersion::FlushableIngest,
            Self::VIRTUAL_SSTABLES => FormatMajorVersion::VirtualSStables,
            Self::COLUMNAR_BLOCKS => FormatMajorVersion::ColumnarBlocks,
            other => FormatMajorVersion::Unknown(other),
        }
    }
}

impl std::fmt::Display for FormatMajorVersion {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.name())
    }
}

impl PartialOrd for FormatMajorVersion {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for FormatMajorVersion {
    fn cmp(&self, other: &Self) -> Ordering {
        self.as_u64().cmp(&other.as_u64())
    }
}

/// Metadata for one SST table file.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct FileMeta {
    pub file_num: u64,
    pub size: u64,
    pub smallest_enc: Vec<u8>,
    pub largest_enc: Vec<u8>,
    pub smallest_seq: SequenceNum,
    pub largest_seq: SequenceNum,
}

impl FileMeta {
    /// Construct metadata copying the boundary keys.
    pub fn new(
        file_num: u64,
        size: u64,
        smallest_enc: &[u8],
        largest_enc: &[u8],
        smallest_seq: SequenceNum,
        largest_seq: SequenceNum,
    ) -> Self {
        FileMeta {
            file_num,
            size,
            smallest_enc: smallest_enc.to_vec(),
            largest_enc: largest_enc.to_vec(),
            smallest_seq,
            largest_seq,
        }
    }

    /// Whether this table's encoded span overlaps `[smallest_enc, largest_enc]`
    /// by user-key ordering.
    pub fn overlaps(&self, smallest_enc: &[u8], largest_enc: &[u8]) -> bool {
        overlaps_user(
            &self.smallest_enc,
            &self.largest_enc,
            smallest_enc,
            largest_enc,
        )
    }
}

/// Whether two encoded spans overlap by user key; fails open on decode errors.
pub fn overlaps_user(a_small: &[u8], a_large: &[u8], b_small: &[u8], b_large: &[u8]) -> bool {
    let Ok((as_user, _, _)) = decode_internal_parts(a_small) else {
        return true;
    };
    let Ok((al_user, _, _)) = decode_internal_parts(a_large) else {
        return true;
    };
    let Ok((bs_user, _, _)) = decode_internal_parts(b_small) else {
        return true;
    };
    let Ok((bl_user, _, _)) = decode_internal_parts(b_large) else {
        return true;
    };
    if compare_user(al_user, bs_user).is_lt() {
        return false;
    }
    if compare_user(bl_user, as_user).is_lt() {
        return false;
    }
    true
}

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
mod tests {
    use super::*;
    use crate::keys::{encode_key, Kind};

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
    fn manifest_encode_decode_and_persist() {
        let mut v = Version::new();
        let k1 = encode_key(b"a", 5, Kind::SET);
        let k2 = encode_key(b"z", 9, Kind::SET);
        v.add_file(0, FileMeta::new(7, 1234, &k1, &k2, 5, 9))
            .unwrap();
        let buf = v.encode(42, 99);
        let d = decode_version(&buf).unwrap();
        assert_eq!(d.next_file, 42);
        assert_eq!(d.last_seq, 99);
        assert_eq!(d.version.num_files(), 1);
        assert_eq!(d.version.levels[0][0].file_num, 7);
        assert_eq!(d.format, FormatMajorVersion::FlushableIngest);

        // L1+ sorted insert & remove
        let mut v1 = Version::new();
        let k3 = encode_key(b"m", 1, Kind::SET);
        v1.add_file(1, FileMeta::new(2, 10, &k3, &k3, 1, 1))
            .unwrap();
        v1.add_file(1, FileMeta::new(1, 10, &k1, &k1, 1, 1))
            .unwrap();
        v1.add_file(1, FileMeta::new(3, 10, &k2, &k2, 1, 1))
            .unwrap();
        assert_eq!(v1.levels[1][0].file_num, 1);
        assert_eq!(v1.levels[1][1].file_num, 2);
        assert_eq!(v1.levels[1][2].file_num, 3);
        assert!(v1.remove_file(1, 2));
        assert_eq!(v1.levels[1].len(), 2);
        assert!(!v1.remove_file(1, 2));

        let dir = test_dir("manifest");
        v.persist(&dir, 10, 20).unwrap();
        let loaded = load_version(&dir).unwrap().unwrap();
        assert_eq!(loaded.next_file, 10);
        assert_eq!(loaded.last_seq, 20);
        assert_eq!(loaded.version, v);
        assert_eq!(
            std::fs::read_to_string(dir.join("CURRENT")).unwrap(),
            "MANIFEST\n"
        );
        // corrupt CRC rejected
        let mut bad = buf.clone();
        let last = bad.len() - 1;
        bad[last] ^= 0xff;
        assert!(decode_version(&bad).is_err());
        // missing manifest => Ok(None)
        let missing = dir.join("missing");
        assert!(load_version(&missing).unwrap().is_none());
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn zig_vector_manifest() {
        let path = format!(
            "{}/../../testdata/zigvec/manifest.bin",
            env!("CARGO_MANIFEST_DIR")
        );
        let want = std::fs::read(&path).unwrap();
        let mut v = Version::new();
        v.add_file(
            0,
            FileMeta::new(
                7,
                1234,
                &encode_key(b"a", 5, Kind::SET),
                &encode_key(b"z", 9, Kind::SET),
                5,
                9,
            ),
        )
        .unwrap();
        let got = v.encode_with_format(42, 99, FormatMajorVersion::FlushableIngest);
        assert_eq!(got, want, "manifest mismatch");
        let d = decode_version(&want).unwrap();
        assert_eq!(d.next_file, 42);
        assert_eq!(d.last_seq, 99);
        assert_eq!(d.version.levels[0][0].file_num, 7);
    }

    #[test]
    fn manifest_hostile_inputs() {
        assert!(decode_version(&[]).is_err());
        assert!(decode_version(&[0u8; 28]).is_err());
        let mut v = Version::new();
        let k = encode_key(b"a", 1, Kind::SET);
        v.add_file(0, FileMeta::new(1, 1, &k, &k, 1, 1)).unwrap();
        let buf = v.encode(2, 3);
        for cut in 0..buf.len() {
            assert!(decode_version(&buf[..cut]).is_err(), "cut={cut}");
        }
        // Trailing bytes after CRC/record rejected.
        let mut extra = buf.clone();
        extra.extend_from_slice(b"x");
        assert!(decode_version(&extra).is_err());
        // encode_into CRC covers only the appended snapshot.
        let mut prefixed = b"prefix".to_vec();
        v.encode_into(&mut prefixed, 2, 3, FormatMajorVersion::FlushableIngest);
        assert_eq!(decode_version(&prefixed[6..]).unwrap().next_file, 2);
        // CURRENT points to MANIFEST; missing manifest with CURRENT is corrupt.
        let dir = test_dir("manifest-current");
        std::fs::write(dir.join("CURRENT"), b"MANIFEST\n").unwrap();
        assert_eq!(load_version(&dir), Err(Error::Corruption));
        std::fs::write(dir.join("CURRENT"), b"OTHER\n").unwrap();
        assert_eq!(load_version(&dir), Err(Error::Corruption));
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn format_version_names_and_numbers() {
        assert_eq!(FormatMajorVersion::MostCompatible.as_u64(), 1);
        assert_eq!(FormatMajorVersion::Versioned.as_u64(), 3);
        assert_eq!(FormatMajorVersion::SetWithDelete.as_u64(), 4);
        assert_eq!(FormatMajorVersion::RangeKeys.as_u64(), 8);
        assert_eq!(FormatMajorVersion::ValueBlocks.as_u64(), 12);
        assert_eq!(FormatMajorVersion::FlushableIngest.as_u64(), 13);
        assert_eq!(FormatMajorVersion::VirtualSStables.as_u64(), 16);
        assert_eq!(FormatMajorVersion::ColumnarBlocks.as_u64(), 19);
        assert_eq!(
            FormatMajorVersion::ValueBlocks.name(),
            "FormatSSTableValueBlocks"
        );
        assert_eq!(
            FormatMajorVersion::from_u64(13),
            FormatMajorVersion::FlushableIngest
        );
        assert_eq!(
            FormatMajorVersion::from_u64(999),
            FormatMajorVersion::Unknown(999)
        );
        assert_eq!(FormatMajorVersion::Unknown(999).name(), "Unknown");
        assert_eq!(FormatMajorVersion::Unknown(999).as_u64(), 999);
    }

    #[test]
    fn overlaps_semantics() {
        let a0 = encode_key(b"a", 1, Kind::SET);
        let a5 = encode_key(b"c", 1, Kind::SET);
        let b0 = encode_key(b"b", 1, Kind::SET);
        let b5 = encode_key(b"d", 1, Kind::SET);
        assert!(overlaps_user(&a0, &a5, &b0, &b5));
        let c0 = encode_key(b"x", 1, Kind::SET);
        let c5 = encode_key(b"z", 1, Kind::SET);
        assert!(!overlaps_user(&a0, &a5, &c0, &c5));
        assert!(overlaps_user(b"bad", &a5, &b0, &b5));
    }
}
