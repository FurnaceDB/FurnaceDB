//! Sidecar metadata writer/loader for SSTables.
//!
//! Runtime loading is deliberately fail-open: any missing/corrupt/mismatched
//! sidecar returns `None` so callers fall back to normal scans.

use std::fs;
use std::io::Write;
use std::sync::atomic::{AtomicU64, Ordering};

use crate::errors::Result;
use crate::keys::decode_internal_parts;
use crate::manifest::FileMeta;
use crate::sst_stats::{decode_sst_stats, encode_sst_stats, SstFileStats, SST_STATS_MAX_BYTES};

use super::helpers::{io_error, sst_stats_path};

static NEXT_TMP: AtomicU64 = AtomicU64::new(1);

/// Atomically writes `<file_num>.sst.stats` (temp + fsync + rename).
#[allow(dead_code)]
pub(super) fn write_sst_stats(dir: &str, stats: &SstFileStats) -> Result<()> {
    let data = encode_sst_stats(stats)?;
    let path = sst_stats_path(dir, stats.file_num);
    let id = NEXT_TMP.fetch_add(1, Ordering::Relaxed);
    let tmp = format!("{}.tmp-{}-{}", path, std::process::id(), id);
    let res = (|| -> Result<()> {
        let mut f = fs::File::create(&tmp).map_err(|e| io_error(&e))?;
        f.write_all(&data).map_err(|e| io_error(&e))?;
        f.sync_all().map_err(|e| io_error(&e))?;
        drop(f);
        fs::rename(&tmp, &path).map_err(|e| io_error(&e))?;
        if let Some(parent) = std::path::Path::new(&path).parent() {
            if let Ok(df) = fs::File::open(parent) {
                let _ = df.sync_all();
            }
        }
        Ok(())
    })();
    if res.is_err() {
        let _ = fs::remove_file(&tmp);
    }
    res
}

/// Loads and validates a sidecar against `FileMeta`; returns `None` on any
/// missing/corrupt/version/identity mismatch (fail-open).
#[allow(dead_code)]
pub(super) fn load_sst_stats(dir: &str, fm: &FileMeta) -> Option<SstFileStats> {
    let path = sst_stats_path(dir, fm.file_num);
    let meta = fs::metadata(&path).ok()?;
    if meta.len() > SST_STATS_MAX_BYTES as u64 {
        return None;
    }
    let data = fs::read(&path).ok()?;
    let stats = decode_sst_stats(&data).ok()?;
    if stats.file_num != fm.file_num || stats.sst_size != fm.size {
        return None;
    }
    // Cross-check against manifest boundaries so a stale/swapped sidecar with
    // matching file_num/size cannot filter the wrong table.
    let (sm, _, _) = decode_internal_parts(&fm.smallest_enc).ok()?;
    let (lg, _, _) = decode_internal_parts(&fm.largest_enc).ok()?;
    if stats.summary.smallest_user.as_deref() != Some(sm)
        || stats.summary.largest_user.as_deref() != Some(lg)
    {
        return None;
    }
    Some(stats)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::keys::{encode_internal_key, Kind, MAX_SEQUENCE_NUM};
    use crate::sst_stats::SstTableSummary;

    fn temp_dir(tag: &str) -> std::path::PathBuf {
        let n = NEXT_TMP.fetch_add(1, Ordering::Relaxed);
        let p = std::env::temp_dir().join(format!(
            "furnacedb-sst-stats-{}-{}-{}",
            tag,
            std::process::id(),
            n
        ));
        let _ = fs::remove_dir_all(&p);
        fs::create_dir_all(&p).unwrap();
        p
    }

    fn fm_for(file_num: u64, size: u64, lo: &[u8], hi: &[u8]) -> FileMeta {
        let mut s = Vec::new();
        encode_internal_key(&mut s, lo, 1, Kind::SET);
        let mut l = Vec::new();
        encode_internal_key(&mut l, hi, 2, Kind::SET);
        let _ = MAX_SEQUENCE_NUM;
        FileMeta::new(file_num, size, &s, &l, 1, 2)
    }

    #[test]
    fn write_load_roundtrip_and_fail_closed_identity() {
        let dir = temp_dir("rt");
        let ds = dir.to_string_lossy().into_owned();
        let fm = fm_for(7, 123, b"a", b"z");
        let stats = SstFileStats {
            file_num: 7,
            sst_size: 123,
            summary: SstTableSummary {
                num_entries: 2,
                data_bytes: 20,
                num_blocks: 1,
                smallest_user: Some(b"a".to_vec()),
                largest_user: Some(b"z".to_vec()),
                block_entries: vec![2],
                block_data_bytes: vec![20],
            },
        };
        write_sst_stats(&ds, &stats).unwrap();
        assert_eq!(load_sst_stats(&ds, &fm), Some(stats.clone()));

        // Wrong size manifest refuses the sidecar.
        let bad = fm_for(7, 124, b"a", b"z");
        assert!(load_sst_stats(&ds, &bad).is_none());
        // Wrong keys refuses the sidecar.
        let bad_keys = fm_for(7, 123, b"a", b"y");
        assert!(load_sst_stats(&ds, &bad_keys).is_none());
        // Corrupt file refuses the sidecar.
        let path = sst_stats_path(&ds, 7);
        let mut data = fs::read(&path).unwrap();
        data[12] ^= 1;
        fs::write(&path, &data).unwrap();
        assert!(load_sst_stats(&ds, &fm).is_none());
        let _ = fs::remove_dir_all(&dir);
    }
}
