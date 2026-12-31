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
use crate::sst_stats::{
    decode_sst_stats, encode_sst_stats, SstFileStats, SstTableSummary, SST_STATS_MAX_BYTES,
};

use super::helpers::{io_error, sst_stats_path};

impl super::DbInner {
    pub(super) fn property_factories_snapshot(
        &self,
    ) -> std::sync::Arc<[std::sync::Arc<dyn crate::blockprop::BlockPropertyFactory>]> {
        self.property_factories.clone().into()
    }
}

static NEXT_TMP: AtomicU64 = AtomicU64::new(1);

/// Atomically writes `<file_num>.sst.stats` (temp + fsync + rename).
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

/// Best-effort convenience used by flush/compaction publication paths.
pub(super) fn write_summary(
    dir: &str,
    file_num: u64,
    sst_size: u64,
    summary: &SstTableSummary,
) -> Result<()> {
    let stats = SstFileStats {
        file_num,
        sst_size,
        summary: summary.clone(),
    };
    write_sst_stats(dir, &stats)
}

/// Loads and validates a sidecar against `FileMeta`; returns `None` on any
/// missing/corrupt/version/identity mismatch (fail-open).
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
                block_properties: Vec::new(),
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

    fn open_db_with(dir: &std::path::Path, mut opts: crate::Options) -> crate::DB {
        opts.persist_sst_metadata = true;
        crate::DB::open(dir, opts).unwrap()
    }

    fn sidecar_paths(dir: &std::path::Path) -> Vec<std::path::PathBuf> {
        let mut out = Vec::new();
        if let Ok(entries) = fs::read_dir(dir) {
            for e in entries.flatten() {
                let p = e.path();
                if p.extension().and_then(|s| s.to_str()) == Some("stats") {
                    out.push(p);
                }
            }
        }
        out.sort();
        out
    }

    fn live_sst_nums(db: &crate::DB) -> Vec<u64> {
        let mut v: Vec<u64> = db
            .sstables()
            .unwrap()
            .into_iter()
            .map(|i| i.file_num)
            .collect();
        v.sort();
        v
    }

    #[test]
    fn flush_sidecar_serves_sstables_without_opening_corrupt_sst() {
        let dir = temp_dir("fastpath");
        let db = open_db_with(&dir, crate::Options::for_tests());
        db.set(b"a", b"1").unwrap();
        db.set(b"b", b"2").unwrap();
        db.flush().unwrap();
        let infos = db.sstables().unwrap();
        assert_eq!(infos.len(), 1);
        let num = infos[0].file_num;
        let side = dir.join(format!("{num}.sst.stats"));
        assert!(side.exists(), "sidecar should be written on flush");
        let stats = decode_sst_stats(&fs::read(&side).unwrap()).unwrap();
        assert_eq!(stats.summary.num_entries, 2);
        assert_eq!(
            stats.summary.smallest_user.as_deref(),
            Some(b"a".as_slice())
        );
        assert_eq!(stats.summary.largest_user.as_deref(), Some(b"b".as_slice()));
        assert_eq!(db.table_stats().num_entries, 2);

        // Corrupt the canonical SST: metadata reads must still come from the
        // sidecar without opening/decoding data blocks.
        fs::write(dir.join(format!("{num}.sst")), b"corrupted").unwrap();
        let infos2 = db.sstables().unwrap();
        assert_eq!(infos2.len(), 1);
        assert_eq!(infos2[0].file_num, num);
        assert_eq!(infos2[0].num_entries, 2);
        assert_eq!(db.table_stats().num_entries, 2);

        // A property filter rejecting the file must skip it before opening.
        let reject = crate::blockprop::Filter::new("reject", |p| p.num_entries > 1_000_000);
        let mut it = db
            .new_iter_with_property_filter(crate::IterOptions::default(), &reject)
            .unwrap();
        it.seek_to_first().unwrap();
        assert!(!it.valid());
        assert!(it.err().is_none());
        let _ = db.close();
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn missing_or_corrupt_sidecar_falls_back_and_off_option_writes_none() {
        let dir = temp_dir("fallback");
        let db = open_db_with(&dir, crate::Options::for_tests());
        db.set(b"k", b"v").unwrap();
        db.flush().unwrap();
        let num = db.sstables().unwrap()[0].file_num;
        let side = dir.join(format!("{num}.sst.stats"));
        fs::remove_file(&side).unwrap();
        // Missing sidecar: old reader stats fallback still works.
        let infos = db.sstables().unwrap();
        assert_eq!(infos[0].num_entries, 1);

        // Corrupt sidecar: fallback works too.
        fs::write(&side, b"garbage").unwrap();
        let infos = db.sstables().unwrap();
        assert_eq!(infos[0].num_entries, 1);
        let _ = db.close();
        let _ = fs::remove_dir_all(&dir);

        // persist_sst_metadata=false must not create sidecars.
        let dir2 = temp_dir("off");
        let mut opts = crate::Options::for_tests();
        opts.persist_sst_metadata = false;
        let db = crate::DB::open(&dir2, opts).unwrap();
        db.set(b"k", b"v").unwrap();
        db.flush().unwrap();
        assert!(sidecar_paths(&dir2).is_empty());
        assert_eq!(db.sstables().unwrap()[0].num_entries, 1);
        let _ = db.close();
        let _ = fs::remove_dir_all(&dir2);
    }

    #[test]
    fn compaction_checkpoint_excise_manage_sidecar_lifecycle() {
        let dir = temp_dir("lifecycle");
        let db = open_db_with(&dir, crate::Options::for_tests());
        for round in 0..3 {
            let k = format!("k{round}");
            db.set(k.as_bytes(), b"value").unwrap();
            db.flush().unwrap();
        }
        let before = sidecar_paths(&dir);
        assert!(!before.is_empty());
        db.compact(None, None).unwrap();
        let live = live_sst_nums(&db);
        let sides = sidecar_paths(&dir);
        assert_eq!(
            sides.len(),
            live.len(),
            "old sidecars must be removed during compaction: before={before:?} live={live:?} sides={sides:?}"
        );
        for n in &live {
            let p = dir.join(format!("{n}.sst.stats"));
            assert!(p.exists(), "missing sidecar for live SST {n}");
            let data = fs::read(&p).unwrap();
            let stats = decode_sst_stats(&data).unwrap();
            assert_eq!(stats.file_num, *n);
        }

        // Checkpoint copies sidecars so the destination stays metadata-fast.
        let cp = temp_dir("checkpoint-dst");
        db.checkpoint(&cp).unwrap();
        let cp_sides = sidecar_paths(&cp);
        assert_eq!(cp_sides.len(), live.len());
        let mut opts = crate::Options::for_tests();
        opts.persist_sst_metadata = true;
        let db2 = crate::DB::open(&cp, opts).unwrap();
        assert!(db2.sstables().unwrap().len() == live.len());
        assert_eq!(db2.get(b"k0").unwrap(), b"value");
        let _ = db2.close();

        // Excise a full span covering all data; removed SST sidecars vanish.
        db.excise(crate::ExciseSpan {
            start: b"a".to_vec(),
            end: b"z".to_vec(),
        })
        .unwrap();
        assert!(
            sidecar_paths(&dir).is_empty(),
            "excise left orphan sidecars: {:?}",
            sidecar_paths(&dir)
        );
        let _ = db.close();
        let _ = fs::remove_dir_all(&dir);
        let _ = fs::remove_dir_all(&cp);
    }

    struct FirstKeyCollector {
        first: Option<Vec<u8>>,
    }
    impl crate::blockprop::BlockPropertyCollectorInstance for FirstKeyCollector {
        fn observe(&mut self, user_key: &[u8], _kind: crate::keys::Kind, _value: &[u8]) {
            if self.first.is_none() {
                self.first = Some(user_key.to_vec());
            }
        }
        fn finish_block(&mut self) -> Vec<u8> {
            self.first.take().unwrap_or_default()
        }
        fn reset(&mut self) {
            self.first = None;
        }
    }
    struct FirstKeyFactory;
    impl crate::blockprop::BlockPropertyFactory for FirstKeyFactory {
        fn name(&self) -> &'static str {
            "test.first_key"
        }
        fn new_collector(&self) -> Box<dyn crate::blockprop::BlockPropertyCollectorInstance> {
            Box::new(FirstKeyCollector { first: None })
        }
    }

    #[test]
    fn block_properties_roundtrip_and_block_filter_skips_bidirectionally() {
        let dir = temp_dir("blockprops");
        let mut opts = crate::Options::for_tests();
        opts.block_size = 1; // force one entry per data block
        opts.persist_sst_metadata = true;
        let db = crate::DB::open(&dir, opts).unwrap();
        db.register_block_property_factory(std::sync::Arc::new(FirstKeyFactory))
            .unwrap();
        db.set(b"a", b"1").unwrap();
        db.set(b"b", b"2").unwrap();
        db.set(b"c", b"3").unwrap();
        db.flush().unwrap();
        let infos = db.sstables().unwrap();
        assert_eq!(infos.len(), 1);
        let side = dir.join(format!("{}.sst.stats", infos[0].file_num));
        let stats = decode_sst_stats(&fs::read(&side).unwrap()).unwrap();
        assert_eq!(stats.summary.block_properties.len(), 3);
        let firsts: Vec<Vec<u8>> = stats
            .summary
            .block_properties
            .iter()
            .map(|props| props[0].data.clone())
            .collect();
        assert_eq!(firsts, vec![b"a".to_vec(), b"b".to_vec(), b"c".to_vec()]);

        let filter: crate::blockprop::BlockFilterFn = std::sync::Arc::new(|props| {
            props
                .iter()
                .find(|p| p.name == "test.first_key")
                .map(|p| p.data != b"b")
                .unwrap_or(true)
        });
        let mut it = db
            .new_iter(crate::IterOptions {
                block_filter: Some(filter.clone()),
                ..Default::default()
            })
            .unwrap();
        let mut forward = Vec::new();
        it.seek_to_first().unwrap();
        while it.valid() {
            forward.push(it.key().to_vec());
            it.next().unwrap();
        }
        assert_eq!(forward, vec![b"a".to_vec(), b"c".to_vec()]);
        let mut reverse = Vec::new();
        it.seek_to_last().unwrap();
        while it.valid() {
            reverse.push(it.key().to_vec());
            it.prev().unwrap();
        }
        assert_eq!(reverse, vec![b"c".to_vec(), b"a".to_vec()]);
        it.seek_ge(b"b").unwrap();
        assert_eq!(it.key(), b"c");
        it.seek_lt(b"c").unwrap();
        assert_eq!(it.key(), b"a");
        drop(it);

        // Missing sidecar => no properties => filter must fail open and keep all.
        fs::remove_file(&side).unwrap();
        let mut it2 = db
            .new_iter(crate::IterOptions {
                block_filter: Some(filter),
                ..Default::default()
            })
            .unwrap();
        let mut all = Vec::new();
        it2.seek_to_first().unwrap();
        while it2.valid() {
            all.push(it2.key().to_vec());
            it2.next().unwrap();
        }
        assert_eq!(all, vec![b"a".to_vec(), b"b".to_vec(), b"c".to_vec()]);
        let _ = db.close();
        let _ = fs::remove_dir_all(&dir);
    }
}
