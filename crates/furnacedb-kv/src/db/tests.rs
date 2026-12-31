use super::*;
use crate::backend::MemtableBackend;
use crate::blob::BlobHandle;
use crate::blockprop::PrefixFilter;
use crate::compression::Compression;
use crate::events::{CompactionInfo, FlushInfo, WalInfo};
use crate::iterator::{DbIterator, IterOptions};
use crate::keys::{compare_user, Kind};
use crate::options::CompactionStyle;
use crate::options::{ExciseSpan, WriteOptions};
use crate::sstable::TableBuilder;
use std::cmp::Ordering;
use std::fs;
use std::io::Write as _;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering as AtomicOrdering};
use std::sync::{Arc, Mutex};

static TEMP_COUNTER: AtomicU64 = AtomicU64::new(0);

struct TempDir {
    path: PathBuf,
}

impl TempDir {
    fn new(tag: &str) -> TempDir {
        let pid = std::process::id();
        let n = TEMP_COUNTER.fetch_add(1, AtomicOrdering::SeqCst);
        let path = std::env::temp_dir().join(format!("furnacedb-rs-{}-{}-{}", tag, pid, n));
        let _ = fs::remove_dir_all(&path);
        fs::create_dir_all(&path).unwrap();
        TempDir { path }
    }

    fn path(&self) -> &Path {
        &self.path
    }

    fn child(&self, name: &str) -> PathBuf {
        self.path.join(name)
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.path);
    }
}

fn open_in(dir: &TempDir, opts: Options) -> DB {
    DB::open(dir.path(), opts).unwrap()
}

fn get_str(db: &DB, key: &str) -> (String, bool) {
    match db.get(key.as_bytes()) {
        Ok(v) => (String::from_utf8_lossy(&v).into_owned(), true),
        Err(Error::NotFound) => (String::new(), false),
        Err(e) => panic!("get({}): {:?}", key, e),
    }
}

fn enc_key(user: &[u8], seq: SequenceNum, kind: Kind) -> Vec<u8> {
    let mut out = user.to_vec();
    let trailer = (seq << 8) | (kind.to_u8() as u64);
    out.extend_from_slice(&trailer.to_le_bytes());
    out
}

fn collect_iter_fwd(it: &mut DbIterator) -> Vec<String> {
    let mut out = Vec::new();
    it.seek_to_first().unwrap();
    while it.valid() {
        out.push(format!(
            "{}={}",
            String::from_utf8_lossy(it.key()),
            String::from_utf8_lossy(it.value())
        ));
        it.next().unwrap();
    }
    if let Some(e) = it.err() {
        panic!("iterator err: {:?}", e);
    }
    out
}

type IterKv = (Vec<u8>, Vec<u8>);

fn iter_expected(
    db: &DB,
    snapshot: SequenceNum,
    candidates: &[&str],
    lower: Option<&str>,
    upper: Option<&str>,
    prefix: Option<&str>,
) -> Vec<IterKv> {
    let mut out = Vec::new();
    for &k in candidates {
        let kb = k.as_bytes();
        if lower.is_some_and(|lo| compare_user(kb, lo.as_bytes()) == Ordering::Less) {
            continue;
        }
        if upper.is_some_and(|hi| compare_user(kb, hi.as_bytes()) != Ordering::Less) {
            continue;
        }
        if prefix.is_some_and(|pfx| !kb.starts_with(pfx.as_bytes())) {
            continue;
        }
        match db.get_at(kb, snapshot) {
            Ok(v) => out.push((kb.to_vec(), v)),
            Err(Error::NotFound) => {}
            Err(e) => panic!("get_at({k}): {e}"),
        }
    }
    out.sort_by(|a, b| compare_user(&a.0, &b.0));
    out
}

fn iter_collect_forward(it: &mut DbIterator) -> Vec<IterKv> {
    let mut out = Vec::new();
    it.seek_to_first().unwrap();
    while it.valid() {
        out.push((it.key().to_vec(), it.value().to_vec()));
        it.next().unwrap();
    }
    assert!(it.err().is_none(), "iterator err: {:?}", it.err());
    out
}

fn iter_collect_backward(it: &mut DbIterator) -> Vec<IterKv> {
    let mut out = Vec::new();
    it.seek_to_last().unwrap();
    while it.valid() {
        out.push((it.key().to_vec(), it.value().to_vec()));
        it.prev().unwrap();
    }
    assert!(it.err().is_none(), "iterator err: {:?}", it.err());
    out.reverse();
    out
}

fn copy_tree(src: &Path, dst: &Path) {
    fs::create_dir_all(dst).unwrap();
    for ent in fs::read_dir(src).unwrap() {
        let ent = ent.unwrap();
        let p = ent.path();
        let d = dst.join(ent.file_name());
        if p.is_dir() {
            copy_tree(&p, &d);
        } else {
            fs::copy(&p, &d).unwrap();
        }
    }
}

fn sst_files(dir: &Path) -> Vec<PathBuf> {
    let mut out = Vec::new();
    if let Ok(ents) = fs::read_dir(dir) {
        for e in ents.flatten() {
            let p = e.path();
            if p.extension().and_then(|s| s.to_str()) == Some("sst") {
                out.push(p);
            }
        }
    }
    out.sort();
    out
}

fn find_single_sst(dir: &Path) -> (u64, PathBuf) {
    let files = sst_files(dir);
    assert_eq!(files.len(), 1, "expected one sst, got {:?}", files);
    let p = files.into_iter().next().unwrap();
    let num = p
        .file_stem()
        .and_then(|s| s.to_str())
        .and_then(|s| s.parse::<u64>().ok())
        .unwrap();
    (num, p)
}

fn corrupt_last_data_block(path: &Path) {
    let mut data = fs::read(path).unwrap();
    let n = data.len();
    assert!(n >= 40, "sst too short");
    let foff = u64::from_le_bytes(data[n - 40 + 16..n - 40 + 24].try_into().unwrap()) as usize;
    let at = if foff > 0 && foff < n {
        foff - 1
    } else {
        n / 2
    };
    data[at] ^= 0xff;
    fs::write(path, data).unwrap();
}

#[test]
fn db_basic_put_get_delete_reopen_wal() {
    let dir = TempDir::new("basic");
    let db = open_in(&dir, Options::default());
    db.set(b"a", b"1").unwrap();
    db.set(b"b", b"2").unwrap();
    db.set(b"a", b"3").unwrap();
    db.delete(b"b").unwrap();
    assert_eq!(get_str(&db, "a"), ("3".to_string(), true));
    assert_eq!(get_str(&db, "b"), (String::new(), false));
    db.sync_all().unwrap();
    db.sync_all().unwrap();
    db.close().unwrap();
    let db2 = DB::open(dir.path(), Options::default()).unwrap();
    assert_eq!(get_str(&db2, "a"), ("3".to_string(), true));
    assert_eq!(get_str(&db2, "b"), (String::new(), false));
    db2.close().unwrap();
}

#[test]
fn db_batch_atomic_and_flush_sst() {
    let dir = TempDir::new("batch");
    let db = open_in(&dir, Options::for_tests());
    let mut b = Batch::new();
    b.set(b"a", b"1");
    b.set(b"b", b"2");
    b.merge(b"c", b"m1");
    b.merge(b"c", b"m2");
    b.delete(b"a");
    db.apply(&mut b).unwrap();
    assert_eq!(get_str(&db, "a"), (String::new(), false));
    assert_eq!(get_str(&db, "b"), ("2".to_string(), true));
    assert_eq!(get_str(&db, "c"), ("m1,m2".to_string(), true));
    db.flush().unwrap();
    let levels = db.levels();
    assert!(levels[0] != 0 || levels[1] != 0);
    db.compact(None, None).unwrap();
    db.close().unwrap();
    let db2 = DB::open(dir.path(), Options::for_tests()).unwrap();
    assert_eq!(get_str(&db2, "c"), ("m1,m2".to_string(), true));
    assert_eq!(get_str(&db2, "a"), (String::new(), false));
    db2.close().unwrap();
}

#[test]
fn db_iterator_scans_bounds_prefix_filter() {
    let dir = TempDir::new("iter");
    let db = open_in(&dir, Options::for_tests());
    for k in ["a", "b", "c", "d", "e"] {
        db.set(k.as_bytes(), k.to_uppercase().as_bytes()).unwrap();
    }
    let collect = |opts: IterOptions| -> Vec<String> {
        let mut it = db.new_iter(opts).unwrap();
        collect_iter_fwd(&mut it)
    };
    let full = collect(IterOptions::default());
    assert_eq!(full.len(), 5);
    assert_eq!(full[0], "a=A");
    assert_eq!(full[4], "e=E");
    let bounds = collect(IterOptions {
        lower: Some(b"b".to_vec()),
        upper: Some(b"d".to_vec()),
        ..Default::default()
    });
    assert_eq!(bounds, vec!["b=B".to_string(), "c=C".to_string()]);
    let pref = collect(IterOptions {
        prefix: Some(b"c".to_vec()),
        ..Default::default()
    });
    assert_eq!(pref, vec!["c=C".to_string()]);
    let filtered = collect(IterOptions {
        table_filter: Some(Arc::new(|k: &[u8]| k != b"b")),
        ..Default::default()
    });
    assert_eq!(filtered.len(), 4);

    let mut it = db.new_iter(IterOptions::default()).unwrap();
    it.seek_to_last().unwrap();
    assert!(it.valid());
    assert_eq!(it.key(), b"e");
    it.seek_lt(b"c").unwrap();
    assert!(it.valid());
    assert_eq!(it.key(), b"b");
    it.seek_ge(b"c").unwrap();
    assert!(it.valid());
    assert_eq!(it.key(), b"c");
    it.prev().unwrap();
    assert!(it.valid());
    assert_eq!(it.key(), b"b");
    db.close().unwrap();
}

#[test]
fn db_snapshot_isolation_and_compaction_gc() {
    let dir = TempDir::new("snap");
    let db = open_in(&dir, Options::for_tests());
    db.set(b"k", b"base").unwrap();
    db.merge(b"k", b"m1").unwrap();
    db.set(b"old", b"v1").unwrap();
    db.set(b"old", b"v2").unwrap();
    let snap = db.new_snapshot().unwrap();
    let snap_seq = snap.seq;
    db.merge(b"k", b"m2").unwrap();
    db.set(b"old", b"v3").unwrap();
    db.delete(b"gone").unwrap();
    db.set(b"gone", b"x").unwrap();
    db.delete(b"gone").unwrap();
    db.flush().unwrap();
    db.compact(None, None).unwrap();
    assert_eq!(db.get_at(b"k", snap_seq).unwrap(), b"base,m1");
    assert_eq!(db.get_at(b"old", snap_seq).unwrap(), b"v2");
    assert_eq!(db.get(b"k").unwrap(), b"base,m1,m2");
    assert_eq!(db.get_metrics().pinned_snapshots, 1);
    drop(snap);
    assert_eq!(db.get_metrics().pinned_snapshots, 0);
    db.close().unwrap();
}

#[test]
fn db_delete_range_and_range_keys() {
    let dir = TempDir::new("rangedel");
    let db = open_in(&dir, Options::for_tests());
    db.set(b"a", b"1").unwrap();
    db.set(b"b", b"2").unwrap();
    db.set(b"c", b"3").unwrap();
    db.set(b"d", b"4").unwrap();
    db.flush().unwrap();
    let snap = db.new_snapshot().unwrap();
    let snap_seq = snap.seq;
    db.delete_range(b"b", b"d").unwrap();
    assert_eq!(get_str(&db, "b"), (String::new(), false));
    assert_eq!(get_str(&db, "c"), (String::new(), false));
    assert_eq!(get_str(&db, "d"), ("4".to_string(), true));
    assert_eq!(db.get_at(b"b", snap_seq).unwrap(), b"2");
    db.range_key_set(b"a", b"d", b"@1", b"rv").unwrap();
    let rk = db.range_key_lookup(b"b", None).unwrap();
    assert_eq!(rk.value, b"rv");
    db.close().unwrap();
    let db2 = DB::open(dir.path(), Options::for_tests()).unwrap();
    assert_eq!(get_str(&db2, "c"), (String::new(), false));
    let rk = db2.range_key_lookup(b"b", None).unwrap();
    assert_eq!(rk.value, b"rv");
    db2.close().unwrap();
}

#[test]
fn db_excise_and_ingest_external() {
    let dir = TempDir::new("ingest");
    let db = open_in(&dir, Options::for_tests());
    db.set(b"a", b"1").unwrap();
    db.set(b"b", b"2").unwrap();
    db.set(b"c", b"3").unwrap();
    db.flush().unwrap();
    let _removed = db
        .excise(ExciseSpan {
            start: b"a".to_vec(),
            end: b"c".to_vec(),
        })
        .unwrap();
    assert_eq!(get_str(&db, "b"), (String::new(), false));
    assert_eq!(get_str(&db, "c"), ("3".to_string(), true));

    let mut tb = TableBuilder::new(256);
    tb.add(&enc_key(b"ext", 1, Kind::SET), b"ernal").unwrap();
    let bytes_img = tb.finish().unwrap();
    let ext = dir.child("external.sst");
    fs::write(&ext, &bytes_img).unwrap();
    db.ingest(&[ext.to_string_lossy().into_owned()]).unwrap();
    assert_eq!(get_str(&db, "ext"), ("ernal".to_string(), true));

    let mut it = db
        .new_external_iter(
            &[ext.to_string_lossy().into_owned()],
            IterOptions::default(),
        )
        .unwrap();
    it.seek_to_first().unwrap();
    assert!(it.valid());
    assert_eq!(it.key(), b"ext");
    assert_eq!(it.value(), b"ernal");
    db.close().unwrap();
}

#[test]
fn db_blob_separation_roundtrip_and_gc() {
    let dir = TempDir::new("blob");
    let mut opts = Options::for_tests();
    opts.blob_threshold_bytes = 16;
    opts.blob_compression = Compression::Snappy;
    let db = open_in(&dir, opts.clone());
    let big: Vec<u8> = b"large-value-".repeat(10).to_vec();
    db.set(b"big", &big).unwrap();
    db.set(b"small", b"tiny").unwrap();
    db.flush().unwrap();
    assert_eq!(db.get(b"big").unwrap(), big);
    let orphan = dir.child("BLOB-999999.blob");
    fs::write(&orphan, b"orphan").unwrap();
    let removed = db.gc_blobs().unwrap();
    assert!(removed >= 1);
    assert!(!orphan.exists());
    assert_eq!(db.get(b"big").unwrap(), big);

    let mut tb = TableBuilder::new(256);
    let h = BlobHandle {
        file_num: 9999,
        offset: 0,
        len: 5,
    };
    tb.add(&enc_key(b"planted", 1, Kind::SET), &h.encode_bytes())
        .unwrap();
    let img = tb.finish().unwrap();
    let ext = dir.child("planted.sst");
    fs::write(&ext, img).unwrap();
    db.ingest(&[ext.to_string_lossy().into_owned()]).unwrap();
    assert_eq!(db.get(b"planted"), Err(Error::Corruption));
    db.close().unwrap();
}

#[test]
fn db_read_only_disable_wal_and_wal_dir() {
    let dir = TempDir::new("ro");
    let wal_dir = dir.child("wal");
    let mut opts = Options::for_tests();
    opts.wal_dir = Some(wal_dir.to_string_lossy().into_owned());
    let db = open_in(&dir, opts.clone());
    db.set(b"k", b"v").unwrap();
    db.close().unwrap();
    let entries = fs::read_dir(&wal_dir).unwrap().count();
    assert!(entries > 0);
    let mut ro_opts = Options::for_tests();
    ro_opts.read_only = true;
    ro_opts.wal_dir = Some(wal_dir.to_string_lossy().into_owned());
    let ro = DB::open(dir.path(), ro_opts).unwrap();
    assert_eq!(get_str(&ro, "k"), ("v".to_string(), true));
    assert_eq!(ro.set(b"k", b"x"), Err(Error::ReadOnly));
    ro.close().unwrap();

    let d2 = TempDir::new("nowal");
    let mut no_wal = Options::for_tests();
    no_wal.disable_wal = true;
    let dw = open_in(&d2, no_wal.clone());
    dw.set(b"x", b"y").unwrap();
    assert_eq!(get_str(&dw, "x"), ("y".to_string(), true));
    dw.close().unwrap();
    let dw2 = DB::open(d2.path(), no_wal).unwrap();
    assert_eq!(get_str(&dw2, "x"), (String::new(), false));
    dw2.close().unwrap();
}

#[test]
fn db_iterator_survives_cache_eviction() {
    let dir = TempDir::new("evict");
    let mut opts = Options::for_tests();
    opts.file_cache_capacity = 2;
    opts.l0_compaction_threshold = 100;
    opts.l0_stop_writes_threshold = 200;
    opts.target_file_size = 512;
    let db = open_in(&dir, opts);
    for i in 0..10u8 {
        let k = vec![b'k', b'0' + i];
        db.set(&k, &k).unwrap();
        db.flush().unwrap();
    }
    assert_eq!(db.levels()[0], 10);
    let mut it = db.new_iter(IterOptions::default()).unwrap();
    it.seek_to_first().unwrap();
    let mut n = 0;
    while it.valid() {
        assert_eq!(it.key(), it.value());
        n += 1;
        it.next().unwrap();
    }
    assert!(it.err().is_none());
    assert_eq!(n, 10);
    db.close().unwrap();
}

#[test]
fn db_universal_and_fifo_compaction() {
    let dir = TempDir::new("universal");
    let mut opts = Options::for_tests();
    opts.compaction_style = CompactionStyle::Universal;
    let db = open_in(&dir, opts);
    for i in 0..20u8 {
        let k = vec![b'k', b'a' + (i % 5)];
        db.set(&k, &k).unwrap();
        if i % 4 == 3 {
            db.flush().unwrap();
        }
    }
    db.compact_universal().unwrap();
    for i in 0..5u8 {
        let k = String::from_utf8(vec![b'k', b'a' + i]).unwrap();
        let (v, ok) = get_str(&db, &k);
        assert!(ok);
        assert_eq!(v, k);
    }
    db.close().unwrap();

    let dir2 = TempDir::new("fifo");
    let mut fopts = Options::for_tests();
    fopts.compaction_style = CompactionStyle::Fifo;
    fopts.fifo_max_files = 2;
    let fdb = open_in(&dir2, fopts);
    for i in 0..6u8 {
        let k = vec![b'k', b'0' + i];
        fdb.set(&k, b"v").unwrap();
        fdb.flush().unwrap();
    }
    let total: usize = fdb.levels().iter().sum();
    assert!(total <= 2, "fifo files={} levels={:?}", total, fdb.levels());
    fdb.close().unwrap();
}

#[test]
fn db_subcompacted_matches_leveled() {
    let build = |tag: &str| -> (DB, TempDir) {
        let dir = TempDir::new(tag);
        let db = open_in(&dir, Options::for_tests());
        for i in 0..60 {
            let k = format!("k{:03}", i);
            db.set(k.as_bytes(), b"v").unwrap();
            if i % 20 == 19 {
                db.flush().unwrap();
            }
        }
        db.delete(b"k005").unwrap();
        db.merge(b"k010", b"m").unwrap();
        db.flush().unwrap();
        (db, dir)
    };
    let (a, _da) = build("sub_a");
    let (b, _db) = build("sub_b");
    a.compact(None, None).unwrap();
    b.compact_level_subcompacted(0, 4).unwrap();
    b.compact_level_subcompacted(1, 4).unwrap();
    b.compact_level_subcompacted(2, 4).unwrap();
    let mut ia = a.new_iter(IterOptions::default()).unwrap();
    let mut ib = b.new_iter(IterOptions::default()).unwrap();
    let ka = collect_iter_fwd(&mut ia);
    let kb = collect_iter_fwd(&mut ib);
    assert_eq!(ka.len(), 59);
    assert_eq!(kb.len(), 59);
    assert_eq!(ka, kb);
    a.close().unwrap();
    b.close().unwrap();
}

#[test]
fn db_snapshot_pin_and_blob_gc() {
    let dir = TempDir::new("snapblob");
    let mut opts = Options::for_tests();
    opts.blob_threshold_bytes = 24;
    let db = open_in(&dir, opts);
    let big = vec![b'z'; 100];
    db.set(b"b", &big).unwrap();
    db.flush().unwrap();
    let snap = db.new_snapshot().unwrap();
    let snap_seq = snap.seq;
    db.delete(b"b").unwrap();
    db.flush().unwrap();
    db.compact(None, None).unwrap();
    db.gc_blobs().unwrap();
    assert_eq!(db.get_at(b"b", snap_seq).unwrap(), big);
    db.release_snapshot(snap);
    db.close().unwrap();
}

#[test]
fn db_sstables_check_levels_checkpoint() {
    let dir = TempDir::new("admin");
    let db = open_in(&dir, Options::for_tests());
    db.set(b"a", b"1").unwrap();
    db.set(b"b", b"2").unwrap();
    db.flush().unwrap();
    db.check_levels().unwrap();
    let infos = db.sstables().unwrap();
    assert!(!infos.is_empty());
    for s in infos.iter() {
        assert!(s.num_entries != 0 && s.file_num != 0);
    }
    let dst = dir.child("ckpt");
    db.checkpoint(&dst).unwrap();
    let db2 = DB::open(&dst, Options::for_tests()).unwrap();
    assert_eq!(get_str(&db2, "b"), ("2".to_string(), true));
    db2.close().unwrap();
    db.close().unwrap();
}

#[test]
fn db_delete_sized_hides_and_survives_flush() {
    let dir = TempDir::new("delsized");
    let db = open_in(&dir, Options::for_tests());
    db.set(b"k", b"v").unwrap();
    db.delete_sized(b"k", 1).unwrap();
    assert_eq!(get_str(&db, "k"), (String::new(), false));
    db.flush().unwrap();
    assert_eq!(get_str(&db, "k"), (String::new(), false));
    db.compact(None, None).unwrap();
    assert_eq!(get_str(&db, "k"), (String::new(), false));
    db.set(b"m", b"base").unwrap();
    db.delete_sized(b"m", 4).unwrap();
    db.merge(b"m", b"late").unwrap();
    assert_eq!(get_str(&db, "m"), (String::new(), false));
    db.close().unwrap();
}

#[test]
fn db_range_compact_touches_only_overlap() {
    let dir = TempDir::new("rangecompact");
    let db = open_in(&dir, Options::for_tests());
    db.set(b"a", b"1").unwrap();
    db.set(b"b", b"2").unwrap();
    db.flush().unwrap();
    db.set(b"m", b"3").unwrap();
    db.set(b"n", b"4").unwrap();
    db.flush().unwrap();
    assert_eq!(db.levels()[0], 2);
    db.compact(Some(b"a"), Some(b"c")).unwrap();
    assert_eq!(db.levels()[0], 1, "levels={:?}", db.levels());
    for (k, want) in [("a", "1"), ("b", "2"), ("m", "3"), ("n", "4")] {
        assert_eq!(get_str(&db, k), (want.to_string(), true));
    }
    db.compact_level_range(0, b"z", b"zz").unwrap();
    assert_eq!(db.levels()[0], 1);
    db.close().unwrap();
}

#[test]
fn db_property_filtered_iterator() {
    let dir = TempDir::new("propfilter");
    let db = open_in(&dir, Options::for_tests());
    db.set(b"app/1", b"a").unwrap();
    db.flush().unwrap();
    let pf = PrefixFilter::new(b"zzz-no-match/");
    let mut it = db
        .new_iter_with_property_filter(IterOptions::default(), &pf.filter())
        .unwrap();
    it.seek_to_first().unwrap();
    assert!(!it.valid());
    let pf2 = PrefixFilter::new(b"app/");
    let mut it2 = db
        .new_iter_with_property_filter(IterOptions::default(), &pf2.filter())
        .unwrap();
    it2.seek_to_first().unwrap();
    assert!(it2.valid());
    assert_eq!(it2.key(), b"app/1");
    db.close().unwrap();
}

#[test]
fn db_format_ratchet_forward_only() {
    let dir = TempDir::new("ratchet");
    let mut opts = Options::for_tests();
    opts.format_major_version = FormatMajorVersion::MostCompatible;
    let db = open_in(&dir, opts);
    db.ratchet_format_major_version(FormatMajorVersion::FlushableIngest)
        .unwrap();
    assert_eq!(
        db.format_major_version(),
        FormatMajorVersion::FlushableIngest
    );
    assert_eq!(
        db.ratchet_format_major_version(FormatMajorVersion::MostCompatible),
        Err(Error::InvalidDowngrade)
    );
    db.close().unwrap();
    let db2 = DB::open(dir.path(), Options::for_tests()).unwrap();
    assert!(db2.format_major_version().as_u64() >= FormatMajorVersion::FlushableIngest.as_u64());
    db2.close().unwrap();
}

#[test]
fn db_log_data_wal_only() {
    let dir = TempDir::new("logdata");
    let db = open_in(&dir, Options::for_tests());
    db.set(b"k", b"v").unwrap();
    db.log_data(b"only-in-wal").unwrap();
    assert_eq!(get_str(&db, "k"), ("v".to_string(), true));
    assert!(db.get_metrics().log_data_bytes > 0);
    db.close().unwrap();
}

#[test]
fn db_no_sync_write_option() {
    let dir = TempDir::new("nosync");
    let db = open_in(&dir, Options::for_tests());
    db.set_with_options(b"k", b"v", WriteOptions { sync: false })
        .unwrap();
    assert_eq!(get_str(&db, "k"), ("v".to_string(), true));
    db.sync_all().unwrap();
    db.close().unwrap();
}

#[test]
fn db_custom_merger_semicolon() {
    let dir = TempDir::new("merger");
    let mut opts = Options::for_tests();
    opts.merger_name = "test.SemicolonAppend".to_string();
    let db = open_in(&dir, opts.clone());
    db.set(b"k", b"base").unwrap();
    db.merge(b"k", b"m1").unwrap();
    db.merge(b"k", b"m2").unwrap();
    assert_eq!(get_str(&db, "k"), ("base;m1;m2".to_string(), true));
    db.flush().unwrap();
    db.compact(None, None).unwrap();
    assert_eq!(get_str(&db, "k"), ("base;m1;m2".to_string(), true));
    let mut it = db.new_iter(IterOptions::default()).unwrap();
    it.seek_ge(b"k").unwrap();
    assert!(it.valid());
    assert_eq!(it.value(), b"base;m1;m2");
    db.close().unwrap();
    let db2 = DB::open(dir.path(), opts).unwrap();
    assert_eq!(get_str(&db2, "k"), ("base;m1;m2".to_string(), true));
    db2.close().unwrap();
}

#[test]
fn db_read_only_leaves_directory_untouched() {
    let base = TempDir::new("romissing");
    let target = base.child("missing");
    let mut opts = Options::for_tests();
    opts.read_only = true;
    assert!(DB::open(&target, opts).is_err());
    assert!(!target.exists());
}

#[test]
fn db_block_cache_repeat_reads() {
    let dir = TempDir::new("blockcache");
    let mut opts = Options::for_tests();
    opts.file_cache_capacity = 1;
    let db = open_in(&dir, opts);
    db.set(b"a", b"1").unwrap();
    db.flush().unwrap();
    db.set(b"b", b"2").unwrap();
    db.flush().unwrap();
    for _ in 0..4 {
        assert_eq!(get_str(&db, "a"), ("1".to_string(), true));
        assert_eq!(get_str(&db, "b"), ("2".to_string(), true));
    }
    let m = db.get_metrics();
    assert!(
        m.block_cache_hits >= 1 && m.block_cache_misses >= 1,
        "hits={} misses={}",
        m.block_cache_hits,
        m.block_cache_misses
    );
    db.close().unwrap();
}

#[test]
fn db_sst_table_stats() {
    let dir = TempDir::new("tabstats");
    let db = open_in(&dir, Options::for_tests());
    db.set(b"a", b"1").unwrap();
    db.set(b"b", b"2").unwrap();
    db.flush().unwrap();
    assert_eq!(get_str(&db, "a"), ("1".to_string(), true));
    let st = db.table_stats();
    assert!(st.num_files != 0 && st.num_entries != 0 && st.total_bytes != 0);
    db.close().unwrap();
}

#[test]
fn db_delete_range_reopen_after_flush() {
    let dir = TempDir::new("rdreopen");
    let opts = Options::for_tests();
    let db = open_in(&dir, opts.clone());
    db.set(b"a", b"1").unwrap();
    db.set(b"b", b"2").unwrap();
    db.set(b"c", b"3").unwrap();
    db.delete_range(b"a", b"c").unwrap();
    db.flush().unwrap();
    db.close().unwrap();
    let db2 = DB::open(dir.path(), opts).unwrap();
    assert_eq!(get_str(&db2, "a"), (String::new(), false));
    assert_eq!(get_str(&db2, "b"), (String::new(), false));
    assert_eq!(get_str(&db2, "c"), ("3".to_string(), true));
    db2.close().unwrap();
}

#[test]
fn db_indexed_batch_read_own_writes() {
    let dir = TempDir::new("ibatch");
    let db = open_in(&dir, Options::for_tests());
    let mut ib = db.new_indexed_batch();
    ib.set(b"a", b"1");
    ib.set(b"b", b"2");
    ib.set(b"a", b"3");
    ib.delete(b"b");
    let mut it = ib.iter(IterOptions::default()).unwrap();
    it.seek_to_first().unwrap();
    assert!(it.valid());
    assert_eq!(it.key(), b"a");
    assert_eq!(it.value(), b"3");
    it.next().unwrap();
    assert!(!it.valid());
    db.apply(&mut ib).unwrap();
    assert_eq!(get_str(&db, "a"), ("3".to_string(), true));
    assert_eq!(get_str(&db, "b"), (String::new(), false));
    db.close().unwrap();
}

#[test]
fn db_close_persists_and_idempotent() {
    let dir = TempDir::new("close");
    let opts = Options::for_tests();
    let db = open_in(&dir, opts.clone());
    db.set(b"k", b"v").unwrap();
    db.close_with_error().unwrap();
    db.close().unwrap();
    let db2 = DB::open(dir.path(), opts).unwrap();
    assert_eq!(get_str(&db2, "k"), ("v".to_string(), true));
    db2.close().unwrap();
}

#[test]
fn db_gc_blobs_converges() {
    let dir = TempDir::new("gcconv");
    let mut opts = Options::for_tests();
    opts.blob_threshold_bytes = 16;
    let db = open_in(&dir, opts);
    db.set(b"big", &[b'x'; 64]).unwrap();
    db.flush().unwrap();
    for _ in 0..2 {
        db.gc_blobs().unwrap();
    }
    assert_eq!(db.get(b"big").unwrap().len(), 64);
    db.close().unwrap();
}

#[test]
fn db_rbtree_memtable_backend() {
    let dir = TempDir::new("rbtree");
    let mut opts = Options::for_tests();
    opts.memtable_backend = MemtableBackend::RbTree;
    let db = open_in(&dir, opts);
    db.set(b"a", b"1").unwrap();
    db.set(b"b", b"2").unwrap();
    db.set(b"c", b"3").unwrap();
    db.delete(b"b").unwrap();
    db.flush().unwrap();
    db.set(b"d", b"4").unwrap();
    db.compact(None, None).unwrap();
    assert_eq!(get_str(&db, "a"), ("1".to_string(), true));
    assert_eq!(get_str(&db, "b"), (String::new(), false));
    let mut it = db.new_iter(IterOptions::default()).unwrap();
    let got = collect_iter_fwd(&mut it);
    assert_eq!(got, vec!["a=1", "c=3", "d=4"]);
    db.close().unwrap();
}

#[test]
fn db_compression_and_blob_compression_roundtrip() {
    for comp in [
        Compression::None,
        Compression::Snappy,
        Compression::Lz4,
        Compression::Zstd,
    ] {
        let dir = TempDir::new("comp");
        let mut opts = Options::for_tests();
        opts.compression = comp;
        let db = open_in(&dir, opts);
        let ka = "compressible-key-aaaaaaaa";
        let va = "value-aaaaaaaa-repetitive-value-aaaaaaaa";
        let kb = "compressible-key-bbbbbbbb";
        let vb = "value-bbbbbbbb-repetitive-value-bbbbbbbb";
        db.set(ka.as_bytes(), va.as_bytes()).unwrap();
        db.set(kb.as_bytes(), vb.as_bytes()).unwrap();
        db.flush().unwrap();
        assert_eq!(get_str(&db, ka), (va.to_string(), true));
        db.compact(None, None).unwrap();
        assert_eq!(get_str(&db, kb), (vb.to_string(), true));
        db.close().unwrap();

        let dir2 = TempDir::new("blobcomp");
        let mut bopts = Options::for_tests();
        bopts.blob_threshold_bytes = 32;
        bopts.blob_compression = comp;
        let bdb = open_in(&dir2, bopts);
        let big = vec![b'y'; 256];
        bdb.set(b"big", &big).unwrap();
        bdb.flush().unwrap();
        assert_eq!(bdb.get(b"big").unwrap(), big);
        bdb.close().unwrap();
    }
}

#[test]
fn db_blob_large_values_roundtrip_across_reopen() {
    let dir = TempDir::new("blobreopen");
    let mut opts = Options::for_tests();
    opts.blob_threshold_bytes = 64;
    let db = open_in(&dir, opts.clone());
    let big = vec![b'x'; 256];
    db.set(b"bigkey", &big).unwrap();
    db.set(b"small", b"s").unwrap();
    db.flush().unwrap();
    assert_eq!(db.get(b"bigkey").unwrap(), big);
    assert_eq!(get_str(&db, "small"), ("s".to_string(), true));
    let mut it = db.new_iter(IterOptions::default()).unwrap();
    it.seek_ge(b"bigkey").unwrap();
    assert!(it.valid());
    assert_eq!(it.value(), big.as_slice());
    db.close().unwrap();
    let db2 = DB::open(dir.path(), opts).unwrap();
    assert_eq!(db2.get(b"bigkey").unwrap(), big);
    db2.close().unwrap();
}

#[test]
fn db_blob_gc_removes_orphans_keeps_live() {
    let dir = TempDir::new("blobgclive");
    let mut opts = Options::for_tests();
    opts.blob_threshold_bytes = 32;
    let db = open_in(&dir, opts);
    let big = vec![b'z'; 128];
    db.set(b"gone", &big).unwrap();
    db.flush().unwrap();
    db.delete(b"gone").unwrap();
    db.flush().unwrap();
    db.compact(None, None).unwrap();
    let removed = db.gc_blobs().unwrap();
    assert!(removed >= 1);
    db.set(b"stays", &big).unwrap();
    db.flush().unwrap();
    assert!(get_str(&db, "stays").1);
    db.gc_blobs().unwrap();
    assert_eq!(db.get(b"stays").unwrap(), big);
    db.close().unwrap();
}

#[test]
fn db_subcompaction_edge_cases() {
    let dir = TempDir::new("subedge");
    let opts = Options::for_tests();
    let db = open_in(&dir, opts.clone());
    db.compact_level_subcompacted(0, 4).unwrap();
    db.set(b"only", b"one").unwrap();
    db.flush().unwrap();
    db.compact_level_subcompacted(0, 16).unwrap();
    assert_eq!(get_str(&db, "only"), ("one".to_string(), true));
    db.close().unwrap();
    let mut opts2 = Options::for_tests();
    opts2.subcompaction_concurrency = 3;
    let db2 = DB::open(dir.path(), opts2).unwrap();
    db2.set(b"k2", b"v2").unwrap();
    db2.flush().unwrap();
    db2.compact(None, None).unwrap();
    assert_eq!(get_str(&db2, "k2"), ("v2".to_string(), true));
    db2.close().unwrap();
}

#[test]
fn db_parallel_subcompaction_at_scale() {
    let dir = TempDir::new("subscale");
    let mut opts = Options::for_tests();
    opts.target_file_size = 2048;
    let db = open_in(&dir, opts);
    for i in 0..2000 {
        let k = format!("k{:04}", i);
        match i % 10 {
            9 => db.delete(k.as_bytes()).unwrap(),
            8 => db.merge(k.as_bytes(), b"m").unwrap(),
            _ => db.set(k.as_bytes(), k.as_bytes()).unwrap(),
        }
        if i % 500 == 499 {
            db.flush().unwrap();
        }
    }
    db.compact_level_subcompacted(0, 4).unwrap();
    db.compact_level_subcompacted(1, 4).unwrap();
    let mut it = db.new_iter(IterOptions::default()).unwrap();
    it.seek_to_first().unwrap();
    let mut n = 0;
    while it.valid() {
        n += 1;
        it.next().unwrap();
    }
    assert!(it.err().is_none());
    assert_eq!(n, 1800);
    let st = db.check_levels().unwrap();
    assert!(st.files_checked >= 2);
    let total: usize = db.levels().iter().sum();
    assert!(total >= 2);
    db.close().unwrap();
}

#[test]
fn db_paranoid_checks_disabled() {
    let dir = TempDir::new("noparanoid");
    let mut opts = Options::for_tests();
    opts.paranoid_checks = false;
    let db = open_in(&dir, opts);
    db.set(b"a", b"1").unwrap();
    db.set(b"b", b"2").unwrap();
    db.flush().unwrap();
    db.compact(None, None).unwrap();
    assert_eq!(get_str(&db, "a"), ("1".to_string(), true));
    let st = db.check_levels().unwrap();
    assert!(st.files_checked >= 1);
    db.close().unwrap();
}

#[test]
fn db_listener_events_fire() {
    let dir = TempDir::new("events");
    let flush_begin = Arc::new(AtomicUsize::new(0));
    let flush_end = Arc::new(AtomicUsize::new(0));
    let comp_begin = Arc::new(AtomicUsize::new(0));
    let comp_end = Arc::new(AtomicUsize::new(0));
    let wal_created = Arc::new(AtomicUsize::new(0));
    let manifest_created = Arc::new(AtomicUsize::new(0));
    let mut opts = Options::for_tests();
    opts.l0_compaction_threshold = 2;
    opts.listener.on_flush_begin = Some({
        let c = flush_begin.clone();
        Arc::new(move |_i: &FlushInfo| {
            c.fetch_add(1, AtomicOrdering::SeqCst);
        })
    });
    opts.listener.on_flush_end = Some({
        let c = flush_end.clone();
        Arc::new(move |_i: &FlushInfo| {
            c.fetch_add(1, AtomicOrdering::SeqCst);
        })
    });
    opts.listener.on_compaction_begin = Some({
        let c = comp_begin.clone();
        Arc::new(move |_i: &CompactionInfo| {
            c.fetch_add(1, AtomicOrdering::SeqCst);
        })
    });
    opts.listener.on_compaction_end = Some({
        let c = comp_end.clone();
        Arc::new(move |_i: &CompactionInfo| {
            c.fetch_add(1, AtomicOrdering::SeqCst);
        })
    });
    opts.listener.on_wal_created = Some({
        let c = wal_created.clone();
        Arc::new(move |_i: &WalInfo| {
            c.fetch_add(1, AtomicOrdering::SeqCst);
        })
    });
    opts.listener.on_manifest_created = Some({
        let c = manifest_created.clone();
        Arc::new(move |_n: u64| {
            c.fetch_add(1, AtomicOrdering::SeqCst);
        })
    });
    let db = open_in(&dir, opts);
    for i in 0..4 {
        db.set(format!("k{}", i).as_bytes(), b"v").unwrap();
        db.flush().unwrap();
    }
    db.compact(None, None).unwrap();
    assert!(flush_begin.load(AtomicOrdering::SeqCst) > 0);
    assert!(flush_end.load(AtomicOrdering::SeqCst) > 0);
    assert!(comp_begin.load(AtomicOrdering::SeqCst) > 0);
    assert!(comp_end.load(AtomicOrdering::SeqCst) > 0);
    assert!(wal_created.load(AtomicOrdering::SeqCst) > 0);
    assert!(manifest_created.load(AtomicOrdering::SeqCst) > 0);
    db.close().unwrap();
}

#[test]
fn db_listener_can_reenter_without_deadlock() {
    let dir = TempDir::new("reevent");
    let slot: Arc<Mutex<Option<DB>>> = Arc::new(Mutex::new(None));
    let slot_cb = slot.clone();
    let calls = Arc::new(AtomicUsize::new(0));
    let calls_cb = calls.clone();
    let mut opts = Options::for_tests();
    opts.listener.on_flush_end = Some(Arc::new(move |_i: &FlushInfo| {
        if let Some(db) = slot_cb.lock().unwrap().clone() {
            let _ = db.get(b"k");
            calls_cb.fetch_add(1, AtomicOrdering::SeqCst);
        }
    }));
    let db = open_in(&dir, opts);
    *slot.lock().unwrap() = Some(db.clone());
    db.set(b"k", b"v").unwrap();
    db.flush().unwrap();
    assert!(calls.load(AtomicOrdering::SeqCst) > 0);
    db.close().unwrap();
}

#[test]
fn db_delete_range_survives_reopen_without_flush() {
    let dir = TempDir::new("rdnoflush");
    let opts = Options::for_tests();
    let db = open_in(&dir, opts.clone());
    db.set(b"a", b"1").unwrap();
    db.set(b"b", b"2").unwrap();
    db.delete_range(b"a", b"z").unwrap();
    assert_eq!(get_str(&db, "a"), (String::new(), false));
    db.close().unwrap();
    let db2 = DB::open(dir.path(), opts).unwrap();
    assert_eq!(get_str(&db2, "a"), (String::new(), false));
    assert_eq!(get_str(&db2, "b"), (String::new(), false));
    db2.close().unwrap();
}

#[test]
fn db_format_upgrades_on_open_never_downgrades() {
    let dir = TempDir::new("fmtup");
    let db = open_in(&dir, Options::for_tests());
    assert_eq!(
        db.format_major_version(),
        FormatMajorVersion::FlushableIngest
    );
    db.close().unwrap();
    let mut opts = Options::for_tests();
    opts.format_major_version = FormatMajorVersion::ColumnarBlocks;
    let db2 = DB::open(dir.path(), opts).unwrap();
    assert_eq!(
        db2.format_major_version(),
        FormatMajorVersion::ColumnarBlocks
    );
    db2.close().unwrap();
    let db3 = DB::open(dir.path(), Options::for_tests()).unwrap();
    assert_eq!(
        db3.format_major_version(),
        FormatMajorVersion::ColumnarBlocks
    );
    db3.close().unwrap();
}

#[test]
fn db_check_levels_reports_corruption() {
    let dir = TempDir::new("corruptlevels");
    let opts = Options::for_tests();
    let db = open_in(&dir, opts.clone());
    db.set(b"a", b"1").unwrap();
    db.set(b"b", b"2").unwrap();
    db.flush().unwrap();
    let infos = db.sstables().unwrap();
    assert!(!infos.is_empty());
    let file_num = infos[0].file_num;
    db.close().unwrap();
    let sp = dir.child(&format!("{}.sst", file_num));
    let mut data = fs::read(&sp).unwrap();
    assert!(data.len() >= 8);
    let mid = data.len() / 2;
    data[mid] ^= 0xff;
    fs::write(&sp, data).unwrap();
    let db2 = match DB::open(dir.path(), opts) {
        Ok(d) => d,
        Err(Error::Corruption) => return,
        Err(e) => panic!("unexpected open error: {:?}", e),
    };
    assert!(matches!(db2.check_levels(), Err(Error::Corruption)));
    let _ = db2.close();
}

#[test]
fn db_single_delete_and_batch_constructors() {
    let dir = TempDir::new("singledel");
    let opts = Options::for_tests();
    let db = open_in(&dir, opts.clone());
    db.set(b"k", b"v").unwrap();
    db.single_delete(b"k").unwrap();
    assert_eq!(get_str(&db, "k"), (String::new(), false));
    let mut b = db.new_batch();
    b.set(b"x", b"1");
    db.apply(&mut b).unwrap();
    let mut b2 = db.new_batch_with_size(64);
    b2.set(b"y", b"2");
    db.apply_with_options(&mut b2, WriteOptions::default())
        .unwrap();
    let mut ib = db.new_indexed_batch_with_size(64);
    ib.set(b"x", b"3");
    let mut it = ib.iter(IterOptions::default()).unwrap();
    it.seek_ge(b"x").unwrap();
    assert!(it.valid());
    assert_eq!(it.value(), b"3");
    db.apply(&mut ib).unwrap();
    assert_eq!(get_str(&db, "x"), ("3".to_string(), true));
    db.close().unwrap();
    let db2 = DB::open(dir.path(), opts).unwrap();
    assert_eq!(get_str(&db2, "k"), (String::new(), false));
    assert_eq!(get_str(&db2, "y"), ("2".to_string(), true));
    db2.close().unwrap();
}

#[test]
fn streaming_compaction_failure_leaves_version_and_disk_clean() {
    let dir = TempDir::new("streamfail");
    let mut opts = Options::for_tests();
    opts.block_size = 64;
    opts.target_file_size = 150;
    opts.l0_compaction_threshold = 100;
    opts.l0_stop_writes_threshold = 200;
    let db = open_in(&dir, opts);
    let v = vec![b'v'; 90];
    for i in 0..24 {
        db.set(format!("k{:03}", i).as_bytes(), &v).unwrap();
    }
    db.flush().unwrap();
    let before_levels = db.levels();
    let (file_num, sp) = find_single_sst(dir.path());
    corrupt_last_data_block(&sp);
    assert_eq!(db.compact(None, None), Err(Error::Corruption));
    assert_eq!(db.levels(), before_levels);
    let files = sst_files(dir.path());
    assert_eq!(files.len(), 1, "orphan staged SST left: {:?}", files);
    assert_eq!(
        files[0].file_name().and_then(|s| s.to_str()),
        Some(format!("{}.sst", file_num).as_str())
    );
    let _ = db.close();
}

#[test]
fn lazy_iter_surfaces_data_block_corruption_via_err() {
    let dir = TempDir::new("itercorrupt");
    let mut opts = Options::for_tests();
    opts.block_size = 64;
    opts.l0_compaction_threshold = 100;
    opts.l0_stop_writes_threshold = 200;
    let db = open_in(&dir, opts);
    let v = vec![b'z'; 64];
    for i in 0..20 {
        db.set(format!("k{:03}", i).as_bytes(), &v).unwrap();
    }
    db.flush().unwrap();
    let (_num, sp) = find_single_sst(dir.path());
    corrupt_last_data_block(&sp);
    let mut it = db.new_iter(IterOptions::default()).unwrap();
    let mut seen = 0;
    it.seek_to_first().unwrap();
    while it.valid() {
        seen += 1;
        if it.next().is_err() {
            break;
        }
    }
    assert!(seen > 0, "expected earlier good blocks to emit rows");
    assert_eq!(it.err(), Some(&Error::Corruption));
    let _ = db.close();
}

#[test]
fn lazy_iterator_forward_backward_seek_clone_parity() {
    let dir = TempDir::new("lazyparity");
    let mut opts = Options::for_tests();
    opts.blob_threshold_bytes = 16;
    opts.l0_compaction_threshold = 100;
    opts.l0_stop_writes_threshold = 200;
    opts.target_file_size = 512;
    opts.block_size = 96;
    let db = open_in(&dir, opts);

    // Phase 1: overwritten/deleted/merged/prefix/blob rows, flushed.
    db.set(b"a", b"1").unwrap();
    db.set(b"b", b"2").unwrap();
    db.merge(b"b", b"m1").unwrap();
    db.set(b"c", b"3").unwrap();
    db.set(b"d", b"4").unwrap();
    db.set(b"e", b"e0").unwrap();
    db.merge(b"e", b"e1").unwrap();
    db.set(b"p/1", b"p1").unwrap();
    db.set(b"p/2", b"p2-long-value-for-blob").unwrap();
    db.set(b"p/3", b"p3").unwrap();
    db.set(b"q/1", b"q1").unwrap();
    db.set(b"long", b"abcdefghijklmnopqrstuvwxyz").unwrap();
    db.flush().unwrap();

    // Phase 2 + pinned snapshot.
    db.set(b"a", b"newa").unwrap();
    db.merge(b"b", b"m2").unwrap();
    db.delete(b"c").unwrap();
    db.set(b"f", b"6").unwrap();
    db.set(b"g", b"7").unwrap();
    db.set(b"p/1", b"p1b").unwrap();
    db.delete(b"p/3").unwrap();
    db.flush().unwrap();
    let snap = db.new_snapshot().unwrap();
    db.compact(None, None).unwrap();

    // Phase 3: another flushed table + active memtable rows.
    db.set(b"b", b"breset").unwrap();
    db.delete(b"d").unwrap();
    db.merge(b"e", b"e2").unwrap();
    db.set(b"h", b"8").unwrap();
    db.set(b"p/2", b"p2-short").unwrap();
    db.flush().unwrap();
    db.set(b"a", b"latest").unwrap();
    db.set(b"i", b"9").unwrap();
    db.merge(b"long", b"tail").unwrap();
    let latest = db.new_snapshot().unwrap();

    let candidates = [
        "a", "b", "c", "d", "e", "f", "g", "h", "i", "long", "p/1", "p/2", "p/3", "q/1",
    ];

    for sn in [snap.seq(), latest.seq()] {
        let want = iter_expected(&db, sn, &candidates, None, None, None);

        // Forward + backward full walks.
        let mut it = db
            .new_iter(IterOptions {
                snapshot: Some(sn),
                ..IterOptions::default()
            })
            .unwrap();
        assert_eq!(iter_collect_forward(&mut it), want);
        assert!(it.err().is_none());
        assert_eq!(iter_collect_backward(&mut it), want);

        // seekGE from several targets + forward continuation.
        for target in ["a", "c", "e", "long", "p/2", "zzz"] {
            let mut it = db
                .new_iter(IterOptions {
                    snapshot: Some(sn),
                    ..IterOptions::default()
                })
                .unwrap();
            it.seek_ge(target.as_bytes()).unwrap();
            assert!(it.err().is_none());
            let mut idx = want
                .iter()
                .position(|(k, _)| compare_user(k, target.as_bytes()) != Ordering::Less)
                .unwrap_or(want.len());
            while it.valid() {
                assert!(idx < want.len());
                assert_eq!(it.key(), want[idx].0.as_slice());
                assert_eq!(it.value(), want[idx].1.as_slice());
                idx += 1;
                it.next().unwrap();
            }
            assert_eq!(idx, want.len());
        }

        // seekLT lands strictly below target; prev/next cross user groups.
        for target in ["a", "c", "e", "long", "p/2", "zzz"] {
            let mut it = db
                .new_iter(IterOptions {
                    snapshot: Some(sn),
                    ..IterOptions::default()
                })
                .unwrap();
            it.seek_lt(target.as_bytes()).unwrap();
            let idx = want
                .iter()
                .position(|(k, _)| compare_user(k, target.as_bytes()) != Ordering::Less)
                .unwrap_or(want.len());
            if idx == 0 {
                assert!(!it.valid());
                continue;
            }
            assert!(it.valid());
            assert_eq!(it.key(), want[idx - 1].0.as_slice());
            assert_eq!(it.value(), want[idx - 1].1.as_slice());
            it.prev().unwrap();
            if idx >= 2 {
                assert!(it.valid());
                assert_eq!(it.key(), want[idx - 2].0.as_slice());
                it.next().unwrap();
                assert!(it.valid());
                assert_eq!(it.key(), want[idx - 1].0.as_slice());
            } else {
                assert!(!it.valid());
            }
        }

        // Clone at a positioned key; both copies walk identically.
        let mut it = db
            .new_iter(IterOptions {
                snapshot: Some(sn),
                ..IterOptions::default()
            })
            .unwrap();
        it.seek_ge(b"c").unwrap();
        let mut cloned = it.clone_iter().unwrap();
        assert_eq!(it.valid(), cloned.valid());
        while it.valid() {
            assert!(cloned.valid());
            assert_eq!(cloned.key(), it.key());
            assert_eq!(cloned.value(), it.value());
            it.next().unwrap();
            cloned.next().unwrap();
        }
        assert!(!cloned.valid());
    }

    // Bounds.
    {
        let want = iter_expected(&db, latest.seq(), &candidates, Some("c"), Some("p/2"), None);
        let mut it = db
            .new_iter(IterOptions {
                lower: Some(b"c".to_vec()),
                upper: Some(b"p/2".to_vec()),
                ..IterOptions::default()
            })
            .unwrap();
        assert_eq!(iter_collect_forward(&mut it), want);
        assert_eq!(iter_collect_backward(&mut it), want);
    }

    // Prefix filter + seeking inside prefix.
    {
        let want = iter_expected(&db, latest.seq(), &candidates, None, None, Some("p/"));
        let mut it = db
            .new_iter(IterOptions {
                prefix: Some(b"p/".to_vec()),
                ..IterOptions::default()
            })
            .unwrap();
        assert_eq!(iter_collect_forward(&mut it), want);
        assert_eq!(iter_collect_backward(&mut it), want);
        it.seek_ge(b"p/2").unwrap();
        assert!(it.valid());
        assert_eq!(it.key(), b"p/2");
    }

    // Table filter + clone a reversed-positioned iterator.
    {
        use crate::iterator::TableFilterFn;
        let want = iter_expected(&db, latest.seq(), &candidates, Some("c"), Some("p/2"), None);
        let flt: TableFilterFn = Arc::new(|k: &[u8]| {
            compare_user(k, b"c") != Ordering::Less && compare_user(k, b"p/2") == Ordering::Less
        });
        let mut it = db
            .new_iter(IterOptions {
                table_filter: Some(flt),
                ..IterOptions::default()
            })
            .unwrap();
        assert_eq!(iter_collect_forward(&mut it), want);
        assert_eq!(iter_collect_backward(&mut it), want);
        it.seek_to_last().unwrap();
        let mut cl = it.clone_iter().unwrap();
        assert_eq!(it.valid(), cl.valid());
        while cl.valid() {
            assert!(it.valid());
            assert_eq!(it.key(), cl.key());
            assert_eq!(it.value(), cl.value());
            cl.prev().unwrap();
            it.prev().unwrap();
        }
        assert!(!it.valid());
    }

    // setBounds tightens only; attempted widening is ignored.
    {
        let want = iter_expected(&db, latest.seq(), &candidates, Some("d"), Some("p/2"), None);
        let mut it = db
            .new_iter(IterOptions {
                lower: Some(b"a".to_vec()),
                upper: Some(b"z".to_vec()),
                ..IterOptions::default()
            })
            .unwrap();
        it.set_bounds(Some(b"d"), Some(b"p/2"));
        assert!(!it.valid());
        it.set_bounds(Some(b"a"), Some(b"zzz"));
        assert_eq!(iter_collect_forward(&mut it), want);
        assert_eq!(iter_collect_backward(&mut it), want);
    }

    // Detached snapshot: iterator created before more writes/flush/compact
    // still sees its construction-time world; clones survive unlinked SSTs.
    {
        let want = iter_expected(&db, latest.seq(), &candidates, None, None, None);
        let mut it = db.new_iter(IterOptions::default()).unwrap();
        db.set(b"newkey", b"newval").unwrap();
        db.delete(b"a").unwrap();
        db.flush().unwrap();
        db.compact(None, None).unwrap();
        assert_eq!(iter_collect_forward(&mut it), want);
        assert!(it.err().is_none());
        let mut cloned = it.clone_iter().unwrap();
        assert_eq!(iter_collect_forward(&mut cloned), want);
        assert_eq!(iter_collect_backward(&mut cloned), want);
    }

    drop(snap);
    drop(latest);
    db.close().unwrap();
}

#[test]
fn delete_range_empty_end_is_noop_and_survives_reopen() {
    let dir = TempDir::new("rdempty");
    let opts = Options::for_tests();
    let db = open_in(&dir, opts.clone());
    db.set(b"k", b"v").unwrap();
    db.delete_range(b"a", b"").unwrap();
    db.delete_range(b"b", b"a").unwrap();
    assert_eq!(get_str(&db, "k"), ("v".to_string(), true));
    db.set(b"z", b"ok").unwrap();
    db.close().unwrap();
    let db2 = DB::open(dir.path(), opts).unwrap();
    assert_eq!(get_str(&db2, "k"), ("v".to_string(), true));
    assert_eq!(get_str(&db2, "z"), ("ok".to_string(), true));
    db2.close().unwrap();
}

#[test]
fn db_closed_methods_return_err_closed_or_safe_zero() {
    let dir = TempDir::new("closed");
    let opts = Options::for_tests();
    let db = open_in(&dir, opts);
    db.set(b"k", b"v").unwrap();
    db.flush().unwrap();
    let mut file_num = 1u64;
    if let Ok(infos) = db.sstables() {
        if !infos.is_empty() {
            file_num = infos[0].file_num;
        }
    }
    db.close().unwrap();
    assert!(matches!(db.get_cached_reader(file_num), Err(Error::Closed)));
    assert!(matches!(db.sstables(), Err(Error::Closed)));
    assert!(matches!(
        db.estimate_disk_usage(b"", b""),
        Err(Error::Closed)
    ));
    assert!(matches!(db.disk_space_usage(), Err(Error::Closed)));
    assert!(matches!(db.try_lock(b"k", 1), Err(Error::Closed)));
    assert!(matches!(db.register_txn(1, 0), Err(Error::Closed)));
    assert!(matches!(
        db.check_unique_pending(b"u", 0),
        Err(Error::Closed)
    ));
    assert!(matches!(db.claim_unique(b"u", 1, 0), Err(Error::Closed)));
    assert!(!db.locked_by_other(b"k", 1));
    assert!(!db.has_conflict(0, b"k"));
    assert!(!db.range_conflicted(0));
    db.unregister_txn(1);
    db.truncate_unique_pending(1, 0);
    db.note_write_conflict();
    let st = db.table_stats();
    assert!(st.num_files == 0 && st.num_entries == 0 && st.total_bytes == 0);
    let _ = db.get_metrics();
    assert_eq!(db.next_txn_id(), 0);
}

#[test]
fn invalid_range_key_does_not_poison_wal() {
    let dir = TempDir::new("badrk");
    let opts = Options::for_tests();
    let db = open_in(&dir, opts.clone());
    db.set(b"k", b"v").unwrap();
    assert_eq!(
        db.range_key_set(b"z", b"a", b"@1", b"rv"),
        Err(Error::EmptyRange)
    );
    let mut b = Batch::new();
    b.range_key_unset(b"b", b"a", b"@1");
    assert_eq!(db.apply(&mut b), Err(Error::EmptyRange));
    let mut b2 = Batch::new();
    b2.range_key_delete(b"a", b"a");
    assert_eq!(db.apply(&mut b2), Err(Error::EmptyRange));
    assert_eq!(get_str(&db, "k"), ("v".to_string(), true));
    db.close().unwrap();
    let db2 = DB::open(dir.path(), opts).unwrap();
    assert_eq!(get_str(&db2, "k"), ("v".to_string(), true));
    db2.close().unwrap();
}

#[test]
fn stale_wal_replay_does_not_resurrect_merge_operands() {
    let dir = TempDir::new("stalewal");
    let opts = Options::for_tests();
    let db = open_in(&dir, opts.clone());
    db.set(b"k", b"base").unwrap();
    db.flush().unwrap();
    db.merge(b"k", b"m").unwrap();
    db.close().unwrap();
    let db2 = DB::open(dir.path(), opts.clone()).unwrap();
    assert_eq!(get_str(&db2, "k"), ("base,m".to_string(), true));
    db2.flush().unwrap();
    db2.close().unwrap();
    for ent in fs::read_dir(dir.path()).unwrap().flatten() {
        let name = ent.file_name();
        let name = name.to_string_lossy();
        assert!(
            !name.ends_with(".log"),
            "stale WAL left after flush: {}",
            name
        );
    }
    let db3 = DB::open(dir.path(), opts).unwrap();
    assert_eq!(get_str(&db3, "k"), ("base,m".to_string(), true));
    let mut it = db3.new_iter(IterOptions::default()).unwrap();
    it.seek_ge(b"k").unwrap();
    assert!(it.valid());
    assert_eq!(it.value(), b"base,m");
    db3.close().unwrap();
}

#[test]
fn batch_set_and_delete_range_hides_same_batch_set() {
    let dir = TempDir::new("batchrd");
    let db = open_in(&dir, Options::for_tests());
    db.set(b"old", b"1").unwrap();
    db.flush().unwrap();
    let mut b = Batch::new();
    b.set(b"new", b"2");
    b.set(b"old", b"3");
    b.delete_range(b"a", b"z");
    db.apply(&mut b).unwrap();
    assert_eq!(get_str(&db, "new"), (String::new(), false));
    assert_eq!(get_str(&db, "old"), (String::new(), false));
    let mut it = db.new_iter(IterOptions::default()).unwrap();
    it.seek_to_first().unwrap();
    assert!(!it.valid());
    db.flush().unwrap();
    db.compact(None, None).unwrap();
    assert_eq!(get_str(&db, "new"), (String::new(), false));
    assert_eq!(get_str(&db, "old"), (String::new(), false));
    db.close().unwrap();
}

#[test]
fn db_empty_key_iterator_and_seek_lt_nil() {
    let dir = TempDir::new("emptykey");
    let db = open_in(&dir, Options::for_tests());
    db.set(b"", b"empty").unwrap();
    db.set(b"a", b"a").unwrap();
    let mut it = db.new_iter(IterOptions::default()).unwrap();
    it.seek_to_first().unwrap();
    assert!(it.valid());
    assert_eq!(it.key(), b"");
    assert_eq!(it.value(), b"empty");
    it.prev().unwrap();
    assert!(!it.valid());
    it.seek_to_first().unwrap();
    it.next().unwrap();
    assert!(it.valid());
    assert_eq!(it.key(), b"a");
    it.prev().unwrap();
    assert!(it.valid());
    assert_eq!(it.key(), b"");
    // empty upper bound yields no keys
    let mut it2 = db
        .new_iter(IterOptions {
            upper: Some(Vec::new()),
            ..Default::default()
        })
        .unwrap();
    it2.seek_to_first().unwrap();
    assert!(!it2.valid());
    db.close().unwrap();
}

#[test]
fn wal_replay_collision_and_old_wal_cleanup() {
    let dir = TempDir::new("walcollide");
    // Manifest says next_file = 3 while WAL 5.log exists.
    let v = Version::new();
    let buf = v.encode_with_format(3, 0, FormatMajorVersion::FlushableIngest);
    fs::write(dir.child("MANIFEST"), &buf).unwrap();
    fs::write(dir.child("CURRENT"), b"MANIFEST\n").unwrap();
    let mut b = Batch::new();
    b.set(b"k", b"v");
    b.seq = 1;
    let enc = b.encode();
    let wal_path_5 = dir.child("5.log");
    {
        let mut w = WalWriter::new();
        w.add_record(&enc);
        w.sync(wal_path_5.to_str().unwrap()).unwrap();
    }
    let opts = Options::for_tests();
    let db = DB::open(dir.path(), opts.clone()).unwrap();
    assert_eq!(get_str(&db, "k"), ("v".to_string(), true));
    // Fresh WAL number must not collide with replayed 5.log.
    let manifest_state = {
        let g = db.lock_inner();
        (g.next_file, g.wal_num)
    };
    assert!(manifest_state.0 > 5);
    assert!(
        manifest_state.1 > 5,
        "fresh wal_num collided: {:?}",
        manifest_state
    );
    db.set(b"n", b"2").unwrap();
    assert!(dir.child(&format!("{}.log", manifest_state.1)).exists());
    assert!(wal_path_5.exists());
    db.flush().unwrap();
    db.close().unwrap();
    for ent in fs::read_dir(dir.path()).unwrap().flatten() {
        let name = ent.file_name();
        assert!(!name.to_string_lossy().ends_with(".log"));
    }
    let db2 = DB::open(dir.path(), opts).unwrap();
    assert_eq!(get_str(&db2, "k"), ("v".to_string(), true));
    assert_eq!(get_str(&db2, "n"), ("2".to_string(), true));
    db2.close().unwrap();
}

#[test]
fn wal_replay_tolerates_invalid_empty_range_key() {
    let dir = TempDir::new("waltolerate");
    let v = Version::new();
    let buf = v.encode_with_format(2, 0, FormatMajorVersion::FlushableIngest);
    fs::write(dir.child("MANIFEST"), &buf).unwrap();
    fs::write(dir.child("CURRENT"), b"MANIFEST\n").unwrap();
    let mut b = Batch::new();
    b.set(b"k", b"v");
    b.range_key_set(b"z", b"a", b"@1", b"rv");
    b.seq = 1;
    let enc = b.encode();
    let lp = dir.child("1.log");
    let mut w = WalWriter::new();
    w.add_record(&enc);
    w.sync(lp.to_str().unwrap()).unwrap();
    let opts = Options::for_tests();
    let db = DB::open(dir.path(), opts.clone()).unwrap();
    assert_eq!(get_str(&db, "k"), ("v".to_string(), true));
    assert!(db.range_key_lookup(b"z", None).is_none());
    db.close().unwrap();
    let db2 = DB::open(dir.path(), opts).unwrap();
    assert_eq!(get_str(&db2, "k"), ("v".to_string(), true));
    db2.close().unwrap();
}

#[test]
fn db_transaction_hooks_and_atomic_commit() {
    let dir = TempDir::new("txnhooks");
    let db = open_in(&dir, Options::for_tests());
    assert_eq!(db.next_txn_id(), 1);
    assert_eq!(db.next_txn_id(), 2);
    db.set(b"a", b"0").unwrap();
    db.register_txn(3, 1).unwrap();
    db.set(b"a", b"new").unwrap();
    assert!(db.has_conflict(1, b"a"));
    assert!(!db.has_conflict(2, b"a"));
    db.try_lock(b"k", 3).unwrap();
    assert!(db.locked_by_other(b"k", 4));
    assert!(!db.locked_by_other(b"k", 3));
    assert_eq!(db.try_lock(b"k", 4), Err(Error::LockConflict));
    db.claim_unique(b"u", 3, 0).unwrap();
    assert_eq!(db.check_unique_pending(b"u", 4), Err(Error::LockConflict));
    db.unregister_txn(3);
    assert!(!db.locked_by_other(b"k", 4));
    db.check_unique_pending(b"u", 4).unwrap();
    db.claim_unique(b"u", 4, 7).unwrap();
    db.truncate_unique_pending(4, 7);
    db.check_unique_pending(b"u", 5).unwrap();

    // Recent writes / range conflicts / commit_txn atomicity.
    db.register_txn(10, 2).unwrap();
    db.delete_range(b"x", b"z").unwrap();
    assert!(db.range_conflicted(2));
    let before_conflicts = db.get_metrics().write_conflicts;
    let mut cb = Batch::new();
    cb.set(b"w", b"1");
    let req = TxnCommitRequest {
        begin_seq: 2,
        batch: cb,
        write_keys: vec![b"w".to_vec()],
        read_keys: Vec::new(),
        read_prefixes: Vec::new(),
        fence_prefixes: Vec::new(),
        schemas: Vec::new(),
        check_range: true,
    };
    assert_eq!(db.commit_txn(req), Err(Error::TxnConflict));
    assert_eq!(get_metrics_conflicts(&db), before_conflicts + 1);
    assert_eq!(get_str(&db, "w"), (String::new(), false));

    // Success path with schema check.
    db.set(b"cat", b"v1").unwrap();
    let snap = db.new_snapshot().unwrap();
    let begin = snap.seq;
    let mut sb = Batch::new();
    sb.set(b"committed", b"yes");
    let req = TxnCommitRequest {
        begin_seq: begin,
        batch: sb,
        write_keys: vec![b"committed".to_vec()],
        read_keys: Vec::new(),
        read_prefixes: Vec::new(),
        fence_prefixes: Vec::new(),
        schemas: vec![TxnSchemaCheck {
            key: b"cat".to_vec(),
            value: Some(b"v1".to_vec()),
        }],
        check_range: true,
    };
    db.commit_txn(req).unwrap();
    assert_eq!(get_str(&db, "committed"), ("yes".to_string(), true));
    // Stale schema value conflicts.
    let mut sb2 = Batch::new();
    sb2.set(b"committed2", b"no");
    let req2 = TxnCommitRequest {
        begin_seq: begin,
        batch: sb2,
        write_keys: vec![b"committed2".to_vec()],
        read_keys: Vec::new(),
        read_prefixes: Vec::new(),
        fence_prefixes: Vec::new(),
        schemas: vec![TxnSchemaCheck {
            key: b"cat".to_vec(),
            value: Some(b"stale".to_vec()),
        }],
        check_range: false,
    };
    assert_eq!(db.commit_txn(req2), Err(Error::TxnConflict));
    assert_eq!(get_str(&db, "committed2"), (String::new(), false));

    // Read-key and fence-prefix conflict checks.
    db.register_txn(11, 0).unwrap();
    db.set(b"tbl/1", b"row").unwrap();
    let mut rb = Batch::new();
    rb.set(b"other", b"x");
    let req3 = TxnCommitRequest {
        begin_seq: 0,
        batch: rb,
        write_keys: vec![b"other".to_vec()],
        read_keys: vec![b"tbl/1".to_vec()],
        read_prefixes: Vec::new(),
        fence_prefixes: Vec::new(),
        schemas: Vec::new(),
        check_range: false,
    };
    assert_eq!(db.commit_txn(req3), Err(Error::TxnConflict));
    let mut fb = Batch::new();
    fb.set(b"other2", b"x");
    let req4 = TxnCommitRequest {
        begin_seq: 0,
        batch: fb,
        write_keys: vec![b"other2".to_vec()],
        read_keys: Vec::new(),
        read_prefixes: Vec::new(),
        fence_prefixes: vec![b"tbl/".to_vec()],
        schemas: Vec::new(),
        check_range: false,
    };
    assert_eq!(db.commit_txn(req4), Err(Error::TxnConflict));
    db.unregister_txn(10);
    db.unregister_txn(11);

    let c0 = db.get_metrics().write_conflicts;
    db.note_write_conflict();
    assert_eq!(db.get_metrics().write_conflicts, c0 + 1);
    let vm0 = db.get_metrics().vec_index_scans;
    db.note_vector_scan(5);
    let m = db.get_metrics();
    assert_eq!(m.vec_index_scans, vm0 + 1);
    assert!(m.vec_candidates >= 5);
    assert!(db.now_ns() > 0);
    drop(snap);
    db.close().unwrap();
}

fn get_metrics_conflicts(db: &DB) -> u64 {
    db.get_metrics().write_conflicts
}

#[test]
fn zig_db_fixture_opens_and_reads() {
    let dir = TempDir::new("zigdb");
    let dst = dir.child("zigdb");
    let src = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../testdata/zigdb");
    copy_tree(&src, &dst);
    let mut opts = Options::for_tests();
    opts.blob_threshold_bytes = 24;
    let db = DB::open(&dst, opts).unwrap();
    for (k, want) in [
        ("alpha", "later"),
        ("beta", "two,m1,m2"),
        ("gamma", "three"),
        ("zeta", "six"),
        ("long", "abcdefghijklmnopqrstuvwxyz-0123456789"),
    ] {
        assert_eq!(get_str(&db, k), (want.to_string(), true), "key {}", k);
    }
    for k in ["delta", "epsilon"] {
        assert_eq!(db.get(k.as_bytes()), Err(Error::NotFound));
    }
    db.check_levels().unwrap();
    let mut it = db.new_iter(IterOptions::default()).unwrap();
    let mut keys = Vec::new();
    it.seek_to_first().unwrap();
    while it.valid() {
        keys.push(String::from_utf8_lossy(it.key()).into_owned());
        it.next().unwrap();
    }
    assert!(it.err().is_none());
    assert_eq!(keys.first().map(|s| s.as_str()), Some("alpha"));
    db.close().unwrap();
}

#[test]
fn db_corrupt_wal_tail_and_corrupt_sst_do_not_panic() {
    let dir = TempDir::new("hostile");
    let opts = Options::for_tests();
    let db = open_in(&dir, opts.clone());
    db.set(b"k", b"v").unwrap();
    db.close().unwrap();
    // Append garbage to WAL tail; replay must stop cleanly.
    let wal = dir.child("1.log");
    assert!(wal.exists());
    let mut f = fs::OpenOptions::new().append(true).open(&wal).unwrap();
    let _ = f.write_all(&[0xffu8; 64]);
    drop(f);
    let db2 = DB::open(dir.path(), opts.clone()).unwrap();
    assert_eq!(get_str(&db2, "k"), ("v".to_string(), true));
    db2.flush().unwrap();
    let sp = sst_files(dir.path()).pop().unwrap();
    let num: u64 = sp.file_stem().unwrap().to_str().unwrap().parse().unwrap();
    db2.close().unwrap();
    // Corrupt the SST data region; Get must return an error (no panic).
    let mut data = fs::read(&sp).unwrap();
    let n = data.len();
    if n > 40 {
        data[n / 2] ^= 0xff;
        fs::write(dir.child(&format!("{}.sst", num)), &data).unwrap();
    }
    let db3 = DB::open(dir.path(), opts).unwrap();
    match db3.get(b"k") {
        Ok(v) => {
            // Corrupting may still land in unused/padding; check levels catches it.
            assert_eq!(v, b"v");
        }
        Err(Error::Corruption) => {}
        Err(e) => panic!("unexpected error: {:?}", e),
    }
    let _ = db3.close();
}

#[test]
fn db_corrupt_manifest_rejected() {
    let dir = TempDir::new("badmanifest");
    fs::write(dir.child("MANIFEST"), b"not-a-valid-manifest").unwrap();
    fs::write(dir.child("CURRENT"), b"MANIFEST\n").unwrap();
    assert!(matches!(
        DB::open(dir.path(), Options::for_tests()),
        Err(Error::Corruption)
    ));
}

#[test]
fn db_ingest_stats_disk_usage_and_ingest_and_excise() {
    let dir = TempDir::new("adminmore");
    let opts = Options::for_tests();
    let db = open_in(&dir, opts.clone());
    db.set(b"local", b"1").unwrap();
    db.flush().unwrap();
    assert_eq!(get_str(&db, "local"), ("1".to_string(), true));
    let infos = db.sstables().unwrap();
    assert!(!infos.is_empty());
    let cached = db.get_cached_reader(infos[0].file_num).unwrap();
    // `sstables()` now reads the sidecar without forcing the file-backed
    // reader to decode entries; this test explicitly asks for the entry count.
    cached.ensure_entries().unwrap();
    assert!(cached.num_entries() > 0);
    let disk = db.disk_space_usage().unwrap();
    assert!(disk > 0);
    let est = db.estimate_disk_usage(b"a", b"z").unwrap();
    assert!(est > 0);
    assert_eq!(
        est,
        db.estimate_disk_usage_by_backing_type(b"a", b"z").unwrap()
    );
    let metrics = db.get_metrics();
    assert!(metrics.keys_written >= 1 && metrics.keys_read >= 1);
    assert!(metrics.flushes >= 1);
    assert!(metrics.live_sst_files >= 1);

    let mut tb = TableBuilder::new(256);
    tb.add(&enc_key(b"ext", 1, Kind::SET), b"ernal").unwrap();
    let img = tb.finish().unwrap();
    let ext = dir.child("external.sst");
    fs::write(&ext, &img).unwrap();
    let path1 = ext.to_string_lossy().into_owned();
    let stats = db.ingest_with_stats(std::slice::from_ref(&path1)).unwrap();
    assert_eq!(stats.files, 1);
    assert!(stats.bytes > 0);
    assert_eq!(get_str(&db, "ext"), ("ernal".to_string(), true));
    assert!(matches!(
        db.ingest(&[dir
            .child("does-not-exist.sst")
            .to_string_lossy()
            .into_owned()]),
        Err(Error::Io { .. })
    ));

    let mut tb2 = TableBuilder::new(256);
    tb2.add(&enc_key(b"k9", 1, Kind::SET), b"nine").unwrap();
    let img2 = tb2.finish().unwrap();
    let ext2 = dir.child("external2.sst");
    fs::write(&ext2, &img2).unwrap();
    db.ingest_and_excise(
        &[ext2.to_string_lossy().into_owned()],
        Some(ExciseSpan {
            start: b"ext".to_vec(),
            end: b"f".to_vec(),
        }),
    )
    .unwrap();
    assert_eq!(get_str(&db, "ext"), (String::new(), false));
    assert_eq!(get_str(&db, "k9"), ("nine".to_string(), true));
    assert_eq!(get_str(&db, "local"), ("1".to_string(), true));
    let m2 = db.get_metrics();
    assert!(m2.ingests >= 2);
    assert!(m2.excises >= 1);
    db.close().unwrap();
}

#[test]
fn db_commit_txn_concurrent_atomic() {
    let dir = TempDir::new("txnrace");
    let db = open_in(&dir, Options::for_tests());
    db.set(b"init", b"0").unwrap();
    let snap = db.new_snapshot().unwrap();
    let begin = snap.seq;
    drop(snap);
    db.register_txn(100, begin).unwrap();
    let barrier = Arc::new(std::sync::Barrier::new(3));
    let mut handles = Vec::new();
    for val in [b"one".as_slice(), b"two".as_slice()] {
        let db = db.clone();
        let barrier = barrier.clone();
        let val = val.to_vec();
        handles.push(std::thread::spawn(move || {
            let mut b = Batch::new();
            b.set(b"race", &val);
            let req = TxnCommitRequest {
                begin_seq: begin,
                batch: b,
                write_keys: vec![b"race".to_vec()],
                read_keys: Vec::new(),
                read_prefixes: Vec::new(),
                fence_prefixes: Vec::new(),
                schemas: Vec::new(),
                check_range: false,
            };
            barrier.wait();
            db.commit_txn(req)
        }));
    }
    let before_conflicts = db.get_metrics().write_conflicts;
    barrier.wait();
    let results: Vec<Result<()>> = handles.into_iter().map(|h| h.join().unwrap()).collect();
    let ok_count = results.iter().filter(|r| r.is_ok()).count();
    let conflict_count = results
        .iter()
        .filter(|r| matches!(r, Err(Error::TxnConflict)))
        .count();
    assert_eq!(ok_count, 1, "results={:?}", results);
    assert_eq!(conflict_count, 1);
    assert_eq!(db.get_metrics().write_conflicts, before_conflicts + 1);
    let (v, ok) = get_str(&db, "race");
    assert!(ok && (v == "one" || v == "two"));
    db.unregister_txn(100);
    db.close().unwrap();
}

#[test]
fn db_external_iter_resolves_blobs() {
    let dir = TempDir::new("extblob");
    let mut opts = Options::for_tests();
    opts.blob_threshold_bytes = 16;
    let db = open_in(&dir, opts);
    let big = vec![b'q'; 96];
    db.set(b"big", &big).unwrap();
    db.flush().unwrap();
    let files = sst_files(dir.path());
    assert_eq!(files.len(), 1);
    let paths = vec![files[0].to_string_lossy().into_owned()];
    let mut it = db
        .new_external_iter(&paths, IterOptions::default())
        .unwrap();
    it.seek_to_first().unwrap();
    assert!(it.valid());
    assert_eq!(it.key(), b"big");
    assert_eq!(it.value(), big.as_slice());
    db.close().unwrap();
}

#[test]
fn db_store_adapter_roundtrip() {
    use crate::kvstore::{store_del, store_put, KvStore, Write};
    let dir = TempDir::new("dbstore");
    let db = open_in(&dir, Options::for_tests());
    let store = DbStore::from_db(&db);
    let store_trait: &dyn KvStore = &store;
    store_put(store_trait, b"a", b"1").unwrap();
    store_put(store_trait, b"b", b"").unwrap();
    store_put(store_trait, b"ab", b"2").unwrap();
    assert_eq!(store_trait.get(b"a").unwrap(), Some(b"1".to_vec()));
    assert_eq!(store_trait.get(b"b").unwrap(), Some(Vec::new()));
    assert_eq!(store.get(b"missing").unwrap(), None);
    store
        .apply(&[
            Write {
                key: b"a".to_vec(),
                value: None,
            },
            Write {
                key: b"c".to_vec(),
                value: Some(Vec::new()),
            },
        ])
        .unwrap();
    assert_eq!(store.get(b"a").unwrap(), None);
    assert_eq!(store.get(b"c").unwrap(), Some(Vec::new()));
    let all = store.scan(&[]).unwrap();
    let keys: Vec<Vec<u8>> = all.iter().map(|k| k.key.clone()).collect();
    assert_eq!(keys, vec![b"ab".to_vec(), b"b".to_vec(), b"c".to_vec()]);
    let pref = store.scan(b"a").unwrap();
    assert_eq!(pref.len(), 1);
    assert_eq!(pref[0].key, b"ab");
    let page = store.scan_page(&[], Some(b"a"), 2).unwrap();
    assert_eq!(page.len(), 2);
    assert_eq!(page[0].key, b"ab");
    assert_eq!(page[1].key, b"b");
    assert!(matches!(
        store.scan_page(&[], None, 0),
        Err(Error::BadLimit)
    ));
    store_del(store_trait, b"ab").unwrap();
    assert_eq!(store.get(b"ab").unwrap(), None);
    let from_fn = from_db(&db);
    assert_eq!(from_fn.get(b"b").unwrap(), Some(Vec::new()));
    assert_eq!(FromDb::from_db(&db).get(b"c").unwrap(), Some(Vec::new()));
    db.close().unwrap();
}

#[test]
fn db_range_key_survives_wal_removal_without_close() {
    let dir = TempDir::new("keyspan-durable");
    let mut opts = Options::for_tests();
    opts.memtable_size_bytes = 1024;
    let db = open_in(&dir, opts.clone());
    db.range_key_set(b"a", b"z", b"@1", b"v").unwrap();
    let big = vec![b'x'; 4096];
    db.set(b"big", &big).unwrap();
    assert!(
        !dir.child("1.log").exists(),
        "flushed WAL should be removed"
    );
    assert!(dir.child("RANGEKEYS").exists());
    assert!(!dir.child("RANGEKEYS.tmp").exists());
    // Drop without close(): the in-memory state vanishes as in a crash.
    drop(db);

    let reopened = DB::open(dir.path(), opts).unwrap();
    let rk = reopened
        .range_key_lookup(b"m", None)
        .expect("range key sidecar must be durable before WAL removal");
    assert_eq!(rk.value, b"v");
    assert_eq!(reopened.get(b"big").unwrap(), big);
    reopened.close().unwrap();
}

#[test]
fn db_corrupt_keyspan_sidecars_fail_open_loudly() {
    for (side, mode) in [
        ("RANGEDELS", "truncate"),
        ("RANGEKEYS", "trailing"),
        ("RANGEKEYS", "empty"),
    ] {
        let dir = TempDir::new("keyspan-corrupt");
        let db = open_in(&dir, Options::for_tests());
        db.delete_range(b"b", b"d").unwrap();
        db.range_key_set(b"b", b"d", b"@s", b"v").unwrap();
        db.close().unwrap();

        let path = dir.child(side);
        let mut data = fs::read(&path).unwrap();
        assert!(data.len() > 4, "{side} should contain one record");
        match mode {
            "truncate" => {
                data.pop();
            }
            "trailing" => data.push(0),
            "empty" => data.clear(),
            _ => unreachable!(),
        }
        fs::write(&path, data).unwrap();
        let err = match DB::open(dir.path(), Options::for_tests()) {
            Ok(db) => {
                let _ = db.close();
                panic!("corrupt {side} ({mode}) must not open silently");
            }
            Err(e) => e,
        };
        assert_eq!(err, Error::Corruption, "side={side} mode={mode}");
    }
}

#[test]
fn db_checkpoint_fails_when_live_blob_missing() {
    let dir = TempDir::new("checkpoint-blob");
    let mut opts = Options::for_tests();
    opts.blob_threshold_bytes = 16;
    let db = open_in(&dir, opts);
    db.set(b"k", &[b'v'; 64]).unwrap();
    db.flush().unwrap();
    let blob_path = fs::read_dir(dir.path())
        .unwrap()
        .flatten()
        .map(|e| e.path())
        .find(|p| {
            p.file_name()
                .and_then(|n| n.to_str())
                .is_some_and(|n| n.starts_with("BLOB-") && n.ends_with(".blob"))
        })
        .expect("blob file");
    fs::remove_file(&blob_path).unwrap();
    let dst = dir.child("checkpoint");
    let err = db.checkpoint(&dst).unwrap_err();
    assert_eq!(err, Error::Corruption);
    db.close().unwrap();
}
