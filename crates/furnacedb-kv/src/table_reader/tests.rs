use super::*;
use crate::compression::Compression;
use crate::keys::{encode_key, Kind};
use crate::sstable::TableBuilder;

fn build_sample_table(block_size: usize, comp: Compression) -> Vec<u8> {
    let mut b = TableBuilder::with_compression(block_size, comp);
    let entries = [
        ("a", 3u64, "va3"),
        ("a", 2, "va2"),
        ("b", 2, "vb2"),
        ("c", 1, "vc1"),
        ("d", 5, "vd5"),
        ("d", 4, "vd4"),
    ];
    for (k, s, v) in entries {
        b.add(&encode_key(k.as_bytes(), s, Kind::SET), v.as_bytes())
            .unwrap();
    }
    b.finish().unwrap()
}

fn temp_dir(name: &str) -> PathBuf {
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
fn sstable_builder_reader_all_codecs() {
    for comp in [
        Compression::None,
        Compression::Snappy,
        Compression::Lz4,
        Compression::Zstd,
    ] {
        let data = build_sample_table(64, comp);
        let r = open_table_reader(&data).unwrap();
        assert!(!r.index().is_empty());
        assert_eq!(r.num_entries(), 0);
        r.ensure_entries().unwrap();
        assert_eq!(r.num_entries(), 6);
        assert_eq!(r.get(b"a", u64::MAX).unwrap(), b"va3");
        assert_eq!(r.get(b"a", 2).unwrap(), b"va2");
        assert_eq!(r.get(b"zzz", u64::MAX), Err(Error::NotFound));
        let st = r.stats().unwrap();
        assert_eq!(st.num_entries, 6);
        assert!(st.data_bytes > 0);
        assert_eq!(st.file_bytes, data.len());
        assert_eq!(st.smallest_user, b"a");
        assert_eq!(st.largest_user, b"d");
    }
}

#[test]
fn sstable_block_iterator_memory_and_file() {
    let data = build_sample_table(64, Compression::Snappy);
    let dir = temp_dir("tbl");
    let path = dir.join("t.sst");
    std::fs::write(&path, &data).unwrap();
    let mem_r = open_table_reader(&data).unwrap();
    let file_r = open_table_reader_file(&path).unwrap();
    let oracle = open_table_reader(&data).unwrap();
    oracle.ensure_entries().unwrap();
    let all = oracle.entries().unwrap();
    for (name, r) in [("mem", &mem_r), ("file", &file_r)] {
        let mut it = r.block_iterator();
        it.seek_to_first().unwrap();
        let mut i = 0usize;
        while it.valid() {
            assert!(i < all.len());
            assert_eq!(it.key(), all[i].enc_key.as_slice(), "{name} fwd {i}");
            i += 1;
            it.next().unwrap();
        }
        assert_eq!(i, all.len(), "{name}");
        it.seek_to_last().unwrap();
        let mut i = all.len() as isize - 1;
        while it.valid() {
            assert_eq!(it.key(), all[i as usize].enc_key.as_slice());
            i -= 1;
            it.prev().unwrap();
        }
        assert_eq!(i, -1);
        for (idx, e) in all.iter().enumerate() {
            it.seek_ge(&e.enc_key).unwrap();
            assert!(it.valid());
            assert_eq!(it.key(), e.enc_key.as_slice());
            it.seek_lt(&e.enc_key).unwrap();
            if idx == 0 {
                assert!(!it.valid());
            } else {
                assert!(it.valid());
                assert_eq!(it.key(), all[idx - 1].enc_key.as_slice());
            }
        }
        assert!(
            !r.entries_loaded(),
            "{name}: block scan triggered eager decode"
        );
    }
    // Reopen clones both memory and file readers.
    assert_eq!(mem_r.reopen().unwrap().get(b"b", u64::MAX).unwrap(), b"vb2");
    assert_eq!(
        file_r.reopen().unwrap().get(b"b", u64::MAX).unwrap(),
        b"vb2"
    );
    // TableIterator full scan.
    let mut ti = mem_r.new_iterator().unwrap();
    ti.seek_to_first();
    assert!(ti.valid());
    assert_eq!(ti.key(), all[0].enc_key.as_slice());
    ti.seek_to_last();
    assert_eq!(ti.key(), all[all.len() - 1].enc_key.as_slice());
    ti.prev();
    assert!(ti.valid());
    ti.seek_ge(&all[2].enc_key);
    assert_eq!(ti.key(), all[2].enc_key.as_slice());
    ti.seek_lt(&all[2].enc_key);
    assert_eq!(ti.key(), all[1].enc_key.as_slice());
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn file_reader_concurrent_positional_reads_are_independent() {
    let data = build_sample_table(64, Compression::Snappy);
    let dir = temp_dir("pread");
    let path = dir.join("t.sst");
    std::fs::write(&path, &data).unwrap();
    let reader = open_table_reader_file(&path).unwrap();
    std::thread::scope(|scope| {
        for _ in 0..4 {
            let r = reader.clone();
            scope.spawn(move || {
                for _ in 0..25 {
                    assert_eq!(r.get(b"a", u64::MAX).unwrap(), b"va3");
                    assert_eq!(r.get(b"a", 2).unwrap(), b"va2");
                    assert_eq!(r.get(b"b", u64::MAX).unwrap(), b"vb2");
                    assert_eq!(r.get(b"d", 4).unwrap(), b"vd4");
                    assert_eq!(r.get(b"zzz", u64::MAX), Err(Error::NotFound));
                    let mut it = r.block_iterator();
                    it.seek_to_first().unwrap();
                    let mut n = 0usize;
                    while it.valid() {
                        n += 1;
                        it.next().unwrap();
                    }
                    assert_eq!(n, 6);
                }
            });
        }
    });
    let _ = std::fs::remove_dir_all(&dir);
}

#[cfg(target_os = "linux")]
#[test]
fn table_reader_reopen_survives_unlink_on_linux() {
    let data = build_sample_table(64, Compression::Snappy);
    let dir = temp_dir("reopenunlink");
    let path = dir.join("gone.sst");
    std::fs::write(&path, &data).unwrap();
    let reader = open_table_reader_file(&path).unwrap();
    std::fs::remove_file(&path).unwrap();
    // Existing handle remains readable, and clones can reopen through the
    // live fd even with no pathname left on disk.
    assert_eq!(reader.get(b"b", u64::MAX).unwrap(), b"vb2");
    let reopened = reader.reopen().unwrap();
    assert_eq!(reopened.get(b"b", u64::MAX).unwrap(), b"vb2");
    let mut it = reopened.reopen().unwrap().block_iterator();
    it.seek_to_first().unwrap();
    assert!(it.valid());
    assert!(it.key().starts_with(b"a"));
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn sstable_chain_merge_and_shadow() {
    let mut tb = TableBuilder::new(64);
    for (k, seq, kind, v) in [
        ("b", 3u64, Kind::MERGE, "m3"),
        ("b", 2, Kind::SET, "b2"),
        ("c", 4, Kind::DEL, ""),
        ("c", 1, Kind::SET, "c1"),
        ("m", 3, Kind::MERGE, "m2"),
        ("m", 2, Kind::MERGE, "m1"),
        ("r", 1, Kind::SET, ""),
    ] {
        tb.add(&encode_key(k.as_bytes(), seq, kind), v.as_bytes())
            .unwrap();
    }
    let data = tb.finish().unwrap();
    let r = open_table_reader(data).unwrap();
    assert_eq!(r.get(b"b", u64::MAX).unwrap(), b"b2,m3");
    assert_eq!(r.get(b"b", 2).unwrap(), b"b2");
    assert_eq!(r.get(b"c", u64::MAX), Err(Error::NotFound));
    assert!(r.is_shadowed(b"c", u64::MAX).unwrap());
    assert!(!r.is_shadowed(b"b", u64::MAX).unwrap());
    // Unterminated merge-only chain.
    let chain = r.get_chain(b"m", u64::MAX).unwrap().unwrap();
    assert!(!chain.terminated);
    assert_eq!(chain.merges, vec![b"m2".to_vec(), b"m1".to_vec()]);
    assert_eq!(r.get(b"m", u64::MAX).unwrap(), b"m1,m2");
    // Empty SET is visible as empty.
    assert!(r.may_contain(b"r"));
    assert_eq!(r.get(b"r", u64::MAX).unwrap(), b"");
}

#[test]
fn sstable_hostile_inputs_never_panic() {
    let data = build_sample_table(64, Compression::None);
    for cut in (0..data.len()).step_by(7) {
        if let Ok(r) = open_table_reader(&data[..cut]) {
            let _ = r.ensure_entries();
            let _ = r.get(b"a", u64::MAX);
        }
    }
    assert!(open_table_reader([0u8; 40]).is_err());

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
    let mut valid = TableBuilder::new(256);
    for i in 0..10u64 {
        let uk = format!("hk0{i}");
        valid
            .add(
                &encode_key(uk.as_bytes(), i + 1, Kind::SET),
                format!("hv{i}").as_bytes(),
            )
            .unwrap();
    }
    let valid = valid.finish().unwrap();
    let ctx = open_table_reader(&valid).unwrap();
    ctx.ensure_entries().unwrap();
    assert_eq!(ctx.num_entries(), 10);

    let seed_base = crate::util::test_seed();
    let seed = if seed_base == 0 {
        0x4057113u64
    } else {
        seed_base.wrapping_mul(0x9e37_79b9_7f4a_7c15)
    };
    let mut m = HostileMut { s: seed };
    for _ in 0..200 {
        let img: Vec<u8> = match m.below(4) {
            0 => {
                let cut = m.below(valid.len() + 1);
                valid[..cut].to_vec()
            }
            1 => m.flip(&valid),
            2 => m.garbage(128),
            _ => {
                let cut = m.below(valid.len() + 1);
                let mut v = valid[..cut].to_vec();
                v.extend_from_slice(&m.garbage(32));
                v
            }
        };
        if let Ok(rr) = open_table_reader(&img) {
            let _ = rr.ensure_entries();
            let _ = rr.get(b"hk01", u64::MAX);
            let _ = rr.block_iterator().seek_to_first();
        }
    }
}

#[test]
fn zig_vector_sstables_readable() {
    for name in ["sst_none.bin", "sst_snappy.bin", "sst_lz4.bin"] {
        let path = format!(
            "{}/../../testdata/zigvec/{}",
            env!("CARGO_MANIFEST_DIR"),
            name
        );
        let want = std::fs::read(&path).unwrap();
        let r = open_table_reader(&want).unwrap();
        let v = r.get(b"d", u64::MAX).unwrap();
        assert_eq!(
            v,
            b"d9-long-value-for-compression-compressible-compressible"
        );
        assert_eq!(r.get(b"a", u64::MAX).unwrap(), b"a5");
        assert_eq!(r.get(b"b", u64::MAX).unwrap(), b"b2,m3");
        assert_eq!(r.get(b"c", u64::MAX), Err(Error::NotFound));
    }
}

#[test]
fn block_iterator_clears_key_and_value_when_invalid() {
    let data = build_sample_table(32, Compression::None);
    let r = open_table_reader(&data).unwrap();
    let mut it = r.block_iterator();
    it.seek_to_first().unwrap();
    assert!(it.valid());
    assert!(!it.key().is_empty());
    let mut n = 0;
    while it.valid() {
        n += 1;
        it.next().unwrap();
    }
    assert_eq!(n, 6);
    assert!(!it.valid());
    assert!(it.key().is_empty());
    assert!(it.value().is_empty());
    it.seek_to_first().unwrap();
    it.prev().unwrap();
    assert!(!it.valid());
    assert!(it.key().is_empty());
    assert!(it.value().is_empty());
    let beyond = encode_key(b"zz", 1, Kind::SET);
    it.seek_ge(&beyond).unwrap();
    assert!(!it.valid());
    assert!(it.key().is_empty());
    assert!(it.value().is_empty());
}
