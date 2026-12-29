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
