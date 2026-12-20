use std::fs;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

use furnacedb_kv as kv;

use crate::{render_vec, Error, ResultSet, Value, SQL};

static COUNTER: AtomicU64 = AtomicU64::new(0);

/// Per-test temporary directory with deterministic unique name and Drop cleanup.
pub struct TempDir {
    pub path: PathBuf,
}

impl TempDir {
    pub fn new() -> TempDir {
        let n = COUNTER.fetch_add(1, Ordering::SeqCst);
        let pid = std::process::id();
        let path = std::env::temp_dir().join(format!("furnacedb-sql-test-{pid}-{n}"));
        let _ = fs::remove_dir_all(&path);
        fs::create_dir_all(&path).expect("create test temp dir");
        TempDir { path }
    }

    pub fn path(&self) -> &Path {
        &self.path
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.path);
    }
}

/// Test database handle holding its own temp directory; closes and cleans up.
pub struct TestDb {
    pub _dir: TempDir,
    pub db: kv::DB,
}

impl TestDb {
    pub fn new() -> TestDb {
        let dir = TempDir::new();
        let db = kv::DB::open(&dir.path, kv::Options::for_tests()).expect("kv open");
        TestDb { _dir: dir, db }
    }
}

impl Drop for TestDb {
    fn drop(&mut self) {
        let _ = self.db.close();
    }
}

pub fn open_test_sql_db() -> TestDb {
    TestDb::new()
}

pub fn grid(rs: &ResultSet) -> Vec<String> {
    let mut out = Vec::with_capacity(rs.rows.len());
    for row in &rs.rows {
        let mut line = String::new();
        for (i, v) in row.iter().enumerate() {
            if i > 0 {
                line.push('|');
            }
            match v {
                Value::Null => line.push_str("NULL"),
                Value::Integer(x) => line.push_str(&x.to_string()),
                Value::Real(x) => line.push_str(&format!("{x}")),
                Value::Text(b) => line.push_str(&String::from_utf8_lossy(b)),
                Value::Blob(b) => {
                    for &c in b {
                        line.push_str(&format!("{:02X}", c));
                    }
                }
                Value::Vec(b) => {
                    let rendered = render_vec(b).expect("RenderVec");
                    line.push_str(&rendered);
                }
            }
        }
        out.push(line);
    }
    out
}

pub fn expect_query(s: &mut SQL, q: &str, want: &[&str]) {
    let rs = match s.query(q) {
        Ok(rs) => rs,
        Err(e) => panic!("Query({q:?}): {e}"),
    };
    let got = grid(&rs);
    if got.len() != want.len() {
        panic!("Query({q:?}) rows = {got:?}, want {want:?}");
    }
    for (i, w) in want.iter().enumerate() {
        if got[i] != *w {
            panic!(
                "Query({q:?}) row[{i}] = {:?}, want {:?} (all={got:?})",
                got[i], w
            );
        }
    }
}

pub fn expect_exec(s: &mut SQL, stmt: &str, want: u64) {
    match s.exec(stmt) {
        Ok(got) => {
            if got != want {
                panic!("Exec({stmt:?}) = {got}, want {want}");
            }
        }
        Err(e) => panic!("Exec({stmt:?}): {e}"),
    }
}

pub fn expect_exec_err(s: &mut SQL, stmt: &str, want: Error) {
    match s.exec(stmt) {
        Err(err) => {
            if err != want {
                panic!("Exec({stmt:?}) error = {err:?}, want {want:?}");
            }
        }
        Ok(n) => panic!("Exec({stmt:?}) unexpectedly succeeded with {n}"),
    }
}

pub fn expect_query_err(s: &mut SQL, stmt: &str, want: Error) {
    match s.query(stmt) {
        Err(err) => {
            if err != want {
                panic!("Query({stmt:?}) error = {err:?}, want {want:?}");
            }
        }
        Ok(rs) => panic!("Query({stmt:?}) unexpectedly succeeded with {rs:?}"),
    }
}

/// Simple deterministic xorshift for hostile-garbage fuzz-style tests.
pub struct Rng64 {
    s: u64,
}

impl Rng64 {
    pub fn new(seed: u64) -> Rng64 {
        Rng64 { s: seed }
    }

    pub fn next_u64(&mut self) -> u64 {
        let mut x = self.s;
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        self.s = x;
        x
    }

    pub fn intn(&mut self, n: usize) -> usize {
        (self.next_u64() % n as u64) as usize
    }
}
