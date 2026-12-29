//! Throughput benchmarks: plain KV `bench` and deterministic vector `vecbench`.
//! `vecbench` runs in an isolated scratch directory so it never overwrites or
//! fails on a user-provided database path, and it reports metric deltas rather
//! than lifetime totals.

mod go_rand;

use std::fs;
use std::io::Write;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Instant;

use furnacedb_sql::{self as sql, SQL};

use crate::format::{format_g, write_str};
use crate::session::DbSession;
use crate::CliError;
use go_rand::GoRand;

pub(crate) fn bench(dir: &str, n: usize, out: &mut dyn Write) -> Result<(), CliError> {
    let session = DbSession::open(dir)?;
    let db = session.db();
    let t0 = Instant::now();
    for i in 0..n {
        let k = format!("bench-{i:08}");
        db.set(k.as_bytes(), b"bench-value-padding-1234567890")?;
    }
    let t1 = Instant::now();
    for i in 0..n {
        let k = format!("bench-{i:08}");
        match db.get(k.as_bytes()) {
            Ok(_) | Err(furnacedb_kv::Error::NotFound) => {}
            Err(e) => return Err(CliError::Kv(e)),
        }
    }
    let t2 = Instant::now();
    let nn = n.max(1) as u128;
    let w_ns = (t1 - t0).as_nanos();
    let r_ns = (t2 - t1).as_nanos();
    let text = format!(
        "writes: {n} ops in {w_ns}ns ({}ns/op)\nreads: {n} ops in {r_ns}ns ({}ns/op)\n",
        w_ns / nn,
        r_ns / nn
    );
    session.finish()?;
    write_str(out, &text)
}

struct ScratchDir {
    path: PathBuf,
}

impl ScratchDir {
    fn new(base: &str) -> Self {
        static NEXT: AtomicU64 = AtomicU64::new(1);
        let id = NEXT.fetch_add(1, Ordering::Relaxed);
        let path = PathBuf::from(format!("{base}.vecbench-{}-{id}", std::process::id()));
        Self { path }
    }

    fn as_str(&self) -> Result<&str, CliError> {
        self.path
            .to_str()
            .ok_or_else(|| CliError::Message("non-UTF-8 scratch path".into()))
    }
}

impl Drop for ScratchDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.path);
    }
}

pub(crate) fn vecbench(dir: &str, n: usize, out: &mut dyn Write) -> Result<(), CliError> {
    const DIMS: usize = 8;
    const LISTS: usize = 8;
    const K: usize = 10;
    const NQ: usize = 20;
    let scratch = ScratchDir::new(dir);
    let session = DbSession::open(scratch.as_str()?)?;
    let db = session.db();
    let mut s = SQL::new(db.clone());
    s.exec("CREATE TABLE docs (id INTEGER PRIMARY KEY, emb VECTOR(8));")?;
    let mut rng = GoRand::new(0xBE4C4);
    let mut cents = [[0f32; 8]; 8];
    for (ci, c) in cents.iter_mut().enumerate() {
        c[ci % 8] = 10.0;
    }
    let mut inserted = 0usize;
    while inserted < n {
        let mut sb = String::from("INSERT INTO docs VALUES ");
        let batch = (n - inserted).min(200);
        for b in 0..batch {
            if b > 0 {
                sb.push_str(", ");
            }
            let c = &cents[rng.intn(8)];
            sb.push_str(&format!("({}, '[", inserted + b));
            for (j, cv) in c.iter().enumerate() {
                if j > 0 {
                    sb.push_str(", ");
                }
                let v = (*cv + (rng.float32() - 0.5)) as f64;
                sb.push_str(&format_g(v));
            }
            sb.push_str("]')");
        }
        sb.push(';');
        s.exec(&sb)?;
        inserted += batch;
    }
    let mut probes = Vec::with_capacity(NQ);
    for _ in 0..NQ {
        let mut sb = String::from("[");
        for j in 0..DIMS {
            if j > 0 {
                sb.push_str(", ");
            }
            sb.push_str(&format_g(rng.float64() * 20.0 - 10.0));
        }
        sb.push(']');
        probes.push(sb);
    }
    let mut baseline: Vec<Vec<i64>> = Vec::with_capacity(NQ);
    let t0 = Instant::now();
    for p in &probes {
        let rs = s.query(&format!(
            "SELECT id FROM docs ORDER BY l2_distance(emb, '{p}') LIMIT {K};"
        ))?;
        let ids: Vec<i64> = rs
            .rows
            .iter()
            .map(|row| match &row[0] {
                sql::Value::Integer(x) => *x,
                _ => 0,
            })
            .collect();
        baseline.push(ids);
    }
    let t1 = Instant::now();
    s.exec("CREATE VECTOR INDEX iv ON docs (emb) LISTS 8;")?;
    let before = db.get_metrics();
    let mut hits = 0i64;
    let mut denom = 0i64;
    let t2 = Instant::now();
    for (qi, p) in probes.iter().enumerate() {
        let got = baseline[qi].len().min(K);
        denom += got as i64;
        let rs = s.query(&format!(
            "SELECT id FROM docs ORDER BY l2_distance(emb, '{p}') LIMIT {K};"
        ))?;
        for row in &rs.rows {
            let id = match &row[0] {
                sql::Value::Integer(x) => *x,
                _ => 0,
            };
            if baseline[qi].contains(&id) {
                hits += 1;
            }
        }
    }
    let t3 = Instant::now();
    let after = db.get_metrics();
    let scan_delta = after.vec_index_scans.saturating_sub(before.vec_index_scans);
    if scan_delta < NQ as u64 {
        return Err(CliError::Message("vector index unused".to_string()));
    }
    let cand_delta = after.vec_candidates.saturating_sub(before.vec_candidates);
    let exact_us = (t1 - t0).as_micros() / NQ as u128;
    let ivf_us = (t3 - t2).as_micros() / NQ as u128;
    let recall = hits as f64 / denom.max(1) as f64;
    let text = format!(
        "n,dims,lists,k,queries,recall_at_k,exact_us_per_q,ivf_us_per_q,candidates_per_q\n{n},{DIMS},{LISTS},{K},{NQ},{recall:.4},{exact_us},{ivf_us},{}\n",
        cand_delta / scan_delta
    );
    drop(s);
    session.finish()?;
    write_str(out, &text)
}
