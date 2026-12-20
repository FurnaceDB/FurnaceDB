//! Command-line interface for FurnaceDB (Rust port of `src/main.zig` / Go CLI).
//!
//! The CLI exposes the same thirteen verbs: put/get/delete/scan/compact/
//! checkpoint/ingest/verify/dump/bench/vecbench/check/sql.

use std::fmt;
use std::io::{self, Write};
use std::time::Instant;

mod go_rand;
use go_rand::GoRand;

use furnacedb_kv::{IterOptions, Options, DB};
use furnacedb_sql::{self as sql, SQL};

pub const USAGE: &str = "usage:
  furnacedb put <dir> <key> <value>
  furnacedb get <dir> <key>
  furnacedb delete <dir> <key>
  furnacedb scan <dir> [prefix]
  furnacedb compact <dir> [start] [end]
  furnacedb checkpoint <dir> <dst>
  furnacedb ingest <dir> <file> [file...]
  furnacedb verify <dir>
  furnacedb dump <dir>
  furnacedb bench <dir> [n]
  furnacedb vecbench <dir> [n]
  furnacedb check <dir>
  furnacedb sql <dir> <statement...>";

#[derive(Debug)]
pub enum CliError {
    Usage,
    KeyNotFound,
    Io(io::Error),
    Kv(furnacedb_kv::Error),
    Sql(sql::Error),
    Message(String),
}

impl fmt::Display for CliError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            CliError::Usage => write!(f, "usage"),
            CliError::KeyNotFound => write!(f, "key not found"),
            CliError::Io(e) => write!(f, "{e}"),
            CliError::Kv(e) => write!(f, "{e}"),
            CliError::Sql(e) => write!(f, "{e}"),
            CliError::Message(s) => write!(f, "{s}"),
        }
    }
}

impl std::error::Error for CliError {}

impl From<io::Error> for CliError {
    fn from(e: io::Error) -> Self {
        CliError::Io(e)
    }
}
impl From<furnacedb_kv::Error> for CliError {
    fn from(e: furnacedb_kv::Error) -> Self {
        CliError::Kv(e)
    }
}
impl From<sql::Error> for CliError {
    fn from(e: sql::Error) -> Self {
        CliError::Sql(e)
    }
}

fn open(dir: &str) -> Result<DB, CliError> {
    Ok(DB::open(dir, Options::default())?)
}

fn write_str(out: &mut dyn Write, s: &str) -> Result<(), CliError> {
    out.write_all(s.as_bytes())?;
    Ok(())
}

pub fn run(args: &[String], out: &mut dyn Write) -> Result<(), CliError> {
    if args.len() < 3 {
        return Err(CliError::Usage);
    }
    let cmd = args[1].as_str();
    let dir = args[2].as_str();
    match cmd {
        "put" => {
            if args.len() != 5 {
                return Err(CliError::Usage);
            }
            let db = open(dir)?;
            db.set(args[3].as_bytes(), args[4].as_bytes())?;
            write_str(out, "ok\n")?;
            db.sync_all()?;
            let _ = db.close();
        }
        "get" => {
            if args.len() != 4 {
                return Err(CliError::Usage);
            }
            let db = open(dir)?;
            match db.get(args[3].as_bytes()) {
                Ok(v) => {
                    out.write_all(&v)?;
                    write_str(out, "\n")?;
                }
                Err(furnacedb_kv::Error::NotFound) => {
                    let _ = db.close();
                    return Err(CliError::KeyNotFound);
                }
                Err(e) => {
                    let _ = db.close();
                    return Err(CliError::Kv(e));
                }
            }
            db.sync_all()?;
            let _ = db.close();
        }
        "delete" => {
            if args.len() != 4 {
                return Err(CliError::Usage);
            }
            let db = open(dir)?;
            db.delete(args[3].as_bytes())?;
            write_str(out, "ok\n")?;
            db.sync_all()?;
            let _ = db.close();
        }
        "scan" => {
            if args.len() > 4 {
                return Err(CliError::Usage);
            }
            let prefix = if args.len() == 4 {
                Some(args[3].as_bytes().to_vec())
            } else {
                None
            };
            let db = open(dir)?;
            let mut it = db.new_iter(IterOptions {
                prefix,
                ..IterOptions::default()
            })?;
            it.seek_to_first()?;
            let mut n = 0usize;
            while it.valid() {
                out.write_all(it.key())?;
                out.write_all(b"\t")?;
                out.write_all(it.value())?;
                out.write_all(b"\n")?;
                n += 1;
                it.next()?;
            }
            drop(it);
            eprintln!("info: scanned {n} keys");
            db.sync_all()?;
            let _ = db.close();
        }
        "compact" => {
            if args.len() != 3 && args.len() != 5 {
                return Err(CliError::Usage);
            }
            let db = open(dir)?;
            if args.len() == 5 {
                db.compact(Some(args[3].as_bytes()), Some(args[4].as_bytes()))?;
            } else {
                db.compact(None, None)?;
            }
            write_str(out, "ok\n")?;
            db.sync_all()?;
            let _ = db.close();
        }
        "checkpoint" => {
            if args.len() != 4 {
                return Err(CliError::Usage);
            }
            let db = open(dir)?;
            db.checkpoint(&args[3])?;
            write_str(out, "ok\n")?;
            db.sync_all()?;
            let _ = db.close();
        }
        "ingest" => {
            if args.len() < 4 {
                return Err(CliError::Usage);
            }
            let db = open(dir)?;
            db.ingest(&args[3..])?;
            write_str(out, "ok\n")?;
            db.sync_all()?;
            let _ = db.close();
        }
        "verify" => {
            if args.len() != 3 {
                return Err(CliError::Usage);
            }
            let db = open(dir)?;
            let st = db.check_levels()?;
            write_str(
                out,
                &format!(
                    "ok: {} levels, {} files, {} entries\n",
                    st.levels_checked, st.files_checked, st.entries_checked
                ),
            )?;
            db.sync_all()?;
            let _ = db.close();
        }
        "dump" => {
            if args.len() != 3 {
                return Err(CliError::Usage);
            }
            let db = open(dir)?;
            let infos = db.sstables()?;
            for s in infos {
                write_str(
                    out,
                    &format!(
                        "L{} #{} entries={} bytes={} [{}..{}]\n",
                        s.level,
                        s.file_num,
                        s.num_entries,
                        s.size_bytes,
                        String::from_utf8_lossy(&s.smallest_user),
                        String::from_utf8_lossy(&s.largest_user)
                    ),
                )?;
            }
            db.sync_all()?;
            let _ = db.close();
        }
        "bench" => {
            let n: usize = if args.len() >= 4 {
                match args[3].parse::<i64>() {
                    Ok(v) if v >= 0 => v as usize,
                    _ => return Err(CliError::Usage),
                }
            } else {
                10_000
            };
            let db = open(dir)?;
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
            write_str(
                out,
                &format!(
                    "writes: {n} ops in {w_ns}ns ({}ns/op)\nreads: {n} ops in {r_ns}ns ({}ns/op)\n",
                    w_ns / nn,
                    r_ns / nn
                ),
            )?;
            db.sync_all()?;
            let _ = db.close();
        }
        "vecbench" => {
            let n: usize = if args.len() >= 4 {
                match args[3].parse::<i64>() {
                    Ok(v) if v > 0 && v <= 100_000 => v as usize,
                    _ => return Err(CliError::Usage),
                }
            } else {
                2000
            };
            run_vec_bench(dir, n, out)?;
        }
        "check" => {
            if args.len() != 3 {
                return Err(CliError::Usage);
            }
            let db = open(dir)?;
            let m = db.get_metrics();
            let mut it = db.new_iter(IterOptions::default())?;
            it.seek_to_first()?;
            let mut n = 0usize;
            while it.valid() {
                n += 1;
                it.next()?;
            }
            drop(it);
            write_str(
                out,
                &format!(
                    "keys: {}\nsst_files: {}\nflushes: {}\ncompactions: {}\nformat: {}\n",
                    n,
                    m.live_sst_files,
                    m.flushes,
                    m.compactions,
                    db.format_major_version().name()
                ),
            )?;
            db.sync_all()?;
            let _ = db.close();
        }
        "sql" => {
            if args.len() < 4 {
                return Err(CliError::Usage);
            }
            let stmt = args[3..].join(" ");
            let db = open(dir)?;
            let mut sqldb = SQL::new(db.clone());
            let rs = match sqldb.query(&stmt) {
                Ok(rs) => rs,
                Err(e) => {
                    if is_query_fallback_error(&e) {
                        let cnt = sqldb.exec_script(&stmt)?;
                        write_str(out, &format!("ok: {cnt}\n"))?;
                        drop(sqldb);
                        db.sync_all()?;
                        let _ = db.close();
                        return Ok(());
                    }
                    drop(sqldb);
                    let _ = db.close();
                    return Err(CliError::Sql(e));
                }
            };
            for (i, c) in rs.cols.iter().enumerate() {
                if i > 0 {
                    write_str(out, "|")?;
                }
                out.write_all(c.name.as_bytes())?;
            }
            write_str(out, "\n")?;
            for row in &rs.rows {
                for (i, v) in row.iter().enumerate() {
                    if i > 0 {
                        write_str(out, "|")?;
                    }
                    match v {
                        sql::Value::Null => write_str(out, "NULL")?,
                        sql::Value::Integer(x) => write_str(out, &x.to_string())?,
                        sql::Value::Real(x) => write_str(out, &format_g(*x))?,
                        sql::Value::Text(b) => out.write_all(b)?,
                        sql::Value::Blob(b) => {
                            for byte in b {
                                write_str(out, &format!("{byte:02X}"))?;
                            }
                        }
                        sql::Value::Vec(b) => {
                            let rendered = sql::render_vec(b)?;
                            out.write_all(rendered.as_bytes())?;
                        }
                    }
                }
                write_str(out, "\n")?;
            }
            drop(sqldb);
            db.sync_all()?;
            let _ = db.close();
        }
        _ => return Err(CliError::Usage),
    }
    Ok(())
}

fn is_query_fallback_error(e: &sql::Error) -> bool {
    matches!(e, sql::Error::NotAQuery) || e.is_bad_sql()
}

fn format_g(v: f64) -> String {
    if v == 0.0 {
        return "0".to_string();
    }
    if v.is_nan() {
        return "NaN".to_string();
    }
    if v.is_infinite() {
        return if v > 0.0 { "+Inf" } else { "-Inf" }.to_string();
    }
    // Match Go's fmt %g thresholds and exponent spelling (e.g. "1e+06",
    // "1e-05"); Rust's Display for f64 already yields the shortest round-trip
    // decimal in the non-exponential range.
    let abs = v.abs();
    if abs != 0.0 && (abs < 1e-4 || abs >= 1e6) {
        let raw = format!("{v:e}");
        if let Some((mant, exp_s)) = raw.split_once('e') {
            if let Ok(exp) = exp_s.parse::<i32>() {
                return format!(
                    "{}e{}{:02}",
                    mant,
                    if exp >= 0 { '+' } else { '-' },
                    exp.unsigned_abs()
                );
            }
        }
        raw
    } else {
        format!("{v}")
    }
}

fn run_vec_bench(dir: &str, n: usize, out: &mut dyn Write) -> Result<(), CliError> {
    const DIMS: usize = 8;
    const LISTS: usize = 8;
    const K: usize = 10;
    const NQ: usize = 20;
    let db = open(dir)?;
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
    let m = db.get_metrics();
    let cand_before = m.vec_candidates;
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
    let m2 = db.get_metrics();
    if m2.vec_index_scans < NQ as u64 {
        return Err(CliError::Message("vector index unused".to_string()));
    }
    let exact_us = (t1 - t0).as_micros() / NQ as u128;
    let ivf_us = (t3 - t2).as_micros() / NQ as u128;
    let scans = m2.vec_index_scans.max(1);
    let recall = hits as f64 / denom.max(1) as f64;
    let _ = cand_before;
    write_str(
        out,
        "n,dims,lists,k,queries,recall_at_k,exact_us_per_q,ivf_us_per_q,candidates_per_q\n",
    )?;
    write_str(
        out,
        &format!(
            "{n},{DIMS},{LISTS},{K},{NQ},{recall:.4},{exact_us},{ivf_us},{}\n",
            m2.vec_candidates / scans
        ),
    )?;
    drop(s);
    db.sync_all()?;
    let _ = db.close();
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn format_g_common_values() {
        assert_eq!(format_g(0.0), "0");
        assert_eq!(format_g(1.0), "1");
        assert_eq!(format_g(9.5), "9.5");
        assert_eq!(format_g(-2.25), "-2.25");
        assert_eq!(format_g(0.0001), "0.0001");
        assert_eq!(format_g(0.00001), "1e-05");
        assert_eq!(format_g(999_999.0), "999999");
        assert_eq!(format_g(1_000_000.0), "1e+06");
        assert_eq!(format_g(1e20), "1e+20");
        assert!(format_g(f64::NAN).contains("NaN"));
    }

    #[test]
    fn query_fallback_classification() {
        assert!(is_query_fallback_error(&sql::Error::NotAQuery));
        assert!(is_query_fallback_error(&sql::Error::Parse("bad".into())));
        assert!(!is_query_fallback_error(&sql::Error::TableNotFound));
    }
}
