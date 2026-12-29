//! End-to-end CLI tests (port of Go cmd/furnacedb/main_test.go).

use std::fs;
use std::path::{Path, PathBuf};
use std::process::{Command, Output};
use std::sync::atomic::{AtomicU64, Ordering};

use furnacedb_kv::{Compression, Options, DB};

static NEXT_DIR: AtomicU64 = AtomicU64::new(1);

struct TempDir {
    path: PathBuf,
}

impl TempDir {
    fn new(label: &str) -> Self {
        let id = NEXT_DIR.fetch_add(1, Ordering::Relaxed);
        let path =
            std::env::temp_dir().join(format!("furnacedb-cli-{label}-{}-{id}", std::process::id()));
        let _ = fs::remove_dir_all(&path);
        fs::create_dir_all(&path).expect("create temp dir");
        Self { path }
    }
    fn join(&self, name: &str) -> PathBuf {
        self.path.join(name)
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.path);
    }
}

fn bin() -> &'static str {
    env!("CARGO_BIN_EXE_furnacedb")
}

fn run_cli(args: &[&str]) -> Output {
    Command::new(bin())
        .args(args)
        .output()
        .expect("spawn furnacedb")
}

fn stdout(o: &Output) -> String {
    String::from_utf8_lossy(&o.stdout).into_owned()
}

#[test]
fn cli_put_get_delete_roundtrip_and_verbs() {
    let tmp = TempDir::new("roundtrip");
    let dir = tmp.join("db");
    let d = dir.to_str().unwrap();

    assert!(run_cli(&["put", d, "hello", "world"]).status.success());
    assert!(run_cli(&["put", d, "foo", "bar"]).status.success());
    assert!(run_cli(&["delete", d, "foo"]).status.success());
    let out = run_cli(&["get", d, "foo"]);
    assert_eq!(out.status.code(), Some(1));
    assert_eq!(stdout(&out), "not found\n");
    let out = run_cli(&["get", d, "hello"]);
    assert!(out.status.success());
    assert_eq!(stdout(&out), "world\n");

    for verb in ["scan", "check", "verify", "dump"] {
        let out = run_cli(&[verb, d]);
        assert!(
            out.status.success(),
            "{verb} failed: {}",
            String::from_utf8_lossy(&out.stderr)
        );
    }
    let out = run_cli(&["scan", d]);
    assert_eq!(stdout(&out), "hello\tworld\n");
    let out = run_cli(&["bench", d, "5"]);
    assert!(out.status.success());
    assert!(stdout(&out).contains("writes: 5 ops"));
}

#[test]
fn cli_sql_verb_queries_and_script_transactions() {
    let tmp = TempDir::new("sql");
    let dir = tmp.join("db");
    let d = dir.to_str().unwrap();
    assert!(
        run_cli(&["sql", d, "CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT);"])
            .status
            .success()
    );
    assert!(
        run_cli(&["sql", d, "INSERT INTO t VALUES (1, 'a'), (2, 'b');"])
            .status
            .success()
    );
    let out = run_cli(&["sql", d, "SELECT v FROM t WHERE id = 2;"]);
    assert!(out.status.success());
    assert_eq!(stdout(&out), "v\nb\n");

    // Multi-statement script with explicit transaction takes ExecScript path.
    let out = run_cli(&[
        "sql",
        d,
        "BEGIN; UPDATE t SET v = 'z' WHERE id = 1; INSERT INTO t VALUES (3, 'c'); COMMIT;",
    ]);
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    assert_eq!(stdout(&out), "ok: 2\n");
    let out = run_cli(&["sql", d, "BEGIN; DELETE FROM t; ROLLBACK;"]);
    assert!(out.status.success());
    let out = run_cli(&["sql", d, "SELECT id, v FROM t ORDER BY id;"]);
    assert!(out.status.success());
    assert_eq!(stdout(&out), "id|v\n1|z\n2|b\n3|c\n");

    assert!(run_cli(&["sql", d]).status.code() == Some(2));
    let bad = run_cli(&["sql", d, "SELECT * FROM missing;"]);
    assert_eq!(bad.status.code(), Some(1));
    let syntax = run_cli(&["sql", d, "SELEC 1;"]);
    assert_eq!(syntax.status.code(), Some(1));
    assert!(String::from_utf8_lossy(&syntax.stderr).contains("sql:"));
}

#[test]
fn cli_usage_errors_exit_2() {
    for args in [
        vec![],
        vec!["bogus", "d"],
        vec!["put", "d"],
        vec!["ingest", "d"],
    ] {
        let out = run_cli(&args);
        assert_eq!(out.status.code(), Some(2), "args={args:?}");
        assert!(String::from_utf8_lossy(&out.stderr).contains("usage:"));
    }
}

#[test]
fn cli_compact_checkpoint_ingest_flow() {
    let tmp = TempDir::new("flow");
    let dir = tmp.join("db");
    let dst = tmp.join("ckpt");
    let d = dir.to_str().unwrap();
    let c = dst.to_str().unwrap();
    assert!(run_cli(&["put", d, "a", "1"]).status.success());
    assert!(run_cli(&["put", d, "b", "2"]).status.success());
    assert!(run_cli(&["compact", d]).status.success());
    assert!(run_cli(&["compact", d, "a", "z"]).status.success());
    assert!(run_cli(&["checkpoint", d, c]).status.success());
    let out = run_cli(&["get", c, "a"]);
    assert!(out.status.success());
    assert_eq!(stdout(&out), "1\n");

    // Ingest an existing valid SST fixture into the DB.
    let fixture = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../testdata/zigvec/sst_none.bin");
    let fixture_s = fixture.to_str().unwrap();
    let out = run_cli(&["ingest", d, fixture_s]);
    assert!(
        out.status.success(),
        "ingest failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    let out = run_cli(&["verify", d]);
    assert!(out.status.success());
}

#[test]
fn cli_vecbench_verb() {
    let tmp = TempDir::new("vecbench");
    let dir = tmp.join("vecbench");
    let d = dir.to_str().unwrap();
    let out = run_cli(&["vecbench", d, "120"]);
    assert!(
        out.status.success(),
        "vecbench failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    let text = stdout(&out);
    let lines: Vec<&str> = text.lines().collect();
    assert_eq!(lines.len(), 2, "vecbench output={text:?}");
    assert_eq!(
        lines[0],
        "n,dims,lists,k,queries,recall_at_k,exact_us_per_q,ivf_us_per_q,candidates_per_q"
    );
    let fields: Vec<&str> = lines[1].split(',').collect();
    assert_eq!(fields.len(), 9);
    assert_eq!(fields[0], "120");
    let recall: f64 = fields[5].parse().expect("recall_at_k is numeric");
    assert!((0.0..=1.0).contains(&recall), "recall={recall}");
    let out = run_cli(&["check", d]);
    assert!(out.status.success());
    assert!(stdout(&out).starts_with("keys: "));
}

fn copy_dir(src: &Path, dst: &Path) {
    fs::create_dir_all(dst).expect("mkdir dst");
    for entry in fs::read_dir(src).expect("read fixture dir") {
        let entry = entry.expect("dir entry");
        let to = dst.join(entry.file_name());
        if entry.file_type().expect("file type").is_dir() {
            copy_dir(&entry.path(), &to);
        } else {
            fs::copy(entry.path(), to).expect("copy fixture file");
        }
    }
}

#[test]
fn cli_reads_zig_generated_database_fixture() {
    let tmp = TempDir::new("zigdb");
    let dir = tmp.join("zigdb");
    let src = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../testdata/zigdb");
    copy_dir(&src, &dir);
    let d = dir.to_str().unwrap();

    let out = run_cli(&["get", d, "beta"]);
    assert!(out.status.success());
    assert_eq!(stdout(&out), "two,m1,m2\n");

    let out = run_cli(&["scan", d]);
    assert!(out.status.success());
    assert_eq!(
        stdout(&out),
        "alpha\tlater\nbeta\ttwo,m1,m2\ngamma\tthree\nlong\tabcdefghijklmnopqrstuvwxyz-0123456789\nzeta\tsix\n"
    );
    assert!(String::from_utf8_lossy(&out.stderr).contains("info: scanned 5 keys"));

    let out = run_cli(&["dump", d]);
    assert!(out.status.success());
    assert_eq!(
        stdout(&out),
        "L1 #17 entries=2 bytes=1156 [alpha..zeta]\nL6 #12 entries=8 bytes=1294 [alpha..long]\n"
    );

    let out = run_cli(&["verify", d]);
    assert!(out.status.success());
    assert_eq!(stdout(&out), "ok: 2 levels, 2 files, 10 entries\n");

    let out = run_cli(&["check", d]);
    assert!(out.status.success());
    assert_eq!(
        stdout(&out),
        "keys: 5\nsst_files: 2\nflushes: 0\ncompactions: 0\nformat: FormatFlushableIngest\n"
    );
}

#[test]
fn cli_reads_zig_generated_sql_fixture() {
    let tmp = TempDir::new("zigsql");
    let dir = tmp.join("sql-db");
    let src = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../testdata/sql-db");
    copy_dir(&src, &dir);
    let d = dir.to_str().unwrap();
    let out = run_cli(&[
        "sql",
        d,
        "SELECT id, name FROM docs ORDER BY l2_distance(emb, '[1, 0]') LIMIT 2;",
    ]);
    assert!(
        out.status.success(),
        "sql fixture query failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    assert_eq!(stdout(&out), "id|name\n1|a\n");
    let out = run_cli(&["sql", d, "SELECT * FROM sql_indexes;"]);
    assert!(out.status.success());
    assert_eq!(
        stdout(&out),
        "name|tbl|is_unique|cols|kind|vmetric|vlists|vnprobe|vquant\niv|docs|0|emb|ivf|l2|2|1|none\n"
    );
}

#[test]
fn cli_reads_zig_generated_wal_cli_fixture() {
    let tmp = TempDir::new("zigcli");
    let dir = tmp.join("cli-db");
    let src = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../testdata/cli-db");
    copy_dir(&src, &dir);
    let d = dir.to_str().unwrap();

    let out = run_cli(&["get", d, "alpha"]);
    assert!(out.status.success());
    assert_eq!(stdout(&out), "one\n");

    let out = run_cli(&["scan", d]);
    assert!(out.status.success());
    assert_eq!(
        stdout(&out),
        "alpha\tone\ndelta\tfour\nepsilon\tfive\ngamma\tthree\n"
    );
    assert!(String::from_utf8_lossy(&out.stderr).contains("info: scanned 4 keys"));

    let out = run_cli(&["check", d]);
    assert!(out.status.success());
    assert!(stdout(&out).starts_with("keys: 4\nsst_files: "));
    assert!(stdout(&out).contains("\nformat: FormatFlushableIngest\n"));
}

#[test]
fn cli_sql_value_rendering_and_explain() {
    let tmp = TempDir::new("sqlfmt");
    let dir = tmp.join("db");
    let d = dir.to_str().unwrap();
    assert!(run_cli(&[
        "sql",
        d,
        "CREATE TABLE t (id INTEGER PRIMARY KEY, name TEXT, score REAL, data BLOB);"
    ])
    .status
    .success());
    assert!(run_cli(&[
        "sql",
        d,
        "INSERT INTO t VALUES (1, 'ann', 1.5, x'00ff'), (2, NULL, NULL, NULL), (3, '', 2.0, x'');"
    ])
    .status
    .success());
    let out = run_cli(&["sql", d, "SELECT id, name, score, data FROM t ORDER BY id;"]);
    assert!(out.status.success());
    assert_eq!(
        stdout(&out),
        "id|name|score|data\n1|ann|1.5|00FF\n2|NULL|NULL|NULL\n3||2|\n"
    );
    let out = run_cli(&["sql", d, "SELECT COUNT(*) AS n, SUM(score) AS s FROM t;"]);
    assert!(out.status.success());
    assert_eq!(stdout(&out), "n|s\n3|3.5\n");
    let out = run_cli(&["sql", d, "EXPLAIN SELECT id FROM t WHERE id = 2;"]);
    assert!(out.status.success());
    assert!(stdout(&out).starts_with("plan\n"));
    assert!(stdout(&out).contains("t"));
}

#[test]
fn cli_scan_honors_prefix() {
    let tmp = TempDir::new("scanpfx");
    let dir = tmp.join("db");
    let d = dir.to_str().unwrap();
    assert!(run_cli(&["put", d, "a", "1"]).status.success());
    assert!(run_cli(&["put", d, "ab", "2"]).status.success());
    assert!(run_cli(&["put", d, "b", "3"]).status.success());
    let out = run_cli(&["scan", d, "a"]);
    assert!(out.status.success());
    assert_eq!(stdout(&out), "a\t1\nab\t2\n");
    assert!(String::from_utf8_lossy(&out.stderr).contains("info: scanned 2 keys"));
    assert_eq!(run_cli(&["scan", d, "a", "extra"]).status.code(), Some(2));
}

#[test]
fn cli_reads_compressed_databases_from_library() {
    for (name, comp) in [
        ("none", Compression::None),
        ("snappy", Compression::Snappy),
        ("lz4", Compression::Lz4),
        ("zstd", Compression::Zstd),
    ] {
        let tmp = TempDir::new(&format!("comp-{name}"));
        let dir = tmp.join("db");
        let mut opts = Options::for_tests();
        opts.compression = comp;
        opts.blob_threshold_bytes = 32;
        opts.blob_compression = comp;
        let db = DB::open(&dir, opts).expect("open compressed db");
        db.set(b"a", b"alpha").expect("set a");
        let big = vec![b'x'; 256];
        db.set(b"big", &big).expect("set big");
        db.flush().expect("flush");
        db.close().expect("close");
        let d = dir.to_str().unwrap();
        let out = run_cli(&["verify", d]);
        assert!(
            out.status.success(),
            "{name} verify failed: {}",
            String::from_utf8_lossy(&out.stderr)
        );
        let out = run_cli(&["get", d, "big"]);
        assert!(out.status.success(), "{name} get failed");
        assert_eq!(out.stdout.len(), 257);
        assert_eq!(stdout(&out), format!("{}\n", "x".repeat(256)));
    }
}

#[test]
fn cli_vecbench_isolated_and_reusable() {
    let tmp = TempDir::new("vecbench-reuse");
    let dir = tmp.join("db");
    let d = dir.to_str().unwrap();
    // Populate a real database at the target path first.
    {
        let db = DB::open(&dir, Options::for_tests()).expect("open db");
        db.set(b"keep", b"me").expect("set");
        db.close().expect("close");
    }
    for _ in 0..2 {
        let out = run_cli(&["vecbench", d, "120"]);
        assert!(
            out.status.success(),
            "vecbench failed: {}",
            String::from_utf8_lossy(&out.stderr)
        );
        let text = stdout(&out);
        let row: Vec<&str> = text.lines().nth(1).unwrap().split(',').collect();
        assert_eq!(row.len(), 9, "vecbench row={text:?}");
    }
    // The target database was not mutated, and scratch directories are gone.
    let out = run_cli(&["get", d, "keep"]);
    assert!(out.status.success());
    assert_eq!(stdout(&out), "me\n");
    let parent = dir.parent().unwrap();
    let leftovers: Vec<String> = fs::read_dir(parent)
        .unwrap()
        .filter_map(|e| e.ok())
        .map(|e| e.file_name().to_string_lossy().into_owned())
        .filter(|name| name.contains(".vecbench-"))
        .collect();
    assert!(leftovers.is_empty(), "leftover scratch dirs: {leftovers:?}");
}

#[test]
fn cli_serve_exposes_kv_and_sql_over_tcp() {
    use std::io::{BufRead, BufReader};
    use std::process::Stdio;

    use furnacedb_net::{Client, ClientConfig};

    let tmp = TempDir::new("serve");
    let dir = tmp.join("db");
    let d = dir.to_str().unwrap();
    let mut child = Command::new(bin())
        .args(["serve", d, "127.0.0.1:0"])
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn server");
    let stdout = child.stdout.take().expect("server stdout");
    let mut reader = BufReader::new(stdout);
    let mut line = String::new();
    reader.read_line(&mut line).expect("read listening line");
    let addr = line
        .strip_prefix("listening on ")
        .unwrap_or_else(|| panic!("unexpected server banner: {line:?}"))
        .trim()
        .to_string();
    let mut client = Client::connect(addr.as_str(), ClientConfig::new()).expect("connect");
    client.ping().expect("ping");
    client.put(b"remote/k", b"value").expect("put");
    assert_eq!(client.get(b"remote/k").unwrap(), Some(b"value".to_vec()));
    client
        .exec("CREATE TABLE r (id INTEGER PRIMARY KEY, v TEXT);")
        .unwrap();
    client.exec("INSERT INTO r VALUES (1, 'ok');").unwrap();
    let rs = client.query("SELECT id, v FROM r;").unwrap();
    assert_eq!(rs.rows.len(), 1);
    client.close().unwrap();
    drop(reader);
    let _ = child.kill();
    let _ = child.wait();
}
