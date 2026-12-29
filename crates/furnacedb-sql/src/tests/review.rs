use std::collections::HashMap;

use furnacedb_vec as vec;

use super::support::*;
use crate::*;

#[test]
fn sql_signed_zero_index_seek_matches_both_zeros() {
    let t = open_test_sql_db();
    let mut s = SQL::new(t.db.clone());
    expect_exec(
        &mut s,
        "CREATE TABLE a (id INTEGER PRIMARY KEY, r REAL);",
        0,
    );
    expect_exec(&mut s, "INSERT INTO a VALUES (1, 0.0), (2, -0.0);", 2);
    expect_exec(&mut s, "CREATE INDEX ar ON a (r);", 0);
    expect_query(
        &mut s,
        "SELECT id FROM a WHERE r = 0 ORDER BY id;",
        &["1", "2"],
    );
    expect_query(
        &mut s,
        "SELECT id FROM a WHERE r = 0.0 ORDER BY id;",
        &["1", "2"],
    );
    expect_query(
        &mut s,
        "SELECT id FROM a WHERE r = -0.0 ORDER BY id;",
        &["1", "2"],
    );
    expect_query(&mut s, "SELECT id FROM a WHERE r = 0 AND id = 2;", &["2"]);
    expect_query(&mut s, "SELECT id FROM a WHERE r < 0;", &[]);
    expect_query(&mut s, "SELECT id FROM a WHERE r > 0;", &[]);
    expect_query(&mut s, "SELECT id FROM a WHERE r < 1 AND id = 2;", &["2"]);

    // Unique enforcement also treats both zero spellings as one value.
    expect_exec(
        &mut s,
        "CREATE TABLE b (id INTEGER PRIMARY KEY, r REAL);",
        0,
    );
    expect_exec(&mut s, "INSERT INTO b VALUES (1, 0.0);", 1);
    expect_exec(&mut s, "CREATE UNIQUE INDEX ur ON b (r);", 0);
    expect_exec_err(
        &mut s,
        "INSERT INTO b VALUES (2, -0.0);",
        Error::DuplicateKey,
    );
}

#[test]
fn sql_index_seek_zero_rows_still_raises_residual_errors() {
    let t = open_test_sql_db();
    let mut s = SQL::new(t.db.clone());
    expect_exec(
        &mut s,
        "CREATE TABLE t (id INTEGER PRIMARY KEY, i INTEGER, r TEXT);",
        0,
    );
    expect_exec(&mut s, "INSERT INTO t VALUES (1, 2, 'a');", 1);
    expect_exec(&mut s, "CREATE INDEX ix_i ON t (i);", 0);
    expect_query_err(
        &mut s,
        "SELECT * FROM t WHERE i = 5 AND r = 10;",
        Error::TypeMismatch,
    );
    expect_query_err(
        &mut s,
        "SELECT * FROM t WHERE i = 5 AND 1/0 = 1;",
        Error::DivisionByZero,
    );
    // Matching seek still returns rows normally.
    expect_query(&mut s, "SELECT id FROM t WHERE i = 2 AND r = 'a';", &["1"]);
}

#[test]
fn sq8_quantized_vector_index_backfill_matches_decoded_centroids() {
    let t = open_test_sql_db();
    let mut s = SQL::new(t.db.clone());
    expect_exec(
        &mut s,
        "CREATE TABLE docs (id INTEGER PRIMARY KEY, emb VECTOR(5));",
        0,
    );
    let rows: [&str; 28] = [
        "-8.508754,5.6728783,-1.7489535,1.2693973,-20.578918",
        "-3.669186,-7.7686625,-9.936572,-4.481452,-2.0820673",
        "4.7615967,-0.24312867,-3.6588361,3.4506059,7.542796",
        "4.514768,-12.344575,12.287797,1.9385288,12.6474495",
        "5.6367393,14.38172,-1.5259886,11.806589,12.259523",
        "-2.2035575,-9.839694,-10.288395,21.27252,13.697445",
        "-1.2958727,-14.536669,3.9371238,0.31491366,-16.6715",
        "10.857411,-15.201024,0.2514497,17.2663,22.0496",
        "-4.417113,-8.409456,2.855565,-20.05123,-11.615657",
        "-11.476242,-11.85307,15.5630865,-9.317986,-2.099822",
        "-2.8791726,7.9798517,7.371917,1.7765763,-1.9780778",
        "-11.521557,16.1568,-10.964442,4.435966,-11.061104",
        "5.644541,-5.732767,-19.268688,-12.407087,-3.5082507",
        "14.725277,12.094833,-15.174201,-23.782572,17.954456",
        "-10.274883,-4.44627,-1.7006489,-11.550174,8.435065",
        "-0.95107746,-6.626506,6.8134184,-10.24633,15.157418",
        "-11.1328745,-11.047836,1.0641221,21.906954,-0.6835422",
        "-9.994524,5.038586,4.831812,-6.049935,-0.634583",
        "-10.404311,2.4233465,4.6969624,10.6581955,-14.677667",
        "-7.4200163,8.601709,-2.166167,-8.10013,14.055834",
        "0.75246507,-0.90701574,-4.3156743,2.1062696,-2.6444213",
        "9.439662,7.1520314,-1.4796741,11.221095,24.473665",
        "19.862877,8.824901,-0.44108716,13.990635,-3.4195492",
        "-2.6459162,-7.3885164,4.193698,-6.9759398,12.321818",
        "11.906633,4.431036,-29.893747,6.281959,-3.3997464",
        "-9.554223,-4.3258557,6.6223307,-5.3617177,-5.1421185",
        "2.6368284,-19.664791,-0.5329786,-10.887443,-15.11266",
        "-10.833154,9.902017,8.29371,12.636017,6.3228006",
    ];
    let mut vals: Vec<String> = Vec::new();
    for (i, r) in rows.iter().enumerate() {
        vals.push(format!("({}, '[{}]')", i + 1, r));
    }
    let stmt = format!("INSERT INTO docs VALUES {};", vals.join(","));
    expect_exec(&mut s, &stmt, rows.len() as u64);
    expect_exec(
        &mut s,
        "CREATE VECTOR INDEX vx ON docs (emb) LISTS 3 NPROBE 3 METRIC l2 QUANTIZE sq8;",
        0,
    );

    let schema = s.load_schema("docs").expect("loadSchema");
    let def = schema
        .indexes
        .iter()
        .find(|ix| ix.name == "vx")
        .expect("vx index missing from schema");
    assert!(def.vector.is_some());
    let cents = s
        .load_vector_centroids(&schema, def)
        .expect("loadVectorCentroids");
    let mut actual: HashMap<Vec<u8>, Vec<u8>> = HashMap::new();
    let posting_hits = s.s_scan(&vec::posting_family("docs", "vx")).expect("sScan");
    for h in posting_hits {
        actual.insert(h.key, h.value);
    }
    let mut expected: HashMap<Vec<u8>, Vec<u8>> = HashMap::new();
    let scopes = s.scan_table(&schema, None, None).expect("scanTable");
    let mut enc_vecs: Vec<Vec<u8>> = Vec::new();
    for (i, sc) in scopes.iter().enumerate() {
        let row = crate::exec::scope_row(sc, schema.cols.len()).expect("scopeRow");
        match &row[1] {
            Value::Vec(b) => enc_vecs.push(b.clone()),
            other => panic!("row {} emb = {other:?}", i + 1),
        }
        let vp = crate::exec::build_vector_posting(&schema, def, &cents, &row)
            .expect("buildVectorPosting");
        expected.insert(vp.key.clone(), vp.row_key.clone());
        match actual.get(&vp.key) {
            Some(got) if *got == vp.row_key => {}
            other => panic!(
                "row {} posting missing/mismatched: key={:?} got={:?} want={:?}",
                i + 1,
                vp.key,
                other,
                vp.row_key
            ),
        }
    }
    assert_eq!(actual.len(), expected.len());

    // Sanity-check that this dataset actually distinguishes raw trained
    // centroids from their SQ8-decoded image.
    let raw_cents = vec::train(vec::Metric::L2, 5, &enc_vecs, 3).expect("Train");
    let img = vec::encode_centroids(5, &raw_cents, vec::Quant::SQ8).expect("EncodeCentroids");
    let dec_cents = vec::decode_centroids(&img, 5, 3, vec::Quant::SQ8).expect("DecodeCentroids");
    let mut differs = false;
    for eb in &enc_vecs {
        let f = vec::decode(eb).expect("Decode");
        let a = vec::assign(vec::Metric::L2, &raw_cents, &f).expect("Assign");
        let b = vec::assign(vec::Metric::L2, &dec_cents, &f).expect("Assign");
        if a != b {
            differs = true;
            break;
        }
    }
    assert!(
        differs,
        "test fixture no longer distinguishes quantized centroids"
    );

    // Maintenance (delete) removes the exact posting built for the row.
    let row_scopes = s.scan_table(&schema, None, None).expect("scanTable");
    let row = crate::exec::scope_row(&row_scopes[0], schema.cols.len()).expect("scopeRow");
    let vp =
        crate::exec::build_vector_posting(&schema, def, &cents, &row).expect("buildVectorPosting");
    let pk_str = match &row[0] {
        Value::Integer(x) => x.to_string(),
        other => panic!("pk = {other:?}"),
    };
    expect_exec(&mut s, &format!("DELETE FROM docs WHERE id = {pk_str};"), 1);
    let got = s.s_get(&vp.key).expect("sGet");
    assert!(got.is_none(), "posting for deleted row still present");
}

#[test]
fn ddl_table_locks_block_concurrent_autocommit_and_explicit_writers() {
    let t = open_test_sql_db();
    let mut setup = SQL::new(t.db.clone());
    setup
        .exec("CREATE TABLE t (id INTEGER PRIMARY KEY, v INTEGER);")
        .expect("create t");
    setup
        .exec("INSERT INTO t VALUES (1, 10);")
        .expect("insert t");
    let mut s1 = SQL::new(t.db.clone());
    let mut s2 = SQL::new(t.db.clone());

    // DROP TABLE holds table X: autocommit writers now take an implicit
    // transaction and must fail immediately instead of slipping in.
    s1.exec("BEGIN;").expect("begin s1");
    s1.exec("DROP TABLE t;").expect("drop t");
    expect_exec_err(
        &mut s2,
        "INSERT INTO t VALUES (2, 20);",
        Error::LockConflict,
    );
    s2.exec("BEGIN;").expect("begin s2");
    expect_exec_err(
        &mut s2,
        "INSERT INTO t VALUES (2, 20);",
        Error::LockConflict,
    );
    s2.exec("ROLLBACK;").expect("rollback s2");
    s1.exec("COMMIT;").expect("commit drop");
    expect_query_err(&mut setup, "SELECT * FROM t;", Error::TableNotFound);

    // CREATE INDEX backfill holds table X; both autocommit and explicit
    // writers are blocked until it finishes, then the index is usable.
    setup
        .exec("CREATE TABLE t3 (id INTEGER PRIMARY KEY, v INTEGER);")
        .expect("create t3");
    setup
        .exec("INSERT INTO t3 VALUES (1, 1);")
        .expect("insert t3");
    s1.exec("BEGIN;").expect("begin s1");
    s1.exec("CREATE INDEX ix ON t3 (v);").expect("create index");
    expect_exec_err(
        &mut s2,
        "INSERT INTO t3 VALUES (2, 2);",
        Error::LockConflict,
    );
    s2.exec("BEGIN;").expect("begin s2");
    expect_exec_err(
        &mut s2,
        "INSERT INTO t3 VALUES (2, 2);",
        Error::LockConflict,
    );
    s2.exec("ROLLBACK;").expect("rollback s2");
    s1.exec("COMMIT;").expect("commit index");
    expect_query(&mut setup, "SELECT id FROM t3 WHERE v = 2;", &[] as &[&str]);
    expect_exec(&mut setup, "INSERT INTO t3 VALUES (2, 2);", 1);
    expect_query(&mut setup, "SELECT id FROM t3 WHERE v = 2;", &["2"]);
}

#[test]
fn vector_index_reindex_table_lock_blocks_concurrent_writer() {
    let t = open_test_sql_db();
    let mut setup = SQL::new(t.db.clone());
    expect_exec(
        &mut setup,
        "CREATE TABLE docs (id INTEGER PRIMARY KEY, emb VECTOR(2));",
        0,
    );
    expect_exec(
        &mut setup,
        "INSERT INTO docs VALUES (1, '[1,0]'), (2, '[0,1]');",
        2,
    );
    expect_exec(
        &mut setup,
        "CREATE VECTOR INDEX vx ON docs (emb) LISTS 2 NPROBE 1;",
        0,
    );
    let mut s1 = SQL::new(t.db.clone());
    let mut s2 = SQL::new(t.db.clone());
    expect_exec(&mut s1, "BEGIN;", 0);
    // Buffers a row while its explicit transaction holds table IX.
    expect_exec(&mut s1, "INSERT INTO docs VALUES (3, '[0.5,0.5]');", 1);
    // Autocommit REINDEX takes an implicit table X lock and conflicts now.
    expect_exec_err(&mut s2, "REINDEX INDEX vx;", Error::LockConflict);
    expect_exec(&mut s1, "COMMIT;", 0);
    expect_exec(&mut s2, "REINDEX INDEX vx;", 0);
    expect_query(
        &mut setup,
        "SELECT id FROM docs ORDER BY id;",
        &["1", "2", "3"],
    );
}

#[test]
fn sql_begin_serializable_syntax_and_controls() {
    assert_eq!(
        parse("BEGIN SERIALIZABLE;").unwrap().stmt,
        Stmt::BeginSerializable
    );
    assert_eq!(
        parse("BEGIN TRANSACTION SERIALIZABLE;").unwrap().stmt,
        Stmt::BeginSerializable
    );
    assert_eq!(parse("BEGIN;").unwrap().stmt, Stmt::Begin);
    assert_eq!(parse("BEGIN TRANSACTION;").unwrap().stmt, Stmt::Begin);
    assert_eq!(
        parse("BEGIN SERIALIZABLE TRANSACTION;").unwrap_err(),
        Error::UnexpectedToken
    );
    assert_eq!(
        parse("BEGIN TRANSACTION SERIALIZABLE TRANSACTION;").unwrap_err(),
        Error::UnexpectedToken
    );
}

#[test]
fn sql_serializable_prevents_write_skew_and_phantoms() {
    let t = open_test_sql_db();
    let mut setup = SQL::new(t.db.clone());
    expect_exec(
        &mut setup,
        "CREATE TABLE accounts (id INTEGER PRIMARY KEY, balance INTEGER);",
        0,
    );
    expect_exec(
        &mut setup,
        "INSERT INTO accounts VALUES (1, 100), (2, 100);",
        2,
    );
    let mut s1 = SQL::new(t.db.clone());
    let mut s2 = SQL::new(t.db.clone());
    expect_exec(&mut s1, "BEGIN SERIALIZABLE;", 0);
    assert_eq!(
        grid(
            &s1.query("SELECT balance FROM accounts WHERE id = 2;")
                .unwrap()
        ),
        vec!["100"]
    );
    expect_exec(
        &mut s1,
        "UPDATE accounts SET balance = balance - 10 WHERE id = 1;",
        1,
    );
    expect_exec(&mut s2, "BEGIN SERIALIZABLE;", 0);
    assert_eq!(
        grid(
            &s2.query("SELECT balance FROM accounts WHERE id = 1;")
                .unwrap()
        ),
        vec!["100"]
    );
    expect_exec(
        &mut s2,
        "UPDATE accounts SET balance = balance - 10 WHERE id = 2;",
        1,
    );
    expect_exec(&mut s1, "COMMIT;", 0);
    expect_exec_err(&mut s2, "COMMIT;", Error::WriteConflict);
    expect_query(
        &mut setup,
        "SELECT id, balance FROM accounts ORDER BY id;",
        &["1|90", "2|100"],
    );

    // Read-only serializable transaction aborts if a phantom row is inserted.
    expect_exec(&mut s1, "BEGIN SERIALIZABLE;", 0);
    assert_eq!(
        grid(&s1.query("SELECT COUNT(*) FROM accounts;").unwrap()),
        vec!["2"]
    );
    expect_exec(&mut setup, "INSERT INTO accounts VALUES (3, 50);", 1);
    expect_exec_err(&mut s1, "COMMIT;", Error::WriteConflict);
    expect_query(
        &mut setup,
        "SELECT id FROM accounts ORDER BY id;",
        &["1", "2", "3"],
    );

    // Disjoint table write does not conflict with a serializable read.
    expect_exec(
        &mut setup,
        "CREATE TABLE other (id INTEGER PRIMARY KEY);",
        0,
    );
    expect_exec(&mut s1, "BEGIN SERIALIZABLE;", 0);
    let _ = s1.query("SELECT id FROM accounts ORDER BY id;").unwrap();
    expect_exec(&mut setup, "INSERT INTO other VALUES (1);", 1);
    expect_exec(&mut s1, "COMMIT;", 0);

    // Index scans record the scanned index prefix as a phantom dependency.
    expect_exec(&mut setup, "CREATE INDEX acc_bal ON accounts (balance);", 0);
    expect_exec(&mut s1, "BEGIN SERIALIZABLE;", 0);
    assert_eq!(
        grid(
            &s1.query("SELECT id FROM accounts WHERE balance = 100;")
                .unwrap()
        ),
        vec!["2"]
    );
    expect_exec(&mut setup, "INSERT INTO accounts VALUES (4, 100);", 1);
    expect_exec_err(&mut s1, "COMMIT;", Error::WriteConflict);

    // Savepoints keep the serializable flag and rollback resets it.
    expect_exec(&mut s1, "BEGIN SERIALIZABLE;", 0);
    expect_exec(&mut s1, "SAVEPOINT sp;", 0);
    expect_exec(&mut s1, "INSERT INTO other VALUES (2);", 1);
    expect_exec(&mut s1, "ROLLBACK TO sp;", 0);
    expect_exec(&mut s1, "COMMIT;", 0);
    expect_query(&mut setup, "SELECT id FROM other ORDER BY id;", &["1"]);
    expect_exec(&mut s1, "BEGIN;", 0);
    let _ = s1.query("SELECT id FROM other;").unwrap();
    expect_exec(&mut setup, "INSERT INTO other VALUES (3);", 1);
    expect_exec(&mut s1, "COMMIT;", 0);
    expect_query(&mut setup, "SELECT id FROM other ORDER BY id;", &["1", "3"]);

    // ROLLBACK clears strict mode too; the next plain BEGIN stays SI.
    expect_exec(&mut s1, "BEGIN SERIALIZABLE;", 0);
    expect_exec(&mut s1, "ROLLBACK;", 0);
    expect_exec(&mut s1, "BEGIN;", 0);
    let _ = s1.query("SELECT id FROM other ORDER BY id;").unwrap();
    expect_exec(&mut setup, "INSERT INTO other VALUES (4);", 1);
    expect_exec(&mut s1, "COMMIT;", 0);
    expect_query(
        &mut setup,
        "SELECT id FROM other ORDER BY id;",
        &["1", "3", "4"],
    );
}

#[test]
fn sql_default_begin_still_allows_write_skew() {
    let t = open_test_sql_db();
    let mut setup = SQL::new(t.db.clone());
    expect_exec(
        &mut setup,
        "CREATE TABLE accounts (id INTEGER PRIMARY KEY, balance INTEGER);",
        0,
    );
    expect_exec(
        &mut setup,
        "INSERT INTO accounts VALUES (1, 100), (2, 100);",
        2,
    );
    let mut s1 = SQL::new(t.db.clone());
    let mut s2 = SQL::new(t.db.clone());
    expect_exec(&mut s1, "BEGIN;", 0);
    expect_query(
        &mut s1,
        "SELECT balance FROM accounts WHERE id = 2;",
        &["100"],
    );
    expect_exec(
        &mut s1,
        "UPDATE accounts SET balance = balance - 10 WHERE id = 1;",
        1,
    );
    expect_exec(&mut s2, "BEGIN;", 0);
    expect_query(
        &mut s2,
        "SELECT balance FROM accounts WHERE id = 1;",
        &["100"],
    );
    expect_exec(
        &mut s2,
        "UPDATE accounts SET balance = balance - 10 WHERE id = 2;",
        1,
    );
    expect_exec(&mut s1, "COMMIT;", 0);
    expect_exec(&mut s2, "COMMIT;", 0);
    expect_query(
        &mut setup,
        "SELECT id, balance FROM accounts ORDER BY id;",
        &["1|90", "2|90"],
    );
}

#[test]
fn sql_serializable_read_key_and_missing_reads_conflict() {
    let t = open_test_sql_db();
    let mut setup = SQL::new(t.db.clone());
    expect_exec(
        &mut setup,
        "CREATE TABLE items (id INTEGER PRIMARY KEY, grp INTEGER, val INTEGER);",
        0,
    );
    expect_exec(
        &mut setup,
        "INSERT INTO items VALUES (1, 10, 100), (2, 10, 200);",
        2,
    );
    expect_exec(&mut setup, "CREATE INDEX ig ON items (grp);", 0);

    // The index fetch records the row key; updating a non-indexed column
    // changes only that row key (the index entry is untouched), so the
    // conflict must come from read_keys rather than the index prefix.
    let mut s = SQL::new(t.db.clone());
    expect_exec(&mut s, "BEGIN SERIALIZABLE;", 0);
    expect_query(
        &mut s,
        "SELECT val FROM items WHERE grp = 10 AND id = 1;",
        &["100"],
    );
    expect_exec(&mut setup, "UPDATE items SET val = 101 WHERE id = 1;", 1);
    expect_exec_err(&mut s, "COMMIT;", Error::WriteConflict);
    expect_query(
        &mut setup,
        "SELECT id, val FROM items ORDER BY id;",
        &["1|101", "2|200"],
    );

    // Missing point reads and empty-prefix scans are dependencies too.
    let t2 = open_test_sql_db();
    let mut s = SQL::new(t2.db.clone());
    expect_exec(&mut s, "BEGIN SERIALIZABLE;", 0);
    assert!(s.s_get(b"missing-key").unwrap().is_none());
    t2.db.set(b"missing-key", b"v").unwrap();
    expect_exec_err(&mut s, "COMMIT;", Error::WriteConflict);

    let mut s2 = SQL::new(t2.db.clone());
    expect_exec(&mut s2, "BEGIN SERIALIZABLE;", 0);
    assert!(s2.s_scan(b"empty-pfx/").unwrap().is_empty());
    t2.db.set(b"empty-pfx/1", b"v").unwrap();
    expect_exec_err(&mut s2, "COMMIT;", Error::WriteConflict);
}

#[test]
fn sql_select_lock_clause_parser() {
    let lock = |src: &str| -> SelectLock {
        let parsed = parse(src).unwrap_or_else(|e| panic!("parse({src:?}): {e}"));
        let Stmt::Select(sel) = parsed.stmt else {
            panic!("not a SELECT: {src:?}");
        };
        assert!(sel.for_update);
        sel.lock.expect("lock clause")
    };
    assert_eq!(
        lock("SELECT a FROM t FOR UPDATE;"),
        SelectLock {
            strength: SelectLockStrength::Update,
            wait: SelectLockWait::NoWait,
        }
    );
    assert_eq!(
        lock("SELECT a FROM t FOR SHARE;"),
        SelectLock {
            strength: SelectLockStrength::Share,
            wait: SelectLockWait::NoWait,
        }
    );
    assert_eq!(
        lock("SELECT a FROM t FOR UPDATE NOWAIT;"),
        SelectLock {
            strength: SelectLockStrength::Update,
            wait: SelectLockWait::NoWait,
        }
    );
    assert_eq!(
        lock("SELECT a FROM t FOR SHARE SKIP LOCKED;"),
        SelectLock {
            strength: SelectLockStrength::Share,
            wait: SelectLockWait::SkipLocked,
        }
    );
    assert_eq!(
        lock("SELECT a FROM t FOR UPDATE WAIT 25;"),
        SelectLock {
            strength: SelectLockStrength::Update,
            wait: SelectLockWait::TimeoutMillis(25),
        }
    );
    assert_eq!(
        lock("SELECT a FROM t FOR SHARE WAIT FOREVER;"),
        SelectLock {
            strength: SelectLockStrength::Share,
            wait: SelectLockWait::Forever,
        }
    );
    let Stmt::Select(plain) = parse("SELECT a FROM t;").unwrap().stmt else {
        panic!();
    };
    assert!(!plain.for_update);
    assert!(plain.lock.is_none());
    assert_eq!(
        parse("SELECT a FROM t FOR DELETE;").unwrap_err(),
        Error::UnexpectedToken
    );
    assert_eq!(
        parse("SELECT a FROM t FOR UPDATE SKIP;").unwrap_err(),
        Error::UnexpectedToken
    );
    assert_eq!(
        parse("SELECT a FROM t FOR UPDATE WAIT -1;").unwrap_err(),
        Error::UnexpectedToken
    );
}

#[test]
fn sql_for_share_shared_locks_and_upgrade() {
    let t = open_test_sql_db();
    let mut setup = SQL::new(t.db.clone());
    expect_exec(
        &mut setup,
        "CREATE TABLE t (id INTEGER PRIMARY KEY, v INTEGER);",
        0,
    );
    expect_exec(&mut setup, "INSERT INTO t VALUES (1, 10), (2, 20);", 2);
    let mut s1 = SQL::new(t.db.clone());
    let mut s2 = SQL::new(t.db.clone());

    expect_query_err(
        &mut s1,
        "SELECT v FROM t WHERE id = 1 FOR SHARE;",
        Error::NoTransaction,
    );
    expect_exec(&mut s1, "BEGIN;", 0);
    expect_exec(&mut s2, "BEGIN;", 0);
    expect_query(&mut s1, "SELECT v FROM t WHERE id = 1 FOR SHARE;", &["10"]);
    // Shared readers coexist.
    expect_query(&mut s2, "SELECT v FROM t WHERE id = 1 FOR SHARE;", &["10"]);
    // Upgrading to X fails while the other S holder remains.
    expect_query_err(
        &mut s2,
        "SELECT v FROM t WHERE id = 1 FOR UPDATE;",
        Error::LockConflict,
    );
    expect_exec(&mut s2, "ROLLBACK;", 0);

    // Once the other S holder rolls back, s1 upgrades S->X on write and commits.
    expect_exec(&mut s1, "UPDATE t SET v = 11 WHERE id = 1;", 1);
    expect_exec(&mut s1, "COMMIT;", 0);

    // A shared reader now sees the committed value.
    expect_exec(&mut s2, "BEGIN;", 0);
    expect_query(&mut s2, "SELECT v FROM t WHERE id = 1 FOR SHARE;", &["11"]);
    // Exclusive readers conflict with the shared lock and NOWAIT reports immediately.
    let mut s3 = SQL::new(t.db.clone());
    expect_exec(&mut s3, "BEGIN;", 0);
    expect_query_err(
        &mut s3,
        "SELECT v FROM t WHERE id = 1 FOR UPDATE NOWAIT;",
        Error::LockConflict,
    );
    // A writer also conflicts with the shared lock.
    expect_exec_err(
        &mut s3,
        "UPDATE t SET v = 99 WHERE id = 1;",
        Error::LockConflict,
    );
    expect_exec(&mut s3, "ROLLBACK;", 0);
    expect_exec(&mut s2, "ROLLBACK;", 0);
    expect_query_err(
        &mut s3,
        "SELECT v FROM t WHERE id = 1 FOR SHARE;",
        Error::NoTransaction,
    );
}

#[test]
fn sql_lock_wait_timeout_and_skip_locked() {
    let t = open_test_sql_db();
    let mut setup = SQL::new(t.db.clone());
    expect_exec(
        &mut setup,
        "CREATE TABLE t (id INTEGER PRIMARY KEY, v INTEGER);",
        0,
    );
    expect_exec(
        &mut setup,
        "INSERT INTO t VALUES (1, 10), (2, 20), (3, 30);",
        3,
    );
    let mut s1 = SQL::new(t.db.clone());
    let mut s2 = SQL::new(t.db.clone());
    expect_exec(&mut s1, "BEGIN;", 0);
    expect_exec(&mut s2, "BEGIN;", 0);
    expect_query(&mut s1, "SELECT v FROM t WHERE id = 1 FOR UPDATE;", &["10"]);

    // WAIT ms times out, leaves no waiter, and maps to SQL LockTimeout.
    let started = std::time::Instant::now();
    expect_query_err(
        &mut s2,
        "SELECT v FROM t WHERE id = 1 FOR UPDATE WAIT 25;",
        Error::LockTimeout,
    );
    assert!(started.elapsed() >= std::time::Duration::from_millis(15));
    expect_exec(&mut s2, "ROLLBACK;", 0);

    // SKIP LOCKED omits the locked row and returns the other rows.
    expect_exec(&mut s2, "BEGIN;", 0);
    expect_query(
        &mut s2,
        "SELECT id FROM t ORDER BY id FOR UPDATE SKIP LOCKED;",
        &["2", "3"],
    );
    expect_exec(&mut s2, "COMMIT;", 0);
    expect_exec(&mut s1, "ROLLBACK;", 0);
    expect_query(
        &mut setup,
        "SELECT id FROM t ORDER BY id;",
        &["1", "2", "3"],
    );

    // Restrictions apply to FOR SHARE too.
    expect_exec(&mut s1, "BEGIN;", 0);
    expect_query_err(
        &mut s1,
        "SELECT COUNT(*) FROM t FOR SHARE;",
        Error::ForUpdateUnsupported,
    );
    expect_exec(&mut s1, "ROLLBACK;", 0);
}

#[test]
fn sql_lock_table_parser() {
    let lt = |src: &str| -> LockTable {
        let parsed = parse(src).unwrap_or_else(|e| panic!("parse({src:?}): {e}"));
        let Stmt::LockTable(lt) = parsed.stmt else {
            panic!("not LOCK TABLE");
        };
        lt
    };
    assert_eq!(
        lt("LOCK TABLE t IN SHARE MODE;"),
        LockTable {
            table: "t".to_string(),
            mode: TableLockMode::Share,
            wait: SelectLockWait::NoWait,
        }
    );
    assert_eq!(
        lt("LOCK TABLE t IN EXCLUSIVE MODE;"),
        LockTable {
            table: "t".to_string(),
            mode: TableLockMode::Exclusive,
            wait: SelectLockWait::NoWait,
        }
    );
    assert_eq!(
        lt("LOCK TABLE t IN EXCLUSIVE MODE WAIT 25;"),
        LockTable {
            table: "t".to_string(),
            mode: TableLockMode::Exclusive,
            wait: SelectLockWait::TimeoutMillis(25),
        }
    );
    assert_eq!(
        lt("LOCK TABLE t IN SHARE MODE WAIT FOREVER;"),
        LockTable {
            table: "t".to_string(),
            mode: TableLockMode::Share,
            wait: SelectLockWait::Forever,
        }
    );
    assert_eq!(
        parse("LOCK TABLE t IN SHARE;").unwrap_err(),
        Error::UnexpectedToken
    );
    assert_eq!(
        parse("LOCK TABLE t IN BOGUS MODE;").unwrap_err(),
        Error::UnexpectedToken
    );
}

#[test]
fn sql_lock_table_modes_and_hierarchy() {
    let t = open_test_sql_db();
    let mut setup = SQL::new(t.db.clone());
    expect_exec(
        &mut setup,
        "CREATE TABLE t (id INTEGER PRIMARY KEY, v INTEGER);",
        0,
    );
    expect_exec(&mut setup, "INSERT INTO t VALUES (1, 10), (2, 20);", 2);
    let mut s1 = SQL::new(t.db.clone());
    let mut s2 = SQL::new(t.db.clone());
    let mut s3 = SQL::new(t.db.clone());
    let mut s4 = SQL::new(t.db.clone());

    expect_exec_err(&mut s1, "LOCK TABLE t IN SHARE MODE;", Error::NoTransaction);
    expect_exec(&mut s1, "BEGIN;", 0);
    expect_exec(&mut s2, "BEGIN;", 0);
    expect_exec(&mut s1, "LOCK TABLE t IN SHARE MODE;", 0);
    expect_exec(&mut s2, "LOCK TABLE t IN SHARE MODE;", 0);
    expect_exec(&mut s3, "BEGIN;", 0);
    expect_exec_err(
        &mut s3,
        "LOCK TABLE t IN EXCLUSIVE MODE;",
        Error::LockConflict,
    );
    expect_exec(&mut s3, "ROLLBACK;", 0);

    // Row-level S lock only needs table IS, compatible with table SHARE.
    expect_exec(&mut s4, "BEGIN;", 0);
    expect_query(&mut s4, "SELECT v FROM t WHERE id = 1 FOR SHARE;", &["10"]);
    // Upgrading the row lock to X needs table IX, which conflicts with SHARE.
    expect_exec_err(
        &mut s4,
        "UPDATE t SET v = 11 WHERE id = 1;",
        Error::LockConflict,
    );
    expect_exec(&mut s4, "ROLLBACK;", 0);
    expect_exec(&mut s1, "ROLLBACK;", 0);
    expect_exec(&mut s2, "ROLLBACK;", 0);

    // Row-level X implies table IX, which conflicts with table SHARE/EXCLUSIVE.
    expect_exec(&mut s1, "BEGIN;", 0);
    expect_query(&mut s1, "SELECT v FROM t WHERE id = 1 FOR UPDATE;", &["10"]);
    let mut s2 = SQL::new(t.db.clone());
    expect_exec(&mut s2, "BEGIN;", 0);
    expect_exec_err(&mut s2, "LOCK TABLE t IN SHARE MODE;", Error::LockConflict);
    expect_exec(&mut s2, "ROLLBACK;", 0);
    expect_exec(&mut s2, "BEGIN;", 0);
    expect_exec_err(
        &mut s2,
        "LOCK TABLE t IN EXCLUSIVE MODE;",
        Error::LockConflict,
    );
    expect_exec(&mut s2, "ROLLBACK;", 0);
    expect_exec(&mut s1, "ROLLBACK;", 0);

    // Table EXCLUSIVE blocks row locks and explicit-transaction DML.
    expect_exec(&mut s1, "BEGIN;", 0);
    expect_exec(&mut s1, "LOCK TABLE t IN EXCLUSIVE MODE;", 0);
    let mut s2 = SQL::new(t.db.clone());
    expect_exec(&mut s2, "BEGIN;", 0);
    expect_query_err(
        &mut s2,
        "SELECT v FROM t WHERE id = 1 FOR SHARE;",
        Error::LockConflict,
    );
    expect_exec(&mut s2, "ROLLBACK;", 0);
    expect_exec(&mut s2, "BEGIN;", 0);
    expect_exec_err(
        &mut s2,
        "INSERT INTO t VALUES (3, 30);",
        Error::LockConflict,
    );
    expect_exec(&mut s2, "ROLLBACK;", 0);
    // Plain MVCC reads are not blocked by table locks.
    expect_query(&mut s2, "SELECT id FROM t ORDER BY id;", &["1", "2"]);
    expect_exec(&mut s1, "ROLLBACK;", 0);
    expect_query(
        &mut setup,
        "SELECT id, v FROM t ORDER BY id;",
        &["1|10", "2|20"],
    );
}

#[test]
fn sql_lock_table_wait_timeout_and_ddl_locks() {
    let t = open_test_sql_db();
    let mut setup = SQL::new(t.db.clone());
    expect_exec(
        &mut setup,
        "CREATE TABLE t (id INTEGER PRIMARY KEY, v INTEGER);",
        0,
    );
    expect_exec(&mut setup, "INSERT INTO t VALUES (1, 10), (2, 20);", 2);
    expect_exec(
        &mut setup,
        "CREATE TABLE u (id INTEGER PRIMARY KEY, v INTEGER);",
        0,
    );
    expect_exec(&mut setup, "INSERT INTO u VALUES (1, 1);", 1);
    let mut s1 = SQL::new(t.db.clone());
    let mut s2 = SQL::new(t.db.clone());
    expect_exec(&mut s1, "BEGIN;", 0);
    expect_exec(&mut s2, "BEGIN;", 0);
    expect_exec(&mut s1, "LOCK TABLE t IN EXCLUSIVE MODE;", 0);

    let started = std::time::Instant::now();
    expect_exec_err(
        &mut s2,
        "LOCK TABLE t IN SHARE MODE WAIT 25;",
        Error::LockTimeout,
    );
    assert!(started.elapsed() >= std::time::Duration::from_millis(15));
    expect_exec(&mut s2, "ROLLBACK;", 0);

    // DDL acquires table X + metadata X and conflicts with an existing table lock.
    expect_exec(&mut s2, "BEGIN;", 0);
    expect_exec_err(&mut s2, "DROP TABLE t;", Error::LockConflict);
    expect_exec(&mut s2, "ROLLBACK;", 0);
    expect_exec(&mut s2, "BEGIN;", 0);
    expect_exec_err(
        &mut s2,
        "INSERT INTO t VALUES (3, 30);",
        Error::LockConflict,
    );
    expect_exec(&mut s2, "ROLLBACK;", 0);
    expect_exec(&mut s1, "ROLLBACK;", 0);

    // DDL holds table X: concurrent explicit DML conflicts; rollback keeps table.
    expect_exec(&mut s1, "BEGIN;", 0);
    expect_exec(&mut s1, "DROP TABLE u;", 1);
    expect_exec(&mut s2, "BEGIN;", 0);
    expect_exec_err(&mut s2, "INSERT INTO u VALUES (2, 2);", Error::LockConflict);
    expect_exec(&mut s2, "ROLLBACK;", 0);
    expect_exec(&mut s1, "ROLLBACK;", 0);
    expect_query(&mut setup, "SELECT id FROM u ORDER BY id;", &["1"]);

    // CREATE TABLE holds a metadata X lock: same-name concurrent create fails.
    expect_exec(&mut s1, "BEGIN;", 0);
    expect_exec(
        &mut s1,
        "CREATE TABLE meta_new (id INTEGER PRIMARY KEY);",
        0,
    );
    expect_exec(&mut s2, "BEGIN;", 0);
    expect_exec_err(
        &mut s2,
        "CREATE TABLE meta_new (id INTEGER PRIMARY KEY);",
        Error::LockConflict,
    );
    expect_exec(&mut s2, "ROLLBACK;", 0);
    expect_exec(&mut s1, "ROLLBACK;", 0);
    expect_query_err(&mut setup, "SELECT * FROM meta_new;", Error::TableNotFound);
}

#[test]
fn sql_index_prefix_range_lock_blocks_phantom_inserts() {
    let t = open_test_sql_db();
    let mut setup = SQL::new(t.db.clone());
    expect_exec(
        &mut setup,
        "CREATE TABLE t (id INTEGER PRIMARY KEY, grp INTEGER, v INTEGER);",
        0,
    );
    expect_exec(
        &mut setup,
        "INSERT INTO t VALUES (1, 10, 100), (2, 20, 200);",
        2,
    );
    expect_exec(&mut setup, "CREATE INDEX ig ON t (grp);", 0);
    let mut s1 = SQL::new(t.db.clone());
    let mut s2 = SQL::new(t.db.clone());
    expect_exec(&mut s1, "BEGIN;", 0);
    expect_query(
        &mut s1,
        "SELECT id FROM t WHERE grp = 10 FOR UPDATE;",
        &["1"],
    );
    // A phantom insert into the locked index prefix conflicts with the gap lock.
    expect_exec(&mut s2, "BEGIN;", 0);
    expect_exec_err(
        &mut s2,
        "INSERT INTO t VALUES (3, 10, 300);",
        Error::LockConflict,
    );
    expect_exec(&mut s2, "ROLLBACK;", 0);
    // Inserting into another group outside the range lock succeeds.
    expect_exec(&mut s2, "BEGIN;", 0);
    expect_exec(&mut s2, "INSERT INTO t VALUES (4, 20, 400);", 1);
    expect_exec(&mut s2, "COMMIT;", 0);
    // Moving an existing row into the locked group also conflicts.
    expect_exec(&mut s2, "BEGIN;", 0);
    expect_exec_err(
        &mut s2,
        "UPDATE t SET grp = 10 WHERE id = 2;",
        Error::LockConflict,
    );
    expect_exec(&mut s2, "ROLLBACK;", 0);
    expect_exec(&mut s1, "COMMIT;", 0);
    expect_query(
        &mut setup,
        "SELECT id FROM t ORDER BY id;",
        &["1", "2", "4"],
    );

    // After release, the phantom insert into the previously locked prefix works.
    expect_exec(&mut setup, "INSERT INTO t VALUES (5, 10, 500);", 1);
    expect_query(
        &mut setup,
        "SELECT id FROM t ORDER BY id;",
        &["1", "2", "4", "5"],
    );
}

#[test]
fn sql_autocommit_dml_respects_explicit_table_and_row_locks() {
    let t = open_test_sql_db();
    let mut setup = SQL::new(t.db.clone());
    expect_exec(
        &mut setup,
        "CREATE TABLE t (id INTEGER PRIMARY KEY, v INTEGER);",
        0,
    );
    expect_exec(&mut setup, "INSERT INTO t VALUES (1, 10), (2, 20);", 2);
    let mut s1 = SQL::new(t.db.clone());
    let mut s2 = SQL::new(t.db.clone());
    expect_exec(&mut s1, "BEGIN;", 0);
    expect_exec(&mut s1, "LOCK TABLE t IN SHARE MODE;", 0);
    // Autocommit DML creates an implicit transaction and respects table locks.
    expect_exec_err(
        &mut s2,
        "INSERT INTO t VALUES (3, 30);",
        Error::LockConflict,
    );
    expect_exec_err(
        &mut s2,
        "UPDATE t SET v = 11 WHERE id = 1;",
        Error::LockConflict,
    );
    expect_exec_err(&mut s2, "DELETE FROM t WHERE id = 2;", Error::LockConflict);
    expect_exec(&mut s1, "ROLLBACK;", 0);
    expect_exec(&mut s2, "INSERT INTO t VALUES (3, 30);", 1);

    // Row-level FOR UPDATE blocks only the locked row for autocommit writes.
    expect_exec(&mut s1, "BEGIN;", 0);
    expect_query(&mut s1, "SELECT v FROM t WHERE id = 1 FOR UPDATE;", &["10"]);
    expect_exec_err(
        &mut s2,
        "UPDATE t SET v = 99 WHERE id = 1;",
        Error::LockConflict,
    );
    expect_exec(&mut s2, "UPDATE t SET v = 22 WHERE id = 2;", 1);
    expect_exec(&mut s1, "ROLLBACK;", 0);
    expect_query(
        &mut setup,
        "SELECT id, v FROM t ORDER BY id;",
        &["1|10", "2|22", "3|30"],
    );
}

#[test]
fn sql_autocommit_ddl_respects_explicit_table_locks() {
    let t = open_test_sql_db();
    let mut setup = SQL::new(t.db.clone());
    expect_exec(
        &mut setup,
        "CREATE TABLE t (id INTEGER PRIMARY KEY, v INTEGER);",
        0,
    );
    expect_exec(&mut setup, "INSERT INTO t VALUES (1, 10);", 1);
    let mut s1 = SQL::new(t.db.clone());
    let mut s2 = SQL::new(t.db.clone());
    expect_exec(&mut s1, "BEGIN;", 0);
    expect_exec(&mut s1, "LOCK TABLE t IN SHARE MODE;", 0);
    expect_exec_err(&mut s2, "DROP TABLE t;", Error::LockConflict);
    expect_exec_err(&mut s2, "CREATE INDEX ix ON t (v);", Error::LockConflict);
    expect_exec(&mut s1, "ROLLBACK;", 0);
    expect_exec(&mut s2, "CREATE INDEX ix ON t (v);", 0);
    expect_exec(&mut s2, "DROP INDEX ix;", 0);
    expect_exec(&mut s2, "DROP TABLE t;", 1);
    expect_query_err(&mut setup, "SELECT * FROM t;", Error::TableNotFound);
}

#[test]
fn sql_autocommit_unique_claims_serialize_concurrent_inserts() {
    let t = open_test_sql_db();
    let mut setup = SQL::new(t.db.clone());
    expect_exec(
        &mut setup,
        "CREATE TABLE u (id INTEGER PRIMARY KEY, email TEXT);",
        0,
    );
    expect_exec(&mut setup, "CREATE UNIQUE INDEX ux ON u (email);", 0);
    let db = t.db.clone();
    let barrier = std::sync::Arc::new(std::sync::Barrier::new(2));
    let mut handles = Vec::new();
    for id in 1..=2 {
        let db = db.clone();
        let barrier = barrier.clone();
        handles.push(std::thread::spawn(move || {
            let mut s = SQL::new(db);
            barrier.wait();
            s.exec(&format!("INSERT INTO u VALUES ({id}, 'same@example.com');"))
        }));
    }
    let outcomes: Vec<Result<u64>> = handles
        .into_iter()
        .map(|h| h.join().expect("join insert"))
        .collect();
    assert_eq!(outcomes.iter().filter(|r| r.is_ok()).count(), 1);
    assert_eq!(outcomes.iter().filter(|r| r.is_err()).count(), 1);
    assert!(outcomes.iter().any(|r| matches!(
        r,
        Err(Error::DuplicateKey) | Err(Error::LockConflict) | Err(Error::WriteConflict)
    )));
    expect_query(&mut setup, "SELECT COUNT(*) FROM u;", &["1"]);
}

#[test]
fn sql_unique_claim_released_before_commit_still_conflicts_with_stale_snapshot() {
    let t = open_test_sql_db();
    let mut setup = SQL::new(t.db.clone());
    expect_exec(
        &mut setup,
        "CREATE TABLE u (id INTEGER PRIMARY KEY, email TEXT);",
        0,
    );
    expect_exec(&mut setup, "CREATE UNIQUE INDEX ux ON u (email);", 0);
    let mut s1 = SQL::new(t.db.clone());
    let mut s2 = SQL::new(t.db.clone());
    // Both snapshots predate either insert; s2 checks uniqueness only after
    // s1 has already committed and released its pending unique claim.
    expect_exec(&mut s1, "BEGIN;", 0);
    expect_exec(&mut s2, "BEGIN;", 0);
    expect_exec(&mut s1, "INSERT INTO u VALUES (1, 'dup@example.com');", 1);
    expect_exec(&mut s1, "COMMIT;", 0);
    expect_exec(&mut s2, "INSERT INTO u VALUES (2, 'dup@example.com');", 1);
    expect_exec_err(&mut s2, "COMMIT;", Error::WriteConflict);
    expect_query(&mut setup, "SELECT COUNT(*) FROM u;", &["1"]);
    expect_query(&mut setup, "SELECT id FROM u;", &["1"]);
}
