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
fn txn_row_bearing_ddl_conflicts_with_concurrent_writes() {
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

    // Concurrent INSERT commits before DROP TABLE's txn -> fence conflict.
    s1.exec("BEGIN;").expect("begin s1");
    s1.exec("DROP TABLE t;").expect("drop t");
    s2.exec("INSERT INTO t VALUES (2, 20);").expect("insert s2");
    let err = s1.exec("COMMIT;").expect_err("commit should conflict");
    assert_eq!(err, Error::WriteConflict);
    expect_query(
        &mut s2,
        "SELECT id, v FROM t ORDER BY id;",
        &["1|10", "2|20"],
    );

    // Reverse order: DROP TABLE commits first; the concurrent insert's schema
    // check aborts instead of recreating an orphan row.
    setup
        .exec("CREATE TABLE t2 (id INTEGER PRIMARY KEY, v INTEGER);")
        .expect("create t2");
    setup
        .exec("INSERT INTO t2 VALUES (1, 1);")
        .expect("insert t2");
    s1.exec("BEGIN;").expect("begin s1");
    s1.exec("DROP TABLE t2;").expect("drop t2");
    s2.exec("BEGIN;").expect("begin s2");
    s2.exec("INSERT INTO t2 VALUES (2, 2);")
        .expect("insert t2 s2");
    s1.exec("COMMIT;").expect("commit s1");
    let err = s2.exec("COMMIT;").expect_err("commit s2 conflict");
    assert_eq!(err, Error::WriteConflict);
    expect_query_err(&mut setup, "SELECT * FROM t2;", Error::TableNotFound);

    // CREATE INDEX backfill cannot commit while a concurrent row slipped in.
    setup
        .exec("CREATE TABLE t3 (id INTEGER PRIMARY KEY, v INTEGER);")
        .expect("create t3");
    setup
        .exec("INSERT INTO t3 VALUES (1, 1);")
        .expect("insert t3");
    s1.exec("BEGIN;").expect("begin s1");
    s1.exec("CREATE INDEX ix ON t3 (v);").expect("create index");
    s2.exec("INSERT INTO t3 VALUES (2, 2);")
        .expect("insert t3 s2");
    let err = s1
        .exec("COMMIT;")
        .expect_err("create index commit conflict");
    assert_eq!(err, Error::WriteConflict);
    setup
        .exec("CREATE INDEX ix ON t3 (v);")
        .expect("CREATE INDEX after rollback");
    expect_query(&mut setup, "SELECT id FROM t3 WHERE v = 2;", &["2"]);
}

#[test]
fn vector_index_reindex_conflicts_with_concurrent_writer_read_of_centroids() {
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
    // Buffers a row using the centroid image read at this snapshot.
    expect_exec(&mut s1, "INSERT INTO docs VALUES (3, '[0.5,0.5]');", 1);
    expect_exec(&mut s2, "REINDEX INDEX vx;", 0);
    let err = s1
        .exec("COMMIT;")
        .expect_err("writer commit after concurrent REINDEX");
    assert_eq!(err, Error::WriteConflict);
    expect_query(&mut setup, "SELECT id FROM docs ORDER BY id;", &["1", "2"]);
}

#[test]
fn sql_hash_join_handles_nulls_duplicates_and_falls_back_cleanly() {
    let t = open_test_sql_db();
    let mut s = SQL::new(t.db.clone());
    expect_exec(
        &mut s,
        "CREATE TABLE l (id INTEGER PRIMARY KEY, k INTEGER, tag TEXT);",
        0,
    );
    expect_exec(
        &mut s,
        "CREATE TABLE r (id INTEGER PRIMARY KEY, k INTEGER, v TEXT);",
        0,
    );
    expect_exec(
        &mut s,
        "INSERT INTO l VALUES (1, 1, 'x'), (2, 2, 'y'), (3, NULL, NULL);",
        3,
    );
    expect_exec(
        &mut s,
        "INSERT INTO r VALUES (10, 2, 'y'), (11, 1, 'x'), (12, 1, 'x'), (13, NULL, NULL);",
        4,
    );
    // Both orientations, integer and text keys, duplicates, NULLs, and the
    // nested-loop fallback for a compound ON predicate must agree.
    for on in [
        "r.k = l.k",
        "l.k = r.k",
        "r.v = l.tag",
        "l.tag = r.v",
        "l.k = r.k AND r.id <> 12",
        "l.k + 0 = r.k",
    ] {
        let q = format!("SELECT l.id, r.id FROM l INNER JOIN r ON {on} ORDER BY l.id, r.id;");
        let want: &[&str] = if on.contains("r.id <> 12") {
            &["1|11", "2|10"]
        } else {
            &["1|11", "1|12", "2|10"]
        };
        expect_query(&mut s, &q, want);
    }
    expect_query(
        &mut s,
        "SELECT l.id, COUNT(r.id) FROM l INNER JOIN r ON r.k = l.k GROUP BY l.id ORDER BY l.id;",
        &["1|2", "2|1"],
    );
}

#[test]
fn sql_batched_fetches_see_transaction_overlay_and_aggregate_dedup() {
    let t = open_test_sql_db();
    let mut s = SQL::new(t.db.clone());
    expect_exec(
        &mut s,
        "CREATE TABLE items (id INTEGER PRIMARY KEY, cat INTEGER, name TEXT);",
        0,
    );
    expect_exec(
        &mut s,
        "INSERT INTO items VALUES (1, 1, 'a'), (2, 1, 'b'), (3, 2, 'c');",
        3,
    );
    expect_exec(&mut s, "CREATE INDEX items_cat ON items (cat);", 0);
    t.db.flush().expect("flush items");

    expect_exec(&mut s, "BEGIN;", 0);
    expect_exec(&mut s, "UPDATE items SET name = 'a-new' WHERE id = 1;", 1);
    expect_exec(&mut s, "INSERT INTO items VALUES (4, 1, 'd');", 1);
    expect_query(
        &mut s,
        "SELECT id, name FROM items WHERE cat = 1 ORDER BY id;",
        &["1|a-new", "2|b", "4|d"],
    );
    expect_query(
        &mut s,
        "SELECT SUM(cat), SUM(cat), COUNT(*), COUNT(*) FROM items;",
        &["5|5|4|4"],
    );
    expect_exec(&mut s, "COMMIT;", 0);
    expect_query(
        &mut s,
        "SELECT id, name FROM items WHERE cat = 1 ORDER BY id;",
        &["1|a-new", "2|b", "4|d"],
    );

    expect_exec(
        &mut s,
        "CREATE TABLE docs (id INTEGER PRIMARY KEY, emb VECTOR(2));",
        0,
    );
    expect_exec(
        &mut s,
        "INSERT INTO docs VALUES (1, '[0,0]'), (2, '[10,0]'), (3, '[20,0]');",
        3,
    );
    expect_exec(
        &mut s,
        "CREATE VECTOR INDEX dv ON docs (emb) LISTS 2 NPROBE 2 METRIC l2;",
        0,
    );
    t.db.flush().expect("flush docs");
    expect_exec(&mut s, "BEGIN;", 0);
    expect_exec(&mut s, "INSERT INTO docs VALUES (4, '[0.1,0]');", 1);
    expect_query(
        &mut s,
        "SELECT id FROM docs ORDER BY l2_distance(emb, '[0,0]') LIMIT 2;",
        &["1", "4"],
    );
    expect_exec(&mut s, "ROLLBACK;", 0);
    expect_query(
        &mut s,
        "SELECT id FROM docs ORDER BY l2_distance(emb, '[0,0]') LIMIT 2;",
        &["1", "2"],
    );
}

#[test]
fn sql_scan_values_many_preserves_prefix_order_and_overlay() {
    let t = open_test_sql_db();
    for (k, v) in [
        ("p/t/i/1/a", "1a"),
        ("p/t/i/1/b", "1b"),
        ("p/t/i/2/a", "2a"),
        ("p/t/i/3/a", "3a"),
        ("p/t/o/x", "ox"),
    ] {
        t.db.set(k.as_bytes(), v.as_bytes()).expect("set");
    }
    let mut s = SQL::new(t.db.clone());
    let prefixes = vec![
        b"p/t/i/2/".to_vec(),
        b"p/t/i/1/".to_vec(),
        b"p/t/i/2/".to_vec(),
    ];
    let got = s
        .s_scan_values_many(b"p/t/i/", &prefixes)
        .expect("multi-prefix scan");
    assert_eq!(
        got,
        vec![
            b"2a".to_vec(),
            b"1a".to_vec(),
            b"1b".to_vec(),
            b"2a".to_vec()
        ]
    );
    assert!(s.s_scan_values_many(b"p/t/i/", &[]).unwrap().is_empty());

    expect_exec(&mut s, "BEGIN;", 0);
    {
        let tx = s.txn.as_mut().expect("txn");
        tx.set(b"p/t/i/1/c", b"1c").unwrap();
        tx.set(b"p/t/i/2/z", b"2z").unwrap();
    }
    let got_txn = s
        .s_scan_values_many(b"p/t/i/", &prefixes)
        .expect("txn multi-prefix scan");
    assert_eq!(
        got_txn,
        vec![
            b"2a".to_vec(),
            b"2z".to_vec(),
            b"1a".to_vec(),
            b"1b".to_vec(),
            b"1c".to_vec(),
            b"2a".to_vec(),
            b"2z".to_vec()
        ]
    );
    expect_exec(&mut s, "ROLLBACK;", 0);
}
