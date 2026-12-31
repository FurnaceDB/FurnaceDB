use super::support::*;
use crate::exec::BatchConfig;
use crate::*;

fn grid_of(rs: &ResultSet) -> Vec<String> {
    rs.rows
        .iter()
        .map(|row| {
            row.iter()
                .map(|v| v.render().unwrap_or_default())
                .collect::<Vec<_>>()
                .join("|")
        })
        .collect()
}

fn join_setup() -> (SQL, TestDb) {
    let t = open_test_sql_db();
    let mut s = SQL::new(t.db.clone());
    expect_exec(
        &mut s,
        "CREATE TABLE a (id INTEGER PRIMARY KEY, k INTEGER, s TEXT, r REAL);",
        0,
    );
    expect_exec(
        &mut s,
        "CREATE TABLE b (id INTEGER PRIMARY KEY, k INTEGER, s TEXT, r REAL, tag TEXT);",
        0,
    );
    expect_exec(
        &mut s,
        "INSERT INTO a VALUES (1, 10, 'x', 1.5), (2, 20, 'y', 2.5), (3, 10, 'x', 3.5), (4, NULL, NULL, NULL);",
        4,
    );
    expect_exec(
        &mut s,
        "INSERT INTO b VALUES (10, 10, 'x', 1.5, 'b10'), (11, 10, 'x', 1.5, 'b11'), (12, 20, 'y', 2.5, 'b12'), (13, NULL, 'x', NULL, 'b13'), (14, 30, 'z', 9.5, 'b14');",
        5,
    );
    (s, t)
}

#[test]
fn hash_join_matches_nested_loop_and_uses_hash_plan() {
    let (mut s, _t) = join_setup();
    let q = "SELECT a.id, b.id, b.tag FROM a JOIN b ON a.k = b.k ORDER BY a.id, b.id;";
    let rs = s.query(q).expect("hash join");
    assert_eq!(
        grid_of(&rs),
        vec!["1|10|b10", "1|11|b11", "2|12|b12", "3|10|b10", "3|11|b11"]
    );
    let profile = s.last_profile().expect("profile");
    assert!(
        profile
            .operators
            .iter()
            .any(|op| op.kind == OperatorKind::Join && op.name.starts_with("Hash Join b")),
        "{:?}",
        profile.operators
    );

    // Equivalent predicate with a non-equi expression forces nested loop; the
    // result and row order must match exactly.
    let q_nl = "SELECT a.id, b.id, b.tag FROM a JOIN b ON a.k + 0 = b.k ORDER BY a.id, b.id;";
    let rs2 = s.query(q_nl).expect("nested loop fallback");
    assert_eq!(grid_of(&rs2), grid_of(&rs));
    let profile2 = s.last_profile().expect("profile");
    assert!(profile2
        .operators
        .iter()
        .any(|op| op.kind == OperatorKind::Join && op.name.starts_with("Nested Loop Join b")));

    // Multi-key join (numeric + text), duplicates and no null-key matches.
    let rs = s
        .query("SELECT a.id, b.id FROM a JOIN b ON a.k = b.k AND a.s = b.s ORDER BY a.id, b.id;")
        .expect("multi-key");
    assert_eq!(grid_of(&rs), vec!["1|10", "1|11", "2|12", "3|10", "3|11"]);
    // Residual predicate on top of equi key.
    let rs = s
        .query("SELECT a.id, b.id FROM a JOIN b ON a.k = b.k AND b.id >= 12 ORDER BY a.id, b.id;")
        .expect("residual");
    assert_eq!(grid_of(&rs), vec!["2|12"]);
    // Empty result with NULL keys only.
    let rs = s
        .query("SELECT a.id, b.id FROM a JOIN b ON a.k = b.k WHERE a.k IS NULL;")
        .expect("null join");
    assert!(rs.rows.is_empty());
}

#[test]
fn hash_join_cross_type_and_large_integer_collision_residual() {
    let t = open_test_sql_db();
    let mut s = SQL::new(t.db.clone());
    expect_exec(
        &mut s,
        "CREATE TABLE li (id INTEGER PRIMARY KEY, v INTEGER);",
        0,
    );
    expect_exec(
        &mut s,
        "CREATE TABLE ri (id INTEGER PRIMARY KEY, v INTEGER);",
        0,
    );
    // Adjacent integers near 2^53 collide in f64 bucket keys; exact SQL
    // integer comparison must exclude the non-equal one via residual ON.
    expect_exec(&mut s, "INSERT INTO li VALUES (1, 9007199254740992);", 1);
    expect_exec(
        &mut s,
        "INSERT INTO ri VALUES (10, 9007199254740992), (11, 9007199254740993);",
        2,
    );
    let rs = s
        .query("SELECT li.id, ri.id FROM li JOIN ri ON li.v = ri.v ORDER BY ri.id;")
        .expect("big int join");
    assert_eq!(grid_of(&rs), vec!["1|10"]);

    // INTEGER = REAL cross-type equality uses f64 comparison semantics.
    expect_exec(
        &mut s,
        "CREATE TABLE rj (id INTEGER PRIMARY KEY, v REAL);",
        0,
    );
    expect_exec(
        &mut s,
        "CREATE TABLE rk (id INTEGER PRIMARY KEY, v REAL);",
        0,
    );
    expect_exec(
        &mut s,
        "INSERT INTO rj VALUES (1, -0.0), (2, 1.0), (3, 2.5);",
        3,
    );
    expect_exec(
        &mut s,
        "INSERT INTO rk VALUES (1, 0.0), (2, 1), (3, 2.5);",
        3,
    );
    let rs = s
        .query("SELECT rj.id, rk.id FROM rj JOIN rk ON rj.v = rk.v ORDER BY rj.id, rk.id;")
        .expect("real join");
    assert_eq!(grid_of(&rs), vec!["1|1", "2|2", "3|3"]);

    // Mixed INTEGER/REAL column join.
    expect_exec(
        &mut s,
        "CREATE TABLE mi (id INTEGER PRIMARY KEY, v INTEGER);",
        0,
    );
    expect_exec(
        &mut s,
        "CREATE TABLE mr (id INTEGER PRIMARY KEY, v REAL);",
        0,
    );
    expect_exec(&mut s, "INSERT INTO mi VALUES (1, 1), (2, 2);", 2);
    expect_exec(&mut s, "INSERT INTO mr VALUES (10, 1.0), (11, 2.5);", 2);
    let rs = s
        .query("SELECT mi.id, mr.id FROM mi JOIN mr ON mi.v = mr.v ORDER BY mi.id;")
        .expect("mixed numeric join");
    assert_eq!(grid_of(&rs), vec!["1|10"]);
}

#[test]
fn hash_join_fallback_error_and_limits() {
    let (mut s, _t) = join_setup();
    // Potential error in ON forces nested loop and remains visible even with
    // LIMIT 1.
    expect_query_err(
        &mut s,
        "SELECT a.id, b.id FROM a JOIN b ON a.k = b.k AND 1/0 = 1 LIMIT 1;",
        Error::DivisionByZero,
    );
    // Non-equi join falls back to nested loop.
    let rs = s
        .query("SELECT a.id, b.id FROM a JOIN b ON a.k < b.k ORDER BY a.id, b.id;")
        .expect("non-equi");
    assert!(!rs.rows.is_empty());
    let profile = s.last_profile().expect("profile");
    assert!(profile
        .operators
        .iter()
        .any(|op| op.kind == OperatorKind::Join && op.name.starts_with("Nested Loop Join b")));

    // Memory limit on hash build side returns ResourceExhausted(MemoryBytes).
    let res = s.query_with_options(
        "SELECT a.id, b.id FROM a JOIN b ON a.k = b.k;",
        QueryOptions {
            limits: QueryLimits {
                max_memory_bytes: Some(10),
                ..Default::default()
            },
            cancel: CancelToken::new(),
        },
    );
    assert!(matches!(
        res,
        Err(Error::ResourceExhausted {
            resource: Resource::MemoryBytes,
            ..
        })
    ));
    assert!(s.last_profile().is_none());
}

#[test]
fn hash_join_batch_size_invariance_duplicates_and_three_way() {
    let setup = [
        "CREATE TABLE a (id INTEGER PRIMARY KEY, k INTEGER, s TEXT);",
        "CREATE TABLE b (id INTEGER PRIMARY KEY, k INTEGER, tag TEXT);",
        "CREATE TABLE c (id INTEGER PRIMARY KEY, bid INTEGER, z INTEGER);",
        "INSERT INTO a VALUES (1, 1, 'p'), (2, 1, 'q'), (3, 2, 'p'), (4, NULL, 'n');",
        "INSERT INTO b VALUES (10, 1, 'b1'), (11, 1, 'b2'), (12, 2, 'b3'), (13, NULL, 'bn');",
        "INSERT INTO c VALUES (100, 10, 5), (101, 10, 6), (102, 11, 7), (103, 12, 8);",
    ];
    let queries = [
        "SELECT a.id, b.id, c.id FROM a JOIN b ON a.k = b.k JOIN c ON b.id = c.bid ORDER BY a.id, b.id, c.id;",
        "SELECT a.id, b.id FROM a JOIN b ON a.k = b.k ORDER BY a.id DESC, b.id DESC;",
        "SELECT a.id, b.id FROM a JOIN b ON a.k = b.k WHERE b.id >= 11 ORDER BY a.id, b.id LIMIT 5 OFFSET 1;",
        "SELECT a.s, COUNT(*) FROM a JOIN b ON a.k = b.k GROUP BY a.s ORDER BY a.s;",
    ];
    let run = |batch: usize| -> Vec<Vec<String>> {
        let t = open_test_sql_db();
        let mut s = SQL::new(t.db.clone());
        s.set_batch_config(BatchConfig {
            max_rows: batch,
            max_bytes: 1 << 20,
        });
        // Setup needs to run after create statements; use exec for all.
        for stmt in setup {
            s.exec(stmt).unwrap_or_else(|e| panic!("setup {stmt}: {e}"));
        }
        s.set_batch_config(BatchConfig {
            max_rows: batch,
            max_bytes: 1 << 20,
        });
        queries
            .iter()
            .map(|q| {
                let rs = s.query(q).unwrap_or_else(|e| panic!("query {q}: {e}"));
                grid_of(&rs)
            })
            .collect()
    };
    let base = run(1024);
    for batch in [1usize, 2, 3, 7] {
        assert_eq!(run(batch), base, "hash join batch {batch} diverged");
    }
    assert_eq!(base[3], vec!["p|3", "q|2"]);
}
