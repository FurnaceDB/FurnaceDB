use std::fs;

use furnacedb_kv as kv;

use crate::{Error, SQL};

use super::support::{grid, TempDir};

struct SmallDb {
    dir: TempDir,
    db: kv::DB,
}

impl SmallDb {
    fn new(block_size: usize) -> SmallDb {
        let dir = TempDir::new();
        let mut opts = kv::Options::for_tests();
        opts.block_size = block_size;
        opts.persist_sst_metadata = true;
        let db = kv::DB::open(dir.path(), opts).expect("kv open");
        SmallDb { dir, db }
    }
}

impl Drop for SmallDb {
    fn drop(&mut self) {
        let _ = self.db.close();
    }
}

fn rows(res: &crate::ResultSet) -> Vec<String> {
    grid(res)
}

fn query_rows(s: &mut SQL, q: &str) -> Result<Vec<String>, Error> {
    s.query(q).map(|rs| rows(&rs))
}

/// Runs `q` with pruning enabled and disabled on the same session and returns
/// the enabled result after asserting exact result/error parity.
fn compare_modes(s: &mut SQL, q: &str) -> Result<Vec<String>, Error> {
    s.set_skip_index_enabled(true);
    let on = query_rows(s, q);
    let profile_on = s.last_profile().cloned();
    s.set_skip_index_enabled(false);
    let off = query_rows(s, q);
    let profile_off = s.last_profile().cloned();
    s.set_skip_index_enabled(true);
    assert_eq!(on, off, "result mismatch for {q}");
    if let (Some(a), Some(b)) = (profile_on, profile_off) {
        assert!(
            a.rows_read <= b.rows_read,
            "pruning must not read more rows for {q}: {:?} vs {:?}",
            a.rows_read,
            b.rows_read
        );
        assert_eq!(a.result_rows, b.result_rows, "result_rows mismatch for {q}");
        assert_eq!(
            b.blocks_checked, 0,
            "disabled pruning must not attach filters for {q}"
        );
        assert_eq!(
            b.blocks_pruned, 0,
            "disabled pruning must not prune blocks for {q}"
        );
    }
    on
}

#[test]
fn skip_index_prunes_seq_and_pk_ranges_and_matches_baseline() {
    let t = SmallDb::new(64);
    let mut s = SQL::new(t.db.clone());
    s.exec("CREATE TABLE t (id INTEGER PRIMARY KEY, v INTEGER, s TEXT)")
        .unwrap();
    s.exec("CREATE SKIP INDEX ix_v ON t (v) TYPE minmax")
        .unwrap();
    s.exec("CREATE SKIP INDEX ix_s ON t (s) TYPE bloom_filter")
        .unwrap();
    for i in 0..80 {
        s.exec(&format!(
            "INSERT INTO t VALUES ({i}, {}, 'key-{i}')",
            i * 10
        ))
        .unwrap();
    }
    t.db.flush().unwrap();

    // Sequential scan uses the new block filter and prunes real blocks.
    assert_eq!(
        compare_modes(&mut s, "SELECT id, v, s FROM t WHERE v = 500 ORDER BY id").unwrap(),
        vec!["50|500|key-50"]
    );
    let p = s.last_profile().expect("profile").clone();
    // compare_modes leaves the disabled profile as last; re-run enabled.
    let _ = p;
    s.set_skip_index_enabled(true);
    let rs = s
        .query("SELECT id, v, s FROM t WHERE v = 500 ORDER BY id")
        .unwrap();
    assert_eq!(rows(&rs), vec!["50|500|key-50"]);
    let enabled = s.last_profile().expect("enabled profile").clone();
    assert!(enabled.blocks_checked > 0, "{enabled:?}");
    assert!(enabled.blocks_pruned > 0, "{enabled:?}");

    // PRIMARY KEY range scan with a non-PK skip predicate.
    s.query("SELECT id FROM t WHERE id >= 5 AND v = 500 ORDER BY id")
        .unwrap();
    let pk_range_profile = s.last_profile().expect("profile").clone();
    assert_eq!(
        compare_modes(
            &mut s,
            "SELECT id FROM t WHERE id >= 5 AND v = 500 ORDER BY id"
        )
        .unwrap(),
        vec!["50"]
    );
    assert!(pk_range_profile.blocks_pruned > 0, "{pk_range_profile:?}");

    // Bloom equality and IN, plus range/IN/IS NOT NULL coverage.
    assert_eq!(
        compare_modes(&mut s, "SELECT id, s FROM t WHERE s = 'key-7' ORDER BY id").unwrap(),
        vec!["7|key-7"]
    );
    assert_eq!(
        compare_modes(
            &mut s,
            "SELECT id FROM t WHERE s IN ('key-7', 'missing') ORDER BY id"
        )
        .unwrap(),
        vec!["7"]
    );
    assert_eq!(
        compare_modes(
            &mut s,
            "SELECT id FROM t WHERE v BETWEEN 200 AND 230 ORDER BY id"
        )
        .unwrap(),
        vec!["20", "21", "22", "23"]
    );
    assert_eq!(
        compare_modes(
            &mut s,
            "SELECT id FROM t WHERE v IN (0, 790, 9999) ORDER BY id"
        )
        .unwrap(),
        vec!["0", "79"]
    );
    assert_eq!(
        compare_modes(
            &mut s,
            "SELECT id FROM t WHERE v IS NOT NULL AND v > 770 ORDER BY id"
        )
        .unwrap(),
        vec!["78", "79"]
    );
    assert!(
        compare_modes(&mut s, "SELECT id FROM t WHERE v IS NULL ORDER BY id")
            .unwrap()
            .is_empty()
    );

    // EXPLAIN shows the skip-index hook; EXPLAIN ANALYZE shows live counters.
    let ex = s.query("EXPLAIN SELECT id FROM t WHERE v = 500").unwrap();
    let text = rows(&ex).join("\n");
    assert!(text.contains("SkipIndex ix_v [v = 500]"), "{text}");
    let ex_on = s
        .query("EXPLAIN ANALYZE SELECT id FROM t WHERE v = 500")
        .unwrap();
    let text = rows(&ex_on).join("\n");
    assert!(text.contains("SkipIndex ix_v [v = 500]"), "{text}");
    assert!(text.contains("Scan: rows_read="), "{text}");
    let profile = s.last_profile().expect("analyze profile").clone();
    assert!(profile.blocks_pruned > 0, "{profile:?}");
    assert!(
        text.contains(&format!("blocks_pruned={}", profile.blocks_pruned)),
        "{text}"
    );
    assert!(text.contains("Operator Project:"), "{text}");
    s.set_skip_index_enabled(false);
    let ex_off = s.query("EXPLAIN SELECT id FROM t WHERE v = 500").unwrap();
    assert!(!rows(&ex_off).join("\n").contains("SkipIndex"));
    let ex_off = s
        .query("EXPLAIN ANALYZE SELECT id FROM t WHERE v = 500")
        .unwrap();
    assert!(!rows(&ex_off).join("\n").contains("SkipIndex"));
    s.set_skip_index_enabled(true);

    // Primary-key point lookup never attaches a block filter.
    s.query("SELECT id, v FROM t WHERE id = 5").unwrap();
    let p = s.last_profile().expect("profile").clone();
    assert_eq!(p.blocks_checked, 0);
    assert_eq!(p.blocks_pruned, 0);

    // Secondary-index scans never attach the table-row block filter.
    s.exec("CREATE INDEX idx_v ON t (v)").unwrap();
    s.set_skip_index_enabled(true);
    let rs = s
        .query("SELECT id FROM t WHERE v = 500 ORDER BY id")
        .unwrap();
    assert_eq!(rows(&rs), vec!["50"]);
    let p = s.last_profile().expect("profile").clone();
    assert_eq!(p.blocks_checked, 0);
    assert_eq!(p.blocks_pruned, 0);
}

#[test]
fn skip_index_mvcc_updates_deletes_snapshots_and_compaction() {
    let t = SmallDb::new(64);
    let db = t.db.clone();
    let mut s = SQL::new(db.clone());
    s.exec("CREATE TABLE tx (id INTEGER PRIMARY KEY, v INTEGER, s TEXT)")
        .unwrap();
    s.exec("CREATE SKIP INDEX ix_v ON tx (v) TYPE minmax")
        .unwrap();
    s.exec("CREATE SKIP INDEX ix_s ON tx (s) TYPE bloom_filter")
        .unwrap();
    for i in 0..50 {
        s.exec(&format!("INSERT INTO tx VALUES ({i}, {i}, 'key-{i}')"))
            .unwrap();
    }
    db.flush().unwrap();

    // Old snapshot starts before the writer changes values/tombstones.
    let mut reader = SQL::new(db.clone());
    reader.exec("BEGIN").unwrap();
    let mut writer = SQL::new(db.clone());
    writer
        .exec("UPDATE tx SET v = v + 1000, s = 'new' WHERE id IN (2, 4, 6, 8, 10)")
        .unwrap();
    writer
        .exec("DELETE FROM tx WHERE id IN (3, 5, 7, 9)")
        .unwrap();
    writer
        .exec("INSERT INTO tx VALUES (100, 100, 'key-100')")
        .unwrap();
    db.flush().unwrap();

    // Snapshot isolation: the old reader still sees its versions while the
    // newer SST blocks are skipped/verified against the pinned transaction.
    assert_eq!(
        compare_modes(
            &mut reader,
            "SELECT id, v, s FROM tx WHERE v = 10 ORDER BY id"
        )
        .unwrap(),
        vec!["10|10|key-10"]
    );
    assert_eq!(
        compare_modes(&mut reader, "SELECT id FROM tx WHERE v = 1010 ORDER BY id").unwrap(),
        Vec::<String>::new()
    );
    // Enable pruning and confirm this snapshot query actually pruned blocks.
    reader.set_skip_index_enabled(true);
    reader
        .query("SELECT id, v, s FROM tx WHERE v = 10 ORDER BY id")
        .unwrap();
    let p = reader.last_profile().expect("profile").clone();
    assert!(p.blocks_pruned > 0, "{p:?}");
    reader.exec("ROLLBACK").unwrap();

    // Latest snapshot: must not resurrect old values or deleted rows even
    // when the newer value/tombstone block is pruned.
    assert_eq!(
        compare_modes(&mut s, "SELECT id, v, s FROM tx WHERE v = 10 ORDER BY id").unwrap(),
        Vec::<String>::new()
    );
    assert_eq!(
        compare_modes(&mut s, "SELECT id, v FROM tx WHERE v = 1010 ORDER BY id").unwrap(),
        vec!["10|1010"]
    );
    assert_eq!(
        compare_modes(
            &mut s,
            "SELECT id, s FROM tx WHERE s = 'key-10' ORDER BY id"
        )
        .unwrap(),
        Vec::<String>::new()
    );
    assert_eq!(
        compare_modes(&mut s, "SELECT id FROM tx WHERE s = 'new' ORDER BY id").unwrap(),
        vec!["2", "4", "6", "8", "10"]
    );
    assert_eq!(
        compare_modes(&mut s, "SELECT id FROM tx WHERE v = 3 ORDER BY id").unwrap(),
        Vec::<String>::new()
    );
    assert_eq!(
        compare_modes(
            &mut s,
            "SELECT id FROM tx WHERE v IS NOT NULL AND v > 1000 ORDER BY id"
        )
        .unwrap(),
        vec!["2", "4", "6", "8", "10"]
    );
    s.set_skip_index_enabled(true);
    s.query("SELECT id FROM tx WHERE v = 10 ORDER BY id")
        .unwrap();
    let p = s.last_profile().expect("profile").clone();
    assert!(p.blocks_pruned > 0, "{p:?}");

    // Compaction must preserve results and continue pruning.
    db.compact(None, None).unwrap();
    assert_eq!(
        compare_modes(&mut s, "SELECT id, v, s FROM tx WHERE v = 10 ORDER BY id").unwrap(),
        Vec::<String>::new()
    );
    assert_eq!(
        compare_modes(&mut s, "SELECT id FROM tx WHERE v = 1010 ORDER BY id").unwrap(),
        vec!["10"]
    );

    // Randomized (deterministic) update/delete/insert/null workload with
    // flush between rounds, always comparing pruning on/off.
    for round in 0..3i64 {
        for j in 0..8 {
            let id = 200 + round * 10 + j;
            let v = if j % 3 == 0 {
                "NULL".to_string()
            } else {
                ((id * 7) % 400).to_string()
            };
            let sval = if j % 4 == 0 {
                "NULL".to_string()
            } else {
                format!("'k-{id}'")
            };
            s.exec(&format!("INSERT INTO tx VALUES ({id}, {v}, {sval})"))
                .unwrap();
        }
        s.exec(&format!(
            "UPDATE tx SET v = v + {} WHERE id % 5 = 0 AND v IS NOT NULL",
            round + 3
        ))
        .unwrap();
        s.exec("UPDATE tx SET v = NULL WHERE id % 13 = 0").unwrap();
        s.exec("UPDATE tx SET s = NULL WHERE id % 17 = 0").unwrap();
        s.exec(&format!("DELETE FROM tx WHERE id % {} = 0", 19 + round))
            .unwrap();
        db.flush().unwrap();
        for q in [
            "SELECT id, v, s FROM tx WHERE v = 1010 ORDER BY id",
            "SELECT id FROM tx WHERE v < 50 ORDER BY id",
            "SELECT id FROM tx WHERE v BETWEEN 50 AND 200 ORDER BY id",
            "SELECT id FROM tx WHERE v IN (2, 1010, NULL) ORDER BY id",
            "SELECT id, v FROM tx WHERE v IS NULL ORDER BY id",
            "SELECT id FROM tx WHERE v IS NOT NULL AND v > 1000 ORDER BY id",
            "SELECT id, s FROM tx WHERE s = 'key-2' ORDER BY id",
            "SELECT id FROM tx WHERE s IN ('new', 'key-4', 'missing') ORDER BY id",
            "SELECT id FROM tx WHERE s IS NULL ORDER BY id",
            "SELECT id FROM tx WHERE v = 10 OR v = 20 ORDER BY id",
            "SELECT id FROM tx WHERE s = 'key-2' AND id IS NOT NULL ORDER BY id",
            "SELECT id FROM tx WHERE id >= 10 AND s = 'new' ORDER BY id",
            "SELECT id FROM tx WHERE v = 5 AND 1 / 0 = 1 ORDER BY id",
            "SELECT id FROM tx WHERE s = 5 ORDER BY id",
        ] {
            let _ = compare_modes(&mut s, q);
        }
    }
    db.compact(None, None).unwrap();
    for q in [
        "SELECT id, v, s FROM tx ORDER BY id",
        "SELECT id FROM tx WHERE v IS NULL ORDER BY id",
        "SELECT id FROM tx WHERE s = 'new' ORDER BY id",
        "SELECT id FROM tx WHERE v > 1000 ORDER BY id",
    ] {
        compare_modes(&mut s, q).unwrap();
    }
}

#[test]
fn missing_or_corrupt_sidecar_fails_open() {
    let t = SmallDb::new(64);
    let mut s = SQL::new(t.db.clone());
    s.exec("CREATE TABLE t (id INTEGER PRIMARY KEY, v INTEGER)")
        .unwrap();
    s.exec("CREATE SKIP INDEX ix_v ON t (v) TYPE minmax")
        .unwrap();
    for i in 0..40 {
        s.exec(&format!("INSERT INTO t VALUES ({i}, {})", i * 3))
            .unwrap();
    }
    t.db.flush().unwrap();
    let q = "SELECT id FROM t WHERE v = 45 ORDER BY id";
    s.set_skip_index_enabled(true);
    let baseline = query_rows(&mut s, q).unwrap();
    assert_eq!(baseline, vec!["15"]);
    let p = s.last_profile().expect("profile").clone();
    assert!(p.blocks_pruned > 0, "{p:?}");

    let infos = t.db.sstables().unwrap();
    assert!(!infos.is_empty());
    let mut sidecars = Vec::new();
    for info in &infos {
        let side = t.dir.path().join(format!("{}.sst.stats", info.file_num));
        assert!(side.exists(), "missing sidecar {side:?}");
        sidecars.push(side);
    }
    // Remove every sidecar: filters see no properties and keep all blocks.
    for side in &sidecars {
        fs::remove_file(side).unwrap();
    }
    assert_eq!(query_rows(&mut s, q).unwrap(), baseline);
    let p = s.last_profile().expect("profile").clone();
    assert!(p.blocks_checked > 0, "{p:?}");
    assert_eq!(p.blocks_pruned, 0, "{p:?}");

    // Corrupt sidecars fail-open too (CRC/version rejected by the loader).
    for side in &sidecars {
        fs::write(side, b"not a valid sst sidecar").unwrap();
    }
    assert_eq!(query_rows(&mut s, q).unwrap(), baseline);
    let p = s.last_profile().expect("profile").clone();
    assert_eq!(p.blocks_pruned, 0, "{p:?}");
}

#[test]
fn for_update_scan_does_not_attach_block_filter() {
    let t = SmallDb::new(64);
    let mut s = SQL::new(t.db.clone());
    s.exec("CREATE TABLE t (id INTEGER PRIMARY KEY, v INTEGER)")
        .unwrap();
    s.exec("CREATE SKIP INDEX ix_v ON t (v) TYPE minmax")
        .unwrap();
    for i in 0..20 {
        s.exec(&format!("INSERT INTO t VALUES ({i}, {})", i * 10))
            .unwrap();
    }
    t.db.flush().unwrap();
    s.exec("BEGIN").unwrap();
    let rs = s.query("SELECT id FROM t WHERE v = 30 FOR UPDATE").unwrap();
    assert_eq!(rows(&rs), vec!["3"]);
    let p = s.last_profile().expect("profile").clone();
    assert_eq!(p.blocks_checked, 0);
    assert_eq!(p.blocks_pruned, 0);
    s.exec("COMMIT").unwrap();
}

#[test]
fn stale_skip_definition_for_recreated_table_is_ignored() {
    let t = SmallDb::new(64);
    let mut old = SQL::new(t.db.clone());
    old.exec("CREATE TABLE t (a INTEGER PRIMARY KEY, b INTEGER)")
        .unwrap();
    old.exec("CREATE SKIP INDEX ix_old ON t (b) TYPE minmax")
        .unwrap();
    assert_eq!(old.skip_config_snapshot().defs_for("t")[0].ordinal, 1);

    // Another session recreates the table with a different column order and
    // its own skip index; old session's cached definition is stale.
    let mut fresh = SQL::new(t.db.clone());
    fresh.exec("DROP TABLE t").unwrap();
    fresh
        .exec("CREATE TABLE t (a INTEGER PRIMARY KEY, c INTEGER, b INTEGER)")
        .unwrap();
    fresh
        .exec("CREATE SKIP INDEX ix_new ON t (b) TYPE minmax")
        .unwrap();
    for i in 0..20 {
        fresh
            .exec(&format!(
                "INSERT INTO t VALUES ({i}, {}, {})",
                i * 100,
                i * 10
            ))
            .unwrap();
    }
    t.db.flush().unwrap();

    // Old cached def says ordinal 1 is `b`; current schema ordinal 1 is `c`.
    // The schema-match guard must ignore it and return the true rows.
    let rs = old.query("SELECT a, b FROM t WHERE b = 30").unwrap();
    assert_eq!(rows(&rs), vec!["3|30"]);
    let p = old.last_profile().expect("profile").clone();
    assert_eq!(p.blocks_pruned, 0, "stale definition must not prune");
}
