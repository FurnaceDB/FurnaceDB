//! SQL row collector for `sql.colstats.v1` block properties.
//!
//! Collectors are schema-independent: SQL rows store `uvarint(ncols)` followed
//! by tagged values, so configured `(table, ordinal, kind)` rules can be
//! evaluated directly from the encoded value. Every physical MVCC version in
//! the block participates; tombstones contribute nothing. Any malformed row
//! marks the table unknown for that block, and wrong-typed columns mark that
//! column unknown (both disable pruning, never risking a false negative).

use std::collections::HashMap;

use furnacedb_kv as kv;
use kv::{BlockPropertyCollectorInstance, Kind};

use crate::eval::compare_values;
use crate::parse::{ColType, SkipIndexKind};
use crate::value::{decode_value, read_uvarint, Value, DATA_PFX};

use super::codec::{bloom_add, encode_colstats, ColStat, EncodedTableStats, BLOOM_BYTES};
use super::config::{kind_tag, SkipConfig, SkipDef};

struct TableAcc {
    rules: Vec<SkipDef>,
    states: Vec<ColStat>,
    saw: bool,
    unknown: bool,
}

impl TableAcc {
    fn new(rules: Vec<SkipDef>) -> TableAcc {
        let states = rules.iter().map(|r| new_state(r.kind)).collect();
        TableAcc {
            rules,
            states,
            saw: false,
            unknown: false,
        }
    }
}

fn new_state(kind: SkipIndexKind) -> ColStat {
    match kind {
        SkipIndexKind::MinMax => ColStat::MinMax {
            has_null: false,
            has_non_null: false,
            min: Value::Null,
            max: Value::Null,
        },
        SkipIndexKind::BloomFilter => ColStat::Bloom {
            has_null: false,
            has_non_null: false,
            bits: [0u8; BLOOM_BYTES],
        },
    }
}

fn update_minmax(has_non_null: &mut bool, min: &mut Value, max: &mut Value, v: Value) {
    if !*has_non_null {
        *min = v.clone();
        *max = v;
        *has_non_null = true;
        return;
    }
    let lt = compare_values(&v, min).is_lt();
    let gt = compare_values(&v, max).is_gt();
    if lt {
        *min = v.clone();
    }
    if gt {
        *max = v;
    }
}

fn observe_col(rule: &SkipDef, state: &mut ColStat, v: &Value) {
    if matches!(state, ColStat::Unknown) {
        return;
    }
    if v.is_null() {
        match state {
            ColStat::MinMax { has_null, .. } | ColStat::Bloom { has_null, .. } => {
                *has_null = true;
            }
            ColStat::Unknown => {}
        }
        return;
    }
    match state {
        ColStat::Unknown => {}
        ColStat::MinMax {
            has_non_null,
            min,
            max,
            ..
        } => {
            let normalized = match (rule.col_type, v) {
                (ColType::Integer, Value::Integer(x)) => Some(Value::Integer(*x)),
                (ColType::Real, Value::Real(x)) if x.is_finite() => {
                    // Canonicalize -0.0 so stored bounds agree with SQL equality.
                    Some(Value::Real(if *x == 0.0 { 0.0 } else { *x }))
                }
                _ => None,
            };
            match normalized {
                Some(v) => update_minmax(has_non_null, min, max, v),
                None => *state = ColStat::Unknown,
            }
        }
        ColStat::Bloom {
            has_non_null, bits, ..
        } => {
            let bytes = match (rule.col_type, v) {
                (ColType::Text, Value::Text(b)) | (ColType::Blob, Value::Blob(b)) => {
                    Some(b.as_slice())
                }
                _ => None,
            };
            match bytes {
                Some(b) => {
                    *has_non_null = true;
                    bloom_add(bits, b);
                }
                None => *state = ColStat::Unknown,
            }
        }
    }
}

pub(crate) struct SqlColStatsCollector {
    rules: HashMap<String, Vec<SkipDef>>,
    accum: HashMap<String, TableAcc>,
}

impl SqlColStatsCollector {
    pub(crate) fn new(config: SkipConfig) -> SqlColStatsCollector {
        SqlColStatsCollector {
            rules: config.by_table,
            accum: HashMap::new(),
        }
    }

    fn ensure_acc(&mut self, table: &str) -> Option<&mut TableAcc> {
        if !self.accum.contains_key(table) {
            let rules = self.rules.get(table)?.clone();
            self.accum.insert(table.to_string(), TableAcc::new(rules));
        }
        self.accum.get_mut(table)
    }

    fn mark_table_unknown(&mut self, table: &str) {
        let Some(acc) = self.ensure_acc(table) else {
            return;
        };
        acc.saw = true;
        acc.unknown = true;
    }
}

impl BlockPropertyCollectorInstance for SqlColStatsCollector {
    fn observe(&mut self, user_key: &[u8], kind: Kind, value: &[u8]) {
        if self.rules.is_empty() {
            return;
        }
        let Some(rest) = user_key.strip_prefix(DATA_PFX) else {
            return;
        };
        let Some(slash) = rest.iter().position(|b| *b == b'/') else {
            return;
        };
        let Ok(table) = std::str::from_utf8(&rest[..slash]) else {
            return;
        };
        if table.is_empty() {
            return;
        }
        if !self.rules.contains_key(table) {
            return;
        }
        if slash + 1 >= rest.len() {
            self.mark_table_unknown(table);
            return;
        }
        let Some(acc) = self.ensure_acc(table) else {
            return;
        };
        acc.saw = true;
        if acc.unknown {
            return;
        }
        // Tombstones (any kind) contribute no column values and are not
        // malformed; all other non-SET kinds disable pruning for the table.
        if kind.is_tombstone() {
            return;
        }
        if kind != Kind::SET {
            acc.unknown = true;
            return;
        }
        let mut pos = 0usize;
        let ncols = match read_uvarint(value, &mut pos) {
            Ok(n) => n,
            Err(_) => {
                acc.unknown = true;
                return;
            }
        };
        // Every encoded value takes at least one byte; this also bounds the
        // allocation by the incoming row value size.
        if ncols == 0 || ncols > 4096 || ncols as usize > value.len().saturating_sub(pos) {
            acc.unknown = true;
            return;
        }
        let mut values = Vec::with_capacity(ncols as usize);
        for _ in 0..ncols {
            match decode_value(value, &mut pos) {
                Ok(v) => values.push(v),
                Err(_) => {
                    acc.unknown = true;
                    return;
                }
            }
        }
        if pos != value.len() {
            acc.unknown = true;
            return;
        }
        if acc.rules.iter().any(|r| r.ordinal as usize >= values.len()) {
            acc.unknown = true;
            return;
        }
        for (rule, state) in acc.rules.iter().zip(acc.states.iter_mut()) {
            let Some(v) = values.get(rule.ordinal as usize) else {
                continue;
            };
            observe_col(rule, state, v);
        }
    }

    fn finish_block(&mut self) -> Vec<u8> {
        let mut names: Vec<&String> = self
            .accum
            .iter()
            .filter(|(_, acc)| acc.saw)
            .map(|(name, _)| name)
            .collect();
        names.sort();
        let mut inputs = Vec::with_capacity(names.len());
        for name in names {
            let Some(acc) = self.accum.get(name) else {
                continue;
            };
            let cols = if acc.unknown {
                Vec::new()
            } else {
                acc.rules
                    .iter()
                    .zip(acc.states.iter())
                    .map(|(rule, state)| (rule.ordinal, kind_tag(rule.kind), state.clone()))
                    .collect()
            };
            inputs.push(EncodedTableStats {
                table: name.clone(),
                unknown: acc.unknown,
                cols,
            });
        }
        // Encoding failure must never fail SST building; an empty blob is
        // ignored by the sidecar writer and reads fail open.
        encode_colstats(&inputs).unwrap_or_default()
    }

    fn reset(&mut self) {
        self.accum.clear();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::colstats::codec::{bloom_maybe, decode_colstats};
    use crate::colstats::config::SkipConfig;
    use crate::parse::ColType;

    fn def(
        name: &str,
        column: &str,
        ordinal: u32,
        col_type: ColType,
        kind: SkipIndexKind,
    ) -> SkipDef {
        SkipDef {
            name: name.into(),
            table: "t".into(),
            column: column.into(),
            ordinal,
            col_type,
            kind,
        }
    }

    fn config() -> SkipConfig {
        let mut cfg = SkipConfig::default();
        cfg.insert(def("im", "i", 0, ColType::Integer, SkipIndexKind::MinMax));
        cfg.insert(def("tb", "s", 1, ColType::Text, SkipIndexKind::BloomFilter));
        cfg.insert(def("rm", "r", 2, ColType::Real, SkipIndexKind::MinMax));
        cfg
    }

    fn row_key(pk: &str) -> Vec<u8> {
        let mut k = DATA_PFX.to_vec();
        k.extend_from_slice(b"t/");
        k.extend_from_slice(pk.as_bytes());
        k
    }

    fn row_value(vals: &[Value]) -> Vec<u8> {
        let mut out = Vec::new();
        kv::append_uvarint(&mut out, vals.len() as u64);
        for v in vals {
            crate::value::encode_value(&mut out, v).unwrap();
        }
        out
    }

    #[test]
    fn collects_minmax_bloom_null_and_multiple_versions() {
        let mut c = SqlColstatsTest::new(config());
        // Old + new versions of the same key in one block both count.
        c.observe(
            &row_key("a"),
            Kind::SET,
            &row_value(&[
                Value::Integer(10),
                Value::Text(b"hello".to_vec()),
                Value::Real(-0.0),
            ]),
        );
        c.observe(
            &row_key("a"),
            Kind::SET,
            &row_value(&[
                Value::Integer(3),
                Value::Text(b"world".to_vec()),
                Value::Real(2.5),
            ]),
        );
        c.observe(
            &row_key("b"),
            Kind::SET,
            &row_value(&[Value::Null, Value::Null, Value::Null]),
        );
        c.observe(&row_key("b"), Kind::DEL, b"ignored");
        let blob = c.finish();
        let decoded = decode_colstats(&blob).unwrap();
        let t = &decoded["t"];
        assert!(!t.unknown);
        match &t.cols[&0].stat {
            ColStat::MinMax {
                has_null,
                has_non_null,
                min,
                max,
            } => {
                assert!(*has_null && *has_non_null);
                assert_eq!(*min, Value::Integer(3));
                assert_eq!(*max, Value::Integer(10));
            }
            other => panic!("unexpected {other:?}"),
        }
        match &t.cols[&1].stat {
            ColStat::Bloom {
                has_null,
                has_non_null,
                bits,
            } => {
                assert!(*has_null && *has_non_null);
                assert!(bloom_maybe(bits, b"hello"));
                assert!(bloom_maybe(bits, b"world"));
                assert!(!bloom_maybe(bits, b"absent"));
            }
            other => panic!("unexpected {other:?}"),
        }
        match &t.cols[&2].stat {
            ColStat::MinMax {
                has_null,
                has_non_null,
                min,
                max,
            } => {
                assert!(*has_null && *has_non_null);
                assert_eq!(*min, Value::Real(0.0));
                assert_eq!(*max, Value::Real(2.5));
            }
            other => panic!("unexpected {other:?}"),
        }
    }

    #[test]
    fn malformed_rows_mark_table_or_column_unknown() {
        // Truncated value marks the table unknown.
        let mut c = SqlColstatsTest::new(config());
        c.observe(&row_key("a"), Kind::SET, &[2]);
        let d = decode_colstats(&c.finish()).unwrap();
        assert!(d["t"].unknown);

        // Trailing bytes mark the table unknown.
        let mut c = SqlColstatsTest::new(config());
        let mut v = row_value(&[
            Value::Integer(1),
            Value::Text(b"a".to_vec()),
            Value::Real(1.0),
        ]);
        v.push(0);
        c.observe(&row_key("a"), Kind::SET, &v);
        assert!(decode_colstats(&c.finish()).unwrap()["t"].unknown);

        // Non-SET, non-tombstone kind marks the table unknown.
        let mut c = SqlColstatsTest::new(config());
        c.observe(&row_key("a"), Kind::MERGE, &row_value(&[Value::Integer(1)]));
        assert!(decode_colstats(&c.finish()).unwrap()["t"].unknown);

        // Wrong value type marks only that column unknown; other rules survive.
        let mut c = SqlColstatsTest::new(config());
        c.observe(
            &row_key("a"),
            Kind::SET,
            &row_value(&[Value::Integer(1), Value::Integer(99), Value::Real(1.5)]),
        );
        let d = decode_colstats(&c.finish()).unwrap();
        assert!(!d["t"].unknown);
        assert!(matches!(d["t"].cols[&1].stat, ColStat::Unknown));
        assert!(matches!(d["t"].cols[&0].stat, ColStat::MinMax { .. }));

        // Too few columns for a configured ordinal marks the table unknown.
        let mut c = SqlColstatsTest::new(config());
        c.observe(&row_key("a"), Kind::SET, &row_value(&[Value::Integer(1)]));
        assert!(decode_colstats(&c.finish()).unwrap()["t"].unknown);

        // Non-finite real marks that column unknown.
        let mut c = SqlColstatsTest::new(config());
        c.observe(
            &row_key("a"),
            Kind::SET,
            &row_value(&[
                Value::Integer(1),
                Value::Text(b"x".to_vec()),
                Value::Real(f64::NAN),
            ]),
        );
        let d = decode_colstats(&c.finish()).unwrap();
        assert!(matches!(d["t"].cols[&2].stat, ColStat::Unknown));

        // Empty table tombstone-only block encodes empty flags (prunable).
        let mut c = SqlColstatsTest::new(config());
        c.observe(&row_key("a"), Kind::DEL, b"");
        let d = decode_colstats(&c.finish()).unwrap();
        assert!(!d["t"].unknown);
        match &d["t"].cols[&0].stat {
            ColStat::MinMax {
                has_null,
                has_non_null,
                ..
            } => assert!(!*has_null && !*has_non_null),
            other => panic!("unexpected {other:?}"),
        }
    }

    #[test]
    fn ignores_unconfigured_keys_and_empty_bloom_text() {
        let mut c = SqlColstatsTest::new(config());
        // Catalog/index keys and other tables are ignored.
        let before = c.finish();
        assert_eq!(before, vec![1, 0]);
        c.observe(
            b"\x00__sql__/x/t/ix/",
            Kind::SET,
            &row_value(&[Value::Integer(1)]),
        );
        c.observe(
            b"\x00__sql__/d/other/1",
            Kind::SET,
            &row_value(&[Value::Integer(1)]),
        );
        assert_eq!(c.finish(), vec![1, 0]);

        // Empty text still enters the Bloom filter.
        c.observe(
            &row_key("z"),
            Kind::SET,
            &row_value(&[Value::Integer(1), Value::Text(Vec::new()), Value::Null]),
        );
        let d = decode_colstats(&c.finish()).unwrap();
        match &d["t"].cols[&1].stat {
            ColStat::Bloom { bits, .. } => assert!(bloom_maybe(bits, b"")),
            other => panic!("unexpected {other:?}"),
        }
    }

    struct SqlColstatsTest(SqlColStatsCollector);

    impl SqlColstatsTest {
        fn new(cfg: SkipConfig) -> Self {
            SqlColstatsTest(SqlColStatsCollector::new(cfg))
        }
        fn observe(&mut self, key: &[u8], kind: Kind, value: &[u8]) {
            self.0.observe(key, kind, value);
        }
        fn finish(&mut self) -> Vec<u8> {
            self.0.finish_block()
        }
    }
}
