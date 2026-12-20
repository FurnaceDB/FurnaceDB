use std::cmp::Ordering;

use furnacedb_vec as vec;

use crate::*;

fn must_parse(src: &str) -> Parsed {
    match parse(src) {
        Ok(p) => p,
        Err(e) => panic!("Parse({src:?}): {e}"),
    }
}

// ---- lexer ----

#[test]
fn lex_basics_keywords_and_idents() {
    let toks = lex("SeLEct Foo, `Bar` FROM t1;").expect("Lex");
    let want = [
        TokenKind::KwSelect,
        TokenKind::Ident,
        TokenKind::Comma,
        TokenKind::Ident,
        TokenKind::KwFrom,
        TokenKind::Ident,
        TokenKind::Semicolon,
        TokenKind::Eof,
    ];
    assert_eq!(toks.len(), want.len(), "tokens: {toks:?}");
    for (i, k) in want.iter().enumerate() {
        assert_eq!(toks[i].kind, *k, "tok[{i}]");
    }
    assert_eq!(toks[1].span, "Foo");
    assert!(!toks[1].quoted);
    assert_eq!(toks[3].span, "Bar");
    assert!(toks[3].quoted);
}

#[test]
fn lex_literals_numbers_strings_blobs_symbols() {
    let toks = lex("123 1.5 1e3 'it''s' X'0A1f' != <> <= >= || + - * / %").expect("Lex");
    let want = [
        TokenKind::Integer,
        TokenKind::Real,
        TokenKind::Real,
        TokenKind::Text,
        TokenKind::Blob,
        TokenKind::Neq,
        TokenKind::Neq,
        TokenKind::Lte,
        TokenKind::Gte,
        TokenKind::Concat,
        TokenKind::Plus,
        TokenKind::Minus,
        TokenKind::Star,
        TokenKind::Slash,
        TokenKind::Percent,
        TokenKind::Eof,
    ];
    assert_eq!(toks.len(), want.len(), "tokens: {toks:?}");
    for (i, k) in want.iter().enumerate() {
        assert_eq!(toks[i].kind, *k, "tok[{i}]");
    }
    assert_eq!(unescape_text(&toks[3].span), "it's");
    let b = decode_blob(&toks[4].span).expect("DecodeBlob");
    assert_eq!(b, vec![0x0A, 0x1F]);
}

#[test]
fn lex_comments_and_errors() {
    let toks = lex("select -- line\n1 /* block */ 2").expect("Lex comments");
    assert_eq!(toks.len(), 4, "tokens: {toks:?}");
    assert_eq!(toks[0].kind, TokenKind::KwSelect);

    let cases = [
        ("'abc", Error::UnterminatedString),
        ("\"abc", Error::UnterminatedQuotedIdent),
        ("1 /* x", Error::UnterminatedComment),
        ("9999999999999999999999", Error::BadNumber),
        ("X'0G'", Error::BadBlob),
        ("X'ABC'", Error::BadBlob),
        ("~", Error::BadChar),
    ];
    for (src, want) in cases {
        let err = lex(src).expect_err("lex should fail");
        assert_eq!(err, want, "Lex({src:?}) error");
        assert!(err.is_lex_error(), "Lex({src:?}) not a lex error");
    }
    assert_eq!(decode_blob("0G"), Err(Error::BadBlob));
}

// ---- parser ----

#[test]
fn parse_create_drop_table() {
    let p = must_parse(
        "CREATE TABLE users (id INTEGER PRIMARY KEY, name TEXT NOT NULL, score REAL DEFAULT 1.5);",
    );
    let Stmt::CreateTable(ct) = p.stmt else {
        panic!("stmt = {:?}", p.stmt);
    };
    assert_eq!(ct.name, "users");
    assert_eq!(ct.cols.len(), 3);
    assert!(ct.cols[0].pk && ct.cols[0].not_null);
    assert_eq!(ct.cols[0].ctype, ColType::Integer);
    assert!(ct.cols[1].not_null && !ct.cols[1].pk);
    assert_eq!(ct.cols[2].ctype, ColType::Real);
    let Some(Literal::Real(v)) = ct.cols[2].default else {
        panic!("col2 default = {:?}", ct.cols[2].default);
    };
    assert_eq!(v, 1.5);

    let p2 = must_parse("DROP TABLE IF EXISTS t;");
    let Stmt::DropTable(dt) = p2.stmt else {
        panic!("drop stmt = {:?}", p2.stmt);
    };
    assert!(dt.if_exists);
}

#[test]
fn parse_vector_column_types() {
    let p = must_parse("CREATE TABLE docs (id INTEGER PRIMARY KEY, emb VECTOR(128));");
    let Stmt::CreateTable(ct) = p.stmt else {
        panic!()
    };
    assert_eq!(ct.cols[1].ctype, ColType::Vector);
    assert_eq!(ct.cols[1].vec_dims, 128);
    assert_eq!(ct.cols[0].vec_dims, 0);
    let p2 = must_parse("CREATE TABLE d2 (id INTEGER PRIMARY KEY, e vector(3));");
    let Stmt::CreateTable(ct2) = p2.stmt else {
        panic!()
    };
    assert_eq!(ct2.cols[1].vec_dims, 3);
    let bad = [
        "CREATE TABLE t (id INTEGER PRIMARY KEY, e VECTOR);",
        "CREATE TABLE t (id INTEGER PRIMARY KEY, e VECTOR(0));",
        "CREATE TABLE t (id INTEGER PRIMARY KEY, e VECTOR(5000));",
        "CREATE TABLE t (id INTEGER PRIMARY KEY, e VECTOR(x));",
    ];
    for stmt in bad {
        assert!(
            parse(stmt).is_err(),
            "Parse({stmt:?}) unexpectedly succeeded"
        );
    }
}

#[test]
fn parse_select_shapes() {
    let p = must_parse(
        "SELECT DISTINCT u.name AS n, COUNT(*) FROM users AS u INNER JOIN orders o ON o.uid = u.id\n\
         WHERE u.age >= 18 AND u.name LIKE 'A%' GROUP BY u.name HAVING COUNT(*) > 1\n\
         ORDER BY n DESC LIMIT 10 OFFSET 5;",
    );
    let Stmt::Select(s) = p.stmt else {
        panic!("stmt = {:?}", p.stmt);
    };
    assert!(s.distinct);
    assert_eq!(s.items.len(), 2);
    assert_eq!(s.from.len(), 1);
    assert_eq!(s.from[0].joins.len(), 1);
    assert!(s.where_clause.is_some());
    assert_eq!(s.group_by.len(), 1);
    assert!(s.having.is_some());
    assert_eq!(s.order_by.len(), 1);
    assert!(s.order_by[0].desc);
    assert_eq!(s.limit, Some(10));
    assert_eq!(s.offset, Some(5));
    match &s.items[0] {
        SelectItem::Expr { alias, .. } => assert_eq!(alias.as_deref(), Some("n")),
        other => panic!("item0 = {other:?}"),
    }
    match &s.items[1] {
        SelectItem::Expr {
            expr: Expr::Agg(a), ..
        } => {
            assert_eq!(a.func, AggFunc::Count);
            assert!(a.star);
        }
        other => panic!("item1 = {other:?}"),
    }

    let p2 = must_parse("SELECT *, t.* FROM t LIMIT 5, 10;");
    let Stmt::Select(s2) = p2.stmt else { panic!() };
    assert!(matches!(s2.items[0], SelectItem::Star));
    match &s2.items[1] {
        SelectItem::TableStar(t) => assert_eq!(t, "t"),
        other => panic!("items = {other:?}"),
    }
    assert_eq!(s2.offset, Some(5));
    assert_eq!(s2.limit, Some(10));
}

#[test]
fn parse_dml_shapes_and_precedence() {
    let pi = must_parse("INSERT INTO t (a, b) VALUES (1, 'x'), (2, NULL);");
    let Stmt::Insert(ins) = pi.stmt else { panic!() };
    assert_eq!(ins.rows.len(), 2);
    assert_eq!(ins.cols.as_ref().map(|c| c.len()), Some(2));
    assert!(ins.select.is_none());

    let pu = must_parse("UPDATE t SET a = a + 1, b = 'y' WHERE NOT a = 1 OR b IS NULL;");
    let Stmt::Update(u) = pu.stmt else { panic!() };
    assert_eq!(u.sets.len(), 2);
    let w = u.where_clause.as_ref().expect("where");
    match w {
        Expr::Binary {
            op: BinOp::Or,
            left,
            ..
        } => match left.as_ref() {
            Expr::Unary {
                op: UnOp::Not,
                expr,
            } => match expr.as_ref() {
                Expr::Binary { op: BinOp::Eq, .. } => {}
                other => panic!("NOT operand = {other:?}, want equality"),
            },
            other => panic!("where left = {other:?}, want NOT unary"),
        },
        other => panic!("where = {other:?}, want OR binary"),
    }

    let pd = must_parse("DELETE FROM t WHERE a BETWEEN 1 AND 5 AND b NOT IN ('x');");
    let Stmt::Delete(d) = pd.stmt else { panic!() };
    assert!(d.where_clause.is_some());

    let pis = must_parse("INSERT INTO t (id) SELECT id FROM a WHERE id > 1;");
    let Stmt::Insert(ins) = pis.stmt else {
        panic!()
    };
    assert!(ins.select.is_some());
    assert_eq!(ins.cols.as_ref().map(|c| c.len()), Some(1));
}

#[test]
fn parse_transaction_statements() {
    let cases = [
        ("BEGIN;", "begin"),
        ("BEGIN TRANSACTION;", "begin"),
        ("COMMIT;", "commit"),
        ("ROLLBACK;", "rollback"),
    ];
    for (src, kind) in cases {
        let p = must_parse(src);
        let ok = matches!(
            (kind, &p.stmt),
            ("begin", Stmt::Begin) | ("commit", Stmt::Commit) | ("rollback", Stmt::Rollback)
        );
        assert!(ok, "Parse({src:?}).Kind = {:?}, want {kind}", p.stmt);
    }
    let f = must_parse("SELECT a FROM t WHERE a > 1 ORDER BY a LIMIT 2 FOR UPDATE;");
    let Stmt::Select(sel) = f.stmt else { panic!() };
    assert!(sel.for_update);
    let nf = must_parse("SELECT a FROM t;");
    let Stmt::Select(sel) = nf.stmt else { panic!() };
    assert!(!sel.for_update);
    let sp = must_parse("SAVEPOINT s1;");
    assert_eq!(sp.stmt, Stmt::Savepoint("s1".to_string()));
    let rt = must_parse("ROLLBACK TO s1;");
    assert_eq!(rt.stmt, Stmt::RollbackTo("s1".to_string()));
    let rel = must_parse("RELEASE SAVEPOINT s1;");
    assert_eq!(rel.stmt, Stmt::ReleaseSp("s1".to_string()));
    let rel2 = must_parse("RELEASE s1;");
    assert_eq!(rel2.stmt, Stmt::ReleaseSp("s1".to_string()));
}

#[test]
fn parse_index_ddl_and_explain() {
    let c = must_parse("CREATE UNIQUE INDEX IF NOT EXISTS ux ON t (a, b);");
    let Stmt::CreateIndex(ci) = c.stmt else {
        panic!()
    };
    assert!(ci.unique && ci.if_not_exists);
    assert_eq!(ci.cols.len(), 2);
    let c2 = must_parse("CREATE INDEX ix ON t (a);");
    let Stmt::CreateIndex(ci2) = c2.stmt else {
        panic!()
    };
    assert!(!ci2.unique);
    let d = must_parse("DROP INDEX IF EXISTS ux;");
    let Stmt::DropIndex(di) = d.stmt else {
        panic!()
    };
    assert!(di.if_exists);
    let e = must_parse("EXPLAIN SELECT a FROM t WHERE a = 1;");
    let Stmt::Explain(ex) = e.stmt else { panic!() };
    assert_eq!(ex.sel.items.len(), 1);
    assert!(!ex.analyze);
    let e2 = must_parse("explain analyze SELECT a FROM t;");
    let Stmt::Explain(ex2) = e2.stmt else {
        panic!()
    };
    assert!(ex2.analyze);
    assert_eq!(ex2.sel.items.len(), 1);
    assert!(parse("CREATE INDEX i ON t (a, a);").is_err());
}

#[test]
fn parse_errors_frontend() {
    assert!(parse("FROBNICATE").is_err());
    assert!(parse("SELECT 1 2").is_err());
    assert_eq!(parse("  ;  ").unwrap_err(), Error::EmptyStatement);
    assert_eq!(parse("").unwrap_err(), Error::EmptyStatement);
    assert_eq!(parse("SELECT * FROM").unwrap_err(), Error::UnexpectedEof);
    assert_eq!(parse("SELECT 1 +").unwrap_err(), Error::UnexpectedToken);
    assert!(parse("CREATE TABLE t (a INTEGER PRIMARY KEY, PRIMARY KEY (a));").is_err());
}

#[test]
fn parse_vector_index_options_and_reindex() {
    let p = must_parse(
        "CREATE VECTOR INDEX iv ON docs (emb) LISTS 4 METRIC cosine NPROBE 2 QUANTIZE sq8;",
    );
    let Stmt::CreateVectorIndex(cvi) = p.stmt else {
        panic!()
    };
    assert_eq!(cvi.name, "iv");
    assert_eq!(cvi.table, "docs");
    assert_eq!(cvi.col, "emb");
    assert_eq!(cvi.lists, 4);
    assert_eq!(cvi.nprobe, 2);
    assert_eq!(cvi.metric, Metric::Cosine);
    assert_eq!(cvi.quant, Quant::SQ8);

    let p2 = must_parse("REINDEX INDEX iv;");
    let Stmt::Reindex(r) = p2.stmt else { panic!() };
    assert_eq!(r.name, "iv");

    let p3 = must_parse("CREATE VECTOR INDEX iv ON docs (emb);");
    let Stmt::CreateVectorIndex(cvi3) = p3.stmt else {
        panic!()
    };
    assert_eq!(cvi3.lists, 8);
    assert_eq!(cvi3.nprobe, 4);
    let p4 = must_parse("CREATE VECTOR INDEX iv ON docs (emb) LISTS 2;");
    let Stmt::CreateVectorIndex(cvi4) = p4.stmt else {
        panic!()
    };
    assert_eq!(cvi4.nprobe, 2);
    let p5 = must_parse(
        "CREATE VECTOR INDEX IF NOT EXISTS iv ON docs (emb) LISTS 4 METRIC ip QUANTIZE none;",
    );
    let Stmt::CreateVectorIndex(cvi5) = p5.stmt else {
        panic!()
    };
    assert!(cvi5.if_not_exists);
    assert_eq!(cvi5.metric, Metric::InnerProduct);
    assert_eq!(cvi5.quant, Quant::None);

    let bad = [
        "CREATE VECTOR INDEX i ON d (e) LISTS 4 LISTS 4;",
        "CREATE VECTOR INDEX i ON d (e) QUANTIZE pq;",
        "CREATE VECTOR INDEX i ON d (e) METRIC manhattan;",
        "CREATE VECTOR INDEX i ON d (e) NPROBE 9 LISTS 4;",
        "REINDEX TABLE t;",
        "REINDEX;",
    ];
    for stmt in bad {
        assert!(
            parse(stmt).is_err(),
            "Parse({stmt:?}) unexpectedly accepted"
        );
    }
}

// ---- value model + codecs ----

#[test]
fn value_codec_roundtrips_every_variant() {
    let vec_bytes = vec::encode(&[1.5, -2.0]).expect("vec.Encode");
    let cases = [
        Value::Null,
        Value::Integer(-42),
        Value::Real(2.5),
        Value::Text(b"hello".to_vec()),
        Value::Blob(vec![0x00, 0xff]),
        Value::Vec(vec_bytes),
    ];
    for c in &cases {
        let mut buf = Vec::new();
        encode_value(&mut buf, c).expect("EncodeValue");
        let mut pos = 0usize;
        let back = decode_value(&buf, &mut pos).expect("DecodeValue");
        assert_eq!(pos, buf.len(), "value {c:?} consumed {pos}/{}", buf.len());
        assert!(c.eql(&back), "roundtrip mismatch: {c:?} -> {back:?}");
    }

    // Corrupt forms fail loudly.
    let mut pos = 0usize;
    assert_eq!(decode_value(&[], &mut pos).unwrap_err(), Error::Corruption);
    let mut pos = 1usize;
    assert_eq!(decode_value(&[9], &mut pos).unwrap_err(), Error::Corruption);
    let mut pos = 0usize;
    assert_eq!(
        decode_value(&[1, 0, 0], &mut pos).unwrap_err(),
        Error::Corruption
    );
    let bad_vec = vec![5, 2, 3, 0, 0, 0, 0, 0, 0, 0, 0, 0];
    let mut pos = 0usize;
    assert_eq!(
        decode_value(&bad_vec, &mut pos).unwrap_err(),
        Error::Corruption
    );
}

#[test]
fn value_order_preserving_pk_encoding_sorts_like_values() {
    let vals = [Value::Integer(-5), Value::Integer(0), Value::Integer(7)];
    let mut enc: Vec<Vec<u8>> = Vec::new();
    for v in &vals {
        let mut out = Vec::new();
        encode_pk(&mut out, v).expect("EncodePk");
        enc.push(out);
    }
    assert!(
        enc[0] < enc[1] && enc[1] < enc[2],
        "integer PK order: {enc:?}"
    );

    let reals = [Value::Real(-2.5), Value::Real(0.0), Value::Real(3.25)];
    let mut renc: Vec<Vec<u8>> = Vec::new();
    for v in &reals {
        let mut out = Vec::new();
        encode_pk(&mut out, v).expect("EncodePk");
        renc.push(out);
    }
    assert!(
        renc[0] < renc[1] && renc[1] < renc[2],
        "real PK order: {renc:?}"
    );

    for bad_f in [f64::NAN, f64::INFINITY, f64::NEG_INFINITY] {
        let v = Value::Real(bad_f);
        let mut out = Vec::new();
        assert_eq!(encode_ordered(&mut out, &v).unwrap_err(), Error::NonFinite);
    }
    let mut out = Vec::new();
    assert_eq!(
        encode_pk(&mut out, &Value::Null).unwrap_err(),
        Error::NullPk
    );
    let vec_val = Value::Vec(vec![1, 0, 0, 0, 0, 0]);
    let mut out = Vec::new();
    assert_eq!(
        encode_ordered(&mut out, &vec_val).unwrap_err(),
        Error::TypeMismatch
    );
}

#[test]
fn value_schema_vector_catalog_roundtrip_and_fails_loudly() {
    let mut schema = TableSchema {
        name: "t".to_string(),
        cols: vec![
            ColSchema {
                name: "id".to_string(),
                ctype: ColType::Integer,
                vec_dims: 0,
                not_null: false,
                pk: true,
                default: None,
            },
            ColSchema {
                name: "emb".to_string(),
                ctype: ColType::Vector,
                vec_dims: 3,
                not_null: false,
                pk: false,
                default: None,
            },
        ],
        pk_index: 0,
        indexes: vec![IndexDef {
            name: "iv".to_string(),
            cols: vec!["emb".to_string()],
            unique: false,
            vector: Some(VectorDef {
                lists: 4,
                nprobe: 2,
                metric: Metric::Cosine,
                quant: Quant::None,
            }),
        }],
    };
    let enc = encode_schema(&schema).expect("EncodeSchema");
    let back = decode_schema("t", &enc).expect("DecodeSchema");
    assert_eq!(back.name, "t");
    assert_eq!(back.pk_index, 0);
    assert_eq!(back.cols.len(), 2);
    assert_eq!(back.indexes.len(), 1);
    assert_eq!(back.cols[1].vec_dims, 3);
    assert_eq!(back.cols[1].ctype, ColType::Vector);
    let vd = back.indexes[0].vector.as_ref().expect("vector def");
    assert_eq!(vd.lists, 4);
    assert_eq!(vd.nprobe, 2);
    assert_eq!(vd.metric, Metric::Cosine);
    assert_eq!(vd.quant, Quant::None);

    // SQ8 quant tag survives the catalog roundtrip.
    schema.indexes[0].vector.as_mut().unwrap().quant = Quant::SQ8;
    let enc2 = encode_schema(&schema).expect("EncodeSchema sq8");
    let back2 = decode_schema("t", &enc2).expect("DecodeSchema sq8");
    let vd2 = back2.indexes[0].vector.as_ref().expect("vector def");
    assert_eq!(vd2.quant, Quant::SQ8);

    assert_eq!(
        decode_schema("t", &enc[..enc.len() - 1]).unwrap_err(),
        Error::Corruption
    );
    let mut bad = enc.clone();
    let last = bad.len() - 1;
    bad[last] = 9;
    assert_eq!(decode_schema("t", &bad).unwrap_err(), Error::Corruption);

    let no_pk = TableSchema {
        name: "t".to_string(),
        cols: vec![ColSchema {
            name: "a".to_string(),
            ctype: ColType::Integer,
            vec_dims: 0,
            not_null: false,
            pk: false,
            default: None,
        }],
        pk_index: 0,
        indexes: vec![],
    };
    let no_pk_enc = encode_schema(&no_pk).expect("EncodeSchema noPK");
    assert_eq!(
        decode_schema("t", &no_pk_enc).unwrap_err(),
        Error::Corruption
    );
}

#[test]
fn value_schema_defaults_and_indexes_roundtrip() {
    let def = Value::Text(b"anon".to_vec());
    let schema = TableSchema {
        name: "t".to_string(),
        cols: vec![
            ColSchema {
                name: "id".to_string(),
                ctype: ColType::Integer,
                vec_dims: 0,
                not_null: true,
                pk: true,
                default: None,
            },
            ColSchema {
                name: "name".to_string(),
                ctype: ColType::Text,
                vec_dims: 0,
                not_null: false,
                pk: false,
                default: Some(def),
            },
            ColSchema {
                name: "score".to_string(),
                ctype: ColType::Real,
                vec_dims: 0,
                not_null: false,
                pk: false,
                default: None,
            },
            ColSchema {
                name: "data".to_string(),
                ctype: ColType::Blob,
                vec_dims: 0,
                not_null: false,
                pk: false,
                default: None,
            },
        ],
        pk_index: 0,
        indexes: vec![
            IndexDef {
                name: "ux_name".to_string(),
                cols: vec!["name".to_string()],
                unique: true,
                vector: None,
            },
            IndexDef {
                name: "ix_pair".to_string(),
                cols: vec!["score".to_string(), "name".to_string()],
                unique: false,
                vector: None,
            },
        ],
    };
    let enc = encode_schema(&schema).expect("EncodeSchema");
    let back = decode_schema("t", &enc).expect("DecodeSchema");
    assert_eq!(back.indexes.len(), 2);
    assert!(back.indexes[0].unique);
    assert!(back.indexes[0].vector.is_none());
    assert_eq!(back.cols[1].default, Some(Value::Text(b"anon".to_vec())));
    assert!(back.cols[0].not_null);
    assert_eq!(back.cols[0].ctype, ColType::Integer);
    assert_eq!(back.cols[2].ctype, ColType::Real);
    assert_eq!(back.cols[3].ctype, ColType::Blob);
}

#[test]
fn value_index_and_row_key_helpers() {
    let schema = TableSchema {
        name: "t".to_string(),
        cols: vec![
            ColSchema {
                name: "id".to_string(),
                ctype: ColType::Integer,
                vec_dims: 0,
                not_null: false,
                pk: true,
                default: None,
            },
            ColSchema {
                name: "email".to_string(),
                ctype: ColType::Text,
                vec_dims: 0,
                not_null: false,
                pk: false,
                default: None,
            },
            ColSchema {
                name: "age".to_string(),
                ctype: ColType::Integer,
                vec_dims: 0,
                not_null: false,
                pk: false,
                default: None,
            },
        ],
        pk_index: 0,
        indexes: vec![
            IndexDef {
                name: "ux_email".to_string(),
                cols: vec!["email".to_string()],
                unique: true,
                vector: None,
            },
            IndexDef {
                name: "ix_age".to_string(),
                cols: vec!["age".to_string()],
                unique: false,
                vector: None,
            },
        ],
    };
    let row = vec![
        Value::Integer(7),
        Value::Text(b"a@x".to_vec()),
        Value::Integer(30),
    ];
    let rk = row_key("t", &row[0]).expect("RowKey");
    assert!(rk.starts_with(&row_prefix("t")));
    let rpfx = row_prefix("t");
    assert!(rk.starts_with(&rpfx));
    let ck = catalog_key("t");
    assert_eq!(ck.as_slice(), b"\x00__sql__/c/t");
    let ipfx = index_row_prefix("t");
    assert_eq!(ipfx.as_slice(), b"\x00__sql__/x/t/");

    let be = build_index_entry("t", &schema, &schema.indexes[0], &row)
        .expect("BuildIndexEntry")
        .expect("entry");
    assert_eq!(be.row_key, rk);
    let cvals = index_col_vals(&schema, &schema.indexes[0], &row).expect("IndexColVals");
    assert_eq!(cvals.len(), 1);
    assert!(be.key.starts_with(&ipfx));
    assert!(be.key.ends_with(&rk[DATA_PFX.len() + 1 + 1..]));
    assert_eq!(be.key[be.pfx_len], b'/');
    let pkenc = &rk[DATA_PFX.len() + 1 + 1..];
    let direct = index_entry_key("t", &schema.indexes[0], &cvals, pkenc).expect("IndexEntryKey");
    assert_eq!(direct, be.key);

    let null_row = vec![Value::Integer(8), Value::Null, Value::Integer(31)];
    assert_eq!(
        build_index_entry("t", &schema, &schema.indexes[0], &null_row).expect("entry"),
        None
    );
    let got = build_index_entry("t", &schema, &schema.indexes[1], &null_row).expect("entry");
    assert!(got.is_some());
    let age_entry = build_index_entry("t", &schema, &schema.indexes[1], &row)
        .expect("entry")
        .expect("some");
    let age_cvals = index_col_vals(&schema, &schema.indexes[1], &row).expect("cvals");
    assert_eq!(age_cvals.len(), 1);
    let pref = index_prefix("t", &schema.indexes[1], &age_cvals).expect("prefix");
    assert!(age_entry.key.starts_with(&pref));
    let null_cols = vec![Value::Null];
    assert_eq!(
        index_prefix("t", &schema.indexes[1], &null_cols).unwrap_err(),
        Error::NullInPrefix
    );
    // Non-unique index includes NULL, unique index skips it.
    assert!(index_has_entry(&schema.indexes[1], &null_cols));
    assert!(!index_has_entry(&schema.indexes[0], &null_cols));

    let mut encoded = Vec::new();
    encode_index_cols(&mut encoded, &[Value::Null, Value::Integer(1)]).expect("EncodeIndexCols");
    assert_eq!(encoded[0], 0);
    assert_eq!(encoded[1], 1);
}

#[test]
fn value_hash_and_render_vec() {
    let a = Value::Text(b"ab".to_vec());
    let b = Value::Text(b"ab".to_vec());
    let c = Value::Blob(b"ab".to_vec());
    let mut ha = Vec::new();
    a.hash_into(&mut ha);
    let mut hb = Vec::new();
    b.hash_into(&mut hb);
    let mut hc = Vec::new();
    c.hash_into(&mut hc);
    assert_eq!(ha, hb);
    assert_ne!(ha, hc);
    assert_eq!(ha, vec![3, 2, b'a', b'b']);
    let int_val = Value::Integer(1);
    let mut hi = Vec::new();
    int_val.hash_into(&mut hi);
    assert_eq!(hi, vec![1, 0, 0, 0, 0, 0, 0, 0, 1]);

    let vb = vec::encode(&[1.5, -2.0]).expect("vec.Encode");
    let rendered = render_vec(&vb).expect("RenderVec");
    assert_eq!(rendered, "[1.5, -2]");
    let vb2 = vec::encode(&[1e6, 1e-5]).expect("vec.Encode");
    let rendered2 = render_vec(&vb2).expect("RenderVec");
    assert_eq!(rendered2, "[1000000, 0.00001]");
    assert_eq!(render_vec(&[1]).unwrap_err(), Error::Corruption);
}

// ---- scope ----

#[test]
fn scope_resolve_merge_and_rescope() {
    let text_val = Value::Text(b"ann".to_vec());
    let mut s = Scope {
        bindings: vec![
            Binding {
                table: "users".to_string(),
                col: "id".to_string(),
                val: Value::Integer(1),
            },
            Binding {
                table: "users".to_string(),
                col: "name".to_string(),
                val: text_val,
            },
            Binding {
                table: "orders".to_string(),
                col: "id".to_string(),
                val: Value::Integer(2),
            },
        ],
    };
    let v = resolve_col(&s, None, "name").expect("resolve name");
    assert_eq!(v, Value::Text(b"ann".to_vec()));
    let v = resolve_col(&s, Some("orders"), "id").expect("resolve orders.id");
    assert_eq!(v, Value::Integer(2));
    assert_eq!(
        resolve_col(&s, None, "id").unwrap_err(),
        Error::AmbiguousColumn
    );
    assert_eq!(
        resolve_col(&s, Some("users"), "nope").unwrap_err(),
        Error::NoSuchColumn
    );

    let mut cs = s.clone();
    if let Value::Text(bytes) = &mut cs.bindings[1].val {
        bytes[0] = b'X';
    }
    if let Value::Text(bytes) = &s.bindings[1].val {
        assert_eq!(bytes, b"ann");
    }

    let other = Scope {
        bindings: vec![Binding {
            table: "orders".to_string(),
            col: "amt".to_string(),
            val: Value::Integer(9),
        }],
    };
    let m = merge_scopes(&cs, &other);
    assert_eq!(m.bindings.len(), 4);
    assert_eq!(m.bindings[3].table, "orders");
    assert_eq!(m.bindings[3].col, "amt");
    let v = resolve_col(&m, Some("orders"), "amt").expect("resolve merged");
    assert_eq!(v, Value::Integer(9));

    let mut one = Scope {
        bindings: vec![Binding {
            table: "users".to_string(),
            col: "id".to_string(),
            val: Value::Integer(1),
        }],
    };
    rescope_alias(&mut one, "u");
    assert_eq!(one.bindings[0].table, "u");
    assert_eq!(one.bindings[0].col, "id");
    assert_eq!(
        resolve_col(&one, Some("users"), "id").unwrap_err(),
        Error::NoSuchColumn
    );
    let _ = &mut s;
}

// ---- eval ----

#[test]
fn eval_three_valued_logic_truth_tables() {
    assert_eq!(and3(Some(true), Some(true)), Some(true));
    assert_eq!(and3(Some(false), None), Some(false));
    assert_eq!(and3(Some(true), None), None);
    assert_eq!(or3(Some(false), Some(true)), Some(true));
    assert_eq!(or3(Some(true), None), Some(true));
    assert_eq!(or3(Some(false), None), None);

    assert_eq!(to_bool(&Value::Integer(1)).unwrap(), Some(true));
    assert_eq!(to_bool(&Value::Integer(0)).unwrap(), Some(false));
    assert_eq!(to_bool(&Value::Null).unwrap(), None);
    assert_eq!(
        to_bool(&Value::Text(b"x".to_vec())).unwrap_err(),
        Error::TypeMismatch
    );
}

#[test]
fn eval_scalar_functions_without_database() {
    let hello = Value::Text(b"hello".to_vec());
    let up = eval_scalar_func("upper", &[hello]).expect("upper");
    assert_eq!(up, Value::Text(b"HELLO".to_vec()));
    let low = eval_scalar_func("lower", &[Value::Text(b"HeLLo".to_vec())]).expect("lower");
    assert_eq!(low, Value::Text(b"hello".to_vec()));
    let plus = eval_scalar_func("abs", &[Value::Integer(41)]).expect("abs");
    assert_eq!(plus, Value::Integer(41));
    let neg = eval_scalar_func("ABS", &[Value::Integer(-5)]).expect("ABS");
    assert_eq!(neg, Value::Integer(5));
    assert_eq!(
        eval_scalar_func("abs", &[]).unwrap_err(),
        Error::ArityMismatch
    );
    assert_eq!(
        eval_scalar_func("frobnicate", &[]).unwrap_err(),
        Error::UnknownFunction
    );
    assert_eq!(
        eval_scalar_func("abs", &[Value::Integer(i64::MIN)]).unwrap_err(),
        Error::Overflow
    );

    let lv = eval_scalar_func("length", &[Value::Blob(vec![1, 2, 3])]).expect("length");
    assert_eq!(lv, Value::Integer(3));
    let nv = eval_scalar_func("length", &[Value::Null]).expect("length null");
    assert_eq!(nv, Value::Null);
    assert_eq!(
        eval_scalar_func("length", &[Value::Integer(1)]).unwrap_err(),
        Error::TypeMismatch
    );
    assert_eq!(
        eval_scalar_func("coalesce", &[]).unwrap_err(),
        Error::ArityMismatch
    );
    let cv = eval_scalar_func("coalesce", &[Value::Null, Value::Integer(7)]).expect("coalesce");
    assert_eq!(cv, Value::Integer(7));
    let cvn = eval_scalar_func("coalesce", &[Value::Null, Value::Null]).expect("coalesce null");
    assert_eq!(cvn, Value::Null);
    let uv = eval_scalar_func("upper", &[Value::Null]).expect("upper null");
    assert_eq!(uv, Value::Null);
}

#[test]
fn eval_like_matching_basics() {
    let cases = [
        ("abc", "a%", true),
        ("abc", "a_d", false),
        ("abc", "%", true),
        ("", "%", true),
        ("", "_", false),
        ("bob", "b_b", true),
        ("alice", "%a%", true),
        ("carol", "%a%", true),
        ("abc", "abc", true),
        ("abc", "ab", false),
        ("abc", "a%c", true),
        ("abc", "%b%", true),
        ("aaa", "a%a", true),
    ];
    for (s, pat, want) in cases {
        assert_eq!(
            like_match(s.as_bytes(), pat.as_bytes()),
            want,
            "{s:?} ~ {pat:?}"
        );
    }
}

fn eval_expr_sql(src: &str) -> Value {
    let p = must_parse(&format!("SELECT {src};"));
    let Stmt::Select(sel) = p.stmt else {
        panic!("cannot parse expression {src:?}");
    };
    let SelectItem::Expr { expr, .. } = &sel.items[0] else {
        panic!("cannot extract expression from {src:?}");
    };
    eval_expr(expr, &Scope::new()).unwrap_or_else(|e| panic!("EvalExpr({src:?}): {e}"))
}

#[test]
fn eval_expressions_precedence_and_strict_typing() {
    let cases: &[(&str, Value)] = &[
        ("1 + 2 * 3", Value::Integer(7)),
        ("(1 + 2) * 3", Value::Integer(9)),
        ("7 / 2", Value::Integer(3)),
        ("7 % 3", Value::Integer(1)),
        ("-7 % 3", Value::Integer(2)),
        ("7 % -3", Value::Integer(-2)),
        ("1.5 + 1", Value::Real(2.5)),
        ("2 * 1.5", Value::Real(3.0)),
        ("'a' || 'b' || 'c'", Value::Text(b"abc".to_vec())),
        ("LENGTH('hello')", Value::Integer(5)),
        ("UPPER('ab')", Value::Text(b"AB".to_vec())),
        ("LOWER('AB')", Value::Text(b"ab".to_vec())),
        ("ABS(-5)", Value::Integer(5)),
        ("ABS(2.5)", Value::Real(2.5)),
        ("COALESCE(NULL, NULL, 'x')", Value::Text(b"x".to_vec())),
        ("COALESCE(NULL, 7)", Value::Integer(7)),
        ("NULL + 1", Value::Null),
        ("'abc' LIKE 'a%'", Value::Integer(1)),
        ("'abc' NOT LIKE '%a%'", Value::Integer(0)),
        ("1 IN (NULL, 1)", Value::Integer(1)),
        ("2 NOT IN (1, 3)", Value::Integer(1)),
        ("5 BETWEEN 1 AND 10", Value::Integer(1)),
        ("5 NOT BETWEEN 1 AND 10", Value::Integer(0)),
        ("NULL IS NULL", Value::Integer(1)),
        ("1 IS NOT NULL", Value::Integer(1)),
        ("NOT 0", Value::Integer(1)),
        ("NOT 1", Value::Integer(0)),
    ];
    for (src, want) in cases {
        let v = eval_expr_sql(src);
        assert_eq!(&v, want, "{src:?}");
    }

    assert_eq!(eval_expr_sql("NULL = 1"), Value::Null);
    assert_eq!(eval_expr_sql("NOT NULL"), Value::Null);
    assert_eq!(eval_expr_sql("2 IN (1, NULL)"), Value::Null);
    assert_eq!(eval_expr_sql("NULL BETWEEN 1 AND 5"), Value::Null);

    let err_cases = [
        ("1 + 'a'", Error::TypeMismatch),
        ("1 = 'a'", Error::TypeMismatch),
        ("'a' AND 1", Error::TypeMismatch),
        ("1 / 0", Error::DivisionByZero),
        ("1 % 0", Error::DivisionByZero),
        ("1.0 / 0", Error::DivisionByZero),
        ("9223372036854775807 + 1", Error::Overflow),
        ("-9223372036854775807 - 2", Error::Overflow),
        ("9223372036854775807 * 2", Error::Overflow),
        ("(-9223372036854775807 - 1) / -1", Error::NumericOverflow),
        ("(-9223372036854775807 - 1) % -1", Error::NumericOverflow),
        ("nosuchfn(1)", Error::UnknownFunction),
        ("1 % 2.0", Error::TypeMismatch),
    ];
    for (src, want) in err_cases {
        let p = must_parse(&format!("SELECT {src};"));
        let Stmt::Select(sel) = p.stmt else { panic!() };
        let SelectItem::Expr { expr, .. } = &sel.items[0] else {
            panic!()
        };
        let err = eval_expr(expr, &Scope::new()).unwrap_err();
        assert_eq!(err, want, "EvalExpr({src:?})");
    }
}

#[test]
fn eval_comparisons_and_ordering() {
    let int_val = Value::Integer(1);
    let real_val = Value::Real(1.0);
    let null_val = Value::Null;
    assert_eq!(cmp_values(&null_val, &int_val, BinOp::Eq).unwrap(), None);
    assert_eq!(
        cmp_values(&int_val, &real_val, BinOp::Eq).unwrap(),
        Some(true)
    );
    assert_eq!(
        cmp_values(&int_val, &real_val, BinOp::Lt).unwrap(),
        Some(false)
    );
    let txt = Value::Text(b"a".to_vec());
    assert_eq!(
        cmp_values(&txt, &int_val, BinOp::Eq).unwrap_err(),
        Error::TypeMismatch
    );
    let blob = Value::Blob(b"a".to_vec());
    assert_eq!(
        cmp_values(&txt, &blob, BinOp::Eq).unwrap_err(),
        Error::TypeMismatch
    );
    let vec_a = Value::Vec(vec![2, 0, 0, 0, 0, 0]);
    let vec_b = Value::Vec(vec![2, 0, 0, 0, 0, 0]);
    assert_eq!(
        cmp_values(&vec_a, &vec_b, BinOp::Eq).unwrap_err(),
        Error::TypeMismatch
    );

    assert_eq!(compare_values(&null_val, &int_val), Ordering::Less);
    assert_eq!(compare_values(&int_val, &null_val), Ordering::Greater);
    assert_eq!(compare_values(&null_val, &null_val), Ordering::Equal);
    assert_eq!(compare_values(&int_val, &real_val), Ordering::Equal);
    assert_eq!(compare_values(&int_val, &txt), Ordering::Less);
    assert_eq!(compare_values(&txt, &blob), Ordering::Less);
    assert_eq!(compare_values(&blob, &vec_a), Ordering::Less);
    assert_eq!(compare_values(&vec_a, &vec_b), Ordering::Equal);
    assert_eq!(type_rank(&null_val), 0);
    assert_eq!(type_rank(&int_val), 1);
    assert_eq!(type_rank(&real_val), 1);
    assert_eq!(type_rank(&txt), 2);
    assert_eq!(type_rank(&blob), 3);
    assert_eq!(type_rank(&vec_a), 4);
}

#[test]
fn eval_where_uses_three_valued_logic() {
    fn parse_where(src: &str) -> Expr {
        let p = must_parse(&format!("SELECT 1 FROM t WHERE {src};"));
        let Stmt::Select(sel) = p.stmt else { panic!() };
        sel.where_clause.expect("where")
    }
    let mut scope = Scope {
        bindings: vec![
            Binding {
                table: "t".to_string(),
                col: "a".to_string(),
                val: Value::Integer(1),
            },
            Binding {
                table: "t".to_string(),
                col: "b".to_string(),
                val: Value::Integer(1),
            },
        ],
    };
    let e = parse_where("a = b");
    assert!(eval_where(&e, &scope).unwrap());
    scope.bindings[1].val = Value::Null;
    assert!(!eval_where(&e, &scope).unwrap());
    assert!(!eval_where(&parse_where("NOT (a = b)"), &scope).unwrap());
    assert!(eval_where(&parse_where("b IS NULL"), &scope).unwrap());
    assert!(eval_where(&parse_where("a = 1 OR b = 1"), &scope).unwrap());
    assert!(!eval_where(&parse_where("a = 2 AND b = 1"), &scope).unwrap());
    scope.bindings[1].val = Value::Text(b"x".to_vec());
    assert_eq!(eval_where(&e, &scope).unwrap_err(), Error::TypeMismatch);
}

#[test]
fn eval_vector_distance_functions() {
    let enc = |vals: &[f32]| -> Value {
        let b = vec::encode(vals).expect("vec.Encode");
        Value::Vec(b)
    };
    let origin = enc(&[0.0, 0.0]);
    let three_four = enc(&[3.0, 4.0]);
    let probe_text = Value::Text(b"[0, 0]".to_vec());

    let d = eval_scalar_func("l2_distance", &[three_four.clone(), probe_text.clone()])
        .expect("l2_distance");
    match d {
        Value::Real(x) => assert!((x - 5.0).abs() < 1e-6),
        other => panic!("l2_distance = {other:?}"),
    }
    let sq = eval_scalar_func("l2sq_distance", &[three_four.clone(), origin.clone()])
        .expect("l2sq_distance");
    match sq {
        Value::Real(x) => assert!((x - 5.0).abs() < 1e-6),
        other => panic!("l2sq_distance = {other:?}"),
    }
    let unit_x = enc(&[1.0, 0.0]);
    let unit_y = enc(&[0.0, 1.0]);
    let cos = eval_scalar_func("cosine_distance", &[unit_x, unit_y]).expect("cosine");
    match cos {
        Value::Real(x) => assert!((x - 1.0).abs() < 1e-6),
        other => panic!("cosine_distance = {other:?}"),
    }
    let ip =
        eval_scalar_func("inner_product", &[enc(&[1.0, 2.0]), enc(&[3.0, 4.0])]).expect("inner");
    match ip {
        Value::Real(x) => assert!((x - (-11.0)).abs() < 1e-6),
        other => panic!("inner_product = {other:?}"),
    }
    let dp = eval_scalar_func("dot_product", &[enc(&[1.0, 2.0]), enc(&[3.0, 4.0])]).expect("dot");
    match dp {
        Value::Real(x) => assert!((x - (-11.0)).abs() < 1e-6),
        other => panic!("dot_product = {other:?}"),
    }
    let null_res =
        eval_scalar_func("l2_distance", &[Value::Null, origin.clone()]).expect("l2 null");
    assert_eq!(null_res, Value::Null);
    assert_eq!(
        eval_scalar_func("l2_distance", std::slice::from_ref(&origin)).unwrap_err(),
        Error::ArityMismatch
    );
    assert_eq!(
        eval_scalar_func("l2_distance", &[origin.clone(), enc(&[1.0, 2.0, 3.0])]).unwrap_err(),
        Error::DimensionMismatch
    );
    assert_eq!(
        eval_scalar_func("cosine_distance", &[origin.clone(), three_four.clone()]).unwrap_err(),
        Error::ZeroNorm
    );
    assert_eq!(
        eval_scalar_func(
            "l2_distance",
            &[origin.clone(), Value::Text(b"nope".to_vec())]
        )
        .unwrap_err(),
        Error::BadVector
    );
    assert_eq!(
        eval_scalar_func("l2_distance", &[Value::Integer(1), origin.clone()]).unwrap_err(),
        Error::TypeMismatch
    );
    assert_eq!(
        eval_scalar_func("l2_dist", &[origin.clone(), origin.clone()]).unwrap_err(),
        Error::UnknownFunction
    );

    assert_eq!(vec_distance_func("COSINE_DISTANCE"), Some(Metric::Cosine));
    assert_eq!(
        vec_distance_func("inner_product"),
        Some(Metric::InnerProduct)
    );
    assert_eq!(vec_distance_func("l2_dist"), None);
    assert_eq!(
        vec_operand(&three_four, Some(3)).unwrap_err(),
        Error::DimensionMismatch
    );
    let b = vec_operand(&probe_text, Some(2)).expect("VecOperand text");
    assert_eq!(b.len(), vec::encoded_len(2));
}

#[test]
fn eval_value_from_literal() {
    let lit_cases = [
        (Literal::Null, "null"),
        (Literal::Integer(-3), "int"),
        (Literal::Real(1.25), "real"),
        (Literal::Text("hi".to_string()), "text"),
        (Literal::Blob(vec![1, 2]), "blob"),
    ];
    for (lit, tag) in lit_cases {
        let v = value_from_literal(&lit);
        let ok = match tag {
            "null" => matches!(v, Value::Null),
            "int" => matches!(v, Value::Integer(-3)),
            "real" => matches!(v, Value::Real(x) if x == 1.25),
            "text" => matches!(v, Value::Text(ref b) if b.as_slice() == b"hi"),
            "blob" => matches!(v, Value::Blob(ref b) if b.as_slice() == [1, 2]),
            _ => false,
        };
        assert!(ok, "ValueFromLiteral({lit:?}) kind mismatch");
    }
    let lit = Literal::Blob(vec![1, 2]);
    let mut v = value_from_literal(&lit);
    if let Value::Blob(b) = &mut v {
        b[0] = 9;
    }
    assert_eq!(lit, Literal::Blob(vec![1, 2]));
}
