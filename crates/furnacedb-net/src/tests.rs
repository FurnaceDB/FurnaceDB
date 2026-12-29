use std::fs;
use std::io::{Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::thread;
use std::time::Duration;

use furnacedb_kv::{Options, DB};
use furnacedb_sql::{OutType, Value};

use crate::config::{ClientConfig, ServerConfig};
use crate::server::Server;
use crate::{Client, Error, ServerErrorKind, ServerHandle};

static NEXT_DIR: AtomicU64 = AtomicU64::new(1);

fn temp_dir(label: &str) -> PathBuf {
    let id = NEXT_DIR.fetch_add(1, Ordering::Relaxed);
    let path =
        std::env::temp_dir().join(format!("furnacedb-net-{label}-{}-{id}", std::process::id()));
    let _ = fs::remove_dir_all(&path);
    fs::create_dir_all(&path).expect("create temp dir");
    path
}

fn start_default(label: &str) -> (String, ServerHandle, DB, PathBuf) {
    let dir = temp_dir(label);
    let db = DB::open(&dir, Options::for_tests()).expect("open db");
    let server = Server::bind(
        db.clone(),
        ServerConfig::new("127.0.0.1:0".parse().unwrap()),
    )
    .expect("bind");
    let handle = server.spawn().expect("spawn");
    let addr = handle.local_addr().to_string();
    (addr, handle, db, dir)
}

#[test]
fn config_validation_and_debug_redaction() {
    let loopback: SocketAddr = "127.0.0.1:0".parse().unwrap();
    let cfg = ServerConfig::new(loopback).with_auth_token(b"secret".to_vec());
    assert!(!format!("{cfg:?}").contains("secret"));
    assert!(format!("{cfg:?}").contains("redacted"));

    let public: SocketAddr = "0.0.0.0:7070".parse().unwrap();
    let bad = ServerConfig::new(public);
    let dir = temp_dir("cfg");
    let db = DB::open(&dir, Options::for_tests()).unwrap();
    assert!(matches!(
        Server::bind(db.clone(), bad).err(),
        Some(Error::InvalidConfig(_))
    ));
    assert!(Server::bind(
        db.clone(),
        ServerConfig::new(loopback).with_max_connections(0)
    )
    .is_err());
    assert!(Server::bind(
        db.clone(),
        ServerConfig::new(loopback).with_max_frame_bytes(0)
    )
    .is_err());
    assert!(Server::bind(
        db.clone(),
        ServerConfig::new(loopback).with_auth_token(Vec::new())
    )
    .is_err());
    assert!(Server::bind(
        db.clone(),
        ServerConfig::new(public).with_auth_token(b"token".to_vec())
    )
    .is_ok());

    let ccfg = ClientConfig::new().with_auth_token(b"secret".to_vec());
    assert!(!format!("{ccfg:?}").contains("secret"));
    assert!(matches!(
        Client::connect("127.0.0.1:1", ClientConfig::new().with_max_frame_bytes(0)),
        Err(Error::InvalidConfig(_))
    ));
    let _ = db.close();
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn kv_roundtrip_scan_and_binary_values() {
    let (addr, handle, db, dir) = start_default("kv");
    let mut c = Client::connect(&addr, ClientConfig::new()).unwrap();
    c.ping().unwrap();
    assert_eq!(c.get(b"missing").unwrap(), None);
    c.put(b"k/1", b"v1").unwrap();
    c.put(b"k/empty", b"").unwrap();
    c.put(b"k/bin", &[0, 255, 1]).unwrap();
    assert_eq!(c.get(b"k/1").unwrap(), Some(b"v1".to_vec()));
    assert_eq!(c.get(b"k/empty").unwrap(), Some(Vec::new()));
    assert_eq!(c.get(b"k/bin").unwrap(), Some(vec![0, 255, 1]));
    let page = c.scan(b"k/", 2).unwrap();
    assert_eq!(page.entries.len(), 2);
    assert!(page.has_more);
    let page = c.scan(b"k/", 10).unwrap();
    assert_eq!(page.entries.len(), 3);
    assert!(!page.has_more);
    assert_eq!(page.entries[0].key, b"k/1");
    assert_eq!(page.entries[1].key, b"k/bin");
    assert_eq!(page.entries[2].key, b"k/empty");
    assert!(matches!(c.scan(b"k/", 0), Err(Error::InvalidInput(_))));
    c.delete(b"k/bin").unwrap();
    assert_eq!(c.get(b"k/bin").unwrap(), None);
    c.close().unwrap();
    handle.shutdown().unwrap();
    let _ = db.close();
    let _ = fs::remove_dir_all(dir);
}

#[test]
fn sql_session_transactions_and_result_types() {
    let (addr, handle, db, dir) = start_default("sql");
    let mut c = Client::connect(&addr, ClientConfig::new()).unwrap();
    c.exec("CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT, r REAL);")
        .unwrap();
    assert_eq!(c.exec("INSERT INTO t VALUES (1, 'a', 1.5);").unwrap(), 1);
    assert_eq!(
        c.script("BEGIN; INSERT INTO t VALUES (2, NULL, -0.5); COMMIT;")
            .unwrap(),
        1
    );
    let rs = c.query("SELECT id, v, r FROM t ORDER BY id;").unwrap();
    assert_eq!(rs.cols.len(), 3);
    assert_eq!(rs.cols[0].otype, OutType::Integer);
    assert_eq!(rs.cols[2].otype, OutType::Real);
    assert_eq!(rs.rows.len(), 2);
    assert_eq!(rs.rows[0][0], Value::Integer(1));
    assert_eq!(rs.rows[0][1], Value::Text(b"a".to_vec()));
    assert_eq!(rs.rows[1][1], Value::Null);

    // A second connection sees only committed state and cannot observe the
    // first connection's uncommitted transaction.
    let mut c2 = Client::connect(&addr, ClientConfig::new()).unwrap();
    assert_eq!(c2.exec("BEGIN;").unwrap(), 0);
    assert_eq!(c2.exec("INSERT INTO t VALUES (3, 'c', 0.0);").unwrap(), 1);
    let rs = c.query("SELECT COUNT(*) FROM t;").unwrap();
    assert_eq!(rs.rows[0][0], Value::Integer(2));
    assert_eq!(c2.script("ROLLBACK;").unwrap(), 0);
    let rs = c.query("SELECT COUNT(*) FROM t;").unwrap();
    assert_eq!(rs.rows[0][0], Value::Integer(2));

    // SQL errors are mapped to the Sql category and do not kill the session.
    let err = c.query("SELECT * FROM missing;").unwrap_err();
    assert_eq!(err.server_kind(), Some(ServerErrorKind::Sql));
    assert!(err.to_string().contains("sql:"));
    assert_eq!(
        c.exec("SELECT 1;").unwrap_err().server_kind(),
        Some(ServerErrorKind::Sql)
    );

    // All wire value variants roundtrip.
    c.exec("CREATE TABLE types (id INTEGER PRIMARY KEY, b BLOB, e VECTOR(2));")
        .unwrap();
    c.exec("INSERT INTO types VALUES (1, X'00FF', '[1, 2]');")
        .unwrap();
    let rs = c.query("SELECT id, b, e FROM types;").unwrap();
    assert_eq!(rs.rows[0][0], Value::Integer(1));
    assert_eq!(rs.rows[0][1], Value::Blob(vec![0, 255]));
    assert!(matches!(rs.rows[0][2], Value::Vec(_)));

    c.close().unwrap();
    c2.close().unwrap();
    handle.shutdown().unwrap();
    let _ = db.close();
    let _ = fs::remove_dir_all(dir);
}

#[test]
fn auth_required_and_redacted_config() {
    let dir = temp_dir("auth");
    let db = DB::open(&dir, Options::for_tests()).unwrap();
    let cfg = ServerConfig::new("127.0.0.1:0".parse().unwrap()).with_auth_token(b"s3cret".to_vec());
    let handle = Server::bind(db.clone(), cfg).unwrap().spawn().unwrap();
    let addr = handle.local_addr().to_string();

    // Ping is allowed before auth, but data operations are rejected.
    let mut anon = Client::connect(&addr, ClientConfig::new()).unwrap();
    anon.ping().unwrap();
    let err = anon.get(b"k").unwrap_err();
    assert_eq!(err.server_kind(), Some(ServerErrorKind::AuthRequired));

    // Wrong token fails during connect auth.
    let bad = Client::connect(
        &addr,
        ClientConfig::new().with_auth_token(b"wrong".to_vec()),
    );
    assert!(matches!(
        bad,
        Err(Error::Server {
            kind: ServerErrorKind::AuthFailed,
            ..
        })
    ));

    let mut good = Client::connect(
        &addr,
        ClientConfig::new().with_auth_token(b"s3cret".to_vec()),
    )
    .unwrap();
    good.put(b"k", b"v").unwrap();
    assert_eq!(good.get(b"k").unwrap(), Some(b"v".to_vec()));
    good.close().unwrap();
    anon.close().unwrap();
    handle.shutdown().unwrap();
    let _ = db.close();
    let _ = fs::remove_dir_all(dir);
}

#[test]
fn hostile_frames_and_bad_payloads_are_rejected() {
    let dir = temp_dir("hostile");
    let db = DB::open(&dir, Options::for_tests()).unwrap();
    let cfg = ServerConfig::new("127.0.0.1:0".parse().unwrap()).with_max_frame_bytes(256);
    let handle = Server::bind(db.clone(), cfg).unwrap().spawn().unwrap();
    let addr = handle.local_addr();

    // Oversized frame body_len is rejected and the server stays alive.
    let mut raw = TcpStream::connect(addr).unwrap();
    raw.set_read_timeout(Some(Duration::from_secs(2))).unwrap();
    let mut header = [0u8; 20];
    header[0..4].copy_from_slice(b"FDBQ");
    header[4] = 1;
    header[5] = 2; // KvGet
    header[16..20].copy_from_slice(&(10_000u32).to_le_bytes());
    raw.write_all(&header).unwrap();
    let mut one = [0u8; 1];
    assert_eq!(raw.read(&mut one).unwrap_or(0), 0);

    // Valid frame with a malformed payload gets InvalidRequest and the
    // connection remains usable.
    let mut raw = TcpStream::connect(addr).unwrap();
    raw.set_read_timeout(Some(Duration::from_secs(2))).unwrap();
    let mut req = [0u8; 20];
    req[0..4].copy_from_slice(b"FDBQ");
    req[4] = 1;
    req[5] = 3; // KvPut with malformed varint key length
    req[8..16].copy_from_slice(&7u64.to_le_bytes());
    req[16..20].copy_from_slice(&1u32.to_le_bytes());
    raw.write_all(&req).unwrap();
    raw.write_all(&[0x80]).unwrap();
    let mut resp = [0u8; 20];
    raw.read_exact(&mut resp).unwrap();
    assert_eq!(&resp[0..4], b"FDBR");
    assert_eq!(resp[5], 2); // InvalidRequest
    let len = u32::from_le_bytes(resp[16..20].try_into().unwrap()) as usize;
    let mut body = vec![0u8; len];
    raw.read_exact(&mut body).unwrap();
    assert!(String::from_utf8(body)
        .unwrap()
        .contains("invalid put payload"));

    let mut c = Client::connect(
        addr.to_string(),
        ClientConfig::new().with_max_frame_bytes(256),
    )
    .unwrap();
    c.ping().unwrap();
    // Client-side and wire frame limits are enforced.
    let big = vec![1u8; 300];
    assert!(matches!(c.put(b"k", &big), Err(Error::FrameTooLarge)));
    // After a framing error the client connection is closed; reconnecting works.
    assert!(matches!(c.ping(), Err(Error::Protocol(_))));
    let mut c2 = Client::connect(addr.to_string(), ClientConfig::new()).unwrap();
    c2.ping().unwrap();
    c2.close().unwrap();
    handle.shutdown().unwrap();
    let _ = db.close();
    let _ = fs::remove_dir_all(dir);
}

#[test]
fn concurrent_clients_are_serialized_by_db_and_connection_state() {
    let (addr, handle, db, dir) = start_default("concurrent");
    let mut c = Client::connect(&addr, ClientConfig::new()).unwrap();
    c.exec("CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT);")
        .unwrap();
    let mut joins = Vec::new();
    let addr = Arc::new(addr);
    for i in 0..8u64 {
        let addr = Arc::clone(&addr);
        joins.push(thread::spawn(move || {
            let mut c = Client::connect(addr.as_str(), ClientConfig::new()).unwrap();
            for j in 0..10u64 {
                let key = format!("kv/{i}/{j}");
                let value = format!("v-{i}-{j}");
                c.put(key.as_bytes(), value.as_bytes()).unwrap();
                assert_eq!(c.get(key.as_bytes()).unwrap(), Some(value.into_bytes()));
            }
            c.exec(&format!("INSERT INTO t VALUES ({i}, 'client-{i}');"))
                .unwrap();
        }));
    }
    for j in joins {
        j.join().unwrap();
    }
    let page = c.scan(b"kv/", 200).unwrap();
    assert_eq!(page.entries.len(), 80);
    assert!(!page.has_more);
    let rs = c.query("SELECT COUNT(*) FROM t;").unwrap();
    assert_eq!(rs.rows[0][0], Value::Integer(8));
    c.close().unwrap();
    handle.shutdown().unwrap();
    let _ = db.close();
    let _ = fs::remove_dir_all(dir);
}

#[test]
fn connection_cap_and_loopback_security() {
    let dir = temp_dir("cap");
    let db = DB::open(&dir, Options::for_tests()).unwrap();
    let cfg = ServerConfig::new("127.0.0.1:0".parse().unwrap())
        .with_max_connections(1)
        .with_io_timeout(Duration::from_millis(200));
    let handle = Server::bind(db.clone(), cfg).unwrap().spawn().unwrap();
    let addr = handle.local_addr();
    let mut first = Client::connect(addr.to_string(), ClientConfig::new()).unwrap();
    first.ping().unwrap();
    // Wait until the accept loop has observed the first connection, then a
    // second connection should be accepted at TCP level but immediately closed.
    let mut second = TcpStream::connect(addr).unwrap();
    second
        .set_read_timeout(Some(Duration::from_secs(2)))
        .unwrap();
    let mut buf = [0u8; 1];
    assert_eq!(second.read(&mut buf).unwrap_or(0), 0);
    first.close().unwrap();
    handle.shutdown().unwrap();
    let _ = db.close();
    let _ = fs::remove_dir_all(dir);
}
