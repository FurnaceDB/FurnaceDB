use super::*;

#[test]
fn vfs_tree_boundary() {
    let fs = MemFs::new();
    let v = mem_vfs(fs.clone());
    v.write_file("db/a", b"1").unwrap();
    v.write_file("db2/b", b"2").unwrap();
    v.delete_tree("db").unwrap();
    assert!(!fs.exists("db/a"));
    assert!(fs.exists("db2/b"));
    assert_eq!(v.read_file("db2/b").unwrap(), b"2");
    assert!(matches!(
        v.read_file("missing"),
        Err(Error::Io {
            kind: std::io::ErrorKind::NotFound,
            ..
        })
    ));
    let a = fs.read_file("db2/b").unwrap();
    assert_eq!(a, b"2");
    assert!(fs.delete_file("db2/b").is_ok());
    assert!(fs.delete_file("db2/b").is_err());
    assert_eq!(v.kind(), VfsKind::Mem);
}

#[test]
fn disk_vfs_roundtrip() {
    static COUNTER: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    let n = COUNTER.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
    let dir = std::env::temp_dir().join(format!("furnacedb-vfs-{}-{}", std::process::id(), n));
    let _ = std::fs::remove_dir_all(&dir);
    let p = dir.join("x");
    let v = disk_vfs();
    v.write_file(&p, b"z").unwrap();
    assert_eq!(std::fs::read(&p).unwrap(), b"z");
    assert_eq!(v.read_file(&p).unwrap(), b"z");
    v.delete_tree(&dir).unwrap();
    assert!(!dir.exists());
}
