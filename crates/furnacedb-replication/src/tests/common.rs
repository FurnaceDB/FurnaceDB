//! Shared test helpers: unique Drop-cleaned temp directories and MemStore
//! put/delete/get convenience wrappers.
//!
//! 对应 Go: replication/*_test.go helpers (t.TempDir, kv.StorePut, ...)

#![allow(dead_code)]

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

use furnacedb_kv as kv;
use furnacedb_raft as raft;

use crate::replication::Replication;

static NEXT_DIR_ID: AtomicU64 = AtomicU64::new(0);

/// Unique per-test temporary directory removed on Drop.
pub struct TempDir {
    path: PathBuf,
}

impl TempDir {
    pub fn new(prefix: &str) -> Self {
        let id = NEXT_DIR_ID.fetch_add(1, Ordering::Relaxed);
        let path = std::env::temp_dir().join(format!(
            "furnacedb-repl-{}-{}-{}",
            prefix,
            std::process::id(),
            id
        ));
        let _ = std::fs::remove_dir_all(&path);
        std::fs::create_dir_all(&path).expect("create unique temp dir");
        TempDir { path }
    }

    pub fn path(&self) -> &Path {
        &self.path
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.path);
    }
}

pub fn new_memstore() -> kv::MemStore {
    kv::MemStore::new()
}

/// Opens a 3-node deterministic raft cluster under `dir` and wraps it in the
/// replication facade (the facade owns the cluster for the test lifetime).
pub fn open_repl_cluster(dir: &TempDir, seed: u64) -> Replication {
    let cluster = raft::Cluster::open(dir.path(), 3, raft::Config::for_tests(), seed)
        .expect("raft.OpenCluster");
    Replication::new(cluster)
}

pub fn put(store: &dyn kv::KvStore, key: &[u8], value: &[u8]) {
    store
        .apply(&[kv::Write {
            key: key.to_vec(),
            value: Some(value.to_vec()),
        }])
        .expect("store put");
}

pub fn del(store: &dyn kv::KvStore, key: &[u8]) {
    store
        .apply(&[kv::Write {
            key: key.to_vec(),
            value: None,
        }])
        .expect("store delete");
}

pub fn get(store: &dyn kv::KvStore, key: &[u8]) -> Option<Vec<u8>> {
    store.get(key).expect("store get")
}

/// Test PRNG mirroring the Zig test xorshift (wrapping u64 arithmetic).
pub struct XorshiftPrng {
    s: u64,
}

impl XorshiftPrng {
    pub fn new(seed: u64) -> Self {
        XorshiftPrng { s: seed }
    }

    pub fn below(&mut self, n: usize) -> usize {
        let mut x = self.s;
        x ^= x >> 12;
        x ^= x << 25;
        x ^= x >> 27;
        self.s = x;
        (x.wrapping_mul(2685821657736338717) % n as u64) as usize
    }
}
