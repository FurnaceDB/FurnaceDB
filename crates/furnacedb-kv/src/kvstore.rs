//! Narrow key-value store interface and in-memory fake backend.
//!
//! 对应 Zig: `src/kv/kv.zig`；对应 Go: `kv/kvstore.go`。

use std::collections::HashMap;
use std::sync::{Arc, Mutex, MutexGuard};

use crate::errors::{Error, Result};

/// One scan result entry.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Kv {
    pub key: Vec<u8>,
    pub value: Vec<u8>,
}

/// One atomic write: `value == None` deletes, `Some(vec![])` writes empty.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Write {
    pub key: Vec<u8>,
    pub value: Option<Vec<u8>>,
}

impl Write {
    /// Conventional setter (empty Vec is a value, not a delete).
    pub fn set(key: impl Into<Vec<u8>>, value: impl Into<Vec<u8>>) -> Self {
        Write {
            key: key.into(),
            value: Some(value.into()),
        }
    }

    /// Setter for delete.
    pub fn delete(key: impl Into<Vec<u8>>) -> Self {
        Write {
            key: key.into(),
            value: None,
        }
    }
}

/// Narrow storage interface used by upper layers (raft/replication/SQL).
///
/// `get` returns `Ok(None)` when absent and `Ok(Some(v))` for present values
/// (including present empty values as a `Some` containing an empty `Vec`).
pub trait KvStore: Send + Sync {
    fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>>;
    fn apply(&self, writes: &[Write]) -> Result<()>;
    fn scan(&self, prefix: &[u8]) -> Result<Vec<Kv>>;
    fn scan_page(&self, prefix: &[u8], start_after: Option<&[u8]>, limit: usize)
        -> Result<Vec<Kv>>;
}

/// Put a single key (nil/empty value is still a present value).
pub fn store_put(store: &dyn KvStore, key: &[u8], value: &[u8]) -> Result<()> {
    store.apply(&[Write {
        key: key.to_vec(),
        value: Some(value.to_vec()),
    }])
}

/// Delete a single key.
pub fn store_del(store: &dyn KvStore, key: &[u8]) -> Result<()> {
    store.apply(&[Write {
        key: key.to_vec(),
        value: None,
    }])
}

#[derive(Clone, Default)]
struct MemStoreInner {
    data: HashMap<Vec<u8>, Vec<u8>>,
}

/// In-memory [`KvStore`] fake backend (tests/deterministic simulators).
#[derive(Clone, Default)]
pub struct MemStore {
    inner: Arc<Mutex<MemStoreInner>>,
}

impl MemStore {
    /// Create an empty in-memory store.
    pub fn new() -> Self {
        MemStore::default()
    }

    fn lock(&self) -> MutexGuard<'_, MemStoreInner> {
        self.inner.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Return a clone handle (`Self` is already a shared handle).
    pub fn store(&self) -> MemStore {
        self.clone()
    }

    fn scan_locked(inner: &MemStoreInner, prefix: &[u8]) -> Vec<Kv> {
        let mut out: Vec<Kv> = inner
            .data
            .iter()
            .filter(|(k, _)| k.starts_with(prefix))
            .map(|(k, v)| Kv {
                key: k.clone(),
                value: v.clone(),
            })
            .collect();
        out.sort_by(|a, b| a.key.cmp(&b.key));
        out
    }
}

impl KvStore for MemStore {
    fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>> {
        let inner = self.lock();
        Ok(inner.data.get(key).cloned())
    }

    fn apply(&self, writes: &[Write]) -> Result<()> {
        let mut inner = self.lock();
        for w in writes {
            match &w.value {
                Some(v) => {
                    inner.data.insert(w.key.clone(), v.clone());
                }
                None => {
                    inner.data.remove(&w.key);
                }
            }
        }
        Ok(())
    }

    fn scan(&self, prefix: &[u8]) -> Result<Vec<Kv>> {
        let inner = self.lock();
        Ok(Self::scan_locked(&inner, prefix))
    }

    fn scan_page(
        &self,
        prefix: &[u8],
        start_after: Option<&[u8]>,
        limit: usize,
    ) -> Result<Vec<Kv>> {
        if limit == 0 {
            return Err(Error::BadLimit);
        }
        let all = self.scan(prefix)?;
        let mut start = 0usize;
        if let Some(after) = start_after {
            while start < all.len() && all[start].key.as_slice() <= after {
                start += 1;
            }
        }
        if start >= all.len() {
            return Ok(Vec::new());
        }
        let end = start.saturating_add(limit).min(all.len());
        Ok(all[start..end].to_vec())
    }
}

#[cfg(test)]
mod tests;
