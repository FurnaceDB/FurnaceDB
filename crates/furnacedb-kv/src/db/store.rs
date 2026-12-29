//! `DB` adapter implementing the narrow `KvStore` seam used by Raft,
//! replication and the CLI.

use crate::batch::Batch;
use crate::errors::{Error, Result};
use crate::iterator::IterOptions;

use super::DB;

/// 把 [`DB`] 包装为窄 [`crate::kvstore::KvStore`] 接口的适配器（对应 Go `dbKVStore`）。
#[derive(Clone)]
pub struct DbStore {
    db: DB,
}

/// 兼容别名（对应 Go `FromDB` 构造入口）。
pub type FromDb = DbStore;

impl DbStore {
    /// 从共享的 [`DB`] 句柄构造适配器。
    pub fn from_db(db: &DB) -> DbStore {
        DbStore { db: db.clone() }
    }

    /// 同 [`DbStore::from_db`]。
    pub fn new(db: &DB) -> DbStore {
        DbStore::from_db(db)
    }

    /// 底层 DB 句柄引用。
    pub fn db(&self) -> &DB {
        &self.db
    }
}

/// 把 `DB` 句柄包装为窄 `KvStore` 接口。
pub fn from_db(db: &DB) -> DbStore {
    DbStore::from_db(db)
}

impl crate::kvstore::KvStore for DbStore {
    fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>> {
        match self.db.get(key) {
            Ok(v) => Ok(Some(v)),
            Err(Error::NotFound) => Ok(None),
            Err(e) => Err(e),
        }
    }

    fn apply(&self, writes: &[crate::kvstore::Write]) -> Result<()> {
        let mut b = Batch::new();
        for w in writes {
            if let Some(v) = &w.value {
                b.set(&w.key, v);
            } else {
                b.delete(&w.key);
            }
        }
        self.db.apply(&mut b)
    }

    fn scan(&self, prefix: &[u8]) -> Result<Vec<crate::kvstore::Kv>> {
        let mut it = self.db.new_iter(IterOptions {
            prefix: Some(prefix.to_vec()),
            ..Default::default()
        })?;
        it.seek_to_first()?;
        let mut out = Vec::new();
        while it.valid() {
            out.push(crate::kvstore::Kv {
                key: it.key().to_vec(),
                value: it.value().to_vec(),
            });
            it.next()?;
        }
        if let Some(e) = it.err() {
            return Err(e.clone());
        }
        Ok(out)
    }

    fn scan_page(
        &self,
        prefix: &[u8],
        start_after: Option<&[u8]>,
        limit: usize,
    ) -> Result<Vec<crate::kvstore::Kv>> {
        if limit == 0 {
            return Err(Error::BadLimit);
        }
        let mut it = self.db.new_iter(IterOptions {
            prefix: Some(prefix.to_vec()),
            ..Default::default()
        })?;
        if let Some(after) = start_after {
            it.seek_ge(after)?;
            if it.valid() && it.key() == after {
                it.next()?;
            }
        } else {
            it.seek_to_first()?;
        }
        let mut out = Vec::new();
        while it.valid() && out.len() < limit {
            out.push(crate::kvstore::Kv {
                key: it.key().to_vec(),
                value: it.value().to_vec(),
            });
            it.next()?;
        }
        if let Some(e) = it.err() {
            return Err(e.clone());
        }
        Ok(out)
    }
}
