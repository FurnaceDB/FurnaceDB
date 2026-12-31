//! Detached DB iterator with eager (batch/external SST) and lazy (DB scan)
//! backends.
//!
//! 对应 Zig: `src/kv/iterator.zig`；对应 Go: `kv/iterator.go`。

use std::sync::Arc;

use crate::errors::{Error, Result};
use crate::keys::SequenceNum;
use crate::lazy_iter::LazyIterator;
use crate::merger::Merger;

mod eager;
#[cfg(test)]
mod tests;

use eager::{new_eager_state, EagerState};

/// Table/key predicate filter callback.
pub type TableFilterFn = Arc<dyn Fn(&[u8]) -> bool + Send + Sync>;

/// Iterator bounds, prefix, filter, snapshot and merger configuration.
///
/// `snapshot: None` means "latest" (`MAX_SEQUENCE_NUM`); `Some(seq)` pins an
/// explicit snapshot including `Some(0)`.
#[derive(Clone, Default)]
pub struct IterOptions {
    pub lower: Option<Vec<u8>>,
    pub upper: Option<Vec<u8>>,
    pub prefix: Option<Vec<u8>>,
    pub table_filter: Option<TableFilterFn>,
    /// Optional per-block metadata filter; returns false to skip decoding a block.
    pub block_filter: Option<crate::blockprop::BlockFilterFn>,
    pub snapshot: Option<SequenceNum>,
    pub merger: Option<Merger>,
}

/// One borrowed-style internal key/value entry supplied to an eager iterator.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct BorrowedEntry {
    pub enc_key: Vec<u8>,
    pub value: Vec<u8>,
}

/// Detached DB iterator supporting eager and lazy backends.
pub struct DbIterator {
    eager: Option<EagerState>,
    lazy: Option<LazyIterator>,
}

/// Alias exported for contract compatibility.
pub type DBIterator = DbIterator;

impl DbIterator {
    /// Construct an eager iterator (Go `NewEagerDBIterator`).
    pub fn new_eager(borrowed: Vec<BorrowedEntry>, opts: IterOptions) -> Result<DbIterator> {
        let state = new_eager_state(borrowed, opts)?;
        Ok(DbIterator {
            eager: Some(state),
            lazy: None,
        })
    }

    /// Wrap a lazy iterator (Go `NewLazyDBIterator`).
    pub fn new_lazy(lazy: LazyIterator) -> DbIterator {
        DbIterator {
            eager: None,
            lazy: Some(lazy),
        }
    }

    /// Whether this iterator has an entry at the current position.
    pub fn valid(&self) -> bool {
        if let Some(l) = &self.lazy {
            return l.valid();
        }
        self.eager.as_ref().map(|e| e.valid).unwrap_or(false)
    }

    /// Current user key (empty slice when invalid).
    pub fn key(&self) -> &[u8] {
        if let Some(l) = &self.lazy {
            return l.key();
        }
        self.eager.as_ref().map(|e| e.key()).unwrap_or(&[])
    }

    /// Current value (empty slice when invalid or empty value).
    pub fn value(&self) -> &[u8] {
        if let Some(l) = &self.lazy {
            return l.value();
        }
        self.eager.as_ref().map(|e| e.value()).unwrap_or(&[])
    }

    /// Deferred lazy-backend error (always `None` for eager).
    pub fn err(&self) -> Option<&Error> {
        self.lazy.as_ref().and_then(|l| l.err())
    }

    /// Position at the first key.
    pub fn seek_to_first(&mut self) -> Result<()> {
        if let Some(l) = &mut self.lazy {
            return l.seek_to_first();
        }
        if let Some(e) = &mut self.eager {
            e.seek_to_first();
        }
        Ok(())
    }

    /// Position at the last key.
    pub fn seek_to_last(&mut self) -> Result<()> {
        if let Some(l) = &mut self.lazy {
            return l.seek_to_last();
        }
        if let Some(e) = &mut self.eager {
            e.seek_to_last();
        }
        Ok(())
    }

    /// Position at the first key `>= target`.
    pub fn seek_ge(&mut self, target: &[u8]) -> Result<()> {
        if let Some(l) = &mut self.lazy {
            return l.seek_ge(target);
        }
        if let Some(e) = &mut self.eager {
            e.seek_ge(target);
        }
        Ok(())
    }

    /// Position at the last key strictly `< target`.
    pub fn seek_lt(&mut self, target: &[u8]) -> Result<()> {
        if let Some(l) = &mut self.lazy {
            return l.seek_lt(target);
        }
        if let Some(e) = &mut self.eager {
            e.seek_lt(target);
        }
        Ok(())
    }

    /// Alias for [`DbIterator::seek_to_first`].
    pub fn first(&mut self) -> Result<()> {
        self.seek_to_first()
    }

    /// Alias for [`DbIterator::seek_to_last`].
    pub fn last(&mut self) -> Result<()> {
        self.seek_to_last()
    }

    /// Advance one key.
    #[allow(clippy::should_implement_trait)]
    pub fn next(&mut self) -> Result<()> {
        if let Some(l) = &mut self.lazy {
            return l.next();
        }
        if let Some(e) = &mut self.eager {
            e.next();
        }
        Ok(())
    }

    /// Step back one key.
    pub fn prev(&mut self) -> Result<()> {
        if let Some(l) = &mut self.lazy {
            return l.prev();
        }
        if let Some(e) = &mut self.eager {
            e.prev();
        }
        Ok(())
    }

    /// Deep-clone the iterator with independent cursor and buffers.
    pub fn clone_iter(&self) -> Result<DbIterator> {
        if let Some(l) = &self.lazy {
            return Ok(DbIterator {
                eager: None,
                lazy: Some(l.clone_iter()?),
            });
        }
        Ok(DbIterator {
            eager: self.eager.clone(),
            lazy: None,
        })
    }

    /// Tighten bounds (lazy: tightening only; eager filters stored items).
    pub fn set_bounds(&mut self, lower: Option<&[u8]>, upper: Option<&[u8]>) {
        if let Some(l) = &mut self.lazy {
            l.set_bounds(lower, upper);
        } else if let Some(e) = &mut self.eager {
            e.set_bounds(lower, upper);
        }
    }
}

/// Construct an eager iterator (Go `NewEagerDBIterator`).
pub fn new_eager_db_iterator(
    borrowed: Vec<BorrowedEntry>,
    opts: IterOptions,
) -> Result<DbIterator> {
    DbIterator::new_eager(borrowed, opts)
}

/// Wrap a lazy iterator (Go `NewLazyDBIterator`).
pub fn new_lazy_db_iterator(lazy: LazyIterator) -> DbIterator {
    DbIterator::new_lazy(lazy)
}
