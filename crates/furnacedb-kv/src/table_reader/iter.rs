//! Eager and block-at-a-time SST iterators.

use crate::errors::{Error, Result};
use crate::keys::{compare_encoded, compare_encoded_strict};
use crate::sstable::{DecodedBlock, TableEntry};

use super::TableReader;

/// Table statistics returned by [`TableReader::stats`].
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Stats {
    pub num_entries: usize,
    pub data_bytes: usize,
    pub file_bytes: usize,
    pub smallest_user: Vec<u8>,
    pub largest_user: Vec<u8>,
}

/// Full-scan cursor over an eagerly decoded table.
pub struct TableIterator {
    entries: Vec<TableEntry>,
    pos: usize,
    valid: bool,
}

impl TableIterator {
    pub(super) fn new(entries: Vec<TableEntry>) -> Self {
        let valid = !entries.is_empty();
        TableIterator {
            entries,
            pos: 0,
            valid,
        }
    }

    pub fn seek_to_first(&mut self) {
        self.pos = 0;
        self.valid = !self.entries.is_empty();
    }

    pub fn seek_to_last(&mut self) {
        if self.entries.is_empty() {
            self.valid = false;
            return;
        }
        self.pos = self.entries.len() - 1;
        self.valid = true;
    }

    pub fn seek_ge(&mut self, enc_key: &[u8]) {
        let mut lo = 0usize;
        let mut hi = self.entries.len();
        while lo < hi {
            let mid = (lo + hi) / 2;
            if compare_encoded(&self.entries[mid].enc_key, enc_key).is_lt() {
                lo = mid + 1;
            } else {
                hi = mid;
            }
        }
        self.pos = lo;
        self.valid = lo < self.entries.len();
    }

    pub fn seek_lt(&mut self, enc_key: &[u8]) {
        let mut lo = 0usize;
        let mut hi = self.entries.len();
        while lo < hi {
            let mid = (lo + hi) / 2;
            if compare_encoded(&self.entries[mid].enc_key, enc_key).is_lt() {
                lo = mid + 1;
            } else {
                hi = mid;
            }
        }
        if lo == 0 {
            self.valid = false;
            return;
        }
        self.pos = lo - 1;
        self.valid = true;
    }

    pub fn valid(&self) -> bool {
        self.valid
    }

    pub fn next(&mut self) {
        if !self.valid {
            return;
        }
        self.pos += 1;
        if self.pos >= self.entries.len() {
            self.valid = false;
        }
    }

    pub fn prev(&mut self) {
        if !self.valid {
            return;
        }
        if self.pos == 0 {
            self.valid = false;
            return;
        }
        self.pos -= 1;
    }

    pub fn key(&self) -> &[u8] {
        if !self.valid || self.pos >= self.entries.len() {
            return &[];
        }
        &self.entries[self.pos].enc_key
    }

    pub fn value(&self) -> &[u8] {
        if !self.valid || self.pos >= self.entries.len() {
            return &[];
        }
        &self.entries[self.pos].value
    }
}

/// Block-at-a-time cursor over a [`TableReader`] that decodes only visited
/// blocks; used by lazy merge iteration and streaming compaction.
pub struct BlockIterator {
    reader: TableReader,
    block_idx: usize,
    block: Option<DecodedBlock>,
    pos: usize,
    valid_flag: bool,
    block_filter: Option<crate::blockprop::BlockFilterFn>,
    block_properties: Option<std::sync::Arc<Vec<Vec<crate::sst_stats::SstBlockProperty>>>>,
}

impl BlockIterator {
    pub(super) fn new_with_properties(
        reader: TableReader,
        block_filter: Option<crate::blockprop::BlockFilterFn>,
        block_properties: Option<std::sync::Arc<Vec<Vec<crate::sst_stats::SstBlockProperty>>>>,
    ) -> Self {
        BlockIterator {
            reader,
            block_idx: 0,
            block: None,
            pos: 0,
            valid_flag: false,
            block_filter,
            block_properties,
        }
    }

    fn block_allowed(&self, idx: usize) -> bool {
        let Some(filter) = &self.block_filter else {
            return true;
        };
        let props: &[crate::sst_stats::SstBlockProperty] = self
            .block_properties
            .as_ref()
            .and_then(|all| all.get(idx))
            .map(Vec::as_slice)
            .unwrap_or(&[]);
        filter(props)
    }

    fn clear_block(&mut self) {
        self.block = None;
        self.valid_flag = false;
        self.pos = 0;
    }

    fn load_block(&mut self, idx: usize) -> Result<()> {
        self.block = None;
        self.valid_flag = false;
        self.pos = 0;
        let blk = self.reader.decode_data_block(idx)?;
        self.block = Some(blk);
        self.block_idx = idx;
        Ok(())
    }

    fn block_len(&self) -> usize {
        self.block.as_ref().map(|b| b.keys.len()).unwrap_or(0)
    }

    fn lower_bound_in_block(&self, target: &[u8]) -> Result<usize> {
        let Some(block) = &self.block else {
            return Err(Error::Corruption);
        };
        let mut lo = 0usize;
        let mut hi = block.keys.len();
        while lo < hi {
            let mid = (lo + hi) / 2;
            let ord = compare_encoded_strict(&block.keys[mid], target)?;
            if ord.is_lt() {
                lo = mid + 1;
            } else {
                hi = mid;
            }
        }
        Ok(lo)
    }

    /// Whether the cursor points at a valid entry.
    pub fn valid(&self) -> bool {
        self.valid_flag
    }

    /// Current encoded internal key (empty slice when invalid).
    pub fn key(&self) -> &[u8] {
        if !self.valid_flag {
            return &[];
        }
        match &self.block {
            Some(b) if self.pos < b.keys.len() => &b.keys[self.pos],
            _ => &[],
        }
    }

    /// Current value (empty slice when invalid).
    pub fn value(&self) -> &[u8] {
        if !self.valid_flag {
            return &[];
        }
        match &self.block {
            Some(b) if self.pos < b.values.len() => &b.values[self.pos],
            _ => &[],
        }
    }

    pub fn seek_to_first(&mut self) -> Result<()> {
        self.clear_block();
        for bi in 0..self.reader.inner.index.len() {
            if !self.block_allowed(bi) {
                continue;
            }
            self.load_block(bi)?;
            if self.block_len() > 0 {
                self.pos = 0;
                self.valid_flag = true;
                return Ok(());
            }
        }
        Ok(())
    }

    pub fn seek_to_last(&mut self) -> Result<()> {
        self.clear_block();
        for bi in (0..self.reader.inner.index.len()).rev() {
            if !self.block_allowed(bi) {
                continue;
            }
            self.load_block(bi)?;
            if self.block_len() > 0 {
                self.pos = self.block_len() - 1;
                self.valid_flag = true;
                return Ok(());
            }
        }
        Ok(())
    }

    pub fn seek_ge(&mut self, target: &[u8]) -> Result<()> {
        let n = self.reader.inner.index.len();
        if n == 0 {
            self.clear_block();
            return Ok(());
        }
        let mut lo = 0usize;
        let mut hi = n;
        while lo < hi {
            let mid = (lo + hi) / 2;
            let ord = compare_encoded_strict(&self.reader.inner.index[mid].last_key, target)?;
            if ord.is_lt() {
                lo = mid + 1;
            } else {
                hi = mid;
            }
        }
        for bi in lo..n {
            if !self.block_allowed(bi) {
                continue;
            }
            self.load_block(bi)?;
            let p = self.lower_bound_in_block(target)?;
            if p < self.block_len() {
                self.pos = p;
                self.valid_flag = true;
                return Ok(());
            }
        }
        self.valid_flag = false;
        Ok(())
    }

    pub fn seek_lt(&mut self, target: &[u8]) -> Result<()> {
        let n = self.reader.inner.index.len();
        if n == 0 {
            self.clear_block();
            return Ok(());
        }
        let mut lo = 0usize;
        let mut hi = n;
        while lo < hi {
            let mid = (lo + hi) / 2;
            let ord = compare_encoded_strict(&self.reader.inner.index[mid].last_key, target)?;
            if ord.is_lt() {
                lo = mid + 1;
            } else {
                hi = mid;
            }
        }
        if lo >= n {
            return self.seek_to_last();
        }
        if self.block_allowed(lo) {
            self.load_block(lo)?;
            let p = self.lower_bound_in_block(target)?;
            if p > 0 {
                self.pos = p - 1;
                self.valid_flag = true;
                return Ok(());
            }
        }
        for bi in (0..lo).rev() {
            if !self.block_allowed(bi) {
                continue;
            }
            self.load_block(bi)?;
            if self.block_len() > 0 {
                self.pos = self.block_len() - 1;
                self.valid_flag = true;
                return Ok(());
            }
        }
        self.valid_flag = false;
        Ok(())
    }

    #[allow(clippy::should_implement_trait)]
    pub fn next(&mut self) -> Result<()> {
        if !self.valid_flag {
            return Ok(());
        }
        if self.pos + 1 < self.block_len() {
            self.pos += 1;
            return Ok(());
        }
        for bi in self.block_idx + 1..self.reader.inner.index.len() {
            if !self.block_allowed(bi) {
                continue;
            }
            self.load_block(bi)?;
            if self.block_len() > 0 {
                self.pos = 0;
                self.valid_flag = true;
                return Ok(());
            }
        }
        self.valid_flag = false;
        Ok(())
    }

    pub fn prev(&mut self) -> Result<()> {
        if !self.valid_flag {
            return Ok(());
        }
        if self.pos > 0 {
            self.pos -= 1;
            return Ok(());
        }
        for bi in (0..self.block_idx).rev() {
            if !self.block_allowed(bi) {
                continue;
            }
            self.load_block(bi)?;
            if self.block_len() > 0 {
                self.pos = self.block_len() - 1;
                self.valid_flag = true;
                return Ok(());
            }
        }
        self.valid_flag = false;
        Ok(())
    }
}
