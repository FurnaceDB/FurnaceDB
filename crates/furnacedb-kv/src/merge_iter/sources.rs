//! Cursor implementations behind a merge source: owned entries and SST blocks.

use std::cmp::Ordering;
use std::sync::Arc;

use crate::blockprop::BlockFilterFn;
use crate::errors::Result;
use crate::keys::compare_encoded_strict;
use crate::sst_stats::SstBlockProperty;
use crate::table_reader::{BlockIterator, TableReader};

use super::OwnedEntry;

pub(super) struct OwnedCursor {
    entries: Vec<OwnedEntry>,
    pos: usize,
    valid: bool,
}

impl OwnedCursor {
    fn new(entries: Vec<OwnedEntry>) -> Self {
        OwnedCursor {
            entries,
            pos: 0,
            valid: false,
        }
    }

    fn valid(&self) -> bool {
        self.valid
    }

    fn key(&self) -> &[u8] {
        if !self.valid {
            return &[];
        }
        &self.entries[self.pos].enc_key
    }

    fn value(&self) -> &[u8] {
        if !self.valid {
            return &[];
        }
        &self.entries[self.pos].value
    }

    fn lower_bound(&self, target: &[u8]) -> Result<usize> {
        let mut lo = 0usize;
        let mut hi = self.entries.len();
        while lo < hi {
            let mid = (lo + hi) / 2;
            let ord = compare_encoded_strict(&self.entries[mid].enc_key, target)?;
            if ord == Ordering::Less {
                lo = mid + 1;
            } else {
                hi = mid;
            }
        }
        Ok(lo)
    }

    fn seek_to_first(&mut self) -> Result<()> {
        self.pos = 0;
        self.valid = !self.entries.is_empty();
        Ok(())
    }

    fn seek_to_last(&mut self) -> Result<()> {
        if self.entries.is_empty() {
            self.valid = false;
            return Ok(());
        }
        self.pos = self.entries.len() - 1;
        self.valid = true;
        Ok(())
    }

    fn seek_ge(&mut self, target: &[u8]) -> Result<()> {
        let lo = self.lower_bound(target)?;
        self.pos = lo;
        self.valid = lo < self.entries.len();
        Ok(())
    }

    fn seek_lt(&mut self, target: &[u8]) -> Result<()> {
        let lo = self.lower_bound(target)?;
        if lo == 0 {
            self.valid = false;
            return Ok(());
        }
        self.pos = lo - 1;
        self.valid = true;
        Ok(())
    }

    fn next(&mut self) -> Result<()> {
        if !self.valid {
            return Ok(());
        }
        self.pos += 1;
        if self.pos >= self.entries.len() {
            self.valid = false;
        }
        Ok(())
    }

    fn prev(&mut self) -> Result<()> {
        if !self.valid {
            return Ok(());
        }
        if self.pos == 0 {
            self.valid = false;
            return Ok(());
        }
        self.pos -= 1;
        Ok(())
    }

    fn try_clone(&self) -> Result<Self> {
        Ok(OwnedCursor {
            entries: self.entries.clone(),
            pos: self.pos,
            valid: self.valid,
        })
    }
}

pub(super) struct TableCursor {
    reader: TableReader,
    filter: Option<BlockFilterFn>,
    properties: Option<Arc<Vec<Vec<SstBlockProperty>>>>,
    iter: BlockIterator,
}

impl TableCursor {
    fn new(
        reader: TableReader,
        filter: Option<BlockFilterFn>,
        properties: Option<Arc<Vec<Vec<SstBlockProperty>>>>,
    ) -> Self {
        let iter = reader.block_iterator_with_properties(filter.clone(), properties.clone());
        TableCursor {
            reader,
            filter,
            properties,
            iter,
        }
    }

    fn valid(&self) -> bool {
        self.iter.valid()
    }

    fn key(&self) -> &[u8] {
        self.iter.key()
    }

    fn value(&self) -> &[u8] {
        self.iter.value()
    }

    fn seek_to_first(&mut self) -> Result<()> {
        self.iter.seek_to_first()
    }

    fn seek_to_last(&mut self) -> Result<()> {
        self.iter.seek_to_last()
    }

    fn seek_ge(&mut self, target: &[u8]) -> Result<()> {
        self.iter.seek_ge(target)
    }

    fn seek_lt(&mut self, target: &[u8]) -> Result<()> {
        self.iter.seek_lt(target)
    }

    fn next(&mut self) -> Result<()> {
        self.iter.next()
    }

    fn prev(&mut self) -> Result<()> {
        self.iter.prev()
    }

    fn try_clone(&self) -> Result<Self> {
        let reader = self.reader.reopen()?;
        let mut iter =
            reader.block_iterator_with_properties(self.filter.clone(), self.properties.clone());
        if self.iter.valid() {
            iter.seek_ge(self.iter.key())?;
        }
        Ok(TableCursor {
            reader,
            filter: self.filter.clone(),
            properties: self.properties.clone(),
            iter,
        })
    }
}

pub(super) enum MergeSource {
    Owned(OwnedCursor),
    Table(TableCursor),
}

impl MergeSource {
    pub(super) fn owned(entries: Vec<OwnedEntry>) -> Self {
        Self::Owned(OwnedCursor::new(entries))
    }

    pub(super) fn table(
        reader: TableReader,
        filter: Option<BlockFilterFn>,
        properties: Option<Arc<Vec<Vec<SstBlockProperty>>>>,
    ) -> Self {
        Self::Table(TableCursor::new(reader, filter, properties))
    }

    pub(super) fn valid(&self) -> bool {
        match self {
            MergeSource::Owned(c) => c.valid(),
            MergeSource::Table(c) => c.valid(),
        }
    }

    pub(super) fn key(&self) -> &[u8] {
        match self {
            MergeSource::Owned(c) => c.key(),
            MergeSource::Table(c) => c.key(),
        }
    }

    pub(super) fn value(&self) -> &[u8] {
        match self {
            MergeSource::Owned(c) => c.value(),
            MergeSource::Table(c) => c.value(),
        }
    }

    pub(super) fn seek_to_first(&mut self) -> Result<()> {
        match self {
            MergeSource::Owned(c) => c.seek_to_first(),
            MergeSource::Table(c) => c.seek_to_first(),
        }
    }

    pub(super) fn seek_to_last(&mut self) -> Result<()> {
        match self {
            MergeSource::Owned(c) => c.seek_to_last(),
            MergeSource::Table(c) => c.seek_to_last(),
        }
    }

    pub(super) fn seek_ge(&mut self, target: &[u8]) -> Result<()> {
        match self {
            MergeSource::Owned(c) => c.seek_ge(target),
            MergeSource::Table(c) => c.seek_ge(target),
        }
    }

    pub(super) fn seek_lt(&mut self, target: &[u8]) -> Result<()> {
        match self {
            MergeSource::Owned(c) => c.seek_lt(target),
            MergeSource::Table(c) => c.seek_lt(target),
        }
    }

    pub(super) fn next(&mut self) -> Result<()> {
        match self {
            MergeSource::Owned(c) => c.next(),
            MergeSource::Table(c) => c.next(),
        }
    }

    pub(super) fn prev(&mut self) -> Result<()> {
        match self {
            MergeSource::Owned(c) => c.prev(),
            MergeSource::Table(c) => c.prev(),
        }
    }

    pub(super) fn try_clone(&self) -> Result<Self> {
        match self {
            MergeSource::Owned(c) => Ok(MergeSource::Owned(c.try_clone()?)),
            MergeSource::Table(c) => Ok(MergeSource::Table(c.try_clone()?)),
        }
    }
}
