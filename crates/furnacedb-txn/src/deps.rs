//! Schema observations, DDL row fences and strict-serializable read
//! dependencies.

use crate::error::Result;

use super::{SeenSchema, Txn};

impl Txn {
    /// Record the first committed catalog observation for `table`.
    ///
    /// `catkey` is the catalog key; `committed` is `None` when the key is
    /// expected to be absent, or `Some(bytes)` (including empty) for an exact
    /// value match. Only the first observation per table is kept (first-wins).
    ///
    /// 对应 Go: `Txn.NoteSchema`.
    pub fn note_schema(
        &mut self,
        table: &[u8],
        catkey: &[u8],
        committed: Option<&[u8]>,
    ) -> Result<()> {
        self.check_active()?;
        self.schema_seen
            .entry(table.to_vec())
            .or_insert_with(|| SeenSchema {
                catkey: catkey.to_vec(),
                bytes: committed.map(|bytes| bytes.to_vec()),
            });
        Ok(())
    }

    /// Record that `table` receives a row write; commit requires a tracked
    /// schema observation for it and verifies the catalog bytes are unchanged.
    ///
    /// 对应 Go: `Txn.NoteRowWrite`.
    pub fn note_row_write(&mut self, table: &[u8]) -> Result<()> {
        self.check_active()?;
        self.rows_written.insert(table.to_vec());
        Ok(())
    }

    /// Fence all rows of `table` under `key_prefix`: at commit, any committed
    /// row write to a key with that prefix after this transaction's begin
    /// sequence causes a write conflict. Also marks `table` as row-written so
    /// its schema observation is validated.
    ///
    /// 对应 Go: `Txn.FenceRows`.
    pub fn fence_rows(&mut self, table: &[u8], key_prefix: &[u8]) -> Result<()> {
        self.check_active()?;
        self.rows_written.insert(table.to_vec());
        self.row_fences.insert(key_prefix.to_vec());
        Ok(())
    }

    /// Record a key this transaction depends on (for example a vector centroid
    /// read by DML); commit conflicts if the key was point-written after begin.
    ///
    /// 对应 Go: `Txn.NoteReadKey`.
    pub fn note_read_key(&mut self, key: &[u8]) -> Result<()> {
        self.check_active()?;
        self.read_keys.insert(key.to_vec());
        Ok(())
    }

    /// Record a key prefix scanned by a strict-serializable transaction.
    ///
    /// At commit, any point write committed after `begin_seq` whose key starts
    /// with `prefix` conflicts, as does any range deletion committed after
    /// `begin_seq` (conservative anti-phantom dependency). Empty prefixes are
    /// valid and fence the entire keyspace.
    pub fn note_read_prefix(&mut self, prefix: &[u8]) -> Result<()> {
        self.check_active()?;
        self.read_prefixes.insert(prefix.to_vec());
        Ok(())
    }
}
