//! Atomic write batch with Pebble-style WAL encoding.
//!
//! 对应 Zig: `src/kv/batch.zig`；对应 Go: `kv/batch.go`。
//!
//! Encoding is byte-compatible with the Zig/Go reference vectors
//! (`testdata/zigvec/batch.bin`).

use crate::errors::{Error, Result};
use crate::iterator::{new_eager_db_iterator, BorrowedEntry, DbIterator, IterOptions};
use crate::keys::{encode_trailer, Kind, SequenceNum, MAX_SEQUENCE_NUM, TRAILER_LEN};
use crate::util::{
    append_uvarint, checked_slice, decode_uvarint, get_u32_le, get_u64_le, varint_len,
};

mod codec;
pub use codec::decode_batch;

/// One point operation in a [`Batch`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Op {
    pub kind: Kind,
    pub key: Vec<u8>,
    pub value: Vec<u8>,
    /// Advisory value-size hint for `DELETE_SIZED`.
    pub extra: u64,
}

impl Op {
    /// True for tombstone point operations.
    pub fn is_tombstone(&self) -> bool {
        matches!(self.kind, Kind::DEL | Kind::SINGLE_DEL | Kind::DELETE_SIZED)
    }
}

/// Range tombstone operation in a [`Batch`].
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct RangeDelOp {
    pub start: Vec<u8>,
    pub end: Vec<u8>,
}

/// Range-key update operation in a [`Batch`].
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct RangeKeyOp {
    /// 1 = set, 2 = unset, 3 = delete.
    pub kind: u8,
    pub start: Vec<u8>,
    pub end: Vec<u8>,
    pub suffix: Vec<u8>,
    pub value: Vec<u8>,
}

/// A group of atomic changes (Pebble `WriteBatch` analogue).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Batch {
    pub ops: Vec<Op>,
    pub log_datas: Vec<Vec<u8>>,
    pub range_dels: Vec<RangeDelOp>,
    pub range_keys: Vec<RangeKeyOp>,
    /// Assigned at commit; 0 means unassigned.
    pub seq: SequenceNum,
    pub indexed: bool,
}

impl Batch {
    /// Create an empty non-indexed batch.
    pub fn new() -> Self {
        Batch::default()
    }

    /// Create an empty indexed batch (supports `iter` / reads).
    pub fn new_indexed() -> Self {
        Batch {
            indexed: true,
            ..Batch::default()
        }
    }

    /// Create an indexed batch with a pre-reserved op capacity.
    pub fn new_indexed_with_size(size_hint: usize) -> Self {
        Batch {
            ops: Vec::with_capacity(size_hint),
            indexed: true,
            ..Batch::default()
        }
    }

    /// Clear all operations while keeping allocations.
    pub fn reset(&mut self) {
        self.ops.clear();
        self.log_datas.clear();
        self.range_dels.clear();
        self.range_keys.clear();
        self.seq = 0;
    }

    /// Total number of point + log-data + range + range-key operations.
    pub fn len(&self) -> usize {
        self.ops.len() + self.log_datas.len() + self.range_dels.len() + self.range_keys.len()
    }

    /// Whether the batch has no changes (including log data).
    pub fn is_empty(&self) -> bool {
        self.ops.is_empty()
            && self.range_dels.is_empty()
            && self.range_keys.is_empty()
            && self.log_datas.is_empty()
    }

    /// Number of point operations.
    pub fn point_len(&self) -> usize {
        self.ops.len()
    }

    /// Append a SET.
    pub fn set(&mut self, key: &[u8], value: &[u8]) -> &mut Self {
        self.ops.push(Op {
            kind: Kind::SET,
            key: key.to_vec(),
            value: value.to_vec(),
            extra: 0,
        });
        self
    }

    /// Append a DEL tombstone.
    pub fn delete(&mut self, key: &[u8]) -> &mut Self {
        self.ops.push(Op {
            kind: Kind::DEL,
            key: key.to_vec(),
            value: Vec::new(),
            extra: 0,
        });
        self
    }

    /// Append a SINGLEDEL tombstone.
    pub fn single_delete(&mut self, key: &[u8]) -> &mut Self {
        self.ops.push(Op {
            kind: Kind::SINGLE_DEL,
            key: key.to_vec(),
            value: Vec::new(),
            extra: 0,
        });
        self
    }

    /// Append a DELETE_SIZED tombstone with a value-size hint.
    pub fn delete_sized(&mut self, key: &[u8], value_size: u64) -> &mut Self {
        self.ops.push(Op {
            kind: Kind::DELETE_SIZED,
            key: key.to_vec(),
            value: Vec::new(),
            extra: value_size,
        });
        self
    }

    /// Append a MERGE operand.
    pub fn merge(&mut self, key: &[u8], value: &[u8]) -> &mut Self {
        self.ops.push(Op {
            kind: Kind::MERGE,
            key: key.to_vec(),
            value: value.to_vec(),
            extra: 0,
        });
        self
    }

    /// Append WAL-only log data (not written to memtable/SST).
    pub fn log_data(&mut self, data: &[u8]) -> &mut Self {
        self.log_datas.push(data.to_vec());
        self
    }

    /// Append a true range tombstone.
    pub fn delete_range(&mut self, start: &[u8], end: &[u8]) -> &mut Self {
        self.range_dels.push(RangeDelOp {
            start: start.to_vec(),
            end: end.to_vec(),
        });
        self
    }

    /// Append a range-key SET.
    pub fn range_key_set(
        &mut self,
        start: &[u8],
        end: &[u8],
        suffix: &[u8],
        value: &[u8],
    ) -> &mut Self {
        self.range_keys.push(RangeKeyOp {
            kind: 1,
            start: start.to_vec(),
            end: end.to_vec(),
            suffix: suffix.to_vec(),
            value: value.to_vec(),
        });
        self
    }

    /// Append a range-key UNSET.
    pub fn range_key_unset(&mut self, start: &[u8], end: &[u8], suffix: &[u8]) -> &mut Self {
        self.range_keys.push(RangeKeyOp {
            kind: 2,
            start: start.to_vec(),
            end: end.to_vec(),
            suffix: suffix.to_vec(),
            value: Vec::new(),
        });
        self
    }

    /// Append a range-key DELETE.
    pub fn range_key_delete(&mut self, start: &[u8], end: &[u8]) -> &mut Self {
        self.range_keys.push(RangeKeyOp {
            kind: 3,
            start: start.to_vec(),
            end: end.to_vec(),
            suffix: Vec::new(),
            value: Vec::new(),
        });
        self
    }

    /// Iterate the batch's own point operations in commit order.
    ///
    /// Later operations shadow earlier ones; all point ops are visible to the
    /// resulting iterator regardless of `opts.snapshot`.
    pub fn iter(&self, opts: IterOptions) -> Result<DbIterator> {
        if !self.indexed {
            return Err(Error::NotIndexed);
        }
        let mut borrowed = Vec::with_capacity(self.ops.len());
        for (idx, op) in self.ops.iter().enumerate() {
            let seq = (idx + 1) as SequenceNum;
            let mut enc = Vec::with_capacity(op.key.len() + TRAILER_LEN);
            enc.extend_from_slice(&op.key);
            let mut tr = [0u8; TRAILER_LEN];
            encode_trailer(&mut tr, seq, op.kind);
            enc.extend_from_slice(&tr);
            borrowed.push(BorrowedEntry {
                enc_key: enc,
                value: op.value.clone(),
            });
        }
        let mut o = opts;
        o.snapshot = Some(MAX_SEQUENCE_NUM);
        new_eager_db_iterator(borrowed, o)
    }

    /// Latest operation on `key` in this batch, if present.
    pub fn get_in_batch(&self, key: &[u8]) -> Option<(Kind, &[u8])> {
        for op in self.ops.iter().rev() {
            if op.key == key {
                return Some((op.kind, &op.value));
            }
        }
        None
    }
}

#[cfg(test)]
mod tests;
