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

    /// Exact byte length of [`Batch::encode`].
    pub fn encoded_len(&self) -> usize {
        let mut n = 4 + 8;
        for op in &self.ops {
            n += 1 + varint_len(op.key.len() as u64) + op.key.len();
            if !op.is_tombstone() {
                n += varint_len(op.value.len() as u64) + op.value.len();
            }
            if op.kind == Kind::DELETE_SIZED {
                n += varint_len(op.extra);
            }
        }
        n += varint_len(self.log_datas.len() as u64);
        for d in &self.log_datas {
            n += varint_len(d.len() as u64) + d.len();
        }
        n += varint_len(self.range_dels.len() as u64);
        for r in &self.range_dels {
            n += varint_len(r.start.len() as u64) + r.start.len();
            n += varint_len(r.end.len() as u64) + r.end.len();
        }
        n += varint_len(self.range_keys.len() as u64);
        for r in &self.range_keys {
            n += 1 + varint_len(r.start.len() as u64) + r.start.len();
            n += varint_len(r.end.len() as u64) + r.end.len();
            n += varint_len(r.suffix.len() as u64) + r.suffix.len();
            if r.kind == 1 {
                n += varint_len(r.value.len() as u64) + r.value.len();
            }
        }
        n
    }

    /// Encode into the WAL batch format (point ops + extension sections).
    pub fn encode(&self) -> Vec<u8> {
        let mut out = Vec::with_capacity(self.encoded_len());
        out.extend_from_slice(&(self.ops.len() as u32).to_le_bytes());
        out.extend_from_slice(&self.seq.to_le_bytes());
        for op in &self.ops {
            out.push(op.kind.to_u8());
            append_uvarint(&mut out, op.key.len() as u64);
            out.extend_from_slice(&op.key);
            if !op.is_tombstone() {
                append_uvarint(&mut out, op.value.len() as u64);
                out.extend_from_slice(&op.value);
            } else if op.kind == Kind::DELETE_SIZED {
                append_uvarint(&mut out, op.extra);
            }
        }
        append_uvarint(&mut out, self.log_datas.len() as u64);
        for d in &self.log_datas {
            append_uvarint(&mut out, d.len() as u64);
            out.extend_from_slice(d);
        }
        append_uvarint(&mut out, self.range_dels.len() as u64);
        for r in &self.range_dels {
            append_uvarint(&mut out, r.start.len() as u64);
            out.extend_from_slice(&r.start);
            append_uvarint(&mut out, r.end.len() as u64);
            out.extend_from_slice(&r.end);
        }
        append_uvarint(&mut out, self.range_keys.len() as u64);
        for r in &self.range_keys {
            out.push(r.kind);
            append_uvarint(&mut out, r.start.len() as u64);
            out.extend_from_slice(&r.start);
            append_uvarint(&mut out, r.end.len() as u64);
            out.extend_from_slice(&r.end);
            append_uvarint(&mut out, r.suffix.len() as u64);
            out.extend_from_slice(&r.suffix);
            if r.kind == 1 {
                append_uvarint(&mut out, r.value.len() as u64);
                out.extend_from_slice(&r.value);
            }
        }
        out
    }

    /// Decode a WAL batch, tolerating old prefixes and ignoring trailing
    /// extension sections it does not understand.
    pub fn decode(data: &[u8]) -> Result<Batch> {
        if data.len() < 12 {
            return Err(Error::Corruption);
        }
        let n = get_u32_le(data, 0).ok_or(Error::Corruption)?;
        let seq = get_u64_le(data, 4).ok_or(Error::Corruption)?;
        let mut pos = 12usize;

        fn read_uvarint(data: &[u8], pos: &mut usize) -> Result<u64> {
            let (v, n) = decode_uvarint(&data[*pos..]).map_err(|_| Error::Corruption)?;
            *pos += n;
            Ok(v)
        }
        fn read_slice<'a>(data: &'a [u8], pos: &mut usize, length: u64) -> Result<&'a [u8]> {
            let s = checked_slice(data, *pos, length).map_err(|_| Error::Corruption)?;
            *pos += s.len();
            Ok(s)
        }

        let mut batch = Batch {
            seq,
            ..Batch::default()
        };
        // Use checkpointed positions so malformed mid-batch input does not
        // leave a partially decoded batch exposed.
        let mut ops = Vec::new();
        for _ in 0..n {
            if pos + 1 > data.len() {
                return Err(Error::Corruption);
            }
            let kind = Kind(data[pos]);
            match kind {
                Kind::SET | Kind::MERGE | Kind::DEL | Kind::SINGLE_DEL | Kind::DELETE_SIZED => {}
                _ => return Err(Error::Corruption),
            }
            pos += 1;
            let kl = read_uvarint(data, &mut pos)?;
            let ks = read_slice(data, &mut pos, kl)?;
            let mut vs: Vec<u8> = Vec::new();
            let mut extra = 0u64;
            let tombstone = matches!(kind, Kind::DEL | Kind::SINGLE_DEL | Kind::DELETE_SIZED);
            if !tombstone {
                let vl = read_uvarint(data, &mut pos)?;
                vs = read_slice(data, &mut pos, vl)?.to_vec();
            } else if kind == Kind::DELETE_SIZED {
                extra = read_uvarint(data, &mut pos)?;
            }
            ops.push(Op {
                kind,
                key: ks.to_vec(),
                value: vs,
                extra,
            });
        }
        batch.ops = ops;

        let mut logs = Vec::new();
        if pos < data.len() {
            let nl = read_uvarint(data, &mut pos)?;
            if nl > (data.len() - pos) as u64 {
                return Err(Error::Corruption);
            }
            for _ in 0..nl {
                let dl = read_uvarint(data, &mut pos)?;
                let ds = read_slice(data, &mut pos, dl)?;
                logs.push(ds.to_vec());
            }
        }
        batch.log_datas = logs;

        let mut dels = Vec::new();
        if pos < data.len() {
            let nr = read_uvarint(data, &mut pos)?;
            if nr > (data.len() - pos) as u64 {
                return Err(Error::Corruption);
            }
            for _ in 0..nr {
                let sl = read_uvarint(data, &mut pos)?;
                let ss = read_slice(data, &mut pos, sl)?.to_vec();
                let el = read_uvarint(data, &mut pos)?;
                let es = read_slice(data, &mut pos, el)?.to_vec();
                dels.push(RangeDelOp { start: ss, end: es });
            }
        }
        batch.range_dels = dels;

        let mut rks = Vec::new();
        if pos < data.len() {
            let nk = read_uvarint(data, &mut pos)?;
            if nk > (data.len() - pos) as u64 {
                return Err(Error::Corruption);
            }
            for _ in 0..nk {
                if pos + 1 > data.len() {
                    return Err(Error::Corruption);
                }
                let rk_kind = data[pos];
                if !(1..=3).contains(&rk_kind) {
                    return Err(Error::Corruption);
                }
                pos += 1;
                let sl = read_uvarint(data, &mut pos)?;
                let ss = read_slice(data, &mut pos, sl)?.to_vec();
                let el = read_uvarint(data, &mut pos)?;
                let es = read_slice(data, &mut pos, el)?.to_vec();
                let xl = read_uvarint(data, &mut pos)?;
                let xs = read_slice(data, &mut pos, xl)?.to_vec();
                let mut vs = Vec::new();
                if rk_kind == 1 {
                    let vl = read_uvarint(data, &mut pos)?;
                    vs = read_slice(data, &mut pos, vl)?.to_vec();
                }
                rks.push(RangeKeyOp {
                    kind: rk_kind,
                    start: ss,
                    end: es,
                    suffix: xs,
                    value: vs,
                });
            }
        }
        batch.range_keys = rks;
        Ok(batch)
    }
}

/// Decode a WAL-encoded batch.
pub fn decode_batch(data: &[u8]) -> Result<Batch> {
    Batch::decode(data)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn batch_encode_decode_and_iter() {
        let mut b = Batch::new_indexed();
        b.set(b"k1", b"v1")
            .delete(b"k2")
            .merge(b"k3", b"m")
            .delete_sized(b"k4", 12345)
            .log_data(b"log-blob")
            .delete_range(b"a", b"m")
            .range_key_set(b"a", b"z", b"@1", b"rv")
            .range_key_unset(b"a", b"z", b"@2")
            .range_key_delete(b"x", b"y");
        b.seq = 100;
        assert_eq!(b.len(), 9);
        assert_eq!(b.point_len(), 4);
        assert!(!b.is_empty());
        let enc = b.encode();
        assert_eq!(enc.len(), b.encoded_len());
        let b2 = Batch::decode(&enc).unwrap();
        assert_eq!(b2.seq, 100);
        assert_eq!(b2.ops.len(), 4);
        assert_eq!(b2.log_datas, vec![b"log-blob".to_vec()]);
        assert_eq!(b2.range_dels.len(), 1);
        assert_eq!(b2.range_keys.len(), 3);
        assert_eq!(b2.ops[3].kind, Kind::DELETE_SIZED);
        assert_eq!(b2.ops[3].extra, 12345);
        assert_eq!(b2.range_keys[0].value, b"rv");

        // hostile inputs
        let bad = [1u8, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 99];
        assert!(Batch::decode(&bad).is_err());
        assert!(Batch::decode(&enc[..enc.len() / 2]).is_err());
        assert!(Batch::decode(&[]).is_err());
        // Truncated varint in batch count.
        assert!(Batch::decode(&enc[..14]).is_err());

        // Iter own ops: later ops shadow earlier ones.
        let mut ib = Batch::new_indexed();
        ib.set(b"a", b"1")
            .set(b"b", b"2")
            .set(b"a", b"3")
            .delete(b"b");
        let mut it = ib.iter(IterOptions::default()).unwrap();
        it.seek_to_first().unwrap();
        assert!(it.valid());
        assert_eq!(it.key(), b"a");
        assert_eq!(it.value(), b"3");
        it.next().unwrap();
        assert!(!it.valid());

        let mut plain = Batch::new();
        plain.set(b"a", b"1");
        assert_eq!(
            plain.iter(IterOptions::default()).err(),
            Some(Error::NotIndexed)
        );

        // reset keeps indexed flag? Go Reset does not clear Indexed.
        b.reset();
        assert!(b.is_empty());
        assert_eq!(b.seq, 0);
    }

    #[test]
    fn batch_matches_zig_vector() {
        let fixture = concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../../testdata/zigvec/batch.bin"
        );
        let want = std::fs::read(fixture).unwrap();
        let mut b = Batch::new();
        b.set(b"k1", b"v1");
        b.delete(b"k2");
        b.merge(b"k3", b"m");
        b.delete_sized(b"k4", 12345);
        b.log_data(b"log-blob");
        b.delete_range(b"a", b"m");
        b.range_key_set(b"a", b"z", b"@1", b"rv");
        b.range_key_unset(b"a", b"z", b"@2");
        b.range_key_delete(b"x", b"y");
        b.seq = 100;
        let got = b.encode();
        assert_eq!(got, want, "batch encoding mismatch");
        let decoded = Batch::decode(&want).unwrap();
        assert_eq!(decoded.ops.len(), 4);
        assert_eq!(decoded.range_keys.len(), 3);
    }

    #[test]
    fn batch_hostile_u32_counts_fail_fast() {
        let mut data = Vec::new();
        data.extend_from_slice(&u32::MAX.to_le_bytes());
        data.extend_from_slice(&0u64.to_le_bytes());
        assert!(Batch::decode(&data).is_err());
        let mut data = Vec::new();
        data.extend_from_slice(&0u32.to_le_bytes());
        data.extend_from_slice(&0u64.to_le_bytes());
        // log count huge with no payload
        data.extend_from_slice(&[0xff, 0xff, 0xff, 0xff, 0x0f]);
        assert!(Batch::decode(&data).is_err());
        // Valid empty batch re-encode.
        let mut empty = Batch::new();
        empty.seq = 5;
        let enc = empty.encode();
        assert_eq!(Batch::decode(&enc).unwrap().seq, 5);
    }
}
