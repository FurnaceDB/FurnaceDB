//! Raft state-machine boundary and the built-in KV-backed state machine.
//!
//! 对应 Zig: src/raft/raft_store.zig
//! 对应 Go: raft/raft_store.go

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use furnacedb_kv as kv;
use kv::{KvStore, Write};

use crate::persist::{meta_key, store_get, PREFIX};
use crate::types::{Entry, Error, Index, Result};

/// Leading kind byte of a state-machine command.
///
/// Encoding (always at least one byte, so empty command bytes unambiguously
/// mean the leader-election noop):
/// - write: kind u8 (1=set, 2=del) + key_len uvarint + key + [val_len + value]
/// - read: kind u8 (0=get) + key_len uvarint + key
///
/// Write results carry the applied index as u64LE; read results carry a found
/// byte (0/1), a value-length uvarint, and the value when found.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum OpKind {
    /// Point read command.
    Get = 0,
    /// Point write command.
    Set = 1,
    /// Point delete command.
    Del = 2,
}

impl OpKind {
    /// Return the leading kind byte.
    pub fn to_u8(self) -> u8 {
        self as u8
    }

    /// Parse a kind byte, rejecting unknown values with `Error::Corruption`.
    pub fn from_u8(v: u8) -> Result<Self> {
        match v {
            0 => Ok(OpKind::Get),
            1 => Ok(OpKind::Set),
            2 => Ok(OpKind::Del),
            _ => Err(Error::Corruption),
        }
    }
}

fn append_uvarint(dst: &mut Vec<u8>, mut v: u64) {
    while v >= 0x80 {
        dst.push((v & 0x7f) as u8 | 0x80);
        v >>= 7;
    }
    dst.push(v as u8);
}

/// Encode a point write op.
pub fn encode_set(key: &[u8], value: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(1 + key.len() + value.len() + 10);
    out.push(OpKind::Set.to_u8());
    append_uvarint(&mut out, key.len() as u64);
    out.extend_from_slice(key);
    append_uvarint(&mut out, value.len() as u64);
    out.extend_from_slice(value);
    out
}

/// Encode a point delete op.
pub fn encode_del(key: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(1 + key.len() + 5);
    out.push(OpKind::Del.to_u8());
    append_uvarint(&mut out, key.len() as u64);
    out.extend_from_slice(key);
    out
}

/// Encode a point read command.
pub fn encode_get(key: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(1 + key.len() + 5);
    out.push(OpKind::Get.to_u8());
    append_uvarint(&mut out, key.len() as u64);
    out.extend_from_slice(key);
    out
}

/// Decode one LEB128 unsigned varint: `Truncated` at buffer end, `Overflow` on
/// an 11th byte or a 10th byte carrying bits past u64.
pub(crate) fn decode_uvarint64(buf: &[u8]) -> Result<(u64, usize)> {
    let mut x: u64 = 0;
    let mut s: u32 = 0;
    for (i, &b) in buf.iter().enumerate() {
        if i >= 10 {
            return Err(Error::Overflow);
        }
        if b < 0x80 {
            if i == 9 && b > 1 {
                return Err(Error::Overflow);
            }
            x |= (b as u64) << s;
            return Ok((x, i + 1));
        }
        if i == 9 {
            return Err(Error::Overflow);
        }
        x |= ((b & 0x7f) as u64) << s;
        s += 7;
    }
    Err(Error::Truncated)
}

pub(crate) fn checked_slice_uint(data: &[u8], pos: usize, length: u64) -> Result<&[u8]> {
    if pos > data.len() {
        return Err(Error::Corruption);
    }
    let len = usize::try_from(length).map_err(|_| Error::Corruption)?;
    if len > data.len() - pos {
        return Err(Error::Corruption);
    }
    let end = pos.checked_add(len).ok_or(Error::Corruption)?;
    Ok(&data[pos..end])
}

#[derive(Debug, Clone, Copy)]
struct DecodedOp<'a> {
    kind: OpKind,
    key: &'a [u8],
    value: &'a [u8],
}

fn decode_op(cmd: &[u8]) -> Result<DecodedOp<'_>> {
    let Some(&first) = cmd.first() else {
        return Err(Error::Corruption);
    };
    let kind = OpKind::from_u8(first)?;
    let mut pos = 1usize;
    let (klen, consumed) = decode_uvarint64(cmd.get(pos..).unwrap_or(&[]))?;
    pos = pos.checked_add(consumed).ok_or(Error::Corruption)?;
    let key = checked_slice_uint(cmd, pos, klen)?;
    pos = pos.checked_add(key.len()).ok_or(Error::Corruption)?;
    let mut value: &[u8] = &[];
    if kind == OpKind::Set {
        let (vlen, consumed) = decode_uvarint64(cmd.get(pos..).unwrap_or(&[]))?;
        pos = pos.checked_add(consumed).ok_or(Error::Corruption)?;
        value = checked_slice_uint(cmd, pos, vlen)?;
        pos = pos.checked_add(value.len()).ok_or(Error::Corruption)?;
        if pos != cmd.len() {
            return Err(Error::Corruption);
        }
    } else if pos != cmd.len() {
        return Err(Error::Corruption);
    }
    Ok(DecodedOp { kind, key, value })
}

/// Persisted applied-index key under the Raft prefix.
pub fn applied_key() -> Vec<u8> {
    meta_key("applied")
}

/// State-machine boundary. Implementations must be deterministic; on `apply`
/// error the entry still counts as applied (toydb semantics) and the client
/// gets an abort reply.
pub trait StateMachine: Send + Sync {
    /// Highest applied log index.
    fn get_applied_index(&self) -> Index;
    /// Apply one committed log entry and return the client result.
    fn apply(&self, entry: &Entry) -> Result<Vec<u8>>;
    /// Execute a read-only command against the applied state.
    fn read(&self, command: &[u8]) -> Result<Vec<u8>>;
    /// Return an opaque image of the applied state.
    fn take_snapshot(&self) -> Result<Vec<u8>>;
    /// Replace the applied state from an image.
    fn install_snapshot(&self, data: &[u8]) -> Result<()>;
}

/// Applies replicated KV ops to a borrowed key-value store. The applied index
/// is persisted under the Raft prefix atomically with each apply batch, so
/// replays after a crash are idempotent and safe.
pub struct FurnaceStateMachine {
    store: Arc<dyn KvStore>,
    applied_index: AtomicU64,
}

/// Alias for [`FurnaceStateMachine`].
pub type Store = FurnaceStateMachine;

impl FurnaceStateMachine {
    /// Open a state machine against an existing store, recovering the
    /// persisted applied index.
    pub fn new(store: Arc<dyn KvStore>) -> Result<Self> {
        let applied = match store_get(store.as_ref(), &applied_key())? {
            None => 0,
            Some(v) => {
                if v.len() != 8 {
                    return Err(Error::Corruption);
                }
                let mut arr = [0u8; 8];
                arr.copy_from_slice(&v);
                u64::from_le_bytes(arr)
            }
        };
        Ok(FurnaceStateMachine {
            store,
            applied_index: AtomicU64::new(applied),
        })
    }

    /// Alias for [`FurnaceStateMachine::new`].
    pub fn open(store: Arc<dyn KvStore>) -> Result<Self> {
        Self::new(store)
    }

    /// Access the underlying KV store handle.
    pub fn store(&self) -> &Arc<dyn KvStore> {
        &self.store
    }

    /// Release the state machine handle (no-op; resources are RAII).
    pub fn close(&self) {}

    /// Highest applied log index.
    pub fn get_applied_index(&self) -> Index {
        self.applied_index.load(Ordering::SeqCst)
    }

    /// Apply one committed entry (noop or set/del op), persisting the applied
    /// index atomically with the write.
    pub fn apply(&self, entry: &Entry) -> Result<Vec<u8>> {
        entry.validate()?;
        let Some(cmd) = &entry.command else {
            // Noop (leader-election marker or conf entry filtered by Node):
            // just advance the applied index.
            self.set_applied(entry.index)?;
            return Ok(Vec::new());
        };
        let op = decode_op(cmd)?;
        // Raft's own reserved keys are never valid user data: a replicated
        // write targeting them would corrupt hard state, log or snapshots.
        if op.key.starts_with(PREFIX) {
            return Err(Error::Corruption);
        }
        let ak = applied_key();
        let ab = entry.index.to_le_bytes();
        let writes = match op.kind {
            OpKind::Set => vec![
                Write {
                    key: op.key.to_vec(),
                    value: Some(op.value.to_vec()),
                },
                Write {
                    key: ak,
                    value: Some(ab.to_vec()),
                },
            ],
            OpKind::Del => vec![
                Write {
                    key: op.key.to_vec(),
                    value: None,
                },
                Write {
                    key: ak,
                    value: Some(ab.to_vec()),
                },
            ],
            // Reads must never replicate.
            OpKind::Get => return Err(Error::Corruption),
        };
        self.store.apply(&writes)?;
        self.applied_index.store(entry.index, Ordering::SeqCst);
        Ok(ab.to_vec())
    }

    fn set_applied(&self, index: Index) -> Result<()> {
        let ak = applied_key();
        self.store.apply(&[Write {
            key: ak,
            value: Some(index.to_le_bytes().to_vec()),
        }])?;
        self.applied_index.store(index, Ordering::SeqCst);
        Ok(())
    }

    /// Execute a point-get read command against the applied state. Reserved
    /// raft keys are invisible to client reads (absent result).
    pub fn read(&self, command: &[u8]) -> Result<Vec<u8>> {
        let op = decode_op(command)?;
        if op.kind != OpKind::Get {
            return Err(Error::Corruption);
        }
        if op.key.starts_with(PREFIX) {
            return Ok(vec![0]);
        }
        let Some(v) = store_get(self.store.as_ref(), op.key)? else {
            return Ok(vec![0]);
        };
        let mut out = Vec::with_capacity(1 + 10 + v.len());
        out.push(1);
        append_uvarint(&mut out, v.len() as u64);
        out.extend_from_slice(&v);
        Ok(out)
    }

    /// Take an opaque snapshot image: `applied u64LE + count u32LE +
    /// klen/key/vlen/value records`. Only non-raft-prefixed user keys are
    /// included.
    pub fn take_snapshot(&self) -> Result<Vec<u8>> {
        let kvs = self.store.scan(&[])?;
        let user_count: u64 = kvs.iter().filter(|kv| !kv.key.starts_with(PREFIX)).count() as u64;
        let n = u32::try_from(user_count).map_err(|_| Error::Overflow)?;
        let applied = self.applied_index.load(Ordering::SeqCst);
        let mut out = Vec::with_capacity(12 + kvs.len().saturating_mul(8));
        out.extend_from_slice(&applied.to_le_bytes());
        out.extend_from_slice(&n.to_le_bytes());
        for kv in kvs {
            if kv.key.starts_with(PREFIX) {
                continue;
            }
            append_uvarint(&mut out, kv.key.len() as u64);
            out.extend_from_slice(&kv.key);
            append_uvarint(&mut out, kv.value.len() as u64);
            out.extend_from_slice(&kv.value);
        }
        Ok(out)
    }

    /// Replace the state from an image. The image is validated completely
    /// before storage is touched; then all current user keys are deleted and
    /// the image is installed atomically with the applied index. Images
    /// containing raft control keys are rejected before mutation.
    pub fn install_snapshot(&self, data: &[u8]) -> Result<()> {
        if data.len() < 12 {
            return Err(Error::Corruption);
        }
        let mut app_arr = [0u8; 8];
        app_arr.copy_from_slice(&data[0..8]);
        let applied = u64::from_le_bytes(app_arr);
        let mut n_arr = [0u8; 4];
        n_arr.copy_from_slice(&data[8..12]);
        let n = u32::from_le_bytes(n_arr);
        // Validate the image BEFORE touching storage.
        let mut pos = 12usize;
        let mut records: Vec<(Vec<u8>, Vec<u8>)> = Vec::new();
        for _ in 0..n {
            let (kl, consumed) = decode_uvarint64(data.get(pos..).unwrap_or(&[]))?;
            pos = pos.checked_add(consumed).ok_or(Error::Corruption)?;
            let k = checked_slice_uint(data, pos, kl)?;
            // A snapshot image must never inject raft's own control keys
            // (hard state, log, commit, voters, snapshots).
            if k.starts_with(PREFIX) {
                return Err(Error::Corruption);
            }
            pos = pos.checked_add(k.len()).ok_or(Error::Corruption)?;
            let (vl, consumed) = decode_uvarint64(data.get(pos..).unwrap_or(&[]))?;
            pos = pos.checked_add(consumed).ok_or(Error::Corruption)?;
            let v = checked_slice_uint(data, pos, vl)?;
            pos = pos.checked_add(v.len()).ok_or(Error::Corruption)?;
            records.push((k.to_vec(), v.to_vec()));
        }
        if pos != data.len() {
            return Err(Error::Corruption);
        }
        // Delete all current user keys first, then install the image,
        // atomically with the applied index.
        let cur = self.store.scan(&[])?;
        let mut writes =
            Vec::with_capacity(cur.len().saturating_add(records.len()).saturating_add(1));
        for kv in cur {
            if !kv.key.starts_with(PREFIX) {
                writes.push(Write {
                    key: kv.key,
                    value: None,
                });
            }
        }
        for (k, v) in records {
            writes.push(Write {
                key: k,
                value: Some(v),
            });
        }
        writes.push(Write {
            key: applied_key(),
            value: Some(applied.to_le_bytes().to_vec()),
        });
        self.store.apply(&writes)?;
        self.applied_index.store(applied, Ordering::SeqCst);
        Ok(())
    }
}

impl StateMachine for FurnaceStateMachine {
    fn get_applied_index(&self) -> Index {
        FurnaceStateMachine::get_applied_index(self)
    }

    fn apply(&self, entry: &Entry) -> Result<Vec<u8>> {
        FurnaceStateMachine::apply(self, entry)
    }

    fn read(&self, command: &[u8]) -> Result<Vec<u8>> {
        FurnaceStateMachine::read(self, command)
    }

    fn take_snapshot(&self) -> Result<Vec<u8>> {
        FurnaceStateMachine::take_snapshot(self)
    }

    fn install_snapshot(&self, data: &[u8]) -> Result<()> {
        FurnaceStateMachine::install_snapshot(self, data)
    }
}

/// Open a state machine against an existing store.
pub fn open_furnace_state_machine(store: Arc<dyn KvStore>) -> Result<FurnaceStateMachine> {
    FurnaceStateMachine::new(store)
}

/// Alias for [`open_furnace_state_machine`].
pub fn open_store(store: Arc<dyn KvStore>) -> Result<Store> {
    FurnaceStateMachine::new(store)
}

#[cfg(test)]
mod tests {
    use super::*;
    use furnacedb_kv::MemStore;

    fn new_store_arc() -> Arc<dyn KvStore> {
        Arc::new(MemStore::new())
    }

    #[test]
    fn store_apply_read_roundtrip_and_reopen() {
        let store = new_store_arc();
        let fsm = FurnaceStateMachine::new(store.clone()).unwrap();
        assert_eq!(fsm.get_applied_index(), 0);
        let op = encode_set(b"k", b"v");
        assert_eq!(
            op,
            [vec![1, 1], b"k".to_vec(), vec![1], b"v".to_vec()].concat()
        );
        let res = fsm
            .apply(&Entry {
                index: 1,
                term: 1,
                command: Some(op),
                conf: None,
            })
            .unwrap();
        assert_eq!(res.len(), 8);
        assert_eq!(u64::from_le_bytes(res.as_slice().try_into().unwrap()), 1);
        assert_eq!(fsm.get_applied_index(), 1);
        let got = fsm.read(&encode_get(b"k")).unwrap();
        assert_eq!(got, vec![1, 1, b'v']);
        // Noop advances without touching data.
        fsm.apply(&Entry {
            index: 2,
            term: 1,
            command: None,
            conf: None,
        })
        .unwrap();
        assert_eq!(fsm.get_applied_index(), 2);
        // Delete removes the key and advances the index.
        let del = encode_del(b"k");
        fsm.apply(&Entry {
            index: 3,
            term: 1,
            command: Some(del),
            conf: None,
        })
        .unwrap();
        assert_eq!(fsm.read(&encode_get(b"k")).unwrap(), vec![0]);
        // Reopen recovers persisted applied index.
        let fsm2 = FurnaceStateMachine::new(store).unwrap();
        assert_eq!(fsm2.get_applied_index(), 3);

        // Raw read result carries length prefix.
        let res = fsm2.read(&encode_get(b"missing")).unwrap();
        assert_eq!(res, vec![0]);
        fsm2.apply(&Entry {
            index: 4,
            term: 1,
            command: Some(encode_set(b"x", b"disk")),
            conf: None,
        })
        .unwrap();
        let got = fsm2.read(&encode_get(b"x")).unwrap();
        assert_eq!(got[0], 1);
        assert_eq!(&got[1..], b"\x04disk");
    }

    #[test]
    fn store_snapshot_install_roundtrip() {
        let store = new_store_arc();
        let fsm = FurnaceStateMachine::new(store).unwrap();
        for (i, (k, v)) in [(b"a", b"1"), (b"b", b"2")].into_iter().enumerate() {
            fsm.apply(&Entry {
                index: (i + 1) as Index,
                term: 1,
                command: Some(encode_set(k, v)),
                conf: None,
            })
            .unwrap();
        }
        let snap = fsm.take_snapshot().unwrap();
        fsm.apply(&Entry {
            index: 3,
            term: 1,
            command: Some(encode_set(b"c", b"3")),
            conf: None,
        })
        .unwrap();
        fsm.install_snapshot(&snap).unwrap();
        assert_eq!(fsm.get_applied_index(), 2);
        assert_eq!(fsm.read(&encode_get(b"c")).unwrap(), vec![0]);
        assert_eq!(fsm.read(&encode_get(b"a")).unwrap(), vec![1, 1, b'1']);
        // A fresh state machine sees restored values and applied index.
        let store2 = new_store_arc();
        let fsm2 = FurnaceStateMachine::new(store2).unwrap();
        fsm2.install_snapshot(&snap).unwrap();
        assert_eq!(fsm2.read(&encode_get(b"b")).unwrap(), vec![1, 1, b'2']);
    }

    #[test]
    fn store_rejects_reserved_prefix_writes_and_hides_reads() {
        let store = new_store_arc();
        let fsm = FurnaceStateMachine::new(store.clone()).unwrap();
        let mut bad_key = PREFIX.to_vec();
        bad_key.extend_from_slice(b"hs");
        let evil = encode_set(&bad_key, b"evil");
        assert_eq!(
            fsm.apply(&Entry {
                index: 1,
                term: 1,
                command: Some(evil),
                conf: None,
            }),
            Err(Error::Corruption)
        );
        assert_eq!(fsm.get_applied_index(), 0);
        let hs = crate::persist::load_hard_state(store.as_ref()).unwrap();
        assert_eq!(hs.term, 0);
        assert_eq!(hs.voted_for, None);
        let got = fsm.read(&encode_get(&bad_key)).unwrap();
        assert_eq!(got, vec![0]);
    }

    #[test]
    fn store_rejects_corrupt_snapshot_images_without_mutating_data() {
        let store = new_store_arc();
        let fsm = FurnaceStateMachine::new(store).unwrap();
        fsm.apply(&Entry {
            index: 1,
            term: 1,
            command: Some(encode_set(b"a", b"1")),
            conf: None,
        })
        .unwrap();
        // Truncated image (header claims 1 record, body empty) -> Truncated.
        let mut bad = vec![0u8; 12];
        bad[0..8].copy_from_slice(&1u64.to_le_bytes());
        bad[8..12].copy_from_slice(&1u32.to_le_bytes());
        assert_eq!(fsm.install_snapshot(&bad), Err(Error::Truncated));
        // A hostile huge record count fails immediately without allocating.
        let mut huge = vec![0u8; 12];
        huge[8..12].copy_from_slice(&u32::MAX.to_le_bytes());
        assert_eq!(fsm.install_snapshot(&huge), Err(Error::Truncated));
        // Trailing garbage -> Corruption.
        let snap = fsm.take_snapshot().unwrap();
        let mut evil = snap.clone();
        evil.push(0xFF);
        assert_eq!(fsm.install_snapshot(&evil), Err(Error::Corruption));
        // Missing record bytes -> Corruption.
        let mut short = snap.clone();
        short.pop();
        assert!(fsm.install_snapshot(&short).is_err());
        // Good data still there in all cases.
        assert_eq!(fsm.read(&encode_get(b"a")).unwrap(), vec![1, 1, b'1']);
        assert_eq!(fsm.get_applied_index(), 1);
    }

    #[test]
    fn store_install_snapshot_rejects_reserved_keys_before_mutation() {
        let store = new_store_arc();
        let fsm = FurnaceStateMachine::new(store.clone()).unwrap();
        fsm.apply(&Entry {
            index: 1,
            term: 1,
            command: Some(encode_set(b"a", b"1")),
            conf: None,
        })
        .unwrap();
        let mut img = Vec::new();
        let mut hdr = [0u8; 12];
        hdr[0..8].copy_from_slice(&5u64.to_le_bytes());
        hdr[8..12].copy_from_slice(&1u32.to_le_bytes());
        img.extend_from_slice(&hdr);
        let bad_key = [PREFIX, b"hs"].concat();
        let bad_val = b"EVIL";
        append_uvarint(&mut img, bad_key.len() as u64);
        img.extend_from_slice(&bad_key);
        append_uvarint(&mut img, bad_val.len() as u64);
        img.extend_from_slice(bad_val);
        assert_eq!(fsm.install_snapshot(&img), Err(Error::Corruption));
        assert_eq!(fsm.get_applied_index(), 1);
        assert_eq!(fsm.read(&encode_get(b"a")).unwrap(), vec![1, 1, b'1']);
        assert!(store.get(&[PREFIX, b"hs"].concat()).unwrap().is_none());
    }

    #[test]
    fn store_rejects_hostile_op_bytes() {
        let store = new_store_arc();
        let fsm = FurnaceStateMachine::new(store).unwrap();
        let apply_fail = |desc: &str, cmd: Vec<u8>| {
            let res = fsm.apply(&Entry {
                index: 1,
                term: 1,
                command: Some(cmd),
                conf: None,
            });
            assert!(res.is_err(), "{desc}: hostile command executed: {res:?}");
            assert_eq!(fsm.get_applied_index(), 0, "{desc}: applied index advanced");
        };
        for kind in 0..=255u8 {
            apply_fail("single byte", vec![kind]);
        }
        let good = encode_set(b"hk", b"hv");
        for cut in 0..good.len() {
            apply_fail("strict prefix", good[..cut].to_vec());
        }
        let mut trailing = good.clone();
        trailing.push(0xAA);
        apply_fail("trailing junk", trailing);
        let evil = vec![
            1, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0x7F,
        ];
        apply_fail("uvarint overflow", evil);
        // uvarint 10th byte > 1 is overflow, not wrap.
        let overflow = vec![
            1, 1, b'k', 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x02,
        ];
        apply_fail("ten-byte overflow", overflow);
        assert!(fsm.read(&encode_get(b"hk")).unwrap() == vec![0]);
        // Reading with a replicated write/delete command is rejected.
        assert_eq!(fsm.read(&encode_set(b"hk", b"x")), Err(Error::Corruption));
        assert_eq!(fsm.read(&encode_del(b"hk")), Err(Error::Corruption));
        // Applying a read command is rejected and does not advance.
        assert_eq!(
            fsm.apply(&Entry {
                index: 1,
                term: 1,
                command: Some(encode_get(b"hk")),
                conf: None,
            }),
            Err(Error::Corruption)
        );
        assert_eq!(fsm.get_applied_index(), 0);
    }

    #[test]
    fn store_open_rejects_corrupt_applied_key() {
        let store = new_store_arc();
        store
            .apply(&[Write {
                key: applied_key(),
                value: Some(vec![1, 2, 3]),
            }])
            .unwrap();
        assert_eq!(
            FurnaceStateMachine::new(store).err(),
            Some(Error::Corruption)
        );
    }
}
