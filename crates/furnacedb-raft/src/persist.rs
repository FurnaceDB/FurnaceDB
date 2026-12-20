//! Durable Raft persistence (hard state, log rows, commit point, voters,
//! snapshots) with wire-compatible record bytes.
//!
//! 对应 Zig: src/raft/raft_persist.zig
//! 对应 Go: raft/raft_persist.go

use furnacedb_kv as kv;
use kv::{KvStore, Write};

use crate::types::{ConfChange, Entry, Error, Index, NodeId, Result, Term, Voter, MAX_CONF_ADDR};

/// Reserved key prefix isolating Raft internals from user data.
///
/// Layout under it:
/// - `"hs"`: term u64LE + voted flag u8 + voted_for u64LE
/// - `"commit"`: index u64LE + term u64LE
/// - `"log/<20-digit index>"`: term u64LE + command bytes (empty = noop), or
///   term u64LE + `0xFF` + conf payload
/// - `"snap"`: last_index u64LE + last_term u64LE + len u64LE + data
///   [+ voter section: count + {id, addr} + voters_index]
/// - `"voters"`: voters_index u64LE + voter section (current set)
pub const PREFIX: &[u8] = b"\x00__raft__/";

/// First payload byte marking a membership-change log row.
pub const CONF_MAGIC: u8 = 0xFF;

/// Snapshot metadata plus opaque state bytes and membership as of
/// `last_index`.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Snapshot {
    /// Snapshot's last included log index.
    pub last_index: Index,
    /// Term of `last_index`.
    pub last_term: Term,
    /// Opaque state machine image.
    pub data: Vec<u8>,
    /// Sorted voter list that produced the image.
    pub voters: Vec<Voter>,
    /// Log index that produced `voters` (0 = initial).
    pub voters_index: Index,
}

/// Durable hard state: current term plus this term's vote.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct HardState {
    /// Persisted current term.
    pub term: Term,
    /// Node voted for in `term`, or `None` if none.
    pub voted_for: Option<NodeId>,
}

/// Persisted commit point.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct CommitState {
    /// Persisted commit index.
    pub index: Index,
    /// Persisted commit term.
    pub term: Term,
}

/// Current voter set plus the log index that produced it.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct VotersState {
    /// Log index that produced `voters`.
    pub voters_index: Index,
    /// Current voter set (includes self when voter).
    pub voters: Vec<Voter>,
}

/// Read `key`, mapping both `None` and `kv::Error::NotFound` to absent.
pub(crate) fn store_get(store: &dyn KvStore, key: &[u8]) -> Result<Option<Vec<u8>>> {
    match store.get(key) {
        Ok(v) => Ok(v),
        Err(kv::Error::NotFound) => Ok(None),
        Err(e) => Err(Error::from(e)),
    }
}

/// Write one key/value pair as one atomic write batch.
pub(crate) fn store_put(store: &dyn KvStore, key: &[u8], value: &[u8]) -> Result<()> {
    store
        .apply(&[Write {
            key: key.to_vec(),
            value: Some(value.to_vec()),
        }])
        .map_err(Error::from)
}

fn append_uvarint32(dst: &mut Vec<u8>, mut v: u64) {
    while v >= 0x80 {
        dst.push((v & 0x7f) as u8 | 0x80);
        v >>= 7;
    }
    dst.push(v as u8);
}

fn decode_uvarint_at(buf: &[u8], pos: &mut usize) -> Result<u64> {
    let mut out: u64 = 0;
    let mut shift: u32 = 0;
    loop {
        if *pos >= buf.len() {
            return Err(Error::Corruption);
        }
        let b = buf[*pos];
        *pos += 1;
        out |= ((b & 0x7f) as u64) << shift;
        if b < 0x80 {
            return Ok(out);
        }
        if shift == 28 {
            return Err(Error::Corruption);
        }
        shift += 7;
    }
}

fn checked_slice_at<'a>(buf: &'a [u8], pos: &mut usize, n: usize) -> Result<&'a [u8]> {
    if *pos > buf.len() {
        return Err(Error::Corruption);
    }
    let end = pos.checked_add(n).ok_or(Error::Corruption)?;
    if end > buf.len() {
        return Err(Error::Corruption);
    }
    let s = &buf[*pos..end];
    *pos = end;
    Ok(s)
}

fn read_u64_le(buf: &[u8], off: usize) -> Result<u64> {
    let end = off.checked_add(8).ok_or(Error::Corruption)?;
    let slice = buf.get(off..end).ok_or(Error::Corruption)?;
    let mut arr = [0u8; 8];
    arr.copy_from_slice(slice);
    Ok(u64::from_le_bytes(arr))
}

/// Build `PREFIX + name`.
pub fn meta_key(name: &str) -> Vec<u8> {
    let mut out = Vec::with_capacity(PREFIX.len() + name.len());
    out.extend_from_slice(PREFIX);
    out.extend_from_slice(name.as_bytes());
    out
}

/// Build `PREFIX + "log/" + zero-padded 20-digit index`.
pub fn log_key(index: Index) -> Vec<u8> {
    let mut out = Vec::with_capacity(PREFIX.len() + 4 + 20);
    out.extend_from_slice(PREFIX);
    out.extend_from_slice(format!("log/{index:020}").as_bytes());
    out
}

/// Parse a persisted log key, returning `None` when it is not a valid
/// `log/<20-digit>` key under [`PREFIX`].
pub fn parse_log_index(key: &[u8]) -> Option<Index> {
    let head_len = PREFIX.len() + 4;
    if key.len() != head_len + 20 {
        return None;
    }
    if !key.starts_with(PREFIX) || &key[PREFIX.len()..head_len] != b"log/" {
        return None;
    }
    let digits = &key[head_len..];
    let mut v: u64 = 0;
    for &d in digits {
        if !d.is_ascii_digit() {
            return None;
        }
        v = v.checked_mul(10)?.checked_add((d - b'0') as u64)?;
    }
    Some(v)
}

/// Persist term + vote.
pub fn save_hard_state(store: &dyn KvStore, term: Term, voted_for: Option<NodeId>) -> Result<()> {
    let k = meta_key("hs");
    let mut v = [0u8; 17];
    v[0..8].copy_from_slice(&term.to_le_bytes());
    match voted_for {
        Some(id) => {
            v[8] = 1;
            v[9..17].copy_from_slice(&id.to_le_bytes());
        }
        None => {
            v[8] = 0;
            v[9..17].copy_from_slice(&0u64.to_le_bytes());
        }
    }
    store_put(store, &k, &v)
}

/// Load hard state; absent keys read as a fresh `{0, None}`.
pub fn load_hard_state(store: &dyn KvStore) -> Result<HardState> {
    let k = meta_key("hs");
    let Some(v) = store_get(store, &k)? else {
        return Ok(HardState::default());
    };
    if v.len() != 17 {
        return Err(Error::Corruption);
    }
    let term = read_u64_le(&v, 0)?;
    let voted_for = if v[8] == 1 {
        Some(read_u64_le(&v, 9)?)
    } else {
        None
    };
    Ok(HardState { term, voted_for })
}

/// Encode one log value: `term ++ payload` where payload is empty (noop),
/// raw command bytes, or `CONF_MAGIC ++ conf payload`.
pub fn encode_log_value(entry: &Entry) -> Result<Vec<u8>> {
    if entry.command.is_some() && entry.conf.is_some() {
        return Err(Error::Corruption);
    }
    let mut out = Vec::with_capacity(8 + entry.command.as_ref().map_or(0, Vec::len) + 16);
    out.extend_from_slice(&entry.term.to_le_bytes());
    if let Some(conf) = &entry.conf {
        out.push(CONF_MAGIC);
        let payload = conf.encode()?;
        out.extend_from_slice(&payload);
    } else if let Some(cmd) = &entry.command {
        out.extend_from_slice(cmd);
    }
    Ok(out)
}

/// Decode one log value into an owned entry (index supplied by the key).
pub fn decode_log_value(index: Index, raw: &[u8]) -> Result<Entry> {
    if raw.len() < 8 {
        return Err(Error::Corruption);
    }
    let term = read_u64_le(raw, 0)?;
    if raw.len() == 8 {
        return Ok(Entry {
            index,
            term,
            command: None,
            conf: None,
        });
    }
    if raw[8] == CONF_MAGIC {
        let conf = ConfChange::decode(&raw[9..])?;
        return Ok(Entry {
            index,
            term,
            command: None,
            conf: Some(conf),
        });
    }
    Ok(Entry {
        index,
        term,
        command: Some(raw[8..].to_vec()),
        conf: None,
    })
}

/// Persist one log entry.
pub fn write_log_entry(store: &dyn KvStore, entry: &Entry) -> Result<()> {
    let k = log_key(entry.index);
    let buf = encode_log_value(entry)?;
    store_put(store, &k, &buf)
}

/// Atomically persist a contiguous entry range.
pub fn write_log_entries(store: &dyn KvStore, entries: &[Entry]) -> Result<()> {
    if entries.is_empty() {
        return Ok(());
    }
    let mut writes = Vec::with_capacity(entries.len());
    for e in entries {
        let k = log_key(e.index);
        let buf = encode_log_value(e)?;
        writes.push(Write {
            key: k,
            value: Some(buf),
        });
    }
    store.apply(&writes).map_err(Error::from)
}

/// Delete persisted log entries in `[from_incl, to_incl]`. A no-op when
/// empty; unparseable keys under the log prefix fail closed with
/// `Error::Corruption`.
pub fn delete_log_range(store: &dyn KvStore, from_incl: Index, to_incl: Index) -> Result<()> {
    if to_incl < from_incl {
        return Ok(());
    }
    let log_prefix = meta_key("log/");
    let kvs = store.scan(&log_prefix).map_err(Error::from)?;
    let mut writes = Vec::new();
    for kv in kvs {
        let idx = parse_log_index(&kv.key).ok_or(Error::Corruption)?;
        if idx >= from_incl && idx <= to_incl {
            writes.push(Write {
                key: kv.key,
                value: None,
            });
        }
    }
    if writes.is_empty() {
        return Ok(());
    }
    store.apply(&writes).map_err(Error::from)
}

/// Load persisted entries with index `>= from`, in ascending order.
pub fn load_log_entries(store: &dyn KvStore, from: Index) -> Result<Vec<Entry>> {
    let log_prefix = meta_key("log/");
    let kvs = store.scan(&log_prefix).map_err(Error::from)?;
    let mut out = Vec::with_capacity(kvs.len());
    for kv in kvs {
        let idx = parse_log_index(&kv.key).ok_or(Error::Corruption)?;
        if idx < from {
            continue;
        }
        let e = decode_log_value(idx, &kv.value)?;
        out.push(e);
    }
    Ok(out)
}

/// Return the highest persisted log index (0 when empty).
pub fn load_last_index(store: &dyn KvStore) -> Result<Index> {
    let log_prefix = meta_key("log/");
    let kvs = store.scan(&log_prefix).map_err(Error::from)?;
    let Some(last) = kvs.last() else {
        return Ok(0);
    };
    parse_log_index(&last.key).ok_or(Error::Corruption)
}

/// Persist commit index + term.
pub fn save_commit(store: &dyn KvStore, index: Index, term: Term) -> Result<()> {
    let k = meta_key("commit");
    let mut v = [0u8; 16];
    v[0..8].copy_from_slice(&index.to_le_bytes());
    v[8..16].copy_from_slice(&term.to_le_bytes());
    store_put(store, &k, &v)
}

/// Load the commit point; absent reads as zero.
pub fn load_commit(store: &dyn KvStore) -> Result<CommitState> {
    let k = meta_key("commit");
    let Some(v) = store_get(store, &k)? else {
        return Ok(CommitState::default());
    };
    if v.len() != 16 {
        return Err(Error::Corruption);
    }
    Ok(CommitState {
        index: read_u64_le(&v, 0)?,
        term: read_u64_le(&v, 8)?,
    })
}

/// Encode an owned voter list: count uvarint ++ per voter
/// `{id u64 LE, addrlen uvarint, addr}`.
pub fn encode_voters(voters: &[Voter]) -> Result<Vec<u8>> {
    let mut out = Vec::with_capacity(1 + voters.len().saturating_mul(10));
    append_uvarint32(&mut out, voters.len() as u64);
    for v in voters {
        if v.id == 0 {
            return Err(Error::Corruption);
        }
        if v.addr.len() > MAX_CONF_ADDR {
            return Err(Error::Corruption);
        }
        out.extend_from_slice(&v.id.to_le_bytes());
        append_uvarint32(&mut out, v.addr.len() as u64);
        out.extend_from_slice(&v.addr);
    }
    Ok(out)
}

/// Decode a voter list from `buf` at `*pos` with full validation.
/// `max_voters` bounds allocation.
pub fn decode_voters(buf: &[u8], pos: &mut usize, max_voters: usize) -> Result<Vec<Voter>> {
    if *pos > buf.len() {
        return Err(Error::Corruption);
    }
    let n = decode_uvarint_at(buf, pos)?;
    if n > max_voters as u64 {
        return Err(Error::Corruption);
    }
    let n = usize::try_from(n).map_err(|_| Error::Corruption)?;
    let mut out = Vec::with_capacity(n);
    for _ in 0..n {
        if buf.len() - *pos < 8 {
            return Err(Error::Corruption);
        }
        let id = read_u64_le(buf, *pos)?;
        *pos += 8;
        if id == 0 {
            return Err(Error::Corruption);
        }
        let al = decode_uvarint_at(buf, pos)?;
        if al > MAX_CONF_ADDR as u64 {
            return Err(Error::Corruption);
        }
        let al = usize::try_from(al).map_err(|_| Error::Corruption)?;
        let ab = checked_slice_at(buf, pos, al)?;
        out.push(Voter {
            id,
            addr: ab.to_vec(),
        });
    }
    Ok(out)
}

/// Persist the voter set and the index that produced it.
pub fn save_voters(store: &dyn KvStore, voters_index: Index, voters: &[Voter]) -> Result<()> {
    let k = meta_key("voters");
    let enc = encode_voters(voters)?;
    let mut buf = Vec::with_capacity(8 + enc.len());
    buf.extend_from_slice(&voters_index.to_le_bytes());
    buf.extend_from_slice(&enc);
    store_put(store, &k, &buf)
}

/// Load the persisted voter set, or `None` when never persisted.
pub fn load_voters(store: &dyn KvStore) -> Result<Option<VotersState>> {
    let k = meta_key("voters");
    let Some(v) = store_get(store, &k)? else {
        return Ok(None);
    };
    if v.len() < 8 {
        return Err(Error::Corruption);
    }
    let voters_index = read_u64_le(&v, 0)?;
    let mut pos = 8usize;
    let voters = decode_voters(&v, &mut pos, 4096)?;
    if pos != v.len() {
        return Err(Error::Corruption);
    }
    Ok(Some(VotersState {
        voters_index,
        voters,
    }))
}

/// Persist a snapshot (overwrites any previous one). The voter section rides
/// last; legacy images without it decode with empty voters.
pub fn save_snapshot(store: &dyn KvStore, snap: &Snapshot) -> Result<()> {
    let k = meta_key("snap");
    let data_len = u64::try_from(snap.data.len()).map_err(|_| Error::Overflow)?;
    let venc = encode_voters(&snap.voters)?;
    let mut buf = Vec::with_capacity(24 + snap.data.len() + venc.len() + 8);
    buf.extend_from_slice(&snap.last_index.to_le_bytes());
    buf.extend_from_slice(&snap.last_term.to_le_bytes());
    buf.extend_from_slice(&data_len.to_le_bytes());
    buf.extend_from_slice(&snap.data);
    buf.extend_from_slice(&venc);
    buf.extend_from_slice(&snap.voters_index.to_le_bytes());
    store_put(store, &k, &buf)
}

/// Load the snapshot, or `None` when none was taken.
pub fn load_snapshot(store: &dyn KvStore) -> Result<Option<Snapshot>> {
    let k = meta_key("snap");
    let Some(v) = store_get(store, &k)? else {
        return Ok(None);
    };
    if v.len() < 24 {
        return Err(Error::Corruption);
    }
    let last_index = read_u64_le(&v, 0)?;
    let last_term = read_u64_le(&v, 8)?;
    let data_len = read_u64_le(&v, 16)?;
    let available = (v.len() - 24) as u64;
    if data_len > available {
        return Err(Error::Corruption);
    }
    let data_len = usize::try_from(data_len).map_err(|_| Error::Corruption)?;
    let mut pos = 24usize.checked_add(data_len).ok_or(Error::Corruption)?;
    let data = v[24..pos].to_vec();
    let mut voters = Vec::new();
    let mut voters_index: Index = 0;
    if pos < v.len() {
        voters = decode_voters(&v, &mut pos, 4096)?;
        if v.len() - pos < 8 {
            return Err(Error::Corruption);
        }
        voters_index = read_u64_le(&v, pos)?;
        pos += 8;
    }
    if pos != v.len() {
        return Err(Error::Corruption);
    }
    Ok(Some(Snapshot {
        last_index,
        last_term,
        data,
        voters,
        voters_index,
    }))
}

#[cfg(test)]
mod tests {
    use super::*;
    use furnacedb_kv::MemStore;

    fn new_store() -> MemStore {
        MemStore::new()
    }

    fn raw_put(store: &dyn KvStore, key: &[u8], value: &[u8]) {
        store
            .apply(&[Write {
                key: key.to_vec(),
                value: Some(value.to_vec()),
            }])
            .unwrap();
    }

    #[test]
    fn hard_state_roundtrip_and_bytes() {
        let store = new_store();
        let hs = load_hard_state(&store).unwrap();
        assert_eq!(hs, HardState::default());
        save_hard_state(&store, 7, Some(3)).unwrap();
        let raw = store.get(&meta_key("hs")).unwrap().unwrap();
        let mut want = vec![0u8; 17];
        want[0..8].copy_from_slice(&7u64.to_le_bytes());
        want[8] = 1;
        want[9..17].copy_from_slice(&3u64.to_le_bytes());
        assert_eq!(raw, want);
        let hs = load_hard_state(&store).unwrap();
        assert_eq!(hs.term, 7);
        assert_eq!(hs.voted_for, Some(3));
        save_hard_state(&store, 8, None).unwrap();
        let raw = store.get(&meta_key("hs")).unwrap().unwrap();
        assert_eq!(raw[8], 0);
        let hs = load_hard_state(&store).unwrap();
        assert_eq!(hs.term, 8);
        assert_eq!(hs.voted_for, None);
        // Hostile lengths fail closed.
        raw_put(&store, &meta_key("hs"), b"short");
        assert_eq!(load_hard_state(&store), Err(Error::Corruption));
    }

    #[test]
    fn log_entries_roundtrip_with_truncation() {
        let store = new_store();
        let e1 = Entry {
            index: 1,
            term: 1,
            command: Some(b"a".to_vec()),
            conf: None,
        };
        let e2 = Entry {
            index: 2,
            term: 1,
            command: None,
            conf: None,
        };
        let e3 = Entry {
            index: 3,
            term: 2,
            command: Some(b"b".to_vec()),
            conf: None,
        };
        write_log_entries(&store, &[e1.clone(), e2.clone(), e3.clone()]).unwrap();
        // Exact wire-compatible bytes for the first row.
        let raw = store.get(&log_key(1)).unwrap().unwrap();
        assert_eq!(raw, [1u64.to_le_bytes().to_vec(), b"a".to_vec()].concat());
        let raw2 = store.get(&log_key(2)).unwrap().unwrap();
        assert_eq!(raw2, 1u64.to_le_bytes().to_vec());
        let last = load_last_index(&store).unwrap();
        assert_eq!(last, 3);
        let loaded = load_log_entries(&store, 2).unwrap();
        assert_eq!(loaded, vec![e2.clone(), e3.clone()]);
        delete_log_range(&store, 3, 3).unwrap();
        assert_eq!(load_last_index(&store).unwrap(), 2);
        // Save/load commit.
        save_commit(&store, 2, 1).unwrap();
        let c = load_commit(&store).unwrap();
        assert_eq!(c, CommitState { index: 2, term: 1 });
        let raw = store.get(&meta_key("commit")).unwrap().unwrap();
        assert_eq!(
            raw,
            [2u64.to_le_bytes().to_vec(), 1u64.to_le_bytes().to_vec()].concat()
        );
        // Conf log row and snapshot.
        let conf = Entry {
            index: 3,
            term: 2,
            command: None,
            conf: Some(ConfChange {
                op: crate::types::ConfOp::Remove,
                node: 9,
                addr: Vec::new(),
            }),
        };
        write_log_entry(&store, &conf).unwrap();
        let loaded = load_log_entries(&store, 3).unwrap();
        assert_eq!(loaded, vec![conf.clone()]);
        let raw = store.get(&log_key(3)).unwrap().unwrap();
        assert_eq!(
            raw,
            [
                2u64.to_le_bytes().to_vec(),
                vec![CONF_MAGIC],
                conf.conf.as_ref().unwrap().encode().unwrap()
            ]
            .concat()
        );
        let snap = Snapshot {
            last_index: 2,
            last_term: 1,
            data: b"snapdata".to_vec(),
            voters: Vec::new(),
            voters_index: 0,
        };
        save_snapshot(&store, &snap).unwrap();
        let loaded_snap = load_snapshot(&store).unwrap().unwrap();
        assert_eq!(loaded_snap.data, b"snapdata");
        assert_eq!(loaded_snap.last_index, 2);
        assert_eq!(loaded_snap.last_term, 1);
    }

    #[test]
    fn voters_state_roundtrips_and_snapshots_carry_membership() {
        let store = new_store();
        assert!(load_voters(&store).unwrap().is_none());
        let voters = vec![
            Voter {
                id: 2,
                addr: b"10.0.0.2:9001".to_vec(),
            },
            Voter {
                id: 5,
                addr: Vec::new(),
            },
        ];
        save_voters(&store, 42, &voters).unwrap();
        let loaded = load_voters(&store).unwrap().unwrap();
        assert_eq!(loaded.voters_index, 42);
        assert_eq!(loaded.voters.len(), 2);
        assert_eq!(loaded.voters[0].id, 2);
        assert_eq!(loaded.voters[0].addr, b"10.0.0.2:9001");
        assert_eq!(loaded.voters[1].id, 5);
        assert!(loaded.voters[1].addr.is_empty());

        let snap = Snapshot {
            last_index: 9,
            last_term: 3,
            data: b"img".to_vec(),
            voters: voters.clone(),
            voters_index: 7,
        };
        save_snapshot(&store, &snap).unwrap();
        let back = load_snapshot(&store).unwrap().unwrap();
        assert_eq!(back.last_index, 9);
        assert_eq!(back.voters_index, 7);
        assert_eq!(back.voters.len(), 2);
        assert_eq!(back.voters[0].addr, b"10.0.0.2:9001");

        // Legacy image (no voter section) decodes as empty.
        let legacy_raw = [
            1u64.to_le_bytes().to_vec(),
            1u64.to_le_bytes().to_vec(),
            1u64.to_le_bytes().to_vec(),
            b"x".to_vec(),
        ]
        .concat();
        raw_put(&store, &meta_key("snap"), &legacy_raw);
        let legacy = load_snapshot(&store).unwrap().unwrap();
        assert!(legacy.voters.is_empty());
        assert_eq!(legacy.voters_index, 0);
        assert_eq!(legacy.data, b"x");
    }

    #[test]
    fn malformed_log_keys_fail_loudly() {
        let store = new_store();
        raw_put(&store, &meta_key("log/not-an-index"), b"junk");
        assert_eq!(load_log_entries(&store, 0), Err(Error::Corruption));
        assert_eq!(load_last_index(&store), Err(Error::Corruption));
        assert_eq!(delete_log_range(&store, 0, 99), Err(Error::Corruption));
        // Parse helper is strict on width, digits and prefix.
        assert_eq!(parse_log_index(&log_key(7)), Some(7));
        assert_eq!(parse_log_index(&meta_key("log/7")), None);
        assert_eq!(parse_log_index(&meta_key("log/0000000000000000000a")), None);
    }

    #[test]
    fn hostile_records_fail_closed() {
        let store = new_store();
        // Hard state wrong length, commit wrong length, snapshot short.
        raw_put(&store, &meta_key("hs"), &[0u8; 16]);
        assert_eq!(load_hard_state(&store), Err(Error::Corruption));
        raw_put(&store, &meta_key("commit"), &[0u8; 15]);
        assert_eq!(load_commit(&store), Err(Error::Corruption));
        raw_put(&store, &meta_key("snap"), &[0u8; 23]);
        assert_eq!(load_snapshot(&store), Err(Error::Corruption));
        // Snapshot claiming more data than present.
        let mut bad_snap = vec![0u8; 24];
        bad_snap[16..24].copy_from_slice(&99u64.to_le_bytes());
        raw_put(&store, &meta_key("snap"), &bad_snap);
        assert_eq!(load_snapshot(&store), Err(Error::Corruption));
        // Voter count over the bound and node 0.
        raw_put(&store, &meta_key("voters"), &[0u8; 8]);
        let mut v = vec![0u8; 8];
        v.extend_from_slice(&[0x80, 0x80, 0x01]); // count 16384 > 4096
        raw_put(&store, &meta_key("voters"), &v);
        assert_eq!(load_voters(&store), Err(Error::Corruption));
        let mut v = vec![0u8; 8];
        v.push(1); // count 1
        v.extend_from_slice(&0u64.to_le_bytes()); // id 0
        v.push(0);
        raw_put(&store, &meta_key("voters"), &v);
        assert_eq!(load_voters(&store), Err(Error::Corruption));
        // Log row shorter than term header.
        raw_put(&store, &log_key(1), b"abc");
        assert_eq!(load_log_entries(&store, 0), Err(Error::Corruption));
        // Conf-magic row with invalid payload.
        raw_put(
            &store,
            &log_key(1),
            &[1u8, 0, 0, 0, 0, 0, 0, 0, CONF_MAGIC, 1],
        );
        assert_eq!(load_log_entries(&store, 0), Err(Error::Corruption));
        // Trailing bytes after snapshot voter section fail closed.
        let snap = Snapshot {
            last_index: 1,
            last_term: 1,
            data: Vec::new(),
            voters: Vec::new(),
            voters_index: 0,
        };
        save_snapshot(&store, &snap).unwrap();
        let mut raw = store.get(&meta_key("snap")).unwrap().unwrap();
        raw.push(0xAA);
        raw_put(&store, &meta_key("snap"), &raw);
        assert_eq!(load_snapshot(&store), Err(Error::Corruption));
    }

    #[test]
    fn log_value_preserves_noop_and_empty_command_legacy_bytes() {
        let noop = Entry {
            index: 1,
            term: 4,
            command: None,
            conf: None,
        };
        let empty = Entry {
            index: 1,
            term: 4,
            command: Some(Vec::new()),
            conf: None,
        };
        let a = encode_log_value(&noop).unwrap();
        let b = encode_log_value(&empty).unwrap();
        assert_eq!(a, 4u64.to_le_bytes().to_vec());
        assert_eq!(b, a);
        // Both decode as noop (legacy semantic).
        let d = decode_log_value(1, &a).unwrap();
        assert!(d.command.is_none() && d.conf.is_none());
        // Dual arms are rejected at encode time.
        let both = Entry {
            index: 1,
            term: 1,
            command: Some(b"x".to_vec()),
            conf: Some(ConfChange {
                op: crate::types::ConfOp::Remove,
                node: 2,
                addr: Vec::new(),
            }),
        };
        assert_eq!(encode_log_value(&both), Err(Error::Corruption));
    }
}
