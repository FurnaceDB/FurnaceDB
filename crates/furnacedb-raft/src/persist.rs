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

fn encode_snapshot_value(snap: &Snapshot) -> Result<Vec<u8>> {
    let data_len = u64::try_from(snap.data.len()).map_err(|_| Error::Overflow)?;
    let venc = encode_voters(&snap.voters)?;
    let mut buf = Vec::with_capacity(24 + snap.data.len() + venc.len() + 8);
    buf.extend_from_slice(&snap.last_index.to_le_bytes());
    buf.extend_from_slice(&snap.last_term.to_le_bytes());
    buf.extend_from_slice(&data_len.to_le_bytes());
    buf.extend_from_slice(&snap.data);
    buf.extend_from_slice(&venc);
    buf.extend_from_slice(&snap.voters_index.to_le_bytes());
    Ok(buf)
}

fn encode_commit_value(index: Index, term: Term) -> [u8; 16] {
    let mut v = [0u8; 16];
    v[0..8].copy_from_slice(&index.to_le_bytes());
    v[8..16].copy_from_slice(&term.to_le_bytes());
    v
}

fn encode_voters_value(voters_index: Index, voters: &[Voter]) -> Result<Vec<u8>> {
    let enc = encode_voters(voters)?;
    let mut buf = Vec::with_capacity(8 + enc.len());
    buf.extend_from_slice(&voters_index.to_le_bytes());
    buf.extend_from_slice(&enc);
    Ok(buf)
}

fn push_log_deletes(
    writes: &mut Vec<Write>,
    store: &dyn KvStore,
    from: Index,
    to: Index,
) -> Result<()> {
    if to < from {
        return Ok(());
    }
    let log_prefix = meta_key("log/");
    let kvs = store.scan(&log_prefix).map_err(Error::from)?;
    for kv in kvs {
        let idx = parse_log_index(&kv.key).ok_or(Error::Corruption)?;
        if idx >= from && idx <= to {
            writes.push(Write {
                key: kv.key,
                value: None,
            });
        }
    }
    Ok(())
}

/// Persist a rewritten log suffix and delete the old tail in one atomic write
/// batch. `delete_from..=delete_to` may be empty when `delete_from > delete_to`.
pub fn replace_log_suffix(
    store: &dyn KvStore,
    entries: &[Entry],
    delete_from: Index,
    delete_to: Index,
) -> Result<()> {
    let mut writes = Vec::with_capacity(entries.len());
    for e in entries {
        writes.push(Write {
            key: log_key(e.index),
            value: Some(encode_log_value(e)?),
        });
    }
    push_log_deletes(&mut writes, store, delete_from, delete_to)?;
    if writes.is_empty() {
        return Ok(());
    }
    store.apply(&writes).map_err(Error::from)
}

/// Persist snapshot metadata, optional commit point, optional voter set and
/// log-tail deletion in one atomic write batch.
pub fn save_snapshot_state(
    store: &dyn KvStore,
    snap: &Snapshot,
    commit: Option<(Index, Term)>,
    voters: Option<(Index, &[Voter])>,
    delete_log: Option<(Index, Index)>,
) -> Result<()> {
    let mut writes = Vec::new();
    writes.push(Write {
        key: meta_key("snap"),
        value: Some(encode_snapshot_value(snap)?),
    });
    if let Some((index, term)) = commit {
        writes.push(Write {
            key: meta_key("commit"),
            value: Some(encode_commit_value(index, term).to_vec()),
        });
    }
    if let Some((index, voters)) = voters {
        writes.push(Write {
            key: meta_key("voters"),
            value: Some(encode_voters_value(index, voters)?),
        });
    }
    if let Some((from, to)) = delete_log {
        push_log_deletes(&mut writes, store, from, to)?;
    }
    store.apply(&writes).map_err(Error::from)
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
    let voted_for = match v[8] {
        0 => None,
        1 => {
            let id = read_u64_le(&v, 9)?;
            if id == 0 {
                return Err(Error::Corruption);
            }
            Some(id)
        }
        _ => return Err(Error::Corruption),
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
mod tests;
