//! Internal keys, trailers, ordering and merge chains.
//!
//! 对应 Zig: `src/kv/keys.zig`；对应 Go: `kv/keys.go`。
//!
//! Ordering: `user asc, seq desc, kind desc`. The trailing 8 bytes store
//! `(seq << 8) | kind` in little-endian order.

use std::cmp::Ordering;

use crate::errors::{Error, Result};
use crate::util::{append_uvarint, get_u64_le};

/// MVCC sequence number (56 bits stored in the internal-key trailer).
pub type SequenceNum = u64;

/// Maximum allocatable sequence number.
pub const MAX_SEQUENCE_NUM: SequenceNum = (1u64 << 56) - 1;
/// Zero sequence number.
pub const ZERO_SEQUENCE_NUM: SequenceNum = 0;
/// Sentinel snapshot / read-your-writes value larger than any allocated seq.
pub const MAX_VISIBLE_SEQ: SequenceNum = MAX_SEQUENCE_NUM;

/// Internal record kind (subset of Pebble `InternalKeyKind`).
///
/// Non-exhaustive: unknown byte values are preserved via [`Kind::from_u8`].
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Default)]
pub struct Kind(pub u8);

impl Kind {
    pub const SET: Kind = Kind(1);
    pub const MERGE: Kind = Kind(2);
    pub const DEL: Kind = Kind(4);
    pub const SINGLE_DEL: Kind = Kind(5);
    pub const RANGE_DEL: Kind = Kind(6);
    pub const DELETE_SIZED: Kind = Kind(7);

    /// Raw byte value.
    pub fn to_u8(self) -> u8 {
        self.0
    }

    /// Convert a raw trailer byte, preserving unknown values.
    pub fn from_u8(v: u8) -> Kind {
        Kind(v)
    }

    /// True for point tombstone kinds.
    pub fn is_tombstone(self) -> bool {
        matches!(self, Kind::DEL | Kind::SINGLE_DEL | Kind::DELETE_SIZED)
    }
}

/// Fixed trailer length in encoded internal keys.
pub const TRAILER_LEN: usize = 8;

/// Pack `(seq, kind)` into the 8-byte trailer word.
pub fn pack_trailer(seq: SequenceNum, kind: Kind) -> u64 {
    ((seq & ((1u64 << 56) - 1)) << 8) | u64::from(kind.0)
}

/// Unpack trailer word into `(seq, kind)`, preserving unknown kind bytes.
pub fn unpack_trailer(trailer: u64) -> (SequenceNum, Kind) {
    (trailer >> 8, Kind(trailer as u8))
}

/// Write a little-endian trailer into the first 8 bytes of `buf`.
pub fn encode_trailer(buf: &mut [u8], seq: SequenceNum, kind: Kind) {
    let t = pack_trailer(seq, kind);
    buf[..TRAILER_LEN].copy_from_slice(&t.to_le_bytes());
}

/// Compare two user keys bytewise.
pub fn compare_user(a: &[u8], b: &[u8]) -> Ordering {
    a.cmp(b)
}

/// Internal key: user key plus 8-byte trailer.
#[derive(Clone, Debug, PartialEq, Eq, Default)]
pub struct InternalKey {
    pub user_key: Vec<u8>,
    pub seq: SequenceNum,
    pub kind: Kind,
}

impl InternalKey {
    /// Construct an internal key, copying `user_key`.
    pub fn new(user_key: &[u8], seq: SequenceNum, kind: Kind) -> Self {
        InternalKey {
            user_key: user_key.to_vec(),
            seq,
            kind,
        }
    }

    /// Encoded byte length (`user_key.len() + 8`).
    pub fn encoded_len(&self) -> usize {
        self.user_key.len() + TRAILER_LEN
    }

    /// Encode into an owned buffer.
    pub fn encode(&self) -> Vec<u8> {
        let mut out = Vec::with_capacity(self.encoded_len());
        out.extend_from_slice(&self.user_key);
        let mut tr = [0u8; TRAILER_LEN];
        encode_trailer(&mut tr, self.seq, self.kind);
        out.extend_from_slice(&tr);
        out
    }

    /// Decode an encoded internal key, copying the user key.
    pub fn decode(enc: &[u8]) -> Result<Self> {
        if enc.len() < TRAILER_LEN {
            return Err(Error::Corruption);
        }
        let ulen = enc.len() - TRAILER_LEN;
        let trailer = get_u64_le(enc, ulen).ok_or(Error::Corruption)?;
        let (seq, kind) = unpack_trailer(trailer);
        Ok(InternalKey {
            user_key: enc[..ulen].to_vec(),
            seq,
            kind,
        })
    }

    /// Full internal ordering comparison.
    pub fn compare(&self, other: &InternalKey) -> Ordering {
        compare_internal_key(self, other)
    }

    /// Whether this key is visible at `snapshot` (`seq <= snapshot`).
    pub fn visible(&self, snapshot: SequenceNum) -> bool {
        self.seq <= snapshot
    }
}

/// Decode the user key and trailer fields without copying.
///
/// Equivalent to Go `DecodeInternalKeyBorrowed`; returns
/// `(user_key, seq, kind)`.
pub fn decode_internal_parts(enc: &[u8]) -> Result<(&[u8], SequenceNum, Kind)> {
    if enc.len() < TRAILER_LEN {
        return Err(Error::Corruption);
    }
    let ulen = enc.len() - TRAILER_LEN;
    let trailer = get_u64_le(enc, ulen).ok_or(Error::Corruption)?;
    let (seq, kind) = unpack_trailer(trailer);
    Ok((&enc[..ulen], seq, kind))
}

/// Compare two internal keys: user asc, seq desc, kind desc.
pub fn compare_internal_key(a: &InternalKey, b: &InternalKey) -> Ordering {
    match compare_user(&a.user_key, &b.user_key) {
        Ordering::Equal => {}
        ord => return ord,
    }
    if a.seq != b.seq {
        return b.seq.cmp(&a.seq);
    }
    b.kind.0.cmp(&a.kind.0)
}

/// Compare two encoded internal keys.
///
/// Lenient: a malformed key sorts before any valid key; two malformed keys
/// are ordered by raw bytes so the comparator remains a total order (and
/// never reports `Less` in both directions). Callers that must reject bad
/// keys should use [`compare_encoded_strict`].
pub fn compare_encoded(a_enc: &[u8], b_enc: &[u8]) -> Ordering {
    let a = decode_internal_parts(a_enc);
    let b = decode_internal_parts(b_enc);
    match (a, b) {
        (Ok((au, aseq, akind)), Ok((bu, bseq, bkind))) => {
            match compare_user(au, bu) {
                Ordering::Equal => {}
                ord => return ord,
            }
            if aseq != bseq {
                return bseq.cmp(&aseq);
            }
            bkind.0.cmp(&akind.0)
        }
        (Err(_), Ok(_)) => Ordering::Less,
        (Ok(_), Err(_)) => Ordering::Greater,
        (Err(_), Err(_)) => a_enc.cmp(b_enc),
    }
}

/// Strict encoded comparison: malformed keys return [`Error::Corruption`].
pub fn compare_encoded_strict(a_enc: &[u8], b_enc: &[u8]) -> Result<Ordering> {
    let (au, aseq, akind) = decode_internal_parts(a_enc)?;
    let (bu, bseq, bkind) = decode_internal_parts(b_enc)?;
    match compare_user(au, bu) {
        Ordering::Equal => {}
        ord => return Ok(ord),
    }
    if aseq != bseq {
        return Ok(bseq.cmp(&aseq));
    }
    Ok(bkind.0.cmp(&akind.0))
}

/// Encode an internal key into `out` (user key + trailer).
pub fn encode_internal_key(out: &mut Vec<u8>, user_key: &[u8], seq: SequenceNum, kind: Kind) {
    out.extend_from_slice(user_key);
    let mut tr = [0u8; TRAILER_LEN];
    encode_trailer(&mut tr, seq, kind);
    out.extend_from_slice(&tr);
}

/// One point-lookup hit version.
#[derive(Clone, Debug, PartialEq, Eq, Default)]
pub struct VersionHit {
    pub enc_key: Vec<u8>,
    pub value: Vec<u8>,
    pub seq: SequenceNum,
    pub kind: Kind,
}

/// Merge-chain fragment within one level (newest to oldest).
///
/// `has_base` distinguishes "no SET base" from "SET base was empty".
/// When `!has_base && merges.is_empty() && !deleted`, this level contributes
/// nothing and lookup must continue into deeper levels.
#[derive(Clone, Debug, PartialEq, Eq, Default)]
pub struct Chain {
    pub merges: Vec<Vec<u8>>,
    pub merge_seqs: Vec<SequenceNum>,
    pub base: Vec<u8>,
    pub base_seq: SequenceNum,
    pub has_base: bool,
    pub deleted: bool,
    pub terminated: bool,
}

/// Append helper used by encoders that need a raw byte length prefix.
pub fn append_len_prefixed(dst: &mut Vec<u8>, bytes: &[u8]) {
    append_uvarint(dst, bytes.len() as u64);
    dst.extend_from_slice(bytes);
}

/// Convenience test helper: encode `user + trailer`.
pub fn encode_key(user: &[u8], seq: SequenceNum, kind: Kind) -> Vec<u8> {
    InternalKey::new(user, seq, kind).encode()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn internal_key_order_and_strict_compare() {
        let a = encode_key(b"a", 3, Kind::SET);
        let b = encode_key(b"a", 1, Kind::SET);
        let c = encode_key(b"b", 2, Kind::SET);
        assert_eq!(compare_encoded(&a, &b), Ordering::Less);
        assert_eq!(compare_encoded(&a, &c), Ordering::Less);
        let k = InternalKey::decode(&a).unwrap();
        assert_eq!(k.user_key, b"a");
        assert_eq!(k.seq, 3);
        assert_eq!(k.kind, Kind::SET);
        assert!(compare_encoded_strict(b"short", &b).is_err());
        assert_eq!(compare_encoded(b"short", &b), Ordering::Less);
        assert_eq!(compare_encoded(&b, b"short"), Ordering::Greater);
        // Two malformed keys stay antisymmetric by raw byte order.
        assert_eq!(compare_encoded(b"short", b"tiny"), Ordering::Less);
        assert_eq!(compare_encoded(b"tiny", b"short"), Ordering::Greater);
        assert_eq!(compare_encoded(b"short", b"short"), Ordering::Equal);
    }

    #[test]
    fn trailer_roundtrip_preserves_unknown_kind() {
        let (seq, kind) = unpack_trailer(pack_trailer(42, Kind::from_u8(99)));
        assert_eq!(seq, 42);
        assert_eq!(kind.0, 99);
    }
}
