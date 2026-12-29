//! Deterministic skip list ordered by encoded internal keys.
//!
//! 对应 Zig: `src/kv/skiplist.zig`；对应 Go: `kv/skiplist.go`。

use crate::keys::{
    compare_encoded, decode_internal_parts, encode_trailer, Kind, SequenceNum, VersionHit,
    MAX_SEQUENCE_NUM, TRAILER_LEN,
};

/// Maximum tower height.
pub const SKIP_LIST_MAX_HEIGHT: usize = 12;

#[derive(Clone, Debug)]
struct SkipNode {
    key: Vec<u8>,
    value: Vec<u8>,
    next: [Option<usize>; SKIP_LIST_MAX_HEIGHT],
}

impl SkipNode {
    fn new(key: Vec<u8>, value: Vec<u8>) -> Self {
        SkipNode {
            key,
            value,
            next: [None; SKIP_LIST_MAX_HEIGHT],
        }
    }
}

/// Per-node overhead included in [`SkipList::approx_size`], analogous to the
/// Zig `@sizeOf(Node)` term so flush rotation sees realistic memory use.
pub(crate) const SKIP_NODE_OVERHEAD: usize = std::mem::size_of::<SkipNode>();

/// Arena-backed deterministic skip list.
#[derive(Clone, Debug)]
pub struct SkipList {
    nodes: Vec<SkipNode>,
    height: usize,
    pub len: usize,
    prng: u64,
    pub approx_size: usize,
}

impl Default for SkipList {
    fn default() -> Self {
        SkipList::new()
    }
}

impl SkipList {
    /// Create an empty skip list.
    pub fn new() -> Self {
        SkipList {
            nodes: vec![SkipNode::new(Vec::new(), Vec::new())],
            height: 1,
            len: 0,
            prng: 0x9e37_79b9_7f4a_7c15,
            approx_size: 0,
        }
    }

    fn rand_height(&mut self) -> usize {
        let mut h = 1usize;
        while h < SKIP_LIST_MAX_HEIGHT {
            self.prng ^= self.prng >> 12;
            self.prng ^= self.prng << 25;
            self.prng ^= self.prng >> 27;
            let r = self.prng.wrapping_mul(2685821657736338717) >> 32;
            if (r & 3) != 0 {
                break;
            }
            h += 1;
        }
        h
    }

    /// Find first node whose key is `>= key`, plus predecessor chain.
    fn find_greater_or_equal_with_prev(
        &self,
        key: &[u8],
        prev_out: Option<&mut [usize; SKIP_LIST_MAX_HEIGHT]>,
    ) -> Option<usize> {
        let mut prev = 0usize;
        let mut pbuf = [0usize; SKIP_LIST_MAX_HEIGHT];
        for level in (0..self.height).rev() {
            let mut nxt = self.nodes[prev].next[level];
            while let Some(ni) = nxt {
                if compare_encoded(&self.nodes[ni].key, key).is_ge() {
                    break;
                }
                prev = ni;
                nxt = self.nodes[ni].next[level];
            }
            pbuf[level] = prev;
        }
        if let Some(out) = prev_out {
            *out = pbuf;
        }
        self.nodes[prev].next[0]
    }

    fn find_greater_or_equal(&self, key: &[u8]) -> Option<usize> {
        self.find_greater_or_equal_with_prev(key, None)
    }

    /// Insert or replace one encoded entry (copies input).
    pub fn put(&mut self, enc_key: &[u8], value: &[u8]) {
        let mut prev = [0usize; SKIP_LIST_MAX_HEIGHT];
        let cand = self.find_greater_or_equal_with_prev(enc_key, Some(&mut prev));
        if let Some(ci) = cand {
            if self.nodes[ci].key.as_slice() == enc_key {
                self.approx_size -= self.nodes[ci].value.len();
                let nv = value.to_vec();
                self.approx_size += nv.len();
                self.nodes[ci].value = nv;
                return;
            }
        }
        let h = self.rand_height();
        if h > self.height {
            for slot in &mut prev[self.height..h] {
                *slot = 0;
            }
            self.height = h;
        }
        let mut node = SkipNode::new(enc_key.to_vec(), value.to_vec());
        for (i, &p) in prev.iter().enumerate().take(h) {
            node.next[i] = self.nodes[p].next[i];
        }
        let add = node.key.len() + node.value.len() + SKIP_NODE_OVERHEAD;
        let idx = self.nodes.len();
        self.nodes.push(node);
        for (i, &p) in prev.iter().enumerate().take(h) {
            self.nodes[p].next[i] = Some(idx);
        }
        self.len += 1;
        self.approx_size += add;
    }

    /// Latest version of `user_key` visible at `snapshot`.
    pub fn get(&self, user_key: &[u8], snapshot: SequenceNum) -> Option<VersionHit> {
        let seek = encode_user_seek(user_key);
        let mut cur = self.find_greater_or_equal(&seek);
        while let Some(idx) = cur {
            let (u, seq, kind) = decode_internal_parts(&self.nodes[idx].key).ok()?;
            if u != user_key {
                break;
            }
            if seq <= snapshot {
                return Some(VersionHit {
                    enc_key: self.nodes[idx].key.clone(),
                    value: self.nodes[idx].value.clone(),
                    seq,
                    kind,
                });
            }
            cur = self.nodes[idx].next[0];
        }
        None
    }

    /// Whether the visible version chain ends in a tombstone (merges do not
    /// resurrect keys).
    pub fn is_shadowed(&self, user_key: &[u8], snapshot: SequenceNum) -> bool {
        let seek = encode_user_seek(user_key);
        let mut cur = self.find_greater_or_equal(&seek);
        while let Some(idx) = cur {
            let Ok((u, seq, kind)) = decode_internal_parts(&self.nodes[idx].key) else {
                return false;
            };
            if u != user_key {
                return false;
            }
            if seq > snapshot {
                cur = self.nodes[idx].next[0];
                continue;
            }
            match kind {
                Kind::SET => return false,
                Kind::MERGE => cur = self.nodes[idx].next[0],
                Kind::DEL | Kind::SINGLE_DEL | Kind::DELETE_SIZED => return true,
                _ => cur = self.nodes[idx].next[0],
            }
        }
        false
    }

    /// Raw forward cursor over all versions.
    pub fn iterator(&self) -> SkipListIterator<'_> {
        SkipListIterator {
            list: self,
            cur: self.nodes[0].next[0],
        }
    }

    fn head_next(&self) -> Option<usize> {
        self.nodes[0].next[0]
    }

    fn node_key(&self, idx: usize) -> &[u8] {
        &self.nodes[idx].key
    }

    fn node_value(&self, idx: usize) -> &[u8] {
        &self.nodes[idx].value
    }

    fn node_next(&self, idx: usize) -> Option<usize> {
        self.nodes[idx].next[0]
    }
}

fn encode_user_seek(user_key: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(user_key.len() + TRAILER_LEN);
    out.extend_from_slice(user_key);
    let mut tr = [0u8; TRAILER_LEN];
    // Highest kind sorts before every real entry at MAX_SEQUENCE_NUM under
    // `seq desc, kind desc`, so find_ge never skips MERGE/DEL entries.
    encode_trailer(&mut tr, MAX_SEQUENCE_NUM, Kind(0xff));
    out.extend_from_slice(&tr);
    out
}

/// Forward cursor over a [`SkipList`] in internal-key order.
pub struct SkipListIterator<'a> {
    list: &'a SkipList,
    cur: Option<usize>,
}

impl<'a> SkipListIterator<'a> {
    pub fn seek_to_first(&mut self) {
        self.cur = self.list.head_next();
    }

    pub fn seek(&mut self, enc_key: &[u8]) {
        self.cur = self.list.find_greater_or_equal(enc_key);
    }

    pub fn valid(&self) -> bool {
        self.cur.is_some()
    }

    pub fn next(&mut self) {
        if let Some(i) = self.cur {
            self.cur = self.list.node_next(i);
        }
    }

    pub fn key(&self) -> &[u8] {
        match self.cur {
            Some(i) => self.list.node_key(i),
            None => &[],
        }
    }

    pub fn value(&self) -> &[u8] {
        match self.cur {
            Some(i) => self.list.node_value(i),
            None => &[],
        }
    }
}

/// Create an empty skip list.
pub fn new_skip_list() -> SkipList {
    SkipList::new()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::keys::{encode_key, Kind};

    #[test]
    fn skiplist_put_get_order_and_overhead() {
        let mut s = SkipList::new();
        s.put(&encode_key(b"foo", 1, Kind::SET), b"v1");
        s.put(&encode_key(b"foo", 2, Kind::SET), b"v2");
        s.put(&encode_key(b"bar", 1, Kind::SET), b"bar-v");
        assert_eq!(s.len, 3);
        assert!(s.approx_size >= 3 * SKIP_NODE_OVERHEAD);
        let hit = s.get(b"foo", MAX_SEQUENCE_NUM).unwrap();
        assert_eq!(hit.value, b"v2");
        let hit = s.get(b"foo", 1).unwrap();
        assert_eq!(hit.value, b"v1");
        let mut it = s.iterator();
        let mut prev: Option<Vec<u8>> = None;
        let mut n = 0;
        while it.valid() {
            if let Some(p) = &prev {
                assert!(!compare_encoded(p, it.key()).is_gt());
            }
            prev = Some(it.key().to_vec());
            n += 1;
            it.next();
        }
        assert_eq!(n, 3);
        // Replacement of same encoded key updates only value bytes.
        let before = s.approx_size;
        s.put(&encode_key(b"foo", 1, Kind::SET), b"longer-value");
        assert!(s.approx_size > before);
        assert_eq!(s.len, 3);
    }
}
