//! Deterministic red-black tree ordered by encoded internal keys.
//!
//! 对应 Zig: `src/kv/rbtree.zig`；对应 Go: `kv/rbtree.go`。

use std::cmp::Ordering;

use crate::errors::{Error, Result};
use crate::keys::{
    compare_encoded, decode_internal_parts, encode_trailer, Kind, SequenceNum, VersionHit,
    MAX_SEQUENCE_NUM, TRAILER_LEN,
};

/// Red-black tree node color.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RbColor {
    Red,
    Black,
}

#[derive(Clone, Debug)]
struct RbNode {
    key: Vec<u8>,
    value: Vec<u8>,
    color: RbColor,
    left: Option<usize>,
    right: Option<usize>,
    parent: Option<usize>,
}

/// Per-node overhead included in [`RBTree::approx_size`].
pub(crate) const RB_NODE_OVERHEAD: usize = std::mem::size_of::<RbNode>();

/// Arena-backed deterministic red-black tree sharing the MemTable contract
/// with [`crate::skiplist::SkipList`].
#[derive(Clone, Debug, Default)]
pub struct RBTree {
    nodes: Vec<RbNode>,
    root: Option<usize>,
    pub len: usize,
    pub approx_size: usize,
}

impl RBTree {
    /// Create an empty tree.
    pub fn new() -> Self {
        RBTree::default()
    }

    fn is_red(&self, n: Option<usize>) -> bool {
        n.map(|i| self.nodes[i].color == RbColor::Red)
            .unwrap_or(false)
    }

    fn rotate_left(&mut self, x: usize) {
        let Some(y) = self.nodes[x].right else {
            return;
        };
        let y_left = self.nodes[y].left;
        self.nodes[x].right = y_left;
        if let Some(yl) = y_left {
            self.nodes[yl].parent = Some(x);
        }
        let x_parent = self.nodes[x].parent;
        self.nodes[y].parent = x_parent;
        match x_parent {
            Some(p) => {
                if self.nodes[p].left == Some(x) {
                    self.nodes[p].left = Some(y);
                } else {
                    self.nodes[p].right = Some(y);
                }
            }
            None => self.root = Some(y),
        }
        self.nodes[y].left = Some(x);
        self.nodes[x].parent = Some(y);
    }

    fn rotate_right(&mut self, x: usize) {
        let Some(y) = self.nodes[x].left else {
            return;
        };
        let y_right = self.nodes[y].right;
        self.nodes[x].left = y_right;
        if let Some(yr) = y_right {
            self.nodes[yr].parent = Some(x);
        }
        let x_parent = self.nodes[x].parent;
        self.nodes[y].parent = x_parent;
        match x_parent {
            Some(p) => {
                if self.nodes[p].right == Some(x) {
                    self.nodes[p].right = Some(y);
                } else {
                    self.nodes[p].left = Some(y);
                }
            }
            None => self.root = Some(y),
        }
        self.nodes[y].right = Some(x);
        self.nodes[x].parent = Some(y);
    }

    fn insert_fixup(&mut self, z0: usize) {
        let mut z = z0;
        while let Some(p) = self.nodes[z].parent {
            if self.nodes[p].color == RbColor::Black {
                break;
            }
            let Some(g) = self.nodes[p].parent else {
                break;
            };
            if self.nodes[g].left == Some(p) {
                let u = self.nodes[g].right;
                if let Some(uidx) = u.filter(|&i| self.is_red(Some(i))) {
                    self.nodes[p].color = RbColor::Black;
                    self.nodes[uidx].color = RbColor::Black;
                    self.nodes[g].color = RbColor::Red;
                    z = g;
                } else {
                    if self.nodes[p].right == Some(z) {
                        z = p;
                        self.rotate_left(z);
                    }
                    let pp = self.nodes[z].parent;
                    let gg = pp.and_then(|pi| self.nodes[pi].parent);
                    if let (Some(pp), Some(gg)) = (pp, gg) {
                        self.nodes[pp].color = RbColor::Black;
                        self.nodes[gg].color = RbColor::Red;
                        self.rotate_right(gg);
                    }
                }
            } else {
                let u = self.nodes[g].left;
                if let Some(uidx) = u.filter(|&i| self.is_red(Some(i))) {
                    self.nodes[p].color = RbColor::Black;
                    self.nodes[uidx].color = RbColor::Black;
                    self.nodes[g].color = RbColor::Red;
                    z = g;
                } else {
                    if self.nodes[p].left == Some(z) {
                        z = p;
                        self.rotate_right(z);
                    }
                    let pp = self.nodes[z].parent;
                    let gg = pp.and_then(|pi| self.nodes[pi].parent);
                    if let (Some(pp), Some(gg)) = (pp, gg) {
                        self.nodes[pp].color = RbColor::Black;
                        self.nodes[gg].color = RbColor::Red;
                        self.rotate_left(gg);
                    }
                }
            }
        }
        if let Some(root) = self.root {
            self.nodes[root].color = RbColor::Black;
        }
    }

    /// Insert or replace one encoded entry (copies input).
    pub fn put(&mut self, enc_key: &[u8], value: &[u8]) {
        let mut parent: Option<usize> = None;
        let mut cur = self.root;
        while let Some(i) = cur {
            let c = compare_encoded(enc_key, &self.nodes[i].key);
            if c == Ordering::Equal {
                self.approx_size -= self.nodes[i].value.len();
                let nv = value.to_vec();
                self.approx_size += nv.len();
                self.nodes[i].value = nv;
                return;
            }
            parent = Some(i);
            cur = if c == Ordering::Less {
                self.nodes[i].left
            } else {
                self.nodes[i].right
            };
        }
        let idx = self.nodes.len();
        self.nodes.push(RbNode {
            key: enc_key.to_vec(),
            value: value.to_vec(),
            color: RbColor::Red,
            left: None,
            right: None,
            parent,
        });
        match parent {
            Some(p) => {
                if compare_encoded(enc_key, &self.nodes[p].key) == Ordering::Less {
                    self.nodes[p].left = Some(idx);
                } else {
                    self.nodes[p].right = Some(idx);
                }
            }
            None => self.root = Some(idx),
        }
        self.insert_fixup(idx);
        self.len += 1;
        self.approx_size +=
            self.nodes[idx].key.len() + self.nodes[idx].value.len() + RB_NODE_OVERHEAD;
    }

    fn minimum_from(&self, mut cur: Option<usize>) -> Option<usize> {
        while let Some(i) = cur {
            if let Some(l) = self.nodes[i].left {
                cur = Some(l);
            } else {
                break;
            }
        }
        cur
    }

    fn successor(&self, n: Option<usize>) -> Option<usize> {
        let mut cur = n?;
        if let Some(r) = self.nodes[cur].right {
            return self.minimum_from(Some(r));
        }
        let mut p = self.nodes[cur].parent;
        while let Some(pi) = p {
            if self.nodes[pi].left == Some(cur) {
                return Some(pi);
            }
            cur = pi;
            p = self.nodes[pi].parent;
        }
        None
    }

    fn find_greater_or_equal_idx(&self, enc_key: &[u8]) -> Option<usize> {
        let mut cur = self.root;
        let mut cand = None;
        while let Some(i) = cur {
            if compare_encoded(&self.nodes[i].key, enc_key).is_ge() {
                cand = Some(i);
                cur = self.nodes[i].left;
            } else {
                cur = self.nodes[i].right;
            }
        }
        cand
    }

    /// Key of the smallest node `>= enc_key` (if any).
    pub fn find_greater_or_equal(&self, enc_key: &[u8]) -> Option<&[u8]> {
        self.find_greater_or_equal_idx(enc_key)
            .map(|i| self.nodes[i].key.as_slice())
    }

    /// Latest version of `user_key` visible at `snapshot`.
    pub fn get(&self, user_key: &[u8], snapshot: SequenceNum) -> Option<VersionHit> {
        let seek = encode_user_seek(user_key);
        let mut cur = self.find_greater_or_equal_idx(&seek);
        while let Some(i) = cur {
            let (u, seq, kind) = decode_internal_parts(&self.nodes[i].key).ok()?;
            if u != user_key {
                break;
            }
            if seq <= snapshot {
                return Some(VersionHit {
                    enc_key: self.nodes[i].key.clone(),
                    value: self.nodes[i].value.clone(),
                    seq,
                    kind,
                });
            }
            cur = self.successor(Some(i));
        }
        None
    }

    /// Whether the visible version chain ends in a tombstone.
    pub fn is_shadowed(&self, user_key: &[u8], snapshot: SequenceNum) -> bool {
        let seek = encode_user_seek(user_key);
        let mut cur = self.find_greater_or_equal_idx(&seek);
        while let Some(i) = cur {
            let Ok((u, seq, kind)) = decode_internal_parts(&self.nodes[i].key) else {
                return false;
            };
            if u != user_key {
                return false;
            }
            if seq > snapshot {
                cur = self.successor(Some(i));
                continue;
            }
            match kind {
                Kind::SET => return false,
                Kind::MERGE => cur = self.successor(Some(i)),
                Kind::DEL | Kind::SINGLE_DEL | Kind::DELETE_SIZED => return true,
                _ => cur = self.successor(Some(i)),
            }
        }
        false
    }

    /// Raw forward cursor over all versions.
    pub fn iterator(&self) -> RBTreeIterator<'_> {
        RBTreeIterator {
            tree: self,
            cur: self.minimum_from(self.root),
        }
    }

    /// Validate red-black, BST, parent-link and accounting invariants.
    pub fn check_invariants(&self) -> Result<()> {
        let Some(root) = self.root else {
            if self.len != 0 || self.approx_size != 0 {
                return Err(Error::RbInvariant);
            }
            return Ok(());
        };
        if self.nodes[root].color != RbColor::Black || self.nodes[root].parent.is_some() {
            return Err(Error::RbInvariant);
        }
        let mut count = 0usize;
        let mut bytes = 0usize;
        let mut prev: Option<usize> = None;
        self.check_node(Some(root), None, &mut prev, &mut count, &mut bytes)?;
        if count != self.len || bytes != self.approx_size {
            return Err(Error::RbInvariant);
        }
        Ok(())
    }

    fn check_node(
        &self,
        n: Option<usize>,
        parent: Option<usize>,
        prev: &mut Option<usize>,
        count: &mut usize,
        bytes: &mut usize,
    ) -> Result<usize> {
        let Some(i) = n else {
            return Ok(1);
        };
        let node = &self.nodes[i];
        if node.parent != parent {
            return Err(Error::RbInvariant);
        }
        let left_red = self.is_red(node.left);
        let right_red = self.is_red(node.right);
        if node.color == RbColor::Red && (left_red || right_red) {
            return Err(Error::RbInvariant);
        }
        let lbh = self.check_node(node.left, Some(i), prev, count, bytes)?;
        if let Some(pi) = *prev {
            if compare_encoded(&self.nodes[pi].key, &node.key).is_ge() {
                return Err(Error::RbInvariant);
            }
        }
        *prev = Some(i);
        *count += 1;
        *bytes += node.key.len() + node.value.len() + RB_NODE_OVERHEAD;
        let rbh = self.check_node(node.right, Some(i), prev, count, bytes)?;
        if lbh != rbh {
            return Err(Error::RbInvariant);
        }
        if node.color == RbColor::Black {
            Ok(lbh + 1)
        } else {
            Ok(lbh)
        }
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

/// Forward cursor over an [`RBTree`] in internal-key order.
pub struct RBTreeIterator<'a> {
    tree: &'a RBTree,
    cur: Option<usize>,
}

impl<'a> RBTreeIterator<'a> {
    pub fn seek_to_first(&mut self) {
        self.cur = self.tree.minimum_from(self.tree.root);
    }

    pub fn seek(&mut self, enc_key: &[u8]) {
        self.cur = self.tree.find_greater_or_equal_idx(enc_key);
    }

    pub fn valid(&self) -> bool {
        self.cur.is_some()
    }

    pub fn next(&mut self) {
        if let Some(i) = self.cur {
            self.cur = self.tree.successor(Some(i));
        }
    }

    pub fn key(&self) -> &[u8] {
        match self.cur {
            Some(i) => &self.tree.nodes[i].key,
            None => &[],
        }
    }

    pub fn value(&self) -> &[u8] {
        match self.cur {
            Some(i) => &self.tree.nodes[i].value,
            None => &[],
        }
    }
}

/// Create an empty red-black tree.
pub fn new_rbtree() -> RBTree {
    RBTree::new()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::keys::{encode_key, Kind};

    #[test]
    fn rbtree_fuzz_small_invariants_and_order() {
        let mut tr = RBTree::new();
        let mut model: std::collections::HashMap<Vec<u8>, u8> = std::collections::HashMap::new();
        for i in 0..500u64 {
            let seq = i + 1;
            let k = ((b'a' + (i % 24) as u8) as char).to_string();
            let e = encode_key(k.as_bytes(), seq, Kind::SET);
            let v = ((b'A' + (i % 26) as u8) as char).to_string();
            tr.put(&e, v.as_bytes());
            model.insert(e, v.as_bytes()[0]);
            if i % 32 == 0 {
                tr.check_invariants().unwrap();
            }
        }
        tr.check_invariants().unwrap();
        let mut keys: Vec<Vec<u8>> = model.keys().cloned().collect();
        keys.sort_by(|a, b| compare_encoded(a, b));
        let mut it = tr.iterator();
        let mut idx = 0usize;
        while it.valid() {
            assert_eq!(it.key(), keys[idx].as_slice());
            idx += 1;
            it.next();
        }
        assert_eq!(idx, keys.len());
        assert!(tr.approx_size > 0);
    }

    #[test]
    fn rbtree_get_snapshot_and_shadowed() {
        let mut tr = RBTree::new();
        tr.put(&encode_key(b"foo", 1, Kind::SET), b"v1");
        tr.put(&encode_key(b"foo", 2, Kind::SET), b"v2");
        assert_eq!(tr.get(b"foo", MAX_SEQUENCE_NUM).unwrap().value, b"v2");
        assert_eq!(tr.get(b"foo", 1).unwrap().value, b"v1");
        assert!(!tr.is_shadowed(b"foo", MAX_SEQUENCE_NUM));
        let mut tr2 = RBTree::new();
        tr2.put(&encode_key(b"k", 1, Kind::SET), b"base");
        tr2.put(&encode_key(b"k", 2, Kind::DEL), b"");
        tr2.put(&encode_key(b"k", 3, Kind::MERGE), b"m");
        assert!(tr2.is_shadowed(b"k", MAX_SEQUENCE_NUM));
        let mut it = tr2.iterator();
        it.seek(&encode_key(b"k", 3, Kind::MERGE));
        assert!(it.valid());
    }
}
