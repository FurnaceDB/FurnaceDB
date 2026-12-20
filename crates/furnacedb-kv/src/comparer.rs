//! Pluggable key ordering strategies.
//!
//! 对应 Zig: `src/kv/comparer.zig`；对应 Go: `kv/comparer.go`。

use std::cmp::Ordering;

/// Key comparer (Pebble-style pluggable ordering).
#[derive(Clone, Copy)]
pub struct Comparer {
    pub name: &'static str,
    pub compare: fn(&[u8], &[u8]) -> Ordering,
}

impl Comparer {
    /// Compare two keys using the configured function.
    #[allow(clippy::should_implement_trait)]
    pub fn compare(&self, a: &[u8], b: &[u8]) -> Ordering {
        (self.compare)(a, b)
    }

    /// Whether two keys are equal under this comparer.
    pub fn equal(&self, a: &[u8], b: &[u8]) -> bool {
        self.compare(a, b) == Ordering::Equal
    }

    /// Whether `a` sorts strictly before `b`.
    pub fn less(&self, a: &[u8], b: &[u8]) -> bool {
        self.compare(a, b) == Ordering::Less
    }
}

impl std::fmt::Debug for Comparer {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Comparer")
            .field("name", &self.name)
            .finish()
    }
}

fn bytewise_compare(a: &[u8], b: &[u8]) -> Ordering {
    a.cmp(b)
}

/// Default bytewise comparer.
pub static DEFAULT_COMPARER: Comparer = Comparer {
    name: "leveldb.BytewiseComparator",
    compare: bytewise_compare,
};

/// 4-byte fixed prefix comparer example (same ordering as bytewise).
pub static FIXED4_COMPARER: Comparer = Comparer {
    name: "test.Fixed4Prefix",
    compare: bytewise_compare,
};

/// Resolve a comparer by name, fail-open to the default.
pub fn resolve_comparer(name: &str) -> Comparer {
    try_resolve_comparer(name).unwrap_or(DEFAULT_COMPARER)
}

/// Strict name lookup; returns `None` for unknown names.
pub fn try_resolve_comparer(name: &str) -> Option<Comparer> {
    match name {
        "test.Fixed4Prefix" => Some(FIXED4_COMPARER),
        "leveldb.BytewiseComparator" => Some(DEFAULT_COMPARER),
        _ => None,
    }
}

/// Split a key at the 4-byte fixed prefix boundary.
pub fn fixed4_split(key: &[u8]) -> usize {
    key.len().min(4)
}

/// Extract the 4-byte fixed prefix.
pub fn fixed4_prefix(key: &[u8]) -> &[u8] {
    &key[..key.len().min(4)]
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn comparer_resolution_and_order() {
        assert_eq!(
            resolve_comparer("leveldb.BytewiseComparator").name,
            "leveldb.BytewiseComparator"
        );
        assert_eq!(
            resolve_comparer("test.Fixed4Prefix").name,
            "test.Fixed4Prefix"
        );
        assert_eq!(resolve_comparer("bogus").name, "leveldb.BytewiseComparator");
        assert!(try_resolve_comparer("bogus").is_none());
        let c = resolve_comparer("");
        assert!(c.less(b"a", b"b"));
        assert_eq!(c.compare(b"a", b"a"), Ordering::Equal);
        assert_eq!(fixed4_prefix(b"abcdef"), b"abcd");
        assert_eq!(fixed4_prefix(b"ab"), b"ab");
    }
}
