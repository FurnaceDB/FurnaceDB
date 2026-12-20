//! Table properties and table-level filters.
//!
//! 对应 Zig: `src/kv/blockprop.zig`；对应 Go: `kv/blockprop.go`。

use std::sync::Arc;

use crate::errors::Result;

/// Single-table aggregate properties used for filter decisions.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct TableProperties {
    pub num_entries: usize,
    pub data_bytes: u64,
    pub smallest_user: Option<Vec<u8>>,
    pub largest_user: Option<Vec<u8>>,
}

/// Collector that observes KV pairs while building a table.
///
/// Go's `Collector` passes an opaque `Ctx` to callbacks; in Rust closures can
/// capture shared state (e.g. `Arc<Mutex<...>>`), so the collector is just a
/// named set of optional callbacks.
pub type AddCallback = Arc<dyn Fn(&[u8], &[u8]) -> Result<()> + Send + Sync>;
pub type FinishCallback = Arc<dyn Fn() -> Result<Vec<u8>> + Send + Sync>;
pub type ResetCallback = Arc<dyn Fn() + Send + Sync>;
pub type FilterCallback = Arc<dyn Fn(&TableProperties) -> bool + Send + Sync>;

#[derive(Clone, Default)]
pub struct BlockPropertyCollector {
    pub name: String,
    pub on_add: Option<AddCallback>,
    pub on_finish: Option<FinishCallback>,
    pub on_reset: Option<ResetCallback>,
}

impl std::fmt::Debug for BlockPropertyCollector {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("BlockPropertyCollector")
            .field("name", &self.name)
            .finish()
    }
}

impl BlockPropertyCollector {
    /// Create a collector with a name and no callbacks.
    pub fn new(name: impl Into<String>) -> Self {
        BlockPropertyCollector {
            name: name.into(),
            on_add: None,
            on_finish: None,
            on_reset: None,
        }
    }

    /// Collector name.
    pub fn name(&self) -> &str {
        &self.name
    }

    /// Observe one key/value pair.
    pub fn add(&self, key: &[u8], value: &[u8]) -> Result<()> {
        if let Some(f) = &self.on_add {
            f(key, value)?;
        }
        Ok(())
    }

    /// Finish collecting and return the property blob.
    pub fn finish(&self) -> Result<Vec<u8>> {
        match &self.on_finish {
            Some(f) => f(),
            None => Ok(Vec::new()),
        }
    }

    /// Reset collector state for reuse.
    pub fn reset(&self) {
        if let Some(f) = &self.on_reset {
            f();
        }
    }

    /// Alias matching Go's `Collector` name.
    pub fn finish_blob(&self) -> Result<Vec<u8>> {
        self.finish()
    }
}

/// Alias matching Go's `Collector` name.
pub type Collector = BlockPropertyCollector;

/// Table-level property filter: `true` means the table may contain relevant
/// keys (fail-open).
#[derive(Clone, Default)]
pub struct Filter {
    pub name: String,
    pub matcher: Option<FilterCallback>,
}

impl std::fmt::Debug for Filter {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Filter").field("name", &self.name).finish()
    }
}

impl Filter {
    /// Construct a named filter from a predicate closure.
    pub fn new<F>(name: impl Into<String>, matcher: F) -> Self
    where
        F: Fn(&TableProperties) -> bool + Send + Sync + 'static,
    {
        Filter {
            name: name.into(),
            matcher: Some(Arc::new(matcher)),
        }
    }

    /// Whether the table may contain relevant keys (fail-open when unset).
    pub fn intersects(&self, props: &TableProperties) -> bool {
        match &self.matcher {
            Some(f) => f(props),
            None => true,
        }
    }
}

/// Coarse table filter based only on whether `[smallest, largest]` overlaps
/// the prefix interval.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct PrefixFilter {
    pub prefix: Vec<u8>,
}

impl PrefixFilter {
    /// Construct a prefix filter for `prefix`.
    pub fn new(prefix: impl AsRef<[u8]>) -> Self {
        PrefixFilter {
            prefix: prefix.as_ref().to_vec(),
        }
    }

    /// Raw predicate used by [`Filter::intersects`].
    pub fn table_filter(&self, props: &TableProperties) -> bool {
        let (Some(lo), Some(hi)) = (&props.smallest_user, &props.largest_user) else {
            return true;
        };
        if hi.as_slice() < self.prefix.as_slice() {
            return false;
        }
        if lo.starts_with(&self.prefix) {
            return true;
        }
        if hi.starts_with(&self.prefix) {
            return true;
        }
        // lo < prefix <= hi (straddles the prefix interval) => possibly present.
        lo.as_slice() < self.prefix.as_slice()
    }

    /// Build the [`Filter`] corresponding to this prefix.
    pub fn filter(&self) -> Filter {
        let prefix = self.prefix.clone();
        Filter {
            name: "test.PrefixFilter".to_string(),
            matcher: Some(Arc::new(move |props: &TableProperties| {
                PrefixFilter {
                    prefix: prefix.clone(),
                }
                .table_filter(props)
            })),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn prefix_filter_intersections() {
        let pf = PrefixFilter::new(b"app/");
        let flt = pf.filter();
        assert_eq!(flt.name, "test.PrefixFilter");
        let props = |lo: Option<&[u8]>, hi: Option<&[u8]>| TableProperties {
            smallest_user: lo.map(|b| b.to_vec()),
            largest_user: hi.map(|b| b.to_vec()),
            ..Default::default()
        };
        assert!(flt.intersects(&props(Some(b"app/a"), Some(b"app/z"))));
        assert!(flt.intersects(&props(Some(b"a"), Some(b"app/z"))));
        assert!(flt.intersects(&props(Some(b"a"), Some(b"bzz"))));
        assert!(flt.intersects(&props(Some(b"a"), Some(b"b"))));
        assert!(!flt.intersects(&props(Some(b"zzz"), Some(b"zzzz"))));
        assert!(!flt.intersects(&props(Some(b"ap"), Some(b"aozz"))));
        assert!(flt.intersects(&props(None, None)));
        // Empty prefix overlaps everything.
        let empty = PrefixFilter::default().filter();
        assert!(empty.intersects(&props(Some(b"x"), Some(b"y"))));
    }

    #[test]
    fn collector_callbacks() {
        use std::sync::Mutex;
        let seen = Arc::new(Mutex::new(Vec::<Vec<u8>>::new()));
        let s2 = seen.clone();
        let collector = BlockPropertyCollector {
            name: "test".into(),
            on_add: Some(Arc::new(move |k, _v| {
                s2.lock().unwrap().push(k.to_vec());
                Ok(())
            })),
            on_finish: Some(Arc::new(|| Ok(b"blob".to_vec()))),
            on_reset: None,
        };
        assert_eq!(collector.name(), "test");
        collector.add(b"a", b"1").unwrap();
        assert_eq!(collector.finish().unwrap(), b"blob");
        assert_eq!(collector.finish_blob().unwrap(), b"blob");
        assert_eq!(&*seen.lock().unwrap(), &[b"a".to_vec()]);
        collector.reset();
    }
}
