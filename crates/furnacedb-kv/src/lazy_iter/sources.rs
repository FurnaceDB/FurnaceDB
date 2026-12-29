//! LazyIterator construction, sources, accessors and cloning.

use super::*;

impl LazyIterator {
    /// Create an empty lazy iterator (sources added separately).
    pub fn new(opts: LazyIterOptions, resolver: Option<ResolveFunc>) -> Self {
        let merger = opts.merger.unwrap_or(DEFAULT_MERGER);
        let (prefix, prefix_hi) = match opts.prefix {
            Some(p) if !p.is_empty() => {
                let hi = prefix_successor(&p);
                (Some(p), hi)
            }
            _ => (None, None),
        };
        LazyIterator {
            merge: MergeIter::new(),
            resolver,
            merger,
            table_filter: opts.table_filter,
            snapshot: opts.snapshot,
            lower: opts.lower,
            upper: opts.upper,
            prefix,
            prefix_hi,
            cur_key: Vec::new(),
            cur_value: Vec::new(),
            valid: false,
            err: None,
        }
    }

    /// Drop all underlying table sources (RAII also closes handles on drop).
    pub fn close(&mut self) {
        self.merge.close();
    }

    /// Add a sorted owned source.
    pub fn add_owned_entries(&mut self, entries: Vec<OwnedEntry>) {
        self.merge.add_owned_entries(entries);
    }

    /// Add an SST source (takes ownership; `Arc<TableReader>` accepted).
    pub fn add_table_reader<R: Into<TableReader>>(&mut self, reader: R) {
        self.merge.add_table_reader(reader);
    }

    /// First deferred error (I/O, bad block, bad blob), if any.
    pub fn err(&self) -> Option<&Error> {
        self.err.as_ref()
    }

    /// Whether the cursor points at a visible key.
    pub fn valid(&self) -> bool {
        self.valid
    }

    /// Current user key (empty slice when invalid).
    pub fn key(&self) -> &[u8] {
        &self.cur_key
    }

    /// Current resolved value (empty slice when invalid or empty value).
    pub fn value(&self) -> &[u8] {
        &self.cur_value
    }

    /// Deep-clone sources and current cursor state.
    pub fn clone_iter(&self) -> Result<LazyIterator> {
        let out_opts = LazyIterOptions {
            snapshot: self.snapshot,
            merger: Some(self.merger),
            lower: self.lower.clone(),
            upper: self.upper.clone(),
            prefix: self.prefix.clone(),
            table_filter: self.table_filter.clone(),
        };
        let mut out = LazyIterator::new(out_opts, self.resolver.clone());
        out.merge = self.merge.try_clone()?;
        out.cur_key = self.cur_key.clone();
        out.cur_value = self.cur_value.clone();
        out.valid = self.valid;
        out.err = self.err.clone();
        Ok(out)
    }
}
