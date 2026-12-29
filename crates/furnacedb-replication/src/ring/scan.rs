//! Shared bounded paged-scan helper with forward-progress validation.

use furnacedb_kv as kv;

use crate::error::{Error, Result};

/// Page size used by full-namespace scans that should not materialize an
/// entire prefix in memory.
pub(crate) const SCAN_PAGE: usize = 1024;

/// Visits every entry under `prefix` in ascending key order using bounded
/// `scan_page` calls. A backend that fails to advance past the cursor is
/// treated as corrupt instead of looping forever.
pub(crate) fn for_each_scanned<F>(store: &dyn kv::KvStore, prefix: &[u8], mut f: F) -> Result<()>
where
    F: FnMut(kv::Kv) -> Result<()>,
{
    let mut after: Option<Vec<u8>> = None;
    loop {
        let page = store.scan_page(prefix, after.as_deref(), SCAN_PAGE)?;
        let Some(last) = page.last().map(|entry| entry.key.clone()) else {
            return Ok(());
        };
        if let Some(prev) = after.as_deref() {
            if last.as_slice() <= prev {
                return Err(Error::Corruption);
            }
        }
        for entry in page {
            f(entry)?;
        }
        after = Some(last);
    }
}
