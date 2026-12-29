//! Resource namespaces, constructors and interval helpers.

use super::mode::LockMode;

/// Resource hierarchy keys. Using explicit namespaces avoids collisions
/// between row keys, table names and catalog metadata.
#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum LockResource {
    Row(Vec<u8>),
    Table(Vec<u8>),
    TableRow {
        table: Vec<u8>,
        key: Vec<u8>,
    },
    /// Half-open key range `[start, end)` within one table; `end == None`
    /// means unbounded above. Used for gap/next-key/predicate locks.
    TableRange {
        table: Vec<u8>,
        start: Vec<u8>,
        end: Option<Vec<u8>>,
    },
    Metadata(Vec<u8>),
}

/// Lexicographic upper bound for all keys starting with `prefix`: increment
/// the last non-0xFF byte. `None` means the prefix is unbounded (e.g. empty or
/// all 0xFF bytes).
pub fn prefix_successor(prefix: &[u8]) -> Option<Vec<u8>> {
    let mut out = prefix.to_vec();
    while let Some(last) = out.pop() {
        if last != 0xFF {
            out.push(last + 1);
            return Some(out);
        }
    }
    None
}

impl LockResource {
    /// Row-resource key for a raw KV key (used by SQL row key / `FOR UPDATE`).
    pub fn row(key: impl Into<Vec<u8>>) -> Self {
        LockResource::Row(key.into())
    }

    /// Table-resource key for a table name.
    pub fn table(table: impl Into<Vec<u8>>) -> Self {
        LockResource::Table(table.into())
    }

    /// Table-scoped row-resource key (used by SQL DML/SELECT locking).
    pub fn table_row(table: impl Into<Vec<u8>>, key: impl Into<Vec<u8>>) -> Self {
        LockResource::TableRow {
            table: table.into(),
            key: key.into(),
        }
    }

    /// Half-open table-scoped key range `[start, end)`.
    pub fn table_range(
        table: impl Into<Vec<u8>>,
        start: impl Into<Vec<u8>>,
        end: Option<Vec<u8>>,
    ) -> Self {
        LockResource::TableRange {
            table: table.into(),
            start: start.into(),
            end,
        }
    }

    /// Prefix range for all keys starting with `prefix` in `table`.
    pub fn table_prefix(table: impl Into<Vec<u8>>, prefix: &[u8]) -> Self {
        LockResource::table_range(table, prefix, prefix_successor(prefix))
    }

    /// Catalog/metadata-resource key for a metadata object name.
    pub fn metadata(name: impl Into<Vec<u8>>) -> Self {
        LockResource::Metadata(name.into())
    }
}

/// Whether a child resource mode needs a table-level intention lock, and in
/// which mode. Direct `acquire_resource_lock(TableRow/TableRange)` callers
/// still conflict with table holders even if they skipped the intention lock.
pub(super) fn required_table_intent(mode: LockMode) -> LockMode {
    match mode {
        LockMode::Shared | LockMode::Update => LockMode::IntentionShared,
        LockMode::Exclusive => LockMode::IntentionExclusive,
        other => other,
    }
}

pub(super) fn range_contains(start: &[u8], end: &Option<Vec<u8>>, key: &[u8]) -> bool {
    key >= start && end.as_deref().is_none_or(|e| key < e)
}

pub(super) fn ranges_overlap(
    a_start: &[u8],
    a_end: &Option<Vec<u8>>,
    b_start: &[u8],
    b_end: &Option<Vec<u8>>,
) -> bool {
    // Empty/inverted half-open ranges contain no keys and overlap nothing.
    if a_end.as_deref().is_some_and(|ae| a_start >= ae)
        || b_end.as_deref().is_some_and(|be| b_start >= be)
    {
        return false;
    }
    let a_before_b_end = b_end.as_deref().is_none_or(|be| a_start < be);
    let b_before_a_end = a_end.as_deref().is_none_or(|ae| b_start < ae);
    a_before_b_end && b_before_a_end
}
