//! Read-only admin/statistics result types.

/// Per-table summary returned by `DB::sstables`.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct SstableInfo {
    pub file_num: u64,
    pub level: usize,
    pub size_bytes: u64,
    pub num_entries: usize,
    pub smallest_user: Vec<u8>,
    pub largest_user: Vec<u8>,
}

/// Result counters for `DB::check_levels`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct CheckLevelsStats {
    pub levels_checked: usize,
    pub files_checked: usize,
    pub entries_checked: usize,
}

/// Result counters for `DB::ingest_with_stats`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct IngestStats {
    pub files: usize,
    pub bytes: u64,
}
