//! Manifest metadata types: format versions, file spans and overlap checks.

use std::cmp::Ordering;

use crate::keys::{compare_user, decode_internal_parts, SequenceNum};

/// Pebble-style format major version (monotonic subset).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Default)]
pub enum FormatMajorVersion {
    MostCompatible,
    Versioned,
    SetWithDelete,
    RangeKeys,
    ValueBlocks,
    #[default]
    FlushableIngest,
    VirtualSStables,
    ColumnarBlocks,
    /// Unknown version preserved from disk/options.
    Unknown(u64),
}

impl FormatMajorVersion {
    pub const MOST_COMPATIBLE: u64 = 1;
    pub const VERSIONED: u64 = 3;
    pub const SET_WITH_DELETE: u64 = 4;
    pub const RANGE_KEYS: u64 = 8;
    pub const VALUE_BLOCKS: u64 = 12;
    pub const FLUSHABLE_INGEST: u64 = 13;
    pub const VIRTUAL_SSTABLES: u64 = 16;
    pub const COLUMNAR_BLOCKS: u64 = 19;

    /// Readable name matching the Go implementation (CLI-compatible).
    pub fn name(self) -> &'static str {
        match self {
            FormatMajorVersion::MostCompatible => "FormatMostCompatible",
            FormatMajorVersion::Versioned => "FormatVersioned",
            FormatMajorVersion::SetWithDelete => "FormatSetWithDelete",
            FormatMajorVersion::RangeKeys => "FormatRangeKeys",
            FormatMajorVersion::ValueBlocks => "FormatSSTableValueBlocks",
            FormatMajorVersion::FlushableIngest => "FormatFlushableIngest",
            FormatMajorVersion::VirtualSStables => "FormatVirtualSSTables",
            FormatMajorVersion::ColumnarBlocks => "FormatColumnarBlocks",
            FormatMajorVersion::Unknown(_) => "Unknown",
        }
    }

    /// Numeric wire value.
    pub fn as_u64(self) -> u64 {
        match self {
            FormatMajorVersion::MostCompatible => Self::MOST_COMPATIBLE,
            FormatMajorVersion::Versioned => Self::VERSIONED,
            FormatMajorVersion::SetWithDelete => Self::SET_WITH_DELETE,
            FormatMajorVersion::RangeKeys => Self::RANGE_KEYS,
            FormatMajorVersion::ValueBlocks => Self::VALUE_BLOCKS,
            FormatMajorVersion::FlushableIngest => Self::FLUSHABLE_INGEST,
            FormatMajorVersion::VirtualSStables => Self::VIRTUAL_SSTABLES,
            FormatMajorVersion::ColumnarBlocks => Self::COLUMNAR_BLOCKS,
            FormatMajorVersion::Unknown(v) => v,
        }
    }

    /// Decode a numeric wire value, preserving unknown versions.
    pub fn from_u64(v: u64) -> Self {
        match v {
            Self::MOST_COMPATIBLE => FormatMajorVersion::MostCompatible,
            Self::VERSIONED => FormatMajorVersion::Versioned,
            Self::SET_WITH_DELETE => FormatMajorVersion::SetWithDelete,
            Self::RANGE_KEYS => FormatMajorVersion::RangeKeys,
            Self::VALUE_BLOCKS => FormatMajorVersion::ValueBlocks,
            Self::FLUSHABLE_INGEST => FormatMajorVersion::FlushableIngest,
            Self::VIRTUAL_SSTABLES => FormatMajorVersion::VirtualSStables,
            Self::COLUMNAR_BLOCKS => FormatMajorVersion::ColumnarBlocks,
            other => FormatMajorVersion::Unknown(other),
        }
    }
}

impl std::fmt::Display for FormatMajorVersion {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.name())
    }
}

impl PartialOrd for FormatMajorVersion {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for FormatMajorVersion {
    fn cmp(&self, other: &Self) -> Ordering {
        self.as_u64().cmp(&other.as_u64())
    }
}

/// Metadata for one SST table file.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct FileMeta {
    pub file_num: u64,
    pub size: u64,
    pub smallest_enc: Vec<u8>,
    pub largest_enc: Vec<u8>,
    pub smallest_seq: SequenceNum,
    pub largest_seq: SequenceNum,
}

impl FileMeta {
    /// Construct metadata copying the boundary keys.
    pub fn new(
        file_num: u64,
        size: u64,
        smallest_enc: &[u8],
        largest_enc: &[u8],
        smallest_seq: SequenceNum,
        largest_seq: SequenceNum,
    ) -> Self {
        FileMeta {
            file_num,
            size,
            smallest_enc: smallest_enc.to_vec(),
            largest_enc: largest_enc.to_vec(),
            smallest_seq,
            largest_seq,
        }
    }

    /// Whether this table's encoded span overlaps `[smallest_enc, largest_enc]`
    /// by user-key ordering.
    pub fn overlaps(&self, smallest_enc: &[u8], largest_enc: &[u8]) -> bool {
        overlaps_user(
            &self.smallest_enc,
            &self.largest_enc,
            smallest_enc,
            largest_enc,
        )
    }
}

/// Whether two encoded spans overlap by user key; fails open on decode errors.
pub fn overlaps_user(a_small: &[u8], a_large: &[u8], b_small: &[u8], b_large: &[u8]) -> bool {
    let Ok((as_user, _, _)) = decode_internal_parts(a_small) else {
        return true;
    };
    let Ok((al_user, _, _)) = decode_internal_parts(a_large) else {
        return true;
    };
    let Ok((bs_user, _, _)) = decode_internal_parts(b_small) else {
        return true;
    };
    let Ok((bl_user, _, _)) = decode_internal_parts(b_large) else {
        return true;
    };
    if compare_user(al_user, bs_user).is_lt() {
        return false;
    }
    if compare_user(bl_user, as_user).is_lt() {
        return false;
    }
    true
}
