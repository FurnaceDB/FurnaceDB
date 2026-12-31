//! Metadata-only SST/level observation for SQL system views.
//!
//! Everything here reads manifest `FileMeta` plus the optional `.sst.stats`
//! sidecar; no SST data block is opened, cached or decoded.

use std::fs;

use crate::errors::Result;
use crate::keys::decode_internal_parts;
use crate::manifest::NUM_LEVELS;
use crate::options::{LevelInfo, PartInfo};

use super::helpers::sst_stats_path;
use super::stats::load_sst_stats;
use super::{DbInner, DB};

impl DbInner {
    fn parts_locked(&self) -> Result<Vec<PartInfo>> {
        self.check_open()?;
        let mut out = Vec::new();
        for (level, files) in self.version.levels.iter().enumerate() {
            for fm in files {
                let stats = load_sst_stats(&self.dirname, fm);
                let stats_bytes = if stats.is_some() {
                    fs::metadata(sst_stats_path(&self.dirname, fm.file_num))
                        .ok()
                        .map(|m| m.len())
                } else {
                    None
                };
                let (smallest_user, largest_user) = match (
                    decode_internal_parts(&fm.smallest_enc),
                    decode_internal_parts(&fm.largest_enc),
                ) {
                    (Ok((lo, _, _)), Ok((hi, _, _))) => (Some(lo.to_vec()), Some(hi.to_vec())),
                    _ => (None, None),
                };
                out.push(PartInfo {
                    file_num: fm.file_num,
                    level,
                    size_bytes: fm.size,
                    num_entries: stats.as_ref().map(|s| s.summary.num_entries),
                    num_blocks: stats.as_ref().map(|s| s.summary.num_blocks),
                    stats_bytes,
                    smallest_user,
                    largest_user,
                    smallest_seq: Some(fm.smallest_seq),
                    largest_seq: Some(fm.largest_seq),
                });
            }
        }
        Ok(out)
    }

    fn level_infos_locked(&self) -> Vec<LevelInfo> {
        (0..NUM_LEVELS)
            .map(|level| LevelInfo {
                level,
                num_files: self.version.levels.get(level).map_or(0, |v| v.len() as u64),
                size_bytes: self.version.level_size(level),
            })
            .collect()
    }
}

impl DB {
    /// Returns metadata-only descriptors for every live SST in manifest order.
    pub fn parts(&self) -> Result<Vec<PartInfo>> {
        self.run(|g| g.parts_locked())
    }

    /// Returns the fixed-length per-level file/byte summary (all levels).
    pub fn level_infos(&self) -> Vec<LevelInfo> {
        self.run_plain(|g| g.level_infos_locked())
    }
}
