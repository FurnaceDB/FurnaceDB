//! Streaming compaction builders and snapshot-aware GC helpers.
//!
//! 对应 Zig: `src/kv/compaction.zig`；对应 Go: `kv/compaction.go`。

use crate::compression::Compression;
use crate::errors::{Error, Result};
use crate::keys::{compare_user, decode_internal_parts, Kind, SequenceNum, MAX_SEQUENCE_NUM};
use crate::sstable::TableBuilder;

/// One compaction entry (internal key + value).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Entry {
    pub enc: Vec<u8>,
    pub val: Vec<u8>,
}

/// Alias matching the Zig `CompactEntry` name.
pub type CompactEntry = Entry;

/// Built SST file image plus boundary metadata.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct BuiltFile {
    pub bytes: Vec<u8>,
    pub smallest: Vec<u8>,
    pub largest: Vec<u8>,
    pub sseq: SequenceNum,
    pub lseq: SequenceNum,
}

/// Table-building roll parameters.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct BuildOptions {
    pub block_size: usize,
    pub compression: Compression,
    pub zstd_level: i32,
    pub target_file_size: usize,
}

impl BuildOptions {
    /// Project to table-builder options; level stays raw and is clamped at
    /// encode time (consistent with flushes).
    pub fn to_builder_options(&self) -> (usize, i32) {
        (self.block_size, self.zstd_level)
    }
}

/// Callback receiving each rolled SST file (error aborts the build).
pub type EmitFunc = Box<dyn FnMut(BuiltFile) -> Result<()>>;

/// Incremental SST output pipeline: only one [`TableBuilder`] is open at a
/// time; when `target_file_size` is reached it finishes and emits.
pub struct FileRoller {
    opts: BuildOptions,
    emit: Option<EmitFunc>,
    builder: Option<TableBuilder>,
    cur_size: usize,
    first_in_file: bool,
    file_small: Vec<u8>,
    file_large: Vec<u8>,
    file_sseq: SequenceNum,
    file_lseq: SequenceNum,
}

impl FileRoller {
    /// Create a rolling output with an emit callback.
    pub fn new<F>(opts: BuildOptions, emit: F) -> Self
    where
        F: FnMut(BuiltFile) -> Result<()> + 'static,
    {
        FileRoller {
            opts,
            emit: Some(Box::new(emit)),
            builder: None,
            cur_size: 0,
            first_in_file: true,
            file_small: Vec::new(),
            file_large: Vec::new(),
            file_sseq: MAX_SEQUENCE_NUM,
            file_lseq: 0,
        }
    }

    /// Create a rolling output without an emit callback.
    pub fn new_no_emit(opts: BuildOptions) -> Self {
        FileRoller {
            opts,
            emit: None,
            builder: None,
            cur_size: 0,
            first_in_file: true,
            file_small: Vec::new(),
            file_large: Vec::new(),
            file_sseq: MAX_SEQUENCE_NUM,
            file_lseq: 0,
        }
    }

    fn roll_file(&mut self) -> Result<()> {
        let Some(builder) = self.builder.as_mut() else {
            return Ok(());
        };
        let fb = builder.finish()?;
        self.builder = None;
        let built = BuiltFile {
            bytes: fb,
            smallest: std::mem::take(&mut self.file_small),
            largest: std::mem::take(&mut self.file_large),
            sseq: self.file_sseq,
            lseq: self.file_lseq,
        };
        self.cur_size = 0;
        self.first_in_file = true;
        self.file_sseq = MAX_SEQUENCE_NUM;
        self.file_lseq = 0;
        if let Some(emit) = self.emit.as_mut() {
            return emit(built);
        }
        Ok(())
    }

    /// Append one entry in internal-key order; rolls when size threshold hits.
    pub fn add(&mut self, enc_key: &[u8], value: &[u8]) -> Result<()> {
        if self.builder.is_none() {
            let (bs, lvl) = self.opts.to_builder_options();
            self.builder = Some(TableBuilder::with_level(bs, self.opts.compression, lvl));
        }
        if let Some(b) = self.builder.as_mut() {
            b.add(enc_key, value)?;
        }
        self.cur_size += enc_key.len() + value.len();
        let (_, seq, _) = decode_internal_parts(enc_key).map_err(|_| Error::Corruption)?;
        if self.first_in_file {
            self.file_small = enc_key.to_vec();
            self.file_sseq = seq;
            self.first_in_file = false;
        }
        self.file_large.clear();
        self.file_large.extend_from_slice(enc_key);
        if seq < self.file_sseq {
            self.file_sseq = seq;
        }
        if seq > self.file_lseq {
            self.file_lseq = seq;
        }
        if self.opts.target_file_size == 0 || self.cur_size >= self.opts.target_file_size {
            return self.roll_file();
        }
        Ok(())
    }

    /// Flush the final non-full file, if any entries were added.
    pub fn finish(&mut self) -> Result<()> {
        if !self.first_in_file {
            return self.roll_file();
        }
        Ok(())
    }
}

/// Create a rolling output with an emit callback.
pub fn new_file_roller<F>(opts: BuildOptions, emit: F) -> FileRoller
where
    F: FnMut(BuiltFile) -> Result<()> + 'static,
{
    FileRoller::new(opts, emit)
}

/// Build size-rolled SST file images from the kept indices of `owned`.
pub fn build_chunk_files(
    opts: BuildOptions,
    owned: &[Entry],
    kept: &[usize],
) -> Result<Vec<BuiltFile>> {
    if kept.is_empty() {
        return Ok(Vec::new());
    }
    let collected = std::rc::Rc::new(std::cell::RefCell::new(Vec::<BuiltFile>::new()));
    let collected2 = collected.clone();
    let mut roller = FileRoller::new(opts, move |f| {
        collected2.borrow_mut().push(f);
        Ok(())
    });
    for &idx in kept {
        let e = owned.get(idx).ok_or(Error::Corruption)?;
        roller.add(&e.enc, &e.val)?;
    }
    roller.finish()?;
    let files = collected.borrow().clone();
    Ok(files)
}

/// Split sorted survivor indices into at most `parts` contiguous chunks,
/// snapping cut points forward to user-key boundaries (no user group spans
/// chunks). Returns offsets starting at `0` and ending at `kept.len()`.
pub fn chunk_bounds(owned: &[Entry], kept: &[usize], parts: usize) -> Vec<usize> {
    let mut bounds = vec![0usize];
    let mut want = parts;
    if want > kept.len() {
        want = kept.len();
    }
    if want < 1 {
        want = 1;
    }
    for c in 1..want {
        let mut pos = (kept.len() * c) / want;
        while pos < kept.len() {
            let cur = owned
                .get(kept[pos])
                .and_then(|e| decode_internal_parts(&e.enc).ok());
            let prev = owned
                .get(kept[pos.wrapping_sub(1)])
                .and_then(|e| decode_internal_parts(&e.enc).ok());
            match (cur, prev) {
                (Some((cu, _, _)), Some((pu, _, _))) => {
                    if compare_user(cu, pu).is_ne() {
                        break;
                    }
                }
                _ => break,
            }
            pos += 1;
        }
        if pos < kept.len() && bounds.last() != Some(&pos) {
            bounds.push(pos);
        }
    }
    if bounds.last() != Some(&kept.len()) {
        bounds.push(kept.len());
    }
    bounds
}

/// Snapshot-aware GC for one user-key version group `[i, j)`.
pub fn gc_group_with_snap(
    owned: &[Entry],
    kept_idx: &mut Vec<usize>,
    i: usize,
    j: usize,
    oldest: SequenceNum,
) -> Result<()> {
    if i > j || j > owned.len() {
        return Err(Error::Corruption);
    }
    let mut k = i;
    while k < j {
        let (_, seq, _) = decode_internal_parts(&owned[k].enc).map_err(|_| Error::Corruption)?;
        if seq <= oldest {
            break;
        }
        k += 1;
    }
    for t in i..k {
        kept_idx.push(t);
    }
    let mut t = k;
    while t < j {
        let (_, _, kind) = decode_internal_parts(&owned[t].enc).map_err(|_| Error::Corruption)?;
        match kind {
            Kind::MERGE => {
                t += 1;
                continue;
            }
            Kind::SET | Kind::DEL | Kind::SINGLE_DEL | Kind::DELETE_SIZED => break,
            _ => {
                t += 1;
                continue;
            }
        }
    }
    if t >= j {
        for x in k..j {
            kept_idx.push(x);
        }
    } else {
        let (_, _, kind) = decode_internal_parts(&owned[t].enc).map_err(|_| Error::Corruption)?;
        if matches!(kind, Kind::DEL | Kind::SINGLE_DEL | Kind::DELETE_SIZED) {
            kept_idx.push(t);
        } else {
            for x in k..=t {
                kept_idx.push(x);
            }
        }
    }
    Ok(())
}

/// GC for one user-key version group without snapshots.
pub fn gc_group_no_snaps(
    owned: &[Entry],
    kept_idx: &mut Vec<usize>,
    i: usize,
    j: usize,
) -> Result<()> {
    if i > j || j > owned.len() {
        return Err(Error::Corruption);
    }
    let mut t = i;
    while t < j {
        let (_, _, kind) = decode_internal_parts(&owned[t].enc).map_err(|_| Error::Corruption)?;
        match kind {
            Kind::MERGE => {
                t += 1;
                continue;
            }
            Kind::SET | Kind::DEL | Kind::SINGLE_DEL | Kind::DELETE_SIZED => break,
            _ => {
                t += 1;
                continue;
            }
        }
    }
    if t >= j {
        for k in i..j {
            kept_idx.push(k);
        }
    } else {
        let (_, _, kind) = decode_internal_parts(&owned[t].enc).map_err(|_| Error::Corruption)?;
        if matches!(kind, Kind::DEL | Kind::SINGLE_DEL | Kind::DELETE_SIZED) {
            kept_idx.push(t);
        } else {
            for k in i..=t {
                kept_idx.push(k);
            }
        }
    }
    Ok(())
}

/// Alias matching Go's `GcGroupWithSnapFree` helper.
pub fn gc_group_with_snap_free(
    owned: &[Entry],
    kept_idx: &mut Vec<usize>,
    i: usize,
    j: usize,
    oldest: SequenceNum,
) -> Result<()> {
    gc_group_with_snap(owned, kept_idx, i, j, oldest)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::keys::{encode_key, Kind};

    fn mk(kind: Kind, seq: SequenceNum) -> Entry {
        Entry {
            enc: encode_key(b"k", seq, kind),
            val: b"v".to_vec(),
        }
    }

    #[test]
    fn compaction_gc_functions() {
        let entries = vec![mk(Kind::SET, 12), mk(Kind::SET, 8), mk(Kind::SET, 5)];
        let mut kept = Vec::new();
        gc_group_with_snap(&entries, &mut kept, 0, entries.len(), 10).unwrap();
        assert_eq!(kept, vec![0, 1]);

        let entries = vec![mk(Kind::DEL, 9), mk(Kind::SET, 5)];
        let mut kept = Vec::new();
        gc_group_with_snap(&entries, &mut kept, 0, entries.len(), 10).unwrap();
        assert_eq!(kept, vec![0]);

        let entries = vec![mk(Kind::MERGE, 8), mk(Kind::MERGE, 7)];
        let mut kept = Vec::new();
        gc_group_no_snaps(&entries, &mut kept, 0, entries.len()).unwrap();
        assert_eq!(kept, vec![0, 1]);

        // Unknown kinds are non-terminating.
        let entries = vec![mk(Kind(99), 9), mk(Kind::SET, 8), mk(Kind::SET, 7)];
        let mut kept = Vec::new();
        gc_group_no_snaps(&entries, &mut kept, 0, entries.len()).unwrap();
        assert_eq!(kept, vec![0, 1]);
        assert!(gc_group_no_snaps(&entries, &mut Vec::new(), 0, 99).is_err());
    }

    #[test]
    fn build_chunk_files_and_chunk_bounds() {
        let mut owned = Vec::new();
        for i in 0..8u64 {
            owned.push(Entry {
                enc: encode_key(&[b'a' + (i / 2) as u8], 100 - i, Kind::SET),
                val: b"vvvvvv".to_vec(),
            });
        }
        let kept: Vec<usize> = (0..8).collect();
        let opts = BuildOptions {
            block_size: 64,
            compression: Compression::None,
            target_file_size: 16,
            zstd_level: 3,
        };
        let files = build_chunk_files(opts, &owned, &kept).unwrap();
        assert!(files.len() > 1, "expected rolling multiple files");
        for f in &files {
            assert!(!f.bytes.is_empty());
            let (sm, _, _) = decode_internal_parts(&f.smallest).unwrap();
            let (lg, _, _) = decode_internal_parts(&f.largest).unwrap();
            assert!(!compare_user(sm, lg).is_gt());
        }
        let bounds = chunk_bounds(&owned, &kept, 2);
        assert!(bounds.len() >= 2);
        assert_eq!(bounds[0], 0);
        assert_eq!(*bounds.last().unwrap(), kept.len());
        for &p in &bounds[1..bounds.len() - 1] {
            if p == 0 || p >= kept.len() {
                continue;
            }
            let (cu, _, _) = decode_internal_parts(&owned[kept[p]].enc).unwrap();
            let (pu, _, _) = decode_internal_parts(&owned[kept[p - 1]].enc).unwrap();
            assert_ne!(cu, pu, "split inside user group at {p}");
        }
        // Empty kept produces no files.
        assert!(build_chunk_files(opts, &owned, &[]).unwrap().is_empty());
    }

    #[test]
    fn zstd_level_zero_projection_is_raw() {
        let (_, lvl) = (BuildOptions {
            zstd_level: 0,
            ..Default::default()
        })
        .to_builder_options();
        assert_eq!(lvl, 0);
        let data = b"compressible".repeat(100);
        let a = crate::zstd::zstd_encode_level(&data, 0).unwrap();
        let b = crate::zstd::zstd_encode_level(&data, 1).unwrap();
        assert_eq!(a, b);
    }
}

#[cfg(test)]
mod chunk_bounds_tests {
    use super::*;
    use crate::keys::{encode_key, Kind};

    #[test]
    fn chunk_bounds_never_duplicates_after_snap() {
        let mut owned = Vec::new();
        for (k, seq) in [("a", 6), ("a", 5), ("a", 4), ("a", 3), ("b", 2), ("c", 1)] {
            owned.push(Entry {
                enc: encode_key(k.as_bytes(), seq, Kind::SET),
                val: vec![1],
            });
        }
        let kept: Vec<usize> = (0..owned.len()).collect();
        let bounds = chunk_bounds(&owned, &kept, 3);
        assert_eq!(bounds, vec![0, 4, 6]);
        for pair in bounds.windows(2) {
            assert!(pair[0] < pair[1], "empty/duplicate chunk: {bounds:?}");
        }
    }
}
