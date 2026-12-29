//! Eager iterator backend: sort/fold a borrowed entry batch into visible items.

use std::cmp::Ordering;

use crate::errors::{Error, Result};
use crate::keys::{compare_encoded, compare_user, decode_internal_parts, Kind, MAX_SEQUENCE_NUM};
use crate::merge_iter::OwnedEntry;
use crate::merger::DEFAULT_MERGER;

use super::{BorrowedEntry, IterOptions};

#[derive(Clone, Debug)]
struct VisibleItem {
    user_key: Vec<u8>,
    value: Vec<u8>,
}

#[derive(Clone)]
pub(super) struct EagerState {
    items: Vec<VisibleItem>,
    pos: usize,
    pub(super) valid: bool,
    opts: IterOptions,
}

impl EagerState {
    pub(super) fn seek_to_first(&mut self) {
        self.pos = 0;
        self.valid = !self.items.is_empty();
    }

    pub(super) fn seek_to_last(&mut self) {
        if self.items.is_empty() {
            self.valid = false;
            return;
        }
        self.pos = self.items.len() - 1;
        self.valid = true;
    }

    pub(super) fn seek_ge(&mut self, target: &[u8]) {
        let mut lo = 0usize;
        let mut hi = self.items.len();
        while lo < hi {
            let mid = (lo + hi) / 2;
            if compare_user(&self.items[mid].user_key, target) == Ordering::Less {
                lo = mid + 1;
            } else {
                hi = mid;
            }
        }
        self.pos = lo;
        self.valid = lo < self.items.len();
    }

    pub(super) fn seek_lt(&mut self, target: &[u8]) {
        let mut lo = 0usize;
        let mut hi = self.items.len();
        while lo < hi {
            let mid = (lo + hi) / 2;
            if compare_user(&self.items[mid].user_key, target) == Ordering::Less {
                lo = mid + 1;
            } else {
                hi = mid;
            }
        }
        if lo == 0 {
            self.valid = false;
            return;
        }
        self.pos = lo - 1;
        self.valid = true;
    }

    pub(super) fn set_bounds(&mut self, lower: Option<&[u8]>, upper: Option<&[u8]>) {
        self.opts.lower = lower.map(|b| b.to_vec());
        self.opts.upper = upper.map(|b| b.to_vec());
        let mut w = 0usize;
        for i in 0..self.items.len() {
            let keep = {
                let v = &self.items[i];
                let low_ok = lower.is_none_or(|l| compare_user(&v.user_key, l) != Ordering::Less);
                let up_ok = upper.is_none_or(|u| compare_user(&v.user_key, u) == Ordering::Less);
                low_ok && up_ok
            };
            if keep {
                if w != i {
                    let v = self.items[i].clone();
                    self.items[w] = v;
                }
                w += 1;
            }
        }
        self.items.truncate(w);
        self.pos = 0;
        self.valid = false;
    }

    pub(super) fn next(&mut self) {
        if !self.valid {
            return;
        }
        self.pos += 1;
        if self.pos >= self.items.len() {
            self.valid = false;
        }
    }

    pub(super) fn prev(&mut self) {
        if !self.valid {
            return;
        }
        if self.pos == 0 {
            self.valid = false;
            return;
        }
        self.pos -= 1;
    }

    pub(super) fn key(&self) -> &[u8] {
        if !self.valid || self.pos >= self.items.len() {
            return &[];
        }
        &self.items[self.pos].user_key
    }

    pub(super) fn value(&self) -> &[u8] {
        if !self.valid || self.pos >= self.items.len() {
            return &[];
        }
        &self.items[self.pos].value
    }
}

pub(super) fn new_eager_state(
    borrowed: Vec<BorrowedEntry>,
    mut opts: IterOptions,
) -> Result<EagerState> {
    let snapshot = opts.snapshot.unwrap_or(MAX_SEQUENCE_NUM);
    let merger = opts.merger.unwrap_or(DEFAULT_MERGER);
    let mut owned: Vec<OwnedEntry> = borrowed
        .into_iter()
        .map(|be| OwnedEntry {
            enc_key: be.enc_key,
            value: be.value,
        })
        .collect();
    owned.sort_by(|a, b| compare_encoded(&a.enc_key, &b.enc_key));

    let mut vis: Vec<VisibleItem> = Vec::new();
    let mut i = 0usize;
    while i < owned.len() {
        let (uk, _, _) = decode_internal_parts(&owned[i].enc_key).map_err(|_| Error::Corruption)?;
        let mut in_bounds = true;
        if let Some(lo) = &opts.lower {
            if compare_user(uk, lo) == Ordering::Less {
                in_bounds = false;
            }
        }
        if let Some(up) = &opts.upper {
            if compare_user(uk, up) != Ordering::Less {
                in_bounds = false;
            }
        }
        if let Some(pfx) = &opts.prefix {
            if !uk.starts_with(pfx) {
                in_bounds = false;
            }
        }
        if let Some(f) = &opts.table_filter {
            if !f(uk) {
                in_bounds = false;
            }
        }
        let uk_owned = uk.to_vec();
        let mut j = i;
        while j < owned.len() {
            let (uj, _, _) =
                decode_internal_parts(&owned[j].enc_key).map_err(|_| Error::Corruption)?;
            if uj != uk {
                break;
            }
            j += 1;
        }
        if in_bounds {
            let mut merge_parts: Vec<Vec<u8>> = Vec::new();
            let mut resolved_del = false;
            let mut k = i;
            while k < j {
                let (_, seq, kind) =
                    decode_internal_parts(&owned[k].enc_key).map_err(|_| Error::Corruption)?;
                if seq > snapshot {
                    k += 1;
                    continue;
                }
                match kind {
                    Kind::SET => {
                        let base = owned[k].value.clone();
                        if let Some(out) = merger.assemble(Some(&base), &merge_parts)? {
                            vis.push(VisibleItem {
                                user_key: uk_owned.clone(),
                                value: out,
                            });
                        }
                        k = j;
                    }
                    Kind::MERGE => {
                        merge_parts.push(owned[k].value.clone());
                        k += 1;
                    }
                    Kind::DEL | Kind::SINGLE_DEL | Kind::DELETE_SIZED => {
                        resolved_del = true;
                        break;
                    }
                    _ => {
                        k += 1;
                    }
                }
            }
            if !merge_parts.is_empty() && !resolved_del {
                let mut has_terminator = false;
                for entry in &owned[i..j] {
                    let (_, seq, kind) =
                        decode_internal_parts(&entry.enc_key).map_err(|_| Error::Corruption)?;
                    if seq > snapshot {
                        continue;
                    }
                    if matches!(
                        kind,
                        Kind::SET | Kind::DEL | Kind::SINGLE_DEL | Kind::DELETE_SIZED
                    ) {
                        has_terminator = true;
                        break;
                    }
                }
                if !has_terminator {
                    let out = merger.assemble(None, &merge_parts)?;
                    if let Some(out) = out {
                        vis.push(VisibleItem {
                            user_key: uk_owned.clone(),
                            value: out,
                        });
                    }
                }
            }
        }
        i = j;
    }
    // IterOptions fields are retained for clone/set_bounds compatibility.
    opts.snapshot = Some(snapshot);
    let valid = !vis.is_empty();
    Ok(EagerState {
        items: vis,
        pos: 0,
        valid,
        opts,
    })
}
