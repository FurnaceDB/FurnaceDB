//! Lazy iterator options, resolver callback type and bound helpers.

use std::sync::Arc;

use crate::errors::Result;
use crate::iterator::TableFilterFn;
use crate::keys::{encode_trailer, Kind, SequenceNum, MAX_SEQUENCE_NUM, TRAILER_LEN};
use crate::merger::Merger;

/// Callback resolving blob handles to values (provided by the DB).
pub type ResolveFunc = Arc<dyn Fn(&[u8], &[u8], SequenceNum) -> Result<Vec<u8>> + Send + Sync>;

/// Lazy iterator construction options.
#[derive(Clone)]
pub struct LazyIterOptions {
    pub snapshot: SequenceNum,
    pub merger: Option<Merger>,
    pub lower: Option<Vec<u8>>,
    pub upper: Option<Vec<u8>>,
    pub prefix: Option<Vec<u8>>,
    pub table_filter: Option<TableFilterFn>,
    pub block_filter: Option<crate::blockprop::BlockFilterFn>,
}

impl Default for LazyIterOptions {
    fn default() -> Self {
        LazyIterOptions {
            snapshot: MAX_SEQUENCE_NUM,
            merger: None,
            lower: None,
            upper: None,
            prefix: None,
            table_filter: None,
            block_filter: None,
        }
    }
}

pub(super) fn prefix_successor(pfx: &[u8]) -> Option<Vec<u8>> {
    for i in (0..pfx.len()).rev() {
        if pfx[i] != 0xff {
            let mut out = pfx[..=i].to_vec();
            out[i] += 1;
            return Some(out);
        }
    }
    None
}

pub(super) fn make_low_bound(user: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(user.len() + TRAILER_LEN);
    out.extend_from_slice(user);
    let mut tr = [0u8; TRAILER_LEN];
    encode_trailer(&mut tr, MAX_SEQUENCE_NUM, Kind(0xff));
    out.extend_from_slice(&tr);
    out
}
