//! IVF vector-index layout, training, and assignment.
//!
//! One posting list per centroid is stored as LSM-native prefix keys so list
//! scans are plain prefix scans:
//! - `c/<table>/<iname>` centroids image
//! - `p/<table>/<iname>/<list BE u32>/<pkenc>` posting -> rowkey bytes
//!   (`0xFFFFFFFF` is the reserved NULL-vector list)
//!
//! Public API stays in this facade; behavior is split under `index/`:
//! `keys.rs` (key builders/escaping), `centroids.rs` (image codec) and
//! `train.rs` (assignment/nearest/training PRNG).
//!
//! Centroids image: `nlists uvarint ++ dims u16 LE ++ quant u8 ++ payload`.
//! Training is seeded-deterministic (SplitMix64, fixed seed). Empty input
//! yields deterministic pseudo-centroids.
//!
//! 对应 Zig: `src/vec/vec_index.zig`
//! 对应 Go: `vec/vec_index.go`

/// Reserved prefix isolating vector internals from all other keyspaces.
///
/// 对应 Zig: `vec_index.zig::vec_pfx`; 对应 Go: `vec_index.go VecPfx`
pub const VEC_PFX: &[u8] = b"\x00__vec__/";

/// Posting list reserved for NULL-vector rows.
///
/// NULLs have no distance, but the engine sorts NULL first in `ORDER BY`, so
/// an IVF candidate scan must include the null list alongside the nprobe
/// lists; candidates are always re-sorted.
///
/// 对应 Zig: `vec_index.zig::null_list`; 对应 Go: `vec_index.go NullList`
pub const NULL_LIST: u32 = u32::MAX;

/// Fixed training seed: determinism beats randomness here.
///
/// 对应 Zig: `vec_index.zig::train_seed`; 对应 Go: `vec_index.go TrainSeed`
pub const TRAIN_SEED: u64 = 0x5645_4354_4F52_4156;

/// Hard cap on posting lists (key-space sanity + OOM guard).
///
/// 对应 Zig: `vec_index.zig::max_lists`; 对应 Go: `vec_index.go MaxLists`
pub const MAX_LISTS: u32 = 4096;

mod centroids;
mod keys;
mod train;

pub use centroids::{decode_centroids, encode_centroids};
pub use keys::{centroids_key, posting_family, posting_key, posting_prefix};
pub use train::{assign, nearest_lists, train, SplitMix64};
