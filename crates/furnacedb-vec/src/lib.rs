//! FurnaceDB vector package: canonical vector codec, distance metrics, scalar
//! quantization (SQ8), and pure IVF vector-index layout, training and
//! assignment.
//!
//! Canonical bytes are `dims u16 LE ++ dims x f32 LE`. Every stored vector,
//! query literal, and index payload uses exactly this layout, so equality is
//! byte equality and cross-module handoffs never re-interpret floats.
//!
//! Strictness rules (fail loud, never silent):
//! - dims must be in `1..=MAX_DIMS` (caps worst-case allocation at 16 KiB).
//! - only finite floats are encodable (NaN/Inf are rejected at parse AND
//!   encode). Structural decoding accepts any float bit pattern, matching the
//!   Go/Zig reference implementations.
//! - distance operands must share dims, else [`Error::DimensionMismatch`].
//! - truncated or garbage bytes decode to [`Error::Corruption`], never panic.
//! - cosine with a zero-norm operand is [`Error::ZeroNorm`], never a silent 0.
//!
//! 对应 Zig: `src/vec/vec_codec.zig`, `src/vec/vec_index.zig`
//! 对应 Go: `vec/vec_codec.go`, `vec/vec_index.go`, `vec/doc.go`

#![forbid(unsafe_code)]

mod codec;
mod error;
mod index;

pub use codec::{
    check_dims, cosine, decode, decode_view, distance, encode, encoded_len, l2_sq, neg_inner,
    parse_metric, parse_quant, parse_text, sq8_decode, sq8_decode_view, sq8_encode, Decoded,
    Metric, Quant, Sq8Decoded, MAX_DIMS,
};
pub use error::{Error, Result};
pub use index::{
    assign, centroids_key, decode_centroids, encode_centroids, nearest_lists, posting_family,
    posting_key, posting_prefix, train, SplitMix64, MAX_LISTS, NULL_LIST, TRAIN_SEED, VEC_PFX,
};

#[cfg(test)]
mod tests;
