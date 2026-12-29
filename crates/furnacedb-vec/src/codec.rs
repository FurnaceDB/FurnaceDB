//! Canonical vector codec, distance metrics, and scalar quantization (SQ8).
//!
//! Public API stays in this facade; behavior is split under `codec/`:
//! `vector.rs` (byte validation/parsing/distance kernels), `metric.rs`
//! (metric enum/aliases/dispatch), `quant.rs` (quantization mode) and
//! `sq8.rs` (SQ8 encode/decode views).
//!
//! 对应 Zig: `src/vec/vec_codec.zig`
//! 对应 Go: `vec/vec_codec.go`

/// Inclusive dimension cap (4096 x f32 = 16 KiB worst case).
///
/// 对应 Zig: `vec_codec.zig::max_dims`; 对应 Go: `vec_codec.go MaxDims`
pub const MAX_DIMS: usize = 4096;

mod metric;
mod quant;
mod sq8;
mod vector;

pub use metric::{distance, parse_metric, Metric};
pub use quant::{parse_quant, Quant};
pub use sq8::{sq8_decode, sq8_decode_view, sq8_encode, Sq8Decoded};
pub use vector::{
    check_dims, cosine, decode, decode_view, encode, encoded_len, l2_sq, neg_inner, parse_text,
    Decoded,
};
