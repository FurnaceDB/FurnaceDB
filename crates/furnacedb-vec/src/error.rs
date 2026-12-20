//! Error type for the FurnaceDB vector package.
//!
//! The variants mirror the Go sentinel errors and Zig error names used by the
//! codec and IVF helpers.
//!
//! 对应 Zig: `src/vec/vec_codec.zig` / `src/vec/vec_index.zig` error sets
//! 对应 Go: `vec/vec_codec.go` sentinel errors and `vec/vec_index.go` `ErrBadVectorIndex`

use std::fmt;

/// Vector package errors.
///
/// 对应 Zig: `error.Corruption`, `error.DimensionMismatch`, ... in
/// `src/vec/vec_codec.zig` / `src/vec/vec_index.zig`
/// 对应 Go: sentinel `Err*` values in `vec/vec_codec.go` and `vec/vec_index.go`
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Error {
    /// Truncated, overlong, or structurally invalid canonical bytes, centroid
    /// images, or SQ8 images.
    ///
    /// 对应 Zig: `error.Corruption`; 对应 Go: `vec.ErrCorruption`
    Corruption,
    /// Distance operands, centroid rows, or vector literals whose dimensions
    /// disagree with the expectation.
    ///
    /// 对应 Zig: `error.DimensionMismatch`; 对应 Go: `vec.ErrDimensionMismatch`
    DimensionMismatch,
    /// A cosine distance with a zero-norm operand.
    ///
    /// 对应 Zig: `error.ZeroNorm`; 对应 Go: `vec.ErrZeroNorm`
    ZeroNorm,
    /// A vector whose dimension count is outside `1..=MAX_DIMS`, or a
    /// malformed text literal.
    ///
    /// 对应 Zig: `error.BadVector`; 对应 Go: `vec.ErrBadVector`
    BadVector,
    /// A NaN or infinite float where only finite values are encodable.
    ///
    /// 对应 Zig: `error.NonFinite`; 对应 Go: `vec.ErrNonFinite`
    NonFinite,
    /// Invalid IVF index training parameters (lists or dims outside their
    /// allowed ranges).
    ///
    /// 对应 Zig: `error.BadVectorIndex`; 对应 Go: `vec.ErrBadVectorIndex`
    BadVectorIndex,
    /// An out-of-range metric tag/value.
    ///
    /// 对应 Zig: unrepresentable enum value; 对应 Go: `vec.ErrInvalidMetric`
    InvalidMetric,
    /// An out-of-range quantization tag/value.
    ///
    /// 对应 Zig: unrepresentable enum value; 对应 Go: `vec.ErrInvalidQuant`
    InvalidQuant,
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Error::Corruption => "vec: corruption",
            Error::DimensionMismatch => "vec: dimension mismatch",
            Error::ZeroNorm => "vec: zero norm",
            Error::BadVector => "vec: bad vector",
            Error::NonFinite => "vec: non-finite float",
            Error::BadVectorIndex => "vec: bad vector index",
            Error::InvalidMetric => "vec: invalid metric",
            Error::InvalidQuant => "vec: invalid quantization",
        })
    }
}

impl std::error::Error for Error {}

/// Convenience result alias for vector operations.
///
/// 对应 Zig: error union return types; 对应 Go: `(T, error)` returns
pub type Result<T> = std::result::Result<T, Error>;
