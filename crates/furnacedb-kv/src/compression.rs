//! Block compression codec selection.
//!
//! 对应 Zig: `src/kv/compression.zig`；对应 Go: `kv/compression.go`。

use crate::errors::{Error, Result};
use crate::lz4::{lz4_decode, lz4_encode};
use crate::snappy::{snappy_decode, snappy_encode};
use crate::zstd::{zstd_available, zstd_decode, zstd_encode_level};

/// Block compression codec; tag bytes match the SST block trailer.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Default, Hash)]
pub enum Compression {
    #[default]
    None,
    Snappy,
    Zstd,
    Lz4,
}

impl Compression {
    /// Human-readable codec name.
    pub fn name(self) -> &'static str {
        match self {
            Compression::None => "NoCompression",
            Compression::Snappy => "Snappy",
            Compression::Zstd => "Zstd",
            Compression::Lz4 => "LZ4",
        }
    }

    /// Whether this codec is available in the current build.
    pub fn is_supported(self) -> bool {
        match self {
            Compression::None | Compression::Snappy | Compression::Lz4 => true,
            Compression::Zstd => zstd_available(),
        }
    }

    /// Block trailer tag byte.
    pub fn to_u8(self) -> u8 {
        match self {
            Compression::None => 0,
            Compression::Snappy => 1,
            Compression::Zstd => 2,
            Compression::Lz4 => 3,
        }
    }

    /// Parse a trailer tag byte; unknown values map to `None` (callers should
    /// validate the raw byte first).
    pub fn from_u8(v: u8) -> Compression {
        match v {
            0 => Compression::None,
            1 => Compression::Snappy,
            2 => Compression::Zstd,
            3 => Compression::Lz4,
            _ => Compression::None,
        }
    }

    /// Compress with the codec's default level (zstd level 3).
    pub fn compress(self, input: &[u8]) -> Result<Vec<u8>> {
        compress(self, input)
    }

    /// Compress with an explicit zstd level.
    pub fn compress_level(self, input: &[u8], zstd_level: i32) -> Result<Vec<u8>> {
        compress_level(self, input, zstd_level)
    }

    /// Decompress block data.
    pub fn decompress(self, input: &[u8]) -> Result<Vec<u8>> {
        decompress(self, input)
    }
}

/// Compress a block with the default zstd level 3.
pub fn compress(c: Compression, input: &[u8]) -> Result<Vec<u8>> {
    compress_level(c, input, 3)
}

/// Compress a block with an explicit zstd level (clamped to `[1, 22]`).
pub fn compress_level(c: Compression, input: &[u8], zstd_level: i32) -> Result<Vec<u8>> {
    match c {
        Compression::None => Ok(input.to_vec()),
        Compression::Snappy => Ok(snappy_encode(input)),
        Compression::Lz4 => Ok(lz4_encode(input)),
        Compression::Zstd => zstd_encode_level(input, zstd_level),
    }
}

/// Decompress a block with the selected codec.
pub fn decompress(c: Compression, input: &[u8]) -> Result<Vec<u8>> {
    match c {
        Compression::None => Ok(input.to_vec()),
        Compression::Snappy => snappy_decode(input),
        Compression::Lz4 => lz4_decode(input),
        Compression::Zstd => zstd_decode(input),
    }
}

/// Legacy helper mirroring Go's error for unknown codec tags.
pub fn unsupported_compression() -> Error {
    Error::UnsupportedCompression
}

#[cfg(test)]
mod tests;
