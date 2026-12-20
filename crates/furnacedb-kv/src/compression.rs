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
mod tests {
    use super::*;
    use crate::errors::Error;

    #[test]
    fn all_codecs_roundtrip() {
        let inputs: Vec<Vec<u8>> = vec![
            vec![],
            b"a".to_vec(),
            b"hello world, hello world".to_vec(),
            b"abcdefgh".repeat(500),
            b"0123456789abcdef".repeat(800),
            (0..5000usize)
                .map(|i| ((i as u32).wrapping_mul(2246822519) >> 11) as u8)
                .collect(),
        ];
        for c in [
            Compression::None,
            Compression::Snappy,
            Compression::Lz4,
            Compression::Zstd,
        ] {
            if !c.is_supported() {
                continue;
            }
            for input in &inputs {
                let enc = compress(c, input).unwrap();
                let dec = decompress(c, &enc).unwrap();
                assert_eq!(&dec, input, "{} roundtrip len={}", c.name(), input.len());
            }
        }
    }

    #[test]
    fn codec_tags_and_names() {
        assert_eq!(Compression::None.to_u8(), 0);
        assert_eq!(Compression::Snappy.to_u8(), 1);
        assert_eq!(Compression::Zstd.to_u8(), 2);
        assert_eq!(Compression::Lz4.to_u8(), 3);
        for c in [
            Compression::None,
            Compression::Snappy,
            Compression::Zstd,
            Compression::Lz4,
        ] {
            assert_eq!(Compression::from_u8(c.to_u8()), c);
            assert!(c.is_supported());
        }
        assert_eq!(Compression::from_u8(200), Compression::None);
        assert_eq!(Compression::None.name(), "NoCompression");
        assert_eq!(Compression::Lz4.name(), "LZ4");
        assert_eq!(decompress(Compression::None, b"x").unwrap(), b"x");
        assert_eq!(compress(Compression::None, b"").unwrap(), Vec::<u8>::new());
        // Unknown tag mapping is only for callers that already validated.
        let _ = Error::UnsupportedCompression;
    }
}
