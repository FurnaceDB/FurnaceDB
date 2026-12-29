//! Zstd wrapper matching the FurnaceDB frame convention.
//!
//! 对应 Zig: `src/kv/zstd.zig`；对应 Go: `kv/zstd.go`。
//!
//! Frame layout: `varint(uncompressed_len) ++ standard zstd frame`.
//! The Rust port uses the `zstd` crate (libzstd); compressed byte streams are
//! not guaranteed byte-identical to Go's pure-Go encoder, but standard frames
//! interoperate both ways. Level 0 clamps to level 1, and decoding is capped
//! at the declared length so hostile frames cannot expand arbitrarily.

use crate::errors::{Error, Result};
use crate::util::append_uvarint;

const ZSTD_MAX_DECODE_BYTES: u64 = 64 << 20;

/// Zstd codec availability (always true when built with the `zstd` crate).
pub fn zstd_available() -> bool {
    true
}

/// Compress `input` with the given level (clamped to `[1, 22]`, where 0 -> 1).
pub fn zstd_encode_level(input: &[u8], level: i32) -> Result<Vec<u8>> {
    let mut out = Vec::new();
    append_uvarint(&mut out, input.len() as u64);
    if input.is_empty() {
        return Ok(out);
    }
    let level = level.clamp(1, 22);
    let frame = zstd::bulk::compress(input, level).map_err(|_| Error::CompressionFailed)?;
    out.extend_from_slice(&frame);
    Ok(out)
}

/// Compress `input` at the default level 3.
pub fn zstd_encode(input: &[u8]) -> Result<Vec<u8>> {
    zstd_encode_level(input, 3)
}

/// Decode a uvarint-prefixed standard zstd frame.
///
/// The output buffer capacity is limited to the declared length, so a tiny
/// hostile frame claiming to expand beyond it fails cleanly with
/// [`Error::Corruption`].
pub fn zstd_decode(input: &[u8]) -> Result<Vec<u8>> {
    let mut want: u64 = 0;
    let mut shift: u32 = 0;
    let mut pos = 0usize;
    loop {
        if pos >= input.len() {
            return Err(Error::Corruption);
        }
        if pos >= 10 {
            return Err(Error::Corruption);
        }
        let b = input[pos];
        pos += 1;
        if shift > 56 {
            return Err(Error::Corruption);
        }
        want |= u64::from(b & 0x7f) << shift;
        if b < 0x80 {
            break;
        }
        shift += 7;
    }
    if want == 0 {
        return Ok(Vec::new());
    }
    if want > ZSTD_MAX_DECODE_BYTES {
        return Err(Error::Corruption);
    }
    if pos >= input.len() {
        return Err(Error::Corruption);
    }
    let want_usize = want as usize;
    let out = zstd::bulk::decompress(&input[pos..], want_usize).map_err(|_| Error::Corruption)?;
    if out.len() != want_usize {
        return Err(Error::Corruption);
    }
    Ok(out)
}

#[cfg(test)]
mod tests;
