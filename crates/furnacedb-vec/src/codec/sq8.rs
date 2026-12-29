//! Scalar 8-bit centroid quantization codec.

use crate::error::{Error, Result};

use super::{vector::check_dims, MAX_DIMS};

fn min_finite_f32(a: f32, b: f32) -> f32 {
    // Match Go math.Min / Zig @min signed-zero ordering: min(-0, +0) = -0.
    if a == 0.0 && a == b {
        if a.is_sign_negative() {
            a
        } else {
            b
        }
    } else if a < b {
        a
    } else {
        b
    }
}

fn max_finite_f32(a: f32, b: f32) -> f32 {
    // Match Go math.Max / Zig @max signed-zero ordering: max(-0, +0) = +0.
    if a == 0.0 && a == b {
        if a.is_sign_negative() {
            b
        } else {
            a
        }
    } else if a > b {
        a
    } else {
        b
    }
}

/// Encodes floats with scalar quantization:
/// `dims u16 LE ++ min f32 LE ++ scale f32 LE ++ dims x u8`.
///
/// `scale == 0` means a constant vector (all bytes are then 0). Follows the
/// same strictness as [`crate::codec::encode`] (finite-only, dims-checked); finite inputs
/// whose span overflows float32 are rejected with [`Error::NonFinite`].
///
/// 对应 Zig: `vec_codec.zig::sq8Encode`; 对应 Go: `vec_codec.go SQ8Encode`
pub fn sq8_encode(data: &[f32]) -> Result<Vec<u8>> {
    let dims = check_dims(data.len())?;
    for &x in data {
        if !x.is_finite() {
            return Err(Error::NonFinite);
        }
    }
    let mut lo = data[0];
    let mut hi = data[0];
    for &x in &data[1..] {
        lo = min_finite_f32(lo, x);
        hi = max_finite_f32(hi, x);
    }
    let span = hi - lo;
    // Finite inputs can still overflow float32 span (e.g. -MaxFloat32 and
    // +MaxFloat32); such an image would be undecodable, so reject loudly.
    if !span.is_finite() {
        return Err(Error::NonFinite);
    }
    let mut out = vec![0u8; 10 + dims as usize];
    out[..2].copy_from_slice(&dims.to_le_bytes());
    out[2..6].copy_from_slice(&lo.to_bits().to_le_bytes());
    out[6..10].copy_from_slice(&span.to_bits().to_le_bytes());
    if span != 0.0 {
        for (i, &x) in data.iter().enumerate() {
            let q = ((x - lo) / span) * 255.0_f32;
            let r = (q as f64).round().clamp(0.0, 255.0);
            out[10 + i] = r as u8;
        }
    }
    Ok(out)
}

/// Borrowed view over an SQ8 image; [`Sq8Decoded::at`] dequantizes on the fly.
///
/// 对应 Zig: `vec_codec.zig::Sq8Decoded`; 对应 Go: `vec_codec.go SQ8Decoded`
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Sq8Decoded<'a> {
    /// Validated dimension count.
    pub dims: u16,
    /// Minimum value (dequantization origin).
    pub lo: f32,
    /// Dequantization scale (`max - min`); 0 for constant vectors.
    pub span: f32,
    /// One quantization byte per dimension.
    pub codes: &'a [u8],
}

impl Sq8Decoded<'_> {
    /// Dequantizes element `i` as float32. Out-of-range indices return `0`
    /// rather than panicking.
    ///
    /// Uses the exact separate float32 rounding steps
    /// (`q = code / 255`, `prod = q * span`, `lo + prod`) required for parity
    /// with the Go/Zig reference implementations.
    ///
    /// 对应 Zig: `vec_codec.zig::Sq8Decoded.at`;
    /// 对应 Go: `vec_codec.go SQ8Decoded.At`
    pub fn at(&self, i: usize) -> f32 {
        if i >= self.dims as usize || i >= self.codes.len() {
            return 0.0;
        }
        if self.span == 0.0 {
            return self.lo;
        }
        let q = self.codes[i] as f32 / 255.0_f32;
        let prod = ((q as f64) * (self.span as f64)) as f32;
        ((self.lo as f64) + (prod as f64)) as f32
    }
}

/// Validates an SQ8 image and returns a borrowed view over `buf`.
///
/// 对应 Zig: `vec_codec.zig::sq8Decode`; 对应 Go: `vec_codec.go SQ8Decode`
pub fn sq8_decode_view(buf: &[u8]) -> Result<Sq8Decoded<'_>> {
    if buf.len() < 10 {
        return Err(Error::Corruption);
    }
    let dims = u16::from_le_bytes([buf[0], buf[1]]);
    if dims == 0 || dims as usize > MAX_DIMS {
        return Err(Error::Corruption);
    }
    if buf.len() != 10 + dims as usize {
        return Err(Error::Corruption);
    }
    let lo = f32::from_bits(u32::from_le_bytes([buf[2], buf[3], buf[4], buf[5]]));
    let span = f32::from_bits(u32::from_le_bytes([buf[6], buf[7], buf[8], buf[9]]));
    if !lo.is_finite() || !span.is_finite() || span < 0.0 {
        return Err(Error::Corruption);
    }
    // The maximum decoded value is lo + span; reject finite headers whose
    // dequantized range overflows float32 to infinity.
    let hi = (lo as f64) + (span as f64);
    if !(hi as f32).is_finite() {
        return Err(Error::Corruption);
    }
    Ok(Sq8Decoded {
        dims,
        lo,
        span,
        codes: &buf[10..],
    })
}

/// Decodes an SQ8 image with full validation and returns owned dequantized
/// values.
///
/// 对应 Zig: `vec_codec.zig::sq8Decode` + `Sq8Decoded.at`
/// 对应 Go: `vec_codec.go SQ8Decode` + `SQ8Decoded.At`
pub fn sq8_decode(buf: &[u8]) -> Result<Vec<f32>> {
    let view = sq8_decode_view(buf)?;
    let mut out = Vec::with_capacity(view.dims as usize);
    for i in 0..view.dims as usize {
        out.push(view.at(i));
    }
    Ok(out)
}
