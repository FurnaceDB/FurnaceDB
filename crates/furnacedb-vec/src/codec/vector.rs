//! Canonical vector bytes validation, parsing and raw distance kernels.

use crate::error::{Error, Result};

use super::MAX_DIMS;

/// Borrowed view over canonical vector bytes.
///
/// The payload stays bytes on purpose: byte slices carry no alignment
/// guarantee, so float access is always bytewise via [`Decoded::at`].
///
/// 对应 Zig: `vec_codec.zig::Decoded`
/// 对应 Go: `vec_codec.go Decoded`
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Decoded<'a> {
    /// Validated dimension count.
    pub dims: u16,
    /// `dims x f32 LE` payload without the 2-byte dimension header.
    pub payload: &'a [u8],
}

impl Decoded<'_> {
    /// Returns element `i` as a little-endian float32.
    ///
    /// Out-of-range indices or a truncated payload return `0` rather than
    /// panicking.
    ///
    /// 对应 Zig: `vec_codec.zig::Decoded.at`
    /// 对应 Go: `vec_codec.go Decoded.At`
    pub fn at(&self, i: usize) -> f32 {
        if i >= self.dims as usize {
            return 0.0;
        }
        let Some(off) = i.checked_mul(4) else {
            return 0.0;
        };
        let Some(end) = off.checked_add(4) else {
            return 0.0;
        };
        if end > self.payload.len() {
            return 0.0;
        }
        f32::from_bits(u32::from_le_bytes([
            self.payload[off],
            self.payload[off + 1],
            self.payload[off + 2],
            self.payload[off + 3],
        ]))
    }
}

/// Returns the byte length of a canonical vector with `dims` dimensions.
///
/// 对应 Zig: `vec_codec.zig::encodedLen`; 对应 Go: `vec_codec.go EncodedLen`
pub fn encoded_len(dims: u16) -> usize {
    2 + dims as usize * 4
}

/// Validates that `dims` is in `1..=MAX_DIMS` and returns it as `u16`.
///
/// 对应 Zig: `vec_codec.zig::checkDims`; 对应 Go: `vec_codec.go CheckDims`
pub fn check_dims(dims: usize) -> Result<u16> {
    if dims == 0 || dims > MAX_DIMS {
        return Err(Error::BadVector);
    }
    Ok(dims as u16)
}

/// Encodes finite floats to canonical bytes.
///
/// # Errors
/// Returns [`Error::BadVector`] when the dimension count is outside
/// `1..=MAX_DIMS`, and [`Error::NonFinite`] when any element is NaN or
/// infinite.
///
/// 对应 Zig: `vec_codec.zig::encode`; 对应 Go: `vec_codec.go Encode`
pub fn encode(data: &[f32]) -> Result<Vec<u8>> {
    let dims = check_dims(data.len())?;
    for &x in data {
        if !x.is_finite() {
            return Err(Error::NonFinite);
        }
    }
    let mut out = vec![0u8; encoded_len(dims)];
    out[..2].copy_from_slice(&dims.to_le_bytes());
    for (i, &x) in data.iter().enumerate() {
        let off = 2 + i * 4;
        out[off..off + 4].copy_from_slice(&x.to_bits().to_le_bytes());
    }
    Ok(out)
}

/// Validates canonical bytes and returns a borrowed view over `buf`.
///
/// Structural validation checks the dimension header and exact byte length;
/// arbitrary float bit patterns (including NaN bits) remain accepted, matching
/// the Go/Zig decoders. Finiteness is an encode/parse invariant.
///
/// 对应 Zig: `vec_codec.zig::decode`; 对应 Go: `vec_codec.go Decode`
pub fn decode_view(buf: &[u8]) -> Result<Decoded<'_>> {
    if buf.len() < 2 {
        return Err(Error::Corruption);
    }
    let dims = u16::from_le_bytes([buf[0], buf[1]]);
    if dims == 0 || dims as usize > MAX_DIMS {
        return Err(Error::Corruption);
    }
    if buf.len() != encoded_len(dims) {
        return Err(Error::Corruption);
    }
    Ok(Decoded {
        dims,
        payload: &buf[2..],
    })
}

/// Validates canonical bytes and returns owned float values.
///
/// Structural validation matches [`decode_view`]: arbitrary float bits are
/// readable; malformed lengths or dimensions return [`Error::Corruption`].
///
/// 对应 Zig: `vec_codec.zig::decode` + `Decoded.at`
/// 对应 Go: `vec_codec.go Decode` + `Decoded.At`
pub fn decode(buf: &[u8]) -> Result<Vec<f32>> {
    let view = decode_view(buf)?;
    let mut out = Vec::with_capacity(view.dims as usize);
    for i in 0..view.dims as usize {
        out.push(view.at(i));
    }
    Ok(out)
}

fn trim_ascii_space(s: &str) -> &str {
    s.trim_matches(|c| matches!(c, ' ' | '\t' | '\n' | '\r'))
}

/// Parses a text literal like `"[1, 2.5, -3]"` to canonical bytes.
///
/// Strict: brackets are required, components are comma-separated finite ASCII
/// floats, dimension count is exact when `expect_dims` is `Some`, and trailing
/// garbage is rejected.
///
/// # Errors
/// Returns [`Error::BadVector`] for malformed literals and
/// [`Error::DimensionMismatch`] when `expect_dims` disagrees with the parsed
/// component count.
///
/// 对应 Zig: `vec_codec.zig::parseText`; 对应 Go: `vec_codec.go ParseText`
pub fn parse_text(text: &str, expect_dims: Option<u16>) -> Result<Vec<u8>> {
    let t = trim_ascii_space(text);
    let tb = t.as_bytes();
    if tb.len() < 2 || tb[0] != b'[' || tb[tb.len() - 1] != b']' {
        return Err(Error::BadVector);
    }
    let inner = trim_ascii_space(&t[1..t.len() - 1]);
    let mut vals: Vec<f32> = Vec::new();
    if !inner.is_empty() {
        for part in inner.split(',') {
            // Cap parts up front: a megabyte-long literal must fail fast.
            if vals.len() >= MAX_DIMS {
                return Err(Error::BadVector);
            }
            let p = trim_ascii_space(part);
            if p.is_empty() {
                return Err(Error::BadVector);
            }
            let x: f32 = p.parse().map_err(|_| Error::BadVector)?;
            if !x.is_finite() {
                return Err(Error::BadVector);
            }
            vals.push(x);
        }
    }
    if let Some(d) = expect_dims {
        if vals.len() != d as usize {
            return Err(Error::DimensionMismatch);
        }
    }
    encode(&vals)
}

fn pair<'a>(a: &'a [u8], b: &'a [u8]) -> Result<(Decoded<'a>, Decoded<'a>)> {
    let da = decode_view(a)?;
    let db = decode_view(b)?;
    if da.dims != db.dims {
        return Err(Error::DimensionMismatch);
    }
    Ok((da, db))
}

/// Returns the squared Euclidean distance (monotone with Euclidean; avoids
/// `sqrt`).
///
/// 对应 Zig: `vec_codec.zig::l2sq`; 对应 Go: `vec_codec.go L2Sq`
pub fn l2_sq(a: &[u8], b: &[u8]) -> Result<f64> {
    let (x, y) = pair(a, b)?;
    let mut acc = 0.0f64;
    for i in 0..x.dims as usize {
        let d = x.at(i) as f64 - y.at(i) as f64;
        let sq = d * d;
        acc += sq;
    }
    Ok(acc)
}

/// Returns cosine distance (`1 - cosine similarity`).
///
/// # Errors
/// Returns [`Error::ZeroNorm`] when either operand has zero norm.
///
/// 对应 Zig: `vec_codec.zig::cosine`; 对应 Go: `vec_codec.go Cosine`
pub fn cosine(a: &[u8], b: &[u8]) -> Result<f64> {
    let (x, y) = pair(a, b)?;
    let mut dot = 0.0f64;
    let mut na = 0.0f64;
    let mut nb = 0.0f64;
    for i in 0..x.dims as usize {
        let fx = x.at(i) as f64;
        let fy = y.at(i) as f64;
        dot += fx * fy;
        na += fx * fx;
        nb += fy * fy;
    }
    if na == 0.0 || nb == 0.0 {
        return Err(Error::ZeroNorm);
    }
    Ok(1.0 - dot / (na.sqrt() * nb.sqrt()))
}

/// Returns the negative inner product as a distance, so smaller values are
/// more similar and `ORDER BY ASC` works uniformly across metrics.
///
/// 对应 Zig: `vec_codec.zig::negInner`; 对应 Go: `vec_codec.go NegInner`
pub fn neg_inner(a: &[u8], b: &[u8]) -> Result<f64> {
    let (x, y) = pair(a, b)?;
    let mut dot = 0.0f64;
    for i in 0..x.dims as usize {
        dot += x.at(i) as f64 * y.at(i) as f64;
    }
    Ok(-dot)
}
