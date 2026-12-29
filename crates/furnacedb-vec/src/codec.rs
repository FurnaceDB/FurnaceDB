//! Canonical vector codec, distance metrics, and scalar quantization (SQ8).
//!
//! 对应 Zig: `src/vec/vec_codec.zig`
//! 对应 Go: `vec/vec_codec.go`

use std::fmt;
use std::str::FromStr;

use crate::error::{Error, Result};

/// Inclusive dimension cap (4096 x f32 = 16 KiB worst case).
///
/// 对应 Zig: `vec_codec.zig::max_dims`; 对应 Go: `vec_codec.go MaxDims`
pub const MAX_DIMS: usize = 4096;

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

/// Supported distance metric (matches SQL function names 1:1).
///
/// The numeric tags follow the Zig enum order: `L2 = 0`, `Cosine = 1`,
/// `InnerProduct = 2`.
///
/// 对应 Zig: `vec_codec.zig::Metric`; 对应 Go: `vec_codec.go Metric`
#[repr(u8)]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
pub enum Metric {
    /// Squared Euclidean distance.
    #[default]
    L2 = 0,
    /// Cosine distance (`1 - cosine similarity`).
    Cosine = 1,
    /// Negative inner product.
    InnerProduct = 2,
}

impl Metric {
    /// Parses a metric name case-insensitively (ASCII only).
    ///
    /// 对应 Zig: `vec_codec.zig::Metric.parse`;
    /// 对应 Go: `vec_codec.go ParseMetric`
    pub fn parse(s: &str) -> Option<Metric> {
        parse_metric(s)
    }

    /// Returns the canonical metric name (`"l2"`, `"cosine"`, or `"ip"`).
    ///
    /// 对应 Zig: `vec_codec.zig::Metric.name`;
    /// 对应 Go: `vec_codec.go Metric.Name`
    pub fn name(&self) -> &'static str {
        match self {
            Metric::L2 => "l2",
            Metric::Cosine => "cosine",
            Metric::InnerProduct => "ip",
        }
    }

    /// Returns the on-wire/Numeric tag for this metric.
    ///
    /// 对应 Zig: `@intFromEnum(Metric)`; 对应 Go: `uint8(Metric)`
    pub fn to_u8(self) -> u8 {
        self as u8
    }

    /// Converts an on-wire/Numeric metric tag to a [`Metric`].
    ///
    /// # Errors
    /// Returns [`Error::InvalidMetric`] for values outside `0..=2`.
    ///
    /// 对应 Zig: `std.meta.intToEnum`; 对应 Go: `Metric(tag)` validity check
    pub fn from_u8(tag: u8) -> Result<Metric> {
        match tag {
            0 => Ok(Metric::L2),
            1 => Ok(Metric::Cosine),
            2 => Ok(Metric::InnerProduct),
            _ => Err(Error::InvalidMetric),
        }
    }

    /// Computes this metric's distance between two canonical vectors.
    ///
    /// 对应 Zig: `vec_codec.zig::Metric.distance`;
    /// 对应 Go: `vec_codec.go Metric.Distance`
    pub fn distance(&self, a: &[u8], b: &[u8]) -> Result<f64> {
        distance(*self, a, b)
    }
}

impl TryFrom<u8> for Metric {
    type Error = Error;

    fn try_from(value: u8) -> Result<Self> {
        Metric::from_u8(value)
    }
}

impl From<Metric> for u8 {
    fn from(metric: Metric) -> u8 {
        metric.to_u8()
    }
}

impl fmt::Display for Metric {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.name())
    }
}

impl FromStr for Metric {
    type Err = Error;

    fn from_str(s: &str) -> Result<Self> {
        parse_metric(s).ok_or(Error::InvalidMetric)
    }
}

fn ascii_eq_ignore_case(s: &str, target: &str) -> bool {
    let sb = s.as_bytes();
    let tb = target.as_bytes();
    if sb.len() != tb.len() {
        return false;
    }
    for (a, b) in sb.iter().zip(tb.iter()) {
        let c = if a.is_ascii_uppercase() {
            a + (b'a' - b'A')
        } else {
            *a
        };
        if c != *b {
            return false;
        }
    }
    true
}

/// Parses a metric name case-insensitively (ASCII only), matching the aliases
/// `l2`/`l2sq`/`euclidean`, `cosine`, and `ip`/`inner_product`/`dot`.
///
/// 对应 Zig: `vec_codec.zig::Metric.parse`;
/// 对应 Go: `vec_codec.go ParseMetric`
pub fn parse_metric(s: &str) -> Option<Metric> {
    if ascii_eq_ignore_case(s, "l2")
        || ascii_eq_ignore_case(s, "l2sq")
        || ascii_eq_ignore_case(s, "euclidean")
    {
        Some(Metric::L2)
    } else if ascii_eq_ignore_case(s, "cosine") {
        Some(Metric::Cosine)
    } else if ascii_eq_ignore_case(s, "ip")
        || ascii_eq_ignore_case(s, "inner_product")
        || ascii_eq_ignore_case(s, "dot")
    {
        Some(Metric::InnerProduct)
    } else {
        None
    }
}

/// Dispatches the selected metric's distance between two canonical vectors.
///
/// 对应 Zig: `vec_codec.zig::Metric.distance`;
/// 对应 Go: `vec_codec.go Metric.Distance`
pub fn distance(metric: Metric, a: &[u8], b: &[u8]) -> Result<f64> {
    match metric {
        Metric::L2 => l2_sq(a, b),
        Metric::Cosine => cosine(a, b),
        Metric::InnerProduct => neg_inner(a, b),
    }
}

/// Scalar quantization mode for centroid images.
///
/// `Quant::None` is bit-exact; `Quant::SQ8` stores one byte per dimension
/// (4x smaller images) with bounded error (half a bin per component). Unknown
/// tags decode to [`Error::Corruption`], never a silent misread.
///
/// 对应 Zig: `vec_codec.zig::Quant`; 对应 Go: `vec_codec.go Quant`
#[repr(u8)]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
pub enum Quant {
    /// Bit-exact float32 centroid rows.
    #[default]
    None = 0,
    /// Scalar-quantized 8-bit centroid rows.
    SQ8 = 1,
}

impl Quant {
    /// Parses a quantization name case-insensitively (ASCII only):
    /// `"none"`, `"sq8"`, or `"scalar8"`.
    ///
    /// 对应 Zig: `vec_codec.zig::Quant.parse`; 对应 Go: `vec_codec.go ParseQuant`
    pub fn parse(s: &str) -> Option<Quant> {
        parse_quant(s)
    }

    /// Returns the canonical quantization name (`"none"` or `"sq8"`).
    ///
    /// 对应 Zig: `vec_codec.zig::Quant.name`;
    /// 对应 Go: `vec_codec.go Quant.Name`
    pub fn name(&self) -> &'static str {
        match self {
            Quant::None => "none",
            Quant::SQ8 => "sq8",
        }
    }

    /// Returns the on-disk quantization tag byte.
    ///
    /// 对应 Zig: `@intFromEnum(Quant)`; 对应 Go: `byte(Quant)`
    pub fn to_u8(self) -> u8 {
        self as u8
    }

    /// Converts an on-disk quantization tag byte to a [`Quant`].
    ///
    /// # Errors
    /// Returns [`Error::InvalidQuant`] for values other than `0` or `1`.
    ///
    /// 对应 Zig: `std.enums.fromInt`; 对应 Go: `quantFromTag`
    pub fn from_u8(tag: u8) -> Result<Quant> {
        match tag {
            0 => Ok(Quant::None),
            1 => Ok(Quant::SQ8),
            _ => Err(Error::InvalidQuant),
        }
    }
}

impl TryFrom<u8> for Quant {
    type Error = Error;

    fn try_from(value: u8) -> Result<Self> {
        Quant::from_u8(value)
    }
}

impl From<Quant> for u8 {
    fn from(quant: Quant) -> u8 {
        quant.to_u8()
    }
}

impl fmt::Display for Quant {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.name())
    }
}

impl FromStr for Quant {
    type Err = Error;

    fn from_str(s: &str) -> Result<Self> {
        parse_quant(s).ok_or(Error::InvalidQuant)
    }
}

/// Parses a quantization name case-insensitively (ASCII only): `"none"`,
/// `"sq8"`, or `"scalar8"`.
///
/// 对应 Zig: `vec_codec.zig::Quant.parse`; 对应 Go: `vec_codec.go ParseQuant`
pub fn parse_quant(s: &str) -> Option<Quant> {
    if ascii_eq_ignore_case(s, "none") {
        Some(Quant::None)
    } else if ascii_eq_ignore_case(s, "sq8") || ascii_eq_ignore_case(s, "scalar8") {
        Some(Quant::SQ8)
    } else {
        None
    }
}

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
/// same strictness as [`encode`] (finite-only, dims-checked); finite inputs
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
