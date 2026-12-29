//! Centroid quantization mode enum and parser.

use std::fmt;
use std::str::FromStr;

use crate::error::{Error, Result};

use super::metric::ascii_eq_ignore_case;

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
