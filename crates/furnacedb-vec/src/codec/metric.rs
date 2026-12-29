//! Distance metric enum, aliases and dispatch.

use std::fmt;
use std::str::FromStr;

use crate::error::{Error, Result};

use super::vector::{cosine, l2_sq, neg_inner};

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

pub(super) fn ascii_eq_ignore_case(s: &str, target: &str) -> bool {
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
