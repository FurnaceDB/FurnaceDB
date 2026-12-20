//! Ported Go/Zig vector tests.
//!
//! 对应 Go: `vec/vec_codec_test.go`, `vec/vec_index_test.go`
//! 对应 Zig: `tests` blocks in `src/vec/vec_codec.zig`, `src/vec/vec_index.zig`

use crate::*;

mod codec;
mod index;

pub(super) fn want_err<T: std::fmt::Debug>(result: Result<T>, target: Error) {
    match result {
        Err(e) => assert_eq!(e, target),
        Ok(value) => panic!("expected error {target:?}, got Ok({value:?})"),
    }
}

pub(super) fn must_encode(data: &[f32]) -> Vec<u8> {
    encode(data).unwrap_or_else(|e| panic!("Encode({data:?}) unexpected error: {e}"))
}

pub(super) fn must_decode(buf: &[u8]) -> Decoded<'_> {
    decode_view(buf).unwrap_or_else(|e| panic!("Decode({buf:?}) unexpected error: {e}"))
}

pub(super) fn must_parse(text: &str, expect_dims: Option<u16>) -> Vec<u8> {
    parse_text(text, expect_dims).unwrap_or_else(|e| panic!("ParseText({text:?}): {e}"))
}

pub(super) fn must_sq8_encode(data: &[f32]) -> Vec<u8> {
    sq8_encode(data).unwrap_or_else(|e| panic!("SQ8Encode({data:?}): {e}"))
}

pub(super) fn approx_eq(got: f64, want: f64, tol: f64) -> bool {
    (got - want).abs() <= tol
}

pub(super) fn cat(parts: &[&[u8]]) -> Vec<u8> {
    let mut out = Vec::new();
    for part in parts {
        out.extend_from_slice(part);
    }
    out
}

pub(super) fn decode_hex(s: &str) -> Vec<u8> {
    assert!(s.len() % 2 == 0, "hex literal must have even length");
    (0..s.len())
        .step_by(2)
        .map(|i| {
            u8::from_str_radix(&s[i..i + 2], 16)
                .unwrap_or_else(|e| panic!("bad hex literal {s:?}: {e}"))
        })
        .collect()
}

pub(super) fn flat_bits(rows: &[Vec<f32>]) -> Vec<u32> {
    let mut out = Vec::new();
    for row in rows {
        for x in row {
            out.push(x.to_bits());
        }
    }
    out
}

/// Small deterministic test RNG used in place of Go's `math/rand`.
pub(super) struct TestRng(SplitMix64);

impl TestRng {
    pub(super) fn new(seed: u64) -> Self {
        Self(SplitMix64::new(seed))
    }

    pub(super) fn intn(&mut self, n: usize) -> usize {
        assert!(n > 0);
        (self.0.next() % n as u64) as usize
    }

    pub(super) fn boolean(&mut self) -> bool {
        self.0.next() & 1 == 0
    }

    pub(super) fn byte(&mut self) -> u8 {
        self.0.next() as u8
    }
}

#[test]
fn error_display_and_enum_tags() {
    let cases = [
        (Error::Corruption, "vec: corruption"),
        (Error::DimensionMismatch, "vec: dimension mismatch"),
        (Error::ZeroNorm, "vec: zero norm"),
        (Error::BadVector, "vec: bad vector"),
        (Error::NonFinite, "vec: non-finite float"),
        (Error::BadVectorIndex, "vec: bad vector index"),
        (Error::InvalidMetric, "vec: invalid metric"),
        (Error::InvalidQuant, "vec: invalid quantization"),
    ];
    for (err, want) in cases {
        assert_eq!(err.to_string(), want);
        let dyn_err: &dyn std::error::Error = &err;
        assert_eq!(dyn_err.to_string(), want);
    }

    assert_eq!(Metric::L2.to_u8(), 0);
    assert_eq!(Metric::Cosine.to_u8(), 1);
    assert_eq!(Metric::InnerProduct.to_u8(), 2);
    assert_eq!(Metric::try_from(0u8).unwrap(), Metric::L2);
    assert_eq!(Metric::try_from(1u8).unwrap(), Metric::Cosine);
    assert_eq!(Metric::try_from(2u8).unwrap(), Metric::InnerProduct);
    assert_eq!(Metric::try_from(3u8).unwrap_err(), Error::InvalidMetric);
    assert_eq!(Metric::from_u8(255).unwrap_err(), Error::InvalidMetric);
    assert_eq!("l2".parse::<Metric>().unwrap(), Metric::L2);
    assert_eq!("nope".parse::<Metric>().unwrap_err(), Error::InvalidMetric);

    assert_eq!(Quant::None.to_u8(), 0);
    assert_eq!(Quant::SQ8.to_u8(), 1);
    assert_eq!(Quant::try_from(0u8).unwrap(), Quant::None);
    assert_eq!(Quant::try_from(1u8).unwrap(), Quant::SQ8);
    assert_eq!(Quant::try_from(7u8).unwrap_err(), Error::InvalidQuant);
    assert_eq!(Quant::from_u8(2).unwrap_err(), Error::InvalidQuant);
    assert_eq!("sq8".parse::<Quant>().unwrap(), Quant::SQ8);
    assert_eq!("pq".parse::<Quant>().unwrap_err(), Error::InvalidQuant);
    assert_eq!(Metric::default(), Metric::L2);
    assert_eq!(Quant::default(), Quant::None);
}
