//! Codec/distances/SQ8 tests ported from `vec/vec_codec_test.go`.

use super::*;

fn gen_garbage(rng: &mut TestRng, max_len: usize) -> Vec<u8> {
    let n = rng.intn(max_len + 1);
    let mut buf = vec![0u8; n];
    for b in &mut buf {
        *b = rng.byte();
    }
    buf
}

fn gen_fixed(rng: &mut TestRng, len: usize) -> Vec<u8> {
    let mut buf = vec![0u8; len];
    for b in &mut buf {
        *b = rng.byte();
    }
    buf
}

#[test]
fn codec_roundtrip() {
    let enc = encode(&[1.5, -2.0, 3.25]).unwrap();
    assert_eq!(enc.len(), 14);
    // Exact canonical layout: dims u16 LE ++ f32 LE.
    let want: [u8; 14] = [
        0x03, 0x00, 0x00, 0x00, 0xc0, 0x3f, // 1.5
        0x00, 0x00, 0x00, 0xc0, // -2.0
        0x00, 0x00, 0x50, 0x40, // 3.25
    ];
    assert_eq!(enc, want);
    let d = must_decode(&enc);
    assert_eq!(d.dims, 3);
    assert_eq!(d.at(0), 1.5);
    assert_eq!(d.at(1), -2.0);
    assert_eq!(d.at(2), 3.25);
    assert_eq!(d.payload.len(), 12);
    assert_eq!(encoded_len(3), 14);

    let vals = decode(&enc).unwrap();
    assert_eq!(vals, vec![1.5f32, -2.0, 3.25]);
    assert_eq!(
        vals.iter().map(|x| x.to_bits()).collect::<Vec<_>>(),
        vec![0x3fc00000, 0xc0000000, 0x40500000]
    );
}

#[test]
fn codec_rejects_bad_dims_and_non_finite() {
    // bad_dims
    for (name, data) in [
        ("empty", Vec::<f32>::new()),
        ("too_many", vec![0.0f32; MAX_DIMS + 1]),
    ] {
        let res = encode(&data);
        assert_eq!(res.unwrap_err(), Error::BadVector, "bad_dims case {name}");
    }

    // non_finite
    for (name, x) in [
        ("nan", f32::NAN),
        ("inf", f32::INFINITY),
        ("neg_inf", f32::NEG_INFINITY),
    ] {
        let res = encode(&[x]);
        assert_eq!(res.unwrap_err(), Error::NonFinite, "non_finite case {name}");
    }

    // check_dims
    for (dims, ok, want) in [
        (0usize, false, 0u16),
        (1, true, 1),
        (MAX_DIMS, true, MAX_DIMS as u16),
        (MAX_DIMS + 1, false, 0),
        (usize::MAX, false, 0),
    ] {
        let got = check_dims(dims);
        if ok {
            assert_eq!(got.unwrap(), want, "CheckDims({dims})");
        } else {
            want_err(got, Error::BadVector);
        }
    }

    // max_dims_roundtrip
    let mut data = vec![0.0f32; MAX_DIMS];
    for (i, x) in data.iter_mut().enumerate() {
        *x = i as f32 - 2048.0;
    }
    let enc = encode(&data).unwrap();
    assert_eq!(enc.len(), encoded_len(MAX_DIMS as u16));
    assert_eq!(enc.len(), 16386);
    let d = must_decode(&enc);
    assert_eq!(d.dims, MAX_DIMS as u16);
    for i in [0usize, 1, 2048, MAX_DIMS - 1] {
        assert_eq!(d.at(i), data[i], "At({i})");
    }
    let owned = decode(&enc).unwrap();
    assert_eq!(owned.len(), MAX_DIMS);
    assert_eq!(owned[0], data[0]);
    assert_eq!(owned[MAX_DIMS - 1], data[MAX_DIMS - 1]);
}

#[test]
fn decode_rejects_garbage_without_panicking() {
    let valid = must_encode(&[1.0, 2.0, 3.0, 4.0]);
    let mut valid_with_extra = valid.clone();
    valid_with_extra.push(0);
    let bad_cases: Vec<(&str, Vec<u8>)> = vec![
        ("empty", vec![]),
        ("one_byte", vec![3]),
        ("dims_zero", vec![0, 0]),
        ("truncated_payload", vec![1, 0, 0]),
        ("overlong", vec![1, 0, 0, 0, 0, 0, 0]),
        ("dims_too_large", vec![0xff, 0xff, 0, 0]),
        ("dims_4097_truncated", vec![0x01, 0x10]),
        ("valid_with_extra_byte", valid_with_extra),
        ("valid_truncated", valid[..17].to_vec()),
    ];
    for (name, buf) in &bad_cases {
        assert_eq!(
            decode_view(buf).unwrap_err(),
            Error::Corruption,
            "decode_view {name}"
        );
        assert_eq!(decode(buf).unwrap_err(), Error::Corruption, "decode {name}");
    }

    // Every proper truncation of a valid encoding is corruption.
    for n in 0..valid.len() {
        assert_eq!(decode_view(&valid[..n]).unwrap_err(), Error::Corruption);
        assert_eq!(decode(&valid[..n]).unwrap_err(), Error::Corruption);
    }

    // Random truncation / mutation fuzz over a valid encoding.
    let mut rng = TestRng::new(0xC0DEC);
    for _ in 0..200 {
        let n = rng.intn(valid.len() + 3);
        let mut buf = vec![0u8; n];
        let copy_len = n.min(valid.len());
        buf[..copy_len].copy_from_slice(&valid[..copy_len]);
        for b in &mut buf {
            if rng.boolean() {
                *b = rng.byte();
            }
        }
        match decode_view(&buf) {
            Ok(d) => {
                assert_eq!(encoded_len(d.dims), n);
                let owned = decode(&buf).unwrap();
                assert_eq!(owned.len(), d.dims as usize);
            }
            Err(e) => assert_eq!(e, Error::Corruption),
        }
    }
}

#[test]
fn parse_text_strictness() {
    let three = Some(3u16);
    let good = parse_text("[1, 2.5, -3]", three).unwrap();
    let d = must_decode(&good);
    assert_eq!(d.dims, 3);
    assert_eq!(d.at(0), 1.0);
    assert_eq!(d.at(1), 2.5);
    assert_eq!(d.at(2), -3.0);
    let vals = decode(&good).unwrap();
    assert_eq!(vals, vec![1.0, 2.5, -3.0]);

    let padded = parse_text("  [1,2,3]  ", None).unwrap();
    assert_eq!(must_decode(&padded).dims, 3);

    let ws = parse_text("\t\n [ 1 ,\r\n 2 ] \n", None).unwrap();
    let wd = must_decode(&ws);
    assert_eq!(wd.payload.len(), 8);
    assert_eq!(wd.at(0), 1.0);
    assert_eq!(wd.at(1), 2.0);

    let bad = [
        "",
        "1,2,3",
        "[1,2",
        "[1,,2]",
        "[,]",
        "[nan]",
        "[NaN]",
        "[inf]",
        "[-inf]",
        "[1, x]",
        "[]",
        "[1,2] trailing",
        "[[1,2]]",
        "[1,2,]",
        "[,1]",
        "[1 2]",
        "[\x001]",
        "[1,2",
        "1,2]",
    ];
    for text in bad {
        let got = parse_text(text, None);
        assert_eq!(
            got.err(),
            Some(Error::BadVector),
            "ParseText({text:?}) should fail"
        );
    }

    // Empty vector rejected (dims 0), and dim expectation enforced.
    assert_eq!(parse_text("[]", None).unwrap_err(), Error::BadVector);
    assert!(parse_text("[1,2]", Some(2)).is_ok());
    assert_eq!(
        parse_text("[1,2]", three).unwrap_err(),
        Error::DimensionMismatch
    );
    assert_eq!(parse_text("[]", Some(0)).unwrap_err(), Error::BadVector);

    // Float32 rounding and negative zero survive roundtrip.
    let lits = must_parse("[0.1, -0.0, 1e-3, -2.5e2]", None);
    let litd = must_decode(&lits);
    assert_eq!(litd.at(0).to_bits(), 0.1f32.to_bits());
    assert!(litd.at(1).is_sign_negative());
    assert_eq!(litd.at(1), 0.0);
    assert_eq!(litd.at(2), 1e-3_f32);
    assert_eq!(litd.at(3), -250.0);

    // Too many components fail fast with BadVector.
    let too_many = format!("[{}1]", "1,".repeat(MAX_DIMS));
    assert_eq!(parse_text(&too_many, None).unwrap_err(), Error::BadVector);
    let at_cap = format!("[{}1]", "1,".repeat(MAX_DIMS - 1));
    let enc = parse_text(&at_cap, None).unwrap();
    assert_eq!(must_decode(&enc).dims, MAX_DIMS as u16);
    // Huge single component must not panic.
    let huge = format!("[{}]", "1".repeat(1 << 20));
    assert_eq!(parse_text(&huge, None).unwrap_err(), Error::BadVector);
}

#[test]
fn distances_on_known_values() {
    let a = must_encode(&[3.0, 0.0]);
    let b = must_encode(&[0.0, 4.0]);
    // 3-4-5 triangle.
    let got = l2_sq(&a, &b).unwrap();
    assert!(approx_eq(got, 25.0, 1e-6), "L2Sq = {got}");
    // Orthogonal unit-ish: cosine distance 1.
    let got = cosine(&a, &b).unwrap();
    assert!(approx_eq(got, 1.0, 1e-6), "Cosine = {got}");
    let got = neg_inner(&a, &b).unwrap();
    assert!(approx_eq(got, 0.0, 1e-6), "NegInner = {got}");
    let c = must_encode(&[6.0, 0.0]);
    let got = cosine(&a, &c).unwrap();
    assert!(approx_eq(got, 0.0, 1e-6), "Cosine(a,c) = {got}");
    let got = l2_sq(&a, &c).unwrap();
    assert!(approx_eq(got, 9.0, 1e-6), "L2Sq(a,c) = {got}");
    // Dim mismatch is loud.
    let d = must_encode(&[1.0, 2.0, 3.0]);
    assert_eq!(l2_sq(&a, &d).unwrap_err(), Error::DimensionMismatch);
    // Zero vector cosine is loud, l2 is fine ([3,0] vs [0,0] -> 9).
    let z = must_encode(&[0.0, 0.0]);
    assert_eq!(cosine(&a, &z).unwrap_err(), Error::ZeroNorm);
    assert_eq!(cosine(&z, &z).unwrap_err(), Error::ZeroNorm);
    let got = l2_sq(&a, &z).unwrap();
    assert!(approx_eq(got, 9.0, 1e-6), "L2Sq(a,z) = {got}");
    // Negative inner product: [1,2] . [3,4] = 11 -> -11.
    let x = must_encode(&[1.0, 2.0]);
    let y = must_encode(&[3.0, 4.0]);
    let got = neg_inner(&x, &y).unwrap();
    assert!(approx_eq(got, -11.0, 1e-6), "NegInner = {got}");
    // Corruption propagates from both operands.
    assert_eq!(l2_sq(&[1], &b).unwrap_err(), Error::Corruption);
    assert_eq!(cosine(&a, &[1]).unwrap_err(), Error::Corruption);
    assert_eq!(neg_inner(&[], &a).unwrap_err(), Error::Corruption);
}

#[test]
fn metric_parse_roundtrip() {
    let good = [
        ("l2", Metric::L2),
        ("L2", Metric::L2),
        ("L2SQ", Metric::L2),
        ("euclidean", Metric::L2),
        ("EuClIdEaN", Metric::L2),
        ("cosine", Metric::Cosine),
        ("COSINE", Metric::Cosine),
        ("ip", Metric::InnerProduct),
        ("IP", Metric::InnerProduct),
        ("inner_product", Metric::InnerProduct),
        ("INNER_PRODUCT", Metric::InnerProduct),
        ("dot", Metric::InnerProduct),
    ];
    for (input, want) in good {
        let got = parse_metric(input);
        assert_eq!(got, Some(want), "ParseMetric({input:?})");
        assert_eq!(got.unwrap().name(), got.unwrap().to_string());
    }
    for bad in [
        "",
        "manhattan",
        "cos",
        "l1",
        "ip ",
        " ip",
        "co\u{017f}ine",
        "l\u{b2}",
    ] {
        assert_eq!(parse_metric(bad), None, "ParseMetric({bad:?})");
    }
    let want_names = [
        (Metric::L2, "l2"),
        (Metric::Cosine, "cosine"),
        (Metric::InnerProduct, "ip"),
    ];
    for (metric, want) in want_names {
        assert_eq!(metric.name(), want);
        assert_eq!(metric.to_string(), want);
    }
    // Metric.Distance dispatches uniformly.
    let a = must_encode(&[1.0, 2.0]);
    let b = must_encode(&[3.0, 4.0]);
    for (metric, want) in [(Metric::L2, 8.0), (Metric::InnerProduct, -11.0)] {
        let got = metric.distance(&a, &b).unwrap();
        assert!(approx_eq(got, want, 1e-6), "{metric}.Distance = {got}");
        let got2 = distance(metric, &a, &b).unwrap();
        assert!(approx_eq(got2, want, 1e-6));
    }
    assert_eq!(
        Metric::Cosine
            .distance(&a, &must_encode(&[0.0, 0.0]))
            .unwrap_err(),
        Error::ZeroNorm
    );
    // Invalid raw metric values are unrepresentable in the enum; conversion
    // still reports ErrInvalidMetric like Go's Metric(99).Distance guard.
    assert_eq!(Metric::try_from(99u8).unwrap_err(), Error::InvalidMetric);
}

#[test]
fn sq8_roundtrips_within_half_a_bin() {
    let data = [-3.5f32, 0.0, 2.25, 10.0];
    let enc = sq8_encode(&data).unwrap();
    assert_eq!(enc.len(), 14);
    assert_eq!(u16::from_le_bytes([enc[0], enc[1]]), 4);
    assert_eq!(
        f32::from_bits(u32::from_le_bytes([enc[2], enc[3], enc[4], enc[5]])),
        -3.5
    );
    assert_eq!(
        f32::from_bits(u32::from_le_bytes([enc[6], enc[7], enc[8], enc[9]])),
        13.5
    );
    assert_eq!(&enc[10..], &[0, 66, 109, 255]);
    let d = sq8_decode_view(&enc).unwrap();
    assert_eq!(d.dims, 4);
    let owned = sq8_decode(&enc).unwrap();
    assert_eq!(owned.len(), 4);
    let bin = 13.5f32 / 255.0;
    for (i, x) in data.iter().enumerate() {
        let got = d.at(i);
        assert!(
            approx_eq(got as f64, *x as f64, (bin / 2.0_f32) as f64 + 1e-6),
            "At({i}) = {got}, want {x}"
        );
        assert_eq!(owned[i].to_bits(), got.to_bits());
    }
    // Exact dequantized float32 bits must match the Zig reference.
    let want_at_bits = [0xc0600000u32, 0xbbc0c000, 0x40115152, 0x41200000];
    for (i, want) in want_at_bits.into_iter().enumerate() {
        assert_eq!(d.at(i).to_bits(), want, "At({i}) bits");
    }

    // Constant vector: exact, scale zero.
    let same = sq8_encode(&[7.0, 7.0, 7.0]).unwrap();
    assert_eq!(
        f32::from_bits(u32::from_le_bytes([same[6], same[7], same[8], same[9]])),
        0.0
    );
    assert_eq!(&same[10..], &[0, 0, 0]);
    let ds = sq8_decode_view(&same).unwrap();
    assert_eq!(ds.at(0), 7.0);
    assert_eq!(ds.at(2), 7.0);

    // Single dimension is always constant.
    let one = sq8_encode(&[-0.25]).unwrap();
    let d1 = sq8_decode_view(&one).unwrap();
    assert_eq!(d1.dims, 1);
    assert_eq!(d1.at(0), -0.25);
    let one_owned = sq8_decode(&one).unwrap();
    assert_eq!(one_owned, vec![-0.25]);

    // Signed-zero ordering matches Zig's @min/@max: [0,-0] encodes lo=-0.
    let nz = -0.0f32;
    let sz = sq8_encode(&[0.0, nz]).unwrap();
    assert_eq!(sz, vec![2, 0, 0, 0, 0, 0x80, 0, 0, 0, 0, 0, 0]);
}

#[test]
fn sq8_rejects_garbage_and_non_finite() {
    assert_eq!(sq8_encode(&[]).unwrap_err(), Error::BadVector);
    assert_eq!(
        sq8_encode(&vec![0.0; MAX_DIMS + 1]).unwrap_err(),
        Error::BadVector
    );
    for x in [f32::NAN, f32::INFINITY, f32::NEG_INFINITY] {
        assert_eq!(
            sq8_encode(&[1.0, x]).unwrap_err(),
            Error::NonFinite,
            "SQ8Encode({x})"
        );
    }
    // Finite values whose span overflows float32 must fail loudly.
    let maxf = f32::MAX;
    assert_eq!(sq8_encode(&[-maxf, maxf]).unwrap_err(), Error::NonFinite);

    let mut trailing = must_sq8_encode(&[1.0, 2.0]);
    trailing.push(0);
    let bad: Vec<(&str, Vec<u8>)> = vec![
        ("empty", vec![]),
        ("short_header", vec![2, 0, 0]),
        ("truncated_codes", vec![2, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1]),
        ("trailing_byte", trailing),
        ("dims_zero", vec![0u8; 10]),
        ("dims_4097", vec![0x01, 0x10, 0, 0, 0, 0, 0, 0, 0, 0]),
    ];
    for (name, buf) in &bad {
        assert_eq!(
            sq8_decode_view(buf).unwrap_err(),
            Error::Corruption,
            "sq8_decode_view {name}"
        );
        assert_eq!(
            sq8_decode(buf).unwrap_err(),
            Error::Corruption,
            "sq8_decode {name}"
        );
    }

    // NaN / Inf / negative-span header floats are corruption, not silent poison.
    let header_cases = [
        ("nan_lo", f32::NAN, 1.0),
        ("nan_span", 0.0, f32::NAN),
        ("inf_lo", f32::INFINITY, 1.0),
        ("inf_span", 0.0, f32::INFINITY),
        ("negative_span", 0.0, -1.0),
        ("lo_plus_span_overflows", f32::MAX, f32::MAX),
    ];
    for (name, lo, span) in header_cases {
        let mut buf = must_sq8_encode(&[1.0, 2.0]);
        buf[2..6].copy_from_slice(&lo.to_bits().to_le_bytes());
        buf[6..10].copy_from_slice(&span.to_bits().to_le_bytes());
        assert_eq!(
            sq8_decode_view(&buf).unwrap_err(),
            Error::Corruption,
            "{name}"
        );
    }

    // Negative zero span is accepted as constant (span < 0 is false, == 0 true).
    let mut buf = must_sq8_encode(&[5.0, 5.0]);
    let neg_zero = -0.0f32;
    buf[6..10].copy_from_slice(&neg_zero.to_bits().to_le_bytes());
    let d = sq8_decode_view(&buf).unwrap();
    assert_eq!(d.at(0), 5.0);
    // Codes with span==0 are not validated (matches Zig) and At returns lo.
    buf[10] = 123;
    let d = sq8_decode_view(&buf).unwrap();
    assert_eq!(d.at(0), 5.0);
    // Out-of-range At calls never panic.
    assert_eq!(d.at(2), 0.0);
    assert_eq!(d.at(usize::MAX), 0.0);
    assert_eq!(d.at(1 << 30), 0.0);
    let truncated_codes = Sq8Decoded {
        dims: 1,
        lo: 5.0,
        span: 0.0,
        codes: &[],
    };
    assert_eq!(truncated_codes.at(0), 0.0);
}

#[test]
fn quant_parse_roundtrip() {
    let good = [
        ("none", Quant::None),
        ("NONE", Quant::None),
        ("sq8", Quant::SQ8),
        ("SQ8", Quant::SQ8),
        ("scalar8", Quant::SQ8),
        ("SCALAR8", Quant::SQ8),
    ];
    for (input, want) in good {
        let got = parse_quant(input);
        assert_eq!(got, Some(want), "ParseQuant({input:?})");
        assert_eq!(got.unwrap().name(), got.unwrap().to_string());
    }
    for bad in ["", "pq", "sq", "scalar", "sq8 ", "\u{017f}q8", "non\u{e9}"] {
        assert_eq!(parse_quant(bad), None, "ParseQuant({bad:?})");
    }
    assert_eq!((Quant::None).name(), "none");
    assert_eq!((Quant::SQ8).name(), "sq8");
    assert_eq!(Quant::try_from(7u8).unwrap_err(), Error::InvalidQuant);
}

#[test]
fn decoded_bounds_and_forced_lengths() {
    // Decoded.at must not panic on malformed views or out-of-range indices.
    let d = Decoded {
        dims: 2,
        payload: &[0, 0, 0, 0],
    };
    assert_eq!(d.at(0), 0.0);
    assert_eq!(d.at(1), 0.0);
    assert_eq!(d.at(2), 0.0);
    assert_eq!(d.at(usize::MAX), 0.0);
    assert_eq!(d.at(1 << 30), 0.0);
    let short = Decoded {
        dims: 2,
        payload: &[0, 0],
    };
    assert_eq!(short.at(0), 0.0);
    assert_eq!(short.at(1), 0.0);
    // Truncated payload: readable prefix works, missing element returns 0.
    let partial = Decoded {
        dims: 2,
        payload: &[0, 0, 0x80, 0x3f],
    };
    assert_eq!(partial.at(0), 1.0);
    assert_eq!(partial.at(1), 0.0);

    // Decode accepts any structurally valid float payload, including NaN bits
    // (finiteness is an encode/parse invariant; Zig Decode is structural).
    let nan_bits = f32::NAN.to_bits();
    let mut raw = vec![0u8; 6];
    raw[0..2].copy_from_slice(&1u16.to_le_bytes());
    raw[2..6].copy_from_slice(&nan_bits.to_le_bytes());
    let nd = must_decode(&raw);
    assert!(nd.at(0).is_nan());
    let owned = decode(&raw).unwrap();
    assert_eq!(owned.len(), 1);
    assert!(owned[0].is_nan());
    assert_eq!(owned[0].to_bits(), nan_bits);
}

#[test]
fn hostile_vector_bytes_never_panic() {
    let mut rng = TestRng::new(0x5EED);
    for _ in 0..400 {
        let g = gen_garbage(&mut rng, 40);
        // Byte level: accepted iff structurally intact, every element readable.
        match decode_view(&g) {
            Ok(d) => {
                assert_eq!(encoded_len(d.dims), g.len());
                for j in 0..d.dims as usize {
                    let _ = d.at(j);
                }
                let owned = decode(&g).unwrap();
                assert_eq!(owned.len(), d.dims as usize);
            }
            Err(e) => {
                assert_eq!(e, Error::Corruption);
                assert_eq!(decode(&g).unwrap_err(), Error::Corruption);
            }
        }
        // Text level: random bytes either parse or fail with BadVector only.
        let lossy = String::from_utf8_lossy(&g);
        match parse_text(&lossy, None) {
            Ok(v) => {
                assert!(decode_view(&v).is_ok());
                assert!(decode(&v).is_ok());
            }
            Err(e) => assert_eq!(e, Error::BadVector),
        }
        if let Ok(text) = std::str::from_utf8(&g) {
            match parse_text(text, None) {
                Ok(v) => assert!(decode_view(&v).is_ok()),
                Err(e) => assert_eq!(e, Error::BadVector),
            }
        }
    }

    // Pair level: two hostile 32-byte buffers (a length that can never be a
    // canonical vector because 2+4*dims is 2 mod 4) feed every metric; only
    // the documented error subset may surface.
    let metrics = [Metric::L2, Metric::Cosine, Metric::InnerProduct];
    for _ in 0..200 {
        let a = gen_fixed(&mut rng, 32);
        let b = gen_fixed(&mut rng, 32);
        for m in metrics {
            match m.distance(&a, &b) {
                Ok(d) => assert!(!d.is_infinite()),
                Err(e) => assert!(
                    matches!(
                        e,
                        Error::Corruption | Error::DimensionMismatch | Error::ZeroNorm
                    ),
                    "unexpected distance error from {m}: {e}"
                ),
            }
        }
        // Random buffers of arbitrary length may decode with arbitrary float
        // bits; Distance must still return only documented errors or a value.
        for m in metrics {
            let ga = gen_garbage(&mut rng, 40);
            let gb = gen_garbage(&mut rng, 40);
            if let Err(e) = m.distance(&ga, &gb) {
                assert!(
                    matches!(
                        e,
                        Error::Corruption | Error::DimensionMismatch | Error::ZeroNorm
                    ),
                    "unexpected distance error from {m}: {e}"
                );
            }
        }
    }
}
