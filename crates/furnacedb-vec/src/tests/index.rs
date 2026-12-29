//! IVF index/key/centroid tests ported from `vec/vec_index_test.go`.

use super::*;

fn must_encode_centroids(dims: u16, cents: &[Vec<f32>], quant: Quant) -> Vec<u8> {
    encode_centroids(dims, cents, quant).unwrap_or_else(|e| {
        panic!(
            "EncodeCentroids({dims}, {} rows, {quant}): {e}",
            cents.len()
        )
    })
}

fn must_decode_centroids(img: &[u8], dims: u16, lists: u32, quant: Quant) -> Vec<Vec<f32>> {
    decode_centroids(img, dims, lists, quant).unwrap_or_else(|e| {
        panic!("DecodeCentroids(dims={dims}, lists={lists}, quant={quant}): {e}")
    })
}

fn must_train(metric: Metric, dims: u16, vecs: &[Vec<u8>], lists: u32) -> Vec<Vec<f32>> {
    train(metric, dims, vecs, lists)
        .unwrap_or_else(|e| panic!("Train({metric}, {dims}, {} vecs, {lists}): {e}", vecs.len()))
}

#[test]
fn train_separates_obvious_clusters_deterministically() {
    // Two tight clusters on the x axis.
    let mut raw = Vec::with_capacity(20);
    for i in 0..20 {
        let x: f32 = if i < 10 {
            i as f32 * 0.01
        } else {
            100.0 + i as f32 * 0.01
        };
        raw.push(must_encode(&[x, 0.0]));
    }
    let c1 = train(Metric::L2, 2, &raw, 2).unwrap();
    let c2 = train(Metric::L2, 2, &raw, 2).unwrap();
    // Deterministic: identical runs, identical centroids.
    assert_eq!(c1.len(), c2.len());
    for (a, b) in c1.iter().zip(c2.iter()) {
        assert_eq!(a.len(), b.len());
        for (x, y) in a.iter().zip(b.iter()) {
            assert_eq!(x, y);
        }
    }
    // Separated: one centroid near 0, one near 100.
    let mut lo = c1[0][0];
    let mut hi = c1[1][0];
    if hi < lo {
        std::mem::swap(&mut lo, &mut hi);
    }
    assert!(lo < 1.0, "lo = {lo}, want < 1");
    assert!(hi > 99.0, "hi = {hi}, want > 99");
    // Assignment agrees: nearby points share a list.
    let q = must_encode(&[0.02, 0.0]);
    let qd = must_decode(&q);
    let qrow = [qd.at(0), qd.at(1)];
    let la = assign(Metric::L2, &c1, &qrow).unwrap();
    let near = must_encode(&[0.05, 0.0]);
    let nd = must_decode(&near);
    let nrow = [nd.at(0), nd.at(1)];
    let lb = assign(Metric::L2, &c1, &nrow).unwrap();
    assert_eq!(la, lb, "nearby points assigned to different lists");
}

#[test]
fn empty_training_yields_deterministic_pseudo_centroids() {
    let no_vecs: Vec<Vec<u8>> = Vec::new();
    let c1 = train(Metric::Cosine, 4, &no_vecs, 3).unwrap();
    let c2 = train(Metric::Cosine, 4, &no_vecs, 3).unwrap();
    assert_eq!(c1.len(), 3);
    for i in 0..c1.len() {
        assert_eq!(c1[i].len(), 4);
        assert_eq!(c2[i].len(), 4);
        let mut norm = 0.0f64;
        for j in 0..c1[i].len() {
            assert_eq!(c1[i][j], c2[i][j], "c1[{i}][{j}]");
            assert!(
                c1[i][j].is_finite(),
                "non-finite pseudo-centroid value {}",
                c1[i][j]
            );
            norm += c1[i][j] as f64 * c1[i][j] as f64;
        }
        assert!(
            approx_eq(norm.sqrt(), 1.0, 1e-5),
            "cosine pseudo-centroid {i} norm = {}",
            norm.sqrt()
        );
    }

    // Anchor the SplitMix64 stream (first four uniform(-1,1) draws).
    let lc = train(Metric::L2, 4, &no_vecs, 1).unwrap();
    let want_bits = [0x3e807a51u32, 0x3dc9faf3, 0xbe60d329, 0xbf50e83e];
    for (j, want) in want_bits.into_iter().enumerate() {
        assert_eq!(lc[0][j].to_bits(), want, "l2 pseudo-centroid[0][{j}]");
    }

    // Non-cosine pseudo-centroids are uniform in [-1,1].
    let ic = train(Metric::InnerProduct, 4, &no_vecs, 4).unwrap();
    assert_eq!(ic.len(), 4);
    for (i, row) in ic.iter().enumerate() {
        for (j, &x) in row.iter().enumerate() {
            assert!(
                (-1.0..=1.0).contains(&x) && !x.is_nan(),
                "ip pseudo-centroid[{i}][{j}] = {x} out of [-1,1]"
            );
        }
    }
}

#[test]
fn centroid_image_roundtrips_with_validation() {
    let cents = vec![vec![1.0f32, 2.0], vec![3.0, 4.0]];
    let img = encode_centroids(2, &cents, Quant::None).unwrap();
    // Header: nlists uvarint ++ dims u16 LE ++ quant u8.
    assert_eq!(img.len(), 4 + 2 * 2 * 4);
    assert_eq!(&img[..4], &[2, 2, 0, 0]);
    let back = decode_centroids(&img, 2, 2, Quant::None).unwrap();
    assert_eq!(back.len(), 2);
    assert_eq!(back[0], vec![1.0, 2.0]);
    assert_eq!(back[1], vec![3.0, 4.0]);

    // Wrong expectations and truncation fail loudly.
    let mut trailing = img.clone();
    trailing.push(0);
    let bad_calls = [
        ("wrong_dims", img.clone(), 3, 2, Quant::None),
        ("wrong_lists", img.clone(), 2, 3, Quant::None),
        (
            "truncated",
            img[..img.len() - 1].to_vec(),
            2,
            2,
            Quant::None,
        ),
        ("garbage", vec![9, 9, 9], 2, 2, Quant::None),
        ("quant_divergence", img.clone(), 2, 2, Quant::SQ8),
        ("empty", vec![], 2, 2, Quant::None),
        ("trailing", trailing, 2, 2, Quant::None),
    ];
    for (name, buf, dims, lists, q) in &bad_calls {
        assert_eq!(
            decode_centroids(buf, *dims, *lists, *q).unwrap_err(),
            Error::Corruption,
            "bad call {name}"
        );
    }
}

#[test]
fn sq8_centroid_images_are_4x_smaller_within_tolerance() {
    // 64 dims: payload dominates the 10B/row sq8 header.
    let mut c0 = vec![0.0f32; 64];
    let mut c1 = vec![0.0f32; 64];
    for i in 0..64 {
        c0[i] = i as f32 - 32.0;
        c1[i] = 100.0 + i as f32 * 0.5;
    }
    let cents = vec![c0.clone(), c1.clone()];
    let full = encode_centroids(64, &cents, Quant::None).unwrap();
    let small = encode_centroids(64, &cents, Quant::SQ8).unwrap();
    assert_eq!(full.len(), 516);
    assert_eq!(small.len(), 152);
    assert!(small.len() * 3 < full.len());
    let back = decode_centroids(&small, 64, 2, Quant::SQ8).unwrap();
    for (r, want) in cents.iter().enumerate() {
        let mut lo = want[0];
        let mut hi = want[0];
        for &x in &want[1..] {
            lo = if x < lo { x } else { lo };
            hi = if x > hi { x } else { hi };
        }
        let tol = (((hi - lo) / 255.0f32) / 2.0f32) as f64 + 1e-4;
        for (j, &w) in want.iter().enumerate() {
            let got = back[r][j];
            assert!(
                approx_eq(got as f64, w as f64, tol),
                "row {r} col {j} = {got}, want {w} +- {tol}"
            );
        }
    }
    // Truncation and tag tampering fail loudly.
    assert_eq!(
        decode_centroids(&small[..small.len() - 1], 64, 2, Quant::SQ8).unwrap_err(),
        Error::Corruption
    );
    let mut tampered = small.clone();
    // Flip the quant tag byte (position: 1 + 2 for nlists=2 single byte).
    tampered[3] = 7;
    assert_eq!(
        decode_centroids(&tampered, 64, 2, Quant::SQ8).unwrap_err(),
        Error::Corruption
    );
    assert_eq!(
        decode_centroids(&small, 64, 2, Quant::None).unwrap_err(),
        Error::Corruption
    );
}

#[test]
fn key_layout_is_prefix_scannable() {
    let fam = posting_family("docs", "iv");
    let p0 = posting_prefix("docs", "iv", 0);
    let p1 = posting_prefix("docs", "iv", 1);
    assert!(p0.starts_with(&fam));
    assert!(!p1.starts_with(&p0));
    let k = posting_key("docs", "iv", 0, b"pk");
    assert!(k.starts_with(&p0));
    let ck = centroids_key("docs", "iv");
    assert!(!ck.starts_with(&fam));

    // Reserved constants.
    assert_eq!(VEC_PFX, b"\x00__vec__/");
    assert_eq!(NULL_LIST, u32::MAX);
    assert_eq!(TRAIN_SEED, 0x564543544F524156);
    assert_eq!(MAX_LISTS, 4096);
    assert_eq!(MAX_DIMS, 4096);

    let pfx = VEC_PFX;
    let exact: Vec<(&str, Vec<u8>, Vec<u8>)> = vec![
        (
            "centroids_key",
            centroids_key("docs", "iv"),
            cat(&[pfx, b"c/docs/iv"]),
        ),
        (
            "posting_family",
            posting_family("docs", "iv"),
            cat(&[pfx, b"p/docs/iv/"]),
        ),
        (
            "posting_prefix_zero",
            posting_prefix("docs", "iv", 0),
            cat(&[pfx, b"p/docs/iv/", &[0, 0, 0, 0], b"/"]),
        ),
        (
            "posting_prefix_be",
            posting_prefix("docs", "iv", 0x01020304),
            cat(&[pfx, b"p/docs/iv/", &[1, 2, 3, 4], b"/"]),
        ),
        (
            "posting_prefix_null",
            posting_prefix("docs", "iv", NULL_LIST),
            cat(&[pfx, b"p/docs/iv/", &[0xff, 0xff, 0xff, 0xff], b"/"]),
        ),
        (
            "posting_key",
            posting_key("docs", "iv", 0x01020304, &[0xde, 0xad]),
            cat(&[pfx, b"p/docs/iv/", &[1, 2, 3, 4], b"/", &[0xde, 0xad]]),
        ),
        (
            "empty_centroids_key",
            centroids_key("", ""),
            cat(&[pfx, b"c//"]),
        ),
        ("empty_family", posting_family("", ""), cat(&[pfx, b"p///"])),
        (
            "empty_prefix",
            posting_prefix("", "", 0),
            cat(&[pfx, b"p///", &[0, 0, 0, 0], b"/"]),
        ),
        (
            "binary_names",
            posting_key("t\0x", "i\u{00ff}", 2, &[]),
            cat(&[
                pfx,
                b"p/",
                "t\0x".as_bytes(),
                b"/",
                "i\u{00ff}".as_bytes(),
                b"/",
                &[0, 0, 0, 2],
                b"/",
            ]),
        ),
    ];
    for (name, got, want) in exact {
        assert_eq!(got, want, "{name}");
    }

    // PostingKey owns its bytes: mutating pkenc afterwards must not alter it.
    let mut pk = vec![1u8, 2, 3];
    let owned = posting_key("docs", "iv", 4, &pk);
    pk[0] = 0xff;
    assert_eq!(owned[owned.len() - 3], 1);
    // Keys sharing a list prefix sort by pkenc.
    let ka = posting_key("docs", "iv", 4, &[1]);
    let kb = posting_key("docs", "iv", 4, &[2]);
    assert!(ka < kb);
}

#[test]
#[allow(clippy::type_complexity)]
fn assign_edge_cases() {
    let metrics = [Metric::L2, Metric::Cosine, Metric::InnerProduct];
    for m in metrics {
        assert_eq!(assign(m, &[], &[1.0]).unwrap_err(), Error::Corruption);
        let one = vec![vec![1.0f32, 2.0]];
        assert_eq!(
            assign(m, &one, &[1.0]).unwrap_err(),
            Error::DimensionMismatch
        );
        assert_eq!(
            assign(m, &one, &[1.0, 2.0, 3.0]).unwrap_err(),
            Error::DimensionMismatch
        );
    }
    assert_eq!(Metric::try_from(42u8).unwrap_err(), Error::InvalidMetric);

    let cents = vec![vec![0.0f32, 0.0], vec![10.0, 0.0]];
    let cases: Vec<(&str, Metric, Vec<Vec<f32>>, Vec<f32>, u32)> = vec![
        (
            "l2_near_first",
            Metric::L2,
            cents.clone(),
            vec![2.0, 0.0],
            0,
        ),
        (
            "l2_near_second",
            Metric::L2,
            cents.clone(),
            vec![8.0, 0.0],
            1,
        ),
        (
            "l2_tie_first_wins",
            Metric::L2,
            cents.clone(),
            vec![5.0, 0.0],
            0,
        ),
        (
            "ip_prefers_positive",
            Metric::InnerProduct,
            vec![vec![1.0, 0.0], vec![-1.0, 0.0]],
            vec![2.0, 0.0],
            0,
        ),
        (
            "ip_prefers_negative",
            Metric::InnerProduct,
            vec![vec![1.0, 0.0], vec![-1.0, 0.0]],
            vec![-2.0, 0.0],
            1,
        ),
        (
            "cosine_direction",
            Metric::Cosine,
            vec![vec![1.0, 0.0], vec![0.0, 1.0]],
            vec![0.9, 0.1],
            0,
        ),
        (
            "cosine_zero_query_all_inf",
            Metric::Cosine,
            vec![vec![1.0, 0.0], vec![0.0, 1.0]],
            vec![0.0, 0.0],
            0,
        ),
        (
            "cosine_zero_centroid_skipped",
            Metric::Cosine,
            vec![vec![0.0, 0.0], vec![1.0, 0.0]],
            vec![1.0, 0.0],
            1,
        ),
        (
            "cosine_zero_query_skips_all",
            Metric::Cosine,
            vec![vec![0.0, 0.0], vec![1.0, 0.0]],
            vec![0.0, 0.0],
            0,
        ),
    ];
    for (name, metric, cents, v, want) in cases {
        let got = assign(metric, &cents, &v).unwrap_or_else(|e| panic!("{name}: {e}"));
        assert_eq!(got, want, "{name}");
    }
}

#[test]
#[allow(clippy::type_complexity)]
fn nearest_lists_edge_cases() {
    let metrics = [Metric::L2, Metric::Cosine, Metric::InnerProduct];
    for m in metrics {
        assert_eq!(
            nearest_lists(m, &[], &[1.0], 1).unwrap_err(),
            Error::Corruption
        );
        let one = vec![vec![1.0f32, 2.0]];
        assert_eq!(
            nearest_lists(m, &one, &[1.0], 1).unwrap_err(),
            Error::DimensionMismatch
        );
        // Even nprobe=0 validates dimensions.
        assert_eq!(
            nearest_lists(m, &one, &[1.0], 0).unwrap_err(),
            Error::DimensionMismatch
        );
    }
    assert_eq!(Metric::try_from(42u8).unwrap_err(), Error::InvalidMetric);

    let cases: Vec<(&str, Metric, Vec<Vec<f32>>, Vec<f32>, u32, Vec<u32>)> = vec![
        (
            "l2_order_and_subset",
            Metric::L2,
            vec![
                vec![0.0, 0.0],
                vec![10.0, 0.0],
                vec![5.0, 0.0],
                vec![20.0, 0.0],
            ],
            vec![4.9, 0.0],
            2,
            vec![2, 0],
        ),
        (
            "l2_all_when_nprobe_large",
            Metric::L2,
            vec![
                vec![0.0, 0.0],
                vec![10.0, 0.0],
                vec![5.0, 0.0],
                vec![20.0, 0.0],
            ],
            vec![4.9, 0.0],
            10,
            vec![2, 0, 1, 3],
        ),
        (
            "l2_ties_lower_index_first",
            Metric::L2,
            vec![
                vec![1.0, 0.0],
                vec![-1.0, 0.0],
                vec![0.0, 1.0],
                vec![0.0, -1.0],
            ],
            vec![0.0, 0.0],
            2,
            vec![0, 1],
        ),
        (
            "cosine_zero_norm_last",
            Metric::Cosine,
            vec![vec![0.0, 0.0], vec![1.0, 0.0], vec![0.0, 1.0]],
            vec![1.0, 0.0],
            3,
            vec![1, 2, 0],
        ),
        (
            "cosine_zero_query_all_tied",
            Metric::Cosine,
            vec![vec![1.0, 0.0], vec![0.0, 1.0], vec![-1.0, 0.0]],
            vec![0.0, 0.0],
            2,
            vec![0, 1],
        ),
        (
            "ip_order",
            Metric::InnerProduct,
            vec![vec![1.0, 0.0], vec![2.0, 0.0], vec![0.0, 1.0]],
            vec![1.0, 0.0],
            3,
            vec![1, 0, 2],
        ),
        (
            "nprobe_zero",
            Metric::L2,
            vec![vec![1.0, 0.0], vec![2.0, 0.0]],
            vec![0.0, 0.0],
            0,
            vec![],
        ),
    ];
    for (name, metric, cents, query, nprobe, want) in cases {
        let got =
            nearest_lists(metric, &cents, &query, nprobe).unwrap_or_else(|e| panic!("{name}: {e}"));
        assert_eq!(got, want, "{name}");
    }
}

#[test]
#[allow(clippy::type_complexity)]
fn train_validation_and_edge_cases() {
    let no_vecs: Vec<Vec<u8>> = Vec::new();
    let bad_params: Vec<(&str, Metric, u16, &[Vec<u8>], u32, Error)> = vec![
        (
            "lists_zero",
            Metric::L2,
            2,
            &no_vecs,
            0,
            Error::BadVectorIndex,
        ),
        (
            "lists_too_many",
            Metric::L2,
            2,
            &no_vecs,
            MAX_LISTS + 1,
            Error::BadVectorIndex,
        ),
        (
            "dims_zero",
            Metric::L2,
            0,
            &no_vecs,
            2,
            Error::BadVectorIndex,
        ),
        (
            "dims_too_many",
            Metric::L2,
            4097,
            &no_vecs,
            2,
            Error::BadVectorIndex,
        ),
    ];
    for (name, metric, dims, vecs, lists, want) in bad_params {
        assert_eq!(
            train(metric, dims, vecs, lists).unwrap_err(),
            want,
            "{name}"
        );
    }
    assert_eq!(Metric::try_from(42u8).unwrap_err(), Error::InvalidMetric);

    // dim_mismatch
    let vecs = vec![must_encode(&[1.0, 2.0, 3.0])];
    assert_eq!(
        train(Metric::L2, 2, &vecs, 1).unwrap_err(),
        Error::DimensionMismatch
    );
    // corrupt_vector
    let vecs = vec![vec![1u8, 2, 3]];
    assert_eq!(
        train(Metric::L2, 2, &vecs, 1).unwrap_err(),
        Error::Corruption
    );
    // corrupt_before_dims_check
    let vecs = vec![vec![1u8], must_encode(&[1.0, 2.0, 3.0])];
    assert_eq!(
        train(Metric::L2, 2, &vecs, 1).unwrap_err(),
        Error::Corruption
    );
    // Structurally valid bytes carrying NaN/Inf must not poison centroids.
    for bad in [f32::NAN, f32::INFINITY, f32::NEG_INFINITY] {
        let mut raw = must_encode(&[0.0, 0.0]);
        raw[2..6].copy_from_slice(&bad.to_bits().to_le_bytes());
        assert_eq!(
            train(Metric::L2, 2, &[raw.clone()], 1).unwrap_err(),
            Error::NonFinite,
            "train input {bad}"
        );
    }

    // single_list_is_mean
    let vecs = vec![
        must_encode(&[0.0, 0.0]),
        must_encode(&[2.0, 0.0]),
        must_encode(&[4.0, 0.0]),
    ];
    let cents = train(Metric::L2, 2, &vecs, 1).unwrap();
    assert_eq!(cents.len(), 1);
    assert_eq!(cents[0].len(), 2);
    assert_eq!(cents[0], vec![2.0, 0.0]);

    // more_lists_than_rows_deterministic
    let vecs = vec![must_encode(&[0.0, 0.0]), must_encode(&[10.0, 0.0])];
    let c1 = train(Metric::L2, 2, &vecs, 5).unwrap();
    let c2 = train(Metric::L2, 2, &vecs, 5).unwrap();
    assert_eq!(c1.len(), 5);
    for i in 0..c1.len() {
        assert_eq!(c1[i].len(), 2);
        for j in 0..c1[i].len() {
            assert!(c1[i][j].is_finite(), "row {i} non-finite value");
            assert_eq!(c1[i][j], c2[i][j]);
        }
    }

    // cosine_zero_norm_rows
    let zeros = vec![must_encode(&[0.0, 0.0]), must_encode(&[0.0, 0.0])];
    let c1 = train(Metric::Cosine, 2, &zeros, 2).unwrap();
    let c2 = train(Metric::Cosine, 2, &zeros, 2).unwrap();
    assert_eq!(c1.len(), 2);
    assert_eq!(c1[0].len(), 2);
    assert_eq!(c1[1].len(), 2);
    for i in 0..c1.len() {
        for j in 0..c1[i].len() {
            assert!(c1[i][j].is_finite());
            assert_eq!(c1[i][j], c2[i][j]);
        }
    }
}

fn encode_uvarint(mut n: u64) -> Vec<u8> {
    let mut out = Vec::new();
    while n >= 0x80 {
        out.push((n as u8 & 0x7f) | 0x80);
        n >>= 7;
    }
    out.push(n as u8);
    out
}

#[test]
#[allow(clippy::type_complexity)]
fn centroid_image_edge_and_hostile_inputs() {
    // varint_count_boundaries
    for count in [0usize, 1, 127, 128, 130] {
        let cents: Vec<Vec<f32>> = (0..count).map(|i| vec![i as f32]).collect();
        let img = must_encode_centroids(1, &cents, Quant::None);
        let mut want_header = encode_uvarint(count as u64);
        want_header.extend_from_slice(&[1, 0, 0]); // dims 1 LE, quant none
        assert!(
            img.starts_with(&want_header),
            "count {count} header mismatch"
        );
        let back = must_decode_centroids(&img, 1, count as u32, Quant::None);
        assert_eq!(back.len(), count);
        for (i, row) in back.iter().enumerate() {
            assert_eq!(*row, vec![i as f32]);
        }
        let sq = must_encode_centroids(1, &cents, Quant::SQ8);
        let sback = must_decode_centroids(&sq, 1, count as u32, Quant::SQ8);
        assert_eq!(sback.len(), count);
        for (i, row) in sback.iter().enumerate() {
            assert_eq!(*row, vec![i as f32]);
        }
    }

    // empty_image
    let img = must_encode_centroids(2, &[], Quant::None);
    assert_eq!(img, vec![0, 2, 0, 0]);
    let back = must_decode_centroids(&img, 2, 0, Quant::None);
    assert_eq!(back.len(), 0);
    let sq = must_encode_centroids(2, &[], Quant::SQ8);
    assert_eq!(sq, vec![0, 2, 0, 1]);
    let sback = must_decode_centroids(&sq, 2, 0, Quant::SQ8);
    assert_eq!(sback.len(), 0);

    // encode_validation
    let nan = f32::NAN;
    let inf = f32::INFINITY;
    let cases: Vec<(&str, u16, Vec<Vec<f32>>, Quant, Error)> = vec![
        ("dims_zero", 0, vec![], Quant::None, Error::BadVector),
        ("dims_too_many", 4097, vec![], Quant::None, Error::BadVector),
        (
            "row_dim_mismatch",
            2,
            vec![vec![1.0]],
            Quant::None,
            Error::DimensionMismatch,
        ),
        (
            "row_dim_mismatch_sq8",
            2,
            vec![vec![1.0, 2.0, 3.0]],
            Quant::SQ8,
            Error::DimensionMismatch,
        ),
        (
            "nan_none",
            2,
            vec![vec![1.0, 2.0], vec![nan, 0.0]],
            Quant::None,
            Error::NonFinite,
        ),
        (
            "inf_none",
            2,
            vec![vec![inf, 2.0]],
            Quant::None,
            Error::NonFinite,
        ),
        (
            "nan_sq8",
            2,
            vec![vec![1.0, 2.0], vec![0.0, nan]],
            Quant::SQ8,
            Error::NonFinite,
        ),
        (
            "inf_sq8",
            2,
            vec![vec![0.0, inf]],
            Quant::SQ8,
            Error::NonFinite,
        ),
    ];
    for (name, dims, cents, q, want) in cases {
        assert_eq!(
            encode_centroids(dims, &cents, q).unwrap_err(),
            want,
            "{name}"
        );
    }
    assert_eq!(Quant::try_from(7u8).unwrap_err(), Error::InvalidQuant);

    // decode_hostile_headers
    let cents = vec![vec![1.0f32, 2.0], vec![3.0, 4.0]];
    let good_none = must_encode_centroids(2, &cents, Quant::None);
    let good_sq8 = must_encode_centroids(2, &cents, Quant::SQ8);
    let mut none_trailing = good_none.clone();
    none_trailing.push(0);
    let mut sq8_trailing = good_sq8.clone();
    sq8_trailing.push(0);
    let hostile: Vec<(&str, Vec<u8>, u16, u32, Quant)> = vec![
        ("empty", vec![], 2, 2, Quant::None),
        ("varint_truncated", vec![0x80], 2, 2, Quant::None),
        (
            "varint_overflow_6_bytes",
            vec![0x80, 0x80, 0x80, 0x80, 0x80],
            2,
            2,
            Quant::None,
        ),
        (
            "header_truncated_after_varint",
            vec![2, 2],
            2,
            2,
            Quant::None,
        ),
        (
            "header_truncated_before_quant",
            vec![2, 2, 0],
            2,
            2,
            Quant::None,
        ),
        ("dims_zero_image", vec![0, 0, 0, 0], 0, 0, Quant::None),
        (
            "dims_too_many_image",
            vec![0, 0x01, 0x10, 0],
            4097,
            0,
            Quant::None,
        ),
        ("tag_invalid", vec![0, 2, 0, 7], 2, 0, Quant::None),
        ("tag_invalid_255", vec![0, 2, 0, 255], 2, 0, Quant::None),
        (
            "huge_count_none",
            vec![0xff, 0xff, 0xff, 0xff, 0x0f, 2, 0, 0],
            2,
            u32::MAX,
            Quant::None,
        ),
        (
            "huge_count_sq8",
            vec![0xff, 0xff, 0xff, 0xff, 0x0f, 2, 0, 1],
            2,
            u32::MAX,
            Quant::SQ8,
        ),
        ("none_trailing_byte", none_trailing, 2, 2, Quant::None),
        ("sq8_trailing_byte", sq8_trailing, 2, 2, Quant::SQ8),
        (
            "none_wrong_quant_expect",
            good_none.clone(),
            2,
            2,
            Quant::SQ8,
        ),
        (
            "sq8_wrong_quant_expect",
            good_sq8.clone(),
            2,
            2,
            Quant::None,
        ),
        ("none_wrong_dims", good_none.clone(), 1, 2, Quant::None),
        ("sq8_wrong_lists", good_sq8.clone(), 2, 1, Quant::SQ8),
    ];
    for (name, buf, dims, lists, q) in hostile {
        assert_eq!(
            decode_centroids(&buf, dims, lists, q).unwrap_err(),
            Error::Corruption,
            "{name}"
        );
    }

    // Every proper truncation of valid images is corruption.
    for n in 0..good_none.len() {
        assert_eq!(
            decode_centroids(&good_none[..n], 2, 2, Quant::None).unwrap_err(),
            Error::Corruption,
            "none truncation at {n}"
        );
    }
    for n in 0..good_sq8.len() {
        assert_eq!(
            decode_centroids(&good_sq8[..n], 2, 2, Quant::SQ8).unwrap_err(),
            Error::Corruption,
            "sq8 truncation at {n}"
        );
    }

    // Non-canonical (overlong) varint count 0 is accepted, matching Zig/Go.
    let non_canonical = vec![0x80, 0x00, 0x01, 0x00, 0x00];
    let back = decode_centroids(&non_canonical, 1, 0, Quant::None).unwrap();
    assert!(back.is_empty());

    // sq8_row_tampering
    let img = must_encode_centroids(2, &[vec![1.0, 2.0]], Quant::SQ8);
    assert_eq!(img.len(), 4 + 10 + 2);
    // NaN lo.
    let mut b = img.clone();
    b[6..10].copy_from_slice(&nan.to_bits().to_le_bytes());
    assert_eq!(
        decode_centroids(&b, 2, 1, Quant::SQ8).unwrap_err(),
        Error::Corruption
    );
    // Negative span.
    let mut b = img.clone();
    b[10..14].copy_from_slice(&(-1.0f32).to_bits().to_le_bytes());
    assert_eq!(
        decode_centroids(&b, 2, 1, Quant::SQ8).unwrap_err(),
        Error::Corruption
    );
    // Inner dims header disagreement.
    let mut b = img.clone();
    b[4..6].copy_from_slice(&3u16.to_le_bytes());
    assert_eq!(
        decode_centroids(&b, 2, 1, Quant::SQ8).unwrap_err(),
        Error::Corruption
    );
    // Outer quant tag tampering.
    let mut b = img.clone();
    b[3] = 2;
    assert_eq!(
        decode_centroids(&b, 2, 1, Quant::SQ8).unwrap_err(),
        Error::Corruption
    );

    // none_decode_preserves_arbitrary_bits
    let nan_bits = 0x7fc0_0000u32;
    let mut img = vec![1u8, 1, 0, 0];
    img.extend_from_slice(&nan_bits.to_le_bytes());
    let back = must_decode_centroids(&img, 1, 1, Quant::None);
    assert_eq!(back.len(), 1);
    assert_eq!(back[0].len(), 1);
    assert_eq!(back[0][0].to_bits(), nan_bits);
    // Negative zero bit pattern survives bit-exactly.
    let mut img2 = vec![1u8, 1, 0, 0];
    img2.extend_from_slice(&0x8000_0000u32.to_le_bytes());
    let back = must_decode_centroids(&img2, 1, 1, Quant::None);
    assert_eq!(back[0][0].to_bits(), 0x8000_0000);
}

#[test]
fn zig_golden_parity() {
    let cents = vec![vec![1.5f32, -2.0, 3.25, 0.0], vec![100.0, 0.5, -7.0, 2.0]];
    let img_none = must_encode_centroids(4, &cents, Quant::None);
    let want_none =
        decode_hex("020400000000c03f000000c000005040000000000000c8420000003f0000e0c000000040");
    assert_eq!(img_none, want_none);
    let img_sq8 = must_encode_centroids(4, &cents, Quant::SQ8);
    let want_sq8 = decode_hex("020400010400000000c00000a840aa00ff6104000000e0c00000d642ff120015");
    assert_eq!(img_sq8, want_sq8);
    let dec_sq8 = must_decode_centroids(&img_sq8, 4, 2, Quant::SQ8);
    assert_eq!(
        flat_bits(&dec_sq8),
        vec![
            0x3fc00000u32,
            0xc0000000,
            0x40500000,
            0xbb40c000,
            0x42c80000,
            0x3f0d8d90,
            0xc0e00000,
            0x3fe7e7e8,
        ]
    );

    // Two tight clusters on the x axis (Zig vec_index test data).
    let mut raw = Vec::with_capacity(20);
    for i in 0..20 {
        let x: f32 = if i < 10 {
            i as f32 * 0.01
        } else {
            100.0 + i as f32 * 0.01
        };
        raw.push(must_encode(&[x, 0.0]));
    }
    let clusters = train(Metric::L2, 2, &raw, 2).unwrap();
    assert_eq!(
        flat_bits(&clusters),
        vec![0x42c84a3e, 0x00000000, 0x3d3851eb, 0x00000000]
    );

    // Five 3-d points, three lists: exercises k-means++ weighting, duplicate
    // nudging, Lloyd iterations, and all three metrics.
    let pts = [
        [1.0f32, 2.0, 3.0],
        [1.0, 2.0, 3.0],
        [1.0, 2.0, 3.0],
        [5.0, -1.0, 0.5],
        [-4.0, 3.0, 2.5],
    ];
    let mut raw2 = Vec::new();
    for p in pts {
        raw2.push(must_encode(&p));
    }
    let c_l2 = train(Metric::L2, 3, &raw2, 3).unwrap();
    assert_eq!(
        flat_bits(&c_l2),
        vec![
            0x3f800000, 0x40000000, 0x40400000, 0x40a00000, 0xbf800000, 0x3f000000, 0xc0800000,
            0x40400000, 0x40200000,
        ]
    );
    let c_cos = train(Metric::Cosine, 3, &raw2, 3).unwrap();
    assert_eq!(
        flat_bits(&c_cos),
        vec![
            0x3f800000, 0x40000000, 0x40400000, 0x40a00000, 0xbf800000, 0x3f000000, 0xc0800000,
            0x40400000, 0x40200000,
        ]
    );
    let c_ip = train(Metric::InnerProduct, 3, &raw2, 3).unwrap();
    assert_eq!(
        flat_bits(&c_ip),
        vec![
            0xc0800000, 0x40400000, 0x40200000, 0x40a00000, 0xbf800000, 0x3f000000, 0x3f800000,
            0x40000000, 0x40400000,
        ]
    );

    // Empty-input pseudo-centroids pin the SplitMix64 stream and rounding.
    let no_vecs: Vec<Vec<u8>> = Vec::new();
    let empty_l2 = must_train(Metric::L2, 4, &no_vecs, 1);
    assert_eq!(
        flat_bits(&empty_l2),
        vec![0x3e807a51, 0x3dc9faf3, 0xbe60d329, 0xbf50e83e]
    );
    let empty_cos = must_train(Metric::Cosine, 4, &no_vecs, 3);
    assert_eq!(
        flat_bits(&empty_cos),
        vec![
            0x3e90d70f, 0x3de3b415, 0xbe7d7517, 0xbf6b8336, 0xbf61dc25, 0xbeea68f6, 0x3dd793e0,
            0xbcf81f59, 0xbe9c83b8, 0xbf1cd7fa, 0x3e6e363a, 0x3f30d1ec,
        ]
    );
    let empty_ip = must_train(Metric::InnerProduct, 4, &no_vecs, 2);
    assert_eq!(
        flat_bits(&empty_ip),
        vec![
            0x3e807a51, 0x3dc9faf3, 0xbe60d329, 0xbf50e83e, 0xbf44a425, 0xbecc15cd, 0x3dbbb067,
            0xbcd8060f,
        ]
    );

    let got_lists = nearest_lists(
        Metric::L2,
        &[
            vec![0.0, 0.0],
            vec![10.0, 0.0],
            vec![5.0, 0.0],
            vec![20.0, 0.0],
        ],
        &[4.9, 0.0],
        2,
    )
    .unwrap();
    assert_eq!(got_lists, vec![2, 0]);
}

#[test]
fn hostile_centroid_images_never_panic() {
    let mut rng = TestRng::new(0xC0FFEE);
    for i in 0..200 {
        let g = if i < 100 {
            let mut b = vec![0u8; 64];
            for x in &mut b {
                *x = rng.byte();
            }
            b
        } else {
            let n = rng.intn(71);
            let mut b = vec![0u8; n];
            for x in &mut b {
                *x = rng.byte();
            }
            b
        };
        for q in [Quant::None, Quant::SQ8] {
            match decode_centroids(&g, 2, 2, q) {
                Ok(c) => {
                    assert_eq!(c.len(), 2);
                    assert_eq!(c[0].len(), 2);
                    assert_eq!(c[1].len(), 2);
                }
                Err(e) => assert_eq!(e, Error::Corruption),
            }
        }
    }
}

#[test]
fn names_with_slash_or_percent_do_not_collide() {
    assert_ne!(centroids_key("a/b", "c"), centroids_key("a", "b/c"));
    assert_ne!(posting_family("a/b", "c"), posting_family("a", "b/c"));
    assert_ne!(posting_prefix("a/b", "c", 1), posting_prefix("a", "b/c", 1));
    assert_ne!(centroids_key("a%2Fb", "c"), centroids_key("a/b", "c"));
    // Plain names keep legacy bytes (fixture-compatible).
    assert_eq!(
        centroids_key("docs", "iv"),
        b"\x00__vec__/c/docs/iv".to_vec()
    );
}
