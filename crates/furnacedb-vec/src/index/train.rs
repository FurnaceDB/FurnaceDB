//! IVF assignment, nearest-list selection and deterministic k-means++ training.

use std::cmp::Ordering;

use crate::codec::{decode_view, Metric, MAX_DIMS};
use crate::error::{Error, Result};

use super::{MAX_LISTS, TRAIN_SEED};

/// Tiny deterministic SplitMix64 PRNG for training initialization.
///
/// 对应 Zig: `vec_index.zig::SplitMix64`; 对应 Go: `vec_index.go splitMix64`
#[derive(Debug, Clone)]
pub struct SplitMix64 {
    state: u64,
}

impl SplitMix64 {
    /// Creates a generator seeded with `seed`.
    ///
    /// 对应 Zig: `SplitMix64{ .s = seed }`; 对应 Go: `splitMix64{s: seed}`
    pub fn new(seed: u64) -> Self {
        Self { state: seed }
    }

    /// Returns the next 64-bit value in the stream.
    ///
    /// 对应 Zig: `SplitMix64.next`; 对应 Go: `splitMix64.next`
    #[allow(clippy::should_implement_trait)]
    pub fn next(&mut self) -> u64 {
        self.state = self.state.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.state;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }

    /// Returns a uniform value in `[0, 1)` using the top 53 bits.
    ///
    /// 对应 Zig: `SplitMix64.unit`; 对应 Go: `splitMix64.unit`
    pub fn unit(&mut self) -> f64 {
        (self.next() >> 11) as f64 / 9007199254740992.0
    }
}

fn dist_l2_sq(a: &[f32], b: &[f32]) -> f64 {
    let mut acc = 0.0f64;
    for i in 0..a.len() {
        let d = a[i] as f64 - b[i] as f64;
        let sq = d * d;
        acc += sq;
    }
    acc
}

fn dist_cosine(a: &[f32], b: &[f32]) -> Result<f64> {
    let mut dot = 0.0f64;
    let mut na = 0.0f64;
    let mut nb = 0.0f64;
    for i in 0..a.len() {
        let fx = a[i] as f64;
        let fy = b[i] as f64;
        dot += fx * fy;
        na += fx * fx;
        nb += fy * fy;
    }
    if na == 0.0 || nb == 0.0 {
        return Err(Error::ZeroNorm);
    }
    Ok(1.0 - dot / (na.sqrt() * nb.sqrt()))
}

fn dist_neg_ip(a: &[f32], b: &[f32]) -> f64 {
    let mut dot = 0.0f64;
    for i in 0..a.len() {
        dot += a[i] as f64 * b[i] as f64;
    }
    -dot
}

fn metric_dist(metric: Metric, a: &[f32], b: &[f32]) -> Result<f64> {
    if a.len() != b.len() {
        return Err(Error::DimensionMismatch);
    }
    match metric {
        Metric::L2 => Ok(dist_l2_sq(a, b)),
        Metric::Cosine => dist_cosine(a, b),
        Metric::InnerProduct => Ok(dist_neg_ip(a, b)),
    }
}

/// Returns the nearest centroid index for one vector.
///
/// A zero-norm cosine encounter scores `+Inf` rather than failing: assignment
/// is internal routing, while the user-visible cosine distance function stays
/// loud. Ties keep the lower centroid index. An empty centroid slice returns
/// [`Error::Corruption`].
///
/// 对应 Zig: `vec_index.zig::assign`; 对应 Go: `vec_index.go Assign`
pub fn assign(metric: Metric, centroids: &[Vec<f32>], v: &[f32]) -> Result<u32> {
    if centroids.is_empty() {
        return Err(Error::Corruption);
    }
    let mut best: u32 = 0;
    let mut best_d = f64::INFINITY;
    for (i, c) in centroids.iter().enumerate() {
        if c.len() != v.len() {
            return Err(Error::DimensionMismatch);
        }
        let d = match metric_dist(metric, c, v) {
            Ok(d) => d,
            Err(Error::ZeroNorm) => f64::INFINITY,
            Err(e) => return Err(e),
        };
        if d < best_d {
            best_d = d;
            best = u32::try_from(i).map_err(|_| Error::Corruption)?;
        }
    }
    Ok(best)
}

fn compare_distance(a: f64, b: f64) -> Ordering {
    match a.partial_cmp(&b) {
        Some(ord) => ord,
        None => match (a.is_nan(), b.is_nan()) {
            (true, false) => Ordering::Greater,
            (false, true) => Ordering::Less,
            _ => Ordering::Equal,
        },
    }
}

/// Returns the `nprobe` nearest list ids for a query in ascending distance
/// order. Ties keep the lower list index first.
///
/// All centroid dimensions are validated even when `nprobe` is zero. An empty
/// centroid slice returns [`Error::Corruption`].
///
/// 对应 Zig: `vec_index.zig::nearestLists`;
/// 对应 Go: `vec_index.go NearestLists`
pub fn nearest_lists(
    metric: Metric,
    centroids: &[Vec<f32>],
    query: &[f32],
    nprobe: u32,
) -> Result<Vec<u32>> {
    if centroids.is_empty() {
        return Err(Error::Corruption);
    }
    let np = (nprobe as usize).min(centroids.len());
    let mut scored: Vec<(f64, u32)> = Vec::with_capacity(centroids.len());
    for (i, c) in centroids.iter().enumerate() {
        if c.len() != query.len() {
            return Err(Error::DimensionMismatch);
        }
        let d = match metric_dist(metric, c, query) {
            Ok(d) => d,
            Err(Error::ZeroNorm) => f64::INFINITY,
            Err(e) => return Err(e),
        };
        let idx = u32::try_from(i).map_err(|_| Error::Corruption)?;
        scored.push((d, idx));
    }
    // Stable ascending distance; explicit index tie-break matches Go's
    // stable sort for finite values and stays deterministic for hostile NaNs.
    scored.sort_by(|a, b| compare_distance(a.0, b.0).then_with(|| a.1.cmp(&b.1)));
    let mut out = Vec::with_capacity(np);
    for &(_, idx) in scored.iter().take(np) {
        out.push(idx);
    }
    Ok(out)
}

fn nearest_centroid_dist(metric: Metric, cents: &[Vec<f32>], r: &[f32]) -> Result<f64> {
    let mut best = f64::INFINITY;
    for c in cents {
        let d = match metric_dist(metric, c, r) {
            Ok(d) => d,
            Err(Error::ZeroNorm) => f64::INFINITY,
            Err(e) => return Err(e),
        };
        if d < best {
            best = d;
        }
    }
    Ok(best)
}

fn equal_float32_bits(a: &[f32], b: &[f32]) -> bool {
    a.len() == b.len()
        && a.iter()
            .zip(b.iter())
            .all(|(x, y)| x.to_bits() == y.to_bits())
}

/// Trains `lists` centroids over canonical vectors.
///
/// Deterministic: k-means++ seeding plus Lloyd iterations, all from
/// [`TRAIN_SEED`]. Empty input yields deterministic pseudo-centroids
/// (unit-normalized for cosine, uniform(-1, 1) otherwise).
///
/// # Errors
/// Returns [`Error::BadVectorIndex`] for `lists == 0`,
/// `lists > MAX_LISTS`, or invalid `dims`; propagates decode corruption and
/// dimension mismatches from input vectors.
///
/// 对应 Zig: `vec_index.zig::train`; 对应 Go: `vec_index.go Train`
pub fn train(metric: Metric, dims: u16, vecs: &[Vec<u8>], lists: u32) -> Result<Vec<Vec<f32>>> {
    if lists == 0 || lists > MAX_LISTS {
        return Err(Error::BadVectorIndex);
    }
    if dims == 0 || dims as usize > MAX_DIMS {
        return Err(Error::BadVectorIndex);
    }
    let dims_usize = dims as usize;
    // Materialize rows as f32 (validates every input vector).
    let mut rows: Vec<Vec<f32>> = Vec::with_capacity(vecs.len());
    for v in vecs {
        let d = decode_view(v)?;
        if d.dims != dims {
            return Err(Error::DimensionMismatch);
        }
        let mut row = Vec::with_capacity(dims_usize);
        for i in 0..dims_usize {
            let x = d.at(i);
            if !x.is_finite() {
                return Err(Error::NonFinite);
            }
            row.push(x);
        }
        rows.push(row);
    }
    let mut rng = SplitMix64::new(TRAIN_SEED);
    let nl = lists as usize;
    let mut cents: Vec<Vec<f32>> = Vec::with_capacity(nl);
    if rows.is_empty() {
        // No data: deterministic pseudo-centroids (unit-ish for cosine,
        // uniform(-1,1) otherwise).
        for _ in 0..nl {
            let mut row = Vec::with_capacity(dims_usize);
            let mut norm = 0.0f64;
            for _ in 0..dims_usize {
                let x = (rng.unit() * 2.0 - 1.0) as f32;
                row.push(x);
                norm += (x as f64) * (x as f64);
            }
            if metric == Metric::Cosine && norm > 0.0 {
                let inv = 1.0 / norm.sqrt();
                for x in &mut row {
                    *x = ((*x as f64) * inv) as f32;
                }
            }
            cents.push(row);
        }
        return Ok(cents);
    }
    // k-means++ seeding.
    let first = (rng.next() % rows.len() as u64) as usize;
    cents.push(rows[first].clone());
    while cents.len() < nl {
        // Squared-distance-weighted draw (k-means++ D^2).
        let mut total = 0.0f64;
        for r in &rows {
            let best = nearest_centroid_dist(metric, &cents, r)?;
            let sq = best * best;
            total += sq;
        }
        let mut pick: &[f32] = &rows[rows.len() - 1];
        if total > 0.0 && !total.is_infinite() && !total.is_nan() {
            let mut target = rng.unit() * total;
            for r in &rows {
                let best = nearest_centroid_dist(metric, &cents, r)?;
                let sq = best * best;
                target -= sq;
                if target <= 0.0 {
                    pick = r;
                    break;
                }
            }
        }
        // Duplicate seeds collapse (identical pick twice): nudge deterministically.
        let dup = cents.iter().any(|c| equal_float32_bits(c, pick));
        let mut row = pick.to_vec();
        if dup {
            row[0] += 1e-3_f32;
        }
        cents.push(row);
    }
    // Lloyd iterations (capped; early stop on zero moves).
    for _ in 0..25 {
        let mut counts = vec![0usize; nl];
        let mut sums = vec![vec![0.0f64; dims_usize]; nl];
        for r in &rows {
            let li = assign(metric, &cents, r)? as usize;
            if li >= nl {
                return Err(Error::Corruption);
            }
            counts[li] += 1;
            for (j, &x) in r.iter().enumerate() {
                sums[li][j] += x as f64;
            }
        }
        let mut moved = 0usize;
        for (li, c) in cents.iter_mut().enumerate() {
            if counts[li] == 0 {
                continue; // empty list keeps its seed
            }
            for j in 0..dims_usize {
                let nv = (sums[li][j] / counts[li] as f64) as f32;
                if nv != c[j] {
                    moved += 1;
                }
                c[j] = nv;
            }
        }
        if moved == 0 {
            break;
        }
    }
    if cents.iter().any(|row| row.iter().any(|x| !x.is_finite())) {
        return Err(Error::NonFinite);
    }
    Ok(cents)
}
