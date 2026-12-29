//! IVF vector-index layout, training, and assignment.
//!
//! One posting list per centroid is stored as LSM-native prefix keys so list
//! scans are plain prefix scans:
//! - `c/<table>/<iname>` centroids image
//! - `p/<table>/<iname>/<list BE u32>/<pkenc>` posting -> rowkey bytes
//!   (`0xFFFFFFFF` is the reserved NULL-vector list)
//!
//! Centroids image: `nlists uvarint ++ dims u16 LE ++ quant u8 ++ payload`.
//! Training is seeded-deterministic (SplitMix64, fixed seed). Empty input
//! yields deterministic pseudo-centroids.
//!
//! 对应 Zig: `src/vec/vec_index.zig`
//! 对应 Go: `vec/vec_index.go`

use std::cmp::Ordering;

use crate::codec::{check_dims, decode_view, sq8_decode_view, sq8_encode, Metric, Quant, MAX_DIMS};
use crate::error::{Error, Result};

/// Reserved prefix isolating vector internals from all other keyspaces.
///
/// 对应 Zig: `vec_index.zig::vec_pfx`; 对应 Go: `vec_index.go VecPfx`
pub const VEC_PFX: &[u8] = b"\x00__vec__/";

/// Posting list reserved for NULL-vector rows.
///
/// NULLs have no distance, but the engine sorts NULL first in `ORDER BY`, so
/// an IVF candidate scan must include the null list alongside the nprobe
/// lists; candidates are always re-sorted.
///
/// 对应 Zig: `vec_index.zig::null_list`; 对应 Go: `vec_index.go NullList`
pub const NULL_LIST: u32 = u32::MAX;

/// Fixed training seed: determinism beats randomness here.
///
/// 对应 Zig: `vec_index.zig::train_seed`; 对应 Go: `vec_index.go TrainSeed`
pub const TRAIN_SEED: u64 = 0x5645_4354_4F52_4156;

/// Hard cap on posting lists (key-space sanity + OOM guard).
///
/// 对应 Zig: `vec_index.zig::max_lists`; 对应 Go: `vec_index.go MaxLists`
pub const MAX_LISTS: u32 = 4096;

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

fn append_escaped_component(out: &mut Vec<u8>, value: &str) {
    // Escape '%' and '/' so (table, index) pairs cannot collide through a
    // separator embedded in either name; plain names keep their old bytes.
    for &b in value.as_bytes() {
        match b {
            b'%' => out.extend_from_slice(b"%25"),
            b'/' => out.extend_from_slice(b"%2F"),
            _ => out.push(b),
        }
    }
}

/// Returns the `c/<table>/<iname>` centroids-image key (names escaped).
///
/// 对应 Zig: `vec_index.zig::centroidsKey`;
/// 对应 Go: `vec_index.go CentroidsKey`
pub fn centroids_key(table: &str, iname: &str) -> Vec<u8> {
    let mut out = Vec::with_capacity(VEC_PFX.len() + 2 + table.len() + 1 + iname.len());
    out.extend_from_slice(VEC_PFX);
    out.extend_from_slice(b"c/");
    append_escaped_component(&mut out, table);
    out.push(b'/');
    append_escaped_component(&mut out, iname);
    out
}

/// Returns the `p/<table>/<iname>/` posting-list family prefix.
///
/// 对应 Zig: `vec_index.zig::postingFamily`;
/// 对应 Go: `vec_index.go PostingFamily`
pub fn posting_family(table: &str, iname: &str) -> Vec<u8> {
    let mut out = Vec::with_capacity(VEC_PFX.len() + 2 + table.len() + 1 + iname.len() + 1);
    out.extend_from_slice(VEC_PFX);
    out.extend_from_slice(b"p/");
    append_escaped_component(&mut out, table);
    out.push(b'/');
    append_escaped_component(&mut out, iname);
    out.push(b'/');
    out
}

/// Returns one list's scan prefix: family + `list` big-endian u32 + `'/'`.
///
/// 对应 Zig: `vec_index.zig::postingPrefix`;
/// 对应 Go: `vec_index.go PostingPrefix`
pub fn posting_prefix(table: &str, iname: &str, list: u32) -> Vec<u8> {
    let mut out = posting_family(table, iname);
    out.extend_from_slice(&list.to_be_bytes());
    out.push(b'/');
    out
}

/// Returns the full posting key: list prefix + `pkenc`.
///
/// The returned key owns its bytes and never aliases `pkenc`.
///
/// 对应 Zig: `vec_index.zig::postingKey`;
/// 对应 Go: `vec_index.go PostingKey`
pub fn posting_key(table: &str, iname: &str, list: u32, pkenc: &[u8]) -> Vec<u8> {
    let mut out = posting_prefix(table, iname, list);
    out.extend_from_slice(pkenc);
    out
}

fn append_uvarint(mut n: u64, out: &mut Vec<u8>) {
    while n >= 0x80 {
        out.push((n as u8 & 0x7f) | 0x80);
        n >>= 7;
    }
    out.push(n as u8);
}

/// Encodes centroids (each a `dims`-long f32 row) to the image layout:
/// `nlists uvarint ++ dims u16 LE ++ quant u8 ++ payload`.
///
/// The quantization tag is self-describing; [`decode_centroids`] cross-checks
/// it against the catalog definition.
///
/// # Errors
/// Returns [`Error::DimensionMismatch`] for a row whose length differs from
/// `dims`, [`Error::BadVector`] for invalid dims, and [`Error::NonFinite`]
/// for NaN/Inf rows or SQ8 span overflow.
///
/// 对应 Zig: `vec_index.zig::encodeCentroids`;
/// 对应 Go: `vec_index.go EncodeCentroids`
pub fn encode_centroids(dims: u16, centroids: &[Vec<f32>], quant: Quant) -> Result<Vec<u8>> {
    for c in centroids {
        if c.len() != dims as usize {
            return Err(Error::DimensionMismatch);
        }
    }
    let dims_checked = check_dims(dims as usize)?;
    let capacity = 16usize
        .saturating_add(centroids.len().saturating_mul(dims as usize))
        .saturating_mul(4);
    let mut out = Vec::with_capacity(capacity);
    append_uvarint(centroids.len() as u64, &mut out);
    out.extend_from_slice(&dims_checked.to_le_bytes());
    out.push(quant.to_u8());
    match quant {
        Quant::None => {
            for c in centroids {
                for &x in c {
                    if !x.is_finite() {
                        return Err(Error::NonFinite);
                    }
                    out.extend_from_slice(&x.to_bits().to_le_bytes());
                }
            }
        }
        Quant::SQ8 => {
            for c in centroids {
                let row = sq8_encode(c)?;
                out.extend_from_slice(&row);
            }
        }
    }
    Ok(out)
}

/// Decodes a centroids image with full structural validation into a matrix of
/// f32 rows.
///
/// Quantized rows dequantize on load, so training and assignment always see
/// f32. All structural failures, including catalog/image divergence in dims,
/// count, or quantization, return [`Error::Corruption`].
///
/// 对应 Zig: `vec_index.zig::decodeCentroids`;
/// 对应 Go: `vec_index.go DecodeCentroids`
pub fn decode_centroids(
    buf: &[u8],
    expect_dims: u16,
    expect_lists: u32,
    expect_quant: Quant,
) -> Result<Vec<Vec<f32>>> {
    let mut pos = 0usize;
    let mut n: u64 = 0;
    let mut shift: u32 = 0;
    loop {
        if pos >= buf.len() {
            return Err(Error::Corruption);
        }
        let b = buf[pos];
        pos += 1;
        n |= ((b & 0x7f) as u64) << shift;
        if b < 0x80 {
            break;
        }
        // u32 needs at most 5 bytes: a continuation past shift 28 means
        // overflow (checked BEFORE incrementing: the shift itself would wrap).
        if shift == 28 {
            return Err(Error::Corruption);
        }
        shift += 7;
    }
    if n != expect_lists as u64 {
        return Err(Error::Corruption);
    }
    if buf.len() - pos < 2 {
        return Err(Error::Corruption);
    }
    let dims = u16::from_le_bytes([buf[pos], buf[pos + 1]]);
    pos += 2;
    if dims != expect_dims {
        return Err(Error::Corruption);
    }
    if dims == 0 || dims as usize > MAX_DIMS {
        return Err(Error::Corruption);
    }
    if buf.len() - pos < 1 {
        return Err(Error::Corruption);
    }
    let quant = Quant::from_u8(buf[pos]).map_err(|_| Error::Corruption)?;
    pos += 1;
    if quant != expect_quant {
        return Err(Error::Corruption);
    }
    // Exact-size images are length-checked upfront (trailing garbage is
    // corruption); SQ8 rows have fixed size (10 + dims), checked upfront too
    // so hostile counts never trigger a huge allocation.
    match quant {
        Quant::None => {
            let need = n
                .checked_mul(dims as u64)
                .and_then(|v| v.checked_mul(4))
                .ok_or(Error::Corruption)?;
            if (buf.len() - pos) as u64 != need {
                return Err(Error::Corruption);
            }
        }
        Quant::SQ8 => {
            let row_size = 10u64 + dims as u64;
            let need = n.checked_mul(row_size).ok_or(Error::Corruption)?;
            if (buf.len() - pos) as u64 != need {
                return Err(Error::Corruption);
            }
        }
    }
    let count = usize::try_from(n).map_err(|_| Error::Corruption)?;
    let mut out: Vec<Vec<f32>> = Vec::with_capacity(count);
    for _ in 0..count {
        let mut row = Vec::with_capacity(dims as usize);
        match quant {
            Quant::None => {
                for _ in 0..dims as usize {
                    if buf.len() - pos < 4 {
                        return Err(Error::Corruption);
                    }
                    let bits =
                        u32::from_le_bytes([buf[pos], buf[pos + 1], buf[pos + 2], buf[pos + 3]]);
                    pos += 4;
                    row.push(f32::from_bits(bits));
                }
            }
            Quant::SQ8 => {
                let row_size = 10 + dims as usize;
                if buf.len() - pos < row_size {
                    return Err(Error::Corruption);
                }
                let view =
                    sq8_decode_view(&buf[pos..pos + row_size]).map_err(|_| Error::Corruption)?;
                if view.dims != dims {
                    return Err(Error::Corruption);
                }
                pos += row_size;
                for j in 0..dims as usize {
                    row.push(view.at(j));
                }
            }
        }
        out.push(row);
    }
    if pos != buf.len() {
        return Err(Error::Corruption);
    }
    Ok(out)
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
