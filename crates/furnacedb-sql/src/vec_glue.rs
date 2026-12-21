//! Internal adapter between the SQL crate and `furnacedb_vec`.
//!
//! 对应 Zig: `src/vec/vec_codec.zig`, `src/vec/vec_index.zig`
//! 对应 Go: `sql/sql_value.go`, `sql/sql_eval.go`, `sql/sql_exec.go` 中对
//! `vec` 包的调用以及错误翻译辅助函数。

use furnacedb_vec as vec;

use crate::error::{sql_vec_err, translate_vec_err, Error, Result};

pub(crate) use furnacedb_vec::{Metric, Quant};

/// Inclusive vector dimension cap (mirrors Go `vec.MaxDims`).
pub(crate) const MAX_DIMS: usize = vec::MAX_DIMS;

/// Hard cap on IVF posting lists (mirrors Go `vec.MaxLists`).
pub(crate) const MAX_LISTS: u32 = vec::MAX_LISTS;

/// Reserved posting list for NULL-vector rows (mirrors Go `vec.NullList`).
pub(crate) const NULL_LIST: u32 = vec::NULL_LIST;

pub(crate) fn default_metric() -> Metric {
    Metric::L2
}

pub(crate) fn default_quant() -> Quant {
    Quant::None
}

pub(crate) fn parse_metric(s: &str) -> Option<Metric> {
    vec::parse_metric(s)
}

pub(crate) fn parse_quant(s: &str) -> Option<Quant> {
    vec::parse_quant(s)
}

pub(crate) fn metric_name(metric: Metric) -> &'static str {
    metric.name()
}

pub(crate) fn quant_name(quant: Quant) -> &'static str {
    quant.name()
}

/// Catalog metric tag byte (1 = l2, 2 = cosine, 3 = ip).
///
/// 对应 Go: `VectorDef.MetricTag`.
pub(crate) fn metric_tag(metric: Metric) -> u8 {
    match metric {
        Metric::L2 => 1,
        Metric::Cosine => 2,
        Metric::InnerProduct => 3,
    }
}

/// Maps a catalog metric tag to a metric, or `Err(Error::Corruption)`.
///
/// 对应 Go: `VectorDef.MetricFromTag`.
pub(crate) fn metric_from_tag(tag: u8) -> Result<Metric> {
    match tag {
        1 => Ok(Metric::L2),
        2 => Ok(Metric::Cosine),
        3 => Ok(Metric::InnerProduct),
        _ => Err(Error::Corruption),
    }
}

/// Catalog quantization tag byte.
///
/// 对应 Go: `VectorDef.QuantTag`.
pub(crate) fn quant_tag(quant: Quant) -> u8 {
    quant.to_u8()
}

/// Maps a catalog quantization tag to a quantizer.
///
/// 对应 Go: `VectorDef.QuantFromTag`.
pub(crate) fn quant_from_tag(tag: u8) -> Result<Quant> {
    match tag {
        0 => Ok(Quant::None),
        1 => Ok(Quant::SQ8),
        _ => Err(Error::Corruption),
    }
}

/// Validates canonical vector bytes and returns only the dimension count.
///
/// This borrows the validated view instead of materializing `Vec<f32>`, for
/// hot paths that only need dimension checking before a distance call.
pub(crate) fn vec_dims(buf: &[u8]) -> Result<u16> {
    let view = vec::decode_view(buf).map_err(translate_vec_err)?;
    Ok(view.dims)
}

/// Validates canonical vector bytes and returns dimensions and float values.
pub(crate) fn decode_vec(buf: &[u8]) -> Result<(u16, Vec<f32>)> {
    let view = vec::decode_view(buf).map_err(translate_vec_err)?;
    let mut out = Vec::with_capacity(view.dims as usize);
    for i in 0..view.dims as usize {
        out.push(view.at(i));
    }
    Ok((view.dims, out))
}

/// Parses vector text into canonical bytes.
///
/// 对应 Go: `vec.ParseText`.
pub(crate) fn parse_text(text: &str, expect_dims: Option<u16>) -> Result<Vec<u8>> {
    vec::parse_text(text, expect_dims).map_err(translate_vec_err)
}

/// Squared Euclidean distance.
pub(crate) fn l2_sq(a: &[u8], b: &[u8]) -> Result<f64> {
    vec::l2_sq(a, b).map_err(translate_vec_err)
}

/// Cosine distance.
pub(crate) fn cosine(a: &[u8], b: &[u8]) -> Result<f64> {
    vec::cosine(a, b).map_err(translate_vec_err)
}

/// Negative inner product distance.
pub(crate) fn neg_inner(a: &[u8], b: &[u8]) -> Result<f64> {
    vec::neg_inner(a, b).map_err(translate_vec_err)
}

/// Computes a metric distance between canonical bytes.
pub(crate) fn metric_distance(metric: Metric, a: &[u8], b: &[u8]) -> Result<f64> {
    match metric {
        Metric::L2 => l2_sq(a, b),
        Metric::Cosine => cosine(a, b),
        Metric::InnerProduct => neg_inner(a, b),
    }
}

/// Vector centroids image key.
pub(crate) fn centroids_key(table: &str, iname: &str) -> Vec<u8> {
    vec::centroids_key(table, iname)
}

/// Vector posting-list family prefix.
pub(crate) fn posting_family(table: &str, iname: &str) -> Vec<u8> {
    vec::posting_family(table, iname)
}

/// One posting list prefix.
pub(crate) fn posting_prefix(table: &str, iname: &str, list: u32) -> Vec<u8> {
    vec::posting_prefix(table, iname, list)
}

/// Full posting key.
pub(crate) fn posting_key(table: &str, iname: &str, list: u32, pkenc: &[u8]) -> Vec<u8> {
    vec::posting_key(table, iname, list, pkenc)
}

/// Encodes centroids into the catalog image layout.
pub(crate) fn encode_centroids(dims: u16, centroids: &[Vec<f32>], quant: Quant) -> Result<Vec<u8>> {
    vec::encode_centroids(dims, centroids, quant).map_err(sql_vec_err)
}

/// Decodes a centroids image with full structural validation.
pub(crate) fn decode_centroids(
    buf: &[u8],
    expect_dims: u16,
    expect_lists: u32,
    expect_quant: Quant,
) -> Result<Vec<Vec<f32>>> {
    vec::decode_centroids(buf, expect_dims, expect_lists, expect_quant).map_err(sql_vec_err)
}

/// Assigns a vector to its nearest centroid list.
pub(crate) fn assign(metric: Metric, centroids: &[Vec<f32>], v: &[f32]) -> Result<u32> {
    vec::assign(metric, centroids, v).map_err(sql_vec_err)
}

/// Returns the `nprobe` nearest list ids for a query.
pub(crate) fn nearest_lists(
    metric: Metric,
    centroids: &[Vec<f32>],
    query: &[f32],
    nprobe: u32,
) -> Result<Vec<u32>> {
    vec::nearest_lists(metric, centroids, query, nprobe).map_err(sql_vec_err)
}

/// Trains IVF centroids deterministically.
pub(crate) fn train(
    metric: Metric,
    dims: u16,
    vecs: &[Vec<u8>],
    lists: u32,
) -> Result<Vec<Vec<f32>>> {
    vec::train(metric, dims, vecs, lists).map_err(sql_vec_err)
}
