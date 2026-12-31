//! Runtime SQL values, result sets, catalog schema and byte-compatible codecs.
//!
//! The public surface stays in this file as re-exports; behavior is split by
//! responsibility under `value/`:
//! - `model.rs`: `Value`/`OutType`/`Column`/`ResultSet`, rendering and literal conversion;
//! - `schema.rs`: table/column/index/vector definitions and catalog schema codec;
//! - `codec.rs`: tagged value encoding, order-preserving PK/index encoding, low-level readers;
//! - `keys.rs`: row/index/catalog key builders.
//!
//! 对应 Go: `sql/sql_value.go`
//! 对应 Zig: `src/sql/sql_value.zig`

mod codec;
mod keys;
mod model;
mod schema;

pub(crate) use codec::read_uvarint;
pub use codec::{decode_value, encode_index_cols, encode_ordered, encode_pk, encode_value};
pub(crate) use keys::prefix_successor;
pub use keys::{
    build_index_entry, catalog_key, index_col_vals, index_entry_key, index_has_entry, index_prefix,
    index_row_prefix, row_key, row_prefix, BuiltEntry,
};
pub(crate) use model::render_literal;
pub use model::{render_vec, value_from_literal, Column, OutType, ResultSet, Value};
pub use schema::{
    decode_schema, encode_schema, ColSchema, IndexDef, TableSchema, VectorDef, CATALOG_PFX,
    DATA_PFX, INDEX_PFX,
};
