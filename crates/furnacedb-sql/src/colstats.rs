//! SQL column skip-index support layered on KV block properties.
//!
//! Modules:
//! - [`codec`]: strict `sql.colstats.v1` block-property blob encode/decode;
//! - [`collector`]: schema-independent SQL row collector (MinMax/Bloom);
//! - [`config`]: independent catalog keyspace for `CREATE SKIP INDEX`
//!   definitions and the KV factory bridge;
//! - [`prune`]: pure conservative `WHERE` -> block-filter compilation.
//!
//! Statistics cover every physical MVCC version in a block and all decision
//! paths are fail-open, so missing/corrupt/stale metadata can only reduce
//! pruning, never drop a visible row.

mod codec;
mod collector;
mod config;
mod prune;

pub(crate) use codec::COLSTATS_PROPERTY;
pub(crate) use config::{
    encode_skip_def, kind_supports, load_skip_config, register_factory, skip_def_key,
    skip_table_prefix, valid_ident, SkipConfig, SkipDef,
};
pub(crate) use prune::{build_block_filter, matching_skip_index_names};
