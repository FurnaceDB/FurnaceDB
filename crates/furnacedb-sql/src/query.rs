//! Query limits, cooperative cancellation and execution profiles.
//!
//! Kept separate from `select::pipeline` so callers can configure limits or
//! receive profiles without depending on internal operator types.

mod cancel;
mod limits;
mod profile;

pub use cancel::CancelToken;
pub use limits::{QueryLimits, Resource};
pub use profile::{OperatorKind, OperatorProfile, QueryProfile};

/// Per-query overrides: resource limits plus a cancellation token.
#[derive(Clone, Debug, Default)]
pub struct QueryOptions {
    pub limits: QueryLimits,
    pub cancel: CancelToken,
}
