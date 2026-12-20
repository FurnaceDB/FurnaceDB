//! FurnaceDB Raft consensus, deterministic simulator and TCP transport
//! (Rust port of `src/raft/*.zig` / `raft/*.go`).
//!
//! 对应 Zig: src/raft/*.zig
//! 对应 Go: raft/*.go
//!
//! Core consensus primitives, persistence, state machine, and the
//! single-threaded [`Node`] state machine live in the `types`, `message`,
//! `log`, `persist`, `store`, and `node` modules and are re-exported here.

pub mod cluster;
pub mod codec;
pub mod log;
pub mod message;
pub mod net;
pub mod node;
pub mod persist;
pub mod store;
pub mod types;

pub use cluster::*;
pub use codec::*;
pub use log::*;
pub use message::*;
pub use net::*;
pub use node::*;
pub use persist::*;
pub use store::*;
pub use types::*;
