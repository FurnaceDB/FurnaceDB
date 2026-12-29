//! Shared low-level utilities: varints, CRC32C, Wyhash, Bloom filters,
//! bounded block cache, path helpers and test seeds.
//!
//! Behavior lives in focused submodules; this file only assembles the public
//! surface (`util::*` / crate-root flat re-exports) and the test module.
//!
//! 对应 Zig: `src/kv/util.zig`；对应 Go: `kv/util.go`。

mod bloom;
mod cache;
mod encoding;
mod hash;
mod misc;

pub use bloom::*;
pub use cache::*;
pub use encoding::*;
pub use hash::*;
pub use misc::*;

#[cfg(test)]
mod tests;
