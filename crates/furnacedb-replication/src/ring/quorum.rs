//! Quorum arithmetic (`N/R/W` validation and ack checks) and longest-prefix
//! quorum policy overrides.

use crate::error::{Error, Result};

/// Cap on replica counts where quorum arithmetic stays meaningful.
pub const MAX_REPLICAS: u8 = 32;

/// Riak-core-style `N/R/W` parameters: `N` replicas coordinate, `W` acks
/// complete a write, `R` matching reads complete a read. `R + W > N` is
/// required so every read quorum overlaps every write quorum.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct Quorum {
    /// Coordination replica count.
    pub n: u8,
    /// Read quorum size.
    pub r: u8,
    /// Write ack quorum size.
    pub w: u8,
}

/// Validates and constructs a [`Quorum`].
pub fn new_quorum(n: u8, r: u8, w: u8) -> Result<Quorum> {
    if n == 0 || n > MAX_REPLICAS {
        return Err(Error::BadQuorum);
    }
    if r == 0 || r > n || w == 0 || w > n {
        return Err(Error::BadQuorum);
    }
    if u16::from(r) + u16::from(w) <= u16::from(n) {
        return Err(Error::WeakQuorum);
    }
    Ok(Quorum { n, r, w })
}

/// Whether `acks` satisfy `need`. `need == 0` is a caller bug and counts as
/// unmet.
pub fn acks_met(acks: usize, need: usize) -> bool {
    if need == 0 {
        return false;
    }
    acks >= need
}

/// One per-prefix quorum override.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct QuorumOverride {
    /// Key prefix this override applies to (never empty).
    pub prefix: Vec<u8>,
    /// Quorum settings for keys starting with `prefix`.
    pub quorum: Quorum,
}

/// Maps key prefixes (longest-prefix match) to quorum settings, falling back
/// to `default`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct QuorumPolicy {
    /// Fallback quorum when no override prefix matches.
    pub default: Quorum,
    /// Per-prefix overrides in insertion order.
    pub overrides: Vec<QuorumOverride>,
}

impl QuorumPolicy {
    /// Returns a policy with `default` and no overrides.
    pub fn new(default: Quorum) -> Self {
        QuorumPolicy {
            default,
            overrides: Vec::new(),
        }
    }

    /// Installs or replaces the quorum for `prefix`. Empty prefixes fail with
    /// [`Error::BadPrefix`].
    pub fn set(&mut self, prefix: &[u8], quorum: Quorum) -> Result<()> {
        if prefix.is_empty() {
            return Err(Error::BadPrefix);
        }
        for existing in &mut self.overrides {
            if existing.prefix.as_slice() == prefix {
                existing.quorum = quorum;
                return Ok(());
            }
        }
        self.overrides.push(QuorumOverride {
            prefix: prefix.to_vec(),
            quorum,
        });
        Ok(())
    }

    /// Quorum for `key`: longest-prefix override, else `default`.
    pub fn for_key(&self, key: &[u8]) -> Quorum {
        let mut best = self.default;
        let mut best_len = 0usize;
        for override_entry in &self.overrides {
            if override_entry.prefix.len() > best_len && key.starts_with(&override_entry.prefix) {
                best = override_entry.quorum;
                best_len = override_entry.prefix.len();
            }
        }
        best
    }
}

/// Creates a policy with `default` and no overrides.
pub fn new_quorum_policy(default: Quorum) -> QuorumPolicy {
    QuorumPolicy::new(default)
}
