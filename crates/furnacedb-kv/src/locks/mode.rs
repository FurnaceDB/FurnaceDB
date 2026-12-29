//! SQL-style lock modes, compatibility matrix and combination rules.

/// Lock modes with SQL-style compatibility semantics.
///
/// | mode | meaning |
/// |---|---|
/// | `Shared` (S) | read lock |
/// | `Update` (U) | read lock intending to upgrade to X |
/// | `Exclusive` (X) | write lock |
/// | `IntentionShared` (IS) | table-level intent to take S below |
/// | `IntentionExclusive` (IX) | table-level intent to take X below |
/// | `SharedIntentionExclusive` (SIX) | S + IX |
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum LockMode {
    Shared,
    Update,
    Exclusive,
    IntentionShared,
    IntentionExclusive,
    SharedIntentionExclusive,
}

impl LockMode {
    /// True when two modes may be held by different live transactions.
    pub fn compatible(self, other: LockMode) -> bool {
        use LockMode::*;
        matches!(
            (self, other),
            (Shared, Shared)
                | (Shared, Update)
                | (Shared, IntentionShared)
                | (Update, Shared)
                | (Update, IntentionShared)
                | (IntentionShared, Shared)
                | (IntentionShared, Update)
                | (IntentionShared, IntentionShared)
                | (IntentionShared, IntentionExclusive)
                | (IntentionShared, SharedIntentionExclusive)
                | (IntentionExclusive, IntentionShared)
                | (IntentionExclusive, IntentionExclusive)
                | (SharedIntentionExclusive, IntentionShared)
        )
    }

    /// True when the two modes cannot coexist on the same resource.
    pub fn conflicts_with(self, other: LockMode) -> bool {
        !self.compatible(other)
    }

    /// Combine an already-held mode with a newly requested mode for the same
    /// owner. The result is the weakest mode that covers both requests.
    pub fn combine(self, other: LockMode) -> LockMode {
        fn parts(mode: LockMode) -> (bool, bool, bool, bool, bool) {
            // (IS, IX, S, U, X)
            match mode {
                LockMode::IntentionShared => (true, false, false, false, false),
                LockMode::IntentionExclusive => (false, true, false, false, false),
                LockMode::Shared => (true, false, true, false, false),
                LockMode::Update => (true, false, true, true, false),
                LockMode::SharedIntentionExclusive => (true, true, true, false, false),
                LockMode::Exclusive => (false, false, false, false, true),
            }
        }
        let (is_a, ix_a, s_a, u_a, x_a) = parts(self);
        let (is_b, ix_b, s_b, u_b, x_b) = parts(other);
        let (is, ix, s, u, x) = (
            is_a || is_b,
            ix_a || ix_b,
            s_a || s_b,
            u_a || u_b,
            x_a || x_b,
        );
        if x || (u && ix) {
            // No dedicated mode represents Update + IX; promote to Exclusive
            // rather than dropping IX (which would let covers() lie about
            // conflicts with other IX holders).
            LockMode::Exclusive
        } else if u {
            LockMode::Update
        } else if s && ix {
            LockMode::SharedIntentionExclusive
        } else if s {
            LockMode::Shared
        } else if ix {
            LockMode::IntentionExclusive
        } else if is {
            LockMode::IntentionShared
        } else {
            // Should be unreachable for non-empty combinations; keep a safe
            // fallback in case a future mode is added.
            LockMode::Shared
        }
    }

    /// True when holding `self` already satisfies a request for `wanted`.
    pub fn covers(self, wanted: LockMode) -> bool {
        self.combine(wanted) == self
    }
}
