//! Connection-local authentication state and constant-time token comparison.

use crate::limits::{MAX_AUTH_ATTEMPTS, MAX_TOKEN_BYTES};

#[derive(Debug)]
pub(super) struct AuthState {
    authenticated: bool,
    failed_attempts: u32,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum AuthOutcome {
    Accepted,
    Rejected,
}

impl AuthState {
    /// `auth_required` is true when the server configured a token.
    pub(super) fn new(auth_required: bool) -> Self {
        AuthState {
            authenticated: !auth_required,
            failed_attempts: 0,
        }
    }

    pub(super) fn is_authenticated(&self) -> bool {
        self.authenticated
    }

    pub(super) fn should_close(&self) -> bool {
        self.failed_attempts >= MAX_AUTH_ATTEMPTS
    }

    pub(super) fn authenticate(&mut self, expected: Option<&[u8]>, provided: &[u8]) -> AuthOutcome {
        let Some(expected) = expected else {
            self.authenticated = true;
            return AuthOutcome::Accepted;
        };
        if self.authenticated {
            return AuthOutcome::Accepted;
        }
        let valid = provided.len() <= MAX_TOKEN_BYTES && constant_time_eq(expected, provided);
        if valid {
            self.authenticated = true;
            self.failed_attempts = 0;
            AuthOutcome::Accepted
        } else {
            self.failed_attempts = self.failed_attempts.saturating_add(1);
            AuthOutcome::Rejected
        }
    }
}

fn constant_time_eq(a: &[u8], b: &[u8]) -> bool {
    let mut diff = a.len() ^ b.len();
    let len = a.len().max(b.len());
    for index in 0..len {
        let x = a.get(index).copied().unwrap_or(0);
        let y = b.get(index).copied().unwrap_or(0);
        diff |= usize::from(x ^ y);
    }
    diff == 0
}
