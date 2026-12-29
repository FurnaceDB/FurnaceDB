//! Merge operators: fold a merge chain into a visible value.
//!
//! 对应 Zig: `src/kv/merger.zig`；对应 Go: `kv/merger.go`。
//!
//! `base == None` means the chain has no SET base; `merges` are passed in
//! newest-first order. Returning `Ok(None)` hides the key.

use crate::errors::Result;

/// Function pointer type for a merge-chain assembler.
pub type AssembleFn = fn(Option<&[u8]>, &[Vec<u8>]) -> Result<Option<Vec<u8>>>;

/// Merge operator definition.
#[derive(Clone, Copy)]
pub struct Merger {
    pub name: &'static str,
    pub assemble: AssembleFn,
}

impl Merger {
    /// Fold a merge chain (`merges` newest-first).
    #[allow(clippy::should_implement_trait)]
    pub fn assemble(
        &self,
        base: Option<&[u8]>,
        merges_newest_first: &[Vec<u8>],
    ) -> Result<Option<Vec<u8>>> {
        (self.assemble)(base, merges_newest_first)
    }
}

impl std::fmt::Debug for Merger {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Merger").field("name", &self.name).finish()
    }
}

fn append_comma(base: Option<&[u8]>, merges: &[Vec<u8>]) -> Result<Option<Vec<u8>>> {
    match base {
        Some(base) => {
            if merges.is_empty() {
                return Ok(Some(base.to_vec()));
            }
            let total = base.len() + merges.iter().map(|p| 1 + p.len()).sum::<usize>();
            let mut out = Vec::with_capacity(total);
            out.extend_from_slice(base);
            for p in merges.iter().rev() {
                out.push(b',');
                out.extend_from_slice(p);
            }
            Ok(Some(out))
        }
        None => {
            if merges.is_empty() {
                return Ok(None);
            }
            let total = merges.iter().map(|p| p.len()).sum::<usize>() + merges.len() - 1;
            let mut out = Vec::with_capacity(total);
            for i in (0..merges.len()).rev() {
                out.extend_from_slice(&merges[i]);
                if i > 0 {
                    out.push(b',');
                }
            }
            Ok(Some(out))
        }
    }
}

fn append_semicolon(base: Option<&[u8]>, merges: &[Vec<u8>]) -> Result<Option<Vec<u8>>> {
    match base {
        Some(base) => {
            if merges.is_empty() {
                return Ok(Some(base.to_vec()));
            }
            let total = base.len() + merges.iter().map(|p| 1 + p.len()).sum::<usize>();
            let mut out = Vec::with_capacity(total);
            out.extend_from_slice(base);
            for p in merges.iter().rev() {
                out.push(b';');
                out.extend_from_slice(p);
            }
            Ok(Some(out))
        }
        None => {
            if merges.is_empty() {
                return Ok(None);
            }
            let total = merges.iter().map(|p| p.len()).sum::<usize>() + merges.len() - 1;
            let mut out = Vec::with_capacity(total);
            for i in (0..merges.len()).rev() {
                out.extend_from_slice(&merges[i]);
                if i > 0 {
                    out.push(b';');
                }
            }
            Ok(Some(out))
        }
    }
}

/// Default comma-append merger (`base,m1,m2`).
pub static DEFAULT_MERGER: Merger = Merger {
    name: "furnace.DefaultAppend",
    assemble: append_comma,
};

/// Semicolon-separated example/test merger.
pub static SEMICOLON_MERGER: Merger = Merger {
    name: "test.SemicolonAppend",
    assemble: append_semicolon,
};

/// Resolve a merger by name, fail-open to the default.
pub fn resolve_merger(name: &str) -> Merger {
    try_resolve_merger(name).unwrap_or(DEFAULT_MERGER)
}

/// Strict name lookup; returns `None` for unknown names.
pub fn try_resolve_merger(name: &str) -> Option<Merger> {
    match name {
        "test.SemicolonAppend" => Some(SEMICOLON_MERGER),
        "furnace.DefaultAppend" => Some(DEFAULT_MERGER),
        _ => None,
    }
}

/// Fold a merge chain using the default merger.
pub fn assemble_default(
    base: Option<&[u8]>,
    merges_newest_first: &[Vec<u8>],
) -> Result<Option<Vec<u8>>> {
    (DEFAULT_MERGER.assemble)(base, merges_newest_first)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn m(v: &[&str]) -> Vec<Vec<u8>> {
        v.iter().map(|s| s.as_bytes().to_vec()).collect()
    }

    #[test]
    fn default_and_semicolon_mergers() {
        assert_eq!(
            assemble_default(Some(b"base"), &m(&["m2", "m1"])).unwrap(),
            Some(b"base,m1,m2".to_vec())
        );
        assert_eq!(
            assemble_default(Some(b""), &m(&["m1"])).unwrap(),
            Some(b",m1".to_vec())
        );
        assert_eq!(
            assemble_default(None, &m(&["m2", "m1"])).unwrap(),
            Some(b"m1,m2".to_vec())
        );
        assert_eq!(assemble_default(None, &[]).unwrap(), None);
        assert_eq!(
            assemble_default(Some(b"x"), &[]).unwrap(),
            Some(b"x".to_vec())
        );
        // Only the join separators are semicolons; embedded commas survive.
        assert_eq!(
            resolve_merger("test.SemicolonAppend")
                .assemble(Some(b"a,b"), &m(&["c,d"]))
                .unwrap(),
            Some(b"a,b;c,d".to_vec())
        );
        assert_eq!(resolve_merger("nope").name, "furnace.DefaultAppend");
        assert!(try_resolve_merger("nope").is_none());
    }
}
