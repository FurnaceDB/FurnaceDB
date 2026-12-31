//! `sql_parts`: one row per live SST, metadata-only (never decodes SST data).

use crate::error::Result;
use crate::exec::SQL;
use crate::scope::Scope;

use super::{push_opt_blob, push_opt_u64, push_u64};

pub(super) fn parts_rows(sql: &mut SQL, alias: &str) -> Result<Vec<Scope>> {
    let parts = sql.db.parts()?;
    let mut out = Vec::with_capacity(parts.len());
    for p in parts {
        let mut b = Vec::with_capacity(10);
        push_u64(&mut b, alias, "file_num", p.file_num);
        push_u64(&mut b, alias, "level", p.level as u64);
        push_u64(&mut b, alias, "size_bytes", p.size_bytes);
        push_opt_u64(&mut b, alias, "num_entries", p.num_entries);
        push_opt_u64(&mut b, alias, "num_blocks", p.num_blocks.map(u64::from));
        push_opt_u64(&mut b, alias, "stats_bytes", p.stats_bytes);
        push_opt_blob(&mut b, alias, "smallest_key", p.smallest_user.as_deref());
        push_opt_blob(&mut b, alias, "largest_key", p.largest_user.as_deref());
        push_opt_u64(&mut b, alias, "smallest_seq", p.smallest_seq);
        push_opt_u64(&mut b, alias, "largest_seq", p.largest_seq);
        out.push(Scope { bindings: b });
    }
    Ok(out)
}
