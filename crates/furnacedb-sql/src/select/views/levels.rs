//! `sql_levels`: fixed seven-row per-level file/byte summary.

use crate::error::Result;
use crate::exec::SQL;
use crate::scope::Scope;

use super::push_u64;

pub(super) fn levels_rows(sql: &mut SQL, alias: &str) -> Result<Vec<Scope>> {
    let infos = sql.db.level_infos();
    let mut out = Vec::with_capacity(infos.len());
    for info in infos {
        let mut b = Vec::with_capacity(3);
        push_u64(&mut b, alias, "level", info.level as u64);
        push_u64(&mut b, alias, "num_files", info.num_files);
        push_u64(&mut b, alias, "size_bytes", info.size_bytes);
        out.push(Scope { bindings: b });
    }
    Ok(out)
}
