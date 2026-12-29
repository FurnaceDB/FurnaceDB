//! Maintenance and inspection verbs: compact, checkpoint, ingest, verify,
//! dump, check. These only compose existing DB maintenance APIs.

use std::fmt::Write as _;
use std::io::Write;

use crate::format::write_str;
use crate::session::DbSession;
use crate::CliError;

pub(crate) fn compact(
    dir: &str,
    start: Option<&str>,
    end: Option<&str>,
    out: &mut dyn Write,
) -> Result<(), CliError> {
    let session = DbSession::open(dir)?;
    session
        .db()
        .compact(start.map(str::as_bytes), end.map(str::as_bytes))?;
    session.finish()?;
    write_str(out, "ok\n")
}

pub(crate) fn checkpoint(dir: &str, dst: &str, out: &mut dyn Write) -> Result<(), CliError> {
    let session = DbSession::open(dir)?;
    session.db().checkpoint(dst)?;
    session.finish()?;
    write_str(out, "ok\n")
}

pub(crate) fn ingest(dir: &str, files: &[String], out: &mut dyn Write) -> Result<(), CliError> {
    let session = DbSession::open(dir)?;
    session.db().ingest(files)?;
    session.finish()?;
    write_str(out, "ok\n")
}

pub(crate) fn verify(dir: &str, out: &mut dyn Write) -> Result<(), CliError> {
    let session = DbSession::open(dir)?;
    let st = session.db().check_levels()?;
    let text = format!(
        "ok: {} levels, {} files, {} entries\n",
        st.levels_checked, st.files_checked, st.entries_checked
    );
    session.finish()?;
    write_str(out, &text)
}

pub(crate) fn dump(dir: &str, out: &mut dyn Write) -> Result<(), CliError> {
    let session = DbSession::open(dir)?;
    let infos = session.db().sstables()?;
    let mut text = String::new();
    for s in infos {
        let _ = writeln!(
            text,
            "L{} #{} entries={} bytes={} [{}..{}]",
            s.level,
            s.file_num,
            s.num_entries,
            s.size_bytes,
            String::from_utf8_lossy(&s.smallest_user),
            String::from_utf8_lossy(&s.largest_user)
        );
    }
    session.finish()?;
    write_str(out, &text)
}

pub(crate) fn check(dir: &str, out: &mut dyn Write) -> Result<(), CliError> {
    let session = DbSession::open(dir)?;
    let text = {
        let db = session.db();
        let m = db.get_metrics();
        let mut it = db.new_iter(furnacedb_kv::IterOptions::default())?;
        it.seek_to_first()?;
        let mut n = 0usize;
        while it.valid() {
            n += 1;
            it.next()?;
        }
        format!(
            "keys: {}\nsst_files: {}\nflushes: {}\ncompactions: {}\nformat: {}\n",
            n,
            m.live_sst_files,
            m.flushes,
            m.compactions,
            db.format_major_version().name()
        )
    };
    session.finish()?;
    write_str(out, &text)
}
