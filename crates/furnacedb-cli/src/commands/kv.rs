//! Basic key/value verbs: put, get, delete, scan.

use std::io::Write;

use furnacedb_kv::IterOptions;

use crate::format::write_str;
use crate::session::DbSession;
use crate::CliError;

pub(crate) fn put(dir: &str, key: &str, value: &str, out: &mut dyn Write) -> Result<(), CliError> {
    let session = DbSession::open(dir)?;
    session.db().set(key.as_bytes(), value.as_bytes())?;
    session.finish()?;
    write_str(out, "ok\n")
}

pub(crate) fn get(dir: &str, key: &str, out: &mut dyn Write) -> Result<(), CliError> {
    let session = DbSession::open(dir)?;
    let fetched = match session.db().get(key.as_bytes()) {
        Ok(v) => Ok(v),
        Err(furnacedb_kv::Error::NotFound) => Err(CliError::KeyNotFound),
        Err(e) => Err(CliError::Kv(e)),
    };
    session.finish()?;
    let value = fetched?;
    out.write_all(&value)?;
    write_str(out, "\n")
}

pub(crate) fn delete(dir: &str, key: &str, out: &mut dyn Write) -> Result<(), CliError> {
    let session = DbSession::open(dir)?;
    session.db().delete(key.as_bytes())?;
    session.finish()?;
    write_str(out, "ok\n")
}

pub(crate) fn scan(dir: &str, prefix: Option<&str>, out: &mut dyn Write) -> Result<(), CliError> {
    let session = DbSession::open(dir)?;
    let n = {
        let db = session.db();
        let mut it = db.new_iter(IterOptions {
            prefix: prefix.map(|p| p.as_bytes().to_vec()),
            ..IterOptions::default()
        })?;
        it.seek_to_first()?;
        let mut n = 0usize;
        while it.valid() {
            out.write_all(it.key())?;
            out.write_all(b"\t")?;
            out.write_all(it.value())?;
            out.write_all(b"\n")?;
            n += 1;
            it.next()?;
        }
        n
    };
    session.finish()?;
    eprintln!("info: scanned {n} keys");
    Ok(())
}
