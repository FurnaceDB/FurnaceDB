//! RAII wrapper for CLI database handles.
//!
//! Normal paths call `finish()` so both sync and close errors are reported;
//! early error paths still close the handle in `Drop` so WAL writes are not
//! silently left unflushed when a command returns `Err`.

use furnacedb_kv::{Options, DB};

use crate::CliError;

pub(crate) struct DbSession {
    db: Option<DB>,
}

impl DbSession {
    pub(crate) fn open(dir: &str) -> Result<Self, CliError> {
        Ok(Self {
            db: Some(DB::open(dir, Options::default())?),
        })
    }

    pub(crate) fn db(&self) -> &DB {
        self.db.as_ref().expect("database session is open")
    }

    /// Flush dirty state and close the handle, surfacing both errors.
    pub(crate) fn finish(mut self) -> Result<(), CliError> {
        let db = self.db.take().expect("database session is open");
        let synced = db.sync_all();
        let closed = db.close();
        synced?;
        closed?;
        Ok(())
    }
}

impl Drop for DbSession {
    fn drop(&mut self) {
        if let Some(db) = self.db.take() {
            let _ = db.close();
        }
    }
}
