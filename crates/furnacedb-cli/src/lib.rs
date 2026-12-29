//! Command-line interface for FurnaceDB (Rust port of `src/main.zig` / Go CLI).
//!
//! The CLI exposes the same thirteen local verbs plus `serve` for the
//! network protocol: put/get/delete/scan/compact/checkpoint/ingest/verify/
//! dump/bench/vecbench/check/sql/serve. This file keeps the
//! public entry point (`run`), usage text and error type; argument parsing
//! lives in `command`, DB lifecycle in `session`, command implementations in
//! `commands/*`, and output formatting in `format`.

use std::fmt;
use std::io::{self, Write};

mod command;
mod commands;
mod format;
mod session;

use furnacedb_sql as sql;

pub const USAGE: &str = "usage:
  furnacedb put <dir> <key> <value>
  furnacedb get <dir> <key>
  furnacedb delete <dir> <key>
  furnacedb scan <dir> [prefix]
  furnacedb compact <dir> [start] [end]
  furnacedb checkpoint <dir> <dst>
  furnacedb ingest <dir> <file> [file...]
  furnacedb verify <dir>
  furnacedb dump <dir>
  furnacedb bench <dir> [n]
  furnacedb vecbench <dir> [n]
  furnacedb check <dir>
  furnacedb sql <dir> <statement...>
  furnacedb serve <dir> [addr] [token]";

#[derive(Debug)]
pub enum CliError {
    Usage,
    KeyNotFound,
    Io(io::Error),
    Kv(furnacedb_kv::Error),
    Sql(sql::Error),
    Message(String),
}

impl fmt::Display for CliError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            CliError::Usage => write!(f, "usage"),
            CliError::KeyNotFound => write!(f, "key not found"),
            CliError::Io(e) => write!(f, "{e}"),
            CliError::Kv(e) => write!(f, "{e}"),
            CliError::Sql(e) => write!(f, "{e}"),
            CliError::Message(s) => write!(f, "{s}"),
        }
    }
}

impl std::error::Error for CliError {}

impl From<io::Error> for CliError {
    fn from(e: io::Error) -> Self {
        CliError::Io(e)
    }
}
impl From<furnacedb_kv::Error> for CliError {
    fn from(e: furnacedb_kv::Error) -> Self {
        CliError::Kv(e)
    }
}
impl From<sql::Error> for CliError {
    fn from(e: sql::Error) -> Self {
        CliError::Sql(e)
    }
}

pub fn run(args: &[String], out: &mut dyn Write) -> Result<(), CliError> {
    let cmd = command::parse(args)?;
    commands::dispatch(cmd, out)
}
