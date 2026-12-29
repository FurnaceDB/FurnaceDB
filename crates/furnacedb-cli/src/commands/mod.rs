//! Command dispatch table. Each submodule owns one verb family and returns
//! `CliError`; no command reaches into another command's state.

mod admin;
mod bench;
mod kv;
mod serve;
mod sql;

use std::io::Write;

use crate::command::Command;
use crate::CliError;

pub(crate) fn dispatch(cmd: Command<'_>, out: &mut dyn Write) -> Result<(), CliError> {
    match cmd {
        Command::Put { dir, key, value } => kv::put(dir, key, value, out),
        Command::Get { dir, key } => kv::get(dir, key, out),
        Command::Delete { dir, key } => kv::delete(dir, key, out),
        Command::Scan { dir, prefix } => kv::scan(dir, prefix, out),
        Command::Compact { dir, start, end } => admin::compact(dir, start, end, out),
        Command::Checkpoint { dir, dst } => admin::checkpoint(dir, dst, out),
        Command::Ingest { dir, files } => admin::ingest(dir, files, out),
        Command::Verify { dir } => admin::verify(dir, out),
        Command::Dump { dir } => admin::dump(dir, out),
        Command::Check { dir } => admin::check(dir, out),
        Command::Bench { dir, n } => bench::bench(dir, n, out),
        Command::VecBench { dir, n } => bench::vecbench(dir, n, out),
        Command::Sql { dir, statement } => sql::run(dir, &statement, out),
        Command::Serve { dir, addr, token } => serve::run(dir, addr, token, out),
    }
}
