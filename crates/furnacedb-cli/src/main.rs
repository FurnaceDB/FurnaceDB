//! `furnacedb` command-line entry point (logic lives in the crate library).

use std::env;
use std::io::{self, BufWriter, Write};
use std::process::ExitCode;

use furnacedb_cli::{run, CliError, USAGE};

fn main() -> ExitCode {
    let args: Vec<String> = env::args().collect();
    let stdout = io::stdout();
    let mut out = BufWriter::new(stdout.lock());
    let res = run(&args, &mut out);
    let _ = out.flush();
    drop(out);
    match res {
        Ok(()) => ExitCode::SUCCESS,
        Err(CliError::Usage) => {
            eprintln!("{USAGE}");
            ExitCode::from(2)
        }
        Err(CliError::KeyNotFound) => {
            println!("not found");
            ExitCode::from(1)
        }
        Err(e) => {
            eprintln!("{e}");
            ExitCode::from(1)
        }
    }
}
