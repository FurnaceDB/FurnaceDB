//! Turn raw argv into a validated, borrow-friendly `Command`.
//!
//! Keeping parsing separate from execution makes arity/value checks uniform
//! and lets tests cover usage errors without opening a database.

use crate::CliError;

pub(crate) enum Command<'a> {
    Put {
        dir: &'a str,
        key: &'a str,
        value: &'a str,
    },
    Get {
        dir: &'a str,
        key: &'a str,
    },
    Delete {
        dir: &'a str,
        key: &'a str,
    },
    Scan {
        dir: &'a str,
        prefix: Option<&'a str>,
    },
    Compact {
        dir: &'a str,
        start: Option<&'a str>,
        end: Option<&'a str>,
    },
    Checkpoint {
        dir: &'a str,
        dst: &'a str,
    },
    Ingest {
        dir: &'a str,
        files: &'a [String],
    },
    Verify {
        dir: &'a str,
    },
    Dump {
        dir: &'a str,
    },
    Bench {
        dir: &'a str,
        n: usize,
    },
    VecBench {
        dir: &'a str,
        n: usize,
    },
    Check {
        dir: &'a str,
    },
    Sql {
        dir: &'a str,
        statement: String,
    },
}

pub(crate) fn parse(args: &[String]) -> Result<Command<'_>, CliError> {
    if args.len() < 3 {
        return Err(CliError::Usage);
    }
    let dir = args[2].as_str();
    Ok(match args[1].as_str() {
        "put" => {
            if args.len() != 5 {
                return Err(CliError::Usage);
            }
            Command::Put {
                dir,
                key: args[3].as_str(),
                value: args[4].as_str(),
            }
        }
        "get" => {
            if args.len() != 4 {
                return Err(CliError::Usage);
            }
            Command::Get {
                dir,
                key: args[3].as_str(),
            }
        }
        "delete" => {
            if args.len() != 4 {
                return Err(CliError::Usage);
            }
            Command::Delete {
                dir,
                key: args[3].as_str(),
            }
        }
        "scan" => {
            if args.len() > 4 {
                return Err(CliError::Usage);
            }
            Command::Scan {
                dir,
                prefix: args.get(3).map(String::as_str),
            }
        }
        "compact" => match args.len() {
            3 => Command::Compact {
                dir,
                start: None,
                end: None,
            },
            5 => Command::Compact {
                dir,
                start: Some(args[3].as_str()),
                end: Some(args[4].as_str()),
            },
            _ => return Err(CliError::Usage),
        },
        "checkpoint" => {
            if args.len() != 4 {
                return Err(CliError::Usage);
            }
            Command::Checkpoint {
                dir,
                dst: args[3].as_str(),
            }
        }
        "ingest" => {
            if args.len() < 4 {
                return Err(CliError::Usage);
            }
            Command::Ingest {
                dir,
                files: &args[3..],
            }
        }
        "verify" => {
            if args.len() != 3 {
                return Err(CliError::Usage);
            }
            Command::Verify { dir }
        }
        "dump" => {
            if args.len() != 3 {
                return Err(CliError::Usage);
            }
            Command::Dump { dir }
        }
        "bench" => {
            let n = match args.get(3) {
                None => 10_000,
                Some(raw) => match raw.parse::<i64>() {
                    Ok(v) if v >= 0 => v as usize,
                    _ => return Err(CliError::Usage),
                },
            };
            Command::Bench { dir, n }
        }
        "vecbench" => {
            let n = match args.get(3) {
                None => 2000,
                Some(raw) => match raw.parse::<i64>() {
                    Ok(v) if v > 0 && v <= 100_000 => v as usize,
                    _ => return Err(CliError::Usage),
                },
            };
            Command::VecBench { dir, n }
        }
        "check" => {
            if args.len() != 3 {
                return Err(CliError::Usage);
            }
            Command::Check { dir }
        }
        "sql" => {
            if args.len() < 4 {
                return Err(CliError::Usage);
            }
            Command::Sql {
                dir,
                statement: args[3..].join(" "),
            }
        }
        _ => return Err(CliError::Usage),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn argv(items: &[&str]) -> Vec<String> {
        items.iter().map(|s| s.to_string()).collect()
    }

    #[test]
    fn parse_checks_arity_and_builds_defaults() {
        assert!(matches!(
            parse(&argv(&["fdb", "put", "d", "k", "v"])),
            Ok(Command::Put {
                dir: "d",
                key: "k",
                value: "v"
            })
        ));
        assert!(matches!(
            parse(&argv(&["fdb", "scan", "d"])),
            Ok(Command::Scan {
                dir: "d",
                prefix: None
            })
        ));
        assert!(matches!(
            parse(&argv(&["fdb", "compact", "d", "a", "z"])),
            Ok(Command::Compact {
                dir: "d",
                start: Some("a"),
                end: Some("z")
            })
        ));
        assert!(matches!(
            parse(&argv(&["fdb", "bench", "d"])),
            Ok(Command::Bench {
                dir: "d",
                n: 10_000
            })
        ));
        assert!(matches!(
            parse(&argv(&["fdb", "vecbench", "d", "120"])),
            Ok(Command::VecBench { dir: "d", n: 120 })
        ));
        assert!(matches!(
            parse(&argv(&["fdb", "sql", "d", "SELECT", "1;"]))
                .map_err(|_| ())
                .as_ref(),
            Ok(Command::Sql { dir: "d", statement }) if statement == "SELECT 1;"
        ));
        for bad in [
            &["fdb"][..],
            &["fdb", "bogus", "d"][..],
            &["fdb", "put", "d", "k"][..],
            &["fdb", "scan", "d", "a", "extra"][..],
            &["fdb", "bench", "d", "-1"][..],
            &["fdb", "vecbench", "d", "0"][..],
            &["fdb", "sql", "d"][..],
        ] {
            assert!(parse(&argv(bad)).is_err(), "args={bad:?}");
        }
    }
}
