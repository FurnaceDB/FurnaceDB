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

#[test]
fn serve_parses_default_address_and_optional_token() {
    let args = |rest: &[&str]| -> Vec<String> {
        let mut v = vec!["furnacedb".to_string(), "serve".to_string()];
        v.extend(rest.iter().map(|s| s.to_string()));
        v
    };
    let argv = args(&["/tmp/db"]);
    let Command::Serve { dir, addr, token } = crate::command::parse(&argv).unwrap() else {
        panic!("expected Serve");
    };
    assert_eq!(dir, "/tmp/db");
    assert_eq!(addr.port(), 7070);
    assert!(addr.ip().is_loopback());
    assert!(token.is_none());

    let argv = args(&["/tmp/db", "0.0.0.0:9000", "secret"]);
    let Command::Serve { addr, token, .. } = crate::command::parse(&argv).unwrap() else {
        panic!("expected Serve");
    };
    assert_eq!(addr.port(), 9000);
    assert_eq!(token, Some("secret"));
    assert!(matches!(
        crate::command::parse(&args(&["/tmp/db", "not-an-addr"])),
        Err(crate::CliError::Usage)
    ));
    assert!(matches!(
        crate::command::parse(&args(&["/tmp/db", "127.0.0.1:1", "a", "b"])),
        Err(crate::CliError::Usage)
    ));
}
