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
