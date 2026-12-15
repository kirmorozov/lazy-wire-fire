//! `LAZYWF_NET_WRITE_TIMEOUT_MS` (BP-2): the parse and the one session setting it buys.
//!
//! The value rides to the server as a connect-time session variable of the binlog connection
//! (lazyview's `BinlogReader::connect_session`, lazyview #567), so two things are pinned here:
//! what the environment says (`Config::net_write_timeout`), and exactly what the stream loop then
//! hands the reader ([`crate::engine::binlog_session`]) — the name the server must know, the
//! whole seconds it gets, and that an unset value issues no statement at all.

use crate::config::Config;
use crate::engine::binlog_session;
use std::time::Duration;

fn cfg_with(extra: &[(&str, &str)]) -> Config {
    let mut vars: Vec<(String, String)> = vec![("LAZYWF_DSN".into(), "mysql://h/s".into())];
    for (k, v) in extra {
        vars.push((k.to_string(), v.to_string()));
    }
    Config::from_lookup(|k| vars.iter().find(|(a, _)| a == k).map(|(_, v)| v.clone()))
        .expect("a DSN is a whole config")
}

/// The settings a config buys, or the panic this test exists to make impossible: `binlog_session`
/// refuses only a name this crate writes itself and a negative value, so an `Err` here is a broken
/// edit to that function and nothing else (its doc says why that is an error and not a panic).
fn session(cfg: &Config) -> Vec<lazyview::binlog::SessionVar> {
    binlog_session(cfg).expect("the crate's own setting name and a positive value")
}

#[test]
fn net_write_timeout_setting() {
    // Unset and `0` say the same thing — the server's own default — and neither sends a
    // statement: the connect stays exactly what it was before BP-2 existed.
    let c = cfg_with(&[]);
    assert_eq!(c.net_write_timeout, None, "unset is unset");
    assert!(
        session(&c).is_empty(),
        "an operator who set nothing sends no statement on the replication connection"
    );
    let c = cfg_with(&[("LAZYWF_NET_WRITE_TIMEOUT_MS", "0")]);
    assert_eq!(c.net_write_timeout, None, "0 says the same thing as unset");
    assert!(session(&c).is_empty());

    // A set value is carried in whole seconds, rounded UP: the timeout that can cost anything
    // is the one that ends a dump too early, and the server's unit is the second.
    let c = cfg_with(&[("LAZYWF_NET_WRITE_TIMEOUT_MS", "1500")]);
    assert_eq!(c.net_write_timeout, Some(Duration::from_millis(1500)));
    let built = session(&c);
    assert_eq!(
        built.len(),
        1,
        "one setting: the dump connection's write timeout"
    );
    // The name is pinned: a typo is a variable the server has never heard of, which every
    // connect pays for and no lib test would notice before a real server refused it.
    let shown = format!("{:?}", built[0]);
    assert!(
        shown.contains("net_write_timeout"),
        "the setting names {shown}"
    );
    assert!(
        shown.contains("\"2\""),
        "1500 ms is told to the server as 2s (rounded up): {shown}"
    );

    // The floor: below one second the server would hold nothing open that its default did not,
    // and 0 would mean "no timeout" to it rather than "unset" to us.
    let c = cfg_with(&[("LAZYWF_NET_WRITE_TIMEOUT_MS", "500")]);
    assert_eq!(c.net_write_timeout, Some(Duration::from_millis(1_000)));
    let shown = format!("{:?}", session(&c)[0]);
    assert!(
        shown.contains("\"1\""),
        "the floored value reaches the server as 1s: {shown}"
    );

    // The two roundings agree on the unit: what the engine builds is what a whole number of
    // seconds parses to, so no value is ever sent as fewer seconds than the operator wrote.
    for ms in [1_000u64, 1_001, 1_999, 2_000, 60_000, 3_600_000] {
        let c = cfg_with(&[("LAZYWF_NET_WRITE_TIMEOUT_MS", &ms.to_string())]);
        let shown = format!("{:?}", session(&c)[0]);
        let want = ms.div_ceil(1_000);
        assert!(
            shown.contains(&format!("\"{want}\"")),
            "{ms} ms must reach the server as {want}s: {shown}"
        );
    }

    // A garbage value refuses the start like every other LAZYWF_* number.
    assert!(
        Config::from_lookup(|k| match k {
            "LAZYWF_DSN" => Some("mysql://h/s".to_string()),
            "LAZYWF_NET_WRITE_TIMEOUT_MS" => Some("soon".to_string()),
            _ => None,
        })
        .is_err(),
        "a non-number in LAZYWF_NET_WRITE_TIMEOUT_MS refuses the start"
    );
}
