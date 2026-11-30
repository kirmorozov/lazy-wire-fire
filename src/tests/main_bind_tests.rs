//! The refused-bind startups, driven through the real `start()` of `src/main.rs` (included
//! there as `bind_tests`): a port another process holds stops the startup with the fatal error's
//! exit 1 and the one ERROR line naming the variable, the address and the OS error — no retry
//! while the engine runs on (owner ruling, 2026-11-29). The environment, subscriber and runtime
//! helpers they drive `start` with are the ones `src/main.rs`'s own tests share, so the whole
//! set runs against one definition of "what `start` did and said".

use super::tests::{env_lock, logged, runtime, Env};
use super::*;

/// A port another process holds is a startup ERROR, not a background retry (owner ruling,
/// 2026-11-29): `start` binds `LAZYWF_HEALTH_ADDR` before the engine reads any binlog, and a
/// bind it cannot make leaves one `error!` line — the variable, the address, what the OS
/// said, and the plain hint — and stops the process with the fatal startup error's exit 1
/// (`ExitCode::FAILURE`; a bad *configuration* is the one that gets 2). The DSN names a
/// port that refuses at once on loopback, so no server is dialed either way: the branch
/// never reaches `engine::run`, and a startup that walked past the held port — main's
/// behaviour — is caught by the 20 s timeout as exit 9, a red that reads as itself.
#[test]
fn a_health_port_held_by_another_process_is_a_startup_error() {
    let _env = env_lock();
    let held = std::net::TcpListener::bind("127.0.0.1:0").expect("a port to hold");
    let addr = held.local_addr().expect("its address");
    let _dsn = Env::set("LAZYWF_DSN", "mysql://app:pw@127.0.0.1:1/shop");
    let _health = Env::set("LAZYWF_HEALTH_ADDR", &addr.to_string());
    let _metrics = Env::set("LAZYWF_METRICS_ADDR", "off");
    let rt = runtime();
    let r = logged(|| {
        rt.block_on(async {
            let term = register_sigterm().expect("SIGTERM registers on a normal system");
            match tokio::time::timeout(std::time::Duration::from_secs(20), start(Ok(term))).await {
                Ok(code) => code,
                // Still running after 20 s: the bind was not before the engine, or its
                // failure was swallowed into a retry. Named as such, not as a wrong code.
                Err(_) => ExitCode::from(9),
            }
        })
    });
    assert_eq!(
        r.code,
        ExitCode::FAILURE,
        "the fatal startup error's exit 1:\n{}",
        r.log
    );
    assert!(
        r.log
            .contains(&format!("LAZYWF_HEALTH_ADDR={addr}: cannot listen:")),
        "the one error line, naming the variable and the address:\n{}",
        r.log
    );
    assert!(
        r.log.contains("Address already in use"),
        "the line quotes the OS's own reason — it must name the cause:\n{}",
        r.log
    );
    assert!(
        r.log.contains("ERROR"),
        "an error, not a warning:\n{}",
        r.log
    );
    assert!(
        r.log.contains(
            "(the port is in use or not permitted; choose a free address, or set it to `off`)"
        ),
        "and carries the plain hint:\n{}",
        r.log
    );
    assert_eq!(
        r.log.matches("cannot listen").count(),
        1,
        "exactly one line — the refusal is made once:\n{}",
        r.log
    );
    assert!(!r.log.contains("retrying"), "nothing retries:\n{}", r.log);
    assert!(
        !r.log.contains("health endpoint on"),
        "the endpoint line belongs to a bind that worked:\n{}",
        r.log
    );
    assert!(
        !r.log.contains("streaming the binlog"),
        "nothing was read from the binlog before the bind:\n{}",
        r.log
    );
}

/// The same ruling for `LAZYWF_METRICS_ADDR`, which has a listener of its own: the health
/// endpoint is `off` here, so the refused bind — and the startup's stop — is the metrics
/// listener's own.
#[test]
fn a_metrics_port_held_by_another_process_is_a_startup_error() {
    let _env = env_lock();
    let held = std::net::TcpListener::bind("127.0.0.1:0").expect("a port to hold");
    let addr = held.local_addr().expect("its address");
    let _dsn = Env::set("LAZYWF_DSN", "mysql://app:pw@127.0.0.1:1/shop");
    let _health = Env::set("LAZYWF_HEALTH_ADDR", "off");
    let _metrics = Env::set("LAZYWF_METRICS_ADDR", &addr.to_string());
    let rt = runtime();
    let r = logged(|| {
        rt.block_on(async {
            let term = register_sigterm().expect("SIGTERM registers on a normal system");
            match tokio::time::timeout(std::time::Duration::from_secs(20), start(Ok(term))).await {
                Ok(code) => code,
                Err(_) => ExitCode::from(9),
            }
        })
    });
    assert_eq!(
        r.code,
        ExitCode::FAILURE,
        "the fatal startup error's exit 1:\n{}",
        r.log
    );
    assert!(
        r.log
            .contains(&format!("LAZYWF_METRICS_ADDR={addr}: cannot listen:")),
        "the one error line names the variable this setting is:\n{}",
        r.log
    );
    assert!(
        r.log.contains("Address already in use"),
        "and quotes the OS's own reason — it must name the cause:\n{}",
        r.log
    );
    assert!(
        r.log.contains("ERROR"),
        "an error, not a warning:\n{}",
        r.log
    );
    assert!(
        r.log.contains(
            "(the port is in use or not permitted; choose a free address, or set it to `off`)"
        ),
        "and carries the plain hint:\n{}",
        r.log
    );
    assert_eq!(
        r.log.matches("cannot listen").count(),
        1,
        "exactly one line — the refusal is made once:\n{}",
        r.log
    );
    assert!(!r.log.contains("retrying"), "nothing retries:\n{}", r.log);
    assert!(
        !r.log.contains("metrics endpoint on"),
        "the endpoint line belongs to a bind that worked:\n{}",
        r.log
    );
    assert!(
        !r.log.contains("streaming the binlog"),
        "nothing was read from the binlog before the bind:\n{}",
        r.log
    );
}
