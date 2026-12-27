//! Startup warnings for health and metrics endpoints that are open beyond loopback.

use super::tests::cfg;
use crate::log_capture::{self, LogBuffer};

const DSN: &str = "mysql://app:pw@127.0.0.1:3306/shop";

fn capture(pairs: &[(&str, &str)]) -> String {
    let out = LogBuffer::default();
    let sub = tracing_subscriber::fmt()
        .with_writer(out.clone())
        .with_ansi(false)
        .with_max_level(tracing::Level::WARN)
        .finish();
    log_capture::with_default(sub, || cfg(pairs)).expect("valid listener configuration");
    out.text()
}

fn assert_warning(log: &str, variable: &str, address: &str, endpoint: &str) {
    assert!(log.contains("WARN"), "{log}");
    assert!(
        log.contains(&format!("{variable}={address}")),
        "the variable and address must be named: {log}"
    );
    assert!(
        log.contains(&format!("serves {endpoint} without authentication")),
        "the unprotected endpoint must be named: {log}"
    );
    assert!(
        log.contains("set LAZYWF_HEALTH_TOKEN (or _FILE) or bind to 127.0.0.1"),
        "the warning must name the fix: {log}"
    );
}

#[test]
fn health_listener_warns_when_it_is_open_beyond_loopback() {
    let log = capture(&[
        ("LAZYWF_DSN", DSN),
        ("LAZYWF_HEALTH_ADDR", "0.0.0.0:8081"),
        ("LAZYWF_METRICS_ADDR", "off"),
    ]);
    assert_warning(&log, "LAZYWF_HEALTH_ADDR", "0.0.0.0:8081", "/status");
    assert_eq!(log.matches("LAZYWF_HEALTH_ADDR=").count(), 1, "{log}");
}

#[test]
fn metrics_listener_warns_when_it_is_open_beyond_loopback() {
    let log = capture(&[
        ("LAZYWF_DSN", DSN),
        ("LAZYWF_HEALTH_ADDR", "off"),
        ("LAZYWF_METRICS_ADDR", "[::]:9100"),
    ]);
    assert_warning(&log, "LAZYWF_METRICS_ADDR", "[::]:9100", "/metrics");
    assert_eq!(log.matches("LAZYWF_METRICS_ADDR=").count(), 1, "{log}");
}

#[test]
fn each_open_listener_gets_its_own_warning() {
    let log = capture(&[
        ("LAZYWF_DSN", DSN),
        ("LAZYWF_HEALTH_ADDR", "0.0.0.0:8081"),
        ("LAZYWF_METRICS_ADDR", "0.0.0.0:9100"),
    ]);
    assert_warning(&log, "LAZYWF_HEALTH_ADDR", "0.0.0.0:8081", "/status");
    assert_warning(&log, "LAZYWF_METRICS_ADDR", "0.0.0.0:9100", "/metrics");
    assert_eq!(log.matches("without authentication").count(), 2, "{log}");
}

#[test]
fn loopback_and_disabled_listeners_do_not_warn() {
    for (health, metrics) in [
        ("127.0.0.1:8081", "[::1]:9100"),
        ("127.0.0.2:8081", "127.0.0.1:9100"),
        ("off", "OFF"),
        ("", ""),
    ] {
        let log = capture(&[
            ("LAZYWF_DSN", DSN),
            ("LAZYWF_HEALTH_ADDR", health),
            ("LAZYWF_METRICS_ADDR", metrics),
        ]);
        assert!(log.is_empty(), "health={health}, metrics={metrics}: {log}");
    }
}

#[test]
fn a_token_suppresses_both_warnings_without_being_logged() {
    let token = "listener-test-token";
    let log = capture(&[
        ("LAZYWF_DSN", DSN),
        ("LAZYWF_HEALTH_ADDR", "0.0.0.0:8081"),
        ("LAZYWF_METRICS_ADDR", "0.0.0.0:9100"),
        ("LAZYWF_HEALTH_TOKEN", token),
    ]);
    assert!(log.is_empty(), "{log}");
    assert!(!log.contains(token), "{log}");
}
