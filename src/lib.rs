//! lazy_wire_fire (lazywf): row changes in registered tables mark keys; for the changed keys a
//! rule's queries run, one template renders an action, and it is fired at an HTTP, S3, queue,
//! stream, mail, Redis or SQL target. Rules, triggers and targets are rows in the tool's
//! tables.
#![allow(clippy::too_many_arguments, clippy::type_complexity)]

pub mod action;
pub mod allow;
pub mod aws;
pub mod config;
pub mod docs;
pub mod engine;
pub mod filters;
pub mod gcp;
pub mod health;
pub mod http;
pub mod keyspace;
pub mod lock;
pub mod logging;
pub mod metrics;
pub mod model;
pub mod oauth;
pub mod path;
pub mod response;
pub mod rows;
pub mod rule;
pub mod secrets;
pub mod sign;
pub mod sql;
pub mod sqlwire;
pub mod status;
pub mod target;
pub mod targets;
pub mod template;
pub mod time;
pub mod tls;

/// Scoped log capture for unit tests, shared by the library and binary test crates.
#[cfg(test)]
#[path = "tests/log_capture.rs"]
mod log_capture;

/// The test-only counting allocator (live bytes and per-thread allocation counts).
#[cfg(test)]
#[path = "tests/alloc_measure.rs"]
mod alloc_measure;

/// The one way a test poisons a mutex (a task that panics while holding it), shared by the tests
/// of the sites that treat a poisoned lock as data rather than as a second panic.
#[cfg(test)]
#[path = "tests/poison.rs"]
mod poison;

/// The one gate a unit test that needs the suite's server passes through: `LAZYWF_TEST_DSN`, and
/// the `LAZYWF_TEST_REQUIRE_DSN` switch that turns a skip on a run which promised a server into a
/// failure. Every DSN-gated test of the lib takes it, so no run can let one pass by skipping
/// quietly.
#[cfg(test)]
#[path = "tests/test_dsn.rs"]
mod test_dsn;

/// The rows decode's cost, measured on the reader's own decode (its file explains the two arms).
/// It lives here rather than beside the reader because `binlog::stream` is lazyview's code, and the
/// measurement is lazywf's: what a row costs *this* tool's run.
#[cfg(test)]
#[path = "tests/rows_decode_alloc_tests.rs"]
mod rows_decode_alloc_tests;

/// Local TLS certificates and peers shared by the target wire tests.
#[cfg(test)]
#[path = "tests/tls_support.rs"]
mod tls_support;

/// `LAZYWF_NET_WRITE_TIMEOUT_MS` (#325): the parse and the one session setting it buys.
#[cfg(test)]
#[path = "tests/config_net_write_timeout_tests.rs"]
mod config_net_write_timeout_tests;
