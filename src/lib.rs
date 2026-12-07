//! lazy_wire_fire (lazywf): row changes in registered tables mark keys; for the changed keys a
//! rule's queries run, one template renders an action, and it is fired at an HTTP, S3, queue,
//! stream, mail, Redis or SQL target. Rules, triggers and targets are rows in the tool's
//! tables.
#![allow(clippy::too_many_arguments, clippy::type_complexity)]

pub mod access;
pub mod action;
pub mod allow;
pub mod analyze;
pub mod analyzer;
pub mod aws;
// The copy set of lazyview's binlog reader (`src/binlog.rs`, `src/binlog/**`), copied byte for
// byte. Since lazyview #353 its `ImageMap`/`ImageRead` slot-map machinery has no lazywf caller —
// the host reads short images through the map each row's own names prove (`crate::rows::ImageMap`,
// #264), which needs no version table and no TABLE_MAP reconciliation; the copy's reconciled maps
// would be a second authority deciding from `source::MEASURED_BASE_ONLY`. rustc lints an unused
// re-export as `unused_imports`, not `dead_code`, so the allow carries that too (the re-export in
// the copy's header stays byte for byte). Same arrangement as the `source` and `dialect` seams
// below. lazyview #492 (#497) restored the `Sync` the copy had lost to #353, so nothing here is a
// compiler rule: the machinery simply still has no lazywf caller, for the reason above.
#[allow(dead_code, unused_imports)]
pub mod binlog;
pub mod cascade;
pub mod catalog;
pub mod config;
pub mod datum;
pub mod dedup;
// The dialect seam is copied verbatim, and some of its answers serve callers that live in
// lazyview only (the mv layer's row normalization, its MySQL target's session setup and source
// reads): lazywf has no such call sites, so `pub(crate)` items here are never used here. They
// stay, byte for byte, for the day a lazywf caller appears; the allow is what keeps the copy
// unedited. (Same arrangement as the `#![allow(dead_code)]` copy-set files write for themselves.)
#[allow(dead_code)]
pub mod dialect;
pub mod docs;
pub mod engine;
pub mod fence;
pub mod filters;
pub mod gcp;
pub mod health;
pub mod http;
pub mod intset;
pub mod keyspace;
pub mod lock;
pub mod logging;
pub mod metrics;
pub mod model;
pub mod oauth;
// The OpenTelemetry copy set: `src/otel.rs` and `src/otel/**`, copied verbatim (the vendor lock
// lists them). It reads no host module and no `LAZYWF_*` name: the resolved `OTEL_CONFIG_FILE`, the
// service name and version and the source's identity arrive as parameters of `otel::init`, which is
// what `src/config.rs` and `src/engine.rs` feed it (see `src/otel.rs`'s header for the rules).
// `src/binlog/stream.rs` emits its spans through this module.
pub mod otel;
pub mod path;
pub mod pgoutput;
pub mod response;
pub mod rows;
pub mod rule;
pub mod secrets;
pub mod sign;
// The source seam is copied verbatim, and its per-flavor visibility fence (FenceState, FenceReport,
// gtid_wait, CommitStep, commit_order, snapshot_position, snapshot_status) answers callers that live
// in lazyview only: lazywf has no call site for it yet, so `pub(crate)` items here are never used
// here. They stay, byte for byte, for the day a lazywf caller appears (the fence in `src/action.rs`
// is the candidate); the allow is what keeps the copy unedited, and everything under
// `src/source/**` is copy set, so it can never hide a lazywf-owned item. (Same arrangement as the
// `dialect` seam above, and the `#![allow(dead_code)]` copy-set files write for themselves.)
// Since lazyview aa6e514 the fence's `gtid_wait` also reaches lazywf as a `pub(crate)` re-export in
// `percona.rs` — rustc lints an unused import as `unused_imports`, not `dead_code`, so the allow
// carries that too: same reason, same copy-set scope, the copy stays byte for byte.
#[allow(dead_code, unused_imports)]
pub mod source;
pub mod sql;
pub mod sqlwire;
pub mod status;
pub mod target;
pub mod targets;
pub mod template;
pub mod time;
pub mod tls;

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
/// quietly (see the file for why the copies it replaced were invisible on CI).
#[cfg(test)]
#[path = "tests/test_dsn.rs"]
mod test_dsn;

/// The rows decode's cost, measured on the vendored reader's own decode (its file explains the two
/// arms). It lives here rather than beside the reader because `src/binlog/stream.rs` is a copy this
/// repo must not edit, and the measurement is lazywf's: what a row costs *this* tool's run.
#[cfg(test)]
#[path = "tests/rows_decode_alloc_tests.rs"]
mod rows_decode_alloc_tests;
