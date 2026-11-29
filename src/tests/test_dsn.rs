//! The one gate a unit test that needs the suite's server passes through (2026-11-29).
//!
//! Four files built a real `Engine` against `LAZYWF_TEST_DSN` and skipped without one — the fire
//! gate's last-instant read (`engine_fire_gate_tests.rs`, #228's E-2 proof), the bound on a flush's
//! allocations (`engine_flush_alloc_tests.rs`), the `load_docs` chunk (`loaddocs_chunk_tests.rs`)
//! and the XA commit fence (`src/tests/engine.rs`, whose gate sat inline in `xa_engine()`) — and each
//! carried its own read of the variable and its own `eprintln!("LAZYWF_TEST_DSN not set:
//! skipping")`. Copies drift, and here they had something worse to hide: CI never ran one of them.
//! The unit job runs `make test`, which has no DSN, and the integration job runs `make test-e2e-all`,
//! which set a DSN for `--test e2e` only. So the gate that was meant to say "no server here today"
//! had become the only answer those tests ever gave, and a regression in the fire gate, in the
//! flush's allocation bound, or in the chunk would have passed CI.
//!
//! One gate now, and the target that promises a server says so: `make test-e2e-all` runs the lib
//! tests per server with `LAZYWF_TEST_REQUIRE_DSN=1`, where a missing DSN fails the test instead of
//! passing it. `make test` sets nothing, so the local and unit-job runs keep skipping quietly.
//!
//! A test that skips for a reason of its own keeps its skip and its own message: a MySQL-only arm
//! on MariaDB (the XA commit fence's GTID half) is not a broken promise. This gate fails a
//! *missing* DSN, nothing else.

/// The switch `make test-e2e-all` sets: a run with a promised server, where a DSN-gated test may
/// not pass by skipping. Unset, empty or `0` means a skip is allowed (`make test`, `make test-roaring`).
const REQUIRE: &str = "LAZYWF_TEST_REQUIRE_DSN";

/// What the gate decided for one test.
#[derive(Debug, PartialEq, Eq)]
enum Gate {
    /// The DSN, and the test runs against the server.
    Run(String),
    /// No DSN and none promised: the quiet skip `make test` has always had.
    Skip,
    /// No DSN on a run that promised a server: the test fails.
    Missing,
}

/// The decision, apart from the environment: `dsn` is `LAZYWF_TEST_DSN` (empty counts as absent,
/// the way an `--env LAZYWF_TEST_DSN=` in a compose file hands over a useless value) and `required`
/// is [`REQUIRE`]. The tests at the bottom keep this from passing vacuously in either direction;
/// [`dsn_or_skip`] is the one caller that reads the environment.
fn decide(dsn: Option<String>, required: bool) -> Gate {
    match dsn.filter(|d| !d.is_empty()) {
        Some(d) => Gate::Run(d),
        None if required => Gate::Missing,
        None => Gate::Skip,
    }
}

/// The suite's server DSN, or `None` when this test is allowed to skip:
///
/// ```text
/// let Some(dsn) = crate::test_dsn::dsn_or_skip("the fire-gate tests") else {
///     return;
/// };
/// ```
///
/// `who` says what the gate guards, and it is what both messages carry — the harness captures a
/// passing test's output, so in a plain log a skip and a real run look identical. Which is why the
/// proof is the panic and not the print: a `make test-e2e-all` that let one of these skip stops
/// with the test named as a failure, while `make test` keeps the quiet skip it always had.
pub(crate) fn dsn_or_skip(who: &str) -> Option<String> {
    let dsn = std::env::var("LAZYWF_TEST_DSN").ok();
    let required = matches!(
        std::env::var(REQUIRE).ok().as_deref(),
        Some(v) if !v.is_empty() && v != "0"
    );
    match decide(dsn, required) {
        Gate::Run(d) => Some(d),
        Gate::Skip => {
            eprintln!("LAZYWF_TEST_DSN not set: skipping {who}");
            None
        }
        Gate::Missing => panic!(
            "LAZYWF_TEST_DSN is not set while {REQUIRE} is: {who} were promised a server and may \
             not pass by skipping. Run them through `make test-e2e-all`, which starts the servers \
             and sets both, or set LAZYWF_TEST_DSN yourself."
        ),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The three states, with the one that matters first: an empty DSN on a run that promised a
    /// server is a FAILURE, not a skip. Without this line a gate that always skipped — the bug the
    /// three copies had, unbroken since #228 — would look exactly like a passing run.
    #[test]
    fn the_gate_runs_skips_and_fails_as_the_environment_says() {
        assert_eq!(
            decide(Some("mysql://root@127.0.0.1:1".into()), true),
            Gate::Run("mysql://root@127.0.0.1:1".into()),
            "a promised server and a DSN: the test runs"
        );
        assert_eq!(
            decide(Some("mysql://root@127.0.0.1:1".into()), false),
            Gate::Run("mysql://root@127.0.0.1:1".into()),
            "a DSN without a promise runs too: a local run needs no flag to be taken seriously"
        );
        assert_eq!(
            decide(None, false),
            Gate::Skip,
            "no DSN and no promise: `make test` keeps skipping quietly"
        );
        assert_eq!(
            decide(Some(String::new()), false),
            Gate::Skip,
            "an empty DSN is no DSN"
        );
        assert_eq!(
            decide(None, true),
            Gate::Missing,
            "no DSN where a server was promised: that is the failure CI must see"
        );
        assert_eq!(
            decide(Some(String::new()), true),
            Gate::Missing,
            "and an empty one on such a run fails as well"
        );
    }
}
