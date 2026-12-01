//! The one gate every queue-kind test passes its `LAZYWF_TEST_<KIND>` through (2026-12-01).
//!
//! Ten kinds read their emulator's endpoint straight out of the environment and returned a quiet
//! `eprintln!("… not set: skipping")` when it was absent — ten copies of the same three lines.
//! Copies drift, and here they had something worse to hide: the coverage run of #256 showed 146
//! queue-test passes over code it never ran, because a run with an unset variable passed every
//! gated test by skipping it. That is the same hole #242 closed for the lib tests against
//! `LAZYWF_TEST_DSN` (`src/tests/test_dsn.rs`), and this is that gate for the queue kinds.
//!
//! One gate now, and the target that promises emulators says so: `make test-e2e-queues` and
//! `make coverage-e2e` set `LAZYWF_TEST_REQUIRE_QUEUES=1` on every kind's run, where a missing
//! `LAZYWF_TEST_<KIND>` fails the test instead of passing it. A plain `make test-e2e` sets
//! nothing, so a run without emulators keeps skipping the queue tests quietly.
//!
//! This gate fails a *missing* (or empty) variable, nothing else: a value that is set is a value
//! the test uses, and a test that skips for a reason of its own keeps its skip.

/// The switch `make test-e2e-queues` and `make coverage-e2e` set: a run with promised emulators,
/// where a queue-gated test may not pass by skipping. Unset, empty or `0` means a skip is allowed
/// (`make test`, `make test-e2e`).
const REQUIRE: &str = "LAZYWF_TEST_REQUIRE_QUEUES";

/// What the gate decided for one test.
#[derive(Debug, PartialEq, Eq)]
enum Gate {
    /// The endpoint, and the test runs against the emulator.
    Run(String),
    /// No endpoint and none promised: the quiet skip a run without emulators has always had.
    Skip,
    /// No endpoint on a run that promised emulators: the test fails.
    Missing,
}

/// The decision, apart from the environment: `value` is the kind's variable (empty counts as
/// absent, the way an `--env LAZYWF_TEST_SQS=` in a compose file hands over a useless value) and
/// `required` is [`REQUIRE`]. The tests at the bottom keep this from passing vacuously in either
/// direction; [`queue_endpoint`] is the one caller that reads the environment.
fn decide(value: Option<String>, required: bool) -> Gate {
    match value.filter(|v| !v.is_empty()) {
        Some(v) => Gate::Run(v),
        None if required => Gate::Missing,
        None => Gate::Skip,
    }
}

/// The endpoint of one queue emulator (`LAZYWF_TEST_SQS`, `LAZYWF_TEST_KINESIS`, …), or `None`
/// when this test is allowed to skip:
///
/// ```text
/// let Some(broker) = common::queues::queue_endpoint("the amqp tests", "LAZYWF_TEST_AMQP") else {
///     return;
/// };
/// ```
///
/// `who` says what the gate guards, and it is what both messages carry — the harness captures a
/// passing test's output, so in a plain log a skip and a real run look identical. Which is why the
/// proof is the panic and not the print: a `make test-e2e-queues` that let one of these skip stops
/// with the test named as a failure, while `make test-e2e` keeps the quiet skip it always had.
pub fn queue_endpoint(who: &str, var: &str) -> Option<String> {
    let value = std::env::var(var).ok();
    let required = matches!(
        std::env::var(REQUIRE).ok().as_deref(),
        Some(v) if !v.is_empty() && v != "0"
    );
    match decide(value, required) {
        Gate::Run(v) => Some(v),
        Gate::Skip => {
            eprintln!("{var} not set: skipping {who}");
            None
        }
        Gate::Missing => panic!(
            "{var} is not set while {REQUIRE} is: {who} were promised an emulator and may not \
             pass by skipping. Run them through `make test-e2e-queues`, which starts the \
             emulators and sets both, or set {var} yourself."
        ),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The three states, with the one that matters first: an absent endpoint on a run that
    /// promised emulators is a FAILURE, not a skip. Without this line a gate that always skipped —
    /// the bug the ten copies had, unbroken since #256's coverage audit — would look exactly like
    /// a passing run.
    #[test]
    fn the_gate_runs_skips_and_fails_as_the_environment_says() {
        assert_eq!(
            decide(Some("http://127.0.0.1:34561".into()), true),
            Gate::Run("http://127.0.0.1:34561".into()),
            "a promised emulator and an endpoint: the test runs"
        );
        assert_eq!(
            decide(Some("http://127.0.0.1:34561".into()), false),
            Gate::Run("http://127.0.0.1:34561".into()),
            "an endpoint without a promise runs too: a local run needs no flag to be taken seriously"
        );
        assert_eq!(
            decide(None, false),
            Gate::Skip,
            "no endpoint and no promise: `make test-e2e` keeps skipping quietly"
        );
        assert_eq!(
            decide(Some(String::new()), false),
            Gate::Skip,
            "an empty endpoint is no endpoint"
        );
        assert_eq!(
            decide(None, true),
            Gate::Missing,
            "no endpoint where an emulator was promised: that is the failure CI must see"
        );
        assert_eq!(
            decide(Some(String::new()), true),
            Gate::Missing,
            "and an empty one on such a run fails as well"
        );
    }
}
