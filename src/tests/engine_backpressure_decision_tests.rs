//! BP-1 backpressure, the decision half: the pause/resume state machine
//! ([`Backpressure::decide`]) driven without a live engine (the `stmt_dml_gate` idiom) —
//! boundary-only pausing, the hysteresis marks, and the disabled budget — plus the parsing
//! of `LAZYWF_PENDING_BUDGET`, the one setting the whole feature has. The e2e and chaos
//! seeds run the same machine against a real stream.

use super::*;

/// A pause starts only over the budget (strictly) and only outside a transaction: the marks
/// of a half-read transaction reach the buffers only at its commit, so a pause taken inside
/// one could wait forever for flushes of keys that are not in any buffer yet.
#[test]
fn pause_starts_over_budget_and_only_at_a_transaction_boundary() {
    let t0 = Instant::now();
    let mut bp = Backpressure::new(100);
    // At the budget, not over it: no pause (the check is strictly greater).
    assert_eq!(bp.decide(100, false, t0), BpEvent::None);
    assert!(!bp.paused);
    // Over it inside a transaction: still no pause — the boundary before the commit does not
    // exist yet, and the reader must finish handing over this transaction.
    assert_eq!(bp.decide(101, true, t0), BpEvent::None);
    assert!(!bp.paused);
    // The same count at a boundary: the pause starts, and `since` is stamped.
    assert_eq!(bp.decide(101, false, t0), BpEvent::Started);
    assert!(bp.paused);
    assert_eq!(bp.since, Some(t0));
    // While paused, `in_txn` says nothing (a paused reader reads nothing, so no transaction
    // can be half read); the pause holds on counts above the resume mark either way.
    assert_eq!(bp.decide(95, false, t0), BpEvent::None);
    assert!(bp.paused);
    assert_eq!(bp.decide(95, true, t0), BpEvent::None);
    assert!(bp.paused);
}

/// Hysteresis: the resume mark is 90 % of the budget, so a count that oscillates around the
/// budget does not flap the reader. A resume is reported once, with the time held.
#[test]
fn resume_needs_the_resume_mark_and_reports_the_time_held() {
    let t0 = Instant::now();
    let mut bp = Backpressure::new(100);
    assert_eq!(bp.resume_at, 90);
    assert_eq!(bp.decide(101, false, t0), BpEvent::Started);
    // Down to 91 and 90 from above: 91 keeps the pause, 90 ends it — and `held` is the time
    // between the two transitions.
    assert_eq!(bp.decide(91, false, t0), BpEvent::None);
    assert!(bp.paused);
    let later = t0 + std::time::Duration::from_secs(7);
    assert_eq!(
        bp.decide(90, false, later),
        BpEvent::Ended {
            held: std::time::Duration::from_secs(7)
        }
    );
    assert!(!bp.paused);
    assert_eq!(bp.since, None);
    // Right back under the budget does not re-pause (not over it); the 101st key does, and
    // the held clock starts afresh.
    assert_eq!(bp.decide(100, false, later), BpEvent::None);
    assert_eq!(bp.decide(101, false, later), BpEvent::Started);
    let t1 = later + std::time::Duration::from_millis(500);
    assert_eq!(
        bp.decide(90, false, t1),
        BpEvent::Ended {
            held: std::time::Duration::from_millis(500)
        }
    );
}

/// `LAZYWF_PENDING_BUDGET=0` disables backpressure: the budget sits above any count the
/// buffers can hold, so the loop's one compare is all the hot path ever pays.
#[test]
fn a_zero_budget_disables_and_the_compare_never_fires() {
    let t0 = Instant::now();
    let mut bp = Backpressure::new(0);
    assert_eq!(bp.budget, u64::MAX);
    assert_eq!(bp.decide(u64::MAX, false, t0), BpEvent::None);
    assert_eq!(bp.decide(u64::MAX, true, t0), BpEvent::None);
    assert!(!bp.paused);
}

/// One pause holds through any dip that stays above the resume mark: the decision is pure on
/// the count it is handed, and only reaching the mark ends it. A count that dips below and
/// comes back re-pauses on the next turn — each pause is its own `Started`/`Ended` pair.
#[test]
fn a_pause_holds_until_the_count_really_drains() {
    let t0 = Instant::now();
    let mut bp = Backpressure::new(10); // the resume mark is 9
    assert_eq!(bp.decide(11, false, t0), BpEvent::Started);
    for n in [10, 10, 10, 10] {
        assert_eq!(
            bp.decide(n, false, t0),
            BpEvent::None,
            "{n} is above the mark"
        );
        assert!(bp.paused);
    }
    // The mark itself resumes (at or below, not strictly below); same `now` as the start, so
    // the held time is the zero of two identical instants.
    assert_eq!(
        bp.decide(9, false, t0),
        BpEvent::Ended {
            held: std::time::Duration::ZERO
        }
    );
    assert!(!bp.paused);
    assert_eq!(bp.decide(10, false, t0), BpEvent::None);
}

/// The `LAZYWF_PENDING_BUDGET` setting: default 1 000 000, `0` disables (kept as 0 for the
/// engine to read), a bad value refuses the start.
#[test]
fn budget_setting_parses() {
    let cfg = |extra: &[(&str, &str)]| {
        let mut vars: Vec<(String, String)> = vec![("LAZYWF_DSN".into(), "mysql://h/s".into())];
        for (k, v) in extra {
            vars.push((k.to_string(), v.to_string()));
        }
        crate::config::Config::from_lookup(|k| {
            vars.iter().find(|(a, _)| a == k).map(|(_, v)| v.clone())
        })
        .map(|c| c.pending_budget)
    };
    assert_eq!(cfg(&[]).unwrap(), 1_000_000);
    assert_eq!(cfg(&[("LAZYWF_PENDING_BUDGET", "0")]).unwrap(), 0);
    assert_eq!(cfg(&[("LAZYWF_PENDING_BUDGET", " 250 ")]).unwrap(), 250);
    assert!(cfg(&[("LAZYWF_PENDING_BUDGET", "-5")]).is_err());
    assert!(cfg(&[("LAZYWF_PENDING_BUDGET", "many")]).is_err());
    // The engine reads `0` as the disabled budget.
    assert_eq!(Backpressure::new(0).budget, u64::MAX);
}
