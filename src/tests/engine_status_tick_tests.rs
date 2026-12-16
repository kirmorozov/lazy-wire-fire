//! OBS-2: the figures keep moving while the control connection is down.
//!
//! The instance's instruments — `/status`, `lazywf_binlog_lag_seconds`, `lazywf_pending_keys`,
//! `lazywf_source_lag_seconds` — are computed from memory by [`Engine::publish_figures`]. Outside
//! a source transaction they used to be published only from [`Engine::persist`], AFTER
//! [`lock::verify`] had answered, and [`Engine::housekeeping`] returned before that whenever the
//! fire gate was parked. So the commonest outage — the source server itself going away, which
//! takes the dump and the control connection with it — published nothing at all: every figure kept
//! the value it had before the server died, and for an idle source that value is `0`, the one
//! reading that says nothing is wrong. #330 made the figure honest (`end_stream_round` lets it age
//! from the last heartbeat); these tests are about someone actually publishing it.
//!
//! The rule is [`status_tick`], which both halves of the loop read: **every due tick publishes;
//! only the SQL is gated on the control connection.** The pure test below drives its cases without
//! an engine; the live ones drive the production `housekeeping` on the two paths that froze — the
//! parked gate, and the tick whose lock question fails — red on `main`, where both returned having
//! published nothing.

use crate::alloc_measure;

use super::flush_alloc_tests::engine_with_flush_ready;
use super::*;

/// The outage the seeds stage and these tests stage: the source went away this many seconds ago,
/// the newest thing the reader can name is the heartbeat that said the dump was empty, and the
/// reader stands between rounds (what [`end_stream_round`] leaves behind).
const OUTAGE_SECS: u64 = 90;

/// The one rule the two halves of the turn share, in every state the loop can be in. `parked` has
/// no term in `figures`, which IS the fix: the gate being parked is a fact about the SQL, not a
/// reason to stop publishing what memory can say.
#[test]
fn every_due_tick_publishes_and_only_the_open_gate_asks_sql() {
    let t0 = Instant::now();
    let owed = |parked: bool, in_txn: bool| status_tick(t0, t0, parked, in_txn);

    // Between two transactions with the control plane answering: the whole tick.
    assert_eq!(
        owed(false, false),
        StatusTick {
            figures: true,
            lock: true,
            write: true,
        },
        "an open gate owes both halves"
    );
    // Inside ONE source transaction: the write is not owed (it speaks for a position the engine
    // cannot honestly name while a transaction is half read), the read-only lock question and the
    // figures are — what #330 established, kept as one rule with the rest.
    assert_eq!(
        owed(false, true),
        StatusTick {
            figures: true,
            lock: true,
            write: false,
        },
        "an open gate inside a transaction owes the figures and the lock question"
    );
    // The gate parked — a control statement timed out, or the whole source server is gone and the
    // heal path owns the connection: the figures are owed EXACTLY as much as before, and no
    // statement at all. This is the case OBS-2 broke.
    assert_eq!(
        owed(true, false),
        StatusTick {
            figures: true,
            lock: false,
            write: false,
        },
        "a parked gate still owes the figures: it is the SQL that needs the connection"
    );
    assert_eq!(
        owed(true, true),
        StatusTick {
            figures: true,
            lock: false,
            write: false,
        },
        "... including while a transaction is open inside the outage"
    );
    // Not due: the loop's turn pays the one integer compare and nothing else — no publish per loop
    // turn, whatever the gate says.
    let later = t0 + Duration::from_secs(1);
    assert_eq!(
        status_tick(t0, later, false, false),
        StatusTick::default(),
        "a turn before the cadence owes nothing"
    );
    assert_eq!(
        status_tick(t0, later, true, true),
        StatusTick::default(),
        "... and the outage changes that either way, not at all"
    );
}

/// The loop's turn is a hot path, and OBS-2 put a new decision on it. A tick that is not due owes
/// one integer compare against `next_publish` and NOTHING else: no document built and thrown away,
/// in either half of the loop and whatever the fire gate says. This is the pin that keeps "no
/// publish per loop turn" from being a promise in a comment.
#[test]
fn an_undue_tick_costs_no_allocation() {
    let t0 = Instant::now();
    let later = t0 + Duration::from_secs(1);
    for (parked, in_txn) in [(false, false), (false, true), (true, false), (true, true)] {
        let ((), n) = alloc_measure::count(|| {
            for _ in 0..1000 {
                std::hint::black_box(status_tick(
                    std::hint::black_box(t0),
                    std::hint::black_box(later),
                    std::hint::black_box(parked),
                    std::hint::black_box(in_txn),
                ));
            }
        });
        assert_eq!(
            n, 0,
            "the undue decision allocated {n} times for 1000 turns (parked={parked}, \
             in_txn={in_txn}): the tick is building something it does not publish"
        );
    }
}

/// The sample value of one unlabelled metric line of [`Metrics::render`], by name.
fn gauge(body: &str, name: &str) -> Option<f64> {
    body.lines().find_map(|l| {
        // `#` first: the HELP and TYPE lines carry the name too and are not samples.
        if l.starts_with('#') {
            return None;
        }
        let rest = l.strip_prefix(name)?;
        // The name must end at whitespace — a scrape text is not a place to be sorry about.
        if !rest.starts_with(' ') {
            return None;
        }
        rest.split_whitespace().next()?.parse().ok()
    })
}

/// Stages the outage on an engine whose reader is between rounds, and hands the tick the two
/// handles it publishes through (the `/status` document and the registry). `keys` is what the one
/// rule is holding back, which decides whether it is settled.
async fn outage_engine(keys: usize) -> Option<(Engine, Arc<Metrics>, String)> {
    let Some((mut e, _rx)) = engine_with_flush_ready(keys, 0).await else {
        return None; // no server for this run
    };
    let reg = Arc::new(Metrics::default());
    let name = e.rules.keys().next().expect("the harness's rule").clone();
    let handle = reg.rule(&name);
    e.rules.get_mut(&name).expect("the rule").mrule = Some(handle);
    e.metrics = Some(Arc::clone(&reg));
    // The reader has been standing between two rounds since the source died: no head proof, no
    // batch, nothing read newer than the last heartbeat (`end_stream_round`'s leftovers).
    let died = crate::time::unix_now() - OUTAGE_SECS;
    e.caught_up = false;
    e.in_txn = false;
    e.last_event_ts = died as u32;
    e.clock.reading = false;
    e.clock.at_head = false;
    e.clock.empty_ts = died;
    e.clock.head_ts = died;
    e.clock.offset = 0;
    // Nothing else the tick could spend itself on: the config poll is a statement, and the clock
    // question is one. The heal attempt is held in the future so the tests can say the tick asked
    // nothing of the control plane at all — `heal_control` would answer for a live server here.
    e.next_poll = Instant::now() + Duration::from_secs(3600);
    e.next_control_try = Instant::now() + Duration::from_secs(3600);
    e.config_dirty = None;
    e.last_clock = Instant::now();
    e.next_publish = Instant::now();
    Some((e, reg, name))
}

/// The path that froze: `housekeeping` with the gate parked — what the stream loop calls between
/// two rounds while the source server refuses every connection. The figures must move, and
/// nothing about the tick may look like a save.
///
/// Red on `main`: there a parked gate returns before `persist`, so `/status` keeps the empty
/// document the process started with and `lazywf_binlog_lag_seconds` keeps the `0` the idle source
/// left behind.
#[tokio::test(flavor = "current_thread")]
async fn a_parked_gate_still_publishes_the_figures() {
    let Some((mut e, reg, name)) = outage_engine(3).await else {
        return;
    };
    // The outage itself: a control statement timed out, so every flush is parked and the heal path
    // owns the connection.
    e.gate.control_stalled.store(true, Ordering::Relaxed);
    let heal_due = e.next_control_try;

    assert_eq!(
        gauge(&reg.render(), "lazywf_binlog_lag_seconds"),
        Some(0.0),
        "the figure the tick is about to move starts where an idle source leaves it"
    );
    assert!(
        e.health.status().get("stream_lag_ms").is_none(),
        "/status has not been published yet: the harness has run no tick"
    );

    e.housekeeping().await.expect("the tick runs");

    // The figures moved with the length of the outage: bounded from below (it really ages) and
    // from above (it is the outage's length, not the epoch's).
    let s = e.health.status();
    let lag = s["stream_lag_ms"]
        .as_u64()
        .expect("/status carries the stream lag");
    assert!(
        (OUTAGE_SECS * 1000..OUTAGE_SECS * 1000 + 5_000).contains(&lag),
        "the parked gate published stream_lag_ms = {lag} ms for an outage of {OUTAGE_SECS} s"
    );
    let body = reg.render();
    let secs = gauge(&body, "lazywf_binlog_lag_seconds").expect("the gauge is rendered");
    assert!(
        (OUTAGE_SECS as f64..OUTAGE_SECS as f64 + 5.0).contains(&secs),
        "lazywf_binlog_lag_seconds reads {secs} for an outage of {OUTAGE_SECS} s"
    );
    let rule = &s["rules"].as_object().expect("the rule summary")[&name];
    assert_eq!(
        rule["pending_keys"].as_u64(),
        Some(3),
        "the buffered keys are what the buffers hold, published on the tick"
    );
    let source_lag = rule["source_lag_seconds"]
        .as_u64()
        .expect("the per-rule figure");
    assert!(
        (OUTAGE_SECS..OUTAGE_SECS + 5).contains(&source_lag),
        "source_lag_seconds / lazywf_source_lag_seconds reads {source_lag} for an outage of \
         {OUTAGE_SECS} s"
    );
    let pending = body
        .lines()
        .find(|l| l.starts_with("lazywf_pending_keys{"))
        .unwrap_or_default();
    assert!(
        pending.ends_with(" 3"),
        "lazywf_pending_keys carries the rule's buffered keys: {pending:?}"
    );

    // What a publish on a parked gate must NOT do: count as a write, or claim anything applied.
    // The rows `publish_figures` said moved went nowhere — the write is `write_status_rows'`,
    // reached through the SQL half alone.
    assert!(
        e.star_written.is_none(),
        "the instance row was marked written by a tick that wrote nothing: {:?}",
        e.star_written.as_ref().map(|w| w.pos.to_string())
    );
    let st = e.rules.get(&name).expect("the rule");
    assert!(
        st.written.is_none() && !st.dirty,
        "the rule row was marked written (written={:?}, dirty={}) by a tick that wrote nothing",
        st.written.as_ref().map(|w| w.pos.to_string()),
        st.dirty,
    );
    assert_eq!(
        st.applied_ts, 0,
        "the settle stamp moved for a rule holding 3 keys: what it was handed is not applied"
    );
    assert_eq!(
        e.next_control_try, heal_due,
        "the tick entered the heal path: it asked the control plane a question it was not owed"
    );
    assert!(
        e.gate.control_stalled.load(Ordering::Relaxed),
        "the gate the test parked was cleared by a tick that should have spoken to nobody"
    );
    // And the cadence: the next tick is owed one `status_every` from this one, not the next turn.
    assert!(
        e.next_publish >= Instant::now() + e.cfg.status_every - Duration::from_millis(200),
        "the tick armed its cadence at {:?}, less than a status_every ahead",
        e.next_publish.elapsed(),
    );

    // The cadence is a cadence: the very next turn, with the outage aged by another minute,
    // publishes nothing — `/status` still carries the first tick's reading.
    e.clock.empty_ts -= 60;
    e.clock.head_ts -= 60;
    e.last_event_ts -= 60;
    e.housekeeping().await.expect("the next turn runs");
    assert_eq!(
        e.health.status()["stream_lag_ms"].as_u64(),
        Some(lag),
        "a turn between two due ticks published the figures again"
    );
}

/// The second path that froze: a due tick whose lock question FAILS. `lock::verify` is the first
/// statement of `persist`, and on main its failure ended the tick before it published anything.
/// The harness's control connection never took the instance lock, so that is exactly what this
/// tick meets — the figures have to have gone out first, and the fatal error is still the fatal
/// error.
#[tokio::test(flavor = "current_thread")]
async fn the_figures_go_out_before_the_tick_asks_anything() {
    let Some((mut e, reg, _name)) = outage_engine(1).await else {
        return;
    };
    assert!(
        !e.gate.parked(),
        "this test needs the gate open: it is the lock question itself that is about to fail"
    );
    let err = e
        .housekeeping()
        .await
        .expect_err("the harness's connection never took the lock, so the tick must end fatal");
    assert!(
        err.to_string().contains("instance lock"),
        "the tick was to end on the lost lock, not on {err:#}"
    );
    let lag = e.health.status()["stream_lag_ms"]
        .as_u64()
        .expect("/status carries the stream lag");
    assert!(
        (OUTAGE_SECS * 1000..OUTAGE_SECS * 1000 + 5_000).contains(&lag),
        "the due tick published stream_lag_ms = {lag} ms before its lock question failed"
    );
    let secs = gauge(&reg.render(), "lazywf_binlog_lag_seconds").expect("the gauge is rendered");
    assert!(
        (OUTAGE_SECS as f64..OUTAGE_SECS as f64 + 5.0).contains(&secs),
        "lazywf_binlog_lag_seconds reads {secs} although the tick died on the lock"
    );
    assert!(
        e.star_written.is_none(),
        "a tick that never got past the lock question marked the instance row written"
    );
}
