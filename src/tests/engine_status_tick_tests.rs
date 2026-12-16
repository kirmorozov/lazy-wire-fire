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

/// The two directions of one rule, over every combination of the facts the wake question reads.
///
/// [`next_tick_wake`] says WHEN the loop sleeps to; [`loop_is_owed`] says WHAT the turn does when it
/// wakes. Get the pair wrong in one direction and the loop spins: it wakes for a cadence the guard
/// does not know about and goes straight back to sleep — what the loop did for a parked gate inside a
/// transaction with a long `LAZYWF_STATUS_MS`, which is most of an outage. Get it wrong in the other
/// direction and something never runs: the figures or the bounded heal attempt wait for the next
/// event from a source that sends no events at all — the outage this file is about. So both
/// directions are asserted here, over the 32 states of (in_txn, parked, publish due, heal due, poll
/// due), with the expected answer written out as the rule rather than recomputed from the function
/// under test.
#[test]
fn every_wake_has_work_and_every_due_cadence_wakes() {
    let t0 = Instant::now();
    let due = t0;
    let later = t0 + Duration::from_secs(30);
    for &in_txn in &[false, true] {
        for &parked in &[false, true] {
            for &pub_due in &[false, true] {
                for &heal_due in &[false, true] {
                    for &poll_due in &[false, true] {
                        let what = format!(
                            "in_txn={in_txn} parked={parked} publish_due={pub_due} \
                             heal_due={heal_due} poll_due={poll_due}"
                        );
                        let c = LoopCadences {
                            next_publish: if pub_due { due } else { later },
                            next_control_try: if heal_due { due } else { later },
                            next_poll: if poll_due { due } else { later },
                            config_dirty: None,
                        };
                        // The rule, written out: the figures, or the heal the parked half owns, or
                        // (outside a transaction AND with the gate open, where a turn reaches them)
                        // the poll. Nothing else wakes a turn.
                        let owed =
                            pub_due || (parked && heal_due) || (!in_txn && !parked && poll_due);
                        assert_eq!(loop_is_owed(t0, in_txn, parked, &c), owed, "{what}");
                        let w = next_tick_wake(t0, in_txn, parked, &c);
                        // A turn owed NOW is never slept past.
                        if owed {
                            assert!(w <= t0, "{what}: owed, but the loop sleeps to {w:?}");
                        }
                        // And a wake chosen by a cadence always lands on a turn with work: at the
                        // instant the earliest cadence comes due, that cadence is owed. This is the
                        // converse, and the one that used to fail.
                        assert!(
                            loop_is_owed(w, in_txn, parked, &c),
                            "{what}: next_tick_wake woke at {w:?} for nothing"
                        );
                    }
                }
            }
        }
    }
    // The reload the poll found rides the poll's half of the rule: owed outside a transaction, and
    // the instant the loop wakes for it, whether or not the poll itself is due.
    let dirty = t0;
    let c = LoopCadences {
        next_publish: later,
        next_control_try: later,
        next_poll: later,
        config_dirty: Some(dirty),
    };
    assert!(
        loop_is_owed(t0, false, false, &c),
        "a config reload the poll found is not work"
    );
    assert_eq!(next_tick_wake(t0, false, false, &c), dirty);
    assert!(
        !loop_is_owed(t0, true, false, &c),
        "a reload is a position-speaking statement: it is not owed inside a transaction"
    );
    // An open gate is driven by the SQL it can ask, not by the heal retry it does not need.
    let only_heal = LoopCadences {
        next_publish: later,
        next_control_try: due,
        next_poll: later,
        config_dirty: None,
    };
    assert!(
        !loop_is_owed(t0, true, false, &only_heal),
        "an un-parked turn is not woken by a heal attempt it will not make"
    );
}

/// The case the loop's own guard missed: the gate parked inside a source transaction, the heal
/// attempt due, and no tick due for a long `LAZYWF_STATUS_MS` besides. `next_wakeup` woke the loop
/// for the heal; the guard at `974caf7` read `now >= next_publish` alone and sent it back to sleep,
/// so the loop spun on its 5 ms floor for the outage instead of reconnecting.
#[test]
fn a_parked_heal_attempt_is_work_though_no_tick_is_due() {
    let t0 = Instant::now();
    let c = LoopCadences {
        next_publish: t0 + Duration::from_secs(3600),
        next_control_try: t0,
        next_poll: t0 + Duration::from_secs(3600),
        config_dirty: None,
    };
    // The guard this replaces, kept honest: it is what let the wake land on nothing. Asserted at
    // the very instant `next_tick_wake` says the loop woke, so this is the case the table above must
    // fail on `974caf7` — a wake taken for the heal attempt that the guard had no work for.
    let woke_at = next_tick_wake(t0, true, true, &c);
    let guard_at_974caf7 = woke_at >= c.next_publish;
    assert_eq!(
        woke_at, t0,
        "the loop must wake for the parked heal attempt, not sleep past it"
    );
    assert!(
        !guard_at_974caf7,
        "974caf7's guard read `next_publish` alone: this is the spin, a wake at {woke_at:?} with \
         nothing owed, and the table is only worth writing if it fails there"
    );
    assert!(
        loop_is_owed(woke_at, true, true, &c),
        "the heal attempt the loop woke for is work the guard must be able to see"
    );
}

/// What 60 s of one shape of the loop costs, counted turn by turn.
#[derive(Debug, Default)]
struct Sim {
    turns: u32,
    busy: u32,
    idle: u32,
    publishes: u32,
    heals: u32,
    polls: u32,
}

/// The loop's own shape, run on an integer clock: wake, run what [`Engine::housekeeping`] would run
/// on this turn, sleep to the instant [`next_tick_wake`] chose (with the loop's own 5 ms floor).
///
/// The truth table above can only hold [`next_tick_wake`] and [`loop_is_owed`] to EACH OTHER; what
/// turns a wake into a spin is what `housekeeping` DOES when the loop arrives, and that is a branch
/// structure the table cannot see. So this models the branches in the order they run:
///
/// * the figures, due on `status_every` — above the parked return, so it runs in every state;
/// * parked → the heal attempt if it is due, then RETURN. The poll, the reload and the write are
///   below that return, so `next_poll` stands still for the whole outage: it moves only when a poll
///   has actually run.
/// * open → the poll on its cadence, and the write the tick owes.
///
/// `poll_needs_open_gate` is the fix. With it, the poll and the reload are a wake (and work) only
/// where a turn reaches them. Without it is the previous head, where an overdue poll was a wake
/// behind the parked return too — `housekeeping` answered it by returning, and the loop beat on its
/// floor for the outage.
fn simulate_the_loop(parked: bool, poll_needs_open_gate: bool) -> Sim {
    // The cadences as the engine names them, on the default `status_every` and `config_poll`.
    const FLOOR: u64 = 5; // `next_wakeup`'s `max(now + 5 ms)`
    const STATUS_EVERY: u64 = 5_000; // cfg.status_every
    const CONTROL_RETRY: u64 = 5_000; // CONTROL_RETRY_WAIT
    const CONFIG_POLL: u64 = 30_000; // cfg.config_poll
    const UNTIL: u64 = 60_000;

    let t0 = Instant::now();
    let at = |ms: u64| t0 + Duration::from_millis(ms);
    // The state of an engine that has been parked for a while: the figures are due again, the heal
    // attempt was armed by the attempt that parked the gate, and the poll went overdue BEHIND the
    // parked return, where nothing moves it.
    let (mut now, mut next_publish, mut next_control_try, mut next_poll) = (0u64, 0u64, 0u64, 0u64);
    let mut s = Sim::default();
    while now < UNTIL {
        s.turns += 1;
        // The guard's answer, read off the four fields as they are WHEN THE LOOP WAKES — before
        // this turn re-arms anything, which is when the engine asks it.
        let at_wake = LoopCadences {
            next_publish: at(next_publish),
            next_control_try: at(next_control_try),
            next_poll: at(next_poll),
            config_dirty: None,
        };
        let owed = loop_is_owed(at(now), false, parked, &at_wake);
        let mut busy = false;
        if now >= next_publish {
            next_publish = now + STATUS_EVERY;
            s.publishes += 1;
            busy = true;
        }
        if parked {
            if now >= next_control_try {
                next_control_try = now + CONTROL_RETRY;
                s.heals += 1;
                busy = true;
            }
        } else if now >= next_poll {
            next_poll = now + CONFIG_POLL;
            s.polls += 1;
            busy = true;
        }
        if busy {
            s.busy += 1;
        } else {
            s.idle += 1;
        }
        // The guard and the branches must agree turn by turn: the guard calls a turn work exactly
        // when a branch runs something. (Only the shipped pair is held to this: the old rule said
        // "work" for a poll the parked return never reaches, which is the spin.)
        if poll_needs_open_gate {
            assert_eq!(
                owed,
                busy,
                "turn {} of a {} gate: the guard said {} and the branches did {}",
                s.turns,
                if parked { "parked" } else { "open" },
                if owed { "work" } else { "nothing" },
                if busy { "something" } else { "nothing" },
            );
        }
        // The instant the loop sleeps to is chosen from the cadences as this turn LEFT them, the
        // way `next_wakeup` is asked at the end of a turn.
        let woke_for = LoopCadences {
            next_publish: at(next_publish),
            next_control_try: at(next_control_try),
            next_poll: at(next_poll),
            config_dirty: None,
        };
        let wake = if poll_needs_open_gate {
            next_tick_wake(at(now), false, parked, &woke_for)
        } else {
            // The previous head: the poll was a cadence whether or not a turn could reach it.
            let mut w = at(next_publish).min(at(now + 3_600_000));
            if parked {
                w = w.min(at(next_control_try));
            }
            w.min(at(next_poll))
        };
        now = (wake.max(at(now + FLOOR)) - t0).as_millis() as u64;
    }
    s
}

/// The third place of the same spin, and the one the truth table could not see because it writes
/// down what the two functions say and not what `housekeeping` does: outside a transaction with the
/// gate PARKED, an overdue config poll is not work — the parked branch runs the heal attempt and
/// returns, and `next_poll` only moves when a poll has run. So the moment the poll fell due behind
/// that return, the wake question answered a instant in the past on every turn, the guard agreed
/// there was work, and the loop sat on its 5 ms floor for the rest of the outage: twelve thousand
/// turns a minute, doing nothing but reading four clocks.
#[test]
fn a_parked_gate_with_an_overdue_poll_does_not_spin_the_loop() {
    let parked = simulate_the_loop(true, true);
    assert_eq!(
        parked.publishes, 12,
        "the figures went out {}/12 times in 60 s of a parked gate: {parked:?}",
        parked.publishes,
    );
    assert_eq!(
        parked.heals, 12,
        "the heal attempt ran {}/12 times on its own cadence: {parked:?}",
        parked.heals,
    );
    assert_eq!(
        parked.idle, 0,
        "{}/{} turns of a parked gate did nothing but wake and sleep again: a wake with no work is \
         the spin, and every cadence the loop wakes for has to be work a turn reaches \
         ({parked:?})",
        parked.idle, parked.turns,
    );
    assert!(
        parked.turns <= 30,
        "{} turns of a parked gate in 60 s: the loop should be sleeping to a cadence about every \
         5 s, not beating on its 5 ms floor ({parked:?})",
        parked.turns,
    );
    // And the shape this is a fix for, run through the same model with the previous head's rule:
    // the publishes are the same — the spin was never about the figures, it was about the eleven
    // thousand turns of nothing around them.
    let old = simulate_the_loop(true, false);
    assert_eq!(
        old.publishes, parked.publishes,
        "the old rule published a different number of times ({}/{}), so this is not the same \
         outage",
        old.publishes, parked.publishes,
    );
    assert!(
        old.idle > 10_000 && old.turns > 10_000,
        "the previous head did not spin on an overdue poll ({old:?}): then the fix above guards \
         nothing, and this test is guarding a bug that does not exist",
    );
    // An open gate still polls: the fix gates the WAKE, not the poll.
    let open = simulate_the_loop(false, true);
    assert_eq!(open.polls, 2, "an open gate polled {open:?} in 60 s");
    assert_eq!(open.idle, 0, "an open gate spun: {open:?}");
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
