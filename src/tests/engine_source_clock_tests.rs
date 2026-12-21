//! The source clock: the ported `SourceClock`, its two head proofs, and the settle gate.
//!
//! The clock and its tests are ported from lazyview's engine (the `clock_tests` beside
//! `SourceClock` at the locked commit); lazywf's deviations are marked as such: `lag_with` takes a
//! `settled` flag (a rule with keys still pending never reads zero) and the head proof from the
//! caller, the proofs are split-out free functions (the [`on_item_failure`] idiom — the unit test
//! drives the decision without a live engine), the heartbeat proof's fallback only stands while the
//! payload position cannot be matched, and [`read_proves_head`] proves the head for a source that
//! keeps writing and so never heartbeats.

use super::*;
use crate::alloc_measure;
use crate::model::RawRule;

fn pos(file: &str, p: u64) -> Position {
    Position {
        file: file.into(),
        pos: p,
    }
}

// ---- the clock (ported `clock_tests`) ----

/// Ruling 1, "idle: 0": a stream at its head with a rule that has applied everything reads 0
/// seconds behind the source — and stays 0 under a host/source clock skew, because the figure is
/// source-clock minus source-clock (the offset never enters the zero branch).
#[test]
fn idle_is_zero_even_under_clock_skew() {
    let caught = SourceClock {
        fed_ts: 2000,
        gap_ts: 2000,
        head_ts: 0,
        empty_ts: 0,
        at_head: true,
        reading: true,
        pending_read: false,
        offset: 3600, // the source's clock runs an hour ahead of the host's
    };
    assert_eq!(
        caught.lag_with(2000, true, caught.at_head, 0),
        0,
        "caught up, at head: 0"
    );
    assert_eq!(
        caught.lag_with(0, true, caught.at_head, 0),
        0,
        "nothing applied yet, measured against the gap head: 0"
    );
}

/// Ruling 1, "backlog: the real age": a rule that has applied only up to `applied_ts` while the
/// source has advanced shows the age of its newest applied change on the source clock.
#[test]
fn backlog_is_the_real_age() {
    let now = crate::time::unix_now();
    let applied = now - 30;
    let c = SourceClock {
        fed_ts: now,
        gap_ts: applied,
        head_ts: 0,
        empty_ts: 0,
        at_head: true,
        reading: true,
        pending_read: false,
        offset: 0,
    };
    let lag = c.lag_with(applied, true, c.at_head, 0);
    assert!(
        (29..=32).contains(&lag),
        "backlog lag {lag} is not ~30s of real age"
    );
}

/// The same real age under a day of skew: the number is source clock minus source clock, so the
/// host's difference never enters it (an engine whose clock is off by a day still reads ~45).
#[test]
fn the_real_age_excludes_the_skew() {
    let local = crate::time::unix_now() as i64;
    let offset: i64 = 86_400; // the source runs a day ahead of us
    let head = (local + offset - 45) as u64; // the head transaction: 45 source-seconds old
    let c = SourceClock {
        fed_ts: head,
        gap_ts: head,
        head_ts: 0,
        empty_ts: 0,
        at_head: false, // not proven at the head: no zero branch, the age is what reads
        reading: true,
        pending_read: false,
        offset,
    };
    let lag = c.lag_with(0, true, c.at_head, 0);
    assert!((43..=48).contains(&lag), "lag {lag} carries host skew");
    assert!(lag < 1_000, "the day of skew leaked into the age: {lag}");
}

/// Ruling 1, "restarted over a gap: about the gap's length": a rule that has applied nothing
/// since the process started (`applied_ts` 0) is measured against the oldest change this
/// connection has read (`gap_ts`), so a backlog that opened while the engine was down reads as
/// the gap's length rather than the age of the epoch.
#[test]
fn restarted_over_a_gap_reports_the_gap() {
    let now = crate::time::unix_now();
    let gap_start = now - 40;
    let c = SourceClock {
        fed_ts: now,
        gap_ts: gap_start,
        head_ts: 0,
        empty_ts: 0,
        at_head: true,
        reading: true,
        pending_read: true, // the queue still holds read-not-applied changes
        offset: 0,
    };
    let lag = c.lag_with(0, true, c.at_head, 0);
    assert!(
        (38..=44).contains(&lag),
        "gap lag {lag} is not ~40s (the length of the gap)"
    );
}

/// Ruling 1, "paused reader: grows": a rule caught up on content reads 0 while the reader runs,
/// but the same rule shows a growing number the moment binlog reading stops (between rounds,
/// `reading` is false) — the source keeps writing changes nobody is reading.
#[test]
fn paused_reader_grows() {
    let now = crate::time::unix_now();
    let applied = now - 5;
    let caught = SourceClock {
        fed_ts: applied,
        gap_ts: applied,
        head_ts: 0,
        empty_ts: 0,
        at_head: true,
        reading: true,
        pending_read: false,
        offset: 0,
    };
    assert_eq!(
        caught.lag_with(applied, true, caught.at_head, 0),
        0,
        "caught up while reading: 0"
    );
    let held = SourceClock {
        reading: false,
        ..caught
    };
    let lag = held.lag_with(applied, true, held.at_head, 0);
    assert!(
        (4..=8).contains(&lag),
        "held-reader lag {lag} is not ~5s and growing"
    );
}

/// Ruling 1's epoch guard: a connection proven behind (the heartbeat's position was not the
/// applied one) before it read a single routed change has no `gap_ts` to age against — it ages
/// from the last heartbeat, not from 1970.
#[test]
fn proven_behind_before_the_first_read_ages_from_the_heartbeat() {
    let now = crate::time::unix_now();
    let c = SourceClock {
        fed_ts: 0,
        gap_ts: 0,
        head_ts: now - 7,
        empty_ts: 0,
        at_head: false,
        reading: true,
        pending_read: false,
        offset: 0,
    };
    let lag = c.lag_with(0, true, c.at_head, 0);
    assert!(
        (5..=10).contains(&lag),
        "lag {lag} is not ~7s of age since the heartbeat (and never the age of the epoch)"
    );
    assert!(
        lag < 60,
        "lag {lag} reads the epoch, not the last heartbeat"
    );
}

/// The engine literal seeds `head_ts` at the local now for exactly this: `housekeeping` can reach
/// `persist` through `idle` before the first connect, and an unseeded clock would read the age of
/// the epoch for a rule that has applied nothing. The seed is load-bearing — the unseeded default
/// is asserted to read the epoch beside it.
#[test]
fn the_pre_connect_seed_is_load_bearing() {
    let seeded = SourceClock {
        head_ts: crate::time::unix_now(),
        empty_ts: 0,
        ..SourceClock::default()
    };
    assert_eq!(
        seeded.lag_with(0, false, seeded.at_head, 0),
        0,
        "age from the seeded head: ~now"
    );
    let unset = SourceClock::default();
    assert!(
        unset.lag_with(0, false, unset.at_head, 0) > 1_000_000,
        "an unseeded clock reads the epoch ({}) — the seed must stay",
        unset.lag_with(0, false, unset.at_head, 0)
    );
}

// ---- lazywf's deviations ----

/// lazywf's deviation from the reference's `lag(applied_ts)`: a single-transaction backlog leaves
/// `applied_ts` at 0, the fallback then equals `fed_ts`, and a rule that still holds keys — or
/// that stands with a flush in flight, or between connects — must not read "caught up".
#[test]
fn keys_pending_with_no_applied_stamp_never_reads_zero() {
    let now = crate::time::unix_now();
    let head = now - 300; // the one transaction: gap == fed == its header ts
    let c = SourceClock {
        fed_ts: head,
        gap_ts: head,
        head_ts: now,
        empty_ts: 0,
        at_head: true,
        reading: true,
        pending_read: false,
        offset: 0,
    };
    // The settled rule at the proven head: the zero branch.
    assert_eq!(c.lag_with(head, true, c.at_head, 0), 0);
    // Keys still pending, nothing ever applied: the fallback equals `fed_ts`, but the rule has
    // not settled — the real age of the head, not zero.
    let lag = c.lag_with(0, false, c.at_head, 0);
    assert!(
        (295..=305).contains(&lag),
        "a rule with keys pending read {lag}, not the head's age"
    );
    // A half-read transaction in hand (`pending_read`, the engine's `in_txn` at publish): the
    // source is ahead of the rules by what stands unread.
    let inflight = SourceClock {
        pending_read: true,
        ..c
    };
    assert!(
        inflight.lag_with(head, true, inflight.at_head, 0) >= 295,
        "a flush in flight read zero"
    );
    // Reconnecting: no head proof survives, and `reading` is off — zero would be a lie.
    let reconn = SourceClock {
        reading: false,
        ..c
    };
    assert!(
        reconn.lag_with(head, true, reconn.at_head, 0) >= 295,
        "a disconnected reader read zero"
    );
}

/// The rows feed: the gap freezes at the first routed row of a run, `fed_ts` follows the last
/// one, an unknown ts (0) moves nothing, and any head proof is invalidated — a row we hold came
/// from below the position a heartbeat proved. Unwatched and own-pen tables never reach this
/// call (only the `Route::Watched` arm feeds the clock), so they cannot make a backlog read
/// caught up — the same ruling the reference reached for its own pen.
#[test]
fn note_fed_tracks_the_head_and_arms_the_head_proof() {
    let mut c = SourceClock::default();
    c.note_fed(0); // an unknown header ts moves nothing
    assert_eq!(c, SourceClock::default(), "ts 0 is unknown, not 1970");
    c.note_fed(1000);
    assert_eq!(
        (c.fed_ts, c.gap_ts, c.at_head),
        (1000, 1000, false),
        "the first row freezes the gap and de-proves the head"
    );
    c.at_head = true; // a heartbeat proved the head
    c.head_ts = 1200;
    c.note_fed(1200); // a later row: the gap stays, the head follows, the proof is stale
    assert_eq!((c.fed_ts, c.gap_ts, c.at_head), (1200, 1000, false));
}

// ---- the head proof (the heartbeat arm, split out) ----

#[test]
fn heartbeat_proves_head_only_in_the_clear() {
    let applied = pos("mysql-bin.000002", 400);
    // The payload names exactly where we applied, in the file the reader stands in: proof.
    assert!(heartbeat_proves_head(
        false,
        &applied,
        &pos("mysql-bin.000002", 400),
        400
    ));
    // The same payload while the reader stands in another file (a rotation): not comparable,
    // and the reader is not at the applied position either.
    assert!(!heartbeat_proves_head(
        false,
        &applied,
        &pos("mysql-bin.000003", 400),
        400
    ));
    // The server stood ahead and we have read into those rows: the reader stands between the
    // applied position and the head — not the head.
    assert!(!heartbeat_proves_head(
        false,
        &applied,
        &pos("mysql-bin.000002", 450),
        900
    ));
    // A payload ahead of us that we have not matched: while the reader still stands at the
    // applied position, everything about those rows is "not read yet", and that equality is
    // the proof the reference uses on servers whose payload cannot be matched at all (the
    // MySQL and MariaDB dumps carry a file name where the plain position was expected, which
    // reads as this: an unusable number). The momentary over-proof it allows — rows still in
    // transit between the two equal positions — is bounded and self-correcting: their feed
    // de-proves the head the instant they arrive.
    assert!(heartbeat_proves_head(false, &applied, &applied, 900));
    // No usable payload: our own position being the reader's is the proof; a reader ahead of
    // us is not (unconsumed events stand in the pipe).
    assert!(heartbeat_proves_head(false, &applied, &applied, 0));
    assert!(!heartbeat_proves_head(
        false,
        &applied,
        &pos("mysql-bin.000002", 900),
        0
    ));
    // A half-read transaction in hand: a row of ours stands between the reader and the head.
    assert!(!heartbeat_proves_head(true, &applied, &applied, 400));
}

// ---- the head proof (the reader keeping up: the second one, lazywf's) ----

/// A source that keeps writing never lets its dump go quiet, so it never heartbeats and
/// `at_head` cannot be proven: a rule that has read and applied everything would age forever,
/// which is the false alarm this field exists to rule out. The second proof closes that: the
/// newest change the reader handed us — of ANY table, watched or not — was logged no more than
/// one heartbeat period ago on the source's clock, so the source is writing and the reader is
/// keeping up. A row of a table no rule reads proves it just the same: it says nothing about what
/// this rule still owes (only [`SourceClock::note_fed`] moves that), only that nothing of ours can
/// stand unread beyond the transit of a change this fresh.
#[test]
fn a_fresh_row_proves_the_head_without_a_heartbeat() {
    let applied = crate::time::unix_now() - 10; // the last watched change this rule applied
    let c = SourceClock {
        fed_ts: applied,
        gap_ts: applied,
        head_ts: 0,
        empty_ts: 0,
        at_head: false, // no heartbeat: the dump was never empty for a whole period
        reading: true,
        pending_read: false,
        offset: 0,
    };
    let period = Duration::from_secs(5); // the default `LAZYWF_HEARTBEAT_MS`
                                         // A row of another table, logged three seconds ago, has reached us.
    let keeping_up = read_proves_head(c.now() - 3, c.now(), period);
    assert!(keeping_up, "the reader is keeping up with a writing source");
    assert_eq!(
        c.lag_with(applied, true, keeping_up, 0),
        0,
        "a caught-up rule on a source that keeps writing reads 0 with no heartbeat"
    );
    // A period later with nothing new read: the proof has expired, and the reading is the age of
    // what the rule last applied again. An unproven head never buys a zero.
    assert!(!read_proves_head(applied, c.now(), period));
    assert!(
        c.lag_with(applied, true, false, 0) >= 9,
        "the expired proof must age, not read 0"
    );
}

/// What the second proof cannot do is fake a head. A reader stalled behind a backlog hands old
/// stamps — the source is ahead of a reader that is not keeping up, which is exactly the number
/// this field exists to show — and a transaction logged at its statement start (a long `BEGIN` …
/// `COMMIT`) reads old for the same reason.
#[test]
fn a_stale_read_denies_the_head() {
    let now = crate::time::unix_now();
    let period = Duration::from_secs(5);
    assert!(
        read_proves_head(now - 5, now, period),
        "one period is still keeping up"
    );
    assert!(
        !read_proves_head(now - 6, now, period),
        "beyond it, the reader trails"
    );
    assert!(
        !read_proves_head(0, now, period),
        "nothing read at all proves nothing"
    );
    // A stamp ahead of the clock we measured (an offset not re-asked since the source's clock
    // moved) cannot be older than the window; the age branch saturates to 0 for such a stamp too,
    // so this is the same skew tolerance the rest of the figure already carries.
    assert!(read_proves_head(now + 60, now, period));
    // The window is the configured period: a degenerate 0 (heartbeats off) still accepts a change
    // logged this second and nothing older.
    assert!(read_proves_head(now, now, Duration::from_secs(0)));
    assert!(!read_proves_head(now - 1, now, Duration::from_secs(0)));
}

/// The heartbeat proof stands on its own: with no row of any table read this connection
/// (`last_event_ts` 0, so the second proof is out of the question), a heartbeat that proved the
/// head still reads 0 — which is what an idle source must give, however long it stays idle.
#[test]
fn the_heartbeat_proof_stands_without_any_row() {
    let c = SourceClock {
        fed_ts: 0,
        gap_ts: 0,
        head_ts: 1_000,
        empty_ts: 0,
        at_head: true,
        reading: true,
        pending_read: false,
        offset: 0,
    };
    assert!(
        !read_proves_head(0, c.now(), Duration::from_secs(5)),
        "with nothing read, the second proof cannot fire"
    );
    assert_eq!(
        c.lag_with(0, true, c.at_head, 0),
        0,
        "the heartbeat proves the head alone"
    );
    assert!(
        c.lag_with(0, true, false, 0) > 0,
        "without either proof the rule ages from the heartbeat instant"
    );
}

/// Neither proof and nothing read at all: `at_head` false, no heartbeat, no row of any table
/// (`last_event_ts` 0). The head is not proven and the rule ages from the instant the connection
/// was seeded with — never 0, never from the epoch.
#[test]
fn nothing_read_and_no_heartbeat_ages() {
    let seeded = crate::time::unix_now() - 30;
    let c = SourceClock {
        head_ts: seeded,
        empty_ts: 0,
        at_head: false,
        reading: true,
        ..Default::default()
    };
    assert!(
        !read_proves_head(0, c.now(), Duration::from_secs(5)),
        "a source nobody has read from proves nothing"
    );
    let lag = c.lag_with(0, false, c.at_head, 0);
    assert!(
        (28..=33).contains(&lag),
        "a rule that has read nothing ages from the seed, not the epoch: {lag}"
    );
}

// ---- the figures while one source transaction is open (OBS-1) ----
//
// The state OBS-1 is about: the reader sits inside ONE source transaction, which since #328 can last
// minutes — a fat row or a compressed group over a slow link. Until OBS-1 the stream loop answered
// nothing during it: no instance lock question, no status tick. Every figure therefore stood at the
// value of the round that had OPENED the transaction, which is the last moment the reader was at its
// head — so an hour of fat events read over a slow link published `lag_ms = 0`, and a source that
// answered every lock question in the world read, on `/livez`, like a dead one.
//
// Four stamps on the source's clock decide the two figures, and the tests name all four every time:
// `fed_ts` and `gap_ts`, the newest and the oldest WATCHED row read (the rules' feed);
// `last_event_ts`, the newest event of ANY table the reader has read — and since OBS-1 the events
// that OPEN a transaction carry it too, so the group still arriving says when it was written;
// `empty_ts`, the last heartbeat, the last moment the SERVER said this dump was empty; and
// `head_ts`, the connect's own instant, which every connect seeds and which NO figure reads (its
// users on `origin/main` are untouched — leaving it seeded is what makes these tests tell the two
// stamps apart instead of passing on both).
//
// `the_stream_lag_rule` and `the_per_rule_figure_is_bounded_by_the_reader` run the two doc rules
// example by example; the tests between them are the states the review named (a)–(f). Each one's doc
// says on which head it is red, and `tmp/red-run.py` is the script that recorded those runs.

/// The reader inside ONE source transaction whose rows are still arriving: the round is open
/// (`reading`), the transaction stands unread in the reader (`pending_read`, which the publish copies
/// from `in_txn`), the event that OPENED it was logged `event_age` s ago, the last heartbeat said the
/// dump was empty `empty_age` s ago, and the connect that started this round happened `connect_age`
/// s ago — which is `head_ts`, the stamp none of the figures here may read.
fn one_transaction_in_hand(
    now: u64,
    event_age: u64,
    empty_age: u64,
    connect_age: u64,
) -> SourceClock {
    SourceClock {
        fed_ts: now - event_age,
        gap_ts: now - event_age,
        head_ts: now - connect_age,
        empty_ts: now - empty_age,
        at_head: false,
        reading: true,
        pending_read: true,
        offset: 0,
    }
}

/// The doc rule of [`stream_lag_source_ms`], one assertion per numbered clause on that clause's own
/// example. The spec rather than a finding: what it buys is the other tests being read against a
/// written rule instead of against this file.
#[test]
fn the_stream_lag_rule() {
    let now = crate::time::unix_now();
    let five_h = 5 * 3600;
    // 1. Caught up reads 0: an idle source — its last row five hours ago — that is heartbeating now.
    let idle = SourceClock {
        fed_ts: now - five_h,
        gap_ts: now - five_h,
        head_ts: now - 2,
        empty_ts: now - 2,
        at_head: true,
        reading: true,
        pending_read: false,
        offset: 0,
    };
    assert_eq!(
        stream_lag_source_ms(true, (now - five_h) as u32, &idle),
        0,
        "clause 1: caught up is 0 whatever the age of the last row read"
    );
    // 2. Nothing proven reads 0: the boot before its first heartbeat, with nothing read.
    assert_eq!(
        stream_lag_source_ms(false, 0, &SourceClock::default()),
        0,
        "clause 2: neither stamp named is no proof at all, and never the age of the epoch"
    );
    // 3. Otherwise the source's clock minus the NEWER of the two proofs: the doc's own example — a
    //    fat transaction logged four hours ago whose rows are still arriving, its dump last said it
    //    was empty four hours and thirty seconds ago, and the connection carrying it is three seconds
    //    old. Four hours, which is neither the age of the transfer nor the instant of the connect.
    let fat = one_transaction_in_hand(now, 4 * 3600, 4 * 3600 + 30, 3);
    let lag = stream_lag_source_ms(false, (now - 4 * 3600) as u32, &fat);
    assert!(
        (4 * 3600 - 2..=4 * 3600 + 2).contains(&(lag / 1000)),
        "clause 3: a transaction logged four hours ago in hand read {lag} ms instead of four hours.          A figure that leaned on `head_ts` — the connect instant — reads ~0 here, which is the false          calm OBS-1 was reported as",
    );
}

/// (a) A source idle for five hours writes ONE large transaction, logged two hours ago, and the
/// reader is still inside it on a connection made two seconds ago. The figure is the transaction's
/// own age: two hours — not the five of the idle spell, not the two seconds of the connection.
///
/// Red on `58ec0ce` (this change's first cut, which the review sent back): its transaction arm was
/// bounded by `head_ts`, which is the CONNECT instant, so the same run published ~0 inside the
/// transaction and two hours outside it. `origin/main` reads two hours here only by the accident of
/// setting the host's clock against a header ts of the source's with no skew.
#[test]
fn one_large_transaction_in_hand_reads_its_own_age() {
    let now = crate::time::unix_now();
    let five_h = 5 * 3600;
    let mut c = one_transaction_in_hand(now, 2 * 3600, 2 * 3600 + 30, 2);
    // The last WATCHED row the rules ever saw was before the idle spell: the transaction in the
    // reader's hands has not been handed to any of them (rules are marked at the commit).
    c.fed_ts = now - five_h;
    c.gap_ts = now - five_h;
    let lag = stream_lag_source_ms(false, (now - 2 * 3600) as u32, &c);
    assert!(
        (2 * 3600 - 2..=2 * 3600 + 2).contains(&(lag / 1000)),
        "one fat transaction in hand on a source idle for five hours read {lag} ms: the age of the \
         transaction itself (~7200 s) is what the reader has in hand",
    );
    // ONE formula means the reader's state moves nothing: the same engine with the transaction
    // committed (`pending_read` off) reads the same number. `58ec0ce` had two formulas, and these
    // two calls were its two hours of disagreement.
    let after_commit = SourceClock {
        pending_read: false,
        ..c
    };
    assert_eq!(
        stream_lag_source_ms(false, (now - 2 * 3600) as u32, &after_commit),
        lag,
        "the figure moved because of what the reader was doing rather than because of the source"
    );
}

/// (b) An hour of backlog, a connection made two seconds ago, and one transaction of that backlog in
/// the reader's hands: the figure keeps reading an hour. The connect's instant is no proof about the
/// source, and no heartbeat has been heard since the dump went non-empty.
///
/// Red on `58ec0ce`, where `max(last_event_ts, head_ts)` was that connect instant: the same run
/// published ~0 inside a transaction and an hour outside it. The `origin/main` number for these
/// fields is an hour, which is exactly why the test this replaces set `head_ts` old by hand and never
/// saw the bug.
#[test]
fn an_hour_of_backlog_on_a_two_second_old_connection_keeps_reading_an_hour() {
    let now = crate::time::unix_now();
    let c = one_transaction_in_hand(now, 3600, 3600 + 20, 2);
    assert!(
        c.head_ts > now - 5,
        "the premise this test exists for: the connect seeded `head_ts` with its own instant"
    );
    let lag = stream_lag_source_ms(false, (now - 3600) as u32, &c);
    assert!(
        (3598..=3602).contains(&(lag / 1000)),
        "an hour of backlog, read on a connection made 2 s ago, gave {lag} ms: a figure that leans \
         on the connect instant hides the backlog the moment the stream reconnects",
    );
}

/// (c), and the round end. An idle source — five hours since its last row, heartbeats up to two
/// seconds ago — and then the dump dies. [`end_stream_round`] takes the caught-up claim down with the
/// round, and the figure ages from the last heartbeat: about two seconds, and growing with the
/// outage.
///
/// Red on `origin/main`, which is where OBS-1 was found: `caught_up` was set by the heartbeats and by
/// the quiet arm and cleared by NOTHING, so an instance between two rounds published
/// `lag_ms = 0` and `lazywf_binlog_lag_seconds = 0` for the whole outage while
/// `lazywf_source_silence_seconds` climbed and `/livez` went red.
#[test]
fn between_rounds_the_caught_up_claim_goes_and_the_figure_ages_from_the_heartbeat() {
    let now = crate::time::unix_now();
    let five_h = 5 * 3600;
    let mut clock = SourceClock {
        fed_ts: now - five_h,
        gap_ts: now - five_h,
        head_ts: now - 2,
        empty_ts: now - 2,
        at_head: true,
        reading: true,
        pending_read: false,
        offset: 0,
    };
    // The idle round, still answering: the caught-up claim is true while the dump is talking.
    let mut caught_up = true;
    let mut in_txn = true;
    let mut table_ids = HashMap::from([(7, Route::Ignore)]);
    let mut txn_marks = HashMap::from([("orders_sync".to_string(), Marks::default())]);
    let mut xa_current = Some((
        "orders_sync".to_string(),
        XaTxn {
            start: pos("mysql-bin.000001", 4),
            marks: HashMap::new(),
            prepared_at: Instant::now(),
            gtid: None,
        },
    ));
    let mut txn_gtid = Some("aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa:1".to_string());
    let mut in_xa_txn = true;
    let mut txn_foreign = true;
    assert_eq!(
        stream_lag_source_ms(caught_up, (now - five_h) as u32, &clock),
        0,
        "the round still holds the head: 0, which is what an idle source owes"
    );
    end_stream_round(
        &mut clock,
        &mut caught_up,
        &mut in_txn,
        &mut table_ids,
        &mut txn_marks,
        &mut xa_current,
        &mut txn_gtid,
        &mut in_xa_txn,
        &mut txn_foreign,
    );
    assert!(!caught_up, "the caught-up claim survived the round");
    assert!(!clock.reading && !clock.at_head);
    assert!(
        !in_txn && table_ids.is_empty() && txn_marks.is_empty() && xa_current.is_none(),
        "what belongs to one transaction has to go with the round that read it"
    );
    assert!(
        txn_gtid.is_none() && !in_xa_txn && !txn_foreign,
        "the pending GTID, the XA flag and the foreign flag go with the round (lazyview #928)"
    );
    assert_eq!(
        clock.empty_ts, now - 2,
        "`empty_ts` is the server's own answer, not this connection's: it rides the reconnect, and \
         it is the only reason clearing `caught_up` is honest rather than a five-hour page"
    );
    let lag = stream_lag_source_ms(caught_up, (now - five_h) as u32, &clock);
    assert!(
        (1..=4).contains(&(lag / 1000)),
        "an idle source that was then cut reads {lag} ms: the age of the LAST HEARTBEAT (~2 s), \
         not the 0 `origin/main` read for the whole outage and not the five hours of the last row",
    );
    // "And it grows with the outage", with nothing but the stamp moved: thirty seconds more without
    // a heartbeat is thirty seconds more of lag. No wall clock is slept and no task is raced.
    clock.empty_ts = now - 32;
    let later = stream_lag_source_ms(caught_up, (now - five_h) as u32, &clock);
    assert!(
        (31..=34).contains(&(later / 1000)),
        "the figure did not grow with the silence: {lag} ms then {later} ms"
    );
    // And the case the clear must not turn into a false alarm: a first round that has read nothing
    // and heard nothing is 0, never the epoch (`caught_up` starts false at the engine's own
    // construction, so this is the state a boot is really in).
    assert_eq!(stream_lag_source_ms(false, 0, &SourceClock::default()), 0);
}

/// (d) An outage that opens in the middle of a backlog: the reader had got fifteen minutes into an
/// hour of changes when the round ended. The figure is the BACKLOG'S age — fifteen minutes — neither
/// the 33 minutes of the last heartbeat (which died before the backlog began) nor the instant of the
/// reconnect that follows.
///
/// Red on `58ec0ce` for that last reason: its bound took the fresh `head_ts` and published ~0 while
/// the source stood an hour ahead and nobody was reading it at all.
#[test]
fn an_outage_that_opened_mid_backlog_reads_the_backlogs_age() {
    let now = crate::time::unix_now();
    let mut c = one_transaction_in_hand(now, 900, 2000, 1);
    c.reading = false; // between rounds: this is the outage
    let lag = stream_lag_source_ms(false, (now - 900) as u32, &c);
    assert!(
        (898..=902).contains(&(lag / 1000)),
        "a reader cut 15 minutes into a backlog reads {lag} ms: the age of the newest event read, \
         not the 2000 s of a heartbeat older than the backlog and not the connect instant",
    );
    // And it ages on while the outage lasts.
    let later = stream_lag_source_ms(false, (now - 900) as u32, &c);
    assert!(
        later >= lag,
        "a figure that shrinks while nothing is read is not a lag"
    );
}

/// (e) An hour of host/source skew, in both directions. The source wrote a transaction ten minutes
/// ago (on ITS clock) and the reader has it in hand; the host's clock is an hour off the source's,
/// held as the signed `offset` the engine measures at connect and on each [`CLOCK_REFRESH`] tick.
/// The figure is ten minutes either way.
///
/// Red on `origin/main`, whose outside-transaction arm set the HOST's clock against a stamp of the
/// SOURCE's: the same engine read 70 minutes when the host ran ahead (a page for a backlog that is
/// ten minutes old) and a saturating 0 when the source ran ahead (the false calm of OBS-1's report).
/// Inside a transaction main read 0 for both — one gauge, two answers an hour apart.
#[test]
fn an_hour_of_host_skew_moves_neither_figure() {
    let host_now = crate::time::unix_now();
    let skew = 3600i64;
    for (name, offset) in [("host ahead", -skew), ("source ahead", skew)] {
        let src_now = (host_now as i64 + offset) as u64;
        let c = SourceClock {
            fed_ts: src_now - 600,
            gap_ts: src_now - 600,
            head_ts: src_now - 600,
            empty_ts: src_now - 600,
            at_head: false,
            reading: true,
            pending_read: true,
            offset,
        };
        let lag = stream_lag_source_ms(false, (src_now - 600) as u32, &c);
        assert!(
            (598..=602).contains(&(lag / 1000)),
            "{name}: a ten-minute backlog read {lag} ms. The figure is the source's clock minus the              source's own stamps, so the host's hour of skew must not walk in either way",
        );
        // What `origin/main`'s outside-transaction arm published for this same engine, kept here so
        // the reason for the test stays checkable rather than rhetorical.
        let main_reads = host_now.saturating_sub(src_now - 600);
        assert!(
            main_reads == 0 || (4198..=4202).contains(&main_reads),
            "{name}: the host-minus-source mix this replaces reads {main_reads} s, which is neither              the false page nor the false calm this test is about"
        );
        // One formula: committing the transaction moves nothing.
        assert_eq!(
            stream_lag_source_ms(
                false,
                (src_now - 600) as u32,
                &SourceClock {
                    pending_read: false,
                    ..c
                }
            ),
            lag,
            "{name}: the reader's state moved the figure"
        );
    }
}

/// (f) The per-rule doc rule ([`SourceClock::lag_with`]), one assertion per numbered clause on that
/// clause's own example.
///
/// Clause 2 is the finding: red on `origin/main`, which had no reader bound for a settled rule at
/// all (`now − applied`), so a rule that had applied everything five hours ago stood five hours
/// behind while the only thing between it and the source was a transaction the reader picked up two
/// hours ago on a connection two seconds old. It is red on `58ec0ce` too (this change's first cut),
/// which had a bound and took the CONNECT instant for it: the same run read ~0, the false calm the
/// report is about. Clauses 3 and 4 are the guards that keep the bound a bound and not a floor — a
/// rule that owes something on its own account keeps its own age — so they are red on an
/// implementation that bounds every rule, not on main.
#[test]
fn the_per_rule_figure_is_bounded_by_the_reader() {
    let now = crate::time::unix_now();
    let five_h = 5 * 3600;
    // 1. Settled and at the head: 0. The source idle for five hours, this rule caught up with
    //    everything it was handed, the reader reading on a heartbeat from two seconds ago.
    let idle = SourceClock {
        fed_ts: now - five_h,
        gap_ts: now - five_h,
        head_ts: now - 2,
        empty_ts: now - 2,
        at_head: true,
        reading: true,
        pending_read: false,
        offset: 0,
    };
    assert_eq!(
        idle.lag_with(now - five_h, true, true, now - five_h),
        0,
        "clause 1: a settled rule at the proven head is 0, whatever the age of its stamp"
    );
    // 2. Settled, and the reader cannot prove the head: the reader's own age. The same idle source,
    //    and the reader sits inside a transaction the source logged two hours ago — on a connection
    //    two seconds old, which is what makes this case tell `empty_ts` from `head_ts`.
    let fat = one_transaction_in_hand(now, 2 * 3600, 2 * 3600 + 30, 2);
    let lag = fat.lag_with(now - five_h, true, false, now - 2 * 3600);
    assert!(
        (2 * 3600 - 2..=2 * 3600 + 2).contains(&lag),
        "clause 2: a settled rule while the reader is inside a transaction logged two hours ago read          {lag} s: the transaction's own age is what stands between the rule and the source, not the          five hours of a stamp taken before the reader picked it up, and not the two seconds of the          connection that is carrying it",
    );
    // 3. Not settled: the rule's own age, whatever the reader is doing — the same clock as clause 2
    //    with this rule's keys still buffered.
    let lag = fat.lag_with(now - five_h, false, false, now - 2 * 3600);
    assert!(
        (five_h - 2..=five_h + 2).contains(&lag),
        "clause 3: an unsettled rule was quieted to {lag} s instead of keeping the age of its own          account; the bound is for the rule that owes nothing"
    );
    //    ... and with the reader at its head: still its own age. A fresh heartbeat is not this rule's
    //    alibi while it holds a key (`rule_lag_ms` takes the max of the two figures anyway).
    let lag = idle.lag_with(now - five_h, false, true, now - 2);
    assert!(
        (five_h - 2..=five_h + 2).contains(&lag),
        "clause 3: a rule that still holds a key read {lag} s on an idle stream"
    );
    // 4. Anything else: the age of what it has applied. A settled rule an hour behind a source that
    //    is writing (the head is NOT proven — no heartbeat, and nothing fresh to prove the reader is
    //    keeping up), with no transaction standing in the reader's hands.
    let behind = SourceClock {
        fed_ts: now - 3600,
        gap_ts: now - 3600,
        head_ts: now - 3600,
        empty_ts: now - 3600,
        at_head: false,
        reading: true,
        pending_read: false,
        offset: 0,
    };
    let lag = behind.lag_with(now - 3600, true, false, now - 3600);
    assert!(
        (3598..=3602).contains(&lag),
        "clause 4: a settled rule an hour behind a source whose head is unproven read {lag} s",
    );
    //    The other shape of the same clause: the round has ENDED (the dump died mid-backlog) with an
    //    hour of rows read and never handed over. The rule applied everything through five hours ago,
    //    so its own stamp says five hours while the reader proves the source reached one hour ago:
    //    one hour. Red on `origin/main`, which had no bound here and published the five hours of a
    //    stamp the rules were not responsible for. (A rule cannot have applied anything NEWER than
    //    the newest event the reader read — the rows come in order and marks are stamped at the
    //    commit — so this bound only ever cuts a rule's age, never raises it.)
    let cut_mid_backlog = SourceClock {
        fed_ts: now - 3600,
        gap_ts: now - 3600,
        head_ts: now - 1,
        empty_ts: now - 3620,
        at_head: false,
        reading: false,
        pending_read: false,
        offset: 0,
    };
    let lag = cut_mid_backlog.lag_with(now - five_h, true, false, now - 3600);
    assert!(
        (3598..=3602).contains(&lag),
        "a settled rule between two rounds, with an hour of rows read and never handed over, read \
         {lag} s: the reader proves how far the source got, and that is the rule's distance",
    );
}

// ---- the settle gate ----

fn plain_rule() -> Arc<Rule> {
    let def = RuleDef::placeholder(&RawRule {
        name: "orders_sync".into(),
        enabled: true,
        ..Default::default()
    });
    Arc::new(Rule {
        def,
        fingerprint: String::new(),
        templates: template::Templates::default(),
        selects: Vec::new(),
        triggers: Vec::new(),
        target: None,
        error: None,
        trigger_error: None,
    })
}

fn rule() -> RuleState {
    RuleState {
        rule: plain_rule(),
        incarnation: 1,
        buffer: Buffer::default(),
        pending_cached: 0,
        lane: None,
        prep: false,
        skip_until: None,
        frozen_at: None,
        reset: None,
        reset_state: String::new(),
        last_error: None,
        backoff: Backoff::default(),
        reset_again: false,
        counters: Counters::default(),
        applied_ts: 0,
        strikes: HashMap::new(),
        written: None,
        dirty: false,
        mrule: None,
        mpair: None,
    }
}

/// The gate is every state that can still bring an older key out and deliver it later: the
/// rule's own backlog (buffer, lane), its own work in flight, its error and backoff holds, its
/// pending reset run, its freeze — and the shared target's backoff, which the caller reads from
/// `target_backoff` (the `schedule` pieces).
#[test]
fn rule_settled_table() {
    let now = Instant::now();
    let mut st = rule();
    assert!(rule_settled(&st, false, now), "a clear rule has settled");
    assert!(
        !rule_settled(&st, true, now),
        "the target is still taking rows"
    );

    let (s, key) = st.buffer.locate("42");
    st.buffer.mark(
        s,
        key,
        &Position {
            file: "mysql-bin.000002".into(),
            pos: 4,
        },
    );
    assert!(
        !rule_settled(&st, false, now),
        "a key still in the buffer is not applied"
    );
    st.buffer = Buffer::default();

    st.lane = Some(Lane::Reset);
    assert!(!rule_settled(&st, false, now), "a lane is work of its own");
    st.lane = None;

    st.prep = true;
    assert!(
        !rule_settled(&st, false, now),
        "a prep job reads the source now"
    );
    st.prep = false;

    st.reset = Some(ResetRun {
        id: 1,
        reason: "w".into(),
        fingerprint: String::new(),
        step: 0,
        phase: Phase::Start,
        touched: None,
        backoff: Backoff::default(),
    });
    assert!(
        !rule_settled(&st, false, now),
        "a pending reset replays from the snapshot"
    );
    st.reset = None;

    st.frozen_at = Some(pos("mysql-bin.000002", 4));
    assert!(
        !rule_settled(&st, false, now),
        "a frozen rule settles nothing"
    );
    st.frozen_at = None;

    st.backoff.until = Some(now + Duration::from_secs(60));
    assert!(
        !rule_settled(&st, false, now),
        "the retry timer holds the keys"
    );
    assert!(
        rule_settled(&st, false, now + Duration::from_secs(61)),
        "once the timer passes, the rule has settled"
    );
    st.backoff = Backoff::default();

    Arc::get_mut(&mut st.rule).expect("sole owner").error = Some("sink 500".into());
    assert!(
        !rule_settled(&st, false, now),
        "a rule error holds its keys back"
    );
    Arc::get_mut(&mut st.rule).unwrap().error = None;
    Arc::get_mut(&mut st.rule).unwrap().trigger_error = Some("broken trigger".into());
    assert!(
        !rule_settled(&st, false, now),
        "a trigger error stops the marks themselves"
    );
}

// ---- the hot-path budget ----

/// The gate the flush and dispatch tests hold, on the clock's half of the hot path: per routed
/// rows event the feed is integer stores only, and the publish-time reading is too. 1000 rows
/// and 1000 polls, zero allocations.
#[test]
fn source_clock_costs_no_allocation() {
    let mut c = SourceClock::default();
    let ((), n) = alloc_measure::count(|| {
        for i in 0..1000u64 {
            c.note_fed(std::hint::black_box(1_700_000_000 + i));
        }
    });
    assert_eq!(n, 0, "feeding the clock allocated {n} times for 1000 rows");
    let ((), n) = alloc_measure::count(|| {
        for i in 0..1000u64 {
            std::hint::black_box(c.lag_with(std::hint::black_box(i), true, c.at_head, 0));
        }
    });
    assert_eq!(
        n, 0,
        "reading the clock lag allocated {n} times for 1000 polls"
    );
    // The second head proof and the publish path that combines them: the same integer arithmetic,
    // the same zero allocations.
    let ((), n) = alloc_measure::count(|| {
        for i in 0..1000u64 {
            let head = c.at_head
                || read_proves_head(
                    std::hint::black_box(1_700_000_000 + i),
                    c.now(),
                    Duration::from_secs(5),
                );
            std::hint::black_box(c.lag_with(std::hint::black_box(i), true, head, 0));
        }
    });
    assert_eq!(
        n, 0,
        "proving the head by the read and publishing the lag allocated {n} times for 1000 polls"
    );
}
