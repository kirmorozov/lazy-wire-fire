//! The liveness rule for a statement that is *already running* (lazyview #546, adapted): a query
//! the configuration defines has been handed to the server, and the server stops answering it — no
//! error, no result, nothing. mysql_async puts no read timeout on an `exec`, so without asking the
//! peer the flush's task simply waits, holding its keys, while `/livez` stays green: the target was
//! never asked (so nothing timed out), no key was refused (so no strike and no
//! `lazywf::undelivered` WARN), and the rule's position cannot move.
//!
//! [`crate::action::query_io`] asks instead: after [`crate::action::QUERY_LIVENESS_PERIOD`] with no
//! answer it opens a **fresh session of the same account** (not a ping on the sick connection,
//! which cannot answer a question about itself, and not a pool checkout, which is the wait
//! [`crate::engine::query_stall_tests`] exists for) and has one trivial statement answered. An answer
//! — an error is an answer — leaves the statement running, which is what makes a legitimately slow
//! query legal; silence for the whole bound ends the flush as a retry, the same outcome every other
//! transient failure has.
//!
//! The end-to-end half of the proof is the chaos seed
//! `q2_query_role_stall_of_a_running_statement_ends_the_flush` (tests/chaos.rs), where the fault is
//! a real proxy holding a real server's answer back.

use super::query_stall_tests::EPISODE;
use super::*;
use crate::action::{
    note_query_answered, query_io, query_io_probes, query_io_stall_warned, reset_query_io_probes,
    QueryIoStalled, QUERY_LIVENESS_PERIOD, QUERY_PROBE_BOUND,
};
use mysql_async::Opts;

/// What a test calls "the statement has been open a while": milliseconds, not the product's 10 s
/// ([`crate::action::QUERY_LIVENESS_PERIOD`]), which is what `query_io`'s parameters are for.
const PERIOD: Duration = Duration::from_millis(60);
/// How long the asking may take in a test ([`crate::action::QUERY_PROBE_BOUND`] is the product's).
const BOUND: Duration = Duration::from_millis(80);
/// The scheduler's share, generous on a host that runs other people's databases next to us.
const SLACK: Duration = Duration::from_secs(2);

/// A peer that accepts the connection and answers nothing, as the options a probe would dial: the
/// silent-peer half of the fault. The listener must outlive the probe, so it comes back.
async fn deaf_opts() -> (Opts, tokio::net::TcpListener) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("a port to hold the fault on");
    let addr = listener.local_addr().expect("its address");
    (
        Opts::from_url(&format!("mysql://u:p@{addr}/lwf")).expect("a url for the deaf peer"),
        listener,
    )
}

/// A port nothing listens on, as a DSN: a connect to it is refused at once, which is the peer
/// *answering* (with an error), and it answers immediately — so a test that is wrong about a probe
/// fails fast instead of hanging, and "the peer is alive" needs no MySQL handshake to be built.
async fn refused_dsn() -> String {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("a port to measure and then free");
    let addr = listener.local_addr().expect("its address");
    drop(listener);
    format!("mysql://u:p@{addr}/lwf")
}

async fn refused_opts() -> Opts {
    Opts::from_url(&refused_dsn().await).expect("a url for the refused peer")
}

/// A pool on that same refused port: a test that is wrong about which wait it is in fails with a
/// connection error, not with a hang.
async fn refused_pool() -> Pool {
    Pool::new(refused_dsn().await.as_str())
}

/// An environment whose statements are watched by the rule, on a role the caller decides. The pools
/// go to a refused port: a test that is wrong about a probe failing fast is a failed test, not a
/// hung one.
async fn watched_env(probe: Opts) -> Env {
    let pool = refused_pool().await;
    Env::new(
        pool.clone(),
        pool,
        lazyview::source::Flavor::MySql,
        Duration::ZERO,
        1,
    )
    .with_query_probe_opts(probe)
    .with_query_liveness(PERIOD, BOUND)
}

/// A statement that answers `7` only after `hold`: slow enough to be asked about, healthy enough
/// to deserve the asking.
async fn slow<T: Send>(value: T, hold: Duration) -> Result<T> {
    tokio::time::sleep(hold).await;
    Ok(value)
}

/// A statement that never answers: what the flush is parked on while the peer is silent.
async fn runaway() -> Result<u8> {
    std::future::pending::<Result<u8>>().await
}

/// The rule's own promise, the one every other liveness design gets wrong: asking the peer is a
/// cost, so a statement that answers inside the period must not cause one connection more than the
/// statement itself. Proven by counting probes, not by timing: the count is what says no probe task
/// was ever spawned.
#[tokio::test]
async fn a_statement_that_answers_within_the_period_never_asks_the_peer() {
    let _guard = EPISODE.lock().await;
    reset_query_io_probes();
    let env = watched_env(refused_opts().await).await;
    let at = Instant::now();
    let got = query_io(&env, "a document `select`", slow(7u8, PERIOD / 3))
        .await
        .expect("the statement answered, which is all it was asked to do");
    assert_eq!(got, 7);
    assert!(
        at.elapsed() < PERIOD,
        "a statement that answered in {:?} was not allowed to wait for a period of {PERIOD:?}",
        at.elapsed()
    );
    assert_eq!(
        query_io_probes(),
        0,
        "the peer was never asked about a statement that answered within the period"
    );
}

/// The peer answered, so the statement stays running — even though it has been open for ten
/// periods. This is the arm that makes a `keys_sql` over a million rows legal: a live server that
/// is still working is not a stall, and nothing here may turn "slow" into "failed".
#[tokio::test]
async fn a_statement_the_peer_answers_for_is_left_running() {
    let _guard = EPISODE.lock().await;
    reset_query_io_probes();
    note_query_answered();
    let env = watched_env(refused_opts().await).await;
    let got = query_io(&env, "a trigger's `keys_sql`", slow(7u8, PERIOD * 8))
        .await
        .expect("a statement whose peer answers is left to finish");
    assert_eq!(got, 7, "the statement was never cancelled");
    assert!(
        query_io_probes() >= 2,
        "the peer was asked {} times across {} periods of one statement: it must be asked \
         repeatedly while a statement runs, or a peer that dies after the first answer is missed",
        query_io_probes(),
        8
    );
    assert!(
        !query_io_stall_warned(),
        "a peer that answered is not an outage, and must not be written up as one"
    );
}

/// The other arm: the statement is open, and a fresh session of the same account gets nothing
/// either. The flush ends now, within the period plus the bound, with the named error — not with
/// the driver's, and not never. The statement future is dropped on that verdict, so the abandoned
/// session cannot hold the flush: the chaos seed's post-heal drain is what proves the dropped
/// connection costs the pool nothing.
#[tokio::test]
async fn a_statement_the_peer_is_silent_for_ends_the_flush_transiently() {
    let _guard = EPISODE.lock().await;
    note_query_answered();
    let (probe, _peer) = deaf_opts().await;
    let env = watched_env(probe).await;
    let at = Instant::now();
    let e = query_io(&env, "a document `select`", runaway())
        .await
        .expect_err("a peer that answers nothing about a running statement is a stall");
    let took = at.elapsed();
    assert!(
        took >= PERIOD,
        "the verdict came at {took:?}, before the statement had even been open for a period of \
         {PERIOD:?}: nothing was asked"
    );
    assert!(
        took < PERIOD + BOUND + SLACK,
        "the flush waited {took:?} for a peer that answered nothing to a statement it had open \
         for {PERIOD:?}: the bound bought nothing"
    );
    let stalled = e
        .downcast_ref::<QueryIoStalled>()
        .expect("the statement went silent; it is not a checkout that failed");
    assert_eq!(
        stalled.0, "a document `select`",
        "the record names the statement"
    );
    assert_eq!(stalled.1, PERIOD);
    assert_eq!(stalled.2, BOUND);
    assert!(
        query_io_stall_warned(),
        "and the episode is open for the log, so an operator sees the outage once"
    );
}

/// One episode, one line: a held query role makes every flush of every rule report the same
/// outage at the retry cadence, and the flush's own `flush failed:` line already carries that
/// number. An answered statement closes the episode, so the next outage is said again.
#[tokio::test]
async fn one_silent_statement_episode_is_said_once_and_an_answered_statement_ends_it() {
    let _guard = EPISODE.lock().await;
    let (probe, _peer) = deaf_opts().await;
    let env = watched_env(probe).await;
    note_query_answered();
    assert!(!query_io_stall_warned());
    let _ = query_io(&env, "a document `select`", runaway()).await;
    assert!(query_io_stall_warned(), "the first silent verdict says so");
    let _ = query_io(&env, "a document `select`", runaway()).await;
    assert!(
        query_io_stall_warned(),
        "and the next one is still the same episode: nothing cleared it"
    );
    let _ = query_io(&env, "a document `select`", slow(1u8, Duration::ZERO)).await;
    note_query_answered();
    assert!(
        !query_io_stall_warned(),
        "an answered statement closes the episode, so an outage after a recovery is reported again"
    );
}

/// Without the probe options the rule is inert, and the statement is waited on alone: the
/// documented behaviour of an [`Env`] built by [`Env::new`] without
/// [`Env::with_query_probe_opts`]. Asserted rather than assumed because the alternative — a rule
/// that silently never fires because nobody handed the options over — is exactly the failure this
/// file would not notice.
#[tokio::test]
async fn an_env_without_probe_options_asks_nobody_and_keeps_waiting_for_the_statement() {
    let _guard = EPISODE.lock().await;
    reset_query_io_probes();
    let pool = refused_pool().await;
    let env = Env::new(
        pool.clone(),
        pool,
        lazyview::source::Flavor::MySql,
        Duration::ZERO,
        1,
    )
    .with_query_liveness(PERIOD, BOUND);
    let late = tokio::time::timeout(
        PERIOD + BOUND + SLACK,
        query_io(&env, "a document `select`", runaway()),
    )
    .await;
    assert!(
        late.is_err(),
        "an Env with no probe options must not rule anything stalled: it waits for the statement"
    );
    assert_eq!(
        query_io_probes(),
        0,
        "and it has nothing to ask the peer with, so it asks nothing"
    );
}

// The two tests below need a server: they put a real statement under the rule, which no in-process
// listener can do (the statement's peer has to speak MySQL well enough to accept the work and then
// go quiet about it). `make test` skips them; `make test-e2e-all` and the chaos matrix run them.

/// A statement the server is still chewing on, and a probe that cannot reach the peer at all: the
/// rule's verdict at the flush's own key query, and the outcome it buys — `resolve_keys` fails the
/// way a transient failure fails, in about a period plus a bound, not in the statement's own time.
#[tokio::test]
async fn resolve_keys_ends_transient_when_the_statement_goes_silent() {
    let Some(dsn) = crate::test_dsn::dsn_or_skip("the silent-statement key query test") else {
        return;
    };
    let _guard = EPISODE.lock().await;
    note_query_answered();
    let (probe, _peer) = deaf_opts().await;
    let env = Env::new(
        Pool::new(dsn.as_str()),
        Pool::new(dsn.as_str()),
        lazyview::source::Flavor::MySql,
        Duration::ZERO,
        1,
    )
    .with_query_probe_opts(probe)
    .with_query_liveness(PERIOD, BOUND);
    let q = KeyQuery {
        trigger: 1,
        additional_triggers: Vec::new(),
        // Three seconds of server work, which is the statement being alive; the probe is what is
        // silent. The verdict is due at a period plus a bound (~140 ms), so the statement is
        // abandoned with most of its sleep still to go — which is the point.
        sql: Arc::from("SELECT 'k1' AS _key, SLEEP(3) AS liveness_wait"),
        params: Vec::new(),
    };
    let at = Instant::now();
    let e = action::resolve_keys(&env, [&q]).await.unwrap_err();
    let took = at.elapsed();
    assert!(
        e.downcast_ref::<QueryIoStalled>().is_some(),
        "the statement is what went silent, not its checkout: {e:#}"
    );
    assert_eq!(
        e.downcast_ref::<QueryIoStalled>().expect("just shown").0,
        "a trigger's `keys_sql`"
    );
    assert!(
        took < Duration::from_secs(2),
        "the flush was ruled stalled after {took:?}, in the statement's own time rather than the \
         probe's: it waited for the SLEEP to finish instead of asking the peer (the statement \
         itself would have taken three seconds)"
    );
    assert!(query_io_stall_warned());
}

/// The same statement on a peer that answers: the server is busy for two seconds, every probe is
/// answered, and the keys come back. This is the false-positive test — a rule that ended a flush
/// here would be worse than no rule at all, because a slow `keys_sql` is an ordinary Tuesday.
#[tokio::test]
async fn resolve_keys_of_a_slow_statement_on_an_answering_peer_completes() {
    let Some(dsn) = crate::test_dsn::dsn_or_skip("the slow-statement key query test") else {
        return;
    };
    let _guard = EPISODE.lock().await;
    note_query_answered();
    reset_query_io_probes();
    let probe = Opts::from_url(dsn.as_str()).expect("the query account's own options");
    let env = Env::new(
        Pool::new(dsn.as_str()),
        Pool::new(dsn.as_str()),
        lazyview::source::Flavor::MySql,
        Duration::ZERO,
        1,
    )
    .with_query_probe_opts(probe)
    .with_query_liveness(PERIOD, BOUND);
    let q = KeyQuery {
        trigger: 1,
        additional_triggers: Vec::new(),
        sql: Arc::from("SELECT 'k1' AS _key, SLEEP(3) AS liveness_wait"),
        params: Vec::new(),
    };
    let at = Instant::now();
    let keys = action::resolve_keys(&env, [&q])
        .await
        .expect("a busy server whose peer answers every probe is not a stall");
    assert_eq!(
        keys,
        vec!["k1".to_string()],
        "the statement's own answer is kept"
    );
    assert!(
        at.elapsed() >= Duration::from_secs(1),
        "it really did wait for the SLEEP: the round trip took {:?}",
        at.elapsed()
    );
    assert!(
        query_io_probes() >= 2,
        "a statement open for {:?} at a {PERIOD:?} period was asked about {} times: the probes are \
         the point of the rule",
        at.elapsed(),
        query_io_probes()
    );
    assert!(
        !query_io_stall_warned(),
        "and none of them ended the flush: a live peer is not an outage"
    );
}

/// The window the product watches under, pinned. Every test above shortens it
/// ([`Env::with_query_liveness`]) to watch a verdict in milliseconds, which means none of them is
/// watching the numbers an operator's 10 s-plus-10 s outage is judged by; this one is, and the
/// chaos seed `q2_query_role_stall_of_a_running_statement_ends_the_flush` is what proves those
/// numbers end a real flush against a real server.
#[test]
fn the_default_liveness_window_is_the_products_rule() {
    let pool = Pool::new("mysql://u:p@127.0.0.1:1/lwf");
    let env = Env::new(
        pool.clone(),
        pool,
        lazyview::source::Flavor::MySql,
        Duration::ZERO,
        1,
    );
    assert_eq!(
        env.query_liveness(),
        (QUERY_LIVENESS_PERIOD, QUERY_PROBE_BOUND),
        "an Env watches its statements under the module's constants"
    );
    assert_eq!(
        (QUERY_LIVENESS_PERIOD, QUERY_PROBE_BOUND),
        (Duration::from_secs(10), Duration::from_secs(10)),
        "a statement is left alone for 10 s (a slow `keys_sql` is an ordinary Tuesday) and the peer \
         is given 10 s to answer (a connect plus one trivial statement); the chaos seed's phase \
         budgets are written against these, so changing them is a design change, not a tuning knob"
    );
}

/// The other thing an answered probe is good for, and the reason the stamp is not left to the
/// statement alone: `lazywf_source_silence_seconds` is defined as the age of the last answered
/// round trip to the source, and a `SELECT 1` the same account answered on a fresh session is one.
/// The statement here never answers, so the probes are the *only* thing that can put the age back —
/// and the peer answers every one of them, so a gauge still reading the whole of the run would mean
/// the operator is told the source is silent while it is answering. The contrast with
/// [`a_silent_probe_lets_the_source_silence_gauge_rise`] is the claim: same statement, same window,
/// the only difference is whether the peer answered.
#[tokio::test]
async fn answered_probes_put_the_source_silence_gauge_back() {
    let _guard = EPISODE.lock().await;
    reset_query_io_probes();
    note_query_answered();
    let env = watched_env(refused_opts().await).await;
    let at = Instant::now();
    let pending =
        tokio::time::timeout(PERIOD * 4, query_io(&env, "a document `select`", runaway())).await;
    assert!(
        pending.is_err(),
        "the statement was never meant to answer: the probes are what this test measures"
    );
    let elapsed = at.elapsed();
    assert!(
        query_io_probes() >= 2,
        "the peer was asked {} times over {elapsed:?}: with nothing to compare the gauge against",
        query_io_probes()
    );
    let gauge = Duration::from_secs_f64(env.source_silence_seconds());
    assert!(
        gauge + Duration::from_millis(5) < elapsed,
        "the gauge reads {gauge:?} after {elapsed:?} of a statement the peer answered \
         {} times: an answered probe is an answered round trip to this role, and leaving the age at \
         the whole of the run would report a silent source while the source answers",
        query_io_probes()
    );
}

/// The same run with a peer that answers nothing: the age keeps counting, because nothing answered.
/// A probe that stamps on silence (or on a verdict) would hide the outage this file exists to name —
/// `/status` would read a healthy source while the flush is parked on a statement nobody is
/// answering. It ends as a stall, and the gauge rises with it.
#[tokio::test]
async fn a_silent_probe_lets_the_source_silence_gauge_rise() {
    let _guard = EPISODE.lock().await;
    note_query_answered();
    let (probe, _peer) = deaf_opts().await;
    let env = watched_env(probe).await;
    let at = Instant::now();
    let e = query_io(&env, "a document `select`", runaway())
        .await
        .expect_err("a peer that answers nothing about a running statement is a stall");
    let elapsed = at.elapsed();
    assert!(
        e.downcast_ref::<QueryIoStalled>().is_some(),
        "the verdict is the named stall, not something else: {e:#}"
    );
    let gauge = Duration::from_secs_f64(env.source_silence_seconds());
    assert!(
        gauge + Duration::from_millis(5) >= elapsed,
        "the gauge reads {gauge:?} after {elapsed:?} in which nothing answered: the silence gauge \
         is the age of the last answered round trip, and a probe that got nothing is not one",
    );
}
