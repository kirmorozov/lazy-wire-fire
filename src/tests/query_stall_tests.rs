//! The bound on the flush path's connection checkouts — the wait *for* a statement, which the
//! driver bounds nowhere. `Pool::get_conn` parks on mysql_async's waitlist with no timer, so a
//! peer that accepts the connection and answers nothing (a load balancer whose backend died, a
//! firewall that terminates TCP, a server out of threads) keeps a flush's task parked with its keys
//! in its hands forever: no retry, no fifth-strike `lazywf::undelivered` WARN, and `/livez` green
//! because the loop beats between the bounded waits. The only thing that ever noticed was the
//! kernel's keepalive, ~11 min 45 s later, and not at all behind a hop that ends TCP.
//!
//! [`crate::action::query_conn`] is the fix: it ends such a checkout as `QueryStalled`, which every
//! caller here already treats as transient (the keys go back to the buffer, the position does not
//! move, no strike is counted — see the flush test at the bottom), and it says the fault once per
//! episode the way [`crate::engine::ctl_note`] says a stalled control statement.
//!
//! The end-to-end half of the proof is the chaos seed `q1_query_role_stall_ends_a_parked_flush`
//! (tests/chaos.rs), where the deaf role is an in-process proxy in front of the real server.

use super::*;
use crate::action::{note_query_answered, query_conn, query_stall_warned, QueryStalled};

/// The bound a test watches: milliseconds, not the product's 10 s. The environment hands out the
/// real one ([`Env::statement_timeout`]) and a test shortens only the wait it performs, the way
/// [`crate::engine::ctl`]'s callers pass a bound of their own.
const BOUND: Duration = Duration::from_millis(50);

/// How much longer than the bound a bounded wait may take and still be bounded: the scheduler's
/// share, generous on a host that runs other people's databases next to us.
const SLACK: Duration = Duration::from_secs(2);

/// Serializes the tests that read the episode flags. The flags are process-wide
/// (`QUERY_STALL_WARNED`, `QUERY_IO_WARNED`), so nothing else in this build stalls a checkout or a
/// statement, but a sibling test that did could clear a flag between another's assertions — and the
/// statement-liveness tests ([`crate::engine::query_io_tests`]) take this same lock for the same
/// reason.
pub(crate) static EPISODE: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

/// A peer that accepts the connection and then answers nothing: the fault this file exists for.
/// The listener is bound and never drained, so the kernel completes the handshake and the client
/// sits waiting for a greeting that never arrives — and `get_conn` on that pool would sit with it,
/// because the waitlist has no timer of its own.
///
/// The listener comes back rather than being dropped: the fault has to stand for as long as the
/// test waits on it.
async fn deaf_peer() -> (Pool, tokio::net::TcpListener) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("a port to hold the fault on");
    let addr = listener.local_addr().expect("its address");
    (
        Pool::new(format!("mysql://u:p@{addr}/lwf").as_str()),
        listener,
    )
}

/// The environment of a flush whose query account sits behind [`deaf_peer`], bounded at [`BOUND`].
async fn deaf_env() -> (Env, tokio::net::TcpListener) {
    let (pool, peer) = deaf_peer().await;
    let env = Env::new(
        pool.clone(),
        pool,
        lazyview::source::Flavor::MySql,
        Duration::ZERO,
        1,
    )
    .with_statement_timeout(BOUND);
    (env, peer)
}

fn key_query() -> KeyQuery {
    KeyQuery {
        trigger: 1,
        additional_triggers: Vec::new(),
        sql: Arc::from("SELECT id FROM orders WHERE state = 'new'"),
        params: Vec::new(),
    }
}

fn rule_with_a_select() -> Rule {
    let def = crate::model::RuleDef::placeholder(&crate::model::RawRule {
        name: "orders_sync".into(),
        enabled: true,
        ..Default::default()
    });
    Rule {
        def,
        fingerprint: String::new(),
        templates: crate::template::Templates::default(),
        selects: vec![crate::rule::Select {
            name: "attrs".into(),
            sql: "SELECT id AS _key, total FROM orders WHERE id IN (:keys)".into(),
            key_hex: false,
        }],
        triggers: Vec::new(),
        target: None,
        error: None,
        trigger_error: None,
    }
}

fn spec() -> FenceSpec {
    FenceSpec {
        gtid: None,
        pos: Position {
            file: "mysql-bin.000001".into(),
            pos: 4,
        },
    }
}

#[tokio::test]
async fn a_checkout_that_never_gets_a_connection_ends_within_the_bound() {
    let _guard = EPISODE.lock().await;
    note_query_answered();
    let (pool, _peer) = deaf_peer().await;
    let at = Instant::now();
    let e = query_conn(&pool, "a trigger's `keys_sql`", BOUND)
        .await
        .unwrap_err();
    let took = at.elapsed();
    assert!(
        took >= BOUND && took < BOUND + SLACK,
        "the checkout came back after {took:?} against a bound of {BOUND:?}: it must wait for the \
         bound and then return — not sooner (nothing answered it) and not never (that is the bug)"
    );
    let stalled = e
        .downcast_ref::<QueryStalled>()
        .expect("a checkout that never answered is a named stall, not a driver error");
    assert_eq!(stalled.0, "a trigger's `keys_sql`");
    assert_eq!(stalled.1, BOUND);
    assert!(
        e.to_string().contains("did not get a connection"),
        "the words an operator reads name the wait that failed: {e}"
    );
    assert!(
        query_stall_warned(),
        "the episode is recorded, which is what makes its WARN be said once"
    );
}

#[tokio::test]
async fn an_endpoint_that_refuses_the_connect_stays_the_drivers_own_error() {
    let _guard = EPISODE.lock().await;
    note_query_answered();
    // A bound socket nobody listens on: the kernel refuses this at once (`ECONNREFUSED`), which is
    // a different fault from silence and keeps its own error — a server that is down is not a
    // server that is deaf, and the arms that read a driver error (the retry backoff, the transient
    // classification) must go on reading it.
    let held = tokio::net::TcpSocket::new_v4().unwrap();
    held.bind("127.0.0.1:0".parse().unwrap()).unwrap();
    let port = held.local_addr().unwrap().port();
    let pool = Pool::new(format!("mysql://u:p@127.0.0.1:{port}/lwf").as_str());
    let e = query_conn(&pool, "a document `select`", BOUND)
        .await
        .unwrap_err();
    assert!(
        e.downcast_ref::<QueryStalled>().is_none(),
        "a refusal is not a stall: {e:#}"
    );
    assert!(
        e.downcast_ref::<mysql_async::Error>().is_some(),
        "the driver's own error is what the caller gets, with the statement named around it: {e:#}"
    );
    assert!(
        !query_stall_warned(),
        "and it does not open a stall episode: the endpoint answered, in its own way"
    );
    drop(held);
}

#[tokio::test]
async fn one_stall_episode_is_recorded_once_and_an_answered_statement_ends_it() {
    let _guard = EPISODE.lock().await;
    let (pool, _peer) = deaf_peer().await;
    note_query_answered();
    assert!(!query_stall_warned(), "an episode starts cleared");
    for _ in 0..3 {
        let e = query_conn(&pool, "a trigger's `keys_sql`", BOUND)
            .await
            .unwrap_err();
        assert!(e.downcast_ref::<QueryStalled>().is_some(), "{e:#}");
        assert!(
            query_stall_warned(),
            "the episode stands across further timeouts, which is what keeps a held role to one \
             line per outage instead of one per flush of every rule on it"
        );
    }
    // A statement on the role answers (a key query came back): the episode is over, and a later
    // stall is worth a line of its own.
    note_query_answered();
    assert!(
        !query_stall_warned(),
        "an answered statement closes the episode, so an outage that follows a recovery is \
         reported again instead of being silent"
    );
    let _ = query_conn(&pool, "a document `select`", BOUND).await;
    assert!(query_stall_warned());
}

/// The environment's two stamps are not the same fact. An answered *control* statement moves the
/// silence gauge but does not end a query-role stall's episode — the main role answering says
/// nothing about the query role, and clearing the flag there would put a WARN back on every flush
/// of a one-role outage. An answer on the query role itself does both.
#[tokio::test]
async fn the_control_plane_answering_does_not_end_a_query_roles_stall_episode() {
    let _guard = EPISODE.lock().await;
    let (pool, _peer) = deaf_peer().await;
    let env = Env::new(
        pool.clone(),
        pool.clone(),
        lazyview::source::Flavor::MySql,
        Duration::ZERO,
        1,
    )
    .with_statement_timeout(BOUND);
    note_query_answered();
    let _ = query_conn(&pool, "a trigger's `keys_sql`", BOUND).await;
    assert!(query_stall_warned(), "the query role is stalled");
    env.note_source_answered();
    assert!(
        query_stall_warned(),
        "an answered control statement must not end the query role's episode"
    );
    env.note_query_answered();
    assert!(
        !query_stall_warned(),
        "an answer on the role itself is what closes it"
    );
}

#[tokio::test]
async fn resolve_keys_ends_within_the_bound_when_the_query_role_is_deaf() {
    let _guard = EPISODE.lock().await;
    note_query_answered();
    let (env, _peer) = deaf_env().await;
    let q = key_query();
    let at = Instant::now();
    let e = action::resolve_keys(&env, [&q]).await.unwrap_err();
    assert!(
        at.elapsed() < BOUND + SLACK,
        "the flush's key query waited {:?} for a peer that answered nothing",
        at.elapsed()
    );
    let stalled = e
        .downcast_ref::<QueryStalled>()
        .expect("the checkout, not the statement, is what failed");
    assert_eq!(
        stalled.0, "a trigger's `keys_sql`",
        "the record names the statement whose connection never arrived"
    );
    assert!(query_stall_warned(), "and the episode is open for the log");
}

#[tokio::test]
async fn load_docs_ends_within_the_bound_when_the_query_role_is_deaf() {
    let _guard = EPISODE.lock().await;
    note_query_answered();
    let (env, _peer) = deaf_env().await;
    let rule = rule_with_a_select();
    let keys = vec!["1".to_string(), "2".to_string()];
    let at = Instant::now();
    let e = action::load_docs(&env, &rule, &keys, false)
        .await
        .unwrap_err();
    assert!(
        at.elapsed() < BOUND + SLACK,
        "the flush's doc select waited {:?} for a peer that answered nothing",
        at.elapsed()
    );
    let stalled = e
        .downcast_ref::<QueryStalled>()
        .expect("the checkout, not the statement, is what failed");
    assert_eq!(stalled.0, "a document `select`");
    assert!(query_stall_warned());
}

/// The `expect` check rides the same account and hangs the same way, and it is asked *after* the
/// send — so an unbounded one would park a flush that had already delivered, with the answer to
/// "did it arrive" never given. A timeout is the transient failure the caller already has for a
/// condition it could not evaluate, never a verdict that the condition went unmet.
#[tokio::test]
async fn the_expect_check_ends_within_the_bound_when_the_query_role_is_deaf() {
    let _guard = EPISODE.lock().await;
    note_query_answered();
    let (pool, _peer) = deaf_peer().await;
    let expect = crate::response::Expect::new(Some("status = 200"))
        .expect("a condition that parses")
        .with_statement_timeout(BOUND);
    let at = Instant::now();
    let e = expect
        .row(&pool, |_| crate::response::Row {
            status: Some(200),
            ..Default::default()
        })
        .await
        .expect_err("the check could not be evaluated");
    assert!(
        at.elapsed() < BOUND + SLACK,
        "the `expect` check waited {:?} for a peer that answered nothing",
        at.elapsed()
    );
    assert!(e.downcast_ref::<QueryStalled>().is_some(), "{e:#}");
    assert!(query_stall_warned());
}

/// The outcome the whole bound buys, against a real server on the role that still answers: the
/// fence rides the main account and gets through, the query account is deaf, and the flush comes
/// back the way a transient failure always does — every key returned, the flush's queries kept,
/// nothing sent, and neither a position move nor a strike possible (`expect_met` is false, and
/// only `rejected` keys are ever struck). Without the bound this test would never end: the task
/// would sit on the pool's waitlist, where mysql_async gives it no timer.
#[tokio::test]
async fn a_flush_of_a_deaf_query_role_ends_transient_with_its_keys() {
    let Some(dsn) = crate::test_dsn::dsn_or_skip("the deaf-query-role flush test") else {
        return;
    };
    let _guard = EPISODE.lock().await;
    note_query_answered();
    let (query, _peer) = deaf_peer().await;
    let env = Env::new(
        Pool::new(dsn.as_str()),
        query,
        lazyview::source::Flavor::MySql,
        Duration::ZERO,
        1,
    )
    .with_statement_timeout(BOUND);
    let rule = rule_with_a_select();
    let keys = Arc::new(vec!["1".to_string(), "2".to_string()]);
    let queries = vec![("q1".to_string(), key_query())];
    let at = Instant::now();
    let out = flush_job(
        &env,
        &rule,
        spec(),
        Arc::clone(&keys),
        &queries,
        false,
        true,
        Arc::new(FireGate::default()),
    )
    .await;
    assert!(
        at.elapsed() < BOUND + SLACK + Duration::from_secs(5),
        "the flush took {:?} to be told its query role is deaf",
        at.elapsed()
    );
    let Outcome::Flush {
        fired,
        keep_queries,
        ..
    } = out
    else {
        panic!("a flush answers with a flush outcome");
    };
    assert_eq!(
        fired.failed_keys,
        *keys.as_ref(),
        "the keys come back to the buffer: a stall costs latency, never a delivery"
    );
    assert!(
        keep_queries,
        "the flush's `keys_sql` payloads survive the failure, owed to the retry"
    );
    assert_eq!(
        (fired.ok, fired.failed, fired.skipped, fired.keys_done),
        (0, 0, 0, 0),
        "the target was never asked"
    );
    assert!(
        fired.rejected.is_empty(),
        "nothing was refused, so nothing can be struck: {fired:?}"
    );
    let why = fired.error.expect("the record says why");
    assert!(
        why.contains("a trigger's `keys_sql` did not get a connection"),
        "and it names the wait that failed, not a server that said no: {why}"
    );
}
