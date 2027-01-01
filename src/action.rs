//! The work behind a flush or a reset step: wait until the changes read are visible, find the
//! keys (`keys_sql`), read the documents (all `selects` concurrently), render and send.

use std::collections::HashMap;
#[cfg(test)]
use std::sync::atomic::AtomicU64;
use std::sync::atomic::{AtomicBool, AtomicU8, Ordering};
use std::sync::Arc;
use std::sync::Mutex as StdMutex;
use std::time::{Duration, Instant};

use anyhow::{anyhow, bail, Context, Result};
use futures_util::stream::{self, StreamExt, TryStreamExt};
use mysql_async::prelude::*;
use mysql_async::{Conn, Opts, Params, Pool, Row, Value as My};
use serde_json::{json, Map, Value};
use tokio::sync::Mutex as TokioMutex;
use tracing::{debug, warn};

use crate::docs::{self, Doc, Merger, Plan};
use crate::engine::CONTROL_STATEMENT_TIMEOUT;
use crate::keyspace::text_set;
use crate::metrics::SourceSilence;
use crate::model::{FirePer, StepKind};
use crate::rule::{self, Rule};
use crate::target::{Item, Sent, Target};
use lazyview::dedup::buffer::IdSet;
use lazyview::dedup::key::Key;
use lazyview::fence;
use lazyview::source::{Flavor, Position};

/// The commit fence's row id: one row, changed by every commit.
const FENCE_ID: &str = "lazywf";
/// Probes remembered at once; past this the memo starts over (pool reconnects make new ids).
const PROBE_MEMO_MAX: usize = 64;
/// How long a statement of the query account may be open before the peer is asked, on a **fresh
/// session of its own**, whether it is still answering at all (lazyview #546's rule, adapted to
/// lazywf: the statements the configuration defines have no answer of their own to wait for, and
/// mysql_async puts no read timeout on an `exec`). A statement that answers within the period costs
/// no asking: the probe task does not exist until the period has passed.
pub(crate) const QUERY_LIVENESS_PERIOD: Duration = Duration::from_secs(10);
/// How long that asking may take — one connect plus one trivial statement under a single wall clock.
/// An answer within it (an error is an answer: the endpoint is there and speaking MySQL) leaves the
/// statement running; silence through the whole of it rules the peer deaf and ends the flush as a
/// retry, which is [`query_conn`]'s outcome for a checkout that never got a connection.
pub(crate) const QUERY_PROBE_BOUND: Duration = Duration::from_secs(10);

pub struct Env {
    /// lazywf's own reads and writes (fence, status, config, the instance lock): the main account.
    pub pool: Pool,
    /// The SQL that the configuration defines (selects, `keys_sql`, snapshot keys, reset-step
    /// expressions and `expect` conditions): the query account; the same pool when unset.
    pub query: Pool,
    pub flavor: Flavor,
    pub visibility_delay: Duration,
    pub send_concurrency: usize,
    /// How long a connection checkout on the flush path waits before the statement it was for is
    /// ruled stalled ([`query_conn`]). [`Env::new`] gives every engine
    /// [`CONTROL_STATEMENT_TIMEOUT`], the bound the control statements and the fence steps carry:
    /// one fault, one bound. A test shortens it ([`Env::with_statement_timeout`]) to watch a stall
    /// in milliseconds, the way `ctl`'s `timeout` parameter lets its tests do the same.
    statement_timeout: Duration,
    /// The options the liveness probe of a running statement connects with ([`query_io`], the
    /// `LAZYWF_QUERY_*` account's own [`Opts`], which is what [`crate::engine::run`] builds the
    /// query pool from). `Pool` keeps its options private and `get_conn` is the very wait this rule
    /// exists for, so the probe cannot borrow either from the pool: `run` hands them over once.
    /// `None` (an `Env` built without them, as a unit test's does) asks nobody anything and leaves
    /// [`query_io`] to await the statement alone.
    query_probe: Option<Opts>,
    /// How long a statement is open before the peer is asked about it, and how long the asking may
    /// take ([`query_io`]). [`Env::new`] gives every engine the two constants; a test shortens them
    /// ([`Env::with_query_liveness`]) to watch a verdict in milliseconds, the way
    /// [`Env::with_statement_timeout`] does for the checkout. The window is the environment's
    /// rather than a parameter of [`query_io`] so that every call site — the key queries, the
    /// document selects, and any statement added later — is measured by the same rule, and the
    /// production numbers are the ones the chaos seed exercises.
    query_liveness_period: Duration,
    query_probe_bound: Duration,
    /// When the source last answered anything (`/metrics`'
    /// [`lazywf_source_silence_seconds`](crate::metrics::SourceSilence)). One handle, shared with
    /// the metrics registry and `/status`, stamped by the engine and by the sites below that get
    /// an answer.
    pub source: Arc<SourceSilence>,
    /// 0 unknown, 1 the server reports a consistent-snapshot binlog position, 2 it does not.
    snapshot_fence: AtomicU8,
    /// The commit-fence probe of each server connection, by connection id (see `commit_fence`).
    probes: StdMutex<HashMap<u32, Probe>>,
    /// The flush boundary the last commit fence was written for. Held across the write, so
    /// flushes at one boundary write once.
    fenced_at: TokioMutex<Option<Position>>,
    /// The WARN for each cause was logged (once per process).
    warned_unordered: AtomicBool,
    warned_probe: AtomicBool,
    warned_write: AtomicBool,
    /// Test-only count of the statements handed to the server by `resolve_keys`.
    #[cfg(test)]
    key_sql_executions: Arc<AtomicU64>,
}

impl Env {
    pub fn new(
        pool: Pool,
        query: Pool,
        flavor: Flavor,
        visibility_delay: Duration,
        send_concurrency: usize,
    ) -> Env {
        Env {
            pool,
            query,
            flavor,
            visibility_delay,
            send_concurrency,
            statement_timeout: CONTROL_STATEMENT_TIMEOUT,
            query_probe: None,
            query_liveness_period: QUERY_LIVENESS_PERIOD,
            query_probe_bound: QUERY_PROBE_BOUND,
            source: SourceSilence::started(),
            snapshot_fence: AtomicU8::new(0),
            probes: StdMutex::new(HashMap::new()),
            fenced_at: TokioMutex::new(None),
            warned_unordered: AtomicBool::new(false),
            warned_probe: AtomicBool::new(false),
            warned_write: AtomicBool::new(false),
            #[cfg(test)]
            key_sql_executions: Arc::new(AtomicU64::new(0)),
        }
    }

    /// The bound this environment's flush path waits under for a connection. Only a test changes
    /// it: a stall watched in milliseconds is the same code path as one watched in seconds, and
    /// no test needs to wait ten seconds to know which one it took.
    #[cfg(test)]
    pub(crate) fn with_statement_timeout(mut self, timeout: Duration) -> Env {
        self.statement_timeout = timeout;
        self
    }

    /// Hands the environment the options its liveness probe opens a session with
    /// ([`query_io`], [`Env::query_probe`]). [`crate::engine::run`] calls it once, with the
    /// `LAZYWF_QUERY_*` account's options — the same ones the query pool was built from, and never
    /// the binlog DSN's: a probe that reached the replication endpoint would prove nothing about the
    /// role that runs the statements. Without it nothing is ever asked (the statements keep
    /// [`query_conn`]'s bound on the checkout and nothing else), which is what a test that only
    /// wants that bound gets from [`Env::new`].
    pub fn with_query_probe_opts(mut self, opts: Opts) -> Env {
        self.query_probe = Some(opts);
        self
    }

    /// The liveness window of this environment's statements ([`Env::query_liveness_period`]). Only
    /// a test changes it: a verdict watched in milliseconds is the same code path as one watched in
    /// seconds, and no test needs to wait twenty to know which one it took. The production numbers
    /// are pinned by `the_default_liveness_window_is_the_products_rule` below, so shortening them
    /// here cannot hide a change to them.
    #[cfg(test)]
    pub(crate) fn with_query_liveness(mut self, period: Duration, bound: Duration) -> Env {
        self.query_liveness_period = period;
        self.query_probe_bound = bound;
        self
    }

    /// The window this environment watches its statements under: what the tests assert the
    /// production constants through ([`Env::with_query_liveness`] is the only way to move it).
    #[cfg(test)]
    pub(crate) fn query_liveness(&self) -> (Duration, Duration) {
        (self.query_liveness_period, self.query_probe_bound)
    }

    /// How many key lookups this environment handed to the server in the current test.
    #[cfg(test)]
    pub(crate) fn key_sql_executions(&self) -> u64 {
        self.key_sql_executions.load(Ordering::Relaxed)
    }

    /// Records that the source answered something: it moves
    /// [`lazywf_source_silence_seconds`](crate::metrics::SourceSilence) back to 0. The engine calls
    /// it where a control statement, the instance-lock ping or a delivered binlog item came back,
    /// and this module calls it where a statement of the query account came back. One
    /// `Instant::now()` and one relaxed store, never once per key.
    pub fn note_source_answered(&self) {
        self.source.note_answered();
    }

    /// [`Env::note_source_answered`] at an instant the caller already has (the stream loop stamps
    /// every item it delivers and already reads the clock for its own silence timer): no second
    /// `Instant::now()` in a loop that runs once per binlog event.
    pub fn note_source_answered_at(&self, at: Instant) {
        self.source.note_answered_at(at);
    }

    /// What the silence gauge reads right now, in seconds ([`Env::source`], the same handle
    /// `/metrics` and `/status` read): how long it has been since anything on the source answered.
    /// The tests watch the rule's effect on it — an answered probe puts it back, a silent one lets it
    /// rise — which is the surface an operator actually looks at during an outage.
    #[cfg(test)]
    pub(crate) fn source_silence_seconds(&self) -> f64 {
        self.source.seconds()
    }

    /// The stamp of an answered round trip on the **query account**: the silence gauge and the end
    /// of a stall's WARN episode together ([`note_query_answered`], the free function this calls),
    /// because on this role the two facts are the same fact. Called where a statement of the query
    /// account came back ([`resolve_keys`], [`load_docs`]) and where the liveness probe of a running
    /// one did ([`query_io`]). An answered *control* statement is [`Env::note_source_answered`]
    /// alone: the main role answering says nothing about the query role, and clearing the episode
    /// there would put a WARN back on every flush of a one-role outage.
    pub fn note_query_answered(&self) {
        self.note_source_answered();
        note_query_answered();
    }
}

/// What a flush waits for before reading: the last transaction it covers.
#[derive(Debug, Clone)]
pub struct FenceSpec {
    pub gtid: Option<String>,
    pub pos: Position,
}

/// The commit-fence probe of one server connection (`fence::probe`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Probe {
    /// `binlog_order_commits` is on: a commit fence is exact.
    Ordered,
    /// Commits are not in binlog order: no commit fence.
    Unordered,
    /// The probe failed (for example no CREATE privilege on the schema): no commit fence.
    Failed,
}

/// The fence for a flush whose exact paths (GTID, consistent snapshot) are unavailable.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Path {
    /// One commit-fence write on the source connection.
    Commit,
    /// Sleep `LAZYWF_VISIBILITY_DELAY_MS`.
    Delay,
}

/// The decision table of the commit fence: the MySQL family (`Flavor::MySql`, `Flavor::Percona`)
/// with the probe `Ordered` writes the fence; MariaDB never does (its snapshot position is
/// exact); every other probe result sleeps the delay.
pub fn path(flavor: Flavor, probe: Probe) -> Path {
    match (flavor, probe) {
        (Flavor::MySql | Flavor::Percona, Probe::Ordered) => Path::Commit,
        _ => Path::Delay,
    }
}

/// Whether a commit fence was already written for boundary `pos` (`last`: the boundary of the
/// last write). Commits are in binlog order, so one write covers every flush at that boundary.
fn already_fenced(last: &Option<Position>, pos: &Position) -> bool {
    last.as_ref() == Some(pos)
}

fn probe_cached(memo: &HashMap<u32, Probe>, conn: u32) -> Option<Probe> {
    memo.get(&conn).copied()
}

/// Remembers the probe of connection `conn`; a full memo starts over (see `PROBE_MEMO_MAX`).
fn probe_remember(memo: &mut HashMap<u32, Probe>, conn: u32, probe: Probe) {
    if memo.len() >= PROBE_MEMO_MAX && !memo.contains_key(&conn) {
        memo.clear();
    }
    memo.insert(conn, probe);
}

/// The probe memo, poisoned or not. A probe is decided *before* the lock and stored by one `insert`,
/// and an over-full memo is dropped whole, so what a task that died holding this lock can leave is a
/// memo with one entry missing — which costs the next flush on that connection one re-probe
/// ([`fence::probe`] creates its table and answers the same way twice). Locking it was a second panic
/// on the job task, in a place that named nothing.
fn probe_memo(env: &Env) -> std::sync::MutexGuard<'_, HashMap<u32, Probe>> {
    env.probes.lock().unwrap_or_else(|e| e.into_inner())
}

/// Whether the WARN of the current query-role stall has been logged (see [`query_conn`]). Cleared
/// when a statement on that role answers, so an outage is said once and the next one is said again.
static QUERY_STALL_WARNED: AtomicBool = AtomicBool::new(false);

/// A pool checkout on the flush path that never got a connection: the endpoint behind
/// [`Pool::get_conn`] accepted the connection (or is holding the pool's only slots) and answered
/// nothing within the bound the caller passed.
///
/// It is a distinct type, and not an `io::Error` or a `mysql_async::Error`, for the same reason
/// [`crate::engine::ControlStalled`] is: what timed out was the *checkout*, never a statement, and
/// mysql_async's own waitlist has no timeout of its own — an unbounded `get_conn` on a held role
/// parks the calling task forever, with the keys of a flush in its hands. The callers of
/// [`query_conn`] already treat any `Err` here as transient, so the flush's keys go back to the
/// buffer and no position moves; the type is what lets a test (and a log line) tell "the query
/// role is deaf" from "the query said no".
#[derive(Debug)]
pub(crate) struct QueryStalled(pub &'static str, pub Duration);

impl std::fmt::Display for QueryStalled {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{} did not get a connection within {:?}", self.0, self.1)
    }
}

impl std::error::Error for QueryStalled {}

/// Checks out a connection for one of the statements the configuration defines, under `timeout`
/// (every production caller passes [`Env::statement_timeout`], which is
/// [`CONTROL_STATEMENT_TIMEOUT`]; the parameter is what lets a unit test watch a stall in
/// milliseconds, the way [`crate::engine::ctl`]'s does) — the bound every other statement of the
/// flush path already carries, applied here to the wait *for* the statement, which mysql_async
/// bounds nowhere (`Pool::get_conn` waits on the pool's waitlist with no timer, so a held endpoint
/// that accepts connections and answers none keeps every slot and hangs the caller for good).
///
/// A timeout is [`QueryStalled`]: the flush that asked ends its round as any other transient
/// failure does (keys back to the buffer, the position unmoved, no strike), and
/// [`query_stall_note`] says so once for the episode rather than once per flush. `what` is the
/// wording that reaches the log and the error — a noun phrase naming the statement's role.
///
/// `Env`-free on purpose: the `expect` check rides this same role and reaches it through
/// [`crate::response::Condition::met`], which holds the pool and not the engine.
pub(crate) async fn query_conn(pool: &Pool, what: &'static str, timeout: Duration) -> Result<Conn> {
    match tokio::time::timeout(timeout, pool.get_conn()).await {
        Ok(Ok(conn)) => Ok(conn),
        Ok(Err(e)) => Err(e).with_context(|| format!("{what}: connect")),
        Err(_) => {
            query_stall_note(what, timeout);
            Err(QueryStalled(what, timeout).into())
        }
    }
}

/// The bookkeeping of one timed-out checkout: the event is logged once per stall episode, until a
/// statement on the role answers again ([`note_query_answered`]) — the way
/// [`crate::engine::ctl_note`] says a stalled control statement once per episode rather than once
/// per due tick. A held query role makes every flush of every rule time out at the retry cadence,
/// and the retry's own `flush failed:` line already carries that number.
fn query_stall_note(what: &'static str, timeout: Duration) {
    if !QUERY_STALL_WARNED.load(Ordering::Relaxed) {
        warn!(
            "{what} never got a connection within {timeout:?}: the endpoint behind it answers \
             nothing (the flush ends as a retry: its keys stay in the buffer, the rule's position \
             does not move, and no strike is counted; one line per stall episode, so a growing gap \
             here is the outage, not the number of flushes); restore or inspect the query role"
        );
    }
    QUERY_STALL_WARNED.store(true, Ordering::Relaxed);
}

/// Ends the WARN episode of a query-role stall: called where a statement on that role *answered*
/// (a key query, a doc select, an `expect` check), so the next stall is reported again instead of
/// being silent behind the first one. Deliberately **not** called by an answered control statement:
/// the main role answering says nothing about the query role, and clearing the flag there would
/// put a WARN back on every flush of a one-role outage.
///
/// This is the form the sites that hold a pool and no [`Env`] use ([`crate::response::Condition`],
/// which reaches the account through its target): it ends the episode and does not move the silence
/// gauge. That is honest — a flush that reached `expect` got a connection for `keys_sql` and its
/// selects just now, so it is not the round trip whose silence an operator is looking for.
pub(crate) fn note_query_answered() {
    QUERY_STALL_WARNED.store(false, Ordering::Relaxed);
    QUERY_IO_WARNED.store(false, Ordering::Relaxed);
}

/// Whether the WARN of the current episode has been said (the flag [`query_stall_note`] sets and
/// [`note_query_answered`] clears). The line itself is what an operator reads; this is the gate
/// that decides whether it is written, and it is what the tests that watch the episode assert on.
#[cfg(test)]
pub(crate) fn query_stall_warned() -> bool {
    QUERY_STALL_WARNED.load(Ordering::Relaxed)
}

/// A statement of the query account that stopped answering while it was open, on a peer that
/// answered nothing to a fresh session either (see [`query_io`]).
///
/// Separate from [`QueryStalled`] because it is a different fault with a different operator action:
/// `QueryStalled` is the pool never handing out a connection (the endpoint is holding the slots or
/// never completes a handshake), this one is a server that accepted the work, went quiet about it,
/// and is still accepting other sessions well enough to answer them — or not. `period` is how long
/// the statement ran before it was asked, `bound` how long the asking was given.
#[derive(Debug)]
pub(crate) struct QueryIoStalled(pub &'static str, pub Duration, pub Duration);

impl std::fmt::Display for QueryIoStalled {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "{} ran {:#?} and then answered nothing: a fresh session of the same account got no \
             answer within {:#?} either",
            self.0, self.1, self.2
        )
    }
}

impl std::error::Error for QueryIoStalled {}

/// Whether the WARN of the current silent-statement episode has been logged (see
/// [`query_io_stall_note`]). Its own flag, not [`QUERY_STALL_WARNED`]: a checkout that never got a
/// connection and a statement that stopped answering are two faults, and one being said must not
/// silence the other. Cleared, like that one, by a statement that answered.
static QUERY_IO_WARNED: AtomicBool = AtomicBool::new(false);

/// How many liveness probes have been opened, which is how the tests say "a statement that answers
/// within the period cost no asking at all" without timing anything.
#[cfg(test)]
static QUERY_IO_PROBES: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

/// What the statement's own connection cannot tell us and a fresh session can: is the peer
/// there? Answered — an error is an answer — or silent through the whole bound.
enum PeerAnswer {
    Alive,
    Silent,
}

/// Runs a statement of the query account under lazyview #546's liveness rule: if it is still open
/// [`QUERY_LIVENESS_PERIOD`] after it started, ask the peer on a **fresh session of the same
/// account** whether it is answering anything. An answer (ok *or* error) leaves the statement
/// running — a `keys_sql` over a million rows is not a stall — and the asking starts again a period
/// later; silence for [`QUERY_PROBE_BOUND`] rules the peer deaf, and the flush ends the way every
/// other transient failure ends it: [`QueryIoStalled`], the keys back in the buffer, the rule's
/// position unmoved, no strike.
///
/// An answered probe ends the WARN episode **and** stamps the silence gauge: that gauge is the age
/// of the last answered round trip to this role ([`crate::metrics::SourceSilence`]), and a `SELECT
/// 1` the same account answered on a fresh session is exactly that. Without the stamp a legitimately
/// slow statement — a minute-long `select` the peer answers every period about — would age the gauge
/// into the hundreds of seconds and report a silent source while the source is answering. When the
/// probe goes silent nothing stamps it, which is what makes the gauge rise with the outage the WARN
/// below names. The statement's own answer stamps it too, at the call sites in [`resolve_keys`] and
/// [`load_docs`], where the caller has read a real result.
///
/// The statement future is dropped on that verdict, which drops its connection: the peer may still
/// be working on it, and nothing waits for it. The pool notices the closed session the way it
/// notices any dropped connection, which is what the chaos seed's post-heal drain proves (a leaked
/// slot would starve the retries and the flush would never drain).
///
/// Why a whole new session and not a ping on the sick one: the session that is not answering cannot
/// answer a question about itself, and a pool checkout is the very wait
/// [`crate::engine::CONTROL_STATEMENT_TIMEOUT`] bounds elsewhere — `Pool` hands out no options
/// either, so the probe's options come from [`Env::query_probe`] and its absence disables the rule
/// rather than guessing at a DSN.
///
/// The window is the environment's ([`Env::query_liveness_period`]) rather than a parameter, for
/// the same reason the checkout's bound is: one rule, watched the same way at every call site, and
/// a test that means "the peer went quiet 60 ms in" says so through
/// [`Env::with_query_liveness`] instead of waiting twenty seconds.
pub(crate) async fn query_io<T>(
    env: &Env,
    what: &'static str,
    fut: impl std::future::Future<Output = Result<T>> + Send,
) -> Result<T> {
    let Some(opts) = env.query_probe.clone() else {
        return fut.await;
    };
    let (period, bound) = (env.query_liveness_period, env.query_probe_bound);
    tokio::pin!(fut);
    loop {
        tokio::select! {
            r = &mut fut => return r,
            // No probe task exists before this sleep fires, so a statement that answers within the
            // period never touches the network twice. The next period is measured from the end of
            // the asking, not from its start: a probe that took 9 of its 10 seconds should not
            // leave 1 second before the next one.
            _ = tokio::time::sleep(period) => match probe_query_role(&opts, what, bound).await {
                // An answered probe is an answered round trip to this role: it ends the WARN episode
                // (so the next silent one is reported again) and stamps the silence gauge, exactly
                // the two things [`Env::note_query_answered`] does for an answered statement — see
                // the doc above for why a probe belongs to both.
                PeerAnswer::Alive => env.note_query_answered(),
                PeerAnswer::Silent => {
                    query_io_stall_note(what, period, bound);
                    return Err(QueryIoStalled(what, period, bound).into());
                }
            },
        }
    }
}

/// One fresh session of the query account, one trivial statement, one wall clock of `bound`.
async fn probe_query_role(opts: &Opts, what: &'static str, bound: Duration) -> PeerAnswer {
    #[cfg(test)]
    QUERY_IO_PROBES.fetch_add(1, Ordering::Relaxed);
    let opts = opts.clone();
    let asked = async move {
        let mut conn = Conn::new(opts).await?;
        conn.query_drop("SELECT 1").await?;
        Ok::<(), mysql_async::Error>(())
    };
    // One line per probe, at debug: it is the difference between "the rule never asked" and "the
    // rule asked and the endpoint answered", which is the question a slow `keys_sql` report always
    // comes down to, and the chaos seed counts these lines as its witness that the flush waited on
    // an answer the peer really gave. The three outcomes never share a phrase, so they can be told
    // apart in the log without parsing them.
    match tokio::time::timeout(bound, asked).await {
        Ok(Ok(())) => {
            debug!(
                "query liveness probe for {what}: the peer answered (the statement keeps running)"
            );
            PeerAnswer::Alive
        }
        // The peer answered, with an error: it is there, it is MySQL, and `SELECT 1` failing for a
        // reason of its own (rights, `max_connections`) is no evidence that the statement this
        // probe is asking about has been abandoned. It is also the difference between "the query
        // account is broken" and "the query role is deaf", which the WARN below would otherwise
        // read as the second.
        Ok(Err(e)) => {
            debug!(
                "query liveness probe for {what}: the peer answered with an error (the statement                  keeps running): {e:#}"
            );
            PeerAnswer::Alive
        }
        Err(_) => {
            debug!(
                "query liveness probe for {what}: the peer gave no answer to a fresh session                  within {bound:?}"
            );
            PeerAnswer::Silent
        }
    }
}

/// The bookkeeping of one silent-statement verdict: said once per episode (the shape of
/// [`crate::engine::ctl_note`]), because a held query role makes every flush of every rule report
/// the same outage at the retry cadence, and the flush's own `flush failed:` line already carries
/// that number.
fn query_io_stall_note(what: &'static str, period: Duration, bound: Duration) {
    if !QUERY_IO_WARNED.load(Ordering::Relaxed) {
        warn!(
            "{what} went silent: its statement ran {period:?} with no answer, and a fresh session \
             of the same account got no answer within {bound:?} either (the flush ends as a retry: \
             its keys stay in the buffer, the rule's position does not move, and no strike is \
             counted; one line per episode, so a growing gap here is the outage, not the number of \
             flushes); restore or inspect the query role"
        );
    }
    QUERY_IO_WARNED.store(true, Ordering::Relaxed);
}

/// Whether the WARN of the current silent-statement episode has been said
/// ([`query_io_stall_note`] sets it, [`note_query_answered`] clears it).
#[cfg(test)]
pub(crate) fn query_io_stall_warned() -> bool {
    QUERY_IO_WARNED.load(Ordering::Relaxed)
}

/// How many liveness probes have been opened so far (the "zero probes for a statement that answered
/// within the period" assertion). Tests reset it before the round they are counting.
#[cfg(test)]
pub(crate) fn query_io_probes() -> u64 {
    QUERY_IO_PROBES.load(Ordering::Relaxed)
}

#[cfg(test)]
pub(crate) fn reset_query_io_probes() {
    QUERY_IO_PROBES.store(0, Ordering::Relaxed);
}

/// `true` for the first call with this flag (the WARN of a cause is logged once per process).
fn warn_once(flag: &AtomicBool) -> bool {
    !flag.swap(true, Ordering::Relaxed)
}

/// lazywf's setup advice for a refused commit-fence table creation. lazyview deliberately keeps
/// its shared error host-neutral; the DSN schema and the table name are lazywf's own setup facts.
fn fence_setup_advice(e: &anyhow::Error) -> Option<String> {
    let denied = e.downcast_ref::<fence::CreateDenied>()?;
    Some(format!(
        "; grant CREATE on the DSN schema to the lazywf account, or have an administrator create `{}` there",
        denied.table
    ))
}

/// One IO step of [`fence`] with the control connection's statement bound
/// ([`crate::engine::CONTROL_STATEMENT_TIMEOUT`], because it is the same fault). The fence
/// runs on the main account's pool (`LAZYWF_DSN`) — the role the control connection holds —
/// so the held endpoint that stalls a control statement (backlog E-1) hangs `get_conn` and
/// every statement on the connection it handed back in exactly the same way. Left unbounded,
/// the flush that fences before firing never fires: its job task is lost for the outage, the
/// keys sit in the buffer, and the engine has no answer to give. Bounded, a step that never
/// answers is the transient failure the callers already have for a fence that fails. What the
/// fence waits for *by design* is not IO and keeps its own budget (the 5 s GTID wait, the 5 s
/// consistent-snapshot deadline, `LAZYWF_VISIBILITY_DELAY_MS`), and every IO around those
/// waits answers or fails within this bound.
///
/// `Ok(r)`: the step answered (its own success or failure); `Err`: it never answered. The
/// distinction is kept because two of the steps are *ruled on* by their caller: a probe that
/// never answered must not be read as a probe that said "not ordered".
async fn fence_io<T>(
    step: &str,
    fut: impl std::future::Future<Output = Result<T>>,
) -> Result<Result<T>> {
    match tokio::time::timeout(CONTROL_STATEMENT_TIMEOUT, fut).await {
        Ok(r) => Ok(r),
        Err(_) => bail!(
            "the fence step `{step}` did not answer within {:?}",
            CONTROL_STATEMENT_TIMEOUT
        ),
    }
}

/// [`fence_io`] where a step's failure is the fence's own failure: the result unwrapped.
async fn fence_step<T>(step: &str, fut: impl std::future::Future<Output = Result<T>>) -> Result<T> {
    fence_io(step, fut).await?
}

/// Waits until every transaction up to `spec` is visible to readers (binlog events are shipped
/// before the engine commit completes). MySQL / Percona with GTIDs:
/// `WAIT_FOR_EXECUTED_GTID_SET`; the flavors whose consistent-snapshot position is a
/// committed-transaction watermark (`Flavor::snapshot_position_is_watermark`, i.e. MariaDB): that
/// position. The MySQL family never waits on `binlog_snapshot_%` — its pair is the raw binlog write
/// position, not a watermark — so without a GTID it goes straight to the commit fence
/// (`commit_fence`), when commits are in binlog order. Else `LAZYWF_VISIBILITY_DELAY_MS`.
/// Every IO here is bounded (see [`fence_io`]): the fence holds the flush, and a flush parked
/// forever on a held control role is the outage the keys would never leave.
pub async fn fence(env: &Env, spec: &FenceSpec) -> Result<()> {
    let mut conn = fence_step("the fence connection", async {
        Ok(env.pool.get_conn().await?)
    })
    .await
    .context("fence connection")?;
    if env.flavor.is_mysql_family() {
        if let Some(g) = &spec.gtid {
            let r = fence_step("SELECT WAIT_FOR_EXECUTED_GTID_SET", async {
                Ok(conn
                    .exec_first::<Option<i64>, _, _>(
                        "SELECT WAIT_FOR_EXECUTED_GTID_SET(?, 5)",
                        (g,),
                    )
                    .await?)
            })
            .await;
            match r {
                Ok(Some(Some(0))) => return Ok(()),
                Ok(Some(Some(_))) => bail!("transaction {g} not visible after 5 s"),
                Ok(_) => {}
                Err(e) => tracing::debug!("gtid fence unavailable: {e}"),
            }
        }
    }
    // The consistent-snapshot wait is a fence only where the reported pair is a
    // committed-transaction watermark (`Flavor::snapshot_position_is_watermark`): MariaDB's is.
    // The MySQL family reports its raw binlog write position, which has already passed
    // transactions still in flight that the snapshot taken in the same moment cannot read, so
    // waiting on it would approve a stale read — those flavors take the GTID wait above and the
    // commit fence below. A server that reports no pair at all (MySQL Community) rules itself out
    // by answering nothing.
    if env.flavor.snapshot_position_is_watermark()
        && env.snapshot_fence.load(Ordering::Relaxed) != 2
        && !spec.pos.file.is_empty()
    {
        let deadline = Instant::now() + Duration::from_secs(5);
        let mut pause = Duration::from_millis(1);
        loop {
            // The isolation, the snapshot, the pair and the commit are one step: a held
            // control role hangs all four together, so they are bounded together and the
            // 5 s deadline below stays the only unbounded wait this arm performs.
            let (file, pos) = fence_step("the consistent-snapshot probe", async {
                conn.query_drop("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ")
                    .await?;
                conn.query_drop("START TRANSACTION WITH CONSISTENT SNAPSHOT")
                    .await?;
                let rows: Vec<(String, String)> = conn
                    .query("SHOW SESSION STATUS LIKE 'binlog_snapshot_%'")
                    .await
                    .unwrap_or_default();
                conn.query_drop("COMMIT").await?;
                let mut file = None;
                let mut pos = None;
                for (k, v) in rows {
                    match k.to_ascii_lowercase().as_str() {
                        "binlog_snapshot_file" => file = Some(v),
                        "binlog_snapshot_position" => pos = v.trim().parse::<u64>().ok(),
                        _ => {}
                    }
                }
                Ok((file, pos))
            })
            .await?;
            match (file, pos) {
                (Some(file), Some(pos)) if !file.is_empty() => {
                    env.snapshot_fence.store(1, Ordering::Relaxed);
                    if (Position { file, pos }) >= spec.pos {
                        return Ok(());
                    }
                    if Instant::now() >= deadline {
                        bail!("changes up to {} not visible after 5 s", spec.pos);
                    }
                    tokio::time::sleep(pause).await;
                    pause = (pause * 2).min(Duration::from_millis(50));
                }
                _ => {
                    env.snapshot_fence.store(2, Ordering::Relaxed);
                    break;
                }
            }
        }
    }
    // The commit fence runs whenever the consistent-snapshot wait is not the fence in force: the
    // flavor says its position is no watermark (the MySQL family, skipped above) or the server
    // ruled itself out by reporting no pair. Then the delay.
    if env.flavor.is_mysql_family() && commit_fence(env, &mut conn, &spec.pos).await? {
        return Ok(());
    }
    if !env.visibility_delay.is_zero() {
        tokio::time::sleep(env.visibility_delay).await;
    }
    Ok(())
}

/// Commit fence for boundary `pos` on the source connection `conn`. The probe runs once per
/// connection (`fence::probe`, which also creates the fence table); the write is one autocommit
/// row change per boundary, so the binlog carries it and, with `binlog_order_commits`, it
/// returns only after every transaction up to the boundary is committed. `false`: the fence did
/// not apply (not ordered, probe or write failed), and the caller falls back to the delay. Each
/// cause logs one WARN per process. `Err`: a step never answered (see [`fence_io`]) — which is
/// *not* an answer, so it is not read as "not ordered" and the flush is not waved through on
/// the visibility delay; the fence fails transiently and the flush retries.
async fn commit_fence(env: &Env, conn: &mut Conn, pos: &Position) -> Result<bool> {
    let id = conn.id();
    let known = probe_cached(&probe_memo(env), id);
    let probe = match known {
        Some(p) => p,
        None => {
            let p = match fence_io("the commit-fence probe", fence::probe(conn)).await? {
                Ok(true) => Probe::Ordered,
                Ok(false) => Probe::Unordered,
                Err(e) => {
                    if warn_once(&env.warned_probe) {
                        warn!(
                            "commit fence probe failed: {e:#}; flushes wait LAZYWF_VISIBILITY_DELAY_MS instead{}",
                            fence_setup_advice(&e).unwrap_or_default()
                        );
                    }
                    Probe::Failed
                }
            };
            probe_remember(&mut probe_memo(env), id, p);
            p
        }
    };
    if path(env.flavor, probe) != Path::Commit {
        if probe == Probe::Unordered && warn_once(&env.warned_unordered) {
            warn!("commit fence unavailable: binlog_order_commits is OFF; flushes wait LAZYWF_VISIBILITY_DELAY_MS instead (ON gives an exact fence)");
        }
        return Ok(false);
    }
    let mut last = env.fenced_at.lock().await;
    if already_fenced(&last, pos) {
        return Ok(true);
    }
    match fence_io("the commit-fence write", fence::commit(conn, FENCE_ID)).await? {
        Ok(()) => {
            *last = Some(pos.clone());
            Ok(true)
        }
        Err(e) => {
            if warn_once(&env.warned_write) {
                warn!(
                    "commit fence write failed: {e:#}; flushes wait LAZYWF_VISIBILITY_DELAY_MS instead{}",
                    fence_setup_advice(&e).unwrap_or_default()
                );
            }
            Ok(false)
        }
    }
}

/// A trigger's `keys_sql` with the values of one row image. It carries the statement it was
/// marked with, so a trigger edited or removed before the flush does not strand or drop it. When
/// identical statements meet, the additional trigger ids are retained for diagnostics. Keeping the
/// first id beside an empty vector avoids an allocation for the usual single-trigger query.
#[derive(Debug, Clone, PartialEq)]
pub struct KeyQuery {
    pub trigger: u64,
    pub additional_triggers: Vec<u64>,
    pub sql: Arc<str>,
    pub params: Vec<Value>,
}

impl KeyQuery {
    /// The dedup key of this query: `sql:<params json>`. The parameters are serialized by
    /// reference — `Value`'s `Display` and `serde_json::to_string` share the serializer, so the
    /// string is byte-identical to `format!("{}:{}", sql, Value::Array(params.clone()))` without
    /// the deep clone. Ids are in-memory map keys only, never persisted.
    pub fn id(&self) -> String {
        format!(
            "{}:{}",
            self.sql,
            // A `Vec<Value>` always serializes (only NaN/Infinity or non-string map keys
            // fail, and a `Value` cannot hold either); the fallback keeps `id` infallible.
            serde_json::to_string(&self.params).unwrap_or_else(|_| "[]".into())
        )
    }

    fn add_trigger(&mut self, trigger: u64) {
        if trigger != self.trigger && !self.additional_triggers.contains(&trigger) {
            self.additional_triggers.push(trigger);
        }
    }

    /// Adds another contributor to this identical lookup. The documented keys_sql use is
    /// deterministic, read-only SQL: within one taken flush, identical compiled SQL and ordered
    /// values return the same key set. Merging avoids duplicate executions without changing the
    /// final key dedup or the position item; every trigger id remains available to diagnostics.
    pub(crate) fn merge(&mut self, other: &KeyQuery) {
        self.add_trigger(other.trigger);
        for &trigger in &other.additional_triggers {
            self.add_trigger(trigger);
        }
    }

    /// The trigger wording shared by query errors and key warnings. A single trigger keeps the
    /// established wording; a merged lookup names every contributor.
    fn trigger_label(&self) -> String {
        if self.additional_triggers.is_empty() {
            return format!("trigger {}", self.trigger);
        }
        let mut ids = vec![self.trigger];
        ids.extend(self.additional_triggers.iter().copied());
        format!(
            "triggers {}",
            ids.iter()
                .map(u64::to_string)
                .collect::<Vec<_>>()
                .join(", ")
        )
    }
}

pub fn to_param(v: &Value) -> My {
    match v {
        Value::Null => My::NULL,
        Value::Bool(b) => My::Int(i64::from(*b)),
        Value::Number(n) => {
            if let Some(i) = n.as_i64() {
                My::Int(i)
            } else if let Some(u) = n.as_u64() {
                My::UInt(u)
            } else {
                My::Bytes(n.to_string().into_bytes())
            }
        }
        Value::String(s) => My::Bytes(s.clone().into_bytes()),
        other => My::Bytes(other.to_string().into_bytes()),
    }
}

fn key_column(row: &Row) -> Option<usize> {
    row.columns_ref()
        .iter()
        .position(|c| c.name_str() == "_key")
}

/// The `_key` values of `rows` (keys with control characters are dropped, see
/// [`crate::template::valid_key`]). The optional source identifies the query or rule without
/// including any key value in the warning.
fn keys_of(rows: Vec<Row>, query: Option<&KeyQuery>, rule_name: Option<&str>) -> Vec<String> {
    let Some(i) = rows.first().and_then(key_column) else {
        return Vec::new();
    };
    // The `_key` column decides how its own values are named: the bytes of a `binary`-family
    // column have no text but their hex (see [`docs::key_is_hex_column`]), which is the same
    // text the engine marks a binary key with and binds back through `UNHEX(?)`.
    let hex = rows
        .first()
        .map(|r| docs::key_is_hex_column(r.columns_ref().get(i)))
        .unwrap_or(false);
    let mut bad = 0;
    let keys: Vec<String> = rows
        .into_iter()
        .filter_map(|mut r| r.take::<My, _>(i).and_then(|v| docs::key_text(&v, hex)))
        .filter(|k| {
            let ok = crate::template::valid_key(k);
            bad += usize::from(!ok && !k.is_empty());
            ok
        })
        .collect();
    if bad > 0 {
        match (query, rule_name) {
            (Some(q), _) => tracing::warn!(
                "{} keys_sql: {bad} `_key` values hold control characters and are ignored; \
                 use a one-line text key or repair the key template",
                q.trigger_label()
            ),
            (None, Some(name)) => tracing::warn!(
                "rule {name} snapshot_keys_sql: {bad} `_key` values hold control characters and are \
                 ignored; use a one-line text key or repair the key template"
            ),
            _ => tracing::warn!(
                "{bad} `_key` values hold control characters and are ignored; use a one-line text \
                 key or repair the key template"
            ),
        }
    }
    keys
}

/// Runs the key queries of a flush; returns the keys they found. Takes the queries by
/// reference so callers holding `(id, query)` pairs pass the payloads without cloning them.
pub async fn resolve_keys<'a>(
    env: &Env,
    queries: impl IntoIterator<Item = &'a KeyQuery>,
) -> Result<Vec<String>> {
    // Futures collected first: closures inside stream combinators trip `Send` inference.
    let futs: Vec<_> = queries
        .into_iter()
        .map(|q| async move {
            let conn =
                query_conn(&env.query, "a trigger's `keys_sql`", env.statement_timeout).await?;
            let params: Vec<My> = q.params.iter().map(to_param).collect();
            // The statement itself is under the liveness rule, not just its checkout: this is the
            // query the configuration defines, and the one a held query role can hold open with no
            // answer and no error of its own.
            let rows: Vec<Row> = query_io(env, "a trigger's `keys_sql`", async move {
                let mut conn = conn;
                #[cfg(test)]
                env.key_sql_executions.fetch_add(1, Ordering::Relaxed);
                conn.exec(&*q.sql, Params::Positional(params))
                    .await
                    .with_context(|| format!("{} keys_sql", q.trigger_label()))
            })
            .await?;
            env.note_query_answered();
            Ok::<_, anyhow::Error>(keys_of(rows, Some(q), None))
        })
        .collect();
    let lists: Vec<Vec<String>> = stream::iter(futs).buffer_unordered(8).try_collect().await?;
    Ok(lists.into_iter().flatten().collect())
}

const SELECT_CHUNK: usize = 1000;

/// Parameter count for `n` keys: the next power of two (at most 1024), so a select is prepared
/// in at most 11 shapes; the extra slots repeat the last key, harmless inside `IN (…)`.
fn padded(n: usize) -> usize {
    n.max(1).next_power_of_two().min(1024).max(n)
}

/// Documents for `keys`: every select runs concurrently on its own connection.
///
/// `keys_hex` says these keys are the hex text of a `binary`-family column, as the route that
/// marked them answered (see [`crate::rows::Layout::key_is_hex`]): every `:keys` parameter then
/// goes out as [`lazyview::catalog::HEX_PARAM`], so the user's `WHERE code IN (:keys)` matches the
/// binary column the key came from. The bytes travel as ASCII hex, which no character set can
/// shorten or mangle on the way (lazyview #394 measured what binding them as text costs on
/// MariaDB); the `_key` the statement answers is read back as hex text too, by its own column's
/// type ([`docs::key_is_hex_column`]), so it is the key this flush is firing.
pub async fn load_docs(
    env: &Env,
    rule: &Rule,
    keys: &[String],
    keys_hex: bool,
) -> Result<Vec<Doc>> {
    if rule.selects.is_empty() {
        return Ok(keys
            .iter()
            .map(|k| Doc {
                key: k.clone(),
                doc: json!({}),
                delete: false,
            })
            .collect());
    }
    let mut out = Vec::with_capacity(keys.len());
    for chunk in keys.chunks(SELECT_CHUNK) {
        let n = padded(chunk.len());
        let params: Vec<My> = (0..n)
            .map(|i| My::Bytes(chunk[i.min(chunk.len() - 1)].clone().into_bytes()))
            .collect();
        let futs: Vec<_> = rule
            .selects
            .iter()
            .map(|s| {
                // The chunk's parameters are read by every select of the chunk and never
                // written, so they are shared (a borrowed `params`, moved into each future as
                // a reference) rather than cloned per select: what each select does need as its
                // own `Vec` is the positional list below, which `Params::Positional` owns.
                let params = &params;
                let select_name = s.name.clone();
                async move {
                    // Each `:keys` becomes `n` parameters — of the bytes themselves when the
                    // rule's keys are hex (see [`load_docs`]).
                    let expanded = rule.templates.expanded_select(&s.name, &s.sql, n, keys_hex);
                    let sql = expanded.sql.clone();
                    let slots = expanded.slots;
                    let conn = query_conn(&env.query, "a document `select`", env.statement_timeout)
                        .await?;
                    let name = select_name.clone();
                    // `prep` and `exec` together are one statement's round trip, so they go under
                    // the liveness rule as one: a select the configuration wrote is exactly the
                    // thing a held query role can hold open with no answer, and the columns it
                    // answers with are read here, beside it.
                    let (plan, rows) = query_io(env, "a document `select`", async move {
                        let mut conn = conn;
                        let stmt = conn
                            .prep(sql.as_ref())
                            .await
                            .with_context(|| name.clone())?;
                        // One materialization of the statement's columns, read both as names (the
                        // plan) and as `Column`s (the conversion): what they describe cannot change
                        // while the statement lives.
                        let cols = stmt.columns();
                        let names: Vec<String> =
                            cols.iter().map(|c| c.name_str().into_owned()).collect();
                        let plan = Plan::new(&names).with_context(|| name.clone())?;
                        let p = if slots == 0 {
                            Params::Empty
                        } else {
                            Params::Positional(params.iter().cycle().take(slots).cloned().collect())
                        };
                        let rows: Vec<Row> =
                            conn.exec(&stmt, p).await.with_context(|| name.clone())?;
                        let rows = rows
                            .into_iter()
                            .map(|r| {
                                // `mysql_common::Row::unwrap` panics only on a column that was
                                // `take()`n; nothing in lazywf takes values out of a row, so every
                                // value is present. Every column, `_key` included, goes through
                                // `to_json`: the bytes of a `binary`-family one render as their hex
                                // text by their own type ([`docs::key_is_hex_column`]), which is
                                // the key the flush holds (`HEX(col) AS _key` is text and stays
                                // text) — one column, one spelling, keys and documents alike.
                                r.unwrap()
                                    .into_iter()
                                    .enumerate()
                                    .map(|(i, v)| docs::to_json(v, cols.get(i)))
                                    .collect()
                            })
                            .collect();
                        Ok::<_, anyhow::Error>((plan, rows))
                    })
                    .await?;
                    env.note_query_answered();
                    Ok::<_, anyhow::Error>((select_name, plan, rows))
                }
            })
            .collect();
        let results: Vec<(String, Plan, Vec<Vec<Value>>)> =
            futures_util::future::try_join_all(futs).await?;
        let mut m = Merger::new(chunk);
        // Each select's rowset goes to the merger by value: it is the only reader left of it,
        // so the merger takes it instead of deep-cloning every value out of it.
        for (name, plan, rows) in results {
            m.add_named(&name, &plan, rows);
        }
        for w in m.warnings.iter().take(3) {
            tracing::warn!(rule = %rule.name(), "{w}");
        }
        out.extend(m.finish());
    }
    Ok(out)
}

/// Context for one action.
/// Context for one action: the roots a template may read — `keys`, `docs`, `rule`,
/// `target`, `vars`, `endpoint`, `reset`.
///
/// The entries are put into the map, not run through `json!`. `json!` of an expression that
/// is already a `Value` serialises it into a new one, so every entry below — and `docs`
/// above all, one owned `Value` per key — was deep-copied on its way in as well as on the
/// way out (the hot-path audit's finding 10). A context is a copy of the group's data
/// either way: the same group may render for several endpoints, and the flush still owes
/// its docs to the buffer. The saving is that it is copied once, not twice.
pub fn context(
    rule: &Rule,
    target: &Target,
    keys: &[String],
    docs: &[Doc],
    endpoint: &Value,
    reset: &Value,
) -> Value {
    let mut ctx = Map::new();
    ctx.insert(
        "keys".into(),
        Value::Array(keys.iter().map(|k| Value::String(k.clone())).collect()),
    );
    // The contract: `docs` is empty when the rule has no selects (the keys are the data).
    ctx.insert(
        "docs".into(),
        Value::Array(if rule.selects.is_empty() {
            Vec::new()
        } else {
            docs.iter().map(Doc::to_json).collect::<Vec<_>>()
        }),
    );
    ctx.insert("rule".into(), Value::String(rule.name().into()));
    ctx.insert("target".into(), target.ctx.clone());
    ctx.insert("vars".into(), Value::Object(rule.def.vars.clone()));
    ctx.insert("endpoint".into(), endpoint.clone());
    ctx.insert("reset".into(), reset.clone());
    Value::Object(ctx)
}

#[derive(Debug, Default)]
pub struct Fired {
    pub ok: u64,
    pub failed: u64,
    pub skipped: u64,
    pub keys_done: u64,
    /// Not confirmed for a transient reason (or not attempted): fire again.
    pub failed_keys: Vec<String>,
    /// Refused by the target on their own, with why.
    pub rejected: Vec<(String, String)>,
    pub error: Option<String>,
    /// The failure came from the target being unwell (transport, 5xx), not from this data.
    pub target_error: bool,
    pub select_time: Duration,
}

impl Fired {
    /// A job that ended without a result: all its keys stay pending.
    pub fn failed(keys: Vec<String>) -> Fired {
        Fired {
            error: Some("internal error (see the log)".into()),
            failed_keys: keys,
            ..Default::default()
        }
    }
}

/// Why an action did not go through.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Fail {
    /// The target or the way to it is unwell: everything waits.
    Transient,
    /// This action was refused (or could not be rendered): it may be its data.
    Rejected,
}

/// Sends one action (rendered per endpoint) to every endpoint, or to `only`.
async fn send_all(
    rule: &Rule,
    target: &Target,
    template: &str,
    keys: &[String],
    docs: &[Doc],
    reset: &Value,
    only: Option<usize>,
) -> Result<Sent, (anyhow::Error, Fail)> {
    let eps: Vec<usize> = match only {
        Some(e) => vec![e],
        None => (0..target.endpoints.len()).collect(),
    };
    let mut rendered = Vec::with_capacity(eps.len());
    for &i in &eps {
        let Some(ep) = target.endpoints.get(i) else {
            return Err((
                anyhow!("endpoint {i} of target `{}` is gone", target.def.name),
                Fail::Transient,
            ));
        };
        let ctx = context(rule, target, keys, docs, &ep.ctx, reset);
        let r = rule
            .templates
            .render(template, ctx)
            .map_err(|e| (e, Fail::Rejected))?;
        rendered.push((i, r));
    }
    let results =
        futures_util::future::join_all(rendered.iter().map(|(i, r)| target.send(*i, r))).await;
    let mut sent = Sent::Skipped;
    let mut transient = None;
    let mut rejected = None;
    for r in results {
        match r {
            Ok(Sent::Ok) => sent = Sent::Ok,
            Ok(Sent::Skipped) => {}
            Err(e) if crate::target::is_rejected(&e) => rejected = rejected.or(Some(e)),
            Err(e) => transient = transient.or(Some(e)),
        }
    }
    // A refusal is judged only once every endpoint has answered: an endpoint that is unavailable
    // may still accept the action, so it makes the failure transient (no strike for the key).
    match (transient, rejected) {
        (Some(e), _) => Err((e, Fail::Transient)),
        (None, Some(e)) => Err((e, Fail::Rejected)),
        (None, None) => Ok(sent),
    }
}

/// Sends `keys` as one action; a rejected action is split until the keys it fails on stand
/// alone (they go to `f.rejected`). `Err`: a transient failure; the keys not confirmed are in
/// `f.failed_keys` and nothing more should be sent now.
async fn send_group(
    rule: &Rule,
    target: &Target,
    template: &str,
    keys: &[String],
    docs: &[Doc],
    reset: &Value,
    only: Option<usize>,
    f: &mut Fired,
) -> Result<(), ()> {
    if target.reports_items() {
        return send_items_group(rule, target, template, keys, docs, reset, only, f).await;
    }
    let mut todo = vec![(0, keys.len())];
    while let Some((a, b)) = todo.pop() {
        if a == b {
            continue;
        }
        match send_all(
            rule,
            target,
            template,
            &keys[a..b],
            &docs[a..b],
            reset,
            only,
        )
        .await
        {
            Ok(s) => {
                if s == Sent::Ok {
                    f.ok += 1;
                } else {
                    f.skipped += 1;
                }
                f.keys_done += (b - a) as u64;
            }
            Err((e, Fail::Transient)) => {
                f.failed += 1;
                f.error = Some(format!("{e:#}"));
                f.target_error = true;
                f.failed_keys.extend(keys[a..b].iter().cloned());
                for (a, b) in todo {
                    f.failed_keys.extend(keys[a..b].iter().cloned());
                }
                return Err(());
            }
            Err((e, Fail::Rejected)) => {
                f.failed += 1;
                if f.error.is_none() {
                    f.error = Some(format!("{e:#}"));
                }
                if b - a == 1 {
                    f.rejected.push((keys[a].clone(), format!("{e:#}")));
                } else {
                    let mid = a + (b - a) / 2;
                    todo.push((mid, b));
                    todo.push((a, mid));
                }
            }
        }
    }
    Ok(())
}

/// One batch request for `keys`, answered per item (see [`Target::send_items`]).
async fn send_batch_items(
    rule: &Rule,
    target: &Target,
    template: &str,
    keys: &[String],
    docs: &[Doc],
    reset: &Value,
    only: Option<usize>,
) -> Result<Vec<Item>, (anyhow::Error, Fail)> {
    let ep = only.unwrap_or(0);
    let Some(endpoint) = target.endpoints.get(ep) else {
        return Err((
            anyhow!("endpoint {ep} of target `{}` is gone", target.def.name),
            Fail::Transient,
        ));
    };
    let ctx = context(rule, target, keys, docs, &endpoint.ctx, reset);
    let rendered = rule
        .templates
        .render(template, ctx)
        .map_err(|e| (e, Fail::Rejected))?;
    target.send_items(ep, &rendered, keys).await.map_err(|e| {
        let fail = if crate::target::is_rejected(&e) {
            Fail::Rejected
        } else {
            Fail::Transient
        };
        (e, fail)
    })
}

/// Books the answer of one batch request, item by item (`keys[i]` is item `i`). Confirmed items
/// are done, refused items go to `rejected`, items that may pass to `failed_keys`. Returns
/// whether some item may pass (the batches not yet sent then wait).
pub fn book_items(keys: &[String], items: Vec<Item>, f: &mut Fired) -> bool {
    let mut waiting = false;
    for (k, item) in keys.iter().zip(items) {
        match item {
            Item::Ok => f.keys_done += 1,
            Item::Rejected(why) => {
                f.failed += 1;
                if f.error.is_none() {
                    f.error = Some(why.clone());
                }
                f.rejected.push((k.clone(), why));
            }
            Item::Transient(why) => {
                f.failed += 1;
                f.error = Some(why);
                f.target_error = true;
                f.failed_keys.push(k.clone());
                waiting = true;
            }
        }
    }
    waiting
}

/// [`send_group`] for a target that answers per item. A confirmed item is done (`keys_done`);
/// a refused one goes to `rejected` (strikes, no bisect: the service said which one it is);
/// one that may pass again goes to `failed_keys`, and the batches not yet sent wait with it.
/// A whole-request refusal is bisected, as in `send_group`. Keys of a batch are never sent
/// again once their item was confirmed.
async fn send_items_group(
    rule: &Rule,
    target: &Target,
    template: &str,
    keys: &[String],
    docs: &[Doc],
    reset: &Value,
    only: Option<usize>,
    f: &mut Fired,
) -> Result<(), ()> {
    let mut todo = vec![(0, keys.len())];
    while let Some((a, b)) = todo.pop() {
        if a == b {
            continue;
        }
        let result = send_batch_items(
            rule,
            target,
            template,
            &keys[a..b],
            &docs[a..b],
            reset,
            only,
        )
        .await;
        // Never let `book_items` zip a short or long answer: a positional
        // mismatch is a transient failure of the whole request, before booking.
        let result = match result {
            Ok(items) if items.len() != b - a => Err((
                anyhow!(
                    "the target returned {} item results for {} keys; the whole request is transient",
                    items.len(),
                    b - a
                ),
                Fail::Transient,
            )),
            result => result,
        };
        match result {
            Ok(items) => {
                f.ok += 1;
                if book_items(&keys[a..b], items, f) {
                    return Err(());
                }
            }
            Err((e, Fail::Transient)) => {
                f.failed += 1;
                f.error = Some(format!("{e:#}"));
                f.target_error = true;
                f.failed_keys.extend(keys[a..b].iter().cloned());
                for (a, b) in todo {
                    f.failed_keys.extend(keys[a..b].iter().cloned());
                }
                return Err(());
            }
            Err((e, Fail::Rejected)) => {
                f.failed += 1;
                if f.error.is_none() {
                    f.error = Some(format!("{e:#}"));
                }
                if b - a == 1 {
                    f.rejected.push((keys[a].clone(), format!("{e:#}")));
                } else {
                    let mid = a + (b - a) / 2;
                    todo.push((mid, b));
                    todo.push((a, mid));
                }
            }
        }
    }
    Ok(())
}

/// Splits a group so each rendered action stays within `batch_max_bytes` (the kind's own
/// limit when the rule sets none).
fn split_by_bytes(
    rule: &Rule,
    target: &Target,
    template: &str,
    keys: &[String],
    docs: &[Doc],
    reset: &Value,
) -> Result<Vec<(usize, usize)>> {
    let Some(max) = rule.def.batch_max_bytes.or(target.batch_bytes_limit()) else {
        return Ok(vec![(0, keys.len())]);
    };
    let ep = target
        .endpoints
        .first()
        .map(|e| e.ctx.clone())
        .unwrap_or(Value::Null);
    let mut out = Vec::new();
    let mut todo = vec![(0, keys.len())];
    while let Some((a, b)) = todo.pop() {
        let len = rule
            .templates
            .render(
                template,
                context(rule, target, &keys[a..b], &docs[a..b], &ep, reset),
            )?
            .len();
        if len <= max || b - a <= 1 {
            out.push((a, b));
        } else {
            let mid = a + (b - a) / 2;
            todo.push((mid, b));
            todo.push((a, mid));
        }
    }
    Ok(out)
}

/// Sends the actions for `keys` with their documents (one per key, or in byte-limited
/// groups), to every endpoint or to `only`.
async fn fire_docs(
    env: &Env,
    rule: &Rule,
    target: &Target,
    keys: &[String],
    docs: &[Doc],
    template: &str,
    reset: &Value,
    only: Option<usize>,
    f: &mut Fired,
) -> Result<(), ()> {
    match rule.def.fire_per {
        FirePer::Key => {
            // Concurrently, each key on its own.
            let futs: Vec<_> = keys
                .iter()
                .zip(docs)
                .map(|(k, d)| async move {
                    let mut one = Fired::default();
                    let r = send_group(
                        rule,
                        target,
                        template,
                        std::slice::from_ref(k),
                        std::slice::from_ref(d),
                        reset,
                        only,
                        &mut one,
                    )
                    .await;
                    (one, r)
                })
                .collect();
            let results: Vec<(Fired, Result<(), ()>)> = stream::iter(futs)
                .buffer_unordered(env.send_concurrency)
                .collect()
                .await;
            let mut res = Ok(());
            for (one, r) in results {
                f.ok += one.ok;
                f.skipped += one.skipped;
                f.failed += one.failed;
                f.keys_done += one.keys_done;
                f.failed_keys.extend(one.failed_keys);
                f.rejected.extend(one.rejected);
                if one.target_error {
                    f.target_error = true;
                    f.error = one.error;
                } else if f.error.is_none() {
                    f.error = one.error;
                }
                res = res.and(r);
            }
            res
        }
        FirePer::Batch => {
            let parts = match split_by_bytes(rule, target, template, keys, docs, reset) {
                Ok(p) => p,
                Err(e) => {
                    f.error = Some(format!("{e:#}"));
                    f.failed_keys.extend(keys.iter().cloned());
                    return Err(());
                }
            };
            for (n, (a, b)) in parts.iter().enumerate() {
                if send_group(
                    rule,
                    target,
                    template,
                    &keys[*a..*b],
                    &docs[*a..*b],
                    reset,
                    only,
                    f,
                )
                .await
                .is_err()
                {
                    for (a, b) in &parts[n + 1..] {
                        f.failed_keys.extend(keys[*a..*b].iter().cloned());
                    }
                    return Err(());
                }
            }
            Ok(())
        }
    }
}

/// Reads the documents for `keys` and fires them, group by group. A transient failure stops
/// it; the keys not confirmed are in `failed_keys`, the refused ones in `rejected`.
///
/// The keys are borrowed: one group is a slice of the caller's list, so a flush that goes
/// out well copies no key on its way through here (the audit's finding 11, the keys half).
/// What fails does copy — a key that comes back in `failed_keys` becomes the caller's own,
/// which is the same hand-over every other failure path in this file makes.
pub async fn fire_keys(
    env: &Env,
    rule: &Rule,
    keys: &[String],
    template: &str,
    reset: Value,
    docs_override: Option<Vec<Doc>>,
    // Whether these keys name themselves as the hex text of a `binary`-family column: the route
    // that marked them answers for a flush (the engine's `Buffer::keys_hex`) and the rule's own
    // statements answer for the keys of a reset step, which no route marked (see
    // [`Rule::keys_hex`]). Every `:keys` of this call binds that one way (see [`load_docs`]).
    keys_hex: bool,
) -> Fired {
    let mut f = Fired::default();
    let Some(target) = rule.target.clone() else {
        f.error = Some(rule.error.clone().unwrap_or_else(|| "no target".into()));
        f.failed_keys = keys.to_vec();
        return f;
    };
    if let Some(e) = &rule.error {
        f.error = Some(e.clone());
        f.failed_keys = keys.to_vec();
        return f;
    }
    let group = rule.group_size().max(1);
    let mut overrides = docs_override.map(|d| {
        d.into_iter()
            .map(|d| (d.key.clone(), d))
            .collect::<HashMap<_, _>>()
    });
    // Groups are taken from the front of the list, so `waiting` is the keys a stop leaves
    // behind. The old `Vec<Vec<String>>` existed only so a failed group could be moved into
    // `failed_keys`; the two arms below clone instead, on a path that already clones
    // everything else it reports.
    let mut rest = keys;
    while !rest.is_empty() {
        let (unit, waiting) = rest.split_at(group.min(rest.len()));
        let t0 = Instant::now();
        let docs = match &mut overrides {
            Some(o) => Ok(unit
                .iter()
                .map(|k| {
                    o.remove(k).unwrap_or(Doc {
                        key: k.clone(),
                        doc: json!({}),
                        delete: true,
                    })
                })
                .collect()),
            None => load_docs(env, rule, unit, keys_hex).await,
        };
        f.select_time += t0.elapsed();
        let docs: Vec<Doc> = match docs {
            Ok(d) => d,
            Err(e) => {
                // This group never went out and no later one will: all of them wait.
                f.error = Some(format!("{e:#}"));
                f.failed_keys.extend(rest.iter().cloned());
                return f;
            }
        };
        if fire_docs(
            env, rule, &target, unit, &docs, template, &reset, None, &mut f,
        )
        .await
        .is_err()
        {
            // `fire_docs` accounted for this group's keys; the groups behind it wait
            // unattempted, which is what the not-yet-taken chunks used to be.
            f.failed_keys.extend(waiting.iter().cloned());
            break;
        }
        rest = waiting;
    }
    f
}

/// A single action without keys (a `once` reset step).
pub async fn fire_once(rule: &Rule, template: &str, reset: Value) -> Fired {
    let mut f = Fired::default();
    let target = match (&rule.target, &rule.error) {
        (Some(t), None) => t.clone(),
        (_, e) => {
            f.error = Some(e.clone().unwrap_or_else(|| "no target".into()));
            return f;
        }
    };
    match send_all(rule, &target, template, &[], &[], &reset, None).await {
        Ok(Sent::Ok) => f.ok = 1,
        Ok(Sent::Skipped) => f.skipped = 1,
        Err((e, fail)) => {
            f.failed = 1;
            f.error = Some(format!("{e:#}"));
            f.target_error = fail == Fail::Transient;
        }
    }
    f
}

/// Every key, from `snapshot_keys_sql`.
pub async fn snapshot_keys(env: &Env, rule: &Rule) -> Result<IdSet> {
    let q = rule
        .def
        .snapshot_keys_sql
        .as_deref()
        .ok_or_else(|| anyhow!("the rule has no snapshot_keys_sql"))?;
    let mut conn = env.query.get_conn().await?;
    let rows: Vec<Row> = conn.exec(q, ()).await.context("snapshot_keys_sql")?;
    Ok(text_set(
        keys_of(rows, None, Some(rule.name()))
            .iter()
            .map(String::as_str),
    ))
}

const MAX_PAGES: usize = 1_000_000;

/// Stray candidates per endpoint for reset step `step`: the target's keys (paged with the
/// step's `list_template`) that the snapshot, read after the listing, does not have.
pub async fn list_strays(env: &Env, rule: &Rule, step: usize) -> Result<Vec<IdSet>> {
    let target = rule
        .target
        .clone()
        .ok_or_else(|| anyhow!(rule.error.clone().unwrap_or_else(|| "no target".into())))?;
    if let Some(e) = &rule.error {
        bail!("{e}");
    }
    let s = rule
        .step(step)
        .ok_or_else(|| anyhow!("no reset step {step}"))?;
    let StepKind::Stray { keys, next, .. } = &s.kind else {
        bail!("reset step {step} is not a stray step");
    };
    let mut exprs = vec![keys.as_str()];
    exprs.extend(next.as_deref());
    let read = crate::response::Values::new(&exprs)?;
    let mut listed: Vec<IdSet> = Vec::new();
    for (i, ep) in target.endpoints.iter().enumerate() {
        let mut listed_keys = IdSet::default();
        let mut cursor = Value::Null;
        for page in 0..MAX_PAGES {
            let reset = json!({"step": s.name, "keys": [], "next": cursor, "page": page});
            let ctx = context(rule, &target, &[], &[], &ep.ctx, &reset);
            let req = rule.templates.render(&rule::list_template(step), ctx)?;
            let resp = target
                .fetch(i, &req, read.uses)
                .await
                .with_context(|| format!("listing page {page}"))?;
            let mut got = read
                .eval(&env.query, &resp)
                .await
                .with_context(|| format!("listing page {page}: `keys` / `next`"))?
                .into_iter();
            let page_keys: Vec<String> = match got.next().unwrap_or(Value::Null) {
                Value::Array(a) => a.iter().map(crate::template::text).collect(),
                Value::Null => Vec::new(),
                one => vec![crate::template::text(&one)],
            };
            let fresh = page_keys
                .iter()
                .filter(|k| crate::template::valid_key(k))
                .filter(|k| listed_keys.insert(Key::from_text(k)))
                .count();
            if next.is_none() {
                break;
            }
            let nv = got.next().unwrap_or(Value::Null);
            // HTTP: a page without new keys ends the listing (a scroll keeps its cursor, so an
            // unchanged cursor proves nothing). Redis SCAN pages may be empty mid-way: there the
            // cursor decides (`0` ends it).
            let done = nv.is_null()
                || nv == json!(0)
                || nv == json!("0")
                || if target.is_http() {
                    fresh == 0
                } else {
                    nv == cursor
                };
            if done {
                break;
            }
            cursor = nv;
        }
        listed.push(listed_keys);
    }
    // Read after the listing: a key created meanwhile is in the snapshot, not a stray.
    let snapshot = snapshot_keys(env, rule).await?;
    Ok(listed
        .iter()
        .map(|l| {
            let mut kept = IdSet::default();
            for k in l.to_keys() {
                if !snapshot.contains(&k) {
                    kept.insert(k);
                }
            }
            kept
        })
        .collect())
}

/// Fires deletes for stray `keys` on endpoint `ep` only.
pub async fn fire_strays(env: &Env, rule: &Rule, step: usize, ep: usize, keys: &[String]) -> Fired {
    let mut f = Fired::default();
    let target = match (&rule.target, &rule.error) {
        (Some(t), None) => t.clone(),
        (_, e) => {
            f.error = Some(e.clone().unwrap_or_else(|| "no target".into()));
            f.failed_keys = keys.to_vec();
            return f;
        }
    };
    if ep >= target.endpoints.len() {
        f.error = Some(format!(
            "endpoint {ep} of target `{}` is gone",
            target.def.name
        ));
        f.failed_keys = keys.to_vec();
        return f;
    }
    let name = rule.step(step).map(|s| s.name.clone()).unwrap_or_default();
    let template = rule.step_action(step);
    let group = rule.group_size().max(1);
    // Groups as slices (see `fire_keys`): a step that sends every group copies no key, and
    // the one that stops copies the groups behind it, which is what the owned chunks were
    // kept for.
    let mut rest = keys;
    while !rest.is_empty() {
        let (unit, waiting) = rest.split_at(group.min(rest.len()));
        let docs: Vec<Doc> = unit
            .iter()
            .map(|k| Doc {
                key: k.clone(),
                doc: json!({}),
                delete: true,
            })
            .collect();
        let reset = json!({"step": name, "keys": unit});
        if fire_docs(
            env,
            rule,
            &target,
            unit,
            &docs,
            &template,
            &reset,
            Some(ep),
            &mut f,
        )
        .await
        .is_err()
        {
            f.failed_keys.extend(waiting.iter().cloned());
            break;
        }
        rest = waiting;
    }
    f
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn padding() {
        assert_eq!(padded(1), 1);
        assert_eq!(padded(3), 4);
        assert_eq!(padded(1000), 1024);
        assert_eq!(padded(1024), 1024);
    }
    fn at(file: &str, pos: u64) -> Position {
        Position {
            file: file.into(),
            pos,
        }
    }

    #[test]
    fn commit_fence_only_on_mysql_when_ordered() {
        // MySQL / Percona (the MySQL family) with binlog_order_commits ON: the commit fence.
        assert_eq!(path(Flavor::MySql, Probe::Ordered), Path::Commit);
        assert_eq!(path(Flavor::Percona, Probe::Ordered), Path::Commit);
        // Not ordered, or the probe failed: the delay.
        assert_eq!(path(Flavor::MySql, Probe::Unordered), Path::Delay);
        assert_eq!(path(Flavor::MySql, Probe::Failed), Path::Delay);
        assert_eq!(path(Flavor::Percona, Probe::Unordered), Path::Delay);
        // MariaDB keeps its snapshot position and its delay; it never writes the fence.
        assert_eq!(path(Flavor::MariaDb, Probe::Ordered), Path::Delay);
        assert_eq!(path(Flavor::MariaDb, Probe::Unordered), Path::Delay);
        assert_eq!(path(Flavor::MariaDb, Probe::Failed), Path::Delay);
    }

    #[test]
    fn only_a_watermark_flavor_waits_on_the_snapshot_position() {
        // What `fence` asks before the consistent-snapshot wait. The flavor answers it
        // (`Flavor::snapshot_position_is_watermark`, lazyview's own): MariaDB's
        // `binlog_snapshot_%` names the point of the stream its snapshot reads as of, so waiting
        // for it to reach the boundary is an exact fence.
        assert!(Flavor::MariaDb.snapshot_position_is_watermark());
        // The MySQL family's pair is the raw binlog WRITE position (Percona Server 8.4 with GTIDs
        // off: it had advanced past an in-flight update whose row the snapshot still read as old),
        // so `fence` must not wait on it: the GTID wait or the commit fence fences these flavors.
        assert!(!Flavor::MySql.snapshot_position_is_watermark());
        assert!(!Flavor::Percona.snapshot_position_is_watermark());
    }

    #[test]
    fn one_write_per_boundary() {
        let a = at("binlog.000001", 100);
        let b = at("binlog.000001", 200);
        assert!(!already_fenced(&None, &a));
        assert!(already_fenced(&Some(a.clone()), &a));
        // A new boundary (a later flush) needs its own write.
        assert!(!already_fenced(&Some(a), &b));
        assert!(!already_fenced(&Some(b.clone()), &at("binlog.000002", 200)));
    }

    #[test]
    fn probe_is_remembered_per_connection() {
        let mut memo = HashMap::new();
        assert_eq!(probe_cached(&memo, 7), None);
        probe_remember(&mut memo, 7, Probe::Ordered);
        probe_remember(&mut memo, 8, Probe::Unordered);
        assert_eq!(probe_cached(&memo, 7), Some(Probe::Ordered));
        assert_eq!(probe_cached(&memo, 8), Some(Probe::Unordered));
        // A reconnect is a new connection id: it is probed again.
        assert_eq!(probe_cached(&memo, 9), None);
    }

    #[test]
    fn probe_memo_starts_over_when_full() {
        let mut memo = HashMap::new();
        for id in 0..PROBE_MEMO_MAX as u32 {
            probe_remember(&mut memo, id, Probe::Ordered);
        }
        assert_eq!(memo.len(), PROBE_MEMO_MAX);
        // Re-remembering a known id does not clear the memo.
        probe_remember(&mut memo, 0, Probe::Ordered);
        assert_eq!(memo.len(), PROBE_MEMO_MAX);
        probe_remember(&mut memo, 1000, Probe::Failed);
        assert_eq!(memo.len(), 1);
        assert_eq!(probe_cached(&memo, 1000), Some(Probe::Failed));
    }

    #[test]
    fn fence_create_denied_gets_lazywf_setup_advice() {
        let server = mysql_async::Error::Server(mysql_async::ServerError {
            code: 1142,
            message: "CREATE command denied to user 'x'@'host' for table 'db'.'t'".into(),
            state: "42000".into(),
        });
        let err = anyhow::Error::from(server).context(fence::CreateDenied {
            table: "lazy_wire_fire_fence",
        });
        let advice = fence_setup_advice(&err).expect("the typed refusal carries advice");
        assert!(advice.contains("CREATE"), "{advice}");
        assert!(advice.contains("DSN schema"), "{advice}");
        assert!(advice.contains("lazy_wire_fire_fence"), "{advice}");
        assert!(!advice.contains("lazyview setup"), "{advice}");
    }

    #[test]
    fn other_fence_errors_do_not_get_create_advice() {
        let err = anyhow!("probe failed");
        assert_eq!(fence_setup_advice(&err), None);
    }

    #[test]
    fn each_cause_warns_once() {
        let flag = AtomicBool::new(false);
        assert!(warn_once(&flag));
        assert!(!warn_once(&flag));
        assert!(!warn_once(&flag));
    }
}

#[cfg(test)]
#[path = "tests/action_keyquery_tests.rs"]
mod keyquery_tests;

#[cfg(test)]
#[path = "tests/loaddocs_chunk_tests.rs"]
mod loaddocs_tests;

#[cfg(test)]
#[path = "tests/flush_keys_alloc_tests.rs"]
mod flush_keys_alloc_tests;

#[cfg(test)]
#[path = "tests/context_build_alloc_tests.rs"]
mod context_build_alloc_tests;
