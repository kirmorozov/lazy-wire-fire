//! The engine: one task reads the binlog, marks keys per rule in memory, fires due rules and
//! advances each rule's position once its actions met `expect`.
//!
//! * **Marks** of a transaction are collected while its rows arrive and applied at its commit
//!   (XA: at `XA COMMIT`), so nothing uncommitted is ever an input.
//! * **One lane per rule:** a flush or a reset batch at a time, so what is read last is sent
//!   last. Rules (and targets) do not wait for each other.
//! * **Flush:** when no key was marked for `debounce_ms`, or the oldest key waited
//!   `max_delay_ms`. The buffer is taken whole; keys marked meanwhile fire again afterwards.
//! * **Positions:** a rule's position is the start of its oldest unconfirmed mark (or where the
//!   stream is). The stream resumes from the lowest one; rules ahead skip what they confirmed.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::hash::{Hash, Hasher};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::{anyhow, Context, Result};
use indexmap::{IndexMap, IndexSet};
use mysql_async::binlog::events::Event;
use mysql_async::binlog::row::BinlogRow;
use mysql_async::binlog::value::BinlogValue;
use mysql_async::prelude::*;
use mysql_async::{Conn, Opts, OptsBuilder, Pool, PoolConstraints, PoolOpts, Value as My};
use serde_json::{json, Map, Value};
use tokio::sync::{mpsc, watch};
use tracing::{debug, info, warn};

use crate::action::{self, Env, FenceSpec, Fired, KeyQuery};
use crate::config::Config;
use crate::filters::{self, Role};
use crate::health::Health;
use crate::keyspace::{op_text, text_set, IdSets, KeySpaces};
use crate::lock;
use crate::metrics::{FlushOutcome, Metrics, PairHandle, RuleHandle};
use crate::model::{self, On, RuleDef, StepKind, TargetDef, TriggerDef};
use crate::rows::{table_map_names, Catalog, Image, ImageMap, Layout, LayoutMismatch, MapFacts};
use crate::rule::{self, KeyTemplate, Rule};
use crate::status::{self, Saved, INSTANCE_ROW};
use crate::target::Target;
use crate::template;
use lazyview::analyze;
use lazyview::binlog::{self, BinlogReader, DecodedRows};
use lazyview::dedup::{buffer, key};
use lazyview::fence;
use lazyview::otel;
use lazyview::source::{self, liveness::Liveness, Flavor, Item, Position, RowsKind};

const BINLOG_CONNECT_TIMEOUT: Duration = Duration::from_secs(60);
/// An XA transaction prepared longer ago stops holding the saved position back.
const XA_PIN_MAX: Duration = Duration::from_secs(3600);
/// Tables created `LIKE` another that are remembered at most (online schema changes in flight).
const MAX_SHADOWS: usize = 1000;
/// Tables the statement-format DML warning ([`Engine::note_statement_dml`]) rate limits at
/// most. Its key is a name the source states, so unlike lazyview's map (bounded by the tables
/// whose sessions twist `binlog_format`) this one needs a hard ceiling: a session can name a
/// new table in every statement, and the engine's memory must not follow it.
const MAX_STMT_DML_TABLES: usize = 1000;
/// Minimum time between the WARN lines of one table in [`Engine::note_statement_dml`]: a bulk
/// job in statement format is one event per statement, so one line per table per interval
/// carries the count of the rest.
const STMT_DML_LOG_INTERVAL: Duration = Duration::from_secs(60);
const RETRY_FIRST: Duration = Duration::from_millis(500);
/// The stream loop's reconnect ladder: the pause after a round that did not recover, doubled per
/// round up to the cap. A round that ends on a position the server cannot serve (a 1236 that keeps
/// it) or on bytes this build cannot decode walks it until the position moves, while a round that
/// delivered reconnects after [`STREAM_FAST_PATH`].
const STREAM_BACKOFF_FIRST: Duration = Duration::from_millis(500);
const STREAM_BACKOFF_MAX: Duration = Duration::from_secs(5);
const STREAM_FAST_PATH: Duration = Duration::from_millis(200);

/// The per-statement bound on the control connection ([`ctl`]). Every control statement is
/// small — a probe, a `GET_LOCK`/`IS_USED_LOCK`, one status UPSERT per rule, a read of the
/// three config tables — so one that outlives this is not slow, it is stuck: a half-open
/// session the kernel has not given up on, or a statement parked behind another session's
/// lock on `lazy_wire_fire_status` or the rule table. The mysql_async options carry no read
/// timeout (`tcp_keepalive` cannot see a server that answers TCP but not the query), so
/// without this bound the await hangs the stream loop, which runs it inline. 10 s matches the
/// reconnect budgets around it (`connect_wait`'s and `heal_control`'s connects, the binlog
/// filter probe); a statement that legitimately needs longer fails transiently and is retried
/// by the heal path — no position is ever advanced on a timed-out write.
pub(crate) const CONTROL_STATEMENT_TIMEOUT: Duration = Duration::from_secs(10);
/// The short bound for each connection disconnect and for the runtime's final task drain during
/// process exit. The binary uses the same value as the engine.
pub const EXIT_TIMEOUT: Duration = Duration::from_secs(2);
/// While the control connection is known-stalled, [`Engine::housekeeping`] retries a
/// replacement at this cadence instead of per tick, so a held connection costs one bounded
/// connect per retry and the stream loop keeps beating between them.
const CONTROL_RETRY_WAIT: Duration = Duration::from_secs(5);
/// How long the heal path lets the server hold its `GET_LOCK` answer while it waits for the
/// lock (see [`lock::reacquire`]): the session this node just closed owns the lock until the
/// server notices, and that is normally milliseconds but must not be raced. Well inside
/// [`CONTROL_STATEMENT_TIMEOUT`], which bounds the statement around it.
const CONTROL_LOCK_WAIT: Duration = Duration::from_secs(5);
/// A lock this node cannot take at all belongs to a live peer, and a node whose place is taken
/// must say so and stop — and the heal path says so at once when the server's holder is not this
/// node's own session (see [`lock::holder`]). This many refusals whose holder proves nothing
/// (the lock read as free, or the holder could not be read) are tolerated first, each one having
/// already waited [`CONTROL_LOCK_WAIT`]: enough for a server slow to reap the session it is
/// replacing, and a bound on how long a node may stream without a confirmed lock. The count
/// takes EVERY refusal that names no peer, including the one whose holder is this node's own
/// closing session: that answer is not fatal at once (it names no peer, and the wait for the
/// server to finish with a session of our own is bounded by the server's own read timeout), but
/// it is also exactly the answer a peer gives when it holds the lock under the very id this node
/// recorded — ids start again after a server restart — and the budget is what makes that
/// unprovable case finite (see [`unproven_refusal_is_final`]).
const CONTROL_LOCK_DENIES: u32 = 3;

/// A control-connection statement that did not answer within [`CONTROL_STATEMENT_TIMEOUT`].
/// A transient control-connection error like a broken one (the heal path replaces the
/// connection), except that the connection is not trusted for further statements meanwhile:
/// the abandoned statement may leave its answer unread on the socket (mysql_async cleans a
/// dropped result on next use, which under the same fault would hang on the drain — bounded
/// by this very timeout, but the heal path is the point). `Engine::control_stalled` carries
/// that fact; `heal_control` insists on replacing the connection while it stands.
#[derive(Debug)]
pub(crate) struct ControlStalled(&'static str);

impl std::fmt::Display for ControlStalled {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "control statement `{}` did not answer within {CONTROL_STATEMENT_TIMEOUT:?}",
            self.0
        )
    }
}

impl std::error::Error for ControlStalled {}

/// A flush that must not fire yet: the control plane is not trusted (see [`ControlStalled`]) or
/// the heal path has not confirmed this node holds the instance lock (`Engine::lock_unconfirmed`)
/// — the two are separate facts, and either one is enough. It needs its own error because the
/// fence does not ride the control connection — `action::fence` takes a pool connection — so a
/// fence *could* answer in that window, and firing on it would be firing without a confirmed
/// lock, which is the one thing the instance lock exists to prevent. The keys stay buffered and
/// no position moves, exactly as for a fence that does not answer.
#[derive(Debug)]
struct FlushParked;

impl std::fmt::Display for FlushParked {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        // Deliberately without the words "instance lock": housekeeping reads that phrase as
        // "we lost our place" and exits on it (see `persist`), and this error says the
        // opposite — the node is holding still until the heal path proves otherwise.
        f.write_str(
            "the control connection is stalled: firing waits for the heal path to confirm \
             this node still holds the lock",
        )
    }
}

impl std::error::Error for FlushParked {}

/// Whether a flush may fire now: the control plane is trusted **and** the instance lock is
/// confirmed. Either fact alone is enough to hold the keys back — the fence rides a pool
/// connection, so it can answer for a node that has neither (see [`FlushParked`]).
fn may_fire(control_stalled: bool, lock_unconfirmed: bool) -> bool {
    !control_stalled && !lock_unconfirmed
}

/// What [`Engine::drive_while`] returned from waiting on an outside action while the engine keeps
/// working: see that method. `Done` carries the action's output; `Shutdown` means a stop was asked
/// (the action future was dropped); `Expired` means the wait's own bound passed with the action
/// still pending (the connect's 60 s, or the idle gap's `d`).
enum Drive<T> {
    Done(T),
    Shutdown,
    Expired,
}

/// The two facts that hold a flush back, in the shared form the spawned jobs read: `control_stalled`
/// (a control statement timed out — see [`ControlStalled`]) and `lock_unconfirmed` (the heal path
/// replaced the lock's owner without yet taking it back). `Engine` owns the one `Arc` and writes it
/// where a flag changes — a `ctl` timeout sets `control_stalled`, `heal_control`/`take_control_lock`
/// settle both — and `flush_job` reads it at the last point before its first send (E-2). A plain
/// `bool` on the engine could not close that window: the job runs on another task, so a flag set
/// after the job was spawned must still be visible to it, hence atomics rather than the spawn-time
/// copy `flush_job`'s before-the-fence arm reads.
#[derive(Debug, Default)]
pub(crate) struct FireGate {
    /// Written by `ctl`/`ctl_my` on a control-statement timeout, cleared by `heal_control`.
    control_stalled: AtomicBool,
    /// Set by `heal_control` when it replaces the connection that owned the lock, cleared by the
    /// `take_control_lock` that succeeds.
    lock_unconfirmed: AtomicBool,
}

impl FireGate {
    /// Whether a flush must hold its keys back right now: either fact alone is enough (see
    /// [`may_fire`]). `flush_job` calls this once per flush at the send point — a couple of relaxed
    /// loads, never per key — and no flush allocates to ask it.
    fn parked(&self) -> bool {
        !may_fire(
            self.control_stalled.load(Ordering::Relaxed),
            self.lock_unconfirmed.load(Ordering::Relaxed),
        )
    }
}

/// Whether a refused take of the instance lock was refused by a **peer**: the server names a
/// holder and it is not the session this node was using. Anything else is not proof of a
/// takeover and must not kill the node — no holder at all (the lock is free this instant, so the
/// next take should get it), or no recorded id of our own to compare with. Those are retried,
/// parked, and only [`CONTROL_LOCK_DENIES`] of them become the fatal.
fn denied_by_peer(holder: Option<&str>, ours: Option<&str>) -> bool {
    matches!((holder, ours), (Some(h), Some(o)) if h != o)
}

/// Whether an unproven refusal is the last one: past this many of them the node says so and
/// stops. It exists as a function of its own because the budget is what makes
/// [`denied_by_peer`]'s uncertainty survivable: a refusal the server cannot explain — including
/// the one case it can never tell apart, a **peer that holds the lock under the very id we
/// recorded**, because connection ids start again after a server restart — is retried, but only
/// this many times, each having already waited [`CONTROL_LOCK_WAIT`]. So an unprovable peer can
/// delay the same fatal by a few bounded rounds; it cannot prevent it.
fn unproven_refusal_is_final(denies: u32) -> bool {
    denies >= CONTROL_LOCK_DENIES
}

/// Whether `e` is (or wraps) a transient control-plane error — a statement that timed out or
/// a flush parked behind one — for which [`ctl`] already said so once for the episode: the
/// caller's own WARN on every due tick would be noise, so the arms of housekeeping keep quiet
/// for these errors alone.
fn control_stalled_err(e: &anyhow::Error) -> bool {
    e.downcast_ref::<ControlStalled>().is_some() || e.downcast_ref::<FlushParked>().is_some()
}

/// The bookkeeping of one timed-out control statement: the event is logged once per stall
/// episode (until `heal_control` clears the flag), not once per due tick.
fn ctl_note(stalled: &AtomicBool, what: &str) {
    if !stalled.load(Ordering::Relaxed) {
        warn!(
            "control statement `{what}` did not answer within \
             {CONTROL_STATEMENT_TIMEOUT:?}: treating it as a broken control connection (the \
             connection is replaced on the heal path, and an item that needed the answer ends \
             its round at the boundary rather than reading on)"
        );
    }
    stalled.store(true, Ordering::Relaxed);
}

/// Awaits one operation on the control connection under `timeout` (every caller passes
/// [`CONTROL_STATEMENT_TIMEOUT`]; the parameter is what lets a unit test watch a stall in
/// milliseconds). A timeout becomes [`ControlStalled`] and marks `stalled` — the caller's
/// existing transient error path (warn + `heal_control`) then replaces the connection.
pub(crate) async fn ctl<T, F>(
    stalled: &AtomicBool,
    what: &'static str,
    timeout: Duration,
    fut: F,
) -> Result<T>
where
    F: std::future::Future<Output = Result<T>>,
{
    match tokio::time::timeout(timeout, fut).await {
        Ok(r) => r,
        Err(_) => {
            ctl_note(stalled, what);
            Err(ControlStalled(what).into())
        }
    }
}

/// [`ctl`] for a `mysql_async` call directly on the connection, so the sites that use the
/// prelude methods do not each wrap the error by hand.
pub(crate) async fn ctl_my<T, F>(
    stalled: &AtomicBool,
    what: &'static str,
    timeout: Duration,
    fut: F,
) -> Result<T>
where
    F: std::future::Future<Output = mysql_async::Result<T>>,
{
    match tokio::time::timeout(timeout, fut).await {
        Ok(Ok(v)) => Ok(v),
        Ok(Err(e)) => Err(e.into()),
        Err(_) => {
            ctl_note(stalled, what);
            Err(ControlStalled(what).into())
        }
    }
}

/// Run one turn of the stream loop's control-plane work (`housekeeping`, the tick inside a
/// transaction, a `heal_control`, `begin_rewind`) without letting a stop wait for a connection that
/// answers nothing. Those work futures each await a statement on the control connection; the loop
/// checked `shutdown` only at the top of its turn, so a SIGTERM that landed while one of them was in
/// flight waited out the statement's whole bound before the loop noticed the stop.
///
/// A stop does not throw away a statement that was only slow. When one comes while `work` is in
/// flight, `work` is given one more `CONTROL_STATEMENT_TIMEOUT` — counted from the stop, not from
/// when the statement was issued — to finish: a healthy server answers in milliseconds and the turn
/// (and, at the end of the run, the final save behind it) goes ahead exactly as it would have with
/// no stop, so the positions land on the row; only a server that stays silent past that one bound is
/// abandoned, and nothing further is asked of it. If the plane is already parked when the stop comes,
/// nothing it is asked can answer and `work` is dropped at once. A dropped statement's answer is
/// still on the socket at the next use, so the connection is no longer trusted — the very consequence
/// a timeout records: `ctl_note` marks a `ctl` timeout `control_stalled`, and a statement dropped by
/// a stop is marked the same way here, so the stop path skips the final save and the `RELEASE_LOCK`
/// it could never answer (see [`Engine::stream`]'s tail).
///
/// `true`: `work` ran to completion (a stop may have arrived during it, but the work answered inside
/// the one bound). `false`: a stop was asked and `work` did not answer in time, so the caller must
/// stop (`break` the reconnect loop). A `work` error (the lost instance lock) is propagated with `?`.
///
/// Callers must read the stop from the flag, not from `changed()`. The stop arm in phase 1 calls
/// `shutdown.changed()`, which marks the value seen; when `work` then answers in time this returns
/// `Ok(true)` having consumed the only notification a `watch` channel will send for that stop. A child
/// process hides what that costs: `main`'s watcher drops its `Sender` after sending, so a later
/// `changed()` resolves at once and the loop wakes anyway. An in-process engine that keeps its
/// `Sender` alive does not — so every loop that calls this must look at `*shutdown.borrow()` at the
/// top of its turn (the stream loop's `break 'reconnect` guards), which is what ends the run after
/// this returns `Ok(true)` past a stop.
async fn stop_aware<F>(
    gate: &FireGate,
    shutdown: &mut watch::Receiver<bool>,
    work: F,
) -> Result<bool>
where
    F: std::future::Future<Output = Result<()>>,
{
    let mut work = std::pin::pin!(work);
    // Phase 1: let `work` finish on its own, but notice a stop the moment it is asked. The stop arm
    // only reports the stop; `work` is finished (or abandoned) below, outside the `select!`, so the
    // same partially-polled future can be re-armed against the post-stop bound.
    tokio::select! {
        biased;
        r = &mut work => {
            r?;
            return Ok(true);
        }
        // Only `true` is ever sent (main's watcher sends it once). The `borrow()` guard mirrors the
        // stream loop's own shutdown arm.
        _ = shutdown.changed() => if !*shutdown.borrow() { return Ok(true) },
    }
    // Phase 2: a stop is asked with `work` still on the wire. A plane already parked answers nothing,
    // so drop at once; otherwise give the statement one bound from the stop to finish before
    // abandoning it. Bounding from the stop (not the issue) is what makes a merely-slow-but-healthy
    // connection still make its save, while a silent one costs exactly one bound and no more.
    if gate.parked() {
        gate.control_stalled.store(true, Ordering::Relaxed);
        return Ok(false);
    }
    match tokio::time::timeout(CONTROL_STATEMENT_TIMEOUT, &mut work).await {
        Ok(Ok(())) => Ok(true),
        Ok(Err(e)) => Err(e),
        Err(_) => {
            gate.control_stalled.store(true, Ordering::Relaxed);
            Ok(false)
        }
    }
}

#[derive(Debug, Default)]
struct Backoff {
    failures: u32,
    until: Option<Instant>,
}

impl Backoff {
    fn fail(&mut self, max: Duration) -> Duration {
        self.failures = self.failures.saturating_add(1);
        let d = RETRY_FIRST
            .saturating_mul(1u32 << (self.failures - 1).min(16))
            .min(max);
        self.until = Some(Instant::now() + d);
        d
    }

    fn ok(&mut self) {
        *self = Backoff::default();
    }

    fn blocked(&self, now: Instant) -> Option<Instant> {
        self.until.filter(|u| *u > now)
    }
}

/// What the reader knows about the **source's** clock, ported from lazyview's `SourceClock`
/// (review O-01, ruling 1: "N seconds behind the source" has to hold during a backlog, not only
/// while the source is idle). Both timestamps are the source's own clock — a common-header
/// timestamp and the source's `UNIX_TIMESTAMP()` — so no host clock and no skew enters the
/// number, and an idle source gives exactly 0. A source that never goes idle gives it too, via the
/// second head proof ([`read_proves_head`]): what matters is that the reader is keeping up, not
/// that the server fell quiet.
///
/// Cost (owner rule): integer stores only, and only on the rows events of watched tables in
/// [`Engine::on_item`] (the header ts is a field the reader has already parsed) and on
/// heartbeats; no allocation; `offset` costs one statement per (re)connect and per
/// [`CLOCK_REFRESH`] tick, never per event; the head proofs read fields the engine already keeps.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
struct SourceClock {
    /// Header ts of the newest change to a watched table this connection has seen
    /// (`BinlogReader::event_ts` at the routed [`Item::Rows`] in [`Engine::on_item`]); 0: nothing
    /// read yet. A rule that has applied this much is caught up with the source. The engine's
    /// own pen (the config and status tables) and the shape-only events are not a rule's
    /// business and do not move it.
    fed_ts: u64,
    /// Header ts of the *first* change to a watched table this connection has read: the oldest
    /// change the rules may still be missing. A rule that has applied nothing since the process
    /// started (`RuleState::applied_ts` 0) is measured against it, so an engine restarted over a
    /// gap reports the length of the gap rather than the age of the epoch. 0: nothing read.
    gap_ts: u64,
    /// The stream is at its head by the reference's proof: the last stamp was a heartbeat whose
    /// payload position was the position the engine has applied to ([`heartbeat_proves_head`]). A
    /// backlog can still sit in the read buffer while the server heartbeats, so the position, not
    /// the event type, is what proves the stream caught up with the source's binlog. The other
    /// proof, for a source that keeps writing, is [`read_proves_head`]; [`SourceClock::lag_with`]
    /// takes either.
    at_head: bool,
    /// When the server last said its dump was empty (a heartbeat arrived), on the source's clock —
    /// whether or not that heartbeat proved the head. A rule that has read nothing this
    /// connection ages from here, not from the epoch.
    head_ts: u64,
    /// The instant of the last **heartbeat** this process has seen, on the source's clock: the last
    /// moment the server said this dump was empty, and 0 until the first heartbeat of the process.
    /// Unlike [`Self::head_ts`] — which every connect seeds with its own instant, because a
    /// connection has read nothing and is believed at the head until its first heartbeat proves
    /// otherwise — this stamp is the server's answer and nothing else, so it is carried over a
    /// reconnect like [`Self::offset`]: a source that was idle a heartbeat ago is still idle while
    /// its connection is replaced, and a figure aged from the reconnect instant would read a healthy
    /// idle source as a backlog and page for it. The two figures that chase the source
    /// ([`stream_lag_source_ms`], [`SourceClock::lag_with`]) read it beside
    /// [`Engine::last_event_ts`]: both are lower bounds for the time of anything still unread.
    empty_ts: u64,
    /// The reader is connected and able to deliver: false while reconnecting or between rounds —
    /// a source that keeps writing while nothing is read is a growing lag, not a growing head.
    reading: bool,
    /// Rows the rules have not been handed yet: lazywf has no drain queue (rules are marked at
    /// COMMIT), so this is the engine's `in_txn` at publish time — a half-read transaction in
    /// hand is read, so the source is ahead of the rules, and not yet counted as fed.
    pending_read: bool,
    /// `source UNIX_TIMESTAMP() − local unix now`, asked at connect and at the housekeeping tick:
    /// [`SourceClock::now`] is the source's clock between two of those questions.
    offset: i64,
}

impl SourceClock {
    /// The source's clock, right now: the local clock shifted by the measured offset (so a source
    /// whose clock differs from the host's by minutes is still measured against itself).
    fn now(&self) -> u64 {
        (crate::time::unix_now() as i64 + self.offset).max(0) as u64
    }

    /// The newest change the rule has applied, on the source's clock: its own stamp; else the
    /// oldest change this connection has read (see [`SourceClock::gap_ts`]); else the last
    /// heartbeat — a rule that has read nothing this connection ages from when the server last
    /// said its dump was empty, never from the epoch.
    fn applied(&self, applied_ts: u64) -> u64 {
        if applied_ts != 0 {
            applied_ts
        } else if self.gap_ts != 0 {
            self.gap_ts
        } else {
            self.head_ts
        }
    }

    /// A rule's distance behind the source, in seconds, on the source's clock: what the status
    /// table's per-rule `source_lag_seconds` and `lazywf_source_lag_seconds{rule="…"}` carry.
    /// `applied_ts`
    /// is the rule's own stamp (the newest change it has applied; 0: none — see [`Self::applied`]),
    /// `settled` is [`rule_settled`] (nothing buffered, no lane, no failing sink), `head` is the
    /// caller's head proof (the heartbeat's or [`read_proves_head`], the engine ORs them), and
    /// `last_event_ts` is [`Engine::last_event_ts`], the newest event the reader has read.
    ///
    /// The rule, in four clauses — and the example under each is a case of
    /// `the_per_rule_figure_is_bounded_by_the_reader`:
    ///
    /// 1. **Settled and at the head: 0.** Settled, the head proven, the reader reading, nothing
    ///    standing unread, and the rule has applied every change read. *Example:* a source idle five
    ///    hours (its last row then, its last heartbeat two seconds ago) and a rule caught up with
    ///    everything it was handed: `0`, not 18 000.
    /// 2. **Settled, and the reader cannot prove the head: the reader's own age.** The reader has a
    ///    transaction in hand ([`Self::pending_read`]) or the round has ended ([`Self::reading`] is
    ///    false), so the only thing between this rule and the source is what the reader has not
    ///    handed over: the figure is the age of the NEWEST of the rule's stamp, the newest event read
    ///    and the last heartbeat. Since a rule cannot have applied anything newer than the newest
    ///    event the reader read (the rows come in order and marks are stamped at the commit), that is
    ///    clause 4's plain age cut DOWN to what the reader can prove, never raised above it.
    ///    *Example:* the same idle source and rule while the
    ///    reader sits inside a transaction the source logged two hours ago, on a connection two
    ///    seconds old: `7200`, the transaction's own age — not the 18 000 of a stamp taken before the
    ///    reader picked it up, and not the `2` of the connection carrying it.
    /// 3. **Not settled: the rule's own age, whatever the reader is doing.** Keys of its own waiting
    ///    to fire, a lane, a sink on backoff: the age of what it has applied is this rule's honest
    ///    distance and no reader proof may shorten it. *Example:* the same clock as clause 2's case
    ///    with this rule's keys still buffered: 18 000, not 7200 — and the same on an idle stream with
    ///    the head proven: a fresh heartbeat is not this rule's alibi while it holds a key.
    /// 4. **Anything else: the age of what it has applied** (on the source's clock, so a backlog after
    ///    an outage, a reconnecting stream and a rule whose sink keeps failing all grow). *Example:* a
    ///    settled rule whose newest applied row was an hour old, on a source that is still writing so
    ///    that nothing proves the reader at its head: 3600.
    ///
    /// Three deviations from the reference's `lag(applied_ts)`, all ours deliberately:
    ///
    /// * `settled` — a rule with keys still pending and no applied stamp (`applied_ts` 0) falls
    ///   back to `gap_ts`, which for a single-transaction backlog equals `fed_ts`; without the
    ///   flag such a rule would read "caught up" while its keys still wait to fire;
    /// * `head` is passed in rather than read from [`Self::at_head`] alone, because the heartbeat
    ///   is not the only proof available: a server sends a heartbeat only once its dump has been
    ///   empty for a whole period, so on a source that never goes quiet for one, `at_head` would
    ///   never be set and a rule that has read and applied everything would age forever — the
    ///   false alarm this field exists to rule out. The engine passes the heartbeat proof OR
    ///   [`read_proves_head`];
    /// * the bound above, which the reference never had to name: its publish ran between transactions
    ///   only, and lazywf's figures are published inside an open transaction too (see
    ///   [`Engine::tick_inside_txn`]), where the unread transaction is what every rule is behind.
    fn lag_with(&self, applied_ts: u64, settled: bool, head: bool, last_event_ts: u64) -> u64 {
        let applied = self.applied(applied_ts);
        if settled && head && self.reading && !self.pending_read && applied >= self.fed_ts {
            0
        } else if settled && (self.pending_read || !self.reading) {
            // Nothing between this rule and the source but what the reader has not handed over: the
            // newest event it read, and the last heartbeat that said the dump was empty. Both are
            // lower bounds for the time of anything still unread, so neither can turn a real backlog
            // into a quiet figure — the newest event of a backlog is itself old, and a dump that is
            // delivering events heartbeats never. An unsettled rule keeps its own age: the age of its
            // oldest pending mark is that rule's honest distance, whatever the reader is busy with.
            self.now()
                .saturating_sub(applied.max(last_event_ts).max(self.empty_ts))
        } else {
            self.now().saturating_sub(applied)
        }
    }

    /// A rows event of a watched table was read with header ts `ts` (0: unknown, ignored): the
    /// gap freezes at the first row of a run, the head follows the last one, and any head proof
    /// is stale (a row we hold came from below the position a heartbeat proved).
    fn note_fed(&mut self, ts: u64) {
        if ts != 0 {
            if self.gap_ts == 0 {
                self.gap_ts = ts;
            }
            self.fed_ts = ts;
            self.at_head = false;
        }
    }
}

/// The head proof of a heartbeat (the `Item::Heartbeat` arm of [`Engine::on_item`], split out so
/// the unit test can drive the decision without a live engine — the [`on_item_failure`] idiom).
///
/// `head` is the position the payload carried (the reference's semantics; see
/// [`BinlogReader::heartbeat_head`] — on servers whose payload is not a plain position, like the
/// MySQL 8.4 and MariaDB dumps whose first eight bytes are the file NAME, it is unusable, which
/// is what the second clause is for); `applied` is the position everything read is committed to,
/// `reader_pos` where the reader stands. Outside a transaction: the payload equality proves the
/// head when the payload is a plain position naming exactly where we applied, in the file the
/// reader stands in; the position equality does the same when the payload cannot be matched (the
/// reader standing at the applied position says everything this connection has read is committed
/// and nothing stands unread, so no rows sit between the applied position and the head the
/// heartbeat just proved). Follows the reference verbatim: a still-unread transit between the
/// two equal positions can prove the head a moment early, and it is bounded and self-correcting
/// — the arriving rows' feed ([`SourceClock::note_fed`]) de-proves it at once.
fn heartbeat_proves_head(
    in_txn: bool,
    applied: &Position,
    reader_pos: &Position,
    head: u64,
) -> bool {
    !in_txn
        && ((head != 0 && applied.pos == head && applied.file == reader_pos.file)
            || applied == reader_pos)
}

/// The second head proof, for a source that keeps writing: the newest change the reader handed us
/// — of ANY table, watched or not, [`Engine::last_event_ts`] — was logged no more than `within`
/// ago on the source's own clock. Such a source never lets its dump go quiet, so it never
/// heartbeats ([`heartbeat_proves_head`] cannot fire), and yet the reader is demonstrably keeping
/// up with it: the source is writing and every change it wrote has reached us. `within` is the
/// heartbeat period the dump itself is configured with (`cfg.heartbeat`, the value handed to
/// [`BinlogReader::connect`]): the interval within which an idle dump would have heartbeated
/// instead of sending this row.
///
/// What it cannot fake: a reader stalled behind a backlog hands old stamps, so the age is large
/// and the proof denies; a source that has stopped writing hands nothing at all (`last_read_ts` 0)
/// and the heartbeat path decides; a transaction logged at its statement start (a long `BEGIN` …
/// `COMMIT`) reads old and denies too. Every way this proof can be wrong denies the head rather
/// than inventing it, and the one over-proof it shares with the heartbeat — a change written just
/// after the newest one read, still in transit — is bounded by `within` and de-proved the moment
/// the change arrives ([`SourceClock::note_fed`]).
///
/// The third deviation from the reference, after `lag`'s `settled` flag and `pending_read`.
fn read_proves_head(last_read_ts: u64, src_now: u64, within: Duration) -> bool {
    last_read_ts != 0 && src_now.saturating_sub(last_read_ts) <= within.as_secs()
}

/// The reader's own distance behind the server, in milliseconds: what
/// [`lazywf_binlog_lag_seconds`](crate::metrics) and the instance row's `lag_ms` carry, and the
/// floor of every rule's `lag_ms` (see [`Engine::rule_lag_ms`]). The name names the clock: this is
/// the stream lag read on the SOURCE's clock, where a rule row's `lag_ms` is the local-clock age of
/// that rule's own pending marks ([`Engine::rule_lag_ms`]) and [`SourceClock::lag_with`] is a rule's
/// distance on this same clock. Split out of the method so the unit test can drive the decision
/// without a live engine (the [`on_item_failure`] idiom) — and the example under each clause below is
/// one of the three cases `the_stream_lag_rule` runs.
///
/// ONE formula, in every state the reader can be in — inside a transaction, between events, between
/// rounds — because the state a figure is read in is not a fact about the source. The rule:
///
/// 1. **Caught up reads 0.** `caught_up` — the last thing this dump delivered was a heartbeat, or its
///    read batch ended outside a transaction — is the server saying it has nothing this reader has
///    not read. *Example:* a source idle for five hours (its last row was logged five hours ago) and
///    heartbeating now: `0`, not 18 000 000.
/// 2. **Nothing proven reads 0.** When neither stamp below has ever been set, this instance holds no
///    evidence about this source at all, and an age against the epoch would be an invented number.
///    *Example:* the first rounds of a boot that has read no event and heard no heartbeat: `0`.
/// 3. **Otherwise: the source's own clock, minus the NEWER of the two proofs.** The proofs are
///    [`Engine::last_event_ts`] — the header ts of the newest event read, and the events that OPEN a
///    transaction carry it too, so the half-read transaction of #328 (a fat event over a slow link,
///    a compressed group, a cross-region hop: any of them minutes to arrive) says when it was
///    *logged — and [`SourceClock::empty_ts`], the last heartbeat, the last moment the server said
///    this dump was empty. Each is a lower bound for the time of anything still unread, so the figure
///    can be too calm only by the width of what the server has itself proven, and never about a
///    backlog: a dump that is delivering events heartbeats never, so in a real backlog both proofs are
///    as old as the backlog and the number keeps growing; catching up moves both and shrinks it.
///    *Example:* a fat transaction logged four hours ago whose rows are still arriving over a link
///    the reader last saw empty five seconds ago: four hours — the transaction's own age, not the age
///    of the transfer and not the instant the connection was made.
///
/// Both proofs are on the source's clock (`BinlogReader::event_ts`; the heartbeat through
/// [`SourceClock::now`], which is this host's clock carried onto the source's by the signed `offset`
/// the engine measures at connect and on every [`CLOCK_REFRESH`] tick). An hour of host/source skew
/// in either direction therefore neither walks an hour into the figure nor saturates it to 0, and
/// mid-transaction reads the same as between events — which is why there is no `in_txn` argument
/// here. A transaction longer than a tick reads on the offset taken before it opened: the refresh is
/// one of the round's gates, and skew that drifts by itself mid-transaction is not what this figure
/// is for.
fn stream_lag_source_ms(caught_up: bool, last_event_ts: u32, clock: &SourceClock) -> u64 {
    if caught_up {
        return 0;
    }
    let proven = u64::from(last_event_ts).max(clock.empty_ts);
    if proven == 0 {
        0
    } else {
        clock.now().saturating_sub(proven) * 1000
    }
}

/// What the stream loop leaves behind when it stands between two rounds (the tail of
/// [`Engine::stream`], before the reconnect and the capped backoff). Split out so the unit test can
/// prove what the figures are handed at the end of a round without a live engine, the way
/// [`on_item_failure`] is split out for the same reason.
///
/// The three claims the figures rest on go first, and one of them is the reason this is a function
/// with a test rather than four statements in a loop: `caught_up` used to survive the round, so an
/// instance that read an idle source for hours and then lost it kept publishing
/// `lazywf_binlog_lag_seconds = 0` and `lag_ms = 0` for the whole outage — the one claim
/// (`lag_ms` ages while the dump is down) that made the frozen row look idle. "Caught up" is a
/// property of the dump this connection had, not of the instance, so it goes with the two head
/// proofs it rode: [`SourceClock::reading`] and [`SourceClock::at_head`]. Clearing it is honest —
/// rather than a five-hour page for a two-second cut — only because what the instance does know
/// survives: [`SourceClock::empty_ts`] is the server's own last "my dump was empty", carried across
/// the reconnect, and clause 2 of [`SourceClock::lag_with`]'s rule reads the per-rule figure off it
/// and [`Engine::last_event_ts`] while the reader is not reading.
///
/// Then everything that belongs to ONE transaction, because the next round reads it again from its
/// start: `in_txn`, the table map, the marks collected for it, and an XA body half read.
/// The pending GTID, the XA flag and the foreign flag go with it too (lazyview #928): a round
/// that ends before the commit forgets them, so no boundary of the next round — an INCIDENT
/// among them — can merge a transaction that was never read to its commit.
fn end_stream_round(
    clock: &mut SourceClock,
    caught_up: &mut bool,
    in_txn: &mut bool,
    table_ids: &mut HashMap<u64, Route>,
    txn_marks: &mut HashMap<String, Marks>,
    xa_current: &mut Option<(String, XaTxn)>,
    txn_gtid: &mut Option<String>,
    in_xa_txn: &mut bool,
    txn_foreign: &mut bool,
) {
    // The reader stands between rounds: not reading, and no head proof survives a reconnect — a
    // source that keeps writing while nothing is read is a growing lag, not a caught-up reader.
    clock.reading = false;
    clock.at_head = false;
    *caught_up = false;
    // A partly read transaction is read again from its start.
    *in_txn = false;
    table_ids.clear();
    txn_marks.clear();
    *xa_current = None;
    // Its GTID is read again with it, and no commit of this round proved it: kept, it would
    // join the consumed set at the next boundary of any kind (lazyview #928: an INCIDENT has
    // no GTID of its own, so its boundary merged the stuck transaction's number and the next
    // dump, anchored on that set, started past a transaction that was never read).
    *txn_gtid = None;
    *in_xa_txn = false;
    *txn_foreign = false;
}

/// Which halves of the status tick this turn owes. Decided in one place for the two halves of
/// the stream loop that run the tick — [`Engine::housekeeping`] outside a source transaction and
/// [`Engine::tick_inside_txn`] inside one — so the rule they share is ONE rule, and so the unit
/// test can drive every case of it without a live engine (the [`end_stream_round`] idiom).
///
/// The rule: **every status tick publishes; only the SQL depends on the
/// control connection.** The figures are computed from memory — the reader's distance from the
/// source, the source's clock, what each buffer is holding — so they are owed on
/// `cfg.status_every` in every state the loop can be in: the gate parked, the lock question
/// failed or timed out, the status write failed, and [`Engine::idle`] between two rounds with the
/// endpoint refusing connections. Before #332 each of those four published nothing: `housekeeping`
/// returned before [`Engine::persist`] while the gate was parked, and `persist` published only
/// after [`lock::verify`] had answered, so a source server that took the dump and the control
/// connection with it — the most common outage — left `lazywf_binlog_lag_seconds`,
/// `lazywf_source_lag_seconds`, `lazywf_pending_keys` and the `/status` body at whatever they were
/// before it died. For a source that was idle when it died, that is `0`: the one reading that says
/// nothing is wrong, on the one instrument an operator looks at during an outage.
///
/// The three halves:
///
/// * `figures` — the memory-only half: [`Engine::publish_figures`] and the arm of the cadence. No
///   `in_txn` term and no gate term: the publish has no SQL and no await in it, it keeps its own
///   guards (the settle stamp moves only outside a transaction, and only for a rule that has
///   applied everything it was handed), and it touches nothing a write owns — `star_written`,
///   `written` and `dirty` move in [`Engine::write_status_rows`] alone, so a publish on a parked
///   gate can never count as a save.
/// * `lock` — the read-only instance-lock question, `SELECT IS_USED_LOCK`. Due, and only while the
///   gate is open: on a connection whose lock nothing has confirmed the honest answer is "unknown",
///   and an unknown asked as a question gets answered wrongly.
/// * `write` — the `lock` half plus the status table write, so `!in_txn` as well: everything here
///   SPEAKS FOR A POSITION, and while a transaction is half read the only position the engine can
///   honestly name belongs to the previous commit (see [`Engine::tick_inside_txn`]).
#[derive(Debug, Default, PartialEq, Eq)]
struct StatusTick {
    figures: bool,
    lock: bool,
    write: bool,
}

/// [`status_tick`]'s decision: due is `now >= next_publish`, the SQL halves are due ones only
/// where the control connection can answer them, and the write is owed outside a transaction
/// alone. (The unit test drives the four outage cases through this, including the one the bug was:
/// `figures` is `true` with `parked` set — `parked` has no term in it at all.)
fn status_tick(now: Instant, next_publish: Instant, parked: bool, in_txn: bool) -> StatusTick {
    let due = now >= next_publish;
    StatusTick {
        figures: due,
        lock: due && !parked,
        write: due && !parked && !in_txn,
    }
}

/// The cadences a turn of the stream loop is built on, in one place so that the instant the loop
/// sleeps to ([`next_tick_wake`]) and the reason it woke ([`loop_is_owed`]) are read off the same
/// four fields. They are two halves of one question — *when*, and *what for* — and a cadence named
/// by one and not the other is either a wake that does nothing (a spin: the loop slept to a
/// cadence and its own guard sent it straight back to sleep) or a cadence nobody wakes for (worse:
/// the figures or the heal wait for the next event from a source that has stopped sending them).
/// The table in `status_tick_tests` asserts both directions over these fields, and the turn counter
/// beside it asserts the pair against what [`Engine::housekeeping`] actually runs.
///
/// Which of them are work depends on the same two facts the branches depend on, and the rule is
/// `housekeeping`'s own: **a parked turn runs the heal attempt and returns** — the poll, the reload
/// and the write are all below that return. So the poll and the reload are work only where a turn
/// can reach them at all, `!in_txn && !parked`. The clock refresh is deliberately absent: nothing
/// wakes for it, so its being overdue can never cause a spin, and every turn that reaches it asks
/// when its own throttle says it is due.
#[derive(Debug, Clone, Copy)]
struct LoopCadences {
    /// The status tick of either half: the figures, and the SQL the tick can ask.
    next_publish: Instant,
    /// The bounded heal attempt the parked branches own (`CONTROL_RETRY_WAIT`).
    next_control_try: Instant,
    /// The config poll — one statement, outside a transaction and an open gate only.
    next_poll: Instant,
    /// The reload the poll found owed, when it found one.
    config_dirty: Option<Instant>,
}

/// The earliest instant the loop must wake for one of the tick's cadences — the tick half of
/// [`Engine::next_wakeup`], split out so the table and the turn counter can drive it without a live
/// engine. The gate parks the SQL *and* the cadences that go with it: the heal attempt is owed while
/// the gate is parked (it is the only statement a parked turn asks), the poll and the reload only
/// where a turn can reach them, `!in_txn && !parked`.
///
/// Waking for an overdue poll while the gate was parked was the third spin of this kind: `next_poll`
/// moves only when a poll has RUN, so once it fell due behind the parked return it sat in the past
/// for the whole outage, this answered a moment behind `now` on every turn, the guard agreed there
/// was work, and the loop beat on its 5 ms floor — twelve thousand turns a minute — until the gate
/// opened. `origin/main` beats that floor for the same reason.
fn next_tick_wake(now: Instant, in_txn: bool, parked: bool, c: &LoopCadences) -> Instant {
    let mut t = now + Duration::from_secs(3600);
    t = t.min(c.next_publish);
    if parked {
        t = t.min(c.next_control_try);
    }
    if !in_txn && !parked {
        t = t.min(c.next_poll);
        if let Some(d) = c.config_dirty {
            t = t.min(d);
        }
    }
    t
}

/// Whether a turn of the loop woken at `now` has anything to do: the guard the read loop calls its
/// halves behind, and the answer [`next_tick_wake`] wakes to. The terms are `housekeeping`'s
/// branches in the order it runs them, which is what makes them a rule and not a guess: a turn that
/// returns from the parked branch has no work in the poll, however overdue the poll is.
///
/// * the figures are due → the turn runs in either half of the loop, and publishes whatever the SQL
///   can ask (this is #332: `parked` has no term here either, because the gate is a fact about the
///   connection and the figures are memory's);
/// * the gate is parked and the heal is due → the turn runs to make the bounded reconnect attempt
///   the parked branches own, on `CONTROL_RETRY_WAIT` rather than on the status cadence — the case
///   the loop's own guard missed first, and the spin this function exists to close;
/// * outside a transaction AND with the gate open → the turn owes SQL of its own: the config poll,
///   and the reload the poll found. (The loop calls [`Engine::housekeeping`] unconditionally outside
///   a transaction anyway — the flushes, the reload and the rewinds live there — so this term is
///   what the *instant* is chosen by, not whether the call happens. What it must never do is choose
///   an instant for work the parked return will not run, which is the spin above.)
fn loop_is_owed(now: Instant, in_txn: bool, parked: bool, c: &LoopCadences) -> bool {
    now >= c.next_publish
        || (parked && now >= c.next_control_try)
        || (!in_txn && !parked && (now >= c.next_poll || c.config_dirty.is_some_and(|d| now >= d)))
}

/// Whether a rule has settled: it holds nothing that could still be applied later — no buffered
/// keys, no lane (a flush or reset run of its own), no prep job, no pending reset run, no sink
/// or trigger error (the retry timer holds its keys), no freeze, its own backoff is open, and
/// its target is not on a backoff of its own. The same pieces [`Engine::schedule`] reads before
/// it fires a flush; split out so the unit test can drive the decision without a live engine.
fn rule_settled(st: &RuleState, target_blocked: bool, now: Instant) -> bool {
    st.buffer.is_empty()
        && st.lane.is_none()
        && !st.prep
        && st.reset.is_none()
        && st.rule.error.is_none()
        && st.rule.trigger_error.is_none()
        && st.frozen_at.is_none()
        && st.backoff.blocked(now).is_none()
        && !target_blocked
}

/// How often [`Engine::refresh_source_clock`] asks the source its time (lazyview's housekeeping
/// cadence). The throttle timestamp moves on every attempt, failures included, so a source that
/// will not answer costs one statement per tick and not one per loop turn.
const CLOCK_REFRESH: Duration = Duration::from_secs(30);

/// Inserts one executable lookup, retaining every trigger that contributed to an existing id.
/// The map keeps the first item's position and insertion order; only the payload is extended.
fn merge_query(queries: &mut IndexMap<String, KeyQuery>, id: String, query: KeyQuery) {
    if let Some(existing) = queries.get_mut(&id) {
        existing.merge(&query);
    } else {
        queries.insert(id, query);
    }
}

/// Keys one transaction marked for one rule.
#[derive(Debug, Default)]
struct Marks {
    ids: IdSets,
    queries: IndexMap<String, KeyQuery>,
    rows: u64,
    /// How the keys this transaction marked for the rule name themselves, as the trigger that
    /// marked them answered: `Some(true)` for the hex text of a `binary`-family column,
    /// `Some(false)` for text some charset decodes, `None` when no trigger of this rule that
    /// marked a row answered at all (it has neither a key nor a `keys_sql`, see [`key_hex_of`]) —
    /// then the mark says nothing and the buffer keeps the answer it already had. Applied to the
    /// rule's buffer, whose `:keys` the flush binds through `UNHEX(?)` when it is `true`.
    keys_hex: Option<bool>,
    /// A write of this rule's own row that changed `reset_requested` — the operator asking for
    /// a reset (see [`Engine::requested_rules`]). Applied at the transaction's commit through
    /// the same gate as the keys, so one request is served once per binlog position.
    request: bool,
}

/// Marked keys waiting for their flush: the dedup core's buffer of ids per key space (a key
/// that is an integer, or a prefix and one, lives as a number in the space of its prefix;
/// anything else as a tuple in the text space, see [`crate::keyspace`]), with the host's
/// clocks around it.
///
/// The core owns the position floor: every mark carries the start of the transaction that
/// marked it, the first mark of a pending cycle pins it, a taken generation keeps pinning
/// until its last chunk completed, and retried ids come back carrying it — a rule's position
/// never runs ahead of what is unflushed. `since_ts`, `first` and `last` are the debounce and
/// max_delay clocks (the core's counterpart of those is the plan's 6G, not in lazyview yet).
#[derive(Debug)]
struct Buffer {
    core: buffer::Buffer<Position, String>,
    keys: KeySpaces,
    /// `keys_sql` to run at flush time, deduplicated by compiled SQL and ordered values across
    /// triggers. The core holds a pending query as `Item::User` under its id (which pins the
    /// position floor exactly like a marked key does); this map holds the payload itself, 1:1 with
    /// the pending items.
    queries: IndexMap<String, KeyQuery>,
    /// Commit time (unix seconds) of the oldest transaction that marked something here.
    since_ts: u32,
    first: Option<Instant>,
    last: Option<Instant>,
    /// Whether the keys this buffer holds are the hex text of a `binary`-family column, as the
    /// trigger that marked them answered (see [`key_hex_of`]): the flush binds each `:keys`
    /// parameter through [`lazyview::catalog::HEX_PARAM`] so the user's `WHERE code IN (:keys)`
    /// matches the column the key came from. The last mark that answered decides, which is the
    /// answer for every key in the buffer: `refuse_binary_keys` admits no two triggers of one
    /// rule that name their keys differently.
    keys_hex: bool,
}

impl Buffer {
    fn is_empty(&self) -> bool {
        self.core.pending_len() == 0
    }

    /// Keys waiting to fire: the pending items are the queries, and payload and items are
    /// 1:1.
    fn pending_keys(&self) -> usize {
        self.core.pending_len() - self.queries.len()
    }

    /// Remembers the oldest commit time (`ts` 0: unknown, kept out of the minimum).
    fn hold_ts(&mut self, ts: u32) {
        if self.since_ts == 0 || (ts != 0 && ts < self.since_ts) {
            self.since_ts = ts;
        }
    }

    fn due(&self, debounce: Duration, max_delay: Duration) -> Option<Instant> {
        if self.is_empty() {
            return None;
        }
        let (f, l) = (self.first?, self.last?);
        Some((l + debounce).min(f + max_delay))
    }

    /// Where key `k` lives, in this rule's spaces.
    fn locate(&mut self, k: &str) -> (key::SpaceId, key::Key) {
        self.keys.locate(k)
    }

    /// Marks one key; `origin`: the start of the transaction that marked it.
    fn mark(&mut self, s: key::SpaceId, k: key::Key, origin: &Position) {
        self.core.mark(s, k, origin);
    }

    /// A pending `keys_sql` query: the payload here, an item in the core (which holds the
    /// position floor like a marked key). The id is computed once at the insert site and
    /// passed in (it keys this map and names the item).
    fn add_query(&mut self, id: String, q: KeyQuery, origin: &Position) {
        merge_query(&mut self.queries, id.clone(), q);
        self.core.item(key::Item::User(id), origin);
    }

    /// Puts back the queries of a failed flush (the items are re-added separately: `done`
    /// carries them when the generation is still there), under the ids they were taken with.
    fn put_back_queries(&mut self, queries: Vec<(String, KeyQuery)>) {
        for (id, q) in queries {
            merge_query(&mut self.queries, id, q);
        }
    }

    /// The payloads of the queries one taken generation carried, in item order, each with
    /// the id it was held under (the item's own id, moved out of `items`: never recomputed).
    fn take_query_payloads(&mut self, items: Vec<key::Item<String>>) -> Vec<(String, KeyQuery)> {
        let mut out = Vec::with_capacity(items.len());
        for i in items {
            if let key::Item::User(id) = i {
                if let Some(q) = self.queries.shift_remove(&id) {
                    out.push((id, q));
                }
            }
        }
        out
    }
}

impl Default for Buffer {
    fn default() -> Self {
        Self {
            // `false`: the facts flag stays off (lazyview decision 3), which is what the
            // buffer did before the flag existed — nothing per-id is tracked.
            core: buffer::Buffer::new(KeySpaces::SPACES, false),
            keys: KeySpaces::default(),
            queries: IndexMap::new(),
            since_ts: 0,
            first: None,
            last: None,
            keys_hex: false,
        }
    }
}

/// The backpressure state of the reader (#282): one budget over the keys buffered across all
/// rules, no per-rule budgets (lv-super's ruling — one number an operator can reason about).
/// The reader is pull-based and `next()` is cancel-safe (lazyview's design), so pausing is
/// simply *not polling* the reader: everything the reader keeps between `next()` calls is
/// sequence state, safe across any gap, and the events stay where a pause leaves them — the
/// server's binlog — because the engine only ever reconnects from the applied position.
///
/// The decision itself is [`Backpressure::decide`], split out so the unit test drives it
/// without a live engine (the `stmt_dml_gate` idiom). The stream loop turns the outcome into
/// the `if`-guards on the reader's two select arms; everything else the loop polls —
/// shutdown, `rx` (flush completions), the wake timer — stays armed while paused, which is
/// what lets a pause drain: the marks of the rules being flushed keep reaching their targets.
#[derive(Debug)]
struct Backpressure {
    /// Pause once the buffered count stands strictly above this. `u64::MAX`: disabled (a
    /// `LAZYWF_PENDING_BUDGET` of 0), where the one compare of the hot turn can never fire.
    budget: u64,
    /// Resume once the count falls to this or below (hysteresis at 90 %: a count hovering at
    /// the budget must not make the reader pause and resume every turn).
    resume_at: u64,
    paused: bool,
    /// When the current pause started (the moment `/status` shows the operator).
    since: Option<Instant>,
}

/// What one [`Backpressure::decide`] turn says the loop should say out loud.
#[derive(Debug, PartialEq, Eq)]
enum BpEvent {
    None,
    Started,
    Ended { held: std::time::Duration },
}

impl Backpressure {
    /// `budget` in buffered keys; `0` disables backpressure entirely (the pre-#282 behaviour,
    /// which stays one integer compare per loop turn to test).
    fn new(budget: u64) -> Self {
        let budget = if budget == 0 { u64::MAX } else { budget };
        Self {
            budget,
            resume_at: budget - budget / 10,
            paused: false,
            since: None,
        }
    }

    /// One turn of the stream loop. The hot path is the two compares below and nothing else:
    /// no allocation, no clock read while nothing changes (only a transition takes `now`).
    ///
    /// * Pause only at a transaction boundary: the marks of a half-read transaction reach the
    ///   buffers only at its COMMIT, so a pause taken inside one could wait forever for a
    ///   flush of keys that are still sitting unread in the reader. Over budget while
    ///   `in_txn`, the reader keeps reading; the next boundary re-decides. The overshoot is
    ///   therefore bounded by one transaction's keys above the budget: the count at the
    ///   boundary before the commit stood at or below the budget (else this pause had already
    ///   started), and the committing transaction is the only writer since.
    /// * Resume at `resume_at` (90 % of the budget), never at the budget itself, so a count
    ///   that oscillates around the budget does not flap the reader.
    fn decide(&mut self, buffered: u64, in_txn: bool, now: Instant) -> BpEvent {
        if !self.paused {
            if !in_txn && buffered > self.budget {
                self.paused = true;
                self.since = Some(now);
                return BpEvent::Started;
            }
            return BpEvent::None;
        }
        if buffered <= self.resume_at {
            // Held from `since`; a state this struct reports as paused always has one (the
            // field is only ever cleared here). Same-thread monotonic clock, so `now >= since`
            // — the comparison is belt for the panic-free path, not a real branch.
            let held = self
                .since
                .map(|s| if now > s { now - s } else { Default::default() })
                .unwrap_or_default();
            self.paused = false;
            self.since = None;
            return BpEvent::Ended { held };
        }
        BpEvent::None
    }
}

/// Moves one rule's pending-count change into the engine-wide total (#282): re-read the
/// rule's buffer, shift the difference between what the total already carries for it
/// (`pending_cached`) and what it now holds into `total`, and rest the cache.
///
/// The sites that change a buffer's pending count and must call this: `apply` (a committed
/// transaction's marks arrive), `spawn_flush` (the `begin`/`take` pair moves everything out
/// — including the failed early-out, where nothing moved and the sync is a no-op), the
/// `Outcome::Flush` arm of `on_done` (a chunk completes or comes back), and `rebase` (the
/// drain re-marks the whole buffer, generation included, at the new position). Rule removal
/// subtracts the removed rule's share at its site in `reload_config`. `persist` re-derives
/// every rule's share from the buffers themselves, which bounds any missed site to one
/// status tick and lets the subtraction below saturate instead of panic.
fn sync_buffered(st: &mut RuleState, total: &mut u64) {
    let now = st.buffer.pending_keys() as u64;
    *total = total.saturating_sub(st.pending_cached) + now;
    st.pending_cached = now;
}

enum Lane {
    Flush {
        since_ts: u32,
        first: Option<Instant>,
        /// Keys of this flush that have strikes.
        struck: Vec<String>,
        /// The pending queries taken for this flush, each with its id (the dedup key it was
        /// inserted under, so a failed flush puts it back and completes the generation
        /// without recomputing ids). Shared with the job, which only reads them: a flush that
        /// goes through never copies a parameter, and the copy `put_back_queries` needs
        /// happens on the one path that takes the queries back.
        queries: Arc<Vec<(String, KeyQuery)>>,
    },
    Reset,
}

/// A key the target refused this many times (while others went through) is dropped.
const STRIKES: u32 = 5;

/// Event target of a dropped key: `LAZYWF_LOG_FORMAT=json` lines with this `target` are the
/// undelivered keys (one event per key, fields as in [`log_undelivered`]).
const UNDELIVERED: &str = "lazywf::undelivered";

/// Logs one key given up after [`STRIKES`] refusals. Fields: `rule`, `target` (the target's
/// name), `key`, `reason` (the last refusal), `strikes`. `op` is not recorded: a flush merges
/// the keys of all triggers, so the insert/update/delete of a key is not known here.
fn log_undelivered(rule: &str, target: &str, key: &str, reason: &str, strikes: u32) {
    // Keep the established text spelling for plain keys. A string field makes the formatter
    // debug-escape control characters and quotes while JSON keeps the original full string.
    if key.chars().any(|c| c.is_control() || c == '"' || c == '\\') {
        warn!(
            target: UNDELIVERED,
            rule = %rule,
            target = %target,
            key = key,
            reason = %reason,
            strikes,
            "undelivered key dropped"
        );
    } else {
        warn!(
            target: UNDELIVERED,
            rule = %rule,
            target = %target,
            key = %key,
            reason = %reason,
            strikes,
            "undelivered key dropped"
        );
    }
}

/// Splits refused keys into those to try again and those dropped (strikes in `strikes`). A
/// refusal counts against a key when other keys of the same action went through (or it was
/// singled out before): when everything is refused, the template or the target is at fault,
/// not a key.
fn judge_strikes(
    strikes: &mut HashMap<String, u32>,
    rejected: Vec<(String, String)>,
    others_ok: bool,
) -> (Vec<String>, Vec<(String, String)>) {
    let mut retry = Vec::new();
    let mut dropped = Vec::new();
    for (k, why) in rejected {
        if !others_ok && !strikes.contains_key(&k) {
            retry.push(k);
            continue;
        }
        let n = strikes.entry(k.clone()).or_insert(0);
        *n += 1;
        if *n >= STRIKES {
            strikes.remove(&k);
            dropped.push((k, why));
        } else {
            retry.push(k);
        }
    }
    (retry, dropped)
}

enum Phase {
    Start,
    /// A job of this step is running.
    Waiting,
    /// Snapshot keys still to send; `batch` is in flight (kept until confirmed).
    Batches {
        keys: buffer::IdSet,
        total: u64,
        done: u64,
        batch: Option<Vec<String>>,
    },
    Strays {
        per_ep: Vec<buffer::IdSet>,
        ep: usize,
        done: u64,
        batch: Option<Vec<String>>,
    },
}

struct ResetRun {
    id: u64,
    reason: String,
    fingerprint: String,
    step: usize,
    phase: Phase,
    /// Keys marked since the current stray step began (never deleted as strays).
    touched: Option<buffer::IdSet>,
    backoff: Backoff,
}

/// In-memory counters, shown on `/status` only.
#[derive(Debug, Default)]
struct Counters {
    events: u64,
    actions_ok: u64,
    actions_failed: u64,
    select_ms: u64,
}

struct RuleState {
    rule: Arc<Rule>,
    incarnation: u64,
    buffer: Buffer,
    /// This rule's share of `Engine::buffered_keys`: its `buffer.pending_keys()` as of the
    /// last [`Engine::sync_buffered`]. The sync moves the difference into the engine total,
    /// so the backpressure check never walks the buffers (#282).
    pending_cached: u64,
    lane: Option<Lane>,
    /// A read-only reset job (snapshot keys, stray listing) is running.
    prep: bool,
    /// Confirmed up to here in an earlier run: transactions ending at or before it are skipped.
    skip_until: Option<Position>,
    /// Triggers broken since this position: the rule cannot mark keys.
    frozen_at: Option<Position>,
    reset: Option<ResetRun>,
    reset_state: String,
    last_error: Option<(String, u64)>,
    backoff: Backoff,
    /// A request arrived while this rule's reset was running: the steps run once more as soon
    /// as the run in flight finishes (a request is served exactly once, and one that lands
    /// mid-run must not be lost — [`Engine::serve_request`], [`Engine::schedule`]). In memory
    /// only: the binlog position already holds the request, so a crash replays it and nothing
    /// persistent has to remember it here.
    reset_again: bool,
    counters: Counters,
    /// Everything this rule has applied, on the **source's** clock (a header ts), stamped while
    /// the rule is [`rule_settled`] (see [`SourceClock::lag`]); 0: nothing since this process
    /// started — the clock then measures against the connection's `gap_ts`.
    applied_ts: u64,
    /// Refusals per key (see [`STRIKES`]).
    strikes: HashMap<String, u32>,
    /// What the table's row of this rule carried the last time [`Engine::persist`] wrote it
    /// (never read back: the columns the next write is compared against — see
    /// [`same_rule_row`]). `None` until this run has written the row: the first persist then
    /// writes it whole.
    written: Option<status::Write>,
    dirty: bool,
    /// The rule's resolved metric handles (`None` when metrics are off). Resolved once at rule
    /// load from the loaded config; the flush/drop sites only touch these atomics.
    mrule: Option<Arc<RuleHandle>>,
    mpair: Option<Arc<PairHandle>>,
}

impl RuleState {
    /// Splits refused keys into those to try again and those dropped. A refusal counts
    /// against a key when other keys of the same action went through (or it was singled out
    /// before): when everything is refused, the template or the target is at fault, not a key.
    fn judge(
        &mut self,
        rejected: Vec<(String, String)>,
        others_ok: bool,
    ) -> (Vec<String>, Vec<(String, String)>) {
        judge_strikes(&mut self.strikes, rejected, others_ok)
    }

    fn report_dropped(
        &mut self,
        rule: &str,
        target: &str,
        dropped: &[(String, String)],
        now_ms: u64,
    ) {
        let mpair = self.mpair.clone();
        for (k, why) in dropped {
            log_undelivered(rule, target, k, why, STRIKES);
            // The one place a key is given up after the fifth strike: count it here, next to the
            // `lazywf::undelivered` WARN. The label pair is the pre-resolved handle, no name is
            // named to the registry.
            if let Some(p) = &mpair {
                p.dropped(1);
            }
            self.last_error = Some((
                format!(
                    "key `{}` refused {STRIKES} times, dropped: {why}",
                    k.chars().take(200).collect::<String>()
                ),
                now_ms,
            ));
        }
    }
}

enum Outcome {
    Flush {
        fired: Fired,
        keep_queries: bool,
        resolved: Vec<String>,
    },
    Reset {
        run: u64,
        fired: Fired,
    },
    Snapshot {
        run: u64,
        keys: Result<buffer::IdSet, String>,
    },
    Strays {
        run: u64,
        per_ep: Result<Vec<buffer::IdSet>, String>,
    },
}

struct Done {
    rule: String,
    incarnation: u64,
    outcome: Outcome,
}

/// Where the rows of a table map go in this transaction.
#[derive(Clone)]
enum Route {
    Ignore,
    /// A table of the tool's own config; `rules` says it is `lazy_wire_fire_rule` itself,
    /// whose row writes the engine reads as the operator's request for a reset (see
    /// [`Engine::requested_rules`]).
    Config {
        rules: bool,
    },
    Watched(Arc<Watched>),
}

/// What one synchronous [`Engine::on_item`] decided: the item is fully applied (`Done`), or the
/// stream loop still owes a [`Item::TableMap`] its route lookup — the async half of the TABLE_MAP
/// arm ([`Engine::on_table_map`]).
///
/// The split was born of one rustc rule: an `async fn`'s future captures its parameters and holds
/// them across EVERY await of the body, so handing `&BinlogReader` into an async call made the run
/// loop's future not `Send` while the reader was not `Sync` (lazyview's `Tracker` image-map memo
/// was a `RefCell`, lazyview #353). lazyview #492 (#497) put that memo back to a plain field, so
/// its reader now pins `Send + Sync` at compile time (`src/binlog/stream.rs`) and the loop COULD
/// hold the reader across an await. The shape stays as a property, not as a workaround: applying
/// one event runs with no await at all, so none of the hot path enters the loop's future, and the
/// one async step an item can need — the TABLE_MAP's route — is handed the two facts it reads,
/// never the reader. Prefetching numbers the event already holds costs nothing on that cold path.
enum OnItem {
    Done,
    /// The TABLE_MAP's async half: route this table and insert the answer into `table_ids`.
    Route {
        table_id: u64,
        schema: String,
        table: String,
        tme: Option<MapFacts>,
    },
}

struct Watched {
    layout: Arc<Layout>,
    table: String,
    triggers: Vec<(String, Arc<Rule>, usize)>,
    /// Some trigger of the table builds its keys with a Full template, so a row's image has to
    /// be built as an object (computed once here: a row of a table with Simple keys only never
    /// pays for it).
    any_full: bool,
    /// Some trigger of the table fires on this row kind (the union of the triggers' `on` flags,
    /// computed once here beside `any_full`, see [`Engine::watched_kinds`]): a rows event of a
    /// kind none of them watches marks nothing, so it is never even decoded (see
    /// [`Engine::on_rows`]).
    any_on: On,
    /// Per entry of [`Watched::triggers`], in the same order: how that trigger's keys name
    /// themselves (see [`key_hex_of`]) — `Some(true)` when every key is the hex text of the bytes
    /// of a `binary`-family column, `Some(false)` when every key is text some charset decodes,
    /// `None` when the trigger marks no keys at all. A row image renders the same for both kinds
    /// (see [`Layout::value`]: one column, one spelling); what this decides is how the flush
    /// binds the keys it collects — as hex text through `UNHEX(?)`, or as text — so a hex
    /// trigger's key, its `keys_sql`'s bound bytes and the flush's `:keys` all carry the same
    /// uppercase hex. Taken once per route, like `any_full` and for the same reason: a table
    /// whose keys are text pays nothing. `refuse_binary_keys` leaves no two triggers of one rule
    /// disagreeing, so the keys a rule's buffer holds are always of one kind.
    key_hexes: Vec<Option<bool>>,
    /// Per entry of [`Watched::triggers`], in the same order: that trigger's `keys_sql` with the
    /// placeholder of every bound `binary`-family column spelled [`lazyview::catalog::HEX_PARAM`]
    /// (its bytes travel as hex text and the server decodes them), or `None` when no bound
    /// column needs it — the statement compiled at load then goes out unchanged. Expanded once
    /// per route rather than per row: the text does not depend on the row.
    hex_keys_sql: Vec<Option<Arc<str>>>,
    /// Per entry of [`Watched::triggers`], in the same order: what that trigger takes from a row
    /// image (see [`TriggerReads`]). Asked only of an event whose image came up short, so a full
    /// image — every INSERT, and on the servers that write complete images every UPDATE and DELETE
    /// too — never looks at it.
    reads: Vec<TriggerReads>,
}

/// What one trigger takes from a row image, decided when the route is built.
///
/// The engine needs it to answer one question per row of a SHORT image: does this trigger read a
/// column the image does not carry? If it does, the row is refused for the trigger (see
/// [`Engine::on_rows`]); if it does not, every value the trigger reads is in the image and paired
/// to its own column, and the trigger marks as it always did. A full image carries all of it, so
/// nothing is asked of these fields then.
pub(crate) struct TriggerReads {
    /// The layout indices the trigger reads: the columns its key names, the columns its
    /// `keys_sql` binds, and the columns it compares (`changed_columns`). Sorted, and the
    /// duplicates gone.
    cols: Vec<usize>,
    /// A Handlebars key that can read columns it never names — a bare `this`, `new`, `old` or
    /// `row` in one of its tags — so a short image cannot be judged for it column by column.
    whole_row: bool,
}

impl TriggerReads {
    /// What `t`'s keys, its `keys_sql` and its comparisons take from a row image, decided for the
    /// route: the layout indices of every column it reads — the columns its key names (a `Simple`
    /// key's `Seg::Col` names, the paths a Handlebars key makes inside its tags), the columns its
    /// `keys_sql` binds, and its `changed_columns` — sorted and deduped, and whether a Handlebars
    /// key can render the row itself (see [`hb_scan`]), which no list of columns covers.
    fn build(t: &crate::rule::Trigger, layout: &Layout) -> TriggerReads {
        // The key's columns and its bound columns: what `refuse_binary_keys` asks too (see
        // [`key_column_reads`]), plus what the trigger compares, which reads both images of the row.
        let mut cols = key_column_reads(t, layout);
        for c in &t.def.changed_columns {
            cols.extend(layout.index(c));
        }
        cols.sort_unstable();
        cols.dedup();
        TriggerReads {
            cols,
            whole_row: match &t.key {
                // Only a template that reaches for the row as a whole can name a column the rule
                // never wrote down; a `Simple` key names all of its own reads. Each line of a Full
                // key is a template of its own (see [`KeyTemplate::Full`]), so one bare row root
                // anywhere in the key makes the whole key unjudgeable column by column — hence the
                // source the lines were compiled from, the same text [`key_marked_columns`] reads.
                // A Full key whose source this build does not have is answered as the row itself:
                // nothing here can say what it reads.
                Some(KeyTemplate::Full(_)) => match &t.def.key {
                    Some(src) => hb_scan(src).1,
                    None => true,
                },
                _ => false,
            },
        }
    }

    /// The list for a trigger this build cannot account for — a route whose trigger index leads
    /// nowhere. It reads the whole row, so a short image refuses its rows: the answer to a question
    /// this build cannot ask.
    fn blind() -> TriggerReads {
        TriggerReads {
            cols: Vec::new(),
            whole_row: true,
        }
    }

    /// What this trigger reads of `imgs` that the images cannot give it: `None` when every value it
    /// takes is there (and paired to its own column), `Some` with the reason the row is refused.
    ///
    /// A blind image — short, and nothing said which columns its values are — answers `false` for
    /// every column, so a trigger that reads anything at all is refused by it.
    fn unread(&self, imgs: &[Option<Image<'_>>; 2]) -> Option<ShortRead> {
        if self.whole_row {
            // A template that can name any column of the row cannot be checked column by column,
            // and an image that is missing one cannot be rendered for it at all.
            return Some(ShortRead::WholeRow);
        }
        // The first read the images cannot give, named as the report says it.
        self.cols
            .iter()
            .copied()
            .find(|i| imgs.iter().flatten().any(|img| !img.carries(*i)))
            .map(ShortRead::Col)
    }
}

/// What a trigger reads of a row image the server left short, and cannot be given.
enum ShortRead {
    /// A column the image carries no value for.
    Col(usize),
    /// The whole row: a Handlebars key with a bare row root in it can read any column, so an
    /// image that is missing one cannot be rendered for it.
    WholeRow,
}

impl Watched {
    /// Does any trigger of this table fire on `kind`? If none does, the rows events of that
    /// kind mark nothing (the `on` check in [`Engine::row_keys`] drops every row), so they are
    /// skipped undecoded (see [`Engine::on_rows`]).
    fn watches(&self, kind: RowsKind) -> bool {
        match kind {
            RowsKind::Insert => self.any_on.insert,
            RowsKind::Update => self.any_on.update,
            RowsKind::Delete => self.any_on.delete,
        }
    }
}

/// A built route and the catalog generation its layout came from (see [`RouteCache`]).
struct WatchedEntry {
    gen: u64,
    w: Arc<Watched>,
}

/// The per-table cache of built routes. A TableMap event for an already-routed table is
/// answered from here (see [`Engine::route`]) instead of rebuilding the trigger list, the
/// `format!`ed name and the flags from the rules on every event.
///
/// A hit requires three things: the table's entry exists; it was built at the catalog's
/// current generation (nothing has been invalidated since — the counter is bumped by every
/// mutation of either catalog map); and its `Layout` is still the one the catalog hands out
/// for exactly this event — the plain `information_schema` layout for an event that names no
/// columns, a layout derived from the event's own names for a full-metadata one. None of the
/// three allocates except the two small `String`s of the folded key when `lower_names` is on,
/// and even those are few beside the list and `format!`ed name this cache replaces. That
/// identity is what keeps the DDL-survival rule: a `Watched` built
/// from the `information_schema` layout can never answer a FULL-named request, no FULL-derived
/// layout ever answers a plain one (the catalog's two caches never share an `Arc`, and a FULL
/// entry's own names are part of its key), and a layout re-read under a DDL is a new `Arc`,
/// which fails the check even before the generation counter is consulted.
#[derive(Default)]
struct RouteCache {
    entries: HashMap<(String, String), WatchedEntry>,
}

impl RouteCache {
    /// Records the route `route` built for a table at the catalog's current generation.
    fn insert(&mut self, key: (String, String), w: Arc<Watched>, gen: u64) {
        self.entries.insert(key, WatchedEntry { gen, w });
    }

    /// Drops everything: the rules were rebuilt, or a reset started — the ways the trigger
    /// list a cached entry holds can go stale while the layout stays (see
    /// [`Engine::rebuild_routes`] and [`Engine::start_reset`]).
    fn clear(&mut self) {
        self.entries.clear();
    }

    /// Drops one table's entry, or a whole schema's (the `*` form `forget_columns` takes).
    fn forget(&mut self, key: &(String, String)) {
        if key.1 == "*" {
            self.entries.retain(|k, _| k.0 != key.0);
        } else {
            self.entries.remove(key);
        }
    }

    /// The route for `key`, if the cached one is still the answer for an event that carries
    /// `names` as its own column names (`None`: the event names none, so only the plain
    /// `information_schema` layout answers it). The hit check is
    /// `Arc::ptr_eq(cached.layout, the same Arc<Layout> the catalog currently returns for
    /// exactly this event's names)` — [`Catalog::current`] is that answer — and a
    /// generation that moved since the entry was built is a cheap pre-check that something
    /// was invalidated. Not just "the counter matches": the identity check is what decides.
    /// With folded names (`lower_names`) the entry is keyed by the folded pair, so the
    /// lookup folds first — as `norm` does on the path that builds the entry — while the
    /// catalog is keyed by the event's raw names, so `current` is asked with those.
    fn probe(
        &self,
        catalog: &Catalog,
        lower_names: bool,
        key: &(String, String),
        names: Option<&[String]>,
    ) -> Option<Route> {
        let folded;
        let ekey = if lower_names {
            folded = (key.0.to_lowercase(), key.1.to_lowercase());
            &folded
        } else {
            key
        };
        let entry = self.entries.get(ekey)?;
        if entry.gen != catalog.generation() {
            return None;
        }
        let current = catalog.current(key, names)?;
        if !Arc::ptr_eq(&entry.w.layout, current) {
            return None;
        }
        Some(Route::Watched(entry.w.clone()))
    }
}

/// The text a row's Simple keys are built in, reused from row to row: building one key is a
/// `clear` and some pushes, never an allocation.
#[derive(Default)]
struct KeyScratch {
    key: String,
}

impl KeyScratch {
    /// Empties the scratch (its capacity stays) and hands it out to build one key line in.
    fn begin(&mut self) -> &mut String {
        self.key.clear();
        &mut self.key
    }
}

/// A non-secret description of the source of an invalid key, for the operator warning.
fn invalid_key_source(line: &[template::Seg]) -> String {
    let columns: Vec<&str> = line
        .iter()
        .filter_map(|seg| match seg {
            template::Seg::Col(column) => Some(column.as_str()),
            template::Seg::Lit(_) => None,
        })
        .collect();
    match columns.as_slice() {
        [] => "the key template".to_string(),
        [column] => format!("column `{column}`"),
        _ => format!("columns `{}`", columns.join("`, `")),
    }
}

/// What building one row's keys touches in the engine, borrowed as pieces: `marks` the rules
/// this transaction has marked so far, `rules` their buffers, `scratch` the string a key line is
/// built in, `render_warnings` the Full keys that did not render, `invalid` the non-secret
/// source of keys holding control characters and `invalid_keys` how many were ever reported (the invalid ones are
/// reported once the rows are done), and `lossy` the keys whose bytes no charset could be read
/// as — collected here and reported by [`Engine::on_rows`] once per trigger through
/// `lossy_refusals` (the decode-point guard, see [`Layout::key_is_lossy`]).
struct RowCtx<'a> {
    marks: &'a mut HashMap<String, Marks>,
    rules: &'a mut BTreeMap<String, RuleState>,
    scratch: &'a mut KeyScratch,
    render_warnings: &'a mut u64,
    invalid_keys: &'a mut u64,
    invalid: &'a mut Vec<(String, u64, String)>,
    lossy: &'a mut Vec<(String, u64, String)>,
    lossy_refusals: &'a mut HashSet<(String, u64)>,
    /// Rows dropped because their image came up short and the trigger reads a column of it the
    /// server did not write: collected here and reported by [`Engine::on_rows`] once per trigger
    /// through `short_refusals`, with the whole sentence the rule carries.
    short: &'a mut Vec<(String, u64, String)>,
    short_refusals: &'a mut HashSet<(String, u64)>,
}

struct XaTxn {
    start: Position,
    marks: HashMap<String, Marks>,
    prepared_at: Instant,
    /// The GTID of the prepared body, held here (not in the consumed set) until the transaction
    /// is resolved: an XA COMMIT **or** an XA ROLLBACK releases it (lazyview a0823f3). Left to
    /// drop with a rollback, a GTID dump would re-send that body without the event that resolved
    /// it, and the re-read prepare would hold every later save back as an open XA transaction.
    gtid: Option<String>,
}

/// Where the stream was before a replay for re-enabled rules moved it back.
struct Rewound {
    boundary: Position,
    settled: Position,
    rules: Vec<String>,
}

/// What [`Engine::resume_by_gtid`] decided about a saved position written by another server.
///
/// The bar is lazyview's ("a silent wrong resume is the one outcome the resume bar forbids"):
/// either this server's own words prove it holds everything the instance consumed and will still
/// be asked for, or the start is exactly what it was before the consumed set existed — every rule
/// loses continuity and runs its reset steps.
enum Adopt {
    /// Open the dump on the saved set and keep every rule's continuity.
    Resume(String),
    /// Rebuild as today; the string says why, in the log.
    Rebuild(String),
}

/// The instance's ONE consumed GTID set: every transaction the stream has **committed** through,
/// as sorted disjoint intervals (the shared [`lazyview::source::mysql::GtidSet`] shape).
///
/// This is lazyview's design, ported (owner ruling 2026-11-29, Q-14 "follow lazyview"): one set
/// for the instance, merged once per transaction at its commit and rendered only when a merge
/// changed it (lazyview's ruling 6 — nothing added to the event path), persisted with the
/// instance's `*` position as the cursor text `file:pos[g=…]`, and used to answer one question:
/// may a start on a *different server* resume where this instance left off. The set is what
/// makes that answer honest — `saved ⊆ server.gtid_executed` is the proof the new server holds
/// everything already consumed, and a set that over-claims is what would skip transactions no
/// rule ever applied. So the two states below hold the set back from every save and every GTID
/// dump until they are settled, and never guess: a silent wrong resume is the one outcome the
/// resume bar forbids.
///
/// The XA rule is lazyview's a0823f3: the prepared body's number joins the set when the
/// transaction is **resolved** — by `XA COMMIT` *or* by `XA ROLLBACK` (the commit's own number
/// joins like any commit's, at its end) — because a dump that re-sent a resolved body without
/// the event that resolved it would leave the engine holding every later save back against a
/// prepare that can never complete.
struct Consumed {
    flavor: Flavor,
    set: source::mysql::GtidSet,
    /// The cached render of `set` (the flavor's own set grammar), rebuilt only after a merge.
    text: Option<String>,
    dirty: bool,
    /// A set seeded from the server's own state is held back until the saved position reaches
    /// this mark: the seed claims everything the server had executed when it was read, and only
    /// at or below the position read with it is that claim proven by the stream.
    seed_hiw: Option<Position>,
    /// The seed claims transactions above the position this run starts from — a start this
    /// server never wrote. Such a set is unusable for the whole run: no save carries it and no
    /// dump anchors on it, and the file/pos and identity rules answer alone.
    seed_unproven: bool,
    /// An XA COMMIT whose prepared body this run never read: the set cannot name that body, and
    /// a dump anchored on an under-claiming set would re-send the body on every connect. No save
    /// carries the set for the rest of the run (the position rows still move, so a later restart
    /// resumes by file and position exactly as before this plan).
    xa_gap: bool,
    /// Whether this run has been given a starting set at all (by a saved cursor or by the
    /// server's own state). A run that was never seeded — the source would not answer, or the
    /// boot died before it asked — carries nothing, which is the behavior these builds had
    /// before the consumed set existed.
    seeded: bool,
    /// Whether the status table has the column that would hold the set. Without it (an account
    /// that cannot `ALTER`, which is what `docs/server-setup.md` documents) there is nowhere to
    /// put a set, and a set that cannot be stored is not a resume — it is a claim that dies with
    /// the process. So the whole feature is off: nothing is merged, nothing is saved, `/status`
    /// shows no set, and a start whose identity moved says so and resumes by file and position.
    /// `model::ensure` decides this once, at startup, and says why in one ERROR line.
    enabled: bool,
}

impl Consumed {
    fn new(flavor: Flavor) -> Self {
        Consumed {
            flavor,
            set: source::mysql::GtidSet::new(),
            text: None,
            dirty: false,
            seed_hiw: None,
            seed_unproven: false,
            xa_gap: false,
            seeded: false,
            enabled: true,
        }
    }

    /// Turns the tracking off for a run whose status table has no `binlog_cursor` column (see
    /// [`Consumed::enabled`]). The builder form so the `Engine` literal states, in the field
    /// itself, which shape of the tool is running.
    fn with_column(mut self, present: bool) -> Self {
        self.enabled = present;
        self
    }

    /// Which statements [`crate::status`] may use: the same fact as [`Consumed::enabled`], in the
    /// form the SQL is chosen by, so a flush can never name a column this install does not have.
    fn columns(&self) -> crate::status::Columns {
        crate::status::Columns::from(self.enabled)
    }

    /// One committed transaction's number joins the set (the in-place fast path of
    /// `mysql::merge_interval`; an allocation only for a first-time source id).
    fn merge(&mut self, g: &str) {
        if !self.enabled {
            return;
        }
        if source::merge_gtid(self.flavor, &mut self.set, g) {
            self.dirty = true;
        }
    }

    /// The end of an ordinary transaction: its number (had it carried one) joins the set.
    fn commit_txn(&mut self, gtid: &Option<String>) {
        if let Some(g) = gtid {
            self.merge(g);
        }
    }

    /// The end of an XA transaction's **prepared body**: its number waits in the `XaTxn` until
    /// the transaction is resolved, so it joins neither set nor stream here.
    fn prepare_body(&mut self, gtid: Option<String>, held: &mut Option<String>) {
        if held.is_none() {
            *held = gtid;
        }
    }

    /// A prepared body resolved, by `XA COMMIT` or by `XA ROLLBACK` (a0823f3): its number joins
    /// the set either way, together with the resolving statement's own number, which arrived as
    /// an ordinary transaction of its own.
    fn resolve_body(&mut self, held: Option<String>) {
        if let Some(g) = held {
            self.merge(&g);
        }
    }

    /// The seed of a run: `Some` = the set a saved cursor brought (already proven, no mark),
    /// `None` = nothing was saved, so seed from the server's own executed state and hold it back
    /// until the saved position reaches `hiw`. An empty state (GTIDs off, pre-GTID source) seeds
    /// nothing: the file/pos and identity rules answer alone.
    fn seed(
        &mut self,
        from_cursor: Option<String>,
        server_state: Option<String>,
        hiw: Position,
        start: &Position,
    ) {
        if !self.enabled {
            // Nothing to seed into and nothing to store afterwards: the start that asks is the
            // one the missing column already ruled out of the GTID path.
            return;
        }
        self.set = source::mysql::GtidSet::new();
        self.text = None;
        self.dirty = true;
        self.seed_hiw = None;
        self.seed_unproven = false;
        self.xa_gap = false;
        self.seeded = true;
        if let Some(g) = from_cursor {
            self.set = source::parse_set(self.flavor, &g);
            return;
        }
        let Some(state) = server_state.filter(|s| !s.trim().is_empty()) else {
            return;
        };
        let seed = source::parse_set(self.flavor, &state);
        // The high-water read came last, so every transaction the seed claims was committed by
        // then — hence logged at or before `hiw`. A start ahead of it is a position this server
        // never wrote, and the gate below could never be consumed: refuse the seed for the run.
        if *start > hiw {
            self.set = source::mysql::GtidSet::new();
            self.seed_unproven = true;
            return;
        }
        self.set = seed;
        self.seed_hiw = Some(hiw);
    }

    /// A save of `pos` reached the seed's mark: the stream has consumed through everything the
    /// seed claims, so the set is proven from here on.
    fn note_saved(&mut self, pos: &Position) {
        if self.seed_hiw.as_ref().is_some_and(|h| pos >= h) {
            self.seed_hiw = None;
        }
    }

    /// The set as the flavor's canonical text — what a cursor carries and `/status` shows. `None`
    /// while it is empty, unproven, or standing behind the seed's mark.
    fn text(&mut self) -> Option<String> {
        if !self.enabled {
            return None;
        }
        if self.seed_hiw.is_some() || self.seed_unproven || self.xa_gap {
            return None;
        }
        if self.dirty {
            // Not "is empty": a set of source ids with no transactions behind them (`uuid:`, the
            // number 0 a `SET @@GTID_NEXT` assigns) is no set either, and a cursor carrying one
            // would be refused at the dump anyway.
            self.text = if names_a_transaction(&self.set) {
                Some(source::render_set(self.flavor, &self.set))
            } else {
                None
            };
            self.dirty = false;
        }
        self.text.clone()
    }

    /// The set a save may carry with `pos`, or `None` for "no set": empty, unproven, held back
    /// by the seed's mark, broken by an unread XA COMMIT, or not the set of *this* position —
    /// which is what `exact` says (the caller has floored `pos` at every rule and every open XA,
    /// so equality is the statement that nothing is behind it).
    fn text_for_save(&mut self, pos: &Position, exact: bool) -> Option<String> {
        self.note_saved(pos);
        if !exact {
            return None;
        }
        self.text()
    }
}

/// How many distinct catalog-error kinds are named for one table before the latch stops naming
/// new ones (mirrors lazyview #517's `MAX_CATALOG_WARN_KINDS`). One catalog outage is a handful
/// of messages per table — a broken connection, a revoked right, a control statement that
/// stalled — so the cap is never reached in practice; it only bounds the latch against a source
/// that would otherwise mint a fresh message at every `TABLE_MAP`. Past it the event is still
/// re-read exactly the same way (that decision is the loop's, see [`on_item_failure`], and this
/// latch gates nothing but the line); only new messages go unnamed — the one that mattered is
/// already on the log.
const MAX_CATALOG_WARN_KINDS: usize = 16;

/// The catalog-lookup-failure WARN latch (mirrors lazyview #517's `CatalogFailures`). When the
/// catalog fails to answer at the [`Engine::on_table_map`] boundary — the control connection
/// died, a right was revoked, a statement stalled ([`ControlStalled`]) — the error goes to the
/// stream loop, [`on_item_failure`] classes it `Retry`, and the round ends there: the reader is
/// dialed again at the boundary and this same `TABLE_MAP` is asked again, until the fault heals
/// or the [`ITEM_FAILURE_ATTEMPTS`] attempts are spent. The loop's own WARN of the error names
/// the error and the position but not which table was being asked. This latch is what lets the
/// reason reach the operator once per (table, error kind) instead of once per re-read, while the
/// re-reads pay nothing for it: a named (table, kind) answers on two hash probes, and the key is
/// cloned only where the line is actually written. A table's latch is dropped when the catalog
/// answers it again (see [`Engine::on_table_map`]), so a later outage of the same kind is a
/// fresh line, not silence. It gates nothing but the line — the re-read and the exit are the
/// loop's — and a table the catalog will not answer stays unrouted meanwhile, its rows unmarked.
#[derive(Default)]
struct CatalogFailures {
    /// Normalized `(schema, table)` — the key space [`Engine::mismatched`] uses — to the error
    /// kinds already named for it.
    warned: HashMap<(String, String), HashSet<String>>,
}

impl CatalogFailures {
    /// Writes the WARN naming `key` and the error `kind` the first time this (table, kind) is
    /// seen and answers whether a line was written. A kind already named for the table answers
    /// `false` and writes nothing — the round re-reads the failed event whether or not this line
    /// was ever written (the re-read is the loop's own, see [`OnFail::Reread`]), and this decides
    /// only the logging. Past the per-table cap, new kinds are likewise silent.
    fn report(&mut self, key: &(String, String), kind: &str) -> bool {
        // The silent path is taken before anything is cloned: a (table, kind) already named —
        // or a table whose cap is full — costs two hash probes and no allocation of the latch's
        // own, which is the only path a continuing outage reaches round after round.
        if self
            .warned
            .get(key)
            .is_some_and(|kinds| kinds.contains(kind) || kinds.len() >= MAX_CATALOG_WARN_KINDS)
        {
            return false;
        }
        // Beyond the guard the line is new (the table, or this table's this kind, has not been
        // seen) — the key clone and the kind's String belong to a line the operator is about to
        // read, on a path that has just paid a failed database round trip.
        let kinds = self.warned.entry(key.clone()).or_default();
        if kinds.len() >= MAX_CATALOG_WARN_KINDS || !kinds.insert(kind.to_string()) {
            return false;
        }
        warn!(
            "catalog lookup for `{}`.`{}` failed: {kind}: the table cannot route until the \
             catalog answers, so its transaction is read again from the boundary",
            key.0, key.1
        );
        true
    }

    /// The catalog answered `key` — its layout came back, even where the column-count check
    /// later refused it, which is still an answer: the table is reachable again. Drop its latch,
    /// so a later failure of the very same kind is named again rather than silenced by the last
    /// outage. Free while no table is latched: one `is_empty`, no hashing, no borrow of the map.
    fn answered(&mut self, key: &(String, String)) {
        if !self.warned.is_empty() {
            self.warned.remove(key);
        }
    }
}

pub struct Engine {
    cfg: Config,
    lock: String,
    opts: Opts,
    binlog_opts: Opts,
    control: Conn,
    /// The two facts that hold a flush back — control-connection stall and the lock-confirmation
    /// state — in one cell shared with the spawned flush jobs (see [`FireGate`]). The reads that
    /// used to consult the `control_stalled` / `lock_unconfirmed` flags now go through it, so a
    /// flag set after a job is spawned is still visible to that job before it sends (E-2).
    gate: Arc<FireGate>,
    /// When to next retry a replacement while `control_stalled` stands (the cadence of
    /// [`CONTROL_RETRY_WAIT`], kept so a held connection costs one bounded connect per retry).
    next_control_try: Instant,
    /// How many times in a row the heal path has been refused the instance lock by an answer
    /// that proved nothing. A refusal whose holder is some other session is a peer and is fatal
    /// at once (see [`lock::holder`] and [`denied_by_peer`]); these are the ones the node waits
    /// out instead, for [`CONTROL_LOCK_DENIES`] of them before it says so and stops.
    lock_denies: u32,
    /// Whether the WARN of the current episode has been logged for a replacement control
    /// connection that never answered [`Conn::new`]'s connect bound
    /// ([`Engine::heal_control`], which returns `Ok` silently there: the retry cadence would
    /// otherwise print one line per attempt for the whole outage, next to the stream's own
    /// backoff lines). Cleared when a connect or a ping gets through, so the next episode is
    /// reported as loudly as the first.
    heal_conn_warned: bool,
    /// The id of the control session that last took the lock, as [`lock::connection_id`] words
    /// it. The heal path compares the holder of a refused take against it: the same id is this
    /// node's own closing session, a different one is a peer that has taken its place.
    control_conn_id: Option<String>,
    env: Arc<Env>,
    flavor: Flavor,
    identity: String,
    lower_names: bool,
    health: Arc<Health>,
    /// The metrics registry when `LAZYWF_METRICS_ADDR` is set (`None` = off entirely).
    metrics: Option<Arc<Metrics>>,
    catalog: Catalog,

    /// After the last transaction read.
    boundary: Position,
    /// After the last transaction that touched anything but the status table.
    settled: Position,
    in_txn: bool,
    txn_foreign: bool,
    /// GTID of the last transaction read (`None` when it had none: the fence then waits
    /// another way).
    last_gtid: Option<String>,
    txn_gtid: Option<String>,
    /// The stream read an `XA START` but not yet the end of that transaction's body: the body's
    /// GTID belongs to its [`XaTxn`], not to the ordinary end-of-transaction merge.
    in_xa_txn: bool,
    /// The instance's ONE consumed GTID set (the resume-by-GTID plan; owner ruling 2026-11-29:
    /// one set per instance, never per rule or per target).
    consumed: Consumed,
    /// The set the next binlog dump is asked to start from: `Some` while a resume by GTID has
    /// not yet seen its first real position, so a connect retry re-sends the GTID request
    /// rather than a file and position this server never wrote (see [`Engine::stream`]).
    stream_gtid: Option<String>,
    last_event_ts: u32,
    caught_up: bool,
    table_ids: HashMap<u64, Route>,
    txn_marks: HashMap<String, Marks>,
    /// The string a row's Simple keys are built in (see [`KeyScratch`]).
    key_scratch: KeyScratch,
    xa_current: Option<(String, XaTxn)>,
    xa_pending: HashMap<String, XaTxn>,
    /// Rules enabled again at a position the stream has passed: replayed from there (see
    /// `begin_rewind`), not reset.
    rewinds: Vec<(String, Position)>,
    /// A replay whose first connect is pending, to undo if its position was purged meanwhile.
    rewound: Option<Rewound>,
    /// Tables created `LIKE` another while streaming (copy → original): the copies an online
    /// schema change fills and then swaps in.
    shadows: HashMap<(String, String), (String, String)>,
    /// Rate limiting of the statement-format DML warning ([`Engine::note_statement_dml`]):
    /// per (schema, table) the time of the last line — `None` while no line has been logged yet,
    /// which is how the first event logs at once without any arithmetic on the clock — and the
    /// events folded into the next line. Bounded by [`MAX_STMT_DML_TABLES`].
    stmt_dml_last: HashMap<(String, String), (Option<Instant>, u64)>,
    /// Statement-format DML events seen since the start (`lazywf_statement_events_ignored_total`,
    /// and `/status`): the map above stops taking tables once it is full, this number does not.
    stmt_dml_ignored: u64,
    /// INCIDENT events seen since the start (`lazywf_binlog_incidents_total`, and `/status`):
    /// the source reported it could not log the rows of a statement. Counted per event.
    binlog_incidents: u64,
    /// The one WARN [`Engine::note_statement_dml`] says when [`MAX_STMT_DML_TABLES`] is reached:
    /// a table set that no longer fits says so, instead of looking like a quiet source.
    stmt_dml_capped: bool,

    config_dirty: Option<Instant>,
    config_fp: u64,
    next_poll: Instant,
    targets: HashMap<String, Arc<Target>>,
    routes: HashMap<(String, String), Arc<Vec<(String, usize)>>>,
    /// The routes built by [`Engine::route`], cached per table (see [`RouteCache`]).
    route_cache: RouteCache,
    rules: BTreeMap<String, RuleState>,
    saved: HashMap<String, Saved>,
    incarnations: u64,
    runs: u64,
    target_backoff: HashMap<String, Backoff>,
    /// Tables whose binlog layout does not match (reported once).
    mismatched: HashSet<(String, String)>,
    /// The catalog-lookup failures already named per table, so a table whose `TABLE_MAP` read
    /// keeps failing costs one WARN per (table, error kind) across the re-reads of the outage,
    /// not one per re-read (see [`CatalogFailures`] and the `Err` arm of
    /// [`Engine::on_table_map`]). Empty, and on the answering path one `is_empty` check, outside
    /// a catalog outage.
    catalog_failures: CatalogFailures,
    column_warnings: HashSet<(String, u64, String)>,
    /// Triggers already reported as reading a row image the server left short (see
    /// [`Engine::on_rows`]), warned about once.
    short_refusals: HashSet<(String, u64)>,
    /// Triggers already reported as keying on bytes no charset defines (see
    /// `refuse_binary_keys`), warned about once.
    binary_refusals: HashSet<(String, u64)>,
    /// Per rule, how the first trigger the engine built a route for named its keys, and the table
    /// that trigger reads (see [`key_kind_conflict`]). One flush binds every `:keys` of a rule's
    /// statement one way, so no later trigger of that rule may name them the other way; cleared
    /// with the routes themselves (`rebuild_routes`), so the answers always come from the triggers
    /// that are running now.
    key_kinds: HashMap<String, (bool, String)>,
    /// Triggers already reported as holding a key whose bytes no charset could be read as, row
    /// by row (see `Layout::key_is_lossy`), warned about once. The rows themselves are dropped
    /// either way; this only holds the report back.
    lossy_refusals: HashSet<(String, u64)>,
    tx: mpsc::UnboundedSender<Done>,
    /// When the next status tick is due — **in either half of the turn**: the loop calls
    /// [`Engine::tick_inside_txn`] at this instant while one source transaction is open and
    /// [`Engine::housekeeping`] at it outside one, and each of them publishes the figures there
    /// (see [`status_tick`], the one rule both halves read). Armed `cfg.status_every` after the
    /// *attempt*, the way `next_control_try` is armed after its attempt, so a tick whose
    /// statements burned their whole bounds still leaves a full `status_every` of streaming before
    /// the next one. A successful [`Engine::persist`] arms it too: a write is a publish, and a
    /// better one than the memory-only half can offer. This is the one field for both halves since
    /// #332: outside a transaction the cadence used to hang off `last_persist`, a *write*'s
    /// timestamp — and while the gate is parked no write is ever owed, which is how a parked gate
    /// came to publish nothing at all.
    next_publish: Instant,
    /// What the instance row carried the last time [`Engine::persist`] wrote it (the columns
    /// the next write is compared against — see [`same_star_row`]). `None` until this run has
    /// written it.
    star_written: Option<status::Write>,
    render_warnings: u64,
    invalid_keys: u64,
    /// Schemas already checked against the server's binlog filters (see `check_binlog_filters`).
    filter_checked: HashSet<String>,
    /// The checked schemas the filters drop (shown on `/status`).
    binlog_filtered: BTreeSet<String>,
    /// A binlog dump error whose message says nothing about the position (see `binlog_unusable`):
    /// the position is kept and the dump retried; shown on `/status` until the stream recovers.
    stream_error: Option<String>,
    /// What the stream loop remembers of the events this build cannot decode (see
    /// [`UndecodableWatch`]): the position its one line named, and how many such events there were.
    undecodable: UndecodableWatch,
    /// What the reader knows of the **source's** clock (see [`SourceClock`]): fed by the routed
    /// rows events and the heartbeats in [`Engine::on_item`], reset on every connect, and asked
    /// the source's time per [`CLOCK_REFRESH`] tick. The per-rule `source_lag_seconds` on
    /// `/status` and `lazywf_source_lag_seconds` are read from here at publish.
    clock: SourceClock,
    /// When the source's time was last asked ([`Engine::refresh_source_clock`]); moves on every
    /// attempt, failure included, so a flapping source cannot make this a per-turn statement.
    last_clock: Instant,
    /// The keys buffered across all rules: the sum of every rule's `Buffer::pending_keys`,
    /// the same count `/status` and `lazywf_pending_keys` expose per rule. Maintained at the
    /// four sites that change a buffer's pending count ([`Engine::sync_buffered`]) and
    /// re-derived from the buffers on every `persist`, so the stream loop's backpressure
    /// check reads a cached `u64` — one integer compare per loop turn, no allocation, no
    /// walk over the rules (#282).
    buffered_keys: u64,
    /// The reader's backpressure state (see [`Backpressure`]).
    bp: Backpressure,
}

fn server_code(e: &anyhow::Error) -> Option<u16> {
    e.chain()
        .find_map(|c| match c.downcast_ref::<mysql_async::Error>() {
            Some(mysql_async::Error::Server(se)) => Some(se.code),
            _ => None,
        })
}

fn server_messages(e: &anyhow::Error) -> impl Iterator<Item = String> + '_ {
    e.chain()
        .filter_map(|c| match c.downcast_ref::<mysql_async::Error>() {
            Some(mysql_async::Error::Server(se)) => Some(se.message.clone()),
            _ => c
                .downcast_ref::<mysql_async::ServerError>()
                .map(|se| se.message.clone()),
        })
}

/// The 1236 wordings that say the requested position can never be served: the binlog file was
/// purged or is gone, the position is past the end of the file, or the GTIDs needed are gone.
/// From the servers' own sources — MySQL/Percona `sql/rpl_binlog_sender.cc` (8.0, 8.4, 9.x) and
/// MariaDB `sql/sql_repl.cc` (10.11–13.1); a purged file or GTIDs is already caught by
/// `source::is_missing_binlog`. Every other 1236 message — an event larger than
/// `max_allowed_packet`, a damaged event, the binlog closed, a GTID mode mismatch — reports a
/// server-side problem that says nothing about the position, so the position is kept and the
/// dump retried; an unknown message retries too, since the default must never re-send a target.
fn position_unavailable(e: &anyhow::Error) -> bool {
    const LOST: [&str; 7] = [
        "position > file size",    // MySQL: the position is past the end of the file
        "position < 4",            // MySQL: the position is before the first event
        "impossible position",     // MariaDB: the position is outside the file
        "could not find next log", // MySQL / MariaDB: the next file is gone
        "missing the gtid",        // MariaDB: a requested GTID is in no binlog
        "not in the master's binlog", // MariaDB: a requested GTID is above what the server has
        "has more gtids than",     // MySQL: the replica asks for GTIDs the source lost
    ];
    server_messages(e).any(|m| {
        let m = m.to_ascii_lowercase();
        LOST.iter().any(|p| m.contains(p))
    })
}

/// Whether the stream lost its continuity: the requested binlog is purged or gone, or a 1236
/// dump error whose own message says the requested position cannot be served. A 1236 with any
/// other message (or none recognised) is the server failing to read its own binlog — not a lost
/// position — and is retried in place by the callers below.
fn binlog_unusable(e: &anyhow::Error) -> bool {
    source::is_missing_binlog(e)
        || (server_code(e) == Some(1236)
            && !source::is_duplicate_server_id(e)
            && position_unavailable(e))
}

/// The session settings a run puts on its replication connection before it asks for the dump
/// (#325, follows lazyview #567): empty unless the operator asked for a value with
/// [`Config::net_write_timeout`], which is the case where every connect is exactly what it
/// always was — no statement, no byte. One place builds them because every connect of the stream
/// loop (the first and every reconnect) must ask the server to hold its blocked dump write open
/// for the same while; the unit is the server's second, and milliseconds are rounded **up**: the
/// timeout that can cost anything is the one that ends a dump too early.
///
/// The `Err` is a broken edit to this function and nothing else: the name is a constant of this
/// crate and the value is whole seconds clamped to at least one, which are the only two things
/// [`binlog::SessionVar::new`] looks at. Both are pinned by `net_write_timeout_setting` in
/// `tests/config_net_write_timeout_tests.rs`, and a stream that refuses to start over such an
/// edit reports it the way it reports a refused connect — no panic site, which is what
/// `scripts/check-panic-sites.sh` exists to keep this crate free of.
pub(crate) fn binlog_session(cfg: &crate::config::Config) -> Result<Vec<binlog::SessionVar>> {
    let Some(d) = cfg.net_write_timeout else {
        return Ok(Vec::new());
    };
    let secs = d.as_millis().saturating_add(999) / 1_000;
    Ok(vec![binlog::SessionVar::new(
        "net_write_timeout",
        i64::try_from(secs.max(1)).unwrap_or(i64::MAX),
    )?])
}

/// The path segments a Handlebars key template names inside its `{{ }}` tags, and whether it can
/// read columns it never names: `{{new.code}}`, `{{code}}` and `{{helper arg=this.code}}` all yield
/// `code`, while literal text outside the tags, comments and raw-block content — none of which
/// resolve paths — cannot. A quoted argument spelled like a column name does count, which errs
/// towards refusing. Roots (`new`, `row`, …) and literals (`true`, …) are filtered: a column cannot
/// be named one of those and resolve. The second answer is what a template holding a bare row root
/// (`{{json this}}`, `{{#each row}}`) does — it takes the whole row as an object, so nothing said at
/// load time tells which of its values the template will render.
fn hb_scan(source: &str) -> (Vec<&str>, bool) {
    // `get` everywhere instead of indexing: the offsets are proven by the `find`s and the
    // `starts_with` guards around them, and the panic-site gate reads the indexing, not
    // the argument.
    fn from(t: &str, n: usize) -> &str {
        t.get(n..).unwrap_or("")
    }
    let mut out = Vec::new();
    let mut whole_row = false;
    let mut rest = source;
    while let Some(open) = rest.find("{{") {
        let tag = from(rest, open);
        // What is never rendered passes unscanned, the way `resolve_roots` leaves it untouched.
        let skip_to = if tag.starts_with("{{!--") {
            tag.get(5..).and_then(|t| t.find("--}}")).map(|n| 5 + n + 4)
        } else if tag.starts_with("{{!") {
            tag.get(3..).and_then(|t| t.find("}}")).map(|n| 3 + n + 2)
        } else if tag.starts_with("{{{{") {
            // `{{{{raw}}}} … {{{{/raw}}}}`
            tag.get(4..)
                .and_then(|t| t.find("{{{{/"))
                .map(|n| 4 + n)
                .and_then(|close| {
                    tag.get(close..)
                        .and_then(|t| t.find("}}}}"))
                        .map(|m| close + m + 4)
                })
                .or(Some(tag.len()))
        } else {
            None
        };
        let (body, next): (&str, &str) = if let Some(end) = skip_to {
            ("", from(tag, end))
        } else {
            match tag.get(2..).and_then(|t| t.find("}}")) {
                // The whole tag: paths, helper names and arguments alike — the scan does not
                // parse, it finds names.
                Some(close) => {
                    let close = 2 + close + 2;
                    (tag.get(2..close - 2).unwrap_or(""), from(tag, close))
                }
                None => ("", ""),
            }
        };
        for tok in
            body.split(|c: char| !(c.is_alphanumeric() || matches!(c, '_' | '$' | '@' | '.' | '/')))
        {
            // A path that IS one of the row roots hands the whole row to a helper or to the
            // output, so this template can read columns nobody named it.
            if matches!(tok, "this" | "old" | "new" | "row") {
                whole_row = true;
            }
            for seg in tok.split(['.', '/']) {
                if !seg.is_empty()
                    && !seg.starts_with('@')
                    && !matches!(seg, "this" | "true" | "false" | "null")
                    && !template::KEY_ROOTS.contains(&seg)
                {
                    out.push(seg);
                }
            }
        }
        rest = next;
    }
    (out, whole_row)
}

/// The columns a trigger builds its key from, as layout indices: the `Seg::Col` names of a
/// `Simple` key (exact), the names a Handlebars key makes inside its tags (see [`hb_scan`]),
/// and the columns bound to its `keys_sql` — the bound values reach the user's statement as
/// decoded text, so bytes with no charset reach the `WHERE` as replacement characters too and
/// can answer with another row's `_key`. A trigger's `changed_columns` are not key reads and
/// do not count: they only compare two images of the same row.
fn key_column_reads(t: &crate::rule::Trigger, layout: &Layout) -> Vec<usize> {
    let mut out = key_marked_columns(t, layout);
    if let Some(ks) = &t.keys_sql {
        for c in &ks.columns {
            out.extend(layout.index(c));
        }
    }
    out
}

/// The columns whose values become the trigger's KEYS, as layout indices: [`key_column_reads`]
/// without the columns its `keys_sql` binds. Those are parameters, not names: each one goes to
/// the user's statement through the placeholder of its own kind (`UNHEX(?)` for the bytes of a
/// `binary`-family column, see [`Layout::key_is_hex`]), and none of them names a document —
/// which is why they are not asked the questions the key columns are asked.
fn key_marked_columns(t: &crate::rule::Trigger, layout: &Layout) -> Vec<usize> {
    let mut out = Vec::new();
    match &t.key {
        Some(KeyTemplate::Simple(lines)) => {
            for seg in lines.iter().flatten() {
                if let template::Seg::Col(c) = seg {
                    out.extend(layout.index(c));
                }
            }
        }
        Some(KeyTemplate::Full(_)) => {
            // The source the compiled templates were registered from — what the user wrote.
            if let Some(src) = &t.def.key {
                for c in hb_scan(src).0 {
                    out.extend(layout.index(c));
                }
            }
        }
        None => {}
    }
    out
}

/// What another trigger of the same rule already said about its keys, when it contradicts
/// `kind` — which is why [`Engine::refuse_binary_keys`] refuses the trigger asking. This table's
/// own kept triggers answer first (`here` names it for the message), then any other table whose
/// route the engine has already built ([`Engine::key_kinds`]). A trigger that marks nothing
/// (`kind` of `None`) contradicts nobody: it binds nothing either way.
fn key_kind_conflict(
    on_table: &HashMap<String, bool>,
    key_kinds: &HashMap<String, (bool, String)>,
    name: &str,
    kind: Option<bool>,
    here: &str,
) -> Option<(bool, String)> {
    let a = kind?;
    on_table
        .get(name)
        .filter(|b| **b != a)
        .map(|b| (*b, here.to_string()))
        .or_else(|| key_kinds.get(name).filter(|(b, _)| *b != a).cloned())
}

/// How one trigger's keys name a document, from the layout its route was built with:
/// `Ok(Some(true))` when every key is the hex text of a `binary`-family column,
/// `Ok(Some(false))` when every key is text some charset decodes (a key of literals only is a
/// constant, and a constant is text), `Ok(None)` when the trigger has neither a key nor a
/// `keys_sql` and so marks nothing at all, and `Err(reason)` when the two kinds are mixed.
///
/// The two cannot be mixed, for two reasons that come to the same thing. The flush binds every
/// `:keys` of the rule's statement one way — `UNHEX(?)` decodes the bytes back for
/// `WHERE code IN (:keys)`, `?` sends them as text — and one statement holds all of the
/// batch's keys, so a batch of both is bound wrongly for half of them. And a key of bytes no
/// charset defines, rendered as text, is a string of replacement characters: it marks nothing,
/// and the DELETE of the row it stood for can remove another row's document (backlog B-1, the
/// reason [A] refused these columns before #394 answered them as hex).
///
/// The `keys_sql`'s own `_key` counts as a key source, because the keys it finds join the same
/// buffer; the columns it BINDS do not (see [`key_marked_columns`]).
fn key_hex_of(t: &crate::rule::Trigger, layout: &Layout) -> Result<Option<bool>, String> {
    // The columns of each side, to name in the refusal.
    let mut hex_cols: Vec<String> = Vec::new();
    let mut text_cols: Vec<String> = Vec::new();
    let mut seen = |who: &str, is_hex: bool| {
        if is_hex {
            hex_cols.push(who.to_string());
        } else {
            text_cols.push(who.to_string());
        }
    };
    for i in key_marked_columns(t, layout) {
        let name = layout.column_name(i).unwrap_or("?").to_string();
        seen(&name, layout.key_is_hex(i));
    }
    if let Some(k) = &t.keys_sql {
        // Named by the statement itself: its `_key` column is bytes of no charset, or it is text.
        seen("`keys_sql` `_key`", k.key_hex);
    }
    match (hex_cols.is_empty(), text_cols.is_empty()) {
        // Every key of the trigger is bytes.
        (false, true) => Ok(Some(true)),
        // Every key of it is text some charset decodes.
        (true, false) => Ok(Some(false)),
        // Nothing named a column: a trigger with no key and no `keys_sql` marks nothing at all
        // and so says nothing about its table (it must not drag a hex table's answer to `false`),
        // while a key built from literals alone names a document by a constant — which is text.
        (true, true) => Ok(t.key.is_some().then_some(false)),
        (false, false) => Err(format!(
            "its key mixes the bytes of a `binary`-family column ({}) with text some charset \
             decodes ({}): one flush cannot name both kinds of key, and the bytes would name \
             nothing at all",
            hex_cols.join(", "),
            text_cols.join(", ")
        )),
    }
}

/// Why the triggers of one rule cannot name their keys two ways (HEX-3, the load-time half of
/// [`Engine::refuse_binary_keys`]): one rule marks one buffer and one flush binds that
/// buffer's `:keys` one way, so the keys named the other way match no row, and the bytes half
/// rendered as text marks nothing at all while the DELETE of the row it stood for can remove
/// another row's live document. `kinds` holds what each trigger that answered said: its id,
/// its table fully qualified, and whether its keys are the hex text of bytes.
///
/// The message is deterministic — the hex side is named first and each side is ordered by
/// trigger id — so it reads the same whatever order the triggers were read or written in. A
/// trigger that marks nothing (`Ok(None)`) and one whose own key mixes kinds (`Err`, refused
/// per trigger where the route is built) never join: the caller leaves them out.
fn key_kind_clash(kinds: &[(u64, String, bool)]) -> Option<String> {
    let side = |want: bool| {
        let mut v: Vec<&(u64, String, bool)> = kinds.iter().filter(|k| k.2 == want).collect();
        if v.is_empty() {
            return None;
        }
        v.sort_by_key(|(id, _, _)| *id);
        Some(
            v.iter()
                .map(|(id, fq, _)| format!("trigger {id} ({fq})"))
                .collect::<Vec<_>>()
                .join(", "),
        )
    };
    let (hexes, texts) = (side(true)?, side(false)?);
    Some(format!(
        "the rule's triggers name both kinds of key: the hex text of bytes — {hexes}; text \
         some charset decodes — {texts}: one rule marks one buffer and one flush binds that \
         buffer's `:keys` one way, so the keys named the other way would match no row, and \
         the bytes rendered as text would mark nothing at all while the DELETE of the row it \
         stood for could remove another row's live document (key both triggers on one kind: \
         the bytes alone, named by their hex text, or text alone)"
    ))
}

async fn connect_wait(
    opts: &Opts,
    health: &Health,
    shutdown: &mut watch::Receiver<bool>,
) -> Result<Option<Conn>> {
    let mut wait = Duration::from_millis(500);
    loop {
        // A stop asked while the very first handshake is still open is honoured at once, not at the
        // end of the attempt's own bound: the connect is raced against the stop the same way the
        // wait between attempts already is, so a source that accepts the socket and answers nothing
        // cannot hold the process at the door for the whole timeout after a SIGTERM.
        if *shutdown.borrow() {
            return Ok(None);
        }
        let attempt = tokio::select! {
            biased;
            _ = shutdown.changed() => {
                // The loop only ever sends `true`, so a resolution that is not the stop should not
                // happen; re-checking keeps dialing rather than quitting on a spurious wake.
                if *shutdown.borrow() {
                    return Ok(None);
                }
                continue;
            }
            r = tokio::time::timeout(Duration::from_secs(30), Conn::new(opts.clone())) => r,
        };
        match attempt {
            Ok(Ok(c)) => return Ok(Some(c)),
            Ok(Err(e)) => {
                let e = anyhow::Error::new(e);
                if matches!(server_code(&e), Some(1044 | 1045 | 1049)) {
                    return Err(e.context("connecting to the database"));
                }
                warn!("cannot connect to the database: {e:#}; retrying in {wait:?}");
            }
            Err(_) => warn!("connecting to the database timed out; retrying in {wait:?}"),
        }
        health.beat();
        tokio::select! {
            _ = tokio::time::sleep(wait) => {}
            _ = shutdown.changed() => if *shutdown.borrow() { return Ok(None) },
        }
        wait = (wait * 2).min(Duration::from_secs(5));
    }
}

/// Amazon RDS (`@@basedir` under `rdsdbbin`) or Aurora (`@@aurora_version` exists).
fn is_managed(basedir: Option<&str>, aurora: bool) -> bool {
    aurora || basedir.is_some_and(|b| b.contains("rdsdbbin"))
}

/// What to say at startup on Amazon RDS / Aurora, from the binlog retention (`Ok(None)`: not
/// set, `Err`: unreadable) and, on MySQL, `gtid_mode`. `true` marks a warning.
fn managed_notes(
    retention: &std::result::Result<Option<u64>, String>,
    gtid_mode: Option<&str>,
) -> Vec<(bool, String)> {
    const FIX: &str = "Run once as the master user: CALL mysql.rds_set_configuration('binlog retention hours', 24);";
    let mut out = Vec::new();
    let consequence =
        "after an outage longer than that lazywf cannot resume and runs every rule's reset steps";
    match retention {
        Ok(Some(h)) if *h >= 12 => {}
        Ok(Some(h)) => out.push((true, format!("Amazon RDS / Aurora binlog retention is {h} hours; {consequence}. {FIX}"))),
        Ok(None) => out.push((true, format!("Amazon RDS / Aurora binlog retention is not set (binlogs are purged within minutes); {consequence}. {FIX}"))),
        Err(e) => out.push((true, format!("Amazon RDS / Aurora binlog retention could not be read ({e}); make sure it is at least 12 hours (CALL mysql.rds_show_configuration). {FIX}"))),
    }
    if gtid_mode.is_some_and(|g| !g.eq_ignore_ascii_case("ON")) {
        out.push((false, "tip: gtid_mode=ON and enforce_gtid_consistency=ON in the DB parameter group (Aurora: the DB cluster parameter group) give lazywf an exact visibility fence; without GTIDs it waits LAZYWF_VISIBILITY_DELAY_MS before reading".into()));
    }
    out
}

/// Amazon RDS / Aurora purge binlogs within minutes by default, and without GTIDs the
/// visibility fence falls back to a delay: both are said once at startup.
async fn managed_service_checks(conn: &mut Conn, flavor: Flavor) {
    let basedir: Option<String> = conn.query_first("SELECT @@basedir").await.unwrap_or(None);
    let aurora: Option<String> = conn
        .query_first("SELECT @@aurora_version")
        .await
        .unwrap_or(None);
    if !is_managed(basedir.as_deref(), aurora.is_some()) {
        return;
    }
    let retention = conn
        .query_first::<Option<String>, _>(
            "SELECT value FROM mysql.rds_configuration WHERE name = 'binlog retention hours'",
        )
        .await
        .map(|v| v.flatten().and_then(|h| h.trim().parse::<u64>().ok()))
        .map_err(|e| e.to_string());
    let gtid: Option<String> = if flavor.is_mysql_family() {
        conn.query_first("SELECT @@GLOBAL.gtid_mode")
            .await
            .unwrap_or(None)
    } else {
        None
    };
    for (warning, note) in managed_notes(&retention, gtid.as_deref()) {
        if warning {
            warn!("{note}");
        } else {
            info!("{note}");
        }
    }
}

async fn server_identity(conn: &mut Conn, flavor: Flavor) -> Result<String> {
    let q = match flavor {
        Flavor::MySql | Flavor::Percona => "SELECT CAST(@@server_uuid AS CHAR)",
        Flavor::MariaDb => "SELECT CAST(CONCAT(@@server_id, ':', @@gtid_domain_id) AS CHAR)",
        // lazywf reads a MySQL-protocol source, so this arm answers nothing: a PostgreSQL
        // server has no `@@server_uuid` to ask, and its identity is not a session variable at
        // all (lazyview gives such a source the replication slot's cluster identity). Asking
        // one the MySQL-shaped question would be the lie the arm exists to refuse. Nothing
        // reaches it: `info.flavor` is `Flavor::from_version` of a MySQL `VERSION()`, which
        // answers MySQL, MariaDB or Percona, and lazywf adds no PostgreSQL support — the
        // variant belongs to lazyview's own PostgreSQL source and stays refused here.
        Flavor::Postgres => {
            return Err(anyhow!(
                "lazywf reads MySQL and MariaDB sources only: a PostgreSQL source is not supported"
            ))
        }
    };
    let v: Option<String> = conn
        .query_first(q)
        .await
        .context("reading the server identity")?;
    Ok(v.unwrap_or_default())
}

/// Runs until shutdown is requested (`Ok`) or a fatal error.
pub async fn run(
    cfg: Config,
    health: Arc<Health>,
    metrics: Option<Arc<Metrics>>,
    mut shutdown: watch::Receiver<bool>,
) -> Result<()> {
    // The reader names lazyview in its messages unless told otherwise (main does it earlier).
    binlog::set_product("lazywf", "LAZYWF_");
    fence::set_table(model::FENCE);
    analyze::set_reserved(model::RESERVED_TABLES, &[model::RESERVED_PREFIX]);
    let opts = binlog::replica_opts(&cfg.dsn)?;
    let binlog_opts = binlog::replica_opts(&cfg.binlog_dsn)?;
    let Some(mut control) = connect_wait(&opts, &health, &mut shutdown).await? else {
        return Ok(());
    };
    // The startup statements ride the same per-statement bound as the loop's: a control
    // connection that hangs after connecting must leave a failed start (the supervisor
    // retries), not a process parked on a frozen socket with /livez green for a minute.
    // The fire gate is built before the startup statements so a timed-out one marks it stalled
    // (the flag carries into the Engine: the connection is replaced on the first heal).
    let gate = Arc::new(FireGate::default());
    let tables = ctl(
        &gate.control_stalled,
        "CREATE TABLE if-needed",
        CONTROL_STATEMENT_TIMEOUT,
        model::ensure(&mut control),
    )
    .await?;
    // The one change to the tool's tables an install older than 0.4.0 has to run by hand: a
    // `reset_requested` of the old `TINYINT` kind. `ensure` creates what is missing and alters
    // nothing that exists, so the statement is named in the log, once, and the engine starts
    // anyway: an un-migrated install keeps working, because a `0`→`1` flip is a change of the
    // column's value like any other and still asks for a reset (see
    // [`Engine::requested_rules`]).
    // Reported, never fatal: the check reads one row of information_schema, and an install
    // that cannot answer that question is not one a reset request should be withheld from.
    if let Err(e) = ctl(
        &gate.control_stalled,
        "checking reset_requested",
        CONTROL_STATEMENT_TIMEOUT,
        model::check_reset_column(&mut control),
    )
    .await
    {
        debug!("checking the type of reset_requested: {e:#}");
    }
    let lock_name = lock::name(&cfg.schema, &cfg.instance);
    if !lock::acquire(&mut control, &opts, &lock_name, &health, &mut shutdown).await? {
        return Ok(());
    }
    // Which session the server says owns the lock, recorded now while the connection is known
    // good: the heal path compares the holder of a refused take against it, and a session that
    // is already broken cannot answer the question. Losing it costs only the fast proof of a
    // peer — a refusal then waits out the denial budget instead of exiting at once.
    let control_conn_id = ctl(
        &gate.control_stalled,
        "SELECT CONNECTION_ID for the instance lock",
        CONTROL_STATEMENT_TIMEOUT,
        lock::connection_id(&mut control),
    )
    .await
    .ok();
    health.set_phase("starting");
    let info = ctl(
        &gate.control_stalled,
        "reading the server version and binlog settings",
        CONTROL_STATEMENT_TIMEOUT,
        binlog::server_info(&mut control),
    )
    .await?;
    let _ = ctl(
        &gate.control_stalled,
        "the managed-service probes",
        CONTROL_STATEMENT_TIMEOUT,
        async {
            managed_service_checks(&mut control, info.flavor).await;
            Ok(())
        },
    )
    .await;
    let identity = ctl(
        &gate.control_stalled,
        "reading the server identity",
        CONTROL_STATEMENT_TIMEOUT,
        server_identity(&mut control, info.flavor),
    )
    .await?;
    let lower: Option<i64> = ctl_my(
        &gate.control_stalled,
        "SELECT @@lower_case_table_names",
        CONTROL_STATEMENT_TIMEOUT,
        control.query_first("SELECT @@lower_case_table_names"),
    )
    .await
    .unwrap_or(None);
    let pool_opts = || {
        PoolOpts::default()
            .with_constraints(PoolConstraints::new(0, cfg.pool_size).expect("0 <= max"))
    };
    let pool = Pool::new(OptsBuilder::from_opts(opts.clone()).pool_opts(pool_opts()));
    // The SQL that the configuration defines runs on the query account when one is set;
    // otherwise on the main pool (the same pool, so nothing changes).
    let query_account = cfg.query_account;
    // The options the query account's sessions are built from — also what the statement liveness
    // probe connects with (`Env::with_query_probe_opts`), so the probe asks the role that runs the
    // statements and nobody else.
    let query_opts = if query_account {
        binlog::replica_opts(&cfg.query_dsn)?
    } else {
        opts.clone()
    };
    let query = if query_account {
        let query = Pool::new(OptsBuilder::from_opts(query_opts.clone()).pool_opts(pool_opts()));
        // The startup probe is awaited on the loop task too: bounded, so a held query role
        // fails the start (the supervisor retries) instead of parking the process.
        let probe = async {
            let mut probe = query
                .get_conn()
                .await
                .map_err(|e| anyhow!("LAZYWF_QUERY_* account cannot connect to the server: {e}"))?;
            probe
                .query_drop("SELECT 1")
                .await
                .context("LAZYWF_QUERY_* account: SELECT 1")?;
            Ok::<(), anyhow::Error>(())
        };
        match tokio::time::timeout(CONTROL_STATEMENT_TIMEOUT, probe).await {
            Ok(r) => r?,
            Err(_) => {
                return Err(anyhow!(
                    "LAZYWF_QUERY_* account: the probe did not answer within \
                     {CONTROL_STATEMENT_TIMEOUT:?}"
                ))
            }
        }
        query
    } else {
        pool.clone()
    };
    let env = Arc::new(
        Env::new(
            pool.clone(),
            query.clone(),
            info.flavor,
            cfg.visibility_delay,
            cfg.send_concurrency,
        )
        .with_query_probe_opts(query_opts),
    );
    // The source-silence gauge is one handle with three readers: the engine stamps it where a
    // source round trip answered, `/metrics` and `/status` read its age. Attaching it here, right
    // after the `Env` that owns it, is what makes both surfaces report the same number — and
    // before either listener can be reached, so neither ever serves a series with nothing behind
    // it (an unattached `/metrics` leaves the line out rather than claiming a `0`).
    health.attach_source(Arc::clone(&env.source));
    if let Some(m) = &metrics {
        m.attach_source(Arc::clone(&env.source));
    }
    let saved = ctl(
        &gate.control_stalled,
        "reading lazy_wire_fire_status",
        CONTROL_STATEMENT_TIMEOUT,
        status::load(
            &mut control,
            &cfg.instance,
            status::Columns::from(tables.cursor),
        ),
    )
    .await?;
    let query_user = if cfg.query_account {
        query_opts_user(&cfg.query_dsn)
    } else {
        "none (the main account runs the queries)".to_string()
    };
    info!(server = %info.version, schema = %cfg.schema, instance = %cfg.instance, query_account = %query_user, "lazywf {} starting", env!("CARGO_PKG_VERSION"));
    match &cfg.allowed_hosts {
        Some(list) if list.is_deny_all() => warn!(
            "LAZYWF_ALLOWED_HOSTS is not set: target egress is denied and every target will \
             fail at load. List the hosts targets may reach, or set `LAZYWF_ALLOWED_HOSTS=*` \
             to allow any host (the pre-0.3 behaviour, not recommended)"
        ),
        Some(list) if list.is_allow_all() => info!(
            "LAZYWF_ALLOWED_HOSTS=*: target endpoints may use any host (the operator's \
             explicit opt-out; a target row can then reach any address)"
        ),
        Some(list) => info!(
            patterns = list.len(),
            "LAZYWF_ALLOWED_HOSTS is set: target endpoints must match it"
        ),
        None => info!("no allow-list: target endpoints may use any host (tests only)"),
    }
    // Whether a row image can come up short is decided per event, from the event itself (see
    // [`ImageMap`]): the server is never asked its version for it, and nothing is refused at load
    // for generated columns.
    let (tx, rx) = mpsc::unbounded_channel();
    let mut e = Engine {
        lock: lock_name,
        opts,
        binlog_opts,
        control,
        gate,
        control_conn_id,
        next_control_try: Instant::now(),
        lock_denies: 0,
        heal_conn_warned: false,
        env,
        flavor: info.flavor,
        identity,
        lower_names: lower.unwrap_or(0) != 0,
        health,
        metrics,
        catalog: Catalog::default(),
        boundary: Position {
            file: String::new(),
            pos: 4,
        },
        settled: Position {
            file: String::new(),
            pos: 4,
        },
        in_txn: false,
        txn_foreign: false,
        last_gtid: None,
        txn_gtid: None,
        in_xa_txn: false,
        consumed: Consumed::new(info.flavor).with_column(tables.cursor),
        stream_gtid: None,
        last_event_ts: 0,
        caught_up: false,
        table_ids: HashMap::new(),
        txn_marks: HashMap::new(),
        key_scratch: KeyScratch::default(),
        xa_current: None,
        xa_pending: HashMap::new(),
        rewinds: Vec::new(),
        rewound: None,
        shadows: HashMap::new(),
        stmt_dml_last: HashMap::new(),
        stmt_dml_ignored: 0,
        binlog_incidents: 0,
        stmt_dml_capped: false,
        config_dirty: None,
        config_fp: 0,
        next_poll: Instant::now() + cfg.config_poll,
        targets: HashMap::new(),
        routes: HashMap::new(),
        route_cache: RouteCache::default(),
        rules: BTreeMap::new(),
        saved,
        incarnations: 0,
        runs: 0,
        target_backoff: HashMap::new(),
        mismatched: HashSet::new(),
        catalog_failures: CatalogFailures::default(),
        column_warnings: HashSet::new(),
        short_refusals: HashSet::new(),
        binary_refusals: HashSet::new(),
        key_kinds: HashMap::new(),
        lossy_refusals: HashSet::new(),
        tx,
        next_publish: Instant::now(),
        star_written: None,
        render_warnings: 0,
        invalid_keys: 0,
        filter_checked: HashSet::new(),
        binlog_filtered: BTreeSet::new(),
        stream_error: None,
        undecodable: UndecodableWatch::default(),
        // `head_ts` at the local now: `housekeeping` can reach `persist` through `idle` before
        // the first connect, and a rule measured against an unset head must not read an epoch
        // age (the connect arms the clock for real, see the stream loop).
        clock: SourceClock {
            head_ts: crate::time::unix_now(),
            ..SourceClock::default()
        },
        last_clock: Instant::now(),
        buffered_keys: 0,
        bp: Backpressure::new(cfg.pending_budget),
        cfg,
    };
    e.reload_config(true).await?;
    let start = e.choose_start().await?;
    // The consumed set's seed, unless the start above already came with one (a resume on the
    // saved set). Asked of the server, never assumed.
    e.seed_consumed(&start).await;
    // Telemetry is opt-in (`OTEL_CONFIG_FILE`, default off) and starts here, once the source's
    // identity is known: the resource carries it, and everything lazyview's telemetry module may
    // not read for itself arrives as a parameter of `init` (see `src/otel.rs`'s header). Off — no file
    // named, or a path that is not one — this builds no provider and no exporter at all. The
    // instance name is deliberately not offered: it names the tool's lock and cursor rows, and
    // telemetry must not use it (lazyview's ruling of 2026-11-22 for this same module).
    otel::init(&otel::Host {
        config_file: e.cfg.otel_config_file.as_deref(),
        service_name: "lazy-wire-fire",
        service_version: env!("CARGO_PKG_VERSION"),
        // lazywf's own namespace (lazyview #466): the instrumentation scope of every span lazyview
        // opens, the prefix of its name, and since #504 the prefix of every attribute key the
        // conventions do not own — so a run exports `lazy-wire-fire.binlog.read_batch` carrying
        // `lazy-wire-fire.source.position`, and `db.system.name` for the source's product, whose
        // name the conventions own. `Attr::key_for` decides all of it from this one string, so
        // nothing a run emits is named after the project the code was copied from.
        scope: "lazy-wire-fire",
        source: (!e.identity.is_empty()).then_some(e.identity.as_str()),
    });
    let r = e.stream(start, rx, &mut shutdown).await;
    // The last spans go out on the exit path, bounded by a timeout inside the module so a collector
    // that has gone cannot hold a shutdown open. A no-op with telemetry off.
    otel::shutdown();
    let _ = tokio::time::timeout(EXIT_TIMEOUT, pool.disconnect()).await;
    if query_account {
        let _ = tokio::time::timeout(EXIT_TIMEOUT, query.disconnect()).await;
    }
    r
}

/// The user name of a DSN, for logs (never the password).
fn query_opts_user(dsn: &str) -> String {
    binlog::replica_opts(dsn)
        .ok()
        .and_then(|o| o.user().map(str::to_string))
        .unwrap_or_default()
}

impl Engine {
    /// Whether the control plane is not trusted right now: a control statement timed out and the
    /// connection behind `control` has not been replaced yet (see [`FireGate`], [`ControlStalled`]).
    /// While it stands, `heal_control` insists on replacing the connection and a flush parks.
    fn control_stalled(&self) -> bool {
        self.gate.control_stalled.load(Ordering::Relaxed)
    }

    /// Whether this node's instance lock is not confirmed: the control session that held it has
    /// been replaced and the take has not answered yet (see [`FireGate`]). Nothing fires while it
    /// stands — the fence rides a pool connection and could answer for a node that no longer holds
    /// the lock. Cleared by the take that succeeds.
    fn lock_unconfirmed(&self) -> bool {
        self.gate.lock_unconfirmed.load(Ordering::Relaxed)
    }

    fn norm(&self, schema: &str, table: &str) -> (String, String) {
        if self.lower_names {
            (schema.to_lowercase(), table.to_lowercase())
        } else {
            (schema.to_string(), table.to_string())
        }
    }

    // ---- positions ----------------------------------------------------------------------

    fn rule_pos_from(&self, st: &RuleState, base: &Position) -> Position {
        let mut p = base.clone();
        if let Some(s) = &st.skip_until {
            if *s > p {
                p = s.clone();
            }
        }
        let mut lower = |q: &Position| {
            if *q < p {
                p = q.clone();
            }
        };
        // The core's floor: the oldest unflushed mark (pending, or the generation a flush
        // took until its last chunk completed).
        if let Some(o) = st.buffer.core.pinned() {
            lower(o);
        }
        if let Some(f) = &st.frozen_at {
            lower(f);
        }
        p
    }

    fn rule_pos(&self, st: &RuleState) -> Position {
        self.rule_pos_from(st, &self.settled)
    }

    /// The live position a watcher can wait for, including bookkeeping transactions read after
    /// the last foreign change. The same core and freeze floors as the saved position keep an
    /// unconfirmed rule change behind this watermark.
    fn rule_confirmed_through(&self, st: &RuleState) -> Position {
        self.rule_pos_from(st, &self.boundary)
    }

    /// Where a restart must resume: no rule, and no open XA transaction, is behind it.
    fn resume_pos(&self) -> Position {
        let mut p = self.settled.clone();
        for st in self.rules.values() {
            let q = self.rule_pos(st);
            if q < p {
                p = q;
            }
        }
        for xa in self.xa_pending.values() {
            if xa.prepared_at.elapsed() < XA_PIN_MAX && xa.start < p {
                p = xa.start.clone();
            }
        }
        p
    }

    fn stream_lag_ms(&self) -> u64 {
        stream_lag_source_ms(self.caught_up, self.last_event_ts, &self.clock)
    }

    fn rule_lag_ms(&self, st: &RuleState) -> u64 {
        let ts = [
            (st.buffer.since_ts != 0).then_some(st.buffer.since_ts),
            match &st.lane {
                Some(Lane::Flush { since_ts, .. }) if *since_ts != 0 => Some(*since_ts),
                _ => None,
            },
        ]
        .into_iter()
        .flatten()
        .min();
        let pending = ts.map_or(0, |t| {
            crate::time::unix_now().saturating_sub(u64::from(t)) * 1000
        });
        pending.max(self.stream_lag_ms())
    }

    // ---- start ----------------------------------------------------------------------------

    /// The instance's consumed set as [`/status`](crate::health) shows it: the set text whole
    /// when it is small enough to read in one line, and its size — bytes, source ids, intervals —
    /// when it is not (a long-lived writer can fragment `gtid_executed` into thousands of
    /// intervals, and the whole text belongs in the status table's cursor column, not here).
    fn consumed_status(set: &source::mysql::GtidSet, text: &str) -> Value {
        const SHOWN_MAX: usize = 2048;
        if text.is_empty() {
            // Nothing consumed yet (or nothing provable): null, so a dashboard's query reads the
            // same shape before the first transaction as after the thousandth.
            return Value::Null;
        }
        if text.len() <= SHOWN_MAX {
            return json!(text);
        }
        let intervals: usize = set.values().map(|v| v.len()).sum();
        json!({
            "bytes": text.len(),
            "sources": set.len(),
            "intervals": intervals,
        })
    }

    /// The one question a start on a **different server** asks: may this instance's consumed
    /// position be trusted here at all? Same-server starts never come here (file and position
    /// resume unchanged, as they always did).
    ///
    /// Four things must hold, and every one of them is this server's own answer, never a guess:
    /// the saved cursor carries a set; this server's executed state (MySQL/Percona
    /// `@@GLOBAL.gtid_executed`, MariaDB `@@GLOBAL.gtid_binlog_state`) is a superset of it, so
    /// nothing the instance read is missing; nothing the server has purged is something the
    /// instance never consumed (the clean stop before the server's own dump error); and on the
    /// MySQL family `gtid_mode` is `ON`, which is what makes the first answer mean anything. The
    /// flavor table is lazyview's: MySQL, Percona and MariaDB all resume by GTID when their state
    /// proves it; a `gtid_mode` that is not `ON`, a source with no GTIDs at all, and a MariaDB
    /// whose state carries a `domain-server` pair the set never named (which would anchor the
    /// dump on file and position after all — see [`source::dump_state_covers`]) all fall back.
    /// Then the rules: every one of them caught up to the instance position at the save, or the
    /// set is not the set of that position and the resume is refused.
    async fn resume_by_gtid(&mut self, star: &Saved) -> Adopt {
        if !self.consumed.enabled {
            // The one case the gates below cannot see: there is no column to have saved a set in,
            // so the answer is decided before the source is asked anything. The startup ERROR
            // already told the operator which statement to run.
            return Adopt::Rebuild(
                "the status table has no `binlog_cursor` column, so this instance keeps no \
                 consumed set to verify another server against (the one ERROR at startup names \
                 the ALTER statement and the ALTER grant it needs)"
                    .to_string(),
            );
        }
        let Some(text) = star.cursor.as_deref().filter(|t| !t.trim().is_empty()) else {
            return Adopt::Rebuild(
                "the saved position carries no GTID set, so no other server can be verified \
                 against it (GTIDs off at the source, or a position saved before lazywf tracked \
                 what it consumed)"
                    .to_string(),
            );
        };
        let Some(cursor) = self.flavor.parse_cursor(text) else {
            return Adopt::Rebuild(format!(
                "the saved position {text:?} is no cursor this source speaks"
            ));
        };
        let Some(set) = cursor.gtid().map(str::to_string) else {
            return Adopt::Rebuild(
                "the saved cursor carries no GTID set, so no other server can be verified \
                 against it"
                    .to_string(),
            );
        };
        let st = match ctl(
            &self.gate.control_stalled,
            "SELECT @@GLOBAL gtid state for the resume",
            CONTROL_STATEMENT_TIMEOUT,
            binlog::gtid_state(&mut self.control),
        )
        .await
        {
            Ok(st) => st,
            Err(e) => {
                return Adopt::Rebuild(format!(
                    "this server could not answer what it has executed ({e:#})"
                ));
            }
        };
        match adopt_decision(self.flavor, &set, &st) {
            Adopt::Rebuild(why) => return Adopt::Rebuild(why),
            Adopt::Resume(_) => {}
        }
        // The rules' side: the set the cursor carries is the set of the position it names only
        // if nothing was behind that position when it was saved — no rule below it, no rule with
        // a reset still running, no new rule. `resume_pos` floored the position at all of those,
        // so a save that was not caught up wrote no set; this says the same thing from the rows.
        let behind: Vec<String> = match star.pos.as_ref() {
            None => self.rules.keys().cloned().collect(),
            Some(sp) => {
                self.rules
                    .iter()
                    .filter(|(n, _)| {
                        let Some(saved) = self.saved.get(*n) else {
                            return true;
                        };
                        let at_instance = saved.pos.as_ref().is_some_and(|p| {
                            p >= sp && unfinished_reset(&saved.reset_state).is_none()
                        });
                        !at_instance
                    })
                    .map(|(n, _)| n.clone())
                    .collect()
            }
        };
        if !behind.is_empty() {
            return Adopt::Rebuild(format!(
                "the rules {} are behind the instance position, so the set is not the set of that \
                 position",
                behind.join(", ")
            ));
        }
        Adopt::Resume(set)
    }

    /// The consumed set's starting point for a run that did NOT begin on a saved set: the
    /// server's own state (MySQL/Percona `@@GLOBAL.gtid_executed`, MariaDB
    /// `@@GLOBAL.gtid_binlog_state`), read **before** the position read with it — so every
    /// transaction the set claims was committed by then, and the stream has to prove it read each
    /// one before the set may be saved (see [`Consumed::seed_hiw`]).
    ///
    /// Two statements per boot, both on the control connection, and neither may fail the boot: a
    /// source that will not answer has no consumed set, and the run is then exactly what it was
    /// before this existed — file, position and identity answer alone.
    async fn seed_consumed(&mut self, start: &Position) {
        if !self.consumed.enabled {
            // No column to put a set in: the two statements would ask the source for something
            // this run cannot keep, and an instance that cannot keep one has no GTID resume to
            // reach (see [`Consumed::enabled`] and the ERROR `model::ensure` logs for it).
            return;
        }
        if self.consumed.seeded {
            // A resume on the saved set brought its own, already proven by the run that wrote it.
            return;
        }
        let st = match ctl(
            &self.gate.control_stalled,
            "SELECT @@GLOBAL gtid state for the consumed set",
            CONTROL_STATEMENT_TIMEOUT,
            binlog::gtid_state(&mut self.control),
        )
        .await
        {
            Ok(st) => st,
            Err(e) => {
                debug!(
                    "asking this server what it has executed: {e:#}; this run carries no \
                     consumed set"
                );
                return;
            }
        };
        let hiw = match ctl(
            &self.gate.control_stalled,
            "SELECT the binlog position for the consumed set",
            CONTROL_STATEMENT_TIMEOUT,
            binlog::current_position(&mut self.control),
        )
        .await
        {
            Ok(p) => p,
            Err(e) => {
                debug!(
                    "asking this server where its binlog stands: {e:#}; this run carries no \
                     consumed set"
                );
                return;
            }
        };
        let state = if self.flavor.is_mysql_family() {
            st.executed
        } else {
            st.binlog_state
        };
        self.consumed.seed(None, state, hiw, start);
    }

    /// The position to stream from, and which rules lost continuity.
    async fn choose_start(&mut self) -> Result<Position> {
        let (current, files) = self.binlog_files().await?;
        let available = |p: &Position| files.contains(&p.file) && *p <= current;
        let star = self.saved.get(INSTANCE_ROW).cloned();
        let lost_all = match &star {
            None => Some("first start".to_string()),
            Some(s) if s.pos.is_none() => Some("no saved position".to_string()),
            Some(s)
                if s.server_identity
                    .as_deref()
                    .is_some_and(|i| !i.is_empty() && i != self.identity) =>
            {
                Some(format!(
                    "the server changed (position saved on {}, this is {})",
                    s.server_identity.as_deref().unwrap_or(""),
                    self.identity
                ))
            }
            _ => None,
        };
        // The one place a resume by GTID can begin: the identity changed, so file and position
        // mean nothing here. Everything else — the same server, a first start, a position that
        // is gone — takes exactly the path it took before the consumed set existed.
        let mut gtid_set: Option<String> = None;
        if let (Some(reason), Some(star)) = (&lost_all, star.as_ref()) {
            if reason.starts_with("the server changed") {
                match self.resume_by_gtid(star).await {
                    Adopt::Resume(set) => {
                        info!(
                            saved = %star.server_identity.as_deref().unwrap_or(""),
                            this = %self.identity,
                            "resuming by GTID: this server holds every transaction the instance \
                             consumed, and no rule is behind the saved position"
                        );
                        gtid_set = Some(set);
                    }
                    // `schema` names whose instance said it: several instances live in one
                    // process (the tests run them side by side), and a line that cannot be
                    // attributed to its schema cannot be counted by the test it belongs to.
                    Adopt::Rebuild(why) => warn!(
                        schema = %self.cfg.schema,
                        "cannot resume by GTID after the server changed ({why}); every rule loses \
                         continuity and runs its reset steps, as before"
                    ),
                }
            }
        }
        if let Some(set) = gtid_set.clone() {
            self.stream_gtid = Some(set.clone());
            // The set came from a cursor an earlier run proved, so it needs no seed mark of its
            // own: the gate that held a fresh seed back exists to learn what the server had
            // already committed, and this run's start is defined by the set itself.
            self.consumed
                .seed(Some(set.clone()), None, current.clone(), &current);
            // The stream's positions arrive with the events: nothing this server wrote is named
            // by the saved files, so no position is saved until the first transaction is read
            // (see `persist`'s guard). The rules keep their continuity, so nothing is `lost`.
            let empty = Position {
                file: String::new(),
                pos: 4,
            };
            self.boundary = empty.clone();
            self.settled = empty.clone();
            // A rule whose triggers broke stays frozen — but re-anchored here, the way every other
            // boot re-anchors it: the position it froze at belongs to a server whose file names
            // this one does not share, and `rule_pos` would floor the rule at a coordinate that
            // means nothing here.
            for st in self.rules.values_mut() {
                if st.frozen_at.is_some() {
                    st.frozen_at = Some(empty.clone());
                }
            }
            // `skip_until` is deliberately left unset. It is a POSITION, and the positions this
            // dump reports belong to this server, not to the one that wrote the saved rows: a rule
            // told to skip "up to binlog.000007:4000" here would be skipping by a coordinate the
            // new server never wrote, which can skip work it never did. Without it a rule ahead of
            // the set re-marks what it has already applied — a duplicate delivery, which is what a
            // restart between the send and the save has always cost. Skipping work would not be.
            //
            // The unfinished resets the ordinary path picks up are not missed: a rule with one
            // never got past `resume_by_gtid`'s gate, so there are none to carry over here.
            info!(position = %set, "starting from the consumed GTID set");
            return Ok(empty);
        }
        let mut candidates = Vec::new();
        let mut rule_pos: HashMap<String, Position> = HashMap::new();
        let mut lost: Vec<(String, String)> = Vec::new();
        let names: Vec<String> = self.rules.keys().cloned().collect();
        match &lost_all {
            Some(reason) => lost.extend(names.iter().map(|n| (n.clone(), reason.clone()))),
            None => {
                if let Some(p) = star.as_ref().and_then(|s| s.pos.clone()).filter(available) {
                    candidates.push(p);
                }
                for n in &names {
                    match self.saved.get(n).and_then(|s| s.pos.clone()) {
                        Some(p) if available(&p) => {
                            candidates.push(p.clone());
                            rule_pos.insert(n.clone(), p);
                        }
                        Some(p) => lost.push((
                            n.clone(),
                            format!("binlog position {p} is no longer available"),
                        )),
                        None => lost.push((n.clone(), "new rule".to_string())),
                    }
                }
            }
        }
        let start = candidates
            .into_iter()
            .min()
            .unwrap_or_else(|| current.clone());
        self.boundary = start.clone();
        self.settled = start.clone();
        for st in self.rules.values_mut() {
            if st.frozen_at.is_some() {
                st.frozen_at = Some(start.clone());
            }
        }
        for (n, p) in rule_pos {
            if p > start {
                if let Some(st) = self.rules.get_mut(&n) {
                    st.skip_until = Some(p);
                }
            }
        }
        let lost_now: HashSet<String> = lost.iter().map(|(n, _)| n.clone()).collect();
        for (n, reason) in lost {
            self.lose_continuity(&n, reason);
        }
        // Resets a previous run did not finish.
        for n in names {
            let Some(saved) = self.saved.get(&n) else {
                continue;
            };
            let Some(reason) = unfinished_reset(&saved.reset_state) else {
                continue;
            };
            if self.rules.get(&n).is_some_and(|s| s.reset.is_none()) {
                // A rule that lost continuity above already got its fresh step-0 run from
                // `lose_continuity`: its saved position is out of the game, so no boot may
                // skip its finished steps over. A rule that kept it may — the steps before
                // the interrupted one are target-confirmed, and everything the target has
                // not seen sits above the position this boot replays from at or below
                // (`rule_pos` is floored at the core's oldest unflushed mark), so the stream
                // here re-marks it. This is the boot's carry-over arm for any unfinished run,
                // one serving the operator's request included: the `running:` line is what
                // says a reset is in flight, asked for or not, so each resumes at the step
                // its line vouches for — no boot re-walks a target over steps the last
                // process already had confirmed (#200, #203, #209). The request's own row
                // event riding up behind the resume joins this run at its step
                // (`serve_request`, [`Engine::adopt_carried_run`]) instead of buying a
                // second walk, and one the saved position has already passed is not replayed
                // at all: the run carries on either way.
                let resume = self.rules.get(&n).and_then(|s| {
                    carried_reset_resume(
                        !lost_now.contains(&n),
                        &saved.reset_state,
                        &s.rule.def.reset_steps,
                        &s.rule.fingerprint,
                    )
                });
                self.start_reset(&n, format!("{reason} (resumed after restart)"));
                if let Some(step) = resume {
                    if let Some(run) = self.rules.get_mut(&n).and_then(|s| s.reset.as_mut()) {
                        run.step = step;
                        info!(
                            rule = %n,
                            "reset steps resume at step {}: the saved run was this def's and the rule kept its position",
                            step + 1
                        );
                    }
                }
            }
        }
        info!(position = %start, "starting from {}", if lost_all.is_some() { "the current binlog position" } else { "the saved positions" });
        Ok(start)
    }

    // ---- continuity and resets -----------------------------------------------------------

    fn lose_continuity(&mut self, name: &str, reason: String) {
        let Some(st) = self.rules.get_mut(name) else {
            return;
        };
        if st.rule.def.reset_steps.is_empty() {
            warn!(rule = %name, schema = %self.cfg.schema, "continuity lost ({reason}); the rule has no reset_steps, changes in between are not covered; add reset_steps and request a reset");
            st.reset_state = format!("missing: {reason}");
            st.dirty = true;
        } else {
            self.start_reset(name, reason);
        }
    }

    fn start_reset(&mut self, name: &str, reason: String) {
        // A reset re-reads the table the rule watches: every route built beforehand — its
        // layout identity, its trigger list, its flags — is dropped with the rest of what it
        // assumed. Before the early returns: a reset of a rule that is gone is a signal too.
        self.route_cache.clear();
        self.runs += 1;
        let id = self.runs;
        let Some(st) = self.rules.get_mut(name) else {
            return;
        };
        if st.rule.def.reset_steps.is_empty() {
            return;
        }
        info!(rule = %name, "reset steps start: {reason}");
        st.reset = Some(ResetRun {
            id,
            reason: reason.clone(),
            fingerprint: st.rule.fingerprint.clone(),
            step: 0,
            phase: Phase::Start,
            touched: None,
            backoff: Backoff::default(),
        });
        st.reset_state = format!("pending: {reason}");
        // The run re-reads the table from a snapshot: what the rule applied before is no
        // longer its honest head, so the stamp starts over (the clock's own gap measures it
        // meanwhile, see [`SourceClock::applied`]).
        st.applied_ts = 0;
        st.dirty = true;
    }

    /// Serves the request the stream just named: a committed transaction wrote this rule's own
    /// row and changed its `reset_requested` (see [`Engine::requested_rules`], and `apply`,
    /// which holds it until the transaction's gate lets it through). The write IS the request,
    /// so this is the only place one is served: the engine never reads the column's value to
    /// decide, and never writes it — the value is the operator's, and what it says tells the
    /// operator when they asked, not what lazywf still owes.
    ///
    /// Three shapes, one walk each:
    ///
    /// * nothing running: the steps start over from step 1, as a fresh request asks;
    /// * a run started for some other reason is in flight: its steps are the ones the rule was
    ///   already running, so they are not the reset that was asked for — the request waits
    ///   (in memory only) and one more walk runs as soon as that run is gone
    ///   ([`Engine::schedule`]);
    /// * the run in flight is the carry-over of the run that died serving THIS request: the
    ///   event is the replay of the write that started it, so it joins that run at its recorded
    ///   step rather than buying a second walk (see [`Engine::adopt_carried_run`]).
    fn serve_request(&mut self, name: &str) {
        let Some(st) = self.rules.get(name) else {
            return; // gone from the config: a request for no rule is no request
        };
        if st.rule.error.is_some() {
            warn!(rule = %name, "reset requested; the rule cannot build its actions: {}", st.rule.error.clone().unwrap_or_default());
            return;
        }
        if st.rule.def.reset_steps.is_empty() {
            warn!(rule = %name, "reset requested; the rule has no reset_steps, so the request asks for nothing; add reset_steps before requesting a reset");
            return;
        }
        let carried = st
            .reset
            .as_ref()
            .is_some_and(|r| carried_requested_run(&r.reason));
        let running = st.reset.is_some();
        if carried {
            self.adopt_carried_run(name);
            return;
        }
        if running {
            if let Some(st) = self.rules.get_mut(name) {
                st.reset_again = true;
            }
            info!(rule = %name, "reset requested while a reset is running: the steps run once more when it finishes");
            return;
        }
        self.start_reset(name, REQUESTED_RESET.to_string());
    }

    /// Joins the boot's (or a re-add's) carry-over run to the request the stream has now
    /// replayed: `choose_start`/`add_rule` took the unfinished walk back up from the status
    /// row — at the step its line vouches for ([`carried_reset_resume`]) — before the stream
    /// reached the write that started it, and this event IS that write. The join is what
    /// keeps one request one walk: the run is not rewound and no second one is queued, the
    /// steps before the interrupted one were target-confirmed by the process that died. The
    /// step it records is read through the same proof every resume demands
    /// ([`saved_reset_run`]: the def's digest token and the step name still match the rule
    /// as loaded); the reason the run carries has already been proved the request's own by
    /// [`carried_requested_run`].
    ///
    /// Skipping the finished steps is safe the way every resume is: a step advances only after
    /// every chunk of it came back answered, so their keys each had a send the target confirmed.
    fn adopt_carried_run(&mut self, name: &str) {
        let Engine { rules, saved, .. } = self;
        let Some(st) = rules.get_mut(name) else {
            return;
        };
        let Some(held) = st.reset.as_ref() else {
            return;
        };
        if !carried_requested_run(&held.reason) {
            return; // the run was taken up for some other reason: no join
        }
        let Some(step) = saved.get(name).and_then(|s| {
            saved_reset_run(
                &s.reset_state,
                &st.rule.def.reset_steps,
                &st.rule.fingerprint,
            )
            .map(|(step, _)| step)
        }) else {
            return; // nothing to trust: the carry-over walks from its own beginning
        };
        // Nothing runs between the check above and here: the carry-over run this join was
        // decided for is still the one standing, and it gets the recorded step.
        if let Some(run) = st.reset.as_mut() {
            run.step = step;
            info!(
                rule = %name,
                "reset steps resume at step {}: this request's run is the one the crash interrupted",
                step + 1
            );
        }
    }

    /// Positions in purged binlogs mean nothing any more: everything restarts at `p`.
    fn rebase(&mut self, p: &Position) {
        self.boundary = p.clone();
        self.settled = p.clone();
        self.xa_pending.clear();
        let Engine {
            rules,
            buffered_keys,
            ..
        } = self;
        for st in rules.values_mut() {
            // The core cannot raise an origin: everything pending (and any generation in
            // flight) comes back re-marked at `p`. A flush job still out gets its refused
            // ids re-marked at `p` too once it reports (`on_done` sees no generation).
            if st.buffer.core.pinned().is_some() {
                let (sets, items) = st.buffer.core.drain();
                for (i, set) in sets.into_iter().enumerate() {
                    let s = key::SpaceId(i as u16);
                    for v in set.ints.to_sorted_vec() {
                        st.buffer.core.mark_int(s, v, p);
                    }
                    for t in set.keys {
                        st.buffer.core.mark_tuple(s, t, p);
                    }
                }
                for i in items {
                    st.buffer.core.item(i, p);
                }
                // #282: the drain took the generation in flight back into pending too, so
                // this rule's share moved; pending-only buffers re-mark identically and the
                // sync is a no-op for them.
                sync_buffered(st, buffered_keys);
            }
            st.skip_until = None;
            if st.frozen_at.is_some() {
                st.frozen_at = Some(p.clone());
            }
        }
    }

    /// A 1236 whose message says nothing about the requested position (see `binlog_unusable`):
    /// the server failed to read its own binlog. Nothing is re-sent: the position stays, the
    /// caller retries the dump with the capped backoff, and the server's message is shown on
    /// `/status` (`stream_error`) until the stream delivers events again.
    fn on_kept_binlog_error(&mut self, e: &anyhow::Error, at: &Position, retry_in: Duration) {
        self.stream_error = Some(format!("{e:#} at {at}"));
        warn!("binlog dump at {at} failed ({e:#}); the position is kept, retrying in {retry_in:?}");
    }

    /// An event this build cannot decode, seen where the reader maps the stream (review A-02, the
    /// `undecodable` arm): the bytes arrived and the decoder refused them, so every connect that
    /// starts at this position fails on them again until a build that reads them ships. The loop
    /// treats it as it treats a 1236 the server cannot serve — the position is kept, the event is
    /// never skipped, and the round does not count as recovered, so the backoff keeps growing
    /// instead of the 200 ms a stream that is moving earns — and `/status` carries the decoder's
    /// words (`stream_error`) until the stream delivers again. The position gets one WARN line, not
    /// one per round: see [`UndecodableWatch::note`].
    fn on_undecodable_stream_error(
        &mut self,
        e: &anyhow::Error,
        at: &Position,
        retry_in: Duration,
    ) {
        self.stream_error = Some(format!("{e:#} at {at}"));
        if self.undecodable.note(at) {
            warn_undecodable_stream_error(e, at, retry_in);
        }
        if let Some(m) = &self.metrics {
            m.undecodable_event();
        }
    }

    /// The rows of a watched table, refused by the decoder: the one ERROR line the owner's ruling
    /// of 2026-11-16 (carried by `source::Undecodable`) requires, `/status` told, the counter moved
    /// — and the caller exits at once, because the ruling keeps a decode failure fatal. The ten
    /// generic re-reads this error used to burn were re-reads of the same boundary, each failing on
    /// the same bytes: they reached the same exit two seconds later, with ten log lines.
    fn on_undecodable_rows(&mut self, e: &anyhow::Error) {
        self.stream_error = Some(format!("{e:#}"));
        self.undecodable.count();
        if let Some(m) = &self.metrics {
            m.undecodable_event();
        }
        error_undecodable_rows(e);
    }

    /// The stream delivered events again after a kept position (a 1236 the server cannot serve, or
    /// bytes this build cannot decode): the dump error is no longer current — `/status` stops
    /// showing it, which is the contract of [`Engine::on_kept_binlog_error`] — and the position the
    /// reader was stuck at is forgotten, so standing still there again is news.
    fn on_stream_recovered(&mut self) {
        self.stream_error = None;
        self.undecodable.recovered();
    }

    async fn on_missing_binlog(&mut self, e: &anyhow::Error) -> Result<()> {
        self.stream_error = None;
        if let Some(rw) = self.rewound.take() {
            // Purged before the replay began: only the rules enabled again lose continuity, the
            // others go on from where the stream was.
            let at = std::mem::replace(&mut self.boundary, rw.boundary);
            self.settled = rw.settled;
            warn!("binlog position {at} is no longer available ({e:#}); the rules enabled again run their reset steps instead of replaying");
            for n in rw.rules {
                self.lose_continuity(
                    &n,
                    format!("enabled again, and binlog position {at} is no longer available"),
                );
            }
            return Ok(());
        }
        let current = ctl(
            &self.gate.control_stalled,
            "SHOW MASTER STATUS",
            CONTROL_STATEMENT_TIMEOUT,
            binlog::current_position(&mut self.control),
        )
        .await?;
        let old = self.boundary.clone();
        warn!("binlog position {old} is no longer available ({e:#}); continuing from {current} and running the reset steps");
        self.rebase(&current);
        let names: Vec<String> = self.rules.keys().cloned().collect();
        for n in names {
            self.lose_continuity(&n, format!("binlog position {old} is no longer available"));
        }
        Ok(())
    }

    /// Moves the stream back to the lowest position of the rules enabled again behind it, before
    /// the next connect. Every other rule skips what it already read; a rule whose position is
    /// no longer in the binlog runs its reset steps instead.
    async fn begin_rewind(&mut self) -> Result<()> {
        let (current, files) = self.binlog_files().await?;
        let mut replay: Vec<(String, Position)> = Vec::new();
        for (n, p) in std::mem::take(&mut self.rewinds) {
            if !self.rules.contains_key(&n) || p >= self.boundary {
                continue; // disabled again meanwhile, or nothing was missed
            }
            if files.contains(&p.file) && p <= current {
                replay.push((n, p));
            } else {
                self.lose_continuity(
                    &n,
                    format!("enabled again, and binlog position {p} is no longer available"),
                );
            }
        }
        let Some(to) = replay.iter().map(|(_, p)| p.clone()).min() else {
            return Ok(());
        };
        let from = self.boundary.clone();
        for (n, st) in self.rules.iter_mut() {
            let read = replay
                .iter()
                .find(|(r, _)| r == n)
                .map_or(&from, |(_, p)| p);
            if *read > to && st.skip_until.as_ref().is_none_or(|s| s < read) {
                st.skip_until = Some(read.clone());
            }
        }
        let rules: Vec<String> = replay.into_iter().map(|(n, _)| n).collect();
        info!(position = %to, ?rules, "rules enabled again: replaying the binlog from their positions");
        self.rewound = Some(Rewound {
            boundary: from,
            settled: std::mem::replace(&mut self.settled, to.clone()),
            rules,
        });
        self.boundary = to;
        Ok(())
    }

    /// The current binlog position and the binlog files the server still has.
    async fn binlog_files(&mut self) -> Result<(Position, HashSet<String>)> {
        let current = ctl(
            &self.gate.control_stalled,
            "SHOW MASTER STATUS",
            CONTROL_STATEMENT_TIMEOUT,
            binlog::current_position(&mut self.control),
        )
        .await?;
        let logs: Vec<mysql_async::Row> = ctl_my(
            &self.gate.control_stalled,
            "SHOW BINARY LOGS",
            CONTROL_STATEMENT_TIMEOUT,
            self.control.query("SHOW BINARY LOGS"),
        )
        .await
        .context("SHOW BINARY LOGS")?;
        let files = logs
            .iter()
            .filter_map(|r| r.get_opt::<String, _>(0).and_then(|v| v.ok()))
            .collect();
        Ok((current, files))
    }

    // ---- configuration ---------------------------------------------------------------------

    async fn reload_config(&mut self, initial: bool) -> Result<bool> {
        let raw = ctl(
            &self.gate.control_stalled,
            "reading the rule, trigger and target tables",
            CONTROL_STATEMENT_TIMEOUT,
            model::load(&mut self.control),
        )
        .await?;
        let fp = {
            let mut h = std::collections::hash_map::DefaultHasher::new();
            format!("{raw:?}").hash(&mut h);
            h.finish()
        };
        if !initial && fp == self.config_fp {
            return Ok(false);
        }
        self.config_fp = fp;
        let mut targets: HashMap<String, std::result::Result<Arc<Target>, String>> = HashMap::new();
        for t in &raw.targets {
            let r = TargetDef::from_row(t)
                .map_err(|e| format!("{e:#}"))
                .and_then(|def| match self.targets.get(&def.name) {
                    Some(old) if old.def == def => Ok(old.clone()),
                    _ => Target::new(def, self.env.query.clone(), self.cfg.allowed_hosts.as_ref())
                        .map_err(|e| format!("{e:#}")),
                });
            if let Err(e) = &r {
                warn!(target = %t.name, "invalid target: {e}");
            }
            targets.insert(t.name.clone(), r);
        }
        self.targets = targets
            .iter()
            .filter_map(|(k, v)| v.as_ref().ok().map(|t| (k.clone(), t.clone())))
            .collect();
        let triggers = model::triggers_by_rule(&raw);
        let mut compiled: BTreeMap<String, Arc<Rule>> = BTreeMap::new();
        let mut disabled = HashSet::new();
        let mut sources = BTreeSet::new();
        for r in &raw.rules {
            if !r.enabled {
                disabled.insert(r.name.clone());
                continue;
            }
            let (def, parse_err) = match RuleDef::from_row(r) {
                Ok(d) => (d, None),
                Err(e) => (RuleDef::placeholder(r), Some(format!("{e:#}"))),
            };
            let mut defs = Vec::new();
            let mut terr = Vec::new();
            for t in triggers.get(&r.name).into_iter().flatten() {
                match TriggerDef::from_row(t, &self.cfg.schema, self.lower_names) {
                    Ok(d) => defs.push(d),
                    Err(e) => terr.push(format!("trigger {}: {e:#}", t.id)),
                }
            }
            sources.extend(defs.iter().map(|d| d.schema.clone()));
            // The configuration's SQL is prepared (and checked) on the query account.
            let mut rule = if self.cfg.query_account {
                // The query-account connection is opened (and its statements prepared) on
                // the loop task, so it carries the same bound: a held query role must cost
                // one retried reload, not the stream.
                let mut qc = match tokio::time::timeout(
                    CONTROL_STATEMENT_TIMEOUT,
                    self.env.query.get_conn(),
                )
                .await
                {
                    Ok(Ok(c)) => c,
                    Ok(Err(e)) => return Err(e.into()),
                    Err(_) => {
                        return Err(anyhow!(
                            "the query account did not answer within {CONTROL_STATEMENT_TIMEOUT:?} \
                             while preparing the rules"
                        ))
                    }
                };
                rule::compile(&mut qc, def, defs, &targets).await
            } else {
                ctl(
                    &self.gate.control_stalled,
                    "preparing the rule's queries",
                    CONTROL_STATEMENT_TIMEOUT,
                    async { Ok(rule::compile(&mut self.control, def, defs, &targets).await) },
                )
                .await?
            };
            if let Some(e) = parse_err {
                rule.error = Some(match rule.error.take() {
                    Some(o) => format!("{e}; {o}"),
                    None => e,
                });
            }
            if !terr.is_empty() {
                let mut all = terr;
                all.extend(rule.trigger_error.take());
                rule.trigger_error = Some(all.join("; "));
            }
            // HEX-3: triggers of one rule cannot name their keys two ways, and that is a fact
            // of the configuration — the operator reads it on `/status` at load, without
            // waiting for a row of one table or the other to arrive (see
            // [`Engine::key_kind_refusal`]).
            if let Some(why) = self.key_kind_refusal(&rule).await {
                rule.trigger_error = Some(match rule.trigger_error.take() {
                    Some(old) => format!("{old}; {why}"),
                    None => why,
                });
            }
            compiled.insert(r.name.clone(), Arc::new(rule));
        }
        let existing: Vec<String> = self.rules.keys().cloned().collect();
        for name in existing {
            if !compiled.contains_key(&name) {
                let st = self.rules.remove(&name).expect("present");
                // #282: the removed rule's buffered keys leave the engine total with it.
                self.buffered_keys = self.buffered_keys.saturating_sub(st.pending_cached);
                let pos = self.rule_pos(&st);
                if disabled.contains(&name) {
                    info!(rule = %name, "rule disabled");
                    // What comes back must find the reset that was going: the state running
                    // it is gone with the removal, and only a live rule writes the status
                    // table a restart resumes from — so the live state is copied here.
                    let rs = st.reset_state.clone();
                    let sv = self.saved.entry(name.clone()).or_default();
                    sv.pos = Some(pos);
                    sv.reset_state = rs;
                } else {
                    info!(rule = %name, "rule removed");
                    self.saved.remove(&name);
                    // A removed rule must leave no series behind: its handles are gone from
                    // `self.rules` above, so drop its rule entry and its (rule, *) pair entries too.
                    // A disabled rule keeps them: it can come back and reuses the same handles.
                    if let Some(reg) = &self.metrics {
                        reg.remove_rule(&name);
                    }
                    if let Err(e) = ctl(
                        &self.gate.control_stalled,
                        "DELETE FROM lazy_wire_fire_status",
                        CONTROL_STATEMENT_TIMEOUT,
                        status::delete(&mut self.control, &self.cfg.instance, &name),
                    )
                    .await
                    {
                        warn!(rule = %name, "removing its status row: {e:#}; check the control connection and remove the stale row");
                    }
                }
            }
        }
        for (name, rule) in compiled {
            for (what, e) in [
                ("cannot fire", &rule.error),
                ("cannot mark keys", &rule.trigger_error),
            ] {
                if let Some(e) = e {
                    // The arm says ONE slot, so the stored rule is asked about that slot alone.
                    // Asking it about the other slot as well swallowed the first `cannot mark
                    // keys` of a rule whose own row was fine: `old` was the stored `None` and the
                    // new `error` was `None` too, so neither comparison held and a rule frozen by
                    // its triggers was never said out loud (#277). The WARN
                    // `a_broken_rule_freezes_where_it_stands_and_heals_by_its_reset` waits for is
                    // that line, and it reached the log only when a commit landed between the two
                    // reads of `model::load` — the one state that shows the trigger error without
                    // the rule error.
                    let changed = self.rules.get(&name).is_none_or(|s| {
                        if what == "cannot fire" {
                            s.rule.error != rule.error
                        } else {
                            s.rule.trigger_error != rule.trigger_error
                        }
                    });
                    if changed {
                        warn!(rule = %name, "rule {what}: {e}");
                    }
                }
            }
            // A purge-like `once` step loads (the owner's ruling of 2026-11-29), and each one
            // is said once: the same comparison the error arms above make against the stored
            // rule, so a config poll that changed nothing does not repeat the line, while a
            // new rule, an edit that moves the steps, and a disabled rule read again all say
            // it. `PurgeWarn::log` names the rule, the step, the kind, the action and the cost.
            let warns = rule
                .target
                .as_ref()
                .map(|t| crate::rule::purge_warnings(&rule.def, &t.def))
                .unwrap_or_default();
            let changed = self.rules.get(&name).is_none_or(|s| {
                let old = s
                    .rule
                    .target
                    .as_ref()
                    .map(|t| crate::rule::purge_warnings(&s.rule.def, &t.def))
                    .unwrap_or_default();
                old != warns
            });
            if changed {
                for w in &warns {
                    w.log(&name);
                }
            }
            // A key-mode SQS, EventBridge or SNS rule keeps its byte limit, but there is no batch
            // to size. Say once at load (and when that warning changes) why the setting is inert.
            let key_warns = rule
                .target
                .as_ref()
                .map(|t| crate::rule::key_mode_warnings(&rule.def, &t.def))
                .unwrap_or_default();
            let key_changed = self.rules.get(&name).is_none_or(|s| {
                let old = s
                    .rule
                    .target
                    .as_ref()
                    .map(|t| crate::rule::key_mode_warnings(&s.rule.def, &t.def))
                    .unwrap_or_default();
                old != key_warns
            });
            if key_changed {
                for w in &key_warns {
                    w.log(&name);
                }
            }
            if self.rules.contains_key(&name) {
                self.update_rule(&name, rule);
            } else {
                self.add_rule(&name, rule, initial);
            }
        }
        self.check_binlog_filters(&sources).await;
        self.rebuild_routes();
        if !initial {
            debug!("configuration reloaded: {} rules", self.rules.len());
        }
        Ok(true)
    }

    /// Checks, once per schema, whether the server's binlog filters drop it: lazywf's own schema
    /// and each source schema of an enabled trigger (see [`filters`]). Advisory: a schema whose
    /// filters cannot be read is logged at debug and checked again on the next reload.
    async fn check_binlog_filters(&mut self, sources: &BTreeSet<String>) {
        let own: Option<String> = ctl_my(
            &self.gate.control_stalled,
            "SELECT DATABASE()",
            CONTROL_STATEMENT_TIMEOUT,
            self.control
                .query_first::<Option<String>, _>("SELECT DATABASE()"),
        )
        .await
        .ok()
        .flatten()
        .flatten();
        let todo = filters::to_check(own.as_deref(), sources, &self.filter_checked);
        if todo.is_empty() {
            return;
        }
        let (own_todo, src_todo): (Vec<_>, Vec<_>) =
            todo.into_iter().partition(|(_, r)| *r == Role::Own);
        if !own_todo.is_empty() {
            match ctl(
                &self.gate.control_stalled,
                "reading the binlog filters",
                CONTROL_STATEMENT_TIMEOUT,
                binlog::binlog_filters(&mut self.control),
            )
            .await
            {
                Ok(f) => self.record_filters(f, own_todo),
                Err(e) => debug!("reading the binlog filters of the status schema: {e:#}"),
            }
        }
        if !src_todo.is_empty() {
            let read = match tokio::time::timeout(
                Duration::from_secs(10),
                Conn::new(self.binlog_opts.clone()),
            )
            .await
            {
                Ok(Ok(mut c)) => {
                    let r = binlog::binlog_filters(&mut c).await;
                    c.disconnect().await.ok();
                    r
                }
                Ok(Err(e)) => Err(anyhow::Error::new(e)),
                Err(_) => Err(anyhow!("connecting timed out")),
            };
            match read {
                Ok(f) => self.record_filters(f, src_todo),
                Err(e) => debug!("reading the binlog filters of the source server: {e:#}"),
            }
        }
    }

    /// Records the checked schemas and warns about those the filters drop.
    fn record_filters(&mut self, (do_db, ignore_db): (String, String), todo: Vec<(String, Role)>) {
        for (schema, role) in todo {
            if let Some(filter) = filters::filter_of(&do_db, &ignore_db, &schema) {
                warn!(schema = %schema, "{}", filters::warning(role, &schema, filter));
                self.binlog_filtered.insert(schema.clone());
            }
            self.filter_checked.insert(schema);
        }
    }

    fn add_rule(&mut self, name: &str, rule: Arc<Rule>, initial: bool) {
        self.incarnations += 1;
        let frozen = rule.trigger_error.is_some();
        let error = rule.error.clone().or_else(|| rule.trigger_error.clone());
        // Resolve this rule's metric handles from the loaded config (bounded by config size).
        // Off (`None`), the rule keeps no handles and every flush/drop site is a skipped branch.
        let (mrule, mpair) = match &self.metrics {
            Some(reg) => (Some(reg.rule(name)), Some(reg.pair(name, &rule.def.target))),
            None => (None, None),
        };
        let st = RuleState {
            rule: rule.clone(),
            incarnation: self.incarnations,
            buffer: Buffer::default(),
            pending_cached: 0,
            lane: None,
            prep: false,
            skip_until: None,
            frozen_at: frozen.then(|| self.settled.clone()),
            reset: None,
            // A finished or missing reset stays reported across restarts.
            reset_state: self
                .saved
                .get(name)
                .map(|s| s.reset_state.clone())
                .filter(|r| r.starts_with("done") || r.starts_with("missing"))
                .unwrap_or_default(),
            last_error: error.map(|e| (e, crate::time::unix_now_ms())),
            backoff: Backoff::default(),
            reset_again: false,
            counters: Counters::default(),
            applied_ts: 0,
            strikes: HashMap::new(),
            written: None,
            dirty: true,
            mrule,
            mpair,
        };
        self.rules.insert(name.to_string(), st);
        if !initial {
            info!(rule = %name, "rule added");
            // A new rule's target has no history; one that ran before and comes back replays
            // what happened in between (reset only if the binlog no longer has it).
            match self.saved.get(name).and_then(|s| s.pos.clone()) {
                None => self.lose_continuity(name, "new rule".into()),
                Some(p) if p < self.settled => self.rewinds.push((name.to_string(), p)),
                Some(_) => {}
            }
            // A reset the removal interrupted — the rule was disabled while a step was in
            // flight — survives the re-add the way it survives a restart: `choose_start`
            // resumes exactly this saved state when the process comes back, and nothing about
            // an enable/disable says the operator asked for the reset to die. A request the
            // row carries is not acted on here: it is the row event that changes
            // `reset_requested`, and this re-add's own rewind replays it (see
            // [`Engine::serve_request`]).
            if let Some(reason) = self
                .saved
                .get(name)
                .and_then(|s| unfinished_reset(&s.reset_state))
            {
                self.start_reset(
                    name,
                    format!("{reason} (resumed after the rule was added again)"),
                );
            }
        }
    }

    fn update_rule(&mut self, name: &str, rule: Arc<Rule>) {
        let pos = self.rule_pos(&self.rules[name]);
        let settled = self.settled.clone();
        // The target the rule pointed at before this reload: when a reload moves it to another
        // target, the old (rule, target) pair would otherwise keep exporting beside the new one.
        let old_target = self.rules.get(name).map(|s| s.rule.def.target.clone());
        // Re-resolve the (rule, target) handle: a reload may move the rule to another target. The
        // pair set stays bounded by the loaded config (only config names reach `pair`).
        let new_pair = self
            .metrics
            .as_ref()
            .map(|reg| reg.pair(name, &rule.def.target));
        if let (Some(reg), Some(old)) = (&self.metrics, old_target.as_deref()) {
            if old != rule.def.target {
                reg.remove_pair(name, old);
            }
        }
        let st = self.rules.get_mut(name).expect("present");
        // What makes this reload a change worth reporting: the def, or either of the two reasons
        // the rule cannot work. `trigger_error` belongs here beside `error` — a rule whose triggers
        // break while it runs is frozen a few lines below, and without this its status row went on
        // saying nothing: the operator saw a rule that stopped marking keys with no reason in the
        // only table the tool writes, and the WARN above was the whole report.
        let changed = st.rule.fingerprint != rule.fingerprint
            || st.rule.error != rule.error
            || st.rule.trigger_error != rule.trigger_error;
        st.rule = rule.clone();
        st.mpair = new_pair;
        if changed {
            st.backoff.ok();
            if let Some(e) = rule.error.clone().or_else(|| rule.trigger_error.clone()) {
                st.last_error = Some((e, crate::time::unix_now_ms()));
            }
            st.dirty = true;
        }
        let mut lost = None;
        match (rule.trigger_error.is_some(), st.frozen_at.is_some()) {
            (true, false) => st.frozen_at = Some(pos.min(settled)),
            (false, true) => {
                st.frozen_at = None;
                lost = Some("its triggers work again after an error".to_string());
            }
            _ => {}
        }
        // A run of a different def cannot continue: its actions were built from the rule as it
        // was, so it starts over under the new one, keeping the reason that started it. A run of
        // THIS def is left alone — an edit of the rule is no more a request for a reset than an
        // edit of any other column is, and the request the operator makes is the write of
        // `reset_requested` itself, which reaches the engine as a row event (#200, #203).
        let restart = st
            .reset
            .as_ref()
            .filter(|r| r.fingerprint != rule.fingerprint)
            .map(|r| r.reason.clone());
        if let Some(reason) = lost {
            self.lose_continuity(name, reason);
        } else if let Some(reason) = restart {
            self.start_reset(name, format!("{reason}; restarted after the rule changed"));
        }
    }

    fn rebuild_routes(&mut self) {
        let mut routes: HashMap<(String, String), Vec<(String, usize)>> = HashMap::new();
        for (name, st) in &self.rules {
            if st.rule.trigger_error.is_some() {
                continue;
            }
            for (i, t) in st.rule.triggers.iter().enumerate() {
                routes
                    .entry(self.norm(&t.def.schema, &t.def.table))
                    .or_default()
                    .push((name.clone(), i));
            }
        }
        // Shared `Arc`s: a route read costs one clone, not a `Vec` plus a name per entry.
        self.routes = routes.into_iter().map(|(k, v)| (k, Arc::new(v))).collect();
        // The cached routes hold trigger lists read from the rules these routes were just
        // rebuilt from: when the rules change, every cached route goes with them. The answers of
        // which kind a rule's keys are were taken from those same triggers, and go too: a rule
        // that gained or lost a trigger asks the question again (see [`Engine::key_kinds`]).
        self.route_cache.clear();
        self.key_kinds.clear();
    }

    // ---- the stream ------------------------------------------------------------------------

    async fn stream(
        &mut self,
        start: Position,
        mut rx: mpsc::UnboundedReceiver<Done>,
        shutdown: &mut watch::Receiver<bool>,
    ) -> Result<()> {
        let mut backoff = STREAM_BACKOFF_FIRST;
        let mut pos = start;
        // The two counters the item-failure arm accounts for; the arm itself is `on_fail` below.
        let mut item_failures = 0u32;
        let mut failed_at: Option<Position> = None;
        // The last reconnect ended on a 1236 that keeps the position (`binlog_unusable`): the
        // capped backoff must keep growing while that error repeats, even though each attempt
        // still delivers the events before the offending one.
        let mut kept_position = false;
        let silence = (self.cfg.heartbeat * 3).max(Duration::from_secs(15));
        // The session settings of the replication connection (#325): what the server has to keep a
        // blocked dump write open for belongs to the caller, and the connect is where the server
        // still reads it. Nothing when the operator set no value, so the connect stays byte for
        // byte what it was. Cost: one statement per connect, at most. Built once for the run:
        // every reconnect of this loop asks for the same session (see [`Engine::binlog_session`]).
        let session = binlog_session(&self.cfg)?;
        // One dead-stream detector for the whole stream loop, held across its reconnect rounds: it is
        // the loop that owns the connection, and the counting waker is one allocation per task rather
        // than one per round. The read branch drives it, the silence arm asks it, and `proved()`
        // re-bases it at each round's start and at the end of a #282 pause — lazyview's own engine
        // loop is the twin (`source::liveness`, #669).
        let mut live = Liveness::new();
        self.health.set_phase("streaming");
        'reconnect: loop {
            if *shutdown.borrow() {
                break 'reconnect;
            }
            self.health.beat();
            if !self.rewinds.is_empty() {
                // `begin_rewind` asks its two SHOW statements before it mutates anything
                // (`binlog_files` is read-only), so giving way to a stop mid-way is safe — nothing
                // is half-rewound, and we are exiting. A stop ends the run.
                let gate = Arc::clone(&self.gate);
                if !stop_aware(&gate, shutdown, self.begin_rewind()).await? {
                    break 'reconnect;
                }
                pos = self.boundary.clone();
            }
            // The connect is waited on through the same body as the idle wait
            // ([`Engine::drive_while`]), so while the source is handshaking the loop still drains
            // the flush-completion results, fires the wake ticks and honours a stop — none of which
            // it saw before, when the connect was a single inline `await` under `timeout`. The 60 s
            // bound is kept, as the wait's `until`; `connect_session` is the awaited action. Its
            // inputs are moved out of `self` first so the future does not borrow the engine (the
            // body drives `self` between the polls).
            let binlog_opts = self.binlog_opts.clone();
            let server_id = self.cfg.server_id;
            let flavor = self.flavor;
            let heartbeat = self.cfg.heartbeat;
            let connect_pos = pos.clone();
            let connect_gtid = self.stream_gtid.clone();
            let connected = match self
                .drive_while(
                    &mut rx,
                    shutdown,
                    Instant::now() + BINLOG_CONNECT_TIMEOUT,
                    // The GTID start rides only the first request of a resume on another server:
                    // `stream_gtid` carries the consumed set until the stream has reported a real
                    // position (see [`Engine::end_txn`]), and an empty file name with it, so the
                    // server picks the point. After that — and on every ordinary start — this is the
                    // file/pos dump it always was.
                    BinlogReader::connect_session(
                        binlog_opts,
                        server_id,
                        flavor,
                        &connect_pos,
                        connect_gtid.as_deref(),
                        heartbeat,
                        None,
                        &session,
                    ),
                )
                .await?
            {
                Drive::Done(r) => r,
                Drive::Expired => Err(anyhow!("timed out after {BINLOG_CONNECT_TIMEOUT:?}")),
                // A stop during the connect: the pending connect future is dropped as we leave. It
                // is a socket THIS process opened to the source; the process is exiting, so the
                // socket closes and the server sees the dump connection go — no session lingers for
                // a connect that never finished authenticating, and a dump thread for our `server_id`
                // (had one started) ends when its socket closes. Nothing is left on the server.
                Drive::Shutdown => break 'reconnect,
            };
            let mut reader = match connected {
                Ok(r) => {
                    // The server accepted the position, so a replay is under way.
                    self.rewound = None;
                    r
                }
                Err(e) => {
                    if binlog_unusable(&e) {
                        self.on_missing_binlog(&e).await?;
                        pos = self.boundary.clone();
                        continue 'reconnect;
                    }
                    if source::is_duplicate_server_id(&e) && self.reroll_server_id() {
                        continue 'reconnect;
                    }
                    if source::is_access_denied(&e) {
                        return Err(e);
                    }
                    if server_code(&e) == Some(1236) && !source::is_duplicate_server_id(&e) {
                        self.on_kept_binlog_error(&e, &pos, backoff);
                        kept_position = true;
                    } else if source::is_undecodable(&e) {
                        // Bytes this build cannot decode: every connect gets the same refusal, so
                        // the position is kept and the ladder keeps growing, as it does for a 1236
                        // the server cannot serve (see [`Engine::on_undecodable_stream_error`]).
                        self.on_undecodable_stream_error(&e, &pos, backoff);
                        kept_position = true;
                    } else {
                        warn!("binlog connect failed: {e:#}; retrying in {backoff:?}");
                    }
                    if self.idle(backoff, &mut rx, shutdown).await? {
                        break 'reconnect;
                    }
                    backoff = (backoff * 2).min(STREAM_BACKOFF_MAX);
                    continue 'reconnect;
                }
            };
            info!(position = %pos, "streaming the binlog");
            self.health.set_streaming(true);
            // Freshness (lazyview's review O-01, ruling 1): a connection knows nothing of the
            // source's clock until it asks, and has read nothing; the stamps are per connection,
            // so a reconnect that re-reads from the boundary starts afresh instead of keeping a
            // head this connection never saw. It starts believed at the head (the first heartbeat
            // proves it either way within a heartbeat period) and ages from the connect instant,
            // never from the epoch.
            let head_ts = self.clock.now();
            let empty_ts = self.clock.empty_ts;
            self.clock = SourceClock {
                offset: self.clock.offset,
                // The server's own answer, not this connection's: a source that was idle when the
                // round ended is idle now, and the figure the instance publishes must not jump
                // because the connection was replaced (`empty_ts`'s field doc is the whole case).
                empty_ts,
                reading: true,
                at_head: true,
                head_ts,
                ..SourceClock::default()
            };
            self.refresh_source_clock().await;
            // Each round's start proves the stream alive: the connect and the position handshake
            // just answered, so the first deadline of a reconnected stream is one bound from here,
            // not from wherever the previous round last saw a byte.
            live.proved();
            let mut delivered = false;
            let mut hit_1236 = false;
            let mut hit_undecodable = false;
            loop {
                if *shutdown.borrow() {
                    break 'reconnect;
                }
                self.health.beat();
                let wake = self.next_wakeup();
                let mut quiet = false;
                // #282 backpressure (see [`Backpressure`]): over the budget, the reader arm is
                // not polled. The shutdown, flush-completion (`rx`) and wake arms stay armed,
                // so the flushes keep draining while the reader stands still — the pause is
                // not a stall of the engine, only of the pull on the reader — and the silence
                // timer is gated the same way, so a pause the engine chose never reads as a
                // dead source. The check itself is one integer compare per loop turn.
                let paused = match self
                    .bp
                    .decide(self.buffered_keys, self.in_txn, Instant::now())
                {
                    BpEvent::Started => {
                        warn!(
                            budget = self.bp.budget,
                            buffered = self.buffered_keys,
                            "reader paused: the buffered keys are over the budget, waiting for \
                             the flushes to drain"
                        );
                        if let Some(reg) = &self.metrics {
                            reg.set_backpressure_paused(true);
                        }
                        true
                    }
                    BpEvent::Ended { held } => {
                        info!(
                            held_ms = held.as_millis() as u64,
                            buffered = self.buffered_keys,
                            "reader resumed: the buffered keys drained below the resume mark"
                        );
                        if let Some(reg) = &self.metrics {
                            reg.set_backpressure_paused(false);
                        }
                        // The silence timer counts from now, not from the last real event: a
                        // pause may outlive the timer, and re-arming the arm against a stale
                        // proof of life would have the loop reconnect on the very first turn
                        // back.
                        live.proved();
                        false
                    }
                    BpEvent::None => self.bp.paused,
                };
                // The silence arm's deadline is read from the detector before the `select!`, so the
                // read branch can hold the detector mutably (its counting waker rides the read
                // future) while this arm holds only the `Instant` copy.
                let silent_at = live.deadline(silence);
                tokio::select! {
                    biased;
                    _ = shutdown.changed() => if *shutdown.borrow() { break 'reconnect; },
                    Some(done) = rx.recv() => self.on_done(done),
                    item = live.read(reader.next()), if !paused => {
                        // The item is the source answering: `proved()` re-bases the deadline and the
                        // wake count from NOW, and the instant it stored is the one the silence gauge
                        // below ages from — taken back off the detector with `deadline(ZERO)`, so the
                        // branch costs the one clock read `proved()` already makes, exactly as the old
                        // `last_event` did, and nothing per byte.
                        live.proved();
                        let answered_at = live.deadline(Duration::ZERO);
                        match item {
                            Ok(Some(item)) => {
                                if !delivered {
                                    delivered = true;
                                    if !kept_position {
                                        backoff = STREAM_BACKOFF_FIRST;
                                    }
                                }
                                // An item off the dump is the source answering on the binlog
                                // role. The stamp is the instant `proved()` took above, read back off
                                // the detector, so the hot path pays for no second clock read.
                                self.env.note_source_answered_at(answered_at);
                                // The time a rows event was logged (statement start); 0 is unknown.
                                if let Item::Rows { event, .. } = &item {
                                    let ts = event.header().timestamp();
                                    if ts != 0 {
                                        self.last_event_ts = ts;
                                    }
                                }
                                self.caught_up = matches!(item, Item::Heartbeat);
                                // One failure arm for both halves (the single awaited
                                // `on_item` had one): decide from the error and account for it;
                                // `break`, `return` and the healing await stay here, where the
                                // loop owns them. The closure takes the engine as a parameter and
                                // captures nothing of `self`, so it stays an `Fn` and the caller
                                // keeps `self` free to move. `GiveUp(e)` ends the run with `e`;
                                // `Reread` ends the round and dials the stream again from the
                                // boundary: an item that failed left its transaction unread, so
                                // no outcome here may carry on reading past it.
                                let mut on_fail = |e: anyhow::Error,
                                                   engine: &mut Self|
                                 -> OnFail {
                                    match on_item_failure(&e) {
                                        ItemFailure::GiveUp => {
                                            // The rows of a watched table, refused by the decoder:
                                            // lazyview's ruling keeps this fatal, and the
                                            // ten re-reads that used to precede the same exit each
                                            // failed on the same bytes.
                                            engine.on_undecodable_rows(&e);
                                            OnFail::GiveUp(e)
                                        }
                                        ItemFailure::Retry => budget_retry(
                                            e,
                                            &mut item_failures,
                                            &mut failed_at,
                                            &engine.boundary,
                                        ),
                                    }
                                };
                                // The item, applied synchronously; the TABLE_MAP's route lookup
                                // is the one async step and runs here, without the reader
                                // (see [`OnItem`]).
                                let plan = match self.on_item(&reader, item) {
                                    Ok(OnItem::Done) => None,
                                    Ok(OnItem::Route {
                                        table_id,
                                        schema,
                                        table,
                                        tme,
                                    }) => Some((table_id, schema, table, tme)),
                                    // Both outcomes end the round or the run: nothing here reads
                                    // on, so there is no plan to carry (see [`OnFail`]).
                                    Err(e) => match on_fail(e, &mut *self) {
                                        OnFail::GiveUp(e) => return Err(e),
                                        OnFail::Reread => {
                                            // The heal is a control-plane turn; a stop asked
                                            // during it must not wait the statement's bound. A stop
                                            // ends the run, not just the round (`break 'reconnect`).
                                            let gate = Arc::clone(&self.gate);
                                            if !stop_aware(&gate, shutdown, self.heal_control())
                                                .await?
                                            {
                                                break 'reconnect;
                                            }
                                            break;
                                        }
                                    },
                                };
                                if let Some((table_id, schema, table, tme)) = plan {
                                    if let Err(e) =
                                        self.on_table_map(table_id, schema, table, tme).await
                                    {
                                        match on_fail(e, &mut *self) {
                                            OnFail::GiveUp(e) => return Err(e),
                                            OnFail::Reread => {
                                                // As above — a stop asked during the heal
                                                // ends the run, not just the round.
                                                let gate = Arc::clone(&self.gate);
                                                if !stop_aware(&gate, shutdown, self.heal_control())
                                                    .await?
                                                {
                                                    break 'reconnect;
                                                }
                                                break;
                                            }
                                        }
                                    }
                                }
                            }
                            Ok(None) => {
                                warn!("the server closed the binlog stream; reconnecting");
                                break;
                            }
                            Err(e) => {
                                if binlog_unusable(&e) {
                                    self.on_missing_binlog(&e).await?;
                                } else if source::is_duplicate_server_id(&e) {
                                    self.reroll_server_id();
                                } else if source::is_undecodable(&e) {
                                    let at = self.boundary.clone();
                                    self.on_undecodable_stream_error(&e, &at, backoff);
                                    hit_undecodable = true;
                                    kept_position = true;
                                } else if server_code(&e) == Some(1236) {
                                    let at = self.boundary.clone();
                                    self.on_kept_binlog_error(&e, &at, backoff);
                                    hit_1236 = true;
                                    kept_position = true;
                                } else {
                                    warn!("binlog stream error: {e:#}; reconnecting");
                                }
                                break;
                            }
                        }
                    }
                    _ = tokio::time::sleep_until(wake.into()) => quiet = true,
                    // #669, and the reason the arm asks the detector instead of a timer of its own:
                    // a bound with no completed item is not yet a dead source. The server sends no
                    // heartbeat while it is sending an event, so one event the link cannot carry
                    // inside the bound — a fat row, a compressed group, a slow cross-region hop —
                    // used to be answered with a reconnect, a re-read from the boundary, and another
                    // reconnect: no progress, forever. What separates that from a half-open socket is
                    // whether the socket received anything, which is what the counting waker counted.
                    // Bytes: re-arm for another bound and let the event finish. Nothing at all since
                    // the last proof of life: dead, at the same instant this arm always fired, so an
                    // idle source that went quiet still costs one bound. A connection that died *while*
                    // bytes were arriving is noticed within **two** bounds of its last byte — the bound
                    // that saw them re-arms once — which is what the second silence seed measures.
                    _ = tokio::time::sleep_until(silent_at.into()), if !paused => {
                        if live.receiving() {
                            info!(
                                "no complete binlog event for {silence:?}, but the binlog socket is \
                                 still receiving: one large event is arriving over a slow link; \
                                 reading on"
                            );
                        } else {
                            warn!("no binlog event or heartbeat for {silence:?}; reconnecting");
                            break;
                        }
                    }
                }
                if quiet && !self.in_txn {
                    // A pause must not claim the head: the reader stands still by choice, the
                    // backlog is still ahead of it (`stream_lag_ms` ages honestly). Ending the
                    // read batch stays right in either case — it closes what the last read
                    // opened, and with telemetry off it is one relaxed load.
                    if !paused {
                        self.caught_up = true;
                    }
                    // The read batch ends here: everything the reader had is read and handed to the
                    // flush scheduler below, which is lazywf's "between two flushes" (the flush of
                    // a rule runs as its own job, so lazyview's call cannot sit in it). Its reader
                    // opens one `lazy-wire-fire.binlog.read_batch` span per batch and one
                    // `lazy-wire-fire.binlog.transaction` span per source transaction inside it, and
                    // ends them on this call or when the reader is dropped — nothing here opens a
                    // span of its own, and with telemetry off this is one relaxed load.
                    reader.end_read_batch();
                }
                budget_progress(&mut item_failures, &mut failed_at, &self.boundary);
                // A flush started here applies what the reader has already handed over, so this is
                // the other half of lazyview's contract (`src/binlog/stream.rs`: the consumer ends
                // the read batch when it flushes, because the batch is the unit a flush applies).
                // The quiet branch above cannot be the only one: the select is biased and polls the
                // reader before the wake timer, so while an event is always ready — a backlog being
                // caught up, steady heavy writes — it never goes quiet, and one batch span would
                // stay open across the whole catch-up with every transaction of it born under a
                // parent that has not ended. Outside a transaction only, because ending the batch
                // ends the transaction inside it and a transaction is ONE source transaction, not a
                // flush's worth of them. Telemetry off, each of these two calls is the reader's one
                // relaxed load (`otel::enabled`) and nothing else.
                if self.schedule() && !self.in_txn {
                    reader.end_read_batch();
                }
                if self.in_txn {
                    // The status tick does NOT stop because one source transaction is being read.
                    // Since #328 that read can last minutes — a fat event over a slow link, a
                    // compressed group, a cross-region hop — and everything the tick owed during it
                    // is owed here: the instance lock question (a control session that died, or a
                    // peer that took the lock, must not go unnoticed while flushes keep firing) and
                    // the figures, which would otherwise stand at their last pre-transaction values
                    // exactly when a run is most likely to be behind. The turn's cost when nothing
                    // is owed is the compares in the one guard below, and it is the SAME function
                    // `next_wakeup` chooses the sleep with ([`loop_is_owed`]): this used to read
                    // `now >= next_publish` alone, which let the loop wake on the heal attempt's
                    // cadence with the gate parked and a long `LAZYWF_STATUS_MS` and go straight back
                    // to sleep having done nothing.
                    if loop_is_owed(Instant::now(), true, self.gate.parked(), &self.cadences()) {
                        // The tick asks `IS_USED_LOCK` on the control connection; a stop
                        // asked during it must not wait the statement's bound. A stop ends the run.
                        let gate = Arc::clone(&self.gate);
                        if !stop_aware(&gate, shutdown, self.tick_inside_txn()).await? {
                            break 'reconnect;
                        }
                    }
                } else {
                    // The whole tick is control-plane work (heal, config reload, the lock
                    // question, the persist); give way to a stop rather than hold it its statements.
                    let gate = Arc::clone(&self.gate);
                    if !stop_aware(&gate, shutdown, self.housekeeping()).await? {
                        break 'reconnect;
                    }
                    if !self.rewinds.is_empty() {
                        break; // reconnects from the positions of the rules enabled again
                    }
                }
            }
            self.health.set_streaming(false);
            end_stream_round(
                &mut self.clock,
                &mut self.caught_up,
                &mut self.in_txn,
                &mut self.table_ids,
                &mut self.txn_marks,
                &mut self.xa_current,
                &mut self.txn_gtid,
                &mut self.in_xa_txn,
                &mut self.txn_foreign,
            );
            let _ = reader.close().await;
            pos = self.boundary.clone();
            // A connection that delivered events without a kept 1236 or a refused event: the
            // stream recovered, so the error is no longer current and the backoff starts over.
            // While a position the server cannot serve, or bytes this build cannot decode, repeats,
            // the capped backoff grows even though each attempt delivers the events before it.
            let sched = round_schedule(delivered, hit_1236, hit_undecodable, backoff);
            if sched.recovered {
                kept_position = false;
                self.on_stream_recovered();
            }
            backoff = sched.backoff;
            if self.idle(sched.pause, &mut rx, shutdown).await? {
                break 'reconnect;
            }
        }
        self.health.set_phase("stopping");
        self.health.set_streaming(false);
        // Let running actions finish, so their positions are saved.
        let deadline = Instant::now() + self.cfg.stop_grace;
        while self.rules.values().any(|s| s.lane.is_some()) {
            match tokio::time::timeout_at(deadline.into(), rx.recv()).await {
                Ok(Some(d)) => self.on_done(d),
                _ => break,
            }
        }
        // The final save and the lock release share ONE post-grace bound. A parked control plane
        // asks neither: the positions stay where the last successful save left them, and the
        // instance lock is the server's session state, gone with the socket when the process exits.
        // Both parked-plane shortcuts stay inside the timeout so they cannot add another wait.
        let mut save_finished = false;
        let tail = async {
            if self.gate.parked() {
                warn!(
                    "stopping with the control plane parked: the final save and DO RELEASE_LOCK are \
                     not asked (a connection that answers nothing answers neither); the positions stay \
                     at the last save"
                );
                return;
            }
            match self.persist_inner(true, false).await {
                Ok(()) => save_finished = true,
                Err(e) => warn!("saving positions at shutdown: {e:#}; check the control connection before restarting"),
            }
            if self.gate.parked() {
                warn!(
                    "stopping after the final save did not answer: DO RELEASE_LOCK is not asked; \
                     the positions stay at the last save and the instance lock goes with the socket \
                     as the process exits"
                );
                return;
            }
            // The release rides the same outer bound as the save. lock::release already ignores its
            // own result, just as the previous per-statement wrapper did.
            lock::release(&mut self.control, &self.lock).await;
        };
        // Cancelling the save is safe: a position is confirmed only after its actions delivered,
        // the status write is one transaction, and dropping the cancelled save and then the
        // connection rolls that transaction back. Keys sent since the last save are sent again on
        // restart (never lose, may resend). The lock is likewise released by closing its socket.
        if tokio::time::timeout(CONTROL_STATEMENT_TIMEOUT, tail)
            .await
            .is_err()
        {
            self.gate.control_stalled.store(true, Ordering::Relaxed);
            if save_finished {
                warn!(
                    "the final save finished, but DO RELEASE_LOCK did not finish within the remaining \
                     control-statement bound; the positions stay at the last save; the instance lock \
                     goes with the socket"
                );
            } else {
                warn!(
                    "the final save did not finish within one control-statement bound; the positions \
                     stay at the last save; the instance lock goes with the socket"
                );
            }
        }
        info!("stopped");
        Ok(())
    }

    /// Waits `d` while still handling job results, flushes and housekeeping (the binlog is not
    /// connected meanwhile). `true`: shutdown requested. It is one use of [`Engine::drive_while`]
    /// with no action to wait on (`primary` never resolves), so it keeps the loop's turn — the
    /// flush-completion drain, the wake ticks, the stop — in that one shared body.
    async fn idle(
        &mut self,
        d: Duration,
        rx: &mut mpsc::UnboundedReceiver<Done>,
        shutdown: &mut watch::Receiver<bool>,
    ) -> Result<bool> {
        match self
            .drive_while(
                rx,
                shutdown,
                Instant::now() + d,
                std::future::pending::<()>(),
            )
            .await?
        {
            Drive::Shutdown => Ok(true),
            _ => Ok(false),
        }
    }

    /// Wait for one outside action (`primary`) to resolve, while the engine keeps working until
    /// `until`: it drains the flush-completion results (`rx`), fires the wake ticks (the `schedule`
    /// plus `housekeeping` turn), and honours a stop — the same turn the stream loop runs when it is
    /// connected, so a wait is never a place the loop stops beating. [`Engine::stream`]'s two
    /// "wait for something outside the engine" points were one loop copy each and only the idle wait
    /// kept the loop beating; with a source that accepts the socket and answers nothing, the connect
    /// burned its whole `BINLOG_CONNECT_TIMEOUT` inline while `shutdown`, `rx` and the ticks went
    /// unwatched. They are one body now: the connect is waited on the same way the idle gap was.
    ///
    /// The loop re-reads `shutdown` with `borrow()` at its top as well as arming `changed()` in the
    /// `select!`: a `stop_aware` turn that gave a healthy statement one bound may have consumed the
    /// `changed()` signal already, and a stop asked by then is still seen on the next turn.
    async fn drive_while<F, T>(
        &mut self,
        rx: &mut mpsc::UnboundedReceiver<Done>,
        shutdown: &mut watch::Receiver<bool>,
        until: Instant,
        primary: F,
    ) -> Result<Drive<T>>
    where
        F: std::future::Future<Output = T>,
    {
        let mut primary = std::pin::pin!(primary);
        loop {
            if *shutdown.borrow() {
                return Ok(Drive::Shutdown);
            }
            self.health.beat();
            let wake = self.next_wakeup().min(until);
            tokio::select! {
                biased;
                _ = shutdown.changed() => if *shutdown.borrow() { return Ok(Drive::Shutdown) },
                r = &mut primary => return Ok(Drive::Done(r)),
                Some(done) = rx.recv() => self.on_done(done),
                _ = tokio::time::sleep_until(wake.into()) => {}
            }
            // The wait's own bound met (the connect's 60 s; the idle gap's `d`): stop before asking
            // anything more, so the bound is exact and a stop that landed during the sleep is caught
            // here on the next turn no later than the connect's own timeout left it.
            if Instant::now() >= until {
                return Ok(Drive::Expired);
            }
            self.schedule();
            // A turn of housekeeping is a control-plane turn: give way if a stop is asked during it
            // (see [`stop_aware`]) rather than making the stop wait out the statements it asks.
            let gate = Arc::clone(&self.gate);
            if !stop_aware(&gate, shutdown, self.housekeeping()).await? {
                return Ok(Drive::Shutdown);
            }
        }
    }

    fn reroll_server_id(&mut self) -> bool {
        if self.cfg.server_id_fixed {
            warn!(
                server_id = self.cfg.server_id,
                "another replica connects with the same server id; set a unique LAZYWF_SERVER_ID"
            );
            return false;
        }
        let old = self.cfg.server_id;
        self.cfg.server_id = crate::config::random_server_id();
        info!(
            old,
            new = self.cfg.server_id,
            "server id collision with another replica; using a new random server id"
        );
        true
    }

    fn end_txn(&mut self, pos: Position) -> Position {
        self.in_txn = false;
        self.table_ids.clear();
        self.last_gtid = self.txn_gtid.take();
        // The consumed set (the resume-by-GTID plan): the commit proves the whole transaction
        // was read, so its number joins here — once per transaction, never on the event path
        // (lazyview's ruling 6). An XA body's number waits in its `XaTxn` for the resolution.
        if self.in_xa_txn {
            if let Some((_, xa)) = self.xa_current.as_mut() {
                let g = self.last_gtid.clone();
                self.consumed.prepare_body(g, &mut xa.gtid);
            }
        } else {
            self.consumed.commit_txn(&self.last_gtid);
        }
        // The stream has named a real position: the dump that opened on the consumed set has
        // delivered its first transaction, so from here every request is the file/pos dump it
        // always was, and `persist` may write positions again.
        if self.stream_gtid.is_some() && !pos.file.is_empty() {
            self.stream_gtid = None;
        }
        self.in_xa_txn = false;
        if std::mem::take(&mut self.txn_foreign) {
            self.settled = pos.clone();
        }
        // A rule skips transactions ending at or before its `skip_until` (it read them already),
        // so the one ending exactly there is still skipped.
        for st in self.rules.values_mut() {
            if st.skip_until.as_ref().is_some_and(|s| *s < pos) {
                st.skip_until = None;
            }
        }
        std::mem::replace(&mut self.boundary, pos)
    }

    /// End the current transaction group the way a commit ends it: take the marks, call
    /// `end_txn`, resolve a one-phase XA's body GTID into the consumed set if there is one,
    /// and apply the marks. Shared by the `Item::Commit` and `Item::Incident` arms so they
    /// cannot drift apart.
    fn end_group(&mut self, pos: &Position) {
        let marks = std::mem::take(&mut self.txn_marks);
        let start = self.end_txn(pos.clone());
        // A one-phase XA commits like a normal transaction; its number moved into the
        // `XaTxn` at XA START, so it joins the consumed set here (a0823f3: dropped with
        // the `XaTxn`, nothing ever claimed it).
        if let Some((_, xa)) = self.xa_current.take() {
            self.consumed.resolve_body(xa.gtid);
        }
        self.apply(marks, pos, &start);
    }

    /// One event of the stream, applied synchronously (see [`OnItem`] for why nothing here — and
    /// nothing the item's handling needs of the reader — may reach into an `await`). The
    /// TABLE_MAP's route lookup is the one async step, and the loop runs it after this returns,
    /// from the [`OnItem::Route`] plan (see [`Engine::on_table_map`]).
    /// Records when the event the reader just handed over was logged: the newest change the reader
    /// has in hand, on the source's clock, which [`stream_lag_source_ms`] and the per-rule figure of
    /// [`SourceClock::lag_with`] read.
    ///
    /// Call it in every arm that consumes an event with a header ts of its own — the rows arm and the
    /// three that OPEN a source transaction (`GTID`, `TABLE_MAP`, `XA START`, so the #328 state of a
    /// group that takes minutes to arrive says when the group was WRITTEN, which is what
    /// [`stream_lag_source_ms`]'s third clause needs), and nowhere else: the reader's `event_ts()` is
    /// the last real event's header ts (a heartbeat and the artificial events of a fresh dump leave
    /// it where it was) and 0 on a reader that has read nothing. `0` must not clear the stamp either
    /// way: an unknown ts says nothing, and the last thing known is what the figures owe.
    fn set_last_event_ts(&mut self, ts: u32) {
        if ts != 0 {
            self.last_event_ts = ts;
        }
    }

    fn on_item(&mut self, reader: &BinlogReader, item: Item) -> Result<OnItem> {
        match item {
            Item::Gtid { gtid } => {
                self.set_last_event_ts(reader.event_ts());
                self.txn_gtid = Some(gtid);
                self.in_txn = true;
            }
            Item::TableMap {
                table_id,
                schema,
                table,
                ..
            } => {
                // The event that opens the transaction answers for its time (see
                // [`Engine::note_event_ts`]): the TABLE_MAP of the first watched table arrives with
                // it, so a run that is reading a fat group knows when that group was written.
                self.set_last_event_ts(reader.event_ts());
                self.in_txn = true;
                // The tool's own bookkeeping (status, commit fence) moves no position.
                let own = schema == self.cfg.schema
                    && matches!(table.as_str(), model::STATUS | model::FENCE);
                if !own {
                    self.txn_foreign = true;
                }
                // The TABLE_MAP's two facts, taken while the event (and with it the reader's
                // borrow) is still in hand: the async half cannot ask the reader again (see
                // [`OnItem`]). The route itself is the loop's next step.
                let tme = reader.table_map(table_id).map(MapFacts::of);
                return Ok(OnItem::Route {
                    table_id,
                    schema,
                    table,
                    tme,
                });
            }
            Item::Rows {
                table_id,
                kind,
                event,
            } => {
                self.in_txn = true;
                match self.table_ids.get(&table_id).cloned() {
                    Some(Route::Config { rules }) => {
                        self.config_dirty.get_or_insert_with(Instant::now);
                        if rules {
                            // A write that changed a rule row's `reset_requested` is that
                            // operator asking for a reset. It rides the transaction's marks
                            // like a marked key does, so it is served at the commit, through
                            // the same gate: a rolled back write asks for nothing, and a
                            // request made while this process was down is read again from the
                            // binlog at its own position (see [`Engine::serve_request`]).
                            for n in Self::requested_rules(reader, table_id, kind, &event) {
                                self.txn_marks.entry(n).or_default().request = true;
                            }
                        }
                    }
                    Some(Route::Watched(w)) => {
                        // Freshness (the ported clock, owner rule: integer stores only, on this
                        // arm alone): the rows about to be routed move the head the rules chase.
                        // Unwatched and own-pen tables never reach this arm, so they cannot put
                        // the head where the rules are not.
                        self.clock.note_fed(u64::from(reader.event_ts()));
                        let Engine {
                            txn_marks,
                            rules,
                            key_scratch,
                            render_warnings,
                            invalid_keys,
                            lossy_refusals,
                            short_refusals,
                            ..
                        } = self;
                        let mut invalid = Vec::new();
                        let mut lossy = Vec::new();
                        let mut short = Vec::new();
                        let mut ctx = RowCtx {
                            marks: txn_marks,
                            rules,
                            scratch: key_scratch,
                            render_warnings,
                            invalid_keys,
                            invalid: &mut invalid,
                            lossy: &mut lossy,
                            lossy_refusals,
                            short: &mut short,
                            short_refusals,
                        };
                        Engine::on_rows(
                            &w,
                            kind,
                            || reader.decoded_rows(table_id, &event),
                            &mut ctx,
                        )?;
                    }
                    _ => {}
                }
            }
            Item::XaStart { xid } => {
                // The branch of a distributed transaction that opens it: same stamp question as the
                // `GTID` and `TABLE_MAP` arms (see [`Engine::note_event_ts`]).
                self.set_last_event_ts(reader.event_ts());
                self.in_txn = true;
                self.in_xa_txn = true;
                let marks = std::mem::take(&mut self.txn_marks);
                self.xa_current = Some((
                    xid,
                    XaTxn {
                        start: self.boundary.clone(),
                        marks,
                        prepared_at: Instant::now(),
                        gtid: None,
                    },
                ));
            }
            Item::XaPrepare { xid, pos } => {
                // Prepared rows are not visible until XA COMMIT: their marks wait. The body's
                // GTID waits with them (`end_txn` parked it in the `XaTxn`), and joins the
                // consumed set only when the transaction is resolved (a0823f3).
                let marks = std::mem::take(&mut self.txn_marks);
                let start = self.boundary.clone();
                self.end_txn(pos);
                let mut xa = match self.xa_current.take() {
                    Some((_, xa)) => xa,
                    None => XaTxn {
                        start,
                        marks: HashMap::new(),
                        prepared_at: Instant::now(),
                        gtid: None,
                    },
                };
                for (r, m) in marks {
                    merge_marks(xa.marks.entry(r).or_default(), m);
                }
                xa.prepared_at = Instant::now();
                self.xa_pending.insert(xid, xa);
            }
            Item::XaEnd { xid, commit, pos } => {
                self.txn_foreign = true;
                // The COMMIT / ROLLBACK is a transaction of its own: `end_txn` merges its number
                // like any commit's, and the body's joins beside it (a0823f3).
                let before = self.end_txn(pos.clone());
                match self.xa_pending.remove(&xid) {
                    Some(xa) => {
                        // Resolved either way, so the body's number joins the set on a rollback
                        // too: left out, a GTID dump re-sends that body without the event that
                        // resolved it, and the re-read prepare holds every later save back.
                        self.consumed.resolve_body(xa.gtid);
                        if commit {
                            self.apply(xa.marks, &pos, &xa.start);
                        }
                    }
                    None if commit => {
                        warn!(%xid, "XA COMMIT of a transaction prepared before the start position: its changes are unknown; check the source transaction log and request a reset for affected rules");
                        // Its prepared body is one the consumed set cannot name, and a dump
                        // anchored on an under-claiming set would re-send it on every connect:
                        // no save carries the set for the rest of the run (lazyview's
                        // `xa_gap_no_gtid_dump`), so every later resume is the file/pos one.
                        self.consumed.xa_gap = true;
                        // Rules that read this commit before (they skip it) lost nothing.
                        let names: Vec<String> = self
                            .rules
                            .iter()
                            .filter(|(_, st)| st.skip_until.as_ref().is_none_or(|s| pos > *s))
                            .map(|(n, _)| n.clone())
                            .collect();
                        for n in names {
                            self.lose_continuity(
                                &n,
                                format!(
                                    "XA COMMIT {xid} at {before} of a transaction prepared earlier"
                                ),
                            );
                        }
                    }
                    None => {}
                }
            }
            Item::Commit { pos } => {
                self.end_group(&pos);
            }
            Item::Statement { schema, query, pos } => {
                self.txn_foreign = true;
                self.end_txn(pos.clone());
                self.on_statement(&schema, &query, &pos);
            }
            // An INCIDENT event says the source changed data it could not log. It is written
            // right after a GTID event with no COMMIT following it, so it is a group end of its
            // own: end the group the way a commit ends it, through the same code path
            // (`end_group`, which calls `end_txn` and `apply`), not a copy of it.
            Item::Incident { pos } => {
                // An INCIDENT is never lazywf's own status or fence write: even a GTID-only group
                // is foreign, so `end_txn` must advance `settled` past the lost changes.
                self.txn_foreign = true;
                self.binlog_incidents += 1;
                if let Some(m) = &self.metrics {
                    m.binlog_incident();
                }
                let gtid = self.txn_gtid.clone();
                self.end_group(&pos);
                warn!(
                    at = %pos,
                    gtid = gtid.as_deref().unwrap_or(""),
                    "INCIDENT event in the binlog: the source reports possibly lost changes; \
                     check the source error log and request a reset for affected rules"
                );
            }
            Item::Heartbeat => {
                // The head proof (the ported clock): the payload's position is where the
                // server's dump stood; the stream is at its head only if the engine has applied
                // to exactly there, outside a transaction (the server drains its socket at once,
                // so a backlog may still sit in the read buffer while it heartbeats). Either way
                // the heartbeat is the last moment the server was known empty: a rule with
                // nothing read yet ages from here, not from the epoch — and the figures that chase
                // the source ([`stream_lag_source_ms`], [`SourceClock::lag_with`]) age from
                // [`SourceClock::empty_ts`], the same instant, except that it survives the reconnect
                // and this one does not: the connect above seeds `head_ts` with its own instant,
                // which is a fact about the connection and not an answer from the server.
                let answered = self.clock.now();
                self.clock.head_ts = answered;
                self.clock.empty_ts = answered;
                if heartbeat_proves_head(
                    self.in_txn,
                    &self.boundary,
                    reader.position(),
                    reader.heartbeat_head(),
                ) {
                    self.clock.at_head = true;
                }
            }
            Item::Other => {}
        }
        Ok(OnItem::Done)
    }

    /// The async half of the TABLE_MAP arm (see [`OnItem::Route`]): resolve the route for
    /// `schema`.`table` and record it for the table id. `tme` carries what the event said of its
    /// own columns, taken from the reader while the event was in hand.
    ///
    /// `schema` and `table` are the event's own `String`s, moved into the route key, so a
    /// repeat of a table the cache still answers allocates nothing of its own; the hit check
    /// is [`RouteCache::probe`]. The tables of the engine's own schema are answered by name
    /// alone, before either cache is touched.
    async fn on_table_map(
        &mut self,
        table_id: u64,
        schema: String,
        table: String,
        tme: Option<MapFacts>,
    ) -> Result<()> {
        if schema == self.cfg.schema && model::is_own_table(table.as_str()) {
            self.table_ids.insert(
                table_id,
                if model::is_config_table(&table) {
                    Route::Config {
                        rules: table == model::RULE,
                    }
                } else {
                    Route::Ignore
                },
            );
            return Ok(());
        }
        // What the event says about its own columns: `None` on a server with
        // `binlog_row_metadata=MINIMAL`, the event's names on a FULL one. A cached route may
        // only answer an event whose own names match what it was built from (see `RouteCache`).
        let names = tme.as_ref().and_then(|t| t.names.clone());
        let key = (schema, table);
        if let Some(route) =
            self.route_cache
                .probe(&self.catalog, self.lower_names, &key, names.as_deref())
        {
            self.table_ids.insert(table_id, route);
            return Ok(());
        }
        let nkey = self.norm(&key.0, &key.1);
        let Some(list) = self.routes.get(&nkey).cloned() else {
            self.table_ids.insert(table_id, Route::Ignore);
            return Ok(());
        };
        match ctl(
            &self.gate.control_stalled,
            "reading the columns of the watched table",
            CONTROL_STATEMENT_TIMEOUT,
            self.catalog
                .layout(&mut self.control, &key.0, &key.1, tme.as_ref()),
        )
        .await
        {
            Ok(layout) => {
                self.mismatched.remove(&nkey);
                // The catalog answered the layout: the table is reachable again, so a later
                // failure of this table is a fresh question (see [`CatalogFailures::answered`]).
                // Free while nothing is latched.
                self.catalog_failures.answered(&nkey);
                let triggers: Vec<(String, Arc<Rule>, usize)> = list
                    .iter()
                    .filter_map(|(n, i)| self.rules.get(n).map(|s| (n.clone(), s.rule.clone(), *i)))
                    .collect();
                self.check_columns(&layout, &key.0, &key.1, &triggers);
                // What each trigger may keep running says about its keys, and why the rest are
                // refused (see [`Engine::refuse_binary_keys`]).
                let (triggers, key_hexes) =
                    self.refuse_binary_keys(&layout, &key.0, &key.1, triggers);
                let any_full = triggers.iter().any(|(_, rule, i)| {
                    matches!(rule.triggers[*i].key, Some(KeyTemplate::Full(_)))
                });
                let any_on = Self::watched_kinds(&triggers);
                // The placeholder each bound `binary`-family column of each trigger's `keys_sql`
                // goes out through, decided once for the table: the text does not depend on the
                // row, and the row's bytes travel as hex through `UNHEX(?)` (see
                // [`crate::rows::hex_text`]).
                let hex_keys_sql: Vec<Option<Arc<str>>> = triggers
                    .iter()
                    .map(|(_, rule, ti)| {
                        let t = rule.triggers.get(*ti)?;
                        let ks = t.keys_sql.as_ref()?;
                        let raw = t.def.keys_sql.as_deref()?;
                        let (sql, _) = crate::sql::expand_with(
                            raw,
                            |_| 1,
                            |name| {
                                let col = name.split_once('.').map_or(name, |(_, c)| c);
                                match layout.index(col) {
                                    Some(i) if layout.key_is_hex(i) => lazyview::catalog::HEX_PARAM,
                                    _ => "?",
                                }
                            },
                        );
                        // `None` when nothing needed the placeholder: the statement prepared at
                        // load is then the very text, and is reused as it is.
                        if sql == ks.sql.as_ref() {
                            None
                        } else {
                            Some(Arc::from(sql.as_str()))
                        }
                    })
                    .collect();
                // What each trigger takes from a row image, decided once for the route (see
                // [`TriggerReads`]): an event whose image came up short is judged against it, and a
                // full image — the case the servers that write complete images always give — never
                // looks at these lists.
                let reads = Self::reads_for(&layout, &triggers);
                let w = Arc::new(Watched {
                    layout,
                    table: format!("{}.{}", key.0, key.1),
                    triggers,
                    any_full,
                    any_on,
                    key_hexes,
                    hex_keys_sql,
                    reads,
                });
                // Cached until the rules change (`rebuild_routes` clears this cache), a reset
                // starts (`start_reset` does too), or the layout behind it is dropped:
                // `forget_columns` takes the entry with the catalog entry, and every other
                // catalog invalidation is caught by the generation the entry was stamped with.
                // The probe's identity check is what a stale entry must still fail on its own.
                self.route_cache
                    .insert(nkey, w.clone(), self.catalog.generation());
                self.table_ids.insert(table_id, Route::Watched(w));
                Ok(())
            }
            Err(e) if e.downcast_ref::<LayoutMismatch>().is_some() => {
                self.forget_columns(&key.0, &key.1);
                // The catalog answered — the read came back, and it is the column-count
                // comparison that refused it — so this is an answer for the latch too; the
                // mismatch itself keeps its own once-per-mismatch latch below.
                self.catalog_failures.answered(&nkey);
                // Once per mismatch, not for every transaction read before the DDL.
                if self.mismatched.insert(nkey) {
                    warn!("{e:#}");
                    for (n, _) in list.iter() {
                        self.lose_continuity(n, format!("{e}"));
                    }
                }
                self.table_ids.insert(table_id, Route::Ignore);
                Ok(())
            }
            Err(e) => {
                // The catalog itself failed to answer (a broken control connection, a revoked
                // right, a statement that stalled). Name the table and the error once per
                // (table, kind) — the loop's own WARN of this error names the error and the
                // position, not the table — and hand the error on: the Retry/GiveUp decision is
                // [`on_item_failure`]'s, this latch gates nothing but the line, and the round
                // ends on the error either way (see [`OnFail::Reread`]), so the rows of this
                // transaction are read again rather than passed unmarked.
                self.catalog_failures.report(&nkey, &format!("{e:#}"));
                Err(e)
            }
        }
    }

    /// Drops what is cached about a table's columns, so the layout is read again: a DDL changed the
    /// table, or its layout did not match the binlog. The built route goes with them — a DDL changes
    /// the columns a `Watched` decodes, the generated columns its short images are judged against,
    /// and what each trigger reads.
    fn forget_columns(&mut self, schema: &str, table: &str) {
        self.catalog.invalidate(schema, table);
        let key = self.norm(schema, table);
        self.route_cache.forget(&key);
    }

    /// The load-time half of the mixed-kinds refusal (HEX-3): a rule whose triggers name
    /// keys of both kinds cannot be served by one flush, and the refusal is a fact about the
    /// configuration, not about an event — so it lands in `trigger_error` at load, the way an
    /// uncompilable trigger does: the rule freezes with its position (see [`Engine::add_rule`]
    /// and [`Engine::rebuild_routes`]), reports on `/status`, and marks nothing.
    ///
    /// The answers come from the same catalog read the route takes (cache-first, on the
    /// control connection). A table the read cannot answer says nothing and cannot part in a
    /// refusal — the engine refuses only where it can be correct, never on a guess (the rule
    /// [`Layout::key_unsafe`] follows) — and [`Engine::refuse_binary_keys`] stays as the
    /// backstop for those. A trigger that mixes the kinds inside its own key keeps its
    /// per-trigger route refusal: that is one trigger's fault, not the rule's pairing.
    /// Triggers on the engine's own tables never mark through a route (see [`Engine::route`]),
    /// so they say nothing here either.
    async fn key_kind_refusal(&mut self, rule: &Rule) -> Option<String> {
        let mut kinds: Vec<(u64, String, bool)> = Vec::new();
        let mut layouts: HashMap<(String, String), Option<Arc<Layout>>> = HashMap::new();
        for t in &rule.triggers {
            if t.def.schema == self.cfg.schema && model::is_own_table(&t.def.table) {
                continue;
            }
            let key = (t.def.schema.clone(), t.def.table.clone());
            if !layouts.contains_key(&key) {
                let got = ctl(
                    &self.gate.control_stalled,
                    "reading the columns of a triggered table",
                    CONTROL_STATEMENT_TIMEOUT,
                    self.catalog.layout(&mut self.control, &key.0, &key.1, None),
                )
                .await
                .ok();
                layouts.insert(key.clone(), got);
            }
            let Some(Some(layout)) = layouts.get(&key) else {
                continue;
            };
            // `Ok(None)` marks nothing and `Err` is the trigger's own mixing (refused per
            // trigger at route build); neither joins the pairing.
            if let Ok(Some(kind)) = key_hex_of(t, layout) {
                kinds.push((
                    t.def.id,
                    format!("`{}`.`{}`", t.def.schema, t.def.table),
                    kind,
                ));
            }
        }
        key_kind_clash(&kinds)
    }

    /// Refuses the triggers that cannot name a document with their keys, and returns the ones
    /// that may keep running beside what each of them says its keys are (see [`key_hex_of`]).
    ///
    /// A `binary`-family column — BINARY, VARBINARY or the BLOB family — names its key by the
    /// hex text of its bytes, which is what SQL's `HEX()` returns and what `UNHEX(?)` binds back
    /// (#394 in lazyview, which this follows; [A] and #232 refused these columns outright).
    /// What is left to refuse is what hex cannot answer either:
    ///
    /// * a geometry type or `VECTOR`, whose bytes come over the binlog opaque and do not survive
    ///   the round trip at all — the catalog calls them `Opaque`, and the lossy UTF-8 decode
    ///   turns every impossible byte into U+FFFD, so two rows can share a key and the DELETE of
    ///   one carries the other's (see [`Layout::key_unsafe`]);
    /// * a key that is half such bytes and half text, which no flush can name: one statement
    ///   binds every `:keys` of the batch one way, and the bytes half rendered as text marks
    ///   nothing at all (see [`key_hex_of`]);
    /// * a trigger whose answer differs from another trigger of the SAME rule — on this table, or
    ///   on another one whose route was built first. Both mark into one buffer, and one flush
    ///   binds that buffer's keys one way, so half of them would be bound wrongly: the statement
    ///   would match no row and a DELETE could remove a live row's document. The trigger that
    ///   contradicts the rule's recorded answer is the one refused, so the table that keeps
    ///   marking is always right about its own keys and the other marks nothing (a stale
    ///   document, never a wrong delete).
    ///
    /// Either way the trigger never marks, the way a read the row image cannot give does not (see
    /// [`TriggerReads::unread`]), and the rule carries the reason on `/status`. The
    /// columns a `keys_sql` BINDS are not asked: a `binary`-family parameter is bound as hex
    /// text instead (see [`Watched::hex_keys_sql`]).
    ///
    /// HEX-3 moves the cross-trigger part of this refusal to load time (see
    /// [`Engine::key_kind_refusal`]), where the operator reads it without waiting for a row;
    /// this stays as the backstop for what the load read could not answer.
    fn refuse_binary_keys(
        &mut self,
        layout: &Layout,
        schema: &str,
        table: &str,
        triggers: Vec<(String, Arc<Rule>, usize)>,
    ) -> (Vec<(String, Arc<Rule>, usize)>, Vec<Option<bool>>) {
        let mut kept: Vec<(String, Arc<Rule>, usize)> = Vec::with_capacity(triggers.len());
        let mut kinds: Vec<Option<bool>> = Vec::with_capacity(triggers.len());
        // What the triggers kept so far say, per rule: a rule marks one buffer and one flush
        // binds it one way, so its triggers cannot disagree about how its keys are named.
        let mut on_table: HashMap<String, bool> = HashMap::new();
        // How the refusal names the table the answers are being taken from.
        let fq = format!("`{schema}`.`{table}`");
        for (name, rule, ti) in triggers {
            // `get`, not indexing: a route's trigger index is trusted, and the panic-site gate
            // counts every index of the engine's own code.
            let Some(t) = rule.triggers.get(ti) else {
                kept.push((name, rule, ti));
                kinds.push(None);
                continue;
            };
            let kind = key_hex_of(t, layout);
            // Why this trigger cannot key, if it cannot: what to call the offending thing, what
            // is wrong with it, and the sentence that reports it. `None` = it may keep running.
            let bad = match &kind {
                Err(reason) => Some((
                    "its key".to_string(),
                    reason.clone(),
                    "keep the key to one kind: the bytes alone (a `binary` or `varbinary` \
                     column names itself by its hex text, or a STORED generated column `AS \
                     (HEX(`col`)) STORED` over them does the same), or text alone"
                        .to_string(),
                )),
                Ok(k) => {
                    let kind = *k;
                    // The rule's own answer, from this table's other triggers first and then from
                    // any other table whose route the engine has already built.
                    let clash = key_kind_conflict(&on_table, &self.key_kinds, &name, kind, &fq);
                    if let Some((other, where_)) = clash {
                        let said = |h: bool| {
                            if h {
                                "the hex text of bytes"
                            } else {
                                "text some charset decodes"
                            }
                        };
                        Some((
                            format!("its keys, which are {}", said(kind == Some(true))),
                            format!(
                                "another trigger of the same rule marks keys of the other kind \
                                 ({}) from {where_}",
                                said(other)
                            ),
                            "key both triggers on one kind: the bytes alone, named by their hex \
                             text, or text alone"
                                .to_string(),
                        ))
                    } else {
                        if let Some(a) = kind {
                            on_table.insert(name.clone(), a);
                            self.key_kinds
                                .entry(name.clone())
                                .or_insert((a, fq.clone()));
                        }
                        key_column_reads(t, layout)
                            .into_iter()
                            .find_map(|i| layout.key_unsafe(i).map(|why| (i, why)))
                            .map(|(i, why)| {
                                let col = layout.column_name(i).unwrap_or("?");
                                let ty = layout.column_type(i).unwrap_or("geometry");
                                (
                                    format!("column `{col}` of type `{ty}`"),
                                    why.to_string(),
                                    // The two ways out of a bytes key, in the order a user should
                                    // read them. A STORED generated column projects the bytes
                                    // exactly and is what the row-image probe's own message names
                                    // (see `a_stored_hex_projection_carries_the_key`); where a
                                    // server leaves the generated columns out of its UPDATE and
                                    // DELETE images, a key over such a projection is refused for
                                    // those rows — never read shifted — and the first advice is the
                                    // one that holds everywhere, a column of the table itself.
                                    format!(
                                        "key on a text or number column, or on a STORED \
                                         generated column that projects it, for example \
                                         `AS (HEX(`{col}`)) STORED` and a key over that \
                                         column"
                                    ),
                                )
                            })
                    }
                }
            };
            let Some((what, why, advice)) = bad else {
                kept.push((name, rule, ti));
                kinds.push(kind.unwrap_or(None));
                continue;
            };
            // Refused whether or not it was reported: the key it would mark is wrong either way.
            if self.binary_refusals.insert((name.clone(), t.def.id)) {
                let msg = format!(
                    "rule `{name}` trigger {}: `{schema}`.`{table}` keys on {what} — {why}, so \
                     its key cannot name this row: the row marks nothing and its DELETE can \
                     remove another row's document; lazy-wire-fire refuses the trigger ({advice})",
                    t.def.id
                );
                warn!(rule = %name, "{msg}");
                if let Some(st) = self.rules.get_mut(&name) {
                    st.last_error = Some((msg, crate::time::unix_now_ms()));
                    st.dirty = true;
                }
            }
        }
        (kept, kinds)
    }

    /// Reports (once) trigger columns the table does not have: such a trigger marks nothing.
    fn check_columns(
        &mut self,
        layout: &Layout,
        schema: &str,
        table: &str,
        triggers: &[(String, Arc<Rule>, usize)],
    ) {
        for (name, rule, ti) in triggers {
            let t = &rule.triggers[*ti];
            let mut cols: Vec<&str> = t.def.changed_columns.iter().map(String::as_str).collect();
            if let Some(KeyTemplate::Simple(lines)) = &t.key {
                for seg in lines.iter().flatten() {
                    if let template::Seg::Col(c) = seg {
                        cols.push(c);
                    }
                }
            }
            if let Some(ks) = &t.keys_sql {
                cols.extend(ks.columns.iter().map(String::as_str));
            }
            for c in cols {
                if layout.index(c).is_some()
                    || !self
                        .column_warnings
                        .insert((name.clone(), t.def.id, c.to_string()))
                {
                    continue;
                }
                let msg = format!(
                    "trigger {}: `{schema}`.`{table}` has no column `{c}`; add the column or fix \
                     the trigger reference",
                    t.def.id
                );
                warn!(rule = %name, "{msg}");
                if let Some(st) = self.rules.get_mut(name) {
                    st.last_error = Some((msg, crate::time::unix_now_ms()));
                    st.dirty = true;
                }
            }
        }
    }

    /// What each entry of `triggers` takes from a row image, in the same order (see
    /// [`TriggerReads`]). Built with the route, asked only of an event whose image came up short.
    fn reads_for(layout: &Layout, triggers: &[(String, Arc<Rule>, usize)]) -> Vec<TriggerReads> {
        triggers
            .iter()
            .map(|(_, rule, ti)| {
                rule.triggers
                    .get(*ti)
                    .map_or_else(TriggerReads::blind, |t| TriggerReads::build(t, layout))
            })
            .collect()
    }

    /// The kinds at least one trigger of the table fires on. the union of their `on` flags,
    /// computed once at route time (see [`Watched::watches`]).
    fn watched_kinds(triggers: &[(String, Arc<Rule>, usize)]) -> On {
        let mut on = On::default();
        for (_, rule, i) in triggers {
            let t = &rule.triggers[*i].def.on;
            on.insert |= t.insert;
            on.update |= t.update;
            on.delete |= t.delete;
        }
        on
    }

    /// How the two images of one rows event stand against the table's columns (see [`ImageMap`]).
    ///
    /// The bitmap of the columns an image carries belongs to the event, not to its rows, and the
    /// reader read it once for the whole event: two comparisons of counts for the event when both
    /// images are full, and the pairing work — an allocation or two — only when one of them is not.
    /// An absent image (an insert has no before-image, a delete no after-image) is answered
    /// `Full`: it is never read.
    fn image_maps(w: &Watched, rows: &DecodedRows) -> (ImageMap, ImageMap) {
        (
            rows.before
                .as_ref()
                .map_or(ImageMap::Full, |c| ImageMap::of(&w.layout, c.ordinals())),
            rows.after
                .as_ref()
                .map_or(ImageMap::Full, |c| ImageMap::of(&w.layout, c.ordinals())),
        )
    }

    /// One `Rows` event of a watched table: decode its row images, mark every row's keys for
    /// every trigger that is `on` for this kind, and report the invalid keys. When no trigger
    /// of the table fires on this kind the event is passed over undecoded: every effect of the
    /// per-row path — the transaction's marks, the rows' count, the warnings, the invalid-key
    /// reports — sits behind the `on` check in `row_keys`, so nothing an unwatched kind does
    /// today is lost by skipping it (the hot-path audit's finding 4; `skip_kinds_tests` proves
    /// the skipped state identical to the decoded one, for a decodable and for an undecodable
    /// image alike). The skip costs no safety either: `reader.decoded_rows` decodes against the
    /// TABLE_MAP this transaction's `map_event` already stored and moves no position, its
    /// errors are row-image-vs-table-map mismatches, and the next watched-kind event of this
    /// table decodes against the same map, so a real layout mismatch still surfaces there;
    /// the event's framing (header, size, payload) was checked in `reader.next()` before this
    /// arm, and the server reports a corrupt event when it streams its own binlog. The client
    /// does not verify the event's CRC32 to begin with — `Event::read` (mysql_common) only
    /// stores the trailing checksum and `calc_checksum` runs on write alone — so the skip
    /// forgoes no checksum. The decode comes in as a closure, so a test can see whether it
    /// ran without a binlog reader, and it answers with the reader's own
    /// [`DecodedRows`](lazyview::binlog::DecodedRows): the rows beside the table ordinal of each
    /// image value, which is what [`ImageMap::of`] pairs the images by.
    fn on_rows(
        w: &Watched,
        kind: RowsKind,
        decode: impl FnOnce() -> Result<DecodedRows>,
        ctx: &mut RowCtx<'_>,
    ) -> Result<()> {
        if !w.watches(kind) {
            return Ok(());
        }
        let rows = decode()?;
        // What the event says of its own images: one comparison of an image's value count with the
        // layout's column count, per image of the event. The present-columns bitmap belongs to the
        // event, so every row it holds has the same shape and no row is asked. Full images, which is
        // every event of every server that writes them, cost that comparison and nothing else:
        // `ImageMap::Full` carries no data and the row path reads them as it always did.
        let maps = Self::image_maps(w, &rows);
        let short = !(maps.0.is_full() && maps.1.is_full());
        // The pieces borrowed as one bag, re-borrowed per row, so a row's keys are built with
        // no borrow of the whole engine (see `row_keys`).
        for (before, after) in &rows.rows {
            let mut row = RowCtx {
                marks: &mut *ctx.marks,
                rules: &mut *ctx.rules,
                scratch: &mut *ctx.scratch,
                render_warnings: &mut *ctx.render_warnings,
                invalid_keys: &mut *ctx.invalid_keys,
                invalid: &mut *ctx.invalid,
                lossy: &mut *ctx.lossy,
                lossy_refusals: &mut *ctx.lossy_refusals,
                short: &mut *ctx.short,
                short_refusals: &mut *ctx.short_refusals,
            };
            Self::row_keys(w, kind, before, after, &maps, short, &mut row);
        }
        // A row image the server left short: the rows whose keys could not be read were dropped by
        // `row_keys`, and this is where the rule says why — once per trigger, the way an
        // unreadable key's bytes and a key that cannot be rendered do.
        for (name, trigger, msg) in std::mem::take(&mut *ctx.short) {
            if !ctx.short_refusals.insert((name.clone(), trigger)) {
                continue;
            }
            warn!(rule = %name, "{msg}");
            if let Some(st) = ctx.rules.get_mut(&name) {
                st.last_error = Some((msg, crate::time::unix_now_ms()));
                st.dirty = true;
            }
        }
        // The keys whose bytes no charset could be read as: the row marked nothing under them
        // (see `row_keys`), and this is where that becomes visible — once per trigger, on the
        // rule, the way a key that cannot be rendered is.
        for (name, trigger, column) in std::mem::take(&mut *ctx.lossy) {
            if !ctx.lossy_refusals.insert((name.clone(), trigger)) {
                continue;
            }
            let ty = w
                .layout
                .index(&column)
                .and_then(|i| w.layout.column_type(i))
                .unwrap_or("?");
            let msg = format!(
                "trigger {trigger}: `{}`.`{column}` of type `{ty}` holds bytes its charset does \
                 not make text of, so its key came out through the decoder's replacement \
                 character: lazy-wire-fire marks no key it cannot read, and neither a lookup, a \
                 document nor a delete goes out for such a row (key on a column in a charset \
                 lazy-wire-fire decodes — utf8mb4 or latin1 — or on a plain column the \
                 application keeps, for example `{column}_hex CHAR(64)` written as \
                 HEX(`{column}`))",
                w.table
            );
            warn!(rule = %name, "{msg}");
            if let Some(st) = ctx.rules.get_mut(&name) {
                st.last_error = Some((msg, crate::time::unix_now_ms()));
                st.dirty = true;
            }
        }
        for (name, trigger, source) in std::mem::take(&mut *ctx.invalid) {
            *ctx.invalid_keys += 1;
            let msg = format!(
                "trigger {trigger}: {source} holds control characters and is ignored; use a one-line text key or repair the key template"
            );
            if *ctx.invalid_keys <= 10 || (*ctx.invalid_keys).is_multiple_of(1000) {
                warn!(rule = %name, "{msg}");
            }
            if let Some(st) = ctx.rules.get_mut(&name) {
                st.last_error = Some((msg, crate::time::unix_now_ms()));
                st.dirty = true;
            }
        }
        Ok(())
    }

    /// The rules a write of `lazy_wire_fire_rule` names as asking for a reset: the `name` of
    /// each updated row whose `reset_requested` stands different in the after-image than in the
    /// before. Only an `UPDATE` row event can be a request — an insert brings a rule in (whose
    /// first walk its own start does), a delete takes one away, and a write that changed nothing
    /// makes no row event at all in ROW format. The column is the operator's stamp (`DATETIME(6)`,
    /// "asked at"), so it is its CHANGE that asks, not its value: a leftover stamp nobody touched
    /// names nothing here, and one the operator wrote again is a new request like the first.
    ///
    /// Both columns sit at their [`model::RULE_COLS`] positions (the engine created this table),
    /// and only an image with exactly that many columns is read; a table map that names its own
    /// columns (`binlog_row_metadata=FULL`) must agree with those positions, since a table the
    /// operator built by hand could order its columns otherwise.
    fn requested_rules(
        reader: &BinlogReader,
        table_id: u64,
        kind: RowsKind,
        event: &Event,
    ) -> Vec<String> {
        let mut out = Vec::new();
        if !matches!(kind, RowsKind::Update) {
            return out;
        }
        let Some(name_i) = model::RULE_COLS.iter().position(|c| *c == "name") else {
            return out;
        };
        let Some(flag_i) = model::RULE_COLS
            .iter()
            .position(|c| *c == "reset_requested")
        else {
            return out;
        };
        let Ok(rows) = reader.decoded_rows(table_id, event) else {
            return out;
        };
        // The two columns checked by name as well as by position, against the table map these rows
        // were decoded under (lazyview #612: the rows carry their own map, so a later TABLE_MAP — a
        // rotation's, an ALTER's — cannot be what is checked here). Where the server logs no names
        // there is nothing to check them against and the positions stand alone, which is the
        // `binlog_row_metadata=MINIMAL` path.
        let names = rows
            .after
            .as_ref()
            .or(rows.before.as_ref())
            .and_then(|c| table_map_names(c.map().table_map()));
        if let Some(names) = names {
            if names.get(name_i).map(String::as_str) != Some("name")
                || names.get(flag_i).map(String::as_str) != Some("reset_requested")
            {
                return out;
            }
        }
        for (before, after) in rows.rows {
            // An update event carries both images; one missing says nothing about a change.
            let (Some(before), Some(after)) = (before, after) else {
                continue;
            };
            if before.len() != model::RULE_COLS.len() || after.len() != model::RULE_COLS.len() {
                return out;
            }
            if before.as_ref(flag_i) == after.as_ref(flag_i) {
                continue;
            }
            if let Some(BinlogValue::Value(My::Bytes(b))) = after.as_ref(name_i) {
                out.push(String::from_utf8_lossy(b).into_owned());
            }
        }
        out
    }

    /// One row of a watched table: every trigger that is `on` for this kind marks the row's
    /// images — its keys located in the rule's buffer, its `keys_sql` query kept for the flush.
    /// The engine's pieces come in [`RowCtx`], borrowed rather than through `self`, so a test
    /// can feed a row without an engine; a row of a table whose triggers use Simple keys costs
    /// no allocation at all (`KeyScratch` holds the key text, the images are an array, and row
    /// objects exist only for a table with a Full-key trigger).
    ///
    /// `maps` says where each image holds each column's value (see [`ImageMap`]) and `short`
    /// whether either of them came up short at all: a full pair reads exactly as it always did and
    /// asks nothing of [`TriggerReads`], and a short one drops the rows whose keys it cannot read
    /// (see [`TriggerReads::unread`]) rather than build them from shifted values.
    fn row_keys(
        w: &Watched,
        kind: RowsKind,
        before: &Option<BinlogRow>,
        after: &Option<BinlogRow>,
        maps: &(ImageMap, ImageMap),
        short: bool,
        ctx: &mut RowCtx<'_>,
    ) {
        let op = match kind {
            RowsKind::Insert => key::Op::Insert,
            RowsKind::Update => key::Op::Update,
            RowsKind::Delete => key::Op::Delete,
        };
        // Both images at hand, the unused slot `None` (an insert or a delete has one): an
        // array, so a row costs no `Vec`. Each is read through its own map, which is the engine's
        // answer to what the event says it holds.
        let images: [Option<Image>; 2] = match kind {
            RowsKind::Insert => [after.as_ref().map(|r| Image::new(r, &maps.1)), None],
            RowsKind::Delete => [before.as_ref().map(|r| Image::new(r, &maps.0)), None],
            RowsKind::Update => [
                before.as_ref().map(|r| Image::new(r, &maps.0)),
                after.as_ref().map(|r| Image::new(r, &maps.1)),
            ],
        };
        // The images as objects, which only a Full key reads: allocated for a table that has a
        // Full-key trigger and never for one that has none (see `Watched::any_full`). One
        // rendering per image (see [`Layout::value`]), cached beside it: a hex key and a text
        // key of two rules now read the very same object.
        let mut objects: Option<[Option<Value>; 2]> = w.any_full.then(|| [None, None]);
        let RowCtx {
            marks,
            rules,
            scratch,
            render_warnings,
            invalid,
            lossy,
            short: short_rows,
            ..
        } = ctx;
        for (pos, (name, rule, ti)) in w.triggers.iter().enumerate() {
            let t = &rule.triggers[*ti];
            // How this trigger's keys name themselves: the hex text of bytes, text, or nothing at
            // all (see [`Watched::key_hexes`]). It decides only how the flush binds them.
            let key_kind = w.key_hexes.get(pos).copied().flatten();
            let on = match kind {
                RowsKind::Insert => t.def.on.insert,
                RowsKind::Update => t.def.on.update,
                RowsKind::Delete => t.def.on.delete,
            };
            if !on {
                continue;
            }
            // A row image the server left short: the trigger that reads a column of it the image
            // does not carry marks NOTHING for this row — no key, no bound query, no delete — and
            // says so once on the rule. A value read out of the wrong slot would mark a key that
            // names no row, and its DELETE could remove another row's document; the row the server
            // did describe is left alone, which is what `short` decided for the whole event.
            if short {
                let reads = w.reads.get(pos);
                // A route without a read list for this trigger refuses the row: it is the shape
                // `route` always builds, so its absence means a `Watched` nobody built, and the
                // safe answer to an image this build cannot account for is the row dropped.
                let refused = reads
                    .map(|r| r.unread(&images))
                    .unwrap_or(Some(ShortRead::WholeRow));
                if let Some(read) = refused {
                    let col = match &read {
                        ShortRead::Col(i) => w.layout.column_name(*i).unwrap_or("?").to_string(),
                        ShortRead::WholeRow => String::new(),
                    };
                    let what = match &read {
                        ShortRead::Col(_) => format!("reads `{col}`"),
                        ShortRead::WholeRow => "renders the whole row, so it may read any of its \
                                                columns"
                            .to_string(),
                    };
                    // Which shortness this is, from the maps the event itself answered. A paired
                    // image leaves out exactly the table's generated columns, so the sentence can
                    // name one and say how to get the row back. A `Blind` image leaves out
                    // something else — a `binlog_row_image=MINIMAL` subset, a partial update's
                    // changed columns, a table map that no longer matches the layout — and naming a
                    // generated column for it would be a guess, which is the one thing this path
                    // never does.
                    let blind =
                        matches!(maps.0, ImageMap::Blind) || matches!(maps.1, ImageMap::Blind);
                    let msg = if blind {
                        format!(
                            "trigger {}: `{}` {what}; this server's row images of this table came \
                             up short — they hold fewer values than the table has columns, and \
                             their own bitmap leaves out columns other than the generated columns \
                             this table was told of, and so no value of this row can be read as \
                             the column it stands in — so lazy-wire-fire reads nothing of this row \
                             and marks nothing for it: no key, no `keys_sql` lookup and no delete \
                             goes out (write the whole row in its images, and the row is readable \
                             again)",
                            t.def.id, w.table,
                        )
                    } else {
                        let gen = w
                            .layout
                            .generated()
                            .map(|g| g.first.clone())
                            .unwrap_or_default();
                        format!(
                            "trigger {}: `{}` {what}; this server's row images of this table came \
                             up short — they hold fewer values than the table has columns, and the \
                             generated column `{gen}` (VIRTUAL or STORED) is what they leave out \
                             — so lazy-wire-fire cannot read that column of this row and marks \
                             nothing for it: no key, no `keys_sql` lookup and no delete goes out \
                             (move `{gen}` after every column this trigger reads, and the row is \
                             readable again)",
                            t.def.id, w.table,
                        )
                    };
                    short_rows.push((name.clone(), t.def.id, msg));
                    continue;
                }
            }
            if kind == RowsKind::Update && !t.def.changed_columns.is_empty() {
                let (Some(b), Some(a)) = (
                    images.first().and_then(Option::as_ref),
                    images.get(1).and_then(Option::as_ref),
                ) else {
                    continue;
                };
                let changed = t
                    .def
                    .changed_columns
                    .iter()
                    .any(|c| match w.layout.index(c) {
                        Some(i) => b.changed(a, &w.layout, i),
                        None => true,
                    });
                if !changed {
                    continue;
                }
            }
            // The rule's name is cloned only for the transaction's first row that marks it.
            if marks.get_mut(name.as_str()).is_none() {
                marks.insert(name.clone(), Marks::default());
            }
            let marks = marks
                .get_mut(name.as_str())
                .expect("inserted just above if it was missing");
            marks.rows += 1;
            // The trigger's own answer, carried to the flush that fires these keys: it binds the
            // rule's `:keys` the way this route names them (see [`Marks::keys_hex`]). A trigger
            // that marked keys without naming them leaves the answer the other trigger of this
            // rule gave.
            if key_kind.is_some() {
                marks.keys_hex = key_kind;
            }
            for (ii, image) in images.iter().enumerate() {
                let Some(img) = image.as_ref() else {
                    continue;
                };
                match &t.key {
                    Some(KeyTemplate::Simple(lines)) => {
                        'line: for line in lines {
                            let k = scratch.begin();
                            for seg in line {
                                match seg {
                                    template::Seg::Lit(s) => k.push_str(s),
                                    template::Seg::Col(c) => {
                                        let Some(i) = w.layout.index(c) else {
                                            continue 'line;
                                        };
                                        // The column's one rendering: the bytes of a
                                        // `binary`-family key arrive as the hex text of
                                        // them, like everywhere else they surface (see
                                        // [`Layout::value`]).
                                        let v = img.value(&w.layout, i);
                                        if v.is_null() {
                                            continue 'line;
                                        }
                                        // The decode-point guard: bytes no charset can be read
                                        // as text make a key that does not describe this row —
                                        // it would mark nothing and its DELETE could carry
                                        // another row's key. Such a line marks nothing at all
                                        // (see [`Layout::key_is_lossy`]).
                                        if img.key_is_lossy(&w.layout, i, &v) {
                                            lossy.push((name.clone(), t.def.id, c.clone()));
                                            continue 'line;
                                        }
                                        template::push_text(&v, k);
                                    }
                                }
                            }
                            let k = k.trim();
                            if template::valid_key(k) {
                                let (s, key) =
                                    rules.get_mut(name).expect("present").buffer.locate(k);
                                marks.ids.insert(s, key);
                            } else if !k.is_empty() {
                                invalid.push((name.clone(), t.def.id, invalid_key_source(line)));
                            }
                        }
                    }
                    Some(KeyTemplate::Full(lines)) => {
                        let objs = objects
                            .as_mut()
                            .expect("a Full-key trigger means the table has objects");
                        // The row's object: every column in its one rendering, so a
                        // `binary`-family column reaches the template as the hex text of
                        // its bytes, the same text its key carries (see [`Layout::value`]).
                        let obj = objs[ii]
                            .get_or_insert_with(|| img.object(&w.layout))
                            .clone();
                        // The row's context, built rather than serialised: `json!` of a
                        // `Value` deep-copies it, so this one object — owned once by the
                        // cache above, and read again by the pass that follows — was copied
                        // three more times to fill three roots that all hold it. Built by
                        // hand it is copied twice and moved into the third (the hot-path
                        // audit's finding 8, the row's own object).
                        let mut ctx = Map::new();
                        ctx.insert("old".into(), obj.clone());
                        ctx.insert("new".into(), obj.clone());
                        ctx.insert("row".into(), obj);
                        ctx.insert("op".into(), Value::String(op_text(op).into()));
                        ctx.insert("table".into(), Value::String(w.table.clone()));
                        let ctx = Value::Object(ctx);
                        for tpl in lines {
                            match rule.templates.render(tpl, ctx.clone()) {
                                Ok(s) => {
                                    let k = s.trim();
                                    // A rendered key holding a replacement character may hold
                                    // the decoder's own: the columns the template names are
                                    // asked, but only now — a key without one is never looked
                                    // at (see [`Layout::key_is_lossy`]).
                                    if k.contains(char::REPLACEMENT_CHARACTER) {
                                        // Asked of the rendering the key itself uses: a hex
                                        // column holds the hex of the row's bytes and no
                                        // decoder's character, so it is never the one at fault
                                        // (see [`Layout::value`] and [`Layout::key_is_lossy`]).
                                        let bad = key_column_reads(t, &w.layout)
                                            .into_iter()
                                            .find(|&i| {
                                                let v = img.value(&w.layout, i);
                                                img.key_is_lossy(&w.layout, i, &v)
                                            })
                                            .and_then(|i| w.layout.column_name(i))
                                            .map(str::to_string);
                                        if let Some(col) = bad {
                                            lossy.push((name.clone(), t.def.id, col));
                                            continue;
                                        }
                                    }
                                    if template::valid_key(k) {
                                        let (s2, key) =
                                            rules.get_mut(name).expect("present").buffer.locate(k);
                                        marks.ids.insert(s2, key);
                                    } else if !k.is_empty() {
                                        invalid.push((
                                            name.clone(),
                                            t.def.id,
                                            "the rendered key template".to_string(),
                                        ));
                                    }
                                }
                                Err(e) => {
                                    // Reported on the rule, so a key that cannot be rendered
                                    // does not pass unnoticed.
                                    **render_warnings += 1;
                                    if **render_warnings <= 10
                                        || (**render_warnings).is_multiple_of(1000)
                                    {
                                        warn!(rule = %name, "trigger {} key: {e:#}", t.def.id);
                                    }
                                    if let Some(st) = rules.get_mut(name) {
                                        st.last_error = Some((
                                            format!("trigger {} key: {e:#}", t.def.id),
                                            crate::time::unix_now_ms(),
                                        ));
                                        st.dirty = true;
                                    }
                                }
                            }
                        }
                    }
                    None => {}
                }
                if let Some(ks) = &t.keys_sql {
                    // The bound values are the row's decoded text: one of them made of
                    // replacement characters would answer the user's statement with another
                    // row's `_key`, so the query does not go out at all. The bytes of a
                    // `binary`-family column are the exception: they go out as their hex text
                    // through the `UNHEX(?)` placeholder this route gave the statement (see
                    // [`Watched::hex_keys_sql`]), which is the same value the server compares,
                    // with no character set to shorten or mangle it on the way (#394).
                    let hex_sql = w.hex_keys_sql.get(pos).and_then(|o| o.clone());
                    let mut params = Vec::with_capacity(ks.columns.len());
                    let mut bad = None;
                    for c in &ks.columns {
                        match w.layout.index(c) {
                            Some(i) => {
                                // The column's one rendering: a `binary`-family column's
                                // param is its hex text, which is what the `UNHEX(?)`
                                // above compares (see [`Layout::value`]).
                                let v = img.value(&w.layout, i);
                                if img.key_is_lossy(&w.layout, i, &v) {
                                    bad = Some(c.clone());
                                    break;
                                }
                                params.push(v);
                            }
                            None => params.push(Value::Null),
                        }
                    }
                    if let Some(col) = bad {
                        lossy.push((name.clone(), t.def.id, col));
                        continue;
                    }
                    let q = KeyQuery {
                        trigger: t.def.id,
                        additional_triggers: Vec::new(),
                        sql: hex_sql.clone().unwrap_or_else(|| ks.sql.clone()),
                        params,
                    };
                    merge_query(&mut marks.queries, q.id(), q);
                }
            }
        }
    }
    /// Applies one committed transaction's marks (it ended at `end` and began after `since`).
    fn apply(&mut self, marks: HashMap<String, Marks>, end: &Position, since: &Position) {
        let now = Instant::now();
        let ts = self.last_event_ts;
        let mut requested: Vec<String> = Vec::new();
        let Engine {
            rules,
            buffered_keys,
            ..
        } = self;
        for (name, m) in marks {
            let Some(st) = rules.get_mut(&name) else {
                continue;
            };
            if st.skip_until.as_ref().is_some_and(|s| end <= s) {
                continue;
            }
            // The rule's own row changed `reset_requested` in this transaction. The same gate
            // that keeps a replay from marking a key twice keeps a request from being served
            // twice, so it is collected here and served below — a request whose keys the gate
            // skipped is skipped too, which is the point.
            if m.request {
                requested.push(name.clone());
            }
            st.counters.events += m.rows;
            if m.ids.is_empty() && m.queries.is_empty() {
                continue;
            }
            // The keys of this batch name themselves as the trigger that marked them does, and
            // the flush binds the rule's `:keys` accordingly (see [`Buffer::keys_hex`]). A
            // transaction whose triggers named none of them leaves the answer the buffer has:
            // `refuse_binary_keys` left no two triggers of this rule disagreeing, so the last
            // answer is the answer for every key in the buffer.
            if let Some(hex) = m.keys_hex {
                st.buffer.keys_hex = hex;
            }
            // The newest release of this buffer: what the flush fences on.
            st.buffer.core.released(end);
            if let Some(t) = st.reset.as_mut().and_then(|r| r.touched.as_mut()) {
                t.extend(text_set(
                    st.buffer
                        .keys
                        .render(m.ids.as_map())
                        .iter()
                        .map(String::as_str),
                ));
            }
            for (s, set) in m.ids.into_pairs() {
                for v in set.ints.to_sorted_vec() {
                    st.buffer.mark(s, key::Key::Int(v), since);
                }
                for t in set.keys {
                    st.buffer.mark(s, key::Key::Tuple(t), since);
                }
            }
            for (id, q) in m.queries.into_iter() {
                st.buffer.add_query(id, q, since);
            }
            // The old `hold` kept the MINIMUM of the positions it was given. `mark` and
            // `item` pin the origin only when there is none, and marks do not all arrive in
            // binlog order: an XA's rows are applied at its COMMIT with the XA's START as
            // `since`, which is older than everything marked between PREPARE and COMMIT.
            // So lower the floor here (retried ids re-pin themselves in `done`).
            st.buffer.core.pin(since);
            st.buffer.hold_ts(ts);
            st.buffer.first.get_or_insert(now);
            st.buffer.last = Some(now);
            // #282: this transaction's keys have now entered the buffer, which is what the
            // reader's backpressure check reads.
            sync_buffered(st, buffered_keys);
        }
        // Outside the loop: serving one rule's request can start its run, which wants the
        // engine, not one borrowed rule state.
        for name in requested {
            self.serve_request(&name);
        }
    }

    fn on_statement(&mut self, schema: &str, query: &str, pos: &Position) {
        if let Some(((cs, ct), (os, ot))) = crate::sql::table_like(query, schema) {
            if self.shadows.len() < MAX_SHADOWS {
                let copy = self.norm(&cs, &ct);
                let original = self.norm(&os, &ot);
                self.shadows.insert(copy, original);
            }
        }
        // An online schema change ends by swapping its copy in, in one RENAME (`t TO old,
        // copy TO t`). The copy was created LIKE `t` and filled through row events, so it holds
        // the same rows: the rules of `t` keep their continuity.
        let pairs: Vec<_> = crate::sql::renames(query, schema)
            .into_iter()
            .map(|((fs, ft), (ts, tt))| (self.norm(&fs, &ft), self.norm(&ts, &tt)))
            .collect();
        let mut kept: HashSet<(String, String)> = HashSet::new();
        for (k, (from, to)) in pairs.iter().enumerate() {
            let moved_away = pairs[..k].iter().any(|(f, _)| f == to);
            if moved_away && self.shadows.get(from) == Some(to) {
                info!(
                    "`{}`.`{}` was swapped for `{}`.`{}`, a copy created LIKE it (an online schema change): continuity kept",
                    to.0, to.1, from.0, from.1
                );
                kept.insert(to.clone());
            }
        }
        let mut reset: HashSet<String> = HashSet::new();
        for (s, t, effect) in crate::sql::ddl_tables(query, schema) {
            self.forget_columns(&s, &t);
            if s == self.cfg.schema && (model::is_config_table(&t) || t == "*") {
                self.config_dirty.get_or_insert_with(Instant::now);
            }
            if effect != crate::sql::DdlEffect::Replace {
                continue;
            }
            let (ns, nt) = self.norm(&s, &t);
            // Renamed or dropped: no longer a copy waiting to be swapped in.
            self.shadows.remove(&(ns.clone(), nt.clone()));
            if kept.contains(&(ns.clone(), nt.clone())) {
                continue;
            }
            // A table named twice (`t TO old, new TO t`) resets its rules once.
            let hit: Vec<String> = self
                .routes
                .iter()
                .filter(|((rs, rt), _)| *rs == ns && (nt == "*" || *rt == nt))
                .flat_map(|(_, v)| v.iter().map(|(n, _)| n.clone()))
                .filter(|n| reset.insert(n.clone()))
                .collect::<IndexSet<_>>()
                .into_iter()
                .collect();
            for n in hit {
                self.lose_continuity(
                    &n,
                    format!(
                        "`{s}`.`{t}` was replaced without row events ({})",
                        first_words(query)
                    ),
                );
            }
        }
        self.note_statement_dml(schema, query, pos);
    }

    /// DML that arrived as a statement-format QUERY event: with `binlog_format=ROW` a QUERY
    /// event carries DDL and administrative statements only, so an `INSERT` / `REPLACE` /
    /// `UPDATE` / `DELETE` here was logged in statement format by the executing session (that
    /// session's own doing, not the engine's). Its rows are not in the stream, so the rules that
    /// read the table missed this change and their targets are wrong until they are rebuilt: the
    /// WARN is what tells the operator. One line per (schema, table) per
    /// [`STMT_DML_LOG_INTERVAL`] with the count of the events folded into it, and never the
    /// statement text — in statement format it carries the row values, and lazywf logs nothing
    /// secret. Row events never reach the caller's arm, so they pay nothing for this check; the
    /// rare statement event pays a token scan and one map entry.
    fn note_statement_dml(&mut self, schema: &str, query: &str, pos: &Position) {
        let Some(d) = crate::sql::statement_dml(query, schema) else {
            return;
        };
        self.stmt_dml_ignored += 1;
        if let Some(m) = &self.metrics {
            m.statement_event_ignored();
        }
        let key = self.norm(&d.schema, &d.table);
        let now = Instant::now();
        let Self {
            stmt_dml_last,
            stmt_dml_capped,
            ..
        } = self;
        let Some(slot) = stmt_dml_slot(stmt_dml_last, key, stmt_dml_capped) else {
            return;
        };
        let Some(count) = stmt_dml_gate(slot, now) else {
            return; // folded into the next line for this table
        };
        warn_statement_dml(&d, pos, count);
    }

    // ---- scheduling ---------------------------------------------------------------------

    /// The four cadences a turn of the loop is built on, read once so that [`Engine::next_wakeup`]
    /// (the instant to sleep to) and the loop's guard (the work to do on waking, [`loop_is_owed`])
    /// cannot end up naming different fields — the pair the table in `status_tick_tests` holds
    /// together.
    fn cadences(&self) -> LoopCadences {
        LoopCadences {
            next_publish: self.next_publish,
            next_control_try: self.next_control_try,
            next_poll: self.next_poll,
            config_dirty: self.config_dirty,
        }
    }

    fn next_wakeup(&self) -> Instant {
        let now = Instant::now();
        let mut t = now + Duration::from_secs(3600);
        // The tick's cadences are one function's answer — the figures, the bounded heal attempt
        // while the gate is parked, and outside a transaction the config poll and the reload it
        // found — and the loop's own guard asks the same fields with [`loop_is_owed`], so a wake
        // chosen here always has work when it lands (the table in `status_tick_tests` is both
        // directions of that). What this used to be outside a transaction was
        // `last_persist + status_every` — a *write*'s timestamp, so while the gate was parked and no
        // write was ever owed the instant sat in the past and the loop woke on the 5 ms floor below,
        // beating through the outage without ever running the tick that would have published the
        // figures.
        t = t.min(next_tick_wake(
            now,
            self.in_txn,
            self.gate.parked(),
            &self.cadences(),
        ));
        for st in self.rules.values() {
            let blocked = st.backoff.blocked(now).max(
                self.target_backoff
                    .get(&st.rule.def.target)
                    .and_then(|b| b.blocked(now)),
            );
            if st.lane.is_none() {
                if let Some(due) = st.buffer.due(st.rule.def.debounce, st.rule.def.max_delay) {
                    t = t.min(blocked.map_or(due, |b| b.max(due)));
                }
            }
            if let Some(r) = &st.reset {
                if let Some(b) = r.backoff.blocked(now) {
                    t = t.min(b);
                }
            }
        }
        t.max(now + Duration::from_millis(5))
    }

    /// Starts what is due this turn — the flush of each rule whose lane is free and whose buffer is
    /// due, and the one re-run each requested reset still owes — and reports whether it started at
    /// least one of them. The caller ends the reader's batch on a `true` (see the read loop): a run
    /// that starts now is what the events read so far are waiting for, which is the unit the
    /// reader's batch span means. `false` is the common turn: nothing started, nothing to
    /// close.
    fn schedule(&mut self) -> bool {
        let now = Instant::now();
        // Borrowed as pieces: the reset of one rule is driven with its own state, so iterating
        // the rules needs no clone of a name. A rule can fire a flush instead, which takes the
        // engine, so its name is collected there — the usual iteration has no such rule.
        let Engine {
            rules,
            target_backoff,
            env,
            tx,
            ..
        } = self;
        let mut due: Vec<String> = Vec::new();
        let again: Vec<String> = rules
            .iter()
            .filter(|(_, st)| st.reset_again && st.reset.is_none())
            .map(|(n, _)| n.clone())
            .collect();
        let again_started = !again.is_empty();
        for (name, st) in rules.iter_mut() {
            if st.reset_again && st.reset.is_none() {
                // The one run this request buys (see `serve_request`): taken here, so the walk
                // the request asks for starts on the tick after the run before it finished —
                // and starts once, whatever else this tick has to do.
                st.reset_again = false;
            }
            let target_blocked = target_backoff
                .get(&st.rule.def.target)
                .and_then(|b| b.blocked(now))
                .is_some();
            let lane_free =
                st.lane.is_none() && st.backoff.blocked(now).is_none() && !target_blocked;
            let fire = lane_free
                && matches!(
                    st.buffer.due(st.rule.def.debounce, st.rule.def.max_delay),
                    Some(at) if at <= now
                );
            if fire {
                due.push(name.clone());
            } else {
                Self::drive_reset(st, env, tx, name, now, lane_free);
            }
        }
        for name in again {
            self.start_reset(&name, REQUESTED_RESET_AGAIN.to_string());
        }
        // No rule driven above can have taken the lane of one of these: a reset touches its own
        // rule only, so each of these is still free and due, as checked just now.
        let started = again_started || !due.is_empty();
        for name in due {
            self.spawn_flush(&name);
        }
        started
    }

    fn spawn_flush(&mut self, name: &str) {
        let spec = FenceSpec {
            gtid: self.last_gtid.clone(),
            pos: self.boundary.clone(),
        };
        let (env, tx) = (self.env.clone(), self.tx.clone());
        // Whether the control plane is trusted AND the lock confirmed at the instant the job is
        // spawned — the cheap before-the-fence early-out (see `flush_job`'s first arm). It is only
        // a snapshot: a control failure or an unconfirmed lock that begins afterwards used to be
        // outrun by that one flush (the fence rides a pool connection and answers regardless). To
        // close that window the job also carries the shared `FireGate` and re-reads it at the last
        // point before it sends (E-2, see `flush_job`'s send arm). `lock_confirmed` and the gate
        // read the same two facts now; the bool just lets a flush spawned already-parked skip the
        // fence entirely.
        let lock_confirmed = !self.gate.parked();
        let gate = Arc::clone(&self.gate);
        let Engine {
            rules,
            buffered_keys,
            ..
        } = self;
        let st = rules.get_mut(name).expect("present");
        let buf = &mut st.buffer;
        // The whole buffer in one generation, taken at once (unbounded, as always).
        // `schedule` calls this only when the buffer is due (so it is not empty) and the
        // lane is free (so no generation is in flight, see the report); a scheduling slip
        // must still not take the engine down: skipping one tick costs nothing.
        if !buf.core.begin() {
            let reason = if buf.core.in_flight() {
                "a generation is already in flight; wait for it to finish"
            } else if buf.is_empty() {
                "no buffered changes; wait for the next change"
            } else {
                "the buffer could not begin; retry on the next change"
            };
            warn!(rule = %name, "flush skipped: {reason}");
            // #282: `begin` is all-or-nothing, so nothing moved here; the sync keeps the
            // cached share honest with the buffer on this path too (a no-op when it is).
            sync_buffered(st, buffered_keys);
            return;
        }
        // `begin` moved the non-empty pending sets into the generation, so this cannot be
        // `None` (that would mean `begin` took pending ids and the generation lost them).
        let taken = buf
            .core
            .take(usize::MAX, usize::MAX)
            .expect("begin moved the pending ids into the generation");
        let maps: BTreeMap<key::SpaceId, buffer::IdSet> = taken.ids.into_iter().collect();
        // The flush's own key list, in one copy: the job reads it, and the armed fallback
        // below reads it too (the audit's finding 11, the keys half — see `fire_keys`).
        let keys = Arc::new(buf.keys.render(&maps));
        // How this generation's keys name themselves (see [`Buffer::keys_hex`]): taken with the
        // keys themselves, so the job binds the rule's `:keys` the way they were marked.
        let keys_hex = buf.keys_hex;
        // Shared with the job (which reads the payloads to resolve `keys_sql`) and with the
        // lane (which puts them back if the flush fails): one copy of every parameter set for
        // the whole flush instead of a deep clone of it here.
        let queries = Arc::new(buf.take_query_payloads(taken.items));
        // Only the keys with strikes are remembered (to clear them once confirmed).
        let struck = if st.strikes.is_empty() {
            Vec::new()
        } else {
            keys.iter()
                .filter(|k| st.strikes.contains_key(*k))
                .cloned()
                .collect()
        };
        st.lane = Some(Lane::Flush {
            since_ts: buf.since_ts,
            first: buf.first,
            struck,
            queries: Arc::clone(&queries),
        });
        buf.since_ts = 0;
        buf.first = None;
        buf.last = None;
        // #282: `begin` moved everything pending into the generation this line pair just
        // took, so the buffer is empty: the engine total loses this rule's whole share,
        // which is what can take a paused reader back below the resume mark.
        sync_buffered(st, buffered_keys);
        let (rule, incarnation, name) = (st.rule.clone(), st.incarnation, name.to_string());
        // The panic fallback, built only if the task dies: an armed `Outcome` here would
        // copy every key on every flush, including the ones that go out well. The job owns
        // the list, so the fallback holds another handle to the same one.
        let armed = Arc::clone(&keys);
        let failed = move || Outcome::Flush {
            fired: Fired::failed((*armed).clone()),
            keep_queries: true,
            resolved: Vec::new(),
        };
        let mrule = st.mrule.clone();
        spawn_job(tx, name, incarnation, failed, async move {
            let start = Instant::now();
            let out = flush_job(
                &env,
                &rule,
                spec,
                keys,
                &queries,
                keys_hex,
                lock_confirmed,
                gate,
            )
            .await;
            // The flush duration is the job's own wall time (fence + resolve + fire); recorded
            // through the pre-resolved handle: one bucket bump, no name to the registry.
            if let Some(m) = &mrule {
                m.observe_flush(start.elapsed());
            }
            out
        });
    }

    /// Starts the next job of a rule's reset, if one can run now.
    /// Drives one rule's reset steps. Takes the rule's state rather than the engine, so
    /// `schedule` can drive every rule without cloning its name; `lane_free`: no flush of this
    /// rule is in flight (a step that sends takes the rule's lane, the one a flush uses too).
    fn drive_reset(
        st: &mut RuleState,
        env: &Arc<Env>,
        tx: &mpsc::UnboundedSender<Done>,
        name: &str,
        now: Instant,
        lane_free: bool,
    ) {
        let Some(run) = st.reset.as_mut() else { return };
        if st.prep || run.backoff.blocked(now).is_some() || st.rule.error.is_some() {
            return;
        }
        let (env, tx) = (Arc::clone(env), Clone::clone(tx));
        let rule = st.rule.clone();
        let (incarnation, rid) = (st.incarnation, run.id);
        let rname = name.to_string();
        let steps = rule.def.reset_steps.len();
        // The line a running step writes carries a digest of the rule it was walked under,
        // so only that same def lets a restart skip the finished steps (see
        // [`saved_reset_run`]).
        let fp = format!("fp{}", fingerprint_digest(&rule.fingerprint));
        loop {
            if run.step >= steps {
                info!(rule = %name, "reset steps done ({})", run.reason);
                st.reset = None;
                st.reset_state = format!("done: {}", crate::time::iso(crate::time::unix_now()));
                st.dirty = true;
                return;
            }
            let i = run.step;
            let step = &rule.def.reset_steps[i];
            st.reset_state = format!(
                "running: step {}/{} {} {}: {}",
                i + 1,
                steps,
                fp,
                step.name,
                run.reason
            );
            let batch = match rule.def.fire_per {
                model::FirePer::Key => 100,
                model::FirePer::Batch => rule.def.batch_max_keys.unwrap_or(1000).min(10_000),
            };
            match &mut run.phase {
                Phase::Waiting => return,
                Phase::Start => match &step.kind {
                    StepKind::Once => {
                        if !lane_free {
                            return;
                        }
                        run.phase = Phase::Waiting;
                        st.lane = Some(Lane::Reset);
                        let (rule, tx, rname) = (rule.clone(), tx.clone(), rname.clone());
                        let failed = Outcome::Reset {
                            run: rid,
                            fired: Fired::failed(Vec::new()),
                        };
                        let failed = move || failed;
                        spawn_job(tx.clone(), rname.clone(), incarnation, failed, async move {
                            let reset = json!({"step": rule.def.reset_steps[i].name, "keys": []});
                            let fired =
                                action::fire_once(&rule, &rule::step_template(i), reset).await;
                            Outcome::Reset { run: rid, fired }
                        });
                        return;
                    }
                    StepKind::Snapshot => {
                        run.phase = Phase::Waiting;
                        st.prep = true;
                        let (rule, env, tx, rname) =
                            (rule.clone(), env.clone(), tx.clone(), rname.clone());
                        let failed = Outcome::Snapshot {
                            run: rid,
                            keys: Err("internal error".into()),
                        };
                        let failed = move || failed;
                        spawn_job(tx.clone(), rname.clone(), incarnation, failed, async move {
                            let keys = action::snapshot_keys(&env, &rule)
                                .await
                                .map_err(|e| format!("{e:#}"));
                            Outcome::Snapshot { run: rid, keys }
                        });
                        return;
                    }
                    StepKind::Stray { .. } => {
                        run.phase = Phase::Waiting;
                        run.touched = Some(buffer::IdSet::default());
                        st.prep = true;
                        let (rule, env, tx, rname) =
                            (rule.clone(), env.clone(), tx.clone(), rname.clone());
                        let failed = Outcome::Strays {
                            run: rid,
                            per_ep: Err("internal error".into()),
                        };
                        let failed = move || failed;
                        spawn_job(tx.clone(), rname.clone(), incarnation, failed, async move {
                            let per_ep = action::list_strays(&env, &rule, i)
                                .await
                                .map_err(|e| format!("{e:#}"));
                            Outcome::Strays { run: rid, per_ep }
                        });
                        return;
                    }
                },
                Phase::Batches {
                    keys,
                    total,
                    done,
                    batch: pending,
                } => {
                    if pending.is_none() {
                        let chunk = keys.take(batch);
                        if chunk.is_empty() {
                            run.step += 1;
                            run.phase = Phase::Start;
                            continue;
                        }
                        *pending = Some(idset_texts(&chunk));
                    }
                    if !lane_free {
                        return;
                    }
                    let chunk = pending.clone().expect("set above");
                    st.reset_state = format!(
                        "running: step {}/{} {} {}: {}/{} keys: {}",
                        i + 1,
                        steps,
                        fp,
                        step.name,
                        done,
                        total,
                        run.reason
                    );
                    st.lane = Some(Lane::Reset);
                    let (rule, env, tx, rname) =
                        (rule.clone(), env.clone(), tx.clone(), rname.clone());
                    let failed = Outcome::Reset {
                        run: rid,
                        fired: Fired::failed(Vec::new()),
                    };
                    let failed = move || failed;
                    spawn_job(tx.clone(), rname.clone(), incarnation, failed, async move {
                        let reset = json!({"step": rule.def.reset_steps[i].name, "keys": chunk});
                        let fired = action::fire_keys(
                            &env,
                            &rule,
                            &chunk,
                            &rule.step_action(i),
                            reset,
                            None,
                            // The keys of a reset step are the snapshot's, which no route
                            // marked: the rule's own statements answer how they are named (see
                            // [`Rule::keys_hex`]).
                            rule.keys_hex(),
                        )
                        .await;
                        Outcome::Reset { run: rid, fired }
                    });
                    return;
                }
                Phase::Strays {
                    per_ep,
                    ep,
                    done: _,
                    batch: pending,
                } => {
                    if pending.is_none() {
                        // Keys marked since the step began are not strays.
                        let touched = run.touched.as_ref();
                        let mut next = Vec::new();
                        while next.is_empty() && *ep < per_ep.len() {
                            let taken = per_ep[*ep].take(batch);
                            if taken.is_empty() {
                                *ep += 1;
                                continue;
                            }
                            next = taken
                                .to_keys()
                                .into_iter()
                                .filter(|k| touched.is_none_or(|t| !t.contains(k)))
                                .map(|k| key_text(&k))
                                .collect();
                        }
                        if next.is_empty() {
                            run.touched = None;
                            run.step += 1;
                            run.phase = Phase::Start;
                            continue;
                        }
                        *pending = Some(next);
                    }
                    if !lane_free {
                        return;
                    }
                    let chunk = pending.clone().expect("set above");
                    st.lane = Some(Lane::Reset);
                    let e = *ep;
                    let (rule, tx, rname) = (rule.clone(), tx.clone(), rname.clone());
                    let failed = Outcome::Reset {
                        run: rid,
                        fired: Fired::failed(Vec::new()),
                    };
                    let failed = move || failed;
                    spawn_job(tx.clone(), rname.clone(), incarnation, failed, async move {
                        let fired = action::fire_strays(&env, &rule, i, e, &chunk).await;
                        Outcome::Reset { run: rid, fired }
                    });
                    return;
                }
            }
        }
    }

    fn on_done(&mut self, d: Done) {
        let max = self.cfg.max_backoff;
        let now_ms = crate::time::unix_now_ms();
        let settle_now = Instant::now();
        // Borrowed as pieces before the rule's own state (the [`schedule`] idiom): the settle
        // stamp below reads the target's hold and the fed head while holding the rule.
        let Engine {
            rules,
            target_backoff,
            clock,
            settled,
            buffered_keys,
            ..
        } = self;
        let Some(st) = rules.get_mut(&d.rule) else {
            return;
        };
        if st.incarnation != d.incarnation {
            return;
        }
        let target = st.rule.def.target.clone();
        let mut target_failed = None;
        let mut target_ok = false;
        match d.outcome {
            Outcome::Flush {
                fired,
                keep_queries,
                resolved,
            } => {
                let Some(Lane::Flush {
                    since_ts,
                    first,
                    struck,
                    queries,
                }) = st.lane.take()
                else {
                    return;
                };
                st.counters.actions_ok += fired.ok;
                st.counters.actions_failed += fired.failed;
                st.counters.select_ms = fired.select_time.as_millis() as u64;
                if let Some(t) = st.reset.as_mut().and_then(|r| r.touched.as_mut()) {
                    t.extend(text_set(resolved.iter().map(String::as_str)));
                }
                let keyless = fired.error.is_some()
                    && fired.failed_keys.is_empty()
                    && fired.rejected.is_empty();
                // A permanent refusal (the target refused keys on their own), read before the
                // strike logic consumes `rejected` and splits it into retry-or-drop.
                let had_refusals = !fired.rejected.is_empty();
                let (retry, dropped) = st.judge(fired.rejected, fired.keys_done > 0);
                st.report_dropped(&d.rule, &target, &dropped, now_ms);
                let mpair = st.mpair.clone();
                let mut again = IdSets::default();
                for k in fired.failed_keys.iter().chain(retry.iter()) {
                    let (s, key) = st.buffer.locate(k);
                    again.insert(s, key);
                }
                for k in &struck {
                    if !again.contains_text(&st.buffer.keys, k) {
                        st.strikes.remove(k);
                    }
                }
                // `expect_met`: nothing stays pending and the flush was not keyless → the position
                // advanced. The same condition picks the success arm of the match below.
                let expect_met = again.is_empty() && !keyless;
                match fired.error {
                    _ if expect_met => {
                        st.backoff.ok();
                        target_ok = !fired.target_error;
                        if st.buffer.core.in_flight() {
                            // Nothing goes back: this completes the flush's only chunk.
                            st.buffer.core.done(Vec::new(), Vec::new());
                        }
                        // Freshness: this flush went through clean. If the rule now holds nothing
                        // back (no buffer, lane, reset, error hold, freeze, target hold), its
                        // applied stamp moves to the head this connection was fed to. `persist`
                        // restamps every tick (that is what ages a rule that marks nothing); this
                        // stamp is what carries a rule that flushes the last keys of a backlog.
                        let target_blocked = target_backoff
                            .get(&st.rule.def.target)
                            .and_then(|b| b.blocked(settle_now))
                            .is_some();
                        if rule_settled(st, target_blocked, settle_now)
                            && clock.fed_ts > st.applied_ts
                        {
                            st.applied_ts = clock.fed_ts;
                        }
                    }
                    err => {
                        let err = err.unwrap_or_else(|| "some actions failed".into());
                        // Back into the buffer, carrying the position the generation was
                        // taken at (the core re-pins it; today's `hold` of the lane's since).
                        let items: Vec<key::Item<String>> = if keep_queries {
                            queries
                                .iter()
                                .map(|(id, _)| key::Item::User(id.clone()))
                                .collect()
                        } else {
                            Vec::new()
                        };
                        if st.buffer.core.in_flight() {
                            st.buffer.core.done(again.into_pairs(), items);
                        } else {
                            // A rebase drained the generation meanwhile: the refused keys
                            // go back at the position everything rebased to.
                            let origin = settled.clone();
                            for (s, set) in again.into_pairs() {
                                for v in set.ints.to_sorted_vec() {
                                    st.buffer.core.mark_int(s, v, &origin);
                                }
                                for t in set.keys {
                                    st.buffer.core.mark_tuple(s, t, &origin);
                                }
                            }
                            for i in items {
                                st.buffer.core.item(i, &origin);
                            }
                        }
                        if keep_queries {
                            // The job held the other handle and is finished with it, so the
                            // usual case reclaims the payloads where they are; only a handle
                            // that still has another owner copies, and that is this failure
                            // path alone.
                            let payloads =
                                Arc::try_unwrap(queries).unwrap_or_else(|a| (*a).clone());
                            st.buffer.put_back_queries(payloads);
                        }
                        st.buffer.hold_ts(since_ts);
                        let now = Instant::now();
                        st.buffer.first = [first, st.buffer.first]
                            .into_iter()
                            .flatten()
                            .min()
                            .or(Some(now));
                        st.buffer.last = st.buffer.last.or(Some(now));
                        let delay = st.backoff.fail(max);
                        if fired.target_error {
                            target_failed = Some(err.clone());
                        }
                        warn!(rule = %d.rule, "flush failed: {err}; retrying in {delay:?}");
                        st.last_error = Some((err, now_ms));
                    }
                }
                // One counter bump per flush completion, on the pre-resolved handle. A refusal
                // (permanent) dominates; otherwise expect-met is a success, else a retry.
                if let Some(p) = &mpair {
                    p.flush(FlushOutcome::classify(had_refusals, expect_met));
                }
                st.dirty = true;
                // #282: the flush just settled its pending set (everything delivered, or the
                // refused keys and queries put back) — the drain a paused reader waits on.
                sync_buffered(st, buffered_keys);
            }
            Outcome::Reset { run: rid, fired } => {
                if matches!(st.lane, Some(Lane::Reset)) {
                    st.lane = None;
                }
                st.counters.actions_ok += fired.ok;
                st.counters.actions_failed += fired.failed;
                if !st.reset.as_ref().is_some_and(|r| r.id == rid) {
                    return;
                }
                let keyless = fired.error.is_some()
                    && fired.failed_keys.is_empty()
                    && fired.rejected.is_empty();
                let (retry, dropped) = st.judge(fired.rejected, fired.keys_done > 0);
                st.report_dropped(&d.rule, &target, &dropped, now_ms);
                let done = !keyless && fired.failed_keys.is_empty() && retry.is_empty();
                let run = st.reset.as_mut().expect("checked above");
                match fired.error {
                    _ if done => {
                        run.backoff.ok();
                        target_ok = true;
                        match &mut run.phase {
                            Phase::Waiting => {
                                run.step += 1;
                                run.phase = Phase::Start;
                            }
                            Phase::Batches { done, batch, .. }
                            | Phase::Strays { done, batch, .. } => {
                                *done += batch.take().map_or(0, |b| b.len() as u64);
                            }
                            Phase::Start => {}
                        }
                    }
                    err => {
                        let err = err.unwrap_or_else(|| "some actions failed".into());
                        if matches!(run.phase, Phase::Waiting) {
                            run.phase = Phase::Start;
                        }
                        let delay = run.backoff.fail(max);
                        if fired.target_error {
                            target_failed = Some(err.clone());
                        }
                        warn!(rule = %d.rule, "reset step {} failed: {err}; retrying in {delay:?}", run.step + 1);
                        st.last_error = Some((err, now_ms));
                    }
                }
                st.dirty = true;
            }
            Outcome::Snapshot { run: rid, keys } => {
                st.prep = false;
                let Some(run) = st.reset.as_mut().filter(|r| r.id == rid) else {
                    return;
                };
                match keys {
                    Ok(keys) => {
                        info!(rule = %d.rule, "reset step {}: {} keys in the snapshot", run.step + 1, keys.len());
                        let total = keys.len() as u64;
                        run.phase = Phase::Batches {
                            keys,
                            total,
                            done: 0,
                            batch: None,
                        };
                    }
                    Err(e) => {
                        run.phase = Phase::Start;
                        let delay = run.backoff.fail(max);
                        warn!(rule = %d.rule, "reading the snapshot keys failed: {e}; retrying in {delay:?}");
                        st.last_error = Some((e, now_ms));
                    }
                }
                st.dirty = true;
            }
            Outcome::Strays { run: rid, per_ep } => {
                st.prep = false;
                let Some(run) = st.reset.as_mut().filter(|r| r.id == rid) else {
                    return;
                };
                match per_ep {
                    Ok(per_ep) => {
                        info!(rule = %d.rule, "reset step {}: {} stray keys", run.step + 1, per_ep.iter().map(|s| s.len() as u64).sum::<u64>());
                        run.phase = Phase::Strays {
                            per_ep,
                            ep: 0,
                            done: 0,
                            batch: None,
                        };
                    }
                    Err(e) => {
                        run.phase = Phase::Start;
                        run.touched = None;
                        let delay = run.backoff.fail(max);
                        warn!(rule = %d.rule, "listing the target's keys failed: {e}; retrying in {delay:?}");
                        st.last_error = Some((e, now_ms));
                    }
                }
                st.dirty = true;
            }
        }
        if target_ok {
            if let Some(b) = target_backoff.get_mut(&target) {
                b.ok();
            }
        }
        if target_failed.is_some() {
            self.target_backoff.entry(target).or_default().fail(max);
        }
    }

    // ---- housekeeping ---------------------------------------------------------------------

    async fn housekeeping(&mut self) -> Result<()> {
        let now = Instant::now();
        // The two halves of the tick, decided once and in one place (see [`status_tick`]), and the
        // memory half runs HERE — before any question this tick might not get an answer to. That
        // is the whole of #332: below the parked return used to be the only place the figures were
        // published outside a transaction, and `persist` published them only after `lock::verify`
        // answered, so while the source server was down `/status`, `lazywf_binlog_lag_seconds`,
        // `lazywf_pending_keys` and `lazywf_source_lag_seconds` kept the values of the moment
        // before it died (`end_stream_round` has them ageing by then — nobody was publishing them).
        let tick = status_tick(now, self.next_publish, self.gate.parked(), false);
        if tick.figures {
            self.publish_tick();
        }
        // Either the control plane cannot answer (a statement timed out) or a take of the
        // instance lock is still owed: in both cases the tick runs no further statements here —
        // on a connection that may be untrusted, and one whose lock nothing has confirmed, where
        // `persist` would ask `lock::verify` a question it must answer wrongly. It does keep
        // trying, on the bounded cadence below, and the loop beats between the bounded attempts:
        // that is what keeps the stream streaming and `/livez` honest through a held role.
        if self.gate.parked() {
            // The cadence is armed *after* the attempt, because an attempt that burns its whole
            // connect bound would otherwise be due again the moment it returned: the loop then
            // spent the entire outage parked in one bounded connect after another and stopped
            // streaming, which is the very fault this fix is for. Arming it after the attempt
            // leaves a whole `CONTROL_RETRY_WAIT` of streaming between the attempts, and the loop
            // beats inside that gap.
            if now >= self.next_control_try {
                self.heal_control().await?;
                self.next_control_try = Instant::now() + CONTROL_RETRY_WAIT;
            }
            return Ok(());
        }
        // No statement of the tick writes the config tables: `reset_requested` is the operator's
        // column and a request is served by the row event that changed it (`serve_request`), so
        // a finished reset leaves nothing to clean up behind it.
        let dirty = self.config_dirty.is_some_and(|t| now >= t);
        if dirty || now >= self.next_poll {
            if dirty {
                // The change was read from the binlog: wait until it is visible. The fence
                // reads the fence table on a pool connection (the control DSN, not the
                // control connection) and bounds every step of it itself (see
                // `action::fence_io`), so the loop task cannot be parked by a held control
                // role here either; a fence that does not answer is skipped exactly like one
                // that fails.
                let spec = FenceSpec {
                    gtid: self.last_gtid.clone(),
                    pos: self.boundary.clone(),
                };
                match action::fence(&self.env, &spec).await {
                    Ok(()) => {}
                    Err(e) => debug!("config fence: {e:#}"),
                }
            }
            self.config_dirty = None;
            self.next_poll = now + self.cfg.config_poll;
            if let Err(e) = self.reload_config(false).await {
                if !control_stalled_err(&e) {
                    warn!("reloading the configuration: {e:#}; retrying");
                }
                self.config_dirty = Some(now + Duration::from_secs(1));
                self.heal_control().await?;
                if self.gate.parked() {
                    // The rest of the tick would only burn bounds on a known-bad connection, and
                    // end in `persist` while the lock is owed.
                    return Ok(());
                }
            }
            self.schedule();
        }
        // Freshness: re-measure the source's clock on this cadence (next to the persist tick,
        // never per event). The throttle moves on every attempt, failure included.
        if self.last_clock.elapsed() >= CLOCK_REFRESH {
            self.last_clock = Instant::now();
            self.refresh_source_clock().await;
        }
        if self.gate.parked() {
            // The clock question timed out, or the lock is owed: either way `persist` would only
            // ask `lock::verify` a question it must answer wrongly (we do not hold the lock until
            // the take succeeds), and that error is the fatal loss of the lock. Retry on a healed
            // connection instead. The gate is read again here — and again below — because the tick
            // itself can close it: `tick` was decided at the top, when the connection still looked
            // answerable, and the figures it owed have gone out either way.
            return Ok(());
        }
        if tick.write {
            // The figures went out at the top of this tick, whatever the two statements below do
            // with the connection; `persist` recomputes them after the lock answer because the
            // rows it hands `write_status_rows` are the ones the write is compared against.
            if let Err(e) = self.persist(false).await {
                if e.to_string().contains("instance lock") {
                    return Err(e);
                }
                if !control_stalled_err(&e) {
                    warn!("writing lazy_wire_fire_status: {e:#}; healing the control connection and retrying");
                }
                self.heal_control().await?;
            }
        }
        Ok(())
    }

    /// [`Engine::housekeeping`]'s questions, asked while the stream sits inside ONE source
    /// transaction: the instance lock, and the figures. `housekeeping` itself cannot be called here
    /// — the three arms the loop gates on `!in_txn` (the status write with its cursor pairing, the
    /// config fence and reload, the rewinds) all speak for a position, and while a transaction is
    /// open the only position the engine can honestly name belongs to the PREVIOUS commit, which may
    /// not even be the one this transaction will roll back to. What this asks instead is read-only:
    /// one `SELECT IS_USED_LOCK`, plus memory.
    ///
    /// Why it is owed at all: since #328 the loop reads one event to its end however long the link
    /// takes, so a fat row, a compressed group or a cross-region hop can keep `in_txn` set for
    /// minutes. The control session answers nothing in that window, so a session the server reaped
    /// (`wait_timeout` reaps exactly the session this gate keeps idle), an endpoint restart, or a
    /// standby that took the instance lock, all went unnoticed while flushes kept firing on a lock
    /// nothing had confirmed. Asking on the same `cfg.status_every` cadence as outside a transaction
    /// bounds it, and the answered question is also what
    /// [`lazywf_source_silence_seconds`](crate::metrics) ages from here on: bytes arriving on the
    /// dump socket are not an ANSWER (the half-open-socket bound rides `Liveness`, not this gauge),
    /// a control round trip that comes back is.
    ///
    /// The outcomes are the ones the node already gives the same question outside a transaction, so
    /// a takeover is noticed the same way whichever half of the turn it lands in:
    ///
    /// * the lock is ours → `note_source_answered`, the stamp above;
    /// * the answer says another session holds it → the same fatal error `housekeeping` reads out of
    ///   `persist` today, and the node exits the way it exits outside a transaction;
    /// * the connection stalled or died → [`Engine::heal_control`], which parks every flush through
    ///   [`FireGate`] (`control_stalled`, `lock_unconfirmed`) until the lock is confirmed again: the
    ///   reader reads on, the loop beats, and nothing fires on an unconfirmed lock;
    /// * the gate is already parked → no question asked (the reason `housekeeping` skips `persist`
    ///   then: a connection that may be untrusted answers it wrongly), only the same bounded
    ///   `heal_control` retry on `next_control_try` the parked branch runs outside a transaction.
    ///
    /// `next_publish` is armed *after* the attempt, exactly like `next_control_try` above: an attempt
    /// that burns its whole bound must leave a full `status_every` before the next one, or the loop
    /// would spend the outage parked in one bounded statement after another and stop streaming.
    /// Both halves come from the same [`status_tick`] the outside-transaction tick reads, so the
    /// cadence and the "publish whatever the SQL did" rule are one rule, not two that can drift.
    async fn tick_inside_txn(&mut self) -> Result<()> {
        let now = Instant::now();
        let tick = status_tick(now, self.next_publish, self.gate.parked(), true);
        if self.gate.parked() {
            if now >= self.next_control_try {
                self.heal_control().await?;
                self.next_control_try = Instant::now() + CONTROL_RETRY_WAIT;
            }
        } else if tick.lock {
            match ctl(
                &self.gate.control_stalled,
                "SELECT IS_USED_LOCK while a source transaction is open",
                CONTROL_STATEMENT_TIMEOUT,
                lock::verify(&mut self.control, &self.lock),
            )
            .await
            {
                Ok(()) => self.env.note_source_answered(),
                Err(e) => {
                    // Read the answer the way the persist arm of `housekeeping` reads it: that
                    // phrase is the lost lock and ends the run; anything else is a connection that
                    // needs healing, and healing is what parks the flushes meanwhile.
                    if e.to_string().contains("instance lock") {
                        return Err(e);
                    }
                    if !control_stalled_err(&e) {
                        warn!("asking the instance lock while a source transaction is open: {e:#}; healing the control connection and retrying the lock check");
                    }
                    self.heal_control().await?;
                }
            }
        }
        // The figures, on this same tick, whether or not the lock question could be asked: memory
        // only, and the whole point is that they keep moving while the reader is busy.
        if tick.figures {
            self.publish_tick();
        }
        Ok(())
    }

    /// Reconnects the control connection if it is broken, and makes sure this node holds the
    /// instance lock again. A stalled connection is replaced unconditionally — the abandoned
    /// statement's answer may still be unread on the socket, so a ping that seems to answer
    /// proves nothing — and the ping itself carries the statement bound: a half-open session
    /// hangs a `COM_PING` exactly like a query, and the heal must not hang the way the statement
    /// it heals did. Every await here is bounded, so a caller on the stream loop task can call
    /// it and come back; `housekeeping` calls it on the retry cadence, and the loop streams in
    /// the gaps (see the note there).
    ///
    /// A healthy ping is not the whole question: when a previous take was refused, the lock is
    /// still owed, and that retry rides the connection it has (no reconnect).
    async fn heal_control(&mut self) -> Result<()> {
        if !self.control_stalled()
            && ctl_my(
                &self.gate.control_stalled,
                "COM_PING",
                CONTROL_STATEMENT_TIMEOUT,
                self.control.ping(),
            )
            .await
            .is_ok()
        {
            // The connection answered for real: the episode of a replacement connect that never
            // answered is over, and a later one gets its own line.
            self.heal_conn_warned = false;
            self.env.note_source_answered();
            if self.lock_unconfirmed() {
                return self.take_control_lock().await;
            }
            return Ok(());
        }
        let conn = match tokio::time::timeout(Duration::from_secs(10), Conn::new(self.opts.clone()))
            .await
        {
            Ok(Ok(c)) => {
                self.heal_conn_warned = false;
                c
            }
            Ok(Err(e)) => {
                // Refused or failed outright: the server answered *something*, and the line below
                // is the unthrottled story of it (a refused connect is not an episode — there is
                // no silence to report, the endpoint said no).
                self.heal_conn_warned = false;
                warn!("control connection: {e}; check the database endpoint and retry on the heal cadence");
                return Ok(());
            }
            Err(_) => {
                // The one arm that used to say nothing at all. `Conn::new` hangs when the endpoint
                // accepts the connection and never completes the handshake — the fault of a peer
                // that is there for TCP and nowhere for MySQL — and this returned `Ok(())` on the
                // retry cadence, so a node could spend an outage replacing a connection it never
                // told anyone about while `/livez` stayed green. One line per episode, the way
                // `ctl_note` says a stalled statement.
                if !self.heal_conn_warned {
                    warn!(
                        "re-establishing the control connection: no answer within 10s (the \
                         endpoint accepts the connection and completes no handshake); retrying on \
                         the heal cadence, one line per episode — the position stays where it is \
                         and nothing is fired while the lock is unconfirmed"
                    );
                }
                self.heal_conn_warned = true;
                return Ok(());
            }
        };
        self.control = conn;
        // The connection this node was using goes with that assignment: the server lets the lock
        // go only when it sees that session close, so the take below waits for its own FIN — and
        // until it answers, nothing this node does may look like it holds the lock. That is the
        // case the connection-refused return above is NOT: there the session that owns the lock
        // is untouched, and the engine carries on as it did before this method existed.
        self.gate.lock_unconfirmed.store(true, Ordering::Relaxed);
        self.take_control_lock().await
    }

    /// Takes the instance lock again on the current control connection and settles the flags
    /// that say whether this node may fire.
    ///
    /// The take waits ([`CONTROL_LOCK_WAIT`]) rather than asking once: this path closes the
    /// session that owns the lock and asks for it in the same instant, and a session the server
    /// has not reaped yet keeps the lock. A refusal cannot tell that dying session of ours from a
    /// peer that has taken the node's place, and that difference is the whole question — so the
    /// server is asked who holds it ([`lock::holder`], compared with the id recorded when this
    /// node took the lock). A holder that is not our own session is a peer, and that is the loud
    /// "a peer has taken my place" the node has always had, at once rather than after a count. A
    /// refusal that names no peer — our own closing session, or nothing the server would name —
    /// says nothing about a peer: the node keeps streaming, fires nothing (see [`FlushParked`]),
    /// and tries again on the cadence, for [`CONTROL_LOCK_DENIES`] of those before it says so and
    /// stops. Waiting out a session of our own is bounded by the server's own read timeout; the
    /// count here bounds only how long an unreadable answer may keep the node parked.
    async fn take_control_lock(&mut self) -> Result<()> {
        let was_unconfirmed = self.lock_unconfirmed();
        match ctl(
            &self.gate.control_stalled,
            "GET_LOCK on the re-established control connection",
            CONTROL_STATEMENT_TIMEOUT,
            lock::reacquire(&mut self.control, &self.lock, CONTROL_LOCK_WAIT),
        )
        .await
        {
            Ok(()) => {}
            // Still owed: the flags stand, the retry cadence in `housekeeping` keeps trying.
            Err(e) if control_stalled_err(&e) => return Ok(()),
            Err(e) if e.downcast_ref::<lock::LockDenied>().is_some() => {
                let holder = ctl(
                    &self.gate.control_stalled,
                    "SELECT IS_USED_LOCK on a refused take",
                    CONTROL_STATEMENT_TIMEOUT,
                    lock::holder(&mut self.control, &self.lock),
                )
                .await
                .unwrap_or(None);
                // Proven peer: the fatal the node has always had, and the reason the wait below
                // is safe to have at all.
                if denied_by_peer(holder.as_deref(), self.control_conn_id.as_deref()) {
                    return Err(e);
                }
                // Not proof of a takeover: our own session the server is still closing, an
                // answer the server would not give, or (unavoidably) a peer that holds the lock
                // under the very id we recorded because the server restarted and ids began
                // again. Retry parked; the node fires nothing until the take succeeds, and the
                // budget is what keeps even the last of those from lasting forever.
                self.lock_denies += 1;
                if !unproven_refusal_is_final(self.lock_denies) {
                    warn!(
                        denies = self.lock_denies,
                        of = CONTROL_LOCK_DENIES,
                        holder = holder.as_deref().unwrap_or("unreadable"),
                        own = self.control_conn_id.as_deref().unwrap_or("unknown"),
                        "the instance lock is still held and the holder is no peer this node \
                         knows: streaming without firing until the take succeeds"
                    );
                    return Ok(());
                }
                return Err(e);
            }
            Err(e) => return Err(e),
        }
        self.lock_denies = 0;
        self.gate.lock_unconfirmed.store(false, Ordering::Relaxed);
        self.gate.control_stalled.store(false, Ordering::Relaxed);
        // Which session the server now says owns the lock: the answer to the next refusal.
        self.control_conn_id = ctl(
            &self.gate.control_stalled,
            "SELECT CONNECTION_ID on the re-established control connection",
            CONTROL_STATEMENT_TIMEOUT,
            lock::connection_id(&mut self.control),
        )
        .await
        .ok();
        if was_unconfirmed {
            info!("the instance lock is taken again: deliveries resume");
        } else {
            info!("control connection re-established");
        }
        Ok(())
    }

    /// Asks the source its own time (`SELECT UNIX_TIMESTAMP()`), once, and keeps the difference
    /// to the local clock: a rule's `source_lag_seconds` is then source clock minus source clock,
    /// so an engine whose host clock is off by minutes still reports 0 for a rule that is caught
    /// up, and a rule that is behind shows the real distance. One statement per (re)connect and
    /// per [`CLOCK_REFRESH`] tick — never per event, and no new write anywhere. A failed question
    /// keeps the last offset: the figures ride the previous measurement until the next tick.
    async fn refresh_source_clock(&mut self) {
        if self.control_stalled() {
            // The connection is not trusted until the heal path replaces it; the figures
            // ride the previous offset meanwhile, as they do for any failed question.
            return;
        }
        match ctl_my(
            &self.gate.control_stalled,
            "SELECT UNIX_TIMESTAMP()",
            CONTROL_STATEMENT_TIMEOUT,
            self.control
                .query_first::<i64, _>("SELECT UNIX_TIMESTAMP()"),
        )
        .await
        {
            Ok(ans) => {
                // Even an empty answer is the source replying on this connection: the clock figure
                // is kept, and the silence gauge moves.
                self.env.note_source_answered();
                match ans {
                    // Saturating, not raw: the offset is a measured difference, and a server that
                    // answers with a nonsense clock must not be able to reach an arithmetic panic.
                    Some(src_now) if src_now > 0 => {
                        self.clock.offset = src_now.saturating_sub(crate::time::unix_now() as i64);
                    }
                    Some(_) | None => {
                        debug!("asking the source its time: no answer; keeping the last offset")
                    }
                }
            }
            Err(e) => debug!("asking the source its time: {e:#}; keeping the last offset"),
        }
    }

    /// Writes every row whose content moved, and all of them when `force` (the first persist
    /// of a run and the shutdown save). Nothing else is ever written: an instance with
    /// nothing to deliver — positions at rest, no reset running, no new error — writes NO
    /// row at all, so `updated_at` in the status table is the time of the last CHANGE, not
    /// a heartbeat (lazyview's #625: an idle engine writes nothing). Liveness is `/livez`,
    /// the instance lock and `lazywf_source_silence_seconds`, never a DB column: the gauges
    /// and `/status` are refreshed on EVERY call, by [`Engine::publish_figures`] below,
    /// before the empty-`rows` return, and no engine code reads `updated_at` or `lag_ms`
    /// back from the table.
    ///
    /// What an idle instance keeps on the instance row is a consistent pair: the last save
    /// at the settled boundary (`exact`) wrote the position and the cursor's set together,
    /// an idle engine moves neither, and the only transactions an idle instance logs are
    /// its own status writes, which `on_item` classifies `own` and never let move
    /// `settled` (#293). A restart therefore resumes at exactly that pair.
    ///
    /// So this is the half of the status tick that SPEAKS FOR A POSITION: the lock question,
    /// then [`Engine::publish_figures`] (memory only, and the stream loop calls it inside an open
    /// transaction too), then the write, which is owed only outside a transaction — where this
    /// runs, since `housekeeping` is reached on `!in_txn` alone.
    ///
    /// The publish here is not a second thought about the one the caller already made at the top of
    /// its turn: what the write is about to attest to is the state AFTER everything the turn asked,
    /// and between the two the config reload may have replaced the rules and the clock question and
    /// the lock question may each have burned a statement bound. The rows and `/status` this writes
    /// must therefore be computed after the lock answered, or the table would attest to a summary
    /// of a state that no longer exists. The cost is one extra memory pass per `cfg.status_every`,
    /// never per loop turn, and the loop's own turn pays nothing for it.
    async fn persist(&mut self, force: bool) -> Result<()> {
        self.persist_inner(force, true).await
    }

    /// `inner_bounds` is false only for the shutdown tail. There the caller supplies one timeout for
    /// the save and the release together; adding the usual per-statement wrappers here would give
    /// the tail several bounds and could emit a second warning when the outer one fires.
    async fn persist_inner(&mut self, force: bool, inner_bounds: bool) -> Result<()> {
        // A write is a publish, and a better one than the memory-only half can offer: the next
        // tick of either kind is owed one `status_every` from here, not before. (The tick that got
        // here already published at its top — `housekeeping` owes the figures before it asks
        // anything — so this second arm only says the write beat the clock.)
        self.next_publish = Instant::now() + self.cfg.status_every;
        // The label names the SQL, not the lock: housekeeping's persist arm reads the
        // "instance lock" phrase as "we lost the lock" and exits — a stalled statement is
        // not a lost lock, and must go to the heal path instead.
        if inner_bounds {
            ctl(
                &self.gate.control_stalled,
                "SELECT IS_USED_LOCK",
                CONTROL_STATEMENT_TIMEOUT,
                lock::verify(&mut self.control, &self.lock),
            )
            .await?;
        } else {
            lock::verify(&mut self.control, &self.lock).await?;
        }
        // The status tick's first question is the instance's proof that the control plane still
        // answers it, and it is due every `LAZYWF_STATUS_MS`: the round trip
        // `lazywf_source_silence_seconds` ages on is this one when the stream and the flushes are
        // both idle.
        self.env.note_source_answered();
        let rows = self.publish_figures(force);
        self.write_status_rows(rows, inner_bounds).await
    }

    /// The memory-only half of a due status tick, and the arm of its cadence: what both halves of
    /// the stream loop call when [`status_tick`] says the figures are owed, so the rule that they
    /// move on `cfg.status_every` — once per tick, never per loop turn, and whatever the control
    /// connection is doing — lives in one function. [`Engine::publish_figures`] is the whole cost:
    /// no SQL and no await, so no path here can be parked by a source that stopped answering.
    fn publish_tick(&mut self) {
        self.publish_figures(false);
        self.next_publish = Instant::now() + self.cfg.status_every;
    }

    /// The status tick's memory-only half: the gauges, `/status`, and the rows whose content moved
    /// since the last write — which only [`Engine::write_status_rows`] writes, and whose return
    /// value this hands to it. No SQL and no await anywhere in here, which is what lets the stream
    /// loop publish from the middle of an open source transaction
    /// ([`Engine::tick_inside_txn`]): since #328 one such read can last minutes, and a figure that
    /// stands still for the length of a read lies at exactly the moment it is wanted.
    ///
    /// What stays gated on `!in_txn` is everything that speaks for a position — the status write,
    /// the config fence and reload, the rewinds, the source clock question — plus the settle stamp
    /// below, which carries its own guard: a half-read transaction's rows are read but no rule has
    /// been handed them (rules are marked at COMMIT), so stamping then would claim them applied.
    ///
    /// Cost: once per `cfg.status_every`, never per event; the loop's own turn pays the one integer
    /// compare that asks whether this is due.
    fn publish_figures(&mut self, force: bool) -> Vec<status::Write> {
        let mut rows = Vec::new();
        let mut summary = Map::new();
        let now = Instant::now();
        // Freshness (the settle stamp, mirroring the reference's re-publish on the housekeeping
        // tick): a rule with nothing left held back has applied everything it was handed, so its
        // stamp moves to the head this connection was fed to. Stamping here on every status tick,
        // not only when a flush completes, is what keeps a rule that marks nothing (a
        // `changed_columns` filter, a quiet watched table) honest instead of ageing an old stamp.
        // Not while a transaction is half read: its rows are read but no rule has been handed
        // them yet (rules are marked at COMMIT), and stamping then would claim them applied.
        {
            let Engine {
                rules,
                target_backoff,
                clock,
                in_txn,
                buffered_keys,
                ..
            } = self;
            // Rows read but not handed to a rule (lazywf has no drain queue): the reading may not
            // claim caught up while a transaction is in hand. See [`SourceClock::pending_read`].
            clock.pending_read = *in_txn;
            for st in rules.values_mut() {
                let target_blocked = target_backoff
                    .get(&st.rule.def.target)
                    .and_then(|b| b.blocked(now))
                    .is_some();
                if rule_settled(st, target_blocked, now) && !*in_txn && clock.fed_ts > st.applied_ts
                {
                    st.applied_ts = clock.fed_ts;
                }
                // #282: the status tick is also where the engine-wide buffered count is
                // re-derived from the buffers themselves, so the incremental maintenance of
                // `sync_buffered` is self-healing: any drift a missed call site could leave
                // is repaired at the latest on this tick.
                sync_buffered(st, buffered_keys);
            }
        }
        // The head proof for this publish ([`SourceClock::lag_with`]): the reference's heartbeat,
        // or the reader keeping up with a source that keeps writing. `cfg.heartbeat` is the period
        // the dump is configured with (the value handed to `BinlogReader::connect`), the interval
        // within which an idle dump would have heartbeated; the floor keeps a degenerate 0 from
        // turning the proof into an equality against the second.
        // A resume on another server opens the dump on the consumed set, so until the stream has
        // reported its first real position the engine holds no position at all: while this stands,
        // no row of the status table is given a position (see the rows below) and the instance
        // row's cursor is the saved one.
        let resume = self.resume_pos();
        let unreal = resume.file.is_empty();
        let head = self.clock.at_head
            || read_proves_head(
                u64::from(self.last_event_ts),
                self.clock.now(),
                self.cfg.heartbeat.max(Duration::from_secs(1)),
            );
        for (name, st) in &self.rules {
            // While the stream has named no real position — the start of a resume on another
            // server, where the consumed set decides the point and no file of this server's
            // names it — there is no position worth writing, and writing the placeholder would
            // be worse than writing nothing: a later boot that could NOT use the set would read
            // `:4` as a real position and replay the whole binlog instead of starting from now.
            // So the rows keep the last positions the engine actually believed, which describe
            // the same boundary the set does.
            let pos = match self
                .saved
                .get(name)
                .filter(|_| unreal)
                .and_then(|s| s.pos.clone())
            {
                Some(p) => p,
                None => self.rule_pos(st),
            };
            let confirmed_through = if unreal {
                pos.clone()
            } else {
                self.rule_confirmed_through(st)
            };
            let lag = self.rule_lag_ms(st);
            // The honest per-rule lag on the source's clock (see [`SourceClock`]): the reader's
            // distance from the source's own timestamps, per rule. It is not `lag_ms`, which
            // stays the local-clock age of the rule's own pending marks.
            let target_blocked = self
                .target_backoff
                .get(&st.rule.def.target)
                .and_then(|b| b.blocked(now))
                .is_some();
            let source_lag_seconds = self.clock.lag_with(
                st.applied_ts,
                rule_settled(st, target_blocked, now),
                head,
                u64::from(self.last_event_ts),
            );
            // The pending gauge reads the same source the status table shows: `pending_cached`,
            // the rule's share of the engine-wide buffered count, re-derived from the buffer
            // (`pending_keys`, which reads the dedup buffer's `pending_len`) on the tick above;
            // the value is pushed to the atomic.
            if let Some(m) = &st.mrule {
                m.set_pending(st.pending_cached);
                m.set_source_lag(source_lag_seconds);
            }
            let reset_state = if st.reset_state.is_empty() {
                "none".to_string()
            } else {
                st.reset_state.clone()
            };
            summary.insert(
                name.clone(),
                json!({
                    "position": pos.to_string(),
                    "confirmed_through": confirmed_through.to_string(),
                    "lag_ms": lag,
                    "source_lag_seconds": source_lag_seconds,
                    "pending_keys": st.pending_cached,
                    "firing": st.lane.is_some(),
                    "events": st.counters.events,
                    "actions_ok": st.counters.actions_ok,
                    "actions_failed": st.counters.actions_failed,
                    "select_ms": st.counters.select_ms,
                    "reset": reset_state,
                    "error": st.rule.error.as_ref().or(st.rule.trigger_error.as_ref()),
                    "last_error": st.last_error.as_ref().map(|(e, at)| json!({"message": e, "at_ms": at})),
                }),
            );
            let row = status::Write {
                rule: name.clone(),
                pos,
                lag_ms: Some(lag),
                reset_state,
                last_error: st.last_error.as_ref().map(|(e, _)| e.clone()),
                last_error_at: st.last_error.as_ref().map(|(_, at)| *at),
                server_identity: None,
                // The consumed set is the INSTANCE's: a rule's continuity is its own business
                // (a rule that lost its target rebuilds alone), and one set per rule would let
                // one rule's position speak for what the whole instance has consumed.
                cursor: None,
            };
            // The row is rewritten when what it CARRIES moved — its position, the reset
            // line, the error it records — never on the clock alone. `lag_ms` is deliberately
            // out of the comparison: it is a gauge (the age of the rule's own marks, floored
            // at nothing but the reader's distance from the source), and a gate on it would
            // rewrite every row on every tick while the dump merely reconnects behind a dead
            // source — the instance at its loudest, not its idlest. The value written is
            // fresh on every write, and `/status` and the gauges serve it from memory
            // regardless. `dirty` stays: every site that writes an error or a reset line
            // arms it, so no same-text change can hide behind the comparison.
            if force || st.dirty || st.written.as_ref().is_none_or(|w| !same_rule_row(w, &row)) {
                rows.push(row);
            }
        }
        // The position this write carries: the one the stream reported, or — while the stream has
        // reported none — the last one the engine believed, which the row already holds.
        let written_pos = match self
            .saved
            .get(INSTANCE_ROW)
            .filter(|_| unreal)
            .and_then(|s| s.pos.clone())
        {
            Some(p) => p,
            None => resume.clone(),
        };
        // The instance's GTID set rides the instance row's cursor, and only while it is EXACTLY
        // the position the row records: the set grows as transactions are consumed, so it is the
        // set of the settled position, and mid-transaction or mid-XA it is a set for a position
        // further along than the row's. A cursor for the wrong position is a silent wrong resume,
        // which is the one thing a resume must never be.
        //
        // So a save that cannot say "this set, at this position" leaves the field as it was — the
        // last pair the engine believed together — rather than writing NULL. Wiping it would be a
        // quiet downgrade: on a busy instance the save after the exact one is milliseconds away,
        // so the column would stand empty almost always, and an identity change that arrived in
        // that window would rebuild every rule for want of a set. The kept cursor says which
        // position its own set is the set of (the text carries `file:pos` beside the set), and the
        // position columns say where the row stands: the row is honest about the difference, and a
        // resume on the older pair reads transactions again rather than skipping any.
        //
        // `kept` is the last pair a SUCCESSFUL save wrote, not what the run read at startup: the
        // kept entry is updated with every saved cursor below, so the forced shutdown save —
        // which is never exact when the stop lands mid-transaction, the shutdown check breaking
        // the stream loop without clearing `in_txn` — rewrites the cursor with the set the last
        // save carried instead of the run's startup value. Keeping the cursor beside the position
        // is what makes "the last pair the engine believed together" true of `kept` in name.
        let kept = self.saved.get(INSTANCE_ROW).and_then(|s| s.cursor.clone());
        let exact = !unreal && resume == self.settled && !self.in_txn;
        // A stop that lands inside a transaction saves the settled pair instead of the kept one.
        // The shutdown check breaks the stream loop without clearing `in_txn` (only the reconnect
        // tail does), so such a stop makes the save above non-exact and the row falls back to the
        // kept pair: every transaction consumed after that save stands unattested, and the next
        // start reads them again. Here the stream HAS proved everything through `settled`: a
        // number joins `consumed` only at `end_txn`, so the half-read transaction — ordinary, or
        // an XA body whose number waits for its resolution — is not in the set the save carries;
        // and between `settled` and `boundary` (the last transaction the stream read whole) can
        // stand nothing but the tool's own bookkeeping (status and fence rows, `own` in
        // `on_item`) and empty transactions, because any foreign one would have moved `settled`
        // past it. No rule can ever mark those, and the set the `exact` save above pairs with
        // `settled` has always carried them too — its `exact` never compares `boundary` at all.
        // Writing the pair therefore puts on the row what the next exact save would have
        // written: a resume on another server that skips the tail skips nothing. `force` keeps
        // the branch on the shutdown save alone (`persist(false)` runs only outside a
        // transaction — the stream loop calls `housekeeping` on `!in_txn` alone), and
        // `resume == self.settled` keeps it to the case where the half-read transaction is the
        // ONLY non-exactness: where a rule's floor or an open prepared XA holds `resume_pos`
        // below `settled`, the save stays on the kept path, for attesting past a lagging rule's
        // unflushed keys is the silent wrong resume this gate exists to forbid.
        let settled_pair = force && !unreal && self.in_txn && resume == self.settled;
        let with_set = exact || settled_pair;
        let cursor = match self.consumed.text_for_save(&resume, with_set) {
            Some(set) if with_set => Some(
                source::Cursor::from_parts(self.flavor, written_pos.file.clone(), written_pos.pos)
                    .with_gtid(Some(set))
                    .to_string(),
            ),
            _ => kept,
        };
        let shown = self
            .consumed
            .text()
            .map(|t| Self::consumed_status(&self.consumed.set, &t))
            .unwrap_or(Value::Null);
        let star_row = status::Write {
            rule: INSTANCE_ROW.into(),
            pos: written_pos.clone(),
            lag_ms: Some(self.stream_lag_ms()),
            reset_state: String::new(),
            last_error: None,
            last_error_at: None,
            // The identity the row carries: this server's, except while a resume by GTID has
            // yet to report a position of its own. Adopting the new identity EARLY would be the
            // one unforgivable act here: the row would say "this server wrote this position"
            // about a position inherited from the server that is gone, and a restore that came
            // back with the same binlog file names — a different `@@server_uuid`, the same
            // `binlog.000001` — would then resume from a position that means something else
            // entirely. The identity moves with the first position this server actually read.
            server_identity: if unreal {
                self.saved
                    .get(INSTANCE_ROW)
                    .and_then(|s| s.server_identity.clone())
            } else {
                Some(self.identity.clone())
            },
            cursor,
        };
        // The pair the row carries decides the rewrite: the position, the server identity, and
        // whether the row carries a cursor at all (the first exact save of a run puts one
        // there). The cursor's TEXT is not compared — see [`same_star_row`], this is lazyview
        // #625's second cause: the consumed set grows when the engine reads back the GTID of
        // its own last save, so a gate on the text would let every save arm the next one
        // forever. The set still rides every write that does happen. `lag_ms` is out of the
        // comparison for the rule rows' reason, in its loudest shape: the reader's distance
        // from the source ages while the dump is merely down, and a gate on it would write the
        // row every tick of an outage.
        if force
            || self
                .star_written
                .as_ref()
                .is_none_or(|w| !same_star_row(self.flavor, w, &star_row))
        {
            rows.push(star_row);
        }
        // The instance-wide binlog lag: the same `stream_lag_ms` the status table's instance row
        // writes (the reader's distance behind the server, seconds).
        if let Some(reg) = &self.metrics {
            reg.set_binlog_lag(self.stream_lag_ms() as f64 / 1000.0);
        }
        // The backpressure fields of `/status` (#282): the same numbers the pause's WARN line
        // names, in memory only.
        let backpressure = json!({
            "paused": self.bp.paused,
            "paused_ms": self.bp.since.map(|s| s.elapsed().as_millis() as u64),
            "buffered_keys": self.buffered_keys,
            "budget_keys": if self.bp.budget == u64::MAX {
                Value::Null
            } else {
                json!(self.bp.budget)
            },
        });
        self.health.set_status(status_json(
            &self.cfg.instance,
            &resume,
            self.stream_lag_ms(),
            self.stream_error.as_deref(),
            self.stmt_dml_ignored,
            self.binlog_incidents,
            self.undecodable.seen,
            summary,
            self.binlog_filtered.iter().cloned().collect(),
            shown,
            backpressure,
        ));
        rows
    }

    /// The status table write, the one statement [`Engine::publish_figures`] exists to keep apart
    /// from: it rides the control connection and it moves what the engine claims to have saved, so
    /// the stream loop never calls it while a source transaction is open.
    ///
    /// The rows are the ones `publish_figures` said moved; nothing here recomputes a figure, and
    /// nothing counts as written until the statement has answered.
    async fn write_status_rows(
        &mut self,
        rows: Vec<status::Write>,
        inner_bounds: bool,
    ) -> Result<()> {
        if rows.is_empty() {
            return Ok(());
        }
        // The write is one transaction: on a timeout the whole attempt is abandoned and
        // the rows stay dirty, so no position is marked written and the next tick retries
        // the same idempotent UPSERTs — a timed-out write never advances a position. The
        // connection is dropped by the heal path during normal operation, or by engine teardown on
        // the bounded shutdown path; the server rolls its orphan transaction back when the socket
        // closes.
        // Chosen from the same fact that decides whether a cursor is ever offered (`Consumed`), so
        // the statement and the row cannot disagree about the column existing.
        let columns = self.consumed.columns();
        if inner_bounds {
            ctl(
                &self.gate.control_stalled,
                "the lazy_wire_fire_status write",
                CONTROL_STATEMENT_TIMEOUT,
                status::write(&mut self.control, &self.cfg.instance, &rows, columns),
            )
            .await?;
        } else {
            status::write(&mut self.control, &self.cfg.instance, &rows, columns).await?;
        }
        for w in rows {
            if w.rule == INSTANCE_ROW {
                let pos = w.pos.clone();
                // The cursor rides with the position: the pair a save wrote to the row becomes
                // what `kept` holds, so a later inexact save rewrites what THIS run saved last —
                // never the value the startup read found, which for the run that first learned a
                // set is nothing, and wiping it strands the next start without a set to resume by.
                let cursor = w.cursor.clone();
                self.star_written = Some(w);
                let saved = self.saved.entry(INSTANCE_ROW.into()).or_default();
                saved.pos = Some(pos);
                saved.cursor = cursor;
            } else if let Some(st) = self.rules.get_mut(&w.rule) {
                let pos = w.pos.clone();
                let rule = w.rule.clone();
                st.dirty = false;
                st.written = Some(w);
                self.saved.entry(rule).or_default().pos = Some(pos);
            }
        }
        Ok(())
    }
}

/// Whether the table's rule row still carries what [`Engine::persist`] would write now: the
/// position, the reset line and the error it records. The name and the `lag_ms` gauge are not
/// compared — [`Engine::persist`] names why (`/status` and the gauges serve the live values
/// from memory every status tick whatever the table holds), and `dirty` is the armed flag
/// behind every site that writes an error or a reset line, so a same-text change cannot hide
/// behind this comparison either.
fn same_rule_row(held: &status::Write, now: &status::Write) -> bool {
    held.pos == now.pos
        && held.reset_state == now.reset_state
        && held.last_error == now.last_error
        && held.last_error_at == now.last_error_at
}

/// Whether the instance row still carries the pair it is for: the position, the server
/// identity that vouches for it, and the cursor's pair — its presence and the position it
/// embeds ([`same_cursor`]).
fn same_star_row(flavor: Flavor, held: &status::Write, now: &status::Write) -> bool {
    held.pos == now.pos
        && held.server_identity == now.server_identity
        && same_cursor(flavor, held.cursor.as_deref(), now.cursor.as_deref())
}

/// The cursor comparison [`same_star_row`] gates on: same presence, and the same `file:pos`
/// the cursor embeds beside its set — NOT the set text. That is lazyview's #625 cause 2
/// stated on this side: every committed transaction's GTID joins [`Consumed`] at `end_txn`,
/// the engine's own status save included, so a gate on the rendered set would let each save
/// arm the next one forever on an otherwise silent source. The pair still moves when it
/// really moves: an exact save embeds the position it stands at, so an embedded position
/// that differs is always a different pair, and the first exact save of a run (no cursor on
/// the row yet) reaches the table. Unparseable text (which only a hand-edited row is) is
/// compared as bytes: the difference is written once, and the row then holds what this run
/// would write, so even that cannot arm a rewrite forever.
fn same_cursor(flavor: Flavor, held: Option<&str>, now: Option<&str>) -> bool {
    match (held, now) {
        (None, None) => true,
        (Some(h), Some(n)) => {
            // `Cursor::none` is only the receiver the parse needs (it selects the flavor's
            // grammar); the parsed cursors carry their own.
            match (flavor.parse_cursor(h), flavor.parse_cursor(n)) {
                (Some(h), Some(n)) => h.to_position() == n.to_position(),
                _ => h == n,
            }
        }
        _ => false,
    }
}

/// Runs a job on its own task; if it panics, a failure is still reported, so the rule's lane
/// is never left taken.
/// Runs one job of one rule and reports its outcome to the engine. `failed` is the outcome
/// to report when the task itself dies (it panicked, or was cancelled): a closure, so a
/// fallback that has to copy the job's data pays for it only on that path — the flush's
/// fallback holds a handle to the flush's own key list and clones it here, if at all.
fn spawn_job(
    tx: mpsc::UnboundedSender<Done>,
    rule: String,
    incarnation: u64,
    failed: impl FnOnce() -> Outcome + Send + 'static,
    job: impl std::future::Future<Output = Outcome> + Send + 'static,
) {
    tokio::spawn(async move {
        let outcome = match tokio::spawn(job).await {
            Ok(o) => o,
            Err(e) => {
                tracing::error!(rule = %rule, "job failed unexpectedly: {e}; the rule retries the job");
                failed()
            }
        };
        let _ = tx.send(Done {
            rule,
            incarnation,
            outcome,
        });
    });
}

/// The reason of a reset a run never finished, from a `reset_state` that still says `pending…` or
/// `running …/…`: the one test the two arms that resume such a run share — `choose_start` after a
/// restart and `add_rule` after an enable/disable — so they cannot drift apart. A state saying
/// `done:`, `missing:` or nothing at all finished, and asks for nothing.
fn unfinished_reset(state: &str) -> Option<String> {
    if state.starts_with("pending") || state.starts_with("running") {
        Some(
            state
                .split_once(": ")
                .map_or("interrupted", |(_, r)| r)
                .to_string(),
        )
    } else {
        None
    }
}

/// The reason [`Engine::serve_request`] gives the run that serves the operator's request.
const REQUESTED_RESET: &str = "reset_requested";
/// The reason of the run a request queues when one was already in flight: the walk the request
/// asks for runs once the one in flight finished, and its line says so.
const REQUESTED_RESET_AGAIN: &str = "reset_requested arrived while the previous reset was running";

/// The reasons a run that serves the operator's request writes — the two texts the request's
/// own arms put into `reset_state`: the fresh one [`Engine::serve_request`] starts, and the
/// one a request that landed mid-run queues behind the run in flight. An unrequested run
/// writes other texts ("new rule", a lost position, …), and both resume arms append
/// "(resumed after restart)" / "(resumed after the rule was added again)" to whatever they
/// carry, so an exact match here never mistakes a run that started on its own for one serving
/// the request the stream carried.
const REQUESTED_RESET_REASONS: [&str; 2] = [REQUESTED_RESET, REQUESTED_RESET_AGAIN];

/// Whether the tail of a `reset_state` line names one of [`REQUESTED_RESET_REASONS`]: the
/// reason stands at the end of the line, bare on a `pending:` line and after the key counter
/// on a `running:` one (`{done}/{total} keys: {reason}`, see `drive_reset`).
fn serves_request_reason(tail: &str) -> bool {
    REQUESTED_RESET_REASONS
        .iter()
        .any(|r| tail == *r || tail.ends_with(&format!(": {r}")))
}

/// The wordings the two resume arms append to a reason they carry over: `choose_start`'s after
/// a restart, and `add_rule`'s after the rule was enabled again.
const RESUMED_SUFFIXES: [&str; 2] = [
    " (resumed after restart)",
    " (resumed after the rule was added again)",
];

/// Whether the run in flight is the carry-over of the run that was serving the operator's
/// request — a [`REQUESTED_RESET_REASONS`] reason with one of [`RESUMED_SUFFIXES`] on the end,
/// the shape the two resume arms write. Such a run is the request's own: the process died
/// under it and the boot took the unfinished walk back up, and the event that started it is
/// what the stream is now replaying. [`Engine::serve_request`] adopts it instead of queueing a
/// second walk, so one request is one walk even across a crash.
fn carried_requested_run(reason: &str) -> bool {
    RESUMED_SUFFIXES
        .iter()
        .find_map(|s| reason.strip_suffix(*s))
        .is_some_and(serves_request_reason)
}

/// The token a `running:` line carries beside the step counter: a short digest of the rule
/// fingerprint — `Rule::fingerprint`, everything the actions are built from (the step bodies
/// and their listing SQL, the templates, and the target definition included), the same string
/// [`Engine::update_rule`] compares when a live rule change restarts a running reset. Only a
/// line whose token matches the loaded rule lets a restart skip its finished steps: a def
/// edited while the process was down ran those steps under a different contract, and the
/// target the new def names may never have seen them. `std`'s SipHash with fixed keys: stable
/// for the life of a build; an upgrade that moved the hash costs one re-walk — the safe
/// direction. A line written without the token (an older version) matches nothing and starts
/// over, as today.
fn fingerprint_digest(fingerprint: &str) -> String {
    let mut h = std::collections::hash_map::DefaultHasher::new();
    fingerprint.hash(&mut h);
    format!("{:08x}", (h.finish() & 0xffff_ffff) as u32)
}

/// The step a saved `running:` line records, and the reason written after its step name:
/// `Some((i - 1, tail))` when `state` still says `running: step {i}/{n} fp{digest} {name}:
/// …`, the token digests the current fingerprint ([`fingerprint_digest`] — a def that moved
/// while the process was down restarts its own walk, the way [`Engine::update_rule`] restarts
/// a changed live run), and the recorded step count and step name still match `steps`.
/// Everything else is `None`: `pending:` (no step was reached yet), a line without the token
/// or with another def's, or a shape this parser does not recognise. Both carry-over arms
/// read the same line through this — [`carried_reset_resume`] for the boot's, and
/// [`Engine::adopt_carried_run`]'s join, which first demands [`carried_requested_run`] on
/// the in-flight reason.
///
/// Skipping the finished steps is safe to do at-least-once: a step advances only after every
/// chunk of it came back answered (`drive_reset` and `on_done`'s reset arms), so their keys
/// each had a send that the target confirmed. The interrupted step is re-run from its own
/// beginning: its key set lived in memory and died with the process, and the saved `done`
/// count lags reality by the persist cadence — a count into a re-listed set is a progress
/// note for `/status`, not a cursor a restart may skip keys by.
fn saved_reset_run<'a>(
    state: &'a str,
    steps: &[model::ResetStep],
    fingerprint: &str,
) -> Option<(usize, &'a str)> {
    let rest = state.strip_prefix("running: step ")?;
    let (idx, rest) = rest.split_once(' ')?;
    let (i, n) = idx.split_once('/')?;
    let i: usize = i.parse().ok()?;
    let n: usize = n.parse().ok()?;
    if i == 0 || i > n || n != steps.len() {
        return None;
    }
    // The digest token sits between the counter and the step name; a line that predates it
    // has the name there, never matches, and the run starts over.
    let (token, rest) = rest.split_once(' ')?;
    if token != format!("fp{}", fingerprint_digest(fingerprint)) {
        return None;
    }
    // `drive_reset` writes the step name after the token, then either the bare reason or
    // `{done}/{total} keys: {reason}`. A name that does not split this way simply never
    // matches and the run starts over.
    let (name, tail) = rest.split_once(": ")?;
    let want = steps.get(i - 1)?;
    if want.name != name {
        return None;
    }
    Some((i - 1, tail))
}

/// The step `choose_start`'s carry-over arm continues a saved run from — the one that
/// started on its own and the one that was serving the operator's request alike: the status
/// row is what says a reset is in flight, so the line vouches for its step through
/// [`saved_reset_run`] alone (no reason test: the finished steps are target-confirmed
/// whoever asked, and a boot that re-walked them would repeat target-wide work the owner
/// forbids). The join [`Engine::adopt_carried_run`] adds its own reason test before
/// trusting the same line.
///
/// The one proof the line cannot carry is that this boot replays from at or below the rule's
/// confirmed point — `choose_start` holds that and enforces it: it resumes only a rule that
/// did NOT lose continuity on this boot (`kept_position`). A rule that did takes no
/// candidate from its saved position and gets no `skip_until`, so the rows a skipped
/// snapshot read would have covered sit in nobody's replay window, and its walk starts over
/// from step 1. With the position kept, nothing is skipped over: the rule's persisted
/// watermark never runs ahead of the core's oldest unflushed mark (`rule_pos` takes it as a
/// floor), so every change the target has not yet seen sits above it and this boot's own
/// replay re-marks it; a finished stray step's keys were delete-confirmed, and the steps
/// from the interrupted one list afresh when their turn comes.
fn carried_reset_resume(
    kept_position: bool,
    state: &str,
    steps: &[model::ResetStep],
    fingerprint: &str,
) -> Option<usize> {
    kept_position.then(|| saved_reset_run(state, steps, fingerprint).map(|(step, _)| step))?
}

fn merge_marks(into: &mut Marks, m: Marks) {
    into.ids.extend(m.ids);
    for (id, query) in m.queries {
        merge_query(&mut into.queries, id, query);
    }
    into.rows += m.rows;
    into.request |= m.request;
}

/// The key as text: the core's form round-trips what `Key::from_text` made.
fn key_text(k: &key::Key) -> String {
    let mut s = String::new();
    k.to_text(&mut s);
    s
}

/// The keys of a flat set as text (a reset batch of snapshot or stray keys).
fn idset_texts(set: &buffer::IdSet) -> Vec<String> {
    set.to_keys().iter().map(key_text).collect()
}

fn first_words(q: &str) -> String {
    let w: Vec<&str> = q.split_whitespace().take(4).collect();
    w.join(" ")
}

/// What the stream loop remembers of the events this build cannot decode (review A-02, the
/// `undecodable` arm): the position its one line named, and how many such events there were since
/// the start. Memory only, like [`Engine::stream_error`]: a boot of a stream that works starts
/// clean, and the tool's tables hold no counters.
#[derive(Debug, Default, PartialEq, Eq)]
struct UndecodableWatch {
    /// The position the last line named. `None` until the first stuck round, and cleared when the
    /// stream delivers again, so any other position — a second stuck one, or the same one after the
    /// stream moved on — gets a line of its own instead of being silent.
    named: Option<Position>,
    /// Events this build could not decode: the `undecodable` field of `/status` and
    /// `lazywf_binlog_undecodable_total` on `/metrics`.
    seen: u64,
}

impl UndecodableWatch {
    /// Registers one refused event at `at` and answers whether a line is due: `true` the first time
    /// a position is named, `false` for the rounds that come back to it (the reader will return to
    /// the same bytes every round of the back-off ladder, and one sentence repeated every five
    /// seconds says nothing new), and `true` again for a position not named yet — a second standstill
    /// must not read as a stream that recovered. The key resets in [`UndecodableWatch::recovered`]
    /// rather than the watch remembering every position it has seen: the idiom of
    /// [`Engine::stmt_dml_last`]. Every event is counted, line or no line: an alert reads the number.
    ///
    /// Split out of [`Engine::on_undecodable_stream_error`] so the unit test can drive it without a
    /// live engine (the `stmt_dml_gate` idiom).
    fn note(&mut self, at: &Position) -> bool {
        self.seen += 1;
        if self.named.as_ref() == Some(at) {
            return false;
        }
        self.named = Some(at.clone());
        true
    }

    /// Registers one refused event whose line the caller logs as it pleases: the fatal rows decode,
    /// which says its one ERROR line and then exits, so there is nothing to rate limit.
    fn count(&mut self) {
        self.seen += 1;
    }

    /// The stream delivered events again: the position it had named is no longer where the reader
    /// stands, so standing still there later is news, and gets its line.
    fn recovered(&mut self) {
        self.named = None;
    }
}

/// What one finished round of the stream loop decided about the reconnect schedule (see
/// [`round_schedule`]).
#[derive(Debug)]
struct RoundSchedule {
    /// The connection delivered events and nothing kept the position: the dump error is no longer
    /// current, and the ladder starts over.
    recovered: bool,
    /// How long to wait before the next connect.
    pause: Duration,
    /// The ladder's next step, for the round after this one.
    backoff: Duration,
}

/// The schedule of the next connect, after a round that ended with the reader disconnected.
///
/// A round is recovered when it delivered and nothing kept the position. Both kinds of kept position
/// mean the next connect fails the same way — a 1236 the server cannot serve, or bytes this build
/// cannot decode (`source::is_undecodable`) — so such a round must not earn the [`STREAM_FAST_PATH`]
/// a stream that is moving earns, nor reset the ladder: that is the difference between waiting for
/// the source or for a deploy at a growing interval, and opening a new connection and dump request
/// on the server five times a second forever with `/livez` green. The schedule says only *when* to
/// connect again, never *from where*: the loop re-reads from the stream's boundary either way, so a
/// refused event is read again by every round until a build that decodes it ships.
///
/// Split out of [`Engine::stream`] so the unit test can drive the ladder without a live engine (the
/// `stmt_dml_gate` idiom).
fn round_schedule(
    delivered: bool,
    hit_1236: bool,
    hit_undecodable: bool,
    backoff: Duration,
) -> RoundSchedule {
    let recovered = delivered && !hit_1236 && !hit_undecodable;
    if recovered {
        return RoundSchedule {
            recovered,
            pause: STREAM_FAST_PATH,
            backoff: STREAM_BACKOFF_FIRST,
        };
    }
    RoundSchedule {
        recovered,
        pause: backoff,
        backoff: (backoff * 2).min(STREAM_BACKOFF_MAX),
    }
}

/// What the stream loop does with an `on_item` failure (see [`on_item_failure`]).
enum ItemFailure {
    /// The rows this build cannot decode: the ruling `source::Undecodable` carries keeps a decode
    /// failure fatal, so the process exits now.
    GiveUp,
    /// Anything else — a source that went away, a control connection that flapped, a catalog that
    /// did not answer: the round ends and the reader dials the stream again from the boundary, on
    /// the generic budget of attempts the loop keeps (see [`OnFail::Reread`]).
    Retry,
}

/// What the loop does with a failed item, once the class is known (the verdict of its `on_fail`).
/// Both outcomes END the round: an item that failed leaves its transaction unread — no route for
/// the table whose catalog did not answer, no marks for the rows that could not be decoded — and
/// the position must not pass rows that were never marked. Carrying on reading was the bug this
/// type's existence makes impossible: the round continued, the commit moved the boundary past
/// those rows, and their keys were lost while the WARN claimed a re-read that never happened
/// (the arm's `heal_control` + `break` were dropped when it moved into the loop's `on_fail`
/// closure at f50f515; the two call sites below are what they came back to).
enum OnFail {
    /// Ends the run with this error.
    GiveUp(anyhow::Error),
    /// Ends the round: the control connection is healed and the stream dialed again from
    /// [`Engine::boundary`], so the transaction the failed item belongs to is read again from its
    /// start (the tail of [`Engine::stream`] is what drops the half-read transaction's state).
    Reread,
}

/// The class of a failed `on_item`. The classification is lazyview's own (`is_undecodable` answers
/// "cannot decode", never "the source went away": a cut read stays `is_transient` and on the generic
/// path), and the consequence is the engine's: once the class is known, re-reading the same boundary
/// ten times reaches the same exit two seconds later, so the attempts are dropped rather than kept.
/// Split out so the unit test can drive the decision without a live engine.
fn on_item_failure(e: &anyhow::Error) -> ItemFailure {
    if source::is_undecodable(e) {
        ItemFailure::GiveUp
    } else {
        ItemFailure::Retry
    }
}

/// How many failed items the loop may end a round on before it says so and stops: enough to ride
/// out a reconnect or a control connection that is on its way back, few enough that a source the
/// engine cannot read is minutes, not an uptime with lost keys. Every one of these attempts ends
/// at the SAME boundary (see [`OnFail::Reread`]), so the count is a real bound and not a wait.
const ITEM_FAILURE_ATTEMPTS: u32 = 10;

/// Counts one `Retry` item against the loop's budget and says what the round does next: the
/// attempt is logged with the position it re-reads from, and the [`ITEM_FAILURE_ATTEMPTS`]th ends
/// the run. `boundary` is the transaction's start — the position the reader will be dialed at —
/// and this never moves it: an item that failed has not been read, and the boundary moves only at
/// a commit (see [`Engine::end_txn`]). Free, so the unit test drives the decision without a live
/// engine or a stream (the [`on_item_failure`] idiom).
fn budget_retry(
    e: anyhow::Error,
    failures: &mut u32,
    failed_at: &mut Option<Position>,
    boundary: &Position,
) -> OnFail {
    *failures += 1;
    *failed_at = Some(boundary.clone());
    if *failures >= ITEM_FAILURE_ATTEMPTS {
        return OnFail::GiveUp(e.context("processing binlog events keeps failing"));
    }
    warn!("processing a binlog event: {e:#}; re-reading from {boundary}");
    OnFail::Reread
}

/// The other half of the budget: what counts as progress is the boundary moving PAST the position
/// the first failure of this run ended at, not another event arriving — while a catalog refuses to
/// answer, every round ends at that same position and the count keeps growing toward the exit.
fn budget_progress(failures: &mut u32, failed_at: &mut Option<Position>, boundary: &Position) {
    if failed_at.as_ref().is_some_and(|p| *boundary > *p) {
        *failures = 0;
        *failed_at = None;
    }
}

/// The ONE WARN line of a round that ended on bytes this build cannot decode: the position the
/// reader keeps coming back to, how long before it comes back, and that the event is neither
/// skipped nor lost. `{e:#}` is lazyview's own line — kind, position, the table when the bytes name
/// one, and what the decoder said — so no words of ours repeat those (`source::Undecodable`'s
/// `Display` is written to be the record an operator gets).
fn warn_undecodable_stream_error(e: &anyhow::Error, at: &Position, retry_in: Duration) {
    warn!(
        at = %at,
        retry_in = ?retry_in,
        "binlog event this build cannot decode: {e:#}; the position is kept, the event is not \
         skipped, reading again in {retry_in:?}; deploy a build that can decode this event"
    );
}

/// The ONE ERROR line of the refused rows of a watched table: the process exits after it, so this
/// line is the whole record. It names kind, table and position as fields an alert can filter on,
/// and quotes the decoder verbatim — which is what `source::Undecodable`'s `Display` is for.
fn error_undecodable_rows(e: &anyhow::Error) {
    match e
        .chain()
        .find_map(|c| c.downcast_ref::<source::Undecodable>())
    {
        Some(u) => tracing::error!(
            kind = %u.kind,
            table = %u.table.as_deref().unwrap_or("unknown"),
            at = %u.position,
            "{u}; deploy a build that can decode this event"
        ),
        // `is_undecodable` also accepts an invalid-data packet the mapper never tagged.
        None => tracing::error!(
            "binlog rows this build cannot decode: {e:#}; deploy a build that can decode this event"
        ),
    }
}

/// The verdict on a position saved by **another server**, as a function of what this server says
/// about itself and the set the saved cursor carries. Pure, so the whole table is tested without
/// a server to ask.
///
/// MySQL/Percona: `gtid_mode` must be `ON` (any other value means `@@GLOBAL.gtid_executed` is not
/// what it claims to be), the server's executed set must contain everything the instance consumed,
/// and nothing the server has purged may be a transaction the instance never consumed — the last
/// is the clean stop before the server's own dump error for a purged set.
///
/// MariaDB: the comparison is `@@GLOBAL.gtid_binlog_state` (what a `FROM` sequence point is
/// checked against, and a superset of `gtid_binlog_pos`), and the state must carry a
/// `domain-server` pair for every domain the set names — a domain missing from it would anchor the
/// dump on a file and position after all, silently (see [`source::dump_state_covers`]).
///
/// Any other flavor, or a source that runs no GTIDs at all (`gtid_mode` off, or an empty state):
/// the caller's fallback, which is what these builds did before the consumed set existed.
/// Whether a parsed set names at least one real transaction. A source id with no transactions
/// (`uuid:`, the number 0 a `SET @@GTID_NEXT` assigns) names none, and such a set anchors nothing:
/// [`lazyview::source::mysql::dump_sids`] refuses to put it on the wire, because a GTID dump that
/// asks for nothing means "from the start of my oldest binlog" to the server.
fn names_a_transaction(set: &source::mysql::GtidSet) -> bool {
    set.values().flatten().any(|&(lo, _)| lo > 0)
}

fn adopt_decision(flavor: Flavor, set: &str, st: &source::GtidState) -> Adopt {
    let consumed = source::parse_set(flavor, set);
    if !names_a_transaction(&consumed) {
        return Adopt::Rebuild(format!("the saved GTID set {set:?} names no transaction"));
    }
    if flavor.is_mysql_family() {
        // `gtid_mode` is what makes the executed answer mean anything: `OFF`, `OFF_PERMISSIVE` or
        // a transitioning `ON_PERMISSIVE` server reports an empty or partial `gtid_executed`, and
        // an empty set covers anything — which is exactly the silent wrong resume the bar names.
        if !st
            .mode
            .as_deref()
            .is_some_and(|m| m.eq_ignore_ascii_case("ON"))
        {
            return Adopt::Rebuild(format!(
                "gtid_mode is {:?}, so what this server says it has executed means nothing",
                st.mode.as_deref().unwrap_or("unreadable")
            ));
        }
        let Some(executed) = st.executed.as_deref().filter(|e| !e.trim().is_empty()) else {
            return Adopt::Rebuild(
                "this server reports no executed GTIDs at all: nothing here was ever written under \
                 a number the consumed set could name"
                    .to_string(),
            );
        };
        let missing = source::mysql::gtid_missing(&consumed, &source::parse_set(flavor, executed));
        if !missing.is_empty() {
            return Adopt::Rebuild(format!(
                "this server has not executed {}, a transaction the instance consumed",
                source::render_set(flavor, &missing)
            ));
        }
        // The server may hold everything consumed and have thrown away something *older* than it
        // (a purged history): the dump would then die mid-stream, so the start is refused here,
        // where the answer is a rebuild with a WARN rather than a reconnect loop.
        if let Some(purged) = st.purged.as_deref().filter(|p| !p.trim().is_empty()) {
            let behind = source::mysql::gtid_missing(&source::parse_set(flavor, purged), &consumed);
            if !behind.is_empty() {
                return Adopt::Rebuild(format!(
                    "this server has purged {}, which the instance never consumed: its binlog \
                     begins after the consumed set",
                    source::render_set(flavor, &behind)
                ));
            }
        }
    } else {
        let Some(state) = st.binlog_state.as_deref().filter(|s| !s.trim().is_empty()) else {
            return Adopt::Rebuild(
                "this server reports no GTID binlog state (gtid_binlog_state empty or \
                 unreadable), so a dump here could not be anchored on a set"
                    .to_string(),
            );
        };
        let stated = source::parse_set(flavor, state);
        let missing = source::mysql::gtid_missing(&consumed, &stated);
        if !missing.is_empty() {
            return Adopt::Rebuild(format!(
                "this server's gtid_binlog_state does not include {}",
                source::render_set(flavor, &missing)
            ));
        }
        // The other direction is the one MariaDB punishes silently: a `domain-server` pair the
        // node has written that the set never names makes the server look for a binlog that
        // begins that domain, and its failure is a dump error, not a refusal.
        if let Some(pair) = source::dump_state_unnamed(state, set) {
            return Adopt::Rebuild(format!(
                "this server's gtid_binlog_state names the source id {pair}, which the consumed \
                 set never named: the dump would anchor on a file and position this server never \
                 wrote"
            ));
        }
    }
    Adopt::Resume(set.to_string())
}

/// The `/livez` status JSON: the instance's stream state and the per-rule summary. The three stream
/// keys are what an operator reads when the reader stands at one position and nothing moves — the
/// dump error it is kept through, the DML the stream could not carry, and the events this build
/// cannot decode. Split out of [`Engine::persist`] so the keys are testable without a connected
/// engine (the `stmt_dml_gate` idiom).
fn status_json(
    instance: &str,
    resume: &Position,
    stream_lag_ms: u64,
    stream_error: Option<&str>,
    statement_events_ignored: u64,
    binlog_incidents: u64,
    undecodable: u64,
    rules: Map<String, Value>,
    binlog_filtered: Vec<String>,
    gtid: Value,
    backpressure: Value,
) -> Value {
    json!({
        "instance": instance,
        // An empty file name is not a position: it is the start of a resume on another server,
        // where the set decides the point and this server's files say nothing about it. `null`
        // rather than the placeholder `:4`, which an operator would read as a broken reader; the
        // `gtid` key beside it is what says where the dump actually opened.
        "position": if resume.file.is_empty() { Value::Null } else { json!(resume.to_string()) },
        "gtid": gtid,
        "stream_lag_ms": stream_lag_ms,
        "stream_error": stream_error,
        "statement_events_ignored": statement_events_ignored,
        "binlog_incidents": binlog_incidents,
        "undecodable": undecodable,
        // The reader's backpressure (#282): what an an operator reads when the reader stands at
        // one position and nothing moves by choice — paused, since when (`paused_ms`), what is
        // buffered against the budget. `budget_keys` is `null` when backpressure is disabled
        // (`LAZYWF_PENDING_BUDGET=0`). In-memory facts only: nothing here is persisted (owner rule).
        "backpressure": backpressure,
        "rules": rules,
        "binlog_filtered_schemas": binlog_filtered,
    })
}

/// The rate-limit entry of `(schema, table)`: its slot, or `None` when the table is new and the
/// map already holds [`MAX_STMT_DML_TABLES`] of them — the key is a name the source states, so
/// the map cannot grow with it (lazyview's is bounded by the tables whose sessions twist
/// `binlog_format`; this one keeps a ceiling as well). The count and the metric keep taking every
/// event; only the per-table lines stop, and `capped` makes sure that is said out loud once.
/// Split out of the method so the unit test can drive it without a live engine.
fn stmt_dml_slot<'a>(
    map: &'a mut HashMap<(String, String), (Option<Instant>, u64)>,
    key: (String, String),
    capped: &mut bool,
) -> Option<&'a mut (Option<Instant>, u64)> {
    if !map.contains_key(&key) && map.len() >= MAX_STMT_DML_TABLES {
        if !*capped {
            *capped = true;
            warn!(
                tables = MAX_STMT_DML_TABLES,
                "too many tables logging DML in statement format: their WARN lines stop, \
                 lazywf_statement_events_ignored_total still counts them; reduce the table count \
                 or set the application session to ROW format"
            );
        }
        return None;
    }
    Some(map.entry(key).or_insert((None, 0)))
}

/// The rate limit of [`Engine::note_statement_dml`] for one (schema, table) entry: `Some(count)`
/// when a line is due, `count` being the events it reports (this one plus those folded since the
/// last line, which the entry forgets as it reports them), and `None` when the event is folded
/// into the next line for that table. `None` for the time of the last line means "none logged
/// yet", so the first event always logs and no arithmetic on the clock is needed to say so:
/// `now - STMT_DML_LOG_INTERVAL` panics when the result would fall before the monotonic clock's
/// origin — on Linux the boot, so a host up for less than the interval would panic on its first
/// statement-format DML. Split out of the method so the unit test can drive it without a live
/// engine.
fn stmt_dml_gate(slot: &mut (Option<Instant>, u64), now: Instant) -> Option<u64> {
    if let Some(last) = slot.0 {
        if now.duration_since(last) < STMT_DML_LOG_INTERVAL {
            slot.1 += 1; // folded into the next line for this table
            return None;
        }
    }
    let count = slot.1 + 1;
    slot.0 = Some(now);
    slot.1 = 0;
    Some(count)
}

/// One WARN line of [`Engine::note_statement_dml`], split out so the unit test can read it back:
/// all it is given is what the operator needs — kind, schema, table, position and the folded
/// count — so no part of the statement, which in statement format carries the row values, can
/// reach the log.
fn warn_statement_dml(d: &crate::sql::StmtDml, at: &Position, count: u64) {
    warn!(
        kind = %d.kind,
        schema = %d.schema,
        table = %d.table,
        at = %at,
        count,
        "DML logged in statement format: its rows are not in the binlog, the rules on this \
         table missed this change; set the application session to ROW format and reset the \
         affected rules"
    );
}

/// One flush: the fence, the `keys_sql` keys, then every key in groups. `keys` is the
/// flush's own list as `spawn_flush` built it, in an `Arc` it shares with its panic
/// fallback: the list is copied only when `keys_sql` resolves keys to add to it, because
/// that is the one thing that must extend it. `lock_confirmed` is the spawn-time snapshot that
/// holds a flush already-parked before its fence; `gate` is the live view of the same two facts,
/// re-read at the last point before the first send so a control failure or an unconfirmed lock
/// that begins during the fence cannot be outrun by this flush (E-2, see the send arm).
async fn flush_job(
    env: &Env,
    rule: &Rule,
    spec: FenceSpec,
    keys: Arc<Vec<String>>,
    queries: &[(String, KeyQuery)],
    // Whether these keys are the hex text of a `binary`-family column, as the route that marked
    // them answered (see [`Buffer::keys_hex`] and [`action::load_docs`]).
    keys_hex: bool,
    lock_confirmed: bool,
    gate: Arc<FireGate>,
) -> Outcome {
    let fail = |e: anyhow::Error, keys: &[String]| Outcome::Flush {
        fired: Fired {
            error: Some(format!("{e:#}")),
            failed_keys: keys.to_vec(),
            ..Default::default()
        },
        keep_queries: true,
        resolved: Vec::new(),
    };
    // No fire without a confirmed lock, even on a fence that answers: the fence rides a pool
    // connection rather than the control connection (see `action::fence_io`), so it can be
    // served while the heal path is still waiting to take the instance lock back. Transient,
    // like a fence that does not answer: the keys go back to the buffer and no position moves.
    if !lock_confirmed {
        return fail(FlushParked.into(), &keys);
    }
    if let Err(e) = action::fence(env, &spec).await {
        return fail(e, &keys);
    }
    // The fence rode a connection of the main account and answered: another source round trip,
    // and the last one a flush will make before its own queries speak for it.
    env.note_source_answered();
    let mut resolved = Vec::new();
    // What `keys_sql` found beyond the keys the rows already marked: kept apart from the
    // shared list so that list stays shared, and appended only below, where the two become
    // the list this flush fires.
    let mut found_keys = Vec::new();
    if !queries.is_empty() {
        match action::resolve_keys(env, queries.iter().map(|(_, q)| q)).await {
            Ok(found) => {
                let mut seen = text_set(keys.iter().map(String::as_str));
                for k in found {
                    if seen.insert(key::Key::from_text(&k)) {
                        found_keys.push(k.clone());
                        resolved.push(k);
                    }
                }
            }
            Err(e) => return fail(e, &keys),
        }
    }
    if keys.is_empty() && found_keys.is_empty() {
        return Outcome::Flush {
            fired: Fired::default(),
            keep_queries: false,
            resolved,
        };
    }
    // E-2: the last look before the send. `lock_confirmed` above is the spawn-time snapshot; the
    // fence rode a pool connection and answered for a node the control connection has since left
    // behind, and `resolve_keys` ran on the query pool — so either flag can have flipped while
    // this flush was busy, and firing on that would be firing without a confirmed lock. A park
    // here is exactly the before-the-fence park: the flush's keys go back to the buffer, no
    // position moves, no strike is counted, and the `keys_sql` findings are simply owed to the
    // retry (the queries are kept). One read of the shared pair per flush, never per key.
    if gate.parked() {
        return fail(FlushParked.into(), &keys);
    }
    let fired = if found_keys.is_empty() {
        action::fire_keys(env, rule, &keys, rule::ACTION, Value::Null, None, keys_hex).await
    } else {
        let mut all = (*keys).clone();
        all.extend(found_keys);
        action::fire_keys(env, rule, &all, rule::ACTION, Value::Null, None, keys_hex).await
    };
    Outcome::Flush {
        fired,
        keep_queries: false,
        resolved,
    }
}

/// The rows event a test hands `on_rows`: a real
/// [`DecodedRows`](lazyview::binlog::DecodedRows), built with lazyview's `testkit` seam and shared
/// by the tests that drive the row path.
#[cfg(test)]
#[path = "tests/test_images.rs"]
mod test_images;

#[cfg(test)]
#[path = "tests/engine.rs"]
mod tests;

#[cfg(test)]
#[path = "tests/engine_keysql_dedup_tests.rs"]
mod keysql_dedup_tests;

#[cfg(test)]
#[path = "tests/engine_batch_tests.rs"]
mod batch_tests;

#[cfg(test)]
#[path = "tests/engine_stream_verdict_tests.rs"]
mod stream_verdict_tests;

#[cfg(test)]
#[path = "tests/engine_undecodable_tests.rs"]
mod undecodable_tests;

#[cfg(test)]
#[path = "tests/engine_hotpath_alloc_tests.rs"]
mod hotpath_alloc_tests;

#[cfg(test)]
#[path = "tests/engine_flush_alloc_tests.rs"]
mod flush_alloc_tests;

#[cfg(test)]
#[path = "tests/engine_schedule_batch_tests.rs"]
mod schedule_batch_tests;

#[cfg(test)]
#[path = "tests/engine_binary_key_tests.rs"]
mod binary_key_tests;
#[cfg(test)]
#[path = "tests/engine_hex_render_tests.rs"]
mod hex_render_tests;
#[cfg(test)]
#[path = "tests/engine_lossy_key_tests.rs"]
mod lossy_key_tests;
#[cfg(test)]
#[path = "tests/engine_short_image_tests.rs"]
mod short_image_tests;
#[cfg(test)]
#[path = "tests/engine_skip_kinds_tests.rs"]
mod skip_kinds_tests;

#[cfg(test)]
#[path = "tests/engine_route_cache_tests.rs"]
mod route_cache_tests;

#[cfg(test)]
#[path = "tests/engine_source_clock_tests.rs"]
mod source_clock_tests;

#[cfg(test)]
#[path = "tests/engine_control_stall_tests.rs"]
mod control_stall_tests;

#[cfg(test)]
#[path = "tests/query_stall_tests.rs"]
mod query_stall_tests;

#[cfg(test)]
#[path = "tests/query_io_tests.rs"]
mod query_io_tests;

#[cfg(test)]
#[path = "tests/engine_fire_gate_tests.rs"]
mod fire_gate_tests;

#[cfg(test)]
#[path = "tests/engine_gtid_set_tests.rs"]
mod gtid_set_tests;

#[cfg(test)]
#[path = "tests/engine_backpressure_decision_tests.rs"]
mod backpressure_decision_tests;

#[cfg(test)]
#[path = "tests/engine_status_tick_tests.rs"]
mod status_tick_tests;

#[cfg(test)]
#[path = "tests/engine_bp1_alloc_tests.rs"]
mod bp1_alloc_tests;
