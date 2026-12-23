//! Time-to-synced benchmark.
//!
//! Measures the wall-clock latency of a watched-table change from the commit the client saw to the
//! moment the change is observable end to end, on ONE host monotonic clock. The engine runs
//! in-process in this test binary (the way the suite runs it, [`common::Instance`]), so t0, t1a and
//! t1b are all [`Instant`] stamps from this one process: no cross-host clock, and no `/proc` witness
//! of the engine (suites run in their own PID namespace, so a container-bound witness would read
//! nothing here; none is used).
//!
//! Definitions, fixed before measuring:
//!
//! * **t0** — the instant the committed statement returns to the client: taken immediately after
//!   [`mysql_async::Conn::query_drop`] on a write connection opened before the measurement window,
//!   so it excludes connect and equals the commit-ack the client saw.
//! * **t1a `sink_seen`** — the instant the expected result is observable *in the sink*, read the way
//!   the suite reads it (`tests/common/mod.rs`, `fired()`): the key present, whole, with the
//!   expected payload. Redis/Valkey: the engine's own RESP client
//!   ([`lazy_wire_fire::targets::redis::Client`]) answering `GET` (one `MGET` for the bulk leg) with
//!   exactly the expected bytes. PostgreSQL: `tokio_postgres` selecting the row back with the
//!   expected document. **This is the headline number.**
//! * **t1b `confirmed`** — the instant the engine's own `/status` — read from memory through
//!   [`common::Instance`]`::health.status()`, never the `lazy_wire_fire_status` table — attests that
//!   THIS rule applied THIS change. Three things must hold together, in one read:
//!   1. the rule's own `actions_ok` counter is greater than its settled pre-sample value (it moves
//!      only when one of this rule's actions met `expect`),
//!   2. the rule's `confirmed_through` is at or beyond the binlog end the statement left behind
//!      (`SHOW BINARY LOG STATUS` / `SHOW MASTER STATUS` taken immediately after the commit
//!      returned), and
//!   3. the rule is settled: `pending_keys == 0`, `firing == false`, and no reset walking (the
//!      engine's own reading, `unfinished_reset`: `pending…`/`running…` owe steps; `none`, `done:`
//!      and `missing:` ask for nothing).
//!
//!   The live position alone would not be a witness: `confirmed_through` follows the stream
//!   boundary and can move on another writer's events. It is the `actions_ok` gate that makes t1b
//!   mean this sample. The saved `position` and live `confirmed_through` are both written to the
//!   CSV `notes` column, so every sample can be checked against its own witnesses.
//!
//! `lazy_wire_fire_status.lag_ms` and `.updated_at` are deliberately not used as latency:
//! `docs/reference.md` (the status-table section) is explicit that they are gauges, not claims — a
//! row is written only when its content changes, between transactions, on a control connection that
//! answers, and an idle instance writes nothing at all, so what stands in the table is the value at
//! its last write. `/status` is the live figure, republished from memory every `LAZYWF_STATUS_MS`,
//! which is why t1b is quantized by that cadence and reported apart from t1a.
//!
//! Percentiles: **nearest-rank** (inverse-EMA CDF) on the ascending-sorted samples — index
//! `ceil(p·n)`, 1-based, always an observed sample. Raw samples are published verbatim, one CSV per
//! leg, so anyone can recompute them another way.
//!
//! Run through the suite lock with `scripts/bench.sh` (or `make bench`):
//!
//! ```text
//! BENCH_SERVER=mysql84 BENCH_LEGS=A,B,C,D make bench
//! ```
#![allow(clippy::needless_range_loop)]

use std::fs::OpenOptions;
use std::io::Write;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use lazy_wire_fire::config::Config;
use lazy_wire_fire::targets::redis::{Client, RedisAddr, Reply};
use lazy_wire_fire::tls::TlsSpec;
use mysql_async::prelude::*;
use mysql_async::{Conn, Opts};

mod common;
use common::{config, run_suffix, tables, wait_scale, Db, Instance};

const REDIS_PW: &str = "redispw";
const VALKEY_PW: &str = "valkeypw";
const VALKEY_USER: &str = "lazywf";
const PG_DSN: &str = "host=127.0.0.1 port=34432 user=postgres password=pgpw dbname=sink";

/// The engine env the harness pins, reported with every number.
///
/// `LAZYWF_STATUS_MS` is pinned to the floor the code allows (`src/config.rs`:
/// `ms("LAZYWF_STATUS_MS", 5_000)?.max(100 ms)`) so t1b is as fine-grained as the product permits;
/// the production default is 5000 ms and the report names both. None of these is a bound tuned to
/// improve a latency figure: the flush is due when the rule's own `debounce_ms` says, and no timeout
/// in here is allowed to pass a sample — a sample that needs one is discarded, not accepted.
const ENV_PIN: &[(&str, &str)] = &[
    ("LAZYWF_STATUS_MS", "100"),
    ("LAZYWF_CONFIG_POLL_MS", "200"),
    ("LAZYWF_HEARTBEAT_MS", "1000"),
    ("LAZYWF_MAX_BACKOFF_MS", "800"),
    ("LAZYWF_STOP_GRACE_MS", "1000"),
    ("LAZYWF_ALLOWED_HOSTS", "*"),
    ("LAZYWF_HEALTH_ADDR", "off"),
];

/// A measure that never happened inside its window.
const MISS: u64 = u64::MAX;

fn cmd(a: &[&str]) -> Vec<Vec<u8>> {
    a.iter().map(|s| s.as_bytes().to_vec()).collect()
}

/// The payload a sample writes and the sink must show: unique per (id, run), ASCII, no quote
/// characters, so it is safe as a SQL string literal and exact as a Redis value. A key left by an
/// earlier run fails the payload test, so a stale key can never pass a sample.
fn payload(run: &str, id: i64) -> String {
    format!("{{\"n\":{id},\"r\":\"{run}\"}}")
}

fn env_int(k: &str, d: usize) -> usize {
    std::env::var(k)
        .ok()
        .and_then(|v| v.trim().parse().ok())
        .unwrap_or(d)
}

fn legs_requested() -> Vec<String> {
    let s = std::env::var("BENCH_LEGS").unwrap_or_else(|_| "A,B,C,D".into());
    if s.trim().eq_ignore_ascii_case("all") {
        return ["A", "B", "C", "D"].iter().map(|x| x.to_string()).collect();
    }
    s.split(',')
        .map(|x| x.trim().to_uppercase())
        .filter(|x| !x.is_empty())
        .collect()
}

fn cfg(db: &Db) -> Config {
    config(db, ENV_PIN)
}

// ————————————————————————————————————————— status, witnesses, statistics

/// One rule's live `/status` slice, read from the engine's memory (`src/health.rs`).
#[derive(Clone, Debug)]
struct RuleStat {
    position: String,
    confirmed_through: String,
    pending_keys: u64,
    firing: bool,
    reset: String,
    /// The rule's own counters. `actions_ok` is what makes t1b sound: it moves only when one of
    /// THIS rule's actions met `expect`, so a sample cannot be credited to work another writer on the
    /// same server did.
    actions_ok: u64,
    actions_failed: u64,
    events: u64,
    /// The rule's own refusal, if it has one: a registration error or the last action failure. A
    /// sample that times out says this in its `notes`, so a silent refusal is never mistaken for a
    /// slow sync.
    err: String,
    /// The instance's own figures from the same `/status` read, kept so a timeout can say whether
    /// the READER was behind (`stream_lag_ms` large, `eng_position` below the sample's target) or
    /// whether the reader was at the head and only this rule's reported position had not been
    /// allowed up yet (`rule_pos` is the engine-wide settled position, clamped by any rule's
    /// unflushed marks — so a busy sibling rule can hold it).
    eng_position: String,
    stream_lag_ms: u64,
    source_lag_seconds: f64,
}

fn rule_stat(inst: &Instance, rule: &str) -> Option<RuleStat> {
    let s = inst.health.status();
    let r = s.get("rules")?.get(rule)?;
    let num = |k: &str| r.get(k).and_then(|v| v.as_u64());
    let err = r
        .get("error")
        .and_then(|v| v.as_str())
        .or_else(|| {
            r.get("last_error")
                .and_then(|v| v.get("message"))
                .and_then(|v| v.as_str())
        })
        .unwrap_or("none")
        .to_string();
    Some(RuleStat {
        position: r.get("position")?.as_str()?.to_string(),
        confirmed_through: r.get("confirmed_through")?.as_str()?.to_string(),
        pending_keys: num("pending_keys")?,
        firing: r.get("firing")?.as_bool()?,
        reset: r
            .get("reset")
            .and_then(|v| v.as_str())
            .unwrap_or("none")
            .to_string(),
        actions_ok: num("actions_ok")?,
        actions_failed: num("actions_failed")?,
        events: num("events")?,
        err,
        eng_position: s
            .get("position")
            .and_then(|v| v.as_str())
            .unwrap_or("null")
            .to_string(),
        stream_lag_ms: s
            .get("stream_lag_ms")
            .and_then(|v| v.as_u64())
            .unwrap_or(u64::MAX),
        source_lag_seconds: r
            .get("source_lag_seconds")
            .and_then(|v| v.as_f64())
            .unwrap_or(f64::NAN),
    })
}

/// Whether `/status`'s `reset` says the rule still owes a walk. The two arms are the engine's own
/// ([`src/engine.rs`], `unfinished_reset`): `pending…` or `running …` is a reset in flight, whose
/// steps move the position on their own and so could be mistaken for a sample's change; `none`,
/// `done:` and `missing:` ask for nothing. `missing:` matters here: it is where a rule with no
/// `reset_steps` sits for its whole life ("continuity lost (first start)"), so reading it as "still
/// working" would make every sample of the bench wait forever.
fn unfinished_reset(state: &str) -> bool {
    state.starts_with("pending") || state.starts_with("running")
}

/// A rule is settled when nothing is buffered, no lane is in flight and no reset is walking.
fn settled(st: &RuleStat) -> bool {
    st.pending_keys == 0 && !st.firing && !unfinished_reset(&st.reset)
}

/// The pre-change baseline: the rule settled and its position unchanged across two reads a status
/// period apart. Requiring a still position is what lets a later move be attributed to THIS sample
/// and not to a trailing one. Bounded, and reports `Err` instead of panicking: a rule that will not
/// quiet down discards the sample (named in `discarded-*.txt`), it does not abort the leg. Nothing
/// was timed when the baseline fails — the statement had not been written yet — so such a sample is
/// a pre-sample discard, and the `Err` says which gate stayed open (`pending_keys`, `firing` or
/// `reset`) with the rule's whole `/status` slice as the witness.
async fn settled_baseline(inst: &Instance, rule: &str) -> Result<RuleStat, String> {
    let until = Instant::now() + Duration::from_secs(30);
    let mut last: Option<RuleStat> = None;
    let mut reads = 0u64;
    loop {
        reads += 1;
        let st = rule_stat(inst, rule);
        if let Some(st) = st.clone() {
            last = Some(st);
        }
        if let Some(st) = st.filter(settled) {
            tokio::time::sleep(Duration::from_millis(230)).await;
            if let Some(st2) = rule_stat(inst, rule) {
                // Settled, and nothing the rule did is still waiting to be published: the position
                // AND its own counters unchanged across two reads a status period apart. A publish
                // that is still in flight would otherwise be credited to the sample about to start.
                if settled(&st2)
                    && st2.position == st.position
                    && st2.actions_ok == st.actions_ok
                    && st2.events == st.events
                {
                    return Ok(st);
                }
            }
        }
        if Instant::now() > until {
            return Err(match last {
                Some(st) => format!(
                    "rule {rule} never quieted for a baseline in {reads} reads: pending={} firing={} reset={} err={} pos={} eng_pos={} stream_lag_ms={} src_lag_s={}",
                    st.pending_keys,
                    st.firing,
                    st.reset,
                    st.err,
                    st.position,
                    st.eng_position,
                    st.stream_lag_ms,
                    st.source_lag_seconds,
                ),
                None => format!("no /status slice for rule {rule} in {reads} reads"),
            });
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// A `/status` position as `(file, offset)`: the text is `file:pos` with an optional `[g=…]` GTID
/// tail (`src/status.rs`), and comparing the pair is what "advanced past" means. `None` when the text
/// is not a position (an empty file name is `null` in `/status`, and a rule that never applied
/// anything has nothing to be past).
fn parse_pos(s: &str) -> Option<(String, u64)> {
    let head = s.split('[').next().unwrap_or(s).trim();
    let (file, pos) = head.rsplit_once(':')?;
    if file.is_empty() {
        return None;
    }
    Some((file.to_string(), pos.trim().parse().ok()?))
}

/// Whether position `a` is at or after position `b`. Same file: the offset decides. Different files:
/// the file name decides, which is the server's own ordering (`binlog.000004` after `binlog.000003`).
fn pos_at_least(a: &(String, u64), b: &(String, u64)) -> bool {
    if a.0 == b.0 {
        a.1 >= b.1
    } else {
        a.0.as_str() > b.0.as_str()
    }
}

/// Where the server's binlog has reached at this moment, on a connection the caller owns. The
/// statement's own end is a `SHOW … LOG STATUS` taken right after its commit returns, and it is the
/// bound a rule's `confirmed_through` has to pass before the change can be called confirmed. The verb is
/// `SHOW BINARY LOG STATUS` from MySQL 8.2 on (the suite's `binlog_end` makes the same choice);
/// MariaDB keeps `SHOW MASTER STATUS`.
async fn binlog_end(c: &mut Conn) -> (String, u64) {
    let (major, minor, _) = c.server_version();
    let q = if (major > 8 || (major == 8 && minor >= 2)) && major < 10 {
        "SHOW BINARY LOG STATUS"
    } else {
        "SHOW MASTER STATUS"
    };
    let row: mysql_async::Row = match c.query_first(q).await {
        Ok(Some(r)) => r,
        _ => c.query_first("SHOW MASTER STATUS").await.unwrap().unwrap(),
    };
    (
        row.get::<String, _>(0).unwrap(),
        row.get::<u64, _>(1).unwrap(),
    )
}

/// Host load witness: the host-wide aggregate files the suite's own `wait_scale()` reads
/// (`/proc/loadavg`, `/proc/pressure/io`) — load evidence, not a per-pid witness of the engine.
/// `None` for a figure the kernel did not give (a file unreadable, or PSI disabled at boot).
fn host_load() -> (Option<f64>, Option<f64>, f64) {
    let load_per_core = std::fs::read_to_string("/proc/loadavg")
        .ok()
        .and_then(|s| {
            s.split_whitespace()
                .next()
                .and_then(|v| v.parse::<f64>().ok())
        })
        .zip(std::thread::available_parallelism().ok())
        .map(|(l, c)| l / c.get() as f64);
    let psi = std::fs::read_to_string("/proc/pressure/io")
        .ok()
        .and_then(|s| {
            s.lines().find(|l| l.starts_with("some")).and_then(|l| {
                l.split_whitespace()
                    .find_map(|t| t.strip_prefix("avg10="))
                    .and_then(|v| v.parse::<f64>().ok())
            })
        });
    (load_per_core, psi, wait_scale())
}

/// Waits for the shared box to leave a gap before a sample is written, bounded. This is NOT a way to
/// improve a number: the samples it lets through are judged by exactly the same discard gate
/// ([`load_witness`]) as a sample written into the storm, and what it saves is the wasted work of
/// writing samples that gate would throw away. The gate is `load/core < 1.2` — strictly below the
/// 1.5 the discard rule uses, so a gap that opens is not immediately a discard — plus `io PSI < 25 %`
/// except on legs whose own workload creates the I/O (leg C's noise writer, and it alone: legs A, B and
/// D ask for the I/O half too, because a sample written while the box is flushing someone else's data
/// is a sample the discard gate below throws away). A sample whose gate
/// never opens is simply not written: it is not a discarded measurement, because nothing was
/// measured, and it does not count against the leg's `n`. The counters are published in the summary.
async fn await_quiet(rule: &str, io_matters: bool) -> (Duration, bool) {
    let spent = Duration::from_micros(GATE_WAIT_US.load(Ordering::Relaxed));
    let budget_left = GATE_BUDGET.saturating_sub(spent);
    if budget_left.is_zero() {
        // The leg's waiting budget is gone: stop gating and measure, letting the discard gate judge
        // every sample. The leg then terminates on its own schedule and its summary says how much it
        // waited and what it threw away.
        return (Duration::ZERO, false);
    }
    let start = Instant::now();
    let gave_up = loop {
        let (load, psi, _) = host_load();
        let cpu_ok = load.is_none_or(|v| v < 1.2);
        let io_ok = !io_matters || psi.is_none_or(|v| v < 25.0);
        if cpu_ok && io_ok {
            break false;
        }
        if start.elapsed() > Duration::from_secs(30).min(budget_left) {
            break true;
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
    };
    let waited = start.elapsed();
    GATE_WAITS.fetch_add(1, Ordering::Relaxed);
    GATE_WAIT_US.fetch_add(waited.as_micros() as u64, Ordering::Relaxed);
    GATE_WAIT_MAX.fetch_max(waited.as_micros() as u64, Ordering::Relaxed);
    if gave_up {
        GATE_GIVEUP.fetch_add(1, Ordering::Relaxed);
        eprintln!("bench {rule}: the box stayed loaded through a gate wait ({waited:?})");
    }
    (waited, gave_up)
}

/// Gate accounting for the leg that is running (reset per leg).
static GATE_WAITS: AtomicU64 = AtomicU64::new(0);
static GATE_WAIT_US: AtomicU64 = AtomicU64::new(0);
static GATE_WAIT_MAX: AtomicU64 = AtomicU64::new(0);
static GATE_GIVEUP: AtomicU64 = AtomicU64::new(0);

/// How long one leg may spend waiting for the box in total, across all its samples: a shared host can
/// be busy for longer than a bench should wait, and a leg that ran out of budget says so in its
/// summary rather than running until tomorrow.
const GATE_BUDGET: Duration = Duration::from_secs(600);

fn gate_line(leg: &str) -> String {
    let waits = GATE_WAITS.swap(0, Ordering::Relaxed);
    let us = GATE_WAIT_US.swap(0, Ordering::Relaxed);
    let max = GATE_WAIT_MAX.swap(0, Ordering::Relaxed);
    let gave = GATE_GIVEUP.swap(0, Ordering::Relaxed);
    format!(
        "gate {leg}: waited for a quiet box on {waits} attempts, total {} s, max {} s, gave up {gave} \
         (budget {} s per leg; a give-up sample is not written and not counted in n)",
        us / 1_000_000,
        max / 1_000_000,
        GATE_BUDGET.as_secs(),
    )
}

/// Host load witness for a sample: the same figures as [`host_load`], rendered, plus the discard
/// decision.
fn load_witness() -> (String, bool) {
    let (load_per_core, psi, scale) = host_load();
    let line = format!(
        "wait scale {scale} (load/core {}, io stall {})",
        load_per_core.map_or("n/a".to_string(), |v| format!("{v:.2}")),
        psi.map_or("n/a".to_string(), |p| format!("{p:.0}%")),
    );
    // Discard-and-name a sample the box throttled, so the p99 stays the product's and not a
    // neighbour's. `wait_scale` grows above 1 only on a measurably loaded box; 2.0 is "twice what an
    // idle box needs".
    let throttled =
        scale >= 2.0 || load_per_core.is_some_and(|v| v > 1.5) || psi.is_some_and(|p| p > 25.0);
    (line, throttled)
}

/// Nearest-rank percentile of an ascending-sorted slice: index `ceil(p·n)`, 1-based, clamped to an
/// existing sample.
fn nearest_rank(sorted: &[f64], p: f64) -> Option<f64> {
    let n = sorted.len();
    if n == 0 {
        return None;
    }
    let idx = (p * n as f64).ceil() as usize;
    Some(sorted[idx.max(1).min(n) - 1])
}

/// Kept samples for one measure, plus a count of everything thrown away and why.
struct Agg {
    kept: Vec<f64>,
    dropped_throttled: usize,
    dropped_timeout: usize,
    dropped_unsettled: usize,
    warmup: usize,
}

impl Agg {
    fn new(warmup: usize) -> Agg {
        Agg {
            kept: Vec::new(),
            dropped_throttled: 0,
            dropped_timeout: 0,
            dropped_unsettled: 0,
            warmup,
        }
    }
    fn push(&mut self, v: f64) {
        self.kept.push(v);
    }
    fn drop(&mut self, reason: &str) {
        match reason {
            "throttled" => self.dropped_throttled += 1,
            "not-settled" => self.dropped_unsettled += 1,
            _ => self.dropped_timeout += 1,
        }
    }
    fn report(&self, label: &str, out: &mut dyn Write) {
        let mut s = self.kept.clone();
        s.sort_by(|a, b| a.partial_cmp(b).unwrap());
        let g = |p: f64| {
            nearest_rank(&s, p)
                .map(|v| format!("{v:.0}"))
                .unwrap_or_else(|| "-".into())
        };
        let line = format!(
            "{label}: n={} p50={} p75={} p90={} p99={} max={} [discarded: warmup {} throttled {} timeout {} unsettled {}]",
            s.len(),
            g(0.50),
            g(0.75),
            g(0.90),
            g(0.99),
            g(1.0),
            self.warmup,
            self.dropped_throttled,
            self.dropped_timeout,
            self.dropped_unsettled,
        );
        eprintln!("{line}");
        let _ = writeln!(out, "{line}");
    }
}

/// One leg's raw CSV: `leg,id,t0_us,t_sink_us,t_conf_us,sink_delta_us,notes`. Appended per sample, so
/// a leg interrupted mid-run still leaves everything it measured on disk.
struct Csv {
    path: std::path::PathBuf,
}

impl Csv {
    fn open(out: &str, name: &str) -> Csv {
        std::fs::create_dir_all(out).unwrap();
        let path = std::path::Path::new(out).join(format!("{name}.csv"));
        let mut f = OpenOptions::new()
            .create(true)
            .write(true)
            .truncate(true)
            .open(&path)
            .unwrap();
        writeln!(f, "leg,id,t0_us,t_sink_us,t_conf_us,sink_delta_us,notes").unwrap();
        f.flush().unwrap();
        Csv { path }
    }
    fn line(&self, leg: &str, id: usize, t0: u64, ts: u64, tc: u64, notes: &str) {
        let delta = if ts != MISS && tc != MISS {
            (ts as i64 - tc as i64).to_string()
        } else {
            String::new()
        };
        let mut f = OpenOptions::new().append(true).open(&self.path).unwrap();
        let _ = writeln!(f, "{leg},{id},{t0},{ts},{tc},{delta},{notes}");
    }
}

/// The timed write connection: opened before the window and held for the leg, so t0 excludes connect
/// and each statement pays only its own commit.
async fn write_conn(db: &Db) -> Conn {
    Conn::new(Opts::from_url(&db.dsn).unwrap()).await.unwrap()
}

/// One timed sample on one rule: take the baseline, commit one statement, then poll the sink
/// predicate and the engine's own status on one clock until both are observed or the window closes.
///
/// The poll is deliberately tight: no artificial sleep that would quantize t1a above the sink's own
/// round-trip. Each sink probe is a network await, which is what paces the loop; the status read is
/// an in-process memory read, so it costs a lock.
#[allow(clippy::too_many_arguments)]
async fn timed_round<P, F>(
    conn: &mut Conn,
    inst: &Instance,
    rule: &str,
    io_matters: bool,
    sql: String,
    id: i64,
    base: &Instant,
    mut present: P,
) -> Round
where
    P: FnMut(i64) -> F,
    F: std::future::Future<Output = bool>,
{
    // Write only in a gap on the shared box (bounded, counted, published — see `await_quiet`).
    let (gate_wait, _) = await_quiet(rule, io_matters).await;
    let b = match settled_baseline(inst, rule).await {
        Ok(b) => b,
        // A pre-sample discard: the statement was never written, so no latency was measured and
        // none is being hidden. The reason is `unsettled`, not `timeout`.
        Err(note) => return (None, "unsettled", note),
    };
    conn.query_drop(&sql).await.unwrap();
    let t0 = base.elapsed().as_micros() as u64;
    // The bound this sample's position has to pass: where the binlog stood the moment this
    // statement's commit returned. It costs one round-trip on the write connection, taken after t0,
    // so it charges nothing to t0 (named in the report as part of the poll's fixed overhead).
    let target = binlog_end(conn).await;
    let mut ts = MISS;
    let mut tc = MISS;
    let mut t_attest = MISS;
    let mut t_pos = MISS;
    let mut last: Option<RuleStat> = None;
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        if ts == MISS && present(id).await {
            ts = base.elapsed().as_micros() as u64;
        }
        if let Some(st) = rule_stat(inst, rule) {
            let quiet = settled(&st);
            // The engine's own attestation: this rule's `actions_ok` moved, which happens only when
            // one of ITS actions met `expect`.
            if t_attest == MISS && quiet && st.actions_ok > b.actions_ok {
                t_attest = base.elapsed().as_micros() as u64;
            }
            // The confirmed position past the change: the rule's live `/status` watermark at or
            // beyond the binlog end this statement left behind. It may cross the engine's own
            // bookkeeping transactions after this rule's actions are confirmed. Held by the
            // attestation above, because on a busy server it can move on another writer's events.
            if t_pos == MISS && quiet && st.actions_ok > b.actions_ok {
                if let Some(p) = parse_pos(&st.confirmed_through) {
                    if pos_at_least(&p, &target) {
                        t_pos = base.elapsed().as_micros() as u64;
                    }
                }
            }
            if tc == MISS && t_attest != MISS && t_pos != MISS {
                tc = base.elapsed().as_micros() as u64;
            }
            last = Some(st);
        }
        if (ts != MISS && tc != MISS) || Instant::now() > deadline {
            break;
        }
        // Cooperative, not a busy spin: three of these loops (leg B) on one task would otherwise
        // keep the runtime's worker so busy that the ENGINE's own task waits for a turn, and the
        // measurement would be the harness starving the thing it measures. `yield_now` puts this task
        // behind any ready one (the engine's reader and lane tasks) and costs nothing when nothing
        // else is runnable — unlike a sleep, it does not quantize t1a.
        tokio::task::yield_now().await;
    }
    let st = match last {
        Some(st) => st,
        None => return (None, "timeout", format!("no /status slice for rule {rule}")),
    };
    let sub = format!(
        "attest_us={} pos_us={} act+={} fail+={} ev+={} target={}:{} rule_pos={} confirmed_through={} eng_pos={} stream_lag_ms={} src_lag_s={} gate_us={}",
        t_attest,
        t_pos,
        st.actions_ok.saturating_sub(b.actions_ok),
        st.actions_failed.saturating_sub(b.actions_failed),
        st.events.saturating_sub(b.events),
        target.0,
        target.1,
        st.position,
        st.confirmed_through,
        st.eng_position,
        st.stream_lag_ms,
        st.source_lag_seconds,
        gate_wait.as_micros(),
    );
    if ts == MISS || tc == MISS {
        // Say what the engine was doing when the window closed: the witness a reader needs to tell
        // "slow" from "refused" from "stuck behind a lane".
        let note = format!(
            "sink_miss={} conf_miss={} pending={} firing={} reset={} err={} {}",
            ts == MISS,
            tc == MISS,
            st.pending_keys,
            st.firing,
            st.reset,
            st.err,
            sub,
        );
        return (None, "timeout", note);
    }
    (Some((t0, ts, tc)), "ok", sub)
}

/// What one timed round reports: the stamps (or `None`), why it was discarded (`"ok"` when it was
/// kept), and the witnesses to publish with it. The reason is a `&'static str` so the discard counters
/// in `Agg` and the CSV stay one vocabulary: `ok`, `timeout`, `unsettled`, `throttled`.
type Round = (Option<(u64, u64, u64)>, &'static str, String);

/// Writes the CSV line and either keeps the sample or discards it with a named reason.
#[allow(clippy::too_many_arguments)]
fn record(
    csv: &Csv,
    leg: &str,
    sid: usize,
    id: i64,
    got: Round,
    throttled: bool,
    line: &str,
    sink: &mut Agg,
    conf: &mut Agg,
    delta: &mut Agg,
    drops: &mut Vec<String>,
) {
    let (got, reason, note) = got;
    let (t0, ts, tc, reason) = match got {
        None => (MISS, MISS, MISS, reason),
        Some((t0, ts, tc)) if throttled => (t0, ts, tc, "throttled"),
        Some((t0, ts, tc)) => {
            csv.line(leg, sid, t0, ts, tc, &format!("kept {note}"));
            sink.push((ts - t0) as f64);
            conf.push((tc - t0) as f64);
            delta.push((ts as i64 - tc as i64) as f64);
            return;
        }
    };
    // A discarded sample still gets its raw line: nothing is hidden from the published data. The
    // note carries what the engine's `/status` said when the window closed.
    csv.line(leg, sid, t0, ts, tc, &format!("DROP:{reason}"));
    drops.push(format!(
        "{leg} sample {sid} (id {id}) {reason}: {line}; {note}"
    ));
    for a in [&mut *sink, &mut *conf, &mut *delta] {
        a.drop(reason);
    }
}

fn open_text(out: &str, name: &str) -> std::fs::File {
    std::fs::create_dir_all(out).unwrap();
    OpenOptions::new()
        .create(true)
        .write(true)
        .truncate(true)
        .open(std::path::Path::new(out).join(name))
        .unwrap()
}

/// One round of leg B: the three lanes commit in the same scheduler step and each is timed on the
/// shared clock against its own sink. `tokio::join!` drives the three futures together, so no lane
/// waits for another lane's write; the skew between them is task-switch latency, not the product's.
///
/// A free `async fn`, not a closure: a closure that hands `&mut Conn` to the future it returns has to
/// capture the connection by value, which would make it single-use.
#[allow(clippy::too_many_arguments)]
async fn round_three(
    inst: &Instance,
    ca: &mut Conn,
    cb: &mut Conn,
    cc: &mut Conn,
    run: &str,
    redis: &Arc<Client>,
    valkey: &Arc<Client>,
    pg: &Arc<tokio_postgres::Client>,
    base: &Instant,
    id: i64,
) -> (Round, Round, Round) {
    tokio::join!(
        timed_round(ca, inst, "ra", true, insert_one("ta", run, id), id, base, {
            let (s, r) = (redis.clone(), run.to_string());
            move |id| {
                let (s, r) = (s.clone(), r.clone());
                async move { get_is(&s, &id.to_string(), &payload(&r, id)).await }
            }
        }),
        timed_round(cb, inst, "rb", true, insert_one("tb", run, id), id, base, {
            let (s, r) = (valkey.clone(), run.to_string());
            move |id| {
                let (s, r) = (s.clone(), r.clone());
                async move { get_is(&s, &id.to_string(), &payload(&r, id)).await }
            }
        }),
        timed_round(cc, inst, "rc", true, insert_one("tc", run, id), id, base, {
            let (s, r) = (pg.clone(), run.to_string());
            move |id| {
                let (s, r) = (s.clone(), r.clone());
                async move { pg_row_is(&s, id, &r).await }
            }
        }),
    )
}

// ————————————————————————————————————————— sink readers
//
// The sink is read with the engine's own client types (`targets::redis::Client`, `tokio_postgres`),
// not a fresh third-party driver: the answer we accept is the answer the engine's own `expect` is
// judged against, so t1a measures the sink becoming true, not one driver's view of it.

async fn kv_client(endpoint: &str, user: Option<&str>, pw: &str) -> Arc<Client> {
    let c = Client::new(
        RedisAddr::parse(endpoint).unwrap(),
        &TlsSpec::parse(None).unwrap(),
        user.map(str::to_string),
        Some(pw.to_string()),
    )
    .unwrap();
    c.command(&cmd(&["FLUSHDB"]), Duration::from_secs(5))
        .await
        .unwrap();
    Arc::new(c)
}

async fn get_is(client: &Client, key: &str, want: &str) -> bool {
    match client
        .command(&cmd(&["GET", key]), Duration::from_secs(5))
        .await
    {
        Ok(Reply::Bulk(Some(b))) => String::from_utf8_lossy(&b) == want,
        _ => false,
    }
}

/// One `MGET` round-trip for a whole bulk window: every key present with its own payload.
async fn mget_all(client: &Client, start: i64, rows: i64, run: &str) -> bool {
    let mut args: Vec<String> = Vec::with_capacity(rows as usize + 1);
    let mut wants: Vec<String> = Vec::with_capacity(rows as usize);
    args.push("MGET".to_string());
    for j in 0..rows {
        let id = start + j;
        args.push(id.to_string());
        wants.push(payload(run, id));
    }
    let refs: Vec<&str> = args.iter().map(|s| s.as_str()).collect();
    match client.command(&cmd(&refs), Duration::from_secs(10)).await {
        Ok(Reply::Array(Some(items))) if items.len() == wants.len() => {
            wants.iter().zip(items.iter()).all(|(w, it)| match it {
                Reply::Bulk(Some(b)) => String::from_utf8_lossy(b) == *w,
                _ => false,
            })
        }
        _ => false,
    }
}

async fn pg_row_is(client: &tokio_postgres::Client, id: i64, run: &str) -> bool {
    let key = id.to_string();
    match client
        .query_opt("SELECT body FROM bench_pg WHERE id = $1", &[&key])
        .await
    {
        Ok(Some(r)) => {
            let got: String = r.get(0);
            got == payload(run, id)
        }
        _ => false,
    }
}

// ————————————————————————————————————————— server facts (conditions header)

async fn sql_version(root: &str) -> String {
    match Conn::new(Opts::from_url(&format!("{root}/?prefer_socket=false")).unwrap()).await {
        Ok(mut c) => {
            let v: Option<String> = c.query_first("SELECT VERSION()").await.unwrap_or(None);
            common::quit(c).await;
            v.unwrap_or_else(|| "unknown".into())
        }
        Err(_) => "absent".into(),
    }
}

async fn kv_version(endpoint: &str, user: Option<&str>, pw: &str) -> String {
    match Client::new(
        RedisAddr::parse(endpoint).unwrap(),
        &TlsSpec::parse(None).unwrap(),
        user.map(str::to_string),
        Some(pw.to_string()),
    ) {
        Ok(c) => match c
            .command(&cmd(&["INFO", "server"]), Duration::from_secs(5))
            .await
        {
            Ok(Reply::Bulk(Some(b))) => String::from_utf8_lossy(&b)
                .lines()
                .find(|l| l.starts_with("redis_version:") || l.starts_with("valkey_version:"))
                .and_then(|l| l.split(':').nth(1))
                .unwrap_or("unknown")
                .trim()
                .to_string(),
            _ => "unknown".into(),
        },
        Err(_) => "absent".into(),
    }
}

async fn pg_client() -> Option<Arc<tokio_postgres::Client>> {
    let (client, conn) = tokio_postgres::connect(PG_DSN, tokio_postgres::NoTls)
        .await
        .ok()?;
    tokio::spawn(conn);
    Some(Arc::new(client))
}

async fn pg_version() -> String {
    match pg_client().await {
        Some(c) => c
            .query_one("SHOW server_version", &[])
            .await
            .ok()
            .map(|r| r.get::<_, String>(0))
            .unwrap_or_else(|| "unknown".into()),
        None => "absent".into(),
    }
}

/// The binary under test, named honestly: this test binary, in the profile the harness ran.
fn binary_kind() -> String {
    if cfg!(debug_assertions) {
        "in-process library engine, `cargo test` profile (Cargo.toml [profile.test]: \
         debug=line-tables-only, assertions on, opt-level 0)"
            .to_string()
    } else {
        // Named straight from Cargo.toml [profile.release]: lto=true is fat LTO, and the crate sets
        // no global allocator, so the test binary uses the system allocator (there is no mimalloc in
        // this crate at all).
        "in-process library engine, release profile (Cargo.toml [profile.release]: lto=true (fat), \
         codegen-units=1, strip=true; system allocator, no global-allocator override)"
            .to_string()
    }
}

// ————————————————————————————————————————— the fat-noise writer (Leg C)

/// Starts the large-row noise writer on the same server: background groups of three large rows
/// committed to a table no benchmark rule watches, so the reader sits inside big source transactions
/// while the watched change waits behind them. Each group uses `REPEAT(c, rows)` × 3, long socket
/// timeouts, and a 4 MiB binlog cache.
///
/// The schema is the benchmark's own (`lwf_bench`), separate from the noise schema
/// (`lwf_bench_noise`): two writers on one table would make each other's numbers meaningless, and
/// the benchmark must not disturb another workload. A foreign `lwf_bench_noise` is left untouched.
///
/// Returns the stop flag and a counter of committed groups.
async fn start_fat_noise(root: &str) -> (Arc<AtomicBool>, Arc<AtomicU64>) {
    let setup = format!("{root}/?prefer_socket=false");
    let mut c = Conn::new(Opts::from_url(&setup).unwrap()).await.unwrap();
    c.query_drop("CREATE DATABASE IF NOT EXISTS lwf_bench")
        .await
        .unwrap();
    c.query_drop("CREATE TABLE IF NOT EXISTS lwf_bench.fat (id BIGINT PRIMARY KEY, body LONGBLOB)")
        .await
        .unwrap();
    common::quit(c).await;

    let rows = env_int("BENCH_FAT_ROWS", 100_000);
    let writers = env_int("BENCH_FAT_WRITERS", 1);
    let stop = Arc::new(AtomicBool::new(false));
    let groups = Arc::new(AtomicU64::new(0));
    for w in 0..writers {
        let stop = stop.clone();
        let groups = groups.clone();
        let setup = setup.clone();
        let letter = (b'x' + w as u8) as char;
        tokio::spawn(async move {
            let mut c = match Conn::new(Opts::from_url(&setup).unwrap()).await {
                Ok(c) => c,
                Err(_) => return,
            };
            // Use a long socket timeout so a big group is never cut off, and a 4 MiB binlog cache
            // so a group stays one event group.
            let _ = c
                .query_drop("SET SESSION net_write_timeout=600, net_read_timeout=600, binlog_cache_size=4194304")
                .await;
            loop {
                if stop.load(Ordering::Relaxed) {
                    break;
                }
                if c.query_drop("START TRANSACTION").await.is_err() {
                    break;
                }
                if c.query_drop("DELETE FROM lwf_bench.fat").await.is_err() {
                    let _ = c.query_drop("ROLLBACK").await;
                    break;
                }
                let ins = format!(
                    "INSERT INTO lwf_bench.fat VALUES (1, REPEAT('{letter}',{rows})), \
                     (2, REPEAT('{letter}',{rows})), (3, REPEAT('{letter}',{rows}))"
                );
                if c.query_drop(&ins).await.is_err() {
                    let _ = c.query_drop("ROLLBACK").await;
                    continue;
                }
                if c.query_drop("COMMIT").await.is_err() {
                    continue;
                }
                groups.fetch_add(1, Ordering::Relaxed);
            }
        });
    }
    (stop, groups)
}

/// Stops the noise and returns how many groups it committed.
async fn stop_fat_noise(stop: &Arc<AtomicBool>, groups: &Arc<AtomicU64>) -> u64 {
    stop.store(true, Ordering::Relaxed);
    tokio::time::sleep(Duration::from_secs(3)).await;
    groups.load(Ordering::Relaxed)
}

/// Schemas in the server's scope that the bench did not create: reported, never dropped (a foreign
/// `lwf_*` schema belongs to another test suite).
async fn foreign_schemas(root: &str) -> String {
    match Conn::new(Opts::from_url(&format!("{root}/?prefer_socket=false")).unwrap()).await {
        Ok(mut c) => {
            let rows: Vec<(String,)> = c
                .query(
                    "SELECT schema_name FROM information_schema.schemata \
                     WHERE schema_name LIKE 'lwf\\_%' AND schema_name NOT LIKE 'lwf\\_bench%' \
                     ORDER BY schema_name",
                )
                .await
                .unwrap_or_default();
            common::quit(c).await;
            if rows.is_empty() {
                "none".to_string()
            } else {
                rows.iter()
                    .map(|(s,)| s.as_str())
                    .collect::<Vec<_>>()
                    .join(" ")
            }
        }
        Err(_) => "unknown".into(),
    }
}

// ————————————————————————————————————————— legs

/// One sample's single-row INSERT.
fn insert_one(table: &str, run: &str, id: i64) -> String {
    format!(
        "INSERT INTO {table} (id, body) VALUES ({id}, '{}')",
        payload(run, id)
    )
}

/// The rule shared by legs A, C and D: one key per firing, no debounce (the flush is due the moment
/// the key is buffered), and a `max_delay_ms` ceiling that is not the binding term for a one-key
/// buffer. `fire_per`/`debounce_ms` are the rule's documented flush policy (`docs/reference.md`, the
/// rule table): a disclosed workload parameter, not a harness bound. Inside `{{#each docs}}` a
/// selected column is a field of `doc` (`docs/reference.md`, "Templates"), hence `doc.body`.
const RULE_SINGLE: &str = "INSERT INTO lazy_wire_fire_rule \
     (name, target, fire_per, selects, template, debounce_ms, max_delay_ms) \
     VALUES ('r', 'sink', 'key', \
      'SELECT id AS _key, body FROM btab WHERE id IN (:keys)', \
      '{{#each docs}}SET {{redis_quote key}} {{redis_quote doc.body}}{{/each}}', 0, 1000)";

const EXPECT_OK: &str = "text IS NULL OR text = 'OK'";

/// Legs A and C: single-row INSERTs, one rule, one target, one change at a time.
async fn leg_single(
    tag: &str,
    out: &str,
    root: &str,
    server_label: &str,
    n: usize,
    warmup: usize,
    with_noise: bool,
) {
    let db = Db::fresh(root, &format!("bench_{tag}")).await;
    db.exec("CREATE TABLE btab (id BIGINT PRIMARY KEY, body VARCHAR(255) NOT NULL)")
        .await;
    tables(&db).await;

    let endpoint = format!("127.0.0.1:34379/{}", if tag == "A" { 12 } else { 13 });
    std::env::set_var("BENCH_RPW", REDIS_PW);
    let sink = kv_client(&endpoint, None, REDIS_PW).await;
    db.target(
        "sink",
        "redis",
        &endpoint,
        Some(EXPECT_OK),
        &serde_json::json!({"password": "env://BENCH_RPW"}).to_string(),
    )
    .await;
    db.exec(RULE_SINGLE).await;
    db.trigger("r", "btab", Some("{{new.id}}"), None).await;

    let inst = Instance::ready(cfg(&db)).await;

    let noise = if with_noise {
        let handles = start_fat_noise(root).await;
        // Let the writer get going before the first sample; the window is measured from here, so the
        // baselines are taken with the noise already flowing.
        tokio::time::sleep(Duration::from_secs(10)).await;
        Some(handles)
    } else {
        None
    };

    let mut conn = write_conn(&db).await;
    let run = run_suffix();
    let base = Instant::now();
    let csv = Csv::open(out, &format!("leg-{tag}-{server_label}"));
    let mut sink_agg = Agg::new(warmup);
    let mut conf_agg = Agg::new(warmup);
    let mut delta_agg = Agg::new(warmup);
    let mut drops: Vec<String> = Vec::new();

    // Warm-up: the first firing arms the fence, opens the target connection and pays the first
    // catalog and config load. Measured exactly like a real sample, then thrown away and counted.
    for i in 0..warmup {
        let id = i as i64 + 1;
        let (sink, run) = (sink.clone(), run.clone());
        let _ = timed_round(
            &mut conn,
            &inst,
            "r",
            !with_noise,
            insert_one("btab", &run, id),
            id,
            &base,
            move |id| {
                let (sink, run) = (sink.clone(), run.clone());
                async move { get_is(&sink, &id.to_string(), &payload(&run, id)).await }
            },
        )
        .await;
    }

    for k in 0..n {
        let sid = k + 1;
        let id = (warmup + k) as i64 + 1;
        let (sink, run) = (sink.clone(), run.clone());
        let (pre, pre_th) = load_witness();
        let got = timed_round(
            &mut conn,
            &inst,
            "r",
            !with_noise,
            insert_one("btab", &run, id),
            id,
            &base,
            move |id| {
                let (sink, run) = (sink.clone(), run.clone());
                async move { get_is(&sink, &id.to_string(), &payload(&run, id)).await }
            },
        )
        .await;
        // Throttled if the box was loaded at either end of the sample's window.
        let (post, post_th) = load_witness();
        let (line, throttled) = (format!("{pre} | after {post}"), pre_th || post_th);
        record(
            &csv,
            tag,
            sid,
            id,
            got,
            throttled,
            &line,
            &mut sink_agg,
            &mut conf_agg,
            &mut delta_agg,
            &mut drops,
        );
    }

    let noise_groups = match &noise {
        Some((stop, groups)) => stop_fat_noise(stop, groups).await,
        None => 0,
    };
    common::quit(conn).await;

    let mut s = open_text(out, &format!("summary-{tag}-{server_label}.txt"));
    writeln!(
        s,
        "LEG {tag} — {} single-row INSERTs, 1 rule × 1 redis target, one change at a time",
        if with_noise {
            "same as A, with the fat-noise writer running"
        } else {
            "idle box (no other writer)"
        }
    )
    .unwrap();
    writeln!(s, "server: {server_label} {}", sql_version(root).await).unwrap();
    writeln!(
        s,
        "sink: redis {endpoint} (version {}), read back with GET for the exact payload",
        kv_version(&endpoint, None, REDIS_PW).await
    )
    .unwrap();
    writeln!(
        s,
        "rule: r, fire_per=key, debounce_ms=0, max_delay_ms=1000, expect=\"{EXPECT_OK}\""
    )
    .unwrap();
    writeln!(s, "engine env: {ENV_PIN:?}").unwrap();
    writeln!(s, "binary: {}", binary_kind()).unwrap();
    if with_noise {
        writeln!(
            s,
            "noise: large-row writer in lwf_bench (unwatched), {} writers × 3 LONGBLOB of {} chars per committed group, {noise_groups} groups during the leg",
            env_int("BENCH_FAT_WRITERS", 1),
            env_int("BENCH_FAT_ROWS", 100_000)
        )
        .unwrap();
    }
    writeln!(
        s,
        "foreign lwf_* schemas (not dropped, not ours): {}",
        foreign_schemas(root).await
    )
    .unwrap();
    writeln!(
        s,
        "samples: n={n}, kept={}, warmup discarded={}",
        sink_agg.kept.len(),
        warmup
    )
    .unwrap();
    writeln!(s, "load line (last sample): {}", load_witness().0).unwrap();
    writeln!(s, "{}", gate_line(tag)).unwrap();
    writeln!(s, "final /status for r: {:?}", rule_stat(&inst, "r")).unwrap();
    sink_agg.report(&format!("{tag} sink_seen (t1a-t0, us)"), &mut s);
    conf_agg.report(&format!("{tag} confirmed (t1b-t0, us)"), &mut s);
    delta_agg.report(&format!("{tag} gap t1a-t1b (us)"), &mut s);
    drop(s);
    let mut d = open_text(out, &format!("discarded-{tag}-{server_label}.txt"));
    for l in &drops {
        let _ = writeln!(d, "{l}");
    }
    inst.stop().await;
}

/// Leg B: three rules × three targets concurrently (redis, valkey, PostgreSQL), so the engine's
/// "one lane per rule; rules and targets never wait for each other" claim is measured, not quoted.
async fn leg_three(out: &str, root: &str, server_label: &str, n: usize, warmup: usize) {
    let db = Db::fresh(root, "bench_B").await;
    for t in ["ta", "tb", "tc"] {
        db.exec(&format!(
            "CREATE TABLE {t} (id BIGINT PRIMARY KEY, body VARCHAR(255) NOT NULL)"
        ))
        .await;
    }
    tables(&db).await;

    std::env::set_var("BENCH_RPW", REDIS_PW);
    std::env::set_var("BENCH_VPW", VALKEY_PW);
    std::env::set_var("BENCH_PG_PW", "pgpw");

    let redis_ep = "127.0.0.1:34379/14";
    let valkey_ep = "127.0.0.1:34380/3";
    let pg = pg_client()
        .await
        .expect("leg B needs the PostgreSQL sink on 127.0.0.1:34432 (make servers)");
    pg.batch_execute(
        "DROP TABLE IF EXISTS bench_pg; CREATE TABLE bench_pg (id text PRIMARY KEY, body text)",
    )
    .await
    .unwrap();
    let redis = kv_client(redis_ep, None, REDIS_PW).await;
    let valkey = kv_client(valkey_ep, Some(VALKEY_USER), VALKEY_PW).await;

    db.target(
        "tr",
        "redis",
        redis_ep,
        Some(EXPECT_OK),
        &serde_json::json!({"password": "env://BENCH_RPW"}).to_string(),
    )
    .await;
    // Valkey speaks RESP, so its target row is the `redis` kind at the Valkey endpoint with the ACL
    // user: there is no `valkey` kind, and the suite's own Valkey test does the same.
    db.target(
        "tv",
        "redis",
        valkey_ep,
        Some(EXPECT_OK),
        &serde_json::json!({"username": VALKEY_USER, "password": "env://BENCH_VPW"}).to_string(),
    )
    .await;
    db.target(
        "tp",
        "pgsql",
        "127.0.0.1:34432/sink",
        None,
        &serde_json::json!({"username": "postgres", "password": "env://BENCH_PG_PW"}).to_string(),
    )
    .await;

    let rule = |name: &str, tgt: &str, table: &str, tmpl: &str| {
        format!(
            "INSERT INTO lazy_wire_fire_rule (name, target, fire_per, selects, template, debounce_ms, max_delay_ms) \
             VALUES ('{name}', '{tgt}', 'key', 'SELECT id AS _key, body FROM {table} WHERE id IN (:keys)', '{tmpl}', 0, 1000)"
        )
    };
    db.exec(&rule(
        "ra",
        "tr",
        "ta",
        "{{#each docs}}SET {{redis_quote key}} {{redis_quote doc.body}}{{/each}}",
    ))
    .await;
    db.exec(&rule(
        "rb",
        "tv",
        "tb",
        "{{#each docs}}SET {{redis_quote key}} {{redis_quote doc.body}}{{/each}}",
    ))
    .await;
    db.exec(&rule(
        "rc",
        "tp",
        "tc",
        "{{#each docs}}INSERT INTO bench_pg (id, body) VALUES ({{sql_quote key}}, {{sql_quote doc.body}}) \
         ON CONFLICT (id) DO UPDATE SET body = EXCLUDED.body{{/each}}",
    ))
    .await;
    db.trigger("ra", "ta", Some("{{new.id}}"), None).await;
    db.trigger("rb", "tb", Some("{{new.id}}"), None).await;
    db.trigger("rc", "tc", Some("{{new.id}}"), None).await;

    let inst = Instance::ready(cfg(&db)).await;
    let mut ca = write_conn(&db).await;
    let mut cb = write_conn(&db).await;
    let mut cc = write_conn(&db).await;

    let run = run_suffix();
    let base = Instant::now();
    let csv = Csv::open(out, &format!("leg-B-{server_label}"));
    let rules = ["ra", "rb", "rc"];
    let tables3 = ["ta", "tb", "tc"];
    let mut sinks: Vec<Agg> = rules.iter().map(|_| Agg::new(warmup)).collect();
    let mut confs: Vec<Agg> = rules.iter().map(|_| Agg::new(warmup)).collect();
    let mut deltas: Vec<Agg> = rules.iter().map(|_| Agg::new(warmup)).collect();
    let mut drops: Vec<String> = Vec::new();

    // One round: all three lanes commit in the same scheduler step, and each is timed on the shared
    // clock against its own sink (see [`round_three`]).
    for w in 0..warmup {
        let _ = round_three(
            &inst,
            &mut ca,
            &mut cb,
            &mut cc,
            &run,
            &redis,
            &valkey,
            &pg,
            &base,
            w as i64 + 1,
        )
        .await;
    }

    for k in 0..n {
        let sid = k + 1;
        let id = (warmup + k) as i64 + 1;
        let (pre, pre_th) = load_witness();
        let (a, b, c) = round_three(
            &inst, &mut ca, &mut cb, &mut cc, &run, &redis, &valkey, &pg, &base, id,
        )
        .await;
        // Throttled if the box was loaded at either end of the sample's window.
        let (post, post_th) = load_witness();
        let (line, throttled) = (format!("{pre} | after {post}"), pre_th || post_th);
        for (i, got) in [a, b, c].into_iter().enumerate() {
            record(
                &csv,
                &format!("B/{}", rules[i]),
                sid,
                id,
                got,
                throttled,
                &line,
                &mut sinks[i],
                &mut confs[i],
                &mut deltas[i],
                &mut drops,
            );
        }
    }

    let mut s = open_text(out, &format!("summary-B-{server_label}.txt"));
    writeln!(s, "LEG B — three rules × three targets, one change per lane per round, all three fired together").unwrap();
    writeln!(s, "server: {server_label} {}", sql_version(root).await).unwrap();
    writeln!(
        s,
        "sinks: redis {redis_ep} v{} / valkey {valkey_ep} v{} / pgsql 127.0.0.1:34432/sink v{}",
        kv_version(redis_ep, None, REDIS_PW).await,
        kv_version(valkey_ep, Some(VALKEY_USER), VALKEY_PW).await,
        pg_version().await
    )
    .unwrap();
    writeln!(
        s,
        "rules: ra→redis(ta), rb→valkey(tb, the redis kind at the valkey endpoint with the ACL user), rc→pgsql(tc); all fire_per=key, debounce_ms=0"
    )
    .unwrap();
    writeln!(s, "engine env: {ENV_PIN:?}").unwrap();
    writeln!(s, "binary: {}", binary_kind()).unwrap();
    writeln!(s, "concurrency: the three lanes are driven by tokio::join! on one task; their commits sit in one scheduler step").unwrap();
    writeln!(
        s,
        "foreign lwf_* schemas (not dropped, not ours): {}",
        foreign_schemas(root).await
    )
    .unwrap();
    writeln!(
        s,
        "samples: n={n} rounds, kept ra/rb/rc = {}/{}/{} of {} lanes, warmup discarded={}",
        sinks[0].kept.len(),
        sinks[1].kept.len(),
        sinks[2].kept.len(),
        n * 3,
        warmup
    )
    .unwrap();
    writeln!(s, "load line (last round): {}", load_witness().0).unwrap();
    writeln!(s, "{}", gate_line("B")).unwrap();
    for r in rules {
        writeln!(s, "final /status for {r}: {:?}", rule_stat(&inst, r)).unwrap();
    }
    for (i, r) in rules.iter().enumerate() {
        sinks[i].report(
            &format!("B/{r}/{} sink_seen (t1a-t0, us)", tables3[i]),
            &mut s,
        );
        confs[i].report(
            &format!("B/{r}/{} confirmed (t1b-t0, us)", tables3[i]),
            &mut s,
        );
        deltas[i].report(&format!("B/{r}/{} gap t1a-t1b (us)", tables3[i]), &mut s);
    }
    drop(s);
    let mut d = open_text(out, &format!("discarded-B-{server_label}.txt"));
    for l in &drops {
        let _ = writeln!(d, "{l}");
    }
    common::quit(ca).await;
    common::quit(cb).await;
    common::quit(cc).await;
    inst.stop().await;
}

/// Leg D: one statement of `rows` rows, timed until all of them are synced — every key observable
/// with its own payload, and the rule settled with its position past the baseline.
async fn leg_bulk(out: &str, root: &str, server_label: &str, n: usize, warmup: usize, rows: i64) {
    let db = Db::fresh(root, "bench_D").await;
    db.exec("CREATE TABLE btab (id BIGINT PRIMARY KEY, body VARCHAR(255) NOT NULL)")
        .await;
    tables(&db).await;
    let endpoint = "127.0.0.1:34379/15";
    std::env::set_var("BENCH_RPW", REDIS_PW);
    let sink = kv_client(endpoint, None, REDIS_PW).await;
    db.target(
        "sink",
        "redis",
        endpoint,
        Some(EXPECT_OK),
        &serde_json::json!({"password": "env://BENCH_RPW"}).to_string(),
    )
    .await;
    db.exec(RULE_SINGLE).await;
    db.trigger("r", "btab", Some("{{new.id}}"), None).await;
    let inst = Instance::ready(cfg(&db)).await;
    let mut conn = write_conn(&db).await;

    let run = run_suffix();
    let base = Instant::now();
    let csv = Csv::open(out, &format!("leg-D-{server_label}"));
    let mut sink_agg = Agg::new(warmup);
    let mut conf_agg = Agg::new(warmup);
    let mut delta_agg = Agg::new(warmup);
    let mut drops: Vec<String> = Vec::new();

    let bulk = |start: i64| {
        let vals: Vec<String> = (0..rows)
            .map(|j| format!("({}, '{}')", start + j, payload(&run, start + j)))
            .collect();
        format!("INSERT INTO btab (id, body) VALUES {}", vals.join(","))
    };

    for w in 0..warmup {
        let start = (w as i64 + 1) * rows;
        let (sink, run) = (sink.clone(), run.clone());
        let _ = timed_round(
            &mut conn,
            &inst,
            "r",
            true,
            bulk(start),
            start,
            &base,
            move |id| {
                let (sink, run) = (sink.clone(), run.clone());
                async move { mget_all(&sink, id, rows, &run).await }
            },
        )
        .await;
    }

    for k in 0..n {
        let sid = k + 1;
        let start = ((warmup + k) as i64 + 1) * rows;
        let (sink, run) = (sink.clone(), run.clone());
        // The predicate gets the window's first id and verifies the whole window with one MGET, so
        // t1a is "all `rows` present", never "the first one present".
        let (pre, pre_th) = load_witness();
        let got = timed_round(
            &mut conn,
            &inst,
            "r",
            true,
            bulk(start),
            start,
            &base,
            move |id| {
                let (sink, run) = (sink.clone(), run.clone());
                async move { mget_all(&sink, id, rows, &run).await }
            },
        )
        .await;
        // Throttled if the box was loaded at either end of the sample's window.
        let (post, post_th) = load_witness();
        let (line, throttled) = (format!("{pre} | after {post}"), pre_th || post_th);
        record(
            &csv,
            "D",
            sid,
            start,
            got,
            throttled,
            &line,
            &mut sink_agg,
            &mut conf_agg,
            &mut delta_agg,
            &mut drops,
        );
    }

    let mut s = open_text(out, &format!("summary-D-{server_label}.txt"));
    writeln!(
        s,
        "LEG D — one statement of {rows} rows, timed until all {rows} are synced"
    )
    .unwrap();
    writeln!(s, "server: {server_label} {}", sql_version(root).await).unwrap();
    writeln!(
        s,
        "sink: redis {endpoint} v{}",
        kv_version(endpoint, None, REDIS_PW).await
    )
    .unwrap();
    writeln!(s, "rule: r, fire_per=key, debounce_ms=0 — one flush carries the whole {rows}-key buffer; the position moves once every action met expect").unwrap();
    writeln!(s, "t1a here = one MGET over all {rows} keys returns every expected payload (one round-trip per probe)").unwrap();
    writeln!(s, "engine env: {ENV_PIN:?}").unwrap();
    writeln!(s, "binary: {}", binary_kind()).unwrap();
    writeln!(
        s,
        "foreign lwf_* schemas (not dropped, not ours): {}",
        foreign_schemas(root).await
    )
    .unwrap();
    writeln!(
        s,
        "samples: n={n}, kept={}, warmup discarded={}",
        sink_agg.kept.len(),
        warmup
    )
    .unwrap();
    writeln!(s, "load line (last sample): {}", load_witness().0).unwrap();
    writeln!(s, "{}", gate_line("D")).unwrap();
    writeln!(s, "final /status for r: {:?}", rule_stat(&inst, "r")).unwrap();
    sink_agg.report(&format!("D all-{rows} synced (t1a-t0, us)"), &mut s);
    conf_agg.report("D confirmed (t1b-t0, us)", &mut s);
    delta_agg.report("D gap t1a-t1b (us)", &mut s);
    drop(s);
    let mut d = open_text(out, &format!("discarded-D-{server_label}.txt"));
    for l in &drops {
        let _ = writeln!(d, "{l}");
    }
    common::quit(conn).await;
    inst.stop().await;
}

// ————————————————————————————————————————— driver

/// Diagnostic, off unless `BENCH_PROBE=1`: boots the leg-A setup, commits one row and prints the
/// `/status` JSON the harness reads. A rule that "never settles" and a rule that is merely slow are
/// different findings, and this is what tells them apart.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "benchmark: run with scripts/bench.sh"]
async fn bench_probe_status() {
    if std::env::var("BENCH_PROBE").unwrap_or_default() != "1" {
        eprintln!("bench_probe_status: set BENCH_PROBE=1 to run");
        return;
    }
    let root = need_db!();
    let db = Db::fresh(&root, "bench_probe").await;
    db.exec("CREATE TABLE btab (id BIGINT PRIMARY KEY, body VARCHAR(255) NOT NULL)")
        .await;
    tables(&db).await;
    let endpoint = "127.0.0.1:34379/12";
    std::env::set_var("BENCH_RPW", REDIS_PW);
    let sink = kv_client(endpoint, None, REDIS_PW).await;
    db.target(
        "sink",
        "redis",
        endpoint,
        Some(EXPECT_OK),
        &serde_json::json!({"password": "env://BENCH_RPW"}).to_string(),
    )
    .await;
    db.exec(RULE_SINGLE).await;
    db.trigger("r", "btab", Some("{{new.id}}"), None).await;
    let inst = Instance::ready(cfg(&db)).await;
    db.exec(&insert_one("btab", "probe", 1)).await;
    for round in 0..4 {
        tokio::time::sleep(Duration::from_secs(1)).await;
        eprintln!(
            "PROBE status (round {round}):\n{}",
            serde_json::to_string_pretty(&inst.health.status()).unwrap()
        );
        let got = sink
            .command(&cmd(&["GET", "1"]), Duration::from_secs(3))
            .await
            .ok();
        eprintln!("PROBE GET 1 -> {got:?}");
    }
    // Sink-side floor: what the sink itself costs with no engine in the way. A latency number below
    // this is not the product's to explain, and a lane that is slow here is slow at the sink, not in
    // the engine. Warm = one reused connection; fresh = a new connection per command (the cost an
    // endpoint pays when a connection is not reused).
    for (label, ep, user, pw) in [
        ("redis", "127.0.0.1:34379/12", None, REDIS_PW),
        ("valkey", "127.0.0.1:34380/3", Some(VALKEY_USER), VALKEY_PW),
    ] {
        let warm = kv_client_noflush(ep, user, pw).await;
        let mut v = Vec::new();
        for i in 0..50 {
            let s = Instant::now();
            warm.command(
                &cmd(&["SET", &format!("p{i}"), "x"]),
                Duration::from_secs(3),
            )
            .await
            .unwrap();
            v.push(s.elapsed().as_micros() as u64);
        }
        v.sort_unstable();
        eprintln!(
            "PROBE {label} warm SET: n={} p50={}us p90={}us max={}us",
            v.len(),
            v[v.len() / 2],
            v[(v.len() as f64 * 0.9).ceil() as usize - 1],
            v[v.len() - 1]
        );
        let mut v = Vec::new();
        for _ in 0..10 {
            let s = Instant::now();
            let c = kv_client_noflush(ep, user, pw).await;
            c.command(&cmd(&["PING"]), Duration::from_secs(3))
                .await
                .unwrap();
            v.push(s.elapsed().as_micros() as u64);
        }
        v.sort_unstable();
        eprintln!(
            "PROBE {label} fresh connect+PING: n={} p50={}us p90={}us max={}us",
            v.len(),
            v[v.len() / 2],
            v[(v.len() as f64 * 0.9).ceil() as usize - 1],
            v[v.len() - 1]
        );
    }
    if let Some(pg) = pg_client().await {
        pg.batch_execute("CREATE TABLE IF NOT EXISTS bench_probe (id text PRIMARY KEY, body text)")
            .await
            .ok();
        let mut v = Vec::new();
        for i in 0..50 {
            let s = Instant::now();
            pg.execute(
                "INSERT INTO bench_probe (id, body) VALUES ($1, $2) ON CONFLICT (id) DO UPDATE SET body = EXCLUDED.body",
                &[&format!("p{i}"), &"x"],
            )
            .await
            .unwrap();
            v.push(s.elapsed().as_micros() as u64);
        }
        v.sort_unstable();
        eprintln!(
            "PROBE pgsql warm INSERT: n={} p50={}us p90={}us max={}us",
            v.len(),
            v[v.len() / 2],
            v[(v.len() as f64 * 0.9).ceil() as usize - 1],
            v[v.len() - 1]
        );
        let mut v = Vec::new();
        for _ in 0..10 {
            let s = Instant::now();
            let c = pg_client().await.unwrap();
            c.query_one("SELECT 1", &[]).await.unwrap();
            v.push(s.elapsed().as_micros() as u64);
        }
        v.sort_unstable();
        eprintln!(
            "PROBE pgsql fresh connect+SELECT: n={} p50={}us p90={}us max={}us",
            v.len(),
            v[v.len() / 2],
            v[(v.len() as f64 * 0.9).ceil() as usize - 1],
            v[v.len() - 1]
        );
    }
    inst.stop().await;
}

/// [`kv_client`] without the flush, for timings that must not pay (or charge) a `FLUSHDB`.
async fn kv_client_noflush(endpoint: &str, user: Option<&str>, pw: &str) -> Arc<Client> {
    Arc::new(
        Client::new(
            RedisAddr::parse(endpoint).unwrap(),
            &TlsSpec::parse(None).unwrap(),
            user.map(str::to_string),
            Some(pw.to_string()),
        )
        .unwrap(),
    )
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "benchmark: run with scripts/bench.sh"]
async fn bench_time_to_synced() {
    let root = need_db!();
    let out = std::env::var("BENCH_OUT").unwrap_or_else(|_| "target/bench".into());
    let server_label = std::env::var("BENCH_SERVER").unwrap_or_else(|_| "server".into());
    let legs = legs_requested();
    std::fs::create_dir_all(&out).unwrap();

    let n_a = env_int("BENCH_N_A", 200);
    let n_b = env_int("BENCH_N_B", 150);
    let n_c = env_int("BENCH_N_C", 100);
    let n_d = env_int("BENCH_N_D", 60);
    let warmup = env_int("BENCH_WARMUP", 20);
    let warmup_d = env_int("BENCH_WARMUP_D", 10);
    let rows_d = env_int("BENCH_ROWS_D", 100) as i64;

    eprintln!(
        "bench: server {server_label}, legs {}, n A/B/C/D = {n_a}/{n_b}/{n_c}/{n_d}, warmup {warmup}/{warmup_d}, rows {rows_d}, out {out}",
        legs.join(",")
    );
    for leg in &legs {
        eprintln!("==== bench leg {leg} on {server_label} ====");
        match leg.as_str() {
            "A" => leg_single("A", &out, &root, &server_label, n_a, warmup, false).await,
            "C" => leg_single("C", &out, &root, &server_label, n_c, warmup, true).await,
            "B" => leg_three(&out, &root, &server_label, n_b, warmup).await,
            "D" => leg_bulk(&out, &root, &server_label, n_d, warmup_d, rows_d).await,
            other => eprintln!("unknown leg {other}"),
        }
    }
    eprintln!("==== bench done: legs {} → {out} ====", legs.join(","));
}
