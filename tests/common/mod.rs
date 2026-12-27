//! Test harness: a schema per test, the engine running in-process, a scriptable HTTP target, the
//! in-process gRPC server of [`grpc_server`], the in-process Kafka peer of [`kafka_broker`], and
//! the one queue-emulator gate of [`queues`].
#![allow(dead_code)]

pub mod binlog_fault;
pub mod fault;
pub mod grpc_server;
pub mod kafka_broker;
pub mod otlp;
pub mod queues;

use std::collections::{BTreeSet, VecDeque};
use std::net::SocketAddr;
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant};

use base64::Engine as _;
use hmac::{Hmac, KeyInit, Mac};
use lazy_wire_fire::config::Config;
use lazy_wire_fire::health::Health;
use lazy_wire_fire::metrics::Metrics;
use mysql_async::prelude::*;
use mysql_async::{Conn, Opts};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio::sync::watch;
use tokio::task::JoinHandle;

/// Server root DSN (`LAZYWF_TEST_DSN`); `None` skips the integration tests.
pub fn root_dsn() -> Option<String> {
    std::env::var("LAZYWF_TEST_DSN")
        .ok()
        .filter(|v| !v.is_empty())
}

#[macro_export]
macro_rules! need_db {
    () => {
        match common::root_dsn() {
            Some(d) => d,
            None => {
                eprintln!("LAZYWF_TEST_DSN not set: skipping (make servers test-e2e)");
                return;
            }
        }
    };
}

#[derive(Clone)]
pub struct Db {
    pub schema: String,
    pub dsn: String,
}

/// `Conn::disconnect` waits for the peer to close the socket. On a loaded box that never has to
/// come back, and a harness that hangs on it explains nothing (observed: the suite sitting on a
/// finished statement's disconnect). Every disconnect the harness does on its own connections is
/// bounded: after the grace period the socket is simply dropped, which for a test connection is
/// the same outcome. The load probe's own guard stays fixed: `db_rtt` calls `quit` while
/// `wait_scale` holds its sample lock, so scaling this timeout would recursively probe the load.
pub async fn quit(c: Conn) {
    if tokio::time::timeout(Duration::from_secs(15), c.disconnect())
        .await
        .is_err()
    {
        eprintln!("harness> disconnect did not complete in 15 s; dropping the socket");
    }
}

impl Db {
    /// A fresh, empty schema `lwf_<name>`.
    pub async fn fresh(root: &str, name: &str) -> Db {
        let schema = format!("lwf_{name}");
        let base = Duration::from_secs(20);
        let allowed = deadline(base);
        let mut c = match tokio::time::timeout(
            allowed,
            Conn::new(Opts::from_url(&format!("{root}/?prefer_socket=false")).unwrap()),
        )
        .await
        {
            Ok(c) => c.unwrap(),
            Err(_) => panic!(
                "{root}: the server did not answer a new connection in {allowed:?} (an idle box \
                 allows {base:?})"
            ),
        };
        c.query_drop(format!("DROP DATABASE IF EXISTS `{schema}`"))
            .await
            .unwrap();
        c.query_drop(format!("CREATE DATABASE `{schema}`"))
            .await
            .unwrap();
        quit(c).await;
        Db {
            dsn: format!("{root}/{schema}?prefer_socket=false"),
            schema,
        }
    }

    pub async fn conn(&self) -> Conn {
        let opts = Opts::from_url(&self.dsn).unwrap();
        let base = Duration::from_secs(10);
        let allowed = deadline(base);
        match tokio::time::timeout(allowed, Conn::new(opts)).await {
            Ok(c) => c.unwrap(),
            Err(_) => panic!(
                "{}: no answer from the server within {allowed:?} (an idle box allows {base:?}; \
                 new connection)",
                self.dsn
            ),
        }
    }

    pub async fn exec(&self, sql: &str) {
        let mut c = self.conn().await;
        c.query_drop(sql)
            .await
            .unwrap_or_else(|e| panic!("{sql}: {e}"));
        quit(c).await;
    }

    pub async fn exec_params(&self, sql: &str, params: impl Into<mysql_async::Params> + Send) {
        let mut c = self.conn().await;
        c.exec_drop(sql, params)
            .await
            .unwrap_or_else(|e| panic!("{sql}: {e}"));
        quit(c).await;
    }

    pub async fn query<T: FromRow + Send + 'static>(&self, sql: &str) -> Vec<T> {
        let mut c = self.conn().await;
        let r = c.query(sql).await.unwrap_or_else(|e| panic!("{sql}: {e}"));
        quit(c).await;
        r
    }

    pub async fn target(
        &self,
        name: &str,
        kind: &str,
        endpoints: &str,
        expect: Option<&str>,
        vars: &str,
    ) {
        self.exec_params(
            "INSERT INTO lazy_wire_fire_target (name, kind, endpoints, expect, vars, timeout_ms) VALUES (?, ?, ?, ?, ?, 3000)",
            (name, kind, endpoints, expect, vars),
        )
        .await;
    }

    pub async fn trigger(
        &self,
        rule: &str,
        table: &str,
        key: Option<&str>,
        keys_sql: Option<&str>,
    ) {
        self.exec_params(
            "INSERT INTO lazy_wire_fire_trigger (rule, source_table, `key`, keys_sql) VALUES (?, ?, ?, ?)",
            (rule, table, key, keys_sql),
        )
        .await;
    }

    /// A transaction on a table of its own. Positions only pass transactions on tables other
    /// than the tool's status table, so after this one a rule with nothing pending can pass a
    /// binlog end that a status write slipped in front of.
    pub async fn tick(&self) {
        self.exec("CREATE TABLE IF NOT EXISTS tick (n INT)").await;
        self.exec("INSERT INTO tick VALUES (1)").await;
    }

    /// `(binlog_file, binlog_pos, reset_state, last_error)` of a status row.
    pub async fn status(&self, rule: &str) -> Option<(String, u64, String, Option<String>)> {
        let mut c = self.conn().await;
        let r = c
            .exec_first(
                "SELECT binlog_file, binlog_pos, reset_state, last_error FROM lazy_wire_fire_status WHERE rule = ?",
                (rule,),
            )
            .await
            .unwrap();
        quit(c).await;
        r
    }
}

/// Creates the tool's tables (the engine does it too, but rules go in before it starts).
pub async fn tables(db: &Db) {
    let mut c = db.conn().await;
    lazy_wire_fire::model::ensure(&mut c).await.unwrap();
    quit(c).await;
}

pub struct Instance {
    stop: watch::Sender<bool>,
    task: JoinHandle<()>,
    pub health: Arc<Health>,
    /// The engine's own answer, once the task has finished.
    done: Arc<Mutex<Option<anyhow::Result<()>>>>,
}

/// A replica server id for a test engine, in 4,000,000,000..=4,294,967,294: the range the
/// shared test servers leave to lazywf (the product's default, [2^30, 2^31), overlaps the
/// ids another tenant of those servers uses).
pub fn test_server_id() -> u32 {
    use std::hash::{BuildHasher, Hasher};
    static SEQ: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    const LO: u64 = 4_000_000_000;
    const SPAN: u64 = 4_294_967_294 - LO + 1;
    let mut h = std::collections::hash_map::RandomState::new().build_hasher();
    h.write_u128(
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_nanos())
            .unwrap_or(0),
    );
    h.write_u64(SEQ.fetch_add(1, std::sync::atomic::Ordering::Relaxed));
    (LO + h.finish() % SPAN) as u32
}

/// A short lowercase suffix, unique per run and per call site, for the name of a resource that
/// outlives the test process on a shared emulator: an S3 bucket, a queue, a stream, a topic, an
/// index — anything on a container that a later run of the suite finds again (the two halves of
/// `make test-e2e-all` keep one versitygw, and a `KEEP_SERVERS=1` run leaves every service up).
/// The pid alone is not a unique name: on this host cargo runs each test binary through the
/// box-queue shim, in its own pid namespace, so every run of a suite carries the same small pid
/// and `lwf<std::process::id()>` collided between the two halves (2026-11-29, `s3_target`'s
/// `409 BucketAlreadyExists`). So the suffix hashes the pid together with the nanoseconds since
/// the epoch and a per-process sequence number, under the key of a fresh `RandomState` (a random
/// key per process, the same source [`test_server_id`] uses): two processes that hit the same
/// pid in the same nanosecond still differ, and two call sites of one process never share a
/// suffix. The result is base36 lower case, at most 13 characters, which every naming rule the
/// emulators enforce accepts at the end of a name: S3 buckets (lower case letters and digits,
/// 3–63 characters), SQS queue names (80 characters, a trailing `.fifo` staying last), Kinesis
/// streams (`[a-zA-Z0-9._-]`, 128) and the index, topic and queue names of the other kinds.
pub fn run_suffix() -> String {
    use std::hash::{BuildHasher, Hasher};
    static SEQ: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    let mut h = std::collections::hash_map::RandomState::new().build_hasher();
    h.write_u64(u64::from(std::process::id()));
    h.write_u128(
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_nanos())
            .unwrap_or(0),
    );
    h.write_u64(SEQ.fetch_add(1, std::sync::atomic::Ordering::Relaxed));
    const DIGITS: &[u8; 36] = b"0123456789abcdefghijklmnopqrstuvwxyz";
    let mut v = h.finish();
    let mut s = Vec::with_capacity(13);
    loop {
        s.push(DIGITS[(v % 36) as usize]);
        v /= 36;
        if v == 0 {
            break;
        }
    }
    s.reverse();
    String::from_utf8(s).unwrap()
}

pub fn config(db: &Db, extra: &[(&str, &str)]) -> Config {
    let mut vars: Vec<(String, String)> = vec![
        ("LAZYWF_DSN".into(), db.dsn.clone()),
        ("LAZYWF_HEALTH_ADDR".into(), "off".into()),
        ("LAZYWF_STATUS_MS".into(), "200".into()),
        ("LAZYWF_CONFIG_POLL_MS".into(), "1000".into()),
        ("LAZYWF_MAX_BACKOFF_MS".into(), "800".into()),
        ("LAZYWF_HEARTBEAT_MS".into(), "1000".into()),
        ("LAZYWF_STOP_GRACE_MS".into(), "3000".into()),
        // The product default denies every target host; a suite that wants egress allows the
        // hosts it uses here (an individual test may still override this, or leave the
        // variable unset to see the deny-all refusal).
        ("LAZYWF_ALLOWED_HOSTS".into(), "*".into()),
    ];
    for (k, v) in extra {
        vars.retain(|(a, _)| a != k);
        vars.push((k.to_string(), v.to_string()));
    }
    let mut cfg =
        Config::from_lookup(|k| vars.iter().find(|(a, _)| a == k).map(|(_, v)| v.clone())).unwrap();
    // Unless the test fixes LAZYWF_SERVER_ID, the id is random from the test range. It stays
    // "not fixed", so a collision still re-rolls the id as in production.
    if !extra.iter().any(|(k, _)| *k == "LAZYWF_SERVER_ID") {
        cfg.server_id = test_server_id();
    }
    cfg
}

/// Engine logs on the test output (`RUST_LOG`, default `info`), with the lines at `WARN` and above
/// kept for [`warnings`].
pub fn logs() {
    use tracing_subscriber::layer::{Layer, SubscriberExt};
    static ONCE: std::sync::Once = std::sync::Once::new();
    ONCE.call_once(|| {
        let filter = tracing_subscriber::EnvFilter::try_from_env("RUST_LOG")
            .unwrap_or_else(|_| "info".into());
        // Two layers over one registry: the formatter, for whoever reads the test output, and
        // [`Capture`], for the tests. Installing is the one step that must not fail quietly: a
        // subscriber that is not there means `warnings` stays empty, which from a test looks
        // exactly like a WARN that was never logged.
        let sub = tracing_subscriber::registry()
            .with(
                tracing_subscriber::fmt::layer()
                    .with_test_writer()
                    .with_filter(filter),
            )
            .with(Capture);
        if let Err(e) = tracing::subscriber::set_global_default(sub) {
            eprintln!("the test subscriber was not installed: {e} (warnings() stays empty)");
        }
    });
}

/// How many lines [`warnings`] keeps: the oldest goes when a new one arrives, so a whole suite
/// costs a bounded buffer instead of every line the engines of every test ever logged. It has to
/// hold a full suite's worth: the tests run in parallel through one subscriber, and a test reads
/// its own line only after the others have logged around it.
const MAX_LOGGED: usize = 8192;

fn captured() -> Arc<Mutex<VecDeque<String>>> {
    static CAPTURED: OnceLock<Arc<Mutex<VecDeque<String>>>> = OnceLock::new();
    CAPTURED
        .get_or_init(|| Arc::new(Mutex::new(VecDeque::new())))
        .clone()
}

/// The `WARN`-and-above lines the engines of this test binary logged, oldest first, as plain text
/// (the level, the target, the message and `name=value` for every field — what a test matches).
/// The suite runs the engine in-process, so a test that expects a WARN reads its own line here —
/// and filters by what makes a line its own, which for every engine test is its own schema.
pub fn warnings() -> Vec<String> {
    captured()
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .iter()
        .cloned()
        .collect()
}

/// The colour codes of one line, dropped: `ESC [ … m` sequences are markup, not text. The line
/// [`Capture`] assembles carries none of its own, but a value that came from the binlog (a table
/// name is source-stated text) is whatever the source said, so markup goes whatever its origin.
fn plain(line: &str) -> String {
    let mut out = String::with_capacity(line.len());
    let mut chars = line.chars();
    while let Some(c) = chars.next() {
        if c != '\x1b' {
            out.push(c);
            continue;
        }
        // The sequence ends at `m`; anything else it holds (the parameter bytes) is markup too.
        for c in chars.by_ref() {
            if c == 'm' {
                break;
            }
        }
    }
    out
}

/// The harness's own `Layer`: it keeps the text of every `WARN` and `ERROR` event for
/// [`warnings`].
///
/// It reads the event rather than the bytes the formatter writes. Which writer a line reaches, and
/// where the formatter puts its line breaks and its colour, is the formatter's business — a test
/// must not fail because of either. So the level comes from the event's metadata (a `WARN` is kept
/// because it *is* one, not because three bytes appear in a rendered string) and the text is
/// assembled here, one event at a time.
#[derive(Default)]
struct Capture;

impl<S: tracing::Subscriber> tracing_subscriber::layer::Layer<S> for Capture {
    fn on_event(&self, ev: &tracing::Event<'_>, _ctx: tracing_subscriber::layer::Context<'_, S>) {
        let meta = ev.metadata();
        // The two levels are named, not compared: `tracing` orders `Level` with the severe end
        // first, so `Level::ERROR < Level::WARN`, and "keep at least WARN" written as a comparison
        // drops exactly the line a test most needs. `capture_keeps_both_levels` in `e2e.rs` holds
        // that back.
        if !matches!(*meta.level(), tracing::Level::WARN | tracing::Level::ERROR) {
            return;
        }
        let mut fields = Vec::new();
        let mut message = None;
        ev.record(&mut Collect {
            fields: &mut fields,
            message: &mut message,
        });
        let mut line = format!("{} {}", meta.level(), meta.target());
        if let Some(m) = message {
            line.push_str(": ");
            line.push_str(&m);
        }
        for (name, value) in fields {
            line.push(' ');
            line.push_str(&name);
            line.push('=');
            line.push_str(&value);
        }
        // The lock of a logged line must not be able to take the engine down with it.
        let keep = captured();
        let mut q = keep.lock().unwrap_or_else(|e| e.into_inner());
        if q.len() >= MAX_LOGGED {
            q.pop_front();
        }
        q.push_back(plain(&line));
    }
}

/// The fields of one event, as the plain format renders them: a string as it is (no quotes, so
/// `table=orders` reads as it is written), anything else through `Debug` — which is what a `%`-
/// displayed value prints. The message is a field too (`message`), and it goes to the front.
struct Collect<'a> {
    fields: &'a mut Vec<(String, String)>,
    message: &'a mut Option<String>,
}

impl Collect<'_> {
    fn put(&mut self, f: &tracing::field::Field, value: String) {
        if f.name() == "message" {
            *self.message = Some(value);
        } else {
            self.fields.push((f.name().to_string(), value));
        }
    }
}

impl tracing::field::Visit for Collect<'_> {
    fn record_str(&mut self, f: &tracing::field::Field, v: &str) {
        self.put(f, v.to_string());
    }

    fn record_debug(&mut self, f: &tracing::field::Field, v: &dyn std::fmt::Debug) {
        self.put(f, format!("{v:?}"));
    }
}

/// #304's one answer to a boot the box took, for the start paths whose engine is a task of this
/// process: [`Instance::ready_inner`], [`run_until_start_fails`], and the hand-driven `Direct` of
/// `tests/e2e.rs`. `true` means *that answer was the host talking, not the engine's own fault — ask
/// it again*, and the asking is already on the record (the `WARN` a seed counts) and the server
/// cleaned: [`fault::kill_queued_sessions`], without which the next attempt stands behind the
/// metadata-lock queue and the instance `GET_LOCK` of an engine that no longer exists.
///
/// Two things keep this from becoming a retry that hides a boot that never comes back. Only a death
/// *before ready* qualifies: a `Direct` engine the seed is watching die after it got ready is the
/// seed's own subject and is reported exactly as it is. And only the engine's own
/// [`fault::control_stalled_statement`] fatal, [`fault::BOOT_CONTROL_RESTARTS`] times — after that
/// the answer comes back as written, which is what the seed asserts on.
///
/// The child path (`fault::Lazy::ready`) makes the same decision and cannot share this function,
/// because its engine is a process it has to respawn; the two share the matcher, the bound and the
/// budget.
pub(crate) async fn boot_again(
    asked: usize,
    before_ready: bool,
    cfg: &Config,
    answer: &str,
) -> bool {
    if !before_ready || asked >= fault::BOOT_CONTROL_RESTARTS {
        return false;
    }
    let Some(stmt) = fault::control_stalled_statement(answer) else {
        return false;
    };
    let closed = fault::kill_queued_sessions(&cfg.dsn).await;
    let swept = if closed.is_empty() {
        "nothing of its own left queued".to_string()
    } else {
        format!(
            "closed {} session(s) it left queued: {:?}",
            closed.len(),
            closed
        )
    };
    // A `WARN` through the harness's own subscriber rather than `eprintln!`: the lines at WARN and
    // above are captured (`common::warnings`), so a seed can require the restart it armed — and
    // whoever reads the test output sees the statement, the bound, the attempt and the box's
    // pressure.
    tracing::warn!(
        "the engine died at boot before ready (instance {}): control statement `{stmt}` did not \
         answer within {:?} — restart {} of {}, the supervisor's answer to this fatal (#228), \
         {swept}. PSI io: {}; host: {}",
        cfg.instance,
        fault::CONTROL_BOUND,
        asked + 1,
        fault::BOOT_CONTROL_RESTARTS,
        fault::psi_io(),
        fault::host_pressure(),
    );
    true
}

/// The engine's own answer, as text, for a seed whose subject is the *start failing*: a bad account,
/// a setting the engine refuses, a table that is not there. With #304's answer to a boot the box
/// took, because a seed that awaits `engine::run` itself never passes through [`Instance::ready`] and
/// the policy would otherwise stop at the helper.
///
/// This is what `query_account_that_cannot_connect_stops_the_start` needs: on a box with IO pressure
/// it failed on `control statement \`CREATE TABLE if-needed\` did not answer within 10s` where it
/// wanted the account's own refusal — the box's
/// answer, reported as the seed's verdict. Asking again is what the supervisor does; any other
/// answer, and a third such one, comes back exactly as the engine gave it.
pub(crate) async fn run_until_start_fails(cfg: Config) -> String {
    logs();
    let mut asked = 0usize;
    loop {
        let (_tx, rx) = watch::channel(false);
        let health = Arc::new(Health::new(cfg.health_token.clone()));
        let answer =
            match lazy_wire_fire::engine::run(cfg.clone(), health.clone(), None, rx).await {
                Ok(()) => "the engine came up and ran to completion, it did not fail the start"
                    .to_string(),
                Err(e) => format!("{e:#}"),
            };
        if boot_again(asked, !health.is_ready(), &cfg, &answer).await {
            asked += 1;
            continue;
        }
        return answer;
    }
}

impl Instance {
    pub fn start(cfg: Config) -> Instance {
        Instance::with(cfg, None)
    }

    /// Like [`Instance::start`], with the registry the engine counts into: `Metrics::render` of
    /// that `Arc` is exactly the body `/metrics` serves (`respond` calls nothing else), so a test
    /// reads the scrape without a port to fight over.
    pub fn start_with_metrics(cfg: Config, metrics: Arc<Metrics>) -> Instance {
        Instance::with(cfg, Some(metrics))
    }

    fn with(cfg: Config, metrics: Option<Arc<Metrics>>) -> Instance {
        logs();
        let (tx, rx) = watch::channel(false);
        // The token comes from the config as it does in `main`, so a test that sets
        // LAZYWF_HEALTH_TOKEN gets a `/status` (and a `/metrics`) that ask for it.
        let health = Arc::new(Health::new(cfg.health_token.clone()));
        let h = health.clone();
        let done: Arc<Mutex<Option<anyhow::Result<()>>>> = Arc::new(Mutex::new(None));
        let d = done.clone();
        let task = tokio::spawn(async move {
            let r = lazy_wire_fire::engine::run(cfg, h, metrics, rx).await;
            *d.lock().unwrap() = Some(r);
        });
        Instance {
            stop: tx,
            task,
            health,
            done,
        }
    }

    /// Starts an instance and waits until it streams the binlog.
    pub async fn ready(cfg: Config) -> Instance {
        Instance::ready_inner(cfg, None).await
    }

    /// Like [`Instance::ready`], with the metrics registry the engine counts into (see
    /// [`Instance::start_with_metrics`]).
    pub async fn ready_with_metrics(cfg: Config, metrics: Arc<Metrics>) -> Instance {
        Instance::ready_inner(cfg, Some(metrics)).await
    }

    async fn ready_inner(cfg: Config, metrics: Option<Arc<Metrics>>) -> Instance {
        let mut restarts = 0usize;
        loop {
            let i = Instance::with(cfg.clone(), metrics.clone());
            // The first attempt keeps the budget every start has always had. A restarted one gets
            // a generous one, for the same reason `fault::Lazy::ready` re-arms its deadline on a
            // respawn: before the new engine can answer anything it may have to wait out the
            // instance lock of the attempt whose statement is still in flight on the server, and
            // the takeover is the product's own schedule, measured in tens of seconds. A start
            // helper that cut that short would report a boot that was on its way as a failed one.
            let budget = if restarts == 0 {
                Duration::from_secs(20)
            } else {
                Duration::from_secs(120)
            };
            let allowed = deadline(budget);
            let until = Instant::now() + allowed;
            let failed = loop {
                if i.health.is_ready() {
                    return i;
                }
                if i.task.is_finished() {
                    break i.done.lock().unwrap().take();
                }
                if Instant::now() > until {
                    panic!(
                        "the engine did not get ready in {allowed:?} (it is still running; an \
                         idle box allows {budget:?})"
                    );
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            };
            // The boot the box took (#304), the in-process twin of `fault::Lazy::ready`'s
            // restart. #228 made a startup control statement that does not answer within
            // `CONTROL_STATEMENT_TIMEOUT` a failed start ON PURPOSE, because a hung control
            // connection is the fault the supervisor answers by restarting the child; here the
            // child is this task, so this start helper is the supervisor. Observed on the shared
            // host in the query-account seeds: `run()` returned the `CREATE TABLE if-needed`
            // stall, and the seed died for the box's IO instead of its own subject. The engine is
            // built from the same configuration as a fresh process would be, so a restart is the
            // same question twice — and [`boot_again`] is the one place that decides it is. Any
            // other reason it did not get ready, and a third stall, panics with the engine's own
            // answer, exactly as before.
            if boot_again(restarts, true, &cfg, &format!("{failed:?}")).await {
                restarts += 1;
                drop(i);
                continue;
            }
            panic!("the engine did not get ready: {failed:?}");
        }
    }

    /// Waits until no rule has keys pending or an action in flight (twice in a row, a status
    /// period apart): trailing fires of earlier changes are done.
    pub async fn quiet(&self) {
        let allowed = deadline(Duration::from_secs(20));
        let until = Instant::now() + allowed;
        let mut calm = 0;
        while calm < 2 {
            let s = self.health.status();
            let busy = s["rules"].as_object().is_none_or(|r| {
                r.values()
                    .any(|v| v["pending_keys"] != 0 || v["firing"] == true)
            });
            calm = if busy { 0 } else { calm + 1 };
            if Instant::now() > until {
                panic!("the engine did not quiet down in {allowed:?}: {s}");
            }
            tokio::time::sleep(Duration::from_millis(300)).await;
        }
    }

    /// Asks the engine to shut down and returns at once. A test that has to see what the engine
    /// stood in WHEN the shutdown was asked for — mid-transaction is the case that matters — reads
    /// its witnesses between this and [`Instance::wait_stopped`]; reading them after the wait is
    /// worthless, because the wait gives the engine seconds to finish the transaction it was
    /// reading and deliver everything it held.
    pub fn signal_stop(&self) {
        let _ = self.stop.send(true);
    }

    /// Waits for an engine whose shutdown [`Instance::signal_stop`] already asked for.
    pub async fn wait_stopped(self) {
        let grace = deadline(Duration::from_secs(20));
        match tokio::time::timeout(grace, self.task).await {
            Ok(Ok(())) => {}
            other => panic!("engine did not stop cleanly: {other:?} after {grace:?}"),
        }
        let engine = self.done.lock().unwrap().take();
        match engine {
            Some(Ok(())) => {}
            other => panic!("engine did not stop cleanly: the engine answered {other:?}"),
        }
    }

    pub async fn stop(self) {
        let _ = self.stop.send(true);
        let grace = deadline(Duration::from_secs(20));
        match tokio::time::timeout(grace, self.task).await {
            Ok(Ok(())) => {}
            other => panic!("engine did not stop cleanly: {other:?} after {grace:?}"),
        }
        let engine = self.done.lock().unwrap().take();
        match engine {
            Some(Ok(())) => {}
            other => panic!("engine did not stop cleanly: the engine answered {other:?}"),
        }
    }
}

#[derive(Debug, Clone)]
pub struct Req {
    pub method: String,
    pub path: String,
    pub headers: Vec<(String, String)>,
    pub body: String,
    /// When the bytes of this request were read, stamped by the accept task before the handler
    /// and before the state lock. A test that measures how long the engine took to reach a
    /// target measures to this instant, not to the moment it happened to ask for the requests.
    pub arrived: Instant,
}

impl Req {
    pub fn header(&self, n: &str) -> Option<&str> {
        self.headers
            .iter()
            .find(|(k, _)| k.eq_ignore_ascii_case(n))
            .map(|(_, v)| v.as_str())
    }

    /// The Standard Webhooks v1 signature a receiver computes over this request with `key`
    /// (the raw HMAC key, the base64 of a `whsec_` secret's remainder): `v1,` + the base64 of
    /// the HMAC-SHA256 of `<webhook-id>.<webhook-timestamp>.<body>`.
    pub fn standard_signature(&self, key: &[u8]) -> Option<String> {
        use sha2::Sha256;
        let id = self.header("webhook-id")?;
        let ts = self.header("webhook-timestamp")?;
        let mut mac = Hmac::<Sha256>::new_from_slice(key).ok()?;
        mac.update(id.as_bytes());
        mac.update(b".");
        mac.update(ts.as_bytes());
        mac.update(b".");
        mac.update(self.body.as_bytes());
        Some(format!(
            "v1,{}",
            base64::engine::general_purpose::STANDARD.encode(mac.finalize().into_bytes())
        ))
    }

    /// Whether this request carries the standard signature of `key` (one of its space-separated
    /// `v1,` entries is what the receiver recomputes).
    pub fn standard_ok(&self, key: &[u8]) -> bool {
        let want = self.standard_signature(key);
        self.header("webhook-signature")
            .is_some_and(|h| h.split_whitespace().any(|e| Some(e) == want.as_deref()))
    }

    /// Whether this request's header `h` is `prefix` + the hex HMAC-SHA256 of its body with
    /// `key` (the GitHub-style default of the hmac signing).
    pub fn hmac_ok(&self, key: &[u8], h: &str, prefix: &str) -> bool {
        use sha2::Sha256;
        let mut mac = Hmac::<Sha256>::new_from_slice(key).unwrap();
        mac.update(self.body.as_bytes());
        let want = format!("{}{}", prefix, hex::encode(mac.finalize().into_bytes()));
        self.header(h) == Some(want.as_str())
    }

    /// NDJSON body lines as JSON.
    pub fn ndjson(&self) -> Vec<serde_json::Value> {
        self.body
            .lines()
            .filter(|l| !l.trim().is_empty())
            .map(|l| serde_json::from_str(l).unwrap())
            .collect()
    }

    /// The body parsed as YAML (the `yaml` helper's round-trip check).
    pub fn yaml(&self) -> serde_json::Value {
        let v: yaml_serde::Value = yaml_serde::from_str(&self.body)
            .unwrap_or_else(|e| panic!("the body is not YAML ({e}):\n{}", self.body));
        yaml_to_json(&v)
    }
}

/// A `yaml_serde::Value` as the JSON value it holds (numbers through their text form, so
/// `12.5` compares as `12.5`).
fn yaml_to_json(v: &yaml_serde::Value) -> serde_json::Value {
    use serde_json::Value as J;
    match v {
        yaml_serde::Value::Null => J::Null,
        yaml_serde::Value::Bool(b) => J::Bool(*b),
        yaml_serde::Value::Number(n) => {
            serde_json::from_str(&n.to_string()).unwrap_or_else(|e| panic!("number: {e}"))
        }
        yaml_serde::Value::String(s) => J::String(s.clone()),
        yaml_serde::Value::Sequence(a) => J::Array(a.iter().map(yaml_to_json).collect()),
        yaml_serde::Value::Mapping(m) => {
            let mut o = serde_json::Map::new();
            for (k, val) in m.iter() {
                o.insert(
                    match yaml_to_json(k) {
                        J::String(s) => s,
                        other => other.to_string(),
                    },
                    yaml_to_json(val),
                );
            }
            J::Object(o)
        }
        yaml_serde::Value::Tagged(_) => panic!("a tagged value in a test body"),
    }
}

type Handler = Box<dyn Fn(&Req) -> (u16, String) + Send>;
type HeaderFn = Box<dyn Fn(&Req) -> Vec<(String, String)> + Send>;

/// The chaos fault modes of the mock (design §1 P4, §3). Every firing registers itself in
/// the harness fault log, like the proxy commands: a held or cut answer is a fault event,
/// never a delivery.
enum MockFault {
    Live,
    /// Answer `n` requests, then accept and never answer (the mid-flush anchor of P1).
    HoldAfter {
        n: usize,
        answered: usize,
    },
    /// Answer the first `n` requests with `status` (design §3: the 5xx burst of T3; S5 keeps a
    /// flush refused with it). A refused answer is a fault event the mock itself registers, never
    /// a delivery (design §1 P4).
    RespondNth {
        n: usize,
        status: u16,
        answered: usize,
    },
    /// Answer every request `ms` after it arrives (design §3's `delay`, T2's two stages: slow but
    /// answering, then slower than the client's timeout). Every firing is a fault event; an answer
    /// that lands *after* `over` — the target's own `timeout_ms` — is not a delivery, because the
    /// engine had already given up on it. Counting one would let the sampler close a phase whose
    /// confirmation never happened, which is the lie P4 exists to prevent.
    Delay {
        ms: u64,
        over: u64,
    },
    /// T4's `cut_mid_answer`: the request is read in full, the response goes out as the head plus
    /// half the body, and the connection is reset — for the first `n` requests. A cut answer is a
    /// fault event, never a delivery (design §1 P4).
    CutMidAnswer {
        n: usize,
        fired: usize,
    },
}

struct MockState {
    reqs: Vec<Req>,
    handler: Handler,
    headers: HeaderFn,
    fault: MockFault,
    /// Full 2xx answers only (P4's delivery record): when the mock answered, and which keys
    /// (`{{join keys ","}}` bodies split on the documented separator) that answer carried.
    deliveries: Vec<(Instant, BTreeSet<String>)>,
    /// Answers written after the client's own timeout had passed (`delay` mode): they happened,
    /// and they are not deliveries. Reported by [`Mock::late_answers`].
    late: u64,
    /// Times `cut_mid_answer` has fired. Counted where the reset is performed, so a seed that
    /// claims five half-answers can show five.
    cuts: u64,
    /// Times the `delay` mode has answered slowly.
    delays: u64,
    fault_log: Option<fault::FaultLog>,
    tag: String,
}

/// An HTTP server that records requests and answers with a replaceable handler.
#[derive(Clone)]
pub struct Mock {
    pub addr: SocketAddr,
    state: Arc<Mutex<MockState>>,
}

impl Mock {
    pub async fn start() -> Mock {
        Mock::start_on(0).await
    }

    /// On a fixed port (a backend other servers are configured with).
    pub async fn start_on(port: u16) -> Mock {
        let listener = TcpListener::bind(("127.0.0.1", port)).await.unwrap();
        let addr = listener.local_addr().unwrap();
        let state = Arc::new(Mutex::new(MockState {
            reqs: Vec::new(),
            handler: Box::new(|_| (200, "{}".into())),
            headers: Box::new(|_| Vec::new()),
            fault: MockFault::Live,
            deliveries: Vec::new(),
            late: 0,
            cuts: 0,
            delays: 0,
            fault_log: None,
            tag: "mock".into(),
        }));
        let st = state.clone();
        tokio::spawn(async move {
            // A transient accept error (EMFILE under an fd storm, a lost child mid-handshake)
            // must not retire the mock: a mock that stopped accepting looks exactly like a
            // target that stopped answering.
            let mut accept_errs = 0u64;
            loop {
                match listener.accept().await {
                    Ok((mut s, _)) => {
                        let st = st.clone();
                        tokio::spawn(async move {
                            let mut buf: Vec<u8> = Vec::new();
                            loop {
                                let head_end = loop {
                                    if let Some(i) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
                                        break i + 4;
                                    }
                                    let mut chunk = [0u8; 8192];
                                    match s.read(&mut chunk).await {
                                        Ok(0) | Err(_) => return,
                                        Ok(n) => buf.extend_from_slice(&chunk[..n]),
                                    }
                                };
                                let head = String::from_utf8_lossy(&buf[..head_end]).to_string();
                                let mut lines = head.split("\r\n");
                                let first = lines.next().unwrap_or("");
                                let mut parts = first.split_whitespace();
                                let method = parts.next().unwrap_or("").to_string();
                                let path = parts.next().unwrap_or("").to_string();
                                let headers: Vec<(String, String)> = lines
                                    .filter_map(|l| {
                                        l.split_once(':').map(|(a, b)| {
                                            (a.trim().to_string(), b.trim().to_string())
                                        })
                                    })
                                    .collect();
                                let len: usize = headers
                                    .iter()
                                    .find(|(k, _)| k.eq_ignore_ascii_case("content-length"))
                                    .and_then(|(_, v)| v.parse().ok())
                                    .unwrap_or(0);
                                while buf.len() < head_end + len {
                                    let mut chunk = [0u8; 8192];
                                    match s.read(&mut chunk).await {
                                        Ok(0) | Err(_) => return,
                                        Ok(n) => buf.extend_from_slice(&chunk[..n]),
                                    }
                                }
                                let body = String::from_utf8_lossy(&buf[head_end..head_end + len])
                                    .to_string();
                                buf.drain(..head_end + len);
                                // Stamped here, before the handler and before the state lock: the instant
                                // the request is *here*, not the instant a test asks about it.
                                let arrived = Instant::now();
                                let req = Req {
                                    method,
                                    path,
                                    headers,
                                    body,
                                    arrived,
                                };
                                // The fault modes gate the answer. A request that arrives once
                                // hold_after is spent is accepted and frozen (never answered); when the
                                // mock heals, the held connection is reset — an answer that lands after
                                // the engine timed out is not a delivery, it is a lie (design §1 P4).
                                let mut held_logged = false;
                                loop {
                                    let hold = {
                                        let mut g = st.lock().unwrap();
                                        match &mut g.fault {
                                            MockFault::HoldAfter { n, answered }
                                                if *answered >= *n =>
                                            {
                                                true
                                            }
                                            MockFault::HoldAfter { answered, .. } => {
                                                *answered += 1;
                                                false
                                            }
                                            // respond_nth answers every request (some with 5xx):
                                            // nothing is ever held by it.
                                            MockFault::RespondNth { .. } => false,
                                            // The two target-class modes answer late or answer
                                            // half: neither ever freezes a request the way
                                            // `hold_after` does.
                                            MockFault::Delay { .. } => false,
                                            MockFault::CutMidAnswer { .. } => false,
                                            MockFault::Live => false,
                                        }
                                    };
                                    if !hold {
                                        break;
                                    }
                                    if !held_logged {
                                        held_logged = true;
                                        // ONE lock, one scope: a second `st.lock()` while this guard is
                                        // alive self-deadlocks the non-reentrant mutex, parks a runtime
                                        // worker holding it, and then every task that touches the mock
                                        // parks too (which is how the whole suite once froze silently).
                                        let mut g = st.lock().unwrap();
                                        if let Some(l) = &g.fault_log {
                                            l.add(format!(
                                                "mock {} hold_after fired: {} {} held",
                                                g.tag, req.method, req.path
                                            ));
                                        }
                                        g.reqs.push(req.clone());
                                    }
                                    tokio::time::sleep(Duration::from_millis(50)).await;
                                }
                                if held_logged {
                                    // Reset the held connection on heal: the request was neither
                                    // answered nor delivered (#[allow]: linger-0 never blocks).
                                    #[allow(deprecated)]
                                    let _ = s.set_linger(Some(Duration::ZERO));
                                    return;
                                }
                                let keys: BTreeSet<String> = req
                                    .body
                                    .split(',')
                                    .map(|k| k.trim().to_string())
                                    .filter(|k| !k.is_empty())
                                    .collect();
                                // The tag/method/path the two target-class modes name in their fault-log lines. Taken
                                // here, while `req` still exists: the handler block below moves
                                // it into the request log.
                                let described = format!("{} {}", req.method, req.path);
                                let (status, body, extra) = {
                                    let mut g = st.lock().unwrap();
                                    let (mut status, body) = (g.handler)(&req);
                                    // The `respond_nth` burst: the answer is overridden here, in
                                    // the same single lock scope the held-request path warns
                                    // about, and the firing is registered in the harness fault log
                                    // (one lock each, never the mock's while the log's is held).
                                    let mut refused = None;
                                    // The tag is copied out first: `g.fault` is borrowed mutably
                                    // for the rest of this scope.
                                    let tag = g.tag.clone();
                                    if let MockFault::RespondNth {
                                        n,
                                        status: s,
                                        answered,
                                    } = &mut g.fault
                                    {
                                        if *answered < *n {
                                            *answered += 1;
                                            status = *s;
                                            refused = Some(format!(
                                                "mock {tag} respond_nth({n})={s} fired: {} {} \
                                                 refused ({}/{})",
                                                req.method, req.path, *answered, n
                                            ));
                                        }
                                    }
                                    let extra: String = (g.headers)(&req)
                                        .into_iter()
                                        .map(|(k, v)| format!("{k}: {v}\r\n"))
                                        .collect();
                                    g.reqs.push(req);
                                    if let (Some(l), Some(msg)) = (&g.fault_log, refused) {
                                        l.add(msg);
                                    }
                                    (status, body, extra)
                                };
                                // The two target-class modes fire here: after the request has been read in full and
                                // recorded, before any byte of the answer goes out. Both register
                                // the firing in the harness fault log (design §3), which is what
                                // makes a duplicate inside their window a legitimate one, and
                                // neither is ever a delivery (design §1 P4).
                                let (delay_ms, over_ms, cut_now) = {
                                    let g = st.lock().unwrap();
                                    match &g.fault {
                                        MockFault::Delay { ms, over } => (*ms, *over, false),
                                        MockFault::CutMidAnswer { n, fired } => (0, 0, *fired < *n),
                                        _ => (0, 0, false),
                                    }
                                };
                                if cut_now {
                                    let bytes = body.as_bytes();
                                    // At least one byte: a half of an empty body would be a clean
                                    // head-only answer, and T4 is about a body that stops short.
                                    let half = (bytes.len() / 2).max(1);
                                    let head = format!(
                                        "HTTP/1.1 {status} X\r\nContent-Type: application/json\r\n{extra}Content-Length: {}\r\n\r\n",
                                        bytes.len()
                                    );
                                    // ONE lock, one scope, and it closes before the first await
                                    // (the held-request path above says why): the guard must not
                                    // live across a `write_all`.
                                    {
                                        let mut g = st.lock().unwrap();
                                        if let MockFault::CutMidAnswer { fired, .. } = &mut g.fault
                                        {
                                            *fired += 1;
                                        }
                                        g.cuts += 1;
                                        let msg = format!(
                                            "mock {} cut_mid_answer fired: {described} answered \
                                             with the head and {half}/{} body bytes, then RST",
                                            g.tag,
                                            bytes.len()
                                        );
                                        if let Some(l) = &g.fault_log {
                                            l.add(msg);
                                        }
                                    }
                                    // Head and half the body, then a reset: the client must see a
                                    // broken *connection* in the middle of a body it was told to
                                    // expect. A clean FIN would be a short answer, and T4 is about
                                    // the IO error, not about a truncated document.
                                    let _ = s.write_all(head.as_bytes()).await;
                                    let _ = s.write_all(&bytes[..half]).await;
                                    let _ = s.flush().await;
                                    // The half body has to be on the wire before the reset: a
                                    // linger-0 close discards what the kernel has not sent yet,
                                    // and a client that saw nothing would report a dead port
                                    // rather than the mid-body cut the seed is about.
                                    tokio::time::sleep(Duration::from_millis(50)).await;
                                    // #[allow]: linger-0 never blocks (as in the held-request path).
                                    #[allow(deprecated)]
                                    let _ = s.set_linger(Some(Duration::ZERO));
                                    return;
                                }
                                let mut late = false;
                                if delay_ms > 0 {
                                    tokio::time::sleep(Duration::from_millis(delay_ms)).await;
                                    // Past the client's own timeout the answer is a fault event,
                                    // not a delivery: the engine had already given up and will
                                    // retry, and counting this would let the sampler close a phase
                                    // whose confirmation never happened.
                                    late = delay_ms > over_ms;
                                    let mut g = st.lock().unwrap();
                                    g.delays += 1;
                                    if late {
                                        g.late += 1;
                                    }
                                    let msg = format!(
                                        "mock {} delay({delay_ms}) fired: {described} answered \
                                         {delay_ms} ms after it arrived{}",
                                        g.tag,
                                        if late {
                                            " — past the client's timeout, so not a delivery"
                                        } else {
                                            ""
                                        }
                                    );
                                    if let Some(l) = &g.fault_log {
                                        l.add(msg);
                                    }
                                }
                                let resp = format!(
                            "HTTP/1.1 {status} X\r\nContent-Type: application/json\r\n{extra}Content-Length: {}\r\n\r\n{body}",
                            body.len()
                        );
                                if s.write_all(resp.as_bytes()).await.is_err() {
                                    return;
                                }
                                if (200..300).contains(&status) && !late {
                                    // A delivery: the request the mock answered 2xx *in full*.
                                    st.lock().unwrap().deliveries.push((Instant::now(), keys));
                                }
                            }
                        });
                    }
                    Err(e) => {
                        accept_errs += 1;
                        if accept_errs <= 5 || accept_errs.is_multiple_of(100) {
                            eprintln!("mock> accept error #{accept_errs}: {e}");
                        }
                        tokio::time::sleep(Duration::from_millis(20)).await;
                    }
                }
            }
        });
        Mock { addr, state }
    }

    pub fn url(&self) -> String {
        format!("http://{}", self.addr)
    }

    pub fn respond(&self, f: impl Fn(&Req) -> (u16, String) + Send + 'static) {
        self.state.lock().unwrap().handler = Box::new(f);
    }

    /// Extra response headers.
    pub fn headers(&self, f: impl Fn(&Req) -> Vec<(String, String)> + Send + 'static) {
        self.state.lock().unwrap().headers = Box::new(f);
    }

    pub fn requests(&self) -> Vec<Req> {
        self.state.lock().unwrap().reqs.clone()
    }

    /// The earliest moment a request for `path` reached this mock (`None`: none has yet). The
    /// stamp is the accept task's, so a test that bounds how long the engine took to reach a
    /// target is bound to the arrival, not to the interval of its own polling.
    pub fn arrived(&self, path: &str) -> Option<Instant> {
        self.state
            .lock()
            .unwrap()
            .reqs
            .iter()
            .filter(|r| r.path == path)
            .map(|r| r.arrived)
            .min()
    }

    pub fn clear(&self) {
        let mut g = self.state.lock().unwrap();
        g.reqs.clear();
        g.deliveries.clear();
    }

    /// Register this mock's fault firings in a harness fault log (P4's windowing).
    pub fn set_fault_log(&self, log: fault::FaultLog) {
        self.state.lock().unwrap().fault_log = Some(log);
    }

    /// Name this mock in fault-log lines ("t1-down").
    pub fn tag(&self, tag: &str) {
        self.state.lock().unwrap().tag = tag.to_string();
    }

    /// Answer the first `n` still-unanswered requests with the current handler, then accept
    /// and freeze (the mid-flush anchor). Each frozen request registers a fault event.
    pub fn hold_after(&self, n: usize) {
        let mut g = self.state.lock().unwrap();
        g.fault = MockFault::HoldAfter { n, answered: 0 };
        if let Some(l) = &g.fault_log {
            l.add(format!("mock {} hold_after({n}) armed", g.tag));
        }
    }

    /// Answer the first `n` still-unanswered requests with `status`, the rest with the current
    /// handler (design §3's `respond_nth`). Every refusal it hands out registers a fault-log
    /// event, so a refused flush is a fault event, never a delivery (design §1 P4).
    pub fn respond_nth(&self, n: usize, status: u16) {
        let mut g = self.state.lock().unwrap();
        g.fault = MockFault::RespondNth {
            n,
            status,
            answered: 0,
        };
        if let Some(l) = &g.fault_log {
            l.add(format!("mock {} respond_nth({n}, {status}) armed", g.tag));
        }
    }

    /// Answer every request `ms` after it arrives — design §3's `delay`, and T2's two stages: an
    /// `ms` under the target's timeout answers late but in time, an `ms` over it answers after the
    /// engine has given up. `timeout_ms` is the target row's own `timeout_ms`, and an answer later
    /// than that is a fault event and *not* a delivery: the client had already gone, so treating it
    /// as delivered would let the sampler close a phase no one ever confirmed.
    pub fn delay(&self, ms: u64, timeout_ms: u64) {
        let mut g = self.state.lock().unwrap();
        g.fault = MockFault::Delay {
            ms,
            over: timeout_ms,
        };
        if let Some(l) = &g.fault_log {
            l.add(format!(
                "mock {} delay({ms} ms, client timeout {timeout_ms} ms) armed",
                g.tag
            ));
        }
    }

    /// Design §3's `cut_mid_answer` (T4): for the next `n` requests, send the response head and
    /// half the body, then reset the connection. A half answer is a connection error on the
    /// client's side, which is the whole point of the seed; it is a fault event, never a delivery.
    pub fn cut_mid_answer(&self, n: usize) {
        let mut g = self.state.lock().unwrap();
        g.fault = MockFault::CutMidAnswer { n, fired: 0 };
        if let Some(l) = &g.fault_log {
            l.add(format!("mock {} cut_mid_answer({n}) armed", g.tag));
        }
    }

    /// Times the `delay` mode answered slowly — T2's proof the slow stage was a fact at the mock
    /// and not a mode string nobody armed.
    pub fn delay_firings(&self) -> u64 {
        self.state.lock().unwrap().delays
    }

    /// Times `delay` answered after the client's timeout had passed: real answers the engine never
    /// received, counted separately because they must not be mistaken for deliveries.
    pub fn late_answers(&self) -> u64 {
        self.state.lock().unwrap().late
    }

    /// Times `cut_mid_answer` fired, counted where the reset is performed.
    pub fn cut_firings(&self) -> u64 {
        self.state.lock().unwrap().cuts
    }

    /// Clear the fault mode. Held requests get an RST, never a late answer.
    pub fn heal(&self) {
        let mut g = self.state.lock().unwrap();
        g.fault = MockFault::Live;
        if let Some(l) = &g.fault_log {
            l.add(format!("mock {} heal() (held requests reset)", g.tag));
        }
    }

    /// The keys carried by requests the mock answered 2xx in full, `{{join keys ","}}` split
    /// on the separator. Fault answers (held, 5xx, cut) never contribute (design §1 P4).
    pub fn keys_received(&self) -> BTreeSet<String> {
        let mut out = BTreeSet::new();
        for (_, keys) in &self.state.lock().unwrap().deliveries {
            out.extend(keys.iter().cloned());
        }
        out
    }

    /// Every full-2xx answer as (instant, keys) — the P4 record.
    pub fn deliveries(&self) -> Vec<(Instant, BTreeSet<String>)> {
        self.state.lock().unwrap().deliveries.clone()
    }

    /// Exact delivery counts are *reported*, never asserted (dedupe/debounce are timing-
    /// sensitive by design); this is the reporting input.
    pub fn delivery_count(&self) -> usize {
        self.state.lock().unwrap().deliveries.len()
    }
}

/// The round trip of one of this harness's DB calls: a fresh connection, one query, the
/// disconnect. Measured three times in a thread of its own, the slowest one kept.
///
/// This is the load of the host as these tests feel it. What they wait for travels exactly this
/// path: the write goes over such a connection, the engine reads the binlog those commits land
/// in, and a server that answers slowly slows all of it down. That says more than the run-queue
/// depth of the box does. `None` when there is no server to ask.
///
/// Every call measures anew: it is the load probe of the moment, and callers that poll it
/// throttle themselves (`wait_scale` does, at its 5 s probe period). Measuring once and keeping
/// the answer for a whole suite is exactly what let a box that got busy mid-suite keep
/// idle-box deadlines (the `sql_targets` flake of 2026-11-26, F-4).
pub fn db_rtt() -> Option<Duration> {
    let dsn = root_dsn()?;
    // A thread with a runtime of its own: this is called from inside the test's runtime.
    std::thread::spawn(move || {
        let probe = async move {
            let mut worst = Duration::ZERO;
            for _ in 0..3 {
                let t = Instant::now();
                let url = format!("{dsn}/?prefer_socket=false");
                let mut c = mysql_async::Conn::new(Opts::from_url(&url)?).await?;
                let _: Vec<i8> = c.query("SELECT 1").await?;
                quit(c).await;
                worst = worst.max(t.elapsed());
            }
            Ok::<_, mysql_async::Error>(worst)
        };
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .ok()?
            .block_on(probe)
            .ok()
    })
    .join()
    .unwrap_or_default()
}

/// How much longer every deadline of this harness allows than an idle box needs.
///
/// What a test waits for travels a path the test does not control: the commit, the binlog, the
/// engine in this very process (competing with the test's own tasks for its worker threads), the
/// target's HTTP call, the mock's accept task. A host that is busy with other work delays all of
/// it, and a fixed deadline turns that into a flake that says nothing about the product. So the
/// deadlines are the ones of an idle box multiplied by a factor: `LAZYWF_TEST_WAIT_SCALE` when it
/// is set (the shared runner raises it while the box is loaded), otherwise the slowest of three
/// probes of the moment — the server's round trip, the host's own run-queue depth per core, and
/// the host's IO stall share (PSI). It never drops below 1, so on a quiet machine and on CI these
/// are exactly the old deadlines, and it never goes above 8, so a condition that really never
/// comes still fails — minutes later at the worst, with the allowance it used in the message.
///
/// The IO term exists because the other two are blind to a stall that is not visible in the
/// run queue or in the query path: on 2026-12-06 a heavy IO stall read loadavg 11 on 16 cores
/// (0.69 per core) with a round trip under 5 ms — scale 1.0, idle-box budgets — while
/// `/proc/pressure/io` `some avg10` stood at 37 and `full` at 30, and two timing tests failed
/// for the box, not the product (#294). `some avg10` is the share of the last 10 s during
/// which some task was stalled on IO: a quiet box reads 0 there and the term is exactly 1.0,
/// and it grows linearly — 25 % stalled asks for 2, a fully stalled box for 5 — bounded by the
/// same clamp as the rest. No PSI file (a kernel without it, or a container that hides it): no
/// opinion, the other two probes decide as before.
///
/// The measurement is taken *while the suite runs*, not once at its start: a suite is one process
/// of several minutes, and the work of other projects can arrive long after the first wait (that
/// is how F-4 flaked: the scale was frozen at 1.0 while a loaded box doubled the wall time of a
/// later wait). A probe runs at most every 5 s, and the scale is the highest sample of the last
/// 45 s — a load spike covers the waits that follow it, a box quiet throughout still measures
/// exactly 1. The probe blocks its caller for its own duration (a few ms on an idle server, a
/// failed one short of that), so it must stay throttled.
pub fn wait_scale() -> f64 {
    /// How often the load probe may run at most.
    const PROBE_TTL: Duration = Duration::from_secs(5);
    /// How long a sample keeps counting.
    const SAMPLE_WINDOW: Duration = Duration::from_secs(45);

    struct Scale {
        /// The samples of the window, oldest first.
        samples: VecDeque<(Instant, f64)>,
        /// The earliest a new probe may run; `None` until the first has.
        next_probe: Option<Instant>,
        /// The last scale written out, so the line appears when the number moves.
        printed: f64,
    }

    static SCALE: Mutex<Scale> = Mutex::new(Scale {
        samples: VecDeque::new(),
        next_probe: None,
        printed: -1.0,
    });

    // The operator's word beats any measurement, as it always has.
    if let Some(told) = std::env::var("LAZYWF_TEST_WAIT_SCALE")
        .ok()
        .and_then(|v| v.trim().parse::<f64>().ok())
    {
        return told.clamp(1.0, 8.0);
    }

    let mut g = SCALE.lock().expect("the wait scale samples");
    let now = Instant::now();
    let mut probe = None;
    if g.next_probe.is_none_or(|t| now >= t) {
        g.next_probe = Some(now + PROBE_TTL);
        // A connect, a query and a disconnect of one of these servers: 1-3 ms when it is idle.
        let rtt = db_rtt();
        let from_server = rtt.map_or(1.0, |r| r.as_secs_f64() / 0.005);
        let from_host = std::fs::read_to_string("/proc/loadavg")
            .ok()
            .and_then(|s| {
                s.split_whitespace()
                    .next()
                    .and_then(|v| v.parse::<f64>().ok())
            })
            .zip(std::thread::available_parallelism().ok())
            .map(|(load, cores)| load / cores.get() as f64)
            .unwrap_or(1.0);
        // The stall share the load average and the round trip can both hide (see the doc above):
        // `some avg10` of PSI's io line, `avg10=<p>` on the line that starts with `some`. The
        // file exists and is readable on every kernel with PSI; anything else reads as no
        // opinion (1.0), which is exactly the behaviour of the probe before #294.
        let psi_avg10 = std::fs::read_to_string("/proc/pressure/io")
            .ok()
            .and_then(|s| {
                s.lines().find(|l| l.starts_with("some")).and_then(|l| {
                    l.split_whitespace()
                        .find_map(|t| t.strip_prefix("avg10="))
                        .and_then(|v| v.parse::<f64>().ok())
                })
            });
        let from_psi = psi_avg10.map_or(1.0, |p| 1.0 + p / 25.0);
        g.samples
            .push_back((now, from_server.max(from_host).max(from_psi)));
        while g
            .samples
            .front()
            .is_some_and(|(t, _)| now - *t > SAMPLE_WINDOW)
        {
            g.samples.pop_front();
        }
        probe = Some(format!(
            "server round trip {rtt:?}, host load per core {from_host:.2}, io stall {}",
            psi_avg10.map_or_else(|| "n/a".to_string(), |p| format!("{p:.0}%"))
        ));
    }
    let s = g
        .samples
        .iter()
        .map(|(_, s)| *s)
        .fold(1.0_f64, f64::max)
        .clamp(1.0, 8.0);
    if (s - g.printed).abs() >= 0.5 {
        g.printed = s;
        match probe {
            Some(p) => eprintln!("wait scale: {s} ({p})"),
            None => eprintln!("wait scale: {s}"),
        }
    }
    s
}

/// The time to allow for a condition that is expected within `base` on an idle box.
pub fn deadline(base: Duration) -> Duration {
    Duration::from_secs_f64(base.as_secs_f64() * wait_scale())
}

/// Polls `f` until it returns `Some` or `timeout` passes (`timeout` is the allowance of an idle
/// box: [`deadline`] scales it for the load of the host).
pub async fn wait_for<T, F, Fut>(timeout: Duration, what: &str, mut f: F) -> T
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = Option<T>>,
{
    let allowed = deadline(timeout);
    let until = Instant::now() + allowed;
    loop {
        if let Some(v) = f().await {
            return v;
        }
        if Instant::now() > until {
            panic!(
                "timed out waiting for {what} after {allowed:?} (an idle box allows {timeout:?})"
            );
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

pub async fn sleep_ms(ms: u64) {
    tokio::time::sleep(Duration::from_millis(ms)).await;
}

/// The widest wall-clock cost of one transaction of `rows` rows among `txns` commits into
/// `table`, measured now, by this harness's own connection.
///
/// The idiom #294 left, in one place instead of one copy per test. A timing bound a test
/// sets against the cost of a write — the flush window a burst has to out-fill (B1 and its e2e
/// twin), the debounce window a changing key has to outrun (`bounded_delay_while_keys_keep_changing`)
/// — is an idle-box number the moment the box is IO-stalled: `delay(2500, 3000)` on a box where
/// a 10-row commit costs a second is a window three times too short, and what it gates on then
/// never happens at all. So the test that needs such a bound measures the write first and derives
/// the bound from what the host charges for it *at this moment*, with its historical constant kept
/// as the floor (an idle host therefore sees exactly the numbers it always saw).
///
/// `row` builds one row's value list from its ordinal, so each caller keeps its own table's shape.
/// `table` must be one no trigger of the test's rules watches: the point is to pay for a commit
/// without queueing a key or answering a select. Measure with the engine already up and polling —
/// the load the writes under test will run under is this one, not the load of an empty box.
pub async fn measured_write_cost(
    db: &Db,
    table: &str,
    txns: u32,
    rows: u32,
    row: impl Fn(u32) -> String,
) -> Duration {
    let mut worst = Duration::ZERO;
    for t in 0..txns {
        let vals: Vec<String> = ((t * rows)..(t * rows + rows)).map(&row).collect();
        let since = Instant::now();
        db.exec(&format!("INSERT INTO {table} VALUES {}", vals.join(",")))
            .await;
        worst = worst.max(since.elapsed());
    }
    worst
}

/// The rule's status row, once its position stands strictly past `after`: the write that attests
/// the engine has READ everything this test committed up to `after`. Asked of a config table's
/// own write it says more than the position: `apply` arms `config_dirty` in the instant it reads
/// the row event, and the tick that writes the status rows runs `reload_config` before it
/// persists (`Engine::tick`'s dirty arm, `src/engine.rs`), so no row can carry a position past a
/// config edit before the reload that edit armed has run. Waiting for that move instead of
/// sleeping a fixed time and hoping a poll fell inside it is what makes an assertion about what
/// the row does NOT carry mean something. Takes the position from [`binlog_end`] in the test,
/// with a [`Db::tick`] behind it: a rule with nothing pending cannot pass a write of the status
/// table that slipped in front of it, and the tick is a transaction of a table of its own.
///
/// Same helper as the one #284 carried beside the fake-broker tests: when that PR landed on main
/// its local copy went away and this one, in `common`, stayed — both suites' tests take it from
/// `common::*`, so there is one reading of "the row moved", not two that can drift.
pub async fn wait_rule_past(
    db: &Db,
    rule: &str,
    after: &(String, u64),
) -> (String, u64, String, Option<String>) {
    let want = after.clone();
    wait_for(
        Duration::from_secs(30),
        &format!("rule {rule}'s row to move on past {}:{}", want.0, want.1),
        || async {
            db.status(rule)
                .await
                .filter(|(f, p, _, _)| (f.as_str(), *p) > (want.0.as_str(), want.1))
        },
    )
    .await
}

/// Whether the engine's own `/status` says `rule`'s reset walk is over and the rule has nothing
/// of its own in flight. The LIVE entry, not the status row: the row's `reset_state` reaches the
/// table on the status cadence, a beat behind the engine, so a test that reads `done:` there has
/// read the last walk the persist happened to write. `firing` is the rule's lane, and a reset
/// step holds that lane while its send is outstanding (`Lane::Reset`, `src/engine.rs`), so
/// `done:` beside a free lane and no buffered keys is the instant the run object is gone: no
/// answer is owed for it, no backoff retry of its step is armed, and `update_rule` has no run of
/// an older fingerprint left to start over. A test that edits the rule's row before this instant
/// is testing that arm rather than its own edit.
pub fn reset_walk_over(inst: &Instance, rule: &str) -> bool {
    let s = inst.health.status();
    let Some(r) = s.get("rules").and_then(|r| r.get(rule)) else {
        return false;
    };
    r.get("reset")
        .and_then(serde_json::Value::as_str)
        .is_some_and(|t| {
            t.starts_with("done:")
                && r.get("firing").and_then(serde_json::Value::as_bool) == Some(false)
                && r.get("pending_keys").and_then(serde_json::Value::as_u64) == Some(0)
        })
}

/// [`reset_walk_over`], waited for.
pub async fn wait_reset_walk_over(inst: &Instance, rule: &str) {
    wait_for(
        Duration::from_secs(20),
        &format!("rule {rule}'s reset walk to be over, by the engine's own report"),
        || async { reset_walk_over(inst, rule).then_some(()) },
    )
    .await
}

// ---------------------------------------------------------------------------------------------
// Shared by the e2e and the chaos suites: the GTID-2 stop pair moved to `tests/chaos.rs` and the
// e2e cases that stayed both read these, so they live here rather than in one suite. A test that
// needs one of them takes it from `common::*`; `#![allow(dead_code)]` above means a suite that does
// not need it says nothing about it.
// THE ORDER RULE (owner's ruling, 2026-12-17), stated once for every test in this repo:
// lazywf promises order for the SAME key only — deliveries of one key keep their commit order —
// and never among different keys. A flush carries the rule's whole pending buffer as one batch,
// and a flush that fails leaves its keys pending (README, "failure"), so a change that arrived
// later joins the next batch: two keys may travel together in any order, or apart in any order.
// Tests therefore compare several keys as a set (sort / count / contains), and assert a sequence
// only for one key, or where the test itself forces it — by waiting for each delivery before
// making the next change. Anywhere a test could have asserted an order across keys and does not,
// this rule is the reason; sites that dropped one point here.
// ---------------------------------------------------------------------------------------------
pub async fn shop(db: &Db) {
    db.exec("CREATE TABLE customers (id INT PRIMARY KEY, name VARCHAR(50))")
        .await;
    db.exec("CREATE TABLE orders (id INT PRIMARY KEY, customer_id INT, status VARCHAR(20), total DECIMAL(10,2))").await;
    db.exec("CREATE TABLE order_tags (order_id INT, tag VARCHAR(20), PRIMARY KEY (order_id, tag))")
        .await;
    tables(db).await;
}

/// The keys `path` received, over all its requests (comma-separated bodies).
pub fn fired(reqs: &[Req], path: &str) -> Vec<String> {
    reqs.iter()
        .filter(|r| r.path == path)
        .flat_map(|r| r.body.split(',').map(String::from).collect::<Vec<_>>())
        .collect()
}

/// The captured WARN-and-above lines that contain every needle. The raw form, for the texts that
/// carry nothing of the test's own — in the arms this section reads there are exactly four, and
/// they are these (named by the function that logs them, because the line numbers drift and the
/// functions do not):
///
/// ```text
/// warn!("writing lazy_wire_fire_status: {e:#}; healing the control connection and retrying") Engine::housekeeping, its persist arm
/// warn!("reloading the configuration: {e:#}; retrying")            Engine::housekeeping, its reload arm
/// warn!("asking the instance lock while a source transaction is open: {e:#}; healing the control connection and retrying the lock check")
///                                                                  Engine::tick_inside_txn
/// warn!("standby: control connection lost ({e}); reconnecting")   lock::acquire, its standby loop
/// ```
///
/// The first and the third are the two faces of one question — `SELECT IS_USED_LOCK` on the control
/// connection, once outside an open source transaction and once inside it — so a test that kills a
/// control connection cannot know which of the two its engine will answer with: that is the
/// binlog's business, not the test's (#342). And a turn whose gate is PARKED asks nothing at
/// all: it only retries `heal_control`, which reports at INFO. A wait that names one line is
/// therefore a wait for one of several honest notices, and can time out on an engine that healed in
/// milliseconds; the notice to wait for is the one in the database (the lock's new live holder),
/// with the lines as corroboration of what the statement answered (#342, again).
///
/// No needle can attribute those, so a test that reads one does it in two moves: `warn_baselines` /
/// `warn_grew` make the line carry a reason (a wording of [`DEAD_CONNECTION`], or an error text of
/// the test's own), and the claim itself is settled where the test does own the evidence — the
/// session gone from `information_schema.processlist`, the lock's holder being a live connection of
/// another id, the standby's own account having a new connection, the status row not having moved,
/// the key the mock ANSWERED. Every other WARN read here carries `rule = %name`, and a test's rule
/// names are its own: no other test in this file inserts a rule of that name.
pub fn warn_lines(needles: &[&str]) -> Vec<String> {
    warnings()
        .into_iter()
        .filter(|l| needles.iter().all(|n| l.contains(n)))
        .collect()
}

/// The captured-WARN counts for one needle set plus each wording of `reasons`, in that order. The
/// ring is process-wide (every engine in this binary logs into it, tests and their retries
/// included), so a test never matches history: it takes this baseline before it breaks something
/// and asks `warn_grew` whether one of the lines appeared after.
pub fn warn_baselines(needles: &[&str], reasons: &[&str]) -> Vec<usize> {
    reasons
        .iter()
        .map(|r| warn_lines(&[needles, &[*r]].concat()).len())
        .collect()
}

/// The first wording of `reasons` that has more matching lines than in `base` — the WARN that
/// appeared since `warn_baselines` — as the line itself, so a test asserts on what the engine
/// actually said rather than on the fact that something was logged.
pub fn warn_grew(needles: &[&str], reasons: &[&str], base: &[usize]) -> Option<String> {
    reasons.iter().zip(base).find_map(|(r, b)| {
        let matched = warn_lines(&[needles, &[*r]].concat());
        (matched.len() > *b)
            .then(|| matched.last().cloned())
            .flatten()
    })
}

/// One column of the instance (`*`) status row, as the engine wrote it; empty for NULL. The nested
/// `Option` is the shape `query_first` has: the outer one is "no such row", the inner one is the
/// column's own NULL, and asking for `String` straight would panic on it — as it did on a server
/// with GTIDs off, where the cursor column is legitimately empty.
pub async fn star_column(db: &Db, column: &str) -> String {
    assert!(
        column
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '_'),
        "not a column name: {column}"
    );
    let mut c = db.conn().await;
    let v: Option<Option<String>> = c
        .query_first(format!(
            "SELECT {column} FROM lazy_wire_fire_status WHERE rule = '*'"
        ))
        .await
        .unwrap();
    quit(c).await;
    v.flatten().unwrap_or_default()
}

/// One row of `lazy_wire_fire_status`, in the order the query below reads it. Named rather than
/// spelled out there because a six-element tuple is what `clippy::type_complexity` is there to
/// catch, the way `tests/common/fault.rs` names its `SampledPhase`.
pub type StatusRow = (String, String, u64, String, Option<String>, Option<String>);

/// Every status row as the engine wrote it: where it believes it is, what each rule's reset state
/// is, what it last failed on, and the identity it saved. A wait that gives up prints this beside
/// the mock's traffic — an engine parked at a position the server has moved past and an engine that
/// is reading the stream but holding a rule's keys look the same from outside, and which of them it
/// is decides whether a red is a test bug or a product bug.
pub async fn status_dump(db: &Db) -> String {
    let mut c = db.conn().await;
    let rows: Vec<StatusRow> = c
        .query(
            "SELECT `rule`, `binlog_file`, `binlog_pos`, `reset_state`, `last_error`, \
             `server_identity` FROM `lazy_wire_fire_status` ORDER BY `rule`",
        )
        .await
        .unwrap_or_default();
    quit(c).await;
    rows.iter()
        .map(|(rule, file, pos, state, err, id)| {
            format!(
                "{rule}@{file}:{pos} reset={state} error={error} identity={identity}",
                error = err.as_deref().unwrap_or("-"),
                identity = id.as_deref().unwrap_or("-"),
            )
        })
        .collect::<Vec<_>>()
        .join(" | ")
}

/// Whether this server can take part in a resume by GTID at all. MySQL/Percona need
/// `gtid_mode=ON`: the `mysql80` CI variant runs with GTIDs off, every transaction in its binlog is
/// anonymous, and there is no set for any server to cover — so a resume asked of it has nothing to
/// decide. MariaDB carries GTIDs in the binlog by construction. A test whose subject is that resume
/// `return`s here, the way the commit fence's test skips the servers it cannot run on; the reason is
/// printed by this function, once, so the callers cannot word it four ways. It asks on the root DSN,
/// so a test that has not created its schema yet can decide before it does.
pub async fn gtid_resume_available(root: &str) -> bool {
    let base = Duration::from_secs(20);
    let allowed = deadline(base);
    let mut c = match tokio::time::timeout(
        allowed,
        mysql_async::Conn::new(
            mysql_async::Opts::from_url(format!("{root}/?prefer_socket=false").as_str()).unwrap(),
        ),
    )
    .await
    {
        Ok(c) => c.unwrap(),
        Err(_) => panic!(
            "{root}: the server did not answer a new connection in {allowed:?} (an idle box \
             allows {base:?})"
        ),
    };
    let version: String = c
        .query_first("SELECT VERSION()")
        .await
        .unwrap()
        .unwrap_or_default();
    let mode: Option<String> = if version.contains("MariaDB") {
        Some("ON".to_string())
    } else {
        c.query_first("SELECT @@GLOBAL.gtid_mode").await.unwrap()
    };
    quit(c).await;
    let on = mode.as_deref() == Some("ON");
    if !on {
        eprintln!(
            "skipping the GTID resume: this server runs with gtid_mode = {:?}, so its binlog \
             carries no GTIDs for a new server's set to cover",
            mode
        );
    }
    on
}

/// The set a cursor text carries, out of its bracket: the `[g=…]` half of `file:pos[g=…]`.
pub fn cursor_set(cursor: &str) -> String {
    cursor
        .split_once("[g=")
        .map(|(_, rest)| rest.trim_end_matches(']').to_string())
        .unwrap_or_default()
}

/// The instance (`*`) row's cursor carrying a consumed set: the saved position a restart on a
/// changed server can be checked against. What is waited for is the bracket and a non-empty set
/// inside it, not mere non-emptiness: the engine writes the cursor only as `file:pos[g=…]` with
/// the set it has PROVEN behind it (`Consumed::text` withholds an empty, unproven or seed-unmet
/// set, and a save that cannot vouch for its own position keeps the previous text rather than
/// write a bare `file:pos`), so "the cursor carries a `[g=` set" is exactly the gate the next
/// start's resume-by-GTID asks, not an approximation of it.
pub async fn wait_for_saved_set(db: &Db, what: &str) -> String {
    wait_for(Duration::from_secs(25), what, || async {
        let t = star_column(db, "binlog_cursor").await;
        (t.contains("[g=") && !cursor_set(&t).is_empty()).then_some(t)
    })
    .await
}

/// A GTID set text as each flavor writes it — `uuid:1-5,uuid:7` on the MySQL family,
/// `0-1-45,0-1-47-60` on MariaDB — read into the source ids it names (`uuid`, or
/// `domain-server`) and the transaction numbers each covers, overlapping and adjacent intervals
/// merged. The tests' set checks are made here rather than with the server's `GTID_SUBSET`, which
/// MariaDB does not implement: the same comparison then runs on every flavor.
pub fn parse_gtid_set(text: &str) -> std::collections::BTreeMap<String, Vec<(u64, u64)>> {
    let mut out: std::collections::BTreeMap<String, Vec<(u64, u64)>> =
        std::collections::BTreeMap::new();
    for item in text.split(',').map(str::trim).filter(|i| !i.is_empty()) {
        // The source id is everything before the numbers: the uuid on the MySQL family (which
        // itself holds dashes, hence the colon), the domain and server id on MariaDB.
        let (src, nums): (String, Vec<u64>) = match item.split_once(':') {
            Some((s, r)) => (
                s.trim().to_string(),
                r.split('-').filter_map(|v| v.parse().ok()).collect(),
            ),
            None => {
                let p: Vec<&str> = item.split('-').collect();
                if p.len() < 3 {
                    continue;
                }
                (
                    format!("{}-{}", p[0].trim(), p[1].trim()),
                    p[2..].iter().filter_map(|v| v.parse().ok()).collect(),
                )
            }
        };
        let span = match nums.as_slice() {
            [one] => (*one, *one),
            [first, rest @ ..] => (*first, *rest.last().unwrap()),
            [] => continue,
        };
        if span.1 >= span.0 && !src.is_empty() {
            out.entry(src).or_default().push(span);
        }
    }
    for spans in out.values_mut() {
        spans.sort_unstable();
        let mut merged: Vec<(u64, u64)> = Vec::with_capacity(spans.len());
        for (a, z) in spans.iter().copied() {
            match merged.last_mut() {
                // `a <= last.1 + 1` folds `1-5,6-9` into one interval: adjacency is coverage too.
                Some(last) if a <= last.1.saturating_add(1) => last.1 = last.1.max(z),
                _ => merged.push((a, z)),
            }
        }
        *spans = merged;
    }
    out
}

/// Whether the transaction number a `Gtid` event named (`uuid:n` on the MySQL family,
/// `domain-server-seq` on MariaDB) stands inside the set text of the same flavor.
pub fn gtid_set_has(set_text: &str, gtid: &str) -> bool {
    let (src, seq) = match gtid.split_once(':') {
        Some((s, n)) => (s.trim().to_string(), n.parse::<u64>().ok()),
        None => {
            let p: Vec<&str> = gtid.split('-').collect();
            if p.len() < 3 {
                return false;
            }
            (
                format!("{}-{}", p[0].trim(), p[1].trim()),
                p[2].trim().parse::<u64>().ok(),
            )
        }
    };
    let Some(seq) = seq else { return false };
    parse_gtid_set(set_text)
        .get(&src)
        .is_some_and(|spans| spans.iter().any(|(a, z)| seq >= *a && seq <= *z))
}

/// Whether every transaction `small` names is also in `big` — the check `GTID_SUBSET(small, big)`
/// is on MySQL, written out because MariaDB has no such function.
pub fn gtid_subset(small: &str, big: &str) -> bool {
    let big = parse_gtid_set(big);
    parse_gtid_set(small)
        .into_iter()
        .all(|(src, spans)| match big.get(&src) {
            Some(in_big) => spans
                .iter()
                .all(|(a, z)| in_big.iter().any(|(ba, bz)| a >= ba && z <= bz)),
            None => false,
        })
}
