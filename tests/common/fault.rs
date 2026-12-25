//! Chaos harness (design §3): an in-process TCP fault proxy, the harness fault log, the
//! child-binary launcher and the property sampler. Consumers: `tests/chaos.rs`.
//!
//! Everything here is byte-transparent and lives inside the test process: one proxy per role
//! on an ephemeral port, so tests are parallel-safe and a fault transition is an event in the
//! test's own state, never a control-plane round trip. Fault *transitions* are gated on
//! observed events (`ProxyStat` counters, mock deliveries, `/status` fields), never on
//! wall-clock sleeps; every wait carries a generous deadline.

use std::collections::{BTreeMap, BTreeSet};
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant};

use mysql_async::prelude::*;
use serde_json::Value;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::task::JoinHandle;

use super::{deadline, quit, test_server_id, Db, Mock};

/// The monotonic, in-memory record of every fault the harness injected: proxy commands, mock
/// fault-mode firings and child kills, each with the instant it happened. P4's duplicate
/// windowing is "a fault event between the two deliveries"; the tail is printed on every
/// sampler violation so a chaos failure is self-explaining without a re-run.
#[derive(Clone)]
pub struct FaultLog {
    events: Arc<Mutex<Vec<(Instant, String)>>>,
    epoch: Instant,
}

impl FaultLog {
    pub fn new() -> FaultLog {
        FaultLog {
            events: Arc::new(Mutex::new(Vec::new())),
            epoch: Instant::now(),
        }
    }

    pub fn add(&self, msg: impl Into<String>) {
        self.events
            .lock()
            .unwrap()
            .push((Instant::now(), msg.into()));
    }

    /// The last `n` events, formatted `[t=4.2s] proxy binlog cut_all()`.
    pub fn tail(&self, n: usize) -> Vec<String> {
        let ev = self.events.lock().unwrap().clone();
        ev.iter()
            .rev()
            .take(n)
            .map(|(at, m)| {
                format!(
                    "[t={:.1}s] {m}",
                    at.duration_since(self.epoch).as_secs_f64()
                )
            })
            .collect::<Vec<_>>()
            .into_iter()
            .rev()
            .collect()
    }

    /// Whether any event's text contains `needle`: gating a next step on a fault that has
    /// already been *observed* (the mock logged that it is holding the engine's request).
    pub fn has(&self, needle: &str) -> bool {
        self.events
            .lock()
            .unwrap()
            .iter()
            .any(|(_, m)| m.contains(needle))
    }

    /// How many events contain `needle`. Where `has` would be satisfied by an earlier round's
    /// identical line, a seed gates on the count *growing*: the transition it waits for is one
    /// this step caused.
    pub fn count(&self, needle: &str) -> usize {
        self.events
            .lock()
            .unwrap()
            .iter()
            .filter(|(_, m)| m.contains(needle))
            .count()
    }

    /// Whether any event falls strictly between `a` and `b` (P4's window test).
    pub fn has_between(&self, a: Instant, b: Instant) -> bool {
        self.events
            .lock()
            .unwrap()
            .iter()
            .any(|(at, _)| *at > a && *at < b)
    }
}

/// A snapshot of a proxy's observability, the input to `FaultProxy::wait` gating.
pub struct ProxyStat {
    pub label: String,
    pub mode: String,
    pub conns: u64,
    pub bytes: u64,
    /// server→client bytes only: the size of what the server actually sent, which is what a
    /// binlog group costs on the wire.
    pub bytes_s2c: u64,
    /// server→client bytes the proxy actually handed to the client. Equal to `bytes_s2c` unless
    /// something is being held back: while a stall is armed this must not move at all, which is
    /// the claim S2 asserts (the engine's own position can still advance on bytes the proxy had
    /// already delivered a moment earlier, so the stall has to be proved at the proxy).
    pub delivered_s2c: u64,
    /// The bytes/second each direction is throttled to (`0`: that direction is unrestrained), read
    /// from the mode the relay tasks are living on. A seed that claims "this link was a trickle"
    /// names the number the proxy is enforcing, and the number it waits on is the one it armed —
    /// the same discipline as [`ProxyStat::refusals`]: a claim about the wire is proved at the wire.
    pub rate_c2s: u64,
    /// The server→client half of [`ProxyStat::rate_c2s`].
    pub rate_s2c: u64,
    /// Dump connections reset by `flap` so far.
    pub flap_cuts: u64,
    /// Dump connections the flap actually gave an RST to (`flap_cuts` is decremented before the
    /// reset; this one is counted after it succeeded, so the two can disagree — and S3 refuses a
    /// storm where they do).
    pub flap_resets: u64,
    /// Times `cut_after_bytes` has fired (it is a one-shot, so 0 or 1).
    pub byte_cuts: u64,
    /// How many server→client bytes had flowed past the arming point when the last
    /// `cut_after_bytes` fired (`0` before one has).
    pub bytes_at_cut: u64,
    /// Connections the proxy answered with an RST because it was in `refuse`/`cut_all` — counted
    /// where the reset is performed, the same discipline as `flap_resets`. A target seed that
    /// claims an endpoint was down has to say what the port did about it, and "the mode was set"
    /// is not that answer (the lesson of PR 2's mutation M2, applied to the target class).
    pub refusals: u64,
    /// Of those refusals, the ones that took down a connection carrying a request the client had
    /// already sent and the server had not yet answered. Counted where the reset is performed, at
    /// both sites: the accept loop probes the connect's socket buffer for request bytes before the
    /// reset (`probe_request`), and the relay counts a connection it hard-closes whose bytes had
    /// gone upstream with no answer byte back (`pending`). `refusals` counts every connect the dead
    /// port answered with an RST, request in flight or not, so it is satisfied even by an outage that
    /// never touched a request — and a reset that lands before the first answer byte is what
    /// `src/http.rs` calls a stale keep-alive connection: `send_to` retries it on a fresh connection
    /// and says nothing, so the rule's `last_error` may never name it. A seed that claims "the outage
    /// reached a request the engine had committed to the wire" gates here rather than on `refusals`
    /// or on the row (T5).
    pub resets_in_flight: u64,
    /// Times `flap_refuse` has flipped the port (T5: the storm counts itself, so the seed gates
    /// on flips it can see instead of on its own clock).
    pub flips: u64,
}

#[derive(Clone, Copy, PartialEq)]
enum Kind {
    Live,
    CutAll,
    Stall,
    Refuse,
    /// S3: every accepted connection is reset, until `flap_left` of them have been.
    Flap,
}

#[derive(Clone, Copy)]
struct Mode {
    kind: Kind,
    /// Per connection, server→client: RST once this many bytes have been relayed *since the
    /// command was armed* (see `Core::cut_arm`), then the mode clears itself.
    cut_after_bytes: Option<u64>,
    /// Per direction, per relayed chunk.
    latency_ms: u64,
    /// `hold_s2c`'s watermark: every connection this proxy accepted with a sequence number up to
    /// this one delivers **nothing server→client**, while the client's own bytes still go upstream
    /// and connections accepted after it are served normally (`u64::MAX` freezes those too). 0 is
    /// off. A watermark rather than a flag because the fault is per *session*: a server that has our
    /// statement in flight and has gone quiet about *it*, while a fresh session of the same account
    /// is still answered — the one thing `stall` cannot imitate (it freezes both directions on every
    /// connection, so nothing is ever answered and a liveness probe would be ruled silent for the
    /// wrong reason).
    hold_s2c_from: u64,
    /// `Kind::Flap`: connections still to reset before the proxy goes live by itself.
    flap_left: u64,
    /// `throttle`: the bytes/second each direction may relay, `0` = that direction unrestrained.
    /// Enforced as a leaky bucket per direction in the relay task (see the `due_*` clocks there),
    /// not as a per-chunk sleep: [`Mode::latency_ms`] charges every chunk the same fixed cost, so a
    /// peer that sends few large chunks relays faster than the "rate" claims — and a stream that has
    /// to stay *under* a byte rate is a claim about bytes, not about chunks. The unit is the byte and
    /// the unit of time the second, because that is what a test writes its bound in.
    rate_c2s: u64,
    /// The server→client half of [`Mode::rate_c2s`]: the direction a dump's events travel in.
    rate_s2c: u64,
}

struct Core {
    label: String,
    upstream: String,
    mode: Mutex<Mode>,
    /// Bumped by `cut_all`; relay tasks born before it hard-close themselves.
    gen: AtomicU64,
    /// Bumped by `cut_after_bytes`: a relay task catches up to it by taking its own server→client
    /// count as the baseline, so the byte bound is the distance *from the moment it was armed* —
    /// the only meaning on an established dump connection that has already carried a handshake,
    /// heartbeats and other schemas' events.
    cut_arm: AtomicU64,
    conns: AtomicU64,
    bytes: AtomicU64,
    bytes_s2c: AtomicU64,
    /// server→client bytes actually handed to the client. `bytes_s2c` counts what the server SENT
    /// (it is read at the moment of the upstream read, so a stall cannot stop it); this counts what
    /// the engine was ALLOWED to see, which is the only thing a stalled stream is a claim about.
    delivered_s2c: AtomicU64,
    flap_cuts: AtomicU64,
    /// Dump connections the flap really reset (`hard_close_counted` said the socket took the
    /// linger-0 drop). Counted where the reset is performed, never where it is planned.
    flap_resets: AtomicU64,
    byte_cuts: AtomicU64,
    /// Connections answered with an RST while the proxy was `refuse`/`cut_all` (see
    /// [`ProxyStat::refusals`]): counted where the reset is performed, like `flap_resets`.
    refusals: AtomicU64,
    /// Refusals that landed on a connection with a request in flight (see
    /// [`ProxyStat::resets_in_flight`]): counted where each reset is performed, at the accept loop's
    /// refusal and at the relay loop's, and nowhere else.
    resets_in_flight: AtomicU64,
    /// Times `flap_refuse` has flipped the port (see [`ProxyStat::flips`]).
    flips: AtomicU64,
    /// `flap_refuse` is still running: `heal()` clears it, which is how "the test heals
    /// permanently after 8 flips" (design §2 T5) stops the storm instead of racing it.
    flipping: AtomicBool,
    /// How far past its arming point the last `cut_after_bytes` had relayed when it fired: the
    /// seed's proof of *where* in a group the reset landed, counted by the proxy.
    last_cut_at: AtomicU64,
    /// When each connection was accepted, in order: the spacing of the engine's reconnect
    /// attempts measured at the wire instead of guessed from the clock (`accept_marks`).
    accepts: Mutex<Vec<Instant>>,
    log: Option<FaultLog>,
}

/// An in-process TCP proxy (`127.0.0.1:<ephemeral>` → upstream) that injects wire faults
/// between lazywf and the servers / the mock. The mode is shared state the relay tasks re-read
/// between chunks, so `heal()` applies to established connections too.
pub struct FaultProxy {
    addr: SocketAddr,
    core: Arc<Core>,
}

impl FaultProxy {
    /// `upstream` is the real `host:port`; `label` names this role in the fault log.
    pub async fn start(upstream: &str, label: &str, log: Option<FaultLog>) -> FaultProxy {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let core = Arc::new(Core {
            label: label.to_string(),
            upstream: upstream.to_string(),
            mode: Mutex::new(Mode {
                kind: Kind::Live,
                cut_after_bytes: None,
                latency_ms: 0,
                flap_left: 0,
                hold_s2c_from: 0,
                rate_c2s: 0,
                rate_s2c: 0,
            }),
            gen: AtomicU64::new(0),
            cut_arm: AtomicU64::new(0),
            conns: AtomicU64::new(0),
            bytes: AtomicU64::new(0),
            bytes_s2c: AtomicU64::new(0),
            delivered_s2c: AtomicU64::new(0),
            flap_cuts: AtomicU64::new(0),
            flap_resets: AtomicU64::new(0),
            byte_cuts: AtomicU64::new(0),
            refusals: AtomicU64::new(0),
            resets_in_flight: AtomicU64::new(0),
            flips: AtomicU64::new(0),
            flipping: AtomicBool::new(false),
            last_cut_at: AtomicU64::new(0),
            accepts: Mutex::new(Vec::new()),
            log,
        });
        let c = core.clone();
        tokio::spawn(async move {
            let mut accept_errs = 0u64;
            loop {
                // An accept error is transient (EMFILE under an fd storm, a lost child): log it
                // and keep the listener — a dead accept loop refuses every later engine
                // connection, which reads as the proxy itself being down.
                let (cli, _) = match listener.accept().await {
                    Ok(pair) => pair,
                    Err(e) => {
                        accept_errs += 1;
                        if accept_errs % 20 == 1 {
                            if let Some(l) = &c.log {
                                l.add(format!(
                                    "proxy {} accept error #{accept_errs}: {e}",
                                    c.label
                                ));
                            }
                        }
                        tokio::time::sleep(Duration::from_millis(50)).await;
                        continue;
                    }
                };
                // Accept order, 1-based: `hold_s2c` freezes the sessions on one side of its
                // watermark by this number, so the relay task carries it.
                let my_seq = c.conns.fetch_add(1, Ordering::Relaxed) + 1;
                c.accepts.lock().unwrap().push(Instant::now());
                // The kind is *copied* out: a guard alive across the match would make the `Flap`
                // arm's own `lock()` self-deadlock the non-reentrant mutex (the trap the mock's
                // held-request comment warns about).
                let kind = c.mode.lock().unwrap().kind;
                match kind {
                    // "port dead": answer the connect with an RST (the client sees a dead port).
                    // Counted where the reset is performed: a seed that claims an endpoint was
                    // down has to be able to say what the port did about it, and "the mode was
                    // set" is not that answer (the lesson of PR 2's mutation M2, applied to the target class).
                    // The refusal is a fault event only for `refuse`: `cut_all` is a source-class
                    // cut whose own command line already opens that window.
                    Kind::CutAll | Kind::Refuse => {
                        // A refusal that swallowed a request is a different event from a refusal
                        // that only took down an idle connection, and the first is what a target
                        // seed's "the outage reached the engine's work" claim rests on: request bytes
                        // were already committed to the wire and their answer never came, which is
                        // the case `src/http.rs` absorbs as a stale keep-alive connection. A connect
                        // to a target port is dialled *to send a request*, so those bytes are usually
                        // in the socket buffer already; `probe_request` looks for them before the
                        // reset. It relays nothing (a dead port delivers nothing) and the reset drops
                        // them for the client whether they were read or not, so what the engine
                        // observes is unchanged. The counter is taken only where the reset was
                        // performed, like `refusals` and `flap_resets`. Spawned, because the accept
                        // loop serves one connection at a time and a probe must not hold up the port.
                        let c = c.clone();
                        tokio::spawn(async move {
                            let in_flight = probe_request(&cli).await;
                            if hard_close_counted(cli) {
                                c.refusals.fetch_add(1, Ordering::Relaxed);
                                if in_flight {
                                    c.resets_in_flight.fetch_add(1, Ordering::Relaxed);
                                }
                            }
                            if kind == Kind::Refuse {
                                if let Some(l) = &c.log {
                                    l.add(format!(
                                        "proxy {} refused a connection{}",
                                        c.label,
                                        if in_flight {
                                            " with a request in flight"
                                        } else {
                                            " (idle)"
                                        }
                                    ));
                                }
                            }
                        });
                    }
                    // The flapping dump port: reset this connection and count it; when the last
                    // one of the storm has been reset the mode ends by itself, so the next
                    // connect is relayed ("cut every accepted connection 6 times, then let it
                    // through", design §2 S3 — counted by the proxy, never guessed by the test).
                    // `flap_cuts` counts the connects the storm claimed; `flap_resets` is counted
                    // only where the reset is performed, so S3 can tell a storm from a counter.
                    Kind::Flap => {
                        let (n, done) = {
                            let mut m = c.mode.lock().unwrap();
                            m.flap_left = m.flap_left.saturating_sub(1);
                            let done = m.flap_left == 0;
                            if done {
                                m.kind = Kind::Live;
                            }
                            (c.flap_cuts.fetch_add(1, Ordering::Relaxed) + 1, done)
                        };
                        if hard_close_counted(cli) {
                            c.flap_resets.fetch_add(1, Ordering::Relaxed);
                        }
                        if let Some(l) = &c.log {
                            l.add(format!(
                                "proxy {} flap: dump connection #{n} reset{}",
                                c.label,
                                if done {
                                    " (storm over, live again)"
                                } else {
                                    ""
                                }
                            ));
                        }
                    }
                    Kind::Stall => {
                        // Accept and freeze: nothing is relayed (the MySQL handshake never
                        // completes); when the stall clears the connection starts relaying.
                        let c = c.clone();
                        tokio::spawn(async move {
                            while c.kind() == Kind::Stall {
                                tokio::time::sleep(Duration::from_millis(100)).await;
                            }
                            let gen = c.gen.load(Ordering::Relaxed);
                            relay(cli, c, gen, my_seq).await;
                        });
                    }
                    Kind::Live => {
                        let c = c.clone();
                        tokio::spawn(async move {
                            let gen = c.gen.load(Ordering::Relaxed);
                            relay(cli, c, gen, my_seq).await;
                        });
                    }
                }
            }
        });
        FaultProxy { addr, core }
    }

    /// What goes into the DSN / endpoint in place of the real address.
    pub fn addr(&self) -> SocketAddr {
        self.addr
    }

    pub fn conns(&self) -> u64 {
        self.core.conns.load(Ordering::Relaxed)
    }

    /// The relay generation, the witness that a fault left the established connections alone.
    ///
    /// The faults that RST live relays bump it (`cut_all`, `flap`, `refuse(true)`, a `flap_refuse`
    /// down-flip), and a relay task born before the bump hard-closes itself at the top of its loop.
    /// The faults that only change what a live relay does with the bytes it has already read — the
    /// throttles, the stall, [`FaultProxy::heal`] — never touch it. A seed that lifts a throttled
    /// dump and then bounds how long the stream takes to finish needs that distinction: a lift that
    /// dropped the connection would turn "the stream finished" into "the stream re-dialled and
    /// finished", which is a different claim (and the one #669 forbids).
    pub fn generation(&self) -> u64 {
        self.core.gen.load(Ordering::Relaxed)
    }

    /// The instants this proxy accepted a connection, in order, starting one connection *before*
    /// `from` (so the first gap of a caller's `windows(2)` walk is the distance from the last
    /// pre-fault connection to the first faulted one). `from` is a `conns()` snapshot taken before
    /// the fault was injected: the returned spacing is the engine's own reconnect cadence, not the
    /// warm-up's.
    pub fn accept_marks(&self, from: u64) -> Vec<Instant> {
        let v = self.core.accepts.lock().unwrap();
        let at = (from as usize).min(v.len());
        v[at.saturating_sub(1)..].to_vec()
    }

    pub fn bytes(&self) -> u64 {
        self.core.bytes.load(Ordering::Relaxed)
    }

    /// Connections this proxy answered with an RST because it was refusing — the evidence a
    /// target seed gives when it claims an endpoint was down.
    pub fn refusals(&self) -> u64 {
        self.core.refusals.load(Ordering::Relaxed)
    }

    /// Of the refusals, those that landed on a connection with a request the client had sent and
    /// the server had not answered (see [`ProxyStat::resets_in_flight`]). Where `refusals` says
    /// the port was dead, this says the outage reached a request.
    pub fn resets_in_flight(&self) -> u64 {
        self.core.resets_in_flight.load(Ordering::Relaxed)
    }

    /// A `flap_refuse` storm is still running its flips (`heal()` clears it). A seed that wants to
    /// arm the next round has to wait for the previous storm's task to retire: the flag is what
    /// that task ends on, so arming over a task that has not exited yet lets its exit stop the new
    /// storm half-way.
    pub fn flipping(&self) -> bool {
        self.core.flipping.load(Ordering::Relaxed)
    }

    /// Flips performed by `flap_refuse` so far.
    pub fn flips(&self) -> u64 {
        self.core.flips.load(Ordering::Relaxed)
    }

    /// What the server has sent through this proxy — the size of the binlog traffic, which is
    /// what S4 calibrates and verifies its cut point against.
    pub fn bytes_s2c(&self) -> u64 {
        self.core.bytes_s2c.load(Ordering::Relaxed)
    }

    /// What the proxy has actually let through to the client. During a stall this must not move:
    /// `bytes_s2c` cannot answer that question, because it counts at the moment of the upstream
    /// read and a stall cannot stop the server from sending.
    pub fn delivered_s2c(&self) -> u64 {
        self.core.delivered_s2c.load(Ordering::Relaxed)
    }

    fn set(&self, what: &str, f: impl FnOnce(&mut Mode)) {
        f(&mut self.core.mode.lock().unwrap());
        if let Some(l) = &self.core.log {
            l.add(format!("proxy {} {what}()", self.core.label));
        }
    }

    /// RST every relayed connection now, and every new connection while the cut holds.
    pub fn cut_all(&self) {
        self.core.gen.fetch_add(1, Ordering::Relaxed);
        self.set("cut_all", |m| m.kind = Kind::CutAll);
    }

    /// Server→client: RST the connection at the first sample past `n` bytes relayed **since this
    /// command was armed**, then clear the bound (one shot: the engine's re-read of the partial
    /// group must be able to come through — design §2 S4 re-reads from the boundary, it does not
    /// cut forever). Measured from arming, not from connection start, is what makes the bound
    /// mean "half of this group" on a dump connection that is already carrying a handshake,
    /// heartbeats and other schemas' events.
    pub fn cut_after_bytes(&self, n: u64) {
        self.core.cut_arm.fetch_add(1, Ordering::Relaxed);
        self.set(&format!("cut_after_bytes({n})"), |m| {
            m.cut_after_bytes = Some(n);
            m.kind = Kind::Live;
        });
    }

    /// The storm of design §2 S3: reset every connection this proxy accepts until `cuts` of them
    /// have been reset (the established one is reset at once too), then go live by itself. The
    /// count is the proxy's, so the test gates on observed cuts and never on the clock.
    pub fn flap(&self, cuts: u64) {
        self.core.gen.fetch_add(1, Ordering::Relaxed);
        self.set(&format!("flap({cuts})"), |m| {
            m.kind = Kind::Flap;
            m.flap_left = cuts;
            m.cut_after_bytes = None;
            m.latency_ms = 0;
        });
    }

    /// Accept but relay nothing (both directions), so even server heartbeats die.
    pub fn stall(&self, on: bool) {
        self.set(if on { "stall(true)" } else { "stall(false)" }, |m| {
            m.kind = if on { Kind::Stall } else { Kind::Live }
        });
    }

    /// Stop answering, on the connections accepted **so far**: each of them keeps carrying the
    /// client's bytes upstream — so a statement already written to it really is received and really
    /// is worked on — but nothing the server sends reaches the client again. Connections accepted
    /// after this command are served normally, handshakes and results included.
    ///
    /// That asymmetry is the whole fault and no existing mode has it: a server with our statement in
    /// flight that has gone quiet about *it*, while the same endpoint answers a fresh session of the
    /// same account. `stall` cannot say that (nothing is answered anywhere, in either direction) and
    /// a reset is a different fault again (an error, not silence). Q2 is the seed that needs it: the
    /// engine has to tell "our query is slow" from "this endpoint is deaf" by asking on a session of
    /// its own, and the answer it gets is what keeps the flush waiting instead of failing it.
    pub fn hold_s2c(&self) {
        let up_to = self.core.conns.load(Ordering::Relaxed);
        self.set(&format!("hold_s2c(..={up_to})"), |m| {
            m.hold_s2c_from = up_to;
            m.kind = Kind::Live;
        });
    }

    /// The same freeze, and every connection accepted from now on gets it too: the endpoint goes on
    /// accepting and goes on reading and answers nothing at all, on any session, new or old. The
    /// second step of a seed that decided the peer really is deaf — and, unlike `stall(true)`, one
    /// the peer still TCP-accepts, so what the client observes is a session that opens and never
    /// speaks rather than a port that stops answering.
    pub fn hold_all_s2c(&self) {
        self.set("hold_s2c(all)", |m| {
            m.hold_s2c_from = u64::MAX;
            m.kind = Kind::Live;
        });
    }

    /// Stop serving: every new connect is answered with an RST ("port dead"), and the
    /// connections already relayed are reset with it. The second half matters: a port that is
    /// dead does not keep answering on a connection it opened a minute ago, and a `refuse` that
    /// left an established keep-alive relay running would let a supposedly-down endpoint take
    /// the action — a target seed would then pass while its own outage never landed. The engine's
    /// own HTTP pool holds connections across actions for exactly this reason.
    pub fn refuse(&self, on: bool) {
        if on {
            // The same generation bump `cut_all` uses: relay tasks born before it hard-close
            // themselves at the top of their loop.
            self.core.gen.fetch_add(1, Ordering::Relaxed);
        }
        self.set(if on { "refuse(true)" } else { "refuse(false)" }, |m| {
            m.kind = if on { Kind::Refuse } else { Kind::Live }
        });
    }

    /// The flapping target port of design §2 T5: dead for `every`, alive for `every`, and so on,
    /// `flips` times, the count kept by the proxy itself so the seed gates on flips it can
    /// observe (`stat().flips`) instead of on a wall-clock guess. Every flip is a fault event —
    /// that is what makes a duplicate inside the window a legitimate one (design §1 P4) rather
    /// than an accident of timing. `heal()` ends the storm for good, which is how the seed
    /// "heals permanently after 8 flips" without racing a task that would flip the port back.
    pub fn flap_refuse(&self, flips: u64, every: Duration) {
        let c = self.core.clone();
        self.set(
            &format!("flap_refuse({flips}, {} ms)", every.as_millis()),
            |m| {
                m.kind = Kind::Refuse;
                m.cut_after_bytes = None;
                m.latency_ms = 0;
            },
        );
        c.flipping.store(true, Ordering::Relaxed);
        if let Some(l) = &c.log {
            l.add(format!(
                "proxy {} flap_refuse({flips}) armed: dead for {} ms at a time",
                c.label,
                every.as_millis()
            ));
        }
        tokio::spawn(async move {
            for i in 0..flips {
                // `heal()` during the storm: the seed has decided the fault is over, and a task
                // that flipped the port back would inject a fault nobody asked for.
                if !c.flipping.load(Ordering::Relaxed) {
                    return;
                }
                // Flip 1 is "down", flip 2 "alive", and so on: the seed knows exactly how many
                // dead half-windows the run had, which is what T5 counts duplicates per.
                let down = i % 2 == 0;
                {
                    let mut m = c.mode.lock().unwrap();
                    m.kind = if down { Kind::Refuse } else { Kind::Live };
                }
                if down {
                    // A dead port takes the established relays with it (`refuse`'s argument).
                    c.gen.fetch_add(1, Ordering::Relaxed);
                }
                let n = c.flips.fetch_add(1, Ordering::Relaxed) + 1;
                if let Some(l) = &c.log {
                    l.add(format!(
                        "proxy {} flap_refuse flip #{n}: port {}",
                        c.label,
                        if down { "dead" } else { "alive" }
                    ));
                }
                tokio::time::sleep(every).await;
            }
            c.flipping.store(false, Ordering::Relaxed);
        });
    }

    pub fn latency(&self, ms: u64) {
        self.set(&format!("latency({ms})"), |m| {
            m.latency_ms = ms;
            m.kind = Kind::Live;
        });
    }

    /// Restricts each direction of this role's link to `bytes/sec` (`0`: that direction unrestrained)
    /// until [`FaultProxy::heal`]. A leaky bucket, so a burst is relayed at once and the debt is paid
    /// back over the following seconds: what the mode guarantees is that no window of `T` seconds
    /// carries more than `T × rate` bytes in that direction, which is the shape a test writes its
    /// bound in. Unlike [`FaultProxy::latency`] it is a statement about **bytes**, so the peer's
    /// chunking cannot outrun it.
    ///
    /// This is the fault a *live but slow* link is made of: bytes keep arriving on the dump
    /// connection, so the stream is receiving, while a whole event takes seconds to come — the state
    /// a silence timeout that only counts completed items cannot tell apart from a dead server.
    pub fn throttle(&self, c2s_bps: u64, s2c_bps: u64) {
        self.set(
            &format!("throttle(c2s={c2s_bps}B/s, s2c={s2c_bps}B/s)"),
            |m| {
                m.rate_c2s = c2s_bps;
                m.rate_s2c = s2c_bps;
                m.kind = Kind::Live;
            },
        );
    }

    /// The usual case: only the direction the server's bytes travel in is slowed (see
    /// [`FaultProxy::throttle`]).
    pub fn throttle_s2c(&self, s2c_bps: u64) {
        self.throttle(0, s2c_bps);
    }

    pub fn heal(&self) {
        // Ends a `flap_refuse` storm for good (design §2 T5: the test heals permanently).
        self.core.flipping.store(false, Ordering::Relaxed);
        self.set("heal", |m| {
            m.kind = Kind::Live;
            m.cut_after_bytes = None;
            m.latency_ms = 0;
            m.flap_left = 0;
            m.hold_s2c_from = 0;
            m.rate_c2s = 0;
            m.rate_s2c = 0;
        });
    }

    pub fn stat(&self) -> ProxyStat {
        let m = *self.core.mode.lock().unwrap();
        let flipping = self.core.flipping.load(Ordering::Relaxed);
        ProxyStat {
            label: self.core.label.clone(),
            mode: match m.kind {
                Kind::Live if flipping => "flap_refuse(alive)",
                Kind::Live if m.cut_after_bytes.is_some() => "cut_after_bytes",
                Kind::Live if m.hold_s2c_from > 0 => "hold_s2c",
                Kind::Live if m.rate_c2s > 0 || m.rate_s2c > 0 => "throttle",
                Kind::Live if m.latency_ms > 0 => "latency",
                Kind::Live => "live",
                Kind::CutAll => "cut_all",
                Kind::Stall => "stall",
                Kind::Refuse if flipping => "flap_refuse(dead)",
                Kind::Refuse => "refuse",
                Kind::Flap => "flap",
            }
            .to_string(),
            conns: self.conns(),
            bytes: self.bytes(),
            bytes_s2c: self.core.bytes_s2c.load(Ordering::Relaxed),
            delivered_s2c: self.core.delivered_s2c.load(Ordering::Relaxed),
            rate_c2s: m.rate_c2s,
            rate_s2c: m.rate_s2c,
            flap_cuts: self.core.flap_cuts.load(Ordering::Relaxed),
            flap_resets: self.core.flap_resets.load(Ordering::Relaxed),
            byte_cuts: self.core.byte_cuts.load(Ordering::Relaxed),
            bytes_at_cut: self.core.last_cut_at.load(Ordering::Relaxed),
            refusals: self.core.refusals.load(Ordering::Relaxed),
            resets_in_flight: self.core.resets_in_flight.load(Ordering::Relaxed),
            flips: self.core.flips.load(Ordering::Relaxed),
        }
    }

    /// Event gating: poll the proxy's observability until `pred` holds (60 s budget).
    pub async fn wait(&self, pred: impl Fn(&ProxyStat) -> bool, what: &str) {
        let allowed = deadline(Duration::from_secs(60));
        let deadline = Instant::now() + allowed;
        loop {
            let st = self.stat();
            if pred(&st) {
                return;
            }
            if Instant::now() > deadline {
                panic!(
                    "proxy {}: timed out waiting for {what} after {allowed:?} (an idle box allows {:?}); \
                     mode={}, conns={}, bytes={}",
                    st.label,
                    Duration::from_secs(60),
                    st.mode,
                    st.conns,
                    st.bytes
                );
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }
}

impl Core {
    fn kind(&self) -> Kind {
        self.mode.lock().unwrap().kind
    }
}

/// Drop with `SO_LINGER` 0: the kernel sends RST, so the peer sees a reset, not a clean FIN.
/// Nobody is counting this one; where the count matters use [`hard_close_counted`].
fn hard_close(s: TcpStream) {
    let _ = hard_close_counted(s);
}

/// `hard_close` with the answer to "was the reset really performed": linger 0 is what makes the
/// drop send an RST instead of a FIN, and its error is the only signal available before the
/// descriptor goes away. The flap counts through this, so a flap that decrements its own counter
/// without ever touching a socket cannot claim a storm it did not deliver (mutation M2, and S3's
/// `flap_resets` assert). What it cannot claim is what the peer saw — the engine's side of that is
/// S3's own asserts about reconnects, the backoff ladder and the 900 keys.
#[allow(deprecated)]
fn hard_close_counted(s: TcpStream) -> bool {
    let ok = s.set_linger(Some(Duration::ZERO)).is_ok();
    drop(s);
    ok
}

/// How long a refused connect is given to produce its first byte: the way a refusal tells "this
/// connection was carrying a request" from "this was an idle keep-alive dial". A client dials a
/// target port *to send a request* and writes it immediately, so the bytes are normally in the
/// socket buffer by the time `accept` returns; the bound is only for the peer that never writes.
/// It classifies an event, it does not gate one — a seed that wants the event gates on the count
/// ([`ProxyStat::resets_in_flight`]) and repeats its fault, so a probe that comes up empty costs a
/// round, never a false pass.
const REQUEST_PROBE: Duration = Duration::from_millis(100);

/// Did this connection already carry request bytes when the port was taken down? Read into a
/// throwaway buffer: a refused port relays nothing, and the reset drops those bytes for the client
/// whether they were looked at or not, so what the engine observes is unchanged.
async fn probe_request(cli: &TcpStream) -> bool {
    let mut buf = [0u8; 64];
    if let Ok(n) = cli.try_read(&mut buf) {
        return n > 0;
    }
    // Nothing written yet: give the peer its bound to produce a byte, then look once more.
    if tokio::time::timeout(REQUEST_PROBE, cli.readable())
        .await
        .is_err()
    {
        return false;
    }
    matches!(cli.try_read(&mut buf), Ok(n) if n > 0)
}

/// Waits for the leaky bucket of one relayed direction to accept `n` more bytes at `rate_bps`
/// (`0`: unrestrained, returns at once) and records the debt. One `Instant` per direction, held by
/// the relay task that owns it: the bucket is what makes [`Mode::rate_s2c`] a bound on **bytes per
/// second** rather than the per-chunk charge [`Mode::latency_ms`] is. A direction that was idle
/// starts its debt from now, so an idle link is not paid back a burst it never used — the guarantee
/// a test leans on is "any window of `T` seconds carried at most `T × rate`", and credit for quiet
/// time would break exactly that.
async fn pace(due: &mut Instant, rate_bps: u64, n: usize) {
    if rate_bps == 0 {
        return;
    }
    // The price of `n` bytes at `rate_bps` bytes/second, in nanoseconds. A relayed chunk is at most
    // the read buffer (16 KB), so this cannot overflow, and `saturating_mul` keeps a future, larger
    // buffer a slow link rather than a panic.
    let price = Duration::from_nanos((n as u64).saturating_mul(1_000_000_000) / rate_bps.max(1));
    let now = Instant::now();
    let start = (*due).max(now);
    *due = start + price;
    if *due > now {
        tokio::time::sleep(*due - now).await;
    }
}

async fn relay(cli: TcpStream, core: Arc<Core>, my_gen: u64, my_seq: u64) {
    let (mut cli, mut up) = match tokio::time::timeout(
        Duration::from_secs(5),
        TcpStream::connect(&core.upstream),
    )
    .await
    {
        Ok(Ok(up)) => (cli, up),
        _ => {
            hard_close(cli);
            return;
        }
    };
    let mut buf_c2s = [0u8; 16384];
    let mut buf_s2c = [0u8; 16384];
    // server→client bytes relayed on *this* connection, for the cut_after_bytes gate.
    let mut s2c: u64 = 0;
    // The cut bound is the distance from the moment it was armed: the task catches up to
    // `core.cut_arm` by taking its own count as the baseline (0 for a connection born after the
    // command, which is what "from connection start" used to mean).
    let mut my_cut_arm = core.cut_arm.load(Ordering::Relaxed);
    let mut cut_base: u64 = 0;
    // Bytes already taken off a socket when a stall was armed, held back until it clears. They are
    // here because of where the mode is read: once per iteration, *before* the `select!` — so a
    // chunk `read` had already returned (up to 16 KB, which is a whole transaction's group) would
    // still be delivered after `stall(true)`, and a seed that arms the stall immediately before a
    // write would watch that write arrive anyway. It is not hypothetical: on MariaDB the phase-2
    // group of S2 was read, applied and delivered 0.7 s after the stall was armed, which is the
    // proxy relaying one in-flight chunk (evidence/probe-s2-mariadb.log). Counters still count at
    // read time, so `bytes_s2c` keeps meaning "what the server sent"; only *delivery* is held, and
    // it is held in order and flushed before anything newer.
    let mut held_s2c: Vec<u8> = Vec::new();
    let mut held_c2s: Vec<u8> = Vec::new();
    // The `throttle` buckets of the two directions (see [`pace`]). Per *connection*, on purpose: the
    // rate is a property of one wire, so two dump connections of the same role must not pay for
    // each other's burst, and a task that owns its clock needs no lock on the hot path.
    let mut due_c2s = Instant::now();
    let mut due_s2c = Instant::now();
    // A request the client has committed to the wire that the server has not answered yet: set
    // when bytes go upstream, cleared by the first byte of the answer coming back. It is what tells
    // a refusal that killed an idle keep-alive connection (harmless to the caller) from one that
    // swallowed a request — `src/http.rs` reads the latter as a stale pooled connection and retries
    // it silently, so a seed cannot see that case in the rule's `last_error` and has to be given the
    // proxy's own count of it (`ProxyStat::resets_in_flight`).
    let mut pending = false;
    loop {
        let mode = *core.mode.lock().unwrap();
        if mode.kind == Kind::CutAll
            || (mode.kind != Kind::CutAll && core.gen.load(Ordering::Relaxed) > my_gen)
        {
            // A refusal takes the connections it already relayed down with it, and that counts
            // and logs too: a seed claiming "the endpoint was down" must be able to prove it from
            // this proxy's own counter and its own log even when the client reused a keep-alive
            // connection instead of dialing a new one (the engine's HTTP pool does exactly that
            // between actions, and a refusal that is invisible to the fault log makes the
            // sampler's P4 window blind — a redelivery of the same key at a healthy endpoint has
            // to sit behind an event, which is what T6's duplicate rule rests on).
            if mode.kind == Kind::Refuse {
                core.refusals.fetch_add(1, Ordering::Relaxed);
            }
            // The fault took this connection down. Two claims are counted here and they are not the
            // same claim. `refusals` is a target seed's evidence that the port was dead, and its
            // meaning is tied to the mode being `refuse` (T6 and P4 read it), so it stays exactly
            // where it was. `resets_in_flight` is the claim about the wire: a request the engine had
            // already committed to this connection is being swallowed by the reset. It does not care
            // which mode the port is in *now*: a keep-alive relay is parked in `select!` between
            // requests, so it reaches this check only when the next request arrives, and by then the
            // flap may have moved the port back to its alive half-window — the reset is still the
            // dead window's, and it is the case `src/http.rs` absorbs as a stale keep-alive
            // connection, which is the event a seed cannot gate on in the rule's row.
            let in_flight = pending;
            if in_flight {
                core.resets_in_flight.fetch_add(1, Ordering::Relaxed);
            }
            if let Some(l) = &core.log {
                if mode.kind == Kind::Refuse {
                    l.add(format!(
                        "proxy {} refused a connection it was already relaying{}",
                        core.label,
                        if in_flight {
                            " with a request in flight"
                        } else {
                            " (idle)"
                        }
                    ));
                } else if in_flight {
                    l.add(format!(
                        "proxy {} reset a connection it was relaying with a request in flight \
                         (the port is {} again)",
                        core.label,
                        if mode.kind == Kind::CutAll {
                            "cut"
                        } else {
                            "alive"
                        }
                    ));
                }
            }
            hard_close(cli);
            hard_close(up);
            return;
        }
        if mode.kind == Kind::Stall {
            // Frozen both ways: read nothing, write nothing (the stream's heartbeats die).
            tokio::time::sleep(Duration::from_millis(100)).await;
            continue;
        }
        // `hold_s2c`: this session is on the frozen side of the watermark, so the peer's bytes stop
        // here while the client's keep flowing (a statement already written upstream is still
        // received, and worked on). Read once per iteration, like the rest of the mode. What is held
        // back shares `held_s2c` with the stall's bytes rather than having a buffer of its own: the
        // two holds have different release conditions but one wire, and two buffers would deliver
        // out of order whenever a seed arms both.
        let held_for_me = my_seq <= mode.hold_s2c_from;
        if !held_s2c.is_empty() && !held_for_me {
            // Held bytes are still bytes onto the wire, so they are bought from the same bucket.
            pace(&mut due_s2c, mode.rate_s2c, held_s2c.len()).await;
            if cli.write_all(&held_s2c).await.is_err() {
                return;
            }
            core.delivered_s2c
                .fetch_add(held_s2c.len() as u64, Ordering::Relaxed);
            held_s2c.clear();
            pending = true;
        }
        if !held_c2s.is_empty() {
            // The client's side is never frozen by `hold_s2c`: the fault it imitates is a server
            // that stopped *answering*, not one that stopped reading, and a seed that wants both
            // has `stall`. Gating this on the hold as well would park the statement's own request
            // upstream of the server, and the seed would be proving nothing about a running one.
            pace(&mut due_c2s, mode.rate_c2s, held_c2s.len()).await;
            if up.write_all(&held_c2s).await.is_err() {
                return;
            }
            held_c2s.clear();
            pending = true;
        }
        if core.cut_arm.load(Ordering::Relaxed) > my_cut_arm {
            my_cut_arm = core.cut_arm.load(Ordering::Relaxed);
            cut_base = s2c;
        }
        tokio::select! {
            r = cli.read(&mut buf_c2s) => match r {
                Ok(0) | Err(_) => return,
                Ok(n) => {
                    core.bytes.fetch_add(n as u64, Ordering::Relaxed);
                    // Re-read the mode *after* the read: a chunk that crossed while the stall was
                    // being armed is held, not delivered (see `held_s2c`).
                    if core.mode.lock().unwrap().kind == Kind::Stall {
                        held_c2s.extend_from_slice(&buf_c2s[..n]);
                        continue;
                    }
                    if mode.latency_ms > 0 {
                        tokio::time::sleep(Duration::from_millis(mode.latency_ms)).await;
                    }
                    pace(&mut due_c2s, mode.rate_c2s, n).await;
                    if up.write_all(&buf_c2s[..n]).await.is_err() {
                        return;
                    }
                    // The request is the upstream's now; the answer has not started.
                    pending = true;
                }
            },
            r = up.read(&mut buf_s2c) => match r {
                Ok(0) | Err(_) => return,
                Ok(n) => {
                    core.bytes.fetch_add(n as u64, Ordering::Relaxed);
                    core.bytes_s2c.fetch_add(n as u64, Ordering::Relaxed);
                    s2c += n as u64;
                    // The answer has begun: whatever the client asked for on this connection is
                    // being served, so a reset from here on is the non-retryable kind the client
                    // reports, not the one `src/http.rs` absorbs with a fresh connection.
                    pending = false;
                    if let Some(bound) = mode.cut_after_bytes {
                        if s2c - cut_base >= bound {
                            // One shot: the bound is cleared here, so the re-read of the partial
                            // group (which is the whole point of S4) comes through.
                            core.mode.lock().unwrap().cut_after_bytes = None;
                            let fired = core.byte_cuts.fetch_add(1, Ordering::Relaxed) + 1;
                            core.last_cut_at
                                .store(s2c - cut_base, Ordering::Relaxed);
                            if let Some(l) = &core.log {
                                l.add(format!(
                                    "proxy {} cut_after_bytes fired: connection #{fired} reset at \
                                     {} bytes past the arming point",
                                    core.label,
                                    s2c - cut_base
                                ));
                            }
                            hard_close(cli);
                            hard_close(up);
                            return;
                        }
                    }
                    // The same re-check as the other direction, and for the same reason: a hold is a
                    // fact about what the engine may *see*, so nothing that arrived after it was
                    // armed is delivered. One lock for the two questions, they are the same guard.
                    let (kind, hold_now) = {
                        let m = core.mode.lock().unwrap();
                        (m.kind, my_seq <= m.hold_s2c_from)
                    };
                    if kind == Kind::Stall || hold_now {
                        held_s2c.extend_from_slice(&buf_s2c[..n]);
                        continue;
                    }
                    if mode.latency_ms > 0 {
                        tokio::time::sleep(Duration::from_millis(mode.latency_ms)).await;
                    }
                    pace(&mut due_s2c, mode.rate_s2c, n).await;
                    if cli.write_all(&buf_s2c[..n]).await.is_err() {
                        return;
                    }
                    core.delivered_s2c.fetch_add(n as u64, Ordering::Relaxed);
                }
            },
            // Poll the mode even on an idle connection, so a cut lands within ~50 ms.
            _ = tokio::time::sleep(Duration::from_millis(50)) => {}
        }
    }
}

// --------------------------------------------------------------------------- child launcher

/// An unused loopback port, drawn from the kernel. Public for the seeds that arm a listener of the
/// CHILD's own (`LAZYWF_METRICS_ADDR`), where the harness must not invent a port the product's
/// listener then fails to bind and quietly retries.
pub fn free_port() -> u16 {
    std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port()
}

/// Lock descriptors inherited from the runner's shell (`exec 9>heavy-suite.lock; flock 9`) are the
/// one kind of descriptor that is not close-on-exec: Rust sets `CLOEXEC` on everything it opens
/// itself, so the proxies' and the mock's listeners never reach a child, but bash's do. A stray
/// engine child then held an open reference to the file the suite lock is taken on, and since an
/// advisory lock is held as long as *any* descriptor of that open file description stays open, a
/// leaked child blocked every later run on the heavy-suite lock (observed 2026-11-19: a run hung
/// 12 minutes with the lock's only remaining holder a `lazywf` from a test that had already failed).
///
/// They are marked close-on-exec rather than closed: the parent must keep its own reference (the
/// lock lives on the shared open file description), and closing descriptors by number is what made
/// the child abort with Rust's "owned file descriptor already closed" IO-safety check.
///
/// `pub` because any test that spawns a child from inside the suite owes the same care — the
/// health-bind startup test in `tests/e2e.rs` calls it before its `Command`, not only `Lazy`.
pub fn close_inherited_lock_fds() {
    // Declared here rather than pulled from `libc`: the test harness must not need a dependency.
    extern "C" {
        fn fcntl(fd: i32, cmd: i32, ...) -> i32;
    }
    const F_SETFD: i32 = 2;
    const FD_CLOEXEC: i32 = 1;
    let Ok(entries) = std::fs::read_dir("/proc/self/fd") else {
        return; // nowhere to look: nothing is claimed, nothing is changed
    };
    for entry in entries.flatten() {
        let Ok(fd) = entry.file_name().to_string_lossy().parse::<i32>() else {
            continue;
        };
        if fd <= 2 {
            continue; // stdio belongs to the child's log
        }
        let Ok(target) = std::fs::read_link(entry.path()) else {
            continue; // closed under us
        };
        if !target.to_string_lossy().ends_with(".lock") {
            continue;
        }
        // SAFETY: `fcntl(F_SETFD)` on one of this process's own descriptors, with the two
        // constants the ABI defines for it; the return value is not needed (a descriptor that
        // refuses `F_SETFD` simply stays as it was, which is the pre-fix behavior).
        unsafe {
            fcntl(fd, F_SETFD, FD_CLOEXEC);
        }
    }
}

/// What stopping the engine child by signal found. The three cases are the h1/h2 finding
/// (`finding-chaos-h1h2-esrch-false-fail.md`): a stop the harness caused, a product failure, and
/// the environment taking the child — which is neither, and must never be reported as one. A
/// seed that gets `EnvironmentKilled` returns: nothing below that point can be believed, and a
/// FAIL there sends someone to bisect a commit that never moved.
#[derive(Debug, Clone)]
pub enum Stop {
    /// The child exited with this code — 0 after the harness's SIGTERM, which is the clean
    /// shutdown the stop-grace control (P3) and the self-tests assert.
    Exited(i32),
    /// The child died of a signal the harness itself sent (`kill()`, `hard_stop()`, the Drop
    /// guard). The harness's own doing: never an environment abort, never a failure.
    HarnessSignalled { signal: i32 },
    /// The kernel (or something else outside this process) killed the child. `environment_aborts`
    /// lists the seeds it took, and the harness printed the signal, the host load and the OOM
    /// counters when it happened.
    EnvironmentKilled { signal: i32 },
}

impl Stop {
    /// The seed must stop here, without failing: the environment removed its child.
    pub fn is_environment_kill(&self) -> bool {
        matches!(self, Stop::EnvironmentKilled { .. })
    }
}

/// SIGTERM, and the numbers the harness names in its reports. Spelled out rather than read from
/// `libc`: a tests-only PR does not add a dependency, and `std::process` hands the number back
/// through `ExitStatus::signal` without one.
const SIGTERM: i32 = 15;
const SIGNAL_NAMES: &[(i32, &str)] = &[
    (1, "SIGHUP"),
    (2, "SIGINT"),
    (3, "SIGQUIT"),
    (4, "SIGILL"),
    (6, "SIGABRT"),
    (7, "SIGBUS"),
    (8, "SIGFPE"),
    (9, "SIGKILL"),
    (11, "SIGSEGV"),
    (13, "SIGPIPE"),
    (15, "SIGTERM"),
    (24, "SIGXCPU"),
    (25, "SIGXFSZ"),
];

fn signal_name(sig: i32) -> String {
    SIGNAL_NAMES
        .iter()
        .find(|(n, _)| *n == sig)
        .map_or_else(|| format!("signal {sig}"), |(_, n)| n.to_string())
}

/// Signals that mean the product crashed, whatever else the box was doing: an OOM killer sends
/// SIGKILL, never SIGSEGV. A child that dies of one of these is a FAIL even if the harness never
/// signalled it.
fn crash_signal(sig: i32) -> bool {
    matches!(sig, 4 | 6 | 7 | 8 | 11)
}

/// Host load and the cgroup's memory counters, as one line. Read at spawn and again on the
/// failure path, so the report shows the move rather than asking the next reader to guess
/// whether it was memory (the finding's second ask).
pub(crate) fn host_pressure() -> String {
    let load = std::fs::read_to_string("/proc/loadavg")
        .map(|s| s.split_whitespace().take(3).collect::<Vec<_>>().join(" "))
        .unwrap_or_else(|e| format!("loadavg unreadable: {e}"));
    let cores = std::thread::available_parallelism()
        .map(|n| n.get())
        .unwrap_or(0);
    let mem = std::fs::read_to_string("/proc/meminfo")
        .ok()
        .and_then(|s| {
            s.lines()
                .find(|l| l.starts_with("MemAvailable:"))
                .map(|l| l.split_whitespace().nth(1).unwrap_or("?").to_string() + " kB")
        })
        .unwrap_or_default();
    format!("load {load} on {cores} cores, MemAvailable {mem}")
}

/// The host's own IO pressure (`/proc/pressure/io`), collapsed to one line: what a boot the box
/// took should be reported with, so the line says whether the box or the code was at fault.
pub(crate) fn psi_io() -> String {
    std::fs::read_to_string("/proc/pressure/io")
        .map(|s| s.split_whitespace().collect::<Vec<_>>().join(" "))
        .unwrap_or_else(|e| format!("unreadable: {e}"))
}

/// The name of the control statement in a `ControlStalled` fatal — the text the shipped binary
/// writes (`control statement \`CREATE TABLE if-needed\` did not answer within 10s`, from
/// `CONTROL_STATEMENT_TIMEOUT` in `src/engine.rs`) — or `None` when the text says nothing of the
/// kind. Callers feed it only text that already stands for a fatal exit: the child's `fatal:` line,
/// or the in-process engine's own returned error. A name that is not a plausible statement name
/// (nothing between the backticks, or a runaway one) is no match either: a harness that restarts
/// on a loose match stops reporting real boot failures.
///
/// #228 made a startup statement that does not answer within the bound a failed start ON PURPOSE
/// — "a control connection that hangs after connecting must leave a failed start (the supervisor
/// restarts)". This is the harness being that supervisor (#304): the boot that timed out on a
/// stalled box is retried, and any other boot failure is still the test's own failure.
pub(crate) fn control_stalled_statement(text: &str) -> Option<String> {
    const MARK: &str = "control statement `";
    let at = text.find(MARK)?;
    if !text[at..].contains("did not answer within") {
        return None;
    }
    let name = text[at + MARK.len()..].split('`').next()?;
    (!name.is_empty() && name.len() <= 64).then(|| name.to_string())
}

/// The wall-clock bound the shipped binary puts on one control statement, the boot's included
/// (`CONTROL_STATEMENT_TIMEOUT` in `src/engine.rs`, `pub(crate)` there, so the harness names the
/// number instead of importing it — and the seeds that drive a stalled boot assert against it,
/// which is what notices if the two ever drift).
pub(crate) const CONTROL_BOUND: Duration = Duration::from_secs(10);

/// How many extra boots the start helpers will give a child that died at boot on a
/// [`control_stalled_statement`] fatal before the test fails as it always did: the supervisor's
/// restarts, not an endless retry loop, and not a third stall on the same box.
pub(crate) const BOOT_CONTROL_RESTARTS: usize = 2;

/// Closes the sessions another boot of the engine left in `dsn`'s schema and returns the ids it
/// killed, so a restart made by the start helpers can meet the fault again instead of waiting on
/// its predecessor. The restart branch of [`Lazy::ready`] and of `Instance::ready_inner` call it;
/// the `h5` chaos seed and its in-process twin in `e2e` are what drove it here.
///
/// Why a restart needs it: a boot that dies with a statement in flight leaves that statement where
/// the server put it. Its session keeps its place in the metadata-lock queue *and* the instance
/// `GET_LOCK` it took earlier in the same session — measured here: the next child stood by for that
/// lock for 143 s (`tmp/out/chaos/h5_boot_stall_twice.6.log`) while the child that held it had been
/// gone the whole time. Neither MySQL nor MariaDB notices a closed socket while a session sits
/// queued for a lock, so "the OS closed it" does not happen on its own; the harness closes it the
/// way the OS would, which is what a restart relies on.
///
/// `queued_only`, which the start helpers use, limits the sweep to sessions the server itself
/// reports as a query that has been waiting at least a second: the ones stuck on a lock. The child
/// that is *about* to boot is not one of them yet, and killing a live engine's queued session would
/// replace the timeout under test with an interrupt that is not the same fault. A seed that is done
/// with its engines uses [`kill_schema_sessions`] instead, because a session that got its lock and
/// finished its statement afterwards is idle, not queued, and its `GET_LOCK` would outlive the run.
///
/// Best effort like the rest of the harness's bookkeeping: a server that will not answer this query
/// leaves the restart to its own deadline rather than making the test fail here.
pub(crate) async fn kill_queued_sessions(dsn: &str) -> Vec<u64> {
    kill_sessions(dsn, true).await
}

/// Every session of `dsn`'s schema but this connection: for a seed that has stopped its last
/// engine and does not want a corpse's instance lock to be the next run's mystery stall.
pub(crate) async fn kill_schema_sessions(dsn: &str) -> Vec<u64> {
    kill_sessions(dsn, false).await
}

async fn kill_sessions(dsn: &str, queued_only: bool) -> Vec<u64> {
    let Ok(opts) = mysql_async::Opts::from_url(dsn) else {
        return Vec::new();
    };
    let bound = tokio::time::timeout(Duration::from_secs(10), mysql_async::Conn::new(opts));
    let Ok(Ok(mut c)) = bound.await else {
        return Vec::new();
    };
    // `COMMAND` is what the server calls the state of a session: a statement the engine sent as a
    // prepared statement shows as `Execute`, not `Query`, and a boot stalled on a lock was observed
    // sitting there as `Execute` + `Waiting for table metadata lock`, so matching only `Query` would sweep nothing while a corpse held the
    // instance lock. `Sleep` stays out of the queued sweep: that is the shape of the session holding
    // the `LOCK TABLES` the fault is made of.
    let stuck = "COMMAND IN ('Query', 'Execute') AND TIME >= 1 \
                 AND (STATE LIKE '%metadata lock%' OR INFO LIKE '%lazy_wire_fire_status%')";
    let any = "COMMAND <> 'Sleep' OR TIME >= 1";
    let sql = format!(
        "SELECT ID FROM information_schema.PROCESSLIST \
         WHERE DB = DATABASE() AND ID <> CONNECTION_ID() AND ({})",
        if queued_only { stuck } else { any }
    );
    let queued: Vec<(u64,)> = c.query(sql.as_str()).await.unwrap_or_default();
    let ids: Vec<u64> = queued.into_iter().map(|(id,)| id).collect();
    for id in &ids {
        let _ = c.query_drop(format!("KILL {id}")).await;
    }
    quit(c).await;
    ids
}

/// The cgroup's own out-of-memory counters (v2 `memory.events`, then the v1 file), raw: the
/// numbers are the point, not their interpretation.
fn oom_counters() -> String {
    for p in [
        "/sys/fs/cgroup/memory.events",
        "/sys/fs/cgroup/memory.oom_control",
        "/sys/fs/cgroup/memory/memory.oom_control",
    ] {
        if let Ok(s) = std::fs::read_to_string(p) {
            let one = s.lines().collect::<Vec<_>>().join(" ");
            return format!("{p}: {}", one.trim());
        }
    }
    "no cgroup OOM counter file (v2 memory.events / v1 memory.oom_control)".to_string()
}

/// What the kernel said about killing processes, last few lines first. Best effort: `dmesg` is
/// often restricted for an unprivileged user, and "could not ask" is itself the answer.
fn dmesg_oom_lines() -> String {
    let out = match std::process::Command::new("dmesg").output() {
        Ok(o) if o.status.success() => String::from_utf8_lossy(&o.stdout).to_string(),
        Ok(o) => {
            return format!(
                "dmesg exited {:?}: {}",
                o.status.code(),
                short(&String::from_utf8_lossy(&o.stderr))
            )
        }
        Err(e) => return format!("dmesg unavailable: {e}"),
    };
    let hits: Vec<&str> = out
        .lines()
        .rev()
        .filter(|l| {
            let low = l.to_ascii_lowercase();
            low.contains("oom") || low.contains("killed process") || low.contains("out of memory")
        })
        .take(6)
        .collect();
    if hits.is_empty() {
        "no OOM lines in dmesg".to_string()
    } else {
        hits.iter()
            .map(|l| short(l))
            .collect::<Vec<_>>()
            .join(" | ")
    }
}

/// Seeds the harness skipped because the environment, not the product, took their engine child.
/// A chaos suite that quietly stops running its self-tests is exactly the quiet failure the
/// finding warns about, so every abort is named here, printed when it happens, and appended to
/// `tmp/out/chaos/env-aborts.log` for the run report.
pub fn environment_aborts() -> Vec<String> {
    ENV_ABORTS.lock().unwrap().clone()
}

static ENV_ABORTS: Mutex<Vec<String>> = Mutex::new(Vec::new());

fn record_environment_abort(name: &str, report: &str) {
    let line = format!("{name}: taken by the environment");
    ENV_ABORTS.lock().unwrap().push(line);
    let path = Path::new("tmp/out/chaos/env-aborts.log");
    if let Some(dir) = path.parent() {
        let _ = std::fs::create_dir_all(dir);
    }
    let _ = std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(path)
        .and_then(|mut f| {
            use std::io::Write;
            writeln!(f, "{report}")
        });
}

/// SIGTERM the child, through the first route that actually *executes*. One `kill` binary on
/// `PATH` is not something the harness may assume: the panic the h1/h2 incident printed was
/// `ENOENT` on the program (probed: a missing executable is exactly
/// `Os { code: 2, kind: NotFound }`), and a box without procps still has `sh`'s builtin. The
/// exit code of the signal command is deliberately not the verdict — a dead-but-unreaped child
/// answers `kill -TERM` with success (it is a zombie) and a reaped one with exit 1, so neither
/// "it worked" nor "it failed" means anything here. `judge_stop` reads the child's own wait
/// status instead.
fn send_term(pid: u32) -> Result<String, Vec<String>> {
    let pid = pid.to_string();
    let mut tried = Vec::new();
    for prog in ["kill", "/bin/kill", "/usr/bin/kill"] {
        match std::process::Command::new(prog)
            .args(["-TERM", &pid])
            .stdin(std::process::Stdio::null())
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::null())
            .status()
        {
            Ok(st) => return Ok(format!("{prog} -TERM {pid} (exit {:?})", st.code())),
            Err(e) => tried.push(format!("{prog}: {e}")),
        }
    }
    match std::process::Command::new("/bin/sh")
        .args(["-c", "kill -TERM \"$1\"", "sh", &pid])
        .stdin(std::process::Stdio::null())
        .status()
    {
        Ok(st) => Ok(format!(
            "/bin/sh builtin kill -TERM {pid} (exit {:?})",
            st.code()
        )),
        Err(e) => {
            tried.push(format!("/bin/sh -c 'kill -TERM': {e}"));
            Err(tried)
        }
    }
}

/// The engine as a real child process (design §3): one honest code path for every scenario,
/// with real signals and real env parsing. stdout and stderr go `Stdio::from(File)` straight
/// to `tmp/out/chaos/<test>.log` — no pipes exist, so no pipe-buffer deadlock and no drain
/// task is possible by construction.
pub struct Lazy {
    name: String,
    child: Arc<Mutex<Option<std::process::Child>>>,
    /// Set the moment the harness itself SIGKILLs the child (`kill()`, `hard_stop()`, the Drop
    /// guard). The wait status alone cannot tell "the kernel took my child" from "I took it":
    /// both are a signal death. This flag is what lets the harness keep its own teeth — a child
    /// that dies of the SIGTERM the harness sent is still a product failure, while a SIGKILL
    /// nobody in this process sent is an environment fact and must never be reported as one.
    harness_killed: Arc<AtomicBool>,
    /// Host load and the cgroup's OOM counters as they were when this child was spawned, so the
    /// failure path can show the *move* (the finding's "record them around the run").
    pressure_at_spawn: String,
    vars: Vec<(String, String)>,
    pub log_path: PathBuf,
    pub health: SocketAddr,
    log: Option<FaultLog>,
}

impl Lazy {
    /// Spawn the child. `extra` overrides the suite defaults (the proxy DSNs go here);
    /// `LAZYWF_INSTANCE` is unique per test name, `LAZYWF_SERVER_ID` is drawn from the same
    /// 4_000_000_000..=4_294_967_294 range `test_server_id()` uses (the shared servers leave
    /// that range to lazywf; the product default range overlaps other tenants'). Repeating
    /// `start` with one name (a restart after a kill) keeps the instance and takes the next
    /// log file `<name>.<n>.log`.
    pub fn start(name: &str, db: &Db, extra: &[(&str, &str)], log: Option<FaultLog>) -> Lazy {
        let mut vars: Vec<(String, String)> = vec![
            ("LAZYWF_DSN".into(), db.dsn.clone()),
            ("LAZYWF_STATUS_MS".into(), "200".into()),
            ("LAZYWF_CONFIG_POLL_MS".into(), "1000".into()),
            ("LAZYWF_MAX_BACKOFF_MS".into(), "800".into()),
            ("LAZYWF_HEARTBEAT_MS".into(), "1000".into()),
            ("LAZYWF_STOP_GRACE_MS".into(), "3000".into()),
            // The 0.3 defaults deny every target host; the suite allows what its mocks serve.
            ("LAZYWF_ALLOWED_HOSTS".into(), "*".into()),
            ("LAZYWF_LOG_FORMAT".into(), "json".into()),
            ("RUST_LOG".into(), "info".into()),
            ("LAZYWF_INSTANCE".into(), format!("chaos_{name}")),
        ];
        for (k, v) in extra {
            vars.retain(|(a, _)| a != k);
            vars.push((k.to_string(), v.to_string()));
        }
        let mut lazy = Lazy {
            name: name.to_string(),
            child: Arc::new(Mutex::new(None)),
            harness_killed: Arc::new(AtomicBool::new(false)),
            pressure_at_spawn: String::new(),
            vars,
            log_path: PathBuf::new(),
            health: ([127, 0, 0, 1], 0).into(),
            log,
        };
        lazy.spawn();
        lazy
    }

    fn spawn(&mut self) {
        close_inherited_lock_fds();
        // A restart is a new child: the harness has signalled nothing to *this* one, and the
        // pressure snapshot is taken now, next to the fault that may yet kill it.
        self.harness_killed.store(false, Ordering::Relaxed);
        self.pressure_at_spawn = host_pressure();
        let port = free_port();
        self.vars
            .retain(|(k, _)| k != "LAZYWF_HEALTH_ADDR" && k != "LAZYWF_SERVER_ID");
        self.vars
            .push(("LAZYWF_HEALTH_ADDR".into(), format!("127.0.0.1:{port}")));
        self.vars
            .push(("LAZYWF_SERVER_ID".into(), test_server_id().to_string()));
        self.health = format!("127.0.0.1:{port}").parse().unwrap();
        self.log_path = next_log(&self.name);
        let file = std::fs::File::create(&self.log_path)
            .unwrap_or_else(|e| panic!("create {}: {e}", self.log_path.display()));
        let mut cmd = std::process::Command::new(env!("CARGO_BIN_EXE_lazywf"));
        // The parent's environment must not leak configuration into the child.
        for (k, _) in std::env::vars().filter(|(k, _)| k.starts_with("LAZYWF_")) {
            cmd.env_remove(k);
        }
        for (k, v) in &self.vars {
            cmd.env(k, v);
        }
        cmd.stdout(std::process::Stdio::from(
            file.try_clone().expect("clone log file"),
        ))
        .stderr(std::process::Stdio::from(file));
        // No descriptor of ours may survive into the child (see `close_inherited_lock_fds`).
        close_inherited_lock_fds();
        let child = cmd
            .spawn()
            .unwrap_or_else(|e| panic!("spawn lazywf for {}: {e}", self.name));
        *self.child.lock().unwrap() = Some(child);
        if let Some(l) = &self.log {
            l.add(format!(
                "child {} started (log {})",
                self.name,
                self.log_path.display()
            ));
        }
    }

    /// GET /readyz == 200. The deadline is generous: 60 s at the first start, >= 30 s after a
    /// kill (lock release rides on MySQL noticing the dead GET_LOCK client). A child that lost
    /// its health port to a race re-probes once on a fresh port with a fresh child, and a child
    /// that exited at boot on the engine's control-statement fatal gets [`BOOT_CONTROL_RESTARTS`]
    /// restarts — the supervisor's own answer to that fault (see [`control_stalled_statement`]).
    ///
    /// `false`: the environment took the child before it was ever ready (the same classifier
    /// `term` uses, so an OOM kill is not read as a product failure) — the seed returns. Every
    /// other way it fails to start is a panic.
    pub async fn ready(&mut self, secs: u64) -> bool {
        let mut deadline = Instant::now() + Duration::from_secs(secs);
        let mut respawned = false;
        let mut control_restarts = 0usize;
        loop {
            if let Ok((200, _)) = http_get(self.health, "/readyz").await {
                return true;
            }
            let gone = self
                .child
                .lock()
                .unwrap()
                .as_mut()
                .and_then(|c| c.try_wait().ok().flatten());
            if let Some(st) = gone {
                // A startup whose health port was taken from under it now exits at once with
                // the refused-bind ERROR line (2026-11-29: the bind is fatal, not retried) —
                // the same race `free_port` can create, and it is still answered the way this
                // harness always answered it: one respawn on a fresh port. The verdict is
                // asked only after the log says the death was a refused listen; every other
                // early exit is judged as before ready, the product failure it is.
                if !respawned
                    && st.code() == Some(1)
                    && !self.log_lines_matching("cannot listen").is_empty()
                {
                    respawned = true;
                    self.spawn();
                    continue;
                }
                // The boot the box took (#304). #228 made a startup control statement that
                // does not answer within `CONTROL_STATEMENT_TIMEOUT` a failed start ON PURPOSE:
                // a control connection that hangs after connecting is the fault the supervisor
                // exists to answer by restarting the child. On an IO-stalled box a boot-time DDL
                // can sit past that bound with nothing wrong in the engine — observed here as
                // `c1_target_down_while_source_flaps`'s child exiting 1 on `fatal: control
                // statement `CREATE TABLE if-needed` did not answer within 10s`, a seed that
                // passes on a quiet box. So the harness plays the supervisor here: restart the
                // child, name the attempt, the statement and the host's own pressure, and give
                // the new child its own start deadline (the one that expires now was sized for
                // one boot). A third stall, or any other way the child fails to start, is judged
                // below exactly as it always was. It has to come before `judge_stop`, which
                // turns any non-zero exit into a panic.
                if control_restarts < BOOT_CONTROL_RESTARTS
                    && st.code() == Some(1)
                    && !self.harness_killed.load(Ordering::Relaxed)
                {
                    let fatal = self.log_lines_matching("fatal:").pop().unwrap_or_default();
                    if let Some(stmt) = control_stalled_statement(&fatal) {
                        control_restarts += 1;
                        // The dead boot's sessions go before the new child is spawned: a statement
                        // the server is still queueing holds the instance `GET_LOCK` with it, and
                        // the next child would spend its start standing by for the lock of a process
                        // that is already gone instead of meeting the fault again.
                        let dsn = self
                            .vars
                            .iter()
                            .find(|(k, _)| k == "LAZYWF_DSN")
                            .map(|(_, v)| v.clone())
                            .unwrap_or_default();
                        let closed = kill_queued_sessions(&dsn).await;
                        let left = if closed.is_empty() {
                            "nothing of its own left queued".to_string()
                        } else {
                            format!(
                                "closed {} session(s) it left queued: {:?}",
                                closed.len(),
                                closed
                            )
                        };
                        let line = format!(
                            "child {} died at boot before ready: control statement `{stmt}` did \
                             not answer within {CONTROL_BOUND:?} — restart {} of {}, the \
                             supervisor's answer to this fatal (#228), {left}. PSI io: {}; host \
                             at spawn: {}",
                            self.name,
                            control_restarts,
                            BOOT_CONTROL_RESTARTS,
                            psi_io(),
                            self.pressure_at_spawn,
                        );
                        // In the fault log as well as on the console: the seed that armed the
                        // stall, and the run report, then carry the restarts as evidence instead
                        // of only as a green line.
                        if let Some(l) = &self.log {
                            l.add(line.clone());
                        }
                        eprintln!("lazy> WARN: {line}");
                        deadline = Instant::now() + Duration::from_secs(secs.max(30));
                        self.spawn();
                        continue;
                    }
                }
                // Same classifier as `term`: the child that vanished before it was ever ready
                // can have been taken by the kernel too, and that is an environment fact, not a
                // product failure. Everything else about a child that will not start stays a
                // panic.
                let stop = self.judge_stop(
                    st,
                    Ok("none: the child was already gone when the harness looked".to_string()),
                    "before ready",
                );
                if stop.is_environment_kill() {
                    return false;
                }
                panic!(
                    "the lazywf child {} exited before ready:\n{}",
                    self.name,
                    self.tail(40).join("\n")
                );
            }
            if !respawned && !self.log_lines_matching("cannot listen").is_empty() {
                respawned = true;
                self.hard_stop();
                self.spawn();
                continue;
            }
            if Instant::now() > deadline {
                panic!(
                    "the lazywf child {} was not ready in {secs} s:\n{}",
                    self.name,
                    self.tail(40).join("\n")
                );
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }

    /// GET /status as JSON (transient connection errors retry for ~2 s).
    pub async fn status(&self) -> Value {
        for i in 0..40 {
            match http_get(self.health, "/status").await {
                Ok((200, body)) => {
                    if let Ok(v) = serde_json::from_str(&body) {
                        if i > 0 {
                            eprintln!("lazy> status ok after {i} retries");
                        }
                        return v;
                    }
                    eprintln!(
                        "lazy> status attempt {i}: 200 but unparseable: {}",
                        short(&body)
                    );
                }
                Ok((code, body)) => eprintln!(
                    "lazy> status attempt {i}: code={code} body={}",
                    short(&body)
                ),
                Err(e) => eprintln!("lazy> status attempt {i}: {e}"),
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        panic!("no /status answer from the lazywf child {}", self.name);
    }

    /// GET `/metrics` from the child's own metrics listener. The address is the one the SEED armed
    /// (`LAZYWF_METRICS_ADDR` in `extra`) — the listener is the product's, so the harness never
    /// invents a port for a child it did not ask to listen, and a seed that forgot to arm one hears
    /// this panic rather than a scrape that is quietly empty. Retries like [`Lazy::status`], for the
    /// same reason: the listener is a task of a child that may be mid-reconnect of its own.
    pub async fn metrics(&self) -> String {
        let addr: SocketAddr = self
            .vars
            .iter()
            .find(|(k, _)| k == "LAZYWF_METRICS_ADDR")
            .unwrap_or_else(|| {
                panic!(
                    "the lazywf child {} was started without LAZYWF_METRICS_ADDR, so it has no \
                     metrics listener to scrape",
                    self.name
                )
            })
            .1
            .parse()
            .expect("LAZYWF_METRICS_ADDR is an address");
        for i in 0..40 {
            match http_get(addr, "/metrics").await {
                Ok((200, body)) => {
                    if i > 0 {
                        eprintln!("lazy> metrics ok after {i} retries");
                    }
                    return body;
                }
                Ok((code, body)) => eprintln!(
                    "lazy> metrics attempt {i}: code={code} body={}",
                    short(&body)
                ),
                Err(e) => eprintln!("lazy> metrics attempt {i}: {e}"),
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        panic!(
            "no /metrics answer from the lazywf child {} at {addr}",
            self.name
        );
    }

    /// SIGKILL through `Child::kill`; the fault log records the window opener. Only ever this
    /// harness's own child, whose pid the log line names so a reviewer can see which process the
    /// seed was allowed to stop.
    pub fn kill(&self) {
        let pid = self.pid();
        self.hard_stop();
        if let Some(l) = &self.log {
            l.add(format!("child {pid} ({}) killed (SIGKILL)", self.name));
        }
    }

    /// The pid of the child this harness spawned (`0` once it is gone).
    pub fn pid(&self) -> u32 {
        self.child.lock().unwrap().as_ref().map_or(0, |c| c.id())
    }

    /// The child's peak resident set (`VmHWM` of `/proc/<pid>/status`, in KiB): the memory a
    /// chaos load is allowed to take. `-1` when the process is already gone (the peak of a
    /// killed child cannot be read afterwards, so a seed takes this before it kills).
    pub fn peak_rss_kib(&self) -> i64 {
        let pid = self.pid();
        if pid == 0 {
            return -1;
        }
        let Ok(text) = std::fs::read_to_string(format!("/proc/{pid}/status")) else {
            return -1;
        };
        text.lines()
            .find_map(|l| l.strip_prefix("VmHWM:"))
            .and_then(|v| v.trim().trim_end_matches(" kB").trim().parse().ok())
            .unwrap_or(-1)
    }

    /// `/livez` as an operator reads it — the code AND the body.
    ///
    /// `probe` answers whether the endpoint said 200, which is enough for a readiness gate and not
    /// enough for a seed: the product's promise is not "always 200" but "200 while the main loop
    /// beats within [`lazy_wire_fire::health::STALL`]", and the body of a 503 is that promise in the
    /// endpoint's own words (`main loop stalled for Ns`). A seed that holds the loop to the promise
    /// has to read the sentence, not guess it from the code. `(0, …)` means the endpoint did not
    /// answer at all, which is never the promise.
    pub async fn livez(&self) -> (u16, String) {
        match http_get(self.health, "/livez").await {
            Ok((code, body)) => (code, body),
            Err(e) => (0, format!("no answer: {e}")),
        }
    }

    /// The child's CPU time so far (utime + stime from `/proc/<pid>/stat`), in seconds; `-1` when
    /// the process is gone.
    ///
    /// The #332 seeds PRINT this over a window rather than assert on it: a loop beating its own
    /// 5 ms floor makes 200 short turns a second, which is a fraction of a core, so a ratio of CPU
    /// against the window before the fault neither catches a real spin nor spares a correct build
    /// on a busy host. Counting turns is what proves a spin
    /// (`status_tick_tests::a_parked_gate_with_an_overdue_poll_does_not_spin_the_loop`); this
    /// number only colours the seed's line. `USER_HZ` is taken as 100 (the value on every Linux
    /// lazywf ships on) — an acceptable shortcut only because the number is not gated.
    pub fn cpu_seconds(&self) -> f64 {
        let pid = self.pid();
        if pid == 0 {
            return -1.0;
        }
        let Ok(text) = std::fs::read_to_string(format!("/proc/{pid}/stat")) else {
            return -1.0;
        };
        // `comm` is the one field that may hold a space or a closing paren, so the fields after it
        // are counted from the LAST ')' and not the first.
        let Some((_, tail)) = text.rsplit_once(')') else {
            return -1.0;
        };
        // The field after the split is #3 (`state`), so utime (#14) and stime (#15) are the 12th
        // and 13th tokens after it.
        let mut ticks = tail.split_whitespace().skip(11).take(2).map(|t| {
            t.parse::<u64>()
                .unwrap_or_else(|_| panic!("unparsable /proc/{pid}/stat field: {t}"))
        });
        let (utime, stime) = (ticks.next().unwrap_or(0), ticks.next().unwrap_or(0));
        (utime + stime) as f64 / 100.0
    }

    /// SIGKILL the child without reaping it: the shape of `hard_stop`, which kills and then waits,
    /// split in two so a harness self-test can watch the harness's own kill arrive and judge it.
    /// Nothing outside `h3_environment_kill_is_not_a_product_failure` has a reason to use this.
    pub fn kill_no_wait(&self) {
        self.harness_killed.store(true, Ordering::Relaxed);
        let mut c = self.child.lock().unwrap();
        if let Some(child) = c.as_mut() {
            let _ = child.kill();
        }
    }

    fn hard_stop(&self) {
        // Before the signal, not after: the wait below can be the last thing this child does, and
        // a death it causes must never be read as the kernel taking it.
        self.harness_killed.store(true, Ordering::Relaxed);
        let mut c = self.child.lock().unwrap();
        if let Some(child) = c.as_mut() {
            let _ = child.kill();
            let _ = child.wait();
        }
    }

    /// What a wait status means, given which signals this harness sent. `how` names the moment
    /// it was read ("SIGTERM", "before ready") so the panic and the abort report both say what
    /// the seed was doing.
    ///
    /// Panics — a product failure — on a nonzero exit, on a child that dies *of* the SIGTERM the
    /// harness sent instead of running its handler, and on any crash signal. Returns
    /// [`Stop::EnvironmentKilled`] only for a signal death this process never caused and that is
    /// not a crash: the shape the finding asks for, where an OOM kill reads as the environment
    /// and not as a regression.
    ///
    /// Public for `h3_environment_kill_is_not_a_product_failure`, which feeds it wait statuses it
    /// built itself (`ExitStatusExt::from_raw`) next to the real deaths: a crash *signal* cannot be
    /// injected reliably from a test process (a blocked `SIGSEGV` inherited across `posix_spawn`
    /// leaves the child alive and the seed with no verdict), while the classification of the wait
    /// status is what the finding is actually about.
    pub fn judge_stop(
        &self,
        st: std::process::ExitStatus,
        sent: Result<String, Vec<String>>,
        how: &str,
    ) -> Stop {
        use std::os::unix::process::ExitStatusExt;
        let sent_note = match &sent {
            Ok(r) => format!("the signal: {r}"),
            Err(r) => format!("NO SIGNAL ROUTE EXECUTED: {}", r.join("; ")),
        };
        if let Some(code) = st.code() {
            if code == 0 {
                if let Some(l) = &self.log {
                    l.add(format!("child {} terminated ({how}, exit 0)", self.name));
                }
                return Stop::Exited(0);
            }
            panic!(
                "the lazywf child {} exited {code} on {how} ({}):\n{}",
                self.name,
                sent_note,
                self.tail(20).join("\n")
            );
        }
        let sig = match st.signal() {
            Some(s) => s,
            None => {
                return self.environment_abort(
                    how,
                    None,
                    format!(
                        "its wait status carried neither an exit code nor a signal ({sent_note}): \
                         the harness cannot say what stopped the child"
                    ),
                )
            }
        };
        let name = signal_name(sig);
        if crash_signal(sig) {
            panic!(
                "the lazywf child {} died of {name} ({sig}) on {how} ({}): a crash signal is the \
                 product's own doing whatever else the box is doing:\n{}",
                self.name,
                sent_note,
                self.tail(20).join("\n")
            );
        }
        if self.harness_killed.load(Ordering::Relaxed) {
            if let Some(l) = &self.log {
                l.add(format!(
                    "child {} stopped by the harness: {name}",
                    self.name
                ));
            }
            return Stop::HarnessSignalled { signal: sig };
        }
        if sig == SIGTERM {
            // The only SIGTERM in this test is the one this harness sent, and the child did not
            // survive it: the shutdown handler did not run. That is the product's own path and
            // the self-tests exist to keep it honest, so it stays a FAIL.
            panic!(
                "the lazywf child {} died of {name} ({sig}) on {how} ({}) instead of running its \
                 SIGTERM handler and exiting 0:\n{}",
                self.name,
                sent_note,
                self.tail(20).join("\n")
            );
        }
        self.environment_abort(
            how,
            Some(sig),
            format!("died of {name} ({sig}), a signal this harness never sent"),
        )
    }

    /// The loud environment abort the finding asks for: named, with the signal, the host load
    /// and the OOM counters, recorded so a dropped self-test cannot pass for the wrong reason —
    /// and returned, never panicked, because the product did nothing wrong here.
    fn environment_abort(&self, how: &str, sig: Option<i32>, why: String) -> Stop {
        let mut lines = vec![
            format!(
                "!!! CHAOS ENVIRONMENT ABORT — {} (pid {}): the engine child {}",
                self.name,
                self.pid(),
                why
            ),
            format!("    the seed was: {how}"),
            format!("    host pressure at spawn : {}", self.pressure_at_spawn),
            format!("    host pressure now      : {}", host_pressure()),
            format!("    cgroup OOM counters    : {}", oom_counters()),
            format!("    kernel OOM lines       : {}", dmesg_oom_lines()),
            format!("    child log              : {}", self.log_path.display()),
        ];
        lines.extend(self.tail(15).iter().map(|l| format!("      | {l}")));
        lines.push(format!(
            "    SKIPPED-BY-ENVIRONMENT {} — this seed never reached its asserts. It is not a \
             product failure and it is not a pass either: re-run it when the box has room.",
            self.name
        ));
        let report = lines.join("\n");
        eprintln!("{report}\n");
        if let Some(l) = &self.log {
            l.add(format!("ENVIRONMENT ABORT {}: {why}", self.name));
        }
        record_environment_abort(&self.name, &report);
        Stop::EnvironmentKilled {
            signal: sig.unwrap_or(0),
        }
    }

    /// Watch the child die without sending it anything, and judge what killed it. `term` is the
    /// ordinary path (SIGTERM, then the verdict from the child's own wait status); this is the
    /// classifier on its own, for the harness self-test that signals the child itself and needs
    /// to know what the harness makes of the death.
    pub async fn wait_stop(&self, how: &str) -> Stop {
        let sent = Ok("none: the seed watched the child die".to_string());
        let deadline = Instant::now() + Duration::from_secs(15);
        loop {
            let st = self
                .child
                .lock()
                .unwrap()
                .as_mut()
                .and_then(|c| c.try_wait().ok().flatten());
            if let Some(st) = st {
                return self.judge_stop(st, sent, how);
            }
            assert!(
                Instant::now() < deadline,
                "the child {} was still running 15 s after {how}",
                self.name
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }

    /// Watch the child exit of its own accord — the FATAL path's own death — and hand back its exit
    /// code. [`Lazy::judge_stop`] panics on any nonzero exit, which is right for a child the harness
    /// SIGTERMs and wrong here, where exiting nonzero IS the behaviour under test (the fatal path in
    /// `src/main.rs`). Two things stay panics, because they are product failures rather than verdicts:
    /// a child still running at the deadline (a fatal that never ends the process), and a death by
    /// signal (a crash is not the fatal path, whatever it logged first).
    pub async fn wait_fatal(&self, secs: u64, what: &str) -> i32 {
        let deadline = Instant::now() + Duration::from_secs(secs);
        loop {
            let st = self
                .child
                .lock()
                .unwrap()
                .as_mut()
                .and_then(|c| c.try_wait().ok().flatten());
            if let Some(st) = st {
                assert!(
                    !self.harness_killed.load(Ordering::Relaxed),
                    "the lazywf child {} was killed by this harness while waiting for {what}, so \
                     nothing here proves the fatal path ended it",
                    self.name
                );
                return match st.code() {
                    Some(0) => panic!(
                        "the lazywf child {} exited 0 waiting for {what}: the fatal path exits \
                         nonzero by design ({})",
                        self.name,
                        self.log_path.display()
                    ),
                    Some(code) => code,
                    None => panic!(
                        "the lazywf child {} died of a signal waiting for {what} (a crash signal is \
                         not the fatal path):\n{}",
                        self.name,
                        self.tail(20).join("\n")
                    ),
                };
            }
            assert!(
                Instant::now() < deadline,
                "the lazywf child {} was still running {secs} s after {what}:\n{}",
                self.name,
                self.tail(30).join("\n")
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }

    /// SIGTERM the child and read *its own wait status* — not the exit code of the signal
    /// command, which means nothing here (see [`send_term`]).
    ///
    /// What stays a FAIL on purpose: a nonzero exit, a child still running past the stop grace,
    /// and a child that dies of the SIGTERM instead of handling it. `h1`/`h2` stop their child
    /// this way, so the guard they test keeps its teeth; only a death by a signal this process
    /// never sent leaves the seed as [`Stop::EnvironmentKilled`], and a seed that gets it returns.
    pub async fn term(&self) -> Stop {
        self.term_within(Duration::from_secs(15)).await
    }

    /// [`Lazy::term`] with the wait's own bound. A seed whose subject is HOW LONG a stop takes
    /// passes the budget it is proving (grace plus one control statement), so a stop that is
    /// merely slow — a correct path that waits a bound it should have given way on — fails the
    /// seed instead of passing inside the generic 15 s cap. `term` keeps the 15 s default every
    /// other seed already relies on.
    pub async fn term_within(&self, bound: Duration) -> Stop {
        let pid = self
            .child
            .lock()
            .unwrap()
            .as_ref()
            .expect("child running")
            .id();
        let sent = send_term(pid);
        let t_term = Instant::now();
        let deadline = t_term + bound;
        let st = loop {
            let st = self
                .child
                .lock()
                .unwrap()
                .as_mut()
                .and_then(|c| c.try_wait().ok().flatten());
            if st.is_some() {
                break st;
            }
            if Instant::now() > deadline {
                break None;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        };
        match st {
            Some(st) => self.judge_stop(st, sent, "SIGTERM"),
            None => match &sent {
                // The signal went out and the patience ran out. What the exit status cannot say is
                // what the child was still doing, and its own log is the only witness: it lives in
                // `tmp/out/chaos/`, which the chaos job uploads as an artifact that is gone (14 days)
                // by the time a flake is usually read. So the last lines and the wait so far come out
                // WITH the panic. A stop that hung after its own `stopped` line is then classifiable
                // from the run log alone, which is what run 50103881507 lacked: its `did not exit
                // after SIGTERM` named nothing, and the story had to be reconstructed from an
                // artifact.
                Ok(route) => {
                    // `tail` reads the child's own log and is silent about a file it cannot read
                    // (`unwrap_or_default`), and a witness that prints nothing looks like a child
                    // that logged nothing. Say which of the two it is.
                    let last = self.tail(20);
                    let witness = if last.is_empty() {
                        format!(
                            "(no lines: {} unreadable or empty)",
                            self.log_path.display()
                        )
                    } else {
                        last.join("\n")
                    };
                    panic!(
                        "the child {} did not exit after SIGTERM ({route}; {:?} since the signal, \
                         the wait allowed {bound:?}); its last lines, oldest first ({}):\n{}",
                        self.name,
                        t_term.elapsed(),
                        self.log_path.display(),
                        witness
                    )
                }
                Err(routes) => self.environment_abort(
                    "SIGTERM",
                    None,
                    format!("no signal route could be executed: {}", routes.join("; ")),
                ),
            },
        }
    }

    pub fn log_lines_matching(&self, pat: &str) -> Vec<String> {
        let Ok(text) = std::fs::read_to_string(&self.log_path) else {
            return Vec::new();
        };
        text.lines()
            .filter(|l| l.contains(pat))
            .map(String::from)
            .collect()
    }

    /// Everything the child has written so far. A seed that asks several questions of the log
    /// reads it once with this, instead of once per question.
    pub fn log_text(&self) -> String {
        std::fs::read_to_string(&self.log_path).unwrap_or_default()
    }

    /// Public for the seeds whose subject is HOW the child died: a seed that waits for the fatal
    /// path's own exit needs the last lines of the log in its failure message, and printing the
    /// whole file there buries the finding.
    pub fn tail(&self, n: usize) -> Vec<String> {
        let all = std::fs::read_to_string(&self.log_path).unwrap_or_default();
        all.lines()
            .rev()
            .take(n)
            .collect::<Vec<_>>()
            .into_iter()
            .rev()
            .map(String::from)
            .collect()
    }
}

/// A seed that panics — which is exactly what a failing chaos test does — must not leave the
/// engine running. A stray child holds the schema's `GET_LOCK`, keeps a binlog dump connection
/// open on a server every tenant shares, keeps appending to a log file another run will reuse, and
/// (before the descriptors were closed at exec, see `spawn`) kept the runner's flock alive. So the
/// child goes with its handle, reaped through the same path `kill` uses; a child the seed already
/// stopped or killed reports an exit status here and is left alone — no signal is ever sent to a
/// process that is not running.
impl Drop for Lazy {
    fn drop(&mut self) {
        let running = self
            .child
            .lock()
            .unwrap()
            .as_mut()
            .is_some_and(|c| c.try_wait().ok().flatten().is_none());
        if running {
            self.hard_stop();
            if let Some(l) = &self.log {
                l.add(format!(
                    "child {} killed on drop: the seed left it running",
                    self.name
                ));
            }
        }
    }
}

fn next_log(name: &str) -> PathBuf {
    let dir = Path::new("tmp/out/chaos");
    std::fs::create_dir_all(dir).expect("create tmp/out/chaos");
    let base = dir.join(format!("{name}.log"));
    if !base.exists() {
        return base;
    }
    (2..)
        .map(|n| dir.join(format!("{name}.{n}.log")))
        .find(|p| !p.exists())
        .expect("log file slot")
}

async fn http_get(addr: SocketAddr, path: &str) -> std::io::Result<(u16, String)> {
    let mut s = tokio::time::timeout(Duration::from_secs(2), TcpStream::connect(addr))
        .await
        .map_err(|_| std::io::Error::new(std::io::ErrorKind::TimedOut, "connect"))??;
    // Every leg is bounded: an unbounded write against a peer that stopped reading (a frozen
    // child) would park the test's own future forever, and a hung suite explains nothing.
    tokio::time::timeout(
        Duration::from_secs(3),
        s.write_all(
            format!("GET {path} HTTP/1.1\r\nHost: {addr}\r\nConnection: close\r\n\r\n").as_bytes(),
        ),
    )
    .await
    .map_err(|_| std::io::Error::new(std::io::ErrorKind::TimedOut, "write"))??;
    let mut buf = Vec::new();
    tokio::time::timeout(Duration::from_secs(3), s.read_to_end(&mut buf))
        .await
        .map_err(|_| std::io::Error::new(std::io::ErrorKind::TimedOut, "read"))??;
    let text = String::from_utf8_lossy(&buf).to_string();
    let code = text
        .split_whitespace()
        .nth(1)
        .and_then(|c| c.parse().ok())
        .unwrap_or(0);
    let body = text
        .split_once("\r\n\r\n")
        .map_or("", |(_, b)| b)
        .to_string();
    Ok((code, body))
}

// --------------------------------------------------------------------------- sampler

struct Phase {
    rule: String,
    name: String,
    checkpoint: (String, u64),
    expected: BTreeSet<String>,
    mock: Mock,
    open: bool,
}

/// A declared floor for one rule's position while a set of keys is still unconfirmed. P6 says a
/// position never goes backwards — but an XA's marks arrive at its `XA COMMIT` and are pinned at
/// the transaction's *own start* (`apply(marks, &pos, &xa.start)` in `src/engine.rs`), which moves
/// the saved position back on purpose; without this the sampler would call the designed behavior a
/// violation. Built only by [`Sampler::allow_xa_pin`], so the floor is a position the server
/// confirms a branch begins at, never one a seed picks. The exemption is bounded on both sides so
/// it cannot hide a real regression: it applies only while `keys` are undelivered, and a position
/// *below* `floor` is still a violation (`h1_sampler_pin_floor_still_bites` proves that still
/// fires).
struct Pin {
    rule: String,
    name: String,
    floor: (String, u64),
    keys: BTreeSet<String>,
    mock: Mock,
}

/// The floor an XA puts on a rule's position — and the only thing that can produce one. The floor
/// is not an argument a seed chooses: building an `XaPin` asks the *server* where the branch's
/// group begins (`SHOW BINLOG EVENTS`, walked by what closes a group — the same read e2e's
/// `xa_group_start` does) and it refuses to exist for a transaction the binlog does not contain.
/// That is what scopes the sampler's P6 exemption to the XA case by construction: no XA the server
/// confirms, no pin, no exemption — see `Sampler::allow_xa_pin`.
pub struct XaPin {
    xid: String,
    pos: (String, u64),
}

impl XaPin {
    /// Reads branch `xid`'s group start from the binlog, starting at `from` — a snapshot taken
    /// before `XA START`, which is only a lower bound because another session can commit in
    /// between (this suite runs two threads against one server, and the engine's own status writes
    /// land there too).
    pub async fn read(db: &Db, from: &(String, u64), xid: &str) -> XaPin {
        let hex: String = xid.bytes().map(|b| format!("{b:02x}")).collect();
        let needle_hex = format!("X'{hex}'").to_uppercase();
        let needle_prepare = format!("XA PREPARE '{xid}'").to_uppercase();
        let needle_start = format!("XA START '{xid}'").to_uppercase();
        let mut c = db.conn().await;
        let rows: Vec<mysql_async::Row> = c
            .query(format!(
                "SHOW BINLOG EVENTS IN '{}' FROM {} LIMIT 10000",
                from.0.replace('\'', "''"),
                from.1
            ))
            .await
            .unwrap_or_else(|e| panic!("SHOW BINLOG EVENTS from {from:?} for '{xid}': {e}"));
        super::quit(c).await;
        // Walk by what *closes* a group (the same on both servers) rather than by what opens one
        // (which is not): what the engine pins is the boundary it was holding when the branch's
        // events arrived.
        let mut group = from.1;
        for row in rows {
            let kind: String = row.get(2).expect("Event_type");
            let info: String = row.get(5).unwrap_or_default();
            let up = info.to_uppercase();
            let ours = up.contains(&needle_hex)
                || up.contains(&needle_prepare)
                || up.contains(&needle_start);
            if ours {
                return XaPin {
                    xid: xid.to_string(),
                    pos: (from.0.clone(), group),
                };
            }
            if kind == "Xid"
                || kind.eq_ignore_ascii_case("XA_prepare")
                || (kind == "Query" && !up.starts_with("BEGIN"))
            {
                group = row.get(4).expect("End_log_pos");
            }
        }
        panic!(
            "no XA PREPARE/START of '{xid}' in {} after {from:?}: a floor needs a transaction the \
             server actually has, so a pin cannot be claimed for one that is not in the binlog",
            from.0
        );
    }

    /// The position the rule's marks are pinned at: the boundary just before the branch's group.
    pub fn pos(&self) -> &(String, u64) {
        &self.pos
    }

    pub fn xid(&self) -> &str {
        &self.xid
    }
}

/// A test-only pause between the sampler's initial delivery snapshot and its status read.
/// Ordinary samples have no gate; the sampler self-tests arm one to make the two reads deterministic.
struct SampleGate {
    armed: AtomicBool,
    entered: AtomicBool,
    released: AtomicBool,
    entered_notify: tokio::sync::Notify,
    release_notify: tokio::sync::Notify,
}

impl SampleGate {
    fn new() -> SampleGate {
        SampleGate {
            armed: AtomicBool::new(true),
            entered: AtomicBool::new(false),
            released: AtomicBool::new(false),
            entered_notify: tokio::sync::Notify::new(),
            release_notify: tokio::sync::Notify::new(),
        }
    }
}

struct Shared {
    dsn: String,
    fault_log: FaultLog,
    phases: Mutex<Vec<Phase>>,
    sample_gate: Mutex<Option<Arc<SampleGate>>>,
    pins: Mutex<Vec<Pin>>,
    /// The P6 regressions the sampler let through because a declared pin explained them, so a run
    /// reports them instead of silently passing (and a seed can name them in its own summary).
    backslides: Mutex<Vec<String>>,
    /// The P2 checks the sampler let through because the rule's own row said a reset was in
    /// flight (`pending:` / `running:`) and the phase's missing keys are what that reset still
    /// owes — see [`sample`]'s P2. An accepted check is something that happened, not a non-event,
    /// so it is listed here: `h4_sampler_reset_exempt_still_bites` reads it.
    reset_exemptions: Mutex<BTreeSet<String>>,
    logs: Mutex<Vec<PathBuf>>,
    proxies: Mutex<Vec<FaultProxy>>,
    last_pos: Mutex<BTreeMap<String, (String, u64)>>,
    violation: Mutex<Option<String>>,
    /// Completed passes of [`sample`], so a seed that wants to change state the sampler reads (h1
    /// forges a status row) can wait for the sampler to have *seen* the previous state instead of
    /// sleeping and hoping: a forge before the first sample is a forge nobody observed.
    samples: AtomicU64,
}

/// The property kernel (design §3): a 100 ms sampler over (a) the status table
/// (`rule, binlog_file, binlog_pos, reset_state, last_error`), (b) the mocks' delivered keys,
/// (c) the child logs — checking P2 (the position stays below every open checkpoint, and never
/// regresses), P4 (no second delivery of a write-once key without a fault-log event in
/// between) and P5 (zero `lazywf::undelivered` events). P2 has one exemption, and it belongs to
/// the engine: a rule whose own row says a reset is in flight is not held to that position for
/// the keys the reset still owes (`h4_sampler_reset_exempt_still_bites` is its self-test). A
/// violation is recorded once, with the whole context (phase table, fault-log tail, status rows,
/// child-log tails, proxy state), and `check()` surfaces it in the test task — a panic inside the
/// sampler task alone would not fail the test.
pub struct Sampler {
    shared: Arc<Shared>,
    stop: Arc<AtomicBool>,
    task: Mutex<Option<JoinHandle<()>>>,
}

impl Sampler {
    pub fn start(db: &Db, fault_log: FaultLog) -> Sampler {
        let shared = Arc::new(Shared {
            dsn: db.dsn.clone(),
            fault_log,
            phases: Mutex::new(Vec::new()),
            sample_gate: Mutex::new(None),
            pins: Mutex::new(Vec::new()),
            backslides: Mutex::new(Vec::new()),
            reset_exemptions: Mutex::new(BTreeSet::new()),
            logs: Mutex::new(Vec::new()),
            proxies: Mutex::new(Vec::new()),
            last_pos: Mutex::new(BTreeMap::new()),
            violation: Mutex::new(None),
            samples: AtomicU64::new(0),
        });
        let stop = Arc::new(AtomicBool::new(false));
        let sp = shared.clone();
        let st = stop.clone();
        let task = tokio::spawn(async move {
            // One admin connection for the sampler's life: opening one per 100 ms sample
            // (and cancelling a slow handshake) ate the process fd table until accept()
            // returned EMFILE, which reads as the proxy refusing every engine connection.
            let mut conn: Option<mysql_async::Conn> = None;
            while !st.load(Ordering::Relaxed) {
                sample(&sp, &mut conn).await;
                sp.samples.fetch_add(1, Ordering::Relaxed);
                if sp.violation.lock().unwrap().is_some() {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
            if let Some(c) = conn {
                super::quit(c).await;
            }
        });
        Sampler {
            shared,
            stop,
            task: Mutex::new(Some(task)),
        }
    }

    /// Register a write phase: while its keys have not all been delivered to `mock`, `rule`'s
    /// status position must stay below `checkpoint` (P2), and its keys may not be delivered
    /// twice without a fault event in between (P4; write-once loads — a per-(key, version)
    /// churn phase puts the version in `expected`, keeping the assertion hard).
    pub fn add_phase(
        &self,
        rule: &str,
        name: &str,
        checkpoint: (String, u64),
        expected: BTreeSet<String>,
        mock: &Mock,
    ) {
        self.shared.phases.lock().unwrap().push(Phase {
            rule: rule.to_string(),
            name: name.to_string(),
            checkpoint,
            expected,
            mock: mock.clone(),
            open: true,
        });
    }

    /// Declare the legitimate floor an XA puts on `rule`'s position while `keys` are still
    /// undelivered: the position may move back *to* the branch's own start, and not below it,
    /// because the marks held since `XA PREPARE` are applied when the `COMMIT` is read and pinned at
    /// the transaction's start (`apply(marks, &pos, &xa.start)` in src/engine.rs).
    ///
    /// Two things keep this a narrowing of P6 rather than a mute. The floor cannot be chosen — it
    /// comes from an [`XaPin`], whose only constructor reads the branch out of the server's binlog,
    /// so there is no way to exempt a position without an XA behind it; and the exemption is spent
    /// as soon as `keys` reach the target. Below the floor P6 still fires, which
    /// `h1_sampler_pin_floor_still_bites` tests, and every regression this accepts is written to the
    /// fault log, listed by [`Sampler::backslides`] and printed by the seed that declared it.
    pub fn allow_xa_pin(
        &self,
        rule: &str,
        label: &str,
        pin: &XaPin,
        keys: BTreeSet<String>,
        mock: &Mock,
    ) {
        let name = format!(
            "{label}: the marks of '{}' at {}:{}",
            pin.xid(),
            pin.pos().0,
            pin.pos().1
        );
        self.shared.fault_log.add(format!(
            "sampler: rule {rule} may fall back to {:?} while {name} is unconfirmed",
            pin.pos()
        ));
        self.shared.pins.lock().unwrap().push(Pin {
            rule: rule.to_string(),
            name,
            floor: pin.pos().clone(),
            keys,
            mock: mock.clone(),
        });
    }

    /// The regressions the sampler accepted because a declared pin explained them (for the seed's
    /// own report: an accepted regression is something that happened, not a non-event).
    pub fn backslides(&self) -> Vec<String> {
        self.shared.backslides.lock().unwrap().clone()
    }

    /// The P2 checks the sampler accepted because the rule's row said a reset was in flight (see
    /// [`Sampler`]'s description). Listed and not silently passed: a seed that wants to know
    /// whether P2 looked and let something through asks here.
    pub fn reset_exemptions(&self) -> Vec<String> {
        self.shared
            .reset_exemptions
            .lock()
            .unwrap()
            .iter()
            .cloned()
            .collect()
    }

    /// The violation the sampler recorded, if it recorded one. `check` panics, which is right for a
    /// seed; a seed that is *testing the sampler* (h1) needs to read the verdict and say what it
    /// was waiting for, so this is the non-panicking view of the same field.
    pub fn violation(&self) -> Option<String> {
        self.shared.violation.lock().unwrap().clone()
    }

    /// How many passes the sampler has completed. A seed that forges state for the sampler to
    /// react to waits on this first: the alternative is a sleep, which the harness does not do.
    pub fn samples(&self) -> u64 {
        self.shared.samples.load(Ordering::Relaxed)
    }

    /// Pause the next sample after its first delivery snapshot, before it reads status rows.
    /// The sampler self-tests use this to change the row and mock between those two observations.
    pub fn arm_p2_sample_gate(&self) {
        *self.shared.sample_gate.lock().unwrap() = Some(Arc::new(SampleGate::new()));
    }

    pub fn p2_sample_gate_entered(&self) -> bool {
        self.shared
            .sample_gate
            .lock()
            .unwrap()
            .as_ref()
            .is_some_and(|gate| gate.entered.load(Ordering::Acquire))
    }

    pub fn release_p2_sample_gate(&self) {
        if let Some(gate) = self.shared.sample_gate.lock().unwrap().as_ref() {
            gate.released.store(true, Ordering::Release);
            gate.release_notify.notify_one();
        }
    }

    pub fn add_log(&self, path: &Path) {
        self.shared.logs.lock().unwrap().push(path.to_path_buf());
    }

    pub fn add_proxy(&self, p: &FaultProxy) {
        self.shared.proxies.lock().unwrap().push(FaultProxy {
            addr: p.addr,
            core: p.core.clone(),
        });
    }

    /// Panic with the recorded violation and its context, if any. Called at every checkpoint
    /// and inside `drain`.
    pub fn check(&self) {
        let v = self.shared.violation.lock().unwrap().clone();
        if let Some(v) = v {
            panic!("{v}");
        }
        // A sampler that died checks nothing at all, and its silence would read as a pass —
        // the one failure mode a chaos harness must never have. A panic inside a sampled check
        // (it happened with `Row::get` on a NULL position) surfaces here instead.
        if let Some(t) = self.task.lock().unwrap().as_ref() {
            if t.is_finished() {
                panic!(
                    "the chaos sampler task is dead (it panicked): no invariant was being \
                     checked; see the sampler's own output above"
                );
            }
        }
    }

    pub fn stop(&self) {
        self.stop.store(true, Ordering::Relaxed);
        if let Some(t) = self.task.lock().unwrap().take() {
            t.abort();
        }
    }

    /// The open phases as (rule, name, checkpoint, keys still missing at the mock).
    pub fn open_phases(&self) -> Vec<(String, String, (String, u64), usize)> {
        self.shared
            .phases
            .lock()
            .unwrap()
            .iter()
            .filter(|p| p.open)
            .map(|p| {
                let got = p.mock.keys_received();
                let missing = p.expected.iter().filter(|k| !got.contains(*k)).count();
                (
                    p.rule.clone(),
                    p.name.clone(),
                    p.checkpoint.clone(),
                    missing,
                )
            })
            .collect()
    }

    pub async fn context(&self) -> String {
        context(&self.shared).await
    }
}

/// Read the status table through `conn`, reconnecting once when it fails. A timeout drops
/// the connection rather than leaving a half-read socket behind.
async fn status_rows(
    dsn: &str,
    conn: &mut Option<mysql_async::Conn>,
) -> Vec<(String, String, u64, String)> {
    for attempt in 0..2 {
        if conn.is_none() {
            let opened = tokio::time::timeout(
                Duration::from_secs(5),
                mysql_async::Conn::new(mysql_async::Opts::from_url(dsn).expect("parse dsn")),
            )
            .await;
            match opened {
                Ok(Ok(c)) => *conn = Some(c),
                Ok(Err(e)) => {
                    eprintln!(
                        "sampler> connect failed (attempt {attempt}): {}",
                        short(&e.to_string())
                    );
                    return Vec::new();
                }
                Err(_) => {
                    eprintln!("sampler> connect TIMEOUT (5 s, attempt {attempt})");
                    return Vec::new();
                }
            }
        }
        let c = conn.as_mut().expect("connected");
        let r = tokio::time::timeout(
            Duration::from_secs(5),
            c.query::<mysql_async::Row, _>(
                "SELECT rule, binlog_file, binlog_pos, reset_state FROM lazy_wire_fire_status",
            ),
        )
        .await;
        match r {
            Ok(Ok(rows)) => {
                return rows
                    .into_iter()
                    .filter_map(|row| {
                        // `get_opt`, never `get`: a rule that has not streamed yet has a NULL
                        // position, and `Row::get` *panics* on that — which used to kill the
                        // sampler task in silence, switching every invariant off.
                        let rule = row.get_opt::<String, _>(0)?.ok()?;
                        let file = row.get_opt::<String, _>(1)?.ok()?;
                        let pos = row.get_opt::<u64, _>(2)?.ok()?;
                        // P2 reads the engine's own words about a reset it is walking. A rule that
                        // never reset has an empty (or NULL) column, which is the same as no reset
                        // in flight — not a reason to drop the row.
                        let state = row
                            .get_opt::<String, _>(3)
                            .and_then(|r| r.ok())
                            .unwrap_or_default();
                        Some((rule, file, pos, state))
                    })
                    .collect();
            }
            Ok(Err(e)) => {
                eprintln!(
                    "sampler> query failed (attempt {attempt}): {}",
                    short(&e.to_string())
                );
                *conn = None;
            }
            Err(_) => {
                eprintln!("sampler> query TIMEOUT (5 s, attempt {attempt})");
                *conn = None;
            }
        }
    }
    Vec::new()
}

/// What the engine's `reset_state` column says about a reset: `Some("pending")` / `Some("running")`
/// while one is in flight (the two lines `start_reset` and `drive_reset` write, and the only two
/// a restart resumes a step from), `None` for anything else — `done:`, `missing:` (continuity lost
/// on a rule with no `reset_steps`, which owes no keys), or the empty column of a rule that never
/// reset. P2's exemption reads this and nothing else, so the engine's own words are the only thing
/// that can excuse a position.
fn reset_in_flight(state: &str) -> Option<&'static str> {
    if state.starts_with("pending:") {
        Some("pending")
    } else if state.starts_with("running:") {
        Some("running")
    } else {
        None
    }
}

/// One open or closed phase as the sampler reads it: index, rule, name, checkpoint, the keys
/// it must deliver, and the mock that sees them.
type SampledPhase = (usize, String, String, (String, u64), BTreeSet<String>, Mock);

impl Mock {
    /// Record a delivery directly for a sampler self-test. The accept task remains the only
    /// producer during ordinary runs; this helper lets a test change the snapshot while the
    /// sampler is paused between its two reads.
    pub fn record_delivery_for_sampler_test(&self, keys: BTreeSet<String>) {
        self.state
            .lock()
            .unwrap()
            .deliveries
            .push((Instant::now(), keys));
    }
}

async fn sample(sp: &Arc<Shared>, conn: &mut Option<mysql_async::Conn>) {
    // The phase list and an initial delivered-key snapshot are read *before* the status rows.
    // A row at or past a checkpoint is only a P2 candidate while that earlier snapshot is missing
    // keys and the row has no reset in flight. For such a candidate, `sample()` reads the mock's
    // delivered set once more, *after* the rows, and judges P2 from that fresh set: all expected
    // keys present closes the phase; keys still missing are reported. A delivery that lands between
    // the reads is therefore not judged against the stale first snapshot, while a position with
    // keys still absent remains a violation. There is no sleep and no retry.
    //
    // The mock's accept task records a full 2xx delivery after writing its answer. Moving that
    // record ahead of a potentially failed write would change which answers count as deliveries,
    // so the fresh read is one post-row observation, not a wait for that bookkeeping.
    let snapshot: Vec<SampledPhase> = {
        let ph = sp.phases.lock().unwrap();
        ph.iter()
            .enumerate()
            .map(|(i, p)| {
                (
                    i,
                    p.rule.clone(),
                    p.name.clone(),
                    p.checkpoint.clone(),
                    p.expected.clone(),
                    p.mock.clone(),
                )
            })
            .collect()
    };
    let delivered: BTreeMap<String, BTreeSet<String>> =
        snapshot
            .iter()
            .fold(BTreeMap::new(), |mut m, (_, rule, _, _, _, mock)| {
                m.entry(rule.clone())
                    .or_insert_with(BTreeSet::new)
                    .extend(mock.keys_received());
                m
            });

    // A sampler self-test can pause here, after the initial snapshot and before the rows. The gate
    // is disarmed before waiting, so releasing it lets this sample and all later samples continue.
    let gate = sp.sample_gate.lock().unwrap().clone();
    if let Some(gate) = gate {
        if gate.armed.swap(false, Ordering::AcqRel) {
            gate.entered.store(true, Ordering::Release);
            gate.entered_notify.notify_one();
            while !gate.released.load(Ordering::Acquire) {
                gate.release_notify.notified().await;
            }
        }
    }

    // P2: while a phase's keys are not all delivered, its rule's position stays below the
    // checkpoint. Closed phases (all keys delivered) are exempt from then on.
    let mut still_open: Vec<usize> = Vec::new();
    for (i, rule, _name, _cp, expected, _) in &snapshot {
        if !sp.phases.lock().unwrap()[*i].open {
            continue;
        }
        let got = delivered.get(rule).cloned().unwrap_or_default();
        if expected.iter().all(|k| got.contains(k)) {
            sp.phases.lock().unwrap()[*i].open = false;
            continue;
        }
        still_open.push(*i);
    }
    let rows = status_rows(&sp.dsn, conn).await;
    for (i, rule, name, cp, expected, mock) in
        snapshot.iter().filter(|(i, ..)| still_open.contains(i))
    {
        let got = delivered.get(rule).cloned().unwrap_or_default();
        if let Some((_, f, p, state)) = rows.iter().find(|(r, ..)| r == rule) {
            if (f.clone(), *p) >= *cp {
                // The one exemption, and it is the engine's own. While the rule's row says a reset
                // is in flight, the keys this phase still misses are owed by that walk and not by
                // the stream: `drive_reset` sends the snapshot's batches on the rule's lane while
                // the reader keeps reading, so the position a resetting rule publishes is the
                // stream's head, which was never a claim about keys the walk has not sent yet. What
                // covers them is the row itself — `src/engine.rs`: "the `running:` line is what says
                // a reset is in flight, asked for or not, so each resumes at the step its line
                // vouches for". A process that dies mid-step re-walks it, so nothing is lost by the
                // position having run ahead; holding the position responsible instead is what made
                // `p2_sigkill_during_reset` fail on a loaded box (CI run 46707783268: the row read
                // `running: step 2/2 ... 2000/5000 keys` at a position 511 bytes past the checkpoint
                // of the phase whose first-start snapshot was still walking, with the missing keys
                // exactly the batches behind the walk's confirmed front).
                //
                // The exemption is the row's own words, so it ends by itself: at the first sample
                // whose row no longer says `pending:`/`running:` the position is accountable again,
                // and keys missing then are the lost-work case P2 exists for. `drive_reset` sets the
                // dirty flag as it writes `done:`, so that line is on its way to the row the moment
                // the walk confirms its last batch; a `missing:` row (continuity lost on a rule with
                // no reset_steps) owes nothing and exempts nothing. The mutation this comment
                // describes is `h4_sampler_reset_exempt_still_bites`.
                if let Some(kind) = reset_in_flight(state) {
                    let missing_n = expected
                        .iter()
                        .filter(|k| !got.contains(k.as_str()))
                        .count();
                    // An accepted check is an event, not a non-event: listed for the seed to read
                    // (and for `h4` to insist on), the same way P6 lists the pins it accepted.
                    sp.reset_exemptions.lock().unwrap().insert(format!(
                        "P2 accepted: rule {rule} phase {name} at {f}:{p} (checkpoint {}:{}) \
                         owes {missing_n} keys to the {kind} reset in flight",
                        cp.0, cp.1
                    ));
                    continue;
                }
                // The candidate used the first snapshot. Judge it from one fresh mock read made
                // after the status rows, not from that stale snapshot and not from another wait.
                let fresh = mock.keys_received();
                if expected.iter().all(|k| fresh.contains(k)) {
                    sp.phases.lock().unwrap()[*i].open = false;
                    continue;
                }
                let missing_n = expected
                    .iter()
                    .filter(|k| !fresh.contains(k.as_str()))
                    .count();
                let missing: Vec<_> = expected
                    .iter()
                    .filter(|k| !fresh.contains(k.as_str()))
                    .take(8)
                    .collect();
                return violate(
                    sp,
                    format!(
                        "P2: rule {rule} reached {f}:{p} while {name} is open \
                         (checkpoint {}:{}), {missing_n} keys still missing at the mock (e.g. {missing:?})",
                        cp.0, cp.1
                    ),
                )
                .await;
            }
        }
    }

    // P6: positions monotone per rule (the cross-restart check rides on the same rows). The
    // guard lives in its own block: no lock is held across an await in this future.
    let regressed = {
        let mut last = sp.last_pos.lock().unwrap();
        let mut bad = None;
        for (rule, f, p, _) in &rows {
            let cur = (f.clone(), *p);
            if let Some(prev) = last.get(rule) {
                if cur < *prev {
                    bad = Some((rule.clone(), prev.clone(), cur.clone()));
                    break;
                }
            }
            last.insert(rule.clone(), cur);
        }
        bad
    };
    if let Some((rule, prev, cur)) = regressed {
        // Three claims, not two. A regression that lands ON OR ABOVE a declared pin's floor is the
        // designed XA pin: an XA's marks arrive at its COMMIT and are pinned at the transaction's
        // own start (`apply(marks, &pos, &xa.start)` in src/engine.rs), which is the behavior S5
        // exists to prove. A regression that lands BELOW the floor is a violation the pin does not
        // excuse — the floor has to be able to fail, or it is not a floor. And a regression no
        // open pin covers at all is the plain lost-work case.
        let verdict =
            {
                let pins = sp.pins.lock().unwrap();
                // Only a pin whose keys are still unconfirmed excuses anything: once the keys are at
                // the target the marks have been applied and the exemption is over.
                let declared = pins.iter().find(|pin| {
                    pin.rule == rule
                        && !pin
                            .keys
                            .iter()
                            .all(|k| pin.mock.keys_received().contains(k))
                });
                match declared {
                    Some(pin) if cur >= pin.floor => Ok(pin.name.clone()),
                    Some(pin) => {
                        Err(format!(
                    "P6: rule {rule} position went back {}:{} -> {}:{}, BELOW the floor {}:{} \
                     declared for {name} — a pin excuses a position falling TO its floor, not \
                     past it",
                    prev.0, prev.1, cur.0, cur.1, pin.floor.0, pin.floor.1, name = pin.name
                ))
                    }
                    None => Err(format!(
                    "P6: rule {rule} position regressed {}:{} -> {}:{} (no declared pin explains \
                     it: a position that goes back without an XA pin behind it lost work)",
                    prev.0, prev.1, cur.0, cur.1
                )),
                }
            };
        match verdict {
            Ok(name) => {
                // Rebaseline: the pin IS the position now, so the next sample compares against it.
                // Without this the same accepted regression is reported on every sample and turns
                // into a violation the moment the pin's keys are delivered.
                sp.last_pos
                    .lock()
                    .unwrap()
                    .insert(rule.clone(), cur.clone());
                let line = format!(
                    "P6 accepted: rule {rule} position went back {}:{} -> {}:{} (the floor of \
                     {name}, the pin's keys were still unconfirmed)",
                    prev.0, prev.1, cur.0, cur.1
                );
                sp.backslides.lock().unwrap().push(line.clone());
                sp.fault_log.add(line);
            }
            Err(msg) => return violate(sp, msg).await,
        }
    }

    // P4 (every phase, open or closed): no second delivery of one expected key without a
    // fault event in between. Duplicates inside fault windows are counted and reported, never
    // failed — the counting lives in the test's end report, the hard edge lives here.
    for (_, rule, _, _, expected, mock) in &snapshot {
        let mut times: BTreeMap<String, Vec<Instant>> = BTreeMap::new();
        for (at, keys) in mock.deliveries() {
            for k in keys.iter().filter(|k| expected.contains(*k)) {
                times.entry(k.clone()).or_default().push(at);
            }
        }
        for (key, mut ts) in times {
            ts.sort();
            for w in ts.windows(2) {
                if !sp.fault_log.has_between(w[0], w[1]) {
                    return violate(
                        sp,
                        format!(
                            "P4: rule {rule} key {key} was delivered {} times with no fault event \
                             between two of them ({a:?} and {b:?})",
                            ts.len(),
                            a = w[0],
                            b = w[1]
                        ),
                    )
                    .await;
                }
            }
        }
    }

    // P5: no strike for a transient: zero `lazywf::undelivered` lines in any child log.
    let log_paths: Vec<PathBuf> = sp.logs.lock().unwrap().clone();
    for path in log_paths.iter() {
        if let Ok(text) = std::fs::read_to_string(path) {
            if let Some(line) = text.lines().find(|l| l.contains("lazywf::undelivered")) {
                return violate(
                    sp,
                    format!(
                        "P5: {} carries an undelivered event: {}",
                        path.display(),
                        short(line)
                    ),
                )
                .await;
            }
        }
    }
}

fn short(s: &str) -> String {
    let mut t: String = s.chars().take(400).collect();
    t.push('…');
    t
}

async fn violate(sp: &Arc<Shared>, what: String) {
    let ctx = context(sp).await;
    let mut v = sp.violation.lock().unwrap();
    if v.is_none() {
        *v = Some(format!("CHAOS SAMPLER VIOLATION: {what}\n{ctx}"));
    }
}

async fn context(sp: &Arc<Shared>) -> String {
    let mut out = String::new();
    out.push_str("--- phases:\n");
    for p in sp.phases.lock().unwrap().iter() {
        let got = p.mock.keys_received();
        let missing = p.expected.iter().filter(|k| !got.contains(*k)).count();
        out.push_str(&format!(
            "  rule {} {} checkpoint {}:{} {} ({} of {} keys missing)\n",
            p.rule,
            p.name,
            p.checkpoint.0,
            p.checkpoint.1,
            if p.open { "OPEN" } else { "closed" },
            missing,
            p.expected.len()
        ));
    }
    out.push_str("--- fault log (last 25):\n");
    for l in sp.fault_log.tail(25) {
        out.push_str(&format!("  {l}\n"));
    }
    out.push_str("--- status rows (rule file:pos reset last_error):\n");
    // Bounded like every other harness await: context() runs on the sampler task, and a task
    // parked on a server that never answers takes the sampler (and the suite's failure message)
    // with it.
    let mut c = match tokio::time::timeout(
        Duration::from_secs(5),
        mysql_async::Conn::new(mysql_async::Opts::from_url(&sp.dsn).expect("dsn")),
    )
    .await
    {
        Ok(Ok(c)) => Some(c),
        _ => None,
    };
    if let Some(c) = c.as_mut() {
        let rows: Result<Vec<mysql_async::Row>, mysql_async::Error> = match tokio::time::timeout(
            Duration::from_secs(5),
            c.query(
                "SELECT rule, binlog_file, binlog_pos, reset_state, last_error \
                 FROM lazy_wire_fire_status",
            ),
        )
        .await
        {
            Ok(r) => r,
            Err(_) => Err(mysql_async::Error::Other(
                "context: the status query timed out".into(),
            )),
        };
        if let Ok(rows) = rows {
            for row in rows {
                let rule: String = row.get_opt(0).and_then(|r| r.ok()).unwrap_or_default();
                let f: String = row.get_opt(1).and_then(|r| r.ok()).unwrap_or_default();
                let p: u64 = row.get_opt(2).and_then(|r| r.ok()).unwrap_or(0);
                let rs: String = row.get_opt(3).and_then(|r| r.ok()).unwrap_or_default();
                let le: Option<String> = row.get_opt(4).and_then(|r| r.ok());
                out.push_str(&format!(
                    "  {rule} {f}:{p} {rs} {}\n",
                    le.map(|e| short(&e)).unwrap_or_default()
                ));
            }
        }
    }
    out.push_str("--- proxies:\n");
    for p in sp.proxies.lock().unwrap().iter() {
        let s = p.stat();
        out.push_str(&format!(
            "  {} mode={} conns={} bytes={}\n",
            s.label, s.mode, s.conns, s.bytes
        ));
    }
    out.push_str("--- child log tails:\n");
    for path in sp.logs.lock().unwrap().iter() {
        out.push_str(&format!("  {}:\n", path.display()));
        if let Ok(text) = std::fs::read_to_string(path) {
            let lines: Vec<&str> = text.lines().rev().take(15).collect();
            for l in lines.into_iter().rev() {
                out.push_str(&format!("    {}\n", short(l)));
            }
        }
    }
    out
}

// --------------------------------------------------------------------------- XA hygiene
//
// Design §4: a prepared XA abandoned by a panicking chaos test holds locks and blocks the binlog
// purge for every tenant of a shared server, so S5 defends against it three ways: an xid unique
// per run, this module's `XaGuard` (commits or rolls back on every path, Drop included), and a
// suite-start `XA RECOVER` sweep of leftover `lwf_*` xids. The sweep is aware of the xids this
// process has under its own guard, so it can never roll back a transaction another running seed
// is holding open on purpose.

fn live_xids() -> &'static Mutex<BTreeSet<String>> {
    static LIVE: OnceLock<Mutex<BTreeSet<String>>> = OnceLock::new();
    LIVE.get_or_init(|| Mutex::new(BTreeSet::new()))
}

/// A connection to the server root (no schema): `XA RECOVER`/`XA ROLLBACK` belong to no schema.
async fn root_conn(root: &str) -> mysql_async::Conn {
    let opts = mysql_async::Opts::from_url(&format!("{root}/?prefer_socket=false"))
        .unwrap_or_else(|e| panic!("parse the root dsn of {root} for the XA sweep: {e}"));
    match tokio::time::timeout(Duration::from_secs(20), mysql_async::Conn::new(opts)).await {
        Ok(Ok(c)) => c,
        Ok(Err(e)) => panic!("connect to {root} for the XA sweep: {e}"),
        Err(_) => panic!("{root}: no answer to a new connection in 20 s (XA sweep)"),
    }
}

/// One prepared branch `XA RECOVER` shows: `name` is what the sweep reports (the `data` column,
/// the printable gtrid+bqual), while a rollback has to name the two parts separately — the joined
/// string of the data column is not an xid `XA ROLLBACK` takes back.
#[derive(Debug, Clone)]
pub struct XaLeft {
    pub name: String,
    pub gtrid: String,
    pub bqual: String,
}

fn sql_quote(s: &str) -> String {
    s.replace('\'', "''")
}

fn text(v: &[u8]) -> String {
    String::from_utf8_lossy(v).into_owned()
}

/// The prepared-but-unfinished `lwf_*` transactions of one server, read with plain `XA RECOVER`.
/// No answer, or no right to ask, is reported as none: nothing is claimed about transactions that
/// cannot be seen — which is exactly why S5 asserts that a branch it just prepared shows up here.
/// The sweep's emptiness has to mean the server is clean, not that the reader is blind.
///
/// Both servers answer the same four columns — `formatID, gtrid_length, bqual_length, data` —
/// with the branch's strings living only in `data`, laid out as gtrid followed by bqual and
/// sliced by the two lengths (checked against a live MySQL 8.4 and MariaDB 10.11 through the
/// driver, not from documentation). `XA RECOVER CONVERT XID` must NOT be used here: MariaDB
/// rejects the phrase outright (error 1064), and MySQL answers it with `data` hex-escaped
/// (`"0x6C7766.."`), which slices to garbage. The first version of this reader trusted the old
/// `(formatID, gtrid, bqual, data)` column layout — which neither server produces — so it matched
/// nothing anywhere, and the sweep had never rolled back a branch it recovered.
pub async fn xa_recover_lwf(root: &str) -> Vec<XaLeft> {
    let mut c = root_conn(root).await;
    let rows: Vec<mysql_async::Row> = match tokio::time::timeout(
        Duration::from_secs(20),
        c.query::<mysql_async::Row, _>("XA RECOVER"),
    )
    .await
    {
        Ok(Ok(r)) => r,
        Ok(Err(e)) => {
            // Not silent: a reader that swallows its own failures reports "no leftover branch"
            // beside a branch that stands prepared, which is the exact blind spot S5's visibility
            // assert exists to catch. The emptiness must mean the server is clean, so this line
            // has to be visible in the log when it fires.
            eprintln!("xa_recover_lwf> query failed: {}", short(&e.to_string()));
            Vec::new()
        }
        Err(_) => {
            eprintln!("xa_recover_lwf> query TIMEOUT (20 s)");
            Vec::new()
        }
    };
    let out = rows
        .into_iter()
        .filter_map(|row| {
            // The two length columns come over the driver's text protocol as byte-strings
            // (`Bytes("17")`), so they are read from their digits; the native integer form is
            // accepted as well. Treating them as the gtrid/bqual strings themselves — which is
            // what the first version did, on the MySQL 5.x-era column layout — made every row
            // look like nothing.
            let len = |col: usize| -> usize {
                let digits = row
                    .get_opt::<Vec<u8>, _>(col)
                    .and_then(|v| v.ok())
                    .and_then(|v| text(&v).parse::<usize>().ok());
                let number = row.get_opt::<u64, _>(col).and_then(|v| v.ok());
                digits.or(number.map(|v| v as usize)).unwrap_or(0)
            };
            // The branch's bytes: gtrid followed by bqual, sliced by the two lengths. Slicing the
            // raw bytes (not the lossy string) keeps the offsets the server counted in bytes.
            let raw = row
                .get_opt::<Vec<u8>, _>(3)
                .and_then(|v| v.ok())
                .unwrap_or_default();
            let (gl, bl) = (len(1), len(2));
            let gtrid =
                String::from_utf8_lossy(raw.get(..gl.min(raw.len())).unwrap_or(&[])).into_owned();
            let bqual =
                String::from_utf8_lossy(raw.get(gl..(gl + bl).min(raw.len())).unwrap_or(&[]))
                    .into_owned();
            // `name` is what the single-string rollback form takes: the server's own bytes when
            // there are any, the comma-joined pair otherwise.
            let name = if raw.is_empty() {
                format!("{gtrid},{bqual}")
            } else {
                text(&raw)
            };
            (name.starts_with("lwf_") || gtrid.starts_with("lwf_")).then_some(XaLeft {
                name,
                gtrid,
                bqual,
            })
        })
        .collect();
    super::quit(c).await;
    out
}

/// Roll one branch back; the error of a branch that is not (or no longer) there is the expected
/// answer, so it is not a failure. The two-argument form goes first, because the data column's
/// joined string is not an xid a rollback takes; the single-string form is the fallback.
async fn xa_rollback(root: &str, xa: &XaLeft) {
    let mut c = root_conn(root).await;
    for q in [
        format!(
            "XA ROLLBACK '{}','{}'",
            sql_quote(&xa.gtrid),
            sql_quote(&xa.bqual)
        ),
        format!("XA ROLLBACK '{}'", sql_quote(&xa.name)),
    ] {
        let r = tokio::time::timeout(Duration::from_secs(20), c.query_drop(q)).await;
        if matches!(r, Ok(Ok(()))) {
            break;
        }
    }
    super::quit(c).await;
}

/// The suite-start sweep, once per test-binary run (the runner holds the heavy-suite lock
/// around the whole binary, so no other lazywf suite writes here while it runs). Every `lwf_*`
/// xid that no guard of this process owns is rolled back, and the list it leaves behind is what
/// the seed asserts on: a leftover the sweep should have removed fails the seed, which is what
/// keeps the sweep from being a `let _ =` line nobody checks.
pub async fn sweep_xa_once(root: &str, log: &FaultLog) -> Vec<String> {
    if SWEPT.get().is_none() {
        let mine = live_xids().lock().unwrap().clone();
        let found = xa_recover_lwf(root).await;
        let mut swept = 0usize;
        for xa in found
            .iter()
            .filter(|x| !mine.contains(&x.gtrid) && !mine.contains(&x.name))
        {
            xa_rollback(root, xa).await;
            swept += 1;
        }
        if swept > 0 {
            log.add(format!(
                "XA sweep: rolled back {swept} leftover lwf_* transaction(s)"
            ));
        }
        let _ = SWEPT.set(());
    }
    let mine = live_xids().lock().unwrap().clone();
    xa_recover_lwf(root)
        .await
        .into_iter()
        .filter(|x| !mine.contains(&x.gtrid) && !mine.contains(&x.name))
        .map(|x| x.name)
        .collect()
}

/// Whether this process has run the suite-start sweep. `S5` asserts it: a seed that skipped the
/// sweep would leave another tenant's binlog purge pinned, and that must be a failure, not a line
/// of code somebody deleted.
pub fn sweep_ran() -> bool {
    SWEPT.get().is_some()
}

static SWEPT: OnceLock<()> = OnceLock::new();

/// One XA transaction of a chaos seed: a name unique to this run, registered live (so the sweep
/// leaves it alone) and rolled back on every path out of the test, a panic included.
pub struct XaGuard {
    xid: String,
    root: String,
    finished: AtomicBool,
    log: Option<FaultLog>,
}

impl XaGuard {
    /// Takes the xid into protection *before* `XA START` runs: a seed that panics between the two
    /// still leaves nothing behind.
    pub fn new(root: &str, xid: &str, log: Option<FaultLog>) -> XaGuard {
        live_xids().lock().unwrap().insert(xid.to_string());
        XaGuard {
            xid: xid.to_string(),
            root: root.to_string(),
            finished: AtomicBool::new(false),
            log,
        }
    }

    pub fn xid(&self) -> &str {
        &self.xid
    }

    /// The seed finished with the branch itself (`XA COMMIT` or an explicit `XA ROLLBACK`): the
    /// guard still tries the rollback, which answers `ER_XAER_NOTA` and is ignored.
    pub fn mark_finished(&self) {
        self.finished.store(true, Ordering::Relaxed);
    }
}

impl Drop for XaGuard {
    fn drop(&mut self) {
        let xid = self.xid.clone();
        let root = self.root.clone();
        let finished = self.finished.load(Ordering::Relaxed);
        live_xids().lock().unwrap().remove(&xid);
        if let Some(l) = &self.log {
            l.add(format!(
                "XA guard: {xid} released ({})",
                if finished {
                    "finished by the seed, safety-net rollback"
                } else {
                    "unfinished: rolled back"
                }
            ));
        }
        // Drop cannot await, so the cleanup runs on a thread with a runtime of its own (the same
        // shape `common::db_rtt` uses). Every statement on it is bounded, so a sick server slows
        // the test's end; it cannot hang it forever.
        let for_thread = xid.clone();
        let h = std::thread::spawn(move || {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()?;
            rt.block_on(async {
                let mut c = root_conn(&root).await;
                let _ = tokio::time::timeout(
                    Duration::from_secs(20),
                    c.query_drop(format!("XA ROLLBACK '{for_thread}'")),
                )
                .await;
                super::quit(c).await;
                Ok::<_, mysql_async::Error>(())
            })
        });
        if let Err(e) = h.join() {
            eprintln!("XA guard: the rollback of {xid} did not complete cleanly: {e:?}");
        }
    }
}

// --------------------------------------------------------------------------- drain

/// One rule's `(binlog_file, binlog_pos)` through a reused connection (same reasoning as
/// `status_rows`: the drain must not hand the process a fresh socket every 150 ms).
async fn rule_pos(
    dsn: &str,
    rule: &str,
    conn: &mut Option<mysql_async::Conn>,
) -> Option<(String, u64)> {
    for _attempt in 0..2 {
        if conn.is_none() {
            let opened = tokio::time::timeout(
                Duration::from_secs(5),
                mysql_async::Conn::new(mysql_async::Opts::from_url(dsn).expect("dsn")),
            )
            .await;
            match opened {
                Ok(Ok(c)) => *conn = Some(c),
                _ => return None,
            }
        }
        let c = conn.as_mut().expect("connected");
        let r = tokio::time::timeout(
            Duration::from_secs(5),
            c.query::<mysql_async::Row, _>(format!(
                "SELECT binlog_file, binlog_pos FROM lazy_wire_fire_status WHERE rule = '{rule}'"
            )),
        )
        .await;
        match r {
            Ok(Ok(rows)) => {
                return rows
                    .first()
                    // A rule that has not streamed yet has NULL here: `get_opt` says so,
                    // `get` would panic the drain.
                    .and_then(|row| {
                        Some((
                            row.get_opt::<String, _>(0)?.ok()?,
                            row.get_opt::<u64, _>(1)?.ok()?,
                        ))
                    });
            }
            _ => *conn = None,
        }
    }
    None
}

/// Waiting for drain (design §3), conditions not sleeps: (1) every registered phase has its
/// expected keys at its mock, (2) `/status` shows `pending_keys == 0 && firing == false` for
/// every rule twice a status period apart (like `Instance::quiet`), (3) `rule`'s status row is
/// >= `last_cp`. Surfaces any sampler violation on the way (and on timeout, with the context).
pub async fn drain(
    sp: &Sampler,
    lazy: &Lazy,
    db: &Db,
    rule: &str,
    last_cp: (String, u64),
    secs: u64,
) {
    let deadline = Instant::now() + Duration::from_secs(secs);
    let mut calm = 0;
    let mut conn: Option<mysql_async::Conn> = None;
    while calm < 2 {
        sp.check();
        let open = sp.open_phases();
        let s = lazy.status().await;
        let busy = s["rules"].as_object().is_none_or(|r| {
            r.values()
                .any(|v| v["pending_keys"] != 0 || v["firing"] == true)
        });
        let row_ok = rule_pos(&db.dsn, rule, &mut conn)
            .await
            .is_some_and(|(f, p)| (f, p) >= last_cp);
        if open.is_empty() && !busy && row_ok {
            calm += 1;
        } else {
            calm = 0;
        }
        if Instant::now() > deadline {
            sp.check();
            // A drain that times out has to say which of its two claims failed to hold: the row's
            // position, or the engine's own memory of where it read to. The row alone cannot tell
            // "the reader never got there" from "it read past and the row was not written", and
            // those are different bugs in different places. `/status` carries the whole per-rule
            // view (`position`, `pending_keys`, `firing`, `reset`, `error`, `last_error`, the
            // action counters), which is what narrowed T5's hold to the rule's position floor.
            let row = rule_pos(&db.dsn, rule, &mut conn).await;
            let s = lazy.status().await;
            panic!(
                "drain timed out after {secs} s (open phases: {:?}, busy={busy}, \
                 status row of {rule} past checkpoint: {row_ok})\n\
                 rule row: {row:?}, checkpoint: {last_cp:?}\n\
                 engine's /status view of {rule}: {}\n\
                 engine's backpressure: {}\n{}",
                sp.open_phases(),
                s["rules"][rule],
                s["backpressure"],
                sp.context().await,
            );
        }
        tokio::time::sleep(Duration::from_millis(150)).await;
    }
    sp.check();
}
