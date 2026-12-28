//! Chaos seeds (design §2/§5): the engine runs as a real child process, in-process
//! `FaultProxy`s separate it from the shared servers per role, and every fault transition is
//! gated on an observed event (`/status` fields, proxy counters, mock deliveries), never on a
//! wall-clock sleep. S1 `source_cut_mid_stream`, T1 `target_down` (with a healthy sibling rule
//! that must keep advancing) and P1 `sigkill_mid_flush` exercise P1–P5 jointly; S2–S5 add the
//! rest of the source class (stall, flapping, a cut inside a 50 000-row group, and an XA whose
//! COMMIT lands across a cut and across a kill); T2–T7 add the target class (T7
//! `target_hung` the endpoint that accepts, reads and never answers, and the sibling that has to
//! keep moving anyway). P2
//! `sigkill_during_reset` interrupts a snapshot reset mid-step and requires it to start over
//! after the restart, P2b `sigkill_during_requested_reset_rewalks_the_run` kills a
//! requested reset at a later step — the write that asked for it sits below the rule's
//! saved position (replayed and gone: a request is a row event, not a column value), so the
//! restarted child takes the unfinished walk back up and walks it from step 1 — while P2c
//! `sigkill_during_unrequested_reset_resumes_the_saved_step` holds the resume-at-step proof
//! for a reset
//! that started on its own (the first start's walk, killed with the rule's position
//! persisted), P3
//! `graceful_sigterm` is the cheap shutdown control (exit 0 within the
//! stop grace, running actions finished, position saved for the next child), C1
//! `target_down_while_source_flaps` is the combined outage that proves "outage ≠ data loss"
//! end to end, and E1 `control_stall_keeps_the_stream` holds the CONTROL role (#228:
//! every control-connection statement carries the per-statement bound, so a held connection
//! costs a once-logged transient heal and never the loop). `h1`, `h2` and `h4`
//! are harness self-tests, and they are the reason three of the sampler's checks can be trusted:
//! each forges a row that *should* be refused — a position below a declared XA floor, a position
//! at the checkpoint of a phase whose keys never arrived, and that same checkpoint once the reset
//! that owed the keys stands finished — and requires the refusal. `h4` forges the other side as
//! well: the same row while the reset says `running:`, which the sampler must accept *out loud*
//! (a line in `Sampler::reset_exemptions`, not silence). An
//! invariant nobody has seen fail is not an invariant. Neither is a rule about the harness's own
//! child: `h5` holds the tool's status table behind a second session's metadata lock so that a
//! child's startup control statement sits past the shipped per-statement bound, and requires the
//! start helper to restart that child twice, as the supervisor would (#228), and to fail the seed
//! on a third stall. `h6` is the harness self-test for a rule about the seeds themselves: #314
//! was `p1_sigkill_mid_flush` failing a run in which the product was right, because a status save
//! landed between the seed's read of the saved rows and its SIGKILL, and #314 made the seed compare
//! the boot against the pair the killed engine persisted LAST. That fix was proven by ordering only,
//! so `h6` forces the save into the window on purpose (two harness transactions between the read and
//! the held flush, then polling the rows until they differ from the snapshot) and requires the one
//! resume line to satisfy the new comparison and refuse the old one. The pair
//! `a_stop_inside_a_transaction_saves_the_settled_pair` and
//! `the_saved_pair_never_attests_past_its_position` is the shutdown class, and it belongs here for the
//! same reason: its verdict depends on WHERE the shutdown landed, so the dump is held at the test's
//! own proxy until the reader's own byte count says it stands inside a half-read giant transaction,
//! the stop goes in behind that hold, and the run's row and the server's own event list then prove
//! it again before the attempt is accepted — and the save is then read twice, against a restart on a
//! forged identity and against
//! `SHOW BINLOG EVENTS` transaction by transaction.
//!
//! `make test-chaos`, or through the shared runner: `BIN=<chaos binary> TESTS_DIR=<tests>
//! tmp/e2e-shared.sh` (schema names stay literal `chaos_*` so its cleanup finds them).

mod common;

use std::collections::{BTreeMap, BTreeSet};
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::{Duration, Instant};

use common::binlog_fault::BinlogEventFaultProxy;
use common::fault::{
    drain, environment_aborts, sweep_ran, sweep_xa_once, xa_recover_lwf, FaultLog, FaultProxy,
    Lazy, Sampler, Stop, XaGuard, XaPin, CONTROL_BOUND,
};
use common::*;
use mysql_async::prelude::*;

/// Brings the engine child to ready and ends the seed when the *environment* took it. `ready`
/// has already printed the signal, the host load and the OOM counters and recorded the abort in
/// `tmp/out/chaos/env-aborts.log`; every other way a child fails to start stays a panic inside
/// `ready`. A seed whose child is gone can assert nothing, and reporting the kernel's OOM kill as
/// a product failure is how a suite sends someone to bisect a commit that never moved.
macro_rules! ready_or_skip {
    ($lazy:expr, $secs:expr) => {{
        if !$lazy.ready($secs).await {
            eprintln!(
                "SKIPPED BY ENVIRONMENT at {}:{} — the harness's child was taken; see \
                 tmp/out/chaos/env-aborts.log",
                file!(),
                line!()
            );
            return;
        }
    }};
}

/// The design's `chaos_shop`: `shop()` tables plus the `items` table whose version column
/// serves P4's (key, version) check for the later churn scenarios.
async fn chaos_shop(db: &Db) {
    db.exec("CREATE TABLE customers (id INT PRIMARY KEY, name VARCHAR(50))")
        .await;
    db.exec("CREATE TABLE orders (id INT PRIMARY KEY, customer_id INT, status VARCHAR(20), total DECIMAL(10,2))").await;
    db.exec("CREATE TABLE order_tags (order_id INT, tag VARCHAR(20), PRIMARY KEY (order_id, tag))")
        .await;
    db.exec("CREATE TABLE items (id INT PRIMARY KEY, order_id INT, name VARCHAR(50), v INT NOT NULL DEFAULT 1)")
        .await;
    tables(db).await;
}

/// `127.0.0.1:33084` out of a root DSN.
fn server_addr(root: &str) -> String {
    let (_, rest) = root.split_once("://").expect("dsn scheme");
    rest.rsplit_once('@').map_or(rest, |(_, h)| h).to_string()
}

/// The same schema reached through a proxy: credentials kept, host:port replaced.
fn via(root: &str, proxy: SocketAddr, schema: &str) -> String {
    let (scheme, rest) = root.split_once("://").expect("dsn scheme");
    let creds = rest.rsplit_once('@').map_or("", |(c, _)| c);
    format!("{scheme}://{creds}@{proxy}/{schema}?prefer_socket=false")
}

fn keyset(from: u32, to: u32) -> BTreeSet<String> {
    (from..=to).map(|i| i.to_string()).collect()
}

/// One bulk statement per phase, as the design loads them (one transaction = one group).
async fn bulk_orders(db: &Db, from: u32, to: u32) {
    let rows: Vec<String> = (from..=to)
        .map(|i| format!("({i}, 1, 'new', 1.00)"))
        .collect();
    db.exec(&format!("INSERT INTO orders VALUES {}", rows.join(",")))
        .await;
}

/// The binlog end as a checkpoint (a transaction boundary; e2e's `>= after` pattern).
async fn binlog_end(db: &Db) -> (String, u64) {
    let mut c = db.conn().await;
    let (major, minor, _) = c.server_version();
    let q = if major > 8 || (major == 8 && minor >= 2) && major < 10 {
        "SHOW BINARY LOG STATUS"
    } else {
        "SHOW MASTER STATUS"
    };
    let row: mysql_async::Row = match c.query_first(q).await {
        Ok(Some(r)) => r,
        _ => c.query_first("SHOW MASTER STATUS").await.unwrap().unwrap(),
    };
    quit(c).await;
    (
        row.get::<String, _>(0).unwrap(),
        row.get::<u64, _>(1).unwrap(),
    )
}

/// A rule keyed on `{{new.id}}`, debounce 100 ms, template `POST /hook` with the body
/// `{{join keys ","}}` so every key is visible in the mock's request log.
async fn join_rule(db: &Db, rule: &str, target: &str, table: &str) {
    db.exec_params(
        "INSERT INTO lazy_wire_fire_rule (name, target, template, debounce_ms) VALUES (?, ?, 'POST /hook HTTP/1.1\n\n{{join keys \",\"}}', 100)",
        (rule, target),
    )
    .await;
    db.trigger(rule, table, Some("{{new.id}}"), None).await;
}

fn assert_all_keys(mock: &Mock, from: u32, to: u32, what: &str) {
    let got = mock.keys_received();
    let missing: Vec<String> = (from..=to)
        .map(|i| i.to_string())
        .filter(|k| !got.contains(k))
        .collect();
    assert!(
        missing.is_empty(),
        "{what}: {} of {} keys were never delivered (e.g. {:?})",
        missing.len(),
        to - from + 1,
        missing.iter().take(8).collect::<Vec<_>>()
    );
}

/// P5 on the child log: an outage is transient — no key took a strike for it.
fn assert_no_undelivered(lazy: &Lazy) {
    assert_no_undelivered_at(&lazy.log_path);
}

/// The same, for a child that is already gone (killed in a chaos round): the log file outlives
/// it, and its undelivered lines are as much a failure as the live child's.
fn assert_no_undelivered_at(path: &std::path::Path) {
    let text = std::fs::read_to_string(path).unwrap_or_default();
    let bad: Vec<String> = text
        .lines()
        .filter(|l| l.contains("lazywf::undelivered"))
        .map(String::from)
        .collect();
    assert!(
        bad.is_empty(),
        "P5: {} undelivered events in {}:\n{}",
        bad.len(),
        path.display(),
        bad.join("\n")
    );
}

async fn wait_pending(lazy: &Lazy, rule: &str, secs: u64) {
    wait_for(
        Duration::from_secs(secs),
        &format!("rule {rule} to show pending keys"),
        || async {
            let s = lazy.status().await;
            (s["rules"][rule]["pending_keys"] != 0).then_some(())
        },
    )
    .await;
}

async fn wait_row_past(db: &Db, rule: &str, cp: &(String, u64), secs: u64) {
    wait_for(
        Duration::from_secs(secs),
        &format!("rule {rule} status row past {}:{}", cp.0, cp.1),
        || async {
            db.status(rule)
                .await
                .filter(|(f, p, _, _)| (f.clone(), *p) >= *cp)
                .map(|_| ())
        },
    )
    .await;
}

/// The proxy DSN trio of a scenario (design §3): the roles are separated by the product's own
/// configuration, so a fault on one role never needs MySQL protocol parsing.
fn proxy_env<'a>(dsn_main: &'a str, dsn_bin: &'a str, dsn_q: &'a str) -> [(&'a str, &'a str); 3] {
    [
        ("LAZYWF_DSN", dsn_main),
        ("LAZYWF_BINLOG_DSN", dsn_bin),
        ("LAZYWF_QUERY_DSN", dsn_q),
    ]
}

// --------------------------------------------------------------------------- S1 source

/// S1 (design §2): after the phase-1 keys reach the mock, every dump connection is RST-cut
/// while commits keep landing (phase 2 is written during the outage, so its confirmation is
/// genuinely blocked — "positions stay < the phase-2 checkpoint" is a live assertion, not a
/// race). The heal is gated on the engine's own reconnect being observed at the proxy. The
/// stream reconnects on its own, all phase-2 keys arrive, nothing is lost or duplicated
/// outside the window, positions never regress.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn s1_source_cut_mid_stream() {
    let root = need_db!();
    let db = Db::fresh(&root, "chaos_s1").await;
    chaos_shop(&db).await;
    let log = FaultLog::new();
    let mock = Mock::start().await;
    mock.set_fault_log(log.clone());
    mock.tag("s1-hook");
    let host = server_addr(&root);
    let mainp = FaultProxy::start(&host, "main", Some(log.clone())).await;
    let binp = FaultProxy::start(&host, "binlog", Some(log.clone())).await;
    let qp = FaultProxy::start(&host, "query", Some(log.clone())).await;
    db.target("hook", "http", &mock.url(), None, "{}").await;
    join_rule(&db, "o", "hook", "orders").await;
    let (dsn_main, dsn_bin, dsn_q) = (
        via(&root, mainp.addr(), &db.schema),
        via(&root, binp.addr(), &db.schema),
        via(&root, qp.addr(), &db.schema),
    );
    let mut lazy = Lazy::start(
        "s1_source_cut_mid_stream",
        &db,
        &proxy_env(&dsn_main, &dsn_bin, &dsn_q),
        Some(log.clone()),
    );
    ready_or_skip!(lazy, 60);
    let sp = Sampler::start(&db, log.clone());
    sp.add_proxy(&mainp);
    sp.add_proxy(&binp);
    sp.add_proxy(&qp);
    sp.add_log(&lazy.log_path);

    // Phase 1 flows cleanly first: its keys are at the mock before the fault window opens.
    bulk_orders(&db, 1, 500).await;
    let cp1 = binlog_end(&db).await;
    db.tick().await;
    sp.add_phase("o", "phase 1", cp1.clone(), keyset(1, 500), &mock);
    drain(&sp, &lazy, &db, "o", cp1.clone(), 60).await;

    let conns = binp.conns();
    binp.cut_all();
    log.add("phase 2 written during the dump outage");
    bulk_orders(&db, 501, 1000).await;
    let cp2 = binlog_end(&db).await;
    db.tick().await;
    sp.add_phase("o", "phase 2", cp2.clone(), keyset(501, 1000), &mock);
    // Gated on the observed event: the engine's reconnect attempt arrives at the proxy.
    binp.wait(
        |s| s.conns > conns,
        "the engine's reconnect attempt on the dump role",
    )
    .await;
    binp.heal();
    // 60 s drain + the ≤ 10 s backoff-capped reconnect budget (P3 bound, design §2).
    drain(&sp, &lazy, &db, "o", cp2.clone(), 75).await;
    sp.check();

    // P1: no committed key lost. P4's hard edge (no duplicate outside a fault window) is the
    // sampler's; exact counts are reported, not asserted.
    assert_all_keys(&mock, 1, 1000, "S1");
    eprintln!(
        "S1: {} deliveries for 1000 write-once keys, proxy conns={}",
        mock.delivery_count(),
        binp.conns()
    );
    assert_no_undelivered(&lazy);
    lazy.kill();
    sp.stop();
}

// --------------------------------------------------------------------------- T1 target

/// T1 (design §2): the target endpoint points at a proxy in `refuse` mode (dead port) while
/// 1 000 orders land in 4 phases. The stuck rule's position stays below the first pending
/// checkpoint the whole outage, its `last_error` shows the outage, the healthy sibling rule
/// keeps advancing past the last checkpoint (rules and targets never wait for each other) —
/// and after the heal everything drains within the bound. With no restart happened, the clean
/// P4 window applies: any duplicate delivery outside the refuse window fails the suite.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn t1_target_down() {
    let root = need_db!();
    let db = Db::fresh(&root, "chaos_t1").await;
    chaos_shop(&db).await;
    let log = FaultLog::new();
    let down = Mock::start().await;
    down.set_fault_log(log.clone());
    down.tag("t1-down");
    let up = Mock::start().await;
    up.set_fault_log(log.clone());
    up.tag("t1-up");
    let tprog = FaultProxy::start(&down.addr.to_string(), "target-down", Some(log.clone())).await;
    let host = server_addr(&root);
    let mainp = FaultProxy::start(&host, "main", Some(log.clone())).await;
    let binp = FaultProxy::start(&host, "binlog", Some(log.clone())).await;
    let qp = FaultProxy::start(&host, "query", Some(log.clone())).await;
    db.target(
        "down",
        "http",
        &format!("http://{}/hook", tprog.addr()),
        None,
        "{}",
    )
    .await;
    db.target("free", "http", &up.url(), None, "{}").await;
    join_rule(&db, "stuck", "down", "orders").await;
    join_rule(&db, "free", "free", "orders").await;
    tprog.refuse(true);
    let (dsn_main, dsn_bin, dsn_q) = (
        via(&root, mainp.addr(), &db.schema),
        via(&root, binp.addr(), &db.schema),
        via(&root, qp.addr(), &db.schema),
    );
    let mut lazy = Lazy::start(
        "t1_target_down",
        &db,
        &proxy_env(&dsn_main, &dsn_bin, &dsn_q),
        Some(log.clone()),
    );
    ready_or_skip!(lazy, 60);
    let sp = Sampler::start(&db, log.clone());
    sp.add_proxy(&mainp);
    sp.add_proxy(&binp);
    sp.add_proxy(&qp);
    sp.add_proxy(&tprog);
    sp.add_log(&lazy.log_path);

    let mut cps: Vec<(String, u64)> = Vec::new();
    for phase in 0..4u32 {
        let (from, to) = (1 + phase * 250, (phase + 1) * 250);
        bulk_orders(&db, from, to).await;
        let cp = binlog_end(&db).await;
        db.tick().await;
        sp.add_phase(
            "stuck",
            &format!("phase {}", phase + 1),
            cp.clone(),
            keyset(from, to),
            &down,
        );
        sp.add_phase(
            "free",
            &format!("phase {} (sibling)", phase + 1),
            cp.clone(),
            keyset(from, to),
            &up,
        );
        cps.push(cp);
    }

    // The sibling rule on the healthy target keeps advancing through the whole outage.
    wait_row_past(&db, "free", &cps[3], 30).await;
    // The stuck rule is *visibly* stuck (an observed condition, then the heal).
    wait_pending(&lazy, "stuck", 30).await;
    wait_for(
        Duration::from_secs(30),
        "the outage on the stuck rule's last_error",
        || async {
            db.status("stuck")
                .await
                .and_then(|(_, _, _, e)| e)
                .map(|e| e.to_string())
        },
    )
    .await;
    let (f, p, _, _) = db.status("stuck").await.expect("stuck rule row");
    assert!(
        (f.clone(), p) < cps[0],
        "the stuck rule reached {f}:{p} while its first checkpoint {}:{} is unmet",
        cps[0].0,
        cps[0].1
    );
    sp.check();
    log.add(format!(
        "stuck observed pinned at {f}:{p}, healing the target"
    ));
    tprog.heal();
    // Drain bound: 60 s plus the fixed stall allowance (P3, design §2).
    drain(&sp, &lazy, &db, "stuck", cps[3].clone(), 75).await;
    sp.check();

    assert_all_keys(&down, 1, 1000, "T1 target");
    assert_all_keys(&up, 1, 1000, "T1 sibling");
    eprintln!(
        "T1: deliveries down={} sibling={} for 1000 write-once keys each",
        down.delivery_count(),
        up.delivery_count()
    );
    assert_no_undelivered(&lazy);
    lazy.kill();
    sp.stop();
}

// ---------------------------------------------------------------------- T2 slow target

/// `id:version` keys for a churn load: a row that comes back with a new version is a *new* key,
/// which is what keeps the sampler's P4 check hard for a load that repeats (design §2 T2).
fn version_keys(from: u32, to: u32, v: u32) -> BTreeSet<String> {
    (from..=to).map(|i| format!("{i}:{v}")).collect()
}

fn union_keys(sets: &[BTreeSet<String>]) -> BTreeSet<String> {
    sets.iter().flatten().cloned().collect()
}

/// Every key of `want` has to have reached `mock` at least once (P1's delivery side, for the
/// keyed loads whose keys are not a plain range).
fn assert_keys(mock: &Mock, want: &BTreeSet<String>, what: &str) {
    let got = mock.keys_received();
    let missing: Vec<&String> = want.iter().filter(|k| !got.contains(*k)).collect();
    assert!(
        missing.is_empty(),
        "{what}: {} of {} keys were never delivered (e.g. {:?})",
        missing.len(),
        want.len(),
        missing.iter().take(8).collect::<Vec<_>>()
    );
}

/// Whether `mock` has read in full a request whose `{{join keys ","}}` body carries every key
/// of `want`. A read request is what a `delay`-mode answer is made of (the mock answers every
/// request it reads), so this is the mock's own record of "this round reached the target" —
/// the condition T2 gates each round on. Unlike a firings counter, it cannot be satisfied by
/// an earlier round's retry, and it does not assume how many requests the engine's debounce
/// chose to make.
fn mock_seen_keys(mock: &Mock, want: &BTreeSet<String>) -> bool {
    mock.requests().iter().any(|r| {
        let got: BTreeSet<&str> = r
            .body
            .split(',')
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .collect();
        want.iter().all(|k| got.contains(k.as_str()))
    })
}

/// (deliveries, keys that arrived more than once) for a seed's own report. P4's rule is the
/// sampler's; the seed only has to say out loud what the run really delivered, because "no
/// duplicates" claimed without a number is exactly how a lost fault hides (mutation M1).
fn delivery_report(mock: &Mock) -> (usize, usize) {
    let mut seen: BTreeMap<String, usize> = BTreeMap::new();
    for (_, keys) in mock.deliveries() {
        for k in keys {
            *seen.entry(k).or_insert(0) += 1;
        }
    }
    let repeated = seen.values().filter(|n| **n > 1).count();
    (seen.values().sum(), repeated)
}

/// One re-update of the whole churn range: one statement, so one transaction and one group.
async fn bump_items(db: &Db, from: u32, to: u32) {
    db.exec(&format!(
        "UPDATE items SET v = v + 1 WHERE id BETWEEN {from} AND {to}"
    ))
    .await;
}

/// The churn rule: keyed on `(id, v)`, body `{{join keys ","}}`, so the mock's request log shows
/// every key of every version the engine believed it had sent.
async fn version_rule(db: &Db, rule: &str, target: &str) {
    db.exec_params(
        "INSERT INTO lazy_wire_fire_rule (name, target, template, debounce_ms) VALUES (?, ?, 'POST /hook HTTP/1.1\n\n{{join keys \",\"}}', 100)",
        (rule, target),
    )
    .await;
    db.trigger(rule, "items", Some("{{new.id}}:{{new.v}}"), None)
        .await;
}

/// The rule's own `last_error`, once it says `needle`. Gating on the text (rather than on
/// "some error appeared") is what makes the fault's *shape* an assertion: an outage that shows
/// up as the wrong error is a different bug, and a mutant that breaks the error path would see
/// this wait time out with the text it did get.
async fn wait_rule_error(db: &Db, rule: &str, needle: &str, secs: u64) -> String {
    wait_for(
        Duration::from_secs(secs),
        &format!("rule {rule}'s last_error to name `{needle}`"),
        || async {
            db.status(rule)
                .await
                .and_then(|(_, _, _, e)| e)
                .filter(|e| e.contains(needle))
        },
    )
    .await
}

/// T2 (design §2): the target answers, but late. 300 `items` rows are re-updated six times —
/// 1 800 events, 300 distinct `(key, version)` keys per round — in two stages. Stage A answers
/// 400 ms after the request, inside the target's own 3 000 ms timeout: late, but in time, so
/// everything is still delivered. Stage B answers 4 000 ms after it, past that timeout: the mock
/// does write an answer, and no answer of that kind may be believed (`Mock::late_answers` counts
/// them and they are never deliveries, design §1 P4), so the rule's position has to stay below
/// the checkpoint of everything stage B left unconfirmed until the heal.
///
/// Asserted: the slow stage fires *at the mock* (an armed mode is not a fired one), stage A
/// delivers its keys, nothing is late inside the client's own timeout, stage B leaves the row
/// pinned below its first unconfirmed checkpoint while `/status` still shows pending keys and
/// `last_error` names the client timeout, and after `heal()` the backlog drains inside the bound
/// with every `(key, version)` key delivered and no key struck.
///
/// Each round waits for its own keys to be read at the mock before the next round is written:
/// the rule's 100 ms debounce runs from the LAST mark, so a server that answers the harness's
/// writes quickly lets several commits coalesce into one generation — the engine's designed
/// behavior, and one request carries only one firing. Counting firings after a bulk write of
/// all rounds made that legitimate coalescing look like "the fault never fired" (the original
/// flake, seen on MariaDB 10.11 only, where the harness's own write path is fastest).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn t2_target_slow() {
    let root = need_db!();
    let db = Db::fresh(&root, "chaos_t2").await;
    chaos_shop(&db).await;
    let log = FaultLog::new();
    let mock = Mock::start().await;
    mock.set_fault_log(log.clone());
    mock.tag("t2-slow");
    let host = server_addr(&root);
    let mainp = FaultProxy::start(&host, "main", Some(log.clone())).await;
    let binp = FaultProxy::start(&host, "binlog", Some(log.clone())).await;
    let qp = FaultProxy::start(&host, "query", Some(log.clone())).await;
    db.target("slow", "http", &mock.url(), None, "{}").await;
    version_rule(&db, "slow", "slow").await;
    let rows: Vec<String> = (1..=300).map(|i| format!("({i}, 1, 'x', 1)")).collect();
    db.exec(&format!("INSERT INTO items VALUES {}", rows.join(",")))
        .await;
    let (dsn_main, dsn_bin, dsn_q) = (
        via(&root, mainp.addr(), &db.schema),
        via(&root, binp.addr(), &db.schema),
        via(&root, qp.addr(), &db.schema),
    );
    let mut lazy = Lazy::start(
        "t2_target_slow",
        &db,
        &proxy_env(&dsn_main, &dsn_bin, &dsn_q),
        Some(log.clone()),
    );
    ready_or_skip!(lazy, 60);
    let sp = Sampler::start(&db, log.clone());
    sp.add_proxy(&mainp);
    sp.add_proxy(&binp);
    sp.add_proxy(&qp);
    sp.add_log(&lazy.log_path);

    // ---- Stage A: 400 ms, inside the target's 3 000 ms timeout: late, but in time.
    mock.delay(400, 3000);
    let mut cps_a: Vec<(String, u64)> = Vec::new();
    let mut want_a: Vec<BTreeSet<String>> = Vec::new();
    for round in 1..=3u32 {
        bump_items(&db, 1, 300).await;
        let cp = binlog_end(&db).await;
        db.tick().await;
        let keys = version_keys(1, 300, round + 1);
        sp.add_phase(
            "slow",
            &format!("stage A round {round} (v={})", round + 1),
            cp.clone(),
            keys.clone(),
            &mock,
        );
        want_a.push(keys.clone());
        cps_a.push(cp);
        // The fault is a fact at the mock before the seed believes anything about the stage, and
        // before the next round is written: this round's keys have to have reached the mock, and
        // the record is the mock's own. Gating inside the loop is also what keeps the rounds
        // separate on the wire: the rule's debounce is measured from the LAST mark
        // (`due = (last + debounce).min(first + max_delay)` in src/engine.rs), so when the server
        // answers the harness's writes fast all three commits land inside one debounce window
        // and coalesce into a single generation — one request, one firing. That is the engine's
        // designed behavior (it is the very debounce T2 exists to exercise), not a fault: a bulk
        // write followed by a wait for three firings reads it as "the fault never fired", which
        // is this seed's MariaDB flake. A round written after the previous one was seen at the
        // mock always starts an empty buffer and so a generation of its own.
        wait_for(
            Duration::from_secs(60),
            &format!("T2 stage A round {round}: the mock reading a request with this round's keys"),
            || async { mock_seen_keys(&mock, &keys).then_some(()) },
        )
        .await;
    }
    drain(&sp, &lazy, &db, "slow", cps_a[2].clone(), 90).await;
    let fired_a = mock.delay_firings();
    let late_a = mock.late_answers();
    assert!(
        fired_a >= 3,
        "T2 stage A: the slow stage never fired at the mock (delay_firings={fired_a}): the mode \
         was armed and nothing answered late, so this half of the seed tested nothing"
    );
    assert_eq!(
        late_a, 0,
        "T2 stage A: 400 ms is inside the target's own 3 000 ms timeout, so nothing may be \
         counted late (late_answers={late_a}): the harness would be calling a delivered key lost"
    );
    assert_keys(&mock, &union_keys(&want_a), "T2 stage A");
    sp.check();

    // ---- Stage B: 4 000 ms, past the 3 000 ms timeout: the mock answers, and the engine has
    // already given up on the answer, so it is a fault event and not a delivery.
    mock.delay(4000, 3000);
    let mut cps_b: Vec<(String, u64)> = Vec::new();
    let mut want_b: Vec<BTreeSet<String>> = Vec::new();
    for round in 4..=6u32 {
        bump_items(&db, 1, 300).await;
        let cp = binlog_end(&db).await;
        db.tick().await;
        let keys = version_keys(1, 300, round + 1);
        sp.add_phase(
            "slow",
            &format!("stage B round {} (v={})", round - 3, round + 1),
            cp.clone(),
            keys.clone(),
            &mock,
        );
        want_b.push(keys.clone());
        cps_b.push(cp);
        // The same per-round gate as stage A: with `delay(4000)` armed, every request the mock
        // reads is answered past the client's 3 000 ms timeout, so a read request is this
        // round's fault event in the making. The gate keeps the three late answers counted
        // below owed to three rounds, not to one coalesced burst of them and its retries.
        wait_for(
            Duration::from_secs(60),
            &format!(
                "T2 stage B round {}: the mock reading a request with this round's keys",
                round - 3
            ),
            || async { mock_seen_keys(&mock, &keys).then_some(()) },
        )
        .await;
    }
    wait_for(
        Duration::from_secs(90),
        "T2 stage B: the mock answering past the client's own timeout",
        || async { (mock.late_answers() >= 3).then_some(()) },
    )
    .await;
    // The rule is visibly behind (an observed condition, then the heal).
    wait_pending(&lazy, "slow", 30).await;
    let (f, p, _, _) = db.status("slow").await.expect("slow rule row");
    assert!(
        (f.clone(), p) < cps_b[0],
        "the slow rule reached {f}:{p} while stage B's first checkpoint {}:{} is still \
         unconfirmed: an answer the client had already given up on was credited as a delivery",
        cps_b[0].0,
        cps_b[0].1
    );
    let err = wait_rule_error(&db, "slow", "no complete response within 3000 ms", 60).await;
    log.add(format!(
        "stage B observed pinned at {f}:{p} with {} late answers, healing the target",
        mock.late_answers()
    ));
    mock.heal();
    // Drain bound: the retry backoff is capped at 10 s, and every late stage costs the engine one
    // more 4 s wait before the heal takes effect.
    drain(&sp, &lazy, &db, "slow", cps_b[2].clone(), 120).await;
    sp.check();
    let mut all = want_a.clone();
    all.extend(want_b.iter().cloned());
    assert_keys(&mock, &union_keys(&all), "T2 target");
    let (delivered, repeated) = delivery_report(&mock);
    eprintln!(
        "T2: 1800 events / 1800 (key, version) keys, delay firings={} late answers={} \
         deliveries={} repeated keys={} (the late stage alone owes {} timeouts), \
         last_error={err}",
        mock.delay_firings(),
        mock.late_answers(),
        delivered,
        repeated,
        mock.late_answers()
    );
    assert_no_undelivered(&lazy);
    lazy.kill();
    sp.stop();
}

// ------------------------------------------------------------------ T3 target 5xx burst

/// T3 (design §2): the mock answers the first 6 requests with `500 Internal Server Error` while
/// 1 000 orders land in 4 phases. A 5xx is a *transient* failure and not a refusal — an unmet
/// `expect` becomes `Fail::Transient` in `send_all`, so a bad status may never strike a key and
/// may never let the position pass a checkpoint whose keys were refused. The burst is counted at
/// the mock (`=500 fired` in the harness fault log) rather than trusted because it was armed, and
/// the same keys come back on the retry, so the duplicate rule is the sampler's (P4) and every
/// refusal it sees is a fault event in that log.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn t3_target_5xx_burst() {
    let root = need_db!();
    let db = Db::fresh(&root, "chaos_t3").await;
    chaos_shop(&db).await;
    let log = FaultLog::new();
    let mock = Mock::start().await;
    mock.set_fault_log(log.clone());
    mock.tag("t3-burst");
    let host = server_addr(&root);
    let mainp = FaultProxy::start(&host, "main", Some(log.clone())).await;
    let binp = FaultProxy::start(&host, "binlog", Some(log.clone())).await;
    let qp = FaultProxy::start(&host, "query", Some(log.clone())).await;
    db.target("burst", "http", &mock.url(), None, "{}").await;
    join_rule(&db, "burst", "burst", "orders").await;
    mock.respond_nth(6, 500);
    let (dsn_main, dsn_bin, dsn_q) = (
        via(&root, mainp.addr(), &db.schema),
        via(&root, binp.addr(), &db.schema),
        via(&root, qp.addr(), &db.schema),
    );
    let mut lazy = Lazy::start(
        "t3_target_5xx_burst",
        &db,
        &proxy_env(&dsn_main, &dsn_bin, &dsn_q),
        Some(log.clone()),
    );
    ready_or_skip!(lazy, 60);
    let sp = Sampler::start(&db, log.clone());
    sp.add_proxy(&mainp);
    sp.add_proxy(&binp);
    sp.add_proxy(&qp);
    sp.add_log(&lazy.log_path);

    let mut cps: Vec<(String, u64)> = Vec::new();
    for phase in 0..4u32 {
        let (from, to) = (1 + phase * 250, (phase + 1) * 250);
        bulk_orders(&db, from, to).await;
        let cp = binlog_end(&db).await;
        db.tick().await;
        sp.add_phase(
            "burst",
            &format!("phase {}", phase + 1),
            cp.clone(),
            keyset(from, to),
            &mock,
        );
        cps.push(cp);
    }

    // The burst happened, exactly six times, at the mock — not "the mode was armed".
    wait_for(
        Duration::from_secs(60),
        "T3: the mock refusing six requests with 500",
        || async { (log.count("=500 fired") >= 6).then_some(()) },
    )
    .await;
    assert_eq!(
        log.count("=500 fired"),
        6,
        "T3: respond_nth(6, 500) refused {} requests; the mode is one-shot per request, so any \
         other number means the burst the seed reports is not the burst the mock performed",
        log.count("=500 fired")
    );
    // A 500 is transient and the rule says so, in the status row an operator would read.
    let err = wait_rule_error(&db, "burst", "status 500", 60).await;
    // P2 while the burst is unconfirmed: the sampler has watched every sample since the writes.
    sp.check();
    log.add(format!(
        "burst observed: 6 refusals, last_error={err}, waiting for the drain"
    ));
    drain(&sp, &lazy, &db, "burst", cps[3].clone(), 90).await;
    sp.check();
    // The burst ended where it was armed, read a second time at the end of the run. The single
    // read above is taken at one instant, and mutation M2 found that out: with `answered` never
    // advancing it passed (the gate hands the seed the moment six refusals exist, and the counter
    // still said six), and only the drain's own timeout killed the run. A second read at the end
    // is what makes "six, and then it stopped" a claim the seed can actually make.
    assert_eq!(
        log.count("=500 fired"),
        6,
        "T3: by the end of the run the mock had refused {} requests with 500, not the 6 that \
         `respond_nth(6, 500)` arms: the mode is one-shot per request and stops at six, so the \
         fault the seed reports is not the fault the mock performed",
        log.count("=500 fired")
    );
    assert_all_keys(&mock, 1, 1000, "T3 target");
    let (delivered, repeated) = delivery_report(&mock);
    eprintln!(
        "T3: 1000 write-once keys, deliveries={delivered} (repeated keys={repeated}), {} requests \
         at the mock of which 6 were refused with 500, last_error={err}",
        mock.requests().len()
    );
    // P5: a 5xx is not a key's fault, so nothing may have been given up on.
    assert_no_undelivered(&lazy);
    lazy.kill();
    sp.stop();
}

// ---------------------------------------------------------- T4 target cut mid answer

/// T4 (design §2): the mock answers the first 5 requests with a response head and *half* the
/// body, then resets the connection. `Content-Length` promised more than the client got, so the
/// engine's read fails in the middle of an answer it had already begun to read — the child log
/// says `POST http://127.0.0.1:PORT: Connection reset by peer`, with no `connecting to` in front
/// of it, which is exactly the difference between this seed and a dead port (a refused endpoint
/// reads `connecting to HOST:PORT: …`, src/http.rs, and the EOF twin of this error is
/// `connection closed inside the response body`, src/http.rs:436). A connection error is
/// transient: no strike, no position past an unconfirmed checkpoint, and every key arrives after
/// the heal. The cuts are counted where the reset is performed (`Mock::cut_firings`), and a half
/// answer is never a delivery (design §1 P4), so a phase cannot close on a lie.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn t4_target_cut_mid_answer() {
    let root = need_db!();
    let db = Db::fresh(&root, "chaos_t4").await;
    chaos_shop(&db).await;
    let log = FaultLog::new();
    let mock = Mock::start().await;
    mock.set_fault_log(log.clone());
    mock.tag("t4-cut");
    let host = server_addr(&root);
    let mainp = FaultProxy::start(&host, "main", Some(log.clone())).await;
    let binp = FaultProxy::start(&host, "binlog", Some(log.clone())).await;
    let qp = FaultProxy::start(&host, "query", Some(log.clone())).await;
    db.target("cut", "http", &mock.url(), None, "{}").await;
    join_rule(&db, "cut", "cut", "orders").await;
    // Arming before the child starts: the mode is in place before the engine's first flush, so
    // the five cuts are five flushes and not a race with the first one.
    mock.cut_mid_answer(5);
    let (dsn_main, dsn_bin, dsn_q) = (
        via(&root, mainp.addr(), &db.schema),
        via(&root, binp.addr(), &db.schema),
        via(&root, qp.addr(), &db.schema),
    );
    let mut lazy = Lazy::start(
        "t4_target_cut_mid_answer",
        &db,
        &proxy_env(&dsn_main, &dsn_bin, &dsn_q),
        Some(log.clone()),
    );
    ready_or_skip!(lazy, 60);
    let sp = Sampler::start(&db, log.clone());
    sp.add_proxy(&mainp);
    sp.add_proxy(&binp);
    sp.add_proxy(&qp);
    sp.add_log(&lazy.log_path);

    let mut cps: Vec<(String, u64)> = Vec::new();
    for phase in 0..2u32 {
        let (from, to) = (1 + phase * 100, (phase + 1) * 100);
        bulk_orders(&db, from, to).await;
        let cp = binlog_end(&db).await;
        db.tick().await;
        sp.add_phase(
            "cut",
            &format!("phase {}", phase + 1),
            cp.clone(),
            keyset(from, to),
            &mock,
        );
        cps.push(cp);
    }

    // The five half answers are a fact at the mock: counted at the reset, not at the arming.
    wait_for(
        Duration::from_secs(60),
        "T4: the mock cutting five answers in mid-body",
        || async { (mock.cut_firings() >= 5).then_some(()) },
    )
    .await;
    assert_eq!(
        mock.cut_firings(),
        5,
        "T4: cut_mid_answer(5) fired {} times; the mode stops at n, so any other number means \
         the fault the seed reports is not the fault the mock performed",
        mock.cut_firings()
    );
    // And the engine's side of it: the read failed *inside* an answer whose head had already
    // arrived. The bare reset is what the client reports (the kernel discards what linger-0 had
    // not sent); the two forms this error has in src/http.rs are this and
    // `connection closed inside the response body`, and neither is the `connecting to` form a
    // dead port produces — that distinction is what separates this seed from T1/T5/T6, so both
    // halves of it are asserted rather than one.
    let err = wait_rule_error(&db, "cut", "Connection reset by peer", 60).await;
    assert!(
        !err.contains("connecting to"),
        "T4: the rule reports `{err}`: a reset at the connect is an endpoint that is not there, \
         while this seed is about an answer that stops in the middle (the mock counted {} such \
         half answers, so the two stories are distinguishable and this one was not tested)",
        mock.cut_firings()
    );
    sp.check();
    log.add(format!(
        "5 half answers observed, last_error={err}, waiting for the drain"
    ));
    drain(&sp, &lazy, &db, "cut", cps[1].clone(), 90).await;
    sp.check();
    assert_all_keys(&mock, 1, 200, "T4 target");
    let (delivered, repeated) = delivery_report(&mock);
    eprintln!(
        "T4: 200 write-once keys, deliveries={delivered} (repeated keys={repeated} across the 5 \
         half answers), cut firings={}, last_error={err}",
        mock.cut_firings()
    );
    assert_no_undelivered(&lazy);
    lazy.kill();
    sp.stop();
}

// ---------------------------------------------------------------- T5 target flapping

/// T5 (design §2): the target's port dies and lives again at 400 ms, in rounds of 8 flips, and then
/// heals permanently while orders keep landing. The storm counts its own flips inside the proxy
/// (`FaultProxy::flips`) and every flip writes a fault-log event, so the seed gates on flips it can
/// observe rather than on a wall-clock guess, and a duplicate inside the window has the event P4
/// demands. A refusal resets the connections the proxy was already relaying, so a keep-alive pool
/// cannot make the outage fictional, and the refusals are counted where the reset is performed
/// (`FaultProxy::refusals`).
///
/// The rows go in four chunks, and the chunks are paced on the storm's own flips rather than on the
/// clock: each chunk waits for the next dead half-window to begin, so every one of them has fresh
/// events to flush. Written as one burst, the engine's queue drained while the storm still had half
/// its flips to run and a round saw about one request on the wire (measured: 1 000 rows in one burst
/// gave about one refused connect per storm, and a run of ten needed seven of the eight allowed
/// rounds).
///
/// The rounds exist for one claim: the outage has to have reached a **request**, and the only thing
/// that proves it is the proxy resetting a connection whose request had no answer byte back
/// (`FaultProxy::resets_in_flight`, counted where each reset is performed). A round is run again
/// until that is observed, bounded by `ROUNDS_MAX` storms and not by a longer clock.
///
/// What is *not* the gate any more is the row. The old seed waited 60 s for `last_error` to name
/// `Connection reset by peer`, and that text is not the product's promise to keep: a reset that
/// lands before the first answer byte is what `src/http.rs` calls a stale keep-alive connection,
/// and it retries that one on a fresh connection and says nothing —
///
///     Err((_, true)) => {} // stale keep-alive connection: retry fresh
///
/// while `src/engine.rs` writes `last_error` where a flush gives up and never clears it. A run whose
/// resets were all absorbed therefore has no reason to ever write the text the seed waited for, and
/// the retry is the correct product behaviour. Measured on MySQL 8.4.13 with t5 alone in the
/// process, 3/10 solo runs on main and 4/10 on this file died on that wait with the storm, the
/// refusals and every key healthy (`a local comparison output file`). The row is still
/// reported, on the fault log and on stdout, because an operator reads it. What the row carries as a
/// claim is the delivery: every key lands and nothing is given up on (`assert_all_keys`,
/// `assert_no_undelivered`).
///
/// The round's drain checkpoint is taken *before* its last 12 watched rows rather than after them:
/// a rule's position is `Engine::settled` (`src/engine.rs:1492`), which the tool's own status writes
/// are not allowed to move (`src/engine.rs:3979`), while `SHOW MASTER STATUS` counts exactly those
/// bytes. A checkpoint taken behind the round's last write is a position the row is forbidden to
/// reach, and the drain waited 120 s for it. The reason, with the measurement, is at the round's
/// last `bulk_orders`.
///
/// Those 12 rows are claimed by a phase of their own, behind a checkpoint taken after them, and not
/// by the round's phase. A phase may only claim rows committed at or before its own checkpoint: P2
/// says a rule's position stays below a phase's checkpoint *while that phase's keys are missing*,
/// and rows written behind the checkpoint are not what that position is accountable for. The seed
/// claimed them anyway and the run became a race — see the note at the round's `add_phase` calls.
/// The tail stays owed either way: `drain` will not return with the phase open, and
/// `assert_all_keys` counts every key of every round.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn t5_target_flapping() {
    let root = need_db!();
    let db = Db::fresh(&root, "chaos_t5").await;
    chaos_shop(&db).await;
    let log = FaultLog::new();
    let mock = Mock::start().await;
    mock.set_fault_log(log.clone());
    mock.tag("t5-flap");
    let tprog = FaultProxy::start(&mock.addr.to_string(), "target-flap", Some(log.clone())).await;
    let host = server_addr(&root);
    let mainp = FaultProxy::start(&host, "main", Some(log.clone())).await;
    let binp = FaultProxy::start(&host, "binlog", Some(log.clone())).await;
    let qp = FaultProxy::start(&host, "query", Some(log.clone())).await;
    db.target(
        "flap",
        "http",
        &format!("http://{}/hook", tprog.addr()),
        None,
        "{}",
    )
    .await;
    join_rule(&db, "flap", "flap", "orders").await;
    let (dsn_main, dsn_bin, dsn_q) = (
        via(&root, mainp.addr(), &db.schema),
        via(&root, binp.addr(), &db.schema),
        via(&root, qp.addr(), &db.schema),
    );
    let mut lazy = Lazy::start(
        "t5_target_flapping",
        &db,
        &proxy_env(&dsn_main, &dsn_bin, &dsn_q),
        Some(log.clone()),
    );
    ready_or_skip!(lazy, 60);
    let sp = Sampler::start(&db, log.clone());
    sp.add_proxy(&mainp);
    sp.add_proxy(&binp);
    sp.add_proxy(&qp);
    sp.add_proxy(&tprog);
    sp.add_log(&lazy.log_path);

    // The storm runs in rounds, because the claim is about a request on the wire and only the
    // engine can put one there. A round arms the 8 flips (4 dead half-windows of 400 ms) and keeps
    // orders landing in that window; the round is over when the proxy has counted its own 8 flips
    // and the flip task has retired. Rounds stop as soon as the proxy reports a refusal that landed
    // on a connection carrying a request the target had not answered
    // (`FaultProxy::resets_in_flight`) — the event this seed's story rests on. The bound is the
    // round count, not a longer clock.
    //
    // The rows go in four chunks, and the chunks are paced on the storm's own flips rather than on
    // the clock: each chunk waits for the next dead half-window to begin, so every one of them has
    // fresh events to flush. Written as one burst, the engine's queue drained while the storm still
    // had half its flips to run and a round saw about one request on the wire (measured: 1 000 rows
    // in one burst gave about one refused connect per storm, and a run of ten needed seven of the
    // eight allowed rounds).
    const ROUNDS_MAX: u64 = 8;
    const CHUNKS_PER_ROUND: u32 = 4;
    const KEYS_PER_CHUNK: u32 = 60;
    // The 12 watched rows behind the round's checkpoint (see below): they are what makes the drain's
    // wait finite, so they are part of the round's keys, not an extra — and they are claimed by a
    // phase of their own, behind a checkpoint taken after them.
    const KEYS_PER_TAIL: u32 = 12;
    const KEYS_PER_ROUND: u32 = CHUNKS_PER_ROUND * KEYS_PER_CHUNK + KEYS_PER_TAIL;
    let mut cps: Vec<(String, u64)> = Vec::new();
    let mut rounds: u64 = 0;
    loop {
        rounds += 1;
        let (from, to) = (
            1 + (rounds - 1) as u32 * KEYS_PER_ROUND,
            rounds as u32 * KEYS_PER_ROUND,
        );
        let base = 8 * (rounds - 1);
        tprog.flap_refuse(8, Duration::from_millis(400));
        for i in 0..CHUNKS_PER_ROUND {
            let lo = from + i * KEYS_PER_CHUNK;
            bulk_orders(&db, lo, lo + KEYS_PER_CHUNK - 1).await;
            // The next chunk goes in against the next dead half-window (flip 1, 3, 5, 7 are the
            // dead ones), which is the only way the outage can meet a request.
            wait_for(
                deadline(Duration::from_secs(20)),
                "T5: the storm's next flip before the next chunk of orders",
                || async { (tprog.flips() > base + 2 * i as u64).then_some(()) },
            )
            .await;
        }
        // The round's own storm, counted by the proxy: 8 more flips, and the flip task done with
        // them. `flipping` has to clear before the next arm: the storm task ends by clearing that
        // flag, so arming a round while the previous task is still in its last sleep would have it
        // stop the new storm half-way.
        wait_for(
            deadline(Duration::from_secs(20)),
            "T5: this round's 8 flips counted and its storm task retired",
            || async { (tprog.flips() >= 8 * rounds && !tprog.flipping()).then_some(()) },
        )
        .await;
        // The checkpoint first, then the round's last watched rows behind it. The order is the
        // whole reason the drain can finish, and it was the flake.
        //
        // What the row carries is `Engine::rule_pos` (`src/engine.rs:2313`): `Engine::settled`,
        // lowered by the rule's own floors (`buffer.core.pinned()`, `frozen_at`). And `settled` is
        // "after the last transaction that touched anything but the status table"
        // (`src/engine.rs:1492`): the tool's own bookkeeping moves no position, by the `own` test
        // in the `TableMap` arm (`src/engine.rs:3979`), so that a busy instance's status writes
        // cannot make a rule look like it is reading something it never read.
        //
        // `binlog_end` is `SHOW MASTER STATUS`: the position the SOURCE has reached, including the
        // bytes of those very status writes. So a checkpoint taken after the last watched write
        // names a position past the last transaction the engine is allowed to publish — and the
        // row can pass it only if some other session happens to commit in the window. Measured on
        // the seed that wrote its last rows before the checkpoint: the row, the engine's own
        // `/status` position and the instance row agreed with each other to the byte and stood
        // 1 231 to 1 235 bytes short of the checkpoint for the whole 120 s, with every key
        // delivered, no lane open, nothing pending and nothing pinned
        // (`a local debug log`, and the same gap in
        // `repeat-t5-tail6.log` and `repeat-t5-x3.log`): the size of the engine's own status write
        // in that window, which is why the gap was near-constant across runs.
        //
        // Watched rows committed *behind* the checkpoint are a position the reader has to name:
        // their commit ends a foreign transaction, `end_txn` moves `settled` to its end, and the
        // next flush of their own keys closes the generation that pins it. The wait becomes
        // finite by construction instead of by luck, and the checkpoint is still one taken after
        // this round's storm ended, which is what the drain exists to prove.
        let cp = binlog_end(&db).await;
        let tail_from = from + CHUNKS_PER_ROUND * KEYS_PER_CHUNK;
        bulk_orders(&db, tail_from, to).await;
        db.tick().await;
        // Two phases per round, because the round straddles its own checkpoint and one phase makes
        // one claim about one side of a position.
        //
        // P2 reads a phase as "these keys are committed at or before this checkpoint, so the rule
        // may not publish that checkpoint until every one of them is at the target". The 240 chunk
        // rows are that claim, and `cp` is theirs. The 12 tail rows are not: they commit behind `cp`
        // by the paragraph above, so the reader may reach `cp` while their flush is still on its
        // way, and a phase that claims them at `cp` turns the seed into a race against the engine
        // being faster than the tail's own flush. That is what #293 shipped and what the sampler
        // then reported (CI run 47870377537, attempt 1: `rule flap reached
        // binlog.000003:565121889 while round 1 is open (checkpoint binlog.000003:565121889),
        // 12 keys still missing at the mock (e.g. ["241" .. "248"])` — exactly the tail, the row at
        // the checkpoint to the byte).
        //
        // So the tail gets its own phase behind its own checkpoint, taken after the tail and its
        // tick: `cp_tail` names a boundary past every one of the 12 writes, and P2 holds the
        // position below it until they are all delivered. They stay owed to the run, not just to the
        // end-of-test count: `drain` waits for every phase to close, so a tail that never landed
        // times the drain out with the phase named in the message, and `assert_all_keys` below still
        // counts them. Both claims go in behind the one await, so the sampler never sees a round
        // whose tail has no claim yet.
        let cp_tail = binlog_end(&db).await;
        sp.add_phase(
            "flap",
            &format!("round {rounds}"),
            cp.clone(),
            keyset(from, tail_from - 1),
            &mock,
        );
        sp.add_phase(
            "flap",
            &format!("round {rounds} tail"),
            cp_tail,
            keyset(tail_from, to),
            &mock,
        );
        cps.push(cp);
        let flips = tprog.flips();
        assert_eq!(
            flips,
            8 * rounds,
            "T5: {rounds} rounds of flap_refuse(8) produced {flips} flips: the storm the seed \
             reports is not the storm the proxy ran"
        );
        if tprog.resets_in_flight() >= 1 {
            break;
        }
        let (refusals, conns) = (tprog.refusals(), tprog.conns());
        assert!(
            rounds < ROUNDS_MAX,
            "T5: {rounds} storms of 8 flips each refused {refusals} connections in total and not \
             one of them landed on a connection carrying a request the target had not answered \
             (resets_in_flight=0, flips={flips}, conns={conns}): either the engine had nothing to \
             send while the port was dead, or a refusal does not take down the connection the \
             proxy was already relaying"
        );
    }
    let keys = rounds as u32 * KEYS_PER_ROUND;
    // Half of every round's flips were the port dead, and all of them are logged: that is what
    // makes a duplicate inside the window a legitimate redelivery (design §1 P4).
    let flips = tprog.flips();
    let logged = log.count("flap_refuse flip #");
    assert_eq!(
        logged,
        8 * rounds as usize,
        "T5: {logged} of the {flips} flips wrote a fault-log event; without them a duplicate in \
         the window would be an accident of timing rather than a legitimate redelivery (P4)"
    );
    // The engine's own pool was held across the flips, so at least one connection had to be
    // refused service: counted where the reset is performed, in the accept loop and in the relay
    // loop alike.
    let refusals = tprog.refusals();
    assert!(
        refusals >= 1,
        "T5: the port died {} times for 400 ms each while the engine kept retrying, and not one \
         connection was refused (refusals=0): the outage never touched the wire",
        rounds * 4
    );
    // The row an operator reads, reported rather than waited for: `src/http.rs` may absorb every
    // reset as a stale keep-alive connection, and then the rule has no reason to say anything (the
    // test's doc comment carries the measurement). The delivery below is what the row does promise.
    let err = db
        .status("flap")
        .await
        .and_then(|(_, _, _, e)| e)
        .unwrap_or_else(|| "<none>".to_string());
    sp.check();
    let in_flight = tprog.resets_in_flight();
    log.add(format!(
        "storm over: {flips} flips in {rounds} rounds, {refusals} refused connections, {in_flight} \
         of them with a request in flight, last_error={err}"
    ));
    // `heal()` ends the storm for good (design §2: heals permanently after 8 flips) — a task
    // still flipping would inject a fault nobody asked for into the drain.
    tprog.heal();
    drain(
        &sp,
        &lazy,
        &db,
        "flap",
        cps[rounds as usize - 1].clone(),
        120,
    )
    .await;
    sp.check();
    assert_all_keys(&mock, 1, keys, "T5 target");
    let (delivered, repeated) = delivery_report(&mock);
    eprintln!(
        "T5: {keys} write-once keys in {rounds} storm rounds (two phases per round: the rows \
         before the checkpoint at the round's checkpoint, the tail's keys at one taken behind \
         them), deliveries={delivered} (repeated keys={repeated} inside the flap window), \
         flips={flips}, refusals={refusals}, resets_in_flight={in_flight}, last_error={err}"
    );
    assert_no_undelivered(&lazy);
    lazy.kill();
    sp.stop();
}

// ------------------------------------------------- T6 one of two endpoints down

/// T6 (design §2): a target with two endpoints, where the second one's port is taken down after
/// the first phase has flowed cleanly to both of them. `send_all` sends to every endpoint at once
/// and the action is confirmed only when all of them answer (src/action.rs), so the healthy
/// endpoint *does* take the keys and the whole action still fails: a healthy sibling endpoint
/// cannot carry a rule whose other endpoint never answered. Asserted: the clean baseline both
/// endpoints answer phase 1 and the row persists its confirmation before the fault, with nothing
/// refused; the dead port then refuses and logs it (its own counter and its own log lines, not the
/// mode string), the rule's `last_error` names the dead endpoint and not the healthy one, the
/// position stays below the first checkpoint b could not confirm while `/status` still owes keys,
/// and after the heal both endpoints have every one of the 1000 keys and no key was struck.
///
/// Reported, not asserted: how many times the *healthy* endpoint was redelivered during the
/// outage. That is the product's designed shape (the fan-out above), and the harness cannot
/// witness it either: a retry that reuses a pooled connection is refused inside the client's own
/// connect/write path, so no accept reaches the proxy to be counted or logged, and registering
/// a's keys as a sampler phase would have P4 demand a fault event that no component ever
/// produced. The duplicate rule is therefore carried by b's phases, where it is sound — b is
/// silent all outage and answers each key exactly once after the heal — and the reason a's side
/// is reported rather than asserted is written where the phases are registered.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn t6_target_one_of_two_endpoints_down() {
    let root = need_db!();
    let db = Db::fresh(&root, "chaos_t6").await;
    chaos_shop(&db).await;
    let log = FaultLog::new();
    let a = Mock::start().await;
    a.set_fault_log(log.clone());
    a.tag("t6-endpoint-a");
    let b = Mock::start().await;
    b.set_fault_log(log.clone());
    b.tag("t6-endpoint-b");
    let bprog = FaultProxy::start(&b.addr.to_string(), "endpoint-b", Some(log.clone())).await;
    let host = server_addr(&root);
    let mainp = FaultProxy::start(&host, "main", Some(log.clone())).await;
    let binp = FaultProxy::start(&host, "binlog", Some(log.clone())).await;
    let qp = FaultProxy::start(&host, "query", Some(log.clone())).await;
    // Both endpoints of one target: the engine fans out to both and needs both to confirm.
    db.target(
        "two",
        "http",
        &format!("http://{}/hook,http://{}/hook", a.addr, bprog.addr()),
        None,
        "{}",
    )
    .await;
    join_rule(&db, "two", "two", "orders").await;
    // The outage is armed *after* phase 1 has flowed to both endpoints and its confirmation is
    // read back from the status row. Two things depend on that order:
    //
    // * the harness's own — `refuse(true)` is only believed by an engine that is already holding a
    //   keep-alive connection to the port, because that is the case it has to survive: the refusal
    //   bumps the proxy's generation, which takes down the connections it was already relaying
    //   (`relay` compares its own generation against the proxy's). Arming it before the child
    //   exists means no such connection is ever born, the bump decides nothing, and the seed would
    //   pass with or without it. Here, b's generation goes up while a live relay is serving the
    //   engine's pool, and the mutant that drops the bump is the difference between the next
    //   actions failing and everything going green.
    // * and the sampler's — the phases registered below are watched from a moment when their keys
    //   are still owed, which is only meaningful if they were not already all delivered.
    //
    // Phase 1 is therefore *not* a fault phase and has no sampler phase of its own: its keys must
    // arrive cleanly (asserted below), and the first fault event happens after them.
    let (dsn_main, dsn_bin, dsn_q) = (
        via(&root, mainp.addr(), &db.schema),
        via(&root, binp.addr(), &db.schema),
        via(&root, qp.addr(), &db.schema),
    );
    let mut lazy = Lazy::start(
        "t6_target_one_of_two_endpoints_down",
        &db,
        &proxy_env(&dsn_main, &dsn_bin, &dsn_q),
        Some(log.clone()),
    );
    ready_or_skip!(lazy, 60);
    let sp = Sampler::start(&db, log.clone());
    sp.add_proxy(&mainp);
    sp.add_proxy(&binp);
    sp.add_proxy(&qp);
    sp.add_proxy(&bprog);
    sp.add_log(&lazy.log_path);

    let mut cps: Vec<(String, u64)> = Vec::new();

    // ---- Phase 1, both endpoints alive. No sampler phase, no fault: this is the baseline that
    // makes the rest of the seed mean something. Both mocks have the whole set, and the status row
    // has *persisted* the confirmation, so the engine is proved capable of fanning out and
    // confirming before anything is taken away from it — and its HTTP pool is proved to be holding
    // a live relay to b, which is what makes `refuse`'s generation bump below a load-bearing
    // statement rather than an unused line.
    bulk_orders(&db, 1, 250).await;
    let cp1 = binlog_end(&db).await;
    db.tick().await;
    cps.push(cp1.clone());
    let want1 = keyset(1, 250);
    wait_for(
        Duration::from_secs(60),
        "T6 phase 1: both endpoints answering the first 250 keys",
        || async {
            (a.keys_received().len() >= 250 && b.keys_received().len() >= 250).then_some(())
        },
    )
    .await;
    assert_keys(&a, &want1, "T6 phase 1 at endpoint a");
    assert_keys(&b, &want1, "T6 phase 1 at endpoint b");
    wait_for(
        Duration::from_secs(60),
        "T6 phase 1: the confirmation persisted in the status row",
        || async {
            match db.status("two").await {
                Some((f, p, _, _)) if (f.as_str(), p) >= (cp1.0.as_str(), cp1.1) => Some(()),
                _ => None,
            }
        },
    )
    .await;
    // Nothing has been refused yet, so everything the next lines claim about the outage is the
    // outage's doing and not the state the seed started in.
    assert_eq!(
        bprog.refusals(),
        0,
        "T6: endpoint b's port had refused {} connections before the seed took it down, so the \
         baseline is not clean and the outage cannot be attributed",
        bprog.refusals()
    );

    // ---- Take the second endpoint down, with a live relay in hand.
    log.add(format!(
        "T6: phase 1 confirmed on both endpoints ({} keys at b), taking endpoint b's port down",
        b.keys_received().len()
    ));
    bprog.refuse(true);

    for phase in 1..4u32 {
        let (from, to) = (1 + phase * 250, (phase + 1) * 250);
        bulk_orders(&db, from, to).await;
        let cp = binlog_end(&db).await;
        db.tick().await;
        // The fault phases are registered against the *dead* endpoint, and that choice is the point.
        // P2 asks "while these keys have not reached that mock, the rule's position must stay
        // below this checkpoint" — with b refusing, that is the live assertion this seed needs for
        // the whole outage. P4's "a second delivery needs a fault event in between" then watches
        // b's deliveries too, where it is sound: b is silent during the outage and answers every
        // key once after the heal. It cannot watch a's, because `send_all` fans out and the
        // action only confirms when both endpoints answer, so a redelivery at the healthy a is
        // the expected shape — and the proxy cannot log an event for each of them: a retry that
        // reuses a pooled connection is refused inside the client's own connect/write path, and
        // no accept ever reaches the proxy to be counted or logged. A seed that registered a's
        // phases would therefore fail on a redelivery the harness has no way to explain, which is
        // a harness gap, not a product bug — so a's side is asserted by its own counters below
        // and reported, and the duplicate rule here is carried by b.
        sp.add_phase(
            "two",
            &format!("phase {} (endpoint b)", phase + 1),
            cp.clone(),
            keyset(from, to),
            &b,
        );
        cps.push(cp);
    }

    // One endpoint is dead, and the port itself says so — counted where the reset is performed,
    // and written to the fault log so that P4 has an event to point at.
    wait_for(
        Duration::from_secs(60),
        "T6: endpoint b's port refusing connections",
        || async { (bprog.refusals() >= 1).then_some(()) },
    )
    .await;
    assert!(
        log.count("proxy endpoint-b refused a connection") >= 1,
        "T6: the port refused {} connections and wrote {} fault-log events for them: a refusal \
         nobody logged is a refusal P4 cannot explain (the counters and the log are written at the \
         same place on purpose, and this is the assert that notices if one of them moves)",
        bprog.refusals(),
        log.count("proxy endpoint-b refused a connection")
    );
    // The outage is the rule's own reason for not moving, and it names the dead endpoint.
    let err = wait_rule_error(&db, "two", "Connection reset by peer", 60).await;
    assert!(
        err.contains(&bprog.addr().to_string()),
        "T6: the rule's last_error is `{err}`: it does not name the dead endpoint \
         ({}) the seed took down, so an operator reading the row could not find the outage",
        bprog.addr()
    );
    assert!(
        !err.contains(&a.addr.to_string()),
        "T6: the rule's last_error is `{err}`: the healthy endpoint is reported as failing \
         too, which is what the other half of the invariant forbids"
    );
    // The whole action fails, so nothing is confirmed: the position stays below the first
    // checkpoint the engine could not confirm on *both* endpoints (phase 1's own checkpoint is
    // already behind it, which is what the clean baseline above proved), and `/status` still owes
    // keys.
    wait_pending(&lazy, "two", 30).await;
    let (f, p, _, _) = db.status("two").await.expect("two rule row");
    assert!(
        (f.clone(), p) < cps[1],
        "the rule reached {f}:{p} while endpoint b was down and checkpoint {}:{} was unconfirmed: \
         a healthy sibling endpoint cannot carry a rule whose other endpoint never answered",
        cps[1].0,
        cps[1].1
    );
    sp.check();
    log.add(format!(
        "endpoint b down: {} refused connections, rule pinned at {f}:{p}, healing b",
        bprog.refusals()
    ));
    bprog.heal();
    drain(&sp, &lazy, &db, "two", cps[3].clone(), 120).await;
    sp.check();
    assert_all_keys(&a, 1, 1000, "T6 endpoint a");
    assert_all_keys(&b, 1, 1000, "T6 endpoint b");
    let (delivered_a, repeated_a) = delivery_report(&a);
    let (delivered_b, repeated_b) = delivery_report(&b);
    eprintln!(
        "T6: 1000 write-once keys, endpoint a deliveries={delivered_a} (repeated \
         {repeated_a}), endpoint b deliveries={delivered_b} (repeated {repeated_b}), b's port \
         refused {} connections while it was down, last_error={err}",
        bprog.refusals()
    );
    // Both endpoints answered every key: `send_all` has no notion of one endpoint covering
    // for the other, so a rule is confirmed only when both of them have the whole set.
    assert_eq!(
        a.keys_received().len(),
        1000,
        "T6: endpoint a received {} distinct keys, not the 1000 the rule sent",
        a.keys_received().len()
    );
    assert_eq!(
        b.keys_received().len(),
        1000,
        "T6: endpoint b received {} distinct keys, not the 1000 the rule sent",
        b.keys_received().len()
    );
    assert_no_undelivered(&lazy);
    lazy.kill();
    sp.stop();
}

// ------------------------------------------------------------------- T7 target hung

/// T7 (the lazyview #265 mirror): the target accepts the connection, reads the request in full
/// and never answers. That is neither T1's dead port nor T2's late answer — `refuse` resets the
/// connect so the request is never read at all, and `delay` does answer, which is what
/// `late_answers` exists to refuse. A hang gives the engine nothing but its own per-request
/// budget on the target row (3 000 ms in `Db::target`), and the seed's claim is that this budget
/// bounds the damage and nothing beyond it: the sibling rule shares this child's runtime, its
/// binlog reader, its query pool and its status plane, so the neighbour's four flushes must each
/// reach their checkpoint (a status row moves only after its flush's fence has passed) while a
/// send of the stuck rule sits frozen at the mock, and `/status` must keep answering throughout.
///
/// The freeze is armed before the child starts, so every flush the stuck rule ever makes is a
/// hung one, and the seed gates on it firing (the mock's own record of the request, and `/status`
/// showing the rule's lane `firing`) before it claims anything about the overlap. Its requests
/// are the proof of that overlap: the mock records a request the moment it has read the head and
/// the whole body, and it answers none of them, so requests read before the neighbour's last wait
/// began with `delivery_count() == 0` and `late_answers() == 0` — two counters that only ever
/// grow — means the hung endpoint was holding live requests throughout the window in which the
/// sibling crossed its last checkpoint. The
/// sampler holds the stuck rule below its first checkpoint for the whole outage; `last_error`
/// must name the client's own timeout, because an outage that arrives as a connect refusal is a
/// different fault and a different bug. After `heal()` the backlog drains inside the bound, with
/// all 1 000 keys on both mocks and no key struck.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn t7_target_hung() {
    let root = need_db!();
    let db = Db::fresh(&root, "chaos_t7").await;
    chaos_shop(&db).await;
    let log = FaultLog::new();
    let hung = Mock::start().await;
    hung.set_fault_log(log.clone());
    hung.tag("t7-hung");
    let up = Mock::start().await;
    up.set_fault_log(log.clone());
    up.tag("t7-up");
    let host = server_addr(&root);
    let mainp = FaultProxy::start(&host, "main", Some(log.clone())).await;
    let binp = FaultProxy::start(&host, "binlog", Some(log.clone())).await;
    let qp = FaultProxy::start(&host, "query", Some(log.clone())).await;
    db.target("hung", "http", &hung.url(), None, "{}").await;
    db.target("free", "http", &up.url(), None, "{}").await;
    join_rule(&db, "stuck", "hung", "orders").await;
    join_rule(&db, "free", "free", "orders").await;
    // Armed while the child does not exist yet: the first send the stuck rule ever makes is a
    // frozen one. This is P1's freeze asked a different question — P1 SIGKILLs the child while a
    // send is held, this seed touches nothing and asks who else is still moving.
    hung.hold_after(0);
    let (dsn_main, dsn_bin, dsn_q) = (
        via(&root, mainp.addr(), &db.schema),
        via(&root, binp.addr(), &db.schema),
        via(&root, qp.addr(), &db.schema),
    );
    let mut lazy = Lazy::start(
        "t7_target_hung",
        &db,
        &proxy_env(&dsn_main, &dsn_bin, &dsn_q),
        Some(log.clone()),
    );
    ready_or_skip!(lazy, 60);
    let sp = Sampler::start(&db, log.clone());
    sp.add_proxy(&mainp);
    sp.add_proxy(&binp);
    sp.add_proxy(&qp);
    sp.add_log(&lazy.log_path);

    let mut cps: Vec<(String, u64)> = Vec::new();
    for phase in 0..4u32 {
        let (from, to) = (1 + phase * 250, (phase + 1) * 250);
        bulk_orders(&db, from, to).await;
        let cp = binlog_end(&db).await;
        db.tick().await;
        sp.add_phase(
            "stuck",
            &format!("phase {} (hung target)", phase + 1),
            cp.clone(),
            keyset(from, to),
            &hung,
        );
        sp.add_phase(
            "free",
            &format!("phase {} (sibling)", phase + 1),
            cp.clone(),
            keyset(from, to),
            &up,
        );
        cps.push(cp);
    }

    // Gate on the freeze itself before anything is claimed about it: the mock's own record of a
    // request whose head and whole body it read and will never answer. `hold_after(0)` is armed,
    // but an armed mode is not a fired one (T2's lesson).
    wait_for(
        Duration::from_secs(60),
        "T7: the hung target freezing a request of the stuck rule",
        || async {
            (log.count("hold_after fired") > 0 && !hung.requests().is_empty()).then_some(())
        },
    )
    .await;
    // The stuck rule's lane is holding that send: `/status` says it is firing, which is an
    // observed event rather than a sleep, and it is the state in which the seed now demands that
    // everyone else keep moving.
    wait_for(
        Duration::from_secs(60),
        "T7: the stuck rule's lane showing a send in flight",
        || async {
            let s = lazy.status().await;
            (s["rules"]["stuck"]["firing"] == true).then_some(())
        },
    )
    .await;
    // Sampled here, before the neighbour's wait: `Mock`'s delivery list only ever grows, so the
    // `delivery_count() == 0` asserted below says these requests were still unanswered at every
    // moment after this one — including the whole window in which the sibling fenced its four
    // flushes on and past `cps[3]`.
    let held = hung.requests().len();

    // The sibling rule on the answering target keeps advancing through the whole hang, and does
    // it past the last checkpoint: four flushes fenced and confirmed while the other rule had a
    // send frozen. Rules, lanes and targets never wait for each other.
    wait_row_past(&db, "free", &cps[3], 30).await;
    // The stuck rule is *visibly* stuck (an observed condition, then the heal): keys it has read
    // and cannot confirm, and the fault named as the client's own budget rather than as a
    // refusal — a hang that showed up as `refused to connect` would be T1 again, and would prove
    // nothing about the timeout.
    wait_pending(&lazy, "stuck", 30).await;
    let err = wait_rule_error(&db, "stuck", "no complete response within 3000 ms", 60).await;
    let (f, p, _, _) = db.status("stuck").await.expect("stuck rule row");
    assert!(
        (f.clone(), p) < cps[0],
        "the stuck rule reached {f}:{p} while its first checkpoint {}:{} is unmet: an endpoint \
         that answered nothing was credited with a delivery",
        cps[0].0,
        cps[0].1
    );

    // The overlap, which is the whole seed: a request the hung endpoint read in full before the
    // neighbour's last wait began, and none of the endpoint's requests ever answered (below,
    // where both counters are pinned at zero), so the neighbour fenced and advanced while an
    // endpoint of this child was holding a request it would never complete.
    assert!(
        held >= 1,
        "the hung target held no request while the sibling advanced: the seed proved only that a \
         rule with nothing in flight stays out of everyone's way"
    );
    assert_eq!(
        hung.delivery_count(),
        0,
        "a hung target delivered before the heal: nothing may arrive from a request that was \
         never answered"
    );
    assert_eq!(
        hung.late_answers(),
        0,
        "the hung target answered after the engine had gone: an answer of that kind is a fault \
         event, never a delivery (design §1 P4)"
    );
    // The status plane kept answering the whole way (every wait above went through it), and the
    // pool came through: a hung endpoint costs one lane, not the child.
    let s = lazy.status().await;
    assert!(
        s["rules"]["free"].is_object() && s["rules"]["stuck"].is_object(),
        "/status must keep naming both rules while one target hangs: {s}"
    );
    sp.check();
    log.add(format!(
        "hang observed: {held} requests read and none answered, stuck pinned at {f}:{p}, healing \
         the target"
    ));

    hung.heal();
    // Drain bound: the retry backoff is capped at 800 ms here and every frozen attempt had to run
    // out its 3 000 ms budget first, so the backlog starts moving a timeout after the heal.
    drain(&sp, &lazy, &db, "stuck", cps[3].clone(), 120).await;
    sp.check();

    assert_all_keys(&hung, 1, 1000, "T7 hung target");
    assert_all_keys(&up, 1, 1000, "T7 sibling");
    let (delivered_hung, repeated_hung) = delivery_report(&hung);
    let (delivered_up, repeated_up) = delivery_report(&up);
    eprintln!(
        "T7: 1000 write-once keys per rule, the hung endpoint froze {held} request(s) and \
         answered none of them while the sibling fenced its way to {}:{}, then delivered \
         {delivered_hung} after the heal (repeated {repeated_hung}); sibling \
         deliveries={delivered_up} (repeated {repeated_up}), held firings={}, \
         last_error={err}",
        cps[3].0,
        cps[3].1,
        log.count("hold_after fired"),
    );
    assert_no_undelivered(&lazy);
    lazy.kill();
    sp.stop();
}

// --------------------------------------------------------------------------- P1 process

/// P1 (design §2): the mock answers nothing (accept-and-freeze) so the phase-2 flush can never
/// complete; when `/status` shows `firing == true` (the lane holding the flush — an event, not
/// a sleep) the child takes a SIGKILL. The second child logs `starting from the saved
/// positions` at exactly the pair the killed engine persisted LAST — read off the status table
/// AFTER the kill, once the dead child's instance lock is gone, because the saved pair is still
/// moving up to the signal (#314) — and delivers every key: the keys of the unconfirmed
/// flush were re-read and re-sent (their earlier frozen answer never counted as a delivery),
/// the position stayed below the in-flight checkpoint all along, and no key was struck.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn p1_sigkill_mid_flush() {
    let root = need_db!();
    let db = Db::fresh(&root, "chaos_p1").await;
    chaos_shop(&db).await;
    let log = FaultLog::new();
    let mock = Mock::start().await;
    mock.set_fault_log(log.clone());
    mock.tag("p1-hook");
    let host = server_addr(&root);
    let mainp = FaultProxy::start(&host, "main", Some(log.clone())).await;
    let binp = FaultProxy::start(&host, "binlog", Some(log.clone())).await;
    let qp = FaultProxy::start(&host, "query", Some(log.clone())).await;
    db.target("hook", "http", &mock.url(), None, "{}").await;
    join_rule(&db, "o", "hook", "orders").await;
    let (dsn_main, dsn_bin, dsn_q) = (
        via(&root, mainp.addr(), &db.schema),
        via(&root, binp.addr(), &db.schema),
        via(&root, qp.addr(), &db.schema),
    );
    let mut lazy1 = Lazy::start(
        "p1_sigkill_mid_flush",
        &db,
        &proxy_env(&dsn_main, &dsn_bin, &dsn_q),
        Some(log.clone()),
    );
    ready_or_skip!(lazy1, 60);
    let sp = Sampler::start(&db, log.clone());
    sp.add_proxy(&mainp);
    sp.add_proxy(&binp);
    sp.add_proxy(&qp);
    sp.add_log(&lazy1.log_path);

    // Phase 1 completes cleanly and its confirmation is *persisted* before the fault: the
    // restarted child must resume from that row (the drain asserts row >= cp1).
    bulk_orders(&db, 1, 200).await;
    let cp1 = binlog_end(&db).await;
    db.tick().await;
    sp.add_phase("o", "phase 1", cp1.clone(), keyset(1, 200), &mock);
    drain(&sp, &lazy1, &db, "o", cp1.clone(), 60).await;

    // The mid-flush anchor: every next request is accepted and never answered.
    mock.hold_after(0);
    bulk_orders(&db, 201, 600).await;
    let cp2 = binlog_end(&db).await;
    db.tick().await;
    sp.add_phase("o", "phase 2", cp2.clone(), keyset(201, 600), &mock);
    // The kill point is an *observed* event, not a sleep: the mock has taken the phase-2
    // flush and frozen it (`hold_after(0)` answers nothing), which is exactly the mid-flush
    // state this seed is about. The row the child has persisted is still phase 1's.
    wait_for(
        Duration::from_secs(60),
        "the phase-2 flush to reach the target and be held",
        || async { log.has("hold_after fired").then_some(()) },
    )
    .await;
    let (pf, pp, _, _) = db.status("o").await.expect("status row");
    assert!(
        (pf.clone(), pp) >= cp1,
        "phase 1 was not confirmed before the kill ({pf}:{pp} < {}:{})",
        cp1.0,
        cp1.1
    );
    assert!(
        (pf.clone(), pp) < cp2,
        "the in-flight flush was confirmed although its expect was never met"
    );
    // The other half of what a restart reads. `choose_start` resumes at the MINIMUM of the
    // instance row and every rule row (src/engine.rs, `choose_start`), so the child's start is not
    // the rule row on its own: the first MariaDB run of this seed had the instance row still at
    // mysql-bin.000002:10222 while rule `o` had been confirmed at 29536, and the restarted child
    // legitimately started at the older of the two (evidence/proof-mar2.log).
    //
    // What is read here is the LOWER BOUND on the boot's resume point, not the expectation
    // (#314, MariaDB 10.11, 2026-12-09, in a worker's `make test-chaos-all`): the
    // boot has to match what the killed engine persisted LAST, and while the child is alive that
    // is still moving. The instance row is not written by the flush — `Engine::persist` writes it
    // with the position the READER reported, on the status tick (src/engine.rs, the
    // `INSTANCE_ROW` write; the suite runs the child at `LAZYWF_STATUS_MS=200`) — so a save that
    // lands in the milliseconds between this read and the SIGKILL below leaves the boot owing the
    // NEWER pair, and a seed that compared the boot against this snapshot failed a run in which
    // the product did the right thing (the child log of that run: the killed instance's lock still
    // held 253 ms into the next boot, so the engine was alive and saving right up to the signal).
    // The pair to match is therefore read again AFTER the kill, below. What stays here is the claim
    // the kill must not break: while the flush is held, neither row moves backwards.
    let (sf, spos) = instance_row(&db)
        .await
        .expect("instance row before the kill");
    sleep_ms(300).await;
    let (pf2, pp2, _, _) = db.status("o").await.expect("status row, second read");
    let (sf2, spos2) = instance_row(&db).await.expect("instance row, second read");
    assert!(
        (sf.as_str(), spos) <= (sf2.as_str(), spos2) && (pf.as_str(), pp) <= (pf2.as_str(), pp2),
        "a saved row went backwards while the child was held mid-flush: instance {sf}:{spos} -> \
         {sf2}:{spos2}, rule {pf}:{pp} -> {pf2}:{pp2} — nothing was confirmed in between, so \
         neither row may move back"
    );
    let (pf, pp) = (pf2, pp2);
    let (sf, spos) = (sf2, spos2);
    let (bf, bpos) = if (sf.as_str(), spos) <= (pf.as_str(), pp) {
        (sf.clone(), spos)
    } else {
        (pf.clone(), pp)
    };
    sp.check();
    log.add(format!(
        "killing child 1 at {pf}:{pp} (in-flight flush, expect unmet); the boot owes the pair this \
         child persists last, read after the kill, and never less than the {bf}:{bpos} of now"
    ));
    lazy1.kill();
    // The pair the killed engine left behind, read from a child that cannot write any more. A
    // SIGKILL stops the process, not its SESSION: until the server has finished closing the dead
    // connection, a status write that was already on the wire can still land, so the two rows are
    // final only once the instance lock is free — and that lock is the observable for exactly this
    // moment (`GET_LOCK` on the child's control connection, dropped with the session, src/lock.rs).
    // Waiting for it, rather than reading the rows at once, is what tells the last pair from the
    // second-to-last one — the difference this seed flaked on.
    let lock_at = Instant::now();
    wait_for_instance_lock_free(&db, "p1_sigkill_mid_flush").await;
    let lock_held_for = lock_at.elapsed();
    let (lf, lpos) = instance_row(&db)
        .await
        .expect("instance row after the kill");
    let (rf, rpos, _, _) = db.status("o").await.expect("rule row after the kill");
    // The pair `choose_start` takes on the next boot: the minimum of the two saved rows.
    let (ef, ep) = if (lf.as_str(), lpos) <= (rf.as_str(), rpos) {
        (lf.clone(), lpos)
    } else {
        (rf.clone(), rpos)
    };
    // The kill excuses nothing about the rows themselves: neither moves backwards, and the flush
    // whose expect was never met stays unconfirmed — a rule row at or past its checkpoint would be
    // a position past unmarked keys, the thing the sampler exists to refuse.
    assert!(
        (lf.as_str(), lpos) >= (sf.as_str(), spos) && (rf.as_str(), rpos) >= (pf.as_str(), pp),
        "a saved row went backwards across the SIGKILL: instance {sf}:{spos} -> {lf}:{lpos}, rule \
         {pf}:{pp} -> {rf}:{rpos} — a killed child writes nothing, so neither row may move back"
    );
    assert!(
        (rf.as_str(), rpos) < (cp2.0.as_str(), cp2.1),
        "the held flush was confirmed after all: the rule row reads {rf}:{rpos} after the kill, at \
         or past the checkpoint {}:{} of the flush the mock never answered",
        cp2.0,
        cp2.1
    );
    // Heal the target before the restart: the re-sent flush must be answerable. The kill and
    // the heal are fault events, so a legitimate duplicate inside this window is counted.
    mock.heal();
    let mut lazy2 = Lazy::start(
        "p1_sigkill_mid_flush",
        &db,
        &proxy_env(&dsn_main, &dsn_bin, &dsn_q),
        Some(log.clone()),
    );
    ready_or_skip!(lazy2, 60);
    sp.add_log(&lazy2.log_path);
    drain(&sp, &lazy2, &db, "o", cp2.clone(), 75).await;
    sp.check();

    // P6: the restart resumes from the saved rows, so positions never go backwards (monotonicity
    // itself is the sampler's claim; this is the one place the resume point is read directly). The
    // row it has to match is the pair the killed engine wrote LAST, which is what the reads above
    // took once the child's session was closed; the pre-kill pair is the floor, not the target.
    let starts = lazy2.log_lines_matching("starting from the saved positions");
    assert!(
        !starts.is_empty(),
        "the restarted child logged no saved-position start in {:?}",
        lazy2.log_path
    );
    let line = starts.last().unwrap().clone();
    let v: serde_json::Value = serde_json::from_str(&line).expect("json log line");
    assert_eq!(
        v["fields"]["position"].as_str(),
        Some(format!("{ef}:{ep}").as_str()),
        "the restarted child did not start at the pair the killed engine persisted last: with its \
         session closed the instance row reads {lf}:{lpos} and the rule row {rf}:{rpos}, so \
         `choose_start` had to resume at the minimum {ef}:{ep} (re-reading the range the newer row \
         already covers is what that row's `skip_until` skips)"
    );
    let (vf, vpos) = parse_pos(v["fields"]["position"].as_str().unwrap_or_default())
        .unwrap_or_else(|| panic!("the resume line names no position: {line}"));
    assert!(
        (vf.as_str(), vpos) >= (bf.as_str(), bpos),
        "the restarted child resumed from behind the pair the child had already persisted while it \
         was alive: it stood at {bf}:{bpos} before the kill and the boot starts at {vf}:{vpos} — \
         the resume may sit below that pair by nothing, the rows do not move backwards"
    );

    assert_all_keys(&mock, 1, 600, "P1");
    eprintln!(
        "P1: {} deliveries for 600 write-once keys (the killed flush's earlier answer was \
         frozen, never delivered); the killed child's instance lock stayed held for {:?} after \
         the SIGKILL, and the boot resumed at the last saved pair {ef}:{ep} (the pair read before \
         the kill was {bf}:{bpos})",
        mock.delivery_count(),
        lock_held_for,
    );
    assert_no_undelivered(&lazy1);
    assert_no_undelivered(&lazy2);
    lazy2.kill();
    sp.stop();
}

// ------------------------------------------------------------------- source class, PR 2

/// The stream's silence-detection floor, `max(3 × LAZYWF_HEARTBEAT_MS, 15 s)` in `src/engine.rs`
/// with the suite's `LAZYWF_HEARTBEAT_MS=1000`: **15 s**. Design §6 budgets it into the bounds
/// instead of hoping it away, so every deadline below that has to cover a dead stream carries it
/// explicitly (the drain bound of a stall seed is `60 s + SILENCE_FLOOR`), and no assertion here
/// ever reads "after X seconds" — the seeds wait for the engine's own observable responses.
const SILENCE_FLOOR: Duration = Duration::from_secs(15);

/// One bulk statement of `items` rows, as the design loads the big-transaction seed. The row
/// shape is fixed (`name` is padded to a stable width) so the byte calibration means something.
async fn bulk_items(db: &Db, from: u32, to: u32) {
    let rows: Vec<String> = (from..=to)
        .map(|i| format!("({i}, {}, 'item-{i:07}', 1)", i % 1000))
        .collect();
    db.exec(&format!("INSERT INTO items VALUES {}", rows.join(",")))
        .await;
}

/// The proxy's connection-accept instants, for a timing claim measured at the wire rather than
/// guessed from the clock.
async fn accept_gaps(p: &FaultProxy, from: u64) -> Vec<Duration> {
    let marks = p.accept_marks(from);
    marks.windows(2).map(|w| w[1] - w[0]).collect()
}

/// A suffix unique per run and process, for an XA xid that cannot collide with another tenant of
/// the shared server or with an earlier run of this seed.
fn rand_suffix() -> String {
    use std::hash::{BuildHasher, Hasher};
    static SEQ: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    let mut h = std::collections::hash_map::RandomState::new().build_hasher();
    h.write_u128(
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_nanos())
            .unwrap_or(0),
    );
    h.write_u64(u64::from(std::process::id()));
    h.write_u64(SEQ.fetch_add(1, std::sync::atomic::Ordering::Relaxed));
    format!("{:08x}", h.finish() & 0xffff_ffff)
}

/// The boundary a rule must not pass while the `skip`-th group after `from` that writes `table`
/// is unconfirmed: the position *before* that group, read back from the binlog. A
/// [`binlog_end`] snapshot taken around the write cannot serve as this bound — the suite runs two
/// threads against one server, so another session's commit can land between the snapshot and the
/// group, and a position that reaches it is perfectly legitimate. Walking by what *closes* a group
/// (`Xid`/`XA_prepare`/a `Query` that is not `BEGIN`, identical on both servers, the same
/// convention `XaPin` uses) and stopping at the `skip`-th `Table_map` of this schema's `table`
/// gives the group's own start, which is what a half-read group must never be confirmed past.
async fn rows_group_start(
    db: &Db,
    from: &(String, u64),
    table: &str,
    skip: usize,
) -> (String, u64) {
    // How the two servers print a Table_map's target differs in punctuation only (MySQL writes
    // ``Table_map: `db`.`t` mapped to table 1147``, MariaDB without the backquotes), so the needle
    // is compared with backquotes removed and both the parenthesised and the bare spelling accepted
    // — the same reading e2e's `table_info` uses, made spelling-agnostic so that a version
    // difference can never turn into "the write is not in the binlog" and accuse the engine.
    let paren = format!("({}.{})", db.schema, table).to_uppercase();
    let bare = format!("{}.{}", db.schema, table).to_uppercase();
    let mut c = db.conn().await;
    let rows: Vec<mysql_async::Row> = c
        .query(format!(
            "SHOW BINLOG EVENTS IN '{}' FROM {} LIMIT 40000",
            from.0.replace('\'', "''"),
            from.1
        ))
        .await
        .unwrap_or_else(|e| panic!("SHOW BINLOG EVENTS from {from:?} for the {table} group: {e}"));
    quit(c).await;
    let mut group = from.1;
    let mut seen = 0usize;
    // For the panic message: what the Table_map lines *do* say, so a needle that stopped matching
    // names the format instead of only accusing the write of being absent.
    let mut others: Vec<String> = Vec::new();
    for row in rows {
        let kind: String = row.get(2).expect("Event_type");
        let info: String = row.get(5).unwrap_or_default();
        let up = info.to_uppercase();
        let norm = info.replace('`', "").to_uppercase();
        if kind == "Table_map" {
            if norm.contains(&paren) || norm.contains(&bare) {
                if seen == skip {
                    return (from.0.clone(), group);
                }
                seen += 1;
            }
            if others.len() < 4 {
                others.push(clip(&info, 90));
            }
        }
        if kind == "Xid"
            || kind.eq_ignore_ascii_case("XA_prepare")
            || (kind == "Query" && !up.starts_with("BEGIN"))
        {
            group = row.get(4).expect("End_log_pos");
        }
    }
    panic!(
        "no group writing {}.{} ({} Table_map groups of it after {from:?}, looking for #{skip}) \
         in {}: the write the seed is waiting for is not in the binlog at all. The Table_map lines \
         there do say: {others:?}",
        db.schema, table, seen, from.0
    );
}

/// A string clipped to `n` chars, for a panic message that has to quote without flooding.
fn clip(s: &str, n: usize) -> String {
    let t: String = s.chars().take(n).collect();
    if s.chars().count() > n {
        format!("{t}…")
    } else {
        t
    }
}

/// The server's own clock, so a status row can be asked whether it was written after a moment
/// without comparing two machines (e2e's `server_now`, same reason).
async fn server_now(db: &Db) -> String {
    let mut c = db.conn().await;
    let row: mysql_async::Row = c
        .query_first("SELECT DATE_FORMAT(CURRENT_TIMESTAMP(3), '%Y-%m-%d %H:%i:%s.%f')")
        .await
        .unwrap()
        .expect("CURRENT_TIMESTAMP");
    quit(c).await;
    row.get::<String, _>(0).unwrap()
}

/// `(file, pos, reset_state, last_error)` of a rule's status row *written after* `written_after`
/// (the server's clock): a floor read that could be answered by a row left over from an earlier
/// persist would prove nothing.
async fn fresh_row(
    db: &Db,
    rule: &str,
    written_after: &str,
) -> Option<(String, u64, String, Option<String>)> {
    let mut c = db.conn().await;
    let r = c
        .exec_first(
            "SELECT binlog_file, binlog_pos, reset_state, last_error FROM lazy_wire_fire_status \
             WHERE rule = ? AND updated_at > ?",
            (rule, written_after),
        )
        .await
        .unwrap();
    quit(c).await;
    r
}

/// The keys of one flush body (`{{join keys ","}}`), as the mock saw them.
fn body_keys(mock: &Mock) -> BTreeSet<String> {
    mock.requests()
        .iter()
        .flat_map(|r| {
            r.body
                .split(',')
                .map(|k| k.trim().to_string())
                .filter(|k| !k.is_empty())
        })
        .collect()
}

/// The stream's own fault vocabulary: what the engine says when the dump connection died or
/// could not be opened, and the backoff it announced before the next attempt. Gating a fault
/// transition on these lines is what makes "the engine noticed" an observed event.
const STREAM_FAULT_PATTERNS: [&str; 5] = [
    "binlog connect failed",
    "the server closed the binlog stream",
    "binlog stream error",
    "no binlog event or heartbeat",
    "binlog dump at",
];

fn stream_fault_lines(lazy: &Lazy) -> Vec<String> {
    let mut out: Vec<String> = lazy
        .log_text()
        .lines()
        .filter(|l| STREAM_FAULT_PATTERNS.iter().any(|p| l.contains(p)))
        .map(String::from)
        .collect();
    out.sort();
    out.dedup();
    out
}

/// How many such lines the child has logged, duplicates included: the deduplicated list above
/// is for reading a failure, this is for gating on "another one appeared after the fault I just
/// injected" (two identical lines are one line to a human and two reconnects to the engine).
fn stream_fault_count(lazy: &Lazy) -> usize {
    lazy.log_text()
        .lines()
        .filter(|l| STREAM_FAULT_PATTERNS.iter().any(|p| l.contains(p)))
        .count()
}

/// The `retrying in <dur>` of the engine's own reconnect message, in seconds (`None`: a line
/// that announces no wait). The child logs JSON, so the token ends at a quote or a brace, and
/// `Duration`'s Debug form is `500ms` / `1s` / `2.5s`.
fn announced_backoff_secs(line: &str) -> Option<f64> {
    let rest = line.split_once("retrying in ")?.1;
    let tok: String = rest
        .chars()
        .take_while(|c| c.is_ascii_alphanumeric() || *c == '.')
        .collect();
    if let Some(ms) = tok.strip_suffix("ms") {
        ms.parse::<f64>().ok().map(|v| v / 1000.0)
    } else if let Some(s) = tok.strip_suffix('s') {
        s.parse::<f64>().ok()
    } else {
        None
    }
}

/// Every reconnect wait the engine announced for a dump connection it could not open, in order:
/// one line per failed attempt, which is what a storm's spacing is counted from.
fn announced_backoffs(lazy: &Lazy) -> Vec<f64> {
    lazy.log_text()
        .lines()
        .filter(|l| l.contains("binlog connect failed"))
        .filter_map(announced_backoff_secs)
        .collect()
}

/// S2 (design §2): the dump port accepts and relays nothing, in either direction, so the
/// server's heartbeats die with the connection. 200 orders are committed while it is deaf.
///
/// Properties, each with the assertion that says it:
/// * the engine's OWN silence watchdog (`max(3×heartbeat, 15 s)`, `src/engine.rs`) fires while
///   the stall still holds — `wait_for` on the child's `no binlog event or heartbeat` line, whose
///   message must carry the 15 s floor;
/// * the heal is not what resumed it — the engine's next dump connection arrives at the proxy
///   *while `stat().mode` is still `stall`* (`FaultProxy::wait` on both);
/// * nothing is confirmed while stalled — the status row is exactly where it was when the stall
///   was armed and is below the checkpoint of the phase written during the outage (P2, asserted
///   by the sampler continuously and by the seed here);
/// * the outage is transient — zero `lazywf::undelivered` lines for it (P5);
/// * the backlog drains within the design's bound after the heal: `60 s + SILENCE_FLOOR`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn s2_source_stall() {
    let root = need_db!();
    let db = Db::fresh(&root, "chaos_s2").await;
    chaos_shop(&db).await;
    let log = FaultLog::new();
    let mock = Mock::start().await;
    mock.set_fault_log(log.clone());
    mock.tag("s2-hook");
    let host = server_addr(&root);
    let mainp = FaultProxy::start(&host, "main", Some(log.clone())).await;
    let binp = FaultProxy::start(&host, "binlog", Some(log.clone())).await;
    let qp = FaultProxy::start(&host, "query", Some(log.clone())).await;
    db.target("hook", "http", &mock.url(), None, "{}").await;
    join_rule(&db, "o", "hook", "orders").await;
    let (dsn_main, dsn_bin, dsn_q) = (
        via(&root, mainp.addr(), &db.schema),
        via(&root, binp.addr(), &db.schema),
        via(&root, qp.addr(), &db.schema),
    );
    let mut probe_env: Vec<(&str, &str)> = proxy_env(&dsn_main, &dsn_bin, &dsn_q).to_vec();
    if std::env::var("LWF_PROBE").is_ok() {
        probe_env.push(("RUST_LOG", "debug"));
    }
    let mut lazy = Lazy::start("s2_source_stall", &db, &probe_env, Some(log.clone()));
    ready_or_skip!(lazy, 60);
    let sp = Sampler::start(&db, log.clone());
    sp.add_proxy(&mainp);
    sp.add_proxy(&binp);
    sp.add_proxy(&qp);
    sp.add_log(&lazy.log_path);

    // Phase 1 flows cleanly first, so the stall is what stops phase 2 and not a slow start.
    bulk_orders(&db, 1, 200).await;
    let cp1 = binlog_end(&db).await;
    db.tick().await;
    sp.add_phase("o", "phase 1", cp1.clone(), keyset(1, 200), &mock);
    drain(&sp, &lazy, &db, "o", cp1.clone(), 60).await;

    // The fault: the dump port holds connections open and relays nothing at all.
    let conns = binp.conns();
    let (pinned_f, pinned_p, _, _) = db.status("o").await.expect("row after phase 1");
    let server_before = binlog_end(&db).await;
    binp.stall(true);
    // The two references for "nothing moved while deaf", both taken AFTER arming: the engine's saved
    // position may still be settling phase 1 for a moment (bytes the proxy had already handed over
    // before the stall became real), so the position is reported rather than pinned, and what is
    // pinned is the proxy's own delivered counter — the only measurement that can say "the engine
    // was allowed to see nothing" without racing the engine's pipeline.
    let (ref_f, ref_p, _, _) = db
        .status("o")
        .await
        .expect("status row at the moment of arming");
    let delivered_at_arm = binp.delivered_s2c();
    log.add("phase 2 written while the dump role is stalled");

    // The outage's load: a phase whose commit the deaf stream cannot deliver.
    bulk_orders(&db, 201, 400).await;
    let cp2 = binlog_end(&db).await;
    db.tick().await;
    sp.add_phase(
        "o",
        "phase 2 (written during the stall)",
        cp2.clone(),
        keyset(201, 400),
        &mock,
    );
    let server_after = binlog_end(&db).await;

    // What the engine itself shows about the outage, sampled while it is on (the poll interval
    // is a poll interval, not a wait: every claim below keys on an event).
    let mut lag_max = 0u64;
    let mut stream_lag_max = 0u64;
    let t = Instant::now();
    while t.elapsed() < 3 * SILENCE_FLOOR / 4 {
        let s = lazy.status().await;
        lag_max = lag_max.max(s["rules"]["o"]["lag_ms"].as_u64().unwrap_or(0));
        stream_lag_max = stream_lag_max.max(s["stream_lag_ms"].as_u64().unwrap_or(0));
        sleep_ms(200).await;
    }

    // The outage was an outage, measured where the stall is actually implemented. The two halves
    // fail differently, so both are asserted:
    //
    // * the proxy handed the engine nothing between arming and here. This is the only one of the
    //   two that can be stated exactly. The engine's own saved position cannot be pinned to the
    //   byte: bytes the proxy had delivered a moment *before* arming are still in its
    //   read→flush→persist pipeline, and that pipeline does not freeze because the wire did — the
    //   first full-suite run of this assert failed with the position moving 82310 → 83720 while 0
    //   of 200 keys had leaked, which was the seed blaming the engine for its own race. The
    //   position is therefore reported (in the summary line), and the counter asserted here is the
    //   proxy's own, which counts only what the engine was allowed to see.
    // * not one key of the phase written *during* the stall has reached the target. This is the
    //   end-to-end version, and the one mutation M1 drives: revert the proxy's in-flight hold
    //   (`held_s2c` — the race MariaDB showed 0.7 s after arming, evidence/probe-s2-mariadb.log)
    //   and all 200 keys are at the mock while the stall is still armed, which used to leave this
    //   seed green while every claim below it was about a stream that had never been deaf.
    let phase2 = keyset(201, 400);
    let got2 = mock.keys_received();
    let leaked: Vec<&String> = phase2.iter().filter(|k| got2.contains(*k)).collect();
    let delivered_now = binp.delivered_s2c();
    assert_eq!(
        delivered_now,
        delivered_at_arm,
        "the proxy handed {} more server→client bytes to the engine while the dump port was \
         stalled ({} at arming, {delivered_now} now): the stream was never deaf, so the watchdog, \
         the reconnect and the drain claimed below are about a stream that was still being fed — \
         and {} of the 200 phase-2 keys are already at the target",
        delivered_now - delivered_at_arm,
        delivered_at_arm,
        leaked.len()
    );
    assert!(
        leaked.is_empty(),
        "{} of the 200 keys written during the stall reached the target before the heal (first \
         few {:?}): the proxy relayed bytes through a stall it was told to hold, so the stream \
         was never deaf and the reconnect and drain claims below are about nothing",
        leaked.len(),
        &leaked[..leaked.len().min(5)]
    );

    // The engine's OWN watchdog, not the heal: the floor is 15 s here, so this wait is the
    // floor plus the slack of a loaded host (`wait_for` scales it).
    let line = wait_for(
        Duration::from_secs(40),
        "the engine's own stream-silence watchdog to fire",
        || async {
            lazy.log_lines_matching("no binlog event or heartbeat")
                .into_iter()
                .next()
        },
    )
    .await;
    let v: serde_json::Value = serde_json::from_str(&line).expect("json log line");
    let msg = v["fields"]["message"]
        .as_str()
        .unwrap_or_default()
        .to_string();
    assert!(
        msg.contains("15s"),
        "the silence watchdog did not wait the {SILENCE_FLOOR:?} floor \
         (max(3x heartbeat, 15 s) in src/engine.rs): {msg}"
    );
    // And it reconnects on its own initiative: a NEW dump connection shows up at the proxy while
    // the proxy is still stalling every byte of it. This is the assertion that the heal is not
    // what resumed the stream.
    binp.wait(
        |s| s.conns > conns && s.mode == "stall",
        "the engine's own reconnect attempt on the dump role, while the stall still holds",
    )
    .await;
    // The engine's own view of the dead stream while it waits for that connection.
    wait_for(
        Duration::from_secs(10),
        "/status to say the stream is not streaming",
        || async {
            let s = lazy.status().await;
            (!s["streaming"].as_bool().unwrap_or(true)).then_some(())
        },
    )
    .await;

    // Nothing was confirmed while the stream was deaf: the position is read twice, a status
    // period apart, and must not have moved (an engine that reads no events has nothing to
    // confirm), and it must not have gone backwards over the outage (P6).
    let (f1, p1, _, _) = db.status("o").await.expect("row during the stall");
    sleep_ms(600).await;
    let (f, p, _, _) = db
        .status("o")
        .await
        .expect("row during the stall, second read");
    assert_eq!(
        (f.clone(), p),
        (f1.clone(), p1),
        "P2: the rule position kept moving while the dump role was stalled: {f1}:{p1} and then \
         {f}:{p} — the stream could read nothing, so there was nothing to confirm"
    );
    assert!(
        (f.clone(), p) >= (pinned_f.clone(), pinned_p),
        "P6: the rule position went backwards over the outage: it is {f}:{p} and was \
         {pinned_f}:{pinned_p} when the stall was armed"
    );
    // The bound is the group's OWN start, read back from the binlog — not `cp2`, a snapshot of
    // where the *server* stood right after the write: this suite runs two threads on one server,
    // and another session's commit between the write and the snapshot makes such a snapshot
    // meaningless as a bound. A position at or below the group's start says the engine never
    // entered the group whose 200 keys the target has not seen.
    if std::env::var("LWF_PROBE").is_ok() {
        eprintln!(
            "PROBE row=({f}:{p}) pinned=({pinned_f}:{pinned_p}) cp1={cp1:?} cp2={cp2:?} \
             server_after={server_after:?} binp: mode={} conns={} bytes={} s2c={} cuts={}",
            binp.stat().mode,
            binp.conns(),
            binp.bytes(),
            binp.bytes_s2c(),
            binp.stat().byte_cuts
        );
        eprintln!("PROBE child log:\n{}", lazy.log_text());
    }
    let gp2 = rows_group_start(&db, &cp1, "orders", 0).await;
    assert!(
        (f.clone(), p) <= gp2,
        "P2: rule o reached {f}:{p} during the stall, past {}:{}, the start of the group that \
         carries keys 201..=400 (the server stood at {}:{} when the write was made): the dump \
         connection relayed nothing, so that group was never read, let alone delivered",
        gp2.0,
        gp2.1,
        cp2.0,
        cp2.1
    );
    // The outage left a backlog: the server is ahead of the deaf engine by (at least) the group it
    // never read. The first version of this line also required the backlog to have *grown* over the
    // outage, and that is not true in general: bytes the proxy handed over a moment *before*
    // arming are still in the engine's read→flush→persist pipeline and keep being confirmed after
    // the stall is armed, so the gap may shrink — MariaDB measured 22 055 -> 12 318 while the proxy
    // delivered nothing and 0 of 200 keys leaked (evidence/proof-mar3.log). What the outage does
    // guarantee is asserted above (the position never entered the unread group, no phase-2 key
    // reached the target, the proxy's delivered counter did not move) and here: at the end of the
    // outage the server is still ahead of the engine by the unread group's bytes.
    let behind_before = gap(&server_before, &(pinned_f.clone(), pinned_p));
    let behind_after = gap(&server_after, &(f.clone(), p));
    assert!(
        server_after > (f.clone(), p) && behind_after > 0,
        "the stall left no backlog: the server is at {}:{} while the engine is at {f}:{p} \
         ({behind_before} bytes behind at arming, {behind_after} now) — the phase-2 group begins \
         at {}:{}, so a stream that read nothing cannot have come past it",
        server_after.0,
        server_after.1,
        gp2.0,
        gp2.1
    );
    sp.check();
    log.add(format!(
        "stall proved (watchdog + engine's own reconnect) at {f}:{p}, healing the dump role"
    ));
    binp.heal();
    // P3's bound for a stall episode: the 60 s the engine gives one binlog connect plus the 15 s
    // silence floor (design §2/§6) — the healed attempt may have to wait out the connect that is
    // already in flight. `deadline` scales the allowance for the load of the box; the measured
    // time is reported next to the unscaled bound so the margin is visible in the log.
    let t0 = Instant::now();
    drain(
        &sp,
        &lazy,
        &db,
        "o",
        cp2.clone(),
        deadline(Duration::from_secs(75)).as_secs(),
    )
    .await;
    sp.check();
    let drained = t0.elapsed();

    // P1: every key of both phases is at the target, including the 200 the engine never saw
    // while the stall held. P4's hard edge (no duplicate without a fault event in between) is
    // the sampler's; the counts are reported.
    assert_all_keys(&mock, 1, 400, "S2");
    eprintln!(
        "S2: {} deliveries for 400 write-once keys; dump conns={} (>= one reconnect of the \
         engine's own); phase 2 drained in {drained:?} (the design's bound: 75 s = the 60 s a \
         binlog connect may take + the {SILENCE_FLOOR:?} silence floor); frozen during the stall \
         at {f}:{p} (armed at {pinned_f}:{pinned_p}, the unread group of keys 201..=400 starts at \
         {}:{}, the server stood at {}:{}); the proxy delivered {delivered_at_arm} server→client \
         bytes by arming and {delivered_now} by the end of the outage ({} of the 200 phase-2 keys \
         reached the target meanwhile), and the engine's own row was {ref_f}:{ref_p} at arming and \
         {f}:{p} at the end; the server stayed {behind_after} bytes ahead of the engine through the outage
          ({behind_before} at arming — the gap may shrink, see the assert above); sampled during
          the stall: max rule lag_ms={lag_max}, \
         max stream_lag_ms={stream_lag_max} (see report.md: on a stalled idle stream the engine's own \
         idle timer sets caught_up, so its lag reads 0 and the observable proof of the outage is \
         the watchdog line + streaming=false + the frozen position)",
        mock.delivery_count(),
        binp.conns(),
        gp2.0,
        gp2.1,
        server_after.0,
        server_after.1,
        leaked.len(),
    );
    assert_no_undelivered(&lazy);
    lazy.kill();
    sp.stop();
}

/// The distance between two positions of the same binlog file (the shared runner's server has
/// only this suite writing, so a file change during a seed is rare; `None` says so).
fn gap(a: &(String, u64), b: &(String, u64)) -> u64 {
    if a.0 == b.0 && a.1 >= b.1 {
        a.1 - b.1
    } else {
        u64::MAX
    }
}

/// S3 (design §2): every dump connection the proxy accepts is reset, six times, and then the
/// port is let through — 900 orders written across the storm.
///
/// Properties: all 900 keys arrive (P1), positions never regress (P6, the sampler), no
/// `lazywf::undelivered` line for the storm (P5), no duplicate outside a fault window (P4, the
/// sampler), and the engine's own reconnect backoff keeps the storm from spinning — measured, not
/// claimed: the proxy's accept timestamps give the spacing of the engine's attempts, and the
/// child's own `retrying in <backoff>` lines give the schedule it promised to keep.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn s3_source_flapping() {
    let root = need_db!();
    let db = Db::fresh(&root, "chaos_s3").await;
    chaos_shop(&db).await;
    let log = FaultLog::new();
    let mock = Mock::start().await;
    mock.set_fault_log(log.clone());
    mock.tag("s3-hook");
    let host = server_addr(&root);
    let mainp = FaultProxy::start(&host, "main", Some(log.clone())).await;
    let binp = FaultProxy::start(&host, "binlog", Some(log.clone())).await;
    let qp = FaultProxy::start(&host, "query", Some(log.clone())).await;
    db.target("hook", "http", &mock.url(), None, "{}").await;
    join_rule(&db, "o", "hook", "orders").await;
    let (dsn_main, dsn_bin, dsn_q) = (
        via(&root, mainp.addr(), &db.schema),
        via(&root, binp.addr(), &db.schema),
        via(&root, qp.addr(), &db.schema),
    );
    let mut lazy = Lazy::start(
        "s3_source_flapping",
        &db,
        &proxy_env(&dsn_main, &dsn_bin, &dsn_q),
        Some(log.clone()),
    );
    ready_or_skip!(lazy, 60);
    let sp = Sampler::start(&db, log.clone());
    sp.add_proxy(&mainp);
    sp.add_proxy(&binp);
    sp.add_proxy(&qp);
    sp.add_log(&lazy.log_path);
    // Wait for the stream to be up before the storm, so the first reset is a real cut of a live
    // connection and not an engine that had not connected yet.
    wait_for(
        Duration::from_secs(30),
        "the engine to be streaming before the storm starts",
        || async {
            lazy.status().await["streaming"]
                .as_bool()
                .unwrap_or(false)
                .then_some(())
        },
    )
    .await;

    let conns0 = binp.conns();
    binp.flap(6);
    log.add("the dump port is flapping: every accepted connection is reset, 6 times");

    // The design's load: 3 x 300 interleaved with the storm, gated on the proxy's own count of
    // reset connections (never on how long the storm has been going).
    let mut cps = Vec::new();
    for phase in 0..3u32 {
        let (from, to) = (1 + phase * 300, (phase + 1) * 300);
        bulk_orders(&db, from, to).await;
        let cp = binlog_end(&db).await;
        db.tick().await;
        sp.add_phase(
            "o",
            &format!("phase {}", phase + 1),
            cp.clone(),
            keyset(from, to),
            &mock,
        );
        cps.push(cp);
        let seen = phase as u64 * 2 + 2;
        binp.wait(
            move |s| s.flap_cuts >= seen,
            &format!("{seen} dump connections reset by the storm"),
        )
        .await;
    }
    // The storm ends by itself, on the proxy's count: six resets and the port live again.
    binp.wait(
        |s| s.flap_cuts == 6 && s.mode == "live",
        "the storm to be over: 6 reset connections and the port live again",
    )
    .await;
    drain(&sp, &lazy, &db, "o", cps[2].clone(), 90).await;
    sp.check();

    assert_all_keys(&mock, 1, 900, "S3");
    assert_no_undelivered(&lazy);

    // What was measured, and what it has to satisfy. (1) the storm was real: the proxy counted
    // exactly the design's six resets, and the engine tried to connect that many more times. The
    // two counters are asked for separately on purpose: `flap_cuts` says how many connects the
    // storm *claimed*, `flap_resets` says how many sockets were actually given an RST. Mutation M2
    // (the reset call removed, the counting left alone) left every connection to be closed by the
    // normal drop — a plain EOF, not the reset the seed injects — the engine reconnected from that
    // anyway, and S3 was green. So the claim "every accepted dump connection was reset" is only
    // backed by the counter taken where the reset is performed. What the peer's side of that is
    // remains the asserts below about the engine's own reconnects, its announced backoff ladder and
    // the 900 keys.
    let st = binp.stat();
    assert_eq!(
        st.flap_cuts, 6,
        "the flap reset {} connections, not the six the seed injects",
        st.flap_cuts
    );
    assert_eq!(
        st.flap_resets, 6,
        "the flap counted {} cuts but only reset {} connections: a storm that decrements its own \
         counter without touching the sockets is a number, not a fault, and nothing below this \
         line would have noticed",
        st.flap_cuts, st.flap_resets
    );
    assert!(
        st.conns >= conns0 + 6,
        "the engine made only {} dump connection attempts across a storm that reset six of them",
        st.conns - conns0
    );
    // (2) it did not spin: the engine announced a growing backoff, and it kept the promises it
    // made in those lines.
    let faults = stream_fault_lines(&lazy);
    let announced = announced_backoffs(&lazy);
    assert!(
        announced.len() >= 5,
        "the engine announced only {announced:?} reconnect waits across a storm that reset six \
         connections; the child's stream lines are:\n{}",
        faults.join("\n")
    );
    assert!(
        announced.iter().cloned().fold(0f64, f64::max) >= 1.0,
        "the reconnect backoff never reached a second during the storm (announced {announced:?}): \
         the engine was re-dialing instead of backing off"
    );
    let gaps = accept_gaps(&binp, conns0).await;
    let spin = gaps
        .iter()
        .skip(1)
        .filter(|g| **g < Duration::from_millis(300))
        .count();
    assert_eq!(
        spin,
        0,
        "the storm spun: {} of {} reconnect gaps were under 300 ms (all: {:?})",
        spin,
        gaps.len(),
        gaps.iter()
            .map(|g| g.as_millis() as u64)
            .collect::<Vec<_>>()
    );
    eprintln!(
        "S3: {} deliveries for 900 write-once keys; dump conns={} (+{} over the pre-storm {}), \
         proxy flap_cuts={}, reconnect waits announced by the engine={:?}, gaps between dump \
         connections (ms)={:?}",
        mock.delivery_count(),
        st.conns,
        st.conns - conns0,
        conns0,
        st.flap_cuts,
        announced,
        gaps.iter()
            .map(|g| g.as_millis() as u64)
            .collect::<Vec<_>>()
    );
    lazy.kill();
    sp.stop();
}

/// S4 (design §2): one `INSERT` of 50 000 `items` rows is one binlog group far bigger than the
/// MTU, and the dump connection is RST at about half of it (`cut_after_bytes`, calibrated by
/// measuring a 1 000-row group through the same connection and halving the extrapolation).
///
/// Properties: during the cut the rule position never passes the pre-INSERT checkpoint (P2 — the
/// group is a boundary, so a position past it would be a position *inside* the group), no key of
/// the group reaches the target before the re-read, and after the heal all 50 000 keys arrive —
/// each exactly once, which is the assertion that the re-read of the partial group was deduped
/// into one flush. The child's peak RSS is measured against a stated cap: a chaos test that eats
/// the box is not a pass.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn s4_source_cut_during_big_txn() {
    // The cap this seed is allowed to take: the child holds a 50 000-key dedup buffer plus the
    // rows of one group. Measured across the proof runs it sits far under this; the number is
    // reported with the run.
    const RSS_CAP_KIB: i64 = 512 * 1024;
    let root = need_db!();
    let db = Db::fresh(&root, "chaos_s4").await;
    chaos_shop(&db).await;
    let log = FaultLog::new();
    let mock = Mock::start().await;
    mock.set_fault_log(log.clone());
    mock.tag("s4-hook");
    let host = server_addr(&root);
    let mainp = FaultProxy::start(&host, "main", Some(log.clone())).await;
    let binp = FaultProxy::start(&host, "binlog", Some(log.clone())).await;
    let qp = FaultProxy::start(&host, "query", Some(log.clone())).await;
    db.target("hook", "http", &mock.url(), None, "{}").await;
    join_rule(&db, "i", "hook", "items").await;
    let (dsn_main, dsn_bin, dsn_q) = (
        via(&root, mainp.addr(), &db.schema),
        via(&root, binp.addr(), &db.schema),
        via(&root, qp.addr(), &db.schema),
    );
    // On the lane before the child's dump connection opens: the cut point is half of
    // `cut_after_bytes`, which is counted at the proxy, and at a proxy a neighbour's commit is
    // indistinguishable from this seed's own rows (see [`BINLOG_LANE`], #333).
    let _lane = binlog_lane("s4_source_cut_during_big_txn").await;
    let mut lazy = Lazy::start(
        "s4_source_cut_during_big_txn",
        &db,
        &proxy_env(&dsn_main, &dsn_bin, &dsn_q),
        Some(log.clone()),
    );
    ready_or_skip!(lazy, 60);
    let sp = Sampler::start(&db, log.clone());
    sp.add_proxy(&mainp);
    sp.add_proxy(&binp);
    sp.add_proxy(&qp);
    sp.add_log(&lazy.log_path);

    // Calibration, measured rather than assumed: a 1 000-row group of the same row shape goes
    // through the same dump connection, and the bytes it cost say what 50 000 rows will cost.
    // An idle window of its own is measured first so the server's own chatter is not counted as
    // the group's bytes.
    let idle_from = Instant::now();
    let b0 = binp.bytes_s2c();
    sleep_ms(2_000).await;
    let idle_rate = (binp.bytes_s2c() - b0) as f64 / idle_from.elapsed().as_secs_f64().max(0.5);
    let b1 = binp.bytes_s2c();
    let t1 = Instant::now();
    bulk_items(&db, 900_001, 901_000).await;
    db.tick().await;
    wait_for(
        Duration::from_secs(60),
        "the 1 000 calibration keys at the mock",
        || async {
            let got = mock.keys_received();
            (900_001..=901_000)
                .all(|i| got.contains(&i.to_string()))
                .then_some(())
        },
    )
    .await;
    let probe_bytes = (binp.bytes_s2c() - b1) as f64 - idle_rate * t1.elapsed().as_secs_f64();
    let per_row = probe_bytes / 1_000.0;
    let group_est = (per_row * 50_000.0) as u64;
    assert!(
        group_est > 100_000,
        "the calibration says a 50 000-row group is {group_est} bytes ({per_row:.1} per row): \
         the probe did not measure a real group, so the cut point would mean nothing"
    );
    let cut_at = group_est / 2;

    // The boundary the group begins at. The settle of the tool's own writes can reach it, so the
    // mid-cut claim below is "the position never passes it": a position past this line is a
    // position *inside* the group, and a transaction boundary is never inside a group (P2).
    db.tick().await;
    let cp0 = binlog_end(&db).await;
    let conns = binp.conns();
    binp.cut_after_bytes(cut_at);
    log.add(format!(
        "50 000-row items group written with the dump cut armed at {cut_at} bytes (group \
         estimated {group_est})"
    ));
    bulk_items(&db, 1, 50_000).await;
    // The group's own end is the phase checkpoint (PR 1's shape: the checkpoint of a phase is
    // the end of the group whose keys are pending — while they are unconfirmed the position may
    // not pass it, and the drain asserts it does).
    let cp_after = binlog_end(&db).await;
    db.tick().await;
    sp.add_phase(
        "i",
        "the 50 000-row group",
        cp_after.clone(),
        (1..=50_000).map(|i| i.to_string()).collect(),
        &mock,
    );

    // The cut is gated on the proxy's own report that it fired, and on the group's keys still
    // being unseen: together those two say the reset landed *inside* the group.
    binp.wait(
        |s| s.byte_cuts >= 1,
        &format!("the byte-bounded cut to fire (armed at {cut_at} bytes)"),
    )
    .await;
    let got = mock.keys_received();
    let leaked: Vec<u32> = (1..=50_000u32)
        .filter(|i| got.contains(&i.to_string()))
        .collect();
    assert!(
        leaked.is_empty(),
        "{} keys of the group (e.g. {:?}) were delivered although the dump connection was reset \
         after {} of the group's ~{group_est} bytes: the cut did not land inside the group",
        leaked.len(),
        leaked.iter().take(5).collect::<Vec<_>>(),
        cut_at
    );
    // The bound is the group's own start, read back from the binlog: `cp0` is only where the
    // server stood when the seed armed the cut, and the suite's other thread commits on the same
    // server between the two.
    let grp = rows_group_start(&db, &cp0, "items", 0).await;
    let (f, p, _, _) = db.status("i").await.expect("status row during the cut");
    assert!(
        (f.clone(), p) <= grp,
        "P2: rule i reached {f}:{p} during the cut, past {}:{}, the boundary the 50 000-row \
         group begins at (the server stood at {}:{} when the cut was armed): a position past a \
         group's start is a position inside the group, and the group was not read, let alone \
         delivered",
        grp.0,
        grp.1,
        cp0.0,
        cp0.1
    );
    sp.check();

    // Heal: the partial group is re-read from the boundary, and all 50 000 keys must arrive.
    binp.wait(
        |s| s.conns > conns,
        "the engine's reconnect to re-read the partial group from its boundary",
    )
    .await;
    log.add("healing the dump role: the group is re-read from the boundary");
    let bytes_at_heal = binp.bytes_s2c();
    binp.heal();
    drain(&sp, &lazy, &db, "i", cp_after.clone(), 90).await;
    sp.check();
    // What the dump connection carried after the heal command. Reported, not asserted: the cut is
    // a one-shot, so the engine may already have re-read the group before this instant, and the
    // figure also contains the stream's own heartbeats.
    let bytes_after_heal = binp.bytes_s2c() - bytes_at_heal;

    assert_all_keys(&mock, 1, 50_000, "S4");
    // The "once" of the design's row: the re-read of the partial group was deduped into one
    // flush, so no key of the group may appear in two deliveries.
    let mut seen: BTreeSet<String> = BTreeSet::new();
    let mut dup = 0usize;
    let mut flushes = 0usize;
    for (_, keys) in mock.deliveries() {
        let mine: Vec<String> = keys
            .iter()
            .filter(|k| k.parse::<u32>().is_ok_and(|i| (1..=50_000).contains(&i)))
            .cloned()
            .collect();
        if mine.is_empty() {
            continue;
        }
        flushes += 1;
        for k in mine {
            if !seen.insert(k) {
                dup += 1;
            }
        }
    }
    assert_eq!(
        dup, 0,
        "{dup} keys of the 50 000-row group were delivered twice: the re-read after the cut was \
         not deduped into one flush ({flushes} deliveries carried them)"
    );
    assert_eq!(
        seen.len(),
        50_000,
        "only {} of the 50 000 keys were delivered",
        seen.len()
    );
    // The cut point is the design's own claim ("RST at about half of the group"), so it is
    // checked against bytes the proxy counted, not against the estimate that armed it: the reset
    // landed after at least a third of the probed group had flowed (the group was inside its own
    // flow when the connection died) and before three quarters of it (the group cannot have been
    // read and confirmed already). `group_bytes` — what the re-read cost on the wire — is
    // reported with the run.
    let st = binp.stat();
    assert!(
        st.bytes_at_cut >= group_est / 3 && st.bytes_at_cut <= group_est * 3 / 4,
        "the cut fired {} bytes past its arming point, which is not inside the 50 000-row group \
         the calibration measured at ~{group_est} bytes ({per_row:.1} B/row over a \
         {probe_bytes:.0}-byte 1 000-row probe): the design's row says the reset lands at about \
         half of the group",
        st.bytes_at_cut,
    );
    let rss = lazy.peak_rss_kib();
    assert!(
        (0..RSS_CAP_KIB).contains(&rss),
        "the child's peak RSS was {rss} KiB, over the {RSS_CAP_KIB} KiB this seed allows a \
         50 000-key load (a chaos test that eats the box is not a pass)"
    );
    eprintln!(
        "S4: 50 000 keys in {flushes} deliveries (batch split), no key twice; the cut fired at \
         {} bytes past its arming point (armed at {cut_at}, the calibration says a 50 000-row \
         group is ~{group_est} bytes: {per_row:.1} B/row over a {probe_bytes:.0}-byte 1 000-row \
         probe); the group begins at {grp:?} (the arming snapshot was {cp0:?}); dump bytes after \
         the heal: {bytes_after_heal}; child peak RSS {rss} KiB of the {RSS_CAP_KIB} KiB allowed; \
         dump conns={}",
        st.bytes_at_cut,
        binp.conns()
    );
    assert_no_undelivered(&lazy);
    lazy.kill();
    sp.stop();
}

/// S5 (design §2): an XA that prepares before a plain transaction and commits after it, with the
/// dump cut between PREPARE and COMMIT — and, in the second round, the child SIGKILLed in that
/// window as well. Mirrors e2e's `xa_committed_after_a_later_transaction_keeps_its_floor_across_a_
/// restart` under fault.
///
/// Properties, each with the assertion that says it:
/// * a prepared-not-committed branch is invisible: no request and no delivery of the XA's key
///   before `XA COMMIT` is even issued (`Item::XaPrepare` keeps the marks waiting);
/// * the floor a restart needs is in the instance row (`resume_pos` counts `xa_pending`), so the
///   restarted child provably resumes at or below the XA's start — the row the *rule* holds is
///   above it, which is why this reads `rule = '*'` and not the rule's row;
/// * the floor at the XA's start holds on the rule's row while its keys are unflushed, read from
///   a row written *after* the refusal, with both keys already refused in one body (a row from a
///   stream that had not read the COMMIT yet would prove nothing — the trap e2e documents);
/// * after the COMMIT plus the heal both keys arrive, and duplicates only inside the fault
///   windows, which the sampler windows on the fault log.
///
/// Shared-server hygiene (design §4): an xid unique per run, an `XaGuard` that rolls back on
/// every path including a panic, and the suite-start `XA RECOVER` sweep, whose running and whose
/// result are asserted here.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn s5_source_cut_around_xa() {
    let root = need_db!();
    let db = Db::fresh(&root, "chaos_s5").await;
    chaos_shop(&db).await;
    let log = FaultLog::new();

    // Design §4: the sweep runs inside the runner's heavy-suite lock, before anything can leave
    // a branch prepared, and the server must be left with no leftover lwf_* branch of its own.
    let left = sweep_xa_once(&root, &log).await;
    assert!(
        sweep_ran(),
        "the suite-start XA RECOVER sweep never ran: a prepared branch abandoned here would pin \
         the shared server's binlog purge for every tenant"
    );
    assert!(
        left.is_empty(),
        "the XA sweep left prepared lwf_* transactions on the shared server: {left:?}"
    );

    let mock = Mock::start().await;
    mock.set_fault_log(log.clone());
    mock.tag("s5-hook");
    let host = server_addr(&root);
    let mainp = FaultProxy::start(&host, "main", Some(log.clone())).await;
    let binp = FaultProxy::start(&host, "binlog", Some(log.clone())).await;
    let qp = FaultProxy::start(&host, "query", Some(log.clone())).await;
    db.target("hook", "http", &mock.url(), None, "{}").await;
    join_rule(&db, "o", "hook", "orders").await;
    let (dsn_main, dsn_bin, dsn_q) = (
        via(&root, mainp.addr(), &db.schema),
        via(&root, binp.addr(), &db.schema),
        via(&root, qp.addr(), &db.schema),
    );
    let mut lazy = Lazy::start(
        "s5_source_cut_around_xa",
        &db,
        &proxy_env(&dsn_main, &dsn_bin, &dsn_q),
        Some(log.clone()),
    );
    ready_or_skip!(lazy, 60);
    let sp = Sampler::start(&db, log.clone());
    sp.add_proxy(&mainp);
    sp.add_proxy(&binp);
    sp.add_proxy(&qp);
    sp.add_log(&lazy.log_path);

    // Two rounds, one per fault in the design's row: the cut between PREPARE and COMMIT, then
    // the same window with the child SIGKILLed in it. Distinct keys per round (the XA's key and
    // 20 plain orders) keep the claims separable, and every transition is gated on an observed
    // event — the refusal counted at the mock, the proxy's counters, the engine's own stream
    // line, the restarted child's own start line — never on a sleep.
    let xid_seq = rand_suffix();
    let mut dead_logs: Vec<std::path::PathBuf> = Vec::new();
    for (idx, (round, kill)) in [("cut", false), ("cut + SIGKILL", true)]
        .into_iter()
        .enumerate()
    {
        let xa_key = 31 + idx as u32 * 30;
        let (plain_from, plain_to) = (xa_key + 1, xa_key + 20);
        let xid = format!("lwf_s5_{xid_seq}_{idx}");
        // Design §4: the xid is under the guard before `XA START`, so even a panic between the
        // two leaves no branch prepared on a server the other tenants share.
        let guard = XaGuard::new(&root, &xid, Some(log.clone()));
        let refused0 = log.count("=500 fired");

        // Nothing may be confirmed while keys are pending: every flush is refused, so the saved
        // position is the pinned floor alone (as in e2e's floor test). All of them refused means
        // no strikes — `STRIKES` drops a key refused while its action's others went through —
        // so P5's `lazywf::undelivered` stays a signal here and not noise.
        mock.respond_nth(200, 500);
        let xa_at = binlog_end(&db).await;
        let mut c = db.conn().await;
        for q in [
            format!("XA START '{xid}'"),
            format!("INSERT INTO orders VALUES ({xa_key}, 1, 'x', 1)"),
            format!("XA END '{xid}'"),
            format!("XA PREPARE '{xid}'"),
        ] {
            c.query_drop(&q)
                .await
                .unwrap_or_else(|e| panic!("{q} ({xid}): {e}"));
        }
        // The branch is now visible to the only reader the harness's sweep has. Asserting it shows up
        // here is what keeps `sweep_xa_once`'s detection half from being a line that never saw a
        // branch: at suite start there is nothing to find, so an empty list proves nothing about the
        // reader. (The *rollback* half cannot be pinned by a seed: leaving a branch no in-process
        // guard owns also blocks that schema's teardown, so the mutant that neuters the rollback
        // hangs instead of failing — it is demonstrated by hand instead, in
        // `evidence/xa-blocks-drop-*.log`, and reported that way in report.md §5.)
        let seen = xa_recover_lwf(&root).await;
        assert!(
            seen.iter().any(|x| x.name == xid || x.gtrid == xid),
            "round {round}: '{xid}' is prepared on the server but the sweep's own reader does not \
             list it (it sees {seen:?}) — a sweep that cannot see a branch cannot roll it back \
             either, so its `left.is_empty()` below would be aiming at nothing",
        );
        // A filler transaction of its own, so the plain group does not begin right after the
        // XA's (what e2e does, and why: a statement matching no rows writes no group at all).
        // Its key is drawn from the round, because a second `INSERT` of the same primary key
        // would be an error and write no group either.
        db.exec(&format!(
            "INSERT INTO order_tags VALUES ({}, 'filler')",
            xa_key + 1_000
        ))
        .await;
        let plain_at = binlog_end(&db).await;
        assert!(
            xa_at < plain_at,
            "the filler must move the position between the XA ({xa_at:?}) and the plain \
             transaction ({plain_at:?}): with no gap between them the floor proves nothing"
        );
        bulk_orders(&db, plain_from, plain_to).await;
        let after_plain = binlog_end(&db).await;
        db.tick().await;
        sp.add_phase(
            "o",
            &format!("round {round}: the 20 plain orders"),
            after_plain.clone(),
            keyset(plain_from, plain_to),
            &mock,
        );

        // Where the XA's group really starts, read back from the binlog: `xa_at` is only a lower
        // bound, because another commit of this run can land between the snapshot and `XA START`
        // (the same read-back e2e does for the same reason). `XaPin::read` is also the *only* way
        // to obtain a floor for the sampler, which is what scopes the P6 exemption to the XA case.
        let pin = XaPin::read(&db, &xa_at, &xid).await;
        let xa_start = pin.pos().clone();
        assert!(
            xa_at <= xa_start && xa_start <= after_plain,
            "the XA's group must begin between {xa_at:?} (taken before XA START) and \
             {after_plain:?} (taken after the plain transaction), got {xa_start:?}"
        );
        // The one thing P6 must not call a violation: when the engine reads this XA's COMMIT it
        // applies the marks it had held since PREPARE and pins them at the group's own start
        // (`apply(marks, &pos, &xa.start)` in src/engine.rs), so the saved position moves *back*
        // to exactly here. Declared as a floor, not waived: below it is still a violation (the
        // floor's own teeth are what h1 proves), the exemption ends when the key is delivered, and
        // every accepted regression is listed in `Sampler::backslides` and in this seed's summary.
        sp.allow_xa_pin(
            "o",
            &format!("round {round}"),
            &pin,
            [xa_key.to_string()].into_iter().collect(),
            &mock,
        );

        // The gate: the plain keys reached the target and were *refused* (a counted firing of
        // this round's `respond_nth`, not an earlier round's), so the engine genuinely holds
        // them unconfirmed. Nothing 2xx'd, or this is not a pending state.
        wait_for(
            Duration::from_secs(30),
            &format!("round {round}: the plain flush refused at the mock"),
            || async {
                let keys = body_keys(&mock);
                let got = mock.keys_received();
                (log.count("=500 fired") > refused0
                    && keys.contains(&plain_from.to_string())
                    && keys.contains(&plain_to.to_string())
                    && !got.contains(&plain_from.to_string()))
                .then_some(())
            },
        )
        .await;

        // Property 1 (design §2 S5): the prepared-not-committed branch is invisible. The marks
        // wait for the COMMIT (`Item::XaPrepare`, src/engine.rs), so neither a request nor a
        // delivery carries the XA's key before `XA COMMIT` has even been issued.
        assert!(
            !body_keys(&mock).contains(&xa_key.to_string()),
            "key {xa_key} of the prepared-not-committed XA '{xid}' reached the target before \
             XA COMMIT: its marks were applied at PREPARE"
        );
        assert!(
            !mock.keys_received().contains(&xa_key.to_string()),
            "key {xa_key} of the prepared XA '{xid}' was delivered before XA COMMIT"
        );

        // Property 2a — the floor a restart needs is already in the instance row: `resume_pos`
        // counts an open `xa_pending` (src/engine.rs), which is what lets a child killed in this
        // window resume at or below the XA's start instead of past its COMMIT.
        // Both rows are the engine's own persist output, and a first flush refused by the mock can
        // out-run the row that describes it: waiting for them is waiting for an observed event.
        let (pf, pp, _, _) = wait_for(
            Duration::from_secs(30),
            &format!("round {round}: the rule row to exist with the XA's keys pending"),
            || async { db.status("o").await },
        )
        .await;
        let (rf, rp) = wait_for(
            Duration::from_secs(30),
            &format!("round {round}: the instance row to exist with the XA's keys pending"),
            || async { instance_row(&db).await },
        )
        .await;
        assert!(
            (rf.clone(), rp) <= xa_start,
            "the instance row does not carry the XA's pin: it is at {rf}:{rp} while the XA's \
             group starts at {}:{}, so a restart would resume past its PREPARE and lose key \
             {xa_key} (the rule row was {pf}:{pp})",
            xa_start.0,
            xa_start.1
        );

        // The fault, in the window between PREPARE and COMMIT — gated on the engine *seeing* it
        // (a new line in its own stream-fault vocabulary), not on the proxy call returning.
        let faults0 = stream_fault_count(&lazy);
        binp.cut_all();
        log.add(format!(
            "round {round}: the dump role is cut between PREPARE and XA COMMIT"
        ));
        wait_for(
            Duration::from_secs(40),
            &format!("round {round}: the engine to see the dump connection die"),
            || async { (stream_fault_count(&lazy) > faults0).then_some(()) },
        )
        .await;
        if kill {
            log.add(format!(
                "round {round}: killing the child at rule {pf}:{pp} / instance {rf}:{rp} with \
                 the XA prepared"
            ));
            // SIGKILL of the child this harness spawned (the fault log names the pid); the
            // harness reaps it, so the process is provably gone when this returns.
            lazy.kill();
            dead_logs.push(lazy.log_path.clone());
        }
        // `XA COMMIT` with the source cut (and, in round 2, no child at all): the branch is
        // prepared in the server, so the commit lands and only the binlog can tell the engine.
        c.query_drop(format!("XA COMMIT '{xid}'"))
            .await
            .unwrap_or_else(|e| panic!("XA COMMIT {xid}: {e}"));
        guard.mark_finished();
        let commit_at = binlog_end(&db).await;
        db.tick().await;
        sp.add_phase(
            "o",
            &format!("round {round}: the XA's key"),
            commit_at.clone(),
            [xa_key.to_string()].into_iter().collect(),
            &mock,
        );
        quit(c).await;

        // What the restarted child said it resumed from, for the summary: a killed child wrote its
        // rows on its own cadence, so the relation between that row and the start is reported.
        let mut resumed_report = String::from("no restart in this round");
        if kill {
            // Property 2b (P6): the restarted child resumes at or below the XA's start — the
            // floor survived the SIGKILL, which is what makes the key findable again at all.
            lazy = Lazy::start(
                "s5_source_cut_around_xa",
                &db,
                &proxy_env(&dsn_main, &dsn_bin, &dsn_q),
                Some(log.clone()),
            );
            sp.add_log(&lazy.log_path);
            // Not `ready()` here: `/readyz` answers 200 only while the instance is active AND
            // streaming the binlog (src/health.rs:87), and the dump role is still cut — a child
            // that cannot open a dump connection is honestly not ready. What proves it is up is
            // its own start line, which is also exactly the evidence P6 needs; readiness is
            // required after the heal, when streaming is what it should be doing.
            let line = wait_for(
                Duration::from_secs(60),
                &format!(
                    "round {round}: the restarted child to report the positions it resumes from"
                ),
                || async {
                    lazy.log_lines_matching("starting from the saved positions")
                        .last()
                        .cloned()
                },
            )
            .await;
            let v: serde_json::Value = serde_json::from_str(&line).expect("json log line");
            let resumed = parse_pos(v["fields"]["position"].as_str().unwrap_or_default())
                .unwrap_or_else(|| panic!("unparsable start position in {line}"));
            // The property is the FLOOR, not the row: a child that comes back at or below the
            // branch's own start reads its PREPARE/COMMIT again, which is the only reason the key
            // can be found at all. The instance row is compared against nothing here — the killed
            // child wrote it on its own 200 ms cadence and may have moved it (and `resume_pos`
            // includes the XA pin, so the row a restart uses is legitimately the XA's start), so it
            // is reported, in the summary, as the position the child was last seen holding.
            assert!(
                (rf.clone(), rp) <= xa_start && resumed <= xa_start.clone(),
                "the restarted child resumed at {resumed:?}, past the XA's start {xa_start:?}: it \
                 would skip the branch's PREPARE/COMMIT and lose key {xa_key} (the instance row was \
                 {rf}:{rp} and the rule row {pf}:{pp} when they were last read)"
            );
            resumed_report = format!(
                "resumed at {resumed:?}, from the instance row {rf}:{rp} read before the kill"
            );
            log.add(format!(
                "round {round}: the restarted child resumed at {resumed:?}, at or below the \
                 XA's start"
            ));
        }

        // Heal the SOURCE only and keep the target refused: the engine can learn the COMMIT no
        // earlier than the heal, so the floor is asserted with BOTH keys in the buffer — the
        // trap e2e documents, where a row read before the XA's marks are applied holds only the
        // later key, whose origin is legitimately above the XA's start.
        let conns0 = binp.conns();
        log.add(format!(
            "round {round}: healing the dump role, so the XA's COMMIT is read across the cut"
        ));
        binp.heal();
        wait_for(
            Duration::from_secs(60),
            &format!("round {round}: the engine's reconnect after the heal"),
            || async { (binp.conns() > conns0).then_some(()) },
        )
        .await;
        // Healed, so streaming is what the child should be doing again: `/status` is what `drain`
        // polls, and a child that stays non-ready from here on (ready = active AND streaming,
        // src/health.rs:87) is a real failure rather than a fault the seed asked for.
        ready_or_skip!(lazy, 60);
        let refused1 = log.count("=500 fired");
        wait_for(
            Duration::from_secs(60),
            &format!("round {round}: the XA's key and the plain keys refused together at the mock"),
            || async {
                let keys = body_keys(&mock);
                (log.count("=500 fired") > refused1
                    && keys.contains(&xa_key.to_string())
                    && keys.contains(&plain_from.to_string())
                    && keys.contains(&plain_to.to_string()))
                .then_some(())
            },
        )
        .await;

        // Property 3 (P2): the floor at the XA's start holds while its keys are unflushed, read
        // from a row the engine wrote *after* that refusal (a stale row proves nothing).
        let since = server_now(&db).await;
        let (f, p, _, err) = wait_for(
            Duration::from_secs(45),
            &format!("round {round}: the refused flush in a status row written after it"),
            || async {
                fresh_row(&db, "o", &since)
                    .await
                    .filter(|(_, _, _, e)| e.as_deref().is_some_and(|e| e.contains("500")))
            },
        )
        .await;
        assert!(
            (f.clone(), p) <= xa_start,
            "the rule position climbed past the XA start while its keys are unflushed: saved \
             {f}:{p}, xa start {}:{} (last_error {err:?})",
            xa_start.0,
            xa_start.1
        );
        sp.check();

        // Heal the target: both keys must arrive — the XA's only through the COMMIT the engine
        // had to read across the cut (and, in round 2, across the kill and a restart).
        log.add(format!("round {round}: healing the target"));
        mock.heal();
        drain(&sp, &lazy, &db, "o", commit_at.clone(), 75).await;
        sp.check();
        assert_all_keys(&mock, plain_from, plain_to, &format!("S5 {round} plain"));
        assert!(
            mock.keys_received().contains(&xa_key.to_string()),
            "S5 {round}: key {xa_key} of the committed XA '{xid}' never reached the target \
             (floor {}:{}, the refused row was at {f}:{p}, kill={kill})",
            xa_start.0,
            xa_start.1
        );
        eprintln!(
            "S5 {round}: xid {xid} committed across a cut (kill={kill}); the XA's group starts at \
             {}:{}, the instance row held the floor at {rf}:{rp} and the refused rule row sat at \
             {f}:{p}; the restarted child {resumed_report}; keys {xa_key} + \
             {plain_from}..={plain_to} all at the mock, {} deliveries so far, {} refusals; P6 \
             regressions the sampler accepted as pins: {:?}",
            xa_start.0,
            xa_start.1,
            mock.delivery_count(),
            log.count("=500 fired"),
            sp.backslides(),
        );
    }
    // P5 across every child this seed ran, the killed one included: the outage was transient and
    // no key took a strike for it.
    assert_no_undelivered(&lazy);
    for path in &dead_logs {
        assert_no_undelivered_at(path);
    }
    lazy.kill();
    sp.stop();
}

// ---------------------------------------------------------------------- h1 harness self-test

/// Writes a position into a rule's own status row. Only a seed that tests the *harness* does this:
/// the engine has to be stopped first (h1 terminates its child), or it would simply write the row
/// back. Nothing else in the suite touches the status table by hand — every other seed's claims are
/// read from rows the engine wrote itself.
async fn forge_row(db: &Db, rule: &str, pos: &(String, u64)) {
    db.exec_params(
        "UPDATE lazy_wire_fire_status SET binlog_file = ?, binlog_pos = ? WHERE rule = ?",
        (pos.0.clone(), pos.1, rule),
    )
    .await;
}

/// `forge_row` with the `reset_state` column too. P2's one exemption reads exactly that column (the
/// engine's own `pending:` / `running:` words), so the seed that tests the exemption has to be able
/// to put words in the row — and to take them back out, which is the half of the test that proves
/// the exemption is not a way out of P2.
async fn forge_reset_state(db: &Db, rule: &str, state: &str) {
    db.exec_params(
        "UPDATE lazy_wire_fire_status SET reset_state = ? WHERE rule = ?",
        (state.to_string(), rule),
    )
    .await;
}

/// `forge_row` and `forge_reset_state` in ONE statement, which is what forging P2's exemption
/// requires: two statements leave a window where the row stands at the checkpoint with the walk's
/// words not in it yet, and the sampler reads exactly that window as the case it must refuse — a
/// self-test failing because of how it wrote the row, not because of what it tests (seen on the
/// box: `h4` timed out waiting for three samples of its forged row because the sampler had already
/// stopped, having been right to refuse the half-written row).
async fn forge_reset_row(db: &Db, rule: &str, pos: &(String, u64), state: &str) {
    db.exec_params(
        "UPDATE lazy_wire_fire_status SET binlog_file = ?, binlog_pos = ?, reset_state = ? \
         WHERE rule = ?",
        (pos.0.clone(), pos.1, state.to_string(), rule),
    )
    .await;
}

/// The sampler is a test of the *tests*: an invariant nobody has seen fail is not an invariant. Its
/// one soft spot is P6's XA exemption — a rule that says "the position may fall back to this
/// floor" can quietly become "the position may go anywhere". `h1_sampler_pin_floor_still_bites`
/// breaks it on purpose, against a real floor:
///
/// 1. A branch is prepared (and never committed, so its key is never delivered and the exemption
///    stays open — a pin whose keys arrived excuses nothing). Its floor comes from [`XaPin::read`],
///    i.e. from the server's own binlog, not from anything this seed chooses.
/// 2. The child starts *after* that group, so the engine never reads the branch and its row is free
///    to climb: ten write-once orders drain, and the row is verified to sit strictly above the
///    floor — a forge that moves nothing would prove nothing.
/// 3. The child is terminated (a row nobody can rewrite), then forged to *exactly* the floor. The
///    sampler must accept that as the designed pin, so waiting is waiting for a line in
///    `Sampler::backslides` — an observed event — and the absence of a violation is asserted too,
///    because a floor that accepts everything passes this test for the wrong reason.
/// 4. The row is then forged *below* the floor and the sampler must call it a violation naming the
///    floor. That is the mutation this seed is: if the comparison in `sample` is relaxed to `>= 0`,
///    or the pin stops expiring, this seed fails.
///
/// `check()` is deliberately never called after step 4: the violation is the expected outcome, so
/// the seed reads it through `Sampler::violation` and quotes it in its summary instead.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn h1_sampler_pin_floor_still_bites() {
    let root = need_db!();
    let db = Db::fresh(&root, "chaos_h1").await;
    chaos_shop(&db).await;
    let log = FaultLog::new();
    let mock = Mock::start().await;
    mock.set_fault_log(log.clone());
    mock.tag("h1-hook");
    db.target("hook", "http", &mock.url(), None, "{}").await;
    join_rule(&db, "h", "hook", "orders").await;

    // The uncommitted branch, prepared before the child exists: the engine starts from the current
    // position, so it never reads this branch and nothing holds its row at the floor. The branch is
    // guarded before `XA START` (design §4) and rolled back on every path out of here, panic included.
    let xa_key = 121u32;
    let xid = format!("lwf_chaos_h1_{}", rand_suffix());
    let guard = XaGuard::new(&root, &xid, Some(log.clone()));
    let before = binlog_end(&db).await;
    let mut c = db.conn().await;
    for q in [
        format!("XA START '{xid}'"),
        format!("INSERT INTO orders VALUES ({xa_key}, 1, 'x', 1)"),
        format!("XA END '{xid}'"),
        format!("XA PREPARE '{xid}'"),
    ] {
        c.query_drop(&q)
            .await
            .unwrap_or_else(|e| panic!("{q} ({xid}): {e}"));
    }
    quit(c).await;
    // A transaction of its own between the branch and the phase, so the floor is not merely the
    // boundary the phase's group begins at (the same reason e2e and S5 put a filler there).
    db.exec(&format!(
        "INSERT INTO order_tags VALUES ({}, 'filler')",
        xa_key + 1_000
    ))
    .await;
    let pin = XaPin::read(&db, &before, &xid).await;
    assert!(
        *pin.pos() >= before,
        "the floor {}:{} of '{xid}' must be at or after {before:?} (the snapshot taken before \
         XA START): a floor read from somewhere earlier in the log is not this branch's start",
        pin.pos().0,
        pin.pos().1
    );

    // No proxies: this seed injects no fault at all, it forges a row. That distinction is the point
    // — the fault class is proven by S*, and what is proven here is the checker that watches them.
    let mut lazy = Lazy::start(
        "h1_sampler_pin_floor_still_bites",
        &db,
        &[],
        Some(log.clone()),
    );
    ready_or_skip!(lazy, 60);
    let sp = Sampler::start(&db, log.clone());
    sp.add_log(&lazy.log_path);

    bulk_orders(&db, 101, 110).await;
    let cp = binlog_end(&db).await;
    db.tick().await;
    sp.add_phase("h", "the 10 orders", cp.clone(), keyset(101, 110), &mock);
    drain(&sp, &lazy, &db, "h", cp.clone(), 60).await;
    assert_all_keys(&mock, 101, 110, "H1");
    sp.check();

    // The exemption must still be open when the forges come: the branch was never committed, so its
    // key must never have reached the target. If it had, the pin would be spent and the accepted
    // case below would fail for the wrong reason.
    assert!(
        !mock.keys_received().contains(&xa_key.to_string()),
        "key {xa_key} of the never-committed branch '{xid}' reached the target: the pin would be \
         spent, and an accepted regression would prove nothing"
    );

    // Stop the child first: a row the engine still owns cannot stay forged. If the environment
    // took the child instead (an OOM kill on a loaded box), `term` says so loudly — the signal,
    // the host load, the OOM counters — and this self-test returns without a verdict: that is not
    // a product failure, and `fault::environment_aborts()` plus `tmp/out/chaos/env-aborts.log`
    // keep it from being a silent pass either.
    if lazy.term().await.is_environment_kill() {
        eprintln!("H1: SKIPPED BY ENVIRONMENT — the harness's child was taken; see tmp/out/chaos/env-aborts.log");
        return;
    }
    let (saved_file, saved_pos, _, _) = db
        .status("h")
        .await
        .expect("the rule row a cleanly terminated child wrote");
    let saved = (saved_file, saved_pos);
    assert!(
        saved > *pin.pos(),
        "the row must sit above the floor for the forge to mean anything: saved {saved:?}, floor \
         {:?} of '{xid}' (the phase drained, so the engine read past the branch's start)",
        pin.pos()
    );

    // The declaration under test, and the only kind the sampler accepts: an `XaPin` the server's own
    // binlog confirms, through the one constructor there is.
    sp.allow_xa_pin(
        "h",
        "h1: the branch that never commits",
        &pin,
        [xa_key.to_string()].into_iter().collect(),
        &mock,
    );

    // The sampler must have seen the real row before it is asked to react to a forged one; without
    // this the first sample would simply be the forged value and no regression would ever occur.
    wait_for(
        Duration::from_secs(30),
        "the sampler to have completed a first sample",
        || async { (sp.samples() > 0).then_some(()) },
    )
    .await;

    // (a) Down TO the floor: the designed XA pin, so the event to wait for is a line in `backslides`
    // and a violation here would be the sampler over-ruling a real floor.
    let accepted0 = sp.backslides().len();
    log.add(format!(
        "h1: forging the rule row down to the floor {:?}",
        pin.pos()
    ));
    forge_row(&db, "h", pin.pos()).await;
    wait_for(
        Duration::from_secs(30),
        "the sampler to accept a position at the pin's floor",
        || async { (sp.backslides().len() > accepted0).then_some(()) },
    )
    .await;
    let accepted = sp
        .backslides()
        .last()
        .expect("the accepted regression the seed just waited for")
        .clone();
    assert!(
        sp.violation().is_none(),
        "the sampler called a position AT the pin's floor a violation: {v} (a floor that rejects \
         its own value is as useless as one that accepts anything below it)",
        v = sp.violation().expect("just checked")
    );
    assert!(
        accepted.contains("P6 accepted")
            && accepted.contains(&format!("{}:{}", pin.pos().0, pin.pos().1)),
        "the accepted regression must name the floor it fell to, got {accepted:?}"
    );

    // (b) BELOW the floor: the floor has to bite. Halving the offset keeps the forged value in the
    // floor's own file, so the comparison is about the position and nothing else.
    let below = (pin.pos().0.clone(), pin.pos().1 / 2);
    assert!(
        below < *pin.pos() && below.1 > 0,
        "the forged position {below:?} must be strictly below the floor {:?} (and above the log \
         header) to test the floor rather than the file name",
        pin.pos()
    );
    log.add(format!(
        "h1: forging the rule row below the floor to {below:?}"
    ));
    forge_row(&db, "h", &below).await;
    let v = wait_for(
        Duration::from_secs(30),
        "the sampler to call a position below the pin's floor a violation",
        || async { sp.violation() },
    )
    .await;
    assert!(
        v.contains("BELOW the floor")
            && v.contains(&format!("floor {}:{}", pin.pos().0, pin.pos().1)),
        "the violation must be the floor's own teeth — a position below the declared floor, named \
         with that floor — got {v}"
    );

    eprintln!(
        "H1: the sampler's XA floor bites both ways — rule h drained to {saved:?} with branch \
         '{xid}' unconfirmed, forged to the floor {:?} and the sampler accepted it ({} accepted \
         regression(s): {accepted}), then forged below it to {below:?} and the sampler refused: {}",
        pin.pos(),
        sp.backslides().len(),
        v.lines().next().unwrap_or_default(),
    );
    // P5: the child was terminated cleanly, so an undelivered line in its log would be a real
    // finding (and would have made `v` the P5 message, which the assert above names).
    assert_no_undelivered(&lazy);
    // `sp.check()` is NOT called: the violation just read is the expected outcome of the seed.
    drop(guard);
    sp.stop();
}

/// The other checker the whole file leans on, proven the same way as the floor: P2, "while a
/// phase's keys are not all at the target, its rule's position stays below that phase's
/// checkpoint". Every seed that *has* an open phase gets it for free from an honest engine, which
/// never crosses that line, so the branch in `sample` that reports it is a code path no green run
/// ever takes — mutation M3 (the check disabled) left the whole suite green, which is how I found
/// that nothing owned it. `h2_sampler_checkpoint_check_still_bites` takes it in both directions:
///
/// 1. Ten orders are written with the target holding every request it takes (accepted, never
///    answered), so the flush is frozen, the keys are never delivered and the phase stays open —
///    the exact state P2 speaks about. The engine's own row is verified to sit *below* the
///    checkpoint and the sampler, which has sampled several times by then, has said nothing. That
///    is the control half: without it, a sampler that refuses everything would pass step 2. A
///    small delivered phase comes first (see the note where it is written) so that the row this
///    step reads exists because the seed caused it, not because the engine happened to persist
///    something during its start.
/// 2. The child is terminated (so no one writes the row back) and the row is forged to *exactly*
///    the checkpoint — the boundary itself, not a byte past it, so a `>=` relaxed to `>` is caught
///    here too. The sampler must refuse, naming P2, the rule and the phase whose keys are missing.
///
/// Like h1, `check()` is never called after the forgery: the violation is the expected outcome, so
/// it is read through [`Sampler::violation`] and quoted in the summary. P5 does not apply to this
/// seed — its flush was never answered, which is a fault the seed itself injected, and the child
/// log is checked before that point.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn h2_sampler_checkpoint_check_still_bites() {
    let root = need_db!();
    let db = Db::fresh(&root, "chaos_h2").await;
    chaos_shop(&db).await;
    let log = FaultLog::new();
    let mock = Mock::start().await;
    mock.set_fault_log(log.clone());
    mock.tag("h2-hook");
    db.target("hook", "http", &mock.url(), None, "{}").await;
    join_rule(&db, "h", "hook", "orders").await;
    // No proxies: like h1, this seed injects no fault at the wire. It injects a row.
    let mut lazy = Lazy::start(
        "h2_sampler_checkpoint_check_still_bites",
        &db,
        &[],
        Some(log.clone()),
    );
    ready_or_skip!(lazy, 60);
    let sp = Sampler::start(&db, log.clone());
    sp.add_log(&lazy.log_path);

    // A delivered phase FIRST, for the same reason S2 has one: the row this seed reads in the
    // control (and forges in step 2) exists only once the engine has confirmed something, and a
    // seed may not read a row its own steps did not cause. The first version armed the hold as the
    // very first thing it did and then expected the row; on a run where the engine had persisted
    // nothing yet, `status("h")` answered None and the seed died on its own control, not on P2
    // (observed on the box, mariadb1011, 2026-11-20: 8 passed / 1 failed, h2 at "rule row while the
    // flush is held"). Draining a warm-up phase makes the row's existence a consequence, not luck.
    bulk_orders(&db, 1, 10).await;
    let cp0 = binlog_end(&db).await;
    db.tick().await;
    sp.add_phase(
        "h",
        "the 10 delivered orders",
        cp0.clone(),
        keyset(1, 10),
        &mock,
    );
    drain(&sp, &lazy, &db, "h", cp0.clone(), 60).await;

    // The hold now, then the write: nothing this phase produces can be answered, so its keys stay
    // undelivered and its phase stays open — the state P2 exists for.
    mock.hold_after(0);
    bulk_orders(&db, 201, 210).await;
    let cp = binlog_end(&db).await;
    db.tick().await;
    sp.add_phase(
        "h",
        "the 10 held orders",
        cp.clone(),
        keyset(201, 210),
        &mock,
    );
    wait_for(
        Duration::from_secs(60),
        "the held flush to reach the target and be frozen",
        || async { log.has("hold_after fired").then_some(()) },
    )
    .await;
    wait_for(
        Duration::from_secs(30),
        "the sampler to have sampled the open phase a few times",
        || async { (sp.samples() >= 3).then_some(()) },
    )
    .await;

    // The control: an honest engine keeps the row below the checkpoint of a phase whose keys have
    // not arrived, and the sampler must have looked without saying anything. Read with a deadline
    // rather than `expect`: the warm-up above makes the row's existence a consequence, and a seed
    // should still say which condition it is waiting on if one ever is slow.
    let (before_f, before_p, _, _) = wait_for(
        Duration::from_secs(30),
        "the rule row the drained warm-up left behind",
        || async { db.status("h").await },
    )
    .await;
    assert!(
        (before_f.clone(), before_p) < cp,
        "the engine confirmed {}:{} at or past the checkpoint {}:{} of a phase whose keys were \
         never delivered: P2 would be reporting a real violation in a seed that expects none",
        before_f,
        before_p,
        cp.0,
        cp.1
    );
    assert!(
        sp.violation().is_none(),
        "the sampler called the honest state a violation before anything was forged: {}",
        sp.violation().expect("just checked")
    );
    assert!(
        sp.open_phases()
            .iter()
            .any(|(r, _, _, missing)| r == "h" && *missing == 10),
        "the phase must be open with all 10 keys missing for the forgery to test P2: {:?}",
        sp.open_phases()
    );

    // Forge to exactly the checkpoint, with the child gone so nobody writes the row back. The
    // same rule as in h1: an environment kill is announced and the self-test returns, it is
    // never reported as a product failure — and never dropped quietly either.
    if lazy.term().await.is_environment_kill() {
        eprintln!("H2: SKIPPED BY ENVIRONMENT — the harness's child was taken; see tmp/out/chaos/env-aborts.log");
        return;
    }
    log.add(format!(
        "h2: forging the rule row up to the checkpoint {cp:?} with its 10 keys still missing"
    ));
    forge_row(&db, "h", &cp).await;
    let v = wait_for(
        Duration::from_secs(30),
        "the sampler to call the checkpoint of an undelivered phase a violation",
        || async { sp.violation() },
    )
    .await;
    assert!(
        v.contains("P2:") && v.contains("rule h") && v.contains("is open"),
        "the refusal must be P2 naming the rule and the open phase whose keys are missing, got {v}"
    );

    eprintln!(
        "H2: {} samples with the honest row at {before_f}:{before_p} and the checkpoint at {}:{} \
         (10 keys held at the mock, phase open), then forged to the checkpoint and the sampler \
         refused: {}",
        sp.samples(),
        cp.0,
        cp.1,
        v.lines().next().unwrap_or_default(),
    );
    // P5 while the engine still owed nothing: the child was terminated after the hold, so a real
    // undelivered line at this point would be a finding. (`sp.check()` is NOT called: the violation
    // above is the outcome this seed asks for.)
    assert_no_undelivered(&lazy);
    mock.heal();
    sp.stop();
}

// -------------------------------------------------------------------- h4 harness self-test

/// P2 has exactly one exemption and it belongs to the engine: while a rule's row says a reset is in
/// flight (`pending:` / `running:`), the keys an open phase still misses are owed by that walk and
/// not by the binlog position — `drive_reset` sends the snapshot's batches while the reader keeps
/// reading, and what a restart resumes the step from is the row itself ("the `running:` line is what
/// says a reset is in flight ... each resumes at the step its line vouches for", src/engine.rs). So
/// the stream standing ahead of a walking reset is not lost work, and holding the position
/// responsible for those keys is what made `p2_sigkill_during_reset` fail on a loaded box (CI run
/// 46707783268: the row read `running: step 2/2 ... 2000/5000 keys` at a position 511 bytes past the
/// checkpoint of the phase whose first-start snapshot was still walking).
///
/// An exemption nobody has seen fail is not an exemption either: it is a free way out of P2 for any
/// rule that ever says `running:`. So this seed forges both sides of it, with the child terminated
/// first (a row nobody rewrites), as h1 and h2 do:
///
/// 1. The honest control: 10 orders drain, then 10 more into a `hold_after(0)` mock, and the row is
///    verified to sit *below* the checkpoint with the phase open and its reset column saying nothing
///    of a walk — the state where P2 must keep silent because there is nothing to accept.
/// 2. The row forged to the checkpoint **with** `running:` in `reset_state`: the sampler must accept
///    it, and the acceptance must be an *observed* event — a line in [`Sampler::reset_exemptions`],
///    the way h1 waits for a line in [`Sampler::backslides`] rather than for silence. A P2 that
///    never looked would also say nothing, and passing on that is the whole trap.
/// 3. The same row with the walk's words taken away (`done:`), the same position, the same 10 keys
///    missing: P2 must refuse. That is the case the exemption could hide — a reset that finished
///    with rows never delivered — and if `reset_in_flight` matched `done:`, or an exemption outlived
///    the row that earned it, this seed fails.
///
/// `check()` is deliberately never called: the violation in step 3 is the outcome this seed asks
/// for, so it is read through [`Sampler::violation`] and quoted in the summary.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn h4_sampler_reset_exempt_still_bites() {
    let root = need_db!();
    let db = Db::fresh(&root, "chaos_h4").await;
    chaos_shop(&db).await;
    let log = FaultLog::new();
    let mock = Mock::start().await;
    mock.set_fault_log(log.clone());
    mock.tag("h4-hook");
    db.target("hook", "http", &mock.url(), None, "{}").await;
    join_rule(&db, "h", "hook", "orders").await;
    // No proxies: like h1 and h2, this seed injects a row and no fault at the wire.
    let mut lazy = Lazy::start(
        "h4_sampler_reset_exempt_still_bites",
        &db,
        &[],
        Some(log.clone()),
    );
    ready_or_skip!(lazy, 60);
    let sp = Sampler::start(&db, log.clone());
    sp.add_log(&lazy.log_path);

    // A delivered phase first, for the reason h2 learned the hard way: the row this seed reads and
    // forges exists only once the engine has confirmed something, so its existence has to be a
    // consequence of the seed and not luck.
    bulk_orders(&db, 1, 10).await;
    let cp0 = binlog_end(&db).await;
    db.tick().await;
    sp.add_phase(
        "h",
        "the 10 delivered orders",
        cp0.clone(),
        keyset(1, 10),
        &mock,
    );
    drain(&sp, &lazy, &db, "h", cp0.clone(), 60).await;

    // The hold, then the write: nothing this phase produces can be answered, so its keys stay
    // undelivered and its phase stays open — the state P2 exists for.
    mock.hold_after(0);
    bulk_orders(&db, 401, 410).await;
    let cp = binlog_end(&db).await;
    db.tick().await;
    sp.add_phase(
        "h",
        "the 10 held orders",
        cp.clone(),
        keyset(401, 410),
        &mock,
    );
    wait_for(
        Duration::from_secs(60),
        "the held flush to reach the target and be frozen",
        || async { log.has("hold_after fired").then_some(()) },
    )
    .await;
    wait_for(
        Duration::from_secs(30),
        "the sampler to have sampled the open phase a few times",
        || async { (sp.samples() >= 3 || sp.violation().is_some()).then_some(()) },
    )
    .await;

    // The control, and it has to be an honest one: the row below the checkpoint, nothing said about
    // a reset, the phase open with all 10 keys missing, and nothing accepted yet. Each of those four
    // is a way for step 2 to pass for the wrong reason.
    let (before_f, before_p, before_state, _) = wait_for(
        Duration::from_secs(30),
        "the rule row the drained warm-up left behind",
        || async { db.status("h").await },
    )
    .await;
    assert!(
        (before_f.clone(), before_p) < cp,
        "the engine confirmed {}:{} at or past the checkpoint {}:{} of a phase whose keys were \
         never delivered: P2 would be reporting a real violation in a seed that expects none",
        before_f,
        before_p,
        cp.0,
        cp.1
    );
    assert!(
        !(before_state.starts_with("pending:") || before_state.starts_with("running:")),
        "the control's row must not already claim a reset is in flight, or step 2 would prove \
         nothing about the exemption: reset_state = {before_state:?}"
    );
    assert!(
        sp.violation().is_none(),
        "the sampler called the honest state a violation before anything was forged: {}",
        sp.violation().expect("just checked")
    );
    assert!(
        sp.open_phases()
            .iter()
            .any(|(r, _, _, missing)| r == "h" && *missing == 10),
        "the phase must be open with all 10 keys missing for the forgery to test P2: {:?}",
        sp.open_phases()
    );
    assert!(
        sp.reset_exemptions().is_empty(),
        "nothing may be accepted before the forgery (an exemption that accepts everything reaches \
         step 3 by accident): {:?}",
        sp.reset_exemptions()
    );

    // Forge to exactly the checkpoint with the walk's words in the row, with the child gone so
    // nobody writes it back. Same rule as in h1: an environment kill is announced and the self-test
    // returns, never reported as a product failure.
    if lazy.term().await.is_environment_kill() {
        eprintln!("H4: SKIPPED BY ENVIRONMENT — the harness's child was taken; see tmp/out/chaos/env-aborts.log");
        return;
    }
    log.add(format!(
        "h4: forging the rule row up to the checkpoint {cp:?} with reset_state `running:` and its \
         10 keys still missing"
    ));
    forge_reset_row(
        &db,
        "h",
        &cp,
        "running: step 1/1 fph4 snapshot: 0/10 keys: forged by h4",
    )
    .await;
    let seen = sp.samples();
    wait_for(
        Duration::from_secs(30),
        "the sampler to sample the forged row at least three times",
        || async { (sp.samples() >= seen + 3 || sp.violation().is_some()).then_some(()) },
    )
    .await;
    assert!(
        sp.violation().is_none(),
        "the sampler refused the row a walking reset writes, so the exemption does not exempt what \
         it is for: {}",
        sp.violation().expect("just checked")
    );
    let accepted = sp.reset_exemptions();
    assert!(
        accepted.iter().any(|l| l.contains("rule h") && l.contains("running")),
        "the acceptance has to be an observed event and not a silent pass — a P2 that never looked \
         at the row also says nothing: {accepted:?}"
    );

    // The mutation: the same row, the same missing keys, the walk over. Now it is lost work, and
    // P2 has to name it.
    log.add("h4: the same row with reset_state `done:` — the walk over, its 10 keys still missing");
    forge_reset_state(&db, "h", "done: forged by h4").await;
    let v = wait_for(
        Duration::from_secs(30),
        "the sampler to call the checkpoint of an undelivered phase a violation once the reset \
         stood finished",
        || async { sp.violation() },
    )
    .await;
    assert!(
        v.contains("P2:") && v.contains("rule h") && v.contains("is open"),
        "the refusal must be P2 naming the rule and the open phase whose keys are missing, got {v}"
    );

    eprintln!(
        "H4: {} samples with the honest row at {before_f}:{before_p} and the checkpoint at {}:{} \
         (10 keys held at the mock, phase open), then forged to the checkpoint with `running:` ({} \
         accepted, e.g. {}) and the sampler silent, then to `done:` and the sampler refused: {}",
        sp.samples(),
        cp.0,
        cp.1,
        accepted.len(),
        accepted.first().map(String::as_str).unwrap_or("<none>"),
        v.lines().next().unwrap_or_default(),
    );
    // P5 while the engine still owed nothing of its own: the child was terminated after the hold,
    // so a real undelivered line at this point would be a finding. (`sp.check()` is NOT called: the
    // violation above is the outcome this seed asks for.)
    assert_no_undelivered(&lazy);
    mock.heal();
    sp.stop();
}

type SamplerRecheckFixture = (Db, Lazy, Sampler, Mock, FaultLog, (String, u64));

/// Build the same honest open phase used by the sampler self-tests: a drained warm-up phase, then
/// a held phase whose keys cannot reach the mock and whose row must remain below its checkpoint.
/// The caller stops the child before forging the row, so the row cannot be rewritten by the engine.
async fn sampler_recheck_fixture(
    root: &str,
    name: &str,
    schema: &str,
) -> Option<SamplerRecheckFixture> {
    let db = Db::fresh(root, schema).await;
    chaos_shop(&db).await;
    let log = FaultLog::new();
    let mock = Mock::start().await;
    mock.set_fault_log(log.clone());
    mock.tag(name);
    db.target("hook", "http", &mock.url(), None, "{}").await;
    join_rule(&db, "h", "hook", "orders").await;
    let mut lazy = Lazy::start(name, &db, &[], Some(log.clone()));
    if !lazy.ready(60).await {
        eprintln!("SKIPPED BY ENVIRONMENT: the harness child was taken");
        return None;
    }
    let sp = Sampler::start(&db, log.clone());
    sp.add_log(&lazy.log_path);

    bulk_orders(&db, 1, 10).await;
    let cp0 = binlog_end(&db).await;
    db.tick().await;
    sp.add_phase(
        "h",
        "the 10 delivered orders",
        cp0.clone(),
        keyset(1, 10),
        &mock,
    );
    drain(&sp, &lazy, &db, "h", cp0.clone(), 60).await;

    mock.hold_after(0);
    bulk_orders(&db, 401, 410).await;
    let cp = binlog_end(&db).await;
    db.tick().await;
    sp.add_phase(
        "h",
        "the 10 held orders",
        cp.clone(),
        keyset(401, 410),
        &mock,
    );
    wait_for(
        Duration::from_secs(60),
        "the held flush to reach the target and be frozen",
        || async { log.has("hold_after fired").then_some(()) },
    )
    .await;
    let seen = sp.samples();
    wait_for(
        Duration::from_secs(30),
        "the sampler to sample the open held phase",
        || async { (sp.samples() >= seen + 3 || sp.violation().is_some()).then_some(()) },
    )
    .await;

    let (before_f, before_p, _, _) = wait_for(
        Duration::from_secs(30),
        "the rule row the drained warm-up left behind",
        || async { db.status("h").await },
    )
    .await;
    assert!(
        (before_f.clone(), before_p) < cp,
        "the honest row {before_f}:{before_p} must be below the held phase checkpoint {cp:?}"
    );
    assert!(
        sp.violation().is_none(),
        "the honest open phase must not be a violation: {}",
        sp.violation().expect("just checked")
    );
    assert!(
        sp.open_phases()
            .iter()
            .any(|(rule, _, _, missing)| rule == "h" && *missing == 10),
        "the held phase must be open with all 10 keys missing: {:?}",
        sp.open_phases()
    );
    Some((db, lazy, sp, mock, log, cp))
}

/// A delivery and a saved position that arrive after the first delivery snapshot are not a P2
/// violation: the post-row read must see the delivery and close the phase.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn sampler_accepts_delivery_and_position_between_reads() {
    let root = need_db!();
    let Some((db, lazy, sp, mock, log, cp)) = sampler_recheck_fixture(
        &root,
        "sampler_accepts_delivery_and_position_between_reads",
        "chaos_sampler_fresh_delivery",
    )
    .await
    else {
        return;
    };
    if lazy.term().await.is_environment_kill() {
        eprintln!("SKIPPED BY ENVIRONMENT: the harness child was taken");
        sp.stop();
        return;
    }

    sp.arm_p2_sample_gate();
    wait_for(
        Duration::from_secs(30),
        "the sampler to pause after its first delivery snapshot",
        || async { (sp.p2_sample_gate_entered() || sp.violation().is_some()).then_some(()) },
    )
    .await;
    assert!(
        sp.violation().is_none(),
        "the honest row became a violation before the test changed it: {}",
        sp.violation().expect("just checked")
    );
    let seen = sp.samples();
    log.add("advance the row and deliver the held keys while the first snapshot is paused");
    forge_row(&db, "h", &cp).await;
    mock.record_delivery_for_sampler_test(keyset(401, 410));
    sp.release_p2_sample_gate();

    wait_for(
        Duration::from_secs(30),
        "the sampler to use the fresh delivery snapshot",
        || async { (sp.samples() > seen || sp.violation().is_some()).then_some(()) },
    )
    .await;
    assert!(
        sp.violation().is_none(),
        "the fresh complete delivery set must close the phase: {}",
        sp.violation().expect("just checked")
    );
    assert!(
        sp.open_phases().iter().all(|(rule, ..)| rule != "h"),
        "the phase whose keys arrived in the fresh read is still open: {:?}",
        sp.open_phases()
    );
    assert_no_undelivered(&lazy);
    mock.heal();
    sp.stop();
}

/// A saved position past the checkpoint is still a violation when the post-row delivery read
/// still lacks the phase's keys. The fresh read must not turn into a way to hide lost work.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn sampler_rejects_position_with_keys_missing_after_recheck() {
    let root = need_db!();
    let Some((db, lazy, sp, mock, log, cp)) = sampler_recheck_fixture(
        &root,
        "sampler_rejects_position_with_keys_missing_after_recheck",
        "chaos_sampler_fresh_missing",
    )
    .await
    else {
        return;
    };
    if lazy.term().await.is_environment_kill() {
        eprintln!("SKIPPED BY ENVIRONMENT: the harness child was taken");
        sp.stop();
        return;
    }

    sp.arm_p2_sample_gate();
    wait_for(
        Duration::from_secs(30),
        "the sampler to pause after its first delivery snapshot",
        || async { (sp.p2_sample_gate_entered() || sp.violation().is_some()).then_some(()) },
    )
    .await;
    assert!(
        sp.violation().is_none(),
        "the honest row became a violation before the test changed it: {}",
        sp.violation().expect("just checked")
    );
    log.add("advance the row while the held keys remain absent from both delivery reads");
    forge_row(&db, "h", &cp).await;
    sp.release_p2_sample_gate();

    let v = wait_for(
        Duration::from_secs(30),
        "the sampler to reject a position whose fresh delivery read is still incomplete",
        || async { sp.violation() },
    )
    .await;
    assert!(
        v.contains("P2:") && v.contains("rule h") && v.contains("is open"),
        "the fresh incomplete read must still produce P2 for the open phase, got {v}"
    );
    assert!(
        v.contains("10 keys still missing"),
        "the verdict must count the keys missing in the fresh read, got {v}"
    );
    assert_no_undelivered(&lazy);
    mock.heal();
    sp.stop();
}

/// The status table's instance row (`rule = '*'`): where a restart resumes from, because
/// `resume_pos` takes the minimum over the rules *and* the open XA transactions (src/engine.rs).
/// The rule row does not carry an unapplied XA's pin, so a seed that wants to know what a killed
/// child would restart at has to ask this row.
async fn instance_row(db: &Db) -> Option<(String, u64)> {
    let mut c = db.conn().await;
    let r: Option<mysql_async::Row> = c
        .exec_first(
            "SELECT binlog_file, binlog_pos FROM lazy_wire_fire_status WHERE rule = '*'",
            (),
        )
        .await
        .unwrap();
    quit(c).await;
    r.map(|row| {
        (
            row.get::<String, _>(0).expect("binlog_file"),
            row.get::<u64, _>(1).expect("binlog_pos"),
        )
    })
}

/// Who holds the user-level lock `lock`, as the server names the holder's session id, or `None`
/// when no session holds it. `IS_USED_LOCK` is the question `src/lock.rs` asks for the same fact:
/// a `GET_LOCK` refusal says only that the lock is taken, this says whether it is taken at all.
async fn lock_holder(db: &Db, lock: &str) -> Option<String> {
    let mut c = db.conn().await;
    let r: Option<Option<String>> = c
        .exec_first("SELECT CAST(IS_USED_LOCK(?) AS CHAR)", (&lock,))
        .await
        .expect("IS_USED_LOCK for the instance lock");
    quit(c).await;
    r.flatten()
}

/// Kills one connection of THIS suite's own engine by its processlist id — the id `IS_USED_LOCK`
/// names, which is how a seed reaches "the session that holds my lock" without reaching for anyone
/// else's. Every id this suite kills belongs to a session this test opened or to the child it
/// spawned, and the seed says which by reading it out of the server first; nothing here kills a
/// session it did not name, and no seed touches a server-wide setting.
async fn kill_conn(db: &Db, id: u64) {
    let mut c = db.conn().await;
    c.query_drop(format!("KILL {id}"))
        .await
        .unwrap_or_else(|e| panic!("KILL {id}: {e}"));
    quit(c).await;
}

/// Waits until no session holds the instance lock of the child `Lazy::start` called `name` any
/// more. A seed that reads the saved rows after a SIGKILL has to wait for this first: the signal
/// stops the process, not its session, and until the server has closed that connection a status
/// write the child had already committed to the wire can still land (the harness's own proxy drops
/// the upstream socket when the child's end dies, `tests/common/fault.rs`, and the server releases
/// the `GET_LOCK` as it notices). The name is the product's own `lock::name` over this schema and
/// the `chaos_<name>` instance `Lazy::start` gives the child, so a wait can never quietly watch a
/// lock nobody takes.
async fn wait_for_instance_lock_free(db: &Db, name: &str) {
    let lock = lazy_wire_fire::lock::name(&db.schema, &format!("chaos_{name}"));
    wait_for(
        Duration::from_secs(30),
        &format!("the instance lock `{lock}` of the killed child to be released"),
        || async { lock_holder(db, &lock).await.is_none().then_some(()) },
    )
    .await;
}

/// A `file:pos` as the log lines write it.
fn parse_pos(s: &str) -> Option<(String, u64)> {
    let (f, p) = s.rsplit_once(':')?;
    Some((f.to_string(), p.parse().ok()?))
}

// -------------------------------------------------------------------- h3 harness self-test

/// Signals a pid from *outside* this process, through `/bin/sh`'s builtin so a box without procps
/// can still run it (the h1/h2 incident was an `ENOENT` on the `kill` *program*, so the seed that
/// tests what a foreign signal looks like must not depend on that program either). The harness
/// never learns about this signal, which is exactly the point: an OOM kill and this are the same
/// event to the harness, and what it makes of them is what `h3` is about.
fn signal_from_outside(pid: u32, sig: &str) {
    let cmd = format!("kill -{sig} {pid}");
    match std::process::Command::new("/bin/sh")
        .args(["-c", &cmd])
        .stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .status()
    {
        Ok(st) if st.success() => {}
        Ok(st) => panic!(
            "h3: `{cmd}` exited {st:?}: the seed cannot inject the fault it is about to assert \
             about, so it has no verdict to report"
        ),
        Err(e) => panic!("h3: nothing here could signal a pid from outside the harness: {e}"),
    }
}

/// h3, the harness self-test the h1/h2 finding asked for (`exited -1 on SIGTERM` was the suite
/// reporting the *box* as a product regression). A chaos suite that reports an OOM kill as a
/// regression sends someone to bisect a commit that never moved, and a harness that avoids that by
/// calling every signal death an environment abort stops reporting crashes — so both halves are
/// asserted, against real children of the real binary where a real child is what carries the
/// meaning and against wait statuses built by hand where a real signal could not be delivered
/// reliably from a test process:
///
/// * a SIGKILL from outside the harness — the shape of an OOM kill, and of anything else this
///   process did not do — ends as [`Stop::EnvironmentKilled`], is named by [`environment_aborts`],
///   and is written to `tmp/out/chaos/env-aborts.log`, because a dropped self-test must not be
///   able to pass for the wrong reason either;
/// * the same SIGKILL *sent by the harness* (`kill_no_wait`, the kill half of `hard_stop`) ends as
///   [`Stop::HarnessSignalled`] and adds nothing to that list: the harness keeping its own teeth is
///   what makes the first bullet a classifier and not a mute;
/// * a wait status of signal 11, of exit code 9, and of exit 0 are judged panic, panic and
///   [`Stop::Exited(0)`] — the crash and the nonzero exit still fail the seed, the clean shutdown
///   still passes it, and so neither of the two bullets above is bought by a classifier that
///   simply fails (or excuses) everything.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn h3_environment_kill_is_not_a_product_failure() {
    let root = need_db!();
    let db = Db::fresh(&root, "chaos_h3").await;
    chaos_shop(&db).await;
    let log = FaultLog::new();
    // Counted by seed name rather than by length: the suite runs two seeds at a time, and
    // another seed's environment kill is not this one's evidence.
    let aborts_for = |name: &str| {
        environment_aborts()
            .iter()
            .filter(|l| l.contains(name))
            .count()
    };

    // (a) A death this process did not cause: the environment's, and not a product failure.
    let mut foreign = Lazy::start("h3_environment_kill", &db, &[], Some(log.clone()));
    ready_or_skip!(foreign, 60);
    let pid = foreign.pid();
    log.add(format!(
        "h3: SIGKILLing {pid} from outside the harness (the shape of an OOM kill)"
    ));
    signal_from_outside(pid, "KILL");
    let stop = foreign.wait_stop("watched by the seed").await;
    assert!(
        matches!(stop, Stop::EnvironmentKilled { signal: 9 }),
        "h3: a SIGKILL the harness never sent was judged {stop:?}: this is the shape the finding \
         reported as `exited -1 on SIGTERM`, and a seed that fails on it sends someone to bisect \
         a commit that never moved"
    );
    assert_eq!(
        aborts_for("h3_environment_kill"),
        1,
        "h3: an environment kill was not recorded exactly once for this seed ({} were): a \
         self-test the environment took has to be visible in the run report, not only on the \
         console",
        aborts_for("h3_environment_kill")
    );
    let recorded = std::fs::read_to_string("tmp/out/chaos/env-aborts.log").unwrap_or_default();
    assert!(
        recorded.contains("h3_environment_kill") && recorded.contains("cgroup OOM counters"),
        "h3: tmp/out/chaos/env-aborts.log does not carry the abort with the numbers that explain \
         it (the signal, the host load, the OOM counters), so a reader after the run could not \
         tell an environment kill from a regression"
    );

    // (b) The same signal from the harness itself is the harness's own doing — never an abort.
    let mut ours = Lazy::start("h3_harness_kill", &db, &[], Some(log.clone()));
    ready_or_skip!(ours, 60);
    ours.kill_no_wait();
    let stop = ours.wait_stop("the harness's own SIGKILL").await;
    assert!(
        matches!(stop, Stop::HarnessSignalled { signal: 9 }),
        "h3: the harness's own SIGKILL was judged {stop:?}: a classifier that calls this an \
         environment abort too has stopped distinguishing the box from the product, and every \
         seed that kills its child would be skipped instead of checked"
    );
    assert_eq!(
        aborts_for("h3_harness_kill"),
        0,
        "h3: the harness's own kill was recorded as an environment abort: the two halves of the \
         classifier have collapsed into one"
    );

    // (c) A crash is the product's own doing, whatever else the box is doing. The last three
    // verdicts come from wait statuses the seed built itself (`ExitStatusExt::from_raw`) rather
    // than from a real signal: the first attempt at this seed injected a genuine `kill -SEGV` at a
    // genuine child and watched it keep streaming for the full 15 s of the watch
    // (a local run log), so a fault that does not land leaves the seed
    // with no verdict to make its point with — whatever the reason it did not land, which this
    // seed does not claim to know. The finding is about the classifier, and the classifier is a
    // function of the wait status, so the wait status is what is asserted, on (b)'s child and
    // beside the two deaths that really happened.
    use std::os::unix::process::ExitStatusExt;
    let said = |st: std::process::ExitStatus| {
        std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            ours.judge_stop(
                st,
                Ok("synthetic: the seed built this wait status".to_string()),
                "a crash signal",
            )
        }))
    };
    let segv = said(std::process::ExitStatus::from_raw(11));
    let err = match segv {
        Err(e) => e,
        Ok(stop) => panic!(
            "h3: a child that died of SIGSEGV was judged {stop:?} instead of failing the seed: a \
             SIGSEGV is not something an OOM killer does, so it is the product's own doing even on \
             a box that is on fire"
        ),
    };
    assert!(
        err.downcast_ref::<String>()
            .is_some_and(|m| m.contains("SIGSEGV")),
        "h3: the crash death failed the seed for the wrong reason ({err:?}): the report has to \
         name the signal, because \"the child died\" alone is how this whole class was misread \
         before"
    );
    let nonzero = said(std::process::ExitStatus::from_raw(9 << 8));
    assert!(
        nonzero.is_err(),
        "h3: a child that exited 9 was judged without failing the seed: a nonzero exit is the \
         product's own verdict and no environment story excuses it"
    );
    // And the positive control: exit 0 after the stop is what a clean shutdown looks like. Without
    // this the two asserts above could be satisfied by a classifier that fails everything.
    let clean = ours.judge_stop(
        std::process::ExitStatus::from_raw(0),
        Ok("synthetic: the seed built this wait status".to_string()),
        "SIGTERM",
    );
    assert!(
        matches!(clean, Stop::Exited(0)),
        "h3: exit 0 on SIGTERM was judged {clean:?}: a classifier that cannot call the clean \
         stop clean is not classifying anything"
    );
    eprintln!(
        "h3: foreign SIGKILL -> EnvironmentKilled, harness SIGKILL -> HarnessSignalled, SIGSEGV \
         -> panic naming the signal ({} abort recorded for this seed)",
        aborts_for("h3_environment_kill")
    );
}

// -------------------------------------------------------------------- h5 harness self-test

/// How many boots the harness has recorded restarting because the box took them — the line
/// `fault::Lazy::ready` writes beside each restart. The seed counts its own fault out of the
/// harness's record rather than out of the clock, because what it is waiting for is the harness's
/// decision, not a duration.
fn boot_restarts(log: &FaultLog) -> usize {
    log.tail(200)
        .iter()
        .filter(|l| l.contains("died at boot before ready"))
        .count()
}

/// h5, the harness self-test for the answer the suite gives a boot the box took. #228 made a
/// startup control statement that does not answer within [`CONTROL_BOUND`] a failed start ON
/// PURPOSE — "a control connection that hangs after connecting must leave a failed start (the
/// supervisor restarts)" — and on an IO-stalled box that fatal is the *box* talking, not the
/// engine: it is how `c1_target_down_while_source_flaps` died on the shared host (`fatal: control
/// statement \`CREATE TABLE if-needed\` did not answer within 10s`, exit 1, before ready) and how
/// three of the query-account e2e seeds died for a rustls worker. The start helpers answer it
/// the way the supervisor does: restart the child, twice, naming the attempt, the statement and
/// the host's own pressure (`fault::BOOT_CONTROL_RESTARTS`).
///
/// The seed is about the harness, so it makes the engine's own fatal happen on purpose: it holds
/// `LOCK TABLES ... WRITE` on the tool's status table from a second session, and the boot's next
/// control statement — the read of `lazy_wire_fire_status`, and the `CREATE TABLE IF NOT EXISTS`
/// of `model::ensure` behind it — queues behind that lock and sits past the bound with nothing
/// wrong anywhere else. Both halves are asserted,
/// because a retry that never ends is as useless as one that never starts:
///
/// * two stalls and then a box that answers: the child comes up ready, and the lock is only
///   released once the harness has written the two restart lines it is being tested for — so a
///   fault that never landed cannot let the seed pass on a fast boot (the clock is a second
///   witness, not the first);
/// * a third stall: the seed fails with the child's own verdict, exactly as it did before the
///   restart existed. `h3` is the reason the first half needs the second: a classifier (here, a
///   retry) that excuses everything also stops reporting anything.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn h5_a_boot_the_box_took_is_restarted_and_a_third_stall_fails() {
    let root = need_db!();
    let db = Db::fresh(&root, "chaos_h5").await;
    let log = FaultLog::new();
    // No corpse of an earlier run of this seed may be connected: a session the server is queueing
    // for a lock is not one it drops when its client goes away (see `kill_queued_sessions`), and the
    // lock it took before it queued is the instance `GET_LOCK` — this seed's first boot then stands
    // by for a child that does not exist instead of meeting the fault (measured: a corpse from the
    // run before still queued at 171 s, `a local diagnostic log`).
    common::fault::kill_schema_sessions(&db.dsn).await;

    // One clean boot first: the tool's tables have to exist for the fault to be a stall on a real
    // startup statement rather than on a schema that was never built.
    let mut made = Lazy::start("h5_boot_stall_setup", &db, &[], Some(log.clone()));
    ready_or_skip!(made, 60);
    made.kill();

    // ---- (a) two stalls, then a box that answers --------------------------------------------
    let mut blocker = db.conn().await;
    // The text protocol, as `Db::exec` uses it: `LOCK TABLES` is one of the statements the
    // prepared-statement protocol refuses (1295).
    blocker
        .query_drop("LOCK TABLES lazy_wire_fire_status WRITE")
        .await
        .expect("h5: LOCK TABLES WRITE on the tool's own status table");
    log.add(format!(
        "h5: the status table is held from another session; the next boot waits on it at its first \
         control statement ({CONTROL_BOUND:?} is the bound the shipped binary puts on one)"
    ));
    // The lock goes when the harness has said twice that it is restarting a boot the box took —
    // the event that proves both stalls landed — and not on a clock: how long a boot waits on a
    // held lock, and how long a new child then takes to come up, is the product's own schedule.
    // (The first attempt at this seed released at a fixed 24 s; the takeover of the dead boot's
    // instance lock alone ate 18 s of that window, so the second stall never happened and the seed
    // failed on its own premise. `ready` closes the dead boot's queued sessions as it restarts.)
    let before = boot_restarts(&log);
    let watch = log.clone();
    let releaser = tokio::spawn(async move {
        let until = Instant::now() + deadline(Duration::from_secs(240));
        while boot_restarts(&watch) < before + 2 && Instant::now() < until {
            sleep_ms(200).await;
        }
        blocker
            .query_drop("UNLOCK TABLES")
            .await
            .expect("h5: releasing the metadata lock");
        quit(blocker).await;
    });
    let at = Instant::now();
    let mut twice = Lazy::start("h5_boot_stall_twice", &db, &[], Some(log.clone()));
    ready_or_skip!(twice, 300);
    let up = at.elapsed();
    releaser
        .await
        .expect("h5: the task that releases the lock panicked");
    assert!(
        up >= CONTROL_BOUND * 2,
        "h5: the stalled child was ready in {up:?}, shorter than two control bounds: the lock \
         never held that boot, so the restarts this seed exists for never happened and the seed \
         has no verdict to report"
    );
    // And the same fact from the harness's own record: two restarts, each naming the statement it
    // gave up on and the box's pressure at the time.
    let restarts = boot_restarts(&log) - before;
    assert_eq!(
        restarts, 2,
        "h5: the stalled boot left {restarts} `died at boot before ready` lines in the fault log \
         instead of the two the policy grants before the third stall is the test's own failure"
    );
    twice.kill();

    // ---- (b) a third stall: the test's own failure -------------------------------------------
    let mut holder = db.conn().await;
    holder
        .query_drop("LOCK TABLES lazy_wire_fire_status WRITE")
        .await
        .expect("h5: LOCK TABLES WRITE for the third stall");
    log.add("h5: the status table is held for good; the boot must fail after the retries");
    // In a task, because the verdict this half wants is the panic `ready` raises once the restarts
    // are spent — and a panic in this task would take the seed down before its second half could
    // be reported as what it is.
    let before_third = boot_restarts(&log);
    let mut third = Lazy::start("h5_boot_stall_third", &db, &[], Some(log.clone()));
    let verdict = tokio::spawn(async move { third.ready(300).await }).await;
    holder
        .query_drop("UNLOCK TABLES")
        .await
        .expect("h5: releasing the lock after the third stall");
    quit(holder).await;
    // Nothing of this seed's own engines stays connected: the last boot died with its statement in
    // flight, and a session queued on a lock is not one the server drops by itself.
    common::fault::kill_schema_sessions(&db.dsn).await;
    match verdict {
        // The kernel took that child before its third boot could be judged: an environment fact,
        // not this seed's verdict (see `h3` for why the two must not be conflated).
        Ok(false) => {
            eprintln!("h5: the environment took the third child; its verdict is not this seed's");
            return;
        }
        Ok(true) => panic!(
            "h5: a child whose boot stalled three times came up ready: the start helper is the \
             supervisor for this fatal, and the supervisor restarts twice. A retry with no end is \
             how a suite hides a boot that never comes back"
        ),
        Err(e) => {
            let msg = e
                .into_panic()
                .downcast_ref::<String>()
                .cloned()
                .unwrap_or_default();
            assert!(
                msg.contains("before ready") && msg.contains("did not answer within"),
                "h5: the third stall ended without the child's own verdict that its boot's \
                 control statement did not answer: {msg}"
            );
            // The two restarts came first, so the failure is the third stall and not a boot that
            // never reached the bound at all.
            let restarts = boot_restarts(&log) - before_third;
            assert_eq!(
                restarts, 2,
                "h5: the child that had to fail on a third stall restarted {restarts} times first: \
                 the policy is two restarts and then the child's own verdict"
            );
        }
    }
    eprintln!(
        "h5: two stalled boots came up ready in {up:?} ({CONTROL_BOUND:?} per control statement, \
         the third stalled boot failed the seed as it did before the restarts existed)"
    );
}

// ---------------------------------------------------------------------- h6 harness self-test

/// The two rows a restart reads, as the engine wrote them: the instance row (`rule = '*'`) and
/// `rule`'s own row. A seed that has to know where a killed child boots again asks for both and
/// takes their minimum — `resume_pos` is a minimum over the rules and the open XA transactions, and
/// `choose_start` reads the instance row beside the rule rows (src/engine.rs), so one row alone has
/// never been the answer (the first MariaDB run of P1 is the note that says so).
async fn saved_rows(db: &Db, rule: &str) -> ((String, u64), (String, u64)) {
    let instance = instance_row(db).await.expect("the instance row");
    let (file, pos, _, _) = db.status(rule).await.expect("the rule row");
    (instance, (file, pos))
}

/// The pair a boot takes from two saved rows: their minimum, the position `choose_start` opens the
/// dump at.
fn boot_pair(instance: &(String, u64), rule: &(String, u64)) -> (String, u64) {
    if (instance.0.as_str(), instance.1) <= (rule.0.as_str(), rule.1) {
        instance.clone()
    } else {
        rule.clone()
    }
}

/// h6, the harness self-test for the comparison #314 put into `p1_sigkill_mid_flush`, and the
/// reason that comparison can be trusted. #314 (MariaDB 10.11, 2026-12-09) was P1 failing a run
/// in which the product was right: the seed read the saved rows, SIGKILLed the child, and in the
/// milliseconds between those two acts the engine's status tick persisted a NEWER pair, so the boot
/// owed a pair the seed had never read. #314 stopped comparing against that snapshot and compares
/// against the pair read AFTER the kill, once the dead child's instance lock is free. Since then the
/// fix has been proven by ordering only: nothing forces a save into the window between a seed's read
/// and its signal, so a comparison that ignored the newer pair would still be green, and an
/// invariant nobody has seen fail is not an invariant. `h6` forces the case on purpose — the h-series
/// method, the same one `h1`, `h2` and `h4` use for the sampler's checks — and then requires the
/// three things the fix owes:
///
/// 1. the seed's own case happened: the pair the boot owes is strictly ABOVE the pair the seed read
///    before the kill, observed by polling the rows until they differ from the snapshot (an event,
///    never a sleep). This is also the guard against the rest passing for free: had no save landed,
///    the stale pair and the last pair would be the same value and the two shapes below would agree
///    with each other whatever the engine did;
/// 2. the restart resumes at the LAST persisted pair, so the comparison #314 added accepts this run
///    (the pair read after the kill, with the child's session closed — `wait_for_instance_lock_free`,
///    the same witness P1 uses);
/// 3. the same resume line is NOT the stale pre-kill snapshot, so the pre-#314 shape — that snapshot
///    compared as an equality — reports a failure on a run where the product did the right thing,
///    which is exactly what #314 was. Two comparisons over one resume line, one true and one
///    false, is what keeps the surviving comparison from being an equality against anything.
///
/// The mid-flush state is P1's own: the mock accepts the phase-2 flush and never answers it, so the
/// flush stays open, the rule's position is pinned at the floor of the keys that flush carries, and
/// the kill finds the child alive and saving right up to the signal. What the seed adds is two
/// harness transactions of its own between the snapshot and that group: a mark's origin is the start
/// of its transaction, so the floor a held flush pins both rows to sits above the snapshot by the
/// whole of those transactions, and the newer pair is a fact the seed caused rather than a race it
/// hopes to win.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn h6_a_save_between_the_snapshot_and_the_kill_is_the_pair_the_boot_owes() {
    let root = need_db!();
    let db = Db::fresh(&root, "chaos_h6").await;
    chaos_shop(&db).await;
    let log = FaultLog::new();
    let mock = Mock::start().await;
    mock.set_fault_log(log.clone());
    mock.tag("h6-hook");
    db.target("hook", "http", &mock.url(), None, "{}").await;
    join_rule(&db, "h", "hook", "orders").await;
    // No proxies: like h1 and h2 this seed injects nothing at the wire. Its fault is a moment in
    // time — the status save that has to land between the seed's read and its signal.
    let name = "h6_save_between_snapshot_and_kill";
    let mut lazy1 = Lazy::start(name, &db, &[], Some(log.clone()));
    ready_or_skip!(lazy1, 60);
    let sp = Sampler::start(&db, log.clone());
    sp.add_log(&lazy1.log_path);

    // One delivered phase first, so the rows carry a pair this seed caused (not whatever the boot
    // persisted) and so the held flush below is a second window, not the first marks the rule ever
    // had. `drain` is the harness's own claim that the row reached cp1 with every key delivered.
    bulk_orders(&db, 1, 100).await;
    let cp1 = binlog_end(&db).await;
    db.tick().await;
    sp.add_phase("h", "the 100 orders", cp1.clone(), keyset(1, 100), &mock);
    drain(&sp, &lazy1, &db, "h", cp1.clone(), 60).await;
    assert_all_keys(&mock, 1, 100, "H6");
    sp.check();

    // ---- (1) the pre-kill snapshot: what the seed #314 failed read -----------------------
    let (inst0, rule0) = saved_rows(&db, "h").await;
    let (sf, spos) = boot_pair(&inst0, &rule0);
    log.add(format!(
        "h6: pre-kill snapshot — instance {}:{}, rule {}:{}, the boot would take {sf}:{spos}",
        inst0.0, inst0.1, rule0.0, rule0.1
    ));
    // The claim this seed may rest on is the rule row's: `drain` above just proved it reached cp1
    // with every key delivered. The instance row is recorded beside the snapshot but not required to
    // agree with it — P1's own note is the record of an instance row that sat below a rule row the
    // engine had confirmed, and a seed that demanded the two move in lockstep would be a second
    // #314 waiting to happen.
    assert!(
        (rule0.0.as_str(), rule0.1) >= (cp1.0.as_str(), cp1.1),
        "phase 1 was not confirmed before the snapshot: the rule row reads {}:{}, below the \
         checkpoint {}:{} that `drain` just accepted — the pair the seed pins as stale has to be a \
         pair the engine reached by delivering keys, or the newer pair below could be newer than \
         nothing",
        rule0.0,
        rule0.1,
        cp1.0,
        cp1.1
    );

    // ---- (2) the forced save: two transactions after the read, then the held flush ------------
    // Both are on `tick`, a table no rule watches: they move the log and queue no key. They are
    // committed AFTER the snapshot read, so no row the seed just read can already carry their end.
    // Two of them, not one: the seed does not care whether a mark's origin names its own group's
    // start or the boundary before it, only that the floor a held flush pins is above the snapshot
    // by more than one transaction can reach.
    db.tick().await;
    db.tick().await;
    // P1's mid-flush anchor: every next request is accepted and never answered.
    mock.hold_after(0);
    bulk_orders(&db, 101, 400).await;
    let cp2 = binlog_end(&db).await;
    db.tick().await;
    sp.add_phase(
        "h",
        "the 300 held orders",
        cp2.clone(),
        keyset(101, 400),
        &mock,
    );
    wait_for(
        Duration::from_secs(60),
        "the phase-2 flush to reach the target and be held",
        || async { log.has("hold_after fired").then_some(()) },
    )
    .await;

    // THE save this seed exists to force. Until the engine's next status tick (the suite runs the
    // child at `LAZYWF_STATUS_MS=200`) writes them, both rows still carry the snapshot's pair, and
    // the pair the boot owes has not moved: the newer pair is a save in the window between the read
    // above and the kill below, which is the case P1 only ever stumbled into. So the seed waits for
    // it — polling the rows until their minimum differs from the snapshot, an observed event with a
    // bound, no sleep anywhere in sight.
    let moved_at = Instant::now();
    let (mf, mp) = wait_for(
        Duration::from_secs(30),
        "a status save to move the saved pair above the pre-kill snapshot",
        || async {
            let (inst, rule) = saved_rows(&db, "h").await;
            let (f, p) = boot_pair(&inst, &rule);
            ((f.as_str(), p) > (sf.as_str(), spos)).then_some((f, p))
        },
    )
    .await;
    let (inst_m, rule_m) = saved_rows(&db, "h").await;
    log.add(format!(
        "h6: a status save moved the saved pair before the kill: {}:{} -> {mf}:{mp} (the instance \
         row reads {}:{}, the rule row {}:{}), {:?} after the flush was held — the boot owes the \
         newer pair",
        sf,
        spos,
        inst_m.0,
        inst_m.1,
        rule_m.0,
        rule_m.1,
        moved_at.elapsed(),
    ));
    // Nothing was confirmed in this window — the flush is held — so what moved is the floor of the
    // keys that flush carries, and those keys are still owed. A row at or past cp2 here would be a
    // position past unmarked keys, the thing the sampler exists to refuse.
    assert!(
        (rule_m.0.as_str(), rule_m.1) < (cp2.0.as_str(), cp2.1),
        "the held flush was confirmed while its expect was never met: the rule row reads \
         {}:{} after the forced save, at or past the checkpoint {}:{} of the flush the mock never \
         answered",
        rule_m.0,
        rule_m.1,
        cp2.0,
        cp2.1
    );
    sp.check();
    lazy1.kill();
    // The pair the killed engine left behind, from a child that cannot write any more: the signal
    // stops the process, not its session, so the rows are final only once the instance lock is free.
    let lock_at = Instant::now();
    wait_for_instance_lock_free(&db, name).await;
    let lock_held_for = lock_at.elapsed();
    let (inst, rule) = saved_rows(&db, "h").await;
    let (ef, ep) = boot_pair(&inst, &rule);
    // The forced case, and the non-vacuity guard for both comparisons below.
    assert!(
        (ef.as_str(), ep) > (sf.as_str(), spos),
        "h6: the seed never forced its own case — the pair the killed engine left behind is \
         {ef}:{ep} (instance {}:{}, rule {}:{}), the pair read before the kill was {sf}:{spos}. \
         The stale pair and the last pair are then the same comparison and the two shapes this seed \
         exists to tell apart cannot be told apart",
        inst.0,
        inst.1,
        rule.0,
        rule.1,
    );
    assert!(
        (ef.as_str(), ep) >= (mf.as_str(), mp),
        "the saved pair moved backwards between the seed's last read before the kill and the read \
         after it: {mf}:{mp} -> {ef}:{ep} — a killed child writes nothing, so the pair the boot \
         owes cannot sit below the pair the seed watched move"
    );
    assert!(
        (inst.0.as_str(), inst.1) >= (inst0.0.as_str(), inst0.1)
            && (rule.0.as_str(), rule.1) >= (rule0.0.as_str(), rule0.1),
        "a saved row went backwards across the SIGKILL: instance {}:{} -> {}:{}, rule {}:{} -> \
         {}:{}",
        inst0.0,
        inst0.1,
        inst.0,
        inst.1,
        rule0.0,
        rule0.1,
        rule.0,
        rule.1,
    );
    assert!(
        (rule.0.as_str(), rule.1) < (cp2.0.as_str(), cp2.1),
        "the held flush stood confirmed once the child was dead: the rule row reads {}:{} after \
         the kill, at or past the checkpoint {}:{} of the flush the mock never answered",
        rule.0,
        rule.1,
        cp2.0,
        cp2.1,
    );
    // Heal the target before the restart: the re-sent flush has to be answerable.
    mock.heal();
    let mut lazy2 = Lazy::start(name, &db, &[], Some(log.clone()));
    ready_or_skip!(lazy2, 60);
    sp.add_log(&lazy2.log_path);
    drain(&sp, &lazy2, &db, "h", cp2.clone(), 75).await;
    sp.check();

    // ---- (3) the two shapes, both read off the one line the boot wrote ------------------------
    let starts = lazy2.log_lines_matching("starting from the saved positions");
    assert!(
        !starts.is_empty(),
        "the restarted child logged no saved-position start in {:?}",
        lazy2.log_path
    );
    let line = starts.last().unwrap().clone();
    let v: serde_json::Value = serde_json::from_str(&line).expect("json log line");
    let (vf, vpos) = parse_pos(v["fields"]["position"].as_str().unwrap_or_default())
        .unwrap_or_else(|| panic!("the resume line names no position: {line}"));
    // The shape before #314: the resume compared for equality against the pair read BEFORE the
    // kill. It has to be false on this run, and the run has to be one where the product was right
    // — that is the false failure #314 was, replayed on purpose. If it were true, the forced
    // save never became the pair the boot owes and the seed would have nothing to say about the
    // difference between the two shapes.
    assert_ne!(
        (vf.as_str(), vpos),
        (sf.as_str(), spos),
        "h6: the boot resumed at the pre-kill snapshot {sf}:{spos} after all, so the save the seed \
         forced into the window never became the pair the boot owes (the killed child left \
         {ef}:{ep}, its instance row {}:{}, its rule row {}:{}). Without a pair the two shapes \
         disagree about, this seed cannot tell the pre-#314 comparison from the one that replaced it",
        inst.0,
        inst.1,
        rule.0,
        rule.1,
    );
    // The shape #314 left: equality against the pair the killed engine persisted LAST, read with its
    // session closed. Not vacuous, because the pair it names is not the one the seed had in hand
    // before the kill: a boot that resumed at the stale pair fails the line above, and a boot that
    // resumed anywhere else — the head of the log, an off-by-one, one row instead of the minimum of
    // both — fails this one.
    assert_eq!(
        (vf.as_str(), vpos),
        (ef.as_str(), ep),
        "the restarted child did not start at the pair the killed engine persisted last: with its \
         session closed the instance row reads {}:{} and the rule row {}:{}, so `choose_start` had \
         to resume at the minimum {ef}:{ep} (the pre-kill pair {sf}:{spos} is the floor, not the \
         target — re-reading the range the newer row already covers is what that row's `skip_until` \
         skips)",
        inst.0,
        inst.1,
        rule.0,
        rule.1,
    );
    assert!(
        (vf.as_str(), vpos) < (cp2.0.as_str(), cp2.1),
        "the restart resumed at or past the checkpoint of the flush whose expect was never met: it \
         starts at {vf}:{vpos} and the held flush's checkpoint is {}:{} — the keys of that flush are \
         owed, so a resume at or past it is a position past unmarked keys",
        cp2.0,
        cp2.1,
    );
    // And the resume is honest, not merely recent: everything the killed child owed comes out of the
    // re-read, so the pair it resumed at skipped no key.
    assert_all_keys(&mock, 1, 400, "H6");
    eprintln!(
        "H6: forced a save between the snapshot and the kill — the seed read {sf}:{spos}, the \
         engine persisted {mf}:{mp} {:?} into the held flush and died there (its instance lock \
         stayed held {:?} past the SIGKILL), and the boot resumed at the last saved pair {ef}:{ep}. \
         The pre-#314 shape (equality against {sf}:{spos}) fails that line; the #314 shape (equality \
         against {ef}:{ep}) passes it; {} deliveries for 400 write-once keys.",
        moved_at.elapsed(),
        lock_held_for,
        mock.delivery_count(),
    );
    // P5: the first child was SIGKILLed mid-flush, so its frozen flush is no one's undelivered
    // claim, and the second delivered everything it read (the drain above and `sp.check()`).
    assert_no_undelivered(&lazy1);
    assert_no_undelivered(&lazy2);
    lazy2.kill();
    sp.stop();
}

// --------------------------------------------------------------------------- P2 reset

/// The engine's own reset-progress line, as it is persisted in the status row's
/// `reset_state` column while a `for_each` step walks its batches (`src/engine.rs`):
/// `running: step <i>/<n> fp<digest> <name>: <done>/<total> keys: <reason>`. Returns
/// `(step, steps, name, done, total)`.
fn reset_progress(state: &str) -> Option<(u32, u32, String, u64, u64)> {
    let rest = state.strip_prefix("running: step ")?;
    let (step, tail) = rest.split_once('/')?;
    let (steps, tail) = tail.split_once(' ')?;
    // Between the counter and the step name sits the fingerprint digest token
    // (`fp<8 hex>`, see `resume_requested_reset`); step names in this suite never
    // look like it, so a line that carries none is a parse failure, not a silent
    // mis-parse of the name.
    let (_, tail) = tail.split_once(' ')?;
    let (name, tail) = tail.split_once(": ")?;
    let (done, rest) = tail.split_once('/')?;
    let (total, _) = rest.split_once(" keys:")?;
    Some((
        step.parse().ok()?,
        steps.parse().ok()?,
        name.to_owned(),
        done.parse().ok()?,
        total.parse().ok()?,
    ))
}

/// How many times the application was asked at `path` during the run so far. The
/// design §3 gate for a mid-step kill is "the step is not just claimed but observed
/// to be producing calls", and this is the counter taken where those calls land.
fn mock_path_hits(mock: &Mock, path: &str) -> usize {
    mock.requests().iter().filter(|r| r.path == path).count()
}

/// The rule row's `reset_requested` stamp — the operator's own "asked at" value, read back
/// from the table rather than trusted from the write. `None` when the row carries none. The
/// engine never writes this column, so what a test reads back is what the operator wrote.
async fn reset_stamp(db: &Db, rule: &str) -> Option<String> {
    let mut c = db.conn().await;
    let r: Option<Option<String>> = c
        .exec_first(
            "SELECT CAST(reset_requested AS CHAR) FROM lazy_wire_fire_rule WHERE name = ?",
            (rule,),
        )
        .await
        .unwrap();
    quit(c).await;
    r.flatten()
}

/// P2 (design §2): an operator asks for a full re-send — an `UPDATE` writing the rule row's
/// `reset_requested` stamp — while the engine is running, and the kernel does not cooperate:
/// a SIGKILL lands while the
/// snapshot step is demonstrably mid-batch — the status row carries the reset in flight
/// and the step's own `/snap` calls are still arriving and advancing at the application.
/// (The engine marks the row dirty at `pending:` and updates the `running:` progress in
/// memory only — `drive_reset`, `src/engine.rs` — so the step's call counter, not the
/// column, is the mid-step observation; the row is what ties the calls to this flip.)
/// A reset is not a transaction.
///
/// Properties, each with the assertion that says it:
/// * the fault fires inside a live reset: the gate is the in-flight row plus the step's
///   own call counter at the mock, the child answers strictly fewer than all batches
///   before the kill, and the operator's stamp is read back set immediately before it
///   (nothing is asserted about a reset nobody started);
/// * the restarted child starts the interrupted reset over — the step re-runs from the
///   beginning (`/snap` calls for the whole table again, `reset steps start` in its log)
///   and completes with `done:` in the status row;
/// * the request is the operator's write alone: the engine never touches the column, so
///   the stamp the gate read is what the finished rule still carries;
/// * the saved position survives the crash: the second child boots on
///   `starting from the saved positions`;
/// * the work written while the reset was in flight — 200 `orders` keys on a second,
///   disjoint rule — reaches the application exactly once after the restart, and the
///   re-sent snapshot adds no unexplained duplicate (P4 is the sampler's, and the kill
///   and the restart are its fault events).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn p2_sigkill_during_reset() {
    let root = need_db!();
    let db = Db::fresh(&root, "chaos_p2").await;
    chaos_shop(&db).await;
    let log = FaultLog::new();
    let mock = Mock::start().await;
    mock.set_fault_log(log.clone());
    mock.tag("p2-reset");
    let host = server_addr(&root);
    let mainp = FaultProxy::start(&host, "main", Some(log.clone())).await;
    let binp = FaultProxy::start(&host, "binlog", Some(log.clone())).await;
    let qp = FaultProxy::start(&host, "query", Some(log.clone())).await;
    db.target("hook", "http", &mock.url(), None, "{}").await;

    // The reset rule: an announcement step, then a snapshot of all 5 000 `items` keys in
    // batches of 250. The step's own template posts to `/snap`, so the step's calls are
    // countable apart from the rule's ordinary flushes (which go to `/hook`). At the
    // mock's armed delay every batch costs a third of a second, which makes the step
    // last seconds — a window the kill can be *seen* to land inside, not guessed at.
    let total = 5_000;
    let steps = serde_json::json!([
        {
            "name": "announce",
            "once": true,
            "template": "POST /reset-announce HTTP/1.1\n\n"
        },
        {
            "name": "snapshot",
            "for_each": "snapshot",
            "template": "POST /snap HTTP/1.1\n\n{{join keys \",\"}}"
        }
    ]);
    db.exec_params(
        "INSERT INTO lazy_wire_fire_rule (name, target, template, snapshot_keys_sql, \
         batch_max_keys, reset_steps, debounce_ms) VALUES (?, ?, ?, ?, ?, ?, 100)",
        (
            "snap",
            "hook",
            "POST /hook HTTP/1.1\n\n{{join keys \",\"}}",
            "SELECT id AS _key FROM items",
            250u32,
            steps.to_string(),
        ),
    )
    .await;
    db.trigger("snap", "items", Some("{{new.id}}"), None).await;
    // The live rule owns the keys written during the reset window: its own table and
    // key range keep the `items` accounting clean and give the window its own traffic.
    join_rule(&db, "live", "hook", "orders").await;

    bulk_items(&db, 1, total).await;
    let (dsn_main, dsn_bin, dsn_q) = (
        via(&root, mainp.addr(), &db.schema),
        via(&root, binp.addr(), &db.schema),
        via(&root, qp.addr(), &db.schema),
    );
    let mut lazy = Lazy::start(
        "p2_sigkill_during_reset",
        &db,
        &proxy_env(&dsn_main, &dsn_bin, &dsn_q),
        Some(log.clone()),
    );
    ready_or_skip!(lazy, 60);
    let sp = Sampler::start(&db, log.clone());
    sp.add_proxy(&mainp);
    sp.add_proxy(&binp);
    sp.add_proxy(&qp);
    sp.add_log(&lazy.log_path);

    // The precondition the design states: the engine must be genuinely live before the
    // fault — every seeded row delivered once, and no reset already in progress (an
    // old `running:` row would turn this seed into a resume test nobody asked for).
    let cp0 = binlog_end(&db).await;
    db.tick().await;
    sp.add_phase("snap", "seeded rows", cp0.clone(), keyset(1, total), &mock);
    drain(&sp, &lazy, &db, "snap", cp0.clone(), 180).await;
    let before = db
        .status("snap")
        .await
        .expect("snap row after the first drain");
    assert!(
        !before.2.starts_with("running") && !before.2.starts_with("pending"),
        "a reset was already in progress before the fault: reset_state = {:?}",
        before.2
    );

    // The operator's lever, pulled the normal way: an UPDATE of the rule row. The delay
    // is armed first so the snapshot step is slow enough to observe and interrupt.
    mock.delay(300, 3000);
    log.add("operator requests a reset: reset_requested = NOW(6)");
    db.exec("UPDATE lazy_wire_fire_rule SET reset_requested = NOW(6) WHERE name = 'snap'")
        .await;
    let hits0 = mock_path_hits(&mock, "/snap");
    let (state_at_gate, hits_at_gate) = wait_for(
        Duration::from_secs(90),
        "the reset to be observed in flight (the row says pending/running) with the \
         snapshot step's own `/snap` calls at the mock advancing",
        || async {
            let r = db.status("snap").await.unwrap_or_default();
            let hits = mock_path_hits(&mock, "/snap");
            // Which line the row carries is the persist cadence's choice: `start_reset`
            // marks the row dirty at `pending:` and `drive_reset` rewrites the column
            // in memory without ever setting the dirty flag again (`src/engine.rs`), so
            // a poll sees `pending:` or a `running:` frozen wherever the step had got
            // to. The strongest mid-step observation is therefore the step's own calls
            // landing at the application, which is what `hits > hits0` counts; the row
            // standing on a live reset is what ties those calls to this flip.
            let s = &r.2;
            let inside = s.starts_with("pending:") || s.starts_with("running:");
            (inside && hits > hits0).then(|| (s.clone(), hits))
        },
    )
    .await;
    let progress = reset_progress(&state_at_gate);
    if let Some((_, _, _, _done, total_keys)) = &progress {
        assert_eq!(
            *total_keys, total as u64,
            "the snapshot step must walk every row of the table, not a part of it"
        );
    }
    let stamp_at_gate = reset_stamp(&db, "snap").await;
    assert!(
        stamp_at_gate.is_some(),
        "the kill must happen while the operator's request stands in the row — their \
         stamp was not there to read before it"
    );
    let snap_hits_before = mock_path_hits(&mock, "/snap");
    assert!(
        snap_hits_before > hits0,
        "the snapshot step had produced no new call at the mock when the kill was about \
         to land ({hits0} calls before the request, {snap_hits_before} after): the step was \
         never observed running, and a kill outside it would test nothing"
    );
    assert!(
        snap_hits_before < hits0 + total as usize / 250,
        "the first child had already answered the whole snapshot ({snap_hits_before} calls, \
         all {} batches) before the kill: the step was not in flight, and a kill after it \
         would test nothing",
        total as usize / 250
    );

    // Work written between the reset's start and the crash — the keys whose delivery
    // after the restart is the point of the seed.
    log.add(format!(
        "killing child 1 mid-snapshot (row `{state_at_gate}`, {snap_hits_before} step calls \
         answered at the mock), with orders 10001..=10100 written during the reset"
    ));
    bulk_orders(&db, 10_001, 10_100).await;
    let cp_live1 = binlog_end(&db).await;
    db.tick().await;
    sp.add_phase(
        "live",
        "keys written during the reset",
        cp_live1.clone(),
        keyset(10_001, 10_100),
        &mock,
    );
    lazy.kill();

    // The restart finds the same unfinished state in the status row (`running: step 2/2
    // ...: reset_requested`) and must run the reset to its
    // end — the interrupted step from its beginning — before anything is believed delivered.
    let mut lazy2 = Lazy::start(
        "p2_sigkill_during_reset",
        &db,
        &proxy_env(&dsn_main, &dsn_bin, &dsn_q),
        Some(log.clone()),
    );
    ready_or_skip!(lazy2, 60);
    sp.add_log(&lazy2.log_path);
    let starts: Vec<String> = lazy2.log_lines_matching("reset steps start");
    assert!(
        !starts.is_empty(),
        "the restarted child started no reset at all: the status row still said \
         `running:` on the reset that served the operator's request, so the boot had to \
         take it back up ({:?})",
        db.status("snap").await.map(|r| r.2)
    );
    let saved = lazy2.log_lines_matching("starting from the saved positions");
    assert!(
        !saved.is_empty(),
        "the restarted child did not boot on the saved positions: {:?}",
        lazy2.log_path
    );
    // It does not resume the step where it stopped — the interrupted reset starts over,
    // so the step posts the whole table again: the first child answered at most the
    // chunks it got to (the gate saw `{done}`), and the second owes all 20 batches.
    wait_for(
        Duration::from_secs(120),
        "the crashed reset to finish on the second child (reset_state `done:`)",
        || async {
            let r = db.status("snap").await.unwrap_or_default();
            r.2.starts_with("done:").then_some(())
        },
    )
    .await;
    let snap_hits = mock_path_hits(&mock, "/snap");
    assert!(
        snap_hits >= snap_hits_before + total as usize / 250,
        "the snapshot step produced only {} `/snap` calls across the crash ({snap_hits_before} \
         before the kill): the restarted child must re-walk the whole table \
         ({total} keys in batches of 250), not half of it",
        snap_hits
    );
    let done_lines = lazy2.log_lines_matching("reset steps done");
    assert!(
        !done_lines.is_empty(),
        "the status row says done but the child never logged it: {:?}",
        lazy2.log_path
    );
    // The engine never writes the operator's column: the finished rule still carries the
    // very stamp the gate read before the kill.
    assert_eq!(
        reset_stamp(&db, "snap").await,
        stamp_at_gate,
        "lazywf wrote the operator's request stamp"
    );

    // And the window's work arrives: the keys written during the reset (still unconfirmed
    // when the child died) and everything written after, each exactly once — the sampler
    // has policed P4 across the kill (its fault events are in the log), and P1-style
    // byte-exact resume is P1's own claim; here the boot line above is the guard that
    // the second child really started from the saved positions and not from the tail.
    bulk_orders(&db, 10_101, 10_200).await;
    let cp_live2 = binlog_end(&db).await;
    db.tick().await;
    sp.add_phase(
        "live",
        "keys written after the reset",
        cp_live2.clone(),
        keyset(10_101, 10_200),
        &mock,
    );
    drain(&sp, &lazy2, &db, "live", cp_live2.clone(), 120).await;
    sp.check();
    assert_all_keys(&mock, 10_001, 10_200, "P2 live (mid-reset window)");
    assert_all_keys(&mock, 1, total, "P2 snapshot rows");
    let (delivered, repeated) = delivery_report(&mock);
    let at = progress
        .map(|(_, _, _, d, t)| format!("{d}/{t} keys"))
        .unwrap_or_else(|| format!("{hits_at_gate} step calls answered (row `{state_at_gate}`)"));
    eprintln!(
        "P2: killed mid-snapshot at {at}; /snap calls={snap_hits} \
         ({snap_hits_before} before the kill, the rest is the second child's re-walk), \
         deliveries={delivered} with {repeated} keys repeated across the kill window, \
         200 live keys delivered through the crash"
    );
    // Every check P2 accepted on this seed's word is named, the way h1 names the pins it accepted.
    // A rule whose row says a reset is walking is not held to the stream's head for the batches
    // behind the walk's front — the row is what the second child re-walks them from, which is what
    // the `/snap` count above proves — and `h4_sampler_reset_exempt_still_bites` is the seed that
    // keeps that exemption from becoming a way out of P2.
    for line in sp.reset_exemptions() {
        eprintln!("P2: {line}");
    }
    assert_no_undelivered(&lazy);
    assert_no_undelivered(&lazy2);
    lazy2.kill();
    sp.stop();
}

// ------------------------------------------------------------------------ P2b reset resume

/// P2b (the resume half of P2): the same operator request and the same SIGKILL, but a rule
/// whose reset is four steps — an announcement and three `for_each` snapshot steps of 10
/// batches each over the 1 000 `items` keys (`batch_max_keys` = 100), each step posting to
/// its own path. The kill is gated on the PERSISTED row standing on `running: step 3/4
/// fp<digest> snapB: …` with that step's own calls advancing: a step advances only on
/// answered chunks (`on_done`), and a persisted line never runs ahead of the walk, so at that
/// gate the announcement and `snapA` were answered to their last batch. That status row is
/// what says a reset is in flight, asked for or not, so the restarted child continues the
/// run at its recorded step — no further `/reset-announce` and no further `/snapA` call from
/// it (the two counters a walk-from-step-1 recovery moves: this is the assertion that reads
/// red on main), the interrupted `snapB` re-walked whole because its key set died with the
/// process (at-least-once), `snapC` run, the row finishing `done:`, the engine never wrote
/// the operator's stamp, and every `items` key is delivered at least once. Whether the
/// request's own row event replays on this boot changes nothing either way: this rule's
/// saved position has passed it (P2d pins that shape down explicitly), and a replayed one
/// only joins this very run (`serve_request`, `adopt_carried_run`) instead of buying a
/// second walk (#200, #203, #209, #212).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn p2b_sigkill_during_requested_reset_resumes_the_saved_step() {
    let root = need_db!();
    let db = Db::fresh(&root, "chaos_p2b").await;
    chaos_shop(&db).await;
    let log = FaultLog::new();
    let mock = Mock::start().await;
    mock.set_fault_log(log.clone());
    mock.tag("p2b-reset");
    let host = server_addr(&root);
    let mainp = FaultProxy::start(&host, "main", Some(log.clone())).await;
    let binp = FaultProxy::start(&host, "binlog", Some(log.clone())).await;
    let qp = FaultProxy::start(&host, "query", Some(log.clone())).await;
    db.target("hook", "http", &mock.url(), None, "{}").await;

    // Four steps, three of them chunked: the two chunk counts the resumed child must not
    // repeat are the finished step's own (10 `/snapA` calls per walk), and the count it must
    // owe in full is the interrupted step's (10 more `/snapB` calls).
    let total = 1_000;
    let batch = 100u32;
    let chunks = (total / batch) as usize;
    let steps = serde_json::json!([
        {
            "name": "announce",
            "once": true,
            "template": "POST /reset-announce HTTP/1.1\n\n"
        },
        {
            "name": "snapA",
            "for_each": "snapshot",
            "template": "POST /snapA HTTP/1.1\n\n{{join keys \",\"}}"
        },
        {
            "name": "snapB",
            "for_each": "snapshot",
            "template": "POST /snapB HTTP/1.1\n\n{{join keys \",\"}}"
        },
        {
            "name": "snapC",
            "for_each": "snapshot",
            "template": "POST /snapC HTTP/1.1\n\n{{join keys \",\"}}"
        }
    ]);
    db.exec_params(
        "INSERT INTO lazy_wire_fire_rule (name, target, template, snapshot_keys_sql, \
         batch_max_keys, reset_steps, debounce_ms) VALUES (?, ?, ?, ?, ?, ?, 100)",
        (
            "snapr",
            "hook",
            "POST /hook HTTP/1.1\n\n{{join keys \",\"}}",
            "SELECT id AS _key FROM items",
            batch,
            steps.to_string(),
        ),
    )
    .await;
    db.trigger("snapr", "items", Some("{{new.id}}"), None).await;

    bulk_items(&db, 1, total).await;
    let (dsn_main, dsn_bin, dsn_q) = (
        via(&root, mainp.addr(), &db.schema),
        via(&root, binp.addr(), &db.schema),
        via(&root, qp.addr(), &db.schema),
    );
    let mut lazy = Lazy::start(
        "p2b_sigkill_during_requested_reset",
        &db,
        &proxy_env(&dsn_main, &dsn_bin, &dsn_q),
        Some(log.clone()),
    );
    ready_or_skip!(lazy, 60);

    // P2's precondition, taken the same way: the engine genuinely live, the first start's
    // reset drained to `done:` with every step answered, and no reset in progress — an old
    // `running:` row would turn the fault below into a resume nobody asked for.
    wait_for(
        Duration::from_secs(120),
        "the first start's reset to finish (row `done:`, every step answered)",
        || async {
            let r = db.status("snapr").await.unwrap_or_default();
            let walked = mock_path_hits(&mock, "/reset-announce") >= 1
                && mock_path_hits(&mock, "/snapA") >= chunks
                && mock_path_hits(&mock, "/snapB") >= chunks
                && mock_path_hits(&mock, "/snapC") >= chunks;
            (r.2.starts_with("done:") && walked).then_some(())
        },
    )
    .await;
    let before = db.status("snapr").await.expect("row after the first drain");
    assert!(
        !before.2.starts_with("running") && !before.2.starts_with("pending"),
        "a reset was already in progress before the fault: reset_state = {:?}",
        before.2
    );

    // The operator's lever, pulled the normal way, with the mock slow enough that the walk
    // is a window the kill can be seen to land inside.
    mock.delay(300, 3000);
    log.add("operator requests a reset: reset_requested = NOW(6)");
    db.exec("UPDATE lazy_wire_fire_rule SET reset_requested = NOW(6) WHERE name = 'snapr'")
        .await;

    // The gate: the persisted row itself standing on step 3/4 — the third step's listing and
    // batches are the only thing that can put it there — with that step's calls at the mock
    // advancing. The row is written by the engine's own persist (every answered chunk marks
    // it dirty), so this is a condition, not a sleep.
    let snapb0 = mock_path_hits(&mock, "/snapB");
    let (state_at_gate, snapb_at_gate) = wait_for(
        Duration::from_secs(120),
        "the persisted row to stand on `running: step 3/4 fp… snapB` with the step's calls advancing",
        || async {
            let r = db.status("snapr").await.unwrap_or_default();
            let hits = mock_path_hits(&mock, "/snapB");
            let inside = r.2.starts_with("running: step 3/4 ") && r.2.contains(" snapB: ");
            (inside && hits > snapb0).then(|| (r.2.clone(), hits))
        },
    )
    .await;
    // The line a waiting chunk leaves in memory (the loop-top form, `drive_reset`) is what
    // the persist cadence usually catches; accept it, and require the counts only when the
    // batches form is what stood. Between the counter and the name sits the fingerprint
    // digest token, so the name is matched as a word, not right after the counter.
    assert!(
        state_at_gate.starts_with("running: step 3/4 ")
            && state_at_gate.contains(" snapB: ")
            && reset_progress(&state_at_gate).is_none_or(|(step, n, name, _done, tot)| step == 3
                && n == 4
                && name == "snapB"
                && tot == total as u64),
        "the gate row must be the step-3 progress line of a full walk: {state_at_gate:?}"
    );
    let stamp_at_gate = reset_stamp(&db, "snapr").await;
    assert!(
        stamp_at_gate.is_some(),
        "the kill must happen while the operator's request stands in the row — their \
         stamp was not there to read before it"
    );
    // What the gate has proven about the steps before it, read as counters: the requested
    // run answered the announcement and all 10 `snapA` batches (its walk passed them — a
    // step advances only on answered chunks).
    let ann_frozen = mock_path_hits(&mock, "/reset-announce");
    let snapa_frozen = mock_path_hits(&mock, "/snapA");
    let snapc_gate = mock_path_hits(&mock, "/snapC");
    assert_eq!(
        snapa_frozen,
        2 * chunks,
        "the requested run had not answered the finished step's 10 batches at the gate \
         ({snapa_frozen} `/snapA` calls, counting the first start's walk): the gate row did \
         not stand on step 3 of a walk that had passed snapA"
    );
    assert_eq!(
        ann_frozen, 2,
        "the requested run had not answered the announcement at the gate: {ann_frozen}"
    );

    log.add(format!(
        "killing child 1 mid-snapB (row `{state_at_gate}`, step calls at the gate: \
         /snapA={snapa_frozen} /snapB={snapb_at_gate} /snapC={snapc_gate})"
    ));
    lazy.kill();

    // The restart finds the operator's stamp still standing on the rule row and the status
    // row still on the interrupted step: the run that was serving that request continues at
    // its recorded step — the line is the proof, and no boot re-walks the target over steps
    // the dead process had already had confirmed.
    let mut lazy2 = Lazy::start(
        "p2b_sigkill_during_requested_reset",
        &db,
        &proxy_env(&dsn_main, &dsn_bin, &dsn_q),
        Some(log.clone()),
    );
    ready_or_skip!(lazy2, 60);
    assert!(
        !lazy2.log_lines_matching("reset steps start").is_empty(),
        "the restarted child started no reset at all: the status row still said \
         `running:` on the reset that served the operator's request, so the boot had to \
         take it back up ({:?})",
        db.status("snapr").await.map(|r| r.2)
    );
    assert!(
        !lazy2
            .log_lines_matching("starting from the saved positions")
            .is_empty(),
        "the restarted child did not boot on the saved positions: {:?}",
        lazy2.log_path
    );
    wait_for(
        Duration::from_secs(180),
        "the resumed reset to finish (status row `done:`)",
        || async {
            let r = db.status("snapr").await.unwrap_or_default();
            r.2.starts_with("done:").then_some(())
        },
    )
    .await;
    assert!(
        !lazy2.log_lines_matching("reset steps done").is_empty(),
        "the status row says done but the child never logged it: {:?}",
        lazy2.log_path
    );
    // The engine never writes the operator's column: the finished rule still carries the
    // very stamp the gate read before the kill.
    assert_eq!(
        reset_stamp(&db, "snapr").await,
        stamp_at_gate,
        "lazywf wrote the operator's request stamp"
    );

    // THE proof, both read on counters the gate froze: the finished steps were not re-walked
    // (a walk-from-step-1 recovery moves both of these), and the interrupted step re-ran
    // whole. The chunk counts across the kill drop to the remaining steps, not the full one.
    let snapa_after = mock_path_hits(&mock, "/snapA");
    assert_eq!(
        snapa_after, snapa_frozen,
        "the restarted child re-sent the finished snapA step: {snapa_frozen} `/snapA` calls \
         stood answered at the kill, {snapa_after} after the reset finished — the status row \
         still carried the `running:` line of the run that served the request, so its steps \
         before the interrupted one had been target-confirmed and owe no second send"
    );
    let ann_after = mock_path_hits(&mock, "/reset-announce");
    assert_eq!(
        ann_after, ann_frozen,
        "the restarted child re-sent the finished announcement step: {ann_frozen} calls at \
         the kill, {ann_after} after"
    );
    let snapb_after = mock_path_hits(&mock, "/snapB");
    assert!(
        snapb_after >= snapb_at_gate + chunks,
        "the interrupted step must be re-sent whole from its beginning ({chunks} batches): \
         {snapb_at_gate} `/snapB` calls at the gate, {snapb_after} at done"
    );
    let snapc_after = mock_path_hits(&mock, "/snapC");
    assert!(
        snapc_after >= snapc_gate + chunks,
        "the step after the interrupted one never ran: {snapc_gate} `/snapC` calls at the \
         gate, {snapc_after} at done"
    );
    // The line the resume itself prints (`choose_start`, engine.rs), read last so the chunk
    // counts above are what fails a walk-from-step-1 recovery.
    assert!(
        !lazy2
            .log_lines_matching("reset steps resume at step")
            .is_empty(),
        "the restarted child logged no resume of the saved run: {:?}",
        lazy2.log_path
    );
    assert_all_keys(&mock, 1, total, "P2b snapshot rows");
    eprintln!(
        "P2b: killed mid-snapB at `{state_at_gate}`; the restarted child resumed at step 3 \
         (finished steps added 0 calls: /reset-announce {ann_frozen}->{ann_after}, /snapA \
         {snapa_frozen}->{snapa_after}; interrupted + trailing steps answered {} /snapB and \
         {} /snapC calls across the kill)",
        snapb_after - snapb_at_gate,
        snapc_after - snapc_gate
    );
    assert_no_undelivered(&lazy);
    assert_no_undelivered(&lazy2);
    lazy2.kill();
}

// ------------------------------------------------------------------------ P2c unrequested reset resume

/// P2c (the resume half of the runs that started on their own): P2b's four steps, the same
/// paths and chunk counts — but no operator request anywhere. The reset is the first start's
/// own walk: the rule row stands in the table before the child ever starts, and the reason
/// `choose_start` writes is "first start". The kill lands mid the third step once the rule
/// and the instance rows are persisted — the restart must boot on their positions, which is
/// the one thing the resume leans on (the rows are the rule's confirmed point, and the
/// crashed child wrote them itself: nothing unconfirmed sits below them, `rule_pos` floors
/// the persisted position at the core's oldest unflushed mark). The restarted child must
/// continue the run there — no further `/reset-announce` and no further `/snapA` call from
/// it (the two counters a walk-from-step-1 recovery moves: these read red on main), the
/// interrupted `snapB` re-walked whole because its key set died with the process
/// (at-least-once), `snapC` run, the row finishing `done:` — the proof P2b holds for the
/// requested run, held now for one that started on its own. A boot that loses the rule's
/// continuity again refuses this resume (no candidate, no `skip_until`, fresh step-0 run);
/// that direction is P2's claim.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn p2c_sigkill_during_unrequested_reset_resumes_the_saved_step() {
    let root = need_db!();
    let db = Db::fresh(&root, "chaos_p2c").await;
    chaos_shop(&db).await;
    let log = FaultLog::new();
    let mock = Mock::start().await;
    mock.set_fault_log(log.clone());
    mock.tag("p2c-reset");
    let host = server_addr(&root);
    let mainp = FaultProxy::start(&host, "main", Some(log.clone())).await;
    let binp = FaultProxy::start(&host, "binlog", Some(log.clone())).await;
    let qp = FaultProxy::start(&host, "query", Some(log.clone())).await;
    db.target("hook", "http", &mock.url(), None, "{}").await;

    // P2b's four steps, three of them chunked: the two chunk counts the resumed child must
    // not repeat are the finished step's own (10 `/snapA` calls per walk), and the count it
    // must owe in full is the interrupted step's (10 more `/snapB` calls). The row carries
    // no request: this walk is the boot's own.
    let total = 1_000;
    let batch = 100u32;
    let chunks = (total / batch) as usize;
    let steps = serde_json::json!([
        {
            "name": "announce",
            "once": true,
            "template": "POST /reset-announce HTTP/1.1\n\n"
        },
        {
            "name": "snapA",
            "for_each": "snapshot",
            "template": "POST /snapA HTTP/1.1\n\n{{join keys \",\"}}"
        },
        {
            "name": "snapB",
            "for_each": "snapshot",
            "template": "POST /snapB HTTP/1.1\n\n{{join keys \",\"}}"
        },
        {
            "name": "snapC",
            "for_each": "snapshot",
            "template": "POST /snapC HTTP/1.1\n\n{{join keys \",\"}}"
        }
    ]);
    db.exec_params(
        "INSERT INTO lazy_wire_fire_rule (name, target, template, snapshot_keys_sql, \
         batch_max_keys, reset_steps, debounce_ms) VALUES (?, ?, ?, ?, ?, ?, 100)",
        (
            "snapu",
            "hook",
            "POST /hook HTTP/1.1\n\n{{join keys \",\"}}",
            "SELECT id AS _key FROM items",
            batch,
            steps.to_string(),
        ),
    )
    .await;
    db.trigger("snapu", "items", Some("{{new.id}}"), None).await;

    // The rows are seeded before the child ever starts: they are older than any position
    // the stream could replay from, and the snapshot steps' own reads are their only
    // coverage — the exact shape that would lose keys if a restart skipped finished steps
    // it could not vouch for.
    bulk_items(&db, 1, total).await;
    // The mock is slow before the first walk begins: every answered chunk costs 600 ms, so
    // a ten-chunk step runs some six seconds — wider than the five-second persist cycle —
    // and the kill can be *seen* to land inside the step.
    mock.delay(600, 3000);

    let (dsn_main, dsn_bin, dsn_q) = (
        via(&root, mainp.addr(), &db.schema),
        via(&root, binp.addr(), &db.schema),
        via(&root, qp.addr(), &db.schema),
    );
    let mut lazy = Lazy::start(
        "p2c_sigkill_during_unrequested_reset",
        &db,
        &proxy_env(&dsn_main, &dsn_bin, &dsn_q),
        Some(log.clone()),
    );
    ready_or_skip!(lazy, 60);

    // The gate, read as P2b reads it: the persisted row standing on step 3/4 with the
    // third step's own calls advancing — plus the two positions the resume needs, both
    // status rows written. A "first start" boot claimed no position to begin with: only
    // what the crashed child persisted itself can keep the restart's replay at or below
    // every unconfirmed change, and these rows are that persisted word.
    let (state_at_gate, snapb_at_gate) = wait_for(
        Duration::from_secs(180),
        "the first start's reset to stand on `running: step 3/4 fp… snapB` in the persisted \
         row with the step's calls advancing and both status rows written",
        || async {
            let r = db.status("snapu").await.unwrap_or_default();
            let star = db.status("*").await.unwrap_or_default();
            let hits = mock_path_hits(&mock, "/snapB");
            let inside = r.2.starts_with("running: step 3/4 ") && r.2.contains(" snapB: ");
            let saved = !r.0.is_empty() && r.1 > 0 && !star.0.is_empty() && star.1 > 0;
            (inside && saved && hits > 0).then(|| (r.2.clone(), hits))
        },
    )
    .await;
    // The batches form is what the persist cadence usually catches; the loop-top form is
    // equally a step-3 line, and the counter only checks when keys are there to check.
    assert!(
        state_at_gate.starts_with("running: step 3/4 ")
            && state_at_gate.contains(" snapB: ")
            && reset_progress(&state_at_gate).is_none_or(|(step, n, name, _done, tot)| step == 3
                && n == 4
                && name == "snapB"
                && tot == total as u64),
        "the gate row must be the step-3 progress line of a full walk: {state_at_gate:?}"
    );
    assert_eq!(
        reset_stamp(&db, "snapu").await,
        None,
        "this seed never asks for a reset — the walk under the kill must be the boot's own, \
         not the operator's"
    );
    // What the gate has proven about the steps before it, read as counters: the walk
    // answered the announcement and all 10 `snapA` batches (a step advances only on
    // answered chunks, so its passing step 3 is the proof).
    let ann_frozen = mock_path_hits(&mock, "/reset-announce");
    let snapa_frozen = mock_path_hits(&mock, "/snapA");
    let snapc_gate = mock_path_hits(&mock, "/snapC");
    assert_eq!(
        snapa_frozen, chunks,
        "the first start's walk had not answered the finished step's 10 batches at the gate \
         ({snapa_frozen} `/snapA` calls): the gate row did not stand on step 3 of a walk that \
         had passed snapA"
    );
    assert_eq!(
        ann_frozen, 1,
        "the first start's walk had not answered the announcement at the gate: {ann_frozen}"
    );

    log.add(format!(
        "killing child 1 mid-snapB of the first start's own reset (row `{state_at_gate}`, \
         step calls at the gate: /snapA={snapa_frozen} /snapB={snapb_at_gate} \
         /snapC={snapc_gate})"
    ));
    lazy.kill();

    // The restart finds the row still on the interrupted step and no request in the rule
    // row: the boot takes the run up as its own carry-over and continues it at its step.
    let mut lazy2 = Lazy::start(
        "p2c_sigkill_during_unrequested_reset",
        &db,
        &proxy_env(&dsn_main, &dsn_bin, &dsn_q),
        Some(log.clone()),
    );
    ready_or_skip!(lazy2, 60);
    assert!(
        !lazy2.log_lines_matching("reset steps start").is_empty(),
        "the restarted child started no reset at all: the status row still said `running:`, \
         so it had to ({:?})",
        db.status("snapu").await.map(|r| r.2)
    );
    assert!(
        !lazy2
            .log_lines_matching("first start (resumed after restart)")
            .is_empty(),
        "the restarted child did not take the crashed run up as the boot's carry-over: {:?}",
        lazy2.log_path
    );
    assert!(
        !lazy2
            .log_lines_matching("starting from the saved positions")
            .is_empty(),
        "the restarted child did not boot on the saved positions — the resume reads a rule \
         that kept its position, and a boot that lost it again would have replayed from the \
         tail: {:?}",
        lazy2.log_path
    );
    wait_for(
        Duration::from_secs(180),
        "the resumed reset to finish (status row `done:`)",
        || async {
            let r = db.status("snapu").await.unwrap_or_default();
            r.2.starts_with("done:").then_some(())
        },
    )
    .await;
    assert!(
        !lazy2.log_lines_matching("reset steps done").is_empty(),
        "the status row says done but the child never logged it: {:?}",
        lazy2.log_path
    );

    // THE proof, both read on counters the gate froze: the finished steps were not
    // re-walked (a walk-from-step-1 recovery moves both of these), and the interrupted
    // step re-ran whole. The chunk counts across the kill drop to the remaining steps, not
    // the full one.
    let snapa_after = mock_path_hits(&mock, "/snapA");
    assert_eq!(
        snapa_after, snapa_frozen,
        "the restarted child re-sent the finished snapA step: {snapa_frozen} `/snapA` calls \
         stood answered at the kill, {snapa_after} after the reset finished — the rule kept \
         its position and the row carried this very def, so the steps before the interrupted \
         one had been target-confirmed and owe no second send"
    );
    let ann_after = mock_path_hits(&mock, "/reset-announce");
    assert_eq!(
        ann_after, ann_frozen,
        "the restarted child re-sent the finished announcement step: {ann_frozen} calls at \
         the kill, {ann_after} after"
    );
    let snapb_after = mock_path_hits(&mock, "/snapB");
    assert!(
        snapb_after >= snapb_at_gate + chunks,
        "the interrupted step must be re-sent whole from its beginning ({chunks} batches): \
         {snapb_at_gate} `/snapB` calls at the gate, {snapb_after} at done"
    );
    let snapc_after = mock_path_hits(&mock, "/snapC");
    assert!(
        snapc_after >= snapc_gate + chunks,
        "the step after the interrupted one never ran: {snapc_gate} `/snapC` calls at the \
         gate, {snapc_after} at done"
    );
    // The line the resume itself prints (`choose_start`, engine.rs), read last so the
    // chunk counts above are what fails a walk-from-step-1 recovery.
    assert!(
        !lazy2
            .log_lines_matching("reset steps resume at step")
            .is_empty(),
        "the restarted child logged no resume of the saved run: {:?}",
        lazy2.log_path
    );
    assert_all_keys(&mock, 1, total, "P2c snapshot rows");
    eprintln!(
        "P2c: killed mid-snapB of the first start's own reset at `{state_at_gate}`; the \
         restarted child resumed at step 3 (finished steps added 0 calls: /reset-announce \
         {ann_frozen}->{ann_after}, /snapA {snapa_frozen}->{snapa_after}; interrupted and \
         trailing steps answered {} /snapB and {} /snapC calls across the kill)",
        snapb_after - snapb_at_gate,
        snapc_after - snapc_gate
    );
    assert_no_undelivered(&lazy);
    assert_no_undelivered(&lazy2);
    lazy2.kill();
}

// ------------------------------------------------- P2d requested reset resume, position past the request

/// P2d (the shape P2b rests on, pinned down): P2b's rule, steps, paths and chunk counts,
/// the same operator `UPDATE` and the same SIGKILL mid-`snapB` — but here the restart's
/// saved position is made to sit PROVENLY past the write that asked for the reset: the
/// binlog end is read right after that `UPDATE` commits, a transaction on a table of the
/// test's own moves the stream above it, and the gate accepts the kill only once the
/// persisted status row stands on `running: step 3/4 fp<digest> snapB: …` with a position
/// above that mark. So the request event sits below everything this boot replays: no row
/// event tells it about the request, and none needs to — the `running:` line is what says a
/// reset is in flight, and the boot must continue that run at its recorded step all the
/// same. The restarted child must send no further `/reset-announce` and no further `/snapA`
/// (the two counters a walk-from-step-1 recovery moves), re-walk the interrupted `snapB`
/// whole (at-least-once), run `snapC`, finish the row `done:`, leave the operator's stamp
/// untouched, and deliver every `items` key at least once (#200, #203, #209, #212).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn p2d_sigkill_during_requested_reset_resumes_with_the_position_past_the_request() {
    let root = need_db!();
    let db = Db::fresh(&root, "chaos_p2d").await;
    chaos_shop(&db).await;
    let log = FaultLog::new();
    let mock = Mock::start().await;
    mock.set_fault_log(log.clone());
    mock.tag("p2d-reset");
    let host = server_addr(&root);
    let mainp = FaultProxy::start(&host, "main", Some(log.clone())).await;
    let binp = FaultProxy::start(&host, "binlog", Some(log.clone())).await;
    let qp = FaultProxy::start(&host, "query", Some(log.clone())).await;
    db.target("hook", "http", &mock.url(), None, "{}").await;

    // P2b's four steps and counts, unchanged.
    let total = 1_000;
    let batch = 100u32;
    let chunks = (total / batch) as usize;
    let steps = serde_json::json!([
        {
            "name": "announce",
            "once": true,
            "template": "POST /reset-announce HTTP/1.1\n\n"
        },
        {
            "name": "snapA",
            "for_each": "snapshot",
            "template": "POST /snapA HTTP/1.1\n\n{{join keys \",\"}}"
        },
        {
            "name": "snapB",
            "for_each": "snapshot",
            "template": "POST /snapB HTTP/1.1\n\n{{join keys \",\"}}"
        },
        {
            "name": "snapC",
            "for_each": "snapshot",
            "template": "POST /snapC HTTP/1.1\n\n{{join keys \",\"}}"
        }
    ]);
    db.exec_params(
        "INSERT INTO lazy_wire_fire_rule (name, target, template, snapshot_keys_sql, \
         batch_max_keys, reset_steps, debounce_ms) VALUES (?, ?, ?, ?, ?, ?, 100)",
        (
            "snapr",
            "hook",
            "POST /hook HTTP/1.1\n\n{{join keys \",\"}}",
            "SELECT id AS _key FROM items",
            batch,
            steps.to_string(),
        ),
    )
    .await;
    db.trigger("snapr", "items", Some("{{new.id}}"), None).await;

    bulk_items(&db, 1, total).await;
    let (dsn_main, dsn_bin, dsn_q) = (
        via(&root, mainp.addr(), &db.schema),
        via(&root, binp.addr(), &db.schema),
        via(&root, qp.addr(), &db.schema),
    );
    let mut lazy = Lazy::start(
        "p2d_sigkill_during_requested_reset",
        &db,
        &proxy_env(&dsn_main, &dsn_bin, &dsn_q),
        Some(log.clone()),
    );
    ready_or_skip!(lazy, 60);

    // P2b's precondition: the first start's reset drained to `done:` with every step
    // answered, and no reset in progress.
    wait_for(
        Duration::from_secs(120),
        "the first start's reset to finish (row `done:`, every step answered)",
        || async {
            let r = db.status("snapr").await.unwrap_or_default();
            let walked = mock_path_hits(&mock, "/reset-announce") >= 1
                && mock_path_hits(&mock, "/snapA") >= chunks
                && mock_path_hits(&mock, "/snapB") >= chunks
                && mock_path_hits(&mock, "/snapC") >= chunks;
            (r.2.starts_with("done:") && walked).then_some(())
        },
    )
    .await;
    let before = db.status("snapr").await.expect("row after the first drain");
    assert!(
        !before.2.starts_with("running") && !before.2.starts_with("pending"),
        "a reset was already in progress before the fault: reset_state = {:?}",
        before.2
    );

    // The operator's lever, then the mark the position must pass: the binlog end as the
    // `UPDATE` stood committed, and one transaction of the test's own above it — a table
    // the engine watches nowhere, so it moves the stream and nothing else.
    mock.delay(300, 3000);
    log.add("operator requests a reset: reset_requested = NOW(6)");
    db.exec("UPDATE lazy_wire_fire_rule SET reset_requested = NOW(6) WHERE name = 'snapr'")
        .await;
    let req_end = binlog_end(&db).await;
    db.tick().await;

    // The gate: the persisted row standing on step 3/4 with the step's calls advancing AND
    // its position past `req_end` — the proof the request event sits below what a restart
    // can replay. The row is written by the engine's own persist, so all three are
    // conditions, not sleeps.
    let snapb0 = mock_path_hits(&mock, "/snapB");
    let (state_at_gate, snapb_at_gate, pos_at_gate) = wait_for(
        Duration::from_secs(120),
        "the persisted row to stand on `running: step 3/4 fp… snapB` past the request's binlog end",
        || async {
            let r = db.status("snapr").await.unwrap_or_default();
            let hits = mock_path_hits(&mock, "/snapB");
            let inside = r.2.starts_with("running: step 3/4 ") && r.2.contains(" snapB: ");
            let past = (r.0.as_str(), r.1) > (req_end.0.as_str(), req_end.1);
            (inside && hits > snapb0 && past).then(|| (r.2.clone(), hits, (r.0.clone(), r.1)))
        },
    )
    .await;
    assert!(
        state_at_gate.starts_with("running: step 3/4 ")
            && state_at_gate.contains(" snapB: ")
            && reset_progress(&state_at_gate).is_none_or(|(step, n, name, _done, tot)| step == 3
                && n == 4
                && name == "snapB"
                && tot == total as u64),
        "the gate row must be the step-3 progress line of a full walk: {state_at_gate:?}"
    );
    log.add(format!(
        "saved position {}:{} stands past the request (binlog end at its commit: {}:{})",
        pos_at_gate.0, pos_at_gate.1, req_end.0, req_end.1
    ));
    let stamp_at_gate = reset_stamp(&db, "snapr").await;
    assert!(
        stamp_at_gate.is_some(),
        "the kill must happen while the operator's request stands in the row — their \
         stamp was not there to read before it"
    );
    // What the gate has proven about the steps before it, read as counters: the requested
    // run answered the announcement and all 10 `snapA` batches (its walk passed them — a
    // step advances only on answered chunks).
    let ann_frozen = mock_path_hits(&mock, "/reset-announce");
    let snapa_frozen = mock_path_hits(&mock, "/snapA");
    let snapc_gate = mock_path_hits(&mock, "/snapC");
    assert_eq!(
        snapa_frozen,
        2 * chunks,
        "the requested run had not answered the finished step's 10 batches at the gate \
         ({snapa_frozen} `/snapA` calls, counting the first start's walk): the gate row did \
         not stand on step 3 of a walk that had passed snapA"
    );
    assert_eq!(
        ann_frozen, 2,
        "the requested run had not answered the announcement at the gate: {ann_frozen}"
    );

    log.add(format!(
        "killing child 1 mid-snapB (row `{state_at_gate}`, step calls at the gate: \
         /snapA={snapa_frozen} /snapB={snapb_at_gate} /snapC={snapc_gate})"
    ));
    lazy.kill();

    // The restart replays from a position above the request event — no row event speaks of
    // the request on this boot — and still owes the walk it carries the step that line
    // records: the status row alone says the reset is in flight.
    let mut lazy2 = Lazy::start(
        "p2d_sigkill_during_requested_reset",
        &db,
        &proxy_env(&dsn_main, &dsn_bin, &dsn_q),
        Some(log.clone()),
    );
    ready_or_skip!(lazy2, 60);
    assert!(
        !lazy2.log_lines_matching("reset steps start").is_empty(),
        "the restarted child started no reset at all: the status row still said \
         `running:` on the reset that served the operator's request, so the boot had to \
         take it back up ({:?})",
        db.status("snapr").await.map(|r| r.2)
    );
    assert!(
        !lazy2
            .log_lines_matching("starting from the saved positions")
            .is_empty(),
        "the restarted child did not boot on the saved positions: {:?}",
        lazy2.log_path
    );
    wait_for(
        Duration::from_secs(180),
        "the resumed reset to finish (status row `done:`)",
        || async {
            let r = db.status("snapr").await.unwrap_or_default();
            r.2.starts_with("done:").then_some(())
        },
    )
    .await;
    assert!(
        !lazy2.log_lines_matching("reset steps done").is_empty(),
        "the status row says done but the child never logged it: {:?}",
        lazy2.log_path
    );
    // The engine never writes the operator's column: the finished rule still carries the
    // very stamp the gate read before the kill.
    assert_eq!(
        reset_stamp(&db, "snapr").await,
        stamp_at_gate,
        "lazywf wrote the operator's request stamp"
    );

    // THE proof, both counters the gate froze standing where the kill left them: the
    // position-past-the-event boot resumed at the recorded step, it did not re-walk.
    let snapa_after = mock_path_hits(&mock, "/snapA");
    assert_eq!(
        snapa_after, snapa_frozen,
        "the restarted child re-sent the finished snapA step although no request event \
         replayed under its position: {snapa_frozen} `/snapA` calls stood answered at the \
         kill, {snapa_after} after the reset finished — the `running:` line vouches for the \
         steps before the interrupted one, whoever asked"
    );
    let ann_after = mock_path_hits(&mock, "/reset-announce");
    assert_eq!(
        ann_after, ann_frozen,
        "the restarted child re-sent the finished announcement step: {ann_frozen} calls at \
         the kill, {ann_after} after"
    );
    let snapb_after = mock_path_hits(&mock, "/snapB");
    assert!(
        snapb_after >= snapb_at_gate + chunks,
        "the interrupted step must be re-sent whole from its beginning ({chunks} batches): \
         {snapb_at_gate} `/snapB` calls at the gate, {snapb_after} at done"
    );
    let snapc_after = mock_path_hits(&mock, "/snapC");
    assert!(
        snapc_after >= snapc_gate + chunks,
        "the step after the interrupted one never ran: {snapc_gate} `/snapC` calls at the \
         gate, {snapc_after} at done"
    );
    // The line the resume itself prints (`choose_start`, engine.rs), read last.
    assert!(
        !lazy2
            .log_lines_matching("reset steps resume at step")
            .is_empty(),
        "the restarted child logged no resume of the saved run: {:?}",
        lazy2.log_path
    );
    assert_all_keys(&mock, 1, total, "P2d snapshot rows");
    eprintln!(
        "P2d: killed mid-snapB at `{state_at_gate}` with the saved position {}:{} past the \
         request ({}:{}); the restarted child resumed at step 3 (finished steps added 0 \
         calls: /reset-announce {ann_frozen}->{ann_after}, /snapA {snapa_frozen}->\
         {snapa_after}; interrupted + trailing steps answered {} /snapB and {} /snapC calls \
         across the kill)",
        pos_at_gate.0,
        pos_at_gate.1,
        req_end.0,
        req_end.1,
        snapb_after - snapb_at_gate,
        snapc_after - snapc_gate
    );
    assert_no_undelivered(&lazy);
    assert_no_undelivered(&lazy2);
    lazy2.kill();
}

// ------------------------------------------------------------------------ P3 SIGTERM

/// P3 (design §2): the cheap shutdown control. The engine takes a SIGTERM while a batch
/// is demonstrably in flight at the target (the mock is answering 1 500 ms late and has
/// already taken the phase-3 request), and the stop-grace budget is `LAZYWF_STOP_GRACE_MS
/// = 3000` (`fault::Lazy::start`). This is the only place the suite asserts the *exit
/// code*: a chaos restart by SIGKILL never has one.
///
/// Properties, each with the assertion that says it:
/// * `Stop::Exited(0)` — not a signal death, not nonzero (P3's exit-code half);
/// * the stop took longer than the in-flight call's remaining wait (the engine really
///   waited for the running action) and well inside the grace plus slack;
/// * the child logged `shutdown requested` and `stopped` as JSON lines (the shutdown
///   path ran, in order, on its own);
/// * the in-flight batch was delivered exactly once and its keys survived into the next
///   child — which is asserted behaviourally: the restarted child boots on
///   `starting from the saved positions` at the saved row and replays nothing (every
///   key of the run, 1..=301, counted exactly once at the mock).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn p3_graceful_sigterm() {
    let root = need_db!();
    let db = Db::fresh(&root, "chaos_p3").await;
    chaos_shop(&db).await;
    let log = FaultLog::new();
    let mock = Mock::start().await;
    mock.set_fault_log(log.clone());
    mock.tag("p3-term");
    let host = server_addr(&root);
    let mainp = FaultProxy::start(&host, "main", Some(log.clone())).await;
    let binp = FaultProxy::start(&host, "binlog", Some(log.clone())).await;
    let qp = FaultProxy::start(&host, "query", Some(log.clone())).await;
    db.target("hook", "http", &mock.url(), None, "{}").await;
    join_rule(&db, "o", "hook", "orders").await;
    let (dsn_main, dsn_bin, dsn_q) = (
        via(&root, mainp.addr(), &db.schema),
        via(&root, binp.addr(), &db.schema),
        via(&root, qp.addr(), &db.schema),
    );
    let mut lazy = Lazy::start(
        "p3_graceful_sigterm",
        &db,
        &proxy_env(&dsn_main, &dsn_bin, &dsn_q),
        Some(log.clone()),
    );
    ready_or_skip!(lazy, 60);
    let sp = Sampler::start(&db, log.clone());
    sp.add_proxy(&mainp);
    sp.add_proxy(&binp);
    sp.add_proxy(&qp);
    sp.add_log(&lazy.log_path);

    // Two phases drain normally first: the saved position the next child must find.
    for phase in 0..2u32 {
        let (from, to) = (1 + phase * 100, (phase + 1) * 100);
        bulk_orders(&db, from, to).await;
        let cp = binlog_end(&db).await;
        db.tick().await;
        sp.add_phase(
            "o",
            &format!("phase {}", phase + 1),
            cp.clone(),
            keyset(from, to),
            &mock,
        );
        drain(&sp, &lazy, &db, "o", cp.clone(), 60).await;
    }

    // The in-flight window: every request is answered 1 500 ms after it arrives, inside
    // the target's own 3 000 ms timeout (a late-but-complete answer is still a delivery)
    // and inside the stop grace. SIGTERM may only be sent once the mock has *taken* the
    // phase-3 request and the rule is still unconfirmed — an event, never a sleep.
    mock.delay(1_500, 3_000);
    bulk_orders(&db, 201, 300).await;
    let cp3 = binlog_end(&db).await;
    db.tick().await;
    sp.add_phase(
        "o",
        "phase 3 (in flight at the signal)",
        cp3.clone(),
        keyset(201, 300),
        &mock,
    );
    wait_for(
        Duration::from_secs(60),
        "the phase-3 flush to be in flight at the mock (taken, unanswered, firing)",
        || async {
            let in_flight = mock
                .requests()
                .iter()
                .any(|r| r.path == "/hook" && r.body.split(',').any(|k| k.trim() == "201"));
            let row = db.status("o").await.map(|(f, p, _, _)| (f, p));
            let firing = lazy.status().await["rules"]["o"]["firing"].as_bool() == Some(true);
            (in_flight && firing && row.is_some_and(|r| r < cp3.clone())).then_some(())
        },
    )
    .await;
    log.add("SIGTERM sent while the phase-3 batch is in flight at the mock");
    let t_stop = Instant::now();
    let stop = lazy.term().await;
    let elapsed = t_stop.elapsed();
    if stop.is_environment_kill() {
        eprintln!("P3: SKIPPED BY ENVIRONMENT — the harness's child was taken; see tmp/out/chaos/env-aborts.log");
        return;
    }
    // The exit code, which only a clean shutdown has.
    assert!(
        matches!(stop, Stop::Exited(0)),
        "P3: SIGTERM with an in-flight batch ended {stop:?}, not a clean exit 0"
    );
    // The running action was waited for, not abandoned: the mock answers 1 500 ms after
    // the request arrives and the signal went out just after it did, so a stop that
    // finished in a flash had not waited for the lane. And the whole stop fits inside
    // the 3 000 ms grace with slack.
    assert!(
        elapsed >= Duration::from_millis(700),
        "P3: the child exited {elapsed:?} after SIGTERM although the in-flight call was \
         armed to answer 1 500 ms after arriving: the shutdown did not wait for the \
         running action before persisting"
    );
    assert!(
        elapsed <= Duration::from_millis(3_000 + 1_500),
        "P3: the stop took {elapsed:?}, beyond the 3 000 ms stop grace plus 1 500 ms of \
         harness slack — the engine ignored its deadline as much as a too-fast exit does"
    );
    // The child's own account of the shutdown, as JSON lines (`LAZYWF_LOG_FORMAT=json`).
    let requested = lazy.log_lines_matching("shutdown requested");
    assert_eq!(
        requested.len(),
        1,
        "P3: {} `shutdown requested` lines (the watcher logs exactly one): {:?}",
        requested.len(),
        lazy.log_path
    );
    let v: serde_json::Value = serde_json::from_str(&requested[0]).expect("json log line");
    assert_eq!(
        v["fields"]["message"].as_str(),
        Some("shutdown requested"),
        "the line matching `shutdown requested` is not the watcher's message: {v}"
    );
    let stopped = lazy.log_lines_matching("\"stopped\"");
    assert!(
        stopped.iter().any(|l| {
            serde_json::from_str::<serde_json::Value>(l)
                .ok()
                .filter(|v| v["fields"]["message"].as_str() == Some("stopped"))
                .is_some()
        }),
        "P3: no `stopped` message after the lane drained: {:?}",
        lazy.log_path
    );
    // The in-flight batch landed exactly once despite the signal — no lost and no
    // double-sent answer on the shutdown path.
    sp.check();
    assert_all_keys(&mock, 1, 300, "P3 (in-flight batch delivered)");

    // The position the next child resumes from: read after the clean exit, and the pair
    // `choose_start` takes its minimum over (P1's reading).
    db.tick().await;
    wait_row_past(&db, "o", &cp3.clone(), 30).await;
    let (pf, pp, _, _) = db.status("o").await.expect("rule row after the clean stop");
    let (sf, spos) = instance_row(&db)
        .await
        .expect("instance row after the clean stop");
    let (ef, ep) = if (sf.as_str(), spos) <= (pf.as_str(), pp) {
        (sf.clone(), spos)
    } else {
        (pf.clone(), pp)
    };

    // The second child: boots on the saved positions and re-delivers nothing — the
    // behavioural form of "the batch that confirmed before the exit was saved". One
    // more key proves the child is really streaming (an absence asserted against a
    // child that never woke would prove nothing), and then the exact-once count over
    // the whole run is the replay check.
    let mut lazy2 = Lazy::start(
        "p3_graceful_sigterm",
        &db,
        &proxy_env(&dsn_main, &dsn_bin, &dsn_q),
        Some(log.clone()),
    );
    ready_or_skip!(lazy2, 60);
    sp.add_log(&lazy2.log_path);
    let starts = lazy2.log_lines_matching("starting from the saved positions");
    assert!(
        !starts.is_empty(),
        "the restarted child did not boot on the saved positions: {:?}",
        lazy2.log_path
    );
    let line = starts.last().unwrap().clone();
    let v: serde_json::Value = serde_json::from_str(&line).expect("json log line");
    assert_eq!(
        v["fields"]["position"].as_str(),
        Some(format!("{ef}:{ep}").as_str()),
        "the restarted child did not resume at the minimum of the two saved rows \
         (instance {sf}:{spos}, rule {pf}:{pp})"
    );
    bulk_orders(&db, 301, 301).await;
    let cp4 = binlog_end(&db).await;
    db.tick().await;
    sp.add_phase(
        "o",
        "phase 4 (second child)",
        cp4.clone(),
        keyset(301, 301),
        &mock,
    );
    drain(&sp, &lazy2, &db, "o", cp4.clone(), 60).await;
    sp.check();
    assert_all_keys(&mock, 1, 301, "P3 (second child)");
    let mut seen: BTreeMap<String, usize> = BTreeMap::new();
    for (_, keys) in mock.deliveries() {
        for k in keys {
            *seen.entry(k).or_insert(0) += 1;
        }
    }
    let replayed: Vec<String> = (1..=301)
        .map(|i| i.to_string())
        .filter(|k| seen.get(k).copied().unwrap_or(0) != 1)
        .collect();
    assert!(
        replayed.is_empty(),
        "P3: {} keys were not delivered exactly once across the graceful stop and restart \
         (e.g. {:?}): a key whose flush confirmed before the SIGTERM must not be re-sent \
         by the next child, and one that was lost has no excuse either",
        replayed.len(),
        replayed.iter().take(5).collect::<Vec<_>>()
    );
    eprintln!(
        "P3: exit 0 in {elapsed:?} (stop grace 3 s, in-flight call 1.5 s), {} deliveries for \
         301 keys, each exactly once; the next child resumed at {ef}:{ep}",
        mock.delivery_count()
    );
    assert_no_undelivered(&lazy);
    assert_no_undelivered(&lazy2);
    lazy2.kill();
    sp.stop();
}

// ---------------------------------------------------------------- P4: the stop budget under a
// ---------------------------------------------------------------- source that cannot answer (the
// ---------------------------------------------------------------- connect and the control plane)

/// The stop budget a well-behaved child fits inside when the fault is armed: the harness's
/// `LAZYWF_STOP_GRACE_MS` (3 s) plus one `CONTROL_STATEMENT_TIMEOUT` (10 s) plus two seconds of host
/// slack. A stop that runs past this did not give way to something it should have — a connect, or a
/// control statement behind the grace — and is bounded out below rather than allowed to stand. A
/// server that answers each statement just inside its own bound can make the graceful tail longer
/// than this (the statement in flight, then the save's lock question, its write, the release), which
/// is a slow save worth waiting for, not a stop that failed to give way; the seeds here hold the
/// control plane silent (a silent connect) or merely slow (~3 s), never one that answers just under
/// the bound, so this budget is the give-way bound, not the worst-case tail.
const STOP_BUDGET: Duration = Duration::from_secs(3 + 10 + 2);

/// A source that accepts the dump socket and answers nothing, and a stop asked while the loop is
/// waiting on that connect.
///
/// Before the connect was driven by the loop's own body, it was a single inline `await` under
/// `tokio::time::timeout(BINLOG_CONNECT_TIMEOUT, ..)`: with a proxy that accepts the TCP connection
/// and never completes the handshake, that one `await` burned the whole 60 s while `shutdown`, the
/// flush-completion channel and the wake ticks went unwatched. A SIGTERM that landed in the window
/// was not seen until the connect timed out — the stop took the connect's bound plus the tail. Now
/// the connect is waited on through the same body as the idle gap, so the loop drains the flushes,
/// fires the ticks and honours the stop the whole time it is open.
///
/// The child is healthy and streaming first (so `/readyz` answered, which needs a connected dump),
/// one phase drains to give it positions and a lock in hand, then the DUMP role is held: the reader
/// goes silent, the round ends, and the reconnect dials a connect the proxy accepts and freezes —
/// the gate below waits for that accept (`conns` grows), which is the moment the child is inside the
/// connect. The control role stays live, so this seed isolates the connect give-way alone: on a
/// healthy plane the stop still makes its final save and releases its lock, and it does so without
/// waiting for the connect.
///
/// Properties, each with the assertion that says it:
/// * the fault is real: the child's own log said the dump went silent (`no binlog event or
///   heartbeat`) before the reconnect was dialled, and the held dump role is counted `stall`;
/// * the stop gives way to the connect: SIGTERM while the child is inside the frozen connect ends the
///   run in `STOP_BUDGET` — a clean exit 0, `stopped` logged — not after the connect's own 60 s.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn p4_a_stop_during_a_silent_connect_gives_way_at_once() {
    let root = need_db!();
    let db = Db::fresh(&root, "chaos_p4_silent_connect").await;
    chaos_shop(&db).await;
    let log = FaultLog::new();
    let mock = Mock::start().await;
    mock.set_fault_log(log.clone());
    mock.tag("p4-silent-connect");
    let host = server_addr(&root);
    let mainp = FaultProxy::start(&host, "main", Some(log.clone())).await;
    let binp = FaultProxy::start(&host, "binlog", Some(log.clone())).await;
    let qp = FaultProxy::start(&host, "query", Some(log.clone())).await;
    db.target("hook", "http", &mock.url(), None, "{}").await;
    join_rule(&db, "o", "hook", "orders").await;
    let (dsn_main, dsn_bin, dsn_q) = (
        via(&root, mainp.addr(), &db.schema),
        via(&root, binp.addr(), &db.schema),
        via(&root, qp.addr(), &db.schema),
    );
    let mut lazy = Lazy::start(
        "p4_a_stop_during_a_silent_connect_gives_way_at_once",
        &db,
        &proxy_env(&dsn_main, &dsn_bin, &dsn_q),
        Some(log.clone()),
    );
    ready_or_skip!(lazy, 60);
    let sp = Sampler::start(&db, log.clone());
    sp.add_proxy(&mainp);
    sp.add_proxy(&binp);
    sp.add_proxy(&qp);
    sp.add_log(&lazy.log_path);

    // Healthy first: the position and the lock the stop below still has to be able to write.
    bulk_orders(&db, 1, 50).await;
    let cp1 = binlog_end(&db).await;
    db.tick().await;
    sp.add_phase(
        "o",
        "phase 1 (before the hold)",
        cp1.clone(),
        keyset(1, 50),
        &mock,
    );
    drain(&sp, &lazy, &db, "o", cp1.clone(), 60).await;

    // Hold the dump role and wait for the reader to go silent and the reconnect to dial a connect the
    // proxy accepts and freezes. `conns` growing is the child being *inside* the connect: that is the
    // window the stop has to give way in. The control role is untouched, so the stop's own save and
    // lock release are answerable and this seed measures only the connect give-way.
    let conns_before = binp.stat().conns;
    binp.stall(true);
    log.add("the dump role accepts and answers nothing: the reader will go silent and reconnect");
    binp.wait(
        |st| st.conns > conns_before,
        "the reader to fall silent and the reconnect to dial a frozen connect",
    )
    .await;
    let txt = lazy.log_text();
    assert!(
        txt.contains("no binlog event or heartbeat"),
        "the child never called the dump silent before the reconnect, so it was not inside a \
         connect when the stop was asked (the reader was still being answered): {:?}",
        lazy.log_path
    );

    log.add("SIGTERM sent while the child is inside the frozen connect");
    let t_stop = Instant::now();
    let stop = lazy.term_within(STOP_BUDGET + Duration::from_secs(2)).await;
    let elapsed = t_stop.elapsed();
    if stop.is_environment_kill() {
        eprintln!("P4 silent connect: SKIPPED BY ENVIRONMENT — see tmp/out/chaos/env-aborts.log");
        return;
    }
    assert!(
        matches!(stop, Stop::Exited(0)),
        "P4 silent connect: SIGTERM while the connect was frozen ended {stop:?}, not a clean exit 0"
    );
    assert!(
        elapsed <= STOP_BUDGET,
        "P4 silent connect: the stop took {elapsed:?}, over the grace plus one control bound \
         ({STOP_BUDGET:?}): the loop waited on the connect (or on a statement behind the grace) \
         instead of giving way to the stop"
    );
    assert!(
        lazy.log_lines_matching("\"stopped\"").iter().any(|l| {
            serde_json::from_str::<serde_json::Value>(l)
                .ok()
                .is_some_and(|v| v["fields"]["message"].as_str() == Some("stopped"))
        }),
        "P4 silent connect: no `stopped` message after a clean stop: {:?}",
        lazy.log_path
    );
    sp.check();
    assert_all_keys(&mock, 1, 50, "P4 silent connect");
    eprintln!(
        "P4 silent connect: exit 0 in {elapsed:?} while the dump connect was frozen (the connect's \
         own bound is 60 s), against a stop budget of {STOP_BUDGET:?}"
    );
    sp.stop();
}

/// Every role accepts the connection and answers nothing — the source is there for TCP and nowhere
/// for MySQL — and the stop is asked while the loop sits inside the frozen dump connect, with the
/// control plane already declared stalled. This is the parked counterpart of
/// [`p4_a_stop_during_a_silent_connect_gives_way_at_once`]: there the control role stayed live and the
/// stop still made its final save and released its lock; here nothing answers, so the stop must BOTH
/// give way to the connect the same way AND refuse to spend two more statement bounds asking for a
/// final save and a lock release it can never get — it logs one line and leaves the positions where
/// the last successful save left them.
///
/// The child is healthy and drained first (so `/readyz` answered and it holds positions and the
/// instance lock), then every role is held. Three things the fault must produce are waited for before
/// the stop is asked: the reader calls the dump silent (`no binlog event or heartbeat`), the reconnect
/// dials a connect the proxy accepts and freezes (`conns` grows — the child is inside the connect),
/// and the control plane times out a statement so the gate parks (`did not answer within`). Only then
/// SIGTERM.
///
/// Properties, each with the assertion that says it:
/// * the fault is real on both roles: the log called the dump silent AND said a control statement did
///   not answer within its bound, so the gate really is parked and a save asked now would ride a deaf
///   plane;
/// * the stop gives way to the connect AND to the parked plane: exit 0 in `STOP_BUDGET` with `stopped`
///   logged — not after the connect's 60 s plus two deaf statement bounds;
/// * the parked stop asked neither the save nor the release: one `positions stay at the last save`
///   line names the parked path, and the row never moved past the drained phase-1 checkpoint (nothing
///   is lost — a position is confirmed only after its actions delivered, and the process exit drops
///   the lock with the socket, so a later run re-reads and re-fires what was owed).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn p4_a_stop_during_a_silent_connect_on_a_parked_plane_skips_the_save() {
    let root = need_db!();
    let db = Db::fresh(&root, "chaos_p4_parked_stop").await;
    chaos_shop(&db).await;
    let log = FaultLog::new();
    let mock = Mock::start().await;
    mock.set_fault_log(log.clone());
    mock.tag("p4-parked-stop");
    let host = server_addr(&root);
    let mainp = FaultProxy::start(&host, "main", Some(log.clone())).await;
    let binp = FaultProxy::start(&host, "binlog", Some(log.clone())).await;
    let qp = FaultProxy::start(&host, "query", Some(log.clone())).await;
    db.target("hook", "http", &mock.url(), None, "{}").await;
    join_rule(&db, "o", "hook", "orders").await;
    let (dsn_main, dsn_bin, dsn_q) = (
        via(&root, mainp.addr(), &db.schema),
        via(&root, binp.addr(), &db.schema),
        via(&root, qp.addr(), &db.schema),
    );
    let mut lazy = Lazy::start(
        "p4_parked_stop",
        &db,
        &proxy_env(&dsn_main, &dsn_bin, &dsn_q),
        Some(log.clone()),
    );
    ready_or_skip!(lazy, 60);
    let sp = Sampler::start(&db, log.clone());
    sp.add_proxy(&mainp);
    sp.add_proxy(&binp);
    sp.add_proxy(&qp);
    sp.add_log(&lazy.log_path);

    // Healthy and drained first: a position in the row and the lock in hand, so "the row did not move"
    // below is a claim about the stop asking nothing, not about a run that never wrote anything.
    bulk_orders(&db, 1, 50).await;
    let cp1 = binlog_end(&db).await;
    db.tick().await;
    sp.add_phase(
        "o",
        "phase 1 (before the hold)",
        cp1.clone(),
        keyset(1, 50),
        &mock,
    );
    drain(&sp, &lazy, &db, "o", cp1.clone(), 60).await;
    wait_for(
        Duration::from_secs(30),
        "the row to confirm the drained phase-1 checkpoint",
        || async {
            let s = db.status("o").await.expect("the rule's status row");
            ((s.0.as_str(), s.1) >= (cp1.0.as_str(), cp1.1)).then_some(())
        },
    )
    .await;

    // Hold every role. The reader falls silent and the reconnect dials a connect the proxy accepts and
    // freezes; the control plane times out a statement and the gate parks. All three before the stop.
    let conns_before = binp.stat().conns;
    mainp.stall(true);
    binp.stall(true);
    qp.stall(true);
    log.add(
        "every role accepts and answers nothing: the reader is silent and the control plane deaf",
    );
    binp.wait(
        |st| st.conns > conns_before,
        "the reader to fall silent and the reconnect to dial a frozen connect",
    )
    .await;
    let txt = lazy.log_text();
    assert!(
        txt.contains("no binlog event or heartbeat"),
        "the child never called the dump silent before the stop, so it was not inside a connect when \
         the stop was asked: {:?}",
        lazy.log_path
    );
    wait_for(
        Duration::from_secs(30),
        "the control plane to time out a statement and park the gate",
        || async {
            lazy.log_text()
                .contains("did not answer within")
                .then_some(())
        },
    )
    .await;
    // Read the reference only NOW, once the plane is deaf on both connections: the reader is frozen in
    // the reconnect (it can read no event, so it can confirm no position — on a shared server a live
    // dump would keep advancing the row through other schemas' commits) and the parked gate writes
    // nothing. From here to the stop the row can only stand still; if the parked stop broke that, the
    // run was not parked.
    let saved_before = db
        .status("o")
        .await
        .expect("the row once the plane is parked");

    log.add("SIGTERM sent while the connect is frozen and the control plane is parked");
    let t_stop = Instant::now();
    let stop = lazy.term_within(STOP_BUDGET + Duration::from_secs(2)).await;
    let elapsed = t_stop.elapsed();
    if stop.is_environment_kill() {
        eprintln!("P4 parked stop: SKIPPED BY ENVIRONMENT — see tmp/out/chaos/env-aborts.log");
        sp.stop();
        return;
    }
    assert!(
        matches!(stop, Stop::Exited(0)),
        "P4 parked stop: SIGTERM while the connect was frozen and the plane parked ended {stop:?}, \
         not a clean exit 0"
    );
    assert!(
        elapsed <= STOP_BUDGET,
        "P4 parked stop: the stop took {elapsed:?}, over the grace plus one control bound \
         ({STOP_BUDGET:?}): the loop waited on the connect, or on the deaf final save and release it \
         should have skipped"
    );
    assert!(
        lazy.log_lines_matching("\"stopped\"").iter().any(|l| {
            serde_json::from_str::<serde_json::Value>(l)
                .ok()
                .is_some_and(|v| v["fields"]["message"].as_str() == Some("stopped"))
        }),
        "P4 parked stop: no `stopped` message after a clean stop: {:?}",
        lazy.log_path
    );
    // The parked stop asked neither the save nor the release: it said so once, and the row stands
    // where the frozen reader left it — the position is the engine's server-wide read position (it
    // confirms other schemas' commits too on this shared box), frozen the instant the dump stopped
    // answering, and the parked gate writes nothing, so the stop must not have moved it.
    let parked = lazy.log_lines_matching("positions stay at the last save");
    assert!(
        !parked.is_empty(),
        "P4 parked stop: the stop did not report skipping the save on a parked plane (no `positions \
         stay at the last save` line): it either burned two deaf bounds asking, or the gate never \
         parked as the fault intended: {:?}",
        lazy.log_path
    );
    let saved_after = db
        .status("o")
        .await
        .expect("the rule's status row after the stop");
    assert!(
        (saved_after.0.as_str(), saved_after.1) >= (cp1.0.as_str(), cp1.1),
        "P4 parked stop: the row {saved_after:?} is short of the drained phase-1 checkpoint {cp1:?}: \
         the confirmation the engine owed before the fault was never written"
    );
    assert!(
        (saved_after.0.as_str(), saved_after.1) == (saved_before.0.as_str(), saved_before.1),
        "P4 parked stop: the row moved from {saved_before:?} to {saved_after:?} during a stop on a \
         parked plane — a deaf control connection cannot have written that, so the run was not parked"
    );
    sp.check();
    assert_all_keys(&mock, 1, 50, "P4 parked stop");
    eprintln!(
        "P4 parked stop: exit 0 in {elapsed:?} with the connect frozen and the plane parked; the row \
         held at {saved_after:?} (neither save nor release asked), against a stop budget of \
         {STOP_BUDGET:?}"
    );
    sp.stop();
}

/// Only the CONTROL connection goes deaf; the dump stays live, and a flush to the target is already
/// in flight when the stop arrives. The distinction from the parked-plane seed is that the flush has
/// already passed the engine's firing gate — it was dispatched while the control plane was healthy —
/// so `control_stalled` (which parks firing but not an in-flight action) does not stop it. The stop
/// must then do three things at once: await the running flush within the grace (its keys reach the
/// hook, delayed but in time), exit on budget even though the position they belong to can never be
/// saved (the control plane is deaf), and — because that save was skipped — the next child must send
/// those same keys again, the at-least-once the docs promise (keys sent since the last save are
/// re-sent).
///
/// Sequence: phase 1 drains healthy (the row holds its checkpoint and the engine resumes past phase 1,
/// not through it, and holds the lock). The target's answers are then slowed to `1.8 s` — inside the
/// target row's own `3 s` timeout, so a delayed answer is still a delivery — and phase 2 fires; the
/// seed waits until the flush has reached the mock but not yet been answered (the window the stop has
/// to land in), stalls the control role so the save is impossible, and sends SIGTERM.
///
/// Properties, each with the assertion that says it:
/// * the stop gave way to the deaf save, not waited it out twice: exit 0 within `STOP_BUDGET` and
///   `stopped` logged;
/// * the running flush was awaited within the grace: every phase-2 key reached the hook even though
///   the position behind it was never confirmed;
/// * the save was skipped, not silently made: a `positions stay at the last save` line;
/// * at-least-once on restart: the second child re-sends those keys (the phase-2 keys are delivered at
///   least once more than the first child managed) and boots `starting from the saved positions`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn p4_a_stop_delivers_a_running_flush_in_the_grace_and_the_restart_resends_it() {
    let root = need_db!();
    let db = Db::fresh(&root, "chaos_p4_flush_grace").await;
    chaos_shop(&db).await;
    let log = FaultLog::new();
    let mock = Mock::start().await;
    mock.set_fault_log(log.clone());
    mock.tag("p4-flush-grace");
    let host = server_addr(&root);
    let mainp = FaultProxy::start(&host, "main", Some(log.clone())).await;
    let binp = FaultProxy::start(&host, "binlog", Some(log.clone())).await;
    let qp = FaultProxy::start(&host, "query", Some(log.clone())).await;
    db.target("hook", "http", &mock.url(), None, "{}").await;
    join_rule(&db, "o", "hook", "orders").await;
    let (dsn_main, dsn_bin, dsn_q) = (
        via(&root, mainp.addr(), &db.schema),
        via(&root, binp.addr(), &db.schema),
        via(&root, qp.addr(), &db.schema),
    );
    let mut lazy = Lazy::start(
        "p4_flush_in_grace",
        &db,
        &proxy_env(&dsn_main, &dsn_bin, &dsn_q),
        Some(log.clone()),
    );
    ready_or_skip!(lazy, 60);
    let sp = Sampler::start(&db, log.clone());
    sp.add_proxy(&mainp);
    sp.add_proxy(&binp);
    sp.add_proxy(&qp);
    sp.add_log(&lazy.log_path);

    // Phase 1 healthy and drained: the row holds its checkpoint (so the restart resumes PAST phase 1,
    // replaying only the un-saved phase 2) and the engine holds the instance lock.
    bulk_orders(&db, 1, 30).await;
    let cp1 = binlog_end(&db).await;
    db.tick().await;
    sp.add_phase(
        "o",
        "phase 1 (before the fault)",
        cp1.clone(),
        keyset(1, 30),
        &mock,
    );
    drain(&sp, &lazy, &db, "o", cp1.clone(), 60).await;

    // Slow the target's answers (in time, under the target row's own 3 s timeout) so the phase-2 flush
    // can be caught in flight. The flush is dispatched NOW, while the control plane is still healthy —
    // `control_stalled` parks FIRING, so an already-dispatched action is the only kind that can be in
    // flight against a deaf plane. Snapshot the mock so "in flight" is measured on phase 2 alone.
    let reqs_before = mock.requests().len();
    let del_before = mock.delivery_count();
    mock.delay(1800, 3000);
    bulk_orders(&db, 31, 60).await;
    let cp2 = binlog_end(&db).await;
    db.tick().await;
    sp.add_phase(
        "o",
        "phase 2 (flush in flight when the stop comes)",
        cp2.clone(),
        keyset(31, 60),
        &mock,
    );
    wait_for(
        Duration::from_secs(60),
        "the phase-2 flush to reach the mock and sit awaiting its delayed answer",
        || async {
            (mock.requests().len() > reqs_before && mock.delivery_count() == del_before)
                .then_some(())
        },
    )
    .await;

    // The stop: the control role goes deaf (the save is now impossible), the dump is still live, and
    // the flush is still waiting on the target's delayed answer.
    mainp.stall(true);
    log.add("SIGTERM with a flush in flight and the control plane about to answer nothing");
    let t_stop = Instant::now();
    let stop = lazy.term_within(STOP_BUDGET + Duration::from_secs(2)).await;
    let elapsed = t_stop.elapsed();
    if stop.is_environment_kill() {
        eprintln!("P4 flush grace: SKIPPED BY ENVIRONMENT — see tmp/out/chaos/env-aborts.log");
        sp.stop();
        return;
    }
    assert!(
        matches!(stop, Stop::Exited(0)),
        "P4 flush grace: SIGTERM with a flush in flight ended {stop:?}, not a clean exit 0"
    );
    assert!(
        elapsed <= STOP_BUDGET,
        "P4 flush grace: the stop took {elapsed:?}, over the grace plus one control bound \
         ({STOP_BUDGET:?}): it waited on the deaf save more than once, or on the connect, rather than \
         giving way"
    );
    // The running flush was awaited within the grace: its keys reached the hook (delayed, but inside
    // the target's timeout) even though the position they belong to was never confirmed.
    let got = mock.keys_received();
    assert!(
        (31..=60).all(|i| got.contains(&i.to_string())),
        "P4 flush grace: the in-flight flush was not delivered within the grace — the grace waits for \
         running actions, and its keys must count as delivered (at-least-once, per the docs)"
    );
    let parked = lazy.log_lines_matching("positions stay at the last save");
    assert!(
        !parked.is_empty(),
        "P4 flush grace: the stop did not report skipping the save on the deaf control plane (no \
         `positions stay at the last save` line): {:?}",
        lazy.log_path
    );
    assert!(
        lazy.log_lines_matching("\"stopped\"").iter().any(|l| {
            serde_json::from_str::<serde_json::Value>(l)
                .ok()
                .is_some_and(|v| v["fields"]["message"].as_str() == Some("stopped"))
        }),
        "P4 flush grace: no `stopped` message after a clean stop: {:?}",
        lazy.log_path
    );
    let resent_before = mock
        .deliveries()
        .into_iter()
        .filter(|(_, k)| k.contains("31"))
        .count();
    assert!(
        resent_before >= 1,
        "P4 flush grace: the in-flight flush never registered a delivery at all: {:?}",
        lazy.log_path
    );

    // Heal every role and boot a second child. The position behind phase 2 was never saved, so this
    // child re-reads and re-sends those keys: at-least-once, exactly as the docs promise.
    mainp.heal();
    binp.heal();
    qp.heal();
    mock.heal();
    let mut lazy2 = Lazy::start(
        "p4_flush_in_grace",
        &db,
        &proxy_env(&dsn_main, &dsn_bin, &dsn_q),
        Some(log.clone()),
    );
    ready_or_skip!(lazy2, 60);
    sp.add_log(&lazy2.log_path);
    drain(&sp, &lazy2, &db, "o", cp2.clone(), 75).await;
    sp.check();
    let resent_after = mock
        .deliveries()
        .into_iter()
        .filter(|(_, k)| k.contains("31"))
        .count();
    assert!(
        resent_after > resent_before,
        "P4 flush grace: the restarted child did not re-send the flush whose position was not saved \
         ({resent_before} deliveries of the phase-2 keys before the restart, {resent_after} after) — \
         keys sent since the last save must be sent again (the docs' at-least-once)"
    );
    let starts = lazy2.log_lines_matching("starting from the saved positions");
    assert!(
        !starts.is_empty(),
        "P4 flush grace: the restarted child logged no saved-position start: {:?}",
        lazy2.log_path
    );
    eprintln!(
        "P4 flush grace: exit 0 in {elapsed:?} with a flush in flight (awaited in the grace, keys \
         delivered) and the save skipped on the deaf plane; the restart re-sent the {} un-saved keys",
        60 - 31 + 1
    );
    lazy2.kill();
    sp.stop();
}

/// A slow but answerable control plane cannot make the post-grace tail several statement bounds long.
///
/// The first child saves a healthy phase and stops. The second disables the periodic status and config
/// polls, so the only control work while the next flush is in flight is the shutdown tail itself. The
/// proxy then adds 1.2 s to every relayed chunk. The forced save has a lock question and a two-row
/// transaction (begin, two upserts, commit): each stays inside its own 10 s bound on an idle runner,
/// while the lock question, that transaction, and the release add up to more than one bound together.
/// The target answer is delayed as well, so the flush is still running when SIGTERM arrives.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn p4_a_slow_control_plane_cannot_extend_the_stop_tail() {
    let root = need_db!();
    let db = Db::fresh(&root, "chaos_p4_slow_tail").await;
    chaos_shop(&db).await;
    let log = FaultLog::new();
    let mock = Mock::start().await;
    mock.set_fault_log(log.clone());
    mock.tag("p4-slow-tail");
    let host = server_addr(&root);
    let mainp = FaultProxy::start(&host, "main", Some(log.clone())).await;
    let binp = FaultProxy::start(&host, "binlog", Some(log.clone())).await;
    let qp = FaultProxy::start(&host, "query", Some(log.clone())).await;
    db.target("hook", "http", &mock.url(), None, "{}").await;
    join_rule(&db, "o", "hook", "orders").await;
    let (dsn_main, dsn_bin, dsn_q) = (
        via(&root, mainp.addr(), &db.schema),
        via(&root, binp.addr(), &db.schema),
        via(&root, qp.addr(), &db.schema),
    );
    let name = "p4_a_slow_control_plane_cannot_extend_the_stop_tail";
    let mut lazy = Lazy::start(
        name,
        &db,
        &proxy_env(&dsn_main, &dsn_bin, &dsn_q),
        Some(log.clone()),
    );
    ready_or_skip!(lazy, 60);
    let sp = Sampler::start(&db, log.clone());
    sp.add_proxy(&mainp);
    sp.add_proxy(&binp);
    sp.add_proxy(&qp);
    sp.add_log(&lazy.log_path);

    bulk_orders(&db, 1, 30).await;
    let cp1 = binlog_end(&db).await;
    db.tick().await;
    sp.add_phase(
        "o",
        "phase 1 (before the slow tail)",
        cp1.clone(),
        keyset(1, 30),
        &mock,
    );
    drain(&sp, &lazy, &db, "o", cp1.clone(), 60).await;

    // Save the first phase and release its lock before starting the quiet-cadence child. This keeps
    // periodic control statements out of the window being measured.
    let first_stop = lazy.term().await;
    if first_stop.is_environment_kill() {
        sp.stop();
        return;
    }
    assert!(
        matches!(first_stop, Stop::Exited(0)),
        "the healthy first child did not stop cleanly: {first_stop:?}"
    );
    drop(lazy);

    let mut lazy = Lazy::start(
        name,
        &db,
        &[
            ("LAZYWF_DSN", dsn_main.as_str()),
            ("LAZYWF_BINLOG_DSN", dsn_bin.as_str()),
            ("LAZYWF_QUERY_DSN", dsn_q.as_str()),
            ("LAZYWF_STATUS_MS", "600000"),
            ("LAZYWF_CONFIG_POLL_MS", "600000"),
        ],
        Some(log.clone()),
    );
    ready_or_skip!(lazy, 60);
    sp.add_log(&lazy.log_path);

    mock.delay(1800, 3000);
    let reqs_before = mock.requests().len();
    let del_before = mock.delivery_count();
    bulk_orders(&db, 31, 60).await;
    let cp2 = binlog_end(&db).await;
    db.tick().await;
    sp.add_phase(
        "o",
        "phase 2 (flush in flight at the slow stop)",
        cp2.clone(),
        keyset(31, 60),
        &mock,
    );
    wait_for(
        Duration::from_secs(60),
        "the phase-2 flush to be in flight while its position is still unsaved",
        || async {
            let in_flight =
                mock.requests().len() > reqs_before && mock.delivery_count() == del_before;
            let row_short = db
                .status("o")
                .await
                .is_some_and(|(f, p, _, _)| (f.as_str(), p) < (cp2.0.as_str(), cp2.1));
            (in_flight && row_short).then_some(())
        },
    )
    .await;

    // There is no periodic control turn in this window. Slow the control role only now, while the
    // target flush is still awaiting its answer, and then ask for the stop.
    mainp.latency(1200);
    assert_eq!(mainp.stat().mode, "latency");
    let slack = deadline(Duration::from_secs(2));
    let stopped_budget = Duration::from_secs(3) + CONTROL_BOUND + slack;
    // Two disconnects and the runtime each get the same short exit bound.
    let exit_tail = Duration::from_secs(6) + slack;
    let exit_budget = stopped_budget + exit_tail;
    let log_path = lazy.log_path.clone();
    let barrier = Arc::new(tokio::sync::Barrier::new(2));
    let observer = {
        let log_path = log_path.clone();
        let barrier = Arc::clone(&barrier);
        tokio::spawn(async move {
            barrier.wait().await;
            let started = Instant::now();
            loop {
                // Watch the file, not the child handle: if the stop times out and the test unwinds,
                // `Lazy::drop` can still kill the child instead of being kept alive by this task.
                let stopped = std::fs::read_to_string(&log_path).is_ok_and(|text| {
                    text.lines().filter(|l| l.contains("\"stopped\"")).any(|l| {
                        serde_json::from_str::<serde_json::Value>(l)
                            .ok()
                            .is_some_and(|v| v["fields"]["message"].as_str() == Some("stopped"))
                    })
                });
                if stopped {
                    return Some(started.elapsed());
                }
                if started.elapsed() > exit_budget {
                    return None;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
    };
    barrier.wait().await;
    let t_stop = Instant::now();
    let stop = lazy.term_within(exit_budget).await;
    if stop.is_environment_kill() {
        observer.abort();
        let _ = observer.await;
        sp.stop();
        return;
    }
    let stopped_elapsed = observer
        .await
        .expect("the stopped observer panicked")
        .expect("the child exited without logging `stopped`");
    let elapsed = t_stop.elapsed();
    eprintln!(
        "slow control tail: stopped at {stopped_elapsed:?}, exited at {elapsed:?} (stopped bound \
         {stopped_budget:?}, exit bound {exit_budget:?})"
    );
    assert!(
        matches!(stop, Stop::Exited(0)),
        "the slow-control stop ended {stop:?}, not a clean exit 0"
    );
    assert!(
        stopped_elapsed <= stopped_budget,
        "`stopped` appeared after {stopped_elapsed:?}, beyond the grace plus one control bound \
         ({stopped_budget:?}); the final save and release used more than one bound"
    );
    assert!(
        elapsed <= exit_budget,
        "the child exited after {elapsed:?}, beyond the stopped bound plus the exit tail \
         ({exit_budget:?})"
    );
    let bounded =
        lazy.log_lines_matching("the final save did not finish within one control-statement bound");
    assert_eq!(
        bounded.len(),
        1,
        "the slow tail did not produce exactly one bounded-tail warning: {bounded:?}; {:?}",
        lazy.log_path
    );
    sp.check();
    assert_all_keys(&mock, 1, 60, "slow control tail");
    sp.stop();
}

/// A stop must not throw away a save the server was about to make.
///
/// `stop_aware` races the loop's control-plane turn against a stop, but a stop that arrives while a
/// statement is in flight must not drop a statement the server would have answered in milliseconds —
/// that would mark the connection stalled and skip the final save even though the control plane is
/// perfectly healthy, stranding every position confirmed since the last save. So the rule is: when a
/// stop comes, let the statement in flight run for one more `CONTROL_STATEMENT_TIMEOUT` from the
/// stop; a healthy answer (a fraction of that) lands the save, a silent one costs the one bound and
/// nothing more is asked.
///
/// The control role is made merely slow (`latency` adds ~3 s to each answer, well inside the
/// statement's own 10 s bound, so the server is slow and healthy, never deaf). A phase's keys reach
/// the hook over HTTP (which does not pass the control proxy) fast, while the write that confirms
/// their position — `IS_USED_LOCK` then the status row, both on the slow control connection — lags
/// behind. The stop is asked the moment the keys have landed at the hook but the row has not yet
/// moved past their checkpoint: the confirmation is on the wire (or queued right behind it) when
/// SIGTERM goes out. A healthy server then finishes it and the final save is on the row.
///
/// Properties, each with the assertion that says it:
/// * the premise: the row is still short of the phase's checkpoint when the stop is asked (so the
///   save below is the save that moves it, not one that happened before);
/// * the save is not dropped by the stop: after a clean exit 0, the rule's row is at or past the
///   checkpoint of the delivered phase, and the child did NOT take the parked path (no `positions
///   stay at the last save` line) — a healthy connection saves exactly as it would without the stop.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn p4_a_healthy_slow_statement_is_not_dropped_by_a_stop() {
    let root = need_db!();
    let db = Db::fresh(&root, "chaos_p4_slow_stmt").await;
    chaos_shop(&db).await;
    let log = FaultLog::new();
    let mock = Mock::start().await;
    mock.set_fault_log(log.clone());
    mock.tag("p4-slow-stmt");
    let host = server_addr(&root);
    let mainp = FaultProxy::start(&host, "main", Some(log.clone())).await;
    let binp = FaultProxy::start(&host, "binlog", Some(log.clone())).await;
    let qp = FaultProxy::start(&host, "query", Some(log.clone())).await;
    db.target("hook", "http", &mock.url(), None, "{}").await;
    join_rule(&db, "o", "hook", "orders").await;
    let (dsn_main, dsn_bin, dsn_q) = (
        via(&root, mainp.addr(), &db.schema),
        via(&root, binp.addr(), &db.schema),
        via(&root, qp.addr(), &db.schema),
    );
    let mut lazy = Lazy::start(
        "p4_a_healthy_slow_statement_is_not_dropped_by_a_stop",
        &db,
        &[
            ("LAZYWF_DSN", dsn_main.as_str()),
            ("LAZYWF_BINLOG_DSN", dsn_bin.as_str()),
            ("LAZYWF_QUERY_DSN", dsn_q.as_str()),
            ("LAZYWF_CONFIG_POLL_MS", "600000"),
        ],
        Some(log.clone()),
    );
    ready_or_skip!(lazy, 60);
    let sp = Sampler::start(&db, log.clone());
    sp.add_proxy(&mainp);
    sp.add_proxy(&binp);
    sp.add_proxy(&qp);
    sp.add_log(&lazy.log_path);

    bulk_orders(&db, 1, 50).await;
    let cp1 = binlog_end(&db).await;
    db.tick().await;
    sp.add_phase("o", "phase 1", cp1.clone(), keyset(1, 50), &mock);
    drain(&sp, &lazy, &db, "o", cp1.clone(), 60).await;

    // The control role gets merely slow; the target's hook does not pass through it, so the flush still
    // lands at the mock fast while the confirmation write that follows it crawls. The latency is charged
    // per relayed chunk, so it is kept small enough (0.6 s) that the widest control statement — the
    // status write, the fence read — still answers inside its own 10 s bound and the plane is never
    // declared stalled (a stall would block firing and starve the hook); it is only large enough that a
    // status-cadence turn keeps a control statement on the wire when the stop lands.
    mainp.latency(600);
    log.add(
        "the control role answers each relay chunk ~0.6 s late: slow but healthy (every control \
             statement stays inside its 10 s bound, so the plane is never declared stalled)",
    );
    bulk_orders(&db, 51, 150).await;
    let cp2 = binlog_end(&db).await;
    db.tick().await;
    sp.add_phase(
        "o",
        "phase 2 (delivered while the control plane is slow)",
        cp2.clone(),
        keyset(51, 150),
        &mock,
    );
    // Ask the stop once the phase's keys have reached the hook. The save that confirms them is owed to
    // a slow-but-live server, so it is still crawling (or has just landed) when the stop goes out — the
    // post-stop check that the row reached the checkpoint is what proves the stop did not drop it.
    wait_for(
        Duration::from_secs(60),
        "phase 2's keys at the hook while the control plane is slow",
        || async {
            let got = mock.keys_received();
            (51..=150)
                .all(|i| got.contains(&i.to_string()))
                .then_some(())
        },
    )
    .await;
    let row_at_stop = db.status("o").await.map(|(f, p, _, _)| (f, p));

    log.add("SIGTERM sent while the confirmation write is on the slow control connection");
    let t_stop = Instant::now();
    let stop = lazy.term_within(STOP_BUDGET + Duration::from_secs(2)).await;
    let elapsed = t_stop.elapsed();
    if stop.is_environment_kill() {
        eprintln!("P4 slow stmt: SKIPPED BY ENVIRONMENT — see tmp/out/chaos/env-aborts.log");
        return;
    }
    assert!(
        matches!(stop, Stop::Exited(0)),
        "P4 slow stmt: SIGTERM with a slow-but-live control plane ended {stop:?}, not a clean exit 0"
    );
    assert!(
        elapsed <= STOP_BUDGET,
        "P4 slow stmt: the stop took {elapsed:?}, over the grace plus one control bound \
         ({STOP_BUDGET:?})"
    );
    // The healthy save was made, not skipped: the row is at or past phase 2's checkpoint, and the
    // child never took the parked path.
    let parked = lazy.log_lines_matching("positions stay at the last save");
    assert!(
        parked.is_empty(),
        "P4 slow stmt: the stop took the parked path (`{}`) although the control plane only answered \
         late — a merely-slow save was dropped and the positions were left behind: {:?}",
        parked[0],
        lazy.log_path
    );
    let (pf, pp, _, _) = db
        .status("o")
        .await
        .expect("the rule's status row after the stop");
    assert!(
        (pf.as_str(), pp) >= (cp2.0.as_str(), cp2.1),
        "P4 slow stmt: after a clean stop the rule's row is {pf}:{pp}, short of the delivered \
         phase's checkpoint {cp2:?}: the final save the healthy server was about to make was \
         dropped by the stop"
    );
    sp.check();
    assert_all_keys(&mock, 1, 150, "P4 slow stmt");
    eprintln!(
        "P4 slow stmt: exit 0 in {elapsed:?} and the row saved to {pf}:{pp} past {cp2:?} despite a \
         slow (0.6 s/chunk) control plane (row stood at {row_at_stop:?} when the stop was asked)"
    );
    sp.stop();
}

/// The load-bearing shutdown check, guarded where the `Sender` is kept alive.
///
/// `stop_aware` races a control-plane turn against the stop; when the stop arrives while a statement
/// is on the wire it consumes the watch notification (its phase-1 arm calls `shutdown.changed()`) and
/// returns `Ok(true)` once the healthy answer lands. From then on the only thing that ends the run is
/// the `if *shutdown.borrow()` check at the top of the stream loop's turn (`Engine::stream`, the
/// `break 'reconnect` guard). A child process cannot see it go missing: `main`'s signal watcher drops
/// its `Sender` after sending `true`, so a later `changed()` resolves immediately and the loop wakes
/// by other means. An in-process engine keeps its `Sender` alive, so if that check were ever removed
/// the loop would wait on a `changed()` that never re-fires and never honour the stop.
///
/// This seed runs the engine in-process with only the CONTROL role behind a proxy (the dump and the
/// query role stay direct, so the dump keeps beating heartbeats and the loop keeps turning), slows the
/// control plane to a fraction of its statement bound, and drives the loop into a control turn (the
/// status cadence keeps asking the instance-lock question on the control connection, so a statement is
/// genuinely in flight when the stop lands) — then fires a flush so a save is owed and asks for the
/// stop. With the loop-top check in place the engine stops cleanly in the budget and its save lands;
/// the property it guards is "a stop during a control turn is honoured," and the witness is a run that
/// exits inside the budget rather than at the wait's own bound.
///
/// Like the healthy-save seed, this is GREEN on `main`: `main` has no `stop_aware`, so it never
/// consumes the notification and the loop's own select sees the stop. It is a regression guard for the
/// `stop_aware` design — removing the loop-top check while `stop_aware` is present makes the wait hit
/// its 20 s bound instead of the budget below.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn p4_a_stop_during_a_slow_control_turn_is_honoured_in_process() {
    let root = need_db!();
    let db = Db::fresh(&root, "chaos_p4_inproc_stop").await;
    chaos_shop(&db).await;
    let mock = Mock::start().await;
    mock.tag("p4-inproc-stop");
    // Only the control role passes through a proxy: its statements can then be slowed without touching
    // the dump (which must keep beating heartbeats so the loop keeps turning) or the query role (which
    // runs the target's own work).
    let mainp = FaultProxy::start(&server_addr(&root), "main", None).await;
    let main_dsn = via(&db.dsn, mainp.addr(), &db.schema);
    db.target("hook", "http", &mock.url(), None, "{}").await;
    join_rule(&db, "o", "hook", "orders").await;
    let inst = Instance::ready(config(
        &db,
        &[
            ("LAZYWF_DSN", main_dsn.as_str()),
            // The periodic config reload is parked: it is a multi-row read, and the proxy charges
            // latency per relayed chunk, so it would cross the 10 s bound and trip a real control-stall
            // (which blocks firing) instead of leaving a merely-slow-but-healthy plane. The status
            // cadence still runs the instance-lock question on the control role every `STATUS_MS`, so
            // the stop is asked with a control statement genuinely in flight.
            ("LAZYWF_CONFIG_POLL_MS", "600000"),
        ],
    ))
    .await;

    // Healthy phase, drained, so the run holds a position and the instance lock before the fault.
    bulk_orders(&db, 1, 50).await;
    let cp1 = binlog_end(&db).await;
    db.tick().await;
    wait_for(
        Duration::from_secs(60),
        "phase 1's keys at the hook",
        || async {
            let got = mock.keys_received();
            (1..=50).all(|i| got.contains(&i.to_string())).then_some(())
        },
    )
    .await;
    inst.quiet().await;

    // Slow the control plane just enough that a status-cadence turn keeps a control statement on the
    // wire when the stop lands, without any single statement crossing its 10 s bound (the latency is
    // charged per relayed chunk, so a stall here would block firing rather than leave a healthy plane).
    mainp.latency(600);
    bulk_orders(&db, 51, 100).await;
    let cp2 = binlog_end(&db).await;
    db.tick().await;
    // Let the flush reach the hook (the dump and the target are direct and fast) while the
    // confirmation it owes is being answered slowly on the control role.
    wait_for(
        Duration::from_secs(60),
        "phase 2's keys at the hook while the control plane is slow",
        || async {
            let got = mock.keys_received();
            (51..=100)
                .all(|i| got.contains(&i.to_string()))
                .then_some(())
        },
    )
    .await;

    let t_stop = Instant::now();
    inst.signal_stop();
    // `wait_stopped` panics at its own 20 s bound: a loop that never saw the stop is a FAIL, which is
    // exactly what removing the loop-top check produces.
    inst.wait_stopped().await;
    let elapsed = t_stop.elapsed();
    assert!(
        elapsed <= Duration::from_secs(14),
        "P4 in-process stop: the engine took {elapsed:?} to honour the stop — over the grace plus the \
         slow-but-live save's bounds (~2 s each for the in-flight turn, the lock question, the write \
         and the release). If this sits near 20 s the loop waited on a consumed `changed()` because the \
         loop-top `*shutdown.borrow()` check stopped doing its job"
    );
    let (pf, pp, _, _) = db
        .status("o")
        .await
        .expect("the rule's status row after the stop");
    assert!(
        (pf.as_str(), pp) >= (cp1.0.as_str(), cp1.1),
        "P4 in-process stop: the rule's row is {pf}:{pp}, not even past the drained phase-1 checkpoint \
         {cp1:?}: the run did not save"
    );
    let got = mock.keys_received();
    assert!(
        (1..=100).all(|i| got.contains(&i.to_string())),
        "P4 in-process stop: not every key reached the hook (the delivered set is a SET, order only \
         holds per key)"
    );
    eprintln!(
        "P4 in-process stop: an in-process engine whose control role answered ~0.6 s per chunk \
         honoured a stop with a turn in flight in {elapsed:?} (phase 2 owed through {cp2:?})"
    );
}

/// A healthy stop at the product's default grace is the no-regression control: a child with every role
/// live saves exactly as it always has, exits 0 within the grace, logs `stopped`, and never takes the
/// parked path. It runs at `LAZYWF_STOP_GRACE_MS`'s default (10 s, not the harness's 3 s), the case the
/// brief asked to cover. This is GREEN on `main` by design — it exists to catch the fix breaking a
/// healthy stop, not to fail before it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn p4_a_healthy_stop_at_the_default_grace_still_saves() {
    let root = need_db!();
    let db = Db::fresh(&root, "chaos_p4_healthy_grace").await;
    chaos_shop(&db).await;
    let log = FaultLog::new();
    let mock = Mock::start().await;
    mock.set_fault_log(log.clone());
    mock.tag("p4-healthy-grace");
    let host = server_addr(&root);
    let mainp = FaultProxy::start(&host, "main", Some(log.clone())).await;
    let binp = FaultProxy::start(&host, "binlog", Some(log.clone())).await;
    let qp = FaultProxy::start(&host, "query", Some(log.clone())).await;
    db.target("hook", "http", &mock.url(), None, "{}").await;
    join_rule(&db, "o", "hook", "orders").await;
    let (dsn_main, dsn_bin, dsn_q) = (
        via(&root, mainp.addr(), &db.schema),
        via(&root, binp.addr(), &db.schema),
        via(&root, qp.addr(), &db.schema),
    );
    let mut lazy = Lazy::start(
        "p4_a_healthy_stop_at_the_default_grace_still_saves",
        &db,
        &[
            ("LAZYWF_DSN", dsn_main.as_str()),
            ("LAZYWF_BINLOG_DSN", dsn_bin.as_str()),
            ("LAZYWF_QUERY_DSN", dsn_q.as_str()),
            ("LAZYWF_STOP_GRACE_MS", "10000"),
        ],
        Some(log.clone()),
    );
    ready_or_skip!(lazy, 60);
    let sp = Sampler::start(&db, log.clone());
    sp.add_proxy(&mainp);
    sp.add_proxy(&binp);
    sp.add_proxy(&qp);
    sp.add_log(&lazy.log_path);

    bulk_orders(&db, 1, 80).await;
    let cp1 = binlog_end(&db).await;
    db.tick().await;
    sp.add_phase("o", "phase 1 (healthy)", cp1.clone(), keyset(1, 80), &mock);
    drain(&sp, &lazy, &db, "o", cp1.clone(), 60).await;

    log.add("SIGTERM sent to a fully healthy child at the default 10 s grace");
    let t_stop = Instant::now();
    let stop = lazy.term_within(Duration::from_secs(20)).await;
    let elapsed = t_stop.elapsed();
    if stop.is_environment_kill() {
        eprintln!("P4 healthy grace: SKIPPED BY ENVIRONMENT — see tmp/out/chaos/env-aborts.log");
        return;
    }
    assert!(
        matches!(stop, Stop::Exited(0)),
        "P4 healthy grace: a healthy SIGTERM ended {stop:?}, not a clean exit 0"
    );
    assert!(
        elapsed <= Duration::from_secs(15),
        "P4 healthy grace: a healthy stop with nothing in flight took {elapsed:?}; it should leave well \
         inside the grace"
    );
    let parked = lazy.log_lines_matching("positions stay at the last save");
    assert!(
        parked.is_empty(),
        "P4 healthy grace: the stop took the parked path on a fully live control plane: {:?} {:?}",
        parked,
        lazy.log_path
    );
    let (pf, pp, _, _) = db
        .status("o")
        .await
        .expect("the rule's status row after the stop");
    assert!(
        (pf.as_str(), pp) >= (cp1.0.as_str(), cp1.1),
        "P4 healthy grace: the row is {pf}:{pp}, short of the delivered checkpoint {cp1:?}"
    );
    sp.check();
    assert_all_keys(&mock, 1, 80, "P4 healthy grace");
    eprintln!(
        "P4 healthy grace: healthy SIGTERM at the default grace exited 0 in {elapsed:?}, row saved to \
         {pf}:{pp} past {cp1:?}"
    );
    sp.stop();
}

// -------------------------------------------------------------------------- C1 combined

/// The drain bound after the combined outage heals — measured, not guessed (design §3).
/// Three runs on MySQL 8.4 (`three local run logs`)
/// drained in 1.068 s, 1.082 s and 1.099 s; the bound is the measured figure with the
/// headroom a loaded box needs, and the seed prints the elapsed drain so a regression in
/// it stays visible. A heal that never lets the rules catch up is a hang this catches.
const C1_DRAIN_BOUND_SECS: u64 = 60;

/// C1 (design §2): the combined outage — the target is dead (`refuse`) for the whole
/// window while the binlog dump port flaps (6 resets, the S3 storm), under a load that
/// keeps both the key space and the versions moving: 6 × 250 write-once `orders`, 200
/// `customers` rows inserted and then re-updated twice (the `id:version` key template,
/// so every bump is a new key), and a sibling rule on healthy `items` traffic that must
/// keep advancing while everything else burns. "Outage ≠ data loss" end to end.
///
/// Properties:
/// * both faults are facts where they are performed — `flap_cuts`/`flap_resets` at the
///   dump proxy (and its mode back to `live`), `refusals()` at the target proxy, and the
///   stuck rules' `last_error` naming the refused port;
/// * the stuck rules' rows stay pinned below their first unconfirmed checkpoint all
///   window (the sampler's P2, checked here once per phase and at the end), while the
///   sibling rule's row walks past the last checkpoint *through* the window — the
///   combined claim that a dead target never waits for the stream and vice versa;
/// * after the heal everything drains within the bound: every orders key, every
///   `id:version` key, every sibling key, positions at or above their checkpoints, no
///   key given up on (P5), and any redelivery inside the window sits between the
///   storm's own fault events (P4).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn c1_target_down_while_source_flaps() {
    let root = need_db!();
    let db = Db::fresh(&root, "chaos_c1").await;
    chaos_shop(&db).await;
    // The customers table gains the version column the `id:version` key template rides on.
    db.exec("ALTER TABLE customers ADD COLUMN v INT NOT NULL DEFAULT 1")
        .await;
    let log = FaultLog::new();
    let down = Mock::start().await;
    down.set_fault_log(log.clone());
    down.tag("c1-down");
    let up = Mock::start().await;
    up.set_fault_log(log.clone());
    up.tag("c1-up");
    let tprog = FaultProxy::start(&down.addr.to_string(), "c1-target", Some(log.clone())).await;
    let host = server_addr(&root);
    let mainp = FaultProxy::start(&host, "main", Some(log.clone())).await;
    let binp = FaultProxy::start(&host, "binlog", Some(log.clone())).await;
    let qp = FaultProxy::start(&host, "query", Some(log.clone())).await;
    db.target(
        "down",
        "http",
        &format!("http://{}/hook", tprog.addr()),
        None,
        "{}",
    )
    .await;
    db.target("free", "http", &up.url(), None, "{}").await;
    join_rule(&db, "o", "down", "orders").await;
    // The version-bump rule: one rule that takes both writes and key updates.
    db.exec_params(
        "INSERT INTO lazy_wire_fire_rule (name, target, template, debounce_ms) VALUES (?, ?, ?, 100)",
        ("v", "down", "POST /hook HTTP/1.1\n\n{{join keys \",\"}}"),
    )
    .await;
    db.trigger("v", "customers", Some("{{new.id}}:{{new.v}}"), None)
        .await;
    join_rule(&db, "sib", "free", "items").await;
    tprog.refuse(true);
    let (dsn_main, dsn_bin, dsn_q) = (
        via(&root, mainp.addr(), &db.schema),
        via(&root, binp.addr(), &db.schema),
        via(&root, qp.addr(), &db.schema),
    );
    let mut lazy = Lazy::start(
        "c1_target_down_while_source_flaps",
        &db,
        &proxy_env(&dsn_main, &dsn_bin, &dsn_q),
        Some(log.clone()),
    );
    ready_or_skip!(lazy, 60);
    let sp = Sampler::start(&db, log.clone());
    sp.add_proxy(&mainp);
    sp.add_proxy(&binp);
    sp.add_proxy(&qp);
    sp.add_proxy(&tprog);
    sp.add_log(&lazy.log_path);
    wait_for(
        Duration::from_secs(30),
        "the engine to be streaming before the storm starts",
        || async {
            lazy.status().await["streaming"]
                .as_bool()
                .unwrap_or(false)
                .then_some(())
        },
    )
    .await;

    // The storm first, so its cuts fall in the first half of the window and the writes
    // are interleaved with it (S3's pacing: every phase is gated on the proxy's own
    // count of reset connections, never on the clock).
    binp.flap(6);
    log.add("combined outage: dump port flapping (6 cuts) while the target port is dead");
    let mut cps: Vec<(String, u64)> = Vec::new();
    let mut cust_sets: Vec<BTreeSet<String>> = Vec::new();
    for phase in 0..6u32 {
        let (from, to) = (1 + phase * 250, (phase + 1) * 250);
        bulk_orders(&db, from, to).await;
        // Customers: inserted in phase 1, bumped twice after — each bump mints 200
        // fresh `id:version` keys on the stuck rule.
        match phase {
            0 => {
                let rows: Vec<String> = (1..=200).map(|i| format!("({i}, 'c{i}', 1)")).collect();
                db.exec(&format!(
                    "INSERT INTO customers (id, name, v) VALUES {}",
                    rows.join(",")
                ))
                .await;
                cust_sets.push(version_keys(1, 200, 1));
            }
            1 | 2 => {
                db.exec("UPDATE customers SET v = v + 1 WHERE id BETWEEN 1 AND 200")
                    .await;
                cust_sets.push(version_keys(1, 200, phase + 1));
            }
            _ => {}
        }
        // The sibling's healthy traffic, 100 fresh items keys per phase.
        let (ifrom, ito) = (6_001 + phase * 100, 6_100 + phase * 100);
        bulk_items(&db, ifrom, ito).await;
        let cp = binlog_end(&db).await;
        db.tick().await;
        sp.add_phase(
            "o",
            &format!("orders phase {}", phase + 1),
            cp.clone(),
            keyset(from, to),
            &down,
        );
        if let Some(keys) = cust_sets.get(phase as usize) {
            sp.add_phase(
                "v",
                &format!("customers v={}", phase + 1),
                cp.clone(),
                keys.clone(),
                &down,
            );
        }
        sp.add_phase(
            "sib",
            &format!("sibling phase {}", phase + 1),
            cp.clone(),
            keyset(ifrom, ito),
            &up,
        );
        cps.push(cp);
        // Pacing on the proxy's own counter (S3's pattern), capped at the six cuts the
        // storm makes: the later phases write after the storm, while the target is
        // still dead — the outage keeps its second half without the storm.
        let seen = ((phase as u64 + 1) * 2).min(6);
        binp.wait(
            move |s| s.flap_cuts >= seen,
            &format!("{seen} dump connections reset by the storm"),
        )
        .await;
    }
    binp.wait(
        |s| s.flap_cuts == 6 && s.mode == "live",
        "the storm to be over: 6 reset connections and the port live again",
    )
    .await;

    // Both faults observed, each counted where it is performed. The target count is
    // gated on the engine's own attempt first: `last_error` naming the refused port is
    // the event that says a connect happened, and only then is "the port refused it"
    // this proxy's claim to make.
    let st = binp.stat();
    assert_eq!(
        st.flap_cuts, 6,
        "the storm claimed {} cuts, not the design's 6",
        st.flap_cuts
    );
    assert_eq!(
        st.flap_resets, 6,
        "the storm counted {} cuts but reset only {} sockets: a number, not a fault",
        st.flap_cuts, st.flap_resets
    );
    wait_pending(&lazy, "o", 30).await;
    wait_pending(&lazy, "v", 30).await;
    let err = wait_rule_error(&db, "o", &tprog.addr().to_string(), 60).await;
    assert!(
        tprog.refusals() >= 1,
        "the target port was refused {} connections while the rule's own last_error says \
         the engine dialled it ({err}): a dead endpoint nobody refused is not an outage",
        tprog.refusals()
    );
    // The stuck rules stay pinned below their first unconfirmed checkpoint while the
    // storm is over and the target is still dead; the sibling walked through it.
    let (fo, po, _, _) = db.status("o").await.expect("stuck o row");
    assert!(
        (fo.clone(), po) < cps[0].clone(),
        "the stuck rule reached {fo}:{po} while its first checkpoint {}:{} is unconfirmed",
        cps[0].0,
        cps[0].1
    );
    let (fv, pv, _, _) = db.status("v").await.expect("stuck v row");
    assert!(
        (fv.clone(), pv) < cps[0].clone(),
        "the version rule reached {fv}:{pv} while its first checkpoint {}:{} is unconfirmed",
        cps[0].0,
        cps[0].1
    );
    sp.check();
    wait_row_past(&db, "sib", &cps[5], 90).await;
    sp.check();
    log.add(format!(
        "combined outage observed: {} refusals at the target, 6 dump cuts, o pinned at \
         {fo}:{po}, sibling past the last checkpoint — healing the target",
        tprog.refusals()
    ));
    let t_drain = Instant::now();
    tprog.heal();
    // The bound: the retry backoff is capped at 800 ms (LAZYWF_MAX_BACKOFF_MS), the
    // storm is over, so what remains is one backoff plus the queued flushes.
    drain(&sp, &lazy, &db, "o", cps[5].clone(), C1_DRAIN_BOUND_SECS).await;
    let drained_in = t_drain.elapsed();
    sp.check();
    wait_row_past(&db, "v", &cps[2], 90).await;
    assert_all_keys(&down, 1, 1_500, "C1 orders");
    assert_keys(&down, &union_keys(&cust_sets), "C1 customers");
    assert_all_keys(&up, 6_001, 6_600, "C1 sibling");
    let (delivered, repeated) = delivery_report(&down);
    let (sib_delivered, sib_repeated) = delivery_report(&up);
    eprintln!(
        "C1: {} orders + {} customer-version + 600 sibling write-once keys through a dead \
         target and a 6-cut dump storm; target deliveries={delivered} (repeated keys=\
         {repeated}, inside the outage's fault events), sibling deliveries={sib_delivered} \
         (repeated={sib_repeated}), refusals={}, dump cuts={}, drained in {:?} \
         (bound {C1_DRAIN_BOUND_SECS} s), last_error={err}",
        1_500,
        cust_sets.iter().map(|s| s.len()).sum::<usize>(),
        tprog.refusals(),
        st.flap_cuts,
        drained_in
    );
    assert_no_undelivered(&lazy);
    lazy.kill();
    sp.stop();
}

// --------------------------------------------------------------------------- E1 control

/// E1 (design §2, #228): the control role held — the `LAZYWF_DSN` proxy answers
/// nothing on any connection, new or already relayed — while the binlog and query roles stay
/// live. The engine runs every control-connection statement inline on the stream loop's own
/// task (the config reload, the status write behind `lock::verify`, the source-clock
/// question, the reset clear) and fences every flush on the same role's pool, so one
/// unbounded await parks the loop inside the first of them that comes due: the binlog stops
/// being read, nothing fires again, and `/livez` — a separate task — keeps answering 200 for
/// 60 s and then 503 "main loop stalled". The per-statement bound must turn that hold into a
/// once-logged transient control error on the existing heal path. Properties:
/// * the fault is a fact where it is performed — zero server→client bytes through the
///   control proxy for the whole hold (its own counter, S2's pattern) — and a NEW control
///   connection is accepted there while the hold still stands: the engine's own heal
///   attempt, not anything the seed did;
/// * the loop keeps beating for the whole hold, past the 60 s floor of `health::STALL`:
///   every `/livez` probe of the hold answers 200 (on main the park makes it 503);
/// * a flush that cannot fence does not deliver: the keys written during the hold are NOT
///   at the mock while the hold stands — and they are not lost either, they all arrive after
///   the heal. The suppression is the engine's own: a flush that comes due while the control
///   plane is not trusted parks (`FlushParked`) rather than fire, because `action::fence`
///   rides a pool connection of that same role and a fence answered there would be a fire on
///   a boundary whose lock the heal path has not confirmed; the fence's own per-step bound is
///   what covers a flush that started before the stall was known;
/// * never advance a position on a timed-out write: the rule row sits unmoved (read twice a
///   status period apart) and below the checkpoint of the writes made during the hold, and
///   never backwards (P6);
/// * the stall is logged once per episode, not once per due tick;
/// * after the heal everything drains within the bound: the row walks past the checkpoint,
///   all 400 keys are delivered, and no undelivered event (P5) remains.
///
/// Red on main: without the bound the loop parks in the first persist/reload due after
/// arming and never beats again, so the probes of the hold read `/livez` 503 "main loop
/// stalled for Ns"; nothing names the stall in the log and no heal connection is ever tried.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn e1_control_stall_keeps_the_stream() {
    let root = need_db!();
    let db = Db::fresh(&root, "chaos_e1").await;
    chaos_shop(&db).await;
    let log = FaultLog::new();
    let mock = Mock::start().await;
    mock.set_fault_log(log.clone());
    mock.tag("e1-hook");
    let host = server_addr(&root);
    let mainp = FaultProxy::start(&host, "main", Some(log.clone())).await;
    let binp = FaultProxy::start(&host, "binlog", Some(log.clone())).await;
    let qp = FaultProxy::start(&host, "query", Some(log.clone())).await;
    db.target("hook", "http", &mock.url(), None, "{}").await;
    join_rule(&db, "o", "hook", "orders").await;
    let (dsn_main, dsn_bin, dsn_q) = (
        via(&root, mainp.addr(), &db.schema),
        via(&root, binp.addr(), &db.schema),
        via(&root, qp.addr(), &db.schema),
    );
    let mut lazy = Lazy::start(
        "e1_control_stall_keeps_the_stream",
        &db,
        &proxy_env(&dsn_main, &dsn_bin, &dsn_q),
        Some(log.clone()),
    );
    ready_or_skip!(lazy, 60);
    let sp = Sampler::start(&db, log.clone());
    sp.add_proxy(&mainp);
    sp.add_proxy(&binp);
    sp.add_proxy(&qp);
    sp.add_log(&lazy.log_path);

    // Phase 1 flows cleanly first, so the hold is the only thing that can stop phase 2
    // and the status row has a real baseline to sit on while the writes time out.
    bulk_orders(&db, 1, 200).await;
    let cp1 = binlog_end(&db).await;
    db.tick().await;
    sp.add_phase("o", "phase 1", cp1.clone(), keyset(1, 200), &mock);
    drain(&sp, &lazy, &db, "o", cp1.clone(), 60).await;

    // The fault: the control role held. The binlog and query roles stay live — what can
    // stop the loop is an inline control statement, and the harness runs the persist
    // (LAZYWF_STATUS_MS=200) and the reload (LAZYWF_CONFIG_POLL_MS=1000) due every
    // heartbeat, so the loop reaches one within a second of arming.
    let conns_at_arm = mainp.conns();
    let delivered_at_arm = mainp.delivered_s2c();
    mainp.stall(true);
    log.add("control role held: the main proxy accepts every connection, relays nothing");
    let (pinned_f, pinned_p, _, _) = db.status("o").await.expect("row at the moment of arming");

    // Phase 2 is written after a wait on the FAULT's period (the first due lands well
    // inside these 3 s), not on any delivery: what races here is "did the loop reach a
    // control statement yet", never "did the binlog catch up".
    sleep_ms(3_000).await;
    bulk_orders(&db, 201, 400).await;
    let cp2 = binlog_end(&db).await;
    db.tick().await;
    sp.add_phase(
        "o",
        "phase 2 (written during the hold)",
        cp2.clone(),
        keyset(201, 400),
        &mock,
    );

    // The fault where it is implemented: while armed the control proxy handed the engine
    // no answer bytes at all — the proxy's own counter, the one measurement that can say
    // "the engine was allowed to see nothing" without racing the engine's pipeline.
    let delivered_now = mainp.delivered_s2c();
    assert_eq!(
        delivered_now,
        delivered_at_arm,
        "the control proxy passed {} more server->client bytes to the engine while held \
         ({} at arming): the control role was never deaf, so every claim below is about a \
         connection that was still being answered",
        delivered_now - delivered_at_arm,
        delivered_at_arm
    );

    // The hold, past the floor. `/livez` is served by a task of its own, so it answers for
    // as long as the loop beats: this is the loop's own heartbeat measured from outside, and
    // it is what the bound buys. On main the loop parks in the first control statement due
    // after arming and never beats again, so the probe reads 503 "main loop stalled for Ns"
    // once the 60 s floor of `health::STALL` has passed — the hold therefore has to outlive
    // the floor, and every probe of it is an assertion.
    let held = Instant::now();
    let mut probes = 0usize;
    while held.elapsed() < Duration::from_secs(70) {
        assert!(
            lazy_wire_fire::health::probe(lazy.health, "/livez").await,
            "/livez stopped answering {} s into the hold: the stream loop waits for a control \
             statement inline and stopped beating",
            held.elapsed().as_secs()
        );
        probes += 1;
        sleep_ms(2_000).await;
    }
    assert!(
        probes >= 25,
        "the hold was meant to outlive the 60 s floor of health::STALL and managed only \
         {probes} /livez probes: the fault did not stay armed for the whole window"
    );

    // The keys written during the hold are NOT at the mock yet — and must not be. A flush
    // fences on this same held role before it fires (`action::fence` runs on the main
    // account's pool), and a flush that cannot fence delivers nothing: the honest shape of
    // this fault is a loop that keeps beating and buffering while the deliveries wait for
    // the role, not deliveries bought by firing through a fence that never answered. That
    // none of them was lost is the drain below.
    let got = mock.keys_received();
    let early: Vec<String> = (201..=400)
        .map(|i| i.to_string())
        .filter(|k| got.contains(k))
        .collect();
    assert!(
        early.is_empty(),
        "{early:?} of the phase-2 keys reached the mock while the fence could not answer: a \
         flush must not fire on a boundary it was never allowed to fence"
    );

    // And the suppression is the engine's own decision, not an accident of the fence timing:
    // a flush that comes due while the control plane is not trusted parks (`FlushParked`)
    // instead of asking a fence it cannot trust — the fence rides a pool connection of the
    // same role, so it is exactly the thing that could answer on a session whose lock the
    // heal path has not confirmed. Its line is the record of that call being made.
    let parked_lines = lazy
        .log_lines_matching("firing waits for the heal path")
        .len();
    assert!(
        parked_lines >= 1,
        "no flush of the hold said why it did not fire: the loop is expected to park behind \
         the unconfirmed lock (FlushParked) rather than fire on a fence it cannot trust"
    );

    // And the heal never once mistook its own closing session for a peer: waiting for the server
    // to finish with the session that owned the lock is what the take's wait is for, and the
    // sentence that means "a peer has taken my place" is fatal — this node is still streaming (the
    // probes above), so it must never have been said. The peer's own case is proven the other way
    // by e2e's `instance_lock_taken_during_control_loss_is_fatal`, which dies on exactly it.
    let peer_lines = lazy.log_lines_matching("taken by another instance");
    assert!(
        peer_lines.is_empty(),
        "the heal path declared a peer that took the lock while this node went on streaming: the \
         refusal came from its own session the server had not reaped, and only a holder that is \
         not that session may be called a peer ({peer_lines:?})"
    );

    // The fault stayed a fact for the whole window: still no answer bytes through the
    // control proxy since arming — the proxy's own counter, not the engine's word.
    let delivered_now = mainp.delivered_s2c();
    assert_eq!(
        delivered_now,
        delivered_at_arm,
        "the control proxy passed {} more server->client bytes over the hold ({} at arming): \
         the control role was not held for the whole window",
        delivered_now - delivered_at_arm,
        delivered_at_arm
    );

    // The heal is the engine's own initiative: a NEW control connection arrived at the proxy
    // while the hold still stood (S2's pattern — the proxy's counter is what makes "the
    // engine retried" the proxy's claim to make, not the seed's hope).
    let conns_end = mainp.conns();
    assert!(
        conns_end > conns_at_arm,
        "the engine never asked for the control connection back over {} s of the hold ({} \
         accepts at arming, {conns_end} at its end): a loop parked in one unbounded await \
         never reaches the heal path",
        held.elapsed().as_secs(),
        conns_at_arm
    );

    // The stall is reported, once: the timed-out statement is named in the child's log.
    // Every due tick of the hold ran a bounded attempt, so per-due logging would put this
    // count in the dozens across the window above; per episode it is one.
    let stall_lines = lazy.log_lines_matching("control statement `").len();
    assert!(
        (1..=5).contains(&stall_lines),
        "the held control connection was named in the child's log {stall_lines} times: the \
         honest answer is between 1 and 5 — once per episode, not once per due tick, not never"
    );

    // Never advance a position on a timed-out write: the rule row, read twice a status
    // period apart, unmoved — and below the checkpoint of the writes made during the hold,
    // whose keys the loop had buffered but could not fire. It never went backwards over the
    // fault either (P6).
    let (f1, p1, _, _) = db.status("o").await.expect("row during the hold");
    sleep_ms(600).await;
    let (f2, p2, _, _) = db
        .status("o")
        .await
        .expect("row during the hold, second read");
    assert_eq!(
        (f2.clone(), p2),
        (f1.clone(), p1),
        "the rule row advanced while every status write was timing out: {f1}:{p1} and \
         then {f2}:{p2} — a write that timed out must never count as written"
    );
    assert!(
        (f2.clone(), p2) < cp2.clone(),
        "the rule row reached {f2}:{p2}, at or past the checkpoint of the writes made \
         during the hold ({}:{}), while every persist attempt ended as a timeout",
        cp2.0,
        cp2.1
    );
    assert!(
        (f2.clone(), p2) >= (pinned_f.clone(), pinned_p),
        "P6: the rule row went backwards over the hold: it is {f2}:{p2} and was \
         {pinned_f}:{pinned_p} when the hold was armed"
    );

    // Heal. The stream never stopped, so what remains is the held writes landing and the
    // row walking past the checkpoint.
    log.add("control role healed");
    mainp.heal();
    drain(&sp, &lazy, &db, "o", cp2.clone(), 90).await;
    assert_all_keys(&mock, 1, 400, "E1");
    let (delivered, repeated) = delivery_report(&mock);
    eprintln!(
        "E1: 400 write-once keys through a held control connection: the loop kept \
         streaming and beating, {parked_lines} flushes parked rather than fire on a fence it \
         could not trust, the row sat at {f2}:{p2} through the hold (stall logged \
         {stall_lines}x), after the heal everything drained (deliveries={delivered}, \
         repeated={repeated})",
    );
    assert_no_undelivered(&lazy);
    lazy.kill();
    sp.stop();
}

// ------------------------------------------------------------------------ Q1 query role

/// Q1 (liveness rule, the query role): the peer behind `LAZYWF_QUERY_DSN` accepts every
/// connection and answers nothing on any of them, new or already relayed, while the control and
/// binlog roles stay live. The rule's keys come from a trigger's `keys_sql`, which is read on that
/// account at the head of every flush — the one wait of the flush path the driver bounds nowhere:
/// `mysql_async`'s pool waitlist has no timer, so the checkout for the statement parks the flush's
/// task there with the rule's keys in its hands. Nothing else notices: the target is never asked,
/// so no send times out; no key is refused, so no strike is counted and no `lazywf::undelivered`
/// WARN ever fires; `/livez` stays 200 because the loop beats between the bounded waits. The only
/// thing that ever came back was the kernel's keepalive, ~11 min 45 s later — and not at all
/// behind a hop that terminates TCP for us, which is the deployment this rule exists for.
///
/// The `keys_sql` half is also the half that loses keys: a flush that parks before its keys come
/// back holds them out of the buffer, so this is the fault where "costs latency, never a delivery"
/// is worth the most testing.
///
/// Properties:
/// * the fault is a fact where it is performed — zero server→client answer bytes through the query
///   proxy for the whole hold (its own counter, E1's pattern), while it kept *accepting*
///   connections: the flushes asking for one back is the engine's claim, not the seed's;
/// * the stall is bounded and it is *said*: within a bound plus slack of arming, the child's log
///   names the checkout that timed out, and it names it once per episode rather than once per
///   retry;
/// * the flush comes back and asks again (the retry's `flush failed:` line), which on main it never
///   does — the task is parked;
/// * nothing is lost or half-applied while the role is held: no phase-2 key reaches the mock (a
///   flush that could not read its keys sends nothing), the rule's row sits unmoved and below the
///   phase-2 checkpoint, and never backwards (P2, P6);
/// * the hold is an outage and not poison: no `lazywf::undelivered` event at all (P5), and `/livez`
///   answers 200 for every probe of it;
/// * the source's silence is visible while it lasts: `/status` carries `source_silence_seconds`
///   (measured at read time, so a status row the control plane stopped writing cannot freeze it);
/// * after the heal everything drains: all 100 keys with the documents they should have, the row
///   past the checkpoint (P1).
///
/// Red on main: the hold is silent. No line names the checkout, no flush returns, and the phase-2
/// keys reach the mock only once the kernel gives up on the parked socket or the proxy resumes
/// relaying, whichever the seed's own timing allows.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn q1_query_role_stall_ends_a_parked_flush() {
    let root = need_db!();
    let db = Db::fresh(&root, "chaos_q1").await;
    chaos_shop(&db).await;
    let log = FaultLog::new();
    let mock = Mock::start().await;
    mock.set_fault_log(log.clone());
    mock.tag("q1-hook");
    let host = server_addr(&root);
    let mainp = FaultProxy::start(&host, "main", Some(log.clone())).await;
    let binp = FaultProxy::start(&host, "binlog", Some(log.clone())).await;
    let qp = FaultProxy::start(&host, "query", Some(log.clone())).await;
    db.target("hook", "http", &mock.url(), None, "{}").await;
    db.exec_params(
        "INSERT INTO lazy_wire_fire_rule (name, target, template, debounce_ms) VALUES (?, ?, 'POST /hook HTTP/1.1\n\n{{join keys \",\"}}', 100)",
        ("o", "hook"),
    )
    .await;
    // A `keys_sql` trigger: the changed row names itself, and the keys to fire are what a
    // statement on the query account says they are. This is the flush-path statement the fault
    // holds, and the seed would prove nothing if the rule did not ride that account.
    db.trigger(
        "o",
        "items",
        None,
        Some("SELECT order_id AS _key FROM items WHERE id = :new.id"),
    )
    .await;
    let (dsn_main, dsn_bin, dsn_q) = (
        via(&root, mainp.addr(), &db.schema),
        via(&root, binp.addr(), &db.schema),
        via(&root, qp.addr(), &db.schema),
    );
    let mut lazy = Lazy::start(
        "q1_query_role_stall_ends_a_parked_flush",
        &db,
        &proxy_env(&dsn_main, &dsn_bin, &dsn_q),
        Some(log.clone()),
    );
    ready_or_skip!(lazy, 60);
    let sp = Sampler::start(&db, log.clone());
    sp.add_proxy(&mainp);
    sp.add_proxy(&binp);
    sp.add_proxy(&qp);
    sp.add_log(&lazy.log_path);

    /// The design's items: one row per order, so the keys the `keys_sql` returns are the ids
    /// themselves and [`assert_all_keys`] can read the range off the load.
    async fn bulk_items(db: &Db, from: u32, to: u32) {
        let rows: Vec<String> = (from..=to)
            .map(|i| format!("({i}, {i}, 'thing', 1)"))
            .collect();
        db.exec(&format!("INSERT INTO items VALUES {}", rows.join(",")))
            .await;
    }

    // Phase 1 with the role live: the proxy is known-good, the row has a real baseline, and the
    // hold can be the only thing that stops phase 2.
    bulk_items(&db, 1, 50).await;
    let cp1 = binlog_end(&db).await;
    db.tick().await;
    sp.add_phase("o", "phase 1", cp1.clone(), keyset(1, 50), &mock);
    drain(&sp, &lazy, &db, "o", cp1.clone(), 60).await;

    // The fault. `cut_all` first: a checkout that reuses an idle pooled connection needs no
    // network at all, so the hold has to take the connections the flush already holds before
    // "the peer answers nothing" is the reason a flush cannot get one.
    let conns_at_arm = qp.conns();
    let answered_at_arm = qp.delivered_s2c();
    qp.cut_all();
    qp.stall(true);
    log.add("query role held: the query proxy accepts every connection, relays nothing");
    let (pinned_f, pinned_p, _, _) = db.status("o").await.expect("row at the moment of arming");

    // Phase 2 after a wait on the FAULT's period, not on any delivery: what races here is "did the
    // engine reach a flush through the held account yet", never "did the binlog catch up".
    sleep_ms(3_000).await;
    bulk_items(&db, 51, 100).await;
    let cp2 = binlog_end(&db).await;
    db.tick().await;
    sp.add_phase(
        "o",
        "phase 2 (written during the hold)",
        cp2.clone(),
        keyset(51, 100),
        &mock,
    );

    // The fault where it is implemented: armed, the query proxy handed the engine no answer bytes
    // at all — its own counter, the one measurement that can say "the engine was allowed to see
    // nothing" without racing the engine's pipeline.
    let answered_now = qp.delivered_s2c();
    assert_eq!(
        answered_now,
        answered_at_arm,
        "the query proxy passed {} more server->client bytes to the engine while held ({} at \
         arming): the query role was never deaf, so every claim below is about a connection that \
         was still being answered",
        answered_now - answered_at_arm,
        answered_at_arm
    );

    // The hold, past a bound and its retries. `/livez` is a task of its own: a held query role is
    // an outage to wait out, not a reason to look dead, and the loop must go on beating (and
    // go on persisting) while every flush that needs the role times out.
    let held = Instant::now();
    let mut probes = 0usize;
    while held.elapsed() < Duration::from_secs(32) {
        assert!(
            lazy_wire_fire::health::probe(lazy.health, "/livez").await,
            "/livez stopped answering {} s into the hold: something on the loop's own task waits \
             for the held query role inline",
            held.elapsed().as_secs()
        );
        probes += 1;
        sleep_ms(2_000).await;
    }
    assert!(probes >= 10, "the hold managed only {probes} /livez probes");

    // The bounded wait, said. Every flush of the hold ran a bounded checkout, so per-retry logging
    // would put the count in the dozens; per episode it is one line, and there is at least one —
    // on main there are none, because the checkout never returns to time out.
    let stall_lines = lazy.log_lines_matching("never got a connection");
    assert!(
        !stall_lines.is_empty(),
        "the held query role was never named in the child's log over {} s: either the checkout of \
         the flush path is unbounded (the flush is parked on the pool's waitlist, and this seed \
         would go on hanging) or the fault never reached it — the proxy accepted {} connections",
        held.elapsed().as_secs(),
        qp.conns() - conns_at_arm,
    );
    assert!(
        stall_lines
            .iter()
            .any(|l| l.contains("keys_sql") && l.contains("answers nothing")),
        "the stall line does not say what stalled: {stall_lines:?}"
    );
    assert!(
        stall_lines.len() <= 3,
        "the stall was logged {} times over one episode: the fault is one line per outage, not \
         one per flush of every rule that needs the role",
        stall_lines.len()
    );
    // And the flush itself came back: the retry's own line carries the record of the wait that
    // failed. A parked task logs nothing at all, which is the shape of the bug.
    let retry_lines = lazy.log_lines_matching("did not get a connection");
    assert!(
        !retry_lines.is_empty(),
        "no flush ever reported its timed-out checkout, so no flush came back from it: {:?}",
        lazy.log_lines_matching("flush failed")
            .into_iter()
            .rev()
            .take(5)
            .collect::<Vec<_>>()
    );
    assert!(
        retry_lines.iter().all(|l| l.contains("keys_sql")),
        "the flush that failed blamed something other than the statement that rides the held \
         account: {retry_lines:?}"
    );
    // The engine kept asking for the connection back over the hold — the proxy's accept counter,
    // the measurement that makes "it retried" the proxy's claim rather than the seed's hope. One
    // parked checkout would have stopped at one.
    assert!(
        qp.conns() - conns_at_arm >= 2,
        "the engine asked for a query connection {} times over {} s of the hold: a flush whose \
         checkout never returns never asks again",
        qp.conns() - conns_at_arm,
        held.elapsed().as_secs()
    );

    // Nothing is at the mock that should not be: the keys of phase 2 cannot be sent by a flush
    // that never read them, and none of phase 1's arrived twice.
    let got = mock.keys_received();
    let early: Vec<String> = (51..=100)
        .map(|i| i.to_string())
        .filter(|k| got.contains(k))
        .collect();
    assert!(
        early.is_empty(),
        "{early:?} of the phase-2 keys reached the mock while the query role could not answer: a \
         flush must not send documents it was never allowed to read"
    );

    // Never advance a position on a flush that timed out: the rule's row, read twice a status
    // period apart, unmoved — and below the checkpoint of the writes made during the hold, whose
    // keys the loop had buffered but could not resolve. It never went backwards either (P6).
    let (f1, p1, _, _) = db.status("o").await.expect("row during the hold");
    sleep_ms(600).await;
    let (f2, p2, _, _) = db
        .status("o")
        .await
        .expect("row during the hold, second read");
    assert_eq!(
        (f2.clone(), p2),
        (f1.clone(), p1),
        "the rule row advanced while every flush of the hold timed out getting its keys: {f1}:{p1} \
         and then {f2}:{p2} — a flush that never read its keys must not spend their position"
    );
    assert!(
        (f2.clone(), p2) < cp2.clone(),
        "the rule row reached {f2}:{p2}, at or past the checkpoint of the writes made during the \
         hold ({}:{}), while every flush that owed them failed",
        cp2.0,
        cp2.1
    );
    assert!(
        (f2.clone(), p2) >= (pinned_f.clone(), pinned_p),
        "P6: the rule row went backwards over the hold: it is {f2}:{p2} and was {pinned_f}:{pinned_p} \
         when the hold was armed"
    );

    // The silence is visible: `/status` carries the age of the last answered source round trip,
    // measured when it is asked (a row the control plane stopped writing would freeze at whatever
    // it last said, which is exactly when the number is wanted).
    let s = lazy.status().await;
    let silence = s["source_silence_seconds"].as_f64().unwrap_or_else(|| {
        panic!("/status carries no source_silence_seconds while the query role is held: {s}")
    });
    assert!(
        silence.is_finite() && silence >= 0.0,
        "/status reports source_silence_seconds = {silence}, which is not an age"
    );
    // And the outage costs latency only: no key took a strike for a peer that would not answer.
    assert_no_undelivered(&lazy);

    // Heal. The stream never stopped, so what remains is the held keys landing and the row walking
    // past the checkpoint — and the pool still being able to hand out a connection after every one
    // of those timed-out checkouts, which is what the drain below measures: a bound that leaked a
    // pool slot per timeout could never deliver again.
    log.add("query role healed");
    qp.heal();
    drain(&sp, &lazy, &db, "o", cp2.clone(), 120).await;
    assert_all_keys(&mock, 1, 100, "Q1");
    let (delivered, repeated) = delivery_report(&mock);
    eprintln!(
        "Q1: 100 write-once keys through a held query role: the checkout of `keys_sql` timed out \
         and came back (stall logged {}x over one episode, {} retries reported it), the row sat \
         at {f2}:{p2} through the hold, /livez answered {probes} probes, /status carried a source \
         silence of {silence:.1} s, after the heal everything drained (deliveries={delivered}, \
         repeated={repeated})",
        stall_lines.len(),
        retry_lines.len(),
    );
    assert_no_undelivered(&lazy);
    lazy.kill();
    sp.stop();
}

// ---------------------------------------------------------------- Q2 query role, a running statement

/// Q2 (the liveness rule, on the statement itself): the query role answers every **new** session
/// and stops answering the one thing it already has in flight — the flush's `keys_sql` is written,
/// received, worked on, and never answered. No error, no result, nothing. `mysql_async` puts no
/// read timeout on an `exec`, so without asking the peer the flush's task simply waits: the target
/// is never asked (no send timed out), no key was refused (no strike, no `lazywf::undelivered`
/// WARN), the rule's row cannot move, and `/livez` stays 200 because the loop beats between the
/// bounded waits. Q1 bounded the wait *for* a connection; this is the wait for the answer to a
/// request already handed over, which nothing bounded at all.
///
/// [`crate::action::query_io`] is the fix — after [`crate::action::QUERY_LIVENESS_PERIOD`] with no
/// answer it opens a fresh session of the same account and asks something trivial — and the seed is
/// its two arms, with the fault injected per session by `FaultProxy::hold_s2c` (a stall cannot
/// imitate this: it freezes both directions on every connection, so the peer never answers anything
/// and the probe would be ruled silent for the wrong reason):
///
/// * **A — a peer that answers is not an outage.** The statement's session stops answering and the
///   role keeps answering fresh ones. The flush must go on waiting (a `keys_sql` over a million
///   rows is an ordinary Tuesday) and the fault must never be named in the log. The proxy's own
///   counters are the witnesses, as they are everywhere in this file: the frozen sessions cannot
///   deliver a byte, so every server→client byte the engine was allowed to see during the window
///   came from a session accepted *after* the hold was armed — a probe's — and their count is the
///   probe cadence, which is more than any pool checkout of the single parked flush would dial.
///   (One rule, one lane: from the parked insert to the verdict there is exactly one flush alive on
///   that role, so nothing else is dialling either.)
///
/// * **B — a peer that answers nothing anywhere.** The same freeze over the sessions accepted from
///   now on, so a probe's session opens and never speaks: the flush ends as a retry within its
///   period plus its bound, one WARN for the episode; the keys stay buffered, the row does not move,
///   no key takes a strike, `/livez` keeps answering; and after the heal the same rule drains
///   everything — which is the proof that abandoning a statement leaked no pool slot, since a
///   leaked one would starve the retries and nothing would ever drain.
///
/// The parked statement's duration is not a literal in the SQL: the `SLEEP` is fed by a row the seed
/// flips, so the held statement really does keep the server busy while the *retry* after the heal
/// comes back at once. A fixed sleep there would have the drain measure the server's patience
/// instead of the pool's.
#[tokio::test]
async fn q2_query_role_stall_of_a_running_statement_ends_the_flush() {
    let root = need_db!();
    let db = Db::fresh(&root, "chaos_q2").await;
    chaos_shop(&db).await;
    db.exec("CREATE TABLE lazywf_hold (armed INT NOT NULL)")
        .await;
    db.exec("INSERT INTO lazywf_hold VALUES (1)").await;
    let log = FaultLog::new();
    let mock = Mock::start().await;
    mock.set_fault_log(log.clone());
    mock.tag("q2-hook");
    let host = server_addr(&root);
    let mainp = FaultProxy::start(&host, "main", Some(log.clone())).await;
    let binp = FaultProxy::start(&host, "binlog", Some(log.clone())).await;
    let qp = FaultProxy::start(&host, "query", Some(log.clone())).await;
    db.target("hook", "http", &mock.url(), None, "{}").await;
    db.exec_params(
        "INSERT INTO lazy_wire_fire_rule (name, target, template, debounce_ms) VALUES (?, ?, 'POST /hook HTTP/1.1\n\n{{join keys \",\"}}', 100)",
        ("o", "hook"),
    )
    .await;
    // A `keys_sql` trigger, so the keys a flush fires are what a statement on the query account
    // says they are: without this the seed would never touch `LAZYWF_QUERY_DSN` and would prove
    // nothing about it. The sleep is a `CASE` over a row rather than a literal, which is what lets
    // one key hold the server for a minute while the rest of the load runs at full speed — and
    // lets the seed turn the sleep off before the heal.
    db.trigger(
        "o",
        "items",
        None,
        Some(
            "SELECT order_id AS _key, \
             SLEEP(IF(order_id = 5001 AND (SELECT armed FROM lazywf_hold LIMIT 1) = 1, 60, 0)) \
             AS liveness_hold FROM items WHERE id = :new.id",
        ),
    )
    .await;
    let (dsn_main, dsn_bin, dsn_q) = (
        via(&root, mainp.addr(), &db.schema),
        via(&root, binp.addr(), &db.schema),
        via(&root, qp.addr(), &db.schema),
    );
    // The child at debug for one reason: the probe's own line is the only place the engine says it
    // asked the peer, and this seed's first arm is a claim about that asking. Everything else the
    // seed asserts it reads from `/livez`, `/status`, the rule's row, the mock or the proxy.
    let mut vars = proxy_env(&dsn_main, &dsn_bin, &dsn_q).to_vec();
    vars.push(("RUST_LOG", "lazy_wire_fire=debug"));
    let mut lazy = Lazy::start(
        "q2_query_role_stall_of_a_running_statement_ends_the_flush",
        &db,
        &vars,
        Some(log.clone()),
    );
    ready_or_skip!(lazy, 60);
    let sp = Sampler::start(&db, log.clone());
    sp.add_proxy(&mainp);
    sp.add_proxy(&binp);
    sp.add_proxy(&qp);
    sp.add_log(&lazy.log_path);

    /// One row per key, as Q1 loads them: `id = order_id`, so the `keys_sql`'s answer is the key.
    async fn bulk_items(db: &Db, from: u32, to: u32) {
        let rows: Vec<String> = (from..=to)
            .map(|i| format!("({i}, {i}, 'thing', 1)"))
            .collect();
        db.exec(&format!("INSERT INTO items VALUES {}", rows.join(",")))
            .await;
    }

    /// The keys the hold owes: the parked one and the bulk written behind it.
    fn owed() -> BTreeSet<String> {
        let mut want: BTreeSet<String> = (51..=100).map(|i| i.to_string()).collect();
        want.insert("5001".to_string());
        want
    }

    /// The server's own claim that the statement the hold must catch is working right now: a
    /// row of this schema carrying the seed's statement text in its processlist. Both servers
    /// put a prepared statement's text into `INFO` while it executes (verified on MySQL 8.4 and
    /// MariaDB 10.11), so this is the strongest witness there is that the freeze lands on a
    /// running statement. `COMMAND` is deliberately not filtered: over the binary protocol — how
    /// the query account prepares — MySQL 8.4 reports the executing session as `Execute`, not
    /// `Query`, and the column must not be what decides whether the statement is running.
    /// `id <> CONNECTION_ID()` keeps this seed's own polling row (which names the column in its
    /// `LIKE`) out of its own count.
    async fn statement_running(db: &Db) -> bool {
        let mut c = db.conn().await;
        let n: Option<Option<u64>> = c
            .exec_first(
                "SELECT COUNT(*) FROM information_schema.processlist \
                 WHERE db = ? AND id <> CONNECTION_ID() \
                 AND info LIKE '%liveness_hold%'",
                (&db.schema,),
            )
            .await
            .ok();
        quit(c).await;
        n.flatten().unwrap_or(0) > 0
    }

    // Phase 1 with the role live: the proxy is known-good, the keys have a real baseline, and the
    // hold can be the only thing that stops phase 2.
    bulk_items(&db, 1, 50).await;
    let cp1 = binlog_end(&db).await;
    db.tick().await;
    sp.add_phase("o", "phase 1", cp1.clone(), keyset(1, 50), &mock);
    drain(&sp, &lazy, &db, "o", cp1.clone(), 60).await;

    // The statement to hold, inserted on its own so the parked flush's `keys_sql` is one statement
    // of the seed's choosing.
    let bytes_before = qp.bytes();
    bulk_items(&db, 5001, 5001).await;
    wait_for(
        Duration::from_secs(30),
        "the held statement to reach the query proxy",
        || async {
            // The proxy's own counter, taken as the client's bytes come off its socket: 60 of them
            // is the prepared statement and its execution, which is the request whose answer is
            // about to stop coming. Gating here rather than arming blind is what makes "the fault
            // landed on a statement that is already running" a fact and not a hope.
            (qp.bytes() >= bytes_before + 60).then_some(())
        },
    )
    .await;
    // And the proxy's counter says the engine wrote the bytes, not that the server took them
    // up: a flush can still fail its checkout and redial the statement behind this gate. Ask
    // the server itself before freezing the role, so the hold lands on a session whose
    // statement is provably running, and not on one that is about to be abandoned.
    wait_for(
        Duration::from_secs(30),
        "the server to put the held statement in its processlist",
        || async { statement_running(&db).await.then_some(()) },
    )
    .await;
    let conns_at_arm = qp.conns();
    let answered_at_arm = qp.delivered_s2c();
    qp.hold_s2c();
    log.add("query role: the session carrying the statement answers nothing, new sessions do");
    let (pinned_f, pinned_p, _, _) = db.status("o").await.expect("row at the moment of arming");

    // The writes behind the parked flush, during the hold: their keys are buffered and owed, and
    // no flush that cannot read its keys may spend their position.
    bulk_items(&db, 51, 100).await;
    let cp2 = binlog_end(&db).await;
    db.tick().await;
    sp.add_phase(
        "o",
        "phase 2 (written during the hold)",
        cp2.clone(),
        owed(),
        &mock,
    );

    /// How many times the engine asked the peer about the parked statement, and how many of those
    /// askings it ruled silent — read from the child's own log, the only place the asking appears.
    fn probe_lines(lazy: &Lazy) -> Vec<String> {
        lazy.log_lines_matching("query liveness probe for a trigger's `keys_sql`")
    }
    fn answered_probes(lazy: &Lazy) -> usize {
        probe_lines(lazy)
            .iter()
            .filter(|l| l.contains("the statement keeps running"))
            .count()
    }
    fn deaf_probes(lazy: &Lazy) -> usize {
        probe_lines(lazy)
            .iter()
            .filter(|l| l.contains("gave no answer to a fresh session"))
            .count()
    }

    // ---- A. a peer that answers on a fresh session is not an outage: keep waiting, say nothing.
    // Two periods of it, so the probe has been opened more than once by the time the arm is judged.
    let held = Instant::now();
    let mut probes = 0usize;
    while held.elapsed() < Duration::from_secs(26) {
        assert!(
            lazy_wire_fire::health::probe(lazy.health, "/livez").await,
            "/livez stopped answering {} s into the hold: something on the loop's own task waits \
             for the held statement inline",
            held.elapsed().as_secs()
        );
        probes += 1;
        sleep_ms(2_000).await;
    }
    assert!(probes >= 10, "the hold managed only {probes} /livez probes");

    // The engine asked, and the peer answered. The child's own probe lines are the witness that the
    // asking happened — a probe is invisible in `/status` and at the default log level, and "the
    // flush is still waiting" is otherwise indistinguishable from "the flush is parked with no way
    // out", which is the bug. The proxy's counter is the second half: the frozen sessions cannot
    // hand the client a byte, so every answer byte the engine was allowed to see in the window came
    // in on a connection accepted *after* the hold was armed. (A pool checkout dials those too, so
    // the accept count alone would not tell a probe from a session — which is why the lines, not the
    // accepts, carry the claim.)
    // Watched for, not timed against the loop above: the second asking falls due a period after
    // the first, and the first one's own connect is inside the engine's clock, not the seed's, so
    // a busy host can push it past a fixed window. `wait_for` scales with the host the way every
    // other wait in this harness does, and the failure it reports is the real one — the asking
    // never happened.
    let arm_window = held.elapsed();
    wait_for(
        Duration::from_secs(60),
        "two answered liveness probes of the parked statement",
        || async { (answered_probes(&lazy) >= 2).then_some(()) },
    )
    .await;
    let answered = answered_probes(&lazy);
    let deaf = deaf_probes(&lazy);
    assert_eq!(
        deaf, 0,
        "the peer was ruled silent {deaf} time(s) while the query role was answering every fresh \
         session: a role that answers is a role with work in progress, and ending that flush is the \
         false positive the rule must never produce"
    );
    let answered_now = qp.delivered_s2c();
    assert!(
        answered_now > answered_at_arm,
        "the query proxy delivered no answer bytes at all over {} s of the hold ({} at arming, {} \
         connections accepted since): the probes above were never answered on a session the hold \
         lets through, so the flush waiting here proves nothing",
        held.elapsed().as_secs(),
        answered_at_arm,
        qp.conns() - conns_at_arm,
    );

    // And the fault was not named: a peer that answers is a server with work in progress, not an
    // outage. This is the assertion that separates the rule from a plain read timeout.
    let silent = lazy.log_lines_matching("went silent");
    assert!(
        silent.is_empty(),
        "a held statement on a role that answered every probe was written up as stalled: {silent:?}",
    );

    // Nothing at the mock that should not be there. If the statement had escaped the hold it would
    // have been answered, the flush would have completed, and this is the line that says so.
    let got = mock.keys_received();
    let early: Vec<String> = owed().into_iter().filter(|k| got.contains(k)).collect();
    assert!(
        early.is_empty(),
        "{early:?} reached the mock while the statement that names them was being held back: a \
         flush must not send documents it was never allowed to read (or the hold never reached the \
         session that carried the statement)"
    );

    // Never advance a position on a flush that has not read its keys: the row read twice a status
    // period apart, unmoved, below the checkpoint of the writes made during the hold, and never
    // backwards (P6).
    let (f1, p1, _, _) = db.status("o").await.expect("row during the hold");
    sleep_ms(600).await;
    let (f2, p2, _, _) = db
        .status("o")
        .await
        .expect("row during the hold, second read");
    assert_eq!(
        (f2.clone(), p2),
        (f1.clone(), p1),
        "the rule row advanced while the flush that owed its keys was parked on a statement that \
         was not being answered: {f1}:{p1} and then {f2}:{p2}"
    );
    assert!(
        (f2.clone(), p2) < cp2.clone(),
        "the rule row reached {f2}:{p2}, at or past the checkpoint of the writes made during the \
         hold ({}:{}), while the flush that owed them had not read a key",
        cp2.0,
        cp2.1
    );
    assert!(
        (f2.clone(), p2) >= (pinned_f.clone(), pinned_p),
        "P6: the rule row went backwards over the hold: it is {f2}:{p2} and was \
         {pinned_f}:{pinned_p} when the hold was armed"
    );
    // The outage costs latency only: no key took a strike for a peer that would not answer it.
    assert_no_undelivered(&lazy);
    // And it is visible: `/status` still answers, with the age of the last answered source round
    // trip computed as it is asked.
    let s = lazy.status().await;
    let silence = s["source_silence_seconds"].as_f64().unwrap_or_else(|| {
        panic!("/status carries no source_silence_seconds during the hold: {s}")
    });
    assert!(
        silence.is_finite() && silence >= 0.0,
        "/status reports source_silence_seconds = {silence}, which is not an age"
    );

    // ---- B. now nothing anywhere is answered: the same freeze over the sessions accepted from
    // here on, so the probe's own session opens and never speaks.
    qp.hold_all_s2c();
    log.add("query role held everywhere: no session, new or old, is answered");
    let verdict = wait_for(
        Duration::from_secs(40),
        "the silent verdict on the held statement",
        || async {
            let lines = lazy.log_lines_matching("went silent");
            (!lines.is_empty()).then_some(lines)
        },
    )
    .await;
    assert!(
        verdict
            .iter()
            .any(|l| l.contains("keys_sql") && l.contains("went silent")),
        "the verdict does not name the statement that went silent: {verdict:?}"
    );
    let said = lazy.log_lines_matching("went silent");
    let deaf = deaf_probes(&lazy);
    assert!(
        deaf >= 1,
        "the flush ended as stalled without a single probe reporting a silent peer: the verdict \
         must come from an asking that got nothing, not from anything else"
    );
    assert!(
        said.len() <= 3,
        "the silent statement was logged {} times over one episode: the fault is one line per \
         outage, not one per flush of every rule that needs the role",
        said.len()
    );
    // The flush came back by itself: the retry's own line carries the record of the statement that
    // was abandoned. A task parked on the answer it never gets logs nothing at all — that is the
    // shape of the bug this seed exists for. The lane writes the verdict above and this line a
    // few hundred microseconds apart (the failed chaos run 49480301436 attempt 1: 0.6 ms), and a
    // single read that lands between the two reports `[]` — so the line is waited for as the
    // event it is, the way the verdict itself is: the assert is the predicate, and a flush that
    // never reports the silent statement as its reason still fails, bounded and by name.
    wait_for(
        Duration::from_secs(10),
        "the flush's `flush failed` line naming the silent statement as its reason",
        || async {
            let tail: Vec<String> = lazy
                .log_lines_matching("flush failed")
                .into_iter()
                .rev()
                .take(8)
                .collect();
            tail.iter()
                .any(|l| l.contains("answered nothing") && l.contains("keys_sql"))
                .then_some(tail)
        },
    )
    .await;
    // Still nothing sent, still no position spent, still no strike, still alive.
    let got = mock.keys_received();
    let early: Vec<String> = owed().into_iter().filter(|k| got.contains(k)).collect();
    assert!(
        early.is_empty(),
        "{early:?} reached the mock after the statement that names them was ruled silent: the \
         flush must end as a retry, not send keys it was never allowed to read"
    );
    let (f3, p3, _, _) = db.status("o").await.expect("row after the verdict");
    assert!(
        (f3.clone(), p3) < cp2.clone(),
        "the rule row reached {f3}:{p3} after the verdict, at or past the checkpoint of the writes \
         made during the hold ({}:{})",
        cp2.0,
        cp2.1
    );
    assert!(
        (f3.clone(), p3) >= (f2.clone(), p2),
        "P6: the row went backwards on the verdict: {f2}:{p2} then {f3}:{p3}"
    );
    assert!(
        lazy_wire_fire::health::probe(lazy.health, "/livez").await,
        "/livez did not answer after the verdict: the abandoned statement is being waited on inline"
    );
    assert_no_undelivered(&lazy);

    // Heal. The sleep is turned off first, so what the drain measures is the pool handing out a
    // connection after an abandoned statement rather than the server's patience: the retry's own
    // statement reads the row and returns at once.
    db.exec("UPDATE lazywf_hold SET armed = 0").await;
    log.add("query role healed");
    qp.heal();
    drain(&sp, &lazy, &db, "o", cp2.clone(), 120).await;
    assert_all_keys(&mock, 1, 100, "Q2");
    assert!(
        mock.keys_received().contains("5001"),
        "the key whose statement was abandoned never arrived after the heal: the retry could not \
         get a connection, which is what an abandoned statement that leaked its pool slot looks like"
    );
    let (delivered, repeated) = delivery_report(&mock);
    eprintln!(
        "Q2: 51 write-once keys behind a statement the query role never answered: the engine asked \
         the peer on a fresh session {answered} times and was answered every time (no stall said in \
         {} s of waiting, {} answer byte(s) still flowed from the role while its held sessions \
         gave none), then the role went deaf everywhere and the flush ended as a retry in its period plus its bound ({} \
         probe(s) met silence, {} line(s) for the episode, the row sat at {f3}:{p3} through it), \
         /livez answered {probes} probes, /status carried a source silence of {silence:.1} s, and \
         after the heal everything drained (deliveries={delivered}, repeated={repeated})",
        arm_window.as_secs(),
        answered_now - answered_at_arm,
        deaf,
        said.len(),
    );
    assert_no_undelivered(&lazy);
    lazy.kill();
    sp.stop();
}

// --------------------------------------------------------------------------- B1 backpressure

/// B1 (#282): the engine pauses its own reader on the pending-key budget, and while it is
/// paused the dump connection dies — the exact observable event of the server dropping a
/// dump thread that stopped pulling (`net_write_timeout`, whose 60 s default no test on the
/// shared servers may wait out, let alone reconfigure: no `SET GLOBAL` here, and the cut
/// below touches only this engine's own connection through its own proxy). The claims, each
/// gated on an observed event:
///
/// * the pause really happens, and where it was taken is asked of the shipped binary rather
///   than of a published snapshot: `/status` says the reader is paused, and the child's own
///   WARN line of that instant carries the boundary count, which is held to one 10-key
///   transaction past the budget (a `/status` publish may be younger than the `begin` that
///   emptied the buffer while the pause still held, so it is no witness for that number);
/// * the engine keeps making real progress while paused *with the dump connection already
///   gone*: the in-flight flush completes and the pause ends by itself (the drain arms are
///   not gated by the pause — only the reader's poll is);
/// * the dead connection is noticed when the reader next polls and the reconnect rides the
///   saved APPLIED position (P1 + P6 are the sampler's: nothing committed is lost, no
///   position ever went backwards), so every key arrives;
/// * duplicates stay inside the fault window (the sampler's P4) — re-reading from the
///   applied position re-marks what the buffer forgot, which is the at-least-once price of
///   the design and is reported, not hidden.
///
/// What makes the premise — 24 commits landing while one flush is in flight — a fact at any
/// load rather than a race against a fixed 2.5 s window is [`measured_write_cost`], the same
/// #294 idiom this seed's in-process twin uses: the flush window and the target's own
/// timeout are derived from the cost of a commit measured with this child already running.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn b1_backpressure_pause_outlives_a_dump_cut() {
    let root = need_db!();
    let db = Db::fresh(&root, "chaos_b1").await;
    chaos_shop(&db).await;
    let log = FaultLog::new();
    let mock = Mock::start().await;
    mock.set_fault_log(log.clone());
    mock.tag("b1-hook");
    let host = server_addr(&root);
    let mainp = FaultProxy::start(&host, "main", Some(log.clone())).await;
    let binp = FaultProxy::start(&host, "binlog", Some(log.clone())).await;
    let qp = FaultProxy::start(&host, "query", Some(log.clone())).await;
    db.target("hook", "http", &mock.url(), None, "{}").await;
    join_rule(&db, "o", "hook", "orders").await;
    let (dsn_main, dsn_bin, dsn_q) = (
        via(&root, mainp.addr(), &db.schema),
        via(&root, binp.addr(), &db.schema),
        via(&root, qp.addr(), &db.schema),
    );
    let mut env = proxy_env(&dsn_main, &dsn_bin, &dsn_q).to_vec();
    env.push(("LAZYWF_PENDING_BUDGET", "100"));
    let mut lazy = Lazy::start(
        "b1_backpressure_pause_outlives_a_dump_cut",
        &db,
        &env,
        Some(log.clone()),
    );
    ready_or_skip!(lazy, 60);
    let sp = Sampler::start(&db, log.clone());
    sp.add_proxy(&mainp);
    sp.add_proxy(&binp);
    sp.add_proxy(&qp);
    sp.add_log(&lazy.log_path);

    // A slow target makes one generation stay in flight for seconds; while it is out, the
    // rule's one lane cannot take the next generation and every commit only feeds the
    // buffer — which is what the budget is measured on. The delay is inside the target's
    // own timeout, so every answer is a delivery. Both of those numbers used to be idle-box
    // constants (`delay(2500, 3000)`), and that is what made this seed's premise a coin flip
    // on a loaded box (the #294 class, and the chaos twin of what #294 fixed in the e2e
    // pause test): one lane drains the whole buffer at each `begin`, so when the 24 commits
    // arrive more slowly than a fixed 2.5 s window answers — a 10-row commit costs hundreds
    // of ms to seconds under an IO stall — the count never crosses the budget at a boundary,
    // the pause never starts, and the wait below dies with its timeout without the engine
    // having done anything wrong. So the flush window is derived from the write cost it has
    // to outrun, measured here with this child already up and polling; `items` is no
    // trigger of rule `o`, so these 40 rows queue no key and answer none of its selects.
    let write = measured_write_cost(&db, "items", 4, 10, |i| format!("({i}, 1, 'p', 1)")).await;
    // One flush has to outlast a whole burst's worth of transactions. The pause starts at the
    // boundary that crosses the budget — the 11th transaction's 110 over 100 — so at 18 writes
    // per flush the pause holds for at least the remaining 7/18 of the window: several of the
    // 200 ms status ticks, at any measurement. Never under the 2.5 s this seed always had.
    let delay_ms = (18 * write.as_millis() as u64).max(2500);
    // And late but in time at any load: the child's clock runs from its own send, the mock's
    // from arrival, and a stalled box stretches the way between them. An answer that lands
    // past the target's `timeout_ms` is a failed flush whose keys go back into the buffer —
    // and then the one-transaction overshoot asserted below would be measuring a position no
    // boundary ever promised. Margin: four measured writes, never under 2.5 s.
    let timeout_ms = delay_ms + (4 * write.as_millis() as u64).max(2500);
    // ONE RULE for every wait that comes after the dump is cut below, so no fixed timeout is
    // left to be measured against the derived `delay_ms`. The slow hook is retired the instant
    // the pause's premise is proven — at the FIRST "reader resumed" line after the cut (see
    // below) — and at that instant at most ONE flush can still be held by the old delay: the
    // engine runs one lane, so the flush already in flight keeps the `delay_ms` it was taken
    // with, and only one later `begin` can win the race against the disarm and be taken slow too
    // (the 5 ms resume/re-pause gap seen on the load run is exactly that race). So every wait
    // after the cut costs its suite constant PLUS the worst remaining cost of that one held
    // flush: the resume wait 90 s + `delay`, the reconnect wait 60 s + `delay`, the drain 120 s +
    // `delay`. A slow disk drove the derived `delay_ms` to tens of seconds and a couple of such
    // held flushes overran the suite's fixed budgets while the engine did nothing wrong
    // (#331); carrying the one delay is what retires the class. `drain` in particular takes
    // a hard budget (it does not scale with the host the way `wait_for` does), so the delay has
    // to be added there by hand. On an idle host `delay_ms` is the 2500 ms floor, so each wait is
    // its constant + 3 s — the numbers the seed has always effectively had.
    let slow_flush_secs = delay_ms.div_ceil(1000);
    db.exec(&format!(
        "UPDATE lazy_wire_fire_target SET timeout_ms = {timeout_ms} WHERE name = 'hook'"
    ))
    .await;
    // The child must hold the new timeout before the first flush exists: the rule's own row
    // moved past the edit, which is the proof the reload that edit armed has run (the
    // `wait_rule_past` note; a target-row edit arms it exactly as a rule-row edit does).
    let edited_at = binlog_end(&db).await;
    db.tick().await;
    wait_rule_past(&db, "o", &edited_at).await;
    // `delay` is armed before the first row so the very first flush of the seed is the slow
    // one; the second argument is the number the target row now carries, so the mock's
    // late-answer ledger classifies exactly as the child's own client will.
    mock.delay(delay_ms, timeout_ms);
    bulk_orders(&db, 1, 5).await;
    wait_for(
        Duration::from_secs(30),
        "the first flush to reach the (slow) hook",
        || async { mock.arrived("/hook").map(|_| ()) },
    )
    .await;
    // 24 transactions of 10 keys, written while that flush is in flight: the reader crosses
    // the 100-key budget and pauses at a boundary.
    for b in 0..24u32 {
        bulk_orders(&db, 6 + b * 10, 15 + b * 10).await;
    }
    let s = wait_for(
        Duration::from_secs(30),
        "the reader to pause over the pending budget",
        || async {
            let s = lazy.status().await;
            (s["backpressure"]["paused"] == true).then_some(s)
        },
    )
    .await;
    // The overshoot is asked of the pause's own WARN line, not of `s`. `buffered_keys` in a
    // published snapshot is the count as of that publish, and the drain belongs to the pause:
    // the `begin` that takes the whole remainder out of the buffer runs while the pause still
    // holds, and the resume is only decided on a later turn of the loop. Under load those turns
    // stretch, and the load run that caught this seed's e2e twin published
    // `{"paused":true,"buffered_keys":0}` beside the WARN that said `buffered=110`. The WARN is
    // the same numbers, said in the instant the pause was taken, between the one compare that
    // set the flag and the one that set the gauge: that is where the one-transaction overshoot
    // is a property of the engine, and so that is where it is asserted.
    let buffered = wait_for(
        Duration::from_secs(10),
        "the pause's WARN line with its boundary numbers",
        || async {
            lazy.log_lines_matching("reader paused")
                .into_iter()
                .find_map(|l| {
                    let v: serde_json::Value = serde_json::from_str(&l).ok()?;
                    let budget = v["fields"]["budget"].as_u64()?;
                    let buffered = v["fields"]["buffered"].as_u64()?;
                    (budget == 100).then_some(buffered)
                })
        },
    )
    .await;
    assert!(
        buffered > 100 && buffered <= 110,
        "B1: the reader paused at the boundary with {buffered} keys — over the budget (that \
         is why it paused) and no further than one 10-key transaction past it (the boundary \
         rule); the published snapshot beside it: {s}"
    );

    // The dump connection dies while the reader stands still by choice. (Issued the moment
    // the pause is observed; should a slow schedule end the pause in between, the cut still
    // lands on the engine's own dump connection and every claim below holds — this race
    // weakens no assertion, it only widens what "while paused" can mean.)
    let conns = binp.conns();
    log.add("dump cut during the #282 pause");
    binp.cut_all();

    // The drain does not need the reader: the in-flight flush answers, the next `begin`
    // takes the buffer, and the pause ends by itself — with the dump role still cut. The
    // witness is the child's OWN "reader resumed" line (the INFO the shipped binary prints in
    // the same instant `/status` would flip to `paused == false`, carrying `held_ms` and
    // `buffered`), the first one written AFTER the cut was issued — not a poll of `/status`. The
    // poll is the wrong witness here: a pause can end and be taken again a few milliseconds
    // later (the reader resumes, re-reads from the applied position and crosses the budget again
    // before the next status publish), and a 200 ms `/status` tick then never carries
    // `paused == false` at all — a slow-disk run (2026-12-16) caught the resume and a fresh pause
    // 5 ms apart, and the poll died on its timeout while the engine did nothing wrong. The log
    // line is said once, in the instant the claim is about, whatever the next turn does. The
    // claim is exactly as strict as the old one: the resume is counted from after the cut (so it
    // cannot be an older pause ending), and it is observed while the binlog proxy is still in
    // `cut_all` — the seed heals it only below — so the pause really ended with the dump
    // connection gone. Both are asserted. Its budget is the rule at the top of the seed: the
    // suite's 90 s plus the one flush that can still be held when the cut lands, which must be
    // answered before the reader can resume.
    let resumed_before_cut = lazy.log_lines_matching("reader resumed").len();
    wait_for(
        Duration::from_secs(90 + slow_flush_secs),
        "the pause to end on the drain alone (dump still cut): the child's own 'reader resumed' line, the first one after the cut",
        || async {
            (lazy.log_lines_matching("reader resumed").len() > resumed_before_cut).then_some(())
        },
    )
    .await;
    assert!(
        binp.stat().mode == "cut_all",
        "B1: the pause's 'reader resumed' line had to arrive while the dump role was still cut \
         — the seed heals the binlog proxy only below, and it is the drain alone (not a \
         reconnect) that ends the pause; the binlog proxy stood in mode {:?}",
        binp.stat().mode
    );

    // The slow hook is retired HERE, at the first resume after the cut, not at the heal. By this
    // instant everything the slow delay exists to prove is already a fact witnessed above: the
    // pause began (its WARN line pinned to the 100-key budget), the dump was cut DURING that
    // pause, and the pause ended by itself with the dump connection still `cut_all` (the child's
    // own "reader resumed" line, asserted above while the binlog proxy was still cut). Nothing
    // below re-asks the mock to be slow, so disarming here weakens no claim. The mock reads each
    // request's delay in the instant it answers it (common's `MockFault::Delay` arm), so the one
    // generation already in flight keeps the `delay_ms` it was taken with and only generations
    // that arrive from here go out at once — which is why every wait below is a suite constant
    // plus the one delay (the rule at the top). `mock.heal()` is deliberately NOT used: it RSTs
    // held requests, which would fail the very in-flight flush that has to answer to end the
    // pause and carry the drain.
    mock.delay(0, timeout_ms);

    // The dead socket is noticed on the reader's next poll, and the engine reconnects on its own
    // (S1's gate: the attempt counted at the proxy). Healing comes after the attempt, as
    // everywhere in this suite. The budget is the rule at the top: 60 s plus the one flush that
    // can still be held when the reader finally polls the socket — the reader first drains the
    // read-ahead it already holds (a re-mark can re-pause it once more before it ever touches the
    // socket, which the fixed 60 s `binp.wait` counted too tight on a fast box). Same witness and
    // predicate as the suite's other reconnect gates — the proxy's own connection counter —
    // through `wait_for`, so the budget carries the host's load the way the seed's waits do.
    wait_for(
        Duration::from_secs(60 + slow_flush_secs),
        "the engine's reconnect attempt on the dump role after the pause",
        || async { (binp.conns() > conns).then_some(()) },
    )
    .await;
    binp.heal();

    let cp = binlog_end(&db).await;
    db.tick().await;
    sp.add_phase(
        "o",
        "burst through the pause and the cut",
        cp.clone(),
        keyset(1, 245),
        &mock,
    );
    // The drain budget is the rule at the top: the suite's 120 s plus the one flush that can
    // still be held from the disarm at the resume above (the mock answers it at most `delay_ms`
    // after it arrived). `drain` takes a hard budget — it does not scale with the host the way
    // `wait_for` does — so that one delay has to be carried here by hand; a slow disk where the
    // held flushes ran past the fixed 120 s is the #331 this retires.
    drain(&sp, &lazy, &db, "o", cp.clone(), 120 + slow_flush_secs).await;
    sp.check();

    assert_all_keys(&mock, 1, 245, "B1");
    // The shipped binary itself said the pause, with its numbers (the same strings the
    // binary proof greps for).
    let child_log = std::fs::read_to_string(&lazy.log_path)
        .unwrap_or_else(|e| panic!("read {}: {e}", lazy.log_path.display()));
    assert!(
        child_log.contains("reader paused"),
        "the child never logged the pause it made /status show:\n{}",
        child_log
            .lines()
            .rev()
            .take(40)
            .collect::<Vec<_>>()
            .join("\n")
    );
    assert_no_undelivered(&lazy);
    let (delivered, repeated) = delivery_report(&mock);
    eprintln!(
        "B1: 245 keys through an engine-chosen pause and a dump cut taken during it: the \
         reader paused at {buffered} against the 100-key budget (flush window {delay_ms} ms \
         derived from a measured {write:?} per 10-row commit, target timeout {timeout_ms} ms), \
         the drain ended the pause with the dump role still cut, the reconnect came from the \
         saved applied position (deliveries={delivered}, repeated={repeated} — P4's window is \
         the sampler's)"
    );
    lazy.kill();
    sp.stop();
}

// ---------------------------------------------------------------------------------------------
// GTID-2, the settled save under a shutdown inside a giant transaction. These came from
// `tests/e2e.rs` (2026-12-06): the pair does not check a feature's behaviour, it gates an action
// on an OBSERVED binlog position — the stop is asked for only once the run's own row and the
// server's own event list prove the run stands inside a half-read group, and the save is then read
// against the server transaction by transaction — which is what this suite is for. Their fault is
// the shutdown itself, so they need no proxy and run the engine as an in-process `Instance` rather
// than as a child: every seed here breaks something on purpose, and this one breaks the run at a
// position it first proves. The helpers they alone used came with them; what they share with the
// e2e cases that stayed lives in `common`.
// ---------------------------------------------------------------------------------------------
/// When `key` first reached `path` at this mock (`None`: it never did). The stamp is the accept
/// task's (`Req::arrived`), the same monotonic clock the test stamps its own instants with, which is
/// what lets a delivery be ordered against a statement the test issued itself.
fn fired_arrival(mock: &Mock, path: &str, key: &str) -> Option<std::time::Instant> {
    mock.requests()
        .iter()
        .filter(|r| r.path == path)
        .filter(|r| r.body.split(',').any(|k| k == key))
        .map(|r| r.arrived)
        .min()
}

/// Wait until the server has finished unwinding every transaction it is rolling back
/// (`information_schema.innodb_trx` has no `ROLLING BACK` row), or until `within` has passed.
/// The tests that build a giant transaction call this before they report a failure: a big
/// transaction still unwinding holds its schema's metadata lock, and the next `Db::fresh`'s
/// `DROP DATABASE` would wait for it — which is how one slow leg once became a 45-minute job
/// timeout for the whole suite.
async fn wait_for_rollbacks(db: &Db, within: Duration) {
    let deadline = tokio::time::Instant::now() + within;
    loop {
        let rolling: u64 = db
            .query::<u64>(
                "SELECT COUNT(*) FROM information_schema.innodb_trx \
                 WHERE trx_state = 'ROLLING BACK'",
            )
            .await
            .into_iter()
            .next()
            .unwrap_or(0);
        if rolling == 0 || tokio::time::Instant::now() >= deadline {
            return;
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
}

/// What the GTID-2 stop tests share: two runs of one schema. Run A is ordinary — it saves a set
/// and stops clean. Run B never saves while it is up (a one-hour status cadence leaves only the
/// forced save at its stop, and the pair that save falls back to is exactly what run A left),
/// consumes two more keys, and then meets its stop inside a giant transaction: the watched row
/// for key 42 rides INSIDE that transaction, behind megabytes of filler, so its commit event —
/// and the key itself — stand beyond what the engine can read before the save runs. The test
/// holds the transaction open (one session, `BEGIN`, filler, watched row) and starts its `COMMIT`
/// itself, and the stop lands while the engine is still reading that group: the filler lives in a
/// table a trigger points at, so its rows are decoded field by field, and the test FROZES the dump
/// at its own proxy once the engine has taken half of the group, so the reader stands inside it by
/// construction rather than by luck (see the hold where the COMMIT is released). The ask waits for
/// the server's own word that the group is written — the COMMIT's OK packet, which a frozen stream
/// makes free to wait for — so the save's own control write queues behind no bulk write at all. The
/// shutdown check then breaks the stream loop mid-read, and the
/// forced save that follows is the one GTID-2 is about. Nothing is left unfinished anywhere else:
/// every rule's marks were flushed before the giant transaction even began, which is what lets a
/// later start trust the saved set at all. The row is read while the instance is down — what the
/// stopped instance wrote there is the witness, and a stream that finished the read on its own
/// would overwrite it with a pair of its own.
struct Gtid2Stop {
    db: Db,
    mock: Mock,
    /// The set of the pair run A left on the row: what run B's kept cursor holds, and the set
    /// every later claim must contain.
    set_a: String,
    /// Where run B's dump started — run A's saved file and position: the lower bound of the
    /// binlog scan the row-vs-server check runs over.
    started_at: (String, u64),
    /// The cursor text the stopped run B left on the instance row.
    left: String,
    /// Which attempt of [`gtid2_stop_runs`] produced this: 1 is the only case a healthy run should
    /// need; more means the witness caught a run that did not land the save inside the giant
    /// transaction even behind the hold.
    attempts: u32,
    /// What the hold recorded for the failure report: where the stream was frozen, how much of the
    /// group the engine had taken past its mark, and what the server had published.
    publish: String,
    /// The row's position columns after the stop: the position the cursor's set must stand at.
    row_file: String,
    row_pos: u64,
    /// The keys `/gto` had received when run B was stopped.
    fired_at_stop: Vec<String>,
}

/// One seed at a time on the parts of the shared server's binlog that another seed can spoil.
///
/// A server's binlog carries every schema, and the suite runs `--test-threads=2` against one
/// server, so a seed's dump connection streams its neighbour's writes as they were its own — to
/// the link, they are. Two kinds of seed cannot live with that:
///
///  * a seed that **throttles its dump link** buys a byte rate the whole stream has to share. Main's
///    red chaos run 49854063960 died that way, both attempts: `the_figures_keep_moving_while_one_transaction_is_open`
///    arms [`SLOW_LINK_BPS`] on its dump role and relayed 4,539,504 B across its 122 s drain while
///    its own writes were 1.07 MB — the rest was the giant transaction of a stop seed beside it.
///    The engine was reading *that* group when the drain gave up: no rule row is written inside an
///    open transaction, so the row stood a few KB below the checkpoint for the whole bound
///    (#333). The same foreign bytes also spoil the claims a throttled seed makes mid-event,
///    which read `delivered_s2c` as this seed's own event;
///  * a seed that **puts a lot of bytes into the binlog** is the other half of that collision — and
///    a seed whose own bound is counted in bytes at its proxy (`cut_after_bytes` at half of its own
///    group, calibrated by a probe group) counts a neighbour's bytes as part of its group.
///
/// On the lane, each with the bytes its run puts on the server's binlog — the server's own position
/// before and after the statement, MySQL 8.4, the suite as it runs with `--test-threads=2`:
///
///  * [`gtid2_stop_attempt`], the shared sequence of `a_stop_inside_a_transaction_saves_the_settled_pair`
///    and `the_saved_pair_never_attests_past_its_position`: **8.4 MB** at the giant's `COMMIT`, on
///    both servers and every attempt (the group is 1 024 rows of 8 192 B plus their row overhead,
///    8,818,432 B of it). That is still more than four minutes of a [`SLOW_LINK_BPS`] link, which is
///    why these two are on the lane and not merely the seeds that throttle: a neighbour relaying
///    them across a throttled dump is what made the drain give up at 122 s on main (#333). The
///    dump is paced at [`GIANT_PACE_BPS`] and held at half the group, so the run spends seconds
///    inside the group, not the minutes the bytes alone would take;
///  * `s4_source_cut_during_big_txn`: 1,319,885 B for its 50 000-row `items` group, plus the
///    26,402 B calibration probe whose bytes it turns into the cut point;
///  * the four seeds that arm [`FaultProxy::throttle_s2c`] on their dump role, each ~1.05 MB in the
///    single 1 MiB-row event it waits on plus the 10-53 KB of small rows that come first:
///    `a_slow_link_that_keeps_receiving_is_not_a_dead_stream` (1,051,730 B + 39,659 B),
///    `the_figures_keep_moving_while_one_transaction_is_open` (1,071,443 B + 53,264 B),
///    `a_lock_takeover_midway_through_an_event_is_fatal_at_once` (1,073,469 B + 10,681 B) and
///    `a_link_that_stops_receiving_is_dead_within_two_bounds`, whose own fat row is the same size and
///    whose window for it measured **2,115,665 B** in that run — about a megabyte more than the row
///    it wrote, because a neighbour's fat row landed inside it. That is the measurement saying what
///    the lane is for: two of these seeds beside each other is the same flake with the roles
///    changed, each reading the other's fat row as its own event.
///
/// Off it stay the seeds that neither throttle the dump nor write enough to matter on a
/// 32 KiB/s link, and their measured totals say so: `p2_sigkill_during_reset` 139,140 B (130,823 B
/// of it its 5 000-row load: ~4 s of that link), `p2b`/`p2c`/`p2d` 28,722/26,404/28,415 B, `c1`
/// 46,182 B, `t1`/`t3`/`t6`/`t7` 21-24 KB each, `b1_backpressure_pause_outlives_a_dump_cut` 17,001 B
/// spread over its 25 statements, and every other seed under 20 KB (`s1_source_cut_mid_stream`'s
/// 19,436 B is the largest). The three #332 stream seeds — `o2_...`, `o3_...` and `q3_...` — stay off
/// the lane for the same reason: their phase-2 group is ~100 orders (a few KB), they throttle nothing,
/// and that is noise on a 32 KiB/s link, so nothing a neighbour is measuring can mistake a few KB of
/// small rows for the fat event it is waiting on. The throttled seeds' bounds carry tens of seconds of slack, so the
/// seconds one of these can add is noise: a throttled seed's own event is 23x the biggest writer
/// still off the lane and 60x a typical one.
/// `the_throttle_mode_paces_the_direction_it_arms` throttles a proxy of its own against a listener
/// it owns and writes nothing to the server at all, so it is not on the lane either.
///
/// A seed holds the lane for as long as its bytes are what the stream has to say, not for its whole
/// run: a throttled seed from before its child's dump connection opens (bytes written before the
/// reader starts are never sent to it) to the end of the seed, since its byte counters are read all
/// the way through; [`gtid2_stop_attempt`] for the baseline, the release, the hold, the ask and the
/// server's flush — the filler build and the event scan after the run stays outside it, as before.
/// What the lane buys: a throttled seed's own group is the only thing its link carries, and a
/// throttle the suite holds for 30 s is never made to carry the stop tests' giant.
static BINLOG_LANE: std::sync::OnceLock<tokio::sync::Mutex<&'static str>> =
    std::sync::OnceLock::new();

/// Takes [`BINLOG_LANE`] for the caller, naming the seed. Both halves of the queue are printed at
/// `--nocapture`: how long a seed waited, and how long the seed before it held the lane. Those two
/// figures are the suite's cost of the lane, and the only way to read it — a seed cannot measure its
/// own hold from outside, and the alternative (a suite that slows down for no visible reason) is
/// what a lane left uninstrumented turns into.
async fn binlog_lane(who: &'static str) -> LaneGuard {
    let waited = Instant::now();
    let mut lane = BINLOG_LANE.get_or_init(Default::default).lock().await;
    if waited.elapsed() >= Duration::from_secs(1) {
        eprintln!(
            "binlog lane: {who} took it after {:?} (the holder before it was {:?})",
            waited.elapsed(),
            *lane,
        );
    }
    *lane = who;
    LaneGuard {
        _lane: lane,
        who,
        from: Instant::now(),
    }
}

/// The [`binlog_lane`] guard, reporting on release how long its holder kept the lane.
struct LaneGuard {
    /// The lock itself: the guard is the hold, and nothing reads the name it carries — `who` below is
    /// the same string, taken at acquire so `Drop` can report without borrowing the guard.
    _lane: tokio::sync::MutexGuard<'static, &'static str>,
    who: &'static str,
    from: Instant,
}

impl Drop for LaneGuard {
    fn drop(&mut self) {
        let held = self.from.elapsed();
        if held >= Duration::from_secs(1) {
            eprintln!("binlog lane: {} held it for {held:?}", self.who);
        }
    }
}

/// How big the stop tests build the giant transaction, in MiB. It used to be 512, and 1024 after a
/// miss: this seed once had to outlast the server's own publish with a sampling loop, and only a
/// group of hundreds of megabytes lasted long enough to stop inside. The proxy paces the reader
/// directly now ([`GIANT_PACE_BPS`] below), so the size answers a different question — how far the
/// group's own close stands behind the hold's mark — and 4 MB of it does that hundreds of relay
/// chunks away. See the paragraph where the filler is built.
const GIANT_MB: u64 = 8;

/// The server→client rate the stop tests arm on run B's dump link while the giant is being read.
///
/// The freeze has to catch the reader inside the group, and a reader on loopback is through an
/// 8 MB group before the test's polling loop has taken a second sample. At 1 MiB/s the mark (half
/// the group) arrives in a few seconds — four at the armed rate, ten on a box the suite has loaded
/// (the publish line prints the delivered kB/s, so a reader has the figure and not the arithmetic);
/// either way it is minutes of slack against the 15 s the engine needs to call a silent source dead
/// and far inside `HOLD_WAIT`. And ~4 MB of the group is still behind the frozen tap when it closes
/// — some 250 of the 16 KiB chunks a relay can have read and not yet handed over, which is the
/// distance that makes "the reader stands inside the transaction" a fact rather than a coin toss.
/// An order of magnitude slower and the hold would cost the lane a minute per attempt for no extra
/// witness; an order faster and the sampling loop is racing the publish again, which is the flake
/// the hold exists to end.
const GIANT_PACE_BPS: u64 = 1024 * 1024;

/// One run of the two stop tests' shared sequence. `Err` says why this attempt did not land the
/// forced save inside the giant transaction, which [`gtid2_stop_runs`] answers with a fresh attempt.
///
/// `root` is the server's root DSN: run B's dump connection is dialled through a proxy of the
/// test's own (see the hold), and a proxy needs the real address to forward to.
async fn gtid2_stop_attempt(root: &str, db: Db, megabytes: u64) -> Result<Gtid2Stop, String> {
    shop(&db).await;
    // The filler table is WIDE and watched. Watched, because the reader only decodes the row
    // images of a table a trigger points at (an unwatched table's row events are stepped over),
    // and the stop has to land while the engine still stands inside this transaction: parsing the
    // group field by field is what makes the read a thing that takes time, on a MariaDB as much as
    // on a MySQL. Wide for the same reason — every column is a value the engine has to read. `k`
    // is the key column of the rule below and stays NULL, so those rows mark nothing:
    // the rule sees the table, marks no key, and pins no position. `LONGBLOB`, not `BLOB`, is what
    // main's 512 MB group needed (a `BLOB` caps a row at 64 KB); these rows are 8 KB, and the wider
    // column stays so that raising `GIANT_MB` again is a one-line change.
    db.exec(
        "CREATE TABLE bulk_load (id BIGINT PRIMARY KEY, blob_col LONGBLOB, k TEXT, \
         c1 VARCHAR(64), c2 VARCHAR(64), c3 VARCHAR(64), c4 VARCHAR(64), c5 VARCHAR(64), \
         c6 INT, c7 INT, c8 INT, c9 DECIMAL(10,2), c10 DECIMAL(10,2), c11 DATETIME(3), \
         c12 DATETIME(3))",
    )
    .await;
    let mock = Mock::start().await;
    db.target("hook", "http", &mock.url(), None, "{}").await;
    // The firing rule: every row of `orders`, answered by the mock in milliseconds — its keys are
    // flushed (their marks release the boundary) long before the stop.
    db.exec_params(
        "INSERT INTO lazy_wire_fire_rule (name, target, template, debounce_ms) \
         VALUES ('gto', 'hook', 'POST /gto HTTP/1.1\n\n{{join keys \",\"}}', 50)",
        (),
    )
    .await;
    db.trigger("gto", "orders", Some("{{new.id}}"), None).await;
    // The watching rule of the filler table: it reads `k`, which every filler row leaves NULL, so
    // the key renders nothing and nothing is marked, buffered or flushed — but the engine reads
    // every row of the table to find that out (see the table above).
    db.exec_params(
        "INSERT INTO lazy_wire_fire_rule (name, target, template, debounce_ms) \
         VALUES ('gbulk', 'hook', 'POST /gbulk HTTP/1.1\n\n{{join keys \",\"}}', 50)",
        (),
    )
    .await;
    db.trigger("gbulk", "bulk_load", Some("{{new.k}}"), None)
        .await;

    // Run A: an ordinary run at the suite's cadence, saving the set the next start resumes by.
    let inst = Instance::ready(config(&db, &[])).await;
    // The rules were created before the start, and the engine adopts them on a config poll
    // (observed at ~10 s from a cold start): give the poll its time, as the other rule tests do.
    tokio::time::sleep(Duration::from_secs(12)).await;
    db.exec("INSERT INTO orders VALUES (1, 1, 'new', 1)").await;
    wait_for(
        Duration::from_secs(25),
        "key 1 to fire in run A",
        || async { (fired(&mock.requests(), "/gto") == ["1".to_string()]).then_some(()) },
    )
    .await;
    // A save that carries the set stands at a settled boundary: this is the pair run B keeps.
    wait_for_saved_set(&db, "run A to save a consumed set").await;
    inst.stop().await;
    // What run B starts from, read while the instance is down: EXACTLY the pair its kept cursor
    // and dump position will be.
    let left_a = star_column(&db, "binlog_cursor").await;
    let set_a = cursor_set(&left_a);
    assert!(
        left_a.contains("[g=") && !set_a.is_empty(),
        "run A left no set to keep: the cursor reads {left_a:?}"
    );
    let (started_file, started_pos, _, _) = db.status("*").await.unwrap();

    // Run B: one status save per hour is a save never — `persist(false)` runs on that cadence
    // alone — so every position the run consumes stands unattested until the forced save at its
    // stop. That is the situation GTID-2 is about. `stop` takes the instance by value and the loop
    // below is the one that decides when, so it lives in an Option.
    //
    // The dump connection goes through a proxy of the test's own, and only the dump connection: the
    // control and query roles stay direct, so the shutdown's status write never queues behind the
    // hold below. The proxy is the only instrument that can say how far the reader stands through
    // the group — the server's `SHOW BINLOG EVENTS` scan that proves it afterwards is far too slow
    // to run while the read is still live — and holding the stream is the only way to ask for the
    // stop at a place rather than at a guess.
    let dump_log = FaultLog::new();
    let dump = FaultProxy::start(&server_addr(root), "binlog", Some(dump_log.clone())).await;
    let dump_dsn = via(&db.dsn, dump.addr(), &db.schema);
    let mut inst = Some(
        Instance::ready(config(
            &db,
            &[
                ("LAZYWF_STATUS_MS", "3600000"),
                ("LAZYWF_BINLOG_DSN", dump_dsn.as_str()),
                // The hold parks the reader from half the group until the server's OK packet says the
                // group is written, and the engine gives up on a source that has gone silent for 3 x
                // this (floored at 15 s): a reader that re-dials behind the hold reads the group
                // again from the boundary and is no witness at all. Twenty seconds puts that bound at
                // a minute, above the longest flush this seed has to wait for and above the 45 s the
                // ask's own net allows (HOLD_WAIT below), so a healthy run never reconnects.
                ("LAZYWF_HEARTBEAT_MS", "20000"),
            ],
        ))
        .await,
    );
    db.exec("INSERT INTO orders VALUES (2, 1, 'new', 2)").await;
    db.exec("INSERT INTO orders VALUES (3, 1, 'new', 3)").await;
    wait_for(
        Duration::from_secs(25),
        "keys 2 and 3 to fire exactly once each in run B",
        || async {
            let f = fired(&mock.requests(), "/gto");
            (f.iter().filter(|k| k.as_str() == "2").count() == 1
                && f.iter().filter(|k| k.as_str() == "3").count() == 1)
                .then_some(())
        },
    )
    .await;
    // The two flushed keys leave no mark standing: the boundary, every rule row and the instance
    // position all say the same place — the shape the settled save demands.
    tokio::time::sleep(Duration::from_millis(500)).await;
    // The giant transaction: `BEGIN`, the filler, the watched row and `COMMIT` on ONE session
    // (`exec` could not serve — a transaction does not span connections). As in
    // `a_stop_mid_transaction_keeps_the_saved_set_on_the_row`, the server writes the transaction
    // to the binlog at COMMIT, a whole group cannot fit in the sockets between server and engine,
    // and the engine stands inside the read — `in_txn` set — when the stop's forced save runs.
    // `GIANT_MB` of row images, in 8 KB rows, on a dump the test paces at `GIANT_PACE_BPS` below.
    // The size is what the FREEZE needs, not the publish: the reader is held at half the group, so
    // what matters is how far the group's close — its XID, and the watched key behind it — stands
    // behind the mark, and 4 MB of it is some 250 relay chunks away. It was 512 MB while this seed
    // had to outlast the server's publish with its own sampling loop ("a group of a few dozen
    // megabytes would be written before a sample could be taken", this comment said until #326 put
    // a throttle on the dump role); the other 504 MB bought nothing a fresh attempt does not, and
    // cost the suite a gigabyte of binlog per pair of attempts. Each row still lives inside its
    // InnoDB page — a giant killed mid-INSERT unwinds in seconds, not the half hour that off-page
    // LONGBLOB rows take, and a stuck unwind would hold this schema's metadata lock against every
    // later `Db::fresh` — and its 1024 rows are still hundreds of row events the watched rule
    // decodes field by field, which is what makes this read something a stop can land inside. The
    // recursion limit is raised per flavor so the CTE can reach the row count.
    let payload = 8192u64;
    let rows = megabytes * 1_048_576 / payload;
    let flavor = db
        .query::<String>("SELECT VERSION()")
        .await
        .into_iter()
        .next()
        .unwrap_or_default();
    let big_db = std::sync::Arc::new(db.clone());
    let inserted = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let commit_now = Arc::new(std::sync::atomic::AtomicBool::new(false));
    // The giant session's connection id, so the test can KILL it if the fill never lands. A giant
    // left rolling back behind a dropped connection holds this schema's metadata lock
    // against the next `Db::fresh`, and on the matrix servers (a 128 M InnoDB pool, four e2e tests
    // in one process: 54 s for this INSERT uncontended, several times that under load) that is how
    // one slow leg turned into a 45-minute job timeout.
    let conn_id = Arc::new(std::sync::atomic::AtomicU64::new(0));
    let (ins, go, cid) = (
        Arc::clone(&inserted),
        Arc::clone(&commit_now),
        Arc::clone(&conn_id),
    );
    let mut big = tokio::spawn(async move {
        use std::sync::atomic::Ordering::SeqCst;
        let mut c = big_db.conn().await;
        if let Ok(Some(id)) = c.query_first::<u64, _>("SELECT CONNECTION_ID()").await {
            cid.store(id, SeqCst);
        }
        // Each statement answers into `failing`, and any failure rolls the transaction back ON
        // THIS CONNECTION and awaits the rollback: `ROLLBACK` returns when the server has unwound
        // the work, so the schema's lock is free again before the test says anything about it.
        let mut failing: Option<String> = None;
        macro_rules! step {
            ($sql:expr) => {
                if failing.is_none() {
                    if let Err(e) = c.query_drop($sql).await {
                        failing = Some(format!("{}: {e}", $sql));
                    }
                }
            };
        }
        step!("BEGIN");
        if flavor.contains("MariaDB") {
            // The recursion limits, tolerated rather than required: MariaDB names the knob
            // `max_recursive_iterations` from 10.6 and `max_select_iteration` before it, its own
            // default already sits above the row count, and an unknown variable is no reason the
            // giant transaction cannot be built. (11.4 defaults `max_recursive_iterations` to
            // 1000, so the first SET is what the CTE needs, and it is a variable that exists.)
            c.query_drop("SET SESSION max_recursive_iterations = 300000")
                .await
                .ok();
            c.query_drop("SET SESSION max_select_iteration = 300000")
                .await
                .ok();
        } else {
            step!("SET SESSION cte_max_recursion_depth = 300000");
        }
        step!(format!(
            "INSERT INTO bulk_load WITH RECURSIVE n(i) AS (SELECT 0 UNION ALL SELECT i + 1 \
             FROM n WHERE i < {rows}) SELECT i, REPEAT('x', {payload}), NULL, \
             REPEAT('a', 60), REPEAT('b', 60), REPEAT('c', 60), REPEAT('d', 60), \
             REPEAT('e', 60), i, i + 1, i + 2, i, i + 0.5, NOW(3), NOW(3) FROM n"
        ));
        step!("INSERT INTO orders VALUES (42, 1, 'inside', 42)");
        if failing.is_none() {
            ins.store(true, SeqCst);
            // The COMMIT is the test's to start: the stop has to land while the engine reads the
            // group, and only the test knows when the row it rides in has been written.
            while !go.load(SeqCst) {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
            step!("COMMIT");
        }
        if failing.is_some() {
            c.query_drop("ROLLBACK").await.ok();
        }
        c.disconnect().await.ok();
        match failing {
            None => Ok(()),
            Some(err) => Err(err),
        }
    });
    // The fill lands before the COMMIT can be released, and that is the slow part on a small
    // buffer pool shared with three other tests: the bound below is a budget for the slowest
    // credible server, not a claim about the engine. Exceeding it kills the session and waits for
    // the server to finish unwinding before the failure is reported, so a slow server costs this
    // test its run and not the whole suite the schema's metadata lock.
    let mut giant: Option<Result<(), String>> = None;
    let until = tokio::time::Instant::now() + deadline(Duration::from_secs(900));
    loop {
        if inserted.load(std::sync::atomic::Ordering::SeqCst) {
            break;
        }
        if let Ok(done) = tokio::time::timeout(Duration::from_secs(1), &mut big).await {
            giant = Some(done.expect("the giant transaction task to not panic"));
            break;
        }
        if tokio::time::Instant::now() >= until {
            commit_now.store(true, std::sync::atomic::Ordering::SeqCst);
            let id = conn_id.load(std::sync::atomic::Ordering::SeqCst);
            if id > 0 {
                // `KILL` on a session the server has already dropped is an error (1094), and the
                // suite's own `exec` would panic on it: this is cleanup, not a claim.
                let mut c = db.conn().await;
                c.query_drop(format!("KILL {id}")).await.ok();
                c.disconnect().await.ok();
            }
            giant = Some(
                tokio::time::timeout(deadline(Duration::from_secs(900)), &mut big)
                    .await
                    .map_err(|_| "the killed giant task never returned".to_string())
                    .and_then(|r| r.map_err(|e| format!("the giant transaction task: {e}")))
                    .and_then(|inner| inner),
            );
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    if let Some(Err(err)) = giant {
        wait_for_rollbacks(&db, deadline(Duration::from_secs(900))).await;
        return Err(format!(
            "the giant transaction did not stand up ({err}): the filler and the watched row have \
             to be written before the test releases its COMMIT"
        ));
    }
    // ---- releasing the COMMIT, the hold, and the stop inside the group -------------------------
    // Two demands pull apart, and neither the client's OK packet nor the server's binlog position
    // says where the reader stands. The proxy's own count of the bytes it has handed to the engine
    // does, so the stop is asked for from behind a byte bound rather than from a guess at time.
    //
    //  * The save is the settled one only while the engine stands INSIDE the group. A transaction
    //    reaches the binlog at COMMIT, so until the server publishes, the reader sits before its
    //    BEGIN, and after that it reads at its own speed: when the OK packet lands, the run may have
    //    read none of the group, all of it, or anything between. Asking for the shutdown at a moment
    //    in time is a guess at which of those it is, and on a runner that publishes the group at once
    //    (measured on MySQL 8.4: the COMMIT back inside 100 ms with the whole group already in the
    //    file) the read is clean through before a sampling loop can ask. That is the shape main's
    //    red chaos run 48133280319 died on: three attempts, three runs that had consumed the group,
    //    none of them a witness to anything. The link is paced for that too ([`GIANT_PACE_BPS`]):
    //    the group now crosses the loop's sampling interval by construction.
    //  * The forced save is one control statement with `CONTROL_STATEMENT_TIMEOUT` (10 s) on it, so
    //    the server must be within seconds of finishing the group's flush when the stop runs: queued
    //    behind hundreds of megabytes of write the status UPDATE does not answer in 10 s and the save
    //    is lost (`saving positions at shutdown: control statement 'the lazy_wire_fire_status write'
    //    did not answer within 10s`, observed on MySQL 8.4). The server's own word that the group is
    //    in the binlog is the COMMIT's OK packet, so the ask waits for that rather than for an
    //    estimate of when the flush would end — and waiting for it is free now, because a frozen
    //    reader cannot walk past the tap while the test waits. (Sampling the server's position for a
    //    rate is what main did; on MariaDB 10.11 `SHOW MASTER STATUS` waits behind exactly this
    //    flush, so the samples return nothing at all and the rate is not a bound there.)
    //
    // The hold answers the first demand without disturbing the second. The dump stream is the
    // binlog's own bytes, so bytes the proxy has handed to the engine past `held_from` are bytes of
    // this group, and `FaultProxy::stall` closes that tap exactly: a chunk the relay had read but
    // not yet written when the stall was armed is held, not delivered (`held_s2c`,
    // tests/common/fault.rs), so the mark is a bound in bytes rather than a race against a 16 KB
    // chunk. Held at half the group — a mark the paced link reaches in seconds, not in a race with
    // the server's publish — the reader has taken the group's first row events by megabytes, and the
    // XID that closes the group stands behind bytes that will never arrive: a run cannot consume a
    // commit event it cannot receive. The stop can then be asked for as soon as the server has the
    // group written, and the witnesses below still decide, off the row, what the attempt proved — a
    // run the hold left outside the group is still a miss, and a fresh attempt answers it.
    // One writer at a time while this group is what the stream has to say, so the mark below counts
    // this run's bytes and not a sibling's, and no throttled seed is left to carry the group at its
    // own 32 KiB/s (see [`BINLOG_LANE`]). Held until the server has the group and the stop is in;
    // dropped there, before the slow scan.
    let giant_turn = binlog_lane("gtid2 stop seeds: the giant's COMMIT").await;
    // Where the binlog stands before the COMMIT: the witness W2 below compares the row's position to
    // it, so it has to be taken while nothing of the giant transaction is in the file yet — which is
    // exactly this moment, since a transaction reaches the binlog at COMMIT.
    let pos_before = binlog_end(&db).await;
    // What the proxy has handed to the engine when the group starts to exist. Nothing of this run's
    // is written between here and the group's first event, and the lane above keeps the suite's
    // other writers out of that gap as well, so everything the reader takes past this mark is this
    // group. W2 still reads the row rather than the proxy, because the row is the run's own proof of
    // where it stood, not the test's expectation of it.
    let held_from = dump.delivered_s2c();
    // The link goes slow BEFORE the release, never after it: a byte the relay handed over before the
    // throttle was armed cannot be taken back, so arming late is arming never — the reader would
    // already be deep in the group, or past it. Arming after `held_from` keeps the baseline the
    // group's own: the throttle itself moves no byte, `delivered_s2c` counts only what the engine was
    // allowed to see, and the mark below is that counter (`FaultProxy::throttle_s2c`,
    // tests/common/fault.rs). It stays armed until this attempt's proxy dies with it: the freeze owns
    // the stream from the mark onward, and the shutdown write needs the CONTROL and QUERY roles,
    // which are dialled direct.
    dump.throttle_s2c(GIANT_PACE_BPS);
    assert_eq!(
        dump.stat().rate_s2c,
        GIANT_PACE_BPS,
        "the dump link is not paced, so the hold below is racing the server's publish again — the \
         shape this seed used to flake on"
    );
    // The release, and this instant on both clocks — the monotonic one being the clock `Req::arrived`
    // is stamped with. A transaction reaches the binlog at COMMIT, so before this instant the group,
    // its commit event and its key do not exist anywhere the engine could read: W1 below measures the
    // mock's arrival of key 42 against it, at both ends on one clock.
    let released = tokio::time::Instant::now();
    let released_at = std::time::Instant::now();
    commit_now.store(true, std::sync::atomic::Ordering::SeqCst);
    // Half the group is the mark, from the better of its two measures: what it was built at, and once
    // the COMMIT has returned, what the server says it wrote. The XID sits at the group's end, so
    // half of either leaves the reader deep inside the group and the group's own close far behind.
    let mut group_bytes = rows * (payload + 420);
    let mut group_says = "size the group was built at";
    let mut hold_at = group_bytes / 2;
    let mut landed = None;
    // The bytes past `held_from` the reader had taken when the stream was frozen.
    let mut held: Option<u64> = None;
    let mut held_since: Option<tokio::time::Instant> = None;
    // Seconds from the release to the freeze: with `held`, the pace the paced link carried this
    // group at by the time the reader stood at the mark.
    let mut held_secs = 0f64;
    // What the server says it wrote for this group, read once the COMMIT had returned: the number
    // the failure report is written from, and the better of the two measures the mark is taken from.
    let mut published: u64 = 0;
    // The hold is the stop's precondition, so nothing else ends this loop; these two are wedge nets,
    // not bounds a healthy run reaches. `HOLD_WAIT` caps the wait behind a frozen stream (the estimate
    // below usually bounds it far sooner) and `hold_by` how long the whole hold takes: a reader that
    // never comes to its mark is a miss the retry answers, not a hang. `HOLD_WAIT` has one figure
    // above it that matters — the engine gives up on a source that has gone silent for 3 x
    // LAZYWF_HEARTBEAT_MS (floored at 15 s; `src/engine.rs`'s stream loop) and reconnects it, and a
    // reader that reconnects behind the hold reads the group again from its boundary, which is no
    // witness either. Run B asks for a 20 s cadence above, so that bound is a minute: the wait below
    // stays inside it with room for the ask and the save.
    const HOLD_WAIT: Duration = Duration::from_secs(45);
    let hold_by = tokio::time::Instant::now() + deadline(Duration::from_secs(600));
    loop {
        // The hold itself: close the tap once the reader has taken half the group.
        if held.is_none() {
            let given = dump.delivered_s2c().saturating_sub(held_from);
            if given >= hold_at {
                dump.stall(true);
                held = Some(given);
                held_since = Some(tokio::time::Instant::now());
                // How long the server had been writing when the reader stood at the mark: the pace
                // the ask's wait is measured against.
                held_secs = released.elapsed().as_secs_f64();
            }
        }
        // The ask, from behind a held stream only, and only once the server has the group written.
        // The COMMIT's OK packet is the server's own word for that, and the save's 10 s control
        // statement then queues behind nothing at all. Waiting for it is the thing this seed could not
        // do before the hold: an unfrozen reader would walk clean through the group's close while the
        // test sat there, which is exactly what the freeze above buys back.
        //
        // The wait is bounded by a rate that needs no server query, which matters because the
        // server's own position is not answerable while it is flushing this group. Read it
        // honestly: since the link is paced, that rate is the throttle's, so it no longer bounds the
        // server's flush from below — it says how long the READER still needs, which is the bound the
        // ask cares about, and it says the server needs at least as long as it had already taken. The
        // OK packet stays the real gate; this estimate only says how long to wait for it. A quarter
        // more covers a tail that syncs slower than the body streamed, and `HOLD_WAIT` is the net for
        // a server that stalls partway through. An ask that rode the net, or that the OK beat by less
        // than the estimate, is visible in the report line below.
        if let Some(since) = held_since {
            let gave = held.unwrap_or(0);
            let left = group_bytes.saturating_sub(gave) as f64;
            let pace = (gave as f64 / held_secs.max(0.05)).max(1.0);
            let tail = Duration::from_secs_f64(left / pace * 1.25).min(HOLD_WAIT);
            if landed.is_some() || since.elapsed() >= tail {
                break;
            }
        }
        if tokio::time::Instant::now() >= hold_by {
            break;
        }
        // The COMMIT, polled rather than waited on: the hold has to be able to land while the
        // publish is still running, and this wakes the loop the instant the publish is over.
        if landed.is_none() {
            if let Ok(done) = tokio::time::timeout(Duration::from_millis(2), &mut big).await {
                landed = Some(done);
                let after = binlog_end(&db).await;
                // The same file gives the group's own size directly. A different file means the
                // giant pushed the binlog past `max_binlog_size` and the server opened a fresh one
                // on its way past the commit, and the fresh file's position (a few hundred bytes of
                // header) says nothing about this group — so there is no server figure, and the
                // built size stands as the mark's measure.
                published = if after.0 == pos_before.0 {
                    after.1.saturating_sub(pos_before.1)
                } else {
                    0
                };
                if published >= group_bytes / 2 && published / 2 < hold_at {
                    group_bytes = published;
                    group_says = "size the server published";
                    hold_at = published / 2;
                }
            }
        } else {
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
    }
    // The freeze stands until the run is down either way: what the loop did not freeze, this does,
    // so no further byte reaches the reader while its shutdown writes the row.
    if held.is_none() {
        dump.stall(true);
    }
    // Which of the three bounds took the ask: worth recording, because the report line is what a
    // future "this leg got flaky" reading has to start from.
    let asked_on = if landed.is_some() {
        "the COMMIT's OK packet"
    } else if held_since.is_some_and(|s| s.elapsed() >= HOLD_WAIT) {
        "the HOLD_WAIT net, the COMMIT still in flight"
    } else {
        "the proxy's own pace bound, the COMMIT still in flight"
    };
    // What the server says it wrote for this group, or why it could not say. Kept out of the two
    // arms below so a miss and a hit report the same measure the same way.
    let server_says = if published == 0 {
        "the server had rotated to a fresh binlog on its way past the commit, so it gave no figure \
         for the group"
            .to_string()
    } else {
        format!(
            "{:.1} MB published by the server",
            published as f64 / 1_048_576.0
        )
    };
    let publish = match held {
        Some(g) => {
            // The pace the link actually carried the group at, measured by the run: bytes past the
            // mark over the release-to-freeze seconds the loop itself recorded. The armed figure
            // (`GIANT_PACE_BPS`) is what the test asked for; this is what the box delivered, and
            // the two reading far apart is the report line's warning sign — well under it says a
            // starved runner, near or over it says the throttle took and the group crossed at its
            // intended pace.
            let delivered_bps = g as f64 / held_secs.max(0.05);
            format!(
                "froze the dump {:#.1?} after the release with {:.0} MB handed to the engine past \
                 its mark (half of the {group_says}: ~{:.0} MB), the dump armed at {}B/s and \
                 delivered {:.0} kB/s, {server_says}; asked for the stop behind the hold, on {}",
                released.elapsed(),
                g as f64 / 1_048_576.0,
                group_bytes as f64 / 1_048_576.0,
                GIANT_PACE_BPS,
                delivered_bps / 1024.0,
                asked_on,
            )
        }
        None => format!(
            "the reader never came to the hold's mark of {:.0} MB (half of the {group_says}: ~{:.0} \
             MB) inside the budget: it had taken {:.0} MB, {server_says}, the COMMIT {}",
            hold_at as f64 / 1_048_576.0,
            group_bytes as f64 / 1_048_576.0,
            dump.delivered_s2c().saturating_sub(held_from) as f64 / 1_048_576.0,
            if landed.is_some() {
                "had returned"
            } else {
                "was still in flight"
            },
        ),
    };
    let publish = format!(
        "{publish}; the dump proxy: {}",
        dump_log.tail(2).join(" | ")
    );
    // The snapshot taken as the stop is asked for, before the shutdown has the engine.
    let fired_at_ask = fired(&mock.requests(), "/gto");
    if let Some(run) = inst.as_ref() {
        run.signal_stop();
    }
    let landed = match landed {
        Some(r) => r
            .map_err(|e| format!("the giant transaction task: {e}"))
            .and_then(|inner| inner),
        None => tokio::time::timeout(deadline(Duration::from_secs(900)), &mut big)
            .await
            .map_err(|_| "the COMMIT never returned".to_string())
            .and_then(|r| r.map_err(|e| format!("the giant transaction task: {e}")))
            .and_then(|inner| inner),
    };
    // The server has the group and the ask is in, so a sibling's publish is no longer a threat to
    // this attempt's mark — and its own baseline must not sit behind our flush. The scan and the
    // witnesses below read the run that is already coming down, guard or no guard.
    drop(giant_turn);
    if let Err(err) = landed {
        wait_for_rollbacks(&db, deadline(Duration::from_secs(900))).await;
        return Err(format!(
            "the giant transaction did not land once the test released its commit ({err})"
        ));
    }
    // The run comes down first: a shutdown gives the engine seconds to finish a read it had already
    // reached and to deliver what it held, so the witnesses that need every delivery it meant to
    // make are read after this, and the ones that must not be polluted by it (the row) are written
    // by the run itself on the way down.
    if let Some(run) = inst.take() {
        run.wait_stopped().await;
    }
    // The filler rule watched the table and marked nothing: no key of the filler rows may have
    // been buffered or flushed, or a rule floor would pin the resume below `settled` and this test
    // would be watching a save that cannot fire at all. This one is a property of the schema, not of
    // timing, so it fails loudly rather than costing another attempt.
    assert!(
        fired(&mock.requests(), "/gbulk").is_empty(),
        "the filler rule marked keys of the giant transaction: {:?}",
        fired(&mock.requests(), "/gbulk")
    );
    // The row: what the stopped instance wrote there is the witness (a save by any later run
    // would overwrite it, and there is none — the instance is down).
    let left = star_column(&db, "binlog_cursor").await;
    let (row_file, row_pos, _, _) = db.status("*").await.unwrap();
    // W2, the witness that decides a retry, reads the row against the group's own span. A transaction
    // reaches the binlog at COMMIT, so `pos_before` sits at or before the giant's first event and the
    // group's `close`, read off the server's event list once the COMMIT had returned, just past its
    // last: the group is the span (`pos_before`, `group.close`]. The save under test stands at
    // `settled`, the close of the last transaction the run consumed whole, and the giant is not one
    // of its members —
    //
    //  * at or after `pos_before`: the run had read everything that came before the group, including
    //    whatever the tests running beside this one committed in between. Below it the run was still
    //    back over run A's rows, and its save says nothing about a read in progress;
    //  * strictly below the group's `close`: the run had not reached the group's commit event. At or
    //    past it the run consumed the giant and saved the exact position — the ordinary save, not
    //    this branch.
    //
    // Both bounds come off the row rather than off timing, because delivery to the mock is asynchronous
    // and says nothing about a read in progress. The hold above is what makes the upper bound the
    // expected outcome rather than a hoped-for one — a run cannot consume the group's close from a
    // stream that stopped delivering megabytes of the group before it — but it is still the row that
    // says where the run actually stood. Either bound missed means this attempt proved nothing about
    // the settled pair: a miss, answered by a fresh attempt of the same group (see
    // [`gtid2_stop_runs`] for why the answer is no longer a bigger one).
    //
    // The first version compared the row to the group's START alone ("past it means it consumed the
    // group"), which is wrong in the direction that matters: `settled` is the close of the transaction
    // before the group, and on a runner with tests committed beside this one that close sits a few
    // hundred bytes to tens of kilobytes past `pos_before`. Every CI attempt was then called a miss and
    // four legs died on the retry limit (`bin_pos_lt(&files, &pos_before, &row)` was the whole bug).
    //
    // The upper bound used to be a second `binlog_end` snapshot, which is not the group's end: it is
    // where the SERVER stands, moved by its own status write, by the tests running beside this one and
    // by a rotation of the log. A half-gigabyte group that ended near a rotation left that snapshot at
    // the top of the next file — a position far past the group's real close — and the gate let an
    // attempt through whose run had read the group clean through (2026-12-06, main red on MariaDB
    // 11.4.14). The group's span is read off `SHOW BINLOG EVENTS` for this run's own `bulk_load`, and
    // only after the run is down: the scan is the slow half, and it must not sit between the hold and
    // the stop, where its seconds would be spent inside the 10 s the save's control statement has.
    let group = giant_group(&db, &pos_before, &db.schema).await;
    let files = binlog_files(&db).await;
    if bin_pos_lt(&files, &(row_file.clone(), row_pos), &pos_before) {
        return Err(format!(
            "the run had not read up to the giant transaction: the row stands at {row_file}:{row_pos}, \
             below the group's start at {}:{} ({publish})",
            pos_before.0, pos_before.1
        ));
    }
    if !bin_pos_lt(&files, &(row_file.clone(), row_pos), &group.close) {
        return Err(format!(
            "the run had consumed the giant transaction: the row stands at {row_file}:{row_pos}, at or \
             past the group's close at {}:{} (the group runs {}:{}, its own GTID {})",
            group.close.0, group.close.1, group.start.0, group.start.1, group.gtid
        ));
    }
    // W3, the row's own answer: a forced mid-transaction save is the settled pair, so the cursor
    // text must carry a consumed set at the row's position. Without it this attempt proved nothing
    // about the pair, whatever the other witnesses said.
    if !(left.contains("[g=") && !cursor_set(&left).is_empty()) {
        return Err(format!(
            "the stopped run left no set on the row (cursor {left:?} at {row_file}:{row_pos}): the \
             save was not forced while the group was being read ({publish})"
        ));
    }
    // W1, the product's own rule — no key of a transaction leaves the buffer before its commit event
    // is read (`xa_fires_only_after_commit` holds the same rule for XA) — at the one boundary this
    // test owns, measured at both ends on this process's clock: a transaction reaches the binlog at
    // COMMIT, so before `released_at` the group, its commit event and its key do not exist anywhere to
    // be read, and a delivery of key 42 that early is the rule broken outright.
    //
    // What is NOT a claim about the product is the row. `row_file:row_pos` is the PERSISTED position:
    // a rule's position is written on the status cadence once its flush met `expect` (a one-hour
    // cadence here, so only the forced save at the stop writes it), and a stop can therefore land
    // after a key reached the mock and before the row moved — at-least-once, the documented contract,
    // and a restart re-delivers. Reading "the key cannot have been delivered" off a row below the
    // commit is what made this red on MariaDB 11.4.14 (2026-12-06): `fired_at_ask` already carried 42,
    // so that run had read the group's commit event before the stop was even asked for, and the row
    // had simply not caught up. Such an attempt stood nowhere inside the group, so it is a miss like
    // the others — a fresh attempt, the same window taken again — rather than a verdict.
    let fired_at_stop = fired(&mock.requests(), "/gto");
    if let Some(at) = fired_arrival(&mock, "/gto", "42") {
        assert!(
            at >= released_at,
            "key 42 of the giant transaction reached the mock at {at:?}, before the test released the \
             transaction's COMMIT at {released_at:?}: the group was not in the binlog yet, so its key \
             left the buffer before its commit event was read (at the stop: {fired_at_stop:?})",
        );
    }
    if fired_at_stop.iter().any(|k| k == "42") {
        return Err(format!(
            "the run delivered key 42 of the giant transaction, so it had read the group's commit \
             event before the stop landed (at the ask: {fired_at_ask:?}; at the stop: \
             {fired_at_stop:?}): the save under test is not the one made inside the group ({publish})"
        ));
    }
    Ok(Gtid2Stop {
        db,
        mock,
        set_a,
        started_at: (started_file, started_pos),
        left,
        attempts: 0,
        publish,
        row_file,
        row_pos,
        fired_at_stop,
    })
}

/// Runs [`gtid2_stop_attempt`] until an attempt really lands the shutdown inside the giant
/// transaction.
///
/// The dump is held at the test's own proxy and paced at [`GIANT_PACE_BPS`], so the reader is frozen
/// inside the group rather than merely hoped to be there, and the witnesses — key 42 absent from the
/// mock, a set on the row, the row inside the group's own span — are what turns that into a fact. A
/// miss still costs a fresh attempt instead of a wrong pass: a run that never stood inside the group
/// says nothing about the settled pair, and accepting one is how a test starts passing without
/// testing. Behind the hold a miss has three shapes left: the reader never came to its mark inside
/// the budget (the run was not reading at all), the server never gave the word that it had the group
/// (the ask's own net, `HOLD_WAIT`), or something published between the baseline and this group's
/// first event that was big enough to swallow the mark — which [`BINLOG_LANE`] rules out for the
/// suite's own writers, leaving a foreign session on the server as the only way to reach it.
///
/// Each miss is answered by a fresh attempt of the SAME group, which is what the hold makes possible.
/// This loop used to double the group per miss, and that made sense only while the seed's chance of
/// catching the read was the group's own duration; a frozen reader has no such chance to buy. The
/// mark is half the group either way, so doubling it bought a bigger binlog, a likelier rotation and
/// a longer wait behind the lane — and where the failure is structural rather than a race, three
/// attempts of an honest 8 MB group say so as clearly as three doubling ones did, at a fraction of
/// the bytes.
async fn gtid2_stop_runs(root: &str, name: &str) -> Gtid2Stop {
    let mut last = String::from("the attempt never ran");
    for attempt in 1..=3u32 {
        let db = Db::fresh(root, name).await;
        match gtid2_stop_attempt(root, db, GIANT_MB).await {
            Ok(mut s) => {
                // What the server's binlog said when the stop rode the publish, and how the proxy had
                // been paced: the numbers a future "this leg got flaky" report reads against.
                eprintln!(
                    "gtid2: attempt {attempt} with a {GIANT_MB} MB group: {}",
                    s.publish
                );
                s.attempts = attempt;
                return s;
            }
            Err(miss) => {
                eprintln!("gtid2: attempt {attempt} with a {GIANT_MB} MB group missed: {miss}");
                last = miss;
            }
        }
    }
    panic!("no attempt landed the save inside the giant transaction (last: {last})");
}

/// The binlog files the server lists, oldest first.
async fn binlog_files(db: &Db) -> Vec<String> {
    let mut c = db.conn().await;
    let rows: Vec<mysql_async::Row> = c.query("SHOW BINARY LOGS").await.unwrap();
    c.disconnect().await.ok();
    rows.iter()
        .map(|r| r.get::<String, _>(0).unwrap())
        .collect()
}

/// Whether binlog position `a` precedes `b`, comparing file names by the server's own order.
fn bin_pos_lt(files: &[String], a: &(String, u64), b: &(String, u64)) -> bool {
    let at = |p: &(String, u64)| {
        files.iter().position(|f| *f == p.0).unwrap_or_else(|| {
            panic!("binlog position {p:?} is not in the server's files {files:?}")
        })
    };
    (at(a), a.1) < (at(b), b.1)
}

/// One transaction as the server's own `SHOW BINLOG EVENTS` describes it: the GTID it opened
/// with (the flavor's own text), the tables its row events mapped, and the positions its first
/// event started at and its commit closed at. This is the server's word on what a transaction
/// touched — the witness the row-vs-server check reads, independent of everything the engine
/// believes.
struct BinTxn {
    gtid: String,
    tables: Vec<String>,
    start: (String, u64),
    close: (String, u64),
}

/// Whether `t` is the giant transaction of THIS run: the filler table belongs to one schema, and
/// the neighbouring stop test has a `bulk_load` of its own, in its own schema, running at the same
/// moment on the same server. To this run that group is an ordinary foreign transaction it
/// consumed and legitimately attested, and a scan that cannot name the schema reads it as this
/// run's own half-read giant.
fn maps_bulk_load(t: &BinTxn, schema: &str) -> bool {
    t.tables
        .iter()
        .any(|tb| bare_table(tb) == "bulk_load" && table_schema(tb) == schema)
}

/// The table's own name out of a mapped `schema.table`.
fn bare_table(t: &str) -> &str {
    t.rsplit('.').next().unwrap_or(t)
}

/// The schema a mapped `schema.table` came from, empty when the printing carried none.
fn table_schema(t: &str) -> &str {
    match t.find('.') {
        Some(i) => &t[..i],
        None => "",
    }
}

/// Every transaction the server wrote from `from` (inclusive of its events) to `until`: walking
/// the event list, opening it on a `Gtid` event (whose info carries the number, in both
/// flavors' grammar) and closing it on the same events that close a transaction for the engine
/// — `Xid`, `XA PREPARE`, a bare statement (`Query` that is not `BEGIN`). A transaction still
/// open when the walk ends is reported with a closing position beyond every real one.
async fn binlog_txns(db: &Db, from: &(String, u64), until: &(String, u64)) -> Vec<BinTxn> {
    binlog_txns_to(db, from, Some(until), |_| false).await
}

/// The walk behind [`binlog_txns`], with an early exit and an open-ended bound: every closed
/// transaction is handed to `stop`, and the walk ends — with that transaction in the result — as soon
/// as it says true. `until` names where to stop reading, or `None` reads to the end of the last file
/// the server lists, which is what a caller hunting for one group wants: a bound read from the file
/// list a moment earlier can name a file that is no longer the last one by the time the walk looks it
/// up. Scanning a group's row events is the slow half of the stop tests, and a caller that wants one
/// group should not read the files behind it to find it.
async fn binlog_txns_to(
    db: &Db,
    from: &(String, u64),
    until: Option<&(String, u64)>,
    mut stop: impl FnMut(&BinTxn) -> bool,
) -> Vec<BinTxn> {
    let files = binlog_files(db).await;
    let index = |f: &str| {
        files
            .iter()
            .position(|x| x == f)
            .unwrap_or_else(|| panic!("binlog file {f:?} is not in {files:?}"))
    };
    let (mut fi, mut pos) = (index(&from.0), from.1);
    let last_fi = match until {
        Some(u) => index(&u.0),
        None => files.len().saturating_sub(1),
    };
    let mut out = Vec::new();
    let mut cur: Option<BinTxn> = None;
    // The walk's own frontier: the last event folded in, as (file index, its `Pos`). Each batch is
    // asked to start AT that position, so the first row of a new batch is the last row of the
    // previous one — `done` is what keeps every event folded in exactly once.
    let mut done: Option<(usize, u64)> = None;
    loop {
        let mut c = db.conn().await;
        let rows: Vec<mysql_async::Row> = c
            .query(format!(
                "SHOW BINLOG EVENTS IN '{}' FROM {} LIMIT 100000",
                files[fi].replace('\'', "''"),
                pos
            ))
            .await
            .unwrap_or_else(|e| panic!("SHOW BINLOG EVENTS in {:?} from {}: {e}", files[fi], pos));
        c.disconnect().await.ok();
        if rows.is_empty() {
            // Nothing at or after `pos` here: this file is done with.
            if fi >= last_fi {
                break;
            }
            fi += 1;
            pos = 4;
            continue;
        }
        for (ri, row) in rows.iter().enumerate() {
            // `FROM p` restarts the list AT the event that begins at `p`, so the row the previous
            // batch ended on comes back: skip what has already been folded in.
            let start: u64 = row.get(1).expect("Pos");
            if done.is_some_and(|frontier| frontier >= (fi, start)) {
                continue;
            }
            let kind: String = row.get(2).expect("Event_type");
            let info: String = row.get(5).unwrap_or_default();
            let end: u64 = row.get(4).expect("End_log_pos");
            let up = info.to_uppercase();
            if kind == "Gtid" {
                // The two printings of the transaction's own number: MySQL writes
                // `SET @@SESSION.GTID_NEXT= 'uuid:1-5'`, MariaDB `BEGIN GTID 0-1-46` — the quoted
                // text on the first, the trailing token on the second. Reading only the quoted
                // form silently produced nameless transactions on MariaDB.
                let gtid = match info.split('\'').nth(1) {
                    Some(q) if !q.trim().is_empty() => q.trim().to_string(),
                    _ => info
                        .split_whitespace()
                        .next_back()
                        .unwrap_or_default()
                        .to_string(),
                };
                // A number the walk cannot name — an anonymous GTID, a printing none of the
                // above matches — is not a transaction the row-vs-server check can judge, so it
                // opens nothing rather than inviting an assertion against a nameless one.
                let names_a_transaction = gtid.contains(':') || gtid.matches('-').count() >= 2;
                cur = if names_a_transaction {
                    Some(BinTxn {
                        gtid,
                        tables: Vec::new(),
                        start: (files[fi].clone(), start),
                        close: (files[fi].clone(), u64::MAX),
                    })
                } else {
                    None
                };
            } else if let Some(t) = cur.as_mut() {
                if kind.eq_ignore_ascii_case("table_map") {
                    // Two printings: `table_id: N (schema.table)` on this server, and
                    // ``Table_map: `db`.`table` mapped to number N`` with back-quoted names. The
                    // schema is kept: two tests running at once each have their own `bulk_load`, and
                    // a scan that cannot say which one it saw reads the neighbour's giant transaction
                    // as this run's own half-read one.
                    let ticks: Vec<usize> = info.match_indices('`').map(|(i, _)| i).collect();
                    let name = if ticks.len() >= 4 {
                        format!(
                            "{}.{}",
                            &info[ticks[0] + 1..ticks[1]],
                            &info[ticks[2] + 1..ticks[3]]
                        )
                        .to_lowercase()
                    } else if let Some(open) = info.find('(') {
                        info[open + 1..]
                            .split(')')
                            .next()
                            .unwrap_or_default()
                            .to_lowercase()
                    } else {
                        String::new()
                    };
                    if !name.is_empty() {
                        t.tables.push(name);
                    }
                }
                let closes = kind == "Xid"
                    || kind.starts_with("Xid")
                    || kind.eq_ignore_ascii_case("XA_prepare")
                    || kind.eq_ignore_ascii_case("XA_commit")
                    || kind.eq_ignore_ascii_case("XA_commit_one_phase")
                    || (kind == "Query" && !up.starts_with("BEGIN"));
                if closes {
                    // `End_log_pos` prints as 0 for a row event that continues a SPANNED event,
                    // which a closing event never is. Should a server ever print one this way, the
                    // next event's own `Pos` is its true end; guessing anything else would be the
                    // check inventing a position.
                    let closed_at = if end > 0 {
                        end
                    } else {
                        rows.get(ri + 1)
                            .map(|n| n.get::<u64, _>(1).expect("Pos"))
                            .unwrap_or_else(|| {
                                panic!(
                                    "{kind} at {}:{} prints End_log_pos 0 with no next event to \
                                     read the real end from",
                                    files[fi], start
                                )
                            })
                    };
                    let mut t = cur.take().unwrap();
                    t.close = (files[fi].clone(), closed_at);
                    let wanted = stop(&t);
                    out.push(t);
                    if wanted {
                        return out;
                    }
                }
            }
            done = Some((fi, start));
        }
        if rows.len() == 100000 {
            // The batch filled out mid-file, so the next one continues from the last event. Advance
            // by that event's OWN `Pos`, never by its `End_log_pos`: MariaDB prints that column as
            // 0 for the continuation of a spanned row event — and megabytes of watched rows are
            // written as one such chain — while `SHOW BINLOG EVENTS ... FROM 0` answers from the
            // START of the file. Trusting the 0 re-read the same hundred thousand events forever,
            // which is what pinned the MariaDB 11.4 / 11.8 / 12.3 legs at the 45-minute CI job
            // limit; the `done` frontier above is what makes this deliberate one-row overlap safe.
            pos = rows.last().unwrap().get(1).expect("Pos");
            continue;
        }
        if fi >= last_fi {
            break;
        }
        fi += 1;
        pos = 4;
    }
    if let Some(t) = cur {
        // A transaction that had not committed by the `until` snapshot.
        out.push(t);
    }
    out
}

/// Where THIS run's giant transaction stands in the server's own binlog: the `Gtid` event that
/// opened it (`start`) and the position its closing event ended at (`close`). The server's event
/// list is the only witness for that span: `binlog_end` answers where the SERVER stands, and its own
/// status write, the tests running beside this one and a rotation of the log all move that — a
/// group that ended near a rotation left a `SHOW MASTER STATUS` snapshot at the top of the next
/// file, hundreds of megabytes past that group's real close. The walk starts at `from`, the
/// snapshot taken while nothing of the group was in the file yet, and ends at the first transaction
/// mapping this schema's `bulk_load` — the table only the giant writes. Panics when the walk never
/// saw it: the COMMIT had returned, so the whole group is in the file, and a scan that cannot find it
/// is blind rather than unlucky (the same reading the row-vs-server check depends on).
async fn giant_group(db: &Db, from: &(String, u64), schema: &str) -> BinTxn {
    // The bound is open: the walk stops at the group, so it only has to reach past it, and a bound
    // read off the file list a moment earlier can name a file the server no longer lists as the last
    // one by the time the walk looks it up.
    let seen = binlog_txns_to(db, from, None, |t| maps_bulk_load(t, schema)).await;
    seen.into_iter().last().unwrap_or_else(|| {
        panic!(
            "the scan from {:?} never saw a transaction mapping {schema}.bulk_load: the giant \
             transaction of this run is not in the server's event list",
            from
        )
    })
}

/// The server's own answer to "what have you executed", in the flavor's own variable, in the
/// four-field form the set helpers read.
async fn server_gtid_state(db: &Db) -> String {
    let mut c = db.conn().await;
    let version: String = c
        .query_first("SELECT VERSION()")
        .await
        .unwrap()
        .unwrap_or_default();
    let state: Option<String> = if version.contains("MariaDB") {
        let raw: Option<String> = c
            .query_first("SELECT @@GLOBAL.gtid_binlog_state")
            .await
            .unwrap();
        // MariaDB's own state is a WATERMARK per domain and server id: `0-1-113` says "every
        // transaction up to 113 is written" (a server that stopped at seq 113 prints exactly
        // that), while the same three fields name ONE transaction inside the binlog. The set
        // lazywf writes states its start (`0-1-1-111`), so the watermark is expanded to that form
        // — `d-s-n` becomes `d-s-1-n` — and the two texts then mean the same thing.
        raw.map(|text| {
            text.split(',')
                .map(str::trim)
                .filter(|item| !item.is_empty())
                .map(|item| {
                    let p: Vec<&str> = item.split('-').map(str::trim).collect();
                    if p.len() == 3 {
                        format!("{}-{}-1-{}", p[0], p[1], p[2])
                    } else {
                        item.to_string()
                    }
                })
                .collect::<Vec<_>>()
                .join(",")
        })
    } else {
        c.query_first("SELECT @@GLOBAL.gtid_executed")
            .await
            .unwrap()
    };
    c.disconnect().await.ok();
    state.unwrap_or_default()
}

/// GTID-2: the stop that lands inside a half-read transaction saves the SETTLED pair — the set
/// the stream proved, at the position the last settled commit closed — where before it saved the
/// kept pair and left everything the run consumed since that save unattested. The witness: keys
/// 2 and 3 were consumed by run B and answered, and a start on a "new" server (the forged
/// identity) that resumes by the row's set must neither deliver them a second time nor lose the
/// key 42 committed after the stop. On main the row keeps run A's set (the save off the settled
/// boundary falls back to the kept pair), the resume re-reads 2 and 3 from it, and each key
/// arrives twice.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_stop_inside_a_transaction_saves_the_settled_pair() {
    let root = need_db!();
    if !gtid_resume_available(&root).await {
        return; // printed by the helper: nothing to save without GTIDs
    }
    let Gtid2Stop {
        db,
        mock,
        set_a,
        started_at: _,
        left,
        row_file,
        row_pos,
        fired_at_stop,
        attempts,
        publish: _,
    } = gtid2_stop_runs(&root, "chaos_g2stop").await;
    assert!(
        attempts <= 2,
        "the stop needed {attempts} attempts to land the save inside the giant transaction: the \
         window is too narrow for a busy runner"
    );
    let set = cursor_set(&left);
    assert!(
        left.contains("[g=") && !set.is_empty(),
        "the stopped instance left no consumed set on its row (cursor reads {left:?}) although \
         run B consumed two keys' transactions and run A had saved a set: the forced shutdown \
         save ran off the settled boundary and fell back to a kept pair that a first run never \
         had"
    );
    assert!(
        set != set_a,
        "the row still carries run A's set ({set_a:?}) after run B consumed two more keys: the \
         shutdown save kept the startup pair instead of writing the settled one, leaving every \
         transaction consumed since that save unattested"
    );
    assert!(
        left.starts_with(&format!("{row_file}:{row_pos}[g=")),
        "the cursor does not stand at the position its row records: cursor {left:?}, row \
         {row_file}:{row_pos}"
    );
    // The helper only ever returns an attempt whose mock never saw key 42 (a run that delivered it had
    // read the group's commit event and is a miss, retried bigger). The claim is kept here as what a
    // landed attempt MEANS: the watched row rode inside the giant transaction, and the run the shutdown
    // broke inside that group delivered nothing of it.
    assert!(
        !fired_at_stop.iter().any(|k| k == "42"),
        "key 42 of the giant transaction reached the mock although the attempt landed the save inside \
         the group: {fired_at_stop:?} — the row says the run stood inside the group and the mock says \
         it read it through"
    );
    // Run A's set stands inside the saved one: the save only ever grows the attestation.
    assert!(
        gtid_subset(&set_a, &set),
        "the set the stop saved does not contain the set run A saved: {set_a:?} vs {set:?}"
    );
    // Now the resume the pair is FOR: a start that cannot use the position — a new identity —
    // reads the set and starts after it. Key 42's transaction committed after the stop (it is
    // NOT in the set): the resume must read it, and 77 written while the instance was down too.
    // Keys 2 and 3 ARE in the set: delivering them again is exactly what the settled pair buys
    // the run its attestation for.
    db.exec("INSERT INTO orders VALUES (77, 1, 'missed', 77)")
        .await;
    let other = "00000000-0000-0000-0000-00000000dead";
    db.exec(&format!(
        "UPDATE lazy_wire_fire_status SET server_identity = '{other}' WHERE rule = '*'"
    ))
    .await;
    let base = warn_baselines(
        &[&db.schema],
        &["the server changed", "cannot resume by GTID"],
    );
    let inst = Instance::ready(config(&db, &[])).await;
    // The resume starts below the giant transaction: delivering 42 means reading the group
    // through, and 77 rides behind it.
    wait_for(
        Duration::from_secs(120),
        "the keys committed while the instance was down to be read by the resume",
        || async {
            let f = fired(&mock.requests(), "/gto");
            (f.iter().any(|k| k == "42") && f.iter().any(|k| k == "77")).then_some(())
        },
    )
    .await;
    let reqs = mock.requests();
    let f = fired(&reqs, "/gto");
    assert_eq!(
        f.iter().filter(|k| k.as_str() == "2").count(),
        1,
        "key 2 arrived twice over — the forged start re-read the transaction the settled pair \
         attests, which means the stop left the kept pair on the row: {f:?}"
    );
    assert_eq!(
        f.iter().filter(|k| k.as_str() == "3").count(),
        1,
        "key 3 arrived twice over — the forged start re-read the transaction the settled pair \
         attests, which means the stop left the kept pair on the row: {f:?}"
    );
    assert!(
        warn_grew(
            &[&db.schema],
            &["the server changed", "cannot resume by GTID"],
            &base
        )
        .is_none(),
        "the start did not resume on the settled pair: {}",
        status_dump(&db).await
    );
    inst.stop().await;
}

/// The same stop, checked against the SERVER rather than against a restart: the saved set and
/// the row's position must match what the binlog itself says stands at that position — never
/// more (a GTID for a transaction past the row may belong ONLY to a transaction that touched
/// just the tool's own tables or none at all: those no rule can mark, and the settled save rides
/// them by design), never less (every transaction closed at or before the row's position must
/// stand in the set, or the next start re-reads something the run already answered). The scan is
/// the server's own `SHOW BINLOG EVENTS` over run B's window, so the accepted own-table tail is
/// proven transaction by transaction, and the giant transaction — which the engine never
/// finished reading — is proven NOT attested.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_saved_pair_never_attests_past_its_position() {
    let root = need_db!();
    if !gtid_resume_available(&root).await {
        return; // printed by the helper: nothing to check without GTIDs
    }
    let s = gtid2_stop_runs(&root, "chaos_g2pair").await;
    let db = &s.db;
    assert!(
        s.attempts <= 2,
        "the stop needed {} attempts to land the save inside the giant transaction: the window is \
         too narrow for a busy runner (last: {})",
        s.attempts,
        s.publish
    );
    let set = cursor_set(&s.left);
    let until = binlog_end(db).await;
    let txns = binlog_txns(db, &s.started_at, &until).await;
    let files = binlog_files(db).await;
    let row = (s.row_file.clone(), s.row_pos);
    let (mut behind, mut tail) = (0usize, 0usize);
    for t in &txns {
        if bin_pos_lt(&files, &row, &t.close) {
            // Past the row's position: in the set only if no rule could ever have marked it —
            // a transaction of the tool's own bookkeeping tables, or one that mapped no table
            // at all (an empty one, or DDL no trigger watches).
            if gtid_set_has(&set, &t.gtid) {
                let own_only = t
                    .tables
                    .iter()
                    .all(|tb| bare_table(tb).starts_with("lazy_wire_fire_"));
                assert!(
                    own_only,
                    "the saved set attests {}, a transaction closed past the row's position \
                     {}:{} that touched {:?} — a transaction a rule could mark, consumed but \
                     not flushed: a silent wrong resume",
                    t.gtid, s.row_file, s.row_pos, t.tables
                );
                tail += 1;
            }
        } else {
            assert!(
                gtid_set_has(&set, &t.gtid),
                "the saved set is missing {}, a transaction closed at or before the row's \
                 position {}:{} — the engine consumed and answered it, and a start on another \
                 server would read it again",
                t.gtid,
                s.row_file,
                s.row_pos
            );
            behind += 1;
        }
    }
    assert!(
        behind >= 3,
        "the scan of run B's window found only {behind} transactions closed at or before the \
         row's position (from {:?} to {:?}): the scan is not seeing what the run read",
        s.started_at,
        until
    );
    // The giant transaction specifically — THIS run's: see [`maps_bulk_load`], which is why the scan
    // keeps the schema of every mapped table.
    let giant = txns.iter().any(|t| maps_bulk_load(t, &db.schema));
    if !giant {
        let seen: Vec<(&str, &[String])> = txns
            .iter()
            .rev()
            .take(3)
            .map(|t| (t.gtid.as_str(), t.tables.as_slice()))
            .collect();
        eprintln!(
            "scan saw {} transactions, last three: {:?}; row {}:{} until {:?}",
            txns.len(),
            seen,
            s.row_file,
            s.row_pos,
            until
        );
    }
    assert!(
        giant,
        "the scan never saw {}'s giant transaction ({:?}..{:?}): the check below would \
                    prove nothing",
        db.schema, s.started_at, until
    );
    assert!(
        !txns
            .iter()
            .any(|t| maps_bulk_load(t, &db.schema) && gtid_set_has(&set, &t.gtid)),
        "the saved set attests the giant transaction the stop left half-read: {:?}",
        set
    );
    // The server's own answer to "what have you executed", its state must cover the set.
    let state = server_gtid_state(db).await;
    assert!(
        gtid_subset(&set, &state),
        "the server's own executed state does not cover the saved set: set {set:?}, state {state:?}",
    );
    // What the scan settled: transactions attested behind the row, and the accepted own-table
    // tail past it (legitimately none when the stop read no own write beyond the settled
    // position — the filter above is the proof, this line is its record).
    eprintln!(
        "row-vs-server: {behind} transactions behind {}:{} all attested, {tail} own-table \
         transactions past it accepted",
        s.row_file, s.row_pos
    );
}

/// Reads `n` bytes through the proxy's port and returns how long they took and how many arrived.
/// The client reads as fast as it can: the only thing allowed to pace this transfer is the proxy.
async fn pull_through_proxy(addr: SocketAddr, n: usize) -> (Duration, usize) {
    use tokio::io::AsyncReadExt;
    let t0 = Instant::now();
    let mut c = tokio::net::TcpStream::connect(addr).await.unwrap();
    let mut got = 0usize;
    let mut buf = [0u8; 8192];
    while got < n {
        let k = c.read(&mut buf).await.unwrap();
        assert_ne!(k, 0, "the proxy closed the stream after {got} of {n} bytes");
        got += k;
    }
    (t0.elapsed(), got)
}

/// The harness's own proof of the `throttle` mode, which the silence seeds of #669 rest on: a role's
/// link that is **live but slow** has to relay no more than `rate × T` bytes in any window of `T`
/// seconds, in the direction that was armed and not in the other, and the proxy has to say so about
/// itself (`ProxyStat::mode`, `rate_s2c`, `rate_c2s`) — the rule every other fault of this file
/// follows: a claim about the wire is proved at the wire, never from what the test meant to arm.
///
/// The control run beside it is what keeps the timing assert from passing vacuously: the same
/// server, the same bytes, the same client, unthrottled after `heal()`. A "throttle" that was really
/// a slow harness, or a bucket that charges per chunk (so a peer sending few large chunks outruns
/// the rate), fails one of the two halves.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_throttle_mode_paces_the_direction_it_arms() {
    const N: usize = 64 * 1024;
    /// bytes/second, so the honest transfer costs ~2 s: long enough that a per-chunk charge and a
    /// byte rate are not the same claim, short enough to stay a cheap self-test.
    const RATE: u64 = 32 * 1024;
    let want = Duration::from_secs_f64(N as f64 / RATE as f64);

    // The "server": two connections, each handed all of N bytes in one write — the pacing is the
    // proxy's business, and a server that slept between its own writes would be testing itself.
    let srv = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let upstream = srv.local_addr().unwrap().to_string();
    tokio::spawn(async move {
        use tokio::io::AsyncWriteExt;
        for _ in 0..2 {
            let (mut c, _) = srv.accept().await.unwrap();
            tokio::spawn(async move {
                let blob = vec![0xa5u8; N];
                let _ = c.write_all(&blob).await;
                // Stay until the peer is finished: an early drop would look like a cut, not a slow link.
                let _ = c.readable().await;
            });
        }
    });
    let proxy = FaultProxy::start(&upstream, "throttle-selftest", None).await;

    proxy.throttle_s2c(RATE);
    let armed = proxy.stat();
    assert_eq!(
        armed.mode, "throttle",
        "the proxy does not call itself throttled"
    );
    assert_eq!(
        armed.rate_s2c, RATE,
        "the rate the proxy enforces is not the one it was given"
    );
    assert_eq!(
        armed.rate_c2s, 0,
        "arming one direction restrained the other, so a seed could not read a client write back as \
         proof the uplink was free"
    );

    let (slow, got) = pull_through_proxy(proxy.addr(), N).await;
    assert_eq!(
        got, N,
        "a throttled link has to deliver everything eventually"
    );
    assert!(
        slow >= want * 9 / 10,
        "{N} bytes at {}B/s took {slow:?}, under the {want:?} the bucket owes: the mode is not \
         charging for bytes",
        RATE,
    );
    assert!(
        slow <= want * 4 + Duration::from_millis(500),
        "{N} bytes took {slow:?} against a {want:?} floor: that is a stall, not a pace, and a seed \
         could not tell a slow dump from a dead one with this mode"
    );
    let paced = proxy.stat();
    assert_eq!(
        paced.delivered_s2c,
        N as u64,
        "what the paced connection was ALLOWED to see is not what it read: the throttle drops bytes"
    );
    assert!(
        paced.bytes_s2c >= N as u64,
        "the server sent less than the client read ({})",
        paced.bytes_s2c
    );

    // The control: the same bytes, unthrottled, on the same proxy and server.
    let before = proxy.stat().delivered_s2c;
    proxy.heal();
    let healed = proxy.stat();
    assert_eq!(healed.mode, "live", "heal() left a throttle armed");
    assert_eq!(
        healed.rate_s2c, 0,
        "heal() left {}B/s armed",
        healed.rate_s2c
    );
    let (fast, got) = pull_through_proxy(proxy.addr(), N).await;
    assert_eq!(got, N, "the control transfer lost bytes");
    assert!(
        fast < want / 4,
        "unthrottled, the same {N} bytes took {fast:?} against a throttled {slow:?}: the harness is \
         what was slow, so the timing assert above proved nothing"
    );
    assert_eq!(
        proxy.stat().delivered_s2c - before,
        N as u64,
        "the control run's bytes are missing from the proxy's own count"
    );
}

/// One row per statement, each with a `payload` of `bytes` bytes. One row per transaction is what
/// makes "one event larger than the link can carry inside the silence bound" real: a rows event is
/// split at `binlog_row_event_max_size` (8 KB) when it holds many rows, but a **single row is never
/// split**, so each of these writes is ONE binlog event of about `bytes` — not a group of small ones
/// that would each re-base the silence timer and let the seed pass without ever reaching the arm.
async fn fat_parcels(db: &Db, from: u32, to: u32, bytes: usize) {
    let payload = vec![0x5au8; bytes];
    for i in from..=to {
        db.exec_params(
            "INSERT INTO parcels VALUES (?, ?)",
            (i64::from(i), payload.clone()),
        )
        .await;
    }
}

/// The dump direction's byte rate for both silence seeds: 1 MB of event is ~32 s of the link's whole
/// capacity, twice the 15 s floor, so the arm fires with bytes still arriving before the event ends.
const SLOW_LINK_BPS: u64 = 32 * 1024;
/// The fat row's payload: comfortably over a megabyte, so its single event cannot be carried inside
/// one bound at [`SLOW_LINK_BPS`] — the #669 state.
const FAT_EVENT_BYTES: usize = 1024 * 1024;

/// The host side of #669: a link that is **slow but alive** is not a dead stream.
///
/// One row whose single `WRITE_ROWS` event is larger than the link carries inside the silence bound
/// (`max(3 x heartbeat, 15 s)`; the suite's heartbeat is 1 s, so the floor), relayed at
/// [`SLOW_LINK_BPS`] by the binlog role's proxy. The engine then sees no whole item for several
/// bounds while bytes keep arriving — the state it used to answer with a reconnect, a re-read from
/// the boundary and another reconnect, forever, because the re-read hit the same slow link.
///
/// Properties, each with the assertion that says it:
/// * the link really was throttled at the rate the seed armed, and only in the dump direction
///   (`FaultProxy::stat` at the proxy, the rule every fault here follows);
/// * the engine reached the arm and found the socket receiving: its own
///   `no complete binlog event ... still receiving` line, which the old code could not print — so
///   the seed cannot pass by never getting to the arm;
/// * it never called the connection dead: no `no binlog event or heartbeat` line since the fat write,
///   and **no new dump connection** at the proxy (`conns()`), which is the reconnect made visible;
/// * the key arrives anyway: a slow link costs time, never a key (P5: no `lazywf::undelivered`),
///   and it arrives on the connection that was already receiving — the throttle is lifted for that
///   last drain, with the proxy's relay generation and `conns()` pinned across the lift (#333).
///
/// Mutation probe, recorded in the PR body: with the silence arm reverted to `last_event + silence`
/// (origin/main's `src/engine.rs`) this seed fails the third property ~15 s into a ~32 s transfer,
/// with a new dump connection at the proxy.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_slow_link_that_keeps_receiving_is_not_a_dead_stream() {
    let root = need_db!();
    let db = Db::fresh(&root, "chaos_slowlink").await;
    chaos_shop(&db).await;
    db.exec("CREATE TABLE parcels (id INT PRIMARY KEY, payload MEDIUMBLOB)")
        .await;
    let log = FaultLog::new();
    let mock = Mock::start().await;
    mock.set_fault_log(log.clone());
    mock.tag("slowlink-hook");
    let host = server_addr(&root);
    let mainp = FaultProxy::start(&host, "main", Some(log.clone())).await;
    let binp = FaultProxy::start(&host, "binlog", Some(log.clone())).await;
    let qp = FaultProxy::start(&host, "query", Some(log.clone())).await;
    db.target("hook", "http", &mock.url(), None, "{}").await;
    join_rule(&db, "p", "hook", "parcels").await;
    let (dsn_main, dsn_bin, dsn_q) = (
        via(&root, mainp.addr(), &db.schema),
        via(&root, binp.addr(), &db.schema),
        via(&root, qp.addr(), &db.schema),
    );
    // On the lane before the child's dump connection opens: the link is about to be throttled to
    // [`SLOW_LINK_BPS`], and at that rate the whole server's stream has to share one connection's
    // byte budget (see [`BINLOG_LANE`], #333).
    let _lane = binlog_lane("a_slow_link_that_keeps_receiving_is_not_a_dead_stream").await;
    let mut lazy = Lazy::start(
        "a_slow_link_that_keeps_receiving_is_not_a_dead_stream",
        &db,
        &proxy_env(&dsn_main, &dsn_bin, &dsn_q),
        Some(log.clone()),
    );
    ready_or_skip!(lazy, 60);
    let sp = Sampler::start(&db, log.clone());
    sp.add_proxy(&mainp);
    sp.add_proxy(&binp);
    sp.add_proxy(&qp);
    sp.add_log(&lazy.log_path);

    // Known-good BEFORE the fault: the rule, the stream and this one dump connection all work, so
    // the reconnect the seed forbids below is the fault's doing and not a cold start.
    fat_parcels(&db, 1, 20, 1024).await;
    let cp1 = binlog_end(&db).await;
    db.tick().await;
    sp.add_phase(
        "p",
        "small rows, unthrottled",
        cp1.clone(),
        keyset(1, 20),
        &mock,
    );
    drain(&sp, &lazy, &db, "p", cp1.clone(), 60).await;

    // The fault, proved at the wire before anything leans on it.
    binp.throttle_s2c(SLOW_LINK_BPS);
    let armed = binp.stat();
    assert_eq!(
        armed.mode, "throttle",
        "the dump role does not call itself throttled, so the seed is measuring a normal link"
    );
    assert_eq!(
        armed.rate_s2c, SLOW_LINK_BPS,
        "the proxy enforces {}B/s, not the {}B/s the seed's timing assumes",
        armed.rate_s2c, SLOW_LINK_BPS
    );
    assert_eq!(
        armed.rate_c2s, 0,
        "the client's direction is restrained too, so a stalled write would be confounded with a \
         stalled dump"
    );

    let conns = binp.conns();
    let warned_before = lazy
        .log_lines_matching("no binlog event or heartbeat")
        .len();
    let delivered_before = binp.delivered_s2c();

    // The one fat row: one event, ~32 s of this link.
    fat_parcels(&db, 9001, 9001, FAT_EVENT_BYTES).await;
    let cp2 = binlog_end(&db).await;
    db.tick().await;
    sp.add_phase(
        "p",
        "the fat event over a slow link",
        cp2.clone(),
        keyset(9001, 9001),
        &mock,
    );

    // The fix's own line, at least one bound into the transfer: the arm fired, the socket had
    // received, so the engine read on instead of dialing. Waiting on the engine's line (not on a
    // sleep) is what makes the seed's timing irrelevant to its correctness.
    let line = wait_for(
        3 * SILENCE_FLOOR,
        "the silence arm to find the socket still receiving",
        || async {
            lazy.log_lines_matching("but the binlog socket is still receiving")
                .into_iter()
                .next()
        },
    )
    .await;
    let v: serde_json::Value = serde_json::from_str(&line).expect("json log line");
    let msg = v["fields"]["message"]
        .as_str()
        .unwrap_or_default()
        .to_string();
    assert!(
        msg.contains("15s"),
        "the arm did not wait the {SILENCE_FLOOR:?} floor before it looked at the socket \
         (max(3x heartbeat, 15 s) in src/engine.rs): {msg}"
    );

    // The claim the fix exists for, measured where a reconnect is visible: the proxy's connection
    // count, and the absence of the dead-stream line. Either one failing means the engine dropped a
    // live connection in the middle of an event that was arriving.
    let warned = lazy
        .log_lines_matching("no binlog event or heartbeat")
        .len();
    assert_eq!(
        warned,
        warned_before,
        "{} dead-stream line(s) while a slow event was arriving: the engine reconnected on a live \
         connection (the #669 bug, host side)",
        warned - warned_before
    );
    assert_eq!(
        binp.conns(),
        conns,
        "the engine opened {} new dump connection(s) while one was delivering bytes at {}B/s",
        binp.conns() - conns,
        SLOW_LINK_BPS
    );
    assert!(
        binp.delivered_s2c() > delivered_before,
        "the proxy delivered nothing at all during the episode, so 'still receiving' was proved \
         about a link that was not receiving ({delivered_before} bytes both times)"
    );

    // And the key arrives: the slow link cost time, never a key.
    //
    // The throttle goes up first (#333). Everything this seed says ABOUT the slow link — the
    // silence arm found a receiving socket, no dead-stream line, no new dump connection, bytes
    // moved — has been proved above, under the fault, on this connection. What the drain below owes
    // is the suite's own promise: the owed key lands. That bound is a liveness bound, and leaving
    // the link pacing at [`SLOW_LINK_BPS`] would quietly turn it into a byte-rate bound — which is
    // exactly how #333 killed this pairing on main: 122 s of drain for a seed that had written
    // 1.07 MB, because the link was carrying a neighbour's transaction too and the engine reads a
    // transaction to its end before it writes a status row.
    //
    // A lift that disturbed the stream it unthrottles would be its own bug, so both witnesses are
    // pinned at the lift: the proxy's relay generation (a fault that RSTs live relays bumps it) and
    // the connection count this seed has held since before the fat write.
    let (conns_at_lift, gen_at_lift) = (binp.conns(), binp.generation());
    binp.heal();
    assert_eq!(
        binp.stat().mode, "live",
        "the dump link is still throttled, so the drain below measures a link's pace and not whether \
         the stream finished"
    );
    assert_eq!(
        binp.generation(),
        gen_at_lift,
        "heal() bumped the proxy's relay generation: it closed the dump connection this seed has \
         just proved was alive, so the drain below would measure a re-connected stream"
    );
    assert_eq!(
        binp.conns(),
        conns_at_lift,
        "the lift cost a dump connection: {conns_at_lift} when the throttle came off, {} now",
        binp.conns(),
    );
    drain(
        &sp,
        &lazy,
        &db,
        "p",
        cp2.clone(),
        90 + (FAT_EVENT_BYTES as u64 / SLOW_LINK_BPS),
    )
    .await;
    // The key landed on the connection that had been receiving all along, not on a fresh one.
    assert_eq!(
        binp.conns(),
        conns,
        "the engine re-dialled while the lifted link finished the event: {conns} dump connection(s) \
         before the fault, {} by the end of the drain",
        binp.conns(),
    );
    assert_all_keys(&mock, 9001, 9001, "the fat row over a throttled dump link");
    eprintln!(
        "slow link: 1 event of ~{}B at {}B/s was read on one connection, {} dead-stream line(s), \
         key 9001 delivered",
        FAT_EVENT_BYTES,
        SLOW_LINK_BPS,
        warned - warned_before
    );
}

/// The other half of #669: counting bytes must not hide a half-open socket.
///
/// The same slow link as the seed above, killed partway through the fat event's transfer: bytes are
/// trickling (so a deadline that finds them re-arms once, exactly as it should), and then the dump
/// port relays nothing at all. Detection is still owed — within **two** bounds of the last byte, not
/// one: the bound that saw those bytes re-arms, so the second bound is the honest promise.
///
/// Properties, each with the assertion that says it:
/// * the link was alive when it died — bytes the engine had not finished reading were on their way
///   (`delivered_s2c` moved after the write and before the kill), so this is a half-open socket and
///   not a link that was dead from the start;
/// * the engine was fooled once, and only once: a `still receiving` line appears **after** the kill
///   (the re-arm really happened post-death), which is what makes the two-bound wait the right one;
/// * the dead-stream line still comes, within `2 x 15 s` of the kill plus the slack of a loaded host
///   — a byte counter that never let go is the failure mode this seed exists for;
/// * after the heal the event completes and the key is delivered (the detector's caution costs no
///   key either).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_link_that_stops_receiving_is_dead_within_two_bounds() {
    let root = need_db!();
    let db = Db::fresh(&root, "chaos_halfopen").await;
    chaos_shop(&db).await;
    db.exec("CREATE TABLE parcels (id INT PRIMARY KEY, payload MEDIUMBLOB)")
        .await;
    let log = FaultLog::new();
    let mock = Mock::start().await;
    mock.set_fault_log(log.clone());
    mock.tag("halfopen-hook");
    let host = server_addr(&root);
    let mainp = FaultProxy::start(&host, "main", Some(log.clone())).await;
    let binp = FaultProxy::start(&host, "binlog", Some(log.clone())).await;
    let qp = FaultProxy::start(&host, "query", Some(log.clone())).await;
    db.target("hook", "http", &mock.url(), None, "{}").await;
    join_rule(&db, "p", "hook", "parcels").await;
    let (dsn_main, dsn_bin, dsn_q) = (
        via(&root, mainp.addr(), &db.schema),
        via(&root, binp.addr(), &db.schema),
        via(&root, qp.addr(), &db.schema),
    );
    // On the lane before the child's dump connection opens: the same throttled link as the seed
    // above, so the same reason — a neighbour's bytes at [`SLOW_LINK_BPS`] are this seed's missing
    // key, arriving late (see [`BINLOG_LANE`], #333).
    let _lane = binlog_lane("a_link_that_stops_receiving_is_dead_within_two_bounds").await;
    let mut lazy = Lazy::start(
        "a_link_that_stops_receiving_is_dead_within_two_bounds",
        &db,
        &proxy_env(&dsn_main, &dsn_bin, &dsn_q),
        Some(log.clone()),
    );
    ready_or_skip!(lazy, 60);
    let sp = Sampler::start(&db, log.clone());
    sp.add_proxy(&mainp);
    sp.add_proxy(&binp);
    sp.add_proxy(&qp);
    sp.add_log(&lazy.log_path);

    fat_parcels(&db, 1, 5, 1024).await;
    let cp1 = binlog_end(&db).await;
    db.tick().await;
    sp.add_phase(
        "p",
        "small rows, unthrottled",
        cp1.clone(),
        keyset(1, 5),
        &mock,
    );
    drain(&sp, &lazy, &db, "p", cp1.clone(), 60).await;

    // Slow, but alive: the fat event starts crossing the link at the armed rate.
    binp.throttle_s2c(SLOW_LINK_BPS);
    let fat_cp = {
        fat_parcels(&db, 9001, 9001, FAT_EVENT_BYTES).await;
        binlog_end(&db).await
    };
    db.tick().await;
    sp.add_phase(
        "p",
        "the fat event, killed mid-transfer",
        fat_cp.clone(),
        keyset(9001, 9001),
        &mock,
    );
    // Wait for the link to be demonstrably carrying the event, then kill it. `wait` on the proxy's own
    // counter, at the proxy: the bytes the engine has not finished reading are the ones in flight.
    let flowing = binp.delivered_s2c();
    binp.wait(
        |s| s.delivered_s2c > flowing + 64 * 1024,
        "at least 64 KB of the fat event to have reached the engine before the kill",
    )
    .await;
    let info_before = lazy
        .log_lines_matching("but the binlog socket is still receiving")
        .len();
    let warned_before = lazy
        .log_lines_matching("no binlog event or heartbeat")
        .len();

    // The death, and the clock it is measured against: nothing more is relayed from this instant, so
    // the last byte is at or before it (the proxy holds back what it had already read).
    binp.stall(true);
    let killed = Instant::now();
    let died_at = binp.delivered_s2c();
    assert!(
        died_at > flowing,
        "the link carried nothing between the write and the kill ({flowing} -> {died_at}), so this \
         is not the half-open socket the seed is about"
    );

    // Fooled once, on purpose: the bound that saw those bytes must re-arm. Without this line the
    // seed would be proving a one-bound wait and would not be about the correction at all.
    wait_for(
        2 * SILENCE_FLOOR,
        "one more 'still receiving' bound AFTER the link died (the re-arm)",
        || async {
            (lazy
                .log_lines_matching("but the binlog socket is still receiving")
                .len()
                > info_before)
                .then_some(())
        },
    )
    .await;

    // And still noticed, within two bounds of the last byte plus the slack of a loaded host.
    let line = wait_for(
        2 * SILENCE_FLOOR + Duration::from_secs(30),
        "the dead-stream line for a link that stopped receiving",
        || async {
            lazy.log_lines_matching("no binlog event or heartbeat")
                .into_iter()
                .next_back()
        },
    )
    .await;
    let noticed = killed.elapsed();
    assert!(
        noticed <= 2 * SILENCE_FLOOR + Duration::from_secs(20),
        "a link that stopped receiving was declared dead only {noticed:?} after the last byte: \
         the byte counter is hiding a half-open socket"
    );
    let v: serde_json::Value = serde_json::from_str(&line).expect("json log line");
    let msg = v["fields"]["message"]
        .as_str()
        .unwrap_or_default()
        .to_string();
    assert!(
        msg.contains("15s"),
        "the dead-stream line did not name the {SILENCE_FLOOR:?} bound: {msg}"
    );
    assert_eq!(
        lazy.log_lines_matching("no binlog event or heartbeat")
            .len(),
        warned_before + 1,
        "the dead stream was announced {} time(s) beyond the first: the engine re-declared the \
         same death instead of reconnecting once",
        lazy.log_lines_matching("no binlog event or heartbeat")
            .len()
            - warned_before
            - 1
    );
    eprintln!(
        "half-open: declared dead {noticed:?} after the kill (bound {SILENCE_FLOOR:?}, promised \
         <= {:?}), after {} post-death 'still receiving' bound(s)",
        2 * SILENCE_FLOOR,
        lazy.log_lines_matching("but the binlog socket is still receiving")
            .len()
            - info_before,
    );

    // The heal resumes it: the re-read from the boundary is unthrottled now (`heal` clears the rate
    // with the stall), and the key that was mid-event reaches the target.
    binp.heal();
    drain(
        &sp,
        &lazy,
        &db,
        "p",
        fat_cp.clone(),
        60 + (FAT_EVENT_BYTES as u64 / SLOW_LINK_BPS),
    )
    .await;
    assert_all_keys(
        &mock,
        9001,
        9001,
        "the fat row whose link died mid-transfer",
    );
}

// -------------------------------------------------------------------- #330: the figures and
// -------------------------------------------------------------------- the lock check INSIDE one open
// -------------------------------------------------------------------- transaction (#328 made it ordinary)

/// The value of one unlabelled Prometheus gauge in a `/metrics` body, by its bare name. The bare
/// name only: the per-rule gauges carry `{rule="…"}` on their samples, and a needle that matched
/// those would read a rule's figure for the instance's.
fn metric_value(body: &str, name: &str) -> Option<f64> {
    body.lines().find_map(|l| {
        let l = l.trim();
        l.strip_prefix(name)?
            .split_whitespace()
            .next()?
            .parse()
            .ok()
    })
}

/// #330: the lock check and the two lag figures keep going while ONE source transaction is open.
///
/// The state #328 made ordinary: one row whose single `WRITE_ROWS` event is larger than the link
/// carries inside a silence bound ([`SLOW_LINK_BPS`], [`FAT_EVENT_BYTES`], [`fat_parcels`]), so the
/// reader sits inside one transaction for ~32 s. Before #330 the stream loop answered nothing
/// while `in_txn` — no instance-lock question, no status tick — so every figure stood at the value
/// of the round that OPENED the transaction. For a source that was idle before the fat write, that
/// round had proved the head: `/status` and `/metrics` published `stream_lag_ms = 0` and
/// `lazywf_binlog_lag_seconds = 0` for the whole transfer, of an instance that had not heard from
/// the source in half a minute. The false calm is the report; the fix is that the tick runs.
///
/// Properties, each with the assertion that says it:
/// * the reader is inside ONE transaction with the event STILL arriving, measured at the proxy
///   (`delivered_s2c` short of the whole event by more than its last 128 KiB) — a seed that let the
///   transfer end before reading the figures would fail here rather than pass;
/// * the stream is neither reconnected nor declared dead while the figures are read: #669's own
///   `still receiving` line came, `conns()` did not move, no dead-stream line appeared (the same
///   three demands [`a_slow_link_that_keeps_receiving_is_not_a_dead_stream`] makes of itself);
/// * `/status` moves: `stream_lag_ms` is the age of the fat event itself (bounded below by 4 s of
///   transfer and above by the time since the write), and `source_silence_seconds` stands where an
///   ANSWERED control question puts it. That is the other half of #330: inside a transaction the
///   tick's lock check is the ONLY thing that stamps the silence gauge, because bytes arriving on
///   the dump socket deliberately do not (a half-open socket must not look alive);
/// * `/metrics` moves with it — `lazywf_binlog_lag_seconds` and `lazywf_source_silence_seconds` are
///   the same two in-memory figures an operator's scraper reads;
/// * and the key arrives anyway: a transaction that takes half a minute to read costs time, never a
///   key (P5, and the sampler's own P2/P4 run throughout). The throttle comes off for that last
///   drain — the claims about the slow link were all paid under it — so the bound the key is owed
///   under is the suite's liveness bound rather than a byte rate, and `FaultProxy::generation` is
///   pinned across the lift to say the drain measured the same connection (#333).
///
/// Mutation probe, recorded in the PR body: with the stream loop's in-transaction tick removed
/// (`origin/main`, which calls no tick while `in_txn`), this seed times out waiting for `/status`
/// to move: `stream_lag_ms` stands at 0 for the whole transfer.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_figures_keep_moving_while_one_transaction_is_open() {
    let root = need_db!();
    let db = Db::fresh(&root, "chaos_figures").await;
    chaos_shop(&db).await;
    db.exec("CREATE TABLE parcels (id INT PRIMARY KEY, payload MEDIUMBLOB)")
        .await;
    let log = FaultLog::new();
    let mock = Mock::start().await;
    mock.set_fault_log(log.clone());
    mock.tag("figures-hook");
    let host = server_addr(&root);
    let mainp = FaultProxy::start(&host, "main", Some(log.clone())).await;
    let binp = FaultProxy::start(&host, "binlog", Some(log.clone())).await;
    let qp = FaultProxy::start(&host, "query", Some(log.clone())).await;
    db.target("hook", "http", &mock.url(), None, "{}").await;
    join_rule(&db, "p", "hook", "parcels").await;
    let (dsn_main, dsn_bin, dsn_q) = (
        via(&root, mainp.addr(), &db.schema),
        via(&root, binp.addr(), &db.schema),
        via(&root, qp.addr(), &db.schema),
    );
    // The metrics listener is the product's own, so the seed arms its address and the harness scrapes
    // exactly what it was asked to serve (`Lazy::metrics`).
    let metrics_addr = format!("127.0.0.1:{}", common::fault::free_port());
    let name = "the_figures_keep_moving_while_one_transaction_is_open";
    // On the lane before the child's dump connection opens: the same throttled link, and the
    // figures below are read against a byte window measured at the proxy (`delivered_s2c`), where a
    // neighbour's commit would be counted as part of this seed's own event (see [`BINLOG_LANE`],
    // #333).
    let _lane = binlog_lane("the_figures_keep_moving_while_one_transaction_is_open").await;
    let mut lazy = Lazy::start(
        name,
        &db,
        &[
            ("LAZYWF_DSN", dsn_main.as_str()),
            ("LAZYWF_BINLOG_DSN", dsn_bin.as_str()),
            ("LAZYWF_QUERY_DSN", dsn_q.as_str()),
            ("LAZYWF_METRICS_ADDR", metrics_addr.as_str()),
        ],
        Some(log.clone()),
    );
    ready_or_skip!(lazy, 60);
    let sp = Sampler::start(&db, log.clone());
    sp.add_proxy(&mainp);
    sp.add_proxy(&binp);
    sp.add_proxy(&qp);
    sp.add_log(&lazy.log_path);

    // Known-good BEFORE the fault, so the figures below are read from an instance that has already
    // proved it can deliver, and `stream_lag_ms = 0` is something the seed takes away rather than a
    // value it never had.
    fat_parcels(&db, 1, 20, 1024).await;
    let cp1 = binlog_end(&db).await;
    db.tick().await;
    sp.add_phase(
        "p",
        "small rows, unthrottled",
        cp1.clone(),
        keyset(1, 20),
        &mock,
    );
    drain(&sp, &lazy, &db, "p", cp1.clone(), 60).await;
    // The caught-up moment, waited for rather than read once: D made `caught_up` a claim about the
    // round that read it, so an instance whose dump has just ended a round reads the age of its last
    // heartbeat — honest, and not this seed's premise. A quiet source answers with a heartbeat every
    // `LAZYWF_HEARTBEAT_MS`, so the 0 comes on a live dump; not getting it in two silence bounds is
    // the finding, and the number the fault below takes away is the one this wait saw.
    let idle = wait_for(
        2 * SILENCE_FLOOR,
        "the idle instance to read `stream_lag_ms = 0` on a live dump",
        || async {
            let v = lazy.status().await;
            (v["stream_lag_ms"].as_u64() == Some(0) && v["streaming"].as_bool() == Some(true))
                .then_some(v)
        },
    )
    .await;
    eprintln!(
        "figures before the fault: /status reads stream_lag_ms={} on a live dump (the number the \
         fault below takes away)",
        idle["stream_lag_ms"]
    );

    // The fault, proved at the wire before anything leans on it (the slow-link seed's own check).
    binp.throttle_s2c(SLOW_LINK_BPS);
    let armed = binp.stat();
    assert_eq!(armed.mode, "throttle", "the dump role is not throttled");
    assert_eq!(armed.rate_s2c, SLOW_LINK_BPS, "the wrong rate is armed");

    let conns = binp.conns();
    let warned_before = lazy
        .log_lines_matching("no binlog event or heartbeat")
        .len();
    let delivered_before = binp.delivered_s2c();

    // The one fat row: one event, ~32 s of this link, and one transaction for the reader the whole
    // while. `written_at` bounds the figure from ABOVE as well as below: `stream_lag_ms` is the age
    // of the event, so it cannot exceed the age of the write that made it.
    let written_at = Instant::now();
    fat_parcels(&db, 9001, 9001, FAT_EVENT_BYTES).await;

    // #669's arm is what keeps this one connection alive; requiring its line is what makes the
    // figures below be read mid-transfer on a live stream (and it puts the read at least one bound,
    // 15 s, into the transfer, so the lag has something to show).
    wait_for(
        3 * SILENCE_FLOOR,
        "the silence arm to find the socket still receiving",
        || async {
            lazy.log_lines_matching("but the binlog socket is still receiving")
                .into_iter()
                .next()
        },
    )
    .await;

    // #330's own claim: the published figures move while that same transaction is still open.
    let st = wait_for(
        Duration::from_secs(30),
        "`/status` to publish a stream lag while one transaction is open",
        || async {
            let v = lazy.status().await;
            (v["stream_lag_ms"].as_u64().unwrap_or(0) >= 4_000
                && v["streaming"].as_bool() == Some(true))
            .then_some(v)
        },
    )
    .await;
    let metrics = lazy.metrics().await;
    let inflight = binp.delivered_s2c() - delivered_before;
    // Saturating, because the message below has to survive the case it exists to report: the
    // whole event delivered, and nothing left to subtract from it.
    let unread = (FAT_EVENT_BYTES as u64).saturating_sub(inflight);
    assert!(
        inflight >= 128 * 1024 && inflight < FAT_EVENT_BYTES as u64 - 128 * 1024,
        "the figures were read with {} B of the fat event still to arrive: the claim is about the \
         open transaction, so a seed that read them after the transfer ended proves nothing \
         (event {} B, link {} B/s)",
        unread,
        FAT_EVENT_BYTES,
        SLOW_LINK_BPS,
    );
    let lag_ms = st["stream_lag_ms"].as_u64().expect("stream_lag_ms");
    let wrote_for = written_at.elapsed().as_millis() as u64;
    assert!(
        lag_ms <= wrote_for + 2_000,
        "`stream_lag_ms` is {lag_ms} ms for an event the server logged {wrote_for} ms ago: the \
         figure may age with the event, not past it (an invented number is the other way this \
         gauge fails)"
    );
    let silence = st["source_silence_seconds"]
        .as_f64()
        .expect("source_silence_seconds while a control question is being answered");
    assert!(
        silence <= SILENCE_FLOOR.as_secs() as f64 + 3.0,
        "`/status` says the source has been silent for {silence} s while its dump is delivering \
         bytes and its control connection is answering the lock question every {} ms: the tick is \
         not running, or an answered question is not stamping the gauge",
        200,
    );
    let m_lag = metric_value(&metrics, "lazywf_binlog_lag_seconds")
        .expect("lazywf_binlog_lag_seconds on /metrics");
    assert!(
        m_lag >= 4.0 && m_lag <= (wrote_for as f64 / 1000.0) + 2.0,
        "`lazywf_binlog_lag_seconds` reads {m_lag} for an event {} s old: the gauge an operator \
         scrapes is not the figure `/status` publishes",
        lag_ms / 1000,
    );
    let m_silence = metric_value(&metrics, "lazywf_source_silence_seconds")
        .expect("lazywf_source_silence_seconds on /metrics");
    assert!(
        m_silence <= SILENCE_FLOOR.as_secs() as f64 + 3.0,
        "`lazywf_source_silence_seconds` reads {m_silence} while the instance-lock question is \
         being answered on the control connection: that is the gauge #330 exists for"
    );

    // The stream survived the whole episode on the connection it had: #669's properties, restated
    // here because #330's tick runs on the same loop that must not decide the socket is dead.
    assert_eq!(
        binp.conns(),
        conns,
        "the engine opened {} new dump connection(s) while one was delivering bytes at {}B/s",
        binp.conns() - conns,
        SLOW_LINK_BPS
    );
    assert_eq!(
        lazy.log_lines_matching("no binlog event or heartbeat")
            .len(),
        warned_before,
        "a dead-stream line appeared while a slow event was arriving: #330's tick made the loop \
         give up on a live connection"
    );
    eprintln!(
        "figures in txn: /status stream_lag_ms={lag_ms} (written {wrote_for} ms ago), \
         source_silence_seconds={silence}; /metrics lag={m_lag}s silence={m_silence}s; {} B of the \
         event still to arrive on {} connection(s)",
        unread,
        binp.conns() - conns,
    );

    // And the key arrives: the slow link and the tick both cost time, never a key.
    let cp2 = binlog_end(&db).await;
    db.tick().await;
    sp.add_phase(
        "p",
        "the fat event, read while the figures moved",
        cp2.clone(),
        keyset(9001, 9001),
        &mock,
    );
    // The lift, for the reason the seed above gives in full: the figures above were read under the
    // fault, mid-transfer, on this connection; what is left is the suite's liveness bound, which a
    // link still pacing at [`SLOW_LINK_BPS`] would silently rewrite as a byte-rate bound (#333).
    // `heal()` changes only the mode a live relay reads, so the stream has to survive it intact.
    let (conns_at_lift, gen_at_lift) = (binp.conns(), binp.generation());
    binp.heal();
    assert_eq!(
        binp.stat().mode, "live",
        "the dump link is still throttled, so the drain below measures a link's pace and not whether \
         the stream finished"
    );
    assert_eq!(
        binp.generation(),
        gen_at_lift,
        "heal() bumped the proxy's relay generation: it closed the dump connection whose figures \
         were just read, so the drain below would measure a re-connected stream"
    );
    assert_eq!(
        binp.conns(),
        conns_at_lift,
        "the lift cost a dump connection: {conns_at_lift} when the throttle came off, {} now",
        binp.conns(),
    );
    drain(
        &sp,
        &lazy,
        &db,
        "p",
        cp2.clone(),
        90 + (FAT_EVENT_BYTES as u64 / SLOW_LINK_BPS),
    )
    .await;
    // And the key landed on the connection the episode had, which is the connection #330's tick ran
    // on: the drain is not allowed to have earned its result with a reconnect.
    assert_eq!(
        binp.conns(),
        conns,
        "the engine re-dialled while the lifted link finished the event: {conns} dump connection(s) \
         before the fault, {} by the end of the drain",
        binp.conns(),
    );
    assert_all_keys(
        &mock,
        9001,
        9001,
        "the fat row whose figures moved mid-transaction",
    );
    sp.stop();
}

/// #330, the other half: the instance-lock question the tick asks inside an open transaction is
/// what makes a TAKEOVER fatal at once, instead of at the end of whatever event is arriving.
///
/// Same fat event over the same slow link, so the reader sits inside one transaction for ~32 s.
/// Mid-transfer the seed takes the instance lock away from the child: it stalls the CONTROL role
/// (so the child can neither ask nor reconnect — reconnecting is exactly how a node re-takes a lock
/// that fell, and an un-stalled seed would lose the race it exists to win), `KILL`s the session the
/// server names as the holder (`IS_USED_LOCK`, this suite's own child's session), takes the lock on
/// a session of its own, and un-stalls. The child's next lock question — which `origin/main` does
/// not ask while `in_txn` — is the one that answers `IS_USED_LOCK(...) = CONNECTION_ID()` with 0,
/// and the run ends there.
///
/// Properties, each with the assertion that says it:
/// * the premise is proved, not assumed: the proxy had delivered over 128 KiB of the event (the
///   child is inside the transaction, which begins with events small enough to have arrived), the
///   holder the server named was the child's own session, and the seed's own `GET_LOCK` answered 1;
/// * the death is the PRODUCT's fatal path, not the harness's: exit code 1 with no signal, the child
///   never killed by this process ([`Lazy::wait_fatal`]), and the line names the instance lock of
///   THIS schema (`lock::name`), so no other test's lock can satisfy it;
/// * it is mid-transfer that it died — the proxy's byte counter is still short of the whole event by
///   more than its last 128 KiB at the moment the child is gone. That single number is what
///   `origin/main` cannot produce: with no tick inside a transaction it notices the stolen lock only
///   when the round ends, i.e. after the event has been read to the last byte;
/// * the dump connection was never re-dialled for the wrong reason (`conns()` grew by at most the
///   one reconnect the heal path owes) and the key was never delivered — the child died with the
///   transaction unread, which is what "at once" means here. Hence no declared phase: the sampler
///   checks the invariants of a run that ends well, and this run is meant to die.
///
/// Mutation probe, recorded in the PR body: with `tick_inside_txn` removed this seed fails the third
/// property — the child lives to the end of the transfer (~32 s, the whole event delivered) before
/// it notices the lock and dies.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_lock_takeover_midway_through_an_event_is_fatal_at_once() {
    let root = need_db!();
    let db = Db::fresh(&root, "chaos_lockmid").await;
    chaos_shop(&db).await;
    db.exec("CREATE TABLE parcels (id INT PRIMARY KEY, payload MEDIUMBLOB)")
        .await;
    let log = FaultLog::new();
    let mock = Mock::start().await;
    mock.set_fault_log(log.clone());
    mock.tag("lockmid-hook");
    let host = server_addr(&root);
    let mainp = FaultProxy::start(&host, "main", Some(log.clone())).await;
    let binp = FaultProxy::start(&host, "binlog", Some(log.clone())).await;
    let qp = FaultProxy::start(&host, "query", Some(log.clone())).await;
    db.target("hook", "http", &mock.url(), None, "{}").await;
    join_rule(&db, "p", "hook", "parcels").await;
    let (dsn_main, dsn_bin, dsn_q) = (
        via(&root, mainp.addr(), &db.schema),
        via(&root, binp.addr(), &db.schema),
        via(&root, qp.addr(), &db.schema),
    );
    let name = "a_lock_takeover_midway_through_an_event_is_fatal_at_once";
    // On the lane before the child's dump connection opens: the same throttled link, and the death
    // is proved mid-transfer by this proxy's byte counter, which cannot tell whose bytes they were
    // (see [`BINLOG_LANE`], #333).
    let _lane = binlog_lane("a_lock_takeover_midway_through_an_event_is_fatal_at_once").await;
    let mut lazy = Lazy::start(
        name,
        &db,
        &proxy_env(&dsn_main, &dsn_bin, &dsn_q),
        Some(log.clone()),
    );
    ready_or_skip!(lazy, 60);
    let sp = Sampler::start(&db, log.clone());
    sp.add_proxy(&mainp);
    sp.add_proxy(&binp);
    sp.add_proxy(&qp);
    sp.add_log(&lazy.log_path);

    // Known-good before the fault: the rule fires, so the takeover below is the only reason a key
    // could go undelivered.
    fat_parcels(&db, 1, 5, 512).await;
    let cp1 = binlog_end(&db).await;
    db.tick().await;
    sp.add_phase(
        "p",
        "small rows, unthrottled",
        cp1.clone(),
        keyset(1, 5),
        &mock,
    );
    drain(&sp, &lazy, &db, "p", cp1.clone(), 60).await;

    let lock = lazy_wire_fire::lock::name(&db.schema, &format!("chaos_{name}"));
    // The premise, waited for rather than read once: the child takes this lock at start and keeps it
    // on its control session, so the server names a holder — but between a heal's reconnect and the
    // take that follows it `IS_USED_LOCK` answers NULL for a moment, and that moment is no reason for
    // the seed to give up. Nothing but this child's own session can hold a lock named for this
    // schema and instance, so whoever the server names IS the child.
    wait_for(
        Duration::from_secs(30),
        "the server to name the child's session as the instance lock's holder",
        || async { lock_holder(&db, &lock).await.map(|_| ()) },
    )
    .await;

    // The fault: the link goes slow and the fat row goes in, so the child is inside ONE transaction
    // for ~32 s; the takeover then happens with the event's rows still on the wire.
    binp.throttle_s2c(SLOW_LINK_BPS);
    assert_eq!(
        binp.stat().mode,
        "throttle",
        "the dump role is not throttled"
    );
    let delivered_before = binp.delivered_s2c();
    fat_parcels(&db, 7001, 7001, FAT_EVENT_BYTES).await;
    let in_txn_at = wait_for(
        2 * SILENCE_FLOOR,
        "128 KiB of the fat event to reach the child (one transaction, half read)",
        || async { (binp.delivered_s2c() - delivered_before >= 128 * 1024).then(Instant::now) },
    )
    .await;

    // Take the lock away, with the control role frozen so the child can neither ask a question nor
    // reconnect and re-take what fell.
    mainp.stall(true);
    // Read again UNDER the freeze, and kill what the server names there: the child can ask nothing
    // and connect nothing now, so its holder cannot move again, and a session that came and went
    // between the read above and the freeze is named here rather than killed stale there.
    let holder = wait_for(
        Duration::from_secs(30),
        "the frozen child to still hold the instance lock when the takeover comes",
        || async { lock_holder(&db, &lock).await },
    )
    .await;
    kill_conn(
        &db,
        holder.parse().expect("IS_USED_LOCK names a session id"),
    )
    .await;
    wait_for(
        Duration::from_secs(10),
        "the instance lock to be released with the child's session",
        || async { lock_holder(&db, &lock).await.is_none().then_some(()) },
    )
    .await;
    let mut admin = db.conn().await;
    let got: Option<Option<i64>> = admin
        .exec_first("SELECT GET_LOCK(?, 5)", (&lock,))
        .await
        .unwrap();
    assert_eq!(
        got.flatten(),
        Some(1),
        "the seed could not take the instance lock it just freed: the premise is broken, so the \
         death below could not be a takeover"
    );
    mainp.stall(false);

    // The death, and it is the product's own: exit code 1, no signal, this harness's teeth sheathed.
    let code = lazy
        .wait_fatal(
            90,
            "the fatal for an instance lock taken by another instance mid-transfer",
        )
        .await;
    let inflight = binp.delivered_s2c() - delivered_before;
    // Saturating, because the message below has to survive the case it exists to report: the
    // whole event delivered, and nothing left to subtract from it.
    let unread = (FAT_EVENT_BYTES as u64).saturating_sub(inflight);
    let died_after = in_txn_at.elapsed();
    mainp.heal();
    binp.heal();
    admin
        .exec_drop("DO RELEASE_LOCK(?)", (&lock,))
        .await
        .unwrap();
    quit(admin).await;
    sp.stop();

    assert_eq!(code, 1, "the fatal path exits 1 by design (src/main.rs)");
    let fatal = lazy
        .log_lines_matching("instance lock")
        .into_iter()
        .find(|l| l.contains(&lock))
        .unwrap_or_else(|| {
            panic!(
                "the child died without naming this schema's instance lock `{lock}`; the tail:\n{}",
                lazy.tail(25).join("\n")
            )
        });
    assert!(
        fatal.contains("taken by another instance") || fatal.contains("lost the instance lock"),
        "the line names the lock but not the loss of it (the two wordings `src/lock.rs` has for a \
         peer in this node's place): {fatal}"
    );
    assert!(
        inflight >= 128 * 1024 && inflight < FAT_EVENT_BYTES as u64 - 128 * 1024,
        "the child died with {} B of the {} B event still to arrive, {died_after:?} into a ~{} s \
         transfer: {} — the tick that asks the instance lock inside an open transaction is what \
         #330 added, and `origin/main` answers nothing until the round ends",
        unread,
        FAT_EVENT_BYTES,
        FAT_EVENT_BYTES as u64 / SLOW_LINK_BPS,
        if inflight >= FAT_EVENT_BYTES as u64 - 128 * 1024 {
            "the whole event was read first, so this died at the END of the transaction, not inside it"
        } else {
            "the transfer had not even really begun"
        },
    );
    eprintln!(
        "lock takeover mid-transfer: fatal {died_after:?} into the transfer, {} B of the event \
         still unread, exit {code}: {}",
        unread,
        fatal.chars().take(240).collect::<String>(),
    );
    drop(lazy);
}

/// A peer takes the instance lock while the engine is idle (the dump is down), and the run must end
/// with the product's own fatal — the lost-lock line and nothing delivered — rather than warn and
/// carry on. This is the idle-path counterpart of [`a_lock_takeover_midway_through_an_event_is_fatal_at_once`]:
/// that seed catches the theft inside an open transaction (via `tick_inside_txn`), this one catches it
/// in `housekeeping`, which the loop runs while it is NOT streaming.
///
/// The two paths matter separately because they are where the fix changed behaviour. `main`'s idle
/// wait treated a `housekeeping` error as a warning and continued (it keeps streaming, keeps the
/// reconnect ladder, keeps trying to re-take what a peer holds); the shared loop this fix introduced
/// propagates that error to `run`, so the node that has lost its lock to a peer dies at once instead
/// of running without it. The engine's own fatal is the witness: the child exits 1 on its own, and
/// `wait_fatal` — which panics if the child is merely still running at the deadline — is the assertion
/// that fails on `main` (a lost lock there is a warning, the ladder keeps the process alive, so the
/// fatal never arrives).
///
/// The theft is made to win, not to race: the dump role is refused so the engine has no stream and no
/// event to read (`binlog connect failed`: it is in the idle ladder, which is the state this seed is
/// about), the control plane is then frozen so the engine can neither ask a question nor reconnect and
/// re-take the lock that `KILL`ing its own control session is about to free (`IS_USED_LOCK` names that
/// session, so nothing else's lock can be involved), the freed lock is taken on a session of the
/// seed's own, and the control plane is un-frozen — the engine's next lock question then answers
/// `IS_USED_LOCK(...) = CONNECTION_ID()` with 0, the holder is a foreign session, and the run ends.
/// Every premise is read from the server (`lock_holder`, the seed's own `GET_LOCK` answering 1), so a
/// theft that never happened cannot let the fatal pass as a coincidence.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn p4_a_stolen_instance_lock_while_the_dump_is_down_is_fatal() {
    let root = need_db!();
    let db = Db::fresh(&root, "chaos_p4_locksteal").await;
    chaos_shop(&db).await;
    let log = FaultLog::new();
    let mock = Mock::start().await;
    mock.set_fault_log(log.clone());
    mock.tag("p4-locksteal");
    let host = server_addr(&root);
    let mainp = FaultProxy::start(&host, "main", Some(log.clone())).await;
    let binp = FaultProxy::start(&host, "binlog", Some(log.clone())).await;
    let qp = FaultProxy::start(&host, "query", Some(log.clone())).await;
    db.target("hook", "http", &mock.url(), None, "{}").await;
    join_rule(&db, "o", "hook", "orders").await;
    let (dsn_main, dsn_bin, dsn_q) = (
        via(&root, mainp.addr(), &db.schema),
        via(&root, binp.addr(), &db.schema),
        via(&root, qp.addr(), &db.schema),
    );
    let name = "p4_a_stolen_instance_lock_while_the_dump_is_down_is_fatal";
    let mut lazy = Lazy::start(
        name,
        &db,
        &proxy_env(&dsn_main, &dsn_bin, &dsn_q),
        Some(log.clone()),
    );
    ready_or_skip!(lazy, 60);
    let sp = Sampler::start(&db, log.clone());
    sp.add_proxy(&mainp);
    sp.add_proxy(&binp);
    sp.add_proxy(&qp);
    sp.add_log(&lazy.log_path);

    // Known-good first: the rule fires while the source is whole, so a lost key below is the theft's
    // doing and nothing else.
    bulk_orders(&db, 1, 30).await;
    let cp1 = binlog_end(&db).await;
    db.tick().await;
    sp.add_phase(
        "o",
        "phase 1 (source healthy)",
        cp1.clone(),
        keyset(1, 30),
        &mock,
    );
    drain(&sp, &lazy, &db, "o", cp1.clone(), 60).await;

    // The fault, in two stages. Stage one takes the DUMP down only — control and query stay live — so
    // the engine has no stream and sits in the reconnect ladder (`idle`, where housekeeping asks the
    // lock). `refuse` resets the established dump connection and RSTs the reconnect, so the ladder is
    // real and not a still-open socket.
    binp.refuse(true);
    log.add("the dump role refuses: the engine has no stream and idles in the reconnect ladder");
    wait_for(
        Duration::from_secs(60),
        "the child to say the dump connect is refused (it is idle in the ladder)",
        || async {
            lazy.log_text()
                .contains("binlog connect failed")
                .then_some(())
        },
    )
    .await;
    // Rows written during the outage: the dump is down so these cannot be read or fired, and the child
    // dies before the dump heals, so no key of this set may ever reach the hook.
    bulk_orders(&db, 31, 60).await;
    db.tick().await;

    // Stage two steals the lock. First prove the premise: the server names the child's own session as
    // the holder (nothing else can hold a lock named for this schema and instance).
    let lock = lazy_wire_fire::lock::name(&db.schema, &format!("chaos_{name}"));
    wait_for(
        Duration::from_secs(30),
        "the server to name the child's session as the instance lock's holder",
        || async { lock_holder(&db, &lock).await.map(|_| ()) },
    )
    .await;
    // Freeze the control plane so the engine can neither ask a question nor reconnect and re-take the
    // lock that killing its own control session is about to free — the takeover has to win, not race.
    mainp.stall(true);
    let holder = wait_for(
        Duration::from_secs(30),
        "the frozen child to still hold the instance lock when the theft comes",
        || async { lock_holder(&db, &lock).await },
    )
    .await;
    kill_conn(
        &db,
        holder.parse().expect("IS_USED_LOCK names a session id"),
    )
    .await;
    wait_for_instance_lock_free(&db, name).await;
    // Take the freed lock on a session of the seed's own (a direct connection, not the frozen proxy),
    // so the engine's next lock question finds a foreign holder and not its own closing session.
    let mut admin = db.conn().await;
    let got: Option<Option<i64>> = admin
        .exec_first("SELECT GET_LOCK(?, 5)", (&lock,))
        .await
        .unwrap();
    assert_eq!(
        got.flatten(),
        Some(1),
        "the seed could not take the instance lock it just freed: the premise is broken, so the \
         fatal below could not be a theft"
    );
    // Un-freeze: the engine reconnects its broken control session and re-asks for the lock; the answer
    // is a refusal whose holder is this foreign session, which is the proven-peer fatal.
    mainp.stall(false);

    // The death is the product's own: exit 1, no signal, never killed by this harness. On `main` this
    // is where the seed fails — the lost lock is only a warning there and the ladder keeps the process
    // alive, so `wait_fatal` stands until its deadline and panics with the child still running.
    let code = lazy
        .wait_fatal(
            90,
            "the fatal for an instance lock taken by a peer while the dump was down",
        )
        .await;
    let undelivered: Vec<u32> = (31..=60)
        .filter(|k| !mock.keys_received().contains(&k.to_string()))
        .collect();
    mainp.heal();
    binp.heal();
    admin
        .exec_drop("DO RELEASE_LOCK(?)", (&lock,))
        .await
        .unwrap();
    quit(admin).await;
    sp.stop();

    assert_eq!(code, 1, "the fatal path exits 1 by design (src/main.rs)");
    assert!(
        undelivered.len() == (60 - 31 + 1),
        "P4 stolen-lock idle: {} of the rows written during the outage still reached the hook after \
         the node lost its lock to a peer — a node without the instance lock must stop firing",
        (60 - 31 + 1) - undelivered.len()
    );
    let fatal = lazy
        .log_lines_matching("instance lock")
        .into_iter()
        .find(|l| l.contains(&lock))
        .unwrap_or_else(|| {
            panic!(
                "the child died without naming this schema's instance lock `{lock}`; the tail:\n{}",
                lazy.tail(25).join("\n")
            )
        });
    assert!(
        fatal.contains("taken by another instance") || fatal.contains("lost the instance lock"),
        "the line names the lock but not the loss of it (the two wordings `src/lock.rs` has for a \
         peer in this node's place): {fatal}"
    );
    eprintln!(
        "P4 stolen-lock idle: a peer took the instance lock while the dump was down; the engine \
         exited {code} on the fatal path naming `{lock}`, and none of the {} rows written during the \
         outage reached the hook",
        undelivered.len()
    );
    drop(lazy);
}

// -------------------------------------------------------------------- #332: the instruments
// -------------------------------------------------------------------- during a whole-source outage (the
// -------------------------------------------------------------------- commonest outage there is)

/// How long the source stays down: past the engine's own silence bound ([`SILENCE_FLOOR`], with
/// room for several status cadences on top of it) and short enough that the drain after the heal
/// fits its bound.
const OUTAGE: Duration = Duration::from_secs(30);

/// How long an operator waits for the next status figure when the loop has parked and the source
/// answers nothing: the bound of ONE turn of the parked loop, summed from the engine's own bounds.
///
/// #332 puts the figures at the TOP of a due turn, so the distance between two publishes is one
/// turn. The stop give-way took the dump handshake off the loop's critical path: the connect is now
/// waited on inside `drive_while`, which wakes on the status cadence and beats while it waits, so a
/// turn no longer burns `BINLOG_CONNECT_TIMEOUT` inline waiting on a source that accepts and answers
/// nothing. What one turn still owes is the control statement `housekeeping` asks of the frozen
/// plane — one `CONTROL_STATEMENT_TIMEOUT` (10 s) for a statement that gets no answer, and the
/// `CONTROL_RETRY_WAIT` (5 s) a refused turn can add — plus the status cadence the turn waits for and
/// the slack of a host running other people's containers. Measured on this branch, the first publish
/// after the gate parked landed 10.05 s after the park and the longest gap between two publishes was
/// 10.06 s on MySQL 8.4: five ~1 s status ticks, then one turn at the statement bound, over 108
/// publishes with no gap over the bound. Before the give-way the connect burned inline and those same
/// gaps measured 70.18 s on MariaDB and 69.2 s on MySQL — so this bound is the give-way's own
/// regression test: a loop that still blocks on the connect blows it. The value keeps the single
/// statement bound twice over (two statements may hand off inside one turn), plus the retry wait and
/// the host's slack.
const PARKED_TURN_BOUND: Duration = Duration::from_secs(10 + 10 + 5 + 5);

/// The rule's status row once it has stopped moving: three consecutive seconds of the same value,
/// or the bound with a panic that says what that means.
///
/// Both #332 seeds compare the row across a control outage, and "the moment the fault was armed"
/// is NOT a moment nothing legitimate can still change: a turn of the loop can already hold a
/// verified lock and be on its way to the write, and on a shared instance the neighbour schemas'
/// commits keep this rule's position advancing until the control plane is gone for good (the first
/// runs of these seeds failed there, at wait scale 3.4). So both seeds call this AFTER arming the
/// fault and AFTER the child's log says the control connection is down: what is left to settle is
/// one statement that was already on the wire, and a row that still moves after THAT is the finding
/// the seeds are looking for — a confirmation written to a server that is not answering.
async fn status_at_rest(
    db: &Db,
    rule: &str,
    bound: Duration,
) -> (String, u64, String, Option<String>) {
    let started = Instant::now();
    let mut last = db.status(rule).await.expect("the rule's status row");
    let mut quiet = 0u32;
    while quiet < 3 {
        sleep_ms(1_000).await;
        let now = db.status(rule).await.expect("the rule's status row");
        quiet = if now == last { quiet + 1 } else { 0 };
        last = now;
        assert!(
            started.elapsed() < bound,
            "the rule's status row was still moving {} s after the control connection was known \
             down: the engine is writing through a control plane that cannot answer ({last:?})",
            started.elapsed().as_secs(),
        );
    }
    last
}

/// #332: every status figure keeps moving while the SOURCE SERVER ITSELF is down.
///
/// #330 made the lag figure honest and #330 made the loop publish it inside an open transaction;
/// this is the case neither of them could reach, because the fault takes everything at once — the
/// seed refuses the dump, the control and the query ports together, which is what a source host
/// going away looks like from here. It is the commonest outage there is, and the one the loop
/// answered least: outside a transaction the figures went out only from `persist`, AFTER the
/// instance-lock question had answered, and the parked fire gate returned before it. The
/// connect-backoff waits call the same `housekeeping` (`Engine::idle`'s loop wakes on
/// `next_wakeup`), so on `main` the whole outage published nothing: `/status` and `/metrics` kept
/// the reading of the last round that ran, which for a source that was idle when it died is
/// `stream_lag_ms = 0` and `lazywf_binlog_lag_seconds = 0` — the one reading that says nothing is
/// wrong, from an instance that had not heard from the source in half a minute. The two
/// instruments that were never frozen are exactly the two that do not come from a save:
/// `lazywf_source_silence_seconds`, which ages at read time from the last answered round trip, and
/// `/livez`, which a task of its own beats.
///
/// Properties, each with the assertion that says it:
/// * the fault is real and not a mis-read: the child's own log says both `binlog connect failed`
///   and `control connection:` — the two connections #332 is about, both refused — the proxies
///   count the child's refused connections, and every probe of the hold reads the three roles
///   still armed `refuse`;
/// * the instruments move with the length of the outage: `stream_lag_ms` and
///   `lazywf_binlog_lag_seconds` reach the hold's length (bounded from below, so the frozen figure
///   of `main` fails, and from above, so a figure that read the epoch rather than the outage would
///   fail too), and `lazywf_source_silence_seconds` passes the watchdog's own floor;
/// * the process is alive and its instruments are not a lie: `/livez` answers 200 at every probe
///   and `/status` still names the rule;
/// * the outage costs no confirmation: the rule's status row does not move during the hold — a
///   publish is not a write, and nothing is confirmed to a server that is not there — while 100
///   orders committed *during* the outage wait for the heal;
/// * the heal is real: all 101 orders reach the hook, the rule's saved position moves past the
///   checkpoint of the phase written during the outage, and no key took a strike for the outage.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn o2_figures_keep_moving_while_the_source_is_down() {
    let root = need_db!();
    let db = Db::fresh(&root, "chaos_o2").await;
    chaos_shop(&db).await;
    let log = FaultLog::new();
    let mock = Mock::start().await;
    mock.set_fault_log(log.clone());
    mock.tag("o2-hook");
    let host = server_addr(&root);
    let mainp = FaultProxy::start(&host, "main", Some(log.clone())).await;
    let binp = FaultProxy::start(&host, "binlog", Some(log.clone())).await;
    let qp = FaultProxy::start(&host, "query", Some(log.clone())).await;
    db.target("hook", "http", &mock.url(), None, "{}").await;
    join_rule(&db, "o", "hook", "orders").await;
    let (dsn_main, dsn_bin, dsn_q) = (
        via(&root, mainp.addr(), &db.schema),
        via(&root, binp.addr(), &db.schema),
        via(&root, qp.addr(), &db.schema),
    );
    let metrics_addr = format!("127.0.0.1:{}", common::fault::free_port());
    let mut lazy = Lazy::start(
        "o2_figures_keep_moving_while_the_source_is_down",
        &db,
        &[
            ("LAZYWF_DSN", dsn_main.as_str()),
            ("LAZYWF_BINLOG_DSN", dsn_bin.as_str()),
            ("LAZYWF_QUERY_DSN", dsn_q.as_str()),
            ("LAZYWF_METRICS_ADDR", metrics_addr.as_str()),
        ],
        Some(log.clone()),
    );
    ready_or_skip!(lazy, 60);
    let sp = Sampler::start(&db, log.clone());
    sp.add_proxy(&mainp);
    sp.add_proxy(&binp);
    sp.add_proxy(&qp);
    sp.add_log(&lazy.log_path);

    // Phase 1 flows first, and the seed reads the instruments WHILE THE SOURCE IS THERE: what the
    // fault takes away is the reading this leaves behind, and an idle dump is exactly the case
    // where a frozen figure looks like a healthy one (`stream_lag_ms = 0` is true now).
    bulk_orders(&db, 1, 1).await;
    let cp1 = binlog_end(&db).await;
    db.tick().await;
    sp.add_phase(
        "o",
        "phase 1 (before the outage)",
        cp1.clone(),
        keyset(1, 1),
        &mock,
    );
    drain(&sp, &lazy, &db, "o", cp1.clone(), 60).await;
    wait_for(
        Duration::from_secs(20),
        "stream_lag_ms = 0 while the dump is live",
        || async { (lazy.status().await["stream_lag_ms"].as_u64() == Some(0)).then_some(()) },
    )
    .await;
    // The row must already hold the checkpoint of the phase `drain` just confirmed, BEFORE the
    // fault is armed. `drain` lands when the hook has the keys; the write that confirms the
    // position they came from rides the loop's next turn, up to one `LAZYWF_STATUS_MS` later, and
    // taking the reference inside that window — what this did first, on a host at wait scale 3.4
    // with 59% io stall — failed the "the row did not move during the outage" assertion below on a
    // write the engine owed before the fault existed. At or past `cp1` with the source idle the
    // engine owes no row at all (an idle instance writes nothing), so from here on every write is
    // one #332 says it must not make.
    wait_for(
        Duration::from_secs(30),
        "the rule's row confirms the checkpoint of phase 1",
        || async {
            let s = db.status("o").await.expect("the rule's status row");
            ((s.0.as_str(), s.1) >= (cp1.0.as_str(), cp1.1)).then_some(())
        },
    )
    .await;

    // The outage: the source host is gone, which from here is every role's port dead at once.
    // Phase 2 is written while it holds, so its confirmation is genuinely blocked.
    mainp.refuse(true);
    binp.refuse(true);
    qp.refuse(true);
    log.add("the source is down: dump, control and query all refuse");
    // The reference the "the outage costs no confirmation" assertion compares against is taken
    // here: the fault armed, the child's own log saying the control connection is gone, and the row
    // holding still for three seconds besides. Before that a turn can still be holding a lock it
    // verified a moment ago and be on its way to the write, and on a shared server the neighbour
    // schemas' commits keep this rule's position moving until the control plane is down for good.
    // The gate is NOT parked in this shape — a refused connect leaves the session that owns the
    // instance lock alone (see [`Engine::heal_control`]) — so what makes a write impossible here is
    // the rule #332 shares with it: `persist` speaks for a position only behind a `SELECT
    // IS_USED_LOCK` that ANSWERED, and in this outage nothing answers.
    wait_for(
        Duration::from_secs(60),
        "the child says the control connection is gone",
        || async {
            lazy.log_text()
                .contains("control connection:")
                .then_some(())
        },
    )
    .await;
    let saved_before = status_at_rest(&db, "o", deadline(Duration::from_secs(30))).await;
    bulk_orders(&db, 2, 101).await;
    let cp2 = binlog_end(&db).await;
    db.tick().await;
    sp.add_phase(
        "o",
        "phase 2 (written during the outage)",
        cp2.clone(),
        keyset(2, 101),
        &mock,
    );

    // The fault reached the child as an outage on both of the connections #332 is about: the
    // reader's dump connect is refused, and the control plane answers nothing so the heal path
    // says so. The engine's silence watchdog is NOT one of this seed's proofs, and its absence is
    // worth stating: that detector lives in the round loop's `select!`, and a refused connect never
    // gets a round at all — the reconnect ladder's `idle` owns the wait — so the ladder's own line
    // is the story of this shape (S2's stall, which holds a round open and deaf, is the shape the
    // watchdog answers for). What says the hold was an outage here is the silence gauge, which ages
    // from the last answered round trip at read time, and the proxies' refusal count.
    wait_for(
        Duration::from_secs(60),
        "the child's `binlog connect failed`",
        || async {
            lazy.log_text()
                .contains("binlog connect failed")
                .then_some(())
        },
    )
    .await;
    wait_for(
        Duration::from_secs(60),
        "the child's `control connection:` heal line",
        || async {
            lazy.log_text()
                .contains("control connection:")
                .then_some(())
        },
    )
    .await;

    // The hold, read at about the cadence the instance publishes at (`LAZYWF_STATUS_MS=200` in the
    // harness, so anything the loop published is visible here within a fifth of a second).
    let until = Instant::now() + OUTAGE;
    let (mut probes, mut refusals_max) = (0u32, 0u64);
    let (mut lag_ms_max, mut lag_secs_max, mut silence_max) = (0u64, 0f64, 0f64);
    while Instant::now() < until {
        let s = lazy.status().await;
        let m = lazy.metrics().await;
        lag_ms_max = lag_ms_max.max(s["stream_lag_ms"].as_u64().unwrap_or(0));
        lag_secs_max =
            lag_secs_max.max(metric_value(&m, "lazywf_binlog_lag_seconds").unwrap_or(0.0));
        silence_max =
            silence_max.max(metric_value(&m, "lazywf_source_silence_seconds").unwrap_or(0.0));
        assert!(
            s["rules"]["o"].is_object(),
            "/status no longer names the rule {probes} s into the outage: {s}"
        );
        assert!(
            lazy_wire_fire::health::probe(lazy.health, "/livez").await,
            "/livez stopped answering {probes} s into the outage: the loop is waiting on the dead \
             source instead of beating",
        );
        for p in [&mainp, &binp, &qp] {
            let st = p.stat();
            assert_eq!(
                st.mode, "refuse",
                "the fault leaked {probes} s into the hold (proxy {} is serving again)",
                st.label,
            );
        }
        // Counted inside the hold, not after it: the claim is that the child kept knocking on
        // three dead ports for the window, not that it knocked once when the fault was armed.
        refusals_max =
            refusals_max.max(mainp.stat().refusals + binp.stat().refusals + qp.stat().refusals);
        probes += 1;
        sleep_ms(1_000).await;
    }
    let refused = refusals_max;
    assert!(
        probes >= 20 && refused >= 3,
        "{probes} probes of a {OUTAGE:?} hold and {refused} refused connections at the proxies: \
         the outage did not stay armed for the whole window, so nothing below proves anything"
    );

    // The instruments moved with the length of the outage — bounded from below, because the figure
    // of `main` stands at the `0` an idle source leaves behind, and from above, because a figure
    // that fell back to the epoch instead of the last heartbeat would read absurd, not frozen.
    let low = (OUTAGE - Duration::from_secs(10)).as_millis() as u64;
    let high = (OUTAGE + Duration::from_secs(120)).as_millis() as u64;
    assert!(
        (low..high).contains(&lag_ms_max),
        "/status stream_lag_ms peaked at {lag_ms_max} ms during a {OUTAGE:?} outage of a source \
         that had been idle: expected between {low} and {high} ms — the frozen reading of a build \
         that publishes nothing while the control connection is down is 0",
    );
    assert!(
        (low as f64 / 1000.0..high as f64 / 1000.0).contains(&lag_secs_max),
        "lazywf_binlog_lag_seconds peaked at {lag_secs_max} during the same hold: expected \
         between {}/1000 and {}/1000",
        low,
        high,
    );
    assert!(
        silence_max >= SILENCE_FLOOR.as_secs() as f64,
        "lazywf_source_silence_seconds peaked at {silence_max} during a {OUTAGE:?} hold: the \
         gauge ages at read time from the last answered round trip, so this is not the figure \
         #332 froze — it is the proof the hold was an outage"
    );

    // A publish is not a write: while the source was down the instance confirmed nothing, because
    // there was no server to confirm it to.
    let saved_during = db.status("o").await.expect("the rule's status row");
    assert_eq!(
        saved_during, saved_before,
        "the rule's status row moved during the outage: {:?} -> {:?}",
        saved_before, saved_during,
    );

    // The heal is real: the phase written during the outage is delivered, and its position is
    // confirmed only now.
    mainp.heal();
    binp.heal();
    qp.heal();
    log.add("the source is back");
    drain(&sp, &lazy, &db, "o", cp2.clone(), 75).await;
    sp.check();
    assert_all_keys(&mock, 1, 101, "#332 whole-source outage");
    assert_no_undelivered(&lazy);
    // And the instrument that lied has to tell the truth again: the head proof comes back with the
    // reconnect, so `stream_lag_ms` returning to 0 is the assertion that says the heal was real
    // rather than the lag merely aging.
    wait_for(
        Duration::from_secs(30),
        "stream_lag_ms back to 0 after the heal",
        || async {
            let s = lazy.status().await;
            (s["stream_lag_ms"].as_u64() == Some(0) && s["streaming"].as_bool() == Some(true))
                .then_some(())
        },
    )
    .await;
    let saved_after = db.status("o").await.expect("the rule's status row");
    assert!(
        (saved_after.0.as_str(), saved_after.1) >= (cp2.0.as_str(), cp2.1),
        "the rule's saved position after the heal is {}:{}, below the checkpoint {}:{} of the \
         phase the outage held back",
        saved_after.0,
        saved_after.1,
        cp2.0,
        cp2.1,
    );
    eprintln!(
        "#332: {probes} probes of a {OUTAGE:?} outage — peak stream_lag_ms={lag_ms_max}, peak \
         lazywf_binlog_lag_seconds={lag_secs_max}, peak lazywf_source_silence_seconds={silence_max}, \
         {refused} refused connections at the proxies; the row moved only after the heal ({})",
        saved_after.0,
    );
    drop(lazy);
}

/// #332, the harder shape of the same outage: the source server **accepts and answers nothing**.
///
/// `o2_...` above refuses every connect, which the engine feels as an error and answers with its
/// reconnect ladder. This seed holds all three roles the way S2 holds the dump — accepted, relayed
/// nowhere in either direction — so there is no error anywhere: the dump connection goes deaf and
/// dies of silence, and every control statement the loop asks (the heal's connect, `IS_USED_LOCK`,
/// the config poll, the source clock question) burns its own bound and comes back with a timeout.
/// That is the shape that turns #332 from "the tick was gated on the wrong thing" into a question
/// about the loop itself: between two statements that each take 10 s, and across a dump handshake the
/// loop now waits on in `drive_while` (which beats while it waits) rather than inline, does the
/// instrument still move?
///
/// It does, and the seed says by how much rather than pretending it is instant. What a publish is
/// delayed by is one turn of the loop, whose worst case is the sum of the bounds that turn can wait
/// on; the seed records the instant every published figure changed and measures from the moment the
/// child's own log says the control connection is gone — the gap before that is the first statements
/// burning their bounds, a different fact from the gaps after it, which are one per turn of the
/// parked loop, and a loop that never publishes again is a third.
///
/// Properties, each with the assertion that says it:
/// * the fault is real at the wire: all three proxies read `stall` at every probe, the dump proxy
///   handed the child no server bytes for the hold (S2's proof), the child's log says
///   `no binlog event or heartbeat`, and the control statements time out on their bounds
///   (`control connection:`);
/// * the instruments move: `stream_lag_ms` and `lazywf_binlog_lag_seconds` reach at least a minute
///   of a source that has not answered for the hold, the published value changes at least three times
///   over the hold, and both the first change AFTER the gate parked and every later gap fit
///   [`PARKED_TURN_BOUND`] — one turn of this hold, bounded by the control statement it waits on now
///   that the connect no longer blocks the loop (measured 10.05 s after the park, longest gap 10.06 s
///   on MySQL 8.4; the pre-give-way loop that blocked on the connect measured ~70 s) — bounded, where
///   `origin/main` freezes at the pre-hold reading;
/// * the child is alive and its instruments readable throughout: `/status` answers at every probe,
///   and `/livez` answers 200 on all but the probe that lands on the edge of a hang — the beat
///   cannot run inside the dump handshake the loop awaits inline, and the seed counts what it
///   tolerated rather than pretending it saw none;
/// * nothing is confirmed to a server that is not answering: the rule's status row does not move;
/// * the heal is real: the 100 orders committed during the hold reach the hook, the saved position
///   moves past their checkpoint, `stream_lag_ms` returns to 0, and no key took a strike.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn o3_figures_move_on_a_source_that_never_answers() {
    let root = need_db!();
    let db = Db::fresh(&root, "chaos_o3").await;
    chaos_shop(&db).await;
    let log = FaultLog::new();
    let mock = Mock::start().await;
    mock.set_fault_log(log.clone());
    mock.tag("o3-hook");
    let host = server_addr(&root);
    let mainp = FaultProxy::start(&host, "main", Some(log.clone())).await;
    let binp = FaultProxy::start(&host, "binlog", Some(log.clone())).await;
    let qp = FaultProxy::start(&host, "query", Some(log.clone())).await;
    db.target("hook", "http", &mock.url(), None, "{}").await;
    join_rule(&db, "o", "hook", "orders").await;
    let (dsn_main, dsn_bin, dsn_q) = (
        via(&root, mainp.addr(), &db.schema),
        via(&root, binp.addr(), &db.schema),
        via(&root, qp.addr(), &db.schema),
    );
    let metrics_addr = format!("127.0.0.1:{}", common::fault::free_port());
    let mut lazy = Lazy::start(
        "o3_figures_move_on_a_source_that_never_answers",
        &db,
        &[
            ("LAZYWF_DSN", dsn_main.as_str()),
            ("LAZYWF_BINLOG_DSN", dsn_bin.as_str()),
            ("LAZYWF_QUERY_DSN", dsn_q.as_str()),
            ("LAZYWF_METRICS_ADDR", metrics_addr.as_str()),
        ],
        Some(log.clone()),
    );
    ready_or_skip!(lazy, 60);
    let sp = Sampler::start(&db, log.clone());
    sp.add_proxy(&mainp);
    sp.add_proxy(&binp);
    sp.add_proxy(&qp);
    sp.add_log(&lazy.log_path);

    bulk_orders(&db, 1, 1).await;
    let cp1 = binlog_end(&db).await;
    db.tick().await;
    sp.add_phase(
        "o",
        "phase 1 (before the hold)",
        cp1.clone(),
        keyset(1, 1),
        &mock,
    );
    drain(&sp, &lazy, &db, "o", cp1.clone(), 60).await;
    wait_for(
        Duration::from_secs(20),
        "stream_lag_ms = 0 while the dump is live",
        || async { (lazy.status().await["stream_lag_ms"].as_u64() == Some(0)).then_some(()) },
    )
    .await;
    // The row must hold phase 1's checkpoint before the hold is armed, for the reason `o2_...`
    // gives in full: `drain` lands with the hook, the write that confirms the position rides the
    // loop's next turn, and a reference taken in between fails on a write the engine owed before
    // the fault existed. At or past `cp1` with the source idle, it owes no row at all.
    wait_for(
        Duration::from_secs(30),
        "the rule's row confirms the checkpoint of phase 1",
        || async {
            let s = db.status("o").await.expect("the rule's status row");
            ((s.0.as_str(), s.1) >= (cp1.0.as_str(), cp1.1)).then_some(())
        },
    )
    .await;

    // The hold: three ports that answer nothing, in either direction. Phase 2 is written inside it.
    mainp.stall(true);
    binp.stall(true);
    qp.stall(true);
    let armed_at = Instant::now();
    log.add("the source accepts and answers nothing: all three roles held");
    bulk_orders(&db, 2, 101).await;
    let cp2 = binlog_end(&db).await;
    db.tick().await;
    // Taken a round trip after arming, as S2 takes its reference: bytes the proxy had already
    // handed over a moment before the hold became real are still on their way, and the engine's
    // pipeline does not freeze because the wire did. What is pinned is the proxy's own counter,
    // which counts only what the child was allowed to see.
    let dump_delivered_at_arm = binp.delivered_s2c();
    sp.add_phase(
        "o",
        "phase 2 (written during the hold)",
        cp2.clone(),
        keyset(2, 101),
        &mock,
    );

    // The reference the "nothing is confirmed to a server that is not answering" assertion compares
    // against, taken the way `o2_...` takes it and for the reasons it gives: after the hold is
    // armed, after the child's log says the control connection is gone, and after the row has held
    // still for three seconds. This shape DOES park the gate — a held statement times out,
    // `ctl_note` says so once and sets `control_stalled` — so from here the tick asks no SQL at all
    // and a row that moved would be a publish that counted as a write. `parked_at` is also where
    // the publish cadence is measured FROM: the gap before it (arming to the first publish, with
    // the gate still open and the first statements burning their bounds) is one sentence in the
    // docs and the gaps after it, one per turn of the parked loop, are another.
    wait_for(
        Duration::from_secs(120),
        "the child says the control connection is gone",
        || async {
            lazy.log_text()
                .contains("control connection:")
                .then_some(())
        },
    )
    .await;
    let parked_at = Instant::now();
    let saved_before = status_at_rest(&db, "o", deadline(Duration::from_secs(60))).await;

    // The hold, probed. A publish is noticed the only way an outside probe can: the published
    // figure is the age of the last thing the reader saw, so it MOVES when somebody publishes and
    // stands still otherwise. The instants it changed are the publishes.
    let hold = Duration::from_secs(150);
    let mut published_at: Vec<Instant> = Vec::new();
    // The reading the hold has to move away from, read as the hold opens: seeding this at `None`
    // would make the first probe of the loop look like a publish that never happened.
    let mut last_seen = Some(lazy.status().await["stream_lag_ms"].as_u64().unwrap_or(0));
    let mut probes = 0u32;
    let mut livez_bad = 0u32;
    let mut lag_ms_max = 0u64;
    let mut lag_secs_max = 0f64;
    while armed_at.elapsed() < hold {
        let s = lazy.status().await;
        let m = lazy.metrics().await;
        let lag = s["stream_lag_ms"].as_u64().unwrap_or(0);
        lag_ms_max = lag_ms_max.max(lag);
        lag_secs_max =
            lag_secs_max.max(metric_value(&m, "lazywf_binlog_lag_seconds").unwrap_or(0.0));
        if last_seen != Some(lag) {
            published_at.push(Instant::now());
            last_seen = Some(lag);
        }
        if !lazy_wire_fire::health::probe(lazy.health, "/livez").await {
            livez_bad += 1;
        }
        for p in [&mainp, &binp, &qp] {
            let st = p.stat();
            assert_eq!(
                st.mode, "stall",
                "the hold leaked {probes} s in (proxy {} is serving again)",
                st.label,
            );
        }
        probes += 1;
        sleep_ms(1_000).await;
    }
    let gaps: Vec<Duration> = published_at
        .windows(2)
        .map(|w| w[1].saturating_duration_since(w[0]))
        .collect();
    let first_gap = published_at
        .first()
        .map(|at| at.saturating_duration_since(armed_at))
        .unwrap_or(hold);
    // The first publish AFTER the gate parked: the cadence of a parked loop, measured from the
    // state the outage leaves the engine in rather than from the instant the wire went dead (the
    // gap before the park is the first statements burning their bounds, which is a different
    // number and a different sentence in the docs).
    let first_after_park = published_at
        .iter()
        .find(|at| **at >= parked_at)
        .map(|at| at.saturating_duration_since(parked_at))
        .unwrap_or(hold);
    let later_gap = gaps.iter().copied().max().unwrap_or(Duration::ZERO);
    assert_eq!(
        binp.delivered_s2c(),
        dump_delivered_at_arm,
        "the dump proxy handed the child {} more server bytes while held: the reader was never \
         deaf, so nothing below measured a source that answers nothing",
        binp.delivered_s2c() - dump_delivered_at_arm,
    );
    let txt = lazy.log_text();
    assert!(
        txt.contains("no binlog event or heartbeat"),
        "the child never called the dump silent, so this was not the hold it claims: the reader \
         was still being answered"
    );
    assert!(
        txt.contains("control connection:") && txt.contains("binlog connect failed"),
        "neither the control statements nor the reconnect ladder said anything: the held ports \
         reached the child as nothing at all"
    );
    // `/livez` may miss probes and nothing more. The beat cannot run inside a statement the loop
    // awaits inline, and a hung control role parked behind a `CONTROL_RETRY_WAIT` cycle can starve
    // the beat's own 60 s floor — that is E1's finding, and it holds for this shape too, so the
    // budget is a share of the window rather than a clean sheet (the CPU and log-line ratios below
    // are where a stopped loop actually shows up). A loop that has PARKED with no cadence at all
    // misses every probe from the floor onwards.
    assert!(
        livez_bad <= probes / 10,
        "/livez read 503 on {livez_bad} of {probes} probes: the loop stopped beating for more than \
         a tenth of the stall, which is longer than the bounded waits of a turn (the statements it \
         awaits inline) and looks like a parked loop with nothing to wake for",
    );
    // The instruments moved, and moved by a bound rather than by luck: one publish per turn of the
    // loop. Since the stop give-way the dump handshake no longer blocks a turn — the connect is waited
    // on in `drive_while`, which wakes and beats on the status cadence — so a turn of THIS hold is
    // bounded by the control statement `housekeeping` asks of the frozen plane (its
    // `CONTROL_STATEMENT_TIMEOUT`) plus the status cadence the turn waits for. Under #332's rule the
    // figures go out at the TOP of every due turn, so the gap between two publishes is one turn:
    // bounded by that statement bound, and NOT frozen. The seed prints the measured gaps for the
    // report; the assertions say the reading is bounded.
    assert!(
        published_at.len() >= 3,
        "the published figure changed {} times in {} s of a source that answers nothing (first \
         change {first_gap:?} in, gaps {gaps:?}): the instruments stood still",
        published_at.len(),
        hold.as_secs(),
    );
    assert!(
        first_after_park <= PARKED_TURN_BOUND,
        "the first publish after the gate parked came {first_after_park:?} after the park (the \
         hold's first publish was {first_gap:?} after arming, gaps {gaps:?}): that is more than one \
         turn of this hold, so the loop is parked somewhere with no bound rather than publishing at \
         the top of each due turn",
    );
    assert!(
        later_gap <= PARKED_TURN_BOUND,
        "the longest gap between two publishes was {later_gap:?} (gaps {gaps:?}): more than one \
         turn of this hold (the inline connect bound plus the statement bounds after it), so the \
         loop is not publishing once per turn — it is parked somewhere with no bound",
    );
    // A minute of age, out of a hold of two and a half: the frozen reading of a build that publishes
    // nothing is the `0` an idle source leaves behind (`origin/main` peaks here at 0, which is the red
    // this seed was written to show), and a turn of this hold is bounded by the control statement it
    // waits on, so the age an outside probe can see is measured from the last publish.
    let low = Duration::from_secs(60).as_millis() as u64;
    assert!(
        lag_ms_max >= low,
        "/status stream_lag_ms peaked at {lag_ms_max} ms over a {} s hold (expected at least \
         {low} ms): the frozen reading of a build that publishes nothing is 0",
        hold.as_secs(),
    );
    assert!(
        lag_secs_max >= low as f64 / 1000.0,
        "lazywf_binlog_lag_seconds peaked at {lag_secs_max} over the same hold",
    );
    let saved_during = db.status("o").await.expect("the rule's status row");
    assert_eq!(
        saved_during, saved_before,
        "the rule's status row moved while the control plane answered nothing: {:?} -> {:?}",
        saved_before, saved_during,
    );
    eprintln!(
        "#332 stalled source: {probes} probes of a {} s hold, {} publishes, first gap \
         {first_gap:?}, first after the park {first_after_park:?}, longest gap {later_gap:?} \
         against a turn bound of {PARKED_TURN_BOUND:?}, gaps {gaps:?}, peak \
         stream_lag_ms={lag_ms_max}, peak \
         lazywf_binlog_lag_seconds={lag_secs_max}, /livez {} of {probes} answered 200",
        hold.as_secs(),
        published_at.len(),
        probes - livez_bad,
    );

    // The heal: the held ports answer again and everything the hold held back arrives.
    mainp.heal();
    binp.heal();
    qp.heal();
    log.add("the source answers again");
    drain(&sp, &lazy, &db, "o", cp2.clone(), 150).await;
    sp.check();
    assert_all_keys(&mock, 1, 101, "#332 stalled source");
    assert_no_undelivered(&lazy);
    wait_for(
        Duration::from_secs(30),
        "stream_lag_ms back to 0 after the heal",
        || async {
            let s = lazy.status().await;
            (s["stream_lag_ms"].as_u64() == Some(0) && s["streaming"].as_bool() == Some(true))
                .then_some(())
        },
    )
    .await;
    let saved_after = db.status("o").await.expect("the rule's status row");
    assert!(
        (saved_after.0.as_str(), saved_after.1) >= (cp2.0.as_str(), cp2.1),
        "the rule's saved position after the heal is {}:{}, below the checkpoint {}:{} of the \
         phase the hold kept back",
        saved_after.0,
        saved_after.1,
        cp2.0,
        cp2.1,
    );
    drop(lazy);
}

/// #332, the shape the third spin lived in: the control role hangs and the dump keeps talking.
///
/// `o2_...` and `o3_...` take the source host away, the commonest outage there is. This is the
/// outage the loop's wake question was most wrong about, and the only one where the parked branch
/// runs alone: the dump role stays live (E1's shape — only `mainp` is held), so the reader keeps
/// receiving, `in_txn` stays false and `housekeeping` is the half of the turn that runs; the control
/// role accepts and answers nothing, so every statement the tick asks burns its own bound,
/// `ctl_note` says so once and sets `control_stalled`, and the fire gate parks. The loop is then left
/// with exactly the cadences [`next_tick_wake`] names — and under the previous head the config poll
/// had fallen due behind the parked return and could never move again, so the loop woke on its 5 ms
/// floor for the whole stall. The unit test counts those turns; a live run is the only way to ask
/// the question that matters to an operator: did the instruments keep moving, and did the endpoint
/// keep answering, while the loop sat in that state?
///
/// The cadences are left at their defaults (E1 drives them to a heartbeat to catch a statement
/// inline; this seed measures the cadence the operator gets, so nothing here shortens
/// `LAZYWF_STATUS_MS`).
///
/// Properties, each with the assertion that says it:
/// * the fault is real, and it is ONLY the control role: the main and query proxies read `stall` at
///   every probe, the dump proxy reads `live` and its own delivered counter ADVANCED during the
///   stall — the reader was fed the whole time, which is what separates this from `o3_...`;
/// * the child says so: its log carries `treating it as a broken control connection` (the stall's
///   own line, the one that parks the gate);
/// * the instruments moved with the gate parked: the rule's `pending_keys` pass the size of the
///   phase written during the hold — the backlog a parked gate cannot deliver, and the figure an
///   outage is measured by (the frozen reading of a build that publishes nothing is the `0` of the
///   last live moment) — and the published reading (the per-rule age, the backlog and the event
///   count together, all three written by `publish_figures` and nothing else) changed at least six
///   times with no gap over the scaled 30 s publish bound: one status cadence plus the statement
///   bounds of a turn, with slack. The two instance lag figures are printed and not gated, because
///   the dump is live here and an honest age really is small;
/// * the endpoint kept the promise it actually makes: every probe of `/livez` answered, every probe
///   that did not read 200 answered with the beat's own sentence (`main loop stalled for Ns`), and
///   no probe went unanswered. "200 always" is not the product's promise; "200 while the loop beats
///   within [`Health`'s stall limit](lazy_wire_fire::health)" is, and the body is how a seed tells
///   the two apart;
/// * nothing was confirmed or fired on a control plane that cannot answer: the rule's status row did
///   not move (its reference taken at rest, as `o2_...` explains) and the hook saw no request at all
///   between arming and the heal — #332 publishes the backlog, it does not clear it;
/// * the heal is real: the phase written during the stall reaches the hook, the saved position moves
///   past its checkpoint, `stream_lag_ms` returns to 0 and no key took a strike.
///
/// Printed, never asserted: the child's CPU seconds per wall second inside the parked window. A loop
/// beating a 5 ms floor makes 200 short turns a second — a fraction of a core — so this line
/// colours the finding and does not carry it; the turn count that does is in `status_tick_tests`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn q3_figures_move_while_the_control_role_hangs() {
    let root = need_db!();
    let db = Db::fresh(&root, "chaos_q3").await;
    chaos_shop(&db).await;
    let log = FaultLog::new();
    let mock = Mock::start().await;
    mock.set_fault_log(log.clone());
    mock.tag("q3-hook");
    let host = server_addr(&root);
    let mainp = FaultProxy::start(&host, "main", Some(log.clone())).await;
    let binp = FaultProxy::start(&host, "binlog", Some(log.clone())).await;
    let qp = FaultProxy::start(&host, "query", Some(log.clone())).await;
    db.target("hook", "http", &mock.url(), None, "{}").await;
    join_rule(&db, "o", "hook", "orders").await;
    let (dsn_main, dsn_bin, dsn_q) = (
        via(&root, mainp.addr(), &db.schema),
        via(&root, binp.addr(), &db.schema),
        via(&root, qp.addr(), &db.schema),
    );
    let metrics_addr = format!("127.0.0.1:{}", common::fault::free_port());
    let mut lazy = Lazy::start(
        "q3_figures_move_while_the_control_role_hangs",
        &db,
        &[
            ("LAZYWF_DSN", dsn_main.as_str()),
            ("LAZYWF_BINLOG_DSN", dsn_bin.as_str()),
            ("LAZYWF_QUERY_DSN", dsn_q.as_str()),
            ("LAZYWF_METRICS_ADDR", metrics_addr.as_str()),
        ],
        Some(log.clone()),
    );
    ready_or_skip!(lazy, 60);
    let sp = Sampler::start(&db, log.clone());
    sp.add_proxy(&mainp);
    sp.add_proxy(&binp);
    sp.add_proxy(&qp);
    sp.add_log(&lazy.log_path);

    // Phase 1 flows with everything live, so every reading below has a live value to move FROM.
    bulk_orders(&db, 1, 1).await;
    let cp1 = binlog_end(&db).await;
    db.tick().await;
    sp.add_phase(
        "o",
        "phase 1 (before the stall)",
        cp1.clone(),
        keyset(1, 1),
        &mock,
    );
    drain(&sp, &lazy, &db, "o", cp1.clone(), 60).await;
    wait_for(
        Duration::from_secs(20),
        "stream_lag_ms = 0 while the dump is live",
        || async { (lazy.status().await["stream_lag_ms"].as_u64() == Some(0)).then_some(()) },
    )
    .await;
    wait_for(
        Duration::from_secs(30),
        "the rule's row confirms the checkpoint of phase 1",
        || async {
            let s = db.status("o").await.expect("the rule's status row");
            ((s.0.as_str(), s.1) >= (cp1.0.as_str(), cp1.1)).then_some(())
        },
    )
    .await;

    // The fault: E1's shape. The control role is held and the dump is not.
    mainp.stall(true);
    qp.stall(true);
    let armed_at = Instant::now();
    let dump_at_arm = binp.delivered_s2c();
    let cpu_at_arm = lazy.cpu_seconds();
    log.add("control and query roles held, the dump live: the parked branch runs alone");
    bulk_orders(&db, 2, 101).await;
    let cp2 = binlog_end(&db).await;
    db.tick().await;
    sp.add_phase(
        "o",
        "phase 2 (written during the stall)",
        cp2.clone(),
        keyset(2, 101),
        &mock,
    );
    // The reference, at rest and after the child has said the control plane is gone: `o2_...` gives
    // the reason in full (a turn can already hold a verified lock, and on a shared instance the
    // neighbour schemas' commits keep this position moving until the control plane is down).
    wait_for(
        Duration::from_secs(120),
        "the child says the control connection is gone",
        || async {
            lazy.log_text()
                .contains("control connection:")
                .then_some(())
        },
    )
    .await;
    let parked_at = Instant::now();
    let saved_before = status_at_rest(&db, "o", deadline(Duration::from_secs(60))).await;

    // The stall, probed. A publish is noticed the only way an outside probe can: `/status`'s
    // per-rule reading — the age of its pending marks, the keys buffered behind the gate, the
    // events counted — is written by `publish_figures` and by nothing else. The per-rule age keeps
    // changing while the gate holds keys even though the dump is LIVE and the instance reader's
    // age stays small; the backlog and event count remain part of the reading so a frozen status
    // document cannot pass as a new publish.
    let stall_base = Duration::from_secs(90);
    let stall = deadline(stall_base);
    let publish_base = Duration::from_secs(30);
    let publish_bound = deadline(publish_base);
    let mut published_at: Vec<Instant> = Vec::new();
    let reading = |v: &serde_json::Value| {
        (
            v["rules"]["o"]["lag_ms"].as_u64().unwrap_or(0),
            v["rules"]["o"]["pending_keys"].as_u64().unwrap_or(0),
            v["rules"]["o"]["events"].as_u64().unwrap_or(0),
        )
    };
    let mut last_seen = Some(reading(&lazy.status().await));
    let mut probes = 0u32;
    let mut not_ok: Vec<(u16, String)> = Vec::new();
    let mut lag_ms_max = 0u64;
    let mut lag_secs_max = 0f64;
    let mut pending_max = 0u64;
    while parked_at.elapsed() < stall {
        let s = lazy.status().await;
        let m = lazy.metrics().await;
        let lag = s["stream_lag_ms"].as_u64().unwrap_or(0);
        lag_ms_max = lag_ms_max.max(lag);
        lag_secs_max =
            lag_secs_max.max(metric_value(&m, "lazywf_binlog_lag_seconds").unwrap_or(0.0));
        let pending = s["rules"]["o"]["pending_keys"]
            .as_u64()
            .or_else(|| metric_value(&m, "lazywf_pending_keys").map(|v| v as u64))
            .unwrap_or(0);
        pending_max = pending_max.max(pending);
        let now_reading = reading(&s);
        if last_seen != Some(now_reading) {
            published_at.push(Instant::now());
            last_seen = Some(now_reading);
        }
        let (code, body) = lazy.livez().await;
        if code != 200 {
            not_ok.push((code, body));
        }
        for (p, want) in [(&mainp, "stall"), (&qp, "stall"), (&binp, "live")] {
            let st = p.stat();
            assert_eq!(
                st.mode, want,
                "the fault leaked {probes} s into the hold (proxy {} reads {}, not {want})",
                st.label, st.mode,
            );
        }
        probes += 1;
        sleep_ms(1_000).await;
    }
    let healed_at = Instant::now();
    let gaps: Vec<Duration> = published_at
        .windows(2)
        .map(|w| w[1].saturating_duration_since(w[0]))
        .collect();
    let later_gap = gaps.iter().copied().max().unwrap_or(Duration::ZERO);
    let first_after_park = published_at
        .iter()
        .find(|at| **at >= parked_at)
        .map(|at| at.saturating_duration_since(parked_at))
        .unwrap_or(stall);
    let cpu_rate = (lazy.cpu_seconds() - cpu_at_arm)
        / healed_at.saturating_duration_since(armed_at).as_secs_f64();

    // The fault was real, and it was only the control role.
    assert!(
        binp.delivered_s2c() > dump_at_arm,
        "the dump proxy handed the child nothing for the {} s of the stall: the reader was deaf too, \
         so this seed measured `o3_...` and not a live dump with a hung control role",
        stall.as_secs(),
    );
    let txt = lazy.log_text();
    assert!(
        txt.contains("treating it as a broken control connection"),
        "no control statement ever timed out, so the fire gate never parked and the parked branch \
         this seed is about never ran: the held port reached the child as nothing at all"
    );
    // The instrument a parked publish used to freeze, and the one nothing else in this shape can
    // move: 100 orders were committed during the stall and the gate held their flushes back, so the
    // truth is 100, and the frozen reading of a build that publishes nothing is the `0` of the last
    // live moment. The two lag figures are PRINTED and not gated: the dump is live here, so an
    // honest `stream_lag_ms` really is small — that is the difference from `o3_...`, where the same
    // figure had to reach 230 s — and the proof the reader was fed is the dump proxy's own byte
    // counter, which does not depend on what the engine chose to publish.
    assert!(
        pending_max >= 100,
        "the rule's pending_keys peaked at {pending_max} while 100 orders sat buffered behind a \
         parked gate: the one figure an operator wants during an outage stood still",
    );
    assert!(
        published_at.len() >= 6,
        "the published figure changed {} times in {} s of a hung control role (first one after the \
         park {first_after_park:?}, gaps {gaps:?}): the instruments stood still",
        published_at.len(),
        stall.as_secs(),
    );
    // One turn of the parked loop here is the control statement `housekeeping` asks of the hung role
    // plus the heal's own connect to that role — two `CONTROL_STATEMENT_TIMEOUT`s, the retry wait, and
    // the status cadence. Measured on this branch the longest gap was 14.04 s and the first publish
    // after the park came 10.03 s in; the idle-box bound keeps that twice over. The observation
    // window starts at the park, and both it and this publish bound scale with host load; the 90 s
    // and 30 s values are the idle-box allowances.
    assert!(
        first_after_park <= publish_bound,
        "the first publish after the gate parked came {first_after_park:?} after the park: a parked \
         turn owes the figures at its top, so one status cadence plus one turn's statement bounds is \
         the most an operator should wait (scaled allowance {publish_bound:?}; an idle box allows \
         {publish_base:?}; gaps {gaps:?})",
    );
    assert!(
        later_gap <= publish_bound,
        "the longest gap between two publishes was {later_gap:?} (scaled allowance \
         {publish_bound:?}; an idle box allows {publish_base:?}; gaps {gaps:?}): more than one \
         status cadence plus the statement bounds of a turn, so the loop is parked somewhere with no \
         bound rather than publishing once per turn",
    );
    // The endpoint kept the promise it makes. Not "200 always": a loop that has been waiting on a
    // bounded statement for longer than the beat's limit SHOULD read 503 — what must never happen is
    // a 503 that is not the beat's own age, or an endpoint that stops answering.
    for (code, body) in &not_ok {
        assert!(
            body.contains("main loop stalled for"),
            "/livez answered {code} with {body:?} instead of the beat's own sentence; the promise is \
             200 while the loop beats within the stall limit, and anything else is a different \
             failure",
        );
    }
    // Nothing was confirmed to, or fired on, a control plane that cannot answer.
    let saved_during = db.status("o").await.expect("the rule's status row");
    assert_eq!(
        saved_during, saved_before,
        "the rule's status row moved while the control plane answered nothing: {:?} -> {:?}",
        saved_before, saved_during,
    );
    let fired_during: Vec<Instant> = mock
        .deliveries()
        .iter()
        .filter(|(at, _)| *at > armed_at && *at < healed_at)
        .map(|(at, _)| *at)
        .collect();
    assert!(
        fired_during.is_empty(),
        "the hook was called {} times during the stall ({:?}): a parked gate holds the flushes \
         back, and #332 publishes the backlog rather than delivering it",
        fired_during.len(),
        fired_during,
    );
    eprintln!(
        "#332 hung control role: {probes} probes of a {} s stall, {} publishes, first publish after \
         the park {first_after_park:?}, gaps {gaps:?}, peak stream_lag_ms={lag_ms_max}, peak \
         lazywf_binlog_lag_seconds={lag_secs_max}, peak pending_keys={pending_max}, /livez {}/{} \
         answered 200 ({} answered the beat's own stall sentence), the dump delivered {} bytes to \
         the child, the child burned {cpu_rate:.3} CPU s per wall s",
        stall.as_secs(),
        published_at.len(),
        probes as usize - not_ok.len(),
        probes,
        not_ok.len(),
        binp.delivered_s2c() - dump_at_arm,
    );

    // The heal: the held roles answer again and everything the stall held back arrives.
    mainp.heal();
    qp.heal();
    log.add("the control and query roles answer again");
    drain(&sp, &lazy, &db, "o", cp2.clone(), 150).await;
    sp.check();
    assert_all_keys(&mock, 1, 101, "#332 hung control role");
    assert_no_undelivered(&lazy);
    wait_for(
        Duration::from_secs(30),
        "stream_lag_ms back to 0 after the heal",
        || async {
            let s = lazy.status().await;
            (s["stream_lag_ms"].as_u64() == Some(0) && s["streaming"].as_bool() == Some(true))
                .then_some(())
        },
    )
    .await;
    let saved_after = db.status("o").await.expect("the rule's status row");
    assert!(
        (saved_after.0.as_str(), saved_after.1) >= (cp2.0.as_str(), cp2.1),
        "the rule's saved position after the heal is {}:{}, below the checkpoint {}:{} of the phase \
         the stall kept back",
        saved_after.0,
        saved_after.1,
        cp2.0,
        cp2.1,
    );
    drop(lazy);
}

/// A real child must die on undecodable rows of a watched table, and a restart must meet the
/// same bytes instead of advancing past them.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_child_exits_and_replays_undecodable_watched_rows() {
    let root = need_db!();
    let db = Db::fresh(&root, "chaos_undecodable_rows").await;
    db.exec("CREATE TABLE orders (id INT PRIMARY KEY, payload VARCHAR(64))")
        .await;
    tables(&db).await;

    let log = FaultLog::new();
    let mock = Mock::start().await;
    mock.set_fault_log(log.clone());
    mock.tag("undecodable-rows-hook");
    db.target("hook", "http", &mock.url(), None, "{}").await;
    join_rule(&db, "o", "hook", "orders").await;

    let marker = "proxy-makes-this-row-payload-undecodable";
    let host = server_addr(&root);
    let fault =
        BinlogEventFaultProxy::start_rows(&host, marker.as_bytes(), Some(log.clone())).await;
    let dsn_bin = via(&root, fault.addr(), &db.schema);
    let extra = [("LAZYWF_BINLOG_DSN", dsn_bin.as_str())];
    let name = "a_child_exits_and_replays_undecodable_watched_rows";
    let mut first = Lazy::start(name, &db, &extra, Some(log.clone()));
    ready_or_skip!(first, 60);
    // The health endpoint can answer before the engine has chosen its starting position. Wait for
    // the stream handshake so the baseline insert cannot be included in that initial position.
    wait_for(
        Duration::from_secs(30),
        "the child to report streaming before the baseline insert",
        || async { (!first.log_lines_matching("streaming the binlog").is_empty()).then_some(()) },
    )
    .await;

    // Establish a delivered row and a saved position before the marked row exists.
    db.exec("INSERT INTO orders VALUES (1, 'before the fault')")
        .await;
    db.tick().await;
    let checkpoint = binlog_end(&db).await;
    wait_row_past(&db, "o", &checkpoint, 30).await;
    wait_for(
        Duration::from_secs(30),
        "the first row to reach the target",
        || async { (mock.keys_received().contains("1")).then_some(()) },
    )
    .await;

    db.exec_params("INSERT INTO orders VALUES (?, ?)", (2, marker))
        .await;
    let marked_checkpoint = binlog_end(&db).await;

    let code = first
        .wait_fatal(20, "undecodable rows of the watched orders table")
        .await;
    assert_eq!(code, 1, "the fatal path exits 1 by design");
    assert!(
        fault.mutations() >= 1,
        "the proxy did not change a row event"
    );

    let error_record = |lazy: &Lazy| {
        let records: Vec<serde_json::Value> = lazy
            .log_text()
            .lines()
            .filter_map(|line| {
                let value: serde_json::Value = serde_json::from_str(line).ok()?;
                let fields = &value["fields"];
                (value["level"] == "ERROR"
                    && fields["kind"].is_string()
                    && fields["message"]
                        .as_str()
                        .is_some_and(|m| m.contains("cannot decode rows")))
                .then_some(value)
            })
            .collect();
        assert_eq!(
            records.len(),
            1,
            "expected one structured undecodable-row ERROR line, got {records:?}"
        );
        records.into_iter().next().unwrap()
    };
    let check_record = |record: &serde_json::Value| {
        let fields = &record["fields"];
        let kind = fields["kind"].as_str().expect("error kind");
        assert!(
            kind.starts_with("rows(") && kind.contains("WRITE_ROWS"),
            "{kind}"
        );
        let table = fields["table"].as_str().expect("error table");
        assert!(table.contains("orders"), "{table}");
        let at = fields["at"].as_str().expect("error position");
        assert!(parse_pos(at).is_some(), "{at}");
        let message = fields["message"].as_str().expect("error message");
        // ERROR carries typed numeric metadata; the arbitrary decoder chain is DEBUG-only.
        assert!(message.contains("event type"), "{message}");
        assert!(message.contains("table id"), "{message}");
        assert!(message.contains("event size"), "{message}");
    };

    let first_record = error_record(&first);
    check_record(&first_record);
    let first_at = first_record["fields"]["at"]
        .as_str()
        .expect("error position")
        .to_string();
    let saved_after_first = db.status("o").await.expect("the rule's status row");
    assert!(
        (saved_after_first.0.as_str(), saved_after_first.1)
            < (marked_checkpoint.0.as_str(), marked_checkpoint.1),
        "the saved position {}:{} passed the marked transaction ending at {}:{}",
        saved_after_first.0,
        saved_after_first.1,
        marked_checkpoint.0,
        marked_checkpoint.1,
    );
    let (at_file, at_pos) = parse_pos(&first_at).expect("error position");
    assert!(
        (at_file.as_str(), at_pos) > (saved_after_first.0.as_str(), saved_after_first.1),
        "the error position {first_at} is not beyond the saved position {}:{}",
        saved_after_first.0,
        saved_after_first.1,
    );
    assert!(
        !mock.keys_received().contains("2"),
        "the marked row was delivered before the fatal exit"
    );
    drop(first);
    wait_for_instance_lock_free(&db, name).await;

    // The marker remains armed. This boot may meet the bad row before /readyz, so wait for its
    // fatal exit directly rather than requiring a readiness probe that may never answer.
    let second = Lazy::start(name, &db, &extra, Some(log.clone()));
    let code = second
        .wait_fatal(30, "the replay of the same undecodable watched row")
        .await;
    assert_eq!(code, 1, "the replay must fail in the same way");
    assert!(
        fault.mutations() >= 2,
        "the restart did not meet the marked bytes"
    );
    let second_record = error_record(&second);
    check_record(&second_record);
    assert_eq!(second_record["fields"]["at"], first_record["fields"]["at"]);
    assert_eq!(
        second_record["fields"]["kind"],
        first_record["fields"]["kind"]
    );
    assert_eq!(
        second_record["fields"]["table"],
        first_record["fields"]["table"]
    );
    assert_eq!(
        second_record["fields"]["message"], first_record["fields"]["message"],
        "the restart did not meet the same decoder failure"
    );
    let saved_after_second = db.status("o").await.expect("the rule's status row");
    assert_eq!(
        (saved_after_second.0.as_str(), saved_after_second.1),
        (saved_after_first.0.as_str(), saved_after_first.1),
        "the restart moved the saved position"
    );
    drop(second);
    wait_for_instance_lock_free(&db, name).await;

    // With the wire fault removed, the same saved position reads the row and the stream moves on.
    fault.heal();
    let mut recovered = Lazy::start(name, &db, &extra, Some(log.clone()));
    ready_or_skip!(recovered, 60);
    wait_for(
        Duration::from_secs(30),
        "the marked row to reach the target after the fault is removed",
        || async { (mock.keys_received().contains("2")).then_some(()) },
    )
    .await;
    wait_row_past(&db, "o", &marked_checkpoint, 30).await;
    let stop = recovered.term().await;
    assert!(
        matches!(stop, Stop::Exited(0)),
        "clean shutdown after recovery"
    );
}
