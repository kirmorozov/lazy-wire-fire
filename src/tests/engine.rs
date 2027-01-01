use super::*;
use crate::log_capture;

/// A `MakeWriter` into a shared buffer, for reading back what a subscriber wrote.
#[derive(Clone, Default)]
struct Captured(std::sync::Arc<std::sync::Mutex<Vec<u8>>>);

impl std::io::Write for Captured {
    fn write(&mut self, b: &[u8]) -> std::io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(b);
        Ok(b.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

impl<'a> tracing_subscriber::fmt::MakeWriter<'a> for Captured {
    type Writer = Captured;
    fn make_writer(&'a self) -> Captured {
        self.clone()
    }
}

/// The drop event is one JSON line on `lazywf::undelivered` with the fields a pipeline
/// filters on, and no `op` (not known where the drop is decided).
#[test]
fn undelivered_event_carries_its_fields() {
    let out = Captured::default();
    let sub = tracing_subscriber::fmt()
        .json()
        .with_writer(out.clone())
        .with_max_level(tracing::Level::WARN)
        .finish();
    log_capture::with_default(sub, || {
        log_undelivered("orders_sync", "search", "42", "400 bad document", STRIKES);
    });
    let text = String::from_utf8(out.0.lock().unwrap().clone()).unwrap();
    let lines: Vec<&str> = text.lines().collect();
    assert_eq!(lines.len(), 1, "one event per key: {text}");
    let v: Value = serde_json::from_str(lines[0]).unwrap();
    assert_eq!(v["level"], "WARN");
    assert_eq!(v["target"], UNDELIVERED);
    assert_eq!(v["fields"]["message"], "undelivered key dropped");
    assert_eq!(v["fields"]["rule"], "orders_sync");
    assert_eq!(v["fields"]["target"], "search");
    assert_eq!(v["fields"]["key"], "42");
    assert_eq!(v["fields"]["reason"], "400 bad document");
    assert_eq!(v["fields"]["strikes"], STRIKES);
    assert!(v["fields"].get("op").is_none());

    let out = Captured::default();
    let sub = tracing_subscriber::fmt()
        .with_writer(out.clone())
        .with_ansi(false)
        .with_max_level(tracing::Level::WARN)
        .finish();
    log_capture::with_default(sub, || {
        log_undelivered("orders_sync", "search", "42", "400 bad document", STRIKES);
    });
    let text = String::from_utf8(out.0.lock().unwrap().clone()).unwrap();
    assert_eq!(text.lines().count(), 1, "one text record: {text:?}");
    assert!(
        text.contains("key=42"),
        "existing text filters keep matching: {text:?}"
    );
    assert!(
        !text.contains("key=\"42\""),
        "plain keys stay unquoted: {text:?}"
    );
}

/// The drop path records the full key in both log formats, updates the counter and `last_error`,
/// and puts no document payload in the record.
#[test]
fn dropped_key_record_keeps_the_full_key() {
    let def = crate::model::RuleDef::placeholder(&crate::model::RawRule {
        name: "orders_sync".into(),
        enabled: true,
        ..Default::default()
    });
    let rule = Arc::new(Rule {
        def,
        fingerprint: String::new(),
        templates: crate::template::Templates::default(),
        selects: Vec::new(),
        triggers: Vec::new(),
        target: None,
        error: None,
        trigger_error: None,
    });
    let metrics = Arc::new(crate::metrics::Metrics::default());
    let pair = metrics.pair("orders_sync", "search");
    let mut state = RuleState {
        rule,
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
        mpair: Some(pair),
    };
    // A key with a newline, a quote and a control character (NUL), padded past 200 chars.
    let key = format!("order\nwith\"quote\0and-control-{}", "x".repeat(250));
    let reason = "400 bad document";
    let dropped = vec![(key.clone(), reason.to_string())];
    let now_ms = 1_234;

    let out = Captured::default();
    let sub = tracing_subscriber::fmt()
        .json()
        .with_writer(out.clone())
        .with_max_level(tracing::Level::WARN)
        .finish();
    log_capture::with_default(sub, || {
        state.report_dropped("orders_sync", "search", &dropped, now_ms);
    });
    let text = String::from_utf8(out.0.lock().unwrap().clone()).unwrap();
    let lines: Vec<&str> = text.lines().collect();
    assert_eq!(lines.len(), 1, "one event per key: {text}");
    let v: Value = serde_json::from_str(lines[0]).unwrap();
    assert_eq!(v["level"], "WARN");
    assert_eq!(v["target"], UNDELIVERED);
    assert_eq!(v["fields"]["message"], "undelivered key dropped");
    assert_eq!(v["fields"]["rule"], "orders_sync");
    assert_eq!(v["fields"]["target"], "search");
    assert_eq!(v["fields"]["key"], key, "full key round-trips through JSON");
    assert_eq!(v["fields"]["reason"], reason);
    assert_eq!(v["fields"]["strikes"], STRIKES);
    assert!(v["timestamp"].is_string(), "the record carries its time");
    assert!(v["fields"].get("op").is_none());
    assert!(v["fields"].get("payload").is_none());
    assert!(v["fields"].get("body").is_none());
    assert!(
        key.len() > 200,
        "test key is longer than the old truncation limit"
    );
    assert_eq!(
        state.last_error,
        Some((
            format!(
                "key `{}` refused {STRIKES} times, dropped: {reason}",
                key.chars().take(200).collect::<String>()
            ),
            now_ms,
        ))
    );
    let rendered = metrics.render();
    assert!(
        rendered.contains("lazywf_dropped_keys_total{rule=\"orders_sync\",target=\"search\"} 1"),
        "{rendered}"
    );

    let out = Captured::default();
    let sub = tracing_subscriber::fmt()
        .with_writer(out.clone())
        .with_ansi(false)
        .with_max_level(tracing::Level::WARN)
        .finish();
    log_capture::with_default(sub, || {
        state.report_dropped("orders_sync", "search", &dropped, now_ms);
    });
    let text = String::from_utf8(out.0.lock().unwrap().clone()).unwrap();
    assert_eq!(text.lines().count(), 1, "one text record per key: {text:?}");
    assert!(
        !text.contains('\0'),
        "the control character is escaped: {text:?}"
    );
    assert!(
        text.contains("key=\"order\\nwith\\\"quote\\0and-control-"),
        "{text:?}"
    );
}

#[test]
fn managed_service_notes() {
    assert!(is_managed(Some("/rdsdbbin/mysql-8.4.8.R1/"), false));
    assert!(is_managed(None, true));
    assert!(!is_managed(Some("/usr/"), false));
    let notes = |r: std::result::Result<Option<u64>, String>, g: Option<&str>| managed_notes(&r, g);
    assert!(notes(Ok(Some(24)), Some("ON")).is_empty());
    let short = notes(Ok(Some(2)), Some("ON"));
    assert!(short.len() == 1 && short[0].0 && short[0].1.contains("2 hours"));
    assert!(notes(Ok(None), None)[0].1.contains("not set"));
    assert!(notes(Err("denied".into()), None)[0]
        .1
        .contains("could not be read (denied)"));
    let tip = notes(Ok(Some(48)), Some("OFF"));
    assert!(tip.len() == 1 && !tip[0].0 && tip[0].1.contains("gtid_mode=ON"));
    // MariaDB: no gtid_mode to read, no tip.
    assert!(notes(Ok(Some(48)), None).is_empty());
}

/// A server error as it arrives from the dump thread, wrapped the way the reader wraps it.
fn server_error(code: u16, message: &str) -> anyhow::Error {
    anyhow::Error::new(mysql_async::Error::Server(mysql_async::ServerError {
        code,
        message: message.into(),
        state: "HY000".into(),
    }))
}

/// A 1236 (the server's catch-all for a failed binlog dump) resets the rules only when its
/// own message says the requested position cannot be served. The wordings are the servers'
/// (MySQL 8.0/8.4/9.x `sql/rpl_binlog_sender.cc`, MariaDB 10.11–13.1 `sql/sql_repl.cc`);
/// a purged file or GTIDs is caught by `source::is_missing_binlog`, the rest by
/// `position_unavailable`.
#[test]
fn only_a_1236_that_says_the_position_is_gone_loses_continuity() {
    for wording in [
        // purged or gone binlog file
        "Could not find first log file name in binary log index file",
        "Could not open log file",
        "binlog.000003 not found (ENOENT: No such file or directory)",
        "could not find next log",
        // the position is outside the file
        "Client requested source to start replication from position > file size",
        "Client requested source to start replication from position < 4",
        "Client requested master to start replication from impossible position; the first \
             event 'mariadb-bin.000011' at 55212580, the last event read from \
             '/var/lib/mysql/mariadb-bin.000011' at 4, the last byte read from \
             '/var/lib/mysql/mariadb-bin.000011' at 4.",
        // the GTIDs the position needs are gone
        "Cannot replicate because the source purged required binary logs. Replicate the \
             missing transactions from elsewhere, or provision a new replica from backup.",
        "Could not find GTID state requested by slave in any binlog files. Probably the \
             slave state is too old and required binlog files have been purged.",
        "The binlog on the master is missing the GTID requested by the slave (even though \
             both a prior and a subsequent sequence number does exist), and GTID strict mode is \
             enabled.",
        "Error: connecting slave requested to start from GTID 0-1-9999, which is not in the \
             master's binlog. Since the master's binlog contains GTIDs with higher sequence \
             numbers, it probably means that the slave has diverged due to executing extra \
             erroneous transactions",
        "Replica has more GTIDs than the source has, using the source's SERVER_UUID. This \
             may indicate that the the last binary log file was truncated or lost",
    ] {
        assert!(
            binlog_unusable(&server_error(1236, wording)),
            "{wording:?} must mean the position is gone"
        );
    }
    // The reader's own error for a position the server no longer has.
    let e = anyhow::Error::new(source::MissingBinlog {
        from: Position {
            file: "binlog.000001".into(),
            pos: 4,
        },
        message: "gone".into(),
    });
    assert!(binlog_unusable(&e.context("starting the binlog dump")));
}

/// The other 1236 answers report a server-side failure to read its own binlog (an event
/// larger than `max_allowed_packet`, a damaged event, the binlog closed) and say nothing
/// about the position: the rules keep their positions and the dump is retried with the
/// capped backoff. An unknown message retries too — the default must never re-send a target.
#[test]
fn a_1236_about_the_servers_own_binlog_keeps_the_position() {
    for wording in [
        // an event the server cannot hand out: fix the server, keep the position
        "log event entry exceeded max_allowed_packet; Increase max_allowed_packet on source",
        "log event entry exceeded max_allowed_packet; Increase max_allowed_packet on master",
        "binlog truncated in the middle of event; consider out of disk space on source",
        "bogus data in log event",
        "memory allocation failed reading log event",
        "event read from binlog did not pass crc check",
        // the server or the request is misconfigured, the binlog is fine
        "Binary log is not open",
        "Binary log is not open and failed to open index file to retrieve next file.",
        "Misconfigured source - source server_id is 0",
        "The replication sender thread cannot start in AUTO_POSITION mode: this server has \
             GTID_MODE = OFF instead of ON.",
        "Replica can not handle replication events with the checksum that source is \
             configured to log",
        "Slave can not handle replication events with the checksum that master is \
             configured to log",
        // a message no server has ever sent: the safe default is to retry
        "Got an error reading communication packets",
        "unknown error reading log event on the master",
    ] {
        let e = server_error(1236, wording).context("starting the binlog dump");
        assert!(
            !binlog_unusable(&e),
            "{wording:?} says nothing about the position: retry, never reset"
        );
        assert!(!source::is_access_denied(&e));
    }
    // The duplicate server id keeps its own path (roll the id, keep the position).
    let rival = server_error(
        1236,
        "A replica with the same server_uuid/server_id as this replica has connected to \
             the source; the first event 'binlog.000009' at 4",
    );
    assert!(!binlog_unusable(&rival) && source::is_duplicate_server_id(&rival));
    // A server error that is not 1236 is not a lost position either.
    assert!(!binlog_unusable(&server_error(
        2013,
        "Lost connection to MySQL server during query"
    )));
}

#[test]
fn debounce_and_max_delay() {
    let mut b = Buffer::default();
    assert!(b
        .due(Duration::from_secs(1), Duration::from_secs(5))
        .is_none());
    let t0 = Instant::now();
    let p = |n| Position {
        file: "binlog.000001".into(),
        pos: n,
    };
    let (s, k) = b.locate("a");
    b.mark(s, k, &p(10));
    b.first = Some(t0);
    b.last = Some(t0 + Duration::from_secs(3));
    assert_eq!(
        b.due(Duration::from_secs(1), Duration::from_secs(5)),
        Some(t0 + Duration::from_secs(4))
    );
    b.last = Some(t0 + Duration::from_millis(4500));
    assert_eq!(
        b.due(Duration::from_secs(1), Duration::from_secs(5)),
        Some(t0 + Duration::from_secs(5))
    );
    // The floor of this cycle is its oldest start. Row marks arrive in binlog order,
    // but an XA's rows arrive late (at the COMMIT, with the XA's start) and `apply`
    // lowers the floor for them with the core's `pin` (the old `hold` min).
    assert_eq!(b.core.pinned(), Some(&p(10)));
}

#[test]
fn the_core_holds_the_position_and_the_retry_carries_it() {
    let p = |n| Position {
        file: "binlog.000001".into(),
        pos: n,
    };
    let mut b = Buffer::default();
    let (s, k) = b.locate("item_7");
    b.mark(s, k.clone(), &p(50));
    let (s2, k2) = b.locate("7");
    b.mark(s2, k2, &p(30));
    assert_eq!(b.pending_keys(), 2);
    assert_eq!(
        b.core.pinned(),
        Some(&p(50)),
        "the first mark pins the floor"
    );
    assert!(b.core.begin());
    let taken = b
        .core
        .take(usize::MAX, usize::MAX)
        .expect("the pending ids");
    assert_eq!(taken.origin, p(50));
    assert_eq!(b.pending_keys(), 0);
    let (sz, kz) = b.locate("z");
    b.mark(sz, kz.clone(), &p(60));
    assert_eq!(
        b.core.pinned(),
        Some(&p(50)),
        "a generation pins until its last chunk completed"
    );
    // A refused id goes back carrying the generation's origin (the old `hold`).
    let mut back = buffer::IdSet::default();
    back.insert(k);
    b.core.done(vec![(s, back)], Vec::new());
    assert_eq!(
        b.core.pinned(),
        Some(&p(50)),
        "the retry carries the origin"
    );
    assert_eq!(
        b.pending_keys(),
        2,
        "the retried id and the one marked meanwhile"
    );
    assert!(b.core.begin());
    b.core
        .take(usize::MAX, usize::MAX)
        .expect("the one pending id");
    b.core.done(Vec::new(), Vec::new());
    assert!(b.core.pinned().is_none(), "flushed: the floor is released");
}

#[test]
fn an_xa_start_late_at_the_commit_lowers_the_floor() {
    let p = |n| Position {
        file: "binlog.000001".into(),
        pos: n,
    };
    let mut b = Buffer::default();
    // A plain transaction marks at 50: the origin pins there.
    let (s, k) = b.locate("a");
    b.mark(s, k, &p(50));
    assert_eq!(b.core.pinned(), Some(&p(50)));
    // An XA that STARTED at 30 commits later: its marks arrive with the XA's start,
    // and `apply` pins it next to them. `mark` alone would not lower the floor.
    let (s, k) = b.locate("x");
    b.mark(s, k, &p(30));
    assert_eq!(
        b.core.pinned(),
        Some(&p(50)),
        "mark without pin keeps the first origin"
    );
    b.core.pin(&p(30));
    assert_eq!(
        b.core.pinned(),
        Some(&p(30)),
        "the floor is the minimum again"
    );
    // The same while a generation is in flight: `pinned` mins the pending origin
    // with the flight's, and a late pin reaches below both.
    assert!(b.core.begin());
    let (s, k) = b.locate("y");
    b.mark(s, k, &p(70));
    b.core.pin(&p(20));
    assert_eq!(
        b.core.pinned(),
        Some(&p(20)),
        "a late XA start lowers the floor even behind a flight"
    );
}

#[test]
fn queries_hold_their_position_and_ride_the_flush() {
    let p = |n| Position {
        file: "binlog.000001".into(),
        pos: n,
    };
    let mut b = Buffer::default();
    let q = KeyQuery {
        trigger: 1,
        additional_triggers: Vec::new(),
        sql: "SELECT 1".into(),
        params: vec![],
    };
    b.add_query(q.id(), q.clone(), &p(20));
    assert_eq!(b.pending_keys(), 0, "a query is not a key");
    assert!(!b.is_empty(), "but it holds the position like one");
    assert_eq!(b.core.pinned(), Some(&p(20)));
    assert!(b.core.begin());
    let taken = b.core.take(0, usize::MAX).expect("the item");
    assert_eq!(taken.items.len(), 1);
    let out = b.take_query_payloads(taken.items);
    assert_eq!(
        out,
        vec![("SELECT 1:[]".to_string(), q.clone())],
        "the payload rides the flush, keyed by the same id"
    );
    assert!(b.queries.is_empty());
    b.core.done(Vec::new(), Vec::new());
    assert!(
        b.core.pinned().is_none(),
        "a flushed query releases the floor"
    );
    // A failed flush puts payload and item back (the `keep_queries` retry).
    b.put_back_queries(vec![("SELECT 1:[]".to_string(), q)]);
    b.core.item(key::Item::User("SELECT 1:[]".into()), &p(20));
    assert!(!b.is_empty());
    assert_eq!(b.core.pinned(), Some(&p(20)));
    assert_eq!(b.pending_keys(), 0);
}

#[test]
fn backoff_grows_and_caps() {
    let mut b = Backoff::default();
    assert_eq!(b.fail(Duration::from_secs(60)), Duration::from_millis(500));
    assert_eq!(b.fail(Duration::from_secs(60)), Duration::from_secs(1));
    for _ in 0..20 {
        b.fail(Duration::from_secs(60));
    }
    assert_eq!(b.fail(Duration::from_secs(60)), Duration::from_secs(60));
    b.ok();
    assert!(b.blocked(Instant::now()).is_none());
}

/// The statement-format DML warning is rate limited per (schema, table): the first event for a
/// table logs at once — an entry that has never logged has no time to compare against, which is
/// what keeps the clock off the path where subtracting the interval from `now` would panic below
/// the clock's origin, a host up for less than the interval — and an event inside the interval
/// folds into the line that follows it. Another table is never folded into that line.
#[test]
fn the_first_statement_dml_line_logs_at_once() {
    let t0 = Instant::now();
    let mut slot = (None, 0u64); // a table never warned about
    assert_eq!(
        stmt_dml_gate(&mut slot, t0),
        Some(1),
        "the first event logs at once, whatever the host's uptime"
    );
    assert_eq!(slot, (Some(t0), 0), "the line stamps its table");
    assert_eq!(
        stmt_dml_gate(&mut slot, t0 + Duration::from_secs(59)),
        None,
        "an event inside the interval folds instead of logging"
    );
    assert_eq!(
        slot,
        (Some(t0), 1),
        "the folded event waits for the next line"
    );
    assert_eq!(
        stmt_dml_gate(&mut slot, t0 + STMT_DML_LOG_INTERVAL),
        Some(2),
        "the line that follows carries the folded event too"
    );
    assert_eq!(slot, (Some(t0 + STMT_DML_LOG_INTERVAL), 0));
    assert_eq!(
        stmt_dml_gate(&mut slot, t0 + STMT_DML_LOG_INTERVAL * 2),
        Some(1),
        "a quiet interval reports one event"
    );
}

/// The same rate limit over the map the engine keeps: two tables of one schema owe two lines,
/// each with its own folded count, and the map holds one entry for each.
#[test]
fn the_statement_dml_lines_are_rate_limited_per_table() {
    let t0 = Instant::now();
    let mut map: HashMap<(String, String), (Option<Instant>, u64)> = HashMap::new();
    let mut capped = false;
    let mut line = |table: &str, at: Instant| -> Option<u64> {
        let slot = stmt_dml_slot(&mut map, ("shop".into(), table.into()), &mut capped)?;
        stmt_dml_gate(slot, at)
    };
    assert_eq!(line("orders", t0), Some(1));
    assert_eq!(
        line("items", t0),
        Some(1),
        "another table owes its own line"
    );
    assert_eq!(line("orders", t0 + Duration::from_secs(30)), None);
    assert_eq!(line("items", t0 + Duration::from_secs(30)), None);
    assert_eq!(
        line("orders", t0 + STMT_DML_LOG_INTERVAL),
        Some(2),
        "its own folded event, not the other table's"
    );
    assert_eq!(line("items", t0 + STMT_DML_LOG_INTERVAL), Some(2));
    assert_eq!(
        line("orders", t0 + STMT_DML_LOG_INTERVAL * 2),
        Some(1),
        "a quiet interval reports one event"
    );
    assert_eq!(map.len(), 2, "one entry per (schema, table)");
    assert!(!capped);
}

/// The map's ceiling: the key is a name the source states, so a new table beyond the cap gets no
/// line and no entry (its event is still counted, by the caller), while a table the map already
/// holds keeps its line. The cap says itself once, not once per refused table.
#[test]
fn the_statement_dml_table_set_stays_bounded() {
    let t0 = Instant::now();
    let mut map: HashMap<(String, String), (Option<Instant>, u64)> = HashMap::new();
    let mut capped = false;
    for i in 0..MAX_STMT_DML_TABLES {
        let slot = stmt_dml_slot(&mut map, ("shop".into(), format!("t{i}")), &mut capped)
            .expect("room while under the cap");
        assert_eq!(stmt_dml_gate(slot, t0), Some(1));
    }
    assert!(!capped, "a map that fits says nothing about its cap");
    assert!(
        stmt_dml_slot(&mut map, ("shop".into(), "late".into()), &mut capped).is_none(),
        "a new table past the cap gets no line"
    );
    assert!(capped, "the lines stopping is said out loud");
    assert_eq!(map.len(), MAX_STMT_DML_TABLES, "and the map did not grow");
    let slot = stmt_dml_slot(&mut map, ("shop".into(), "t0".into()), &mut capped)
        .expect("a table the map holds keeps its line");
    assert_eq!(stmt_dml_gate(slot, t0 + STMT_DML_LOG_INTERVAL), Some(1));
    assert!(stmt_dml_slot(&mut map, ("shop".into(), "later".into()), &mut capped).is_none());
}

/// The WARN line of a statement-format DML event names the schema, the table, the kind, the
/// binlog position and the folded count — and nothing of the statement, which in statement format
/// carries the row values: the only things [`warn_statement_dml`] is given are those five.
#[test]
fn the_statement_dml_line_carries_no_statement() {
    let out = Captured::default();
    let sub = tracing_subscriber::fmt()
        .json()
        .with_writer(out.clone())
        .with_max_level(tracing::Level::WARN)
        .finish();
    let d = crate::sql::statement_dml(
        "UPDATE orders SET note = 'unpaid-42-mark' WHERE id = 7",
        "shop",
    )
    .expect("an UPDATE in a QUERY event is statement-format DML");
    let at = Position {
        file: "binlog.000007".into(),
        pos: 4211,
    };
    log_capture::with_default(sub, || warn_statement_dml(&d, &at, 3));
    let text = String::from_utf8(out.0.lock().unwrap().clone()).unwrap();
    let lines: Vec<&str> = text.lines().collect();
    assert_eq!(lines.len(), 1, "one line per reported table: {text}");
    let v: Value = serde_json::from_str(lines[0]).unwrap();
    assert_eq!(v["level"], "WARN");
    assert_eq!(v["fields"]["kind"], "UPDATE");
    assert_eq!(v["fields"]["schema"], "shop");
    assert_eq!(v["fields"]["table"], "orders");
    assert_eq!(
        v["fields"]["at"], "binlog.000007:4211",
        "the binlog position"
    );
    assert_eq!(v["fields"]["count"], 3, "the events folded into this line");
    assert!(
        v["fields"]["message"]
            .as_str()
            .is_some_and(|m| m.contains("not in the binlog")),
        "the consequence is stated: {}",
        v["fields"]["message"]
    );
    let upper = text.to_ascii_uppercase();
    assert!(
        !text.contains("unpaid-42-mark"),
        "a row value reached the log: {text}"
    );
    assert!(
        !upper.contains("UPDATE ORDERS") && !upper.contains("SET NOTE"),
        "the statement text reached the log: {text}"
    );
}

/// The one test both arms that resume a saved run share (`choose_start` after a restart,
/// `add_rule` after an enable/disable): what a `reset_state` still asks for, and what it does not.
#[test]
fn an_unfinished_reset_names_its_reason() {
    assert_eq!(
        unfinished_reset("pending: reset_requested"),
        Some("reset_requested".to_string()),
        "a run that died before its first step was sent"
    );
    assert_eq!(
        unfinished_reset("running: step 2/2 flush: continuity lost at binlog 4"),
        Some("step 2/2 flush: continuity lost at binlog 4".to_string()),
        "a run that died between its steps, reason and all"
    );
    assert_eq!(
        unfinished_reset("running"),
        Some("interrupted".to_string()),
        "a state with no reason after it still resumes"
    );
    for over in ["", "done: 2026-11-24T00:00:00Z", "missing: new rule"] {
        assert_eq!(
            unfinished_reset(over),
            None,
            "{over:?} is not a run in flight"
        );
    }
}

/// The recognizer both carry-over arms read through: the saved `running:` line that lets a
/// restart continue the dead process's walk at the step it died in — whichever reason it was
/// running under, the operator's request ([#200, #203, #209]) or the rule's own (#212). The
/// status row is what says a reset is in flight, so no boot re-walks target-confirmed steps
/// for one reason and not the other. The def proofs are the line's own: the digest token must
/// match the loaded rule (a def edited while the process was down ran those finished steps
/// under a contract the loaded def no longer stands behind — the drift `Engine::update_rule`
/// restarts a live run for) and the recorded step count and name must still match the steps.
#[test]
fn the_running_line_of_any_unfinished_run_vouches_for_its_step() {
    let steps = || {
        vec![
            model::ResetStep {
                name: "announce".into(),
                kind: StepKind::Once,
                template: None,
            },
            model::ResetStep {
                name: "snapA".into(),
                kind: StepKind::Snapshot,
                template: None,
            },
            model::ResetStep {
                name: "snapB".into(),
                kind: StepKind::Snapshot,
                template: None,
            },
        ]
    };
    // The rule the finished steps ran under, and the token `drive_reset` wrote with it: the
    // walk continues only on a line whose token digests exactly this fingerprint.
    const FP: &str = "target|steps|template";
    let tok = format!("fp{}", fingerprint_digest(FP));
    // The reasons of the runs that serve the operator's request, in the two shapes
    // `drive_reset` puts on the line, and the carry-over wordings of a run already taken up
    // once: each continues at the step it was interrupted in.
    for (state, want, tail) in [
        (
            format!("running: step 3/3 {tok} snapB: reset_requested"),
            2,
            "reset_requested",
        ),
        (
            format!("running: step 3/3 {tok} snapB: 250/1000 keys: reset_requested"),
            2,
            "250/1000 keys: reset_requested",
        ),
        (
            format!("running: step 2/3 {tok} snapA: reset_requested"),
            1,
            "reset_requested",
        ),
        (
            format!("running: step 2/3 {tok} snapA: 100/1000 keys: reset_requested"),
            1,
            "100/1000 keys: reset_requested",
        ),
        (
            format!(
                "running: step 2/3 {tok} snapA: reset_requested arrived while the previous reset was running"
            ),
            1,
            "reset_requested arrived while the previous reset was running",
        ),
        (
            format!("running: step 2/3 {tok} snapA: reset_requested (resumed after restart)"),
            1,
            "reset_requested (resumed after restart)",
        ),
        (
            format!("running: step 2/3 {tok} snapA: 100/1000 keys: reset_requested (resumed after the rule was added again)"),
            1,
            "100/1000 keys: reset_requested (resumed after the rule was added again)",
        ),
        (
            format!("running: step 2/3 {tok} snapA: reset_requested; restarted after the rule changed"),
            1,
            "reset_requested; restarted after the rule changed",
        ),
        // The reasons a run that started on its own writes (#212), the two shapes and the
        // carry-over wordings included: the same proof, the same continuation.
        (
            format!("running: step 2/3 {tok} snapA: new rule"),
            1,
            "new rule",
        ),
        (
            format!("running: step 3/3 {tok} snapB: 250/1000 keys: binlog position mysql-bin.000003:4 is no longer available"),
            2,
            "250/1000 keys: binlog position mysql-bin.000003:4 is no longer available",
        ),
        (
            format!("running: step 1/3 {tok} announce: the server changed (position saved on old, this is new)"),
            0,
            "the server changed (position saved on old, this is new)",
        ),
        (
            format!("running: step 2/3 {tok} snapA: its triggers work again after an error"),
            1,
            "its triggers work again after an error",
        ),
        (
            format!("running: step 2/3 {tok} snapA: new rule (resumed after restart)"),
            1,
            "new rule (resumed after restart)",
        ),
        (
            format!("running: step 2/3 {tok} snapA: 100/1000 keys: new rule (resumed after restart)"),
            1,
            "100/1000 keys: new rule (resumed after restart)",
        ),
        (
            format!("running: step 2/3 {tok} snapA: new rule; restarted after the rule changed"),
            1,
            "new rule; restarted after the rule changed",
        ),
    ] {
        assert_eq!(
            saved_reset_run(&state, &steps(), FP),
            Some((want, tail)),
            "{state:?} is a saved run a restart continues at its step"
        );
    }
    // Everything the line cannot vouch for starts the walk over: no step reached, no token
    // (or another def's), a moved step name, a wrong count, a finished or absent state.
    // `fpdeadbeef` is the one another rule's (or a re-hashed build's) line.
    for state in [
        "pending: reset_requested",
        "pending: new rule",
        "running: step 2/3 snapA: continuity lost at binlog 4",
        "running: step 2/3 snapA: reset_requested (resumed after restart)",
        "running: step 2/3 snapA: reset_requested (resumed after the rule was added again)",
        "running: step 2/3 snapA: reset_requested; restarted after the rule changed",
        "running: step 2/3 snapA: new rule",
        "running: step 2/2 snapA: reset_requested",
        "running: step 2/3 snapC: reset_requested",
        "running: step 0/3 snapA: reset_requested",
        "running: step 4/3 snapB: reset_requested",
        "running: step 2/3",
        "running",
        "done: 2026-11-24T00:00:00Z",
        "missing: new rule",
        "none",
        "",
        "running: step 2/3 fpdeadbeef snapA: reset_requested",
        "running: step 2/3 fpdeadbeef snapA: new rule",
        &format!("running: step 2/3 {tok} snapZ: reset_requested"),
        &format!("running: step 2/3 {tok} snapZ: new rule"),
        &format!("running: step 2/4 {tok} snapA: reset_requested"),
        &format!("running: step 2/4 {tok} snapA: new rule"),
        &format!("running: step 0/3 {tok} snapA: new rule"),
        &format!("running: step 4/3 {tok} snapB: new rule"),
    ] {
        assert_eq!(
            saved_reset_run(state, &steps(), FP),
            None,
            "{state:?} is no saved run a restart may skip finished steps for"
        );
    }
    // The lines of a rule whose def moved while the process was down vouch for nothing,
    // whatever their reason: the finished steps ran under a contract the loaded def no
    // longer stands behind.
    for tail in ["reset_requested", "new rule"] {
        assert_eq!(
            saved_reset_run(
                &format!("running: step 3/3 {tok} snapB: {tail}"),
                &steps(),
                "target|steps|a DIFFERENT template"
            ),
            None,
            "same step names, edited def: the finished steps are not this def's ({tail:?})"
        );
    }
}

/// The join [`Engine::serve_request`] makes when the stream replays the write that asked for a
/// reset while the boot (or a re-add) already took that very walk back up: which in-flight run
/// IS the request's own. Only a reason one of the two request texts, under one of the two
/// carry-over wordings, joins; a run that started for a continuity reason, or restarted under a
/// request a boot carried twice (the wording stacks, and a run that has been carried over twice
/// is not the one this event started for a second time), buys the queued walk instead.
#[test]
fn only_the_request_s_own_carry_over_run_joins_the_replayed_event() {
    for reason in [
        "reset_requested (resumed after restart)",
        "reset_requested (resumed after the rule was added again)",
        "reset_requested arrived while the previous reset was running (resumed after restart)",
        "step 2/3 fp12345678 snapA: 100/1000 keys: reset_requested (resumed after restart)",
    ] {
        assert!(
            carried_requested_run(reason),
            "{reason:?} is the run this request started"
        );
    }
    for reason in [
        "",
        "reset_requested",
        "new rule",
        "new rule (resumed after restart)",
        "binlog position mysql-bin.000003:4 is no longer available",
        "reset_requested; restarted after the rule changed",
        // A wording that stacked: the boot carried this run twice, so the event the stream
        // replays is not what started it — the queued walk is.
        "reset_requested (resumed after restart) (resumed after restart)",
        // The word in the middle of a reason is not the reason.
        "the operator wrote reset_requested by hand (resumed after restart)",
    ] {
        assert!(
            !carried_requested_run(reason),
            "{reason:?} is a run the request did not start"
        );
    }
}

/// The other half of the carry-over arm's decision, the part the line cannot carry: whether
/// THIS BOOT still holds the rule's position. A rule that lost continuity gets a fresh
/// step-0 run from `lose_continuity` and this boot replays from the tail, not from at or
/// below the rule's confirmed point — so nothing a finished step read is covered, and even a
/// line this arm would otherwise resume continues nothing. `choose_start` passes `false` for
/// every rule in its `lost` set; this pins that the run then starts over, not continues.
#[test]
fn a_rule_that_lost_continuity_on_this_boot_restarts_its_carry_over_run() {
    let steps = || {
        vec![
            model::ResetStep {
                name: "announce".into(),
                kind: StepKind::Once,
                template: None,
            },
            model::ResetStep {
                name: "snapA".into(),
                kind: StepKind::Snapshot,
                template: None,
            },
            model::ResetStep {
                name: "snapB".into(),
                kind: StepKind::Snapshot,
                template: None,
            },
        ]
    };
    const FP: &str = "target|steps|template";
    let tok = format!("fp{}", fingerprint_digest(FP));
    // The very line that resumes at step 3 for a rule that kept its position.
    let line = format!("running: step 3/3 {tok} snapB: binlog position 4 is no longer available");
    assert_eq!(
        carried_reset_resume(true, &line, &steps(), FP),
        Some(2),
        "the line resumes for a rule that kept its position"
    );
    // The same line, the same rule, a boot that just lost its continuity: nothing resumes,
    // so the arm's `start_reset` leaves the run at step 0 and the walk goes from the first.
    assert_eq!(
        carried_reset_resume(false, &line, &steps(), FP),
        None,
        "a boot that lost the rule's position may not skip its finished steps over"
    );
    // Same for every reason, the two a run serving the request writes included: the
    // position, not the reason text, is what the boot checks (#200, #203, #209).
    for reason in [
        "first start",
        "new rule",
        "the server changed (a, b)",
        "reset_requested",
        "reset_requested arrived while the previous reset was running",
    ] {
        let line = format!("running: step 2/3 {tok} snapA: {reason}");
        assert_eq!(
            carried_reset_resume(true, &line, &steps(), FP),
            Some(1),
            "{reason:?} resumes with the position kept"
        );
        assert_eq!(
            carried_reset_resume(false, &line, &steps(), FP),
            None,
            "{reason:?} starts over once this boot lost the position"
        );
    }
}

// ---------------------------------------- the XA commit fence (the lazyview #319 mirror)

/// The engine's XA path, held to two guarantees it already gives and nothing proved:
///
/// * **A flush fences on the `XA COMMIT`'s own GTID.** [`Item::Gtid`] only *stages* a GTID
///   (`txn_gtid`); [`Item::XaEnd`] ends the transaction, so `end_txn` publishes the staged one
///   as `last_gtid` — the GTID [`Engine::spawn_flush`] puts in the flush's [`FenceSpec`] and
///   [`crate::action::fence`] waits for with `WAIT_FOR_EXECUTED_GTID_SET`. A fence left standing
///   on the `XA PREPARE`'s GTID (lazyview #319's gap on that side) would let the flush read the
///   rows as they were *before* the commit.
/// * **The branch's keys are marked by the commit itself, at the commit.** `XaEnd{commit: true}`
///   applies what `XA PREPARE` parked (`apply(xa.marks, &pos, &xa.start)`): the XA COMMIT's
///   position is the release point, the branch's own start is the floor, and no *later*
///   transaction is needed to wake the keys — lazyview #319's other half, where a tail commit's
///   keys waited for the next transaction to end.
///
/// The Items go into the real [`Engine::on_item`]: no server-side XA, no dump parsing. The rows'
/// marks are staged into `txn_marks` the way the rows arm stages them (`Engine::on_rows` fills
/// that same map from the decoded images; how a mark came to be is nothing to the fence, and a
/// real rows event needs a TABLE_MAP off a live stream). The `BinlogReader` exists for the
/// signature's sake: the arms these tests drive — `Gtid`, `XaStart`, `XaPrepare`, `XaEnd`,
/// `Commit` — never read from it (only `TableMap`, `Rows` and `Heartbeat` do).
///
/// What the flush carries is read from the real path rather than from a copy of `spawn_flush`'s
/// two lines: `spawn_flush` spawns `flush_job`, `flush_job` calls [`crate::action::fence`], and
/// the fence asks the server. So these tests hand it a GTID the server has never executed (and,
/// on the consistent-snapshot arm, a position it has not reached) and require the fence's own
/// failure to name it. Like the other engine tests that build a real `Engine`, they need the
/// suite's server and take it from [`crate::test_dsn`], the one gate: absent, they skip under
/// `make test` and fail under `make test-e2e-all`, the run that starts the servers.
struct XaEngine {
    e: Engine,
    rx: mpsc::UnboundedReceiver<Done>,
    /// A live dump connection, held only to satisfy `on_item`'s signature (see above).
    reader: BinlogReader,
    /// The server's own binlog file and its position when the fixture opened: every position a
    /// test feeds is that file with an offset, so "the server has not reached it" is the only
    /// claim the fence's wait is decided by.
    file: String,
    head: u64,
}

impl XaEngine {
    /// One item through the real `on_item` (and, for a TABLE_MAP, its async route half —
    /// these tests drive the XA arms, which answer `Done`).
    async fn drive(&mut self, item: Item) {
        match self.e.on_item(&self.reader, item) {
            Ok(OnItem::Done) => {}
            Ok(OnItem::Route {
                table_id,
                schema,
                table,
                tme,
            }) => self
                .e
                .on_table_map(table_id, schema, table, tme)
                .await
                .expect("the arm runs without error"),
            Err(e) => panic!("the arm runs without error: {e:#}"),
        }
    }

    /// A position past the server's head: `head + off`, in the server's own file. `off` beyond
    /// what the server can have executed makes the fence wait instead of answer.
    fn pos(&self, off: u64) -> Position {
        Position {
            file: self.file.clone(),
            pos: self.head + off,
        }
    }

    /// Stages the branch's marks as the rows arm leaves them: `marks` of one rule, keyed by the
    /// rule's own key spaces (the same `Buffer::locate` `apply` marks through).
    fn stage_rows(&mut self, keys: &[&str]) {
        let pairs: Vec<(key::SpaceId, key::Key)> = {
            let st = self.e.rules.get_mut(XA_RULE).expect("the rule");
            keys.iter().map(|k| st.buffer.locate(k)).collect()
        };
        let mut ids = IdSets::default();
        for (s, k) in pairs {
            ids.insert(s, k);
        }
        let m = Marks {
            ids,
            queries: IndexMap::new(),
            rows: keys.len() as u64,
            keys_hex: Some(false),
            request: false,
        };
        self.e.txn_marks.insert(XA_RULE.to_string(), m);
    }

    /// The rule's buffer, read-only.
    fn buffer(&self) -> &Buffer {
        &self.e.rules.get(XA_RULE).expect("the rule").buffer
    }

    /// The flush's fence outcome, from the spawned job's own `Done`: the fence ran against the
    /// server, so its answer (or its failure) is what the flush really carried.
    async fn flush_fired(&mut self) -> Fired {
        self.e.spawn_flush(XA_RULE);
        let done = tokio::time::timeout(Duration::from_secs(60), self.rx.recv())
            .await
            .expect("the job answers")
            .expect("the channel is open");
        assert_eq!(done.rule, XA_RULE, "the flush of the one rule");
        match done.outcome {
            Outcome::Flush { fired, .. } => fired,
            _ => panic!("a flush answers with a flush outcome"),
        }
    }
}

const XA_RULE: &str = "orders_sync";
/// An xid as the reader formats it (`lazyview::binlog::xid_string`).
const XA_ID: &str = "x'7431',x'',1";
/// The keys one branch marks: two, so "both marked" is told from "one marked".
const XA_KEYS: [&str; 2] = ["order-00001", "order-00002"];

/// A replica id of one fixture: the four tests run in parallel and the server drops a dump whose
/// `server_id` another dump already holds, so each connection gets its own. The base is this
/// process's, so a fixture never meets a sibling from another run.
fn xa_server_id() -> u32 {
    static NEXT: std::sync::atomic::AtomicU32 = std::sync::atomic::AtomicU32::new(0);
    let base = ((crate::time::unix_now() ^ std::process::id() as u64) % 40_000 + 20_000) as u32;
    base + NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
}

/// A real `Engine` with one watched rule and nothing in flight, on the suite's server.
///
/// `fence_flavor` is the flavor whose fence arm the test observes: the fence waits for a **GTID**
/// on the MySQL family and for a **consistent-snapshot position** on the flavors whose snapshot
/// position is a watermark ([`lazyview::source::snapshot_position_is_watermark`]), so which
/// half a server can answer is the server's own fact. The server is asked its product and a test
/// whose flavor it is not says so and skips — the suite's other server runs it. `None`: the test
/// observes no fence arm and runs on either server. The dump connection speaks the server's
/// flavor (it exists only to satisfy `on_item`'s signature).
async fn xa_engine(fence_flavor: Option<lazyview::source::Flavor>) -> Option<XaEngine> {
    let dsn = crate::test_dsn::dsn_or_skip("the XA commit-fence tests")?;
    let opts = lazyview::binlog::replica_opts(&dsn).expect("replica opts");
    let server_id = xa_server_id();
    let mut probe = mysql_async::Conn::new(opts.clone())
        .await
        .expect("connects (the suite's server)");
    let info = lazyview::binlog::server_info(&mut probe)
        .await
        .expect("the server reports its version and binlog settings");
    if let Some(need) = fence_flavor {
        if info.flavor != need {
            eprintln!(
                "LAZYWF_TEST_DSN is {} — this half of the XA commit fence belongs to the other \
                 server: the fence waits by GTID on the MySQL family and by consistent-snapshot \
                 position on MariaDB.",
                info.version
            );
            return None;
        }
    }
    let flavor = fence_flavor.unwrap_or(info.flavor);
    let head = lazyview::binlog::current_position(&mut probe)
        .await
        .expect("the server's binlog position");
    drop(probe);
    let control = mysql_async::Conn::new(opts.clone())
        .await
        .expect("the engine's control connection");
    let pool = mysql_async::Pool::new(dsn.as_str());
    let env = Arc::new(Env::new(
        pool.clone(),
        pool,
        flavor,
        std::time::Duration::ZERO,
        1,
    ));
    let reader = BinlogReader::connect(
        opts.clone(),
        server_id,
        flavor,
        &head,
        std::time::Duration::ZERO,
    )
    .await
    .expect("a dump connection (the arms these tests drive never read it)");
    let cfg = Config {
        dsn: dsn.clone(),
        binlog_dsn: dsn.clone(),
        query_dsn: dsn.clone(),
        query_account: false,
        schema: "lwf_xa_fence".into(),
        instance: "xa-fence-test".into(),
        server_id,
        server_id_fixed: true,
        health_addr: None,
        metrics_addr: None,
        heartbeat: std::time::Duration::from_secs(30),
        net_write_timeout: None,
        visibility_delay: std::time::Duration::ZERO,
        pool_size: 2,
        send_concurrency: 1,
        config_poll: std::time::Duration::from_secs(30),
        status_every: std::time::Duration::from_secs(5),
        max_backoff: std::time::Duration::from_secs(30),
        stop_grace: std::time::Duration::from_secs(5),
        pending_budget: 0,
        allowed_hosts: None,
        health_token: None,
        // A unit test's engine never names a telemetry file: the off path is what it runs on.
        otel_config_file: None,
    };
    let (tx, rx) = mpsc::unbounded_channel();
    let def = crate::model::RuleDef::placeholder(&crate::model::RawRule {
        name: XA_RULE.into(),
        enabled: true,
        ..Default::default()
    });
    let rule = Arc::new(Rule {
        def,
        fingerprint: String::new(),
        templates: crate::template::Templates::default(),
        selects: Vec::new(),
        triggers: Vec::new(),
        target: None,
        error: None,
        trigger_error: None,
    });
    let st = RuleState {
        rule,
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
    };
    let mut rules = BTreeMap::new();
    rules.insert(XA_RULE.to_string(), st);
    let now = Instant::now();
    let e = Engine {
        cfg,
        lock: "lwf-xa-fence-test".into(),
        opts: opts.clone(),
        binlog_opts: opts,
        control,
        env,
        gate: Arc::new(FireGate::default()),
        control_conn_id: None,
        next_control_try: now,
        lock_denies: 0,
        heal_conn_warned: false,
        flavor,
        identity: String::new(),
        lower_names: false,
        health: Arc::new(Health::new(None)),
        metrics: None,
        catalog: Catalog::default(),
        in_xa_txn: false,
        consumed: Consumed::new(flavor),
        stream_gtid: None,
        boundary: head.clone(),
        settled: head.clone(),
        in_txn: false,
        txn_foreign: false,
        last_gtid: None,
        txn_gtid: None,
        last_event_ts: 0,
        caught_up: true,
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
        next_poll: now,
        targets: HashMap::new(),
        routes: HashMap::new(),
        route_cache: RouteCache::default(),
        rules,
        saved: HashMap::new(),
        incarnations: 0,
        runs: 0,
        target_backoff: HashMap::new(),
        mismatched: HashSet::new(),
        catalog_failures: CatalogFailures::default(),
        column_warnings: HashSet::new(),
        binary_refusals: HashSet::new(),
        key_kinds: HashMap::new(),
        lossy_refusals: HashSet::new(),
        short_refusals: HashSet::new(),
        tx,
        next_publish: now,
        star_written: None,
        render_warnings: 0,
        invalid_keys: 0,
        filter_checked: HashSet::new(),
        binlog_filtered: BTreeSet::new(),
        stream_error: None,
        undecodable: UndecodableWatch::default(),
        clock: SourceClock {
            head_ts: crate::time::unix_now(),
            empty_ts: 0,
            ..SourceClock::default()
        },
        last_clock: now,
        buffered_keys: 0,
        bp: Backpressure::new(0),
    };
    Some(XaEngine {
        e,
        rx,
        reader,
        file: head.file,
        head: head.pos,
    })
}

/// A confirmed source change and the engine's own status save are different positions. The live
/// rule view can name the save's end after the action is confirmed; the saved and resume positions
/// must stay at the last source change so reading that save cannot arm another save.
#[tokio::test(flavor = "current_thread")]
async fn confirmed_through_crosses_own_status_transaction_after_confirmation() {
    let Some(mut x) = xa_engine(Some(Flavor::MySql)).await else {
        return;
    };
    let foreign_start = x.pos(100);
    let foreign_end = x.pos(200);
    let own_status_end = x.pos(300);
    x.e.boundary = foreign_start.clone();
    x.e.settled = foreign_start.clone();

    // The rows arm has staged a watched-table mark; mark the transaction foreign as its preceding
    // TABLE_MAP does in the real stream.
    x.stage_rows(&["order-00001"]);
    x.e.txn_foreign = true;
    x.drive(Item::Commit {
        pos: foreign_end.clone(),
    })
    .await;
    assert_eq!(x.e.settled, foreign_end);

    // Complete the real flush lane with a successful outcome without giving the spawned job a
    // runtime turn. The lane and the dedup generation are the production spawn_flush state.
    x.e.spawn_flush(XA_RULE);
    x.e.publish_figures(false);
    let pending = x.e.health.status();
    assert_eq!(
        pending["rules"][XA_RULE]["position"].as_str().unwrap(),
        foreign_start.to_string(),
        "an unconfirmed flush still holds the saved position"
    );
    assert_eq!(
        pending["rules"][XA_RULE]["confirmed_through"]
            .as_str()
            .unwrap(),
        foreign_start.to_string(),
        "an unconfirmed flush still holds the live position"
    );
    x.e.on_done(Done {
        rule: XA_RULE.to_string(),
        incarnation: 1,
        outcome: Outcome::Flush {
            fired: Fired {
                ok: 1,
                keys_done: 1,
                ..Default::default()
            },
            keep_queries: false,
            resolved: Vec::new(),
        },
    });
    assert_eq!(x.e.rules[XA_RULE].counters.actions_ok, 1);
    assert!(x.e.rules[XA_RULE].buffer.core.pinned().is_none());
    assert_eq!(x.e.rule_pos(&x.e.rules[XA_RULE]), foreign_end);

    // Read the engine's own status TABLE_MAP and its XID. The own-table arm must not make this a
    // foreign transaction, so boundary moves but settled does not.
    x.drive(Item::TableMap {
        table_id: u64::MAX,
        schema: x.e.cfg.schema.clone(),
        table: model::STATUS.into(),
        columns: 0,
    })
    .await;
    x.drive(Item::Commit {
        pos: own_status_end.clone(),
    })
    .await;
    assert_eq!(x.e.boundary, own_status_end);
    assert_eq!(x.e.settled, foreign_end);
    assert_eq!(x.e.resume_pos(), foreign_end);

    let writes = x.e.publish_figures(false);
    let saved = writes
        .iter()
        .find(|w| w.rule == XA_RULE)
        .expect("the confirmed rule row is published");
    assert_eq!(
        saved.pos, foreign_end,
        "the saved position excludes own bookkeeping"
    );
    let health = x.e.health.status();
    let shown = health["rules"][XA_RULE]["position"]
        .as_str()
        .expect("the saved rule position");
    assert_eq!(
        shown,
        foreign_end.to_string(),
        "the saved position still excludes own bookkeeping"
    );
    let confirmed = health["rules"][XA_RULE]["confirmed_through"]
        .as_str()
        .expect("the live confirmed position");
    assert_eq!(
        confirmed,
        own_status_end.to_string(),
        "after confirmation the live view can cross the own status transaction"
    );
}

/// The first resume on a new server identity has no real file position yet. Until the stream
/// reports one, the rule must not claim to have confirmed anything beyond the saved position.
#[tokio::test(flavor = "current_thread")]
async fn first_resume_on_new_identity_holds_confirmed_through_at_position() {
    let Some(mut x) = xa_engine(Some(Flavor::MySql)).await else {
        return;
    };
    let saved_rule = x.pos(100);
    let saved_instance = x.pos(200);
    let no_position = Position {
        file: String::new(),
        pos: 0,
    };
    x.e.settled = no_position.clone();
    x.e.boundary = no_position;
    x.e.saved.insert(
        XA_RULE.to_string(),
        crate::status::Saved {
            pos: Some(saved_rule.clone()),
            ..Default::default()
        },
    );
    x.e.saved.insert(
        crate::status::INSTANCE_ROW.to_string(),
        crate::status::Saved {
            pos: Some(saved_instance),
            ..Default::default()
        },
    );

    x.e.publish_figures(false);
    let health = x.e.health.status();
    assert_eq!(
        health["rules"][XA_RULE]["position"].as_str().unwrap(),
        saved_rule.to_string(),
        "the inherited position is the rule's position before the first real position"
    );
    assert_eq!(
        health["rules"][XA_RULE]["confirmed_through"]
            .as_str()
            .unwrap(),
        saved_rule.to_string(),
        "the first resume cannot confirm beyond the inherited position"
    );

    // The stream now reports real positions. A confirmed flush moves the saved position, and a
    // later status write may move only the live confirmed position.
    let foreign_start = x.pos(300);
    let foreign_end = x.pos(400);
    let own_status_end = x.pos(500);
    x.e.boundary = foreign_start.clone();
    x.e.settled = foreign_start.clone();
    x.stage_rows(&["order-00001"]);
    x.e.txn_foreign = true;
    x.drive(Item::Commit {
        pos: foreign_end.clone(),
    })
    .await;
    x.e.spawn_flush(XA_RULE);
    x.e.on_done(Done {
        rule: XA_RULE.to_string(),
        incarnation: 1,
        outcome: Outcome::Flush {
            fired: Fired {
                ok: 1,
                keys_done: 1,
                ..Default::default()
            },
            keep_queries: false,
            resolved: Vec::new(),
        },
    });
    assert_eq!(x.e.rules[XA_RULE].counters.actions_ok, 1);

    x.drive(Item::TableMap {
        table_id: u64::MAX,
        schema: x.e.cfg.schema.clone(),
        table: model::STATUS.into(),
        columns: 0,
    })
    .await;
    x.drive(Item::Commit {
        pos: own_status_end.clone(),
    })
    .await;
    x.e.publish_figures(false);
    let health = x.e.health.status();
    assert_eq!(
        health["rules"][XA_RULE]["position"].as_str().unwrap(),
        foreign_end.to_string(),
        "the saved position excludes the engine's own status transaction"
    );
    assert_eq!(
        health["rules"][XA_RULE]["confirmed_through"]
            .as_str()
            .unwrap(),
        own_status_end.to_string(),
        "after confirmation the live position crosses that bookkeeping transaction"
    );
}

/// A failed flush puts its marks back, so the live watermark cannot pass that transaction.
#[tokio::test(flavor = "current_thread")]
async fn confirmed_through_holds_after_a_failed_flush() {
    let Some(mut x) = xa_engine(Some(Flavor::MySql)).await else {
        return;
    };
    let foreign_start = x.pos(100);
    let foreign_end = x.pos(200);
    x.e.boundary = foreign_start.clone();
    x.e.settled = foreign_start.clone();
    x.stage_rows(&["order-00001"]);
    x.e.txn_foreign = true;
    x.drive(Item::Commit {
        pos: foreign_end.clone(),
    })
    .await;

    x.e.spawn_flush(XA_RULE);
    x.e.on_done(Done {
        rule: XA_RULE.to_string(),
        incarnation: 1,
        outcome: Outcome::Flush {
            fired: Fired::failed(vec!["order-00001".into()]),
            keep_queries: true,
            resolved: Vec::new(),
        },
    });
    x.e.publish_figures(false);
    let health = x.e.health.status();
    assert_eq!(
        health["rules"][XA_RULE]["confirmed_through"]
            .as_str()
            .unwrap(),
        foreign_start.to_string(),
        "a failed flush leaves the transaction unconfirmed"
    );
    assert_eq!(
        health["rules"][XA_RULE]["position"].as_str().unwrap(),
        foreign_start.to_string(),
        "the saved position has the same unconfirmed floor"
    );
}

/// A freeze floor applies to the live watermark as well as the saved one.
#[tokio::test(flavor = "current_thread")]
async fn confirmed_through_holds_at_a_frozen_position() {
    let Some(mut x) = xa_engine(Some(Flavor::MySql)).await else {
        return;
    };
    let frozen = x.pos(100);
    let foreign_end = x.pos(200);
    let own_status_end = x.pos(300);
    x.e.boundary = own_status_end;
    x.e.settled = foreign_end;
    x.e.rules.get_mut(XA_RULE).unwrap().frozen_at = Some(frozen.clone());

    x.e.publish_figures(false);
    let health = x.e.health.status();
    assert_eq!(
        health["rules"][XA_RULE]["confirmed_through"]
            .as_str()
            .unwrap(),
        frozen.to_string(),
        "a frozen rule cannot report changes after its freeze"
    );
    assert_eq!(
        health["rules"][XA_RULE]["position"].as_str().unwrap(),
        frozen.to_string(),
        "the saved position keeps the same freeze floor"
    );
}

/// (a) The `XA COMMIT` fences on its own GTID and marks its keys itself. `Gtid g1 · XaStart ·
/// rows · XaPrepare · Gtid g2 · XaEnd{commit: true}`, and nothing after the commit: `last_gtid`
/// moves from g1 (which `XA PREPARE` published) to **g2** at the `XaEnd` alone, the boundary
/// becomes the XA COMMIT's own position, and the branch's two keys are pending there with the
/// branch's start as the floor. Then the flush goes out through the real `spawn_flush`, and the
/// fence's own failure names g2 and not g1 — the flush waited for the commit, not for the
/// prepare.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_xa_commit_fences_on_its_own_gtid() {
    let Some(mut x) = xa_engine(Some(lazyview::source::Flavor::MySql)).await else {
        return;
    };
    let (g1, g2) = (
        "11111111-1111-1111-1111-111111111111:1",
        "22222222-2222-2222-8222-222222222222:2",
    );
    let (prepare, commit) = (x.pos(200), x.pos(300));
    let start = x.e.boundary.clone();

    x.drive(Item::Gtid { gtid: g1.into() }).await;
    assert_eq!(x.e.last_gtid, None, "a staged GTID fences on nothing");
    x.drive(Item::XaStart { xid: XA_ID.into() }).await;
    assert!(x.e.in_txn, "the branch is open");
    x.stage_rows(&XA_KEYS);
    x.drive(Item::XaPrepare {
        xid: XA_ID.into(),
        pos: prepare.clone(),
    })
    .await;
    assert_eq!(
        x.e.last_gtid.as_deref(),
        Some(g1),
        "XA PREPARE ended the branch's transaction, so the staged g1 is what a flush would wait on now"
    );
    assert!(
        x.buffer().is_empty(),
        "prepared rows are not visible: their marks wait, unmarked"
    );
    assert_eq!(x.e.xa_pending.len(), 1, "the branch waits with its marks");

    // The commit itself: its GTID first, then the XA END. No third transaction.
    x.drive(Item::Gtid { gtid: g2.into() }).await;
    assert_eq!(
        x.e.last_gtid.as_deref(),
        Some(g1),
        "the commit's GTID is only staged: a fence still reads the prepare's, so a flush here \
         would read the rows as they stood before the commit"
    );
    x.drive(Item::XaEnd {
        xid: XA_ID.into(),
        commit: true,
        pos: commit.clone(),
    })
    .await;

    assert_eq!(
        x.e.last_gtid.as_deref(),
        Some(g2),
        "the XA COMMIT's own GTID, not the prepare's and not an older one"
    );
    assert_eq!(x.e.boundary, commit, "the commit is a resumable boundary");
    assert_eq!(x.e.settled, commit, "and it settles the stream");
    assert!(!x.e.in_txn, "the branch is closed");
    assert!(x.e.xa_pending.is_empty(), "nothing waits after the commit");
    assert_eq!(x.buffer().pending_keys(), 2, "the branch's keys are marked");
    assert_eq!(
        x.buffer().core.pinned(),
        Some(&start),
        "marked at the commit and pinned at the branch's own start (the XA floor)"
    );

    // The flush, on the real path: its fence is handed g2, which this server has never executed,
    // so the fence can only answer by waiting on it — and its failure says so by name.
    let fired = x.flush_fired().await;
    let err = fired.error.expect("a fence for an unseen GTID fails");
    assert!(
        err.contains(g2),
        "the flush's fence did not wait for the XA COMMIT's GTID: {err}"
    );
    assert!(
        !err.contains(g1),
        "the flush's fence waited for the prepare's GTID (lazyview #319): {err}"
    );
    assert_eq!(
        fired
            .failed_keys
            .iter()
            .map(String::as_str)
            .collect::<BTreeSet<_>>(),
        XA_KEYS.iter().copied().collect::<BTreeSet<_>>(),
        "the keys go back for the retry"
    );
    assert_eq!(
        x.buffer().core.pinned(),
        Some(&start),
        "a generation in flight keeps pinning the floor"
    );
}

/// (b) The same branch, `XA ROLLBACK`ed: the marks `XA PREPARE` parked are dropped, so nothing
/// is pending, nothing holds the rule's position, and there is no flush to wait for anything
/// (`due()` says nothing is due and the buffer is empty — a flush that cannot start fences on
/// nothing).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_xa_rollback_marks_no_keys_and_waits_for_nothing() {
    // No fence arm is observed here (nothing reaches one), so either server runs it.
    let Some(mut x) = xa_engine(None).await else {
        return;
    };
    let prepare = x.pos(200);
    let rollback = x.pos(300);

    x.drive(Item::Gtid {
        gtid: "11111111-1111-1111-1111-111111111111:1".into(),
    })
    .await;
    x.drive(Item::XaStart { xid: XA_ID.into() }).await;
    x.stage_rows(&XA_KEYS);
    x.drive(Item::XaPrepare {
        xid: XA_ID.into(),
        pos: prepare.clone(),
    })
    .await;
    assert_eq!(x.buffer().pending_keys(), 0);
    assert_eq!(x.e.xa_pending.len(), 1, "the branch holds its marks");

    x.drive(Item::Gtid {
        gtid: "33333333-3333-3333-8333-333333333333:3".into(),
    })
    .await;
    x.drive(Item::XaEnd {
        xid: XA_ID.into(),
        commit: false,
        pos: rollback.clone(),
    })
    .await;

    assert_eq!(x.buffer().pending_keys(), 0, "a rollback marks no keys");
    assert!(x.buffer().is_empty(), "nothing is pending at all");
    assert_eq!(
        x.buffer().core.pinned(),
        None,
        "and nothing holds the rule's position"
    );
    assert_eq!(
        x.buffer()
            .due(Duration::from_millis(100), Duration::from_secs(5)),
        None,
        "no flush is due, so there is no fence to wait for anything"
    );
    assert!(x.e.xa_pending.is_empty(), "the branch is gone");
    assert!(x.e.xa_current.is_none(), "and none is open");
    assert!(x.e.txn_marks.is_empty(), "no marks were left behind");
    assert_eq!(
        x.e.boundary, rollback,
        "the rollback is still a resumable boundary: nothing changed, so the stream may resume \
         past it"
    );
}

/// (c) A one-phase XA (`XA COMMIT … ONE PHASE`) behaves exactly like an ordinary commit. The
/// reader has no XA item for it at all: on MySQL/Percona the branch opens with
/// `Item::XaStart` (the `XA START` query) and the one-phase commit is `Item::Commit { pos }` —
/// the `XA_PREPARE` event whose `one_phase` flag is set maps to `Commit`
/// (`ty::XA_PREPARE` in `src/binlog/stream.rs`), and the statement form
/// `XA COMMIT x'31',X'',1 ONE PHASE` classifies as `QueryKind::TxnEnd`, which `on_query` maps to
/// the same `Item::Commit` (`src/binlog/tests.rs` holds both spellings). MariaDB logs it as a
/// plain transaction, so it yields no `XaStart` either. Both shapes are driven here, because the
/// MySQL shape is the one that could strand keys: `XaStart` takes `txn_marks` away, and
/// `Item::Commit` drops `xa_current`, so only the commit's own `apply` can mark them.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_one_phase_xa_commit_fences_like_an_ordinary_commit() {
    for with_xa_start in [true, false] {
        let Some(mut x) = xa_engine(Some(lazyview::source::Flavor::MySql)).await else {
            return;
        };
        let gtid = "44444444-4444-4444-8444-444444444444:4";
        let commit = x.pos(300);
        let start = x.e.boundary.clone();
        let shape = if with_xa_start {
            "MySQL shape (XaStart … one-phase Commit)"
        } else {
            "MariaDB shape (an ordinary transaction)"
        };

        x.drive(Item::Gtid { gtid: gtid.into() }).await;
        if with_xa_start {
            x.drive(Item::XaStart { xid: XA_ID.into() }).await;
        }
        x.stage_rows(&XA_KEYS);
        x.drive(Item::Commit {
            pos: commit.clone(),
        })
        .await;

        assert_eq!(
            x.e.last_gtid.as_deref(),
            Some(gtid),
            "{shape}: the commit publishes its own GTID, as an ordinary commit does"
        );
        assert_eq!(x.e.boundary, commit, "{shape}: the commit is the boundary");
        assert!(!x.e.in_txn, "{shape}: the transaction is closed");
        assert!(x.e.xa_current.is_none(), "{shape}: no branch is left open");
        assert_eq!(
            x.buffer().pending_keys(),
            2,
            "{shape}: the rows are marked by the commit itself"
        );
        assert_eq!(
            x.buffer().core.pinned(),
            Some(&start),
            "{shape}: pinned at the transaction's start, as an ordinary commit pins"
        );

        let fired = x.flush_fired().await;
        let err = fired
            .error
            .expect("a fence for an unseen GTID fails")
            .to_string();
        assert!(
            err.contains(gtid),
            "{shape}: the fence waits on the commit's GTID: {err}"
        );
    }
}

/// (a′) The position half of the same fence, on the arm a flavor whose consistent-snapshot
/// position is a watermark waits by — MariaDB's: the flush's [`FenceSpec`] carries the **XA
/// COMMIT's own position**, so the fence waits up to that and not to the `XA PREPARE`'s. The
/// position is pushed past the server's head so the wait has to time out, and its failure names
/// the position the flush carried. The MySQL family decides its fence by GTID (test (a)) and
/// never by the raw binlog write position — `crate::action::fence` says why — so this half runs
/// on the suite's MariaDB and says so on the other server.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_xa_commit_fences_at_its_own_position() {
    let Some(mut x) = xa_engine(Some(lazyview::source::Flavor::MariaDb)).await else {
        return;
    };
    // A GTID is of no use on this arm (it waits by position); the offset is what the wait is
    // decided by, so the commit is put far past the head.
    let prepare = x.pos(200);
    let commit = x.pos(10_000_000);
    let start = x.e.boundary.clone();

    x.drive(Item::Gtid {
        gtid: "1-1-1001".into(),
    })
    .await;
    x.drive(Item::XaStart { xid: XA_ID.into() }).await;
    x.stage_rows(&XA_KEYS);
    x.drive(Item::XaPrepare {
        xid: XA_ID.into(),
        pos: prepare.clone(),
    })
    .await;
    x.drive(Item::XaEnd {
        xid: XA_ID.into(),
        commit: true,
        pos: commit.clone(),
    })
    .await;
    assert_eq!(x.e.boundary, commit, "the commit is the boundary");
    assert_eq!(x.buffer().pending_keys(), 2, "the branch's keys are marked");

    let fired = x.flush_fired().await;
    let err = fired
        .error
        .expect("a fence for a position ahead of the server fails");
    assert!(
        err.contains(&commit.to_string()),
        "the flush did not fence at the XA COMMIT's position {commit}: {err}"
    );
    assert!(
        !err.contains(&prepare.to_string()),
        "the flush fenced at the prepare's position: {err}"
    );
    assert_eq!(
        x.buffer().core.pinned(),
        Some(&start),
        "and the floor stayed at the branch's start while it waited"
    );
}

/// Mirrors lazyview's `a_failing_catalog_lookup_names_the_table_once_per_error_kind` (#517) for
/// lazywf's [`CatalogFailures`]. A catalog lookup that fails to answer at the
/// [`Engine::on_table_map`] boundary hands the error to the stream loop, which ends the round and
/// dials the reader again at the boundary — the same `TABLE_MAP` is asked again once per round,
/// until the fault heals or the attempts are spent (that half of the loop is
/// `a_failed_item_ends_the_round_and_rereads_from_the_boundary`). So what the operator needs is
/// the reason on the log: the loop's own WARN names the error and the position, this latch's
/// line names the table and the kind, once per `(table, kind)`. The first failure of a kind
/// writes one line naming both; the re-reads of that kind write no further line; a different
/// kind for the same table is a new question and earns one more line, then silence; a different
/// table is its own question; and once the catalog answers the table again the same kind is a
/// fresh line. The round's fate never depended on any of this — the caller hands the error on
/// whatever `report` returns.
#[test]
fn a_failing_catalog_lookup_names_the_table_once_per_error_kind() {
    let items = ("db".to_string(), "items".to_string());
    let other = ("db".to_string(), "orders".to_string());
    let reset = "reading the columns of `db`.`items`: connection reset by peer (os error 104)";
    let timeout = "control statement `reading the columns of the watched table` did not answer \
                   within 10s";

    // Runs `f` under a WARN subscriber and returns the lines it wrote.
    let capture = |f: &mut dyn FnMut()| {
        let out = Captured::default();
        let sub = tracing_subscriber::fmt()
            .with_writer(out.clone())
            .with_max_level(tracing::Level::WARN)
            .finish();
        log_capture::with_default(sub, f);
        let text = String::from_utf8(out.0.lock().unwrap().clone())
            .unwrap()
            .lines()
            .map(str::to_string)
            .collect::<Vec<String>>();
        text
    };

    let mut l = CatalogFailures::default();

    // The first failure of a table is one line, naming both the table and the error.
    let lines = capture(&mut || {
        assert!(l.report(&items, reset), "the first failure is named");
    });
    assert_eq!(lines.len(), 1, "one line for one new failure: {lines:?}");
    assert!(
        lines[0].contains("`db`.`items`"),
        "the line names the table: {:?}",
        lines[0]
    );
    assert!(
        lines[0].contains(reset),
        "the line names the error: {:?}",
        lines[0]
    );

    // The round ends at the failed `TABLE_MAP` and the reader dials again at the same boundary:
    // 200 re-reads of the SAME kind cost no further line (each re-read happens on its own,
    // whether or not this latch ever answered).
    let lines = capture(&mut || {
        for _ in 0..200 {
            assert!(!l.report(&items, reset));
        }
    });
    assert!(
        lines.is_empty(),
        "a repeat of a named kind is silent: {lines:?}"
    );

    // A different kind for the same table is a new question — named, once, then silent.
    let lines = capture(&mut || {
        assert!(l.report(&items, timeout), "a new kind is a new question");
        assert!(!l.report(&items, timeout));
    });
    assert_eq!(lines.len(), 1, "a new kind earns one line: {lines:?}");
    assert!(lines[0].contains(timeout), "and names it: {:?}", lines[0]);

    // A different table is its own question, even under a kind named for another.
    let lines = capture(&mut || {
        assert!(l.report(&other, reset));
    });
    assert_eq!(lines.len(), 1);
    assert!(
        lines[0].contains("`db`.`orders`"),
        "by its own table: {:?}",
        lines[0]
    );

    // The catalog answered the table again: its latch is dropped, so a later outage of the very
    // same kind is a fresh line, not silence.
    l.answered(&items);
    let lines = capture(&mut || {
        assert!(
            l.report(&items, reset),
            "re-armed once the catalog answered"
        );
    });
    assert_eq!(lines.len(), 1);

    // Answering a table nothing was latched for changes nothing (and is the free path: the map
    // is not even hashed).
    l.answered(&("db".to_string(), "never_failed".to_string()));
    let lines = capture(&mut || {
        assert!(!l.report(&items, reset), "still named, still silent");
    });
    assert!(lines.is_empty());

    // The latch is bounded: a source minting a fresh message every re-ask is named up to the
    // cap, then silent. The re-asks never depended on this, so a faulted table keeps asking.
    let mut big = CatalogFailures::default();
    let named = (0..(MAX_CATALOG_WARN_KINDS + 50))
        .filter(|i| big.report(&items, &format!("catalog fault {i}")))
        .count();
    assert_eq!(
        named, MAX_CATALOG_WARN_KINDS,
        "at most the cap are named for one table, however many distinct kinds arrive"
    );
}

// ---- INCIDENT group-end tests ---------------------------------------------------------

/// The GTID for the engine's flavor: MySQL uses UUID:seq, MariaDB uses domain-server-seq.
fn gtid_for(flavor: lazyview::source::Flavor, n: u64) -> String {
    match flavor {
        lazyview::source::Flavor::MySql | lazyview::source::Flavor::Percona => {
            format!("aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa:{n}")
        }
        lazyview::source::Flavor::MariaDb => format!("1-1-{n}"),
        _ => format!("aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa:{n}"),
    }
}

/// (a) GTID, rows, INCIDENT, then quiet: the INCIDENT ends the group the way a commit does.
/// `in_txn` is false, the boundary moves to the INCIDENT's position, the GTID joins the
/// consumed set, and the marks read before the INCIDENT are applied at the INCIDENT itself.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_incident_ends_the_group_like_a_commit() {
    let Some(mut x) = xa_engine(None).await else {
        return;
    };
    let gtid = gtid_for(x.e.flavor, 1);
    let incident_pos = x.pos(200);
    let start = x.e.boundary.clone();

    x.drive(Item::Gtid { gtid: gtid.clone() }).await;
    assert!(x.e.in_txn, "the GTID opened a transaction");
    x.stage_rows(&XA_KEYS);
    x.drive(Item::Incident {
        pos: incident_pos.clone(),
    })
    .await;

    assert!(!x.e.in_txn, "the INCIDENT ended the transaction");
    assert_eq!(
        x.e.boundary, incident_pos,
        "the boundary moved to the INCIDENT's position"
    );
    assert_eq!(
        x.e.last_gtid.as_deref(),
        Some(gtid.as_str()),
        "the INCIDENT's GTID was published as last_gtid"
    );
    let sid = match x.e.flavor {
        lazyview::source::Flavor::MariaDb => "1-1".to_string(),
        _ => gtid.split(':').next().unwrap().to_string(),
    };
    assert!(
        x.e.consumed.set.contains_key(&sid),
        "the INCIDENT's GTID joined the consumed set"
    );
    // Assert the exact interval contains sequence 1.
    let iv = x.e.consumed.set.get(&sid).expect("key present");
    assert!(
        iv.iter().any(|&(lo, hi)| lo <= 1 && 1 <= hi),
        "interval contains sequence 1: {iv:?}"
    );
    assert_eq!(
        x.buffer().pending_keys(),
        2,
        "the marks read before the INCIDENT were applied at the INCIDENT"
    );
    assert_eq!(
        x.buffer().core.pinned(),
        Some(&start),
        "pinned at the transaction's start, as an ordinary commit pins"
    );
    assert!(x.e.txn_marks.is_empty(), "no marks were left behind");
}

/// (a2) GTID then INCIDENT with no rows: the group is foreign even without a TABLE_MAP, so the
/// settled position moves to the INCIDENT as well as the boundary. This is the e2e gap found by
/// `purged_binlog_incident_ends_the_group_and_moves_the_rule_past_it`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_incident_without_rows_settles_the_position() {
    let Some(mut x) = xa_engine(None).await else {
        return;
    };
    let incident_pos = x.pos(200);
    let settled_before = x.e.settled.clone();

    x.drive(Item::Gtid {
        gtid: gtid_for(x.e.flavor, 1),
    })
    .await;
    assert!(!x.e.txn_foreign, "the GTID alone is not foreign");
    x.drive(Item::Incident {
        pos: incident_pos.clone(),
    })
    .await;

    assert!(!x.e.in_txn, "the INCIDENT ended the transaction");
    assert_eq!(
        x.e.boundary, incident_pos,
        "the boundary moved to the INCIDENT's position"
    );
    assert_eq!(
        x.e.settled, incident_pos,
        "a GTID-only INCIDENT is foreign and settles the position"
    );
    assert_ne!(x.e.settled, settled_before, "the position actually moved");
}

/// (b) GTID, rows (keys A), INCIDENT, GTID, rows (keys B), COMMIT: both GTIDs are consumed,
/// and the marks do not leak between groups. After the INCIDENT, exactly keys A are pending
/// and pinned at the first group's start. After the COMMIT, keys B are pending (applied at
/// the second group's own commit) and keys A are gone (they were applied at the INCIDENT).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_incident_does_not_leak_marks_into_the_next_group() {
    let Some(mut x) = xa_engine(None).await else {
        return;
    };
    let flavor = x.e.flavor;
    let (g1, g2) = match flavor {
        // MariaDB: different server ids so each group has its own consumed-set key.
        lazyview::source::Flavor::MariaDb => ("1-1-1".to_string(), "1-2-1".to_string()),
        _ => (
            "bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb:1".to_string(),
            "cccccccc-cccc-4ccc-8ccc-cccccccccccc:2".to_string(),
        ),
    };
    let (incident_pos, commit_pos) = (x.pos(200), x.pos(400));
    let keys_a = ["order-a1", "order-a2"];
    let keys_b = ["order-b1", "order-b2"];
    let start = x.e.boundary.clone();

    // First group: GTID + rows (keys A) + INCIDENT.
    x.drive(Item::Gtid { gtid: g1.clone() }).await;
    x.stage_rows(&keys_a);
    x.drive(Item::Incident {
        pos: incident_pos.clone(),
    })
    .await;
    assert!(!x.e.in_txn, "the INCIDENT ended the first group");
    assert_eq!(
        x.buffer().pending_keys(),
        2,
        "keys A were applied at the INCIDENT"
    );
    assert_eq!(
        x.buffer().core.pinned(),
        Some(&start),
        "keys A are pinned at the first group's start"
    );

    // Second group: GTID + rows (keys B) + COMMIT.
    x.drive(Item::Gtid { gtid: g2.clone() }).await;
    assert!(x.e.in_txn, "the second GTID opened a new transaction");
    x.stage_rows(&keys_b);
    x.drive(Item::Commit {
        pos: commit_pos.clone(),
    })
    .await;

    assert_eq!(
        x.e.last_gtid.as_deref(),
        Some(g2.as_str()),
        "the second group's GTID is the last one"
    );
    let (sid1, sid2) = match flavor {
        // MariaDB: key is "domain-server" (first two components).
        lazyview::source::Flavor::MariaDb => ("1-1".to_string(), "1-2".to_string()),
        _ => (
            g1.split(':').next().unwrap().to_string(),
            g2.split(':').next().unwrap().to_string(),
        ),
    };
    assert!(
        x.e.consumed.set.contains_key(&sid1),
        "the first group's GTID joined the consumed set at the INCIDENT"
    );
    assert!(
        x.e.consumed.set.contains_key(&sid2),
        "the second group's GTID joined the consumed set at the COMMIT"
    );
    // Assert the exact interval contents, not just key presence.
    match flavor {
        lazyview::source::Flavor::MariaDb => {
            // Key "1-1" should have interval containing 1; key "1-2" should have interval containing 1.
            let iv1 = x.e.consumed.set.get(&sid1).expect("key 1-1 present");
            assert!(
                iv1.iter().any(|&(lo, hi)| lo <= 1 && 1 <= hi),
                "key 1-1 interval contains sequence 1: {iv1:?}"
            );
            let iv2 = x.e.consumed.set.get(&sid2).expect("key 1-2 present");
            assert!(
                iv2.iter().any(|&(lo, hi)| lo <= 1 && 1 <= hi),
                "key 1-2 interval contains sequence 1: {iv2:?}"
            );
        }
        _ => {
            // MySQL: each UUID's interval should contain its own sequence number.
            let iv1 = x.e.consumed.set.get(&sid1).expect("key for g1 present");
            assert!(
                iv1.iter().any(|&(lo, hi)| lo <= 1 && 1 <= hi),
                "g1's interval contains sequence 1: {iv1:?}"
            );
            let iv2 = x.e.consumed.set.get(&sid2).expect("key for g2 present");
            assert!(
                iv2.iter().any(|&(lo, hi)| lo <= 2 && 2 <= hi),
                "g2's interval contains sequence 2: {iv2:?}"
            );
        }
    }
    assert_eq!(
        x.buffer().pending_keys(),
        4,
        "keys A (from the INCIDENT) and keys B (from the COMMIT) are both pending"
    );
    assert_eq!(
        x.e.boundary, commit_pos,
        "the boundary is the COMMIT's position"
    );
}

/// (c) The counter counts: each INCIDENT increments `lazywf_binlog_incidents_total`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_incident_counts_the_counter() {
    let Some(mut x) = xa_engine(None).await else {
        return;
    };
    // The engine built by xa_engine has `metrics: None`, so the counter is on the engine
    // itself, not on a Metrics registry. We read the engine's counter field.
    let flavor = x.e.flavor;
    let gtid = gtid_for(flavor, 1);
    let incident_pos = x.pos(200);

    x.drive(Item::Gtid { gtid }).await;
    x.drive(Item::Incident {
        pos: incident_pos.clone(),
    })
    .await;

    assert_eq!(
        x.e.binlog_incidents, 1,
        "the INCIDENT incremented the engine's counter"
    );

    // A second INCIDENT counts again.
    let gtid2 = gtid_for(flavor, 2);
    let incident_pos2 = x.pos(300);
    x.drive(Item::Gtid { gtid: gtid2 }).await;
    x.drive(Item::Incident {
        pos: incident_pos2.clone(),
    })
    .await;
    assert_eq!(
        x.e.binlog_incidents, 2,
        "the second INCIDENT incremented the counter again"
    );
}

// ---- Round-end mid-transaction forgetfulness (lazyview #928) ---------------

/// (a) GTID g1, rows, the round ends mid-transaction, then an INCIDENT with no GTID of its
/// own: g1 must NOT join the consumed set. The INCIDENT ends an empty group.
///
/// On main, `end_stream_round` clears `in_txn`, the table map, `txn_marks` and `xa_current`
/// but NOT `txn_gtid`. The INCIDENT's `end_group` -> `end_txn` moves the stale `txn_gtid`
/// into `last_gtid` and commits it to the consumed set, so g1 joins the set at the INCIDENT's
/// boundary instead of at its own commit. The test fails on main.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_round_end_mid_transaction_forgets_the_pending_gtid() {
    let Some(mut x) = xa_engine(None).await else {
        return;
    };
    let gtid = gtid_for(x.e.flavor, 1);
    let incident_pos = x.pos(200);

    x.drive(Item::Gtid { gtid: gtid.clone() }).await;
    assert!(x.e.in_txn, "the GTID opened a transaction");
    x.stage_rows(&XA_KEYS);

    // The round ends mid-transaction: the engine calls end_stream_round at the tail of
    // the stream loop (src/engine.rs, the `end_stream_round` idiom).
    super::end_stream_round(
        &mut x.e.clock,
        &mut x.e.caught_up,
        &mut x.e.in_txn,
        &mut x.e.table_ids,
        &mut x.e.txn_marks,
        &mut x.e.xa_current,
        &mut x.e.txn_gtid,
        &mut x.e.in_xa_txn,
        &mut x.e.txn_foreign,
    );

    // The pending GTID must be forgotten with the round.
    assert!(
        x.e.txn_gtid.is_none(),
        "the round end forgot the pending GTID (lazyview #928): txn_gtid was {:?}",
        x.e.txn_gtid
    );

    // An INCIDENT with no GTID of its own arrives in the next round.
    x.drive(Item::Incident {
        pos: incident_pos.clone(),
    })
    .await;

    // g1 must NOT be in the consumed set: the INCIDENT ended an empty group.
    let sid = match x.e.flavor {
        lazyview::source::Flavor::MariaDb => "1-1".to_string(),
        _ => gtid.split(':').next().unwrap().to_string(),
    };
    let seq = 1u64;
    let in_set =
        x.e.consumed
            .set
            .get(&sid)
            .map(|ivs| ivs.iter().any(|&(lo, hi)| lo <= seq && seq <= hi))
            .unwrap_or(false);
    assert!(
        !in_set,
        "g1 must NOT be in the consumed set after a round end + INCIDENT: sid={sid}, set={:?}",
        x.e.consumed.set
    );
}

/// (b) GTID g1, rows, the round ends, an INCIDENT with no GTID, then g1's transaction read
/// again from its GTID to its COMMIT: after the INCIDENT g1 is NOT in the consumed set (the
/// INCIDENT ended an empty group), and after the COMMIT g1 IS in the set at its own commit,
/// and its keys fire.
///
/// On main, the INCIDENT commits the stale g1 into the consumed set (see test a), so the
/// first assertion below fails on main.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_round_end_then_reread_consumes_the_gtid_at_its_own_commit() {
    let Some(mut x) = xa_engine(None).await else {
        return;
    };
    let gtid = gtid_for(x.e.flavor, 1);
    let (incident_pos, commit_pos) = (x.pos(200), x.pos(400));
    let keys = ["order-r1", "order-r2"];
    let sid = match x.e.flavor {
        lazyview::source::Flavor::MariaDb => "1-1".to_string(),
        _ => gtid.split(':').next().unwrap().to_string(),
    };
    let seq = 1u64;
    let in_set = |x: &XaEngine| {
        x.e.consumed
            .set
            .get(&sid)
            .map(|ivs| ivs.iter().any(|&(lo, hi)| lo <= seq && seq <= hi))
            .unwrap_or(false)
    };

    // Round 1: GTID g1 + rows, then the round ends mid-transaction.
    x.drive(Item::Gtid { gtid: gtid.clone() }).await;
    x.stage_rows(&keys);
    super::end_stream_round(
        &mut x.e.clock,
        &mut x.e.caught_up,
        &mut x.e.in_txn,
        &mut x.e.table_ids,
        &mut x.e.txn_marks,
        &mut x.e.xa_current,
        &mut x.e.txn_gtid,
        &mut x.e.in_xa_txn,
        &mut x.e.txn_foreign,
    );

    // Round 2: an INCIDENT with no GTID of its own.
    x.drive(Item::Incident {
        pos: incident_pos.clone(),
    })
    .await;

    // After the INCIDENT, g1 must NOT be in the consumed set. On main the INCIDENT's
    // end_group -> end_txn moved the stale txn_gtid into the set; the fix forgets it
    // at the round end, so the INCIDENT ends an empty group.
    assert!(
        !in_set(&x),
        "after the INCIDENT, g1 must NOT be in the consumed set: sid={sid}, set={:?}",
        x.e.consumed.set
    );

    // Now g1's transaction is read again from its GTID to its COMMIT.
    x.drive(Item::Gtid { gtid: gtid.clone() }).await;
    assert!(x.e.in_txn, "the second GTID opened the transaction again");
    x.stage_rows(&keys);
    x.drive(Item::Commit {
        pos: commit_pos.clone(),
    })
    .await;

    // At its own commit, g1 joins the consumed set.
    assert!(
        in_set(&x),
        "after the COMMIT, g1 must be in the consumed set: sid={sid}, set={:?}",
        x.e.consumed.set
    );

    // The keys fire at the COMMIT (applied by end_group -> apply).
    assert_eq!(
        x.buffer().pending_keys(),
        2,
        "the keys fired at the transaction's own commit"
    );
}

/// (c) `in_xa_txn` and `txn_foreign` are false after a round ends mid-transaction.
///
/// On main, `end_stream_round` does not touch `in_xa_txn` or `txn_foreign`: both survive
/// the round and leak into the next one. The test fails on main.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_round_end_mid_transaction_clears_the_xa_and_foreign_flags() {
    let Some(mut x) = xa_engine(None).await else {
        return;
    };

    // Simulate a half-read XA transaction with foreign (non-status) rows.
    x.e.in_xa_txn = true;
    x.e.txn_foreign = true;
    x.e.in_txn = true;
    x.e.txn_gtid = Some(gtid_for(x.e.flavor, 1));

    super::end_stream_round(
        &mut x.e.clock,
        &mut x.e.caught_up,
        &mut x.e.in_txn,
        &mut x.e.table_ids,
        &mut x.e.txn_marks,
        &mut x.e.xa_current,
        &mut x.e.txn_gtid,
        &mut x.e.in_xa_txn,
        &mut x.e.txn_foreign,
    );

    assert!(
        !x.e.in_xa_txn,
        "the round end cleared in_xa_txn (lazyview #928): it was true"
    );
    assert!(
        !x.e.txn_foreign,
        "the round end cleared txn_foreign (lazyview #928): it was true"
    );
    assert!(
        x.e.txn_gtid.is_none(),
        "the round end cleared txn_gtid (lazyview #928): it was {:?}",
        x.e.txn_gtid
    );
}
