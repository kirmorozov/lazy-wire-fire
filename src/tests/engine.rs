use super::*;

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
    tracing::subscriber::with_default(sub, || {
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
        vec![("1:SELECT 1:[]".to_string(), q.clone())],
        "the payload rides the flush, keyed by the same id"
    );
    assert!(b.queries.is_empty());
    b.core.done(Vec::new(), Vec::new());
    assert!(
        b.core.pinned().is_none(),
        "a flushed query releases the floor"
    );
    // A failed flush puts payload and item back (the `keep_queries` retry).
    b.put_back_queries(vec![("1:SELECT 1:[]".to_string(), q)]);
    b.core.item(key::Item::User("1:SELECT 1:[]".into()), &p(20));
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
    tracing::subscriber::with_default(sub, || warn_statement_dml(&d, &at, 3));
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

/// The versions that stopped writing generated columns — VIRTUAL or STORED — into UPDATE and
/// DELETE row images are the ones lazywf refuses reads for — and only those: 10.6 and 10.11
/// (tested on 10.6.28 and 10.11.19) and the MySQL family (tested on 8.0.46, 8.4.13, 9.7.4,
/// Percona 8.4.11) send them.
#[test]
fn maria_skips_generated_reads_the_version() {
    let skipped = [
        "11.4.0-MariaDB",
        "11.4.13-MariaDB-1:11.4.13+maria~ubu2404",
        "11.8.9-MariaDB-1:11.8.9+maria~ubu2410",
        "12.3.3-MariaDB",
        "13.2.0-preview",
        "11.4",
        // A replication proxy shadows the version it fronts with the old one.
        "5.5.5-11.4.13-MariaDB-1:11.4.13+maria~ubu2404",
        "5.5.5-13.0.2-MariaDB",
    ];
    for v in skipped {
        assert!(maria_skips_generated(v), "{v} writes no VIRTUAL columns");
    }
    let writes = [
        "10.6.28-MariaDB-1:10.6.28+maria~ubu2204",
        "10.11.19-MariaDB-1:10.11.19+maria~ubu2404",
        "5.5.5-10.11.19-MariaDB-log",
        "11.3.2-MariaDB",
        "11",
        "8.4.13",
        "9.7.4",
        "",
        "MariaDB",
        "11.x.1",
        "unknown",
    ];
    for v in writes {
        assert!(!maria_skips_generated(v), "{v} writes them");
    }
}

/// A rule is refused for the column it reads that the image shifted out — the VIRTUAL one itself
/// and everything after it — and left alone when it reads only columns before it. A STORED column
/// after a generated one is refused too: the image skips the generated column, so the value that
/// stood behind it moves up a place as well.
#[test]
fn unreadable_read_refuses_reads_past_the_generated_column() {
    // id, price, price_x2 (VIRTUAL), name, stock
    let all = [
        ("id", 0usize),
        ("price", 1),
        ("price_x2", 2),
        ("name", 3),
        ("stock", 4),
    ];
    assert_eq!(
        unreadable_read(&all, false, 2),
        Some(ShortRead::Col("price_x2".into())),
        "the VIRTUAL column itself is the first read that cannot be carried"
    );
    assert_eq!(
        unreadable_read(&[("id", 0), ("price", 1)], false, 2),
        None,
        "columns before it are read as themselves"
    );
    assert_eq!(
        unreadable_read(&[("id", 0), ("price_stored", 3)], false, 2),
        Some(ShortRead::Col("price_stored".into())),
        "a STORED column after a VIRTUAL one is shifted too"
    );
    assert_eq!(
        unreadable_read(&[], false, 0),
        None,
        "a trigger that reads no column marks nothing wrong"
    );
    assert_eq!(
        unreadable_read(&[("id", 0)], true, 4),
        Some(ShortRead::Full),
        "a Full key renders the whole row, so a table with a generated column is refused outright"
    );
    assert_eq!(
        unreadable_read(&[("stock", 4), ("name", 3)], false, 3),
        Some(ShortRead::Col("stock".into())),
        "the first unreadable read of the rule is the one reported"
    );
}

/// The first generated column of a table, in the order the layout is built in: `information_schema`
/// says which columns are generated, and the first of them is where the row image runs short.
#[test]
fn generated_first_of_finds_the_generated_column() {
    let rows = |pairs: &[(&str, &str)]| {
        pairs
            .iter()
            .map(|(n, e)| (n.to_string(), e.to_string()))
            .collect::<Vec<_>>()
    };
    assert_eq!(
        generated_first_of(&rows(&[
            ("id", ""),
            ("price", "STATIC"),
            ("price_x2", "VIRTUAL GENERATED"),
            ("name", "on update CURRENT_TIMESTAMP"),
            ("stock", ""),
        ])),
        Some((2, "price_x2".to_string())),
        "the first VIRTUAL column, by its position among all columns"
    );
    assert_eq!(
        generated_first_of(&rows(&[("id", ""), ("price_hex", "STORED GENERATED")])),
        Some((1, "price_hex".to_string())),
        "a MariaDB that skips them skips the STORED ones too, so they decide as well"
    );
    assert_eq!(
        generated_first_of(&rows(&[
            ("a", "STORED GENERATED"),
            ("b", "VIRTUAL GENERATED"),
            ("c", "VIRTUAL GENERATED"),
        ])),
        Some((0, "a".to_string())),
        "with two kinds in the table, the column that stands first decides"
    );
    assert_eq!(
        generated_first_of(&rows(&[])),
        None,
        "a table with no columns"
    );
    assert_eq!(
        generated_first_of(&rows(&[("id", ""), ("n", "virtual generated")])),
        Some((1, "n".to_string())),
        "the wording is matched whatever its case"
    );
    assert_eq!(
        generated_first_of(&rows(&[
            ("id", ""),
            ("slug", "DEFAULT_GENERATED"),
            ("n", "STORED GENERATED"),
        ])),
        Some((2, "n".to_string())),
        "`DEFAULT_GENERATED` is MySQL's mark for an expression DEFAULT, not a column the \
         image skips"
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

/// The recognizer a boot into a still-standing request reads through: the saved line that lets
/// it continue the requested run at the step it died in, and every line that keeps the walk
/// starting over from step 1 — including a line whose digest no longer matches the loaded rule.
#[test]
fn a_saved_requested_run_resumes_only_from_what_the_line_vouches_for() {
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
    // The two lines `drive_reset` writes for a live step, carrying a reason only a run that
    // serves the request writes: the walk continues at the step it was interrupted in.
    assert_eq!(
        resume_requested_reset(
            &format!("running: step 3/3 {tok} snapB: reset_requested"),
            &steps(),
            FP
        ),
        Some(2),
        "the line a step begins on names the step to continue from"
    );
    assert_eq!(
        resume_requested_reset(
            &format!("running: step 3/3 {tok} snapB: 250/1000 keys: reset_requested"),
            &steps(),
            FP
        ),
        Some(2),
        "the batches line continues at the same step the loop-top line would"
    );
    assert_eq!(
        resume_requested_reset(
            &format!(
                "running: step 2/3 {tok} snapA: reset_requested arrived while the previous reset was running"
            ),
            &steps(),
            FP
        ),
        Some(1),
        "the walk a request queued behind the run before it is a requested run too"
    );
    // The same step names under a different fingerprint — the step bodies, their listing SQL,
    // a template or the target moved while the process was down — start the walk over: the
    // finished steps ran under a contract the loaded rule no longer stands behind, exactly
    // the drift `Engine::update_rule` restarts a live run for.
    assert_eq!(
        resume_requested_reset(
            &format!("running: step 3/3 {tok} snapB: reset_requested"),
            &steps(),
            "target|steps|a DIFFERENT template"
        ),
        None,
        "same step names, edited def: the finished steps are not this def's"
    );
    // A line from before the token existed vouches for nothing: it starts over too.
    assert_eq!(
        resume_requested_reset("running: step 3/3 snapB: reset_requested", &steps(), FP),
        None,
        "a line written without the digest token is no proof of the def it ran under"
    );
    // Everything else starts the walk over: no step was reached (or the line says nothing to
    // trust), the run was not the request's own (its carry-over wordings are not the two a
    // requested run writes), the def moved while the process was down, or the shape is odd.
    // The tokened shapes carry the right digest, so each fails for its own reason, not the
    // token's; `fpdeadbeef` is the one another rule's (or a re-hashed build's) line.
    for state in [
        "pending: reset_requested",
        "running: step 2/3 snapA: continuity lost at binlog 4",
        "running: step 2/3 snapA: reset_requested (resumed after restart)",
        "running: step 2/3 snapA: reset_requested (resumed after the rule was added again)",
        "running: step 2/3 snapA: reset_requested; restarted after the rule changed",
        "running: step 2/3 snapA: 100/1000 keys: reset_requested (resumed after restart)",
        "running: step 2/2 snapA: reset_requested",
        "running: step 2/3 snapC: reset_requested",
        "running: step 0/3 snapA: reset_requested",
        "running: step 4/3 snapB: reset_requested",
        "running: step 2/3",
        "done: 2026-11-24T00:00:00Z",
        "none",
        "",
        "running: step 2/3 fpdeadbeef snapA: reset_requested",
        &format!("running: step 2/3 {tok} snapZ: reset_requested"),
        &format!("running: step 2/4 {tok} snapA: reset_requested"),
        // With the token in place these fail for their reason: a run that carries over a
        // restart word is a run that already restarted, and one listing keys under a
        // continuity reason was never the request's own.
        &format!("running: step 2/3 {tok} snapA: reset_requested (resumed after restart)"),
        &format!("running: step 2/3 {tok} snapA: reset_requested (resumed after the rule was added again)"),
        &format!("running: step 2/3 {tok} snapA: reset_requested; restarted after the rule changed"),
        &format!("running: step 2/3 {tok} snapA: 100/1000 keys: reset_requested (resumed after restart)"),
        &format!("running: step 2/3 {tok} snapA: continuity lost at binlog 4"),
    ] {
        assert_eq!(
            resume_requested_reset(state, &steps(), FP),
            None,
            "{state:?} is no saved run a restart may skip finished steps for"
        );
    }
}

/// The recognizer `choose_start`'s carry-over arm reads through for a run that started on
/// its own: the same `running:` line and the same def proofs as the requested arm (#209),
/// but the reason test inverted — the two requested reasons are the request's own and keep
/// starting over. They belong to [`Engine::adopt_carried_run`], which resumes such a run at
/// its step only when the stream replays the write that asked for it: a boot that never read
/// that write has no proof the walk it is taking up is the asked-for one, so it starts over
/// from step 1. Every continuity reason, restart and re-add wording resumes at the step it
/// died in. Whether the rule kept its position is the boot's to know (`choose_start`'s lost
/// set), not the line's; a rule that lost it gets a fresh step-0 run and never reaches this
/// test.
#[test]
fn an_unrequested_run_resumes_from_its_line_except_the_request_s_own() {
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
    // The reasons a run that started on its own writes, in the two shapes `drive_reset`
    // puts on the line: each continues at the step it was interrupted in.
    for (state, want) in [
        (
            format!("running: step 2/3 {tok} snapA: new rule"),
            1,
        ),
        (
            format!("running: step 3/3 {tok} snapB: 250/1000 keys: binlog position mysql-bin.000003:4 is no longer available"),
            2,
        ),
        (
            format!("running: step 1/3 {tok} announce: the server changed (position saved on old, this is new)"),
            0,
        ),
        (
            format!("running: step 2/3 {tok} snapA: its triggers work again after an error"),
            1,
        ),
        // The carry-over wordings are runs that started on their own too: a crash inside
        // one takes it up at its step again, exactly as a crash inside the first attempt.
        (
            format!("running: step 2/3 {tok} snapA: new rule (resumed after restart)"),
            1,
        ),
        (
            format!("running: step 2/3 {tok} snapA: new rule (resumed after the rule was added again)"),
            1,
        ),
        (
            format!("running: step 2/3 {tok} snapA: 100/1000 keys: new rule (resumed after restart)"),
            1,
        ),
        // A run the live rule change restarted under these very steps is the loaded def's
        // own again (its line carries this fingerprint), so it continues where it stood.
        (
            format!("running: step 2/3 {tok} snapA: new rule; restarted after the rule changed"),
            1,
        ),
        // A requested run whose line already carries a carry-over wording is the boot's own:
        // the boot took it up once and finished steps are target-confirmed, so a second
        // crash takes it up at its step again, as it would any run that started on its own.
        (
            format!("running: step 2/3 {tok} snapA: reset_requested (resumed after restart)"),
            1,
        ),
    ] {
        assert_eq!(
            resume_unrequested_reset(&state, &steps(), FP),
            Some(want),
            "{state:?} is a saved unrequested run a restart continues at its step"
        );
    }
    // The two texts a run serving the request writes are the request's own and never
    // this arm's: they are [`Engine::adopt_carried_run`]'s, which resumes one at its step
    // only when the stream replays the write that asked. Everything the line cannot vouch
    // for — no step reached, no token, another def's token, a moved step name, a wrong
    // count, a finished state — starts over too.
    for state in [
        "pending: new rule",
        "done: 2026-11-24T00:00:00Z",
        "missing: new rule",
        "none",
        "",
        "running: step 2/3 snapA: new rule",
        "running: step 2/3",
        "running",
        "running: step 2/3 fpdeadbeef snapA: new rule",
        &format!("running: step 2/3 {tok} snapZ: new rule"),
        &format!("running: step 2/4 {tok} snapA: new rule"),
        &format!("running: step 0/3 {tok} snapA: new rule"),
        &format!("running: step 4/3 {tok} snapB: new rule"),
        &format!("running: step 2/3 {tok} snapA: reset_requested"),
        &format!("running: step 2/3 {tok} snapA: 100/1000 keys: reset_requested"),
        &format!("running: step 2/3 {tok} snapA: reset_requested arrived while the previous reset was running"),
        &format!("running: step 2/3 {tok} snapA: 1/3 keys: reset_requested arrived while the previous reset was running"),
    ] {
        assert_eq!(
            resume_unrequested_reset(state, &steps(), FP),
            None,
            "{state:?} is no saved unrequested run a restart may skip finished steps for"
        );
    }
    // The line from a rule whose def moved while the process was down vouches for nothing,
    // whatever its reason.
    assert_eq!(
        resume_unrequested_reset(
            &format!("running: step 3/3 {tok} snapB: new rule"),
            &steps(),
            "target|steps|a DIFFERENT template"
        ),
        None,
        "same step names, edited def: the finished steps are not this def's"
    );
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
    // Same for the plain reasons: the position, not the reason text, is what the boot checks.
    for reason in ["first start", "new rule", "the server changed (a, b)"] {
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
    /// One item through the real `on_item`.
    async fn drive(&mut self, item: Item) {
        self.e
            .on_item(&self.reader, item)
            .await
            .expect("the arm runs without error");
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
/// An xid as the reader formats it (`crate::binlog::xid_string`).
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
/// position is a watermark ([`crate::source::Flavor::snapshot_position_is_watermark`]), so which
/// half a server can answer is the server's own fact. The server is asked its product and a test
/// whose flavor it is not says so and skips — the suite's other server runs it. `None`: the test
/// observes no fence arm and runs on either server. The dump connection speaks the server's
/// flavor (it exists only to satisfy `on_item`'s signature).
async fn xa_engine(fence_flavor: Option<crate::source::Flavor>) -> Option<XaEngine> {
    let dsn = crate::test_dsn::dsn_or_skip("the XA commit-fence tests")?;
    let opts = crate::binlog::replica_opts(&dsn).expect("replica opts");
    let server_id = xa_server_id();
    let mut probe = mysql_async::Conn::new(opts.clone())
        .await
        .expect("connects (the suite's server)");
    let info = crate::binlog::server_info(&mut probe)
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
    let head = crate::binlog::current_position(&mut probe)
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
        visibility_delay: std::time::Duration::ZERO,
        pool_size: 2,
        send_concurrency: 1,
        config_poll: std::time::Duration::from_secs(30),
        status_every: std::time::Duration::from_secs(5),
        max_backoff: std::time::Duration::from_secs(30),
        stop_grace: std::time::Duration::from_secs(5),
        allowed_hosts: None,
        health_token: None,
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
        flavor,
        identity: String::new(),
        lower_names: false,
        health: Arc::new(Health::new(None)),
        metrics: None,
        catalog: Catalog::default(),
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
        column_warnings: HashSet::new(),
        maria_skips_generated: false,
        generated_first: HashMap::new(),
        generated_refusals: HashSet::new(),
        binary_refusals: HashSet::new(),
        key_kinds: HashMap::new(),
        lossy_refusals: HashSet::new(),
        tx,
        last_persist: now,
        star_written: None,
        render_warnings: 0,
        invalid_keys: 0,
        filter_checked: HashSet::new(),
        binlog_filtered: BTreeSet::new(),
        stream_error: None,
        undecodable: UndecodableWatch::default(),
        clock: SourceClock {
            head_ts: crate::time::unix_now(),
            ..SourceClock::default()
        },
        last_clock: now,
    };
    Some(XaEngine {
        e,
        rx,
        reader,
        file: head.file,
        head: head.pos,
    })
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
    let Some(mut x) = xa_engine(Some(crate::source::Flavor::MySql)).await else {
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
/// vendored reader has no XA item for it at all: on MySQL/Percona the branch opens with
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
        let Some(mut x) = xa_engine(Some(crate::source::Flavor::MySql)).await else {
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
    let Some(mut x) = xa_engine(Some(crate::source::Flavor::MariaDb)).await else {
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
