use super::*;

use mysql_async::binlog::value::BinlogValue;

#[test]
fn query_classification() {
    use QueryKind::*;
    let x = |s: &str| s.to_string();
    for (q, k) in [
        ("BEGIN", InTxn),
        ("begin", InTxn),
        ("COMMIT", TxnEnd),
        ("ROLLBACK", TxnEnd),
        ("ROLLBACK TO `sp1`", InTxn),
        ("SAVEPOINT `sp1`", InTxn),
        ("XA START X'31',X'',1", XaStart(x("X'31',X'',1"))),
        ("xa begin 'p1'", XaStart(x("X'7031',X'',1"))),
        ("XA START X'31',X'',1 JOIN", XaStart(x("X'31',X'',1"))),
        ("XA END X'31',X'',1", InTxn),
        ("XA PREPARE X'31',X'',1", XaPrepare(x("X'31',X'',1"))),
        (
            "XA COMMIT X'7231',X'622071',7",
            XaEnd(x("X'7231',X'622071',7"), true),
        ),
        (
            "XA ROLLBACK X'7231',X'622071',7",
            XaEnd(x("X'7231',X'622071',7"), false),
        ),
        ("XA COMMIT X'31',X'',1 ONE PHASE", TxnEnd),
        (
            "XA COMMIT 'a''b', \"c\" , 42",
            XaEnd(x("X'612762',X'63',42"), true),
        ),
        (
            "XA COMMIT 0xABcd,X'0F',-1",
            XaEnd(x("X'abcd',X'0f',-1"), true),
        ),
        ("XA COMMIT weird", XaEnd(x("weird"), true)),
        ("  COMMIT /* implicit */", TxnEnd),
        ("CREATE TABLE t (a int)", Statement),
        ("COMMITTED_THING", Statement),
        ("XACT", Statement),
        ("", Statement),
    ] {
        assert_eq!(classify_query(q), k, "{q:?}");
    }
}

#[test]
fn xa_event_bodies() {
    // XA_PREPARE_LOG_EVENT as logged by MySQL 8 / MariaDB for XA PREPARE 'r1','b q',7
    let body = [
        0, 7, 0, 0, 0, 2, 0, 0, 0, 3, 0, 0, 0, b'r', b'1', b'b', b' ', b'q',
    ];
    assert_eq!(
        xa_prepare_event(&body).unwrap(),
        (false, "X'7231',X'622071',7".to_string())
    );
    let mut one = body;
    one[0] = 1;
    assert!(xa_prepare_event(&one).unwrap().0);
    assert!(xa_prepare_event(&body[..15]).is_err());
    // MariaDB GTID opening a prepared XA transaction (captured from 10.11 / 11.4)
    let g = [
        0xbb, 0x0f, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0x4c, 1, 0, 0, 0, 2, 0, b'p', b'1', 1, 0xff,
    ];
    assert_eq!(
        mariadb_gtid(9, &g).unwrap(),
        ("0-9-4027".to_string(), Some("X'7031',X'',1".to_string()))
    );
    // … and the one completing it (FL_COMPLETED_XA): no XaStart
    let c = [
        0xbc, 0x0f, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0x8d, 1, 0, 0, 0, 2, 0, b'p', b'1',
    ];
    assert_eq!(mariadb_gtid(9, &c).unwrap(), ("0-9-4028".to_string(), None));
    // FL_GROUP_COMMIT_ID shifts the xid by 8 bytes
    let mut gc = g[..13].to_vec();
    gc[12] = 0x42;
    gc.extend_from_slice(&[9; 8]);
    gc.extend_from_slice(&[5, 0, 0, 0, 1, 1, b'a', b'b']);
    assert_eq!(
        mariadb_gtid(9, &gc).unwrap().1.as_deref(),
        Some("X'61',X'62',5")
    );
    assert!(mariadb_gtid(9, &gc[..20]).is_err());
}

#[test]
fn gtid_formats() {
    let sid = [
        0x3e, 0x11, 0xfa, 0x47, 0x71, 0xca, 0x11, 0xe1, 0x9e, 0x33, 0xc8, 0x0a, 0xa9, 0x42, 0x95,
        0x62,
    ];
    assert_eq!(format_uuid(&sid), "3e11fa47-71ca-11e1-9e33-c80aa9429562");
    assert_eq!(
        mysql_gtid(&GtidEvent::new(sid, 23)),
        "3e11fa47-71ca-11e1-9e33-c80aa9429562:23"
    );
    let mut body = 77u64.to_le_bytes().to_vec();
    body.extend_from_slice(&2u32.to_le_bytes());
    body.push(0);
    assert_eq!(
        mariadb_gtid(5, &body).unwrap(),
        ("2-5-77".to_string(), None)
    );
    assert!(mariadb_gtid(5, &body[..5]).is_err());
}

#[test]
fn missing_binlog_detection() {
    let se = |code, msg: &str| mysql_async::ServerError {
        code,
        message: msg.into(),
        state: "HY000".into(),
    };
    let missing = se(
        1236,
        "Could not find first log file name in binary log index file",
    );
    assert!(is_missing_binlog(&anyhow::Error::new(
        mysql_async::Error::Server(missing.clone())
    )));
    assert!(is_missing_binlog(
        &anyhow::Error::new(mysql_async::Error::Server(missing)).context("outer")
    ));
    assert!(is_missing_binlog(&anyhow::Error::new(MissingBinlog {
        from: Position {
            file: "binlog.000001".into(),
            pos: 4
        },
        message: "x".into()
    })));
    let other = se(
        1236,
        "A replica with the same server_uuid/server_id as this replica has connected to the source",
    );
    assert!(!is_missing_binlog(&anyhow::Error::new(
        mysql_async::Error::Server(other)
    )));
    assert!(!is_missing_binlog(&anyhow!(
        "Could not find first log file name"
    )));
}

// ---- Tracker: hand-built events (default FDE: no checksums, standard post-header sizes)

fn header(et: u8, server_id: u32, size: usize, log_pos: u32, flags: u16) -> Vec<u8> {
    let mut b = Vec::with_capacity(size);
    b.extend_from_slice(&0u32.to_le_bytes());
    b.push(et);
    b.extend_from_slice(&server_id.to_le_bytes());
    b.extend_from_slice(&(size as u32).to_le_bytes());
    b.extend_from_slice(&log_pos.to_le_bytes());
    b.extend_from_slice(&flags.to_le_bytes());
    b
}

fn read(bytes: &[u8]) -> Event {
    use mysql_async::binlog::events::FormatDescriptionEvent;
    use mysql_async::binlog::BinlogVersion;
    Event::read(&FormatDescriptionEvent::new(BinlogVersion::Version4), bytes).unwrap()
}

fn ev(et: u8, log_pos: u32, body: &[u8]) -> Event {
    let mut b = header(et, 7, 19 + body.len(), log_pos, 0);
    b.extend_from_slice(body);
    read(&b)
}

fn rotate(pos: u64, name: &str, log_pos: u32, artificial: bool, crc: bool) -> Event {
    let mut body = pos.to_le_bytes().to_vec();
    body.extend_from_slice(name.as_bytes());
    let size = 19 + body.len() + if crc { 4 } else { 0 };
    let mut b = header(
        ty::ROTATE,
        7,
        size,
        log_pos,
        if artificial { ARTIFICIAL_FLAG } else { 0 },
    );
    b.extend_from_slice(&body);
    if crc {
        let c = crc32(&b);
        b.extend_from_slice(&c.to_le_bytes());
    }
    read(&b)
}

fn query(log_pos: u32, schema: &str, q: &str) -> Event {
    let mut b = Vec::new();
    b.extend_from_slice(&1u32.to_le_bytes()); // thread id
    b.extend_from_slice(&0u32.to_le_bytes()); // exec time
    b.push(schema.len() as u8);
    b.extend_from_slice(&0u16.to_le_bytes()); // error code
    b.extend_from_slice(&0u16.to_le_bytes()); // status vars length
    b.extend_from_slice(schema.as_bytes());
    b.push(0);
    b.extend_from_slice(q.as_bytes());
    ev(ty::QUERY, log_pos, &b)
}

fn xid(log_pos: u32) -> Event {
    ev(ty::XID, log_pos, &42u64.to_le_bytes())
}

/// TABLE_MAP for `schema.table (a INT)`.
fn table_map(log_pos: u32, table_id: u64, schema: &str, table: &str) -> Event {
    let mut b = table_id.to_le_bytes()[..6].to_vec();
    b.extend_from_slice(&1u16.to_le_bytes());
    b.push(schema.len() as u8);
    b.extend_from_slice(schema.as_bytes());
    b.push(0);
    b.push(table.len() as u8);
    b.extend_from_slice(table.as_bytes());
    b.push(0);
    b.extend_from_slice(&[1, 0x03, 0, 0]); // 1 column, LONG, no metadata, null bitmap
    ev(ty::TABLE_MAP, log_pos, &b)
}

/// WRITE_ROWS v1 with one row `(a)` for a single INT column.
fn write_rows(log_pos: u32, table_id: u64, a: i32) -> Event {
    let mut b = table_id.to_le_bytes()[..6].to_vec();
    b.extend_from_slice(&1u16.to_le_bytes()); // STMT_END
    b.extend_from_slice(&[1, 0x01, 0x00]); // 1 column, present, row null bitmap
    b.extend_from_slice(&a.to_le_bytes());
    ev(ty::WRITE_ROWS_V1, log_pos, &b)
}

fn maria_gtid(log_pos: u32, seq: u64) -> Event {
    let mut b = seq.to_le_bytes().to_vec();
    b.extend_from_slice(&0u32.to_le_bytes());
    b.push(0);
    ev(ty::MARIA_GTID, log_pos, &b)
}

fn payload(log_pos: u32, uncompressed: u64, compressed_len: usize) -> Event {
    // compression type ZSTD, uncompressed size, payload size, end mark, payload bytes
    let mut b = vec![
        2,
        1,
        0,
        3,
        1,
        uncompressed as u8,
        1,
        1,
        compressed_len as u8,
        0,
    ];
    b.extend(std::iter::repeat_n(0xAA, compressed_len));
    ev(ty::TRANSACTION_PAYLOAD, log_pos, &b)
}

fn size(e: &Event) -> u32 {
    e.header().event_size()
}

fn pos(file: &str, pos: u64) -> Position {
    Position {
        file: file.into(),
        pos,
    }
}

fn commit_pos(item: Item) -> Position {
    match item {
        Item::Commit { pos } => pos,
        other => panic!("expected Commit, got {other:?}"),
    }
}

fn stmt_pos(item: Item) -> Position {
    match item {
        Item::Statement { pos, .. } => pos,
        other => panic!("expected Statement, got {other:?}"),
    }
}

#[test]
fn stream_start_rotates() {
    // MariaDB: artificial ROTATE with a CRC32 that mysql_common could not strip.
    let mut t = Tracker::new(Flavor::MariaDb, &pos("mariadb-bin.000003", 100));
    assert!(matches!(
        t.map_event(rotate(100, "mariadb-bin.000003", 0, true, true))
            .unwrap(),
        Item::Other
    ));
    assert_eq!(t.pos, pos("mariadb-bin.000003", 100));
    // MySQL: no checksum on the artificial ROTATE.
    let mut t = Tracker::new(Flavor::MySql, &pos("binlog.000002", 4));
    t.map_event(rotate(4, "binlog.000002", 0, true, false))
        .unwrap();
    assert_eq!(t.pos, pos("binlog.000002", 4));
}

/// TABLE_MAP for `schema.table (a INT, t TIME(fsp), u TIME(6), v VARCHAR(10))`, with
/// SIGNEDNESS optional metadata for the INT column.
fn table_map_times(log_pos: u32, table_id: u64, fsp: u8) -> Event {
    let mut b = table_id.to_le_bytes()[..6].to_vec();
    b.extend_from_slice(&1u16.to_le_bytes());
    for name in ["db", "tq"] {
        b.push(name.len() as u8);
        b.extend_from_slice(name.as_bytes());
        b.push(0);
    }
    b.push(4); // columns
    b.extend_from_slice(&[0x03, 0x13, 0x13, 0x0f]); // LONG, TIME2, TIME2, VARCHAR
    b.extend_from_slice(&[4, fsp, 6, 40, 0]); // metadata: fsp, fsp, max length (LE u16)
    b.push(0x0f); // all nullable
    b.extend_from_slice(&[1, 1, 0x00]); // SIGNEDNESS: one numeric column, signed
    ev(ty::TABLE_MAP, log_pos, &b)
}

/// WRITE_ROWS v1 with one row `(a, t, u, 'x')`; `t` and `u` as raw TIME2 bytes.
fn write_rows_times(log_pos: u32, table_id: u64, a: i32, t: &[u8], u: &[u8]) -> Event {
    let mut b = table_id.to_le_bytes()[..6].to_vec();
    b.extend_from_slice(&1u16.to_le_bytes()); // STMT_END
    b.extend_from_slice(&[4, 0x0f, 0x00]); // 4 columns, all present, no NULLs
    b.extend_from_slice(&a.to_le_bytes());
    b.extend_from_slice(t);
    b.extend_from_slice(u);
    b.extend_from_slice(&[1, b'x']);
    ev(ty::WRITE_ROWS_V1, log_pos, &b)
}

/// Negative TIME(1) / TIME(2) values with a fraction (mysql_common 0.37 panics on them in
/// debug builds) decode as the server stores them; other columns are unaffected.
#[test]
fn short_fraction_negative_times() {
    let t6 = [0x80, 0xc0, 0x00, 0x00, 0x00, 0x01]; // 12:00:00.000001
    let cases: &[(u8, [u8; 4], Value)] = &[
        // -00:00:01.50 (intpart -2, reversed fraction 0x100 - 50)
        (
            2,
            [0x7f, 0xff, 0xfe, 206],
            Value::Time(true, 0, 0, 0, 1, 500_000),
        ),
        // -00:00:00.01
        (
            2,
            [0x7f, 0xff, 0xff, 255],
            Value::Time(true, 0, 0, 0, 0, 10_000),
        ),
        // -838:59:58.99
        (
            2,
            [0x4b, 0x91, 0x05, 157],
            Value::Time(true, 34, 22, 59, 58, 990_000),
        ),
        // -00:00:01.00: no fraction, nothing reversed
        (2, [0x7f, 0xff, 0xff, 0], Value::Time(true, 0, 0, 0, 1, 0)),
        // 12:00:00.75
        (
            2,
            [0x80, 0xc0, 0x00, 75],
            Value::Time(false, 0, 12, 0, 0, 750_000),
        ),
        // TIME(1) -100:00:00.1 is stored like TIME(2) -100:00:00.10
        (
            1,
            [0x79, 0xbf, 0xff, 246],
            Value::Time(true, 4, 4, 0, 0, 100_000),
        ),
    ];
    for (k, (fsp, raw, want)) in cases.iter().enumerate() {
        let mut t = Tracker::new(Flavor::MySql, &pos("binlog.000001", 4));
        let id = 40 + k as u64;
        t.map_event(table_map_times(100, id, *fsp)).unwrap();
        let rows = match t
            .map_event(write_rows_times(200, id, -7, raw, &t6))
            .unwrap()
        {
            Item::Rows { event, .. } => event,
            other => panic!("{other:?}"),
        };
        let decoded = t.rows(id, &rows).unwrap();
        let row = decoded[0].1.as_ref().unwrap();
        assert_eq!(row.as_ref(0), Some(&BinlogValue::Value(Value::Int(-7))));
        assert_eq!(
            row.as_ref(1),
            Some(&BinlogValue::Value(want.clone())),
            "{raw:?}"
        );
        assert_eq!(
            row.as_ref(2),
            Some(&BinlogValue::Value(Value::Time(false, 0, 12, 0, 0, 1)))
        );
        assert_eq!(
            row.as_ref(3),
            Some(&BinlogValue::Value(Value::Bytes(b"x".to_vec())))
        );
    }
}

/// TABLE_MAP for `db.tn (a INT, b INT UNSIGNED, c VARCHAR(10))` with SIGNEDNESS and, when
/// `names`, COLUMN_NAME optional metadata (`binlog_row_metadata=FULL`; without: `MINIMAL`).
fn table_map_named(log_pos: u32, table_id: u64, names: bool) -> Event {
    let mut b = table_id.to_le_bytes()[..6].to_vec();
    b.extend_from_slice(&1u16.to_le_bytes());
    for name in ["db", "tn"] {
        b.push(name.len() as u8);
        b.extend_from_slice(name.as_bytes());
        b.push(0);
    }
    b.push(3); // columns
    b.extend_from_slice(&[0x03, 0x03, 0x0f]); // LONG, LONG, VARCHAR
    b.extend_from_slice(&[2, 40, 0]); // metadata: VARCHAR max length (LE u16)
    b.push(0x07); // all nullable
    b.extend_from_slice(&[1, 1, 0x40]); // SIGNEDNESS: the second numeric column unsigned
    if names {
        b.extend_from_slice(&[4, 6, 1, b'a', 1, b'b', 1, b'c']); // COLUMN_NAME
    }
    ev(ty::TABLE_MAP, log_pos, &b)
}

/// WRITE_ROWS v1 for [`table_map_named`]: `(-5, 4294967295, 'xy')` and `(7, NULL, NULL)`.
fn write_rows_named(log_pos: u32, table_id: u64) -> Event {
    let mut b = table_id.to_le_bytes()[..6].to_vec();
    b.extend_from_slice(&1u16.to_le_bytes()); // STMT_END
    b.extend_from_slice(&[3, 0x07]); // 3 columns, all present
    b.push(0x00); // no NULLs
    b.extend_from_slice(&(-5i32).to_le_bytes());
    b.extend_from_slice(&u32::MAX.to_le_bytes());
    b.extend_from_slice(&[2, b'x', b'y']);
    b.push(0x06); // b and c NULL
    b.extend_from_slice(&7i32.to_le_bytes());
    ev(ty::WRITE_ROWS_V1, log_pos, &b)
}

/// DELETE_ROWS v1 for [`table_map_named`] whose image leaves `b` out (its present bit cleared, as
/// a server that leaves a generated column out writes it): one row `(-5, 'xy')`.
fn delete_rows_short(log_pos: u32, table_id: u64) -> Event {
    let mut b = table_id.to_le_bytes()[..6].to_vec();
    b.extend_from_slice(&1u16.to_le_bytes()); // STMT_END
    b.extend_from_slice(&[3, 0x05]); // 3 columns, a and c present
    b.push(0x00); // no NULLs
    b.extend_from_slice(&(-5i32).to_le_bytes());
    b.extend_from_slice(&[2, b'x', b'y']);
    ev(ty::DELETE_ROWS_V1, log_pos, &b)
}

fn rows_of(t: &mut Tracker, e: Event, table_id: u64) -> DecodedRows {
    match t.map_event(e).unwrap() {
        Item::Rows { event, .. } => t.decoded_rows(table_id, &event).unwrap(),
        other => panic!("{other:?}"),
    }
}

/// The decode twin (empty schema and table names, built once per TABLE_MAP) reads every value as
/// the table map itself does: a signed and an unsigned integer, a string, NULLs. Every column keeps
/// its name from the server's COLUMN_NAME field (embedders pair image columns by them), and the
/// reader's own names stay the table map's.
#[test]
fn decode_twin_reads_what_the_table_map_reads() {
    let mut t = Tracker::new(Flavor::MySql, &pos("binlog.000001", 4));
    t.map_event(table_map_named(100, 9, true)).unwrap();
    let e = match t.map_event(write_rows_named(200, 9)).unwrap() {
        Item::Rows { event, .. } => event,
        other => panic!("{other:?}"),
    };
    let twin = t.rows(9, &e).unwrap();
    let tme = t.table_map(9).unwrap();
    assert_eq!(tme.database_name(), "db");
    assert_eq!(tme.table_name(), "tn");
    let Some(mysql_async::binlog::events::EventData::RowsEvent(re)) = e.read_data().unwrap() else {
        panic!("a rows event");
    };
    let plain: Vec<_> = re.rows(tme).collect::<std::io::Result<_>>().unwrap();
    assert_eq!(twin.len(), 2);
    for ((tb, ta), (pb, pa)) in twin.iter().zip(&plain) {
        assert!(tb.is_none() && pb.is_none());
        let (ta, pa) = (ta.as_ref().unwrap(), pa.as_ref().unwrap());
        assert_eq!(ta.len(), pa.len());
        for i in 0..pa.len() {
            assert_eq!(ta.as_ref(i), pa.as_ref(i), "column {i}");
            let (tc, pc) = (&ta.columns_ref()[i], &pa.columns_ref()[i]);
            assert_eq!(tc.name_ref(), pc.name_ref(), "column {i}");
            assert_eq!(tc.schema_ref(), b"", "column {i}");
        }
    }
    let first = twin[0].1.as_ref().unwrap();
    assert_ne!(
        first.as_ref(1),
        Some(&BinlogValue::Value(Value::Int(-1))),
        "the SIGNEDNESS field reached the twin"
    );
}

/// The bare decode twin (no names, built once per table map) reads every value as the table map itself
/// does — a signed and an unsigned integer, a string, NULLs — while the decoded rows carry no name
/// at all: the names are the column map's, the server's own here.
#[test]
fn decoded_rows_carry_values_and_no_names() {
    let mut t = Tracker::new(Flavor::MySql, &pos("binlog.000001", 4));
    t.map_event(table_map_named(100, 9, true)).unwrap();
    let e = match t.map_event(write_rows_named(200, 9)).unwrap() {
        Item::Rows { event, .. } => event,
        other => panic!("{other:?}"),
    };
    let decoded = t.decoded_rows(9, &e).unwrap();
    let tme = t.table_map(9).unwrap();
    assert_eq!(tme.database_name(), "db");
    assert_eq!(tme.table_name(), "tn");
    let Some(mysql_async::binlog::events::EventData::RowsEvent(re)) = e.read_data().unwrap() else {
        panic!("a rows event");
    };
    let plain: Vec<_> = re.rows(tme).collect::<std::io::Result<_>>().unwrap();
    assert_eq!(decoded.rows.len(), 2);
    for ((tb, ta), (pb, pa)) in decoded.rows.iter().zip(&plain) {
        assert!(tb.is_none() && pb.is_none());
        let (ta, pa) = (ta.as_ref().unwrap(), pa.as_ref().unwrap());
        assert_eq!(ta.len(), pa.len());
        for i in 0..pa.len() {
            assert_eq!(ta.as_ref(i), pa.as_ref(i), "column {i}");
            let c = &ta.columns_ref()[i];
            assert!(
                c.name_ref().is_empty() && c.schema_ref().is_empty() && c.table_ref().is_empty()
            );
        }
    }
    assert_ne!(
        decoded.rows[0].1.as_ref().unwrap().as_ref(1),
        Some(&BinlogValue::Value(Value::Int(-1))),
        "the SIGNEDNESS field reached the twin"
    );
    assert!(decoded.before.is_none());
    let after = decoded.after.as_ref().unwrap();
    assert!(after.is_full());
    assert_eq!(after.ordinals(), &[0, 1, 2]);
    assert_eq!(
        (0..3).map(|v| after.name(v).unwrap()).collect::<Vec<_>>(),
        ["a", "b", "c"]
    );
    assert_eq!(after.map().table_map().table_name(), "tn");
}

/// A table map without names (`binlog_row_metadata=MINIMAL`) names its columns `@<ordinal>`, and a
/// short image's values carry the TABLE ordinal they came from, not their index in the image.
#[test]
fn short_image_values_carry_their_table_ordinals() {
    let mut t = Tracker::new(Flavor::MySql, &pos("binlog.000001", 4));
    t.map_event(table_map_named(100, 9, false)).unwrap();
    let d = rows_of(&mut t, delete_rows_short(200, 9), 9);
    assert!(d.after.is_none());
    let before = d.before.as_ref().unwrap();
    assert!(!before.is_full());
    assert_eq!(before.ordinals(), &[0, 2]);
    assert_eq!(before.map().len(), 3);
    assert_eq!(
        (0..3)
            .map(|o| before.map().name(o).unwrap())
            .collect::<Vec<_>>(),
        ["@0", "@1", "@2"]
    );
    let row = d.rows[0].0.as_ref().unwrap();
    assert_eq!(row.len(), 2);
    assert_eq!(before.ordinal(1), Some(2));
    assert_eq!(before.name(1), Some("@2"));
    assert_eq!(
        row.as_ref(1),
        Some(&BinlogValue::Value(Value::Bytes(b"xy".to_vec())))
    );
}

/// The column map is built once per table map: an identical TABLE_MAP (every transaction re-sends
/// one) keeps it, a changed one builds a new one, and rows decoded before the change keep the map
/// they were decoded under — never a later one their table id now points at.
#[test]
fn rows_keep_their_own_table_map() {
    let mut t = Tracker::new(Flavor::MySql, &pos("binlog.000001", 4));
    t.map_event(table_map_named(100, 9, true)).unwrap();
    let first = rows_of(&mut t, write_rows_named(200, 9), 9);
    t.map_event(table_map_named(300, 9, true)).unwrap();
    let again = rows_of(&mut t, write_rows_named(400, 9), 9);
    let (m1, m2) = (
        first.after.as_ref().unwrap().map(),
        again.after.as_ref().unwrap().map(),
    );
    assert!(std::ptr::eq(m1, m2), "an identical TABLE_MAP keeps the map");
    t.map_event(table_map_named(500, 9, false)).unwrap();
    let changed = rows_of(&mut t, write_rows_named(600, 9), 9);
    let m3 = changed.after.as_ref().unwrap().map();
    assert!(
        !std::ptr::eq(m1, m3),
        "a changed TABLE_MAP builds a new map"
    );
    assert_eq!(m3.name(0), Some("@0"));
    assert_eq!(m1.name(0), Some("a"), "the earlier rows keep their own map");
}

#[test]
fn mariadb_events_without_log_pos() {
    // MariaDB 11.4: events inside a transaction have log_pos 0, the last one is real.
    let mut t = Tracker::new(Flavor::MariaDb, &pos("mariadb-bin.000001", 1000));
    let g = maria_gtid(1032, 77);
    assert_eq!(size(&g), 32);
    match t.map_event(g).unwrap() {
        Item::Gtid { gtid } => assert_eq!(gtid, "0-7-77"),
        other => panic!("{other:?}"),
    }
    // CREATE … SELECT: statement first (exact position: no TABLE_MAP yet) …
    let q = query(0, "db", "CREATE TABLE `db`.`c` (`a` int)");
    let after_q = 1032 + u64::from(size(&q));
    assert_eq!(
        stmt_pos(t.map_event(q).unwrap()),
        pos("mariadb-bin.000001", after_q)
    );
    // … then rows; an ANNOTATE_ROWS may have been omitted before the TABLE_MAP …
    assert!(matches!(
        t.map_event(table_map(0, 5, "db", "c")).unwrap(),
        Item::TableMap {
            table_id: 5,
            columns: 1,
            ..
        }
    ));
    let rows = match t.map_event(write_rows(0, 5, -3)).unwrap() {
        Item::Rows {
            table_id: 5,
            kind: RowsKind::Insert,
            event,
        } => event,
        other => panic!("{other:?}"),
    };
    let decoded = t.rows(5, &rows).unwrap();
    assert_eq!(decoded.len(), 1);
    assert!(decoded[0].0.is_none() && decoded[0].1.is_some());
    // … so a statement now gets the previous boundary (replaying the transaction is safe).
    let d = query(0, "db", "DROP TEMPORARY TABLE IF EXISTS `tmp`");
    assert_eq!(
        stmt_pos(t.map_event(d).unwrap()),
        pos("mariadb-bin.000001", after_q)
    );
    // The commit carries a real log_pos again.
    assert_eq!(
        commit_pos(t.map_event(xid(1500)).unwrap()),
        pos("mariadb-bin.000001", 1500)
    );
    assert_eq!(
        stmt_pos(t.map_event(query(1600, "db", "DROP TABLE x")).unwrap()),
        pos("mariadb-bin.000001", 1600)
    );
}

#[test]
fn transaction_payload_positions() {
    let mut t = Tracker::new(Flavor::MySql, &pos("binlog.000001", 4));
    let inner = [
        query(0, "db", "BEGIN"),
        table_map(0, 9, "db", "t"),
        write_rows(0, 9, 1),
        xid(0),
    ];
    let total: u64 = inner.iter().map(|e| u64::from(size(e))).sum();
    assert!(matches!(
        t.map_event(payload(900, total, 20)).unwrap(),
        Item::Other
    ));
    let items: Vec<Item> = inner.into_iter().map(|e| t.map_event(e).unwrap()).collect();
    assert!(matches!(items[0], Item::Other));
    assert!(matches!(items[2], Item::Rows { table_id: 9, .. }));
    assert_eq!(
        commit_pos(items.into_iter().last().unwrap()),
        pos("binlog.000001", 900)
    );
    assert!(t.payload.is_none());
    assert_eq!(
        stmt_pos(t.map_event(query(1000, "db", "DROP TABLE t")).unwrap()),
        pos("binlog.000001", 1000)
    );

    // A payload that mysql_async failed to expand: the next file event is an error.
    let mut t = Tracker::new(Flavor::MySql, &pos("binlog.000001", 4));
    t.map_event(payload(900, 120, 20)).unwrap();
    let err = t.map_event(xid(1000)).unwrap_err();
    assert!(err.to_string().contains("not expanded"), "{err}");
}

#[test]
fn rotation_and_table_map_retention() {
    let mut t = Tracker::new(Flavor::MySql, &pos("binlog.000001", 4));
    t.map_event(table_map(150, 3, "db", "t")).unwrap();
    let rows = match t.map_event(write_rows(180, 3, 7)).unwrap() {
        Item::Rows { event, .. } => event,
        other => panic!("{other:?}"),
    };
    assert_eq!(
        commit_pos(t.map_event(xid(200)).unwrap()),
        pos("binlog.000001", 200)
    );
    t.map_event(rotate(4, "binlog.000002", 250, false, false))
        .unwrap();
    assert_eq!(t.pos, pos("binlog.000002", 4));
    assert!(t.rows(3, &rows).is_ok(), "table maps survive one rotation");
    assert_eq!(
        commit_pos(t.map_event(xid(300)).unwrap()),
        pos("binlog.000002", 300)
    );
    t.map_event(rotate(4, "binlog.000003", 350, false, false))
        .unwrap();
    let err = t.rows(3, &rows).unwrap_err();
    assert!(err.to_string().contains("no TABLE_MAP"), "{err}");
    // Heartbeats do not move the position.
    assert!(matches!(
        t.map_event(ev(ty::HEARTBEAT, 9999, b"binlog.000003"))
            .unwrap(),
        Item::Heartbeat
    ));
    assert_eq!(t.pos, pos("binlog.000003", 4));
}

#[test]
fn event_ts_follows_real_events_only() {
    // Freshness (review O-01): `Tracker::event_ts` is the source-clock timestamp of the last
    // event that carried a usable one. A real event stamps it; a heartbeat (which a server sends
    // only when its dump has nothing left to send) and the artificial events that open a stream
    // (the re-sent FORMAT_DESCRIPTION / fake ROTATE, stamped at the connect instant) never move
    // it, so the head stands where the last real change put it.
    fn ev_at(et: u8, log_pos: u32, ts: u32, flags: u16, body: &[u8]) -> Event {
        let mut b = header(et, 7, 19 + body.len(), log_pos, flags);
        b[..4].copy_from_slice(&ts.to_le_bytes()); // overwrite the common-header timestamp
        b.extend_from_slice(body);
        read(&b)
    }
    let mut t = Tracker::new(Flavor::MySql, &pos("binlog.000001", 4));
    assert_eq!(t.event_ts, 0, "nothing read yet: 0");

    t.map_event(ev_at(ty::XID, 120, 1000, 0, &42u64.to_le_bytes()))
        .unwrap();
    assert_eq!(t.event_ts, 1000, "a real event moves the head to its ts");

    t.map_event(ev_at(ty::HEARTBEAT, 9999, 2000, 0, b"binlog.000001"))
        .unwrap();
    assert_eq!(t.event_ts, 1000, "a heartbeat must not move the head");

    t.map_event(ev_at(
        ty::XID,
        0,
        3000,
        ARTIFICIAL_FLAG,
        &42u64.to_le_bytes(),
    ))
    .unwrap();
    assert_eq!(
        t.event_ts, 1000,
        "an artificial event must not move the head"
    );

    t.map_event(ev_at(ty::XID, 400, 2500, 0, &7u64.to_le_bytes()))
        .unwrap();
    assert_eq!(t.event_ts, 2500, "the next real event moves the head again");
}

// The accessor an embedder uses to read a table's column types / metadata; it delegates to
// Tracker::table_map, which BinlogReader::table_map is a thin wrapper over.
#[test]
fn table_map_accessor() {
    let mut t = Tracker::new(Flavor::MySql, &pos("binlog.000001", 4));
    t.map_event(table_map(100, 7, "db", "items")).unwrap();
    let tme = t.table_map(7).expect("TABLE_MAP for id 7");
    assert_eq!(
        (tme.database_name().as_ref(), tme.table_name().as_ref()),
        ("db", "items")
    );
    assert_eq!(tme.columns_count(), 1);
    // 0x03 = MYSQL_TYPE_LONG, the single column `table_map` builds.
    assert_eq!(tme.get_column_type(0).unwrap().map(|c| c as u8), Some(0x03));
    assert!(t.table_map(8).is_none(), "an unseen id has no table map");
}

#[test]
fn unsupported_and_ignored_events() {
    let mut t = Tracker::new(Flavor::MariaDb, &pos("mariadb-bin.000001", 4));
    for et in 165..=171u8 {
        let err = t.map_event(ev(et, 100, &[0; 8])).unwrap_err();
        assert!(err.to_string().contains("log_bin_compress"), "{err}");
    }
    for et in [160u8, 161, 163, 164] {
        assert!(
            matches!(t.map_event(ev(et, 0, &[0; 4])).unwrap(), Item::Other),
            "type {et}"
        );
    }
    // INCIDENT reaches the caller as its own item: the copy set logs nothing.
    let et = ty::INCIDENT;
    assert!(
        matches!(
            t.map_event(ev(et, 0, &[0; 4])).unwrap(),
            Item::Incident { .. }
        ),
        "type {et}"
    );
    // Dummy rows event (table id 0x00ffffff, end of statement) is not a Rows item.
    assert!(matches!(
        t.map_event(write_rows(0, DUMMY_TABLE_ID, 0)).unwrap(),
        Item::Other
    ));
}

/// MariaDB `Partial_rows` fragment `seq` of `total` (the first one carries `len`).
fn partial_rows(total: u32, seq: u32, len: Option<u64>, chunk: &[u8]) -> Event {
    let mut b = total.to_le_bytes().to_vec();
    b.extend_from_slice(&seq.to_le_bytes());
    b.push(u8::from(len.is_some()));
    if let Some(len) = len {
        b.extend_from_slice(&len.to_le_bytes());
    }
    b.extend_from_slice(chunk);
    ev(ty::MARIA_PARTIAL_ROWS, 0, &b)
}

#[test]
fn mariadb_partial_rows_reassembled() {
    let mut t = Tracker::new(Flavor::MariaDb, &pos("mariadb-bin.000001", 1000));
    t.map_event(table_map(0, 5, "db", "c")).unwrap();
    // A WRITE_ROWS v1 event as the server fragments it: header and body, no checksum, but
    // the header's size counts one.
    let mut body = 5u64.to_le_bytes()[..6].to_vec();
    body.extend_from_slice(&1u16.to_le_bytes());
    body.extend_from_slice(&[1, 0x01, 0x00]);
    body.extend_from_slice(&(-3i32).to_le_bytes());
    let mut inner = header(ty::WRITE_ROWS_V1, 7, 19 + body.len() + 4, 0, 0);
    inner.extend_from_slice(&body);
    let chunks: Vec<&[u8]> = inner.chunks(9).collect();
    let n = chunks.len() as u32;
    assert!(n >= 3);
    let mut at = t.pos.pos;
    for (i, c) in chunks.iter().enumerate() {
        let seq = i as u32 + 1;
        let frag = partial_rows(n, seq, (seq == 1).then_some(inner.len() as u64), c);
        at += u64::from(size(&frag));
        let item = t.map_event(frag).unwrap();
        assert_eq!(
            t.pos.pos, at,
            "fragments advance the position by their size"
        );
        if seq < n {
            assert!(matches!(item, Item::Other), "{item:?}");
            continue;
        }
        let Item::Rows {
            table_id: 5,
            kind: RowsKind::Insert,
            event,
        } = item
        else {
            panic!("{item:?}");
        };
        let rows = t.rows(5, &event).unwrap();
        assert_eq!(rows.len(), 1);
        assert!(rows[0].0.is_none());
        let after = rows[0].1.as_ref().unwrap();
        assert!(
            matches!(after.as_ref(0), Some(BinlogValue::Value(Value::Int(-3)))),
            "{after:?}"
        );
    }
    // A fragment that does not continue a rows event, and a length that does not add up.
    let err = t.map_event(partial_rows(3, 2, None, &[0; 4])).unwrap_err();
    assert!(err.to_string().contains("does not continue"), "{err}");
    t.map_event(partial_rows(2, 1, Some(100), &inner[..10]))
        .unwrap();
    let err = t
        .map_event(partial_rows(2, 2, None, &inner[10..]))
        .unwrap_err();
    assert!(err.to_string().contains("the rows event has 100"), "{err}");
}

#[test]
fn status_statement_order_by_version() {
    let new = "SHOW BINARY LOG STATUS";
    let old = "SHOW MASTER STATUS";
    for (major, minor) in [(8, 0), (8, 1), (10, 11), (11, 4), (12, 3), (13, 0), (13, 2)] {
        assert_eq!(status_statements(major, minor)[0], old, "{major}.{minor}");
    }
    for (major, minor) in [(8, 2), (8, 4), (9, 0), (9, 7), (26, 7), (26, 10), (27, 1)] {
        assert_eq!(status_statements(major, minor)[0], new, "{major}.{minor}");
    }
}

#[test]
fn schema_filtered_by_binlog_filters() {
    // No filters: nothing is excluded.
    assert!(!schema_filtered("", "", "app"));
    assert!(!schema_filtered(" , ", " , ", "app"));
    // do-db lists only the schemas that are binlogged.
    assert!(!schema_filtered("app,other", "", "app"));
    assert!(schema_filtered("app,other", "", "sales"));
    // Spaces around the entries are ignored.
    assert!(!schema_filtered(" app , other ", "", "app"));
    assert!(!schema_filtered("app , other", "", "other"));
    assert!(schema_filtered("app , other", "", "sales"));
    // ignore-db excludes the schemas it lists.
    assert!(!schema_filtered("app", "other", "app"));
    assert!(schema_filtered("", "sales", "sales"));
    assert!(schema_filtered("app,sales", "sales", "sales"));
    // ignore-db wins over do-db for the schema it lists.
    assert!(schema_filtered("app", "app", "app"));
    // The server compares names exactly, case-sensitively.
    assert!(schema_filtered("APP", "", "app"));
    assert!(!schema_filtered("APP", "app", "APP"));
}

#[test]
fn crc32_known_value() {
    assert_eq!(crc32(b"123456789"), 0xCBF4_3926);
}

#[test]
fn requirement_messages() {
    assert!(requirement_problems(Flavor::MySql, "1", "ROW", "FULL", "", "").is_empty());
    assert!(requirement_problems(Flavor::MariaDb, "ON", "row", "full", "OFF", "").is_empty());
    let my = requirement_problems(Flavor::MySql, "0", "MIXED", "MINIMAL", "", "");
    assert_eq!(my.len(), 3, "{my:#?}");
    assert!(my[0].starts_with("log_bin is 0 (must be ON)") && my[0].contains("--log-bin"));
    assert!(
        my[1].contains("binlog_format is MIXED")
            && my[1].contains("SET PERSIST binlog_format='ROW'")
    );
    assert!(my[1].contains("--binlog-format=ROW"));
    assert!(
        my[2].contains("SET PERSIST binlog_row_image='FULL'")
            && my[2].contains("--binlog-row-image=FULL")
    );
    let ma = requirement_problems(Flavor::MariaDb, "", "STATEMENT", "NOBLOB", "ON", "innodb");
    assert_eq!(ma.len(), 5, "{ma:#?}");
    assert!(ma[0].starts_with("log_bin is NULL") && ma[0].contains("log_bin=ON"));
    assert!(ma[1].contains("SET GLOBAL binlog_format='ROW'") && ma[1].contains("my.cnf"));
    assert!(ma[2].contains("SET GLOBAL binlog_row_image='FULL'"));
    assert!(ma[3].contains("SET GLOBAL log_bin_compress=OFF"));
    assert!(
        ma[4].starts_with("binlog_storage_engine is innodb (must be unset")
            && ma[4].contains("remove binlog_storage_engine")
    );
}

/// The messages name lazyview by default, byte for byte as before [`set_product`] existed
/// (lazyview never calls it, and no test does: it is set once per process).
#[test]
fn default_program_names_in_messages() {
    assert_eq!(product(), ("lazyview", "LAZYVIEW_"));
    let err = replica_opts("mysql://u:p@127.0.0.1/db?tls_ca=/no/such/ca.pem").unwrap_err();
    assert_eq!(
        err.to_string(),
        "TLS CA file `/no/such/ca.pem` not found (LAZYVIEW_TLS_CA / tls_ca DSN parameter)"
    );
    assert_eq!(
        unmet_requirements("8.4.11", &["a".into(), "b".into()]),
        "server 8.4.11 does not meet lazyview's binlog requirements:\n  - a\n  - b"
    );
    assert_eq!(
        requirement_problems(Flavor::MariaDb, "ON", "row", "full", "OFF", "innodb"),
        vec![
            "binlog_storage_engine is innodb (must be unset: a binlog kept in the storage engine \
             is only served to replicas that start from a GTID, and lazyview still starts by \
             file and position whenever the saved cursor carries no GTID set — a first build \
             never has one); fix: remove binlog_storage_engine from my.cnf and restart"
                .to_string()
        ]
    );
    let dup = mysql_async::Error::Server(mysql_async::ServerError {
        code: 1236,
        message: "A replica with the same server_uuid/server_id as this replica has connected \
                  to the source"
            .into(),
        state: "HY000".into(),
    });
    let at = Position {
        file: "binlog.000002".into(),
        pos: 4,
    };
    assert_eq!(
        BinlogReader::map_error(dup, &at, 77).to_string(),
        "another replica connected with the same server_id 77 and the server dropped this \
         stream (at binlog.000002:4); give every lazyview instance and every real replica a \
         unique server_id (LAZYVIEW_SERVER_ID)"
    );
}

#[test]
fn privilege_and_duplicate_id_detection() {
    let se = |code, msg: &str| mysql_async::ServerError {
        code,
        message: msg.into(),
        state: "HY000".into(),
    };
    let wrap = |e: mysql_async::ServerError| {
        anyhow::Error::new(mysql_async::Error::Server(e)).context("outer")
    };
    // as observed on the test servers
    let denied = [
        se(1045, "Access denied for user 'u'@'%' (using password: YES)"),
        se(1227, "Access denied; you need (at least one of) the SUPER, REPLICATION CLIENT privilege(s) for this operation"),
        se(1227, "Access denied; you need (at least one of) the BINLOG MONITOR privilege(s) for this operation"),
        se(1044, "Access denied for user 'u'@'%' to database 'x'"),
        se(1142, "SELECT command denied to user 'u'@'localhost' for table 't'"),
        se(1370, "execute command denied to user 'u'@'%' for routine 'p'"),
    ];
    for e in denied {
        let err = wrap(e);
        assert!(is_access_denied(&err), "{err:#}");
        assert!(!is_duplicate_server_id(&err) && !is_missing_binlog(&err));
    }
    assert!(with_hint(wrap(se(1227, "… BINLOG MONITOR …")))
        .to_string()
        .contains("GRANT BINLOG MONITOR"));
    assert!(with_hint(wrap(se(1227, "… REPLICATION CLIENT …")))
        .to_string()
        .contains("GRANT REPLICATION CLIENT"));
    assert!(is_access_denied(&anyhow!("x").context(
        "the account needs the REPLICATION SLAVE privilege (…)"
    )));
    let dups = [
        se(1236, "A replica with the same server_uuid/server_id as this replica has connected to the source; the first event 'binlog.000009' at 4"),
        se(1236, "A slave with the same server_uuid/server_id as this slave has connected to the master"),
        se(4052, "A slave with the same server_uuid/server_id is already connected; the first event 'mariadb-bin.000010' at 4"),
    ];
    for e in dups {
        let err = wrap(e);
        assert!(is_duplicate_server_id(&err), "{err:#}");
        assert!(!is_access_denied(&err) && !is_missing_binlog(&err));
    }
    let missing = wrap(se(
        1236,
        "Could not find first log file name in binary log index file",
    ));
    assert!(!is_duplicate_server_id(&missing) && !is_access_denied(&missing));
    assert!(!is_access_denied(&wrap(se(
        1064,
        "You have an error in your SQL syntax"
    ))));
}

#[test]
fn flavor_detection() {
    assert_eq!(
        Flavor::from_version("10.11.14-MariaDB-log"),
        Flavor::MariaDb
    );
    assert_eq!(Flavor::from_version("13.2.0-MariaDB-log"), Flavor::MariaDb);
    assert_eq!(Flavor::from_version("8.0.43-34"), Flavor::MySql);
    assert_eq!(Flavor::from_version("8.4.6"), Flavor::MySql);
    assert_eq!(Flavor::from_version("9.7.2-2"), Flavor::MySql);
    assert_eq!(Flavor::from_version("26.7.0"), Flavor::MySql);
}

#[test]
fn probe_absent_only_for_unknown_variable() {
    let se = |code| {
        mysql_async::Error::Server(mysql_async::ServerError {
            code,
            message: "x".into(),
            state: "HY000".into(),
        })
    };
    // 1193 ER_UNKNOWN_SYSTEM_VARIABLE: the server says the variable does not exist.
    assert!(connect::probe_var_is_absent(&se(1193)));
    // 2013 lost connection: a blip, so it must fail preflight, never read as "absent".
    assert!(!connect::probe_var_is_absent(&se(2013)));
}

#[test]
fn transient_classifier_table() {
    let srv = |code| {
        anyhow::Error::new(mysql_async::Error::Server(mysql_async::ServerError {
            code,
            message: "x".into(),
            state: "HY000".into(),
        }))
    };
    // The one transient set: the server or this connection is going away.
    for code in [
        1040, 1053, 1203, 1205, 1213, 1290, 1317, 1927, 1969, 2006, 2013, 3024, 3169, 4031,
    ] {
        assert!(is_transient(&srv(code)), "{code} must be transient");
        assert!(
            is_transient(&srv(code).context("outer")),
            "{code} through a context"
        );
    }
    // Never transient by accident: privilege, syntax, constraint, unknown variable, purged binlog.
    for code in [1045, 1064, 1062, 1193, 1236] {
        assert!(
            !is_transient(&srv(code).context("outer")),
            "{code} must not be transient"
        );
    }
    // IO kinds that mean the connection is gone classify; a plain io::Error in the chain too.
    for kind in [
        std::io::ErrorKind::ConnectionRefused,
        std::io::ErrorKind::ConnectionReset,
        std::io::ErrorKind::BrokenPipe,
        std::io::ErrorKind::TimedOut,
        std::io::ErrorKind::UnexpectedEof,
    ] {
        assert!(is_transient(&anyhow::Error::new(mysql_async::Error::Io(
            mysql_async::IoError::Io(std::io::Error::new(kind, "x"))
        ))));
        assert!(
            is_transient(&anyhow::Error::new(std::io::Error::new(kind, "x"))),
            "{kind:?}"
        );
    }
    assert!(!is_transient(&anyhow::Error::new(mysql_async::Error::Io(
        mysql_async::IoError::Io(std::io::Error::new(std::io::ErrorKind::NotFound, "x",))
    ))));
    assert!(is_transient(&anyhow::Error::new(
        mysql_async::Error::Driver(mysql_async::DriverError::ConnectionClosed)
    )));
}

/// PR B: what the GTID dump's error codes become, and how the cursor's set text reaches the
/// wire. ER_MISSING_GTID (3082) is the dump's own "position gone": the same typed answer the
/// MissingBinlog policy already speaks. Purged-worded 1236 keeps flowing through
/// `missing_binlog_message` (source owns its wording); an unrelated 1236 stays untyped.
#[test]
fn gtid_dump_error_mapping() {
    let se = |code, msg: &str| mysql_async::ServerError {
        code,
        message: msg.into(),
        state: "HY000".into(),
    };
    let at = Position {
        file: "binlog.000007".into(),
        pos: 4,
    };
    let gone = se(
        3082,
        "Cannot find the requested GTID 'aaaaaaaa-1111-2222-3333-444444444444:9' in the \
         binary log",
    );
    let e = BinlogReader::map_error(mysql_async::Error::Server(gone), &at, 77);
    assert!(
        e.downcast_ref::<MissingBinlog>().is_some(),
        "3082 not typed as missing: {e:#}"
    );
    let purged = se(
        1236,
        "Cannot replicate because the source purged required binary logs. Replicate the \
         missing transactions from elsewhere.",
    );
    let e = BinlogReader::map_error(mysql_async::Error::Server(purged), &at, 77);
    assert!(
        e.downcast_ref::<MissingBinlog>().is_some(),
        "purged-worded 1236 not typed as missing: {e:#}"
    );
    let other = se(
        1236,
        "Misconfigured source: BINLOG_FORMAT is set to STATEMENT.",
    );
    let e = BinlogReader::map_error(mysql_async::Error::Server(other), &at, 77);
    assert!(
        e.downcast_ref::<MissingBinlog>().is_none(),
        "unrelated 1236 mistyped as missing: {e:#}"
    );
}

/// The cursor's `g=` text → the request's SID blocks: inclusive intervals go out half-open
/// (the server's `UUID_set_compaction` shape), gno 0 names no transaction, and a set with
/// nothing usable is an error — never an empty GTID dump, which would mean "from my oldest
/// binlog" to the server.
#[test]
fn gtid_dump_sids_wire_shape() {
    let sids = crate::source::mysql::dump_sids(
        "AAAAAAAA-1111-2222-3333-444444444444:1-3:5,bbbbbbbb-1111-2222-3333-444444444444:7",
    )
    .unwrap();
    // A uuid on the wire is its 16 raw bytes, hyphens gone, big-endian as written.
    let uuid = |n: u8| -> [u8; 16] {
        [
            n, n, n, n, 0x11, 0x11, 0x22, 0x22, 0x33, 0x33, 0x44, 0x44, 0x44, 0x44, 0x44, 0x44,
        ]
    };
    assert_eq!(sids.len(), 2);
    assert_eq!(sids[0].uuid(), uuid(0xaa));
    assert_eq!(
        sids[0]
            .intervals()
            .iter()
            .map(|i| (i.start(), i.end()))
            .collect::<Vec<_>>(),
        vec![(1, 4), (5, 6)],
    );
    assert_eq!(sids[1].uuid(), uuid(0xbb));
    assert_eq!(
        sids[1]
            .intervals()
            .iter()
            .map(|i| (i.start(), i.end()))
            .collect::<Vec<_>>(),
        vec![(7, 8)],
    );
    // Same uuid across groups: merged, one block.
    let sids = crate::source::mysql::dump_sids(
        "cccccccc-1111-2222-3333-444444444444:1-2,cccccccc-1111-2222-3333-444444444444:3",
    )
    .unwrap();
    assert_eq!(sids.len(), 1);
    assert_eq!(sids[0].intervals().len(), 1); // 1-2 and 3 coalesce
                                              // Nothing usable: refused, not sent.
    for bad in [
        "",
        "   ",
        "not-a-uuid:1-2",
        "dddddddd-1111-2222-3333-444444444444:",
        "dddddddd-1111-2222-3333-444444444444:0",
        "dddddddd-1111-2222-3333-444444444444:0-0",
    ] {
        assert!(
            crate::source::mysql::dump_sids(bad).is_err(),
            "{bad:?} must be refused"
        );
    }
}

// ---- A-02: an event this build cannot decode is tagged, and is not a network fault

/// The family the review names: a rows event whose `TABLE_MAP` was never seen. The error has to
/// name the kind, the table and the position (the owner's ruling of 2026-11-16 keeps this fatal,
/// so the one ERROR line is the whole record), and it must classify as undecodable rather than
/// transient: the engine backs off instead of reconnecting every 200 ms on the network schedule.
#[test]
fn undecodable_rows_event_names_kind_table_position() {
    let t = Tracker::new(Flavor::MySql, &pos("binlog.000001", 4));
    let err = t.rows(7, &write_rows(240, 7, 1)).unwrap_err();
    assert!(crate::source::is_undecodable(&err), "{err}");
    assert!(
        !is_transient(&err),
        "a decoder failure is not a network fault: {err}"
    );
    let m = format!("{err:#}");
    assert!(
        m.contains(&format!(
            "cannot decode rows(WRITE_ROWS_V1)({})",
            ty::WRITE_ROWS_V1
        )),
        "{m}"
    );
    assert!(m.contains("table id 7"), "{m}");
    assert!(m.contains("binlog.000001:240"), "{m}");
    assert!(m.contains("no TABLE_MAP"), "{m}");
}

/// With a `TABLE_MAP` seen, the line names the table rather than an id an operator cannot read,
/// and a failure of the row decode itself (not the missing map) is tagged the same way.
#[test]
fn undecodable_rows_event_names_the_table() {
    let mut t = Tracker::new(Flavor::MySql, &pos("binlog.000001", 4));
    t.map_event(table_map(100, 9, "shop", "items")).unwrap();
    // A rows event that names another table than the id it was filed under: the decoder refuses
    // it, and what the operator must see is the table the map was for.
    let err = t.rows(9, &write_rows(320, 10, 1)).unwrap_err();
    assert!(crate::source::is_undecodable(&err), "{err}");
    assert!(!is_transient(&err), "{err}");
    let m = format!("{err:#}");
    assert!(m.contains("table `shop`.`items`"), "{m}");
    assert!(m.contains("binlog.000001:320"), "{m}");
    assert!(m.contains("not 9"), "{m}");
}

/// A mapping failure of the event itself (an event type this build refuses to read) is tagged too,
/// with the kind and the position and no table: the bytes name none.
#[test]
fn undecodable_map_failure_names_kind_and_position() {
    let mut t = Tracker::new(Flavor::MariaDb, &pos("mariadb-bin.000001", 4));
    // MariaDB's compressed events need `binlog_commit_order_support`, which the reader refuses:
    // a real "this build cannot read it" for the flavor it is not meant for.
    let err = t
        .map_event(ev(ty::MARIA_QUERY_COMPRESSED, 512, &[0; 8]))
        .unwrap_err();
    assert!(crate::source::is_undecodable(&err), "{err}");
    assert!(!is_transient(&err), "{err}");
    let m = format!("{err:#}");
    assert!(
        m.contains(&format!(
            "cannot decode QUERY(compressed)({}) at mariadb-bin.000001:512",
            ty::MARIA_QUERY_COMPRESSED
        )),
        "{m}"
    );
    assert!(m.contains("log_bin_compress"), "{m}");
}

/// The other half of the rule: nothing that means "the source went away" may read as undecodable,
/// or a cut connection would back off on the decoder's schedule.
#[test]
fn a_network_fault_is_never_undecodable() {
    let srv = |code: u16, msg: &str| {
        anyhow::Error::new(mysql_async::Error::Server(mysql_async::ServerError {
            code,
            message: msg.into(),
            state: "HY000".into(),
        }))
    };
    for (code, msg) in [
        (2013u16, "Lost connection to source during query"),
        (1236, "Master has purged all binlogs for the replica"),
        (1040, "Too many connections"),
    ] {
        let e = srv(code, msg);
        assert!(
            !crate::source::is_undecodable(&e),
            "{code} is not the decoder"
        );
    }
    for kind in [
        std::io::ErrorKind::ConnectionReset,
        std::io::ErrorKind::UnexpectedEof,
        std::io::ErrorKind::TimedOut,
    ] {
        let e = anyhow::Error::new(mysql_async::Error::Io(mysql_async::IoError::Io(
            std::io::Error::new(kind, "x"),
        )));
        assert!(
            !crate::source::is_undecodable(&e),
            "{kind:?} is not the decoder"
        );
        assert!(is_transient(&e), "{kind:?} is the network's");
    }
    // A dump packet that is not a readable event at all is the decoder's: invalid data.
    let e = anyhow::Error::new(std::io::Error::new(
        std::io::ErrorKind::InvalidData,
        "not a binlog event",
    ));
    assert!(crate::source::is_undecodable(&e));
    assert!(!is_transient(&e));
}

// ---------------------------------------------------------------------------------------------
// C-01 (#7): the image slot maps the reader reconciles once per (table, layout).

/// A table of INTEGER columns with the given ordinals generated (`storeds` STORED, `virtuals`
/// VIRTUAL): the catalog shape the layout probes of `plan/decisions.md` measure.
fn generated_table(
    names: &[&str],
    virtuals: &[usize],
    storeds: &[usize],
) -> crate::catalog::TableInfo {
    use crate::catalog::{Column, Generated};
    let mut columns = names
        .iter()
        .map(|n| Column::simple(n, "int"))
        .collect::<Vec<_>>();
    for &i in virtuals.iter().chain(storeds.iter()) {
        columns[i].generated = Some(Generated {
            expr: format!("(`{}` + 1)", names[i - 1]),
            stored: storeds.contains(&i),
            deps: None,
        });
    }
    crate::catalog::TableInfo {
        schema: "db".into(),
        name: "t".into(),
        columns,
        pk: vec![0],
        unique_keys: vec![],
        cascades: vec![],
        is_view: false,
        view_bases: vec![],
    }
}

fn key() -> crate::catalog::TableRef {
    ("db".to_string(), "t".to_string())
}

/// The candidate layouts follow the MEASURED table (`source::MEASURED_BASE_ONLY`), pinned per
/// measured release: only 11.4.13 and 13.0.2 write base-only UPDATE/DELETE images and get the
/// three layouts; every other measured release, every unmeasured one and the MySQL family log
/// the full catalog (no reconciliation, no setup refusal). An unmeasured MariaDB release, and a
/// measured full-catalog one, refuse a base-only image at the event; a compacting one maps it.
#[test]
fn image_layouts_matrix() {
    use crate::source::{image_layouts, refused_layout, Skip};
    let three = vec![Skip::None, Skip::NonVirtual, Skip::Base];
    for (version, base_only) in [
        ("11.4.13-MariaDB-ubu2404-log", true),
        ("11.4.14-MariaDB-ubu2404-log", false),
        ("11.8.10-MariaDB-ubu2404-log", false),
        ("12.3.4-MariaDB-ubu2404-log", false),
        ("13.0.2-MariaDB-ubu2604-log", true),
        ("13.1.2-MariaDB-ubu2604-log", false),
        ("13.2.1-MariaDB-ubu2604-log", false),
        // The replication prefix a replica reports.
        ("5.5.5-13.0.2-MariaDB", true),
        // Not measured: the full catalog, and a base-only image refused at the event.
        ("10.11.14-MariaDB", false),
        ("11.4.2-MariaDB", false),
        ("11.4.12-MariaDB", false),
        ("13.0.1-MariaDB", false),
        ("13.0.20-MariaDB", false),
    ] {
        let (layouts, refused) = if base_only {
            (three.clone(), None)
        } else {
            (vec![Skip::None], Some(Skip::Base))
        };
        assert_eq!(
            image_layouts(Flavor::MariaDb, version),
            layouts,
            "{version}"
        );
        assert_eq!(
            refused_layout(Flavor::MariaDb, version),
            refused,
            "{version}"
        );
    }
    for (flavor, version) in [
        (Flavor::MySql, "8.4.0"),
        (Flavor::MySql, "9.7.0"),
        (Flavor::Percona, "8.4.0-2"),
        // A MySQL-family release whose numbers equal a compacting MariaDB release's.
        (Flavor::MySql, "13.0.2"),
    ] {
        assert_eq!(
            image_layouts(flavor, version),
            vec![Skip::None],
            "the MySQL family logs generated columns in every image: {version}"
        );
        assert_eq!(refused_layout(flavor, version), None, "{version}");
    }
}

/// One entry per distinct width, each naming the catalog column of every slot; a column the
/// layout leaves out has no slot at all, so nothing resolves to it. The layout that is the
/// catalog in catalog order resolves to no map at all — see
/// [`image_maps_of_a_catalog_order_image_are_read_by_position`].
#[test]
fn image_maps_by_layout() {
    use crate::binlog::ImageRead;
    use crate::source::{image_layouts, Skip};
    let mut t = Tracker::new(Flavor::MariaDb, &pos("mariadb-bin.000001", 4));
    let info = generated_table(&["id", "name", "g", "base", "extra"], &[2], &[3]);
    // The TABLE_MAP count is the full catalog width on every server we measure.
    //
    // #492: `mut` because reconciling writes the memo through `&mut self`, which is what keeps
    // the reader `Sync`; reading it (`image_map`, `image_maps_reconciled`) stays `&self`.
    t.set_image_maps(
        key(),
        &info,
        5,
        image_layouts(Flavor::MariaDb, "13.0.2-MariaDB"),
    )
    .expect("reconciles");

    // The full-catalog image is the catalog: the plain positional read, no map.
    assert!(
        matches!(t.image_map(&key(), 5), ImageRead::Positional),
        "the FULL layout is the catalog in catalog order"
    );

    // WORK/DELETE: the VIRTUAL column is gone, `base` shifts down one slot.
    let nw = mapped(&t, &key(), 4, "the no-virtual layout");
    assert_eq!((nw.column_of(0), nw.column_of(1)), (Some(0), Some(1)));
    assert_eq!(
        (nw.column_of(2), nw.column_of(3)),
        (Some(3), Some(4)),
        "the slots after a VIRTUAL column name the columns after it"
    );
    assert_eq!(nw.column_of(4), None, "past the end of this layout");

    // WRITE_ROWS / PARTIAL_UPDATE / bulk: only the stored columns.
    let base = mapped(&t, &key(), 3, "the base-columns layout");
    assert_eq!(
        (base.column_of(0), base.column_of(1), base.column_of(2)),
        (Some(0), Some(1), Some(4))
    );
    assert_eq!(base.column_of(3), None);

    // An image of a width no layout has: refuse, never guess.
    assert!(matches!(t.image_map(&key(), 2), ImageRead::Refused));
    // An unknown table stays the identity path (the pre-#7 reader).
    assert!(matches!(
        t.image_map(&("db".into(), "other".into()), 5),
        ImageRead::Positional
    ));

    // A table with nothing generated answers all three candidates identically: no map at all,
    // and the table is still "reconciled" (the TABLE_MAP fast path must not retry the catalog).
    let plain = generated_table(&["id", "a", "b"], &[], &[]);
    t.set_image_maps(
        ("db".into(), "p".into()),
        &plain,
        3,
        &[Skip::None, Skip::NonVirtual, Skip::Base],
    )
    .expect("identical candidates collapse");
    assert!(
        t.image_maps_reconciled(&("db".into(), "p".into()), 3),
        "a table with no map to store is still reconciled (R3)"
    );
    {
        let w = 3;
        assert!(
            matches!(
                t.image_map(&("db".into(), "p".into()), w),
                ImageRead::Positional
            ),
            "every candidate of a table with nothing generated is the catalog itself"
        );
    }
}

/// The map of one width, or a failure naming what was expected of it.
fn mapped(t: &Tracker, table: &crate::catalog::TableRef, width: usize, why: &str) -> ImageMap {
    use crate::binlog::ImageRead;
    match t.image_map(table, width) {
        ImageRead::Mapped(m) => m,
        other => panic!("expected a map for {width} slots ({why}), got {other:?}"),
    }
}

/// The catalog-order layout is not a map. A map tells every consumer the image was
/// slot-compacted, which moves it off main's #321 path (`cascade::carries` reads a row by
/// catalog ordinal; its counted short image and `Cache::distrust` answer an image that cannot
/// be read at a column a route reads). Handed out for a MySQL-family table, the identity map
/// made a `PARTIAL_JSON` child row look readable: the row was filed with the JSON column
/// unread, uncharged and trusted (`pinned::reg_cascade_partial_child_json`, red on mysql97,
/// mysql2610 and percona97, where the server logs the cascade and nothing expands the row).
///
/// So: where every layout of a table is the catalog, nothing is ever compacted and every
/// width reads by positions — a narrower image is a short one, main's question, never a
/// refusal. Where the server compacts, the catalog's own width reads by positions, a
/// compacted width is a map (even one whose slots stand in catalog order: trailing generated
/// columns), and any other width is refused.
#[test]
fn image_maps_of_a_catalog_order_image_are_read_by_position() {
    use crate::binlog::ImageRead;
    use crate::source::{image_layouts, Skip};
    let positional =
        |t: &Tracker, w: usize| matches!(t.image_map(&key(), w), ImageRead::Positional);

    // The whole MySQL family: one candidate, the catalog (the engine does not even reconcile
    // there; this is the reader's own answer for such a candidate set).
    let mut t = Tracker::new(Flavor::MySql, &pos("mysql-bin.000001", 4));
    let info = generated_table(&["id", "name", "g"], &[2], &[]);
    t.set_image_maps(key(), &info, 3, image_layouts(Flavor::MySql, "8.4.0"))
        .expect("reconciles");
    assert!(
        (0..=3).all(|w| positional(&t, w)),
        "nothing is compacted: every width is main's positional read"
    );
    assert!(
        t.image_maps_reconciled(&key(), 3) && t.image_map_shape(&key()) != (0, 0),
        "and the memo still answers for it (R3) under a real shape (the R1 latch key)"
    );

    // The same table on a compacting MariaDB release: the catalog's width reads by positions, the two
    // candidates that leave the VIRTUAL column out are one map, any other width is refused.
    let mut t = Tracker::new(Flavor::MariaDb, &pos("mariadb-bin.000001", 4));
    let maria = image_layouts(Flavor::MariaDb, "13.0.2-MariaDB");
    t.set_image_maps(key(), &info, 3, maria)
        .expect("reconciles");
    assert!(positional(&t, 3));
    assert!(matches!(t.image_map(&key(), 2), ImageRead::Mapped(_)));
    assert!(matches!(t.image_map(&key(), 1), ImageRead::Refused));

    // A table with nothing generated on the same server: nothing to compact, so no width of
    // it is a layout question.
    let plain = generated_table(&["id", "a", "b"], &[], &[]);
    t.set_image_maps(key(), &plain, 3, maria)
        .expect("reconciles");
    assert!((0..=3).all(|w| positional(&t, w)));

    // Trailing generated columns: the base layout stands in catalog order and is still
    // narrower than the catalog — a layout fact a consumer must keep seeing, so it is a map.
    let trailing = generated_table(&["id", "a", "b", "g"], &[3], &[]);
    t.set_image_maps(key(), &trailing, 4, &[Skip::None, Skip::Base])
        .expect("the two layouts");
    let base = mapped(&t, &key(), 3, "the trailing-generated base layout");
    assert_eq!(
        (
            base.column_of(0),
            base.column_of(1),
            base.column_of(2),
            base.column_of(3)
        ),
        (Some(0), Some(1), Some(2), None),
        "in catalog order, one column short"
    );
    assert!(positional(&t, 4), "the full-width image of the same table");
    assert!(matches!(t.image_map(&key(), 2), ImageRead::Refused));
}

/// R3: the TABLE_MAP of every later transaction of an unchanged table must cost
/// neither the catalog lookup nor a rebuild. The reader answers "already
/// reconciled" for the same declared width; a DDL forget drops the answer, and a
/// poisoned table never claims it. A same-width definition change (the catalog
/// fingerprint moved) rebuilds the maps.
#[test]
fn image_maps_reconcile_once_per_table_shape() {
    use crate::binlog::ImageRead;
    use crate::source::{image_layouts, Skip};
    let maria = image_layouts(Flavor::MariaDb, "13.0.2-MariaDB");
    let mut t = Tracker::new(Flavor::MariaDb, &pos("mariadb-bin.000001", 4));
    let info = generated_table(&["id", "name", "g", "base", "extra"], &[2], &[3]);
    t.set_image_maps(key(), &info, 5, maria)
        .expect("reconciles");
    assert!(
        t.image_maps_reconciled(&key(), 5),
        "an unchanged table's next TABLE_MAP passes without the catalog"
    );
    assert!(
        !t.image_maps_reconciled(&key(), 4),
        "a new table-map shape is not the reconciled one"
    );
    // Re-calling with the same shape rebuilds nothing (the early return: the
    // width the rows resolve by is untouched).
    t.set_image_maps(key(), &info, 5, maria)
        .expect("idempotent");
    assert!(
        matches!(t.image_map(&key(), 4), ImageRead::Mapped(_)),
        "same maps"
    );

    // The definition moves under the same width (STORED `base` turned VIRTUAL):
    // the fingerprint differs and the layouts are rebuilt.
    let moved = generated_table(&["id", "name", "g", "base", "extra"], &[2, 3], &[]);
    t.set_image_maps(key(), &moved, 5, maria)
        .expect("re-reconciles");
    assert!(
        matches!(t.image_map(&key(), 4), ImageRead::Refused),
        "the 4-slot layout of the old shape is gone: no layout has that width now"
    );

    // A DDL boundary drops the entry: the next TABLE_MAP must re-read the catalog.
    t.forget_image_maps(&key());
    assert!(
        !t.image_maps_reconciled(&key(), 5),
        "forgotten is not reconciled"
    );
    assert!(
        matches!(t.image_map(&key(), 5), ImageRead::Positional),
        "and the map is gone"
    );

    // A poisoned table never claims the fast path: it retries every TABLE_MAP
    // (a catalog that answers again un-poisons it).
    t.set_image_maps(key(), &info, 4, &[Skip::None])
        .expect_err("the count disagrees");
    assert!(
        !t.image_maps_reconciled(&key(), 4),
        "poison is not reconciled"
    );
    assert!(!t.image_maps_reconciled(&key(), 5), "not under any width");
    t.set_image_maps(key(), &info, 5, maria)
        .expect("the retry reconciles");
    assert!(
        t.image_maps_reconciled(&key(), 5),
        "and un-poisons the table"
    );

    // The `(db, "*")` DDL form clears everything, as the catalog clear does.
    t.forget_all_image_maps();
    assert!(
        !t.image_maps_reconciled(&key(), 5),
        "cleared is not reconciled"
    );
}

/// A TABLE_MAP count that disagrees with the catalog cannot be reconciled: the table is
/// poisoned (every rows event refused) rather than read by guessed positions.
#[test]
fn image_maps_of_an_unreconcilable_table_are_poisoned() {
    use crate::binlog::ImageRead;
    let mut t = Tracker::new(Flavor::MariaDb, &pos("mariadb-bin.000001", 4));
    let info = generated_table(&["id", "name", "g", "base", "extra"], &[2], &[]);
    let e = t
        .set_image_maps(key(), &info, 4, &[crate::source::Skip::None])
        .expect_err("the TABLE_MAP count must agree with the catalog");
    assert!(e.contains("columns"), "{e}");
    assert!(t.has_image_maps(&key()), "the refusal is remembered");
    for w in [0, 3, 4, 5, 9] {
        assert!(
            matches!(t.image_map(&key(), w), ImageRead::Refused),
            "a poisoned table resolves no width"
        );
    }
    // The engine poisons a table whose catalog row is gone; DDL drops the entry, so the next
    // TABLE_MAP reconciles against the new catalog.
    t.poison_image_maps(("db".into(), "gone".into()));
    assert!(matches!(
        t.image_map(&("db".into(), "gone".into()), 4),
        ImageRead::Refused
    ));
    t.forget_image_maps(&key());
    assert!(!t.has_image_maps(&key()));
    assert!(
        matches!(t.image_map(&key(), 4), ImageRead::Positional),
        "no entry: the identity path"
    );
}
