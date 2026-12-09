//! What one decoded row costs the reader, measured on lazyview's own decode.
//!
//! lazyview #609 made the reader's decode twin ([`lazyview::source::mysql::decode_twin`]) carry no
//! schema and table names: a decoded column is built with them, mysql_common copies them per
//! column of every row, and nothing reads them off a decoded row (the names a rule matches on come
//! from the table map itself, and every column keeps its own name). lazyview #612 went one step
//! further for the reader's positional path ([`lazyview::source::mysql::decode_twin_bare`]): since
//! [`lazyview::binlog::ImageColumns`] says which column every value is from the event's own bitmap and
//! not from a value's name, the twin of that path carries no column names either ([`Tracker`]
//! prefers the bare twin and falls back to the named one where the body does not line up). This is
//! lazywf's own before/after for both, on this machine and this build profile: the same rows event
//! decoded three times — with the table map as the server logged it (what the reader decoded before
//! #609), with the named twin (what it decodes after #609), and with the bare twin (what the
//! positional path decodes after #612).
//!
//! All three arms go through lazyview's code: the twins come from `decode_twin` and
//! `decode_twin_bare`, the rows from `RowsEvent::rows`, so nothing here re-implements the reader.
//! The counting allocator is the test binary's ([`crate::alloc_measure`]), which counts this
//! thread's allocations only, so a parallel test cannot perturb the number.
//!
//! Two shapes are measured, because a name costs a copy only where a name was logged: the shape
//! #609 measured (`binlog_row_metadata=NO_LOG`, what MariaDB logs by default) and the same table
//! with its names logged (`FULL`). Run the measurement alone, as the numbers in the PR body were
//! taken:
//!
//! ```text
//! cargo test --lib rows_decode_alloc -- --ignored --nocapture
//! ```

use crate::alloc_measure as measure;
use lazyview::source::mysql::{decode_twin, decode_twin_bare};
use mysql_async::binlog::events::{
    Event, EventData, FormatDescriptionEvent, RowsEventData, TableMapEvent,
};
use mysql_async::binlog::BinlogVersion;
use std::time::Instant;

/// Eight `INT` columns: the shape lazyview measured in #609, so the two sets of numbers line up.
const COLS: usize = 8;
/// Rows in the one rows event. The event's fixed cost (its header, its bitmaps) is paid once, so
/// the per-row number is not diluted by it.
const ROWS: usize = 2048;
/// Decodes of the same event. One decode allocates every row afresh, so this is the reader's work
/// over 200 batches of the same size; the mean is what a run of any length sees.
const REPS: usize = 200;
/// Decodes thrown away before the measured ones, so the first-touch costs (a fresh arena, the
/// branch predictor, the allocator's first chunk of this size) are not in the number.
const WARMUP: usize = 5;

const TABLE_MAP: u8 = 0x13;
const WRITE_ROWS_V1: u8 = 0x17;

/// A binlog event with a plain v4 header and no checksum, read the way lazyview's own tests read
/// one: the same `Event` the reader hands `Tracker::rows`.
fn event(et: u8, body: &[u8]) -> Event {
    let mut b = Vec::with_capacity(19 + body.len());
    b.extend_from_slice(&0u32.to_le_bytes()); // timestamp
    b.push(et);
    b.extend_from_slice(&7u32.to_le_bytes()); // server id
    b.extend_from_slice(&u32::try_from(19 + body.len()).expect("fits").to_le_bytes());
    b.extend_from_slice(&0u32.to_le_bytes()); // log pos
    b.extend_from_slice(&0u16.to_le_bytes()); // flags
    b.extend_from_slice(body);
    Event::read(
        &FormatDescriptionEvent::new(BinlogVersion::Version4),
        &b[..],
    )
    .expect("reads")
}

/// TABLE_MAP for `shop`.`orders`, `COLS` plain `INT` columns and no column names logged: what a
/// server with `binlog_row_metadata=NO_LOG` logs, MariaDB's default and the shape #609 measured.
fn table_map_body(table_id: u64, schema: &str, table: &str) -> Vec<u8> {
    table_map_bodied(table_id, schema, table, None)
}

/// The same TABLE_MAP with `names` as its `COLUMN_NAME` optional metadata field — what a server
/// with `binlog_row_metadata=FULL` logs, and the shape where a decoded column's name is a string
/// the decoder copies (`None`: no names logged at all).
fn table_map_body_named(table_id: u64, schema: &str, table: &str, names: &[&str]) -> Vec<u8> {
    table_map_bodied(table_id, schema, table, Some(names))
}

fn table_map_bodied(table_id: u64, schema: &str, table: &str, names: Option<&[&str]>) -> Vec<u8> {
    let mut b = table_id.to_le_bytes()[..6].to_vec();
    b.extend_from_slice(&1u16.to_le_bytes()); // flags
    for name in [schema, table] {
        b.push(name.len() as u8);
        b.extend_from_slice(name.as_bytes());
        b.push(0);
    }
    b.push(COLS as u8); // column count: one lenenc byte below 251
    b.extend_from_slice(&[0x03; COLS]); // MYSQL_TYPE_LONG, one per column
    b.push(0); // metadata length: an INT needs none
    b.push(0xff); // the NULL bitmap: every column is nullable
    if let Some(names) = names {
        let mut value = Vec::new();
        for name in names {
            value.push(name.len() as u8); // lenenc: below 251
            value.extend_from_slice(name.as_bytes());
        }
        b.push(4); // COLUMN_NAME
        b.push(value.len() as u8);
        b.extend_from_slice(&value);
    }
    b
}

/// WRITE_ROWS v1 with `ROWS` rows of `COLS` distinct `INT`s. Every column is present, no value is
/// NULL; the null bitmap each row carries is the event's per-row one.
fn rows_body(table_id: u64) -> Vec<u8> {
    let mut b = table_id.to_le_bytes()[..6].to_vec();
    b.extend_from_slice(&1u16.to_le_bytes()); // STMT_END
    b.push(COLS as u8); // column count
    b.push(0xff); // columns present: all of them
    for i in 0..ROWS as u32 {
        b.push(0x00); // this row's null bitmap: no NULLs
        for c in 0..COLS as u32 {
            b.extend_from_slice(&((i * COLS as u32 + c) as i32).to_le_bytes());
        }
    }
    b
}

/// Decodes every row of `re` with `tme`, the way `Tracker::rows_inner` does, and returns the number
/// of rows the decode produced (so nothing can be optimized away).
fn decode_rows(re: &RowsEventData<'_>, tme: &TableMapEvent<'static>) -> usize {
    re.rows(tme)
        .collect::<std::io::Result<Vec<_>>>()
        .expect("decodes")
        .len()
}

/// One arm: `REPS` decodes, timed and counted together, then divided by the rows they decoded.
fn measure_arm(name: &str, re: &RowsEventData<'_>, tme: &TableMapEvent<'static>) -> (f64, f64) {
    for _ in 0..WARMUP {
        assert_eq!(decode_rows(re, tme), ROWS);
    }
    let at = Instant::now();
    let (rows, allocs) = measure::count(|| (0..REPS).map(|_| decode_rows(re, tme)).sum::<usize>());
    let ns = at.elapsed().as_nanos() as f64 / rows as f64;
    let per_row = allocs as f64 / rows as f64;
    println!("{name}: {per_row:.1} allocations per decoded row, {ns:.0} ns per decoded row");
    (per_row, ns)
}

/// The names of the `FULL` shape: eight real names, of different lengths, none empty.
const NAMES: [&str; COLS] = [
    "id", "customer", "sku", "qty", "price", "note", "tag", "code",
];

/// Reads a TABLE_MAP event built by `table_map_body*` back as lazyview sees it.
fn table_map_of(body: &[u8]) -> (Event, TableMapEvent<'static>) {
    let tm = event(TABLE_MAP, body);
    let tme = match tm.read_data().expect("a TABLE_MAP") {
        Some(EventData::TableMapEvent(t)) => t.into_owned(),
        other => panic!("expected a TABLE_MAP, got {other:?}"),
    };
    (tm, tme)
}

/// Reads a rows event of `table_id` back as lazyview sees it (`ev` must outlive the answer, the way
/// the reader keeps a whole event while it decodes its rows).
fn rows_of(ev: &Event) -> RowsEventData<'_> {
    match ev.read_data().expect("a rows event") {
        Some(EventData::RowsEvent(r)) => r,
        other => panic!("expected a rows event, got {other:?}"),
    }
}

/// The rows of one event decode the same values whichever twin they are decoded with: a twin drops
/// what nothing reads, never what something does. Compared as text because the point is what a
/// caller sees of a value, and `BinlogValue`'s own text is that. Both shapes, because the bare twin
/// rewrites the metadata that holds the names and a rewrite that lost a column would be invisible in
/// an allocation count.
#[test]
fn the_twins_decode_the_same_rows_the_table_map_does() {
    for (shape, names) in [
        ("no names logged", None),
        ("names logged", Some(NAMES.as_slice())),
    ] {
        let body = match names {
            None => table_map_body(7, "shop", "orders"),
            Some(n) => table_map_body_named(7, "shop", "orders", n),
        };
        let (tm, tme) = table_map_of(&body);
        let twin = decode_twin(&tm, &tme).expect("the twin").expect(
            "a table whose body lines up gets a twin: that is what the reader decodes with",
        );
        let bare = decode_twin_bare(&tm, &tme)
            .expect("the bare twin")
            .expect("and so does the positional path's twin");
        let rows_ev = event(WRITE_ROWS_V1, &rows_body(7));
        let re = rows_of(&rows_ev);
        let as_text = |tme: &TableMapEvent<'static>| -> Vec<String> {
            re.rows(tme)
                .map(|r| {
                    let (_, after) = r.expect("a row");
                    let row = after.expect("an after image");
                    (0..COLS).map(|i| format!("{:?}", row.as_ref(i))).collect()
                })
                .collect::<Vec<_>>()
        };
        let from_map = as_text(&tme);
        assert_eq!(from_map.len(), ROWS);
        assert_eq!(
            from_map,
            as_text(twin.tme()),
            "{shape}: the twin changed what a row holds"
        );
        assert_eq!(
            from_map,
            as_text(bare.tme()),
            "{shape}: the bare twin changed what a row holds"
        );
        // Every column of a row decoded with a twin still answers its index: what a twin drops is
        // the schema, the table and (for the bare one) the column name a value is built with, never
        // the value itself.
        let row = re
            .rows(bare.tme())
            .next()
            .expect("a row")
            .expect("decodes")
            .1
            .expect("an after image");
        assert_eq!(row.len(), COLS, "{shape}: a decoded row lost a column");
        assert!(
            (0..COLS).all(|i| row.as_ref(i).is_some()),
            "{shape}: a decoded column lost its value"
        );
        // The bare twin is the cheaper one because the columns a row is built with carry no name to
        // copy: the assertion that says the arm the measurement counts is the arm whose number it
        // prints. The names a decoded row's columns carry come from the table map the rows were
        // decoded with, which is what mysql_common copies per column of every row.
        let names_of = |tme: &TableMapEvent<'static>| -> Vec<String> {
            let row = re
                .rows(tme)
                .next()
                .expect("a row")
                .expect("decodes")
                .1
                .expect("an after image");
            row.columns_ref()
                .iter()
                .map(|c| String::from_utf8_lossy(c.name_ref()).into_owned())
                .collect()
        };
        let bare_names = names_of(bare.tme());
        assert!(
            bare_names.iter().all(|n| n.is_empty()),
            "{shape}: the bare twin still names its columns {bare_names:?}"
        );
        if let Some(want) = names {
            let keep: Vec<String> = want.iter().map(|n| n.to_string()).collect();
            assert_eq!(
                names_of(twin.tme()),
                keep,
                "{shape}: the named twin lost the names rows are decoded with"
            );
        }
    }
}

/// The measurement: the same rows event, decoded with the server's own table map, with the named
/// twin (#609), and with the bare twin the positional path decodes with (#612). The ceilings are a
/// regression guard with room, not the claim — the claim is the printed lines.
#[test]
#[ignore = "a measurement of the rows decode, not a gate: see the file's header"]
fn a_decoded_row_pays_for_its_columns_not_for_its_names() {
    // A name costs a copy only where a name was logged, so both metadata settings are measured:
    // `NO_LOG` is the shape #609's numbers were taken on, `FULL` the one where a decoded column's
    // name is a string of its own.
    for (shape, names) in [
        ("binlog_row_metadata=NO_LOG", None),
        ("binlog_row_metadata=FULL  ", Some(NAMES.as_slice())),
    ] {
        let body = match names {
            None => table_map_body(7, "shop", "orders"),
            Some(n) => table_map_body_named(7, "shop", "orders", n),
        };
        let (tm, tme) = table_map_of(&body);
        let twin = decode_twin(&tm, &tme).expect("the twin").expect(
            "a table whose body lines up gets a twin: that is what the reader decodes with",
        );
        let bare = decode_twin_bare(&tm, &tme)
            .expect("the bare twin")
            .expect("and so does the positional path's twin");
        let rows_ev = event(WRITE_ROWS_V1, &rows_body(7));
        let re = rows_of(&rows_ev);

        // The twins are built once per TABLE_MAP, so their cost is per table, not per row. Printed
        // beside the row numbers because it is the other half of what #609 and #612 touched.
        for _ in 0..WARMUP {
            drop(decode_twin(&tm, &tme).expect("the twin"));
            drop(decode_twin_bare(&tm, &tme).expect("the bare twin"));
        }
        let at = Instant::now();
        let (_named_twin, named_built) =
            measure::count(|| decode_twin(&tm, &tme).expect("the twin"));
        let named_ns = at.elapsed().as_nanos() as f64 / named_built.max(1) as f64;
        let at = Instant::now();
        let (_bare_twin, bare_built) =
            measure::count(|| decode_twin_bare(&tm, &tme).expect("the bare twin"));
        let bare_ns = at.elapsed().as_nanos() as f64 / bare_built.max(1) as f64;
        println!(
            "{shape}  the twin of an {COLS}-column table: {named_built} allocations, {named_ns:.0} \
             ns to build; the bare twin: {bare_built} allocations, {bare_ns:.0} ns to build"
        );

        let (per_row_map, ns_map) =
            measure_arm("  the server's table map (before #609)", &re, &tme);
        let (per_row_twin, ns_twin) =
            measure_arm("  the reader's twin (after #609) ", &re, twin.tme());
        let (per_row_bare, ns_bare) =
            measure_arm("  the bare twin (after #612)     ", &re, bare.tme());

        // Guards with room: #609's own measurement is 71 → 31 allocations for this shape, and #612's
        // removes the per-column name copies on top of that. Timing is not asserted: it is a printed
        // number, and a shared box is not a place to pin a nanosecond.
        assert!(
            per_row_twin < per_row_map,
            "the twin ({per_row_twin} allocations per row) is not cheaper than the table map \
             ({per_row_map})"
        );
        assert!(
            per_row_bare < per_row_twin,
            "the bare twin ({per_row_bare} allocations per row) is not cheaper than the named one \
             ({per_row_twin}): the column names are being copied anyway"
        );
        assert!(
            per_row_bare < 30.0 && per_row_twin < 45.0 && per_row_map > 55.0,
            "the rows decode moved off the published numbers: bare {per_row_bare}, twin \
             {per_row_twin}, table map {per_row_map}"
        );
        println!(
            "{shape}: {} rows x {REPS} decodes, debug profile — {} allocations and {ns_map:.0} ns \
             per row with the names, {} and {ns_twin:.0} ns in the twin, {} and {ns_bare:.0} ns in \
             the bare twin",
            ROWS * REPS,
            per_row_map,
            per_row_twin,
            per_row_bare,
        );
    }
}
