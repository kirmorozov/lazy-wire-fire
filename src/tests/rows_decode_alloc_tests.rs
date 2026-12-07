//! What one decoded row costs the reader, measured on the copy's own decode.
//!
//! lazyview #609 made the reader's decode twin ([`crate::source::mysql::decode_twin`]) carry no
//! schema and table names: a decoded column is built with them, mysql_common copies them per
//! column of every row, and nothing reads them off a decoded row (the names a rule matches on come
//! from the table map itself, and every column keeps its own name). This is lazywf's own
//! before/after for that, on this machine and this build profile: the same rows event decoded twice,
//! once with the twin the reader builds today and once with the table map as the server logged it —
//! which is exactly what the reader decoded with before #609, because back then a twin existed only
//! for a table with TIME(1)/(2) columns ([`Tracker`]'s `rows_inner` decodes with
//! `twin.map_or(tme, |t| t.tme())`).
//!
//! Both arms go through the copy's code: the twin comes from `decode_twin`, the rows from
//! `RowsEvent::rows`, so nothing here re-implements the reader. The counting allocator is the test
//! binary's ([`crate::alloc_measure`]), which counts this thread's allocations only, so a parallel
//! test cannot perturb the number.
//!
//! Run the pair alone, as the numbers in the PR body were taken:
//!
//! ```text
//! cargo test --lib rows_decode_alloc -- --ignored --nocapture
//! ```

use crate::alloc_measure as measure;
use crate::source::mysql::decode_twin;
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

/// A binlog event with a plain v4 header and no checksum, read the way the copy's own tests read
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
    Event::read(&FormatDescriptionEvent::new(BinlogVersion::Version4), &b[..]).expect("reads")
}

/// TABLE_MAP for `shop`.`orders`, `COLS` plain `INT` columns, no optional metadata (what a server
/// with `binlog_row_metadata=NO_LOG` logs, MariaDB's default).
fn table_map_body(table_id: u64, schema: &str, table: &str) -> Vec<u8> {
    let mut b = table_id.to_le_bytes()[..6].to_vec();
    b.extend_from_slice(&1u16.to_le_bytes()); // flags
    for name in [schema, table] {
        b.push(name.len() as u8);
        b.extend_from_slice(name.as_bytes());
        b.push(0);
    }
    b.push(COLS as u8); // column count: one lenenc byte below 251
    for _ in 0..COLS {
        b.push(0x03); // MYSQL_TYPE_LONG
    }
    b.push(0); // metadata length: an INT needs none
    b.push(0xff); // the NULL bitmap: every column is nullable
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

/// The rows of one event decode the same values whichever table map they are decoded with: the
/// twin drops what nothing reads, not what something does. Compared as text because the point is
/// what a caller sees of a value, and `BinlogValue`'s own text is that.
#[test]
fn the_twin_decodes_the_same_rows_the_table_map_does() {
    let tm = event(TABLE_MAP, &table_map_body(7, "shop", "orders"));
    let tme = match tm.read_data().expect("a TABLE_MAP") {
        Some(EventData::TableMapEvent(t)) => t.into_owned(),
        other => panic!("expected a TABLE_MAP, got {other:?}"),
    };
    let twin = decode_twin(&tm, &tme).expect("the twin").expect(
        "a table whose body lines up gets a twin: that is what the reader decodes its rows with",
    );
    let rows_ev = event(WRITE_ROWS_V1, &rows_body(7));
    let re = match rows_ev.read_data().expect("a rows event") {
        Some(EventData::RowsEvent(r)) => r,
        other => panic!("expected a rows event, got {other:?}"),
    };
    let as_text = |tme: &TableMapEvent<'static>| -> Vec<String> {
        re.rows(tme)
            .map(|r| {
                let (_, after) = r.expect("a row");
                let row = after.expect("an after image");
                (0..COLS)
                    .map(|i| format!("{:?}", row.as_ref(i)))
                    .collect()
            })
            .collect::<Vec<_>>()
    };
    let from_map = as_text(&tme);
    let from_twin = as_text(twin.tme());
    assert_eq!(from_map.len(), ROWS);
    assert_eq!(from_map, from_twin, "the twin changed what a row holds");
    // Every column of a row decoded with the twin still answers its index: what the twin drops is
    // the schema and table name a column is built with, never the column itself (lazyview #609
    // pins the names themselves in the copy's own tests).
    let row = re
        .rows(twin.tme())
        .next()
        .expect("a row")
        .expect("decodes")
        .1
        .expect("an after image");
    assert_eq!(row.len(), COLS, "a decoded row lost a column");
    assert!(
        (0..COLS).all(|i| row.as_ref(i).is_some()),
        "a decoded column lost its value"
    );
}

/// The measurement: the same rows event, the copy's twin and the server's own table map. The
/// ceilings are a regression guard with room, not the claim — the claim is the two printed lines.
#[test]
#[ignore = "a measurement of the rows decode, not a gate: see the file's header"]
fn a_decoded_row_pays_for_its_columns_not_for_its_names() {
    let tm = event(TABLE_MAP, &table_map_body(7, "shop", "orders"));
    let tme = match tm.read_data().expect("a TABLE_MAP") {
        Some(EventData::TableMapEvent(t)) => t.into_owned(),
        other => panic!("expected a TABLE_MAP, got {other:?}"),
    };

    // The twin is built once per TABLE_MAP, so its cost is per table, not per row. Printed beside
    // the row numbers because it is the other half of what #609 touched. `None` here means the copy
    // builds no twin for this table, which is what it did before #609; the equality test above is
    // the gate that says a table whose body lines up does get one, so this arm cannot go quietly.
    for _ in 0..WARMUP {
        drop(decode_twin(&tm, &tme).expect("the twin"));
    }
    let at = Instant::now();
    let (twin, builds) = measure::count(|| decode_twin(&tm, &tme).expect("the twin"));
    let build_ns = at.elapsed().as_nanos() as f64 / builds.max(1) as f64;
    println!("the twin of an {COLS}-column table: {builds} allocations, {build_ns:.0} ns to build");

    let rows_ev = event(WRITE_ROWS_V1, &rows_body(7));
    let re = match rows_ev.read_data().expect("a rows event") {
        Some(EventData::RowsEvent(r)) => r,
        other => panic!("expected a rows event, got {other:?}"),
    };

    let (per_row_names, ns_names) = measure_arm("the server's table map (before #609)", &re, &tme);
    let Some(twin) = twin else {
        println!("no twin for this table: the reader decodes rows with the table map itself");
        assert!(
            per_row_names > 55.0,
            "the rows decode moved off #609's numbers: {per_row_names} allocations per row"
        );
        return;
    };
    let (per_row_twin, ns_twin) = measure_arm("the reader's twin (today)         ", &re, twin.tme());

    // A guard with room: #609's own measurement is 71 → 31 allocations for this shape, and the
    // five copies it removes are five of the columns' per-column ones, so the twin must stay well
    // under the table map's count. Timing is not asserted: it is a printed number, and a shared
    // box is not a place to pin a nanosecond.
    assert!(
        per_row_twin < per_row_names,
        "the twin ({per_row_twin} allocations per row) is not cheaper than the table map ({per_row_names})"
    );
    assert!(
        per_row_twin < 45.0 && per_row_names > 55.0,
        "the rows decode moved off #609's numbers: twin {per_row_twin}, table map {per_row_names}"
    );
    println!(
        "{} rows x {REPS} decodes, debug profile: {} allocations and {ns_names:.0} ns per row with \
         the names, {} and {ns_twin:.0} ns without",
        ROWS * REPS,
        per_row_names,
        per_row_twin,
    );
}
