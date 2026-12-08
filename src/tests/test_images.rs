//! The rows event a test hands the row path: a real [`DecodedRows`], built with lazyview's
//! `testkit` seam rather than with a seam of this repo's own.
//!
//! That is the shape lazyview #612's reader hands `on_rows` — the rows of one event beside the
//! table ordinal of every value each of its images carries — and the seam ([`ColumnMap::for_test_table`]
//! plus [`ImageColumns::from_ordinals`], both behind lazyview's `testkit` feature) is what lets a
//! test build one: `ColumnMap::new` and `ImageColumns::new` are private, and `DecodedRows`' three
//! fields are not. So the row path is driven with the reader's own type and the tests say what an
//! image holds three ways, as they always did: a test whose images are complete says nothing but
//! the rows ([`TestRows::full`]), a test that built its image with the `@<ordinal>` names a server
//! gives its values reads them from there ([`TestRows::of_event`]), and a test that wants an image
//! with no names at all says the bitmap's ordinals itself ([`TestRows::with_ordinals`]) — the only
//! way to ask whether a value's column can be known without a name.

use anyhow::Result;
use lazyview::binlog::{ColumnMap, DecodedRows, ImageColumns};
use mysql_async::binlog::row::BinlogRow;
use std::sync::Arc;

use super::Watched;
use crate::rows::Layout;

/// The `(before, after)` images of one rows event, one pair per row.
pub(crate) type Rows = Vec<(Option<BinlogRow>, Option<BinlogRow>)>;

/// The rows events of one table, as the reader would hand them over.
pub(crate) struct TestRows {
    map: Arc<ColumnMap>,
}

impl TestRows {
    /// The events of the table `layout` describes: one TABLE_MAP behind its columns, written by
    /// the seam the way a server with `binlog_row_metadata=FULL` writes it, so the map the rows
    /// travel under names the same columns in the same order as the layout the route was built
    /// from. The row path reads only what the images carry, so a column's type is the one the seam
    /// declares for every column and its charset never enters.
    pub(crate) fn of(layout: &Layout, schema: &str, table: &str) -> TestRows {
        let names: Vec<&str> = layout.names.iter().map(String::as_str).collect();
        let map = ColumnMap::for_test_table(1, schema, table, &names)
            .unwrap_or_else(|e| panic!("the test table `{schema}`.`{table}` builds no map: {e}"));
        TestRows { map }
    }

    /// The events of the watched table of a route, whose `table` may carry its schema
    /// (`"shop.parts"`): what the map is named is never read, the columns are.
    pub(crate) fn for_watched(w: &Watched) -> TestRows {
        let (schema, table) = match w.table.rsplit_once('.') {
            Some((s, t)) => (s, t),
            None => ("lazywf_test", w.table.as_str()),
        };
        TestRows::of(&w.layout, schema, table)
    }

    /// One event whose images are complete: each carries the table's every column in order, so its
    /// ordinals are its own `0..n` — the run the reader shares from the map for a full image
    /// (lazyview #612), which `from_ordinals` hands out the same way (`before`/`after` are what the
    /// event's first row has: an insert carries no before-image, a delete no after-image).
    pub(crate) fn full(&self, rows: Rows) -> DecodedRows {
        let ord = |img: &Option<BinlogRow>| {
            img.as_ref()
                .map(|r| ImageColumns::from_ordinals(&self.map, 0..r.len()))
        };
        // the shape comes off the event's first row (an image's width is the event's, not the row's),
        // read before the rows move into the event
        let (before, after) = rows
            .first()
            .map(|p| (ord(&p.0), ord(&p.1)))
            .unwrap_or((None, None));
        self.event(rows, before, after)
    }

    /// One event with the ordinals of each image's bitmap said by hand: what the reader reads off
    /// the event, given here so a test can hand over an image whose columns carry no name at all
    /// (`before`/`after`: `None` for an image the event does not have).
    pub(crate) fn with_ordinals(
        &self,
        rows: Rows,
        before: Option<Vec<usize>>,
        after: Option<Vec<usize>>,
    ) -> DecodedRows {
        let ord = |o: &Option<Vec<usize>>| {
            o.as_ref()
                .map(|v| ImageColumns::from_ordinals(&self.map, v.clone()))
        };
        self.event(rows, ord(&before), ord(&after))
    }

    /// One event, each image's ordinals read from the names the test built it with: `@<ordinal>`,
    /// the ordinal counting every column of the table, the ones the image leaves out included —
    /// the same set of columns the event's own present-columns bitmap lists. An image as wide as
    /// the table is complete, and its ordinals are its own `0..n`, whatever it is named.
    pub(crate) fn of_event(&self, rows: Rows) -> DecodedRows {
        let width = self.map.len();
        let bitmap = |img: &Option<BinlogRow>| -> Option<Result<ImageColumns>> {
            let row = img.as_ref()?;
            if row.len() == width {
                return Some(ImageColumns::from_ordinals(&self.map, 0..width));
            }
            let cols = row.columns_ref();
            assert_eq!(
                cols.len(),
                row.len(),
                "a test's image carries {} values and {} names",
                row.len(),
                cols.len()
            );
            let ordinals: Vec<usize> = cols
                .iter()
                .map(|c| {
                    let name = String::from_utf8_lossy(c.name_ref());
                    let ord = name.strip_prefix('@').unwrap_or_else(|| {
                        panic!("an image's column {name:?} names no table ordinal")
                    });
                    ord.parse::<usize>()
                        .unwrap_or_else(|e| panic!("an image's column {name:?}: {e}"))
                })
                .collect();
            Some(ImageColumns::from_ordinals(&self.map, ordinals))
        };
        let (before, after) = rows
            .first()
            .map(|p| (bitmap(&p.0), bitmap(&p.1)))
            .unwrap_or((None, None));
        self.event(rows, before, after)
    }

    /// The three fields the reader fills, assembled: the rows beside the two images' columns.
    fn event(
        &self,
        rows: Rows,
        before: Option<Result<ImageColumns>>,
        after: Option<Result<ImageColumns>>,
    ) -> DecodedRows {
        DecodedRows {
            before: before
                .transpose()
                .expect("a test's image names columns of its own table"),
            after: after
                .transpose()
                .expect("a test's image names columns of its own table"),
            rows,
        }
    }
}
