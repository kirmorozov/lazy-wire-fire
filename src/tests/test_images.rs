//! The rows event a test hands the row path: the rows of one event beside the table ordinal of
//! every value each of its images carries.
//!
//! That is the shape lazyview #612's [`crate::binlog::DecodedRows`] has, and a test cannot build
//! one: the copies construct no [`crate::binlog::ImageColumns`] from outside `crate::binlog`
//! (`ImageColumns::new` and both of its fields are private), so [`EventImages`] is the seam the
//! row path is driven through and this is its test implementation. It is kept to the three things
//! the row path reads, and it says what an image holds two ways: a test whose images are complete
//! says nothing but the rows ([`TestImages::full`]), a test that built its image with the
//! `@<ordinal>` names a server gives its values reads them from there
//! ([`TestImages::of_event`]), and a test that wants an image with no names at all says the
//! bitmap's ordinals itself ([`TestImages::with_ordinals`]) — the only way to ask whether a value's
//! column can be known without a name.

use crate::rows::EventImages;
use mysql_async::binlog::row::BinlogRow;

/// A test's [`EventImages`]: the rows of one event beside the table ordinals each of its images
/// carries.
pub(crate) struct TestImages {
    rows: Vec<(Option<BinlogRow>, Option<BinlogRow>)>,
    before: Option<Vec<u16>>,
    after: Option<Vec<u16>>,
}

impl TestImages {
    /// The rows of one event whose images are complete: each image carries the table's every
    /// column in order, so its ordinals are its own `0..n` — the run the copies share from the
    /// column map for a full image (lazyview #612).
    pub(crate) fn full(rows: Vec<(Option<BinlogRow>, Option<BinlogRow>)>) -> TestImages {
        let first = rows.first();
        let ord = |img: &Option<BinlogRow>| img.as_ref().map(|r| (0..r.len() as u16).collect());
        TestImages {
            before: first.and_then(|p| ord(&p.0)),
            after: first.and_then(|p| ord(&p.1)),
            rows,
        }
    }

    /// The rows of one event with the ordinals of each image's bitmap said by hand: what the reader
    /// reads off the event, given here so a test can hand over an image whose columns carry no name
    /// at all (`before`/`after`: `None` for an image the event does not have).
    pub(crate) fn with_ordinals(
        rows: Vec<(Option<BinlogRow>, Option<BinlogRow>)>,
        before: Option<Vec<u16>>,
        after: Option<Vec<u16>>,
    ) -> TestImages {
        TestImages {
            rows,
            before,
            after,
        }
    }

    /// The rows of one event, each image's ordinals read from the names the test built it with:
    /// `@<ordinal>`, the ordinal counting every column of the table, the ones the image leaves out
    /// included — the same set of columns the event's own present-columns bitmap lists. An image as
    /// wide as the table is complete, and its ordinals are its own `0..n`, whatever it is named.
    pub(crate) fn of_event(
        rows: Vec<(Option<BinlogRow>, Option<BinlogRow>)>,
        width: usize,
    ) -> TestImages {
        let bitmap = |img: &Option<BinlogRow>| -> Option<Vec<u16>> {
            let row = img.as_ref()?;
            if row.len() == width {
                return Some((0..width as u16).collect());
            }
            let cols = row.columns_ref();
            assert_eq!(
                cols.len(),
                row.len(),
                "a test's image carries {} values and {} names",
                row.len(),
                cols.len()
            );
            let ordinals: Vec<u16> = cols
                .iter()
                .map(|c| {
                    let name = String::from_utf8_lossy(c.name_ref());
                    let ord = name.strip_prefix('@').unwrap_or_else(|| {
                        panic!("an image's column {name:?} names no table ordinal")
                    });
                    ord.parse::<u16>()
                        .unwrap_or_else(|e| panic!("an image's column {name:?}: {e}"))
                })
                .collect();
            Some(ordinals)
        };
        let first = rows.first();
        TestImages {
            before: first.and_then(|p| bitmap(&p.0)),
            after: first.and_then(|p| bitmap(&p.1)),
            rows,
        }
    }
}

impl EventImages for TestImages {
    fn rows(&self) -> &[(Option<BinlogRow>, Option<BinlogRow>)] {
        &self.rows
    }

    fn before_ordinals(&self) -> Option<&[u16]> {
        self.before.as_deref()
    }

    fn after_ordinals(&self) -> Option<&[u16]> {
        self.after.as_deref()
    }
}
