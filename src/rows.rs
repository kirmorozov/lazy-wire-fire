//! Binlog row images as named JSON values.
//!
//! Column names, types and charsets come from `information_schema`. With `binlog_row_metadata=FULL`
//! the table map carries the names itself, which stays exact while a DDL is in flight (events
//! read from before an `ALTER` keep their old layout); otherwise the layout is trusted when the
//! column counts agree.

use std::collections::HashMap;
use std::sync::Arc;

use anyhow::{Context, Result};
use mysql_async::binlog::events::{OptionalMetadataField, TableMapEvent};
use mysql_async::binlog::row::BinlogRow;
use mysql_async::binlog::value::BinlogValue;
use mysql_async::prelude::*;
use mysql_async::{Conn, Value as My};
use serde_json::{Map, Value};

use crate::binlog::DecodedRows;

#[derive(Debug, Clone, PartialEq)]
pub enum ColKind {
    Plain,
    Unsigned(u32),
    Enum(Vec<String>),
    Set(Vec<String>),
    Bit,
}

/// What a bytes column's binlog payload means as text: how `convert` renders it. The binlog
/// carries string columns in the bytes of the column's own charset, and `information_schema`
/// names that charset; a column whose charset lazywf does not decode renders as it has
/// always rendered, through `String::from_utf8_lossy`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Charset {
    /// UTF-8 (`utf8mb4`, `utf8mb3`, `utf8`) and `ascii`, whose bytes are a subset of it: the
    /// names whose bytes `String::from_utf8` renders exactly, so a key column in one of them
    /// never asks the decode-point guard to read its bytes (see [`Layout::key_is_lossy`]).
    Utf8,
    /// MySQL's latin1, which is Windows cp1252: one byte, one character. Decoding it is the
    /// difference between a latin1 key that matches its row and one that loses to U+FFFD,
    /// marks nothing, and has its live document deleted as a missing row (backlog B-1).
    Latin1,
    /// The `binary` charset: BINARY, VARBINARY and the BLOB family (a text column asked for
    /// `CHARACTER SET binary` becomes one of these on both servers, so this charset is how the
    /// bytes-only columns are named). Their bytes are not text at all — no charset defines them
    /// — so their one text is their hex (see [`Layout::key_is_hex`]): the key over them, the
    /// value bound to the user's statement and the `_key` it returns, and their value in a row
    /// image — a document and a template's context included — all render as it (HEX-2; before
    /// it the document rendered lossily and one column had two spellings). Bytes no charset
    /// defines cannot make an exact key through any other text, and a key that does not
    /// describe its row deletes another row's document (backlog B-1, refusal [A]; #232 refused
    /// these columns, lazyview #394 answered them as hex, and this is lazywf following it).
    Binary,
    /// No charset lazywf decodes, and no charset at all where the server named none: `latin2`,
    /// `gbk`, `ujis`, the geometry types' `NULL`, and any name added after this list. It
    /// renders as [`Charset::Utf8`] does — `convert` has no table for it either — and the
    /// variant exists for [`Layout::key_is_lossy`], the decode-point guard: here the bytes may
    /// be ones no decoder can read, and the only proof is the row's own bytes, so a key whose
    /// text came out through U+FFFD is refused per row rather than sent out as the row's.
    Unknown,
}

/// The `information_schema.COLUMNS.CHARACTER_SET_NAME` of a column, as a [`Charset`]. The
/// names lazywf decodes are matched exactly (they are stored lower case); anything else —
/// including `NULL` (no charset: numbers, dates and the geometry types, whose bytes are not
/// text at all) and the single-byte and multi-byte charsets whose tables are not built
/// yet — keeps the lossy path it has always had, under [`Charset::Unknown`]: the charset the
/// guard watches, because nothing says those bytes can be read as text at all.
pub fn col_charset(name: Option<&str>) -> Charset {
    match name {
        Some("latin1") => Charset::Latin1,
        Some("binary") => Charset::Binary,
        // The UTF-8 family, exact through `String::from_utf8`, and `ascii`, whose bytes are a
        // subset of it. Everything else is a name lazywf has no table for.
        Some("utf8mb4") | Some("utf8mb3") | Some("utf8") | Some("ascii") => Charset::Utf8,
        _ => Charset::Unknown,
    }
}

/// The bytes of a `binary`-family column as the text that names them: UPPERCASE hex, exactly
/// what SQL's `HEX()` returns — `0xF09F9880` is `"F09F9880"`. The key of such a column, the
/// value bound to the user's statement (whose placeholder is `UNHEX(?)`, see
/// [`crate::catalog::HEX_PARAM`]) and the `_key` the statement returns are all this one text,
/// so the bytes survive every character set and every server: they never pass through a
/// charset on the way, which is what #394 fixed in lazyview and #232 refused here.
///
/// A mirror of `src/catalog.rs`'s private `hex_text` — that file is a vendored copy of lazyview
/// and may not be edited, and the helper is not visible outside its module, so this is the one
/// copy lazywf's own sites share (all of them: [`convert`]'s hex arm and
/// [`crate::docs::key_text`] and [`crate::docs::to_json_ref`]'s hex arm). It returns `String`
/// rather than `Vec<u8>` because all three want text and `Value::String` takes this same buffer
/// through `into_string`. One allocation per binary value rendered; a text column never calls
/// it. Delete this when lazyview makes its helper `pub(crate)` (asked 2026-11-30) and use the
/// copy's.
pub(crate) fn hex_text(b: &[u8]) -> String {
    const DIGITS: &[u8; 16] = b"0123456789ABCDEF";
    let mut s = String::with_capacity(2 * b.len());
    for &x in b {
        s.push(DIGITS[usize::from(x >> 4)] as char);
        s.push(DIGITS[usize::from(x & 0x0F)] as char);
    }
    s
}

/// MySQL's latin1 is Windows cp1252: `0x00..0x7F` and `0xA0..0xFF` are their own code
/// points, `0x80..0x9F` the cp1252 specials, and the five slots cp1252 leaves unused keep
/// the byte's C1 code point — exactly MySQL's `latin1.xml` (one byte, one character).
const CP1252_80_9F: [char; 32] = [
    '\u{20ac}', '\u{81}', '\u{201a}', '\u{192}', '\u{201e}', '\u{2026}', '\u{2020}', '\u{2021}',
    '\u{2c6}', '\u{2030}', '\u{160}', '\u{2039}', '\u{152}', '\u{8d}', '\u{17d}', '\u{8f}',
    '\u{90}', '\u{2018}', '\u{2019}', '\u{201c}', '\u{201d}', '\u{2022}', '\u{2013}', '\u{2014}',
    '\u{2dc}', '\u{2122}', '\u{161}', '\u{203a}', '\u{153}', '\u{9d}', '\u{17e}', '\u{178}',
];

fn from_latin1(b: &[u8]) -> String {
    let mut s = String::with_capacity(b.len());
    for &x in b {
        s.push(if !(0x80..0xA0).contains(&x) {
            char::from(x)
        } else {
            // `x - 0x80` is 0..32 for the bytes that reach here; `get` keeps the table's
            // bounds check honest rather than arguing the arithmetic at review.
            *CP1252_80_9F
                .get(usize::from(x - 0x80))
                .unwrap_or(&char::from(x))
        });
    }
    s
}

#[derive(Debug, Clone, PartialEq)]
pub struct Layout {
    pub names: Vec<String>,
    kinds: Vec<ColKind>,
    /// The charset of each column, parallel to `kinds`; a missing entry is [`Charset::Utf8`].
    charsets: Vec<Charset>,
    /// The `information_schema.COLUMNS.DATA_TYPE` of each column, parallel to `kinds`; a
    /// missing entry means the server's answer was not read (the DDL and event-metadata
    /// paths), which [`Layout::key_unsafe`] treats as safe.
    types: Vec<String>,
    by_name: HashMap<String, usize>,
    /// The table's generated columns, when `information_schema` was read for them (`None` on a
    /// layout derived from an event's own names whose table read named none, and on a hand-built
    /// layout). They are what a row image that comes up short is short OF: see [`ImageMap`].
    generated: Option<Arc<GenCols>>,
}

/// The generated columns of one table, in column order (see [`Layout::generated`]).
///
/// A server that does not write generated columns into its UPDATE and DELETE row images leaves
/// out both kinds, so VIRTUAL and STORED count alike; `DEFAULT_GENERATED`, which MySQL writes for
/// a column with an expression `DEFAULT`, marks a default and not a column an image skips.
#[derive(Debug, Clone, PartialEq)]
pub struct GenCols {
    /// The name of the table's first generated column, which is where an image that runs short
    /// begins to.
    pub first: String,
    /// Every generated column's name, in column order: what a short image is missing, and the
    /// only thing a short image is allowed to be missing for its values to be paired (see
    /// [`ImageMap`]).
    pub names: Vec<String>,
}

impl GenCols {
    /// The generated columns of `rows`, which are the table's columns in `information_schema`
    /// order as (name, EXTRA). `None` when the table has none.
    pub(crate) fn of(rows: &[(String, String)]) -> Option<GenCols> {
        Self::from_names(
            rows.iter()
                .filter(|(_, extra)| {
                    let e = extra.to_ascii_uppercase();
                    e.contains("VIRTUAL GENERATED") || e.contains("STORED GENERATED")
                })
                .map(|(name, _)| name.clone())
                .collect(),
        )
    }

    /// The generated columns named by `names`, in the order given: `None` when there are none,
    /// since a table with no generated column has no gap for an image to come up short of.
    fn from_names(names: Vec<String>) -> Option<GenCols> {
        let first = names.first()?.clone();
        Some(GenCols { first, names })
    }
}

impl Layout {
    pub fn new(names: Vec<String>, kinds: Vec<ColKind>) -> Layout {
        let charsets = vec![Charset::Utf8; kinds.len()];
        Layout::with_charsets(names, kinds, charsets, Vec::new())
    }

    /// A layout whose columns also carry their `information_schema` charsets and data types.
    /// A `charsets` shorter than `kinds` completes with [`Charset::Utf8`]: today's path; a
    /// shorter `types` simply leaves those columns' types unknown.
    pub fn with_charsets(
        names: Vec<String>,
        kinds: Vec<ColKind>,
        charsets: Vec<Charset>,
        types: Vec<String>,
    ) -> Layout {
        let by_name = names
            .iter()
            .enumerate()
            .map(|(i, n)| (n.clone(), i))
            .collect();
        Layout {
            names,
            kinds,
            charsets,
            types,
            by_name,
            generated: None,
        }
    }

    /// The same layout with the table's generated columns named: what the catalog read from
    /// `information_schema`, or nothing for a layout nobody read them for.
    pub(crate) fn with_generated(mut self, generated: Option<Arc<GenCols>>) -> Layout {
        self.generated = generated;
        self
    }

    /// The table's generated columns, when they were read (`None` = unknown, which makes a short
    /// image unreadable rather than guessed at: see [`ImageMap::of`]).
    pub(crate) fn generated(&self) -> Option<&GenCols> {
        self.generated.as_deref()
    }

    pub fn index(&self, name: &str) -> Option<usize> {
        self.by_name.get(name).copied().or_else(|| {
            // Column names are case-insensitive.
            self.names.iter().position(|n| n.eq_ignore_ascii_case(name))
        })
    }

    pub fn len(&self) -> usize {
        self.names.len()
    }

    pub fn is_empty(&self) -> bool {
        self.names.is_empty()
    }

    /// The column's name as the catalog (or the event) named it.
    pub fn column_name(&self, i: usize) -> Option<&str> {
        self.names.get(i).map(String::as_str)
    }

    /// The column's `information_schema` `DATA_TYPE`, when it was read.
    pub fn column_type(&self, i: usize) -> Option<&str> {
        self.types.get(i).map(String::as_str)
    }

    /// Whether a key on column `i` could not be made from the row's bytes exactly, with the
    /// reason (`None` = safe): one of the geometry types (opaque WKB under a NULL charset) or
    /// `VECTOR`. They come through the binlog as bytes and render through
    /// `String::from_utf8_lossy`, which turns every impossible byte into U+FFFD: two rows can
    /// then share a key, and a DELETE can carry another row's key. Nor can they be bound back
    /// as a parameter at all — the catalog's [`ColKind::Opaque`](crate::catalog::ColKind) says
    /// the server compares them as a different value — so they are neither keys nor images, and
    /// hex would not help: the bytes themselves do not survive the round trip.
    ///
    /// The `binary` family is *not* on this list: its bytes do survive, and a key over it is
    /// their hex text (see [`Layout::key_is_hex`]), which is what SQL's `HEX()` returns and
    /// what `UNHEX(?)` binds back (#394 in lazyview, which this follows; #232 here refused it).
    ///
    /// A column whose charset or type was never read passes — the refusal only fires on what the
    /// catalog answered, never on a guess.
    pub fn key_unsafe(&self, i: usize) -> Option<&'static str> {
        match self.column_type(i)? {
            "geometry" | "point" | "linestring" | "polygon" | "multipoint" | "multilinestring"
            | "multipolygon" | "geomcollection" | "geometrycollection" | "gis" | "vector" => {
                Some("no charset defines its bytes")
            }
            _ => None,
        }
    }

    /// Whether the bytes of column `i` spell themselves as the hex text of SQL's `HEX()`: the
    /// `binary` family — BINARY, VARBINARY and the BLOB family — named by its `binary` charset,
    /// and by its `DATA_TYPE` for a server that reports the charset as `NULL`. Their bytes are
    /// not text in any charset, so the only text that says them exactly is their hex: asked
    /// once per column, it is how the key over them, their value in a row image (see
    /// [`Layout::value`]), the `?` of the user's statement (bound through [`hex_text`]'s
    /// counterpart `UNHEX(?)`, see [`crate::catalog::HEX_PARAM`]) and the `_key` the statement
    /// returns all spell themselves — one column, one spelling.
    ///
    /// A text column with the `BINARY` *attribute* is not one of them: on both servers
    /// `VARCHAR(32) BINARY` is utf8mb4 with a binary collation (measured 2026-11-30), so it has
    /// a charset and its bytes are text; `CHARACTER SET binary` on a text column is turned into
    /// the BINARY type itself, which is.
    ///
    /// A plain column (the only kind whose binlog payload is bytes of a charset, or of none) —
    /// numbers, dates, enums, bitmaps render as something else entirely and are never hex.
    pub fn key_is_hex(&self, i: usize) -> bool {
        if self.kinds.get(i) != Some(&ColKind::Plain) {
            return false;
        }
        if self.charsets.get(i).copied() == Some(Charset::Binary) {
            return true;
        }
        matches!(
            self.column_type(i),
            Some("binary" | "varbinary" | "tinyblob" | "blob" | "mediumblob" | "longblob")
        )
    }

    /// Whether `v` is text the decoder invented for column `i` rather than what the column's
    /// bytes say: a string, in a charset lazywf has no table for, that holds a replacement
    /// character *and* whose row bytes are not valid UTF-8 — so that character is the decoder's
    /// own, not the row's. Nothing else can produce it: `utf8mb4` bytes are valid UTF-8 by the
    /// server's promise, `latin1` is decoded exactly and cp1252 has no replacement character to
    /// give, a `binary`-family key never asks a charset about its bytes at all (it is hex, see
    /// [`Layout::key_is_hex`]), and the other kinds (masks, label lists, bitmaps) never render
    /// bytes as text.
    ///
    /// A key built from such text does not describe its row: it marks nothing, and its DELETE
    /// can carry another row's key and remove that row's document. This is the decode-point
    /// guard (backlog B-1): the catalog's answer is not always there — a privilege gap, a table
    /// it does not list, a race with DDL — and where no charset is known to decode the bytes, an
    /// impossible byte must cost a refusal, never a wrong delete. It reads the row's own bytes
    /// rather than trusting the charset, so a charset the server named wrongly cannot smuggle a
    /// lossy key through either.
    ///
    /// Cheapest test first, because a key column asks this on every row: the kinds and the
    /// charsets are array reads, and the two scans of the bytes run only for a plain column in
    /// an unknown charset, which is the only one that can need them.
    pub(crate) fn key_is_lossy_at(&self, row: &BinlogRow, i: usize, at: usize, v: &Value) -> bool {
        if !matches!(v, Value::String(_)) {
            return false;
        }
        if self.kinds.get(i) != Some(&ColKind::Plain) {
            return false;
        }
        if self.charsets.get(i) != Some(&Charset::Unknown) {
            return false;
        }
        // The two scans, last: the text must hold a replacement character at all, and the bytes
        // behind it must fail to be UTF-8. A legal U+FFFD — a value the row really holds —
        // reads as valid UTF-8 and stays the row's own key.
        if !v
            .as_str()
            .is_some_and(|s| s.contains(char::REPLACEMENT_CHARACTER))
        {
            return false;
        }
        matches!(
            row.as_ref(at),
            Some(BinlogValue::Value(My::Bytes(b))) if std::str::from_utf8(b).is_err()
        )
    }

    /// Whether `v`, read positionally out of `row`, is that text.
    pub fn key_is_lossy(&self, row: &BinlogRow, i: usize, v: &Value) -> bool {
        self.key_is_lossy_at(row, i, i, v)
    }

    /// One column of a row image as JSON, its value taken from the image's slot `at`: the
    /// bytes of a `binary`-family column as the uppercase hex text SQL's `HEX()` returns
    /// ([`Layout::key_is_hex`], [`hex_text`]), every other column as [`convert`] renders it.
    ///
    /// One column, one spelling (HEX-2, the follow-up of #250): these bytes are hex text
    /// wherever they reach a text — as a key, as the `?` of the user's statement bound
    /// through `UNHEX(?)`, as the `_key` that statement returns, and here, in the row image
    /// that fills a document and a template's context. Before this they were lossy UTF-8
    /// here and hex as a key: one column, two spellings, and a document could not be read
    /// back as the row it came from. It is a breaking change for documents that held such a
    /// column, and the price of the key half being right (the Upgrading note says so).
    ///
    /// `at` is `i` for every image that carries the table's columns in order — which is what
    /// [`Image`] does for the whole engine, so this is called directly only where a caller already
    /// holds the slot.
    pub(crate) fn value_at(&self, row: &BinlogRow, i: usize, at: usize) -> Value {
        convert(
            row.as_ref(at),
            self.kinds.get(i).unwrap_or(&ColKind::Plain),
            self.charsets.get(i).copied().unwrap_or(Charset::Utf8),
            self.key_is_hex(i),
        )
    }

    /// One column of a row image as JSON, read positionally (see [`Layout::value_at`]).
    /// This is also how a key reads a column: keys and documents share the one rendering
    /// (see [`Layout::value_at`]'s note).
    pub fn value(&self, row: &BinlogRow, i: usize) -> Value {
        self.value_at(row, i, i)
    }

    /// Whether the two images of a row differ in column `i`, each image's value of it taken from
    /// its own slot: the same answer as `self.value(b, i) != self.value(a, i)`, without building
    /// either value when the two can be shown to be equal.
    ///
    /// Only the equal case is skipped, and only where it is certain: `convert` is a function of the
    /// value, the column's kind, charset and hex-spelling, so identical input cannot give a
    /// different output. Anything the rule below does not cover — a `Jsonb`, two payloads that
    /// differ, one of the two missing — is converted and compared exactly as before. Inferring
    /// *difference* from the payloads would be a different matter (two `i64` can share an
    /// `Unsigned` mask, two byte strings can lose to the same `from_utf8_lossy` text — which is
    /// why a `binary`-family column compares as its hex text, the one spelling that loses
    /// nothing), so it is not tried.
    pub(crate) fn changed_at(
        &self,
        b: &BinlogRow,
        b_at: usize,
        a: &BinlogRow,
        a_at: usize,
        i: usize,
    ) -> bool {
        let kind = self.kinds.get(i).unwrap_or(&ColKind::Plain);
        let charset = self.charsets.get(i).copied().unwrap_or(Charset::Utf8);
        let hex = self.key_is_hex(i);
        let (b, a) = (b.as_ref(b_at), a.as_ref(a_at));
        if same_value(b, a) {
            return false;
        }
        convert(b, kind, charset, hex) != convert(a, kind, charset, hex)
    }

    /// Whether the two images of a row differ in column `i`, both read positionally: the answer a
    /// caller that has nothing to pair against gets, and the one the tests state the pair's oracle
    /// with (the row path asks [`Image::changed`], which takes each value from its own slot).
    pub(crate) fn changed(&self, b: &BinlogRow, a: &BinlogRow, i: usize) -> bool {
        self.changed_at(b, i, a, i, i)
    }

    /// The whole image as an object: every column through [`Layout::value`], so it is the
    /// one rendering a Full (Handlebars) key, a template's row context and a document all
    /// read (built only for a table that has a Full-key trigger, see `Watched::any_full`).
    pub fn object(&self, row: &BinlogRow) -> Value {
        let mut m = Map::with_capacity(self.names.len());
        for (i, n) in self.names.iter().enumerate() {
            m.insert(n.clone(), self.value(row, i));
        }
        Value::Object(m)
    }
}

/// How the values of one row image stand against the columns of its table.
///
/// A rows event carries, besides its values, the bitmap of the columns each image holds, and the
/// reader decodes an image by that bitmap: the values it keeps are stored one after another, so
/// `BinlogRow::as_ref(i)` answers the `i`-th value the image CARRIES, not the table's column `i`.
/// The reader hands that bitmap over as the table ordinal of every value (lazyview #612's
/// [`crate::binlog::ImageColumns`], which [`EventImages`] carries). On a server that writes every
/// column that is the same thing, and every read has always been right. Where an image runs short —
/// a MariaDB 11.4 patch line leaving generated columns out of its UPDATE and DELETE images
/// (lazyview #7) is the case that was measured, not the only one such an image can come from — the
/// two stop being the same, and reading positionally hands every column behind the gap its
/// neighbour's value. This says which of the three situations an image is in, from the event itself;
/// no version number is asked.
#[derive(Clone, Debug, PartialEq)]
pub enum ImageMap {
    /// The image carries the table's every column, in order: column `i`'s value is its `i`-th
    /// value. This is the case every server writes for an INSERT, and the case the servers whose
    /// UPDATE and DELETE images are complete write for those too.
    Full,
    /// The image is short, and its own bitmap says which columns it holds: `slot[i]` is the
    /// image's own index of column `i`'s value, `None` for a column the image does not carry.
    /// Only built for an image whose gap is exactly the table's generated columns (see
    /// [`GenCols`]), which is what lets its values be read as the columns they are.
    Paired(Arc<[Option<usize>]>),
    /// The image is short and nothing says which columns its values are: no column of it may be
    /// read as a named one. A short image whose gap is not the generated columns, a table whose
    /// generated columns were never read, and an image whose own ordinals do not describe one
    /// ascending run of the table's columns are the three ways here, and all three are answered the
    /// same way — the row is refused, never guessed.
    Blind,
}

impl ImageMap {
    /// Whether every column is where its index says it is.
    pub(crate) fn is_full(&self) -> bool {
        matches!(self, ImageMap::Full)
    }

    /// What the event says of one of its images: the columns its values are, against `layout`.
    ///
    /// `ordinals` is the image's own present-columns bitmap as the reader reads it: value `j` of
    /// every row's image is table column `ordinals[j]` (lazyview #612, which builds it once per
    /// event from the event itself, so a value's column costs no name and no lookup). The count
    /// check is the whole cost of a full image — one comparison. Everything below it runs only for
    /// a short one, and a short image is the exception the engine reports rather than routes
    /// around: an allocation or two there buys the difference between a value that is the row's own
    /// and one that is its neighbour's.
    pub(crate) fn of(layout: &Layout, ordinals: &[u16]) -> ImageMap {
        let (n, p) = (layout.len(), ordinals.len());
        if p == n {
            return ImageMap::Full;
        }
        // The catalog's answer of which columns the server leaves out is the only thing a short
        // image can be paired against: without it there is nothing to pair by.
        let gen = match layout.generated() {
            Some(g) => g,
            None => return ImageMap::Blind,
        };
        let mut present: Vec<usize> = Vec::with_capacity(p);
        for &o in ordinals {
            let i = usize::from(o);
            // The bitmap lists the table's own columns, so these ascend and none stands outside the
            // table. Either saying otherwise is an event this build cannot trust.
            if i >= n || present.last().is_some_and(|&last| i <= last) {
                return ImageMap::Blind;
            }
            present.push(i);
        }
        // The gap has to be exactly the generated columns, in order. Anything else the server left
        // out — a MINIMAL image's subset, a partial update's changed columns, a table map that no
        // longer matches the layout — is a gap nobody can account for, and its values are not the
        // columns their positions would name.
        let skip: Vec<usize> = gen.names.iter().filter_map(|g| layout.index(g)).collect();
        let want: Vec<usize> = (0..n).filter(|i| !skip.contains(i)).collect();
        if want != present {
            return ImageMap::Blind;
        }
        // Column `i`'s value is the image's `j`-th value, `j` counting only the columns the image
        // holds. `present` is the table's own order with the gap left out, so one pass over it
        // fills the slots.
        let mut slot: Vec<Option<usize>> = Vec::with_capacity(n);
        let mut next = present.first().copied();
        let mut j = 0usize;
        for i in 0..n {
            if next == Some(i) {
                slot.push(Some(j));
                j += 1;
                next = present.get(j).copied();
            } else {
                slot.push(None);
            }
        }
        ImageMap::Paired(slot.into())
    }
}

/// What the reader hands the row path for one rows event: the decoded rows, and for each image the
/// event has the table ordinal of every value that image carries — lazyview #612's
/// [`DecodedRows`], whose [`crate::binlog::ImageColumns`] comes from the event's own
/// present-columns bitmap.
///
/// This is the seam the row path reads through — [`crate::engine::Engine::on_rows`] takes it as a
/// closure's answer, the way it took the plain rows before #612 — and the copies offer no way to
/// build an [`crate::binlog::ImageColumns`], so a unit test drives that path with [`TestImages`].
/// It is kept to the three things the row path reads, and implemented for the real thing.
pub(crate) trait EventImages {
    /// The `(before, after)` images, one pair per row of the event.
    fn rows(&self) -> &[(Option<BinlogRow>, Option<BinlogRow>)];

    /// The table ordinal of each value of the before images, in the images' order; `None`: the
    /// event has no before image (an insert).
    fn before_ordinals(&self) -> Option<&[u16]>;

    /// The table ordinal of each value of the after images, in the images' order; `None`: the
    /// event has no after image (a delete).
    fn after_ordinals(&self) -> Option<&[u16]>;
}

impl EventImages for DecodedRows {
    fn rows(&self) -> &[(Option<BinlogRow>, Option<BinlogRow>)] {
        &self.rows
    }

    fn before_ordinals(&self) -> Option<&[u16]> {
        self.before.as_ref().map(|c| c.ordinals())
    }

    fn after_ordinals(&self) -> Option<&[u16]> {
        self.after.as_ref().map(|c| c.ordinals())
    }
}

/// A test's [`EventImages`]: the rows of one event beside the table ordinals each of its images
/// carries (see the trait for why a test cannot hand over the reader's own [`DecodedRows`]).
#[cfg(test)]
pub(crate) struct TestImages {
    rows: Vec<(Option<BinlogRow>, Option<BinlogRow>)>,
    before: Option<Vec<u16>>,
    after: Option<Vec<u16>>,
}

#[cfg(test)]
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

#[cfg(test)]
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

/// One row image, read through the layout it belongs to: the value of a column is taken from the
/// slot of the image that actually holds it (see [`ImageMap`]), so a short image yields the row's
/// own values or none, and never a neighbour's.
///
/// A full image — one comparison per image, decided once per event — costs the branch it is read
/// through and nothing else: the same positional reads as always, no allocation.
pub struct Image<'a> {
    row: &'a BinlogRow,
    map: &'a ImageMap,
}

impl<'a> Image<'a> {
    /// The image `row` under the map the engine worked out for the event it came from.
    pub(crate) fn new(row: &'a BinlogRow, map: &'a ImageMap) -> Image<'a> {
        Image { row, map }
    }

    /// The image's own index of column `i`'s value, or `None` when the image does not carry `i`.
    pub(crate) fn slot(&self, i: usize) -> Option<usize> {
        match self.map {
            ImageMap::Full => Some(i),
            ImageMap::Paired(at) => at.get(i).copied().flatten(),
            ImageMap::Blind => None,
        }
    }

    /// Whether the image holds a value of column `i` at all.
    pub(crate) fn carries(&self, i: usize) -> bool {
        self.slot(i).is_some()
    }

    /// One column of the image as JSON (see `Layout::value_at`).
    pub(crate) fn value(&self, layout: &Layout, i: usize) -> Value {
        match self.slot(i) {
            Some(at) => layout.value_at(self.row, i, at),
            None => Value::Null,
        }
    }

    /// Whether `v`, read out of this image as column `i`, is text the decoder invented (see
    /// `Layout::key_is_lossy_at`).
    pub(crate) fn key_is_lossy(&self, layout: &Layout, i: usize, v: &Value) -> bool {
        match self.slot(i) {
            Some(at) => layout.key_is_lossy_at(self.row, i, at, v),
            None => false,
        }
    }

    /// Whether this image and `other` differ in column `i`, each value taken from its own slot.
    pub(crate) fn changed(&self, other: &Image<'_>, layout: &Layout, i: usize) -> bool {
        // Two complete images: the positional comparison, which is what the servers that write
        // them always answered (see [`Layout::changed`]).
        if self.map.is_full() && other.map.is_full() {
            return layout.changed(self.row, other.row, i);
        }
        match (self.slot(i), other.slot(i)) {
            (Some(b), Some(a)) => layout.changed_at(self.row, b, other.row, a, i),
            // Two images that both lack the column agree about it; one that has it and one that
            // does not cannot be compared, which is answered as a change (the safe side of a
            // `changed_columns` trigger) and refused as a read long before this by the engine's
            // short-image guard.
            _ => self.carries(i) != other.carries(i),
        }
    }

    /// The whole image as an object, by the table's column names (see [`Layout::object`]): a
    /// column the image does not carry is `null`, which no key is built from — the engine
    /// refuses the row of a trigger that reads such a column. One rendering for keys and
    /// documents alike (see [`Layout::value`]): a binary column reaches the template as its
    /// hex text, the same text its key carries.
    pub(crate) fn object(&self, layout: &Layout) -> Value {
        if self.map.is_full() {
            return layout.object(self.row);
        }
        let mut m = Map::with_capacity(layout.names.len());
        for (i, n) in layout.names.iter().enumerate() {
            m.insert(n.clone(), self.value(layout, i));
        }
        Value::Object(m)
    }
}

pub fn col_kind(data_type: &str, column_type: &str) -> ColKind {
    let dt = data_type.to_ascii_lowercase();
    let ct = column_type.to_ascii_lowercase();
    match dt.as_str() {
        "tinyint" | "smallint" | "mediumint" | "int" | "integer" | "bigint"
            if ct.contains("unsigned") =>
        {
            ColKind::Unsigned(match dt.as_str() {
                "tinyint" => 8,
                "smallint" => 16,
                "mediumint" => 24,
                "int" | "integer" => 32,
                _ => 64,
            })
        }
        "enum" => ColKind::Enum(parse_labels(column_type)),
        "set" => ColKind::Set(parse_labels(column_type)),
        "bit" => ColKind::Bit,
        _ => ColKind::Plain,
    }
}

/// `enum('a','b''c')` → its labels.
fn parse_labels(column_type: &str) -> Vec<String> {
    let mut out = Vec::new();
    let mut chars = column_type.chars().peekable();
    while let Some(c) = chars.next() {
        if c != '\'' {
            continue;
        }
        let mut s = String::new();
        loop {
            match chars.next() {
                Some('\'') if chars.peek() == Some(&'\'') => {
                    chars.next();
                    s.push('\'');
                }
                Some('\'') | None => break,
                Some('\\') => {
                    if let Some(n) = chars.next() {
                        s.push(n);
                    }
                }
                Some(c) => s.push(c),
            }
        }
        out.push(s);
    }
    out
}

/// One binlog value of one column as JSON: the column's kind picks the arm, its charset the
/// text, and `hex` — [`Layout::key_is_hex`], asked once per column by the caller — says whether
/// a plain bytes column's payload is the hex text of them (see [`hex_text`]) or text in that
/// charset. `hex` is only ever true of a plain column; the other kinds render payloads that are
/// not bytes of a charset at all (masks, label indexes, bitmaps) and no spelling applies.
fn convert(v: Option<&BinlogValue<'_>>, kind: &ColKind, charset: Charset, hex: bool) -> Value {
    let v = match v {
        None => return Value::Null,
        Some(BinlogValue::Value(v)) => v,
        Some(BinlogValue::Jsonb(j)) => {
            return j.clone().try_into().unwrap_or(Value::Null);
        }
        // Partial JSON updates carry no full value.
        Some(BinlogValue::JsonDiff(_)) => return Value::Null,
    };
    match (kind, v) {
        (_, My::NULL) => Value::Null,
        // The bytes of a `binary`-family column: no charset defines them, so their one text is
        // their hex — the same one the key, the bound `?` and the `_key` carry (see
        // [`Layout::key_is_hex`]). Before HEX-2 only keys took this arm and documents fell
        // through to the lossy one below; one column now has one spelling everywhere.
        (ColKind::Plain, My::Bytes(b)) if hex => Value::String(hex_text(b)),
        // A latin1 text column: the bytes are cp1252, one character each — never valid-or-
        // broken UTF-8, so this arm replaces the lossy one `to_json_ref` would take. Only the
        // plain kind: the masks and the label lists are not bytes of a text charset.
        (ColKind::Plain, My::Bytes(b)) if charset == Charset::Latin1 => {
            Value::String(from_latin1(b))
        }
        (ColKind::Unsigned(bits), My::Int(i)) => {
            let mask = if *bits >= 64 {
                u64::MAX
            } else {
                (1u64 << bits) - 1
            };
            Value::from((*i as u64) & mask)
        }
        (ColKind::Enum(labels), My::Int(i)) => match usize::try_from(*i) {
            Ok(0) => Value::String(String::new()),
            Ok(i) if i <= labels.len() => Value::String(labels[i - 1].clone()),
            _ => Value::from(*i),
        },
        (ColKind::Set(labels), My::Bytes(b)) => {
            let mut mask = 0u64;
            for (i, byte) in b.iter().enumerate().take(8) {
                mask |= u64::from(*byte) << (8 * i);
            }
            let parts: Vec<&str> = labels
                .iter()
                .enumerate()
                .filter(|(i, _)| mask & (1u64 << i) != 0)
                .map(|(_, l)| l.as_str())
                .collect();
            Value::String(parts.join(","))
        }
        (ColKind::Bit, My::Bytes(b)) => Value::from(
            b.iter()
                .take(8)
                .fold(0u64, |acc, x| (acc << 8) | u64::from(*x)),
        ),
        (_, other) => crate::docs::to_json_ref(other, None),
    }
}

/// Certain to render as the same JSON value. The missing column of an image is `None` and renders
/// as `Value::Null`, as do `NULL` and a partial JSON update, which are therefore equal to it.
fn same_value(a: Option<&BinlogValue<'_>>, b: Option<&BinlogValue<'_>>) -> bool {
    match (a, b) {
        (None, None) => true,
        (None, Some(v)) | (Some(v), None) => is_null(v),
        (Some(a), Some(b)) => match (a, b) {
            // a partial JSON update carries no value: both sides are `Value::Null`
            (BinlogValue::JsonDiff(_), BinlogValue::JsonDiff(_)) => true,
            (BinlogValue::Value(a), BinlogValue::Value(b)) => same_my(a, b),
            // a `Jsonb` is as much work to compare as to convert, and it is not the hot column
            _ => false,
        },
    }
}

/// A value `convert` renders as `Value::Null`.
fn is_null(v: &BinlogValue<'_>) -> bool {
    matches!(v, BinlogValue::JsonDiff(_) | BinlogValue::Value(My::NULL))
}

/// Same variant, same payload. Floats compare by bits, which is finer than the text `Number` keeps,
/// so two values here cannot render differently; `Date` and `Time` are their fields.
fn same_my(a: &My, b: &My) -> bool {
    match (a, b) {
        (My::NULL, My::NULL) => true,
        (My::Int(a), My::Int(b)) => a == b,
        (My::UInt(a), My::UInt(b)) => a == b,
        (My::Float(a), My::Float(b)) => a.to_bits() == b.to_bits(),
        (My::Double(a), My::Double(b)) => a.to_bits() == b.to_bits(),
        (My::Date(y1, m1, d1, h1, i1, s1, us1), My::Date(y2, m2, d2, h2, i2, s2, us2)) => {
            (y1, m1, d1, h1, i1, s1, us1) == (y2, m2, d2, h2, i2, s2, us2)
        }
        (My::Time(n1, d1, h1, i1, s1, us1), My::Time(n2, d2, h2, i2, s2, us2)) => {
            (n1, d1, h1, i1, s1, us1) == (n2, d2, h2, i2, s2, us2)
        }
        (My::Bytes(a), My::Bytes(b)) => a == b,
        _ => false,
    }
}

/// Names from the table map's optional metadata (`binlog_row_metadata=FULL`).
pub fn table_map_names(tme: &TableMapEvent<'_>) -> Option<Vec<String>> {
    for f in tme.iter_optional_meta() {
        if let Ok(OptionalMetadataField::ColumnName(names)) = f {
            let v: Result<Vec<String>, _> = names
                .iter_names()
                .map(|n| n.map(|n| n.name().into_owned()))
                .collect();
            return v.ok();
        }
    }
    None
}

/// What a TABLE_MAP event says about its table's images, taken out of it once, at the event
/// (owned, so nothing of the reader has to live past that point). [`Catalog::layout`] answers a
/// layout from exactly two facts of the event — how many columns it declares, and the names it
/// carries when it carries any — and the stream loop takes them synchronously where the event is
/// still in hand, so the async half of the TABLE_MAP arm needs nothing of the reader across its
/// await (see `Engine::on_item`). The copy's reader is `Send + Sync` again since lazyview #492
/// (#497), so this is what the loop's future carries by choice, not a compiler rule: an event is
/// applied without one, and only a table never routed before reaches for the catalog.
pub struct MapFacts {
    /// `columns_count` as the event declares it.
    pub(crate) count: usize,
    /// The event's own column names: `None` on a server with `binlog_row_metadata=MINIMAL`.
    pub(crate) names: Option<Vec<String>>,
}

impl MapFacts {
    /// The two facts of one TABLE_MAP event.
    pub fn of(tme: &TableMapEvent<'_>) -> MapFacts {
        MapFacts {
            count: tme.columns_count() as usize,
            names: table_map_names(tme),
        }
    }
}

/// The layout an event's own column names describe: every column keeps the kind, the
/// charset and the data type of the `information_schema` column of the same name (a name
/// the read does not know is plain, in [`Charset::Unknown`] — nobody said what its bytes
/// are — with no type). Pure: the same `info` and the same names always derive the same
/// layout.
pub fn layout_from_names(info: &Layout, names: &[String]) -> Arc<Layout> {
    let (mut kinds, mut charsets, mut types) = (Vec::new(), Vec::new(), Vec::new());
    for n in names {
        match info.index(n) {
            Some(i) => {
                kinds.push(info.kinds.get(i).cloned().unwrap_or(ColKind::Plain));
                charsets.push(info.charsets.get(i).copied().unwrap_or(Charset::Utf8));
                types.push(info.column_type(i).unwrap_or_default().to_string());
            }
            None => {
                kinds.push(ColKind::Plain);
                // A column the read does not name is a column whose charset nobody told us:
                // it renders through the lossy path, and the guard treats it as unknown.
                charsets.push(Charset::Unknown);
                types.push(String::new());
            }
        }
    }
    // The generated columns travel with the layout by name: the event's own names decide the
    // order, and a generated column the event does not name is a table the read does not describe,
    // so the derived layout claims nothing about what an image of it may be missing.
    let generated = info.generated().and_then(|g| {
        let names: Vec<String> = names
            .iter()
            .filter(|n| g.names.iter().any(|x| x.eq_ignore_ascii_case(n)))
            .cloned()
            .collect();
        // Every generated column of the table has to be among the event's names: one the read does
        // not name is a column the read cannot say the image is missing, so what it derives claims
        // nothing about what an image of this table may leave out.
        if names.len() != g.names.len() {
            return None;
        }
        GenCols::from_names(names).map(Arc::new)
    });
    Arc::new(
        Layout::with_charsets(names.to_vec(), kinds, charsets, types).with_generated(generated),
    )
}

/// The `information_schema` layouts, cached per table — and, keyed by those names, the
/// layouts derived from a table map's own names (`binlog_row_metadata=FULL`).
#[derive(Default)]
pub struct Catalog {
    cache: Cache,
    /// The FULL-metadata layouts, keyed by the names of the events that asked for them and
    /// stamped with the `information_schema` read they were derived from: an in-flight DDL
    /// makes two events of one table name different columns, and each keeps its own layout.
    /// A layout of this map is only ever handed out to an event carrying these very names,
    /// and only while the read it was derived from is still the current one (see
    /// [`Catalog::current`]) — the two maps never share an `Arc`.
    full: HashMap<(String, String), HashMap<Vec<String>, (Arc<Layout>, Arc<Layout>)>>,
}

/// The plain `(schema, table)` layout map. A thin `HashMap` wrapper whose every mutation —
/// every layout installed, every one dropped — raises the catalog's generation: an answer
/// cached at an older generation cannot outlive what it was built from. This is what lets
/// the column-count trust path in [`Catalog::layout`] keep its own
/// `self.cache.insert(key, info.clone())` line verbatim: a re-read installed is an `insert`
/// through here, and it raises.
#[derive(Default)]
struct Cache {
    map: HashMap<(String, String), Arc<Layout>>,
    generation: u64,
}

impl Cache {
    /// Raises the generation and installs the layout — the one door a layout goes in by.
    fn insert(&mut self, key: (String, String), layout: Arc<Layout>) -> Option<Arc<Layout>> {
        self.generation += 1;
        self.map.insert(key, layout)
    }

    fn get(&self, key: &(String, String)) -> Option<&Arc<Layout>> {
        self.map.get(key)
    }

    fn remove(&mut self, key: &(String, String)) -> Option<Arc<Layout>> {
        self.generation += 1;
        self.map.remove(key)
    }

    fn retain<F>(&mut self, f: F)
    where
        F: FnMut(&(String, String), &mut Arc<Layout>) -> bool,
    {
        self.generation += 1;
        self.map.retain(f)
    }

    fn clear(&mut self) {
        self.generation += 1;
        self.map.clear()
    }

    #[cfg(test)]
    fn contains_key(&self, key: &(String, String)) -> bool {
        self.map.contains_key(key)
    }

    #[cfg(test)]
    fn len(&self) -> usize {
        self.map.len()
    }

    #[cfg(test)]
    fn is_empty(&self) -> bool {
        self.map.is_empty()
    }
}

/// Why a row image cannot be named.
#[derive(Debug, thiserror::Error)]
#[error("table `{schema}`.`{table}` has {have} columns in the binlog but {want} in information_schema (a DDL changed it; set binlog_row_metadata=FULL to decode across DDL)")]
pub struct LayoutMismatch {
    pub schema: String,
    pub table: String,
    pub have: usize,
    pub want: usize,
}

impl Catalog {
    pub fn invalidate(&mut self, schema: &str, table: &str) {
        if table == "*" {
            self.cache.retain(|(s, _), _| s != schema);
            self.full.retain(|(s, _), _| s != schema);
        } else {
            let key = (schema.to_string(), table.to_string());
            self.cache.remove(&key);
            self.full.remove(&key);
        }
    }

    pub fn clear(&mut self) {
        self.cache.clear();
        self.full.clear();
    }

    /// What anything answering from this catalog must have been built at. The number is
    /// raised by every mutation of either map: `Cache::insert` — the only door a layout is
    /// installed by, which both the first load and the column-count re-read of
    /// [`Catalog::layout`] go through — `Cache::remove`/`retain`/`clear`, and the insert in
    /// `full_layout`; the `full` map is written nowhere else. So the counter cannot lag a
    /// change it should cover, and it is read by the engine's route probe as the cheap
    /// pre-check beside the identity check that really decides the question
    /// ([`Catalog::current`]).
    pub fn generation(&self) -> u64 {
        self.cache.generation
    }

    /// Records a freshly read `information_schema` layout.
    #[cfg(test)]
    pub(crate) fn put(&mut self, schema: &str, table: &str, layout: Arc<Layout>) {
        self.cache
            .insert((schema.to_string(), table.to_string()), layout);
    }

    /// The layout this catalog answers with, right now, for an event on `key` carrying
    /// `names` as its own column names (`None`: the event names no columns at all). It is
    /// [`Catalog::layout`]'s answer minus the database: the current `information_schema`
    /// read for a plain event, and for a FULL one a layout derived from exactly these names
    /// from exactly this read. A FULL entry derived from a since-replaced read answers
    /// `None` — `layout` would derive a fresh `Arc` for that event, so the entry in the map
    /// is not the current answer — and a plain request can never be answered from the
    /// derived map nor a FULL one from the plain read, which is the DDL-survival rule.
    pub fn current(
        &self,
        key: &(String, String),
        names: Option<&[String]>,
    ) -> Option<&Arc<Layout>> {
        let info = self.cache.get(key)?;
        match names {
            None => Some(info),
            Some(names) => self
                .full
                .get(key)?
                .get(names)
                .filter(|(from, _)| Arc::ptr_eq(from, info))
                .map(|(_, l)| l),
        }
    }

    /// The layout of these table-map names, cached per (table, names): a repeat of the same
    /// names from the same read costs one `Arc` clone and no allocation of its own; new ones
    /// (or ones from a since-read table) derive from `info` once, together with the read they
    /// were derived from. `pub(crate)` so the engine's route-cache tests can stock a catalog
    /// the way `layout` does; nothing outside this module calls it.
    pub(crate) fn full_layout(
        &mut self,
        key: &(String, String),
        names: &[String],
        info: &Arc<Layout>,
    ) -> Arc<Layout> {
        if let Some(l) = self
            .full
            .get(key)
            .and_then(|m| m.get(names))
            .filter(|(from, _)| Arc::ptr_eq(from, info))
            .map(|(_, l)| l.clone())
        {
            return l;
        }
        let l = layout_from_names(info, names);
        self.full
            .entry(key.clone())
            .or_default()
            .insert(names.to_vec(), (info.clone(), l.clone()));
        self.cache.generation += 1;
        l
    }

    async fn load(conn: &mut Conn, schema: &str, table: &str) -> Result<Arc<Layout>> {
        // The charset decides what the bytes of a bytes column mean as text (`Charset`);
        // `CHARACTER_SET_NAME` is NULL for the columns that have none — numbers, dates, and
        // the `binary` of BLOB and BINARY, whose bytes are not text at all. `EXTRA` names the
        // generated columns, which is what an image that comes up short is short of (see
        // [`ImageMap`]).
        let rows: Vec<(String, String, String, Option<String>, String)> = conn
            .exec(
                "SELECT CAST(COLUMN_NAME AS CHAR), CAST(DATA_TYPE AS CHAR), CAST(COLUMN_TYPE AS CHAR), CAST(CHARACTER_SET_NAME AS CHAR), CAST(EXTRA AS CHAR) \
                 FROM information_schema.COLUMNS WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ? ORDER BY ORDINAL_POSITION",
                (schema, table),
            )
            .await
            .with_context(|| format!("reading the columns of `{schema}`.`{table}`"))?;
        let mut names = Vec::new();
        let mut kinds = Vec::new();
        let mut charsets = Vec::new();
        let mut types = Vec::new();
        let mut extras = Vec::new();
        for (n, d, c, cs, e) in rows {
            names.push(n);
            kinds.push(col_kind(&d, &c));
            charsets.push(col_charset(cs.as_deref()));
            types.push(d.to_ascii_lowercase());
            extras.push(e);
        }
        let generated = GenCols::of(
            &names
                .iter()
                .cloned()
                .zip(extras)
                .collect::<Vec<(String, String)>>(),
        )
        .map(Arc::new);
        Ok(Arc::new(
            Layout::with_charsets(names, kinds, charsets, types).with_generated(generated),
        ))
    }

    /// The layout for rows described by `tme`.
    pub async fn layout(
        &mut self,
        conn: &mut Conn,
        schema: &str,
        table: &str,
        tme: Option<&MapFacts>,
    ) -> Result<Arc<Layout>> {
        let key = (schema.to_string(), table.to_string());
        let have = tme.map(|t| t.count);
        let mut info = match self.cache.get(&key) {
            Some(l) => l.clone(),
            None => {
                let l = Self::load(conn, schema, table).await?;
                self.cache.insert(key.clone(), l.clone());
                l
            }
        };
        if let Some(names) = tme.and_then(|t| t.names.clone()) {
            return Ok(self.full_layout(&key, &names, &info));
        }
        if let Some(have) = have {
            if have != info.len() {
                info = Self::load(conn, schema, table).await?;
                self.cache.insert(key, info.clone());
                if have != info.len() {
                    return Err(LayoutMismatch {
                        schema: schema.into(),
                        table: table.into(),
                        have,
                        want: info.len(),
                    }
                    .into());
                }
            }
        }
        Ok(info)
    }
}

#[cfg(test)]
#[path = "tests/rows_convert_tests.rs"]
mod convert_tests;

#[cfg(test)]
#[path = "tests/rows_image_tests.rs"]
mod image_tests;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn kinds_and_values() {
        assert_eq!(col_kind("int", "int(10) unsigned"), ColKind::Unsigned(32));
        assert_eq!(
            col_kind("enum", "enum('a','it''s')"),
            ColKind::Enum(vec!["a".into(), "it's".into()])
        );
        let u = BinlogValue::Value(My::Int(-1));
        assert_eq!(
            convert(Some(&u), &ColKind::Unsigned(32), Charset::Utf8, false),
            Value::from(4_294_967_295u64)
        );
        let e = BinlogValue::Value(My::Int(2));
        assert_eq!(
            convert(
                Some(&e),
                &ColKind::Enum(vec!["x".into(), "y".into()]),
                Charset::Utf8,
                false
            ),
            Value::from("y")
        );
        let s = BinlogValue::Value(My::Bytes(vec![0b101]));
        assert_eq!(
            convert(
                Some(&s),
                &ColKind::Set(vec!["a".into(), "b".into(), "c".into()]),
                Charset::Utf8,
                false
            ),
            Value::from("a,c")
        );
        assert_eq!(
            convert(None, &ColKind::Plain, Charset::Utf8, false),
            Value::Null
        );
        assert_eq!(
            convert(
                Some(&BinlogValue::Value(My::Bytes(b"sku-1".to_vec()))),
                &ColKind::Plain,
                Charset::Utf8,
                false
            ),
            Value::from("sku-1")
        );
    }
}

#[cfg(test)]
#[path = "tests/rows_decode_tests.rs"]
mod decode_tests;
