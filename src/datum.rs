//! Hashable, owned SQL values used as de-duplication keys and as query parameters, and the one
//! row shape the de-duplication core reads ([`RowImage`]).
//!
//! This module is where a source's value representation becomes lazyview's: a MySQL-family
//! binlog value through [`Datum::from_binlog`], and a PostgreSQL pgoutput value through
//! `Datum::from_pg_text` (S2h, `pgsrc-pgdatum`). Both sit here, beside [`RowImage`], so no second
//! codec and no second row shape grows anywhere else.

use std::mem::size_of;

use mysql_async::binlog::row::BinlogRow;
use mysql_async::binlog::value::BinlogValue;
use mysql_async::Value;

use crate::catalog::{ColKind, Column};

/// One column value. Unlike `mysql_async::Value` it is `Eq + Hash`, so it can key a `HashSet`.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum Datum {
    Null,
    Int(i64),
    UInt(u64),
    /// Floats are keyed by bit pattern.
    Float(u64),
    Bytes(Vec<u8>),
    Date(u16, u8, u8, u8, u8, u8, u32),
    Time(bool, u32, u8, u8, u8, u32),
}

/// A tuple of datums (a unit key, a primary key or a projected row image).
pub type Key = Box<[Datum]>;

/// A TIME value as the server accepts it as a parameter. MySQL >= 9.0 (26.x included) rejects a
/// binary-protocol TIME parameter in the last hour of the range when it has a fraction ("TIME
/// value is out of range in 'set_parameter_value'" for 838:00:00.5 up to 838:59:59.999999,
/// either sign), although the server stores and returns such values (8.4 and MariaDB accept the
/// parameter). Such a value is sent as text instead, which every server converts like a literal
/// (lookups wrap it in `CAST(? AS TIME(6))`, see `Column::param_sql`; a TIME column takes it as
/// is). Other values pass through unchanged.
pub fn time_param(v: Value) -> Value {
    match v {
        Value::Time(neg, d, h, i, s, us) if us != 0 && d * 24 + u32::from(h) >= 838 => {
            Value::Bytes(
                format!(
                    "{}{}:{i:02}:{s:02}.{us:06}",
                    if neg { "-" } else { "" },
                    d * 24 + u32::from(h)
                )
                .into_bytes(),
            )
        }
        v => v,
    }
}

impl Datum {
    /// Unsigned values that fit are stored as `Int` so binlog- and query-sourced keys compare equal.
    pub fn uint(v: u64) -> Datum {
        match i64::try_from(v) {
            Ok(i) => Datum::Int(i),
            Err(_) => Datum::UInt(v),
        }
    }

    pub fn is_null(&self) -> bool {
        matches!(self, Datum::Null)
    }

    pub fn to_value(&self) -> Value {
        match self {
            Datum::Null => Value::NULL,
            Datum::Int(v) => Value::Int(*v),
            Datum::UInt(v) => Value::UInt(*v),
            Datum::Float(b) => Value::Double(f64::from_bits(*b)),
            Datum::Bytes(b) => Value::Bytes(b.clone()),
            Datum::Date(y, m, d, h, i, s, us) => Value::Date(*y, *m, *d, *h, *i, *s, *us),
            Datum::Time(neg, d, h, i, s, us) => time_param(Value::Time(*neg, *d, *h, *i, *s, *us)),
        }
    }

    /// Converts a value read with a regular query.
    pub fn from_value(v: Value) -> Datum {
        match v {
            Value::NULL => Datum::Null,
            Value::Int(v) => Datum::Int(v),
            Value::UInt(v) => Datum::uint(v),
            Value::Float(f) => Datum::Float((f as f64).to_bits()),
            Value::Double(f) => Datum::Float(f.to_bits()),
            Value::Bytes(b) => Datum::Bytes(b),
            Value::Date(y, m, d, h, i, s, us) => Datum::Date(y, m, d, h, i, s, us),
            Value::Time(neg, d, h, i, s, us) => Datum::Time(neg, d, h, i, s, us),
        }
    }

    /// Converts a binlog row value into the representation the server would accept back as a
    /// parameter for the same column (see `Column::param_sql` for the matching SQL wrapper).
    pub fn from_binlog(v: Option<&BinlogValue<'_>>, col: &Column) -> Datum {
        let v = match v {
            None => return Datum::Null,
            Some(BinlogValue::Value(v)) => v,
            Some(BinlogValue::Jsonb(j)) => {
                return match serde_json_text(j) {
                    Some(s) => Datum::Bytes(s.into_bytes()),
                    None => Datum::Null,
                }
            }
            // Partial JSON updates carry no full value; callers treat the column as changed.
            Some(BinlogValue::JsonDiff(_)) => return Datum::Null,
        };
        match (&col.kind, v) {
            (_, Value::NULL) => Datum::Null,
            (ColKind::Enum(labels), Value::Int(i)) => match usize::try_from(*i) {
                Ok(0) => Datum::Bytes(Vec::new()),
                Ok(i) if i <= labels.len() => Datum::Bytes(labels[i - 1].clone().into_bytes()),
                _ => Datum::Int(*i),
            },
            (ColKind::Set(labels), Value::Bytes(b)) => {
                let mut mask = 0u64;
                for (i, byte) in b.iter().enumerate().take(8) {
                    mask |= (*byte as u64) << (8 * i);
                }
                let parts: Vec<&str> = labels
                    .iter()
                    .enumerate()
                    .filter(|(i, _)| mask & (1u64 << i) != 0)
                    .map(|(_, l)| l.as_str())
                    .collect();
                Datum::Bytes(parts.join(",").into_bytes())
            }
            (ColKind::Unsigned(bits), Value::Int(i)) => {
                let mask = if *bits >= 64 {
                    u64::MAX
                } else {
                    (1u64 << bits) - 1
                };
                Datum::uint((*i as u64) & mask)
            }
            // TIMESTAMP2 arrives as "<epoch>[.<usec>]"; the param wrapper is FROM_UNIXTIME(?).
            (ColKind::Timestamp, Value::Int(i)) => Datum::Bytes(i.to_string().into_bytes()),
            // BIT(n): big-endian bytes; bound as CAST(? AS UNSIGNED).
            (ColKind::Bit(_), Value::Bytes(b)) => {
                Datum::uint(b.iter().take(8).fold(0u64, |acc, x| (acc << 8) | *x as u64))
            }
            // BINARY(n): the binlog drops trailing 0x00 padding that the stored value has.
            (ColKind::Binary, Value::Bytes(b)) if col.data_type == "binary" => {
                let mut b = b.clone();
                if let Some(n) = col.octet_len.and_then(|n| usize::try_from(n).ok()) {
                    if b.len() < n {
                        b.resize(n, 0);
                    }
                }
                Datum::Bytes(b)
            }
            (_, other) => Datum::from_value(other.clone()),
        }
    }

    /// A binlog value that [`Self::from_binlog`] turns back into this datum for `col`: the
    /// cascade map (`crate::cascade`) keeps datums and replays them as row images.
    pub fn to_binlog(&self, col: &Column) -> Value {
        match (&col.kind, self) {
            (_, Datum::Null) => Value::NULL,
            (ColKind::Enum(labels), Datum::Bytes(b)) => {
                let i = labels.iter().position(|l| l.as_bytes() == b.as_slice());
                Value::Int(i.map_or(0, |i| i as i64 + 1))
            }
            (ColKind::Set(labels), Datum::Bytes(b)) => {
                let mut mask = 0u64;
                for part in b.split(|&c| c == b',') {
                    if let Some(i) = labels.iter().position(|l| l.as_bytes() == part) {
                        mask |= 1u64 << i;
                    }
                }
                Value::Bytes(mask.to_le_bytes()[..labels.len().div_ceil(8).max(1)].to_vec())
            }
            (ColKind::Unsigned(_), Datum::UInt(u)) => Value::Int(*u as i64),
            (ColKind::Timestamp, Datum::Bytes(b)) => {
                match std::str::from_utf8(b)
                    .ok()
                    .and_then(|s| s.parse::<i64>().ok())
                {
                    Some(i) => Value::Int(i),
                    None => Value::Bytes(b.clone()),
                }
            }
            (ColKind::Bit(_), Datum::Int(i)) => Value::Bytes((*i as u64).to_be_bytes().to_vec()),
            (ColKind::Bit(_), Datum::UInt(u)) => Value::Bytes(u.to_be_bytes().to_vec()),
            (_, Datum::Int(i)) => Value::Int(*i),
            (_, Datum::UInt(u)) => Value::UInt(*u),
            (_, Datum::Float(b)) => Value::Double(f64::from_bits(*b)),
            (_, Datum::Bytes(b)) => Value::Bytes(b.clone()),
            (_, Datum::Date(y, m, d, h, i, s, us)) => Value::Date(*y, *m, *d, *h, *i, *s, *us),
            (_, Datum::Time(neg, d, h, i, s, us)) => Value::Time(*neg, *d, *h, *i, *s, *us),
        }
    }
}

fn serde_json_text(j: &mysql_async::binlog::jsonb::Value<'_>) -> Option<String> {
    let v: serde_json::Value = j.clone().try_into().ok()?;
    Some(v.to_string())
}

/// One row's columns as a replication event's image carries them: the row shape the de-duplication
/// core reads (S1b, `pgsrc-neutrow`).
///
/// The core is written against this and never against a source's own row type: a MySQL-family
/// reader hands it [`RowImage::Binlog`], and a PostgreSQL reader will hand it the columns of a
/// pgoutput `Tuple` message as a second variant, arriving with S2h (`pgsrc-pgdatum`) beside
/// `Datum::from_pg_text`. Every read the core makes of a row is one of the methods below, so a new
/// source family answers the same handful of questions and no shape in `src/dedup/` changes. Each
/// method matches on the variant rather than hiding it behind a trait: adding a variant makes the
/// compiler name every place the new family must answer.
///
/// Cost: a variant that borrows one row carries no tag and no payload, so `RowImage` and
/// `Option<RowImage>` keep the layout and the calling convention of the `&BinlogRow` and
/// `Option<&BinlogRow>` the core took before (the compile-time check below pins it, and
/// `alloc_measure::a_row_image_reads_a_binlog_row_at_the_same_cost` the work per row). Each method
/// is the call the core made before: `BinlogRow::as_ref` on the row's own slots, and
/// [`Datum::from_binlog`] on what it finds there, with no decode and no allocation of its own.
#[derive(Clone, Copy)]
pub enum RowImage<'a> {
    /// A MySQL-family binlog image, borrowed from the reader's row event.
    Binlog(&'a BinlogRow),
}

/// `BinlogRow` is not itself `Debug`, so an image prints its family and its width: enough to name
/// the row in a failed assert, without printing every value in it.
impl std::fmt::Debug for RowImage<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Binlog(r) => f.debug_tuple("Binlog").field(&r.len()).finish(),
        }
    }
}

/// A row image is the row it borrows: one variant needs no tag, so the neutral shape costs the
/// core nothing at the call boundary (S1b: neutral *and* free, not neutral *instead of* free).
const _: () = {
    assert!(size_of::<RowImage<'static>>() == size_of::<&'static BinlogRow>());
    assert!(size_of::<Option<RowImage<'static>>>() == size_of::<Option<&'static BinlogRow>>());
};

impl RowImage<'_> {
    /// The columns the image carries. A row event that omits trailing columns carries a shorter
    /// image than the table has columns (see `crate::cascade::provable_omission`).
    pub fn len(self) -> usize {
        match self {
            Self::Binlog(r) => r.len(),
        }
    }

    /// Whether the image carries no columns at all (the companion of [`Self::len`]).
    pub fn is_empty(self) -> bool {
        self.len() == 0
    }

    /// Whether the image holds a value of column `c`: the column is inside the image and its cell
    /// was written. A column past its end and a cell the event left out both answer `false`, which
    /// is what [`Self::datum`] reads as SQL NULL.
    pub fn present_at(self, c: usize) -> bool {
        match self {
            Self::Binlog(r) => r.as_ref(c).is_some(),
        }
    }

    /// Whether column `c` is a partial in-place update (MySQL's `PARTIAL_JSON`): the event carries
    /// a diff to apply to the stored value rather than the new value, so the column cannot be read
    /// and any compare of it says changed. No source that sends whole columns has such a cell.
    pub fn partial_at(self, c: usize) -> bool {
        match self {
            Self::Binlog(r) => matches!(r.as_ref(c), Some(BinlogValue::JsonDiff(_))),
        }
    }

    /// Whether column `c` can be read: [`Self::present_at`] and not [`Self::partial_at`]. The
    /// question `crate::cascade` asks before it keeps or replays a column's value.
    pub fn readable_at(self, c: usize) -> bool {
        self.present_at(c) && !self.partial_at(c)
    }

    /// Whether `self` and `other` hold the same value of column `c`, compared where the values
    /// stand: no decode and no allocation. Two images of different source families never compare
    /// equal, which reads as changed — the conservative side: one id too many, never one too few.
    pub fn same_at(self, other: Self, c: usize) -> bool {
        match (self, other) {
            (Self::Binlog(a), Self::Binlog(b)) => a.as_ref(c) == b.as_ref(c),
        }
    }

    /// Column `c` as the [`Datum`] the core keys and binds it by, decoded as `col` declares it. A
    /// column past the image, an unwritten cell and a partial update all give `Datum::Null`,
    /// exactly as [`Datum::from_binlog`] does for the same three (`row_image_datum_matches_from_binlog`).
    pub fn datum(self, c: usize, col: &Column) -> Datum {
        match self {
            Self::Binlog(r) => Datum::from_binlog(r.as_ref(c), col),
        }
    }
}

pub fn key_has_null(k: &[Datum]) -> bool {
    k.iter().any(Datum::is_null)
}

#[cfg(test)]
mod tests {
    use super::*;
    use mysql_async::binlog::value::BinlogValue;

    fn bv(v: Value) -> BinlogValue<'static> {
        BinlogValue::Value(v)
    }

    #[test]
    fn time_param_in_the_last_hour_with_a_fraction_is_text() {
        // Accepted as binary TIME by every server.
        let plain = Datum::Time(true, 34, 21, 59, 59, 990_000); // -837:59:59.99
        assert_eq!(plain.to_value(), Value::Time(true, 34, 21, 59, 59, 990_000));
        let whole = Datum::Time(true, 34, 22, 59, 59, 0); // -838:59:59
        assert_eq!(whole.to_value(), Value::Time(true, 34, 22, 59, 59, 0));
        // Rejected by MySQL >= 9.0 as a binary parameter: sent as text instead.
        let edge = Datum::Time(true, 34, 22, 59, 58, 990_000); // -838:59:58.99
        assert_eq!(edge.to_value(), Value::Bytes(b"-838:59:58.990000".to_vec()));
        let pos = Datum::Time(false, 34, 22, 0, 0, 500_000); // 838:00:00.5
        assert_eq!(pos.to_value(), Value::Bytes(b"838:00:00.500000".to_vec()));
        // Rows read back from a table go through the same conversion.
        assert_eq!(
            time_param(Value::Time(true, 34, 22, 59, 58, 990_000)),
            Value::Bytes(b"-838:59:58.990000".to_vec())
        );
        assert_eq!(time_param(Value::Int(5)), Value::Int(5));
        assert_eq!(
            time_param(Value::Time(false, 0, 1, 2, 3, 4)),
            Value::Time(false, 0, 1, 2, 3, 4)
        );
    }

    #[test]
    fn binary_padding_and_bit() {
        let bin = Column::new("b", "binary", "binary(4)", None, None, Some(4), false);
        let d = Datum::from_binlog(Some(&bv(Value::Bytes(vec![1, 2]))), &bin);
        assert_eq!(d, Datum::Bytes(vec![1, 2, 0, 0]));
        let varbin = Column::new("b", "varbinary", "varbinary(4)", None, None, Some(4), false);
        let d = Datum::from_binlog(Some(&bv(Value::Bytes(vec![1, 2]))), &varbin);
        assert_eq!(d, Datum::Bytes(vec![1, 2]));
        let bit = Column::new("f", "bit", "bit(12)", None, None, None, false);
        let d = Datum::from_binlog(Some(&bv(Value::Bytes(vec![0x0a, 0xbc]))), &bit);
        assert_eq!(d, Datum::Int(0x0abc));
        let wide = Column::new("f", "bit", "bit(64)", None, None, None, false);
        let d = Datum::from_binlog(Some(&bv(Value::Bytes(vec![0xff; 8]))), &wide);
        assert_eq!(d, Datum::UInt(u64::MAX));
    }

    /// One column of every kind [`Datum::from_binlog`] decodes by, with the binlog values of it a
    /// row event carries. The shared fixture of [`binlog_values_round_trip`] and
    /// [`row_image_datum_matches_from_binlog`], so the second cannot drift from the first.
    fn kind_cases() -> Vec<(Column, Vec<Value>)> {
        let col = |dt: &str, ct: &str, octets: Option<u64>| {
            Column::new("c", dt, ct, None, None, octets, false)
        };
        vec![
            (
                col("int", "int", None),
                vec![Value::Int(-7), Value::Int(0), Value::NULL],
            ),
            (
                col("bigint", "bigint unsigned", None),
                vec![Value::Int(5), Value::Int(-1), Value::Int(i64::MIN)],
            ),
            (
                col("tinyint", "tinyint unsigned", None),
                vec![Value::Int(-1)],
            ),
            (
                col("enum", "enum('a','b','c')", None),
                vec![Value::Int(0), Value::Int(1), Value::Int(3)],
            ),
            (
                col("set", "set('a','b','c','d','e','f','g','h','i')", None),
                vec![Value::Bytes(vec![0, 0]), Value::Bytes(vec![0b101, 1])],
            ),
            (
                col("timestamp", "timestamp", None),
                vec![Value::Int(1_700_000_000)],
            ),
            (
                col("timestamp", "timestamp(3)", None),
                vec![Value::Bytes(b"1700000000.125".to_vec())],
            ),
            (
                col("bit", "bit(12)", None),
                vec![Value::Bytes(vec![0x0a, 0xbc])],
            ),
            (
                col("bit", "bit(64)", None),
                vec![Value::Bytes(vec![0xff; 8])],
            ),
            (
                col("binary", "binary(4)", Some(4)),
                vec![Value::Bytes(vec![1, 2])],
            ),
            (
                col("varchar", "varchar(10)", Some(40)),
                vec![Value::Bytes(b"x y".to_vec())],
            ),
            (
                col("json", "json", None),
                vec![Value::Bytes(br#"{"a":1}"#.to_vec())],
            ),
            (col("float", "float", None), vec![Value::Float(1.5)]),
            (col("double", "double", None), vec![Value::Double(-2.25)]),
            (
                col("datetime", "datetime(6)", None),
                vec![Value::Date(2024, 2, 29, 23, 59, 58, 1)],
            ),
            (
                col("time", "time(6)", None),
                vec![Value::Time(true, 34, 22, 59, 58, 990_000)],
            ),
            (
                col("decimal", "decimal(10,2)", None),
                vec![Value::Bytes(b"-12.50".to_vec())],
            ),
        ]
    }

    /// Every binlog value of every column kind survives `from_binlog` -> `to_binlog` ->
    /// `from_binlog` unchanged (the cascade map replays kept datums as row images).
    #[test]
    fn binlog_values_round_trip() {
        for (c, values) in kind_cases() {
            for v in values {
                let d = Datum::from_binlog(Some(&bv(v.clone())), &c);
                let back = Datum::from_binlog(Some(&bv(d.to_binlog(&c))), &c);
                assert_eq!(back, d, "{} {v:?}", c.data_type);
            }
        }
    }

    /// A binlog image of `vals`, one value per column it carries (an image that omits a column is
    /// short: the values it does hold stand in table order from slot 0). Only the length of the
    /// column list matters here — `as_ref` reads the values by position.
    fn image(vals: Vec<Option<BinlogValue<'static>>>) -> BinlogRow {
        use mysql_async::consts::ColumnType;
        let columns: Vec<mysql_async::Column> = (0..vals.len())
            .map(|_| mysql_async::Column::new(ColumnType::MYSQL_TYPE_NULL))
            .collect();
        BinlogRow::new(vals, std::sync::Arc::from(columns))
    }

    /// A partial JSON update: the event carries a diff, not the new value.
    fn diff() -> BinlogValue<'static> {
        BinlogValue::JsonDiff(Vec::new())
    }

    /// The neutral row image answers the four questions the core asks of it exactly as the binlog
    /// row behind it does: how wide the image is, whether it holds a column, and how a column of
    /// each shape of absence reads. Nothing here is a rule the core invents about binlog rows:
    /// each assert names a fact of the row event, and [`row_image_datum_matches_from_binlog`]
    /// ties the answers to the decoder's own.
    #[test]
    fn row_image_len_and_nulls() {
        let col = Column::simple("c", "int");
        // Three columns: a value, an SQL NULL, and a partial JSON update.
        let raw = image(vec![
            Some(BinlogValue::Value(Value::Int(7))),
            Some(BinlogValue::Value(Value::NULL)),
            Some(diff()),
        ]);
        let r = RowImage::Binlog(&raw);
        assert_eq!(r.len(), 3, "the image is as wide as the event wrote");
        assert!(!r.is_empty());
        assert!(
            r.present_at(0) && r.present_at(1) && r.present_at(2),
            "every column of the image is present, whatever its value"
        );
        // An SQL NULL is a present column whose value is NULL — not a missing one.
        assert_eq!(r.datum(0, &col), Datum::Int(7));
        assert_eq!(r.datum(1, &col), Datum::Null);
        assert!(r.datum(1, &col).is_null());
        // A partial update is present but holds no value to read: it is never readable, and the
        // core's compare of it says changed even against an identical cell — the rule of
        // `crate::dedup::consumer::changed` ("not the same value, or a diff"), which is why
        // `same_at` and `partial_at` are two questions and not one.
        assert!(r.present_at(2) && r.partial_at(2));
        assert!(!r.readable_at(2));
        assert_eq!(r.datum(2, &col), Datum::Null);
        assert!(r.same_at(r, 2), "two identical cells do compare equal");
        assert!(
            crate::dedup::consumer::changed(r, r, &[false, false, true]),
            "…and yet a diff is a change: the core never treats a partial JSON update as an \
             unchanged column"
        );
        assert!(
            !crate::dedup::consumer::changed(r, r, &[true, true, false]),
            "and only through that column: the two values beside it are unchanged"
        );
        assert!(r.same_at(r, 0) && r.same_at(r, 1), "a value is itself");

        // The three shapes of absence — an unwritten cell, a column past the image's end, and an
        // image of no columns at all — read the same way: not present, not partial, not readable,
        // and `Datum::Null` as a key, the way `Datum::from_binlog(None, _)` answers.
        let holes = image(vec![None, Some(BinlogValue::Value(Value::Int(1)))]);
        let h = RowImage::Binlog(&holes);
        assert_eq!(h.len(), 2);
        assert!(!h.present_at(0) && !h.partial_at(0) && !h.readable_at(0));
        assert_eq!(h.datum(0, &col), Datum::Null);
        assert!(
            h.present_at(1) && h.readable_at(1),
            "the next column is intact"
        );
        for c in [2, 3, 64] {
            assert!(
                !h.present_at(c) && !h.readable_at(c) && h.datum(c, &col).is_null(),
                "column {c} is past the end of a two-column image"
            );
        }
        // A short image is compared column by column, not by width: a column one side does not
        // carry differs from a column the other does, and two columns neither carries agree.
        let short = image(vec![Some(BinlogValue::Value(Value::Int(1)))]);
        let s = RowImage::Binlog(&short);
        assert!(!s.same_at(h, 0), "absent on one side is a change");
        assert!(!s.same_at(h, 1), "the other way round too");
        assert!(
            s.same_at(s, 1),
            "a column past both images is the same in both"
        );
        let none = image(Vec::new());
        let n = RowImage::Binlog(&none);
        assert_eq!(n.len(), 0);
        assert!(n.is_empty());
        assert!(!n.present_at(0) && !n.readable_at(0) && n.same_at(n, 0));
        assert_eq!(n.datum(0, &col), Datum::Null);
    }

    /// The neutral image is not a second codec: for every column of a row, and for every kind
    /// [`Datum::from_binlog`] decodes, [`RowImage::datum`] returns exactly what
    /// `Datum::from_binlog` returns for the value the row holds at that position — including the
    /// three shapes of absence, which both read as SQL NULL.
    #[test]
    fn row_image_datum_matches_from_binlog() {
        // One row, one column of each of several kinds, read by position the way the core reads it.
        let cols: Vec<Column> = vec![
            Column::simple("id", "int"),
            Column::new("u", "bigint", "bigint unsigned", None, None, None, false),
            Column::simple("s", "varchar"),
            Column::new("b", "binary", "binary(4)", None, None, Some(4), false),
            Column::new("f", "bit", "bit(12)", None, None, None, false),
            Column::new("e", "enum", "enum('a','b','c')", None, None, None, false),
            Column::simple("t", "timestamp"),
            Column::simple("n", "int"),
        ];
        let raw = image(vec![
            Some(BinlogValue::Value(Value::Int(-7))),
            Some(BinlogValue::Value(Value::Int(-1))),
            Some(BinlogValue::Value(Value::Bytes(b"a b".to_vec()))),
            Some(BinlogValue::Value(Value::Bytes(vec![1, 2]))),
            Some(BinlogValue::Value(Value::Bytes(vec![0x0a, 0xbc]))),
            Some(BinlogValue::Value(Value::Int(2))),
            Some(BinlogValue::Value(Value::Int(1_700_000_000))),
            Some(diff()),
        ]);
        let r = RowImage::Binlog(&raw);
        assert_eq!(r.len(), cols.len());
        for (c, col) in cols.iter().enumerate() {
            assert_eq!(
                r.datum(c, col),
                Datum::from_binlog(raw.as_ref(c), col),
                "column {c} ({}) must decode through the image exactly as through the row",
                col.data_type,
            );
        }
        // The absent column past the end, and every kind the decoder dispatches on, one value at
        // a time: the same equality, on the shared fixture of `binlog_values_round_trip`.
        let tail = Column::simple("x", "int");
        assert_eq!(
            r.datum(cols.len(), &tail),
            Datum::from_binlog(raw.as_ref(cols.len()), &tail),
            "a column past the image's end is the same answer both ways"
        );
        for (col, values) in kind_cases() {
            for v in values {
                let one = image(vec![Some(BinlogValue::Value(v.clone()))]);
                let i = RowImage::Binlog(&one);
                assert_eq!(
                    i.datum(0, &col),
                    Datum::from_binlog(one.as_ref(0), &col),
                    "{} {v:?}",
                    col.data_type,
                );
            }
        }
    }
}
