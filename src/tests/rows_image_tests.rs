//! What one row image is, decided from the event itself.
//!
//! A rows event carries the bitmap of the columns each of its images holds, and the reader decodes
//! an image by that bitmap: the values it keeps are stored one after another, so a value's place
//! says which value of the image it is and not which column of the table it belongs to. Where an
//! image carries the table's every column the two are the same thing and every read has always been
//! right; where an image comes up short — the measured case is MariaDB 11.4.13/11.8.9/12.3.3
//! leaving generated columns out of UPDATE and DELETE images, which is lazyview #7 — the columns
//! behind the gap would be read as their neighbour's value.
//!
//! [`ImageMap::of`] is the decision, [`Image`] the read that honours it: an image whose own ordinals
//! prove that its gap is exactly the table's generated columns is paired, and any other short image
//! is answered `Blind`, which the engine refuses to read. No version number is asked anywhere in
//! this file, and nothing here guesses at a column: `None`, not a plausible value, is what an image
//! that cannot say yields.
//!
//! Each test therefore holds its map as a local and its image beside it, the way `on_rows` does:
//! the answer is worked out once for the event and every row of it reads through that one answer.

use super::*;
use mysql_async::consts::ColumnType;
use mysql_async::Column;
use serde_json::json;

/// `shop`.`parts`: `id`, `gadget`, `bolt`, `widget`. Every column is a plain int, so a value reads
/// back as the number it was given and what a test says about a value is about its COLUMN, not its
/// encoding.
fn parts(generated: Option<&[&str]>) -> Layout {
    let cols = ["id", "gadget", "bolt", "widget"];
    let layout = Layout::with_charsets(
        names(&cols),
        cols.iter().map(|_| ColKind::Plain).collect(),
        vec![Charset::Utf8; cols.len()],
        cols.iter().map(|_| "int".to_string()).collect(),
    );
    layout.with_generated(generated.map(|g| {
        Arc::new(GenCols {
            first: g[0].to_string(),
            names: g.iter().map(|s| s.to_string()).collect(),
        })
    }))
}

/// The table's layout as the read of `information_schema` builds it: `rows` are the table's columns
/// in order as (name, EXTRA).
fn read(rows: &[(&str, &str)]) -> Layout {
    let layout = Layout::with_charsets(
        rows.iter().map(|(n, _)| n.to_string()).collect(),
        rows.iter().map(|_| ColKind::Plain).collect(),
        vec![Charset::Utf8; rows.len()],
        rows.iter().map(|_| "int".to_string()).collect(),
    );
    layout.with_generated(
        GenCols::of(
            &rows
                .iter()
                .map(|(n, e)| (n.to_string(), e.to_string()))
                .collect::<Vec<_>>(),
        )
        .map(Arc::new),
    )
}

/// One row image: `vals` as the values it carries, `names` as the names the reader gave them —
/// `@<ordinal>` when the server logs no names (the ordinal counts every column of the table, the
/// ones the image skips included), the real names when it logs them (`binlog_row_metadata=FULL`).
/// What an image HOLDs is said twice in these tests and in the event: here by its names, and to
/// [`ImageMap::of`] as the table ordinals the event's own bitmap lists (lazyview #612).
fn image(names: &[&str], vals: &[i64]) -> BinlogRow {
    raw_image(
        vals.iter()
            .map(|v| Some(BinlogValue::Value(My::Int(*v))))
            .collect(),
        names,
    )
}

/// The same, with the values as the reader hands them: `None` stands for a value the reader did not
/// give, the state the pairing guard refuses rather than reads.
fn raw_image(values: Vec<Option<BinlogValue<'static>>>, names: &[&str]) -> BinlogRow {
    BinlogRow::new(
        values,
        names
            .iter()
            .map(|n| Column::new(ColumnType::MYSQL_TYPE_LONGLONG).with_name(n.as_bytes()))
            .collect(),
    )
}

fn names(v: &[&str]) -> Vec<String> {
    v.iter().map(|n| n.to_string()).collect()
}

// ------------------------------------------------------------------ which columns are generated

/// `information_schema` says which columns are generated, and a server that leaves them out of its
/// images leaves out both kinds: what decides the gap is the set, in column order.
#[test]
fn generated_columns_are_the_ones_extra_marks() {
    let rows = |pairs: &[(&str, &str)]| {
        pairs
            .iter()
            .map(|(n, e)| (n.to_string(), e.to_string()))
            .collect::<Vec<_>>()
    };
    let g = GenCols::of(&rows(&[
        ("id", ""),
        ("price", "STATIC"),
        ("price_x2", "VIRTUAL GENERATED"),
        ("name", "on update CURRENT_TIMESTAMP"),
        ("stock", ""),
    ]))
    .expect("one generated column");
    assert_eq!(g.first, "price_x2");
    assert_eq!(g.names, vec!["price_x2".to_string()]);

    assert_eq!(
        GenCols::of(&rows(&[("id", ""), ("price_hex", "STORED GENERATED")])).map(|g| g.names),
        Some(vec!["price_hex".to_string()]),
        "a server that skips them skips the STORED ones too, so they decide as well"
    );
    assert_eq!(
        GenCols::of(&rows(&[
            ("a", "STORED GENERATED"),
            ("b", "VIRTUAL GENERATED"),
            ("c", "VIRTUAL GENERATED"),
        ]))
        .map(|g| (g.first, g.names)),
        Some((
            "a".to_string(),
            vec!["a".to_string(), "b".to_string(), "c".to_string()]
        )),
        "several of them keep the table's own order, and the first is where a short image begins"
    );
    assert_eq!(
        GenCols::of(&rows(&[("id", ""), ("n", "virtual generated")])),
        GenCols::of(&rows(&[("id", ""), ("n", "VIRTUAL GENERATED")])),
        "the wording is matched whatever its case"
    );
    assert_eq!(
        GenCols::of(&rows(&[
            ("id", ""),
            ("slug", "DEFAULT_GENERATED"),
            ("n", "STORED GENERATED"),
        ]))
        .map(|g| g.names),
        Some(vec!["n".to_string()]),
        "`DEFAULT_GENERATED` is MySQL's mark for an expression DEFAULT: a column with one is \
         written into the image like any other"
    );
    assert_eq!(
        GenCols::of(&rows(&[("id", ""), ("n", "")])),
        None,
        "a table with no generated column has no gap to come up short of"
    );
}

// ------------------------------------------------------------------ what an image says of itself

/// The case every INSERT is, and the case the servers with complete UPDATE and DELETE images write
/// for those: no pairing, no allocation, and every column where its index says it is.
#[test]
fn a_complete_image_needs_no_pairing() {
    let layout = parts(Some(&["widget"]));
    let row = image(&["@0", "@1", "@2", "@3"], &[11, 22, 33, 44]);
    let map = ImageMap::of(&layout, &[0, 1, 2, 3]);
    assert_eq!(map, ImageMap::Full, "no pairing, so nothing to allocate");
    let img = Image::new(&row, &map);
    for (i, v) in [(0, 11), (1, 22), (2, 33), (3, 44)] {
        assert_eq!(img.value(&layout, i), json!(v), "column {i}");
        assert!(img.carries(i));
    }
    // A generated column is read like any other here: the image holds it.
    assert_eq!(img.value(&layout, 3), json!(44));
}

/// A short image whose names say exactly which columns it holds: what it does hold is read as itself,
/// and the column that is gone yields nothing.
#[test]
fn a_short_image_is_paired_by_its_own_ordinals() {
    let layout = parts(Some(&["widget"]));
    // 11, 22, 44: `widget` (column 3) is the one the server left out.
    let row = image(&["@0", "@1", "@2"], &[11, 22, 44]);
    let map = ImageMap::of(&layout, &[0, 1, 2]);
    assert!(matches!(map, ImageMap::Paired(_)), "{map:?}");
    let img = Image::new(&row, &map);
    assert_eq!(img.value(&layout, 0), json!(11));
    assert_eq!(img.value(&layout, 1), json!(22));
    assert_eq!(img.value(&layout, 2), json!(44));
    assert!(!img.carries(3), "the column the image does not hold");
    assert_eq!(
        img.value(&layout, 3),
        json!(null),
        "nothing is invented for a column the image does not carry"
    );

    // The same image as a FULL-metadata event hands it over: the reader named its values from the
    // metadata, and the answer is the same one — the pairing asks the bitmap, never the names.
    let named = image(&["id", "gadget", "bolt"], &[11, 22, 44]);
    let map = ImageMap::of(&layout, &[0, 1, 2]);
    assert!(matches!(map, ImageMap::Paired(_)), "{map:?}");
    let img = Image::new(&named, &map);
    assert_eq!(img.value(&layout, 2), json!(44));

    // A value the reader did not give reads as nothing, never as the value beside it: the map says
    // where the column's value sits, and an empty seat stays empty.
    let hole = raw_image(
        vec![
            Some(BinlogValue::Value(My::Int(11))),
            Some(BinlogValue::Value(My::Int(22))),
            None,
        ],
        &["@0", "@1", "@2"],
    );
    let map = ImageMap::of(&layout, &[0, 1, 2]);
    let img = Image::new(&hole, &map);
    assert!(img.carries(2), "the image claims the column");
    assert_eq!(
        img.value(&layout, 2),
        json!(null),
        "and nothing stands in the seat the reader left empty"
    );
}

/// The bug the pairing answers, stated once: read positionally, the image's second value belongs to
/// `widget`, and a positional read would hand that value to `bolt`.
#[test]
fn a_column_behind_the_gap_keeps_its_own_value() {
    let layout = parts(Some(&["bolt"]));
    // `bolt` (column 2) is the generated one, so `widget` moves from the image's 3rd place to its 2nd.
    let row = image(&["@0", "@1", "@3"], &[11, 22, 44]);
    let map = ImageMap::of(&layout, &[0, 1, 3]);
    let img = Image::new(&row, &map);
    assert_eq!(
        img.value(&layout, 3),
        json!(44),
        "read by its place in the image, `widget` would be the value `bolt` never had"
    );
    assert_eq!(img.value(&layout, 2), json!(null));
    assert!(!img.carries(2));
}

/// Two generated columns, both left out: the gap is the set, and only the exact set is paired.
#[test]
fn several_generated_columns_leave_one_gap() {
    let layout = parts(Some(&["gadget", "widget"]));
    let row = image(&["@0", "@2"], &[11, 33]);
    let map = ImageMap::of(&layout, &[0, 2]);
    assert!(matches!(map, ImageMap::Paired(_)), "{map:?}");
    let img = Image::new(&row, &map);
    assert_eq!(img.value(&layout, 0), json!(11));
    assert_eq!(img.value(&layout, 2), json!(33));
    assert!(!img.carries(1) && !img.carries(3));

    // A plain column missing in addition to the generated ones is enough to make it somebody else's
    // gap: `want` is the table without its generated columns, and these ordinals are not that. (The
    // event that left three columns out would carry a value for each of @0, @1 and @2.)
    assert_eq!(ImageMap::of(&layout, &[0, 1, 2]), ImageMap::Blind);
}

/// The ways an image is short with nothing to say about it, and the one answer all of them get: no
/// column of it is read as a named one.
#[test]
fn a_short_image_nobody_can_account_for_is_blind() {
    let layout = parts(Some(&["widget"]));
    let blind = |ordinals: &[u16], row: &BinlogRow, why: &str| {
        let map = ImageMap::of(&layout, ordinals);
        assert_eq!(map, ImageMap::Blind, "{why}");
        let img = Image::new(row, &map);
        for i in 0..4 {
            assert_eq!(
                img.value(&layout, i),
                json!(null),
                "{why}: column {i} reads nothing"
            );
            assert!(!img.carries(i), "{why}: column {i} is not claimed");
        }
    };

    // A gap that is not the generated columns: a MINIMAL image's subset, a partial update's changed
    // columns, a table map that no longer matches the layout. Here `gadget` is gone as well.
    blind(
        &[0, 2, 3],
        &image(&["@0", "@2", "@3"], &[11, 33, 44]),
        "the gap holds a plain column too",
    );
    // An image whose bitmap sets no column: it claims three values and says nothing of them.
    blind(&[], &image(&[], &[]), "an image that claims no column");
    // An ordinal outside the table: the bitmap counts a table the layout does not describe.
    blind(
        &[0, 1, 9],
        &image(&["@0", "@1", "@9"], &[11, 22, 44]),
        "an ordinal past the table",
    );
    // Ordinals that do not ascend: the image's values follow the table's order, so these are not
    // the table's own positions.
    blind(
        &[3, 1, 0],
        &image(&["@3", "@1", "@0"], &[44, 22, 11]),
        "ordinals out of order",
    );

    // A table whose generated columns were never read says nothing, so nothing is claimed.
    let unread = parts(None);
    assert_eq!(
        ImageMap::of(&unread, &[0, 1, 2]),
        ImageMap::Blind,
        "no generated columns read"
    );
}

/// The whole image as an object, which is what a Full key renders: a column the image does not hold
/// is `null`, never a shifted value — and a trigger that reads such a column has its row refused
/// before the object means anything (see `engine_short_image_tests`).
#[test]
fn an_object_names_the_columns_the_image_holds() {
    let layout = parts(Some(&["bolt"]));
    let row = image(&["@0", "@1", "@3"], &[11, 22, 44]);
    let map = ImageMap::of(&layout, &[0, 1, 3]);
    let img = Image::new(&row, &map);
    assert_eq!(
        img.object(&layout),
        json!({"id": 11, "gadget": 22, "bolt": null, "widget": 44}),
        "the whole image, with the column the server left out as the null it is — and keys \
         read this same object (HEX-2)"
    );
    // The complete image keeps the object the layout has always built.
    let full = image(&["@0", "@1", "@2", "@3"], &[11, 22, 33, 44]);
    let map = ImageMap::of(&layout, &[0, 1, 2, 3]);
    let img = Image::new(&full, &map);
    assert_eq!(
        img.object(&layout),
        layout.object(&full),
        "a full image costs the very read it cost before the pairing existed"
    );
}

/// `changed_columns` compares the two images of a row, each value from its own image's slot: a row
/// whose after-image moved the column behind the gap is a change, and one that left it alone is not.
#[test]
fn a_short_pair_compares_each_image_by_its_own_slots() {
    let layout = parts(Some(&["bolt"]));
    let before = image(&["@0", "@1", "@3"], &[11, 22, 44]);
    let same = image(&["@0", "@1", "@3"], &[11, 22, 44]);
    let moved = image(&["@0", "@1", "@3"], &[11, 22, 99]);
    let dropped = image(&["@0", "@1", "@2"], &[11, 22, 33]);

    let b_map = ImageMap::of(&layout, &[0, 1, 3]);
    let b = Image::new(&before, &b_map);
    let same_map = ImageMap::of(&layout, &[0, 1, 3]);
    let same = Image::new(&same, &same_map);
    let moved_map = ImageMap::of(&layout, &[0, 1, 3]);
    let moved = Image::new(&moved, &moved_map);
    let dropped_map = ImageMap::of(&layout, &[0, 1, 2]);
    let dropped = Image::new(&dropped, &dropped_map);

    assert!(!b.changed(&same, &layout, 3), "the same value in both");
    assert!(b.changed(&moved, &layout, 3), "the value moved");
    assert!(
        !b.changed(&moved, &layout, 0),
        "another column moved, which is not this column's change"
    );
    // One image holds the column and the other does not: they cannot be compared, which is answered
    // as a change (the safe side of a `changed_columns` trigger).
    assert!(
        b.changed(&dropped, &layout, 3),
        "an image that no longer holds the column differs from one that does"
    );
    // Two images that both lack it agree about it.
    assert!(!dropped.changed(&dropped, &layout, 2));
}

// ------------------------------------------------------------------ layouts from the event's names

/// With `binlog_row_metadata=FULL` the layout is derived from the event's own names (an event read
/// from before an `ALTER` keeps the columns it was written with). It carries the table's generated
/// columns with it — and drops them when the event's names leave one out, because a read that cannot
/// name the column cannot say the image is missing it.
#[test]
fn a_layout_from_the_events_names_carries_the_generated_columns() {
    let table = read(&[
        ("id", ""),
        ("gadget", "VIRTUAL GENERATED"),
        ("bolt", ""),
        ("widget", ""),
    ]);
    assert_eq!(
        table.generated().map(|g| g.names.clone()),
        Some(vec!["gadget".to_string()]),
        "the read itself says which column is generated"
    );

    // An event that names every column: the derived layout keeps the answer, so its images are
    // judged against the same gap.
    let all = layout_from_names(&table, &names(&["id", "gadget", "bolt", "widget"]));
    assert_eq!(
        all.generated().map(|g| g.names.clone()),
        Some(vec!["gadget".to_string()])
    );
    let row = image(&["@0", "@2", "@3"], &[11, 33, 44]);
    let map = ImageMap::of(&all, &[0, 2, 3]);
    assert!(matches!(map, ImageMap::Paired(_)), "{map:?}");
    let img = Image::new(&row, &map);
    assert_eq!(img.value(&all, 3), json!(44));
    assert_eq!(img.value(&all, 1), json!(null));

    // An event that does not name the generated column: the layout derived from its names has no
    // gap it could claim, so an image shorter still is Blind rather than a pairing built on a
    // column the read never mentioned.
    let some = layout_from_names(&table, &names(&["id", "bolt", "widget"]));
    assert_eq!(some.generated(), None);
    assert_eq!(
        ImageMap::of(&some, &[0, 2]),
        ImageMap::Blind,
        "a layout that cannot name the missing column reads nothing of a short image"
    );
    // The image that does have a value for every column of that layout needs no pairing at all:
    // every column of the read layout is there, each read where it stands.
    assert_eq!(
        ImageMap::of(&some, &[0, 1, 2]),
        ImageMap::Full,
        "a complete image is the read this path has always made"
    );
}
