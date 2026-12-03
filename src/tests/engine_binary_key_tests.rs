//! The pure half of the [A] refusal (backlog B-1): which columns a trigger builds its keys
//! from (`key_column_reads`, and `key_marked_columns` for the ones that NAME a document) and
//! what a Handlebars key names inside its tags (`hb_scan`), plus the one answer each route
//! gives for them (`key_hex_of`). The refusal's effect — the warning, the rule's `last_error`,
//! the trigger out of the route so no delete reaches the target — is pinned by the e2e cases
//! (`geometry_key_is_refused_at_load`, `a_plain_hex_column_carries_the_key`,
//! `binary_key_keys_as_hex`); these pin the scans those cases hang on, per key form, so a
//! template that never names the unsafe column never meets it.

use super::*;
use crate::model::{On, TriggerDef};
use crate::rows::{Charset, ColKind};

/// `s`.`t`: `id` INT, `code` BINARY, `note` VARCHAR, `pic` POINT.
fn layout() -> Layout {
    Layout::with_charsets(
        vec!["id".into(), "code".into(), "note".into(), "pic".into()],
        vec![ColKind::Plain; 4],
        vec![Charset::Utf8, Charset::Binary, Charset::Utf8, Charset::Utf8],
        vec![
            "int".into(),
            "binary".into(),
            "varchar".into(),
            "point".into(),
        ],
    )
}

/// A trigger as `compile_trigger` leaves it: the compiled key beside the raw source the
/// Handlebars scan reads, and the bound columns of a `keys_sql`.
fn trigger(
    key: Option<KeyTemplate>,
    raw: Option<&str>,
    ks: Option<(&str, &[&str])>,
) -> crate::rule::Trigger {
    crate::rule::Trigger {
        def: TriggerDef {
            id: 7,
            rule: "r".into(),
            schema: "s".into(),
            table: "t".into(),
            on: On {
                insert: true,
                update: true,
                delete: true,
            },
            changed_columns: Vec::new(),
            key: raw.map(str::to_string),
            keys_sql: ks.map(|(q, _)| q.to_string()),
        },
        key,
        keys_sql: ks.map(|(_, cols)| crate::rule::KeysSql {
            sql: "SELECT ?".into(),
            columns: cols.iter().map(|c| c.to_string()).collect(),
            key_hex: false,
        }),
    }
}

fn simple(segs: Vec<(&str, &str)>) -> KeyTemplate {
    KeyTemplate::Simple(vec![segs
        .into_iter()
        .map(|(lit, col)| {
            if col.is_empty() {
                template::Seg::Lit(lit.into())
            } else {
                template::Seg::Col(col.into())
            }
        })
        .collect()])
}

/// A `Simple` key reads exactly its `Seg::Col` columns — and a table holding bytes is
/// untouched as long as the key stands on safe ones.
#[test]
fn simple_key_reads_its_columns() {
    let l = layout();
    let t = trigger(
        Some(simple(vec![("o-", ""), ("", "code")])),
        Some("o-{{new.code}}"),
        None,
    );
    assert_eq!(key_column_reads(&t, &l), vec![1]);
    assert!(l.key_is_hex(1), "`code` names itself by its hex");
    assert_eq!(l.key_unsafe(1), None, "and is refused by nothing");

    let t = trigger(
        Some(simple(vec![("o-", ""), ("", "id")])),
        Some("o-{{new.id}}"),
        None,
    );
    assert_eq!(key_column_reads(&t, &l), vec![0]);
    assert_eq!(l.key_unsafe(0), None);
    assert!(!l.key_is_hex(0), "`id` is a number, and keys as text");
}

/// How one trigger's keys name a document: hex when every key column is bytes, text when every
/// one of them has a charset, and no answer at all when the two are mixed — a single statement
/// binds the batch's keys one way, and the bytes half of it would name nothing.
#[test]
fn a_routes_keys_are_hex_or_text_never_both() {
    let l = layout();
    // bytes alone
    let t = trigger(
        Some(simple(vec![("o-", ""), ("", "code")])),
        Some("o-{{new.code}}"),
        None,
    );
    assert_eq!(key_hex_of(&t, &l), Ok(Some(true)));
    // text alone
    let t = trigger(
        Some(simple(vec![("o-", ""), ("", "note")])),
        Some("o-{{new.note}}"),
        None,
    );
    assert_eq!(key_hex_of(&t, &l), Ok(Some(false)));
    // a trigger that marks nothing binds nothing either way
    assert_eq!(
        key_hex_of(&trigger(None, None, None), &l),
        Ok(None),
        "a trigger that marks nothing says nothing about its table"
    );
    // the two together: no answer, and the reason names both sides
    let t = trigger(
        Some(simple(vec![("", "code"), ("-", ""), ("", "note")])),
        Some("{{new.code}}-{{new.note}}"),
        None,
    );
    let err = key_hex_of(&t, &l).expect_err("a mixed key has no answer");
    assert!(err.contains("code") && err.contains("note"), "{err}");
    assert!(err.contains("mixes"), "{err}");
    // a `keys_sql` whose `_key` is bytes joins the buffer beside the key's own values, so it
    // decides the trigger's answer too
    let t = trigger(
        Some(simple(vec![("o-", ""), ("", "id")])),
        Some("o-{{new.id}}"),
        None,
    );
    assert_eq!(key_hex_of(&t, &l), Ok(Some(false)));
    let mut t = trigger(
        Some(simple(vec![("o-", ""), ("", "id")])),
        Some("o-{{new.id}}"),
        Some(("SELECT ? AS _key", &["id"])),
    );
    t.keys_sql.as_mut().expect("the keys_sql").key_hex = true;
    let err = key_hex_of(&t, &l).expect_err("text keys beside a bytes `_key`");
    assert!(err.contains("`keys_sql` `_key`"), "{err}");
}

/// A Handlebars key reads what its tags name — through blocks, helpers and `this` paths.
#[test]
fn handlebars_key_reads_the_columns_its_tags_name() {
    let l = layout();
    let raw = "{{#if (eq new.flag 1)}}a{{else}}{{upper this.code}}-{{note}}{{/if}}";
    let t = trigger(
        Some(KeyTemplate::Full(vec!["key7_0".into()])),
        Some(raw),
        None,
    );
    // `flag` is no column of this table, so the read list holds the two that are
    assert_eq!(key_column_reads(&t, &l), vec![1, 2]);
    // the roots are not reads; helper names are (the scan finds names, it does not parse:
    // a column named `upper` and a helper `upper` are refused together, erring towards safe)
    let (names, whole_row) = hb_scan(raw);
    assert!(!names.contains(&"new"));
    assert!(names.contains(&"upper"));
    assert!(
        !whole_row,
        "every tag of this key says which column it reads: `this.code` is the column `code`, \
         reached through the implicit root, not the row handed over whole"
    );
    assert!(names.contains(&"flag"), "the scan is not layout-bound");
    // The templates no list of columns covers are the ones that take a root itself: whatever the
    // rule wrote down, these can render any column of the row.
    assert!(hb_scan("{{json this}}").1, "the row as an object");
    assert!(
        hb_scan("{{#with new}}{{note}}{{/with}}").1,
        "an image in a block"
    );
    assert!(
        hb_scan("i-{{new.id}}\nw-{{json this}}").1,
        "one line names its column, the next takes the row: the key as a whole cannot be judged"
    );
    assert!(!hb_scan("{{new.note}}").1, "a key that names all it reads");
}

/// Literal text, comments and raw-block content name nothing: a table with a binary column
/// keeps a Handlebars key that only spells its name in text.
#[test]
fn handlebars_text_outside_the_tags_is_not_a_read() {
    let l = layout();
    let raw = "code-{{id}} {{!-- keyed on code --}} {{{{raw}}}}code{{{{/raw}}}} {{! code }}";
    let t = trigger(
        Some(KeyTemplate::Full(vec!["key7_0".into()])),
        Some(raw),
        None,
    );
    assert_eq!(key_column_reads(&t, &l), vec![0]);
    assert_eq!(l.key_unsafe(0), None, "the key stands on `id` alone");
}

/// The columns bound to a `keys_sql` are reads, but not keys: the bound value goes to the
/// statement as a parameter of its own kind — as the hex text of its bytes for the bytes of a
/// `binary`-family column, through the `UNHEX(?)` placeholder the route gave the statement — so
/// such a column is never refused and never decides how the keys are named. What the parameter
/// cannot carry at all (a geometry value) is refused by the scan over the reads.
#[test]
fn keys_sql_reads_its_bound_columns() {
    let l = layout();
    let t = trigger(
        None,
        None,
        Some(("SELECT HEX(code) AS _key FROM t WHERE id IN (?)", &["id"])),
    );
    assert_eq!(key_column_reads(&t, &l), vec![0]);
    assert_eq!(l.key_unsafe(0), None);

    let t = trigger(
        None,
        None,
        Some(("SELECT code AS _key WHERE (?)", &["code"])),
    );
    assert_eq!(key_column_reads(&t, &l), vec![1]);
    assert_eq!(key_marked_columns(&t, &l), Vec::<usize>::new());
    assert_eq!(
        l.key_unsafe(1),
        None,
        "a bound `binary` column goes out as hex text"
    );
    assert!(l.key_is_hex(1));

    // a key and a `keys_sql` on one trigger: both reads count, and only the key's own column is
    // a marked one
    let t = trigger(
        Some(simple(vec![("o-", ""), ("", "id")])),
        Some("o-{{new.id}}"),
        Some(("SELECT ? AS _key", &["pic"])),
    );
    let reads = key_column_reads(&t, &l);
    assert!(reads.contains(&0) && reads.contains(&3));
    assert_eq!(key_marked_columns(&t, &l), vec![0]);
    assert!(l.key_unsafe(3).is_some(), "the POINT is the refusal here");
}

/// A trigger keyed on nothing but `changed_columns` pays no key reads: the comparison of
/// two images of the same row cannot name another row's document.
#[test]
fn no_key_no_reads() {
    let l = layout();
    let mut t = trigger(None, None, None);
    t.def.changed_columns = vec!["code".into(), "pic".into()];
    assert!(key_column_reads(&t, &l).is_empty());
}

/// A key that names no column still names a document: the constant the template renders, which
/// is text. Only a trigger with neither a key nor a `keys_sql` says nothing at all — it marks no
/// key, so it must not drag a hex table's answer to `false`.
#[test]
fn a_key_of_literals_is_text() {
    let l = layout();
    // `o-`: a prefix with no column behind it, so the key is the constant "o-"
    let t = trigger(Some(simple(vec![("o-", "")])), Some("o-"), None);
    assert_eq!(
        key_hex_of(&t, &l),
        Ok(Some(false)),
        "a constant key is text, and cannot share a flush with bytes"
    );
    // a Handlebars key with no `{{…}}` in it: the same constant, the same answer
    let t = trigger(
        Some(KeyTemplate::Full(vec!["key7_0".into()])),
        Some("o-fixed"),
        None,
    );
    assert_eq!(key_hex_of(&t, &l), Ok(Some(false)));
    // nothing to mark: no key, no `keys_sql`
    assert_eq!(key_hex_of(&trigger(None, None, None), &l), Ok(None));
    // a template that names a column the table does not have is a constant as far as this table
    // can tell, and text is the safe answer (the missing column is reported by `check_columns`)
    let t = trigger(Some(simple(vec![("", "gone")])), Some("{{new.gone}}"), None);
    assert_eq!(key_hex_of(&t, &l), Ok(Some(false)));
}

/// The cross-trigger half of the [A] refusal: one rule marks one buffer and one flush binds that
/// buffer's `:keys` one way, so the second trigger of a rule cannot name its keys the other way
/// — either from the same table, where this route's own kept triggers answer, or from another
/// table whose route the engine built earlier. A trigger that says nothing contradicts nobody.
#[test]
fn one_rule_never_marks_two_kinds_of_key() {
    let here = "`s`.`t`";
    let empty: HashMap<String, bool> = HashMap::new();
    let kinds: HashMap<String, (bool, String)> = HashMap::new();
    // nothing said yet: whatever the trigger says is accepted
    assert_eq!(
        key_kind_conflict(&empty, &kinds, "r", Some(true), here),
        None
    );
    assert_eq!(
        key_kind_conflict(&empty, &kinds, "r", Some(false), here),
        None
    );
    assert_eq!(key_kind_conflict(&empty, &kinds, "r", None, here), None);

    // this table's own kept trigger already answered: the same answer passes, the other clashes
    let mut on_table = HashMap::new();
    on_table.insert("r".to_string(), true);
    assert_eq!(
        key_kind_conflict(&on_table, &kinds, "r", Some(true), here),
        None
    );
    assert_eq!(
        key_kind_conflict(&on_table, &kinds, "r", Some(false), here),
        Some((true, here.to_string())),
        "the table's own answer, named for the message"
    );
    // another trigger of a DIFFERENT rule says otherwise: none of its business
    assert_eq!(
        key_kind_conflict(&on_table, &kinds, "other", Some(false), here),
        None
    );
    // a trigger that marks nothing takes no side
    assert_eq!(key_kind_conflict(&on_table, &kinds, "r", None, here), None);

    // another table's route, built earlier: its answer, and the table it came from
    let mut kinds = HashMap::new();
    kinds.insert("r".to_string(), (false, "`s`.`other`".to_string()));
    assert_eq!(
        key_kind_conflict(&empty, &kinds, "r", Some(true), here),
        Some((false, "`s`.`other`".to_string()))
    );
    assert_eq!(
        key_kind_conflict(&empty, &kinds, "r", Some(false), here),
        None
    );
    // the table being read now answers before the older table, and both agree here
    assert_eq!(
        key_kind_conflict(&on_table, &kinds, "r2", Some(true), here),
        None
    );
}

/// The load-time pairing (HEX-3): a rule whose triggers name both kinds of key is refused
/// before it can mark anything, and the refusal names every trigger on both sides — the
/// message is fixed by trigger id, so it reads the same whatever order the triggers were
/// written or read in (the route-build refusal, by contrast, refuses the trigger asked last
/// and can name only the table the first answer came from).
#[test]
fn a_rule_mixing_hex_and_text_triggers_is_refused_at_load() {
    let hex = || (1, "`shop`.`items`".to_string(), true);
    let text = || (2, "`shop`.`orders`".to_string(), false);
    for kinds in [vec![hex(), text()], vec![text(), hex()]] {
        let why = key_kind_clash(&kinds).expect("hex beside text");
        assert!(why.contains("trigger 1 (`shop`.`items`)"), "{why}");
        assert!(why.contains("trigger 2 (`shop`.`orders`)"), "{why}");
        assert!(
            why.contains("hex text of bytes") && why.contains("text some charset decodes"),
            "the message does not name the two kinds: {why}"
        );
    }
    // one trigger first, the other first: the very same words
    assert_eq!(
        key_kind_clash(&[(1, "`s`.`a`".into(), true), (2, "`s`.`b`".into(), false)]),
        key_kind_clash(&[(2, "`s`.`b`".into(), false), (1, "`s`.`a`".into(), true)]),
        "the refusal must not depend on the order the triggers were read in"
    );
    // one kind alone loads; nothing said, nothing refused
    assert_eq!(
        key_kind_clash(&[(1, "`s`.`a`".into(), true), (2, "`s`.`b`".into(), true)]),
        None
    );
    assert_eq!(key_kind_clash(&[(1, "`s`.`a`".into(), false)]), None);
    assert_eq!(
        key_kind_clash(&[]),
        None,
        "no trigger answered: nothing to refuse"
    );
    // every trigger on both sides is named, ordered by id whatever the input order
    let why = key_kind_clash(&[
        (9, "`s`.`c`".into(), false),
        (3, "`s`.`b`".into(), true),
        (1, "`s`.`a`".into(), true),
    ])
    .expect("two hex, one text");
    assert!(
        why.contains("trigger 1 (`s`.`a`), trigger 3 (`s`.`b`)"),
        "the hex side is not complete or not ordered: {why}"
    );
    assert!(why.contains("trigger 9 (`s`.`c`)"), "{why}");
}
