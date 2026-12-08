//! A row image the server left short, from the row path's side.
//!
//! The engine used to ask the server's version which images were short and refuse the triggers that
//! would read them — before a row was ever seen, for the whole run, on the strength of a version
//! string. That answer is now the event's: [`ImageMap`] says what an image holds, and these tests
//! say what the row path does with that. Three cases, per trigger:
//!
//! * a full image marks what it always marked, generated columns included;
//! * a short image whose gap is exactly the table's generated columns marks the same keys with the
//!   row's own values — including the columns that stand behind the gap, which a positional read
//!   handed back shifted or not at all;
//! * a short image a trigger cannot be satisfied from marks NOTHING for that row — no key, no
//!   `keys_sql` lookup, no delete — and says why once on the rule, the way a key whose bytes no
//!   charset can read does (see `engine_lossy_key_tests`). Never a key that names no row, whose
//!   DELETE could remove another row's document.
//!
//! The e2e suite holds the server side of this (`virtual_generated_column_between_real_columns` and
//! its two companions); these pin the row path's three answers per key form without a server.

use super::test_images::TestImages;
use super::*;
use crate::model::{On, RawRule, TriggerDef};
use crate::rows::{col_kind, Charset, GenCols};
use mysql_async::binlog::row::BinlogRow;
use mysql_async::binlog::value::BinlogValue;
use mysql_async::consts::ColumnType;
use mysql_async::{Column, Value as My};

const RULE: &str = "parts_sync";

/// `shop`.`parts`: `id`, `gadget`, `bolt`, `widget`, of which `bolt` is the generated one — the
/// column a server that runs short leaves out of its UPDATE and DELETE images. Every column is
/// plain, so a value reads back as the number it was given.
fn layout() -> Arc<Layout> {
    let cols = ["id", "gadget", "bolt", "widget"];
    Arc::new(
        Layout::with_charsets(
            cols.iter().map(|s| s.to_string()).collect(),
            cols.iter().map(|_| col_kind("int", "int")).collect(),
            vec![Charset::Utf8; cols.len()],
            cols.iter().map(|_| "int".to_string()).collect(),
        )
        .with_generated(Some(Arc::new(GenCols {
            first: "bolt".into(),
            names: vec!["bolt".into()],
        }))),
    )
}

/// One image: the values it carries and the names the reader gave them (`@<ordinal>` for a server
/// that logs no column names, the real names for one that logs them).
fn image(names: &[&str], vals: &[i64]) -> Option<BinlogRow> {
    Some(BinlogRow::new(
        vals.iter()
            .map(|v| Some(BinlogValue::Value(My::Int(*v))))
            .collect(),
        names
            .iter()
            .map(|n| Column::new(ColumnType::MYSQL_TYPE_LONGLONG).with_name(n.as_bytes()))
            .collect(),
    ))
}

/// The four columns of a row, complete: `id` 7, `gadget` 1, the generated `bolt` 5, `widget` 99.
fn whole() -> Option<BinlogRow> {
    image(&["@0", "@1", "@2", "@3"], &[7, 1, 5, 99])
}

/// The same row as a server that runs short writes it: `bolt` is gone and the values after it moved
/// up a place, so the image's third value is `widget`'s.
fn short() -> Option<BinlogRow> {
    image(&["@0", "@1", "@3"], &[7, 1, 99])
}

/// The same row with two columns gone: a gap nobody may account for.
fn other_gap() -> Option<BinlogRow> {
    image(&["@0", "@1", "@2"], &[7, 1, 5])
}

/// A trigger as `compile_trigger` leaves it: the compiled key beside the raw source the Handlebars
/// scan reads, and the bound columns of a `keys_sql`.
fn trigger(
    key: Option<KeyTemplate>,
    raw: Option<&str>,
    ks: Option<(&str, &[&str])>,
    changed: &[&str],
) -> crate::rule::Trigger {
    crate::rule::Trigger {
        def: TriggerDef {
            id: 7,
            rule: RULE.into(),
            schema: "shop".into(),
            table: "parts".into(),
            on: On {
                insert: true,
                update: true,
                delete: true,
            },
            changed_columns: changed.iter().map(|c| c.to_string()).collect(),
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

/// One Simple key line: each pair is its literal followed by the column it labels, so
/// `simple(vec![("id-", "id"), ("|bolt-", "bolt")])` is the key `id-<id>|bolt-<bolt>`. A pair with
/// an empty column contributes its literal alone, and an empty literal contributes nothing.
fn simple(segs: Vec<(&str, &str)>) -> KeyTemplate {
    let mut line = Vec::new();
    for (lit, col) in segs {
        if !lit.is_empty() {
            line.push(template::Seg::Lit(lit.into()));
        }
        if !col.is_empty() {
            line.push(template::Seg::Col(col.into()));
        }
    }
    KeyTemplate::Simple(vec![line])
}

/// The templates the Full tests key on: one names the column behind the gap, one reaches for the
/// row itself.
const BY_WIDGET: &str = "w_{{new.widget}}";
const WHOLE_ROW: &str = "{{#each this}}{{this}};{{/each}}";

fn rule(
    key: Option<KeyTemplate>,
    raw: Option<&str>,
    ks: Option<(&str, &[&str])>,
    changed: &[&str],
) -> Arc<Rule> {
    let mut templates = template::Templates::default();
    if matches!(key, Some(KeyTemplate::Full(_))) {
        templates
            .add("by_widget", BY_WIDGET, &["row", "old", "new"])
            .expect("compiles");
        templates
            .add("whole_row", WHOLE_ROW, &["row", "old", "new"])
            .expect("compiles");
    }
    let def = RuleDef::placeholder(&RawRule {
        name: RULE.into(),
        enabled: true,
        ..Default::default()
    });
    Arc::new(Rule {
        def,
        fingerprint: String::new(),
        templates,
        selects: Vec::new(),
        triggers: vec![trigger(key, raw, ks, changed)],
        target: None,
        error: None,
        trigger_error: None,
    })
}

fn state(rule: &Arc<Rule>) -> RuleState {
    RuleState {
        rule: rule.clone(),
        incarnation: 1,
        buffer: Buffer::default(),
        pending_cached: 0,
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
    }
}

/// One rule's worth of what `on_rows` borrows to build a row's keys — driven through `on_rows`
/// itself, so the map the event decides, the read lists the route builds and the report the row path
/// leaves behind (`last_error`, the warn-once set) are the ones the engine writes.
struct Short {
    w: Watched,
    marks: HashMap<String, Marks>,
    rules: BTreeMap<String, RuleState>,
    scratch: KeyScratch,
    render_warnings: u64,
    invalid_keys: u64,
    invalid: Vec<(String, u64, String)>,
    lossy: Vec<(String, u64, String)>,
    lossy_refusals: HashSet<(String, u64)>,
    short: Vec<(String, u64, String)>,
    /// The (rule, trigger) pairs a short image has been reported for: warn-once, the guard's own
    /// ledger.
    reported: HashSet<(String, u64)>,
}

impl Short {
    fn at(
        key: Option<KeyTemplate>,
        raw: Option<&str>,
        ks: Option<(&str, &[&str])>,
        changed: &[&str],
    ) -> Short {
        let layout = layout();
        let any_full = matches!(key, Some(KeyTemplate::Full(_)));
        let rule = rule(key, raw, ks, changed);
        let mut rules = BTreeMap::new();
        rules.insert(RULE.to_string(), state(&rule));
        let triggers = vec![(RULE.to_string(), rule, 0)];
        let any_on = Engine::watched_kinds(&triggers);
        // The same lists `route` builds: what each trigger takes from an image.
        let reads = Engine::reads_for(&layout, &triggers);
        Short {
            w: Watched {
                layout,
                table: "shop.parts".into(),
                triggers,
                any_full,
                any_on,
                key_hexes: Vec::new(),
                hex_keys_sql: Vec::new(),
                reads,
            },
            marks: HashMap::new(),
            rules,
            scratch: KeyScratch::default(),
            render_warnings: 0,
            invalid_keys: 0,
            invalid: Vec::new(),
            lossy: Vec::new(),
            lossy_refusals: HashSet::new(),
            short: Vec::new(),
            reported: HashSet::new(),
        }
    }

    /// One rows event, exactly as the rows arm of `on_item` hands it: the decoded rows beside the
    /// table ordinal of every value each image carries. The `@<ordinal>` names these tests build an
    /// image with list exactly the columns the event's own present-columns bitmap would set, so
    /// [`TestImages`] reads the image's shape off them and a test still says what an image holds by
    /// naming its columns (lazyview #612).
    fn rows(&mut self, kind: RowsKind, rows: Vec<(Option<BinlogRow>, Option<BinlogRow>)>) {
        let width = self.w.layout.len();
        let Self {
            w,
            marks,
            rules,
            scratch,
            render_warnings,
            invalid_keys,
            invalid,
            lossy,
            lossy_refusals,
            short,
            reported,
        } = self;
        Engine::on_rows(
            w,
            kind,
            || Ok(TestImages::of_event(rows, width)),
            &mut RowCtx {
                marks,
                rules,
                scratch,
                render_warnings,
                invalid_keys,
                invalid,
                lossy,
                lossy_refusals,
                short,
                short_refusals: reported,
            },
        )
        .expect("the rows decode");
    }

    /// The keys the rule marked, as a flush would render them.
    fn keys(&self) -> Vec<String> {
        match self.marks.get(RULE) {
            Some(m) => self.rules[RULE].buffer.keys.render(m.ids.as_map()).to_vec(),
            None => Vec::new(),
        }
    }

    /// The rows a flush would count: a row the short image refused never reaches it, so a refused
    /// row leaves the rule without marks at all.
    fn rows_marked(&self) -> u64 {
        self.marks.get(RULE).map_or(0, |m| m.rows)
    }

    /// The `keys_sql` queries a flush would run.
    fn queries(&self) -> usize {
        self.marks.get(RULE).map_or(0, |m| m.queries.len())
    }

    /// What the rule reports on `/status`: the sentence the row path left, and whether it is still
    /// waiting to be written.
    fn report(&self) -> (Option<String>, bool) {
        self.rules
            .get(RULE)
            .map(|s| (s.last_error.clone().map(|(m, _)| m), s.dirty))
            .unwrap_or((None, false))
    }
}

/// The case the complete servers write, and every INSERT is: an image that holds the generated
/// column is read for all of it, with the pairing asked nothing at all.
#[test]
fn a_complete_image_marks_what_it_always_marked() {
    let mut h = Short::at(
        Some(simple(vec![("id-", "id"), ("|widget-", "widget")])),
        None,
        None,
        &[],
    );
    h.rows(RowsKind::Update, vec![(whole(), whole())]);
    assert_eq!(
        h.keys(),
        vec!["id-7|widget-99".to_string()],
        "`widget` is read from the fourth place of an image that has four values, and the \
         generated column beside it costs the read nothing"
    );
    assert_eq!(h.rows_marked(), 1);
    assert_eq!(h.report().0, None);
}

/// A short image whose gap is exactly the generated column: the columns it holds are the row's own,
/// including `widget`, which stands behind the gap and whose value a positional read could not reach
/// at all (its index is past the end of an image with one value less).
#[test]
fn a_short_image_marks_the_keys_of_the_columns_it_carries() {
    let mut h = Short::at(
        Some(simple(vec![("id-", "id"), ("|widget-", "widget")])),
        None,
        None,
        &[],
    );
    h.rows(RowsKind::Update, vec![(short(), short())]);
    assert_eq!(
        h.keys(),
        vec!["id-7|widget-99".to_string()],
        "99 is `widget`'s own value: paired, it is read from the image's third place, where the \
         server put it"
    );
    assert_eq!(
        h.rows_marked(),
        1,
        "the row is a row the engine can describe"
    );
    assert_eq!(h.report().0, None, "nothing to report about a readable row");
}

/// The same row, the same trigger, the complete image: the identical key. What the short image
/// reaches is what the full one always reached — one answer for both worlds, which is the point.
#[test]
fn a_short_image_and_a_full_one_agree() {
    let mut full = Short::at(
        Some(simple(vec![("id-", "id"), ("|widget-", "widget")])),
        None,
        None,
        &[],
    );
    full.rows(RowsKind::Update, vec![(whole(), whole())]);
    let mut h = Short::at(
        Some(simple(vec![("id-", "id"), ("|widget-", "widget")])),
        None,
        None,
        &[],
    );
    h.rows(RowsKind::Update, vec![(short(), short())]);
    assert_eq!(full.keys(), h.keys(), "one key, both worlds");
}

/// The trigger that reads the column the image left out marks nothing: its key would name a value
/// the row never had for that column, and its DELETE could remove another row's document. The reason
/// is the rule's, once, and the row is dropped before it is counted.
#[test]
fn a_short_image_refuses_a_key_on_the_column_it_left_out() {
    let mut h = Short::at(
        Some(simple(vec![("id-", "id"), ("|bolt-", "bolt")])),
        None,
        Some(("SELECT _key FROM t WHERE bolt = ?", &["bolt"])),
        &[],
    );
    h.rows(
        RowsKind::Update,
        vec![(short(), short()), (short(), short()), (short(), short())],
    );
    assert!(h.keys().is_empty(), "no key from a column it cannot read");
    assert_eq!(h.queries(), 0, "and no bound lookup either");
    assert_eq!(h.rows_marked(), 0, "the row is not counted as marked");
    let (msg, dirty) = h.report();
    let msg = msg.expect("the rule carries why");
    assert!(msg.contains("shop.parts"), "{msg}");
    assert!(msg.contains("reads `bolt`"), "{msg}");
    assert!(
        msg.contains("came up short"),
        "the rule says what the images did: {msg}"
    );
    assert!(
        msg.contains("generated column `bolt`"),
        "and names the column they leave out: {msg}"
    );
    assert!(dirty, "the reason is waiting to be written to /status");
    assert_eq!(
        h.reported.len(),
        1,
        "three rows of one trigger are reported once, the way an unreadable key's bytes are"
    );
}

/// The same trigger on a complete image is not refused at all: nothing is decided before the event,
/// so the very rule that was refused above marks here.
#[test]
fn the_same_key_is_read_when_the_image_carries_the_column() {
    let mut h = Short::at(
        Some(simple(vec![("id-", "id"), ("|bolt-", "bolt")])),
        None,
        None,
        &[],
    );
    h.rows(RowsKind::Update, vec![(whole(), whole())]);
    assert_eq!(h.keys(), vec!["id-7|bolt-5".to_string()]);
    assert_eq!(h.report().0, None);
}

/// A Handlebars key that hands the row itself to a helper or a block can read columns the rule never
/// named, so an image that is missing one cannot be judged for it column by column: the row is
/// refused for that trigger.
#[test]
fn a_short_image_refuses_a_key_that_renders_the_whole_row() {
    let mut h = Short::at(
        Some(KeyTemplate::Full(vec!["whole_row".into()])),
        Some(WHOLE_ROW),
        None,
        &[],
    );
    h.rows(RowsKind::Update, vec![(short(), short())]);
    assert!(h.keys().is_empty(), "a row it cannot render marks nothing");
    let (msg, _) = h.report();
    let msg = msg.expect("the rule carries why");
    assert!(msg.contains("renders the whole row"), "{msg}");
}

/// A Handlebars key that names the columns it reads is judged by those names: `{{new.widget}}` reads
/// the column behind the gap, which the short image does hold, so the key is built.
#[test]
fn a_short_image_reads_a_key_that_names_the_columns_it_uses() {
    let mut h = Short::at(
        Some(KeyTemplate::Full(vec!["by_widget".into()])),
        Some(BY_WIDGET),
        None,
        &[],
    );
    h.rows(RowsKind::Update, vec![(short(), short())]);
    assert_eq!(
        h.keys(),
        vec!["w_99".to_string()],
        "the template names `widget`, the image carries it, and its value is the row's own"
    );
    assert_eq!(h.report().0, None);
}

/// A short image whose gap is not the table's generated columns is `Blind`: nothing says which
/// columns its values are, so no read of it is safe and the row is refused for the trigger — here
/// one whose every read the image does carry by position, which is exactly the reading that must not
/// happen.
#[test]
fn a_short_image_of_another_gap_marks_nothing() {
    let mut h = Short::at(
        Some(simple(vec![("id-", "id"), ("|gadget-", "gadget")])),
        None,
        None,
        &[],
    );
    h.rows(RowsKind::Update, vec![(other_gap(), other_gap())]);
    assert!(h.keys().is_empty());
    assert_eq!(h.rows_marked(), 0);
    let (msg, _) = h.report();
    let msg = msg.expect("the rule carries why");
    assert!(
        msg.contains("reads `id`"),
        "a blind image gives no column at all, so the first read is the one named: {msg}"
    );
}

/// `changed_columns` reads both images of the row, so it counts as a read: a trigger that compares
/// the column the image left out has its row refused, and one that compares a column the image holds
/// goes about its business.
#[test]
fn changed_columns_are_reads_too() {
    // `widget` stands behind the gap and the short image holds it: compared, and marked.
    let mut h = Short::at(None, None, None, &["widget"]);
    h.rows(
        RowsKind::Update,
        vec![(short(), image(&["@0", "@1", "@3"], &[7, 1, 100]))],
    );
    assert_eq!(h.rows_marked(), 1, "the column it compares moved");
    let mut h = Short::at(None, None, None, &["widget"]);
    h.rows(RowsKind::Update, vec![(short(), short())]);
    assert_eq!(h.rows_marked(), 0, "the column it compares did not move");

    // `bolt` is the column the image left out: the row cannot be judged, so it marks nothing.
    let mut h = Short::at(None, None, None, &["bolt"]);
    h.rows(RowsKind::Update, vec![(short(), short())]);
    assert_eq!(h.rows_marked(), 0);
    let (msg, _) = h.report();
    assert!(
        msg.expect("the rule carries why").contains("reads `bolt`"),
        "a comparison of a column the image does not hold is a read of it"
    );
}

/// An INSERT image is complete on every server (there is no before-image to leave columns out of),
/// and the row path reads it as it always did: the generated column included, the pairing asked
/// nothing.
#[test]
fn an_insert_image_is_read_whole() {
    let mut h = Short::at(Some(simple(vec![("bolt-", "bolt")])), None, None, &[]);
    h.rows(RowsKind::Insert, vec![(None, whole())]);
    assert_eq!(h.keys(), vec!["bolt-5".to_string()]);
}

/// The other kind of short image: one whose gap is NOT the table's generated columns — a
/// `binlog_row_image=MINIMAL` subset, a partial update's changed columns, a table map that no longer
/// matches the layout. Such an image says nothing about which of its values belongs to which column,
/// so no column of it is read as a named one and the row is refused; and the sentence the rule
/// carries says exactly that, instead of blaming a generated column it was never told about.
#[test]
fn an_unaccountable_short_image_refuses_its_row() {
    let mut h = Short::at(Some(simple(vec![("id-", "id")])), None, None, &[]);
    // `gadget` is gone as well as `bolt`: the gap holds a plain column, so the image is not the
    // generated columns' story and nothing in it can be paired.
    let gap = || image(&["@0", "@2", "@3"], &[7, 5, 99]);
    h.rows(RowsKind::Update, vec![(gap(), gap())]);
    assert!(
        h.keys().is_empty(),
        "an image nobody can account for marks nothing, not even a key on the column it surely holds"
    );
    assert_eq!(
        h.rows_marked(),
        0,
        "the row is dropped before it is counted"
    );
    let (msg, _) = h.report();
    let msg = msg.expect("the rule carries why");
    println!("unaccountable refusal: {msg}");
    assert!(msg.contains("came up short"), "{msg}");
    assert!(
        msg.contains("their own bitmap leaves out columns other than"),
        "the refusal must say the event's bitmap is what cannot be accounted for, and must not \
         name a column for an image that is not about one: {msg}"
    );
    assert!(
        !msg.contains("generated column `"),
        "the refusal names a generated column for an image that is not about one: {msg}"
    );
}

/// A `keys_sql` lookup is a read too: the row whose image cannot give the bound column goes, so the
/// statement is never asked with a value the row never had — and the same refusal covers it.
#[test]
fn a_short_image_refuses_the_keys_sql_lookup_of_a_column_it_left_out() {
    let mut h = Short::at(
        Some(simple(vec![("id-", "id")])),
        None,
        Some((
            "SELECT doc FROM t WHERE id = ? AND slug = ?",
            &["id", "bolt"],
        )),
        &[],
    );
    h.rows(RowsKind::Update, vec![(short(), short())]);
    assert_eq!(h.queries(), 0, "no lookup goes out on a value nobody read");
    assert!(h.keys().is_empty(), "the row marks nothing");
    let (msg, _) = h.report();
    assert!(
        msg.expect("the rule carries why").contains("reads `bolt`"),
        "a bound column is a read of it"
    );
}
