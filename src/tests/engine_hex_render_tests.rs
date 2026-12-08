//! One column, one spelling (HEX-2, the follow-up of #250): the bytes of a `binary`-family
//! column name themselves by the uppercase hex text of SQL's `HEX()` everywhere they reach a
//! text — the key the engine marks, the `keys_sql` parameter it binds, the row object a Full
//! key renders and the context a template reads. Before it the row image rendered them through
//! `String::from_utf8_lossy` while the key rendered hex: one column, two spellings, and two
//! rows that differed only in bytes no charset reads were the same document.
//!
//! [`Layout::key_is_hex`] is the single predicate, asked once per column by all of them; the
//! e2e `binary_columns_render_hex_in_documents` holds the same line against a real server.

use super::test_images::TestRows;
use super::*;
use crate::model::{On, RawRule, TriggerDef};
use crate::rows::{col_kind, Charset};
use mysql_async::binlog::row::BinlogRow;
use mysql_async::binlog::value::BinlogValue;
use mysql_async::Value as My;
use serde_json::Value;

const RULE: &str = "items_sync";

/// `shop`.`items`: `id` INT (no charset), `code` VARBINARY in `code_charset` (the `Unknown`
/// spelling is a server that reports the binary family's charset as NULL), `note` VARCHAR in
/// utf8mb4.
fn layout(code_charset: Charset) -> Arc<Layout> {
    Arc::new(Layout::with_charsets(
        vec!["id".into(), "code".into(), "note".into()],
        vec![
            col_kind("int", "int"),
            col_kind("varbinary", "varbinary"),
            col_kind("varchar", "varchar"),
        ],
        vec![Charset::Unknown, code_charset, Charset::Utf8],
        vec!["int".into(), "varbinary".into(), "varchar".into()],
    ))
}

fn row() -> Option<BinlogRow> {
    let v = |x: My| Some(BinlogValue::Value(x));
    Some(BinlogRow::new(
        vec![
            v(My::Int(7)),
            v(My::Bytes(vec![0x00, 0xFF])),
            v(My::Bytes("café".as_bytes().to_vec())),
        ],
        Arc::new([]),
    ))
}

/// A trigger as `compile_trigger` leaves it.
fn trigger(
    key: Option<KeyTemplate>,
    raw: Option<&str>,
    ks: Option<(&str, &[&str])>,
) -> crate::rule::Trigger {
    crate::rule::Trigger {
        def: TriggerDef {
            id: 7,
            rule: RULE.into(),
            schema: "shop".into(),
            table: "items".into(),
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

fn rule(key: Option<KeyTemplate>, raw: Option<&str>, ks: Option<(&str, &[&str])>) -> Arc<Rule> {
    let mut templates = template::Templates::default();
    if matches!(key, Some(KeyTemplate::Full(_))) {
        templates
            .add(
                "whole",
                "{{json this}}",
                &["row", "old", "new", "op", "table"],
            )
            .expect("compiles");
        templates
            .add("code", "c-{{row.code}}", &["row", "old", "new"])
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
        triggers: vec![trigger(key, raw, ks)],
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

/// One rule's worth of what `on_rows` borrows to build a row's keys, driven through `on_rows`
/// itself (the harness of the lossy-key tests, with the layout's charsets as its subject).
struct Drive {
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
    short_refusals: HashSet<(String, u64)>,
}

impl Drive {
    fn at(
        layout: Arc<Layout>,
        key: Option<KeyTemplate>,
        raw: Option<&str>,
        ks: Option<(&str, &[&str])>,
    ) -> Drive {
        let any_full = matches!(key, Some(KeyTemplate::Full(_)));
        let rule = rule(key, raw, ks);
        let mut rules = BTreeMap::new();
        rules.insert(RULE.to_string(), state(&rule));
        let triggers = vec![(RULE.to_string(), rule, 0)];
        let any_on = Engine::watched_kinds(&triggers);
        let reads = Engine::reads_for(&layout, &triggers);
        Drive {
            w: Watched {
                layout,
                table: "shop.items".into(),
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
            short_refusals: HashSet::new(),
        }
    }

    fn insert(&mut self) {
        let tr = TestRows::for_watched(&self.w);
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
            short_refusals,
        } = self;
        Engine::on_rows(
            w,
            RowsKind::Insert,
            || Ok(tr.full(vec![(None, row())])),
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
                short_refusals,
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

    /// The parameters of the `keys_sql` queries a flush would run, in order.
    fn params(&self) -> Vec<Value> {
        self.marks
            .get(RULE)
            .map(|m| {
                m.queries
                    .values()
                    .flat_map(|q| q.params.iter().cloned())
                    .collect()
            })
            .unwrap_or_default()
    }
}

/// The key half, which #250 already spelled this way and the image half now agrees with:
/// a Simple key over the binary column is the hex text of its bytes, whatever the route's
/// own `key_hexes` says (the answer is the column's, asked of the layout once).
#[test]
fn a_simple_key_of_the_binary_column_marks_its_hex() {
    for charset in [Charset::Binary, Charset::Unknown] {
        let mut d = Drive::at(
            layout(charset),
            Some(simple(vec![("k-", ""), ("", "code")])),
            Some("k-{{new.code}}"),
            None,
        );
        d.insert();
        assert_eq!(
            d.keys(),
            vec!["k-00FF".to_string()],
            "{charset:?}: the key names the bytes by their hex"
        );
        assert!(d.lossy.is_empty(), "the hex was called the decoder's");
    }
    // and a text column keeps its own text: the answer is per column, not per row
    let mut d = Drive::at(
        layout(Charset::Binary),
        Some(simple(vec![("n-", ""), ("", "note")])),
        Some("n-{{new.note}}"),
        None,
    );
    d.insert();
    assert_eq!(d.keys(), vec!["n-café".to_string()]);
}

/// The half HEX-2 added: the object a Full key renders, which is also the `row`/`old`/`new`
/// of a template's context, holds the column's hex — the same text its key carries. Before it
/// this rendering was lossy UTF-8, so a document written from the row could not be read back
/// as the row, and under an unknown charset two rows could collapse to the same characters.
#[test]
fn a_full_key_context_holds_the_hex_text_too() {
    for charset in [Charset::Binary, Charset::Unknown] {
        let mut d = Drive::at(
            layout(charset),
            Some(KeyTemplate::Full(vec!["whole".into()])),
            Some("{{json this}}"),
            None,
        );
        d.insert();
        let keys = d.keys();
        assert_eq!(keys.len(), 1, "the key was not rendered: {keys:?}");
        assert!(
            keys[0].contains(r#""code":"00FF""#),
            "{charset:?}: the context does not hold the hex: {}",
            keys[0]
        );
        assert!(
            !keys[0].contains(char::REPLACEMENT_CHARACTER),
            "{charset:?}: the context still renders the bytes lossily: {}",
            keys[0]
        );
        assert!(d.lossy.is_empty(), "the hex was called the decoder's");
    }
    // a Full key naming the column directly renders the same text
    let mut d = Drive::at(
        layout(Charset::Binary),
        Some(KeyTemplate::Full(vec!["code".into()])),
        Some("c-{{row.code}}"),
        None,
    );
    d.insert();
    assert_eq!(d.keys(), vec!["c-00FF".to_string()]);
}

/// The bound half agrees as well: the `keys_sql` parameter of a binary column goes out as
/// the same hex text (the route binds it back through `UNHEX(?)`), and a text parameter is
/// the text it always was.
#[test]
fn a_keys_sql_param_of_the_binary_column_is_its_hex() {
    let mut d = Drive::at(
        layout(Charset::Binary),
        None,
        None,
        Some(("SELECT _key FROM t WHERE code IN (?)", &["code", "note"])),
    );
    d.insert();
    assert_eq!(
        d.params(),
        vec![Value::from("00FF"), Value::from("café")],
        "one column, one spelling: the parameter is what the key says"
    );
}
