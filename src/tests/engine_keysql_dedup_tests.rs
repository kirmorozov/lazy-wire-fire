//! One lookup for identical SQL and values, however many triggers marked the row.

use super::test_images::TestRows;
use super::*;
use crate::model::{On, RawRule, TriggerDef};
use crate::rows::{col_kind, Charset};
use mysql_async::binlog::row::BinlogRow;
use mysql_async::binlog::value::BinlogValue;
use mysql_async::Value as My;

const RULE: &str = "orders_sync";
const TABLES: [&str; 5] = [
    "value_one",
    "value_two",
    "value_three",
    "value_four",
    "value_five",
];
const RAW_SQL: &str = "SELECT :new.entity_id AS _key UNION SELECT :new.entity_id AS _key";
const COMPILED_SQL: &str = "SELECT ? AS _key UNION SELECT ? AS _key";

fn layout() -> Arc<Layout> {
    Arc::new(Layout::with_charsets(
        vec!["entity_id".into(), "note".into()],
        vec![col_kind("int", "int"), col_kind("varchar", "varchar")],
        vec![Charset::Unknown, Charset::Utf8],
        vec!["int".into(), "varchar".into()],
    ))
}

fn trigger(id: u64, table: &str) -> crate::rule::Trigger {
    crate::rule::Trigger {
        def: TriggerDef {
            id,
            rule: RULE.into(),
            schema: "shop".into(),
            table: table.into(),
            on: On {
                insert: false,
                update: true,
                delete: false,
            },
            changed_columns: Vec::new(),
            key: None,
            keys_sql: Some(RAW_SQL.into()),
        },
        key: None,
        keys_sql: Some(crate::rule::KeysSql {
            sql: COMPILED_SQL.into(),
            columns: vec!["entity_id".into(), "entity_id".into()],
            key_hex: false,
        }),
    }
}

fn rule() -> Arc<Rule> {
    let def = RuleDef::placeholder(&RawRule {
        name: RULE.into(),
        enabled: true,
        ..Default::default()
    });
    Arc::new(Rule {
        def,
        fingerprint: String::new(),
        templates: template::Templates::default(),
        selects: Vec::new(),
        triggers: TABLES
            .iter()
            .enumerate()
            .map(|(i, table)| trigger(i as u64 + 1, table))
            .collect(),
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

fn image(id: i64, note: &str) -> Option<BinlogRow> {
    Some(BinlogRow::new(
        vec![
            Some(BinlogValue::Value(My::Int(id))),
            Some(BinlogValue::Value(My::Bytes(note.as_bytes().to_vec()))),
        ],
        Arc::new([]),
    ))
}

struct Drive {
    rule: Arc<Rule>,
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
    fn new() -> Self {
        let rule = rule();
        let mut rules = BTreeMap::new();
        rules.insert(RULE.to_string(), state(&rule));
        Self {
            rule,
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

    fn update(&mut self, table: usize, rows: Vec<(Option<BinlogRow>, Option<BinlogRow>)>) {
        let rule = self.rule.clone();
        let triggers = vec![(RULE.to_string(), rule, table)];
        let layout = layout();
        let w = Watched {
            layout: layout.clone(),
            table: format!("shop.{}", TABLES[table]),
            triggers: triggers.clone(),
            any_full: false,
            any_on: Engine::watched_kinds(&triggers),
            key_hexes: Vec::new(),
            hex_keys_sql: Vec::new(),
            reads: Engine::reads_for(&layout, &triggers),
        };
        let tr = TestRows::for_watched(&w);
        let Self {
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
            ..
        } = self;
        Engine::on_rows(
            &w,
            RowsKind::Update,
            || Ok(tr.full(rows)),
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

    fn query_count(&self) -> usize {
        self.marks.get(RULE).map_or(0, |m| m.queries.len())
    }

    fn flush_queries(&mut self) -> Vec<(String, KeyQuery)> {
        let marks = self.marks.remove(RULE).expect("the transaction marks");
        let position = Position {
            file: "binlog.000001".into(),
            pos: 1,
        };
        let state = self.rules.get_mut(RULE).expect("the rule state");
        for (id, query) in marks.queries {
            state.buffer.add_query(id, query, &position);
        }
        assert!(state.buffer.core.begin());
        let taken = state
            .buffer
            .core
            .take(usize::MAX, usize::MAX)
            .expect("the pending lookup items");
        state.buffer.take_query_payloads(taken.items)
    }
}

fn populated_drive() -> Drive {
    let mut drive = Drive::new();
    for table in 0..TABLES.len() {
        let rows = (1..=3)
            .map(|id| (image(id, "before"), image(id, "after")))
            .collect();
        drive.update(table, rows);
    }
    drive
}

#[test]
fn identical_lookups_reach_one_flush_across_triggers() {
    let drive = populated_drive();
    eprintln!(
        "keys_sql statements entering one flush: {}",
        drive.query_count()
    );
    assert_eq!(
        drive.query_count(),
        3,
        "the same SQL and values from five triggers must share one lookup per value"
    );
}

#[tokio::test]
async fn identical_lookups_execute_once_per_flush() {
    let Some(dsn) = crate::test_dsn::dsn_or_skip("the keys_sql execution count") else {
        return;
    };

    let mut drive = populated_drive();
    let queries = drive.flush_queries();
    let pool = Pool::new(dsn.as_str());
    let env = Env::new(pool.clone(), pool, Flavor::MySql, Duration::ZERO, 1);
    action::resolve_keys(&env, queries.iter().map(|(_, query)| query))
        .await
        .expect("the lookups answer");
    eprintln!(
        "keys_sql statements executed in one flush: {}",
        env.key_sql_executions()
    );
    assert_eq!(
        env.key_sql_executions(),
        3,
        "one statement per distinct SQL and values, across every trigger"
    );
}

#[test]
fn different_sql_and_values_remain_separate() {
    let origin = Position {
        file: "binlog.000001".into(),
        pos: 1,
    };
    let make = |trigger: u64, sql: &str, value: i64| KeyQuery {
        trigger,
        additional_triggers: Vec::new(),
        sql: sql.into(),
        params: vec![Value::from(value), Value::from(value)],
    };
    let first = make(1, COMPILED_SQL, 1);
    let same = make(2, COMPILED_SQL, 1);
    let different_value = make(3, COMPILED_SQL, 2);
    let different_sql = make(4, "SELECT ? AS _key", 1);
    let mut buffer = Buffer::default();
    for query in [first, same, different_value, different_sql] {
        buffer.add_query(query.id(), query, &origin);
    }
    assert_eq!(buffer.queries.len(), 3);
    assert_eq!(buffer.core.pending_len(), 3);
    assert_eq!(buffer.core.pinned(), Some(&origin));
    assert!(buffer
        .queries
        .values()
        .any(|query| query.trigger == 1 && query.additional_triggers == vec![2]));
}

#[tokio::test]
async fn merged_lookup_failure_names_every_trigger() {
    let Some(dsn) = crate::test_dsn::dsn_or_skip("the merged keys_sql failure") else {
        return;
    };
    let pool = Pool::new(dsn.as_str());
    let env = Env::new(pool.clone(), pool, Flavor::MySql, Duration::ZERO, 1);
    let query = KeyQuery {
        trigger: 2,
        additional_triggers: vec![4, 7],
        sql: "SELECT * FROM missing_keysql_table".into(),
        params: Vec::new(),
    };
    let error = action::resolve_keys(&env, [&query])
        .await
        .expect_err("the missing table fails");
    let message = format!("{error:#}");
    assert!(
        message.contains("triggers 2, 4, 7 keys_sql"),
        "the error must name every contributor: {message}"
    );
}
