//! The executable identity of a key lookup and the trigger ids retained for diagnostics.

use super::KeyQuery;
use crate::alloc_measure;
use serde_json::{json, Value};

/// The deep-clone form used as an allocation and byte-equality reference for the new id.
fn reference_id(q: &KeyQuery) -> String {
    format!("{}:{}", q.sql, Value::Array(q.params.clone()))
}

fn q(trigger: u64, sql: &str, params: Vec<Value>) -> KeyQuery {
    KeyQuery {
        trigger,
        additional_triggers: Vec::new(),
        sql: sql.into(),
        params,
    }
}

fn all_triggers(q: &KeyQuery) -> Vec<u64> {
    std::iter::once(q.trigger)
        .chain(q.additional_triggers.iter().copied())
        .collect()
}

#[test]
fn id_uses_sql_and_params_for_every_params_shape() {
    let cases: Vec<Vec<Value>> = vec![
        vec![],                                      // empty params
        vec![Value::Null],                           // Null
        vec![Value::Bool(true), Value::Bool(false)], // Bool
        vec![
            Value::from(0i64),
            Value::from(i64::MIN),
            Value::from(i64::MAX),
        ], // Int
        vec![Value::from(1u64), Value::from(u64::MAX)], // UInt
        vec![
            Value::from(1.5),
            Value::from(-0.125),
            Value::from(1.0),
            Value::from(1e300),
        ], // Float
        vec![
            Value::String(String::new()),
            Value::String("a\"b\\c\u{1}\u{7f}dé💯\n\t".into()),
        ], // String: empty, escapes, control chars, unicode
        vec![json!({"nested": {"deep": [1, "two", null, true]}, "": 0.0})], // nested Object
        vec![json!([[[{"x": []}]], 3.25, [], {}])],  // nested Array
        vec![
            Value::Null,
            json!({"k": [1.0, {"m": "n"}]}),
            Value::from(7u64),
            Value::String("mixed".into()),
            Value::Bool(true),
        ], // every shape in one call
    ];
    for (i, params) in cases.iter().enumerate() {
        let query = q(
            i as u64,
            "SELECT k FROM orders WHERE a = ? AND b = ?",
            params.clone(),
        );
        assert_eq!(query.id(), reference_id(&query), "params shape {i}");
    }
    let query = q(
        u64::MAX,
        "SELECT ':' AS \"?\" FROM t WHERE x = ?",
        vec![json!({"a": 1})],
    );
    assert_eq!(query.id(), reference_id(&query), "sql holding separators");
}

#[test]
fn identity_is_sql_and_ordered_values_not_the_trigger() {
    let sql = "SELECT ? AS _key UNION SELECT ? AS _key";
    let first = q(1, sql, vec![Value::from(7), Value::from(7)]);
    let other_trigger = q(9, sql, vec![Value::from(7), Value::from(7)]);
    assert_eq!(first.id(), other_trigger.id());

    let different_value = q(1, sql, vec![Value::from(8), Value::from(8)]);
    assert_ne!(first.id(), different_value.id());
    let different_sql = q(1, "SELECT ? AS _key", vec![Value::from(7)]);
    assert_ne!(first.id(), different_sql.id());
    let different_order = q(1, sql, vec![Value::from(7), Value::from(8)]);
    assert_ne!(first.id(), different_order.id());
}

#[test]
fn merging_retains_every_contributing_trigger() {
    let mut merged = q(3, "SELECT ? AS _key", vec![Value::from(7)]);
    let other = KeyQuery {
        trigger: 5,
        additional_triggers: vec![8],
        sql: merged.sql.clone(),
        params: merged.params.clone(),
    };
    merged.merge(&other);
    merged.merge(&other);
    assert_eq!(all_triggers(&merged), vec![3, 5, 8]);
    assert_eq!(merged.trigger_label(), "triggers 3, 5, 8");
    assert_eq!(merged.id(), reference_id(&merged));
    assert_eq!(q(7, "SELECT 1", vec![]).trigger_label(), "trigger 7");
}

#[test]
fn id_no_longer_deep_clones_the_params() {
    let query = q(
        7,
        "SELECT k FROM orders WHERE a = ? AND b = ? AND c = ?",
        vec![
            Value::from(7712i64),
            Value::String("order-7712-customer-acme".into()),
            Value::String("notes with \"quotes\", \\ backslash and some padding padding".into()),
            json!({"a": [1, 2, {"b": "a deeply nested string value"}], "c": true}),
            Value::Null,
        ],
    );
    let _ = reference_id(&query);
    let _ = query.id();
    let (a, n_old) = alloc_measure::count(|| reference_id(&query));
    let (b, n_new) = alloc_measure::count(|| query.id());
    assert_eq!(a, b, "the same bytes");
    eprintln!("allocations for one id: reference {n_old}, new {n_new}");
    assert!(
        n_old >= n_new + 4,
        "the reference id cost {n_old} allocations, the new one {n_new}: no deep clone left",
    );
}

#[test]
fn counting_the_allocator_counts_allocations_on_this_thread() {
    let (value, n) = alloc_measure::count(Vec::<u8>::new);
    assert!(value.is_empty());
    assert_eq!(n, 0, "an allocation-free call counts zero");
    let (_, n) = alloc_measure::count(|| Vec::<u8>::with_capacity(64));
    assert_eq!(n, 1, "one Vec::with_capacity counts one");
}

/// The commit-fence memo answers on a poisoned lock. A probe is decided before the lock and stored
/// by one `insert`, and an over-full memo is dropped whole, so what a task that died holding it can
/// leave is one connection re-probed (`fence::probe` is idempotent) — never a second panic on the
/// job task, which is where the fence runs.
#[test]
fn the_probe_memo_answers_on_a_poisoned_lock() {
    let pool = mysql_async::Pool::new("mysql://u:p@127.0.0.1:1/x");
    let env = super::Env::new(
        pool.clone(),
        pool,
        lazyview::source::Flavor::MySql,
        std::time::Duration::ZERO,
        1,
    );
    crate::poison::poison(&env.probes);
    assert_eq!(
        super::probe_cached(&super::probe_memo(&env), 7),
        None,
        "a poisoned memo still reads as empty"
    );
    super::probe_remember(&mut super::probe_memo(&env), 7, super::Probe::Ordered);
    super::probe_remember(&mut super::probe_memo(&env), 8, super::Probe::Unordered);
    assert_eq!(
        super::probe_cached(&super::probe_memo(&env), 7),
        Some(super::Probe::Ordered),
        "and still remembers what it was told"
    );
    assert_eq!(
        super::probe_cached(&super::probe_memo(&env), 8),
        Some(super::Probe::Unordered),
        "the second entry did not cost the first"
    );
}
