use super::*;
use crate::log_capture::{self, LogBuffer};
use serde_json::Value;

fn capture<T>(f: impl FnOnce() -> T) -> (T, String) {
    let out = LogBuffer::default();
    let sub = tracing_subscriber::fmt()
        .json()
        .with_writer(out.clone())
        .with_max_level(tracing::Level::WARN)
        .finish();
    let result = log_capture::with_default(sub, f);
    (result, out.text())
}

fn messages(log: &str) -> Vec<String> {
    log.lines()
        .map(|line| {
            let line: Value = serde_json::from_str(line).expect("one JSON log line");
            line["fields"]["message"]
                .as_str()
                .expect("log message")
                .to_string()
        })
        .collect()
}

fn rule(selects: &str, reset_steps: Option<&str>) -> RawRule {
    RawRule {
        name: "orders".into(),
        enabled: true,
        target: Some("destination".into()),
        selects: Some(selects.into()),
        snapshot_keys_sql: Some("SELECT 1 AS _key".into()),
        template: Some("{{keys}}".into()),
        reset_steps: reset_steps.map(str::to_string),
        vars: Some(r#"{"free":"value","nested":{"anything":"value"}}"#.into()),
        ..Default::default()
    }
}

fn target(tls: &str) -> RawTarget {
    RawTarget {
        name: "orders".into(),
        kind: Some("http".into()),
        endpoints: Some("https://example.test/hook".into()),
        tls: Some(tls.into()),
        vars: Some(r#"{"free":"value","nested":{"anything":"value"}}"#.into()),
        ..Default::default()
    }
}

#[test]
fn select_unknown_keys_warn_once_each_and_still_load() {
    let selects = r#"[
        {"name":"prices","sql":"SELECT 1 AS _key"},
        {"sql":"SELECT 2 AS _key","sqll":"select-value-secret","naem":"name-value-secret"}
    ]"#;
    let (result, log) = capture(|| RuleDef::from_row(&rule(selects, None)));
    let def = result.unwrap();
    assert_eq!(def.selects[1].name, "select 2");
    let messages = messages(&log);
    assert_eq!(messages.len(), 2, "{messages:?}");
    assert!(messages.contains(
        &("rule `orders`: selects[1] has the unknown key `sqll` ".to_string()
            + "(a select reads `name` and `sql`); it is ignored")
    ));
    assert!(messages.contains(
        &("rule `orders`: selects[1] has the unknown key `naem` ".to_string()
            + "(a select reads `name` and `sql`); it is ignored")
    ));
    assert!(!log.contains("select-value-secret"), "{log}");
    assert!(!log.contains("name-value-secret"), "{log}");
}

#[test]
fn reset_step_unknown_key_warns_and_still_loads() {
    let steps = r#"[{"once":true,"template":"FLUSHDB","templat":"reset-value-secret"}]"#;
    let (result, log) = capture(|| RuleDef::from_row(&rule("SELECT 1 AS _key", Some(steps))));
    result.unwrap();
    assert_eq!(
        messages(&log),
        vec![concat!(
            "rule `orders`: reset_steps[0] has the unknown key `templat` ",
            "(a once reset step reads `kind`, `for_each`, `once`, `name` and `template`); ",
            "it is ignored"
        )
        .to_string()]
    );
    assert!(!log.contains("reset-value-secret"), "{log}");
}

#[test]
fn reset_step_warns_for_fields_its_kind_does_not_read() {
    let steps = r#"[{"once":true,"template":"FLUSHDB","keys":"JSON_EXTRACT(body, '$.ids')"}]"#;
    let (result, log) = capture(|| RuleDef::from_row(&rule("SELECT 1 AS _key", Some(steps))));
    result.unwrap();
    let messages = messages(&log);
    assert_eq!(messages.len(), 1, "{messages:?}");
    assert!(messages[0].contains("unknown key `keys`"), "{messages:?}");
    assert!(
        messages[0].contains("a once reset step reads"),
        "{messages:?}"
    );
}

#[test]
fn tls_unknown_key_warns_and_still_loads() {
    let tls = r#"{
        "mode":"verify-full",
        "server_name":"orders.internal",
        "server_nam":"tls-value-secret"
    }"#;
    let (result, log) = capture(|| TargetDef::from_row(&target(tls)));
    let def = result.unwrap();
    assert_eq!(def.tls.server_name.as_deref(), Some("orders.internal"));
    assert_eq!(
        messages(&log),
        vec![concat!(
            "target `orders`: tls has the unknown key `server_nam` ",
            "(tls reads `mode`, `ca` and `server_name`); it is ignored"
        )
        .to_string()]
    );
    assert!(!log.contains("tls-value-secret"), "{log}");
}

#[test]
fn known_keys_and_open_maps_are_silent() {
    let selects = r#"[
        {"name":"prices","sql":"SELECT 1 AS _key"},
        "SELECT 2 AS _key"
    ]"#;
    let steps = r#"[
        {"kind":"once","for_each":"snapshot","once":false,"name":"once","template":"FLUSHDB"},
        {"for_each":"snapshot","name":"snapshot"},
        {"for_each":"stray","name":"stray","list_template":"GET /",
         "keys":"JSON_EXTRACT(body, '$.ids')"}
    ]"#;
    let tls = r#"{"mode":"verify-full","ca":null,"server_name":"orders.internal"}"#;
    let (result, log) = capture(|| {
        let rule = RuleDef::from_row(&rule(selects, Some(steps))).unwrap();
        let target = TargetDef::from_row(&target(tls)).unwrap();
        (rule, target)
    });
    let (rule, target) = result;
    assert_eq!(rule.selects.len(), 2);
    assert_eq!(rule.reset_steps.len(), 3);
    assert_eq!(target.tls.server_name.as_deref(), Some("orders.internal"));
    assert!(log.is_empty(), "{log}");
}
