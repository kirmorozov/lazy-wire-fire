use super::*;
use crate::model::{Kind, RawTarget, TargetDef};
use crate::response::Expect;
use crate::targets::http_batch::{items, Config, StatusPointers, ITEMS_VAR, ITEM_STATUS_VAR};
use mysql_async::Pool;
use serde_json::{json, Value};

fn row(kind: &str, endpoint: &str, vars: Value) -> RawTarget {
    RawTarget {
        name: "orders".into(),
        kind: Some(kind.into()),
        endpoints: Some(endpoint.into()),
        vars: Some(vars.to_string()),
        ..Default::default()
    }
}

fn load(kind: &str, endpoint: &str, vars: Value) -> anyhow::Result<TargetDef> {
    TargetDef::from_row(&row(kind, endpoint, vars))
}

fn pool() -> Pool {
    Pool::new("mysql://u:p@127.0.0.1:1/x")
}

fn config_with_status(item_status: StatusPointers) -> Config {
    Config {
        items: "/items".into(),
        item_status,
    }
}

fn config() -> Config {
    config_with_status("/index/status".into())
}

fn action_statuses() -> StatusPointers {
    vec![
        "/index/status".to_string(),
        "/create/status".to_string(),
        "/update/status".to_string(),
        "/delete/status".to_string(),
    ]
    .into()
}

async fn parse_with_config(
    body: &str,
    n: usize,
    config: &Config,
    expect: &Expect,
    pool: &Pool,
) -> anyhow::Result<Vec<Item>> {
    items(
        body.as_bytes(),
        n,
        config,
        expect,
        pool,
        &[],
        "http://example.test/items",
    )
    .await
}

async fn parse(body: &str, n: usize, expect: &Expect, pool: &Pool) -> anyhow::Result<Vec<Item>> {
    parse_with_config(body, n, &config(), expect, pool).await
}

fn with_batch(mut vars: Value) -> Value {
    vars.as_object_mut()
        .unwrap()
        .insert(ITEMS_VAR.into(), json!("/items"));
    vars.as_object_mut()
        .unwrap()
        .insert(ITEM_STATUS_VAR.into(), json!("/index/status"));
    vars
}

fn credentials(kind: &str) -> Value {
    match kind {
        "http.basic" => json!({
            "username": "u",
            "password": "env://LWF_TEST_BATCH_PASSWORD"
        }),
        "http.bearer" => json!({"token": "env://LWF_TEST_BATCH_TOKEN"}),
        "http.header" => json!({
            "header": "X-Token",
            "value": "env://LWF_TEST_BATCH_VALUE"
        }),
        _ => json!({}),
    }
}

#[test]
fn the_pair_is_required_and_only_plain_http_accepts_it() {
    for kind in ["http", "http.basic", "http.bearer", "http.header"] {
        let vars = with_batch(credentials(kind));
        let def = load(kind, "https://example.test/hook", vars).unwrap();
        let target = Target::new(def, pool(), None).unwrap();
        assert!(target.reports_items(), "{kind} did not opt in");
    }

    let plain = load("http", "https://example.test/hook", json!({})).unwrap();
    assert!(!Target::new(plain, pool(), None).unwrap().reports_items());

    for vars in [
        json!({"batch_items": "/items"}),
        json!({"batch_item_status": "/index/status"}),
    ] {
        let e = load("http", "https://example.test/hook", vars)
            .expect_err("a lone batch variable loaded");
        assert!(format!("{e:#}").contains("required with"), "{e:#}");
    }

    for name in [ITEMS_VAR, ITEM_STATUS_VAR] {
        let mut vars = json!({});
        vars.as_object_mut()
            .unwrap()
            .insert(name.into(), json!("/items"));
        let e = load("redis", "redis://localhost:6379/0", vars)
            .expect_err("a non-http kind accepted a batch variable");
        let text = format!("{e:#}");
        assert!(text.contains(name), "{text}");
        assert!(
            text.contains("http, http.basic, http.bearer and http.header"),
            "{text}"
        );
    }
}

#[test]
fn batch_variables_have_types_and_pointer_syntax_checked_at_load() {
    for name in [ITEMS_VAR, ITEM_STATUS_VAR] {
        for bad in [json!(1), json!(true), json!([]), json!({}), Value::Null] {
            let mut vars = json!({"batch_items": "/items", "batch_item_status": "/index/status"});
            vars.as_object_mut().unwrap().insert(name.into(), bad);
            let e = load("http", "https://example.test/hook", vars)
                .expect_err("a non-string batch variable loaded");
            assert!(format!("{e:#}").contains("must be a string"), "{e:#}");
        }
    }
    let e = load(
        "http",
        "https://example.test/hook",
        json!({"batch_items": 1}),
    )
    .expect_err("a lone non-string batch variable loaded");
    assert!(format!("{e:#}").contains("must be a string"), "{e:#}");
    for bad in ["items", "#/items", "/items/~", "/items/~2"] {
        let vars = json!({"batch_items": bad, "batch_item_status": "/index/status"});
        let e = load("http", "https://example.test/hook", vars)
            .expect_err("an invalid JSON Pointer loaded");
        assert!(format!("{e:#}").contains("JSON Pointer"), "{e:#}");
    }
    // The empty pointer is the RFC 6901 pointer to the whole value.
    assert!(load(
        "http",
        "https://example.test/hook",
        json!({"batch_items": "", "batch_item_status": "/index/status"})
    )
    .is_ok());
}

#[test]
fn batch_item_status_accepts_an_ordered_pointer_array() {
    let endpoint = "https://example.test/hook";
    let valid = json!({
        "batch_items": "/items",
        "batch_item_status": [
            "/index/status",
            "/create/status",
            "/update/status",
            "/delete/status"
        ]
    });
    assert!(load("http", endpoint, valid).is_ok());

    for (bad, cause) in [
        (json!([]), "non-empty"),
        (json!(["/index/status", 1]), "must be a string"),
        (json!(["/index/status", "items"]), "JSON Pointer"),
        (json!(["/index/status", "/items/~2"]), "JSON Pointer"),
    ] {
        let vars = json!({"batch_items": "/items", "batch_item_status": bad});
        let e = load("http", endpoint, vars).expect_err("an invalid pointer list loaded");
        let text = format!("{e:#}");
        assert!(text.contains(cause), "expected {cause:?} in {text}");
    }
}

#[tokio::test]
async fn statuses_are_mapped_positionally_before_expect() {
    let body = json!({"items": [
        {"index": {"status": 201}},
        {"index": {"status": 408}},
        {"index": {"status": 429}},
        {"index": {"status": 503}},
        {"index": {"status": 400}},
        {"index": {"status": 302}}
    ]})
    .to_string();
    let got = parse(&body, 6, &Expect::new(None).unwrap(), &pool())
        .await
        .unwrap();
    assert!(matches!(got[0], Item::Ok));
    assert!(got
        .iter()
        .enumerate()
        .skip(1)
        .take(3)
        .all(|(_, item)| matches!(item, Item::Transient(_))));
    assert!(got
        .iter()
        .enumerate()
        .skip(4)
        .all(|(_, item)| matches!(item, Item::Rejected(_))));
}

#[tokio::test]
async fn mixed_action_items_resolve_through_the_pointer_list() {
    let body = json!({"items": [
        {"update": {"status": 200}},
        {"delete": {"status": 200}},
        {"index": {"status": 201}},
        {"create": {"status": 202}}
    ]})
    .to_string();
    let got = parse_with_config(
        &body,
        4,
        &config_with_status(action_statuses()),
        &Expect::new(None).unwrap(),
        &pool(),
    )
    .await
    .unwrap();
    assert!(got.iter().all(|item| matches!(item, Item::Ok)), "{got:?}");
}

#[tokio::test]
async fn an_absent_delete_is_ok_only_when_expect_accepts_it() {
    let Some(dsn) = crate::test_dsn::dsn_or_skip("the HTTP batch delete tests") else {
        return;
    };
    let pool = Pool::new(dsn.as_str());
    let body = json!({"items": [
        {"update": {"status": 200}},
        {"delete": {"status": 404, "result": "not_found"}}
    ]})
    .to_string();
    let config = config_with_status(action_statuses());
    let expect = Expect::new(Some("status BETWEEN 200 AND 299 OR status = 404")).unwrap();
    let got = parse_with_config(&body, 2, &config, &expect, &pool)
        .await
        .unwrap();
    assert!(got.iter().all(|item| matches!(item, Item::Ok)), "{got:?}");

    let without = parse_with_config(&body, 2, &config, &Expect::new(None).unwrap(), &pool)
        .await
        .unwrap();
    assert!(matches!(without[0], Item::Ok));
    assert!(
        matches!(&without[1], Item::Rejected(why) if why.contains("404")),
        "{:?}",
        without[1]
    );
}

#[tokio::test]
async fn transient_statuses_are_decided_before_expect() {
    let Some(dsn) = crate::test_dsn::dsn_or_skip("the HTTP batch transient tests") else {
        return;
    };
    let pool = Pool::new(dsn.as_str());
    let body = json!({"items": [
        {"update": {"status": 408}},
        {"delete": {"status": 429}},
        {"update": {"status": 500}},
        {"update": {"status": 400}}
    ]})
    .to_string();
    let got = parse_with_config(
        &body,
        4,
        &config_with_status(action_statuses()),
        &Expect::new(Some("status = 200")).unwrap(),
        &pool,
    )
    .await
    .unwrap();
    assert!(
        got.iter()
            .take(3)
            .all(|item| matches!(item, Item::Transient(_))),
        "{got:?}"
    );
    assert!(matches!(got[3], Item::Rejected(_)), "{got:?}");
}

#[tokio::test]
async fn a_mixed_response_runs_expect_on_each_successful_item() {
    let Some(dsn) = crate::test_dsn::dsn_or_skip("the HTTP batch expect tests") else {
        return;
    };
    let pool = Pool::new(dsn.as_str());
    let expect = Expect::new(Some("JSON_EXTRACT(body, '$.accepted') = true")).unwrap();
    let body = json!({"items": [
        {"index": {"status": 201}, "accepted": true},
        {"index": {"status": 429}},
        {"index": {"status": 503}},
        {"index": {"status": 400}},
        {"index": {"status": 201}, "accepted": false}
    ]})
    .to_string();
    let got = parse(&body, 5, &expect, &pool).await.unwrap();
    assert!(matches!(got[0], Item::Ok), "{:?}", got[0]);
    assert!(matches!(got[1], Item::Transient(_)));
    assert!(matches!(got[2], Item::Transient(_)));
    assert!(matches!(got[3], Item::Rejected(_)));
    assert!(
        matches!(&got[4], Item::Rejected(why) if why.contains("`expect` not met")),
        "{:?}",
        got[4]
    );
}

#[tokio::test]
async fn an_expect_evaluation_error_waits_the_current_and_unjudged_items() {
    let body = json!({"items": [
        {"index": {"status": 201}},
        {"index": {"status": 201}},
        {"index": {"status": 201}}
    ]})
    .to_string();
    let expect = Expect::new(Some("status = 200")).unwrap();
    let got = parse(&body, 3, &expect, &pool()).await.unwrap();
    assert_eq!(got.len(), 3);
    assert!(
        got.iter().all(|item| matches!(item, Item::Transient(_))),
        "{got:?}"
    );
    assert!(format!("{:?}", got[0]).contains("expect"), "{:?}", got[0]);
}

#[tokio::test]
async fn malformed_or_mismatched_answers_fail_the_whole_request() {
    let valid = json!({"items": [{"index": {"status": 200}}]}).to_string();
    let cases: Vec<(String, usize, &str)> = vec![
        ("not json \"private-body\"".into(), 1, "JSON"),
        (json!({"other": []}).to_string(), 1, "did not select"),
        (json!({"items": {}}).to_string(), 1, "array"),
        (json!({"items": []}).to_string(), 1, "0 items for 1 keys"),
        (
            json!({"items": [{"index": {"status": 200}}, {"index": {"status": 200}}]}).to_string(),
            1,
            "2 items for 1 keys",
        ),
        (json!({"items": [1]}).to_string(), 1, "not an object"),
        (
            json!({"items": [{"index": {}}]}).to_string(),
            1,
            "has no status",
        ),
        (
            json!({"items": [{"index": {"status": "200"}}]}).to_string(),
            1,
            "not numeric",
        ),
        (
            json!({"items": [{"index": {"status": 99}}]}).to_string(),
            1,
            "out of range",
        ),
        (
            json!({"items": [{"index": {"status": 600}}]}).to_string(),
            1,
            "out of range",
        ),
        (
            json!({"items": [{"index": {"status": -1}}]}).to_string(),
            1,
            "non-negative integer",
        ),
        (
            json!({"items": [{"index": {"status": 200.5}}]}).to_string(),
            1,
            "non-negative integer",
        ),
    ];
    for (body, n, cause) in cases {
        let e = parse(&body, n, &Expect::new(None).unwrap(), &pool())
            .await
            .err()
            .unwrap_or_else(|| panic!("accepted invalid answer {body}"));
        let text = format!("{e:#}");
        assert!(text.contains(cause), "expected {cause:?} in {text}");
        assert!(!text.contains("private-body"), "the body leaked: {text}");
    }
    // A valid answer remains a useful control for the table above.
    assert!(parse(&valid, 1, &Expect::new(None).unwrap(), &pool())
        .await
        .is_ok());
}

#[tokio::test]
async fn json_pointer_escapes_are_used_for_lookup() {
    let body = json!({"items": [{"a~b": {"c/d": {"status": 200}}}]}).to_string();
    let config = Config {
        items: "/items".into(),
        item_status: "/a~0b/c~1d/status".into(),
    };
    let got = items(
        body.as_bytes(),
        1,
        &config,
        &Expect::new(None).unwrap(),
        &pool(),
        &[],
        "http://example.test/items",
    )
    .await
    .unwrap();
    assert!(matches!(got[0], Item::Ok));
}

#[test]
fn the_kind_property_is_unchanged_without_the_opt_in() {
    assert!(!Kind::Http.reports_items());
    assert!(Kind::Sqs.reports_items());
}
