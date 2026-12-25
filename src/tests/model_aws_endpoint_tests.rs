use super::*;

fn row(kind: &str, endpoints: Option<&str>, vars: &str) -> RawTarget {
    RawTarget {
        name: "t".into(),
        kind: Some(kind.into()),
        endpoints: endpoints.map(str::to_string),
        vars: Some(vars.into()),
        ..Default::default()
    }
}

fn assert_refusal<T>(result: Result<T>, expected: &str) {
    let e = match result {
        Ok(_) => panic!("accepted the target"),
        Err(e) => e,
    };
    let message = format!("{e:#}");
    assert!(
        message.contains(expected),
        "expected {expected:?}: {message}"
    );
}

const QUEUE: &str = "aws-sqs://eu-west-1/123456789012/orders";
const STREAM: &str = "aws-kinesis://eu-west-1/orders";
const CREDS: &str = r#""access_key_ref":"env://AK","secret_key_ref":"env://SK""#;

#[test]
fn sqs_accepts_the_url_forms_with_references() {
    let t = TargetDef::from_row(&row("sqs", Some(QUEUE), &format!("{{{CREDS}}}"))).unwrap();
    assert_eq!(t.kind, Kind::Sqs);
    assert_eq!(t.endpoints, vec![QUEUE.to_string()]);
    // Credentials never reach templates; the region is in the URL.
    assert_eq!(t.template_vars(), serde_json::json!({}));
    assert!(TargetDef::from_row(&row(
        "sqs",
        Some("aws-sqs://123456789012/orders.fifo"),
        "{}"
    ))
    .is_ok());
    assert!(TargetDef::from_row(&row(
        "sqs",
        Some("aws-sqs://eu-west-1/123456789012/orders?endpoint=http://127.0.0.1:34561"),
        "{}"
    ))
    .is_ok());
}

#[test]
fn sqs_refuses_bad_endpoints() {
    let ok = "{}";
    // exactly one endpoint
    assert_refusal(
        TargetDef::from_row(&row("sqs", None, ok)),
        "kind sqs takes exactly one endpoint",
    );
    assert_refusal(
        TargetDef::from_row(&row("sqs", Some(&format!("{QUEUE},{QUEUE}")), ok)),
        "kind sqs takes exactly one endpoint",
    );
    // the scheme: aws-sqs://, never a plain URL or another aws- scheme
    assert_refusal(
        TargetDef::from_row(&row(
            "sqs",
            Some("https://sqs.eu-west-1.amazonaws.com/123456789012/orders"),
            ok,
        )),
        "not a plain http(s) URL",
    );
    assert_refusal(
        TargetDef::from_row(&row("sqs", Some(STREAM), ok)),
        "not `aws-kinesis://`",
    );
    // the region is not in vars any more
    assert_refusal(
        TargetDef::from_row(&row("sqs", Some(QUEUE), r#"{"region":"eu-west-1"}"#)),
        "`vars.region` is not used",
    );
    // userinfo is never in the URL
    assert_refusal(
        TargetDef::from_row(&row(
            "sqs",
            Some("aws-sqs://eu-west-1/u:p@123456789012/orders"),
            ok,
        )),
        "credentials belong in the target's vars",
    );
    // credentials are references, never literals, and come in pairs
    assert_refusal(
        TargetDef::from_row(&row(
            "sqs",
            Some(QUEUE),
            r#"{"access_key_ref":"AKIA","secret_key_ref":"env://SK"}"#,
        )),
        "`vars.access_key_ref` must be a reference",
    );
    assert_refusal(
        TargetDef::from_row(&row("sqs", Some(QUEUE), r#"{"access_key_ref":"env://AK"}"#)),
        "`vars.access_key_ref` and `vars.secret_key_ref` go together",
    );
}

#[test]
fn kinesis_accepts_the_url_forms_with_references() {
    let t = TargetDef::from_row(&row("kinesis", Some(STREAM), &format!("{{{CREDS}}}"))).unwrap();
    assert_eq!(t.kind, Kind::Kinesis);
    assert_eq!(t.endpoints, vec![STREAM.to_string()]);
    assert_eq!(t.template_vars(), serde_json::json!({}));
    assert!(TargetDef::from_row(&row("kinesis", Some("aws-kinesis://orders"), "{}")).is_ok());
    assert!(TargetDef::from_row(&row(
        "kinesis",
        Some("aws-kinesis://orders?endpoint=http://127.0.0.1:34562"),
        "{}"
    ))
    .is_ok());
}

#[test]
fn kinesis_refuses_bad_endpoints() {
    let ok = "{}";
    assert_refusal(
        TargetDef::from_row(&row("kinesis", None, ok)),
        "kind kinesis takes exactly one endpoint",
    );
    assert_refusal(
        TargetDef::from_row(&row("kinesis", Some(&format!("{STREAM},{STREAM}")), ok)),
        "kind kinesis takes exactly one endpoint",
    );
    // the scheme, and no plain service URL
    assert_refusal(
        TargetDef::from_row(&row(
            "kinesis",
            Some("https://kinesis.eu-west-1.amazonaws.com"),
            ok,
        )),
        "not a plain http(s) URL",
    );
    assert_refusal(
        TargetDef::from_row(&row("kinesis", Some(QUEUE), ok)),
        "not `aws-sqs://`",
    );
    // the stream and region are not in vars any more
    for (v, expected) in [
        (
            r#"{"stream_name":"orders"}"#,
            "`vars.stream_name` is not used",
        ),
        (
            r#"{"stream_arn":"arn:aws:kinesis:eu-west-1:123456789012:stream/orders"}"#,
            "`vars.stream_arn` is not used",
        ),
        (r#"{"region":"eu-west-1"}"#, "`vars.region` is not used"),
    ] {
        assert_refusal(
            TargetDef::from_row(&row("kinesis", Some(STREAM), v)),
            expected,
        );
    }
    // userinfo and literal credentials are refused
    assert_refusal(
        TargetDef::from_row(&row("kinesis", Some("aws-kinesis://u:p@orders"), ok)),
        "credentials belong in the target's vars",
    );
    assert_refusal(
        TargetDef::from_row(&row(
            "kinesis",
            Some(STREAM),
            r#"{"access_key_ref":"AKIA","secret_key_ref":"env://SK"}"#,
        )),
        "`vars.access_key_ref` must be a reference",
    );
}

#[test]
fn the_scheme_must_match_the_kind() {
    // an aws- scheme on a kind that does not take it
    assert!(TargetDef::from_row(&row("http", Some(QUEUE), "{}")).is_err());
    assert!(TargetDef::from_row(&row(
        "http.s3",
        Some(STREAM),
        r#"{"bucket":"b","region":"r"}"#
    ))
    .is_err());
    // a plain URL for http is still fine
    assert!(TargetDef::from_row(&row("http", Some("https://example.com"), "{}")).is_ok());
}

const BUS: &str = "aws-eventbridge://eu-west-1/orders";

#[test]
fn eventbridge_accepts_the_url_forms_with_references() {
    let t = TargetDef::from_row(&row("eventbridge", Some(BUS), &format!("{{{CREDS}}}"))).unwrap();
    assert_eq!(t.kind, Kind::EventBridge);
    assert_eq!(t.endpoints, vec![BUS.to_string()]);
    assert_eq!(t.template_vars(), serde_json::json!({}));
    let ok = |url: &str| TargetDef::from_row(&row("eventbridge", Some(url), "{}")).is_ok();
    assert!(ok("aws-eventbridge://orders"));
    assert!(ok(
        "aws-eventbridge://orders?endpoint=http://127.0.0.1:34569"
    ));
    assert!(ok(
        "aws-eventbridge://arn:aws:events:eu-west-1:123456789012:event-bus/orders"
    ));
}

#[test]
fn eventbridge_refuses_bad_endpoints() {
    let ok = "{}";
    assert_refusal(
        TargetDef::from_row(&row("eventbridge", None, ok)),
        "kind eventbridge takes exactly one endpoint",
    );
    assert_refusal(
        TargetDef::from_row(&row("eventbridge", Some(&format!("{BUS},{BUS}")), ok)),
        "kind eventbridge takes exactly one endpoint",
    );
    // the scheme, and no plain service URL, no other aws- scheme
    assert_refusal(
        TargetDef::from_row(&row(
            "eventbridge",
            Some("https://events.eu-west-1.amazonaws.com"),
            ok,
        )),
        "not a plain http(s) URL",
    );
    assert_refusal(
        TargetDef::from_row(&row("eventbridge", Some(QUEUE), ok)),
        "not `aws-sqs://`",
    );
    // the bus and the region are not in vars
    for (v, expected) in [
        (r#"{"region":"eu-west-1"}"#, "`vars.region` is not used"),
        (
            r#"{"event_bus_name":"orders"}"#,
            "`vars.event_bus_name` is not used",
        ),
        (
            r#"{"event_bus_arn":"arn:aws:events:eu-west-1:123456789012:event-bus/orders"}"#,
            "`vars.event_bus_arn` is not used",
        ),
    ] {
        assert_refusal(
            TargetDef::from_row(&row("eventbridge", Some(BUS), v)),
            expected,
        );
    }
    // userinfo and literal credentials are refused
    assert_refusal(
        TargetDef::from_row(&row(
            "eventbridge",
            Some("aws-eventbridge://u:p@orders"),
            ok,
        )),
        "credentials belong in the target's vars",
    );
    assert_refusal(
        TargetDef::from_row(&row(
            "eventbridge",
            Some(BUS),
            r#"{"access_key_ref":"AKIA","secret_key_ref":"env://SK"}"#,
        )),
        "`vars.access_key_ref` must be a reference",
    );
    // the other kinds refuse an aws-eventbridge:// endpoint
    assert_refusal(
        TargetDef::from_row(&row("http", Some("aws-eventbridge://orders"), "{}")),
        "not of kind http",
    );
}

const TOPIC: &str = "aws-sns://eu-west-1/123456789012/orders";

#[test]
fn sns_accepts_the_url_forms_with_references() {
    let t = TargetDef::from_row(&row("sns", Some(TOPIC), &format!("{{{CREDS}}}"))).unwrap();
    assert_eq!(t.kind, Kind::Sns);
    assert_eq!(t.endpoints, vec![TOPIC.to_string()]);
    assert_eq!(t.template_vars(), serde_json::json!({}));
    let ok = |url: &str| TargetDef::from_row(&row("sns", Some(url), "{}")).is_ok();
    assert!(ok("aws-sns://123456789012/orders"));
    assert!(ok(
        "aws-sns://eu-west-1/123456789012/orders?endpoint=http://127.0.0.1:34569"
    ));
    // a FIFO topic by its name, and the name's `_` and `-`
    assert!(ok("aws-sns://eu-west-1/123456789012/orders.fifo"));
    assert!(ok("aws-sns://eu-west-1/123456789012/orders_events-1"));
    // the topic's MaximumMessageSize, stated for the batch's byte limit: an ordinary var, so
    // a template can read it too
    let t = TargetDef::from_row(&row(
        "sns",
        Some(TOPIC),
        r#"{"maximum_message_size":1048576}"#,
    ))
    .unwrap();
    assert_eq!(
        t.template_vars(),
        serde_json::json!({"maximum_message_size": 1048576})
    );
}

#[test]
fn sns_refuses_bad_endpoints_and_vars() {
    let ok = "{}";
    assert_refusal(
        TargetDef::from_row(&row("sns", None, ok)),
        "kind sns takes exactly one endpoint",
    );
    assert_refusal(
        TargetDef::from_row(&row("sns", Some(&format!("{TOPIC},{TOPIC}")), ok)),
        "kind sns takes exactly one endpoint",
    );
    // the scheme, and no plain service URL, no other aws- scheme
    assert_refusal(
        TargetDef::from_row(&row("sns", Some("https://sns.eu-west-1.amazonaws.com"), ok)),
        "not a plain http(s) URL",
    );
    assert_refusal(
        TargetDef::from_row(&row("sns", Some(QUEUE), ok)),
        "not `aws-sqs://`",
    );
    // the account, the topic and the region are in the endpoint, not in vars
    for (v, expected) in [
        (r#"{"region":"eu-west-1"}"#, "`vars.region` is not used"),
        (
            r#"{"account_id":"123456789012"}"#,
            "`vars.account_id` is not used",
        ),
        (
            r#"{"topic_name":"orders"}"#,
            "`vars.topic_name` is not used",
        ),
        (
            r#"{"topic_arn":"arn:aws:sns:eu-west-1:123456789012:orders"}"#,
            "`vars.topic_arn` is not used",
        ),
    ] {
        assert_refusal(TargetDef::from_row(&row("sns", Some(TOPIC), v)), expected);
    }
    // the endpoint: the account is twelve digits, the topic name is a topic name
    for (url, expected) in [
        (
            "aws-sns://eu-west-1/12345678901/orders",
            "account id is twelve digits",
        ),
        (
            "aws-sns://eu-west-1/123456789012x/orders",
            "account id is twelve digits",
        ),
        (
            "aws-sns://eu-west-1/123456789012/",
            "path has an empty segment",
        ),
        (
            "aws-sns://eu-west-1/123456789012/order.s",
            "topic name is 1 to 256",
        ),
        (
            "aws-sns://eu-west-1/123456789012/orders.fif",
            "topic name is 1 to 256",
        ),
        (
            "aws-sns://eu-west-1/123456789012/ord ers",
            "kind sns takes exactly one endpoint",
        ),
        (
            "aws-sns://eu-west-1/123456789012/ord!ers",
            "topic name is 1 to 256",
        ),
        (
            "aws-sns://eu-west-1/123456789012",
            "account id is twelve digits",
        ),
    ] {
        assert_refusal(TargetDef::from_row(&row("sns", Some(url), ok)), expected);
    }
    // MaximumMessageSize: what a topic can hold, no more
    for v in [
        r#"{"maximum_message_size":0}"#,
        r#"{"maximum_message_size":1048577}"#,
        r#"{"maximum_message_size":"262144"}"#,
        r#"{"maximum_message_size":null}"#,
    ] {
        assert_refusal(
            TargetDef::from_row(&row("sns", Some(TOPIC), v)),
            "`vars.maximum_message_size`",
        );
    }
    // userinfo and literal credentials are refused
    assert_refusal(
        TargetDef::from_row(&row("sns", Some("aws-sns://u:p@123456789012/orders"), ok)),
        "credentials belong in the target's vars",
    );
    assert_refusal(
        TargetDef::from_row(&row(
            "sns",
            Some(TOPIC),
            r#"{"access_key_ref":"AKIA","secret_key_ref":"env://SK"}"#,
        )),
        "`vars.access_key_ref` must be a reference",
    );
    // the other kinds refuse an aws-sns:// endpoint
    assert_refusal(
        TargetDef::from_row(&row("http", Some(TOPIC), "{}")),
        "not of kind http",
    );
}

#[test]
fn kind_properties() {
    assert_eq!(Kind::parse("kinesis").unwrap(), Kind::Kinesis);
    assert!(Kind::Kinesis.reports_items());
    assert!(Kind::Kinesis.append_only());
    assert_eq!(Kind::Kinesis.batch_bytes_limit(), Some(5_242_880));
    assert!(Kind::Kinesis.is_http());
    assert_eq!(Kind::parse("eventbridge").unwrap(), Kind::EventBridge);
    assert_eq!(Kind::EventBridge.name(), "eventbridge");
    assert!(Kind::EventBridge.reports_items());
    assert!(Kind::EventBridge.append_only());
    assert_eq!(Kind::EventBridge.batch_bytes_limit(), Some(1_048_576));
    assert!(Kind::EventBridge.is_http());
    assert_eq!(Kind::parse("sns").unwrap(), Kind::Sns);
    assert_eq!(Kind::Sns.name(), "sns");
    assert!(Kind::Sns.reports_items());
    assert!(Kind::Sns.append_only());
    assert_eq!(Kind::Sns.batch_bytes_limit(), Some(262_144));
    assert!(Kind::Sns.is_http());
}

#[test]
fn lambda_properties_and_endpoints() {
    assert_eq!(Kind::parse("lambda").unwrap(), Kind::Lambda);
    assert_eq!(Kind::Lambda.name(), "lambda");
    assert!(Kind::Lambda.reports_items());
    // Not append-only: the stray refusal is a rule check (`rule::kind_errors`), not this.
    assert!(!Kind::Lambda.append_only());
    assert_eq!(Kind::Lambda.batch_bytes_limit(), None);
    let ok = |url: &str, vars: &str| TargetDef::from_row(&row("lambda", Some(url), vars)).is_ok();
    assert!(ok("aws-lambda://orders", r#"{}"#));
    assert!(ok(
        "aws-lambda://eu-west-1/orders:live?invocation=event",
        r#"{}"#
    ));
    assert!(ok(
        "aws-lambda://orders",
        r#"{"access_key_ref":"env://AK","secret_key_ref":"env://SK"}"#
    ));
    // one endpoint, the aws-lambda:// form, no region var, references only
    assert!(!ok("https://example.com/orders", "{}"));
    assert!(!ok("aws-sqs://123456789012/orders", "{}"));
    assert!(!ok("aws-lambda://orders", r#"{"region":"eu-west-1"}"#));
    assert!(!ok(
        "aws-lambda://orders",
        r#"{"access_key_ref":"AKIAEXAMPLE","secret_key_ref":"env://SK"}"#
    ));
    assert!(!ok("aws-lambda://orders?invocation=batch", "{}"));
    // the other kinds refuse an aws-lambda:// endpoint
    assert!(TargetDef::from_row(&row("http", Some("aws-lambda://orders"), "{}")).is_err());
}
