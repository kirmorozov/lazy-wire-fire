use super::*;
use crate::model::RawTarget;
use serde_json::json;

use crate::tls_support::{
    assert_no_certificate_cause, ca_file, error_message, leaf, new_ca, self_signed,
    spec as tls_spec, tls_peer, Conversation, TlsPeer,
};

fn spec(s: &str) -> TlsSpec {
    TlsSpec::parse(Some(s)).unwrap()
}

fn raw(endpoints: &str, tls: Option<&str>, vars: &str) -> RawTarget {
    RawTarget {
        name: "events".into(),
        kind: Some("kafka".into()),
        endpoints: Some(endpoints.into()),
        tls: tls.map(Into::into),
        timeout_ms: None,
        expect: None,
        vars: Some(vars.into()),
    }
}

const CREDS: &str = r#"{"sasl": "scram-sha-256", "username": "env://LWF_TEST_KAFKA_USER", "password": "env://LWF_TEST_KAFKA_PW"}"#;

fn assert_refusal<T>(result: Result<T>, url: &str, expected: &str) {
    let e = match result {
        Ok(_) => panic!("accepted {url}"),
        Err(e) => e,
    };
    let message = format!("{e:#}");
    assert!(message.contains(expected), "{url}: {message}");
}

#[test]
fn endpoints() {
    let a = Addr::parse("kafka://broker:9092/orders").unwrap();
    let one: &[(String, u16)] = &[("broker".to_string(), 9092)];
    assert_eq!(
        (a.secure, &a.brokers[..], a.topic.as_str()),
        (false, one, "orders")
    );
    let a = Addr::parse("kafkas://b1.internal:8843,b2.internal/orders.v2").unwrap();
    let brokers: Vec<(String, u16)> = vec![
        ("b1.internal".to_string(), 8843),
        ("b2.internal".to_string(), 9093),
    ];
    assert_eq!(
        (a.secure, a.brokers, a.topic.clone()),
        (true, brokers, "orders.v2".to_string())
    );
    assert_eq!(
        Addr::parse("kafka://b1,b2/t").unwrap().bootstrap(),
        vec!["b1:9092", "b2:9092"]
    );
    for (bad, expected) in [
        ("http://h/t", "use kafka://broker"),
        ("kafka://u:p@h/t", "credentials belong in vars.sasl"),
        ("kafka://h/t?tls=yes", "no query string or fragment"),
        ("kafka://h/t#frag", "no query string or fragment"),
        ("kafka://h", "the topic `` is 1 to 249"),
        ("kafka:///t", "no broker"),
        ("kafka://:9092/t", "a broker has no host"),
        ("kafka://h:x/t", "port `x`"),
        ("kafka://[::1]/t", "IPv6 addresses are not supported"),
        ("kafka://h,-/t", "a broker has no host"),
        ("kafka://h/-", "the topic `-` is 1 to 249"),
        ("kafka://h/..", "the topic `..` is 1 to 249"),
        ("kafkas://h/a b", "the topic `a b` is 1 to 249"),
    ] {
        assert_refusal(Addr::parse(bad), bad, expected);
    }
}

#[test]
fn topic_names() {
    assert!(topic_name("a").is_ok());
    assert!(topic_name("orders.v2-x").is_ok());
    let long = "a".repeat(250);
    assert!(topic_name(&long).is_err());
    for bad in ["", "-", "..", "a b", "a/b"] {
        assert!(topic_name(bad).is_err(), "accepted {bad:?}");
    }
}

#[test]
fn tls_modes_map() {
    assert!(tls_config(&spec(""), false).unwrap().is_none());
    assert!(tls_config(&spec(""), true).unwrap().is_some());
    assert!(tls_config(&spec("required"), true).unwrap().is_some());
    assert!(tls_config(&spec("verify-ca"), true).unwrap().is_some());
    let e = tls_config(
        &spec(r#"{"mode": "verify-full", "server_name": "b"}"#),
        true,
    )
    .unwrap_err()
    .to_string();
    assert!(e.contains("server_name"), "{e}");
    let e = tls_config(&spec("off"), true).unwrap_err().to_string();
    assert!(e.contains("disabled"), "{e}");
    assert!(tls_config(&spec(r#"{"ca": "/nonexistent/lwf-ca.pem"}"#), true).is_err());
}

#[test]
fn sasl_forms() {
    assert_eq!(Sasl::parse("plain").unwrap(), Sasl::Plain);
    assert_eq!(Sasl::parse("Scram-SHA-256").unwrap(), Sasl::ScramSha256);
    assert_eq!(Sasl::parse("scram-sha-512").unwrap(), Sasl::ScramSha512);
    assert!(Sasl::parse("scram-sha-128").is_err());
    // No sasl: no credentials at all.
    assert!(sasl_of(&Map::new()).unwrap().is_none());
    // A credential without the mechanism is a load error…
    let mut v = Map::new();
    v.insert("username".into(), json!("u"));
    assert!(sasl_of(&v).is_err());
    // …and with it, both names, references only.
    v.insert("sasl".into(), json!("plain"));
    assert!(sasl_of(&v).is_err());
    let mut v = Map::new();
    v.insert("sasl".into(), json!("plain"));
    v.insert("username".into(), json!("lwf-user"));
    v.insert("password".into(), json!("env://P"));
    assert!(sasl_of(&v).unwrap().is_some());
    v.insert("password".into(), json!("literal"));
    assert!(sasl_of(&v).is_err());
}

#[test]
fn compression_forms() {
    assert_eq!(compression(&Map::new()).unwrap(), Compression::Zstd);
    for (s, c) in [
        ("none", Compression::NoCompression),
        ("gzip", Compression::Gzip),
        ("lz4", Compression::Lz4),
        ("zstd", Compression::Zstd),
    ] {
        let mut v = Map::new();
        v.insert("compression".into(), json!(s));
        assert_eq!(compression(&v).unwrap(), c, "{s}");
    }
    let mut v = Map::new();
    v.insert("compression".into(), json!("snappy"));
    assert!(compression(&v).is_err());
}

#[test]
fn the_batch_limit_is_the_broker_default_raised_by_vars() {
    assert_eq!(message_max_bytes(&Map::new()).unwrap(), MESSAGE_MAX_BYTES);
    let mut v = Map::new();
    v.insert("message_max_bytes".into(), json!(2_097_152));
    assert_eq!(message_max_bytes(&v).unwrap(), 2_097_152);
    for bad in [json!(0), json!(-5), json!("2MB"), json!(5_000_000_000i64)] {
        let mut v = Map::new();
        v.insert("message_max_bytes".into(), bad);
        assert!(message_max_bytes(&v).is_err());
    }
}

#[test]
fn rendered_form() {
    let a = Action::parse(
        br#"{"records": [{"value": {"qty": 3}, "headers": {"op": "upsert"}}, {"value": []}]}"#,
        2,
    )
    .unwrap()
    .unwrap();
    assert_eq!(a.records.len(), 2);
    assert_eq!(a.records[0].value, json!({"qty": 3}));
    assert_eq!(
        a.records[0].headers,
        BTreeMap::from([("op".to_string(), "upsert".to_string())])
    );
    assert_eq!(a.records[1].value, json!([]));
    assert!(a.records[1].headers.is_empty());
    assert!(Action::parse(b"{}", 1).is_err(), "no records for one key");
    assert!(Action::parse(b"not json", 1).is_err());
    assert!(Action::parse(b"null", 0).is_err());
    // The count must match the keys.
    let one = br#"{"records": [{"value": 1}]}"#;
    assert!(Action::parse(one, 0).is_err(), "one record, no keys");
    assert!(Action::parse(one, 2).is_err(), "one record, two keys");
    assert!(Action::parse(b"[]", 0).is_err());
    // Records carry value and headers only.
    let bad = br#"{"records": [{"value": 1, "key": "x"}]}"#;
    assert!(Action::parse(bad, 1).is_err());
    let bad = br#"{"records": [{"value": 1, "headers": {"op": 3}}]}"#;
    assert!(Action::parse(bad, 1).is_err());
    let bad = br#"{"records": [{"headers": {"op": "upsert"}}]}"#;
    assert!(Action::parse(bad, 1).is_err());
    let bad = br#"{"records": [{"value": null}]}"#;
    assert!(Action::parse(bad, 1).is_err());
    // Nothing rendered: an empty records list (a bare body is malformed, not empty).
    assert!(Action::parse(b"{}", 0).is_err());
    assert!(Action::parse(b"{\"records\": []}", 0).unwrap().is_none());
}

fn server_error(code: ProtocolError) -> ClientError {
    ClientError::ServerError {
        protocol_error: code,
        error_message: None,
        request: rskafka::client::error::RequestContext::Partition("orders".to_string(), 0),
        response: None,
        is_virtual: false,
    }
}

#[test]
fn outcomes_map_the_broker_answers() {
    for c in [
        ProtocolError::LeaderNotAvailable,
        ProtocolError::NotLeaderOrFollower,
        ProtocolError::RequestTimedOut,
        ProtocolError::BrokerNotAvailable,
        ProtocolError::ReplicaNotAvailable,
        ProtocolError::NotEnoughReplicas,
        ProtocolError::NotEnoughReplicasAfterAppend,
        ProtocolError::OperationNotAttempted,
        ProtocolError::NetworkException,
        ProtocolError::KafkaStorageError,
        ProtocolError::LogDirNotFound,
        ProtocolError::ThrottlingQuotaExceeded,
        ProtocolError::PreferredLeaderNotAvailable,
        // Stale routing on a produce (the topic exists — a topic that does not is refused
        // at the metadata check, see `a_moved_partition_retries_but_a_missing_topic_refuses`)
        // and the codes the client cannot judge: none of them can drop a key.
        ProtocolError::UnknownTopicOrPartition,
        ProtocolError::UnknownServerError,
        ProtocolError::Unknown(4999),
    ] {
        assert!(
            matches!(code_outcome(c), Outcome::Transient(_)),
            "{c:?} must be transient"
        );
    }
    for c in [
        ProtocolError::RecordListTooLarge,
        ProtocolError::MessageTooLarge,
        ProtocolError::InvalidRecord,
        ProtocolError::TopicAuthorizationFailed,
        ProtocolError::SaslAuthenticationFailed,
        ProtocolError::SecurityDisabled,
        ProtocolError::UnsupportedCompressionType,
        ProtocolError::InvalidTopicException,
    ] {
        assert!(
            matches!(code_outcome(c), Outcome::Refused(_)),
            "{c:?} must be refused"
        );
    }
    // A connection failure of the whole call is transient…
    let conn = ClientError::Connection(ConnectionError::Metadata(
        rskafka::client::error::RequestError::IO(std::io::Error::other("the stream broke")),
    ));
    assert!(matches!(client_error_outcome(&conn), Outcome::Transient(_)));
    // …and a SASL failure of it is a refusal.
    let sasl = ClientError::Connection(ConnectionError::SaslFailed(
        rskafka::SaslError::UnsupportedSaslMechanism,
    ));
    match client_error_outcome(&sasl) {
        Outcome::Refused(w) => assert!(w.contains("SASL"), "{w}"),
        o => panic!("{o:?}"),
    }
    // The retriable-error deadline is transient (the broker, not the data, is unwell).
    assert!(matches!(
        client_error_outcome(&ClientError::RetryFailed(
            rskafka::BackoffError::DeadlineExceded {
                deadline: Duration::from_secs(10),
                source: Box::new(std::io::Error::other("last")),
            }
        )),
        Outcome::Transient(_)
    ));
    // A refused code stays a refusal through the whole-call path…
    match client_error_outcome(&server_error(ProtocolError::RecordListTooLarge)) {
        Outcome::Refused(w) => assert!(w.contains("RecordListTooLarge"), "{w}"),
        o => panic!("{o:?}"),
    }
    // …and an unknown code retries, with the code in the outcome's text: the safe
    // default is the one that cannot drop a key.
    match client_error_outcome(&server_error(ProtocolError::UnknownServerError)) {
        Outcome::Transient(w) => assert!(w.contains("UnknownServerError"), "{w}"),
        o => panic!("{o:?}"),
    }
    match client_error_outcome(&server_error(ProtocolError::Unknown(4999))) {
        Outcome::Transient(w) => assert!(w.contains("4999"), "{w}"),
        o => panic!("{o:?}"),
    }
}

/// The two faces of an unknown topic: a *produce* answering `UnknownTopicOrPartition` is
/// stale routing (Kafka classes it retriable) and retries, while a topic the metadata does
/// not list at all stays a refusal — the difference between a retry and dropped keys.
#[test]
fn a_moved_partition_retries_but_a_missing_topic_refuses() {
    assert!(matches!(
        client_error_outcome(&server_error(ProtocolError::UnknownTopicOrPartition)),
        Outcome::Transient(_)
    ));
    let e = missing_refusal("kafka://b:9092/orders", "orders");
    assert!(crate::target::is_rejected(&e), "{e:#}");
    assert!(e.to_string().contains("`orders` is unknown"), "{e:#}");
}

/// The codes the client splits a refused batch over (the broker refused the record set and
/// named no record) and the ones it does not (a property of the topic or the account, which
/// every record of the batch shares).
#[test]
fn only_a_per_record_refusal_splits_the_batch() {
    for c in [
        ProtocolError::RecordListTooLarge,
        ProtocolError::MessageTooLarge,
        ProtocolError::InvalidRecord,
    ] {
        assert!(is_per_record_refusal(&server_error(c)), "{c:?}");
    }
    for c in [
        ProtocolError::TopicAuthorizationFailed,
        ProtocolError::SaslAuthenticationFailed,
        ProtocolError::UnsupportedCompressionType,
        ProtocolError::InvalidTopicException,
        ProtocolError::InvalidRequiredAcks,
        // Transient codes are not refusals at all, so they never split a batch either.
        ProtocolError::UnknownTopicOrPartition,
        ProtocolError::LeaderNotAvailable,
        ProtocolError::NotEnoughReplicas,
    ] {
        assert!(!is_per_record_refusal(&server_error(c)), "{c:?}");
    }
    // A connection failure is not a refusal either.
    assert!(!is_per_record_refusal(&ClientError::Connection(
        ConnectionError::SaslFailed(rskafka::SaslError::UnsupportedSaslMechanism),
    )));
}

#[test]
fn the_key_hash_is_the_brokers_partitioner() {
    // The vectors are the partitions the test broker's own default partitioner gives these
    // keys: produced with `rpk topic produce` (no `--partition`, so the client's default
    // partitioner chooses) and read back with `rpk topic consume -f '%p %k'`, on a topic of
    // 3 and of 8 partitions. They pin the hash, and with it the promise that a key produced
    // by lazywf lands where any other client's default partitioner puts it.
    assert_eq!(murmur2(b""), 275_646_681);
    assert_eq!(murmur2(b"a"), -1_563_381_124);
    assert_eq!(murmur2(b"b"), -1_853_091_852);
    assert_eq!(murmur2(b"k"), -1_567_496_736);
    assert_eq!(murmur2(b"orders-42"), 479_277_457);
    assert_eq!(murmur2(b"1"), -1_993_445_489);
    assert_eq!(murmur2(b"hello world"), 1_221_641_059);
    assert_eq!(murmur2(b"long-key-abcdefghijklmnop"), 483_618_708);

    // The partition of each key, as the broker chose it (its own partitioning, not ours).
    let p8: Vec<i32> = (0..8).collect();
    for (key, want) in [
        ("a", 4),
        ("b", 4),
        ("k", 0),
        ("orders-42", 1),
        ("1", 7),
        ("2", 0),
        ("3", 7),
        ("5", 6),
        ("key", 1),
        ("hello world", 3),
        ("xxxxxxx", 7),
        ("user-1000", 7),
        ("long-key-abcdefghijklmnop", 4),
    ] {
        assert_eq!(partition_of(key, &p8), want, "{key} (8 partitions)");
    }
    // An odd count separates `toPositive` from the absolute value: these four keys have a
    // negative hash, where the two differ (abs would put "1" and "3" on 2 and "b" and "k"
    // on 0, the broker says otherwise).
    let p3: Vec<i32> = (0..3).collect();
    for (key, want) in [
        ("1", 0),
        ("3", 2),
        ("b", 2),
        ("k", 2),
        ("a", 1),
        ("key", 1),
        ("5", 0),
    ] {
        assert_eq!(partition_of(key, &p3), want, "{key} (3 partitions)");
    }
    // One key, one partition, stable across calls.
    let big = "k".repeat(1000);
    assert_eq!(partition_of(&big, &p8), partition_of(&big, &p8));
}

#[test]
fn from_row_checks() {
    let ok = TargetDef::from_row(&raw("kafka://broker:9092/orders", None, CREDS)).unwrap();
    assert_eq!(ok.kind, crate::model::Kind::Kafka);
    assert!(ok.template_vars().get("password").is_none());
    assert!(ok.template_vars().get("username").is_some());
    assert!(ok.template_vars().get("sasl").is_some());
    // Anonymous: no sasl vars at all.
    assert!(TargetDef::from_row(&raw("kafka://broker/orders", None, "{}")).is_ok());
    // No sasl with credentials is a load error, and so is a literal password.
    assert!(TargetDef::from_row(&raw(
        "kafka://broker/orders",
        None,
        r#"{"username": "env://U", "password": "env://P"}"#
    ))
    .is_err());
    assert!(TargetDef::from_row(&raw(
        "kafka://broker/orders",
        None,
        r#"{"sasl": "plain", "username": "env://U", "password": "literal"}"#
    ))
    .is_err());
    // The URL forms refuse userinfo and query strings.
    assert!(TargetDef::from_row(&raw("kafka://u:p@broker/orders", None, "{}")).is_err());
    assert!(TargetDef::from_row(&raw("kafka://broker/orders?x=1", None, "{}")).is_err());
    // TLS: disabled on kafkas is refused.
    assert!(TargetDef::from_row(&raw("kafkas://broker/orders", Some("off"), "{}")).is_err());
    // Exactly one endpoint: one broker set and its topic (a batch answers per item, which
    // goes to a single endpoint, as for sqs, kinesis and lambda).
    assert!(TargetDef::from_row(&raw(
        r#"["kafka://b1/orders", "kafka://b2/orders"]"#,
        None,
        "{}"
    ))
    .is_err());
    assert!(TargetDef::from_row(&raw("[]", None, "{}")).is_err());
    // A kafka endpoint on another kind is refused.
    assert!(TargetDef::from_row(&RawTarget {
        name: "t".into(),
        kind: Some("http".into()),
        endpoints: Some("kafka://broker/orders".into()),
        ..Default::default()
    })
    .is_err());
    assert!(crate::model::Kind::Kafka.append_only());
    assert!(crate::model::Kind::Kafka.reports_items());
    assert!(!crate::model::Kind::Kafka.is_http());
    assert_eq!(
        crate::model::Kind::Kafka.batch_bytes_limit(),
        Some(MESSAGE_MAX_BYTES)
    );
}

#[test]
fn rule_load_checks() {
    let def = |fire_per: FirePer, bytes: Option<usize>| {
        let mut d = RuleDef::placeholder(&crate::model::RawRule {
            name: "r".into(),
            enabled: true,
            ..Default::default()
        });
        d.fire_per = fire_per;
        d.batch_max_bytes = bytes;
        d
    };
    // Both fire_per values are fine for kafka…
    assert!(rule_errors(&def(FirePer::Key, None), MESSAGE_MAX_BYTES).is_empty());
    assert!(rule_errors(&def(FirePer::Batch, Some(1024)), MESSAGE_MAX_BYTES).is_empty());
    // …but a batch over the limit is refused at load.
    let e = rule_errors(
        &def(FirePer::Batch, Some(MESSAGE_MAX_BYTES + 1)),
        MESSAGE_MAX_BYTES,
    );
    assert_eq!(e.len(), 1, "{e:?}");
    assert!(e[0].contains("batch_max_bytes"), "{e:?}");
    // A raised limit raises the rule's allowance with it.
    assert!(rule_errors(&def(FirePer::Batch, Some(2_000_000)), 2_097_152).is_empty());
}

// ——— what the rendered action decides before the broker is asked ——————————————————
//
// `items_of` reads the rendered request and the produce body of a batch (`send_items`) or of a
// `once` step (`send`) before it touches a connection. Every one of these refusals is about the
// render, so they answer the same way with no broker behind the endpoint at all: the port below
// is never connected to, and a test that reached it would fail with a connection error rather
// than the message it asserts.

/// A client of `endpoint`, built and never connected.
fn client(endpoint: &str) -> Client {
    let def = TargetDef::from_row(&raw(endpoint, None, "{}")).unwrap();
    Client::new(&def, endpoint).unwrap().1
}

fn keys(ks: &[&str]) -> Vec<String> {
    ks.iter().map(|k| k.to_string()).collect()
}

fn no_expect() -> Expect {
    Expect::new(None).unwrap()
}

/// A pool no test here uses: without an `expect` condition, `Expect::row` answers without
/// asking the database, so an unroutable DSN is long enough.
fn pool() -> Pool {
    mysql_async::Pool::new("mysql://u:p@127.0.0.1:1/x")
}

fn chain(e: &anyhow::Error) -> String {
    format!("{e:#}")
}

/// One produce body of `n` records, record i carrying its value.
fn body(n: usize) -> String {
    let recs: Vec<String> = (0..n).map(|i| format!(r#"{{"value": {i}}}"#)).collect();
    format!(r#"{{"records": [{}]}}"#, recs.join(", "))
}

/// Only `POST /` is a produce. Any other request line says "this is not a produce" about the
/// whole action — a refusal (the render will not change by itself), not a wait.
#[tokio::test]
async fn only_a_post_to_the_root_is_a_produce() {
    let c = client("kafka://127.0.0.1:1/orders");
    for (rendered, why) in [
        (
            format!("GET / HTTP/1.1\n\n{}", body(1)),
            "GET / is not POST /",
        ),
        (
            format!("POST /hooks HTTP/1.1\n\n{}", body(1)),
            "POST /hooks is not POST /",
        ),
    ] {
        for batch in [true, false] {
            let e = if batch {
                send_items(&c, &rendered, &keys(&["1"]), &no_expect(), &pool())
                    .await
                    .unwrap_err()
            } else {
                send(&c, &rendered, &no_expect(), &pool())
                    .await
                    .unwrap_err()
            };
            assert!(
                crate::target::is_rejected(&e),
                "a request line that is not a produce refuses: {}",
                chain(&e)
            );
            let m = chain(&e);
            assert!(m.contains("kafka targets only produce"), "{m}");
            assert!(m.contains(why), "{m}");
        }
    }
}

/// A render that is not a request at all, and a body that is not a produce: both name the
/// render, both refuse, and neither opens a connection.
#[tokio::test]
async fn a_render_that_is_not_a_produce_names_the_part_that_failed() {
    let c = client("kafka://127.0.0.1:1/orders");
    // Not a request line.
    let e = send_items(
        &c,
        "POST /a HTTP/1.1 extra\n\n{}",
        &keys(&["1"]),
        &no_expect(),
        &pool(),
    )
    .await
    .unwrap_err();
    assert!(crate::target::is_rejected(&e), "{}", chain(&e));
    let m = chain(&e);
    assert!(m.contains("the rendered request"), "{m}");
    assert!(m.contains("extra words"), "{m}");

    // A request whose body is not a produce body.
    let e = send_items(
        &c,
        "POST / HTTP/1.1\n\nnot json",
        &keys(&["1"]),
        &no_expect(),
        &pool(),
    )
    .await
    .unwrap_err();
    assert!(crate::target::is_rejected(&e), "{}", chain(&e));
    let m = chain(&e);
    assert!(m.contains("the produce body"), "{m}");

    // The `once` step answers the same way for the same reason.
    let e = send(&c, "POST / HTTP/1.1\n\nnot json", &no_expect(), &pool())
        .await
        .unwrap_err();
    assert!(crate::target::is_rejected(&e), "{}", chain(&e));
    assert!(chain(&e).contains("the produce body"), "{}", chain(&e));
}

/// Nothing rendered sends nothing: the batch's items are all ok (there was no answer to have,
/// and no key may be struck for it) and the `once` step is skipped, not refused.
#[tokio::test]
async fn a_render_of_nothing_sends_nothing() {
    let c = client("kafka://127.0.0.1:1/orders");
    let items = send_items(&c, "  \n ", &keys(&["1", "2"]), &no_expect(), &pool())
        .await
        .unwrap();
    assert_eq!(
        items,
        vec![Item::Ok, Item::Ok],
        "a blank render is not a send"
    );
    assert_eq!(
        send(&c, "", &no_expect(), &pool()).await.unwrap(),
        Sent::Skipped,
        "a blank `once` render is skipped"
    );
    // An empty produce body with no keys: parsed, and nothing to publish.
    assert_eq!(
        send(
            &c,
            "POST / HTTP/1.1\n\n{\"records\": []}",
            &no_expect(),
            &pool()
        )
        .await
        .unwrap(),
        Sent::Skipped
    );
    let items = send_items(
        &c,
        "POST / HTTP/1.1\n\n{\"records\": []}",
        &[],
        &no_expect(),
        &pool(),
    )
    .await
    .unwrap();
    assert!(items.is_empty(), "no keys, no items: {items:?}");
}

/// A `once` step has no keys, and record i takes key i: a `once` render that lists records
/// names records nothing can be keyed to, so it refuses the action (the render will not change
/// by itself) rather than publish them unkeyed.
#[tokio::test]
async fn a_once_step_has_no_keys_so_it_cannot_list_records() {
    let c = client("kafka://127.0.0.1:1/orders");
    let e = send(
        &c,
        &format!("POST / HTTP/1.1\n\n{}", body(1)),
        &no_expect(),
        &pool(),
    )
    .await
    .unwrap_err();
    assert!(
        crate::target::is_rejected(&e),
        "a `once` render that lists records refuses: {}",
        chain(&e)
    );
    let m = chain(&e);
    assert!(m.contains("the produce body"), "{m}");
    assert!(m.contains("1 records for 0 keys"), "{m}");
    // The same mismatch in a batch: the records must answer every key of the action.
    let e = send_items(
        &c,
        &format!("POST / HTTP/1.1\n\n{}", body(1)),
        &keys(&["1", "2"]),
        &no_expect(),
        &pool(),
    )
    .await
    .unwrap_err();
    assert!(crate::target::is_rejected(&e), "{}", chain(&e));
    assert!(chain(&e).contains("1 records for 2 keys"), "{}", chain(&e));
}

/// What a `once` step ends as, for every shape its render can take: skipped when there is nothing
/// to send, refused when the render itself is wrong. Never `Sent::Ok`, which would say "a record
/// of this action went through" — with no keys there is no record to have sent, which is what the
/// per-item arms of `send` used to assume and no longer does. The broker is never asked: the
/// endpoint below answers nothing, and a send that reached it would fail as a wait, not skip.
#[tokio::test]
async fn a_once_step_books_no_record_whatever_it_renders() {
    let c = client("kafka://127.0.0.1:1/orders");
    for rendered in [
        "",                                     // nothing rendered
        "  \n ",                                // blank
        "POST / HTTP/1.1\n\n{\"records\": []}", // a produce with no records
    ] {
        assert_eq!(
            send(&c, rendered, &no_expect(), &pool()).await.unwrap(),
            Sent::Skipped,
            "`{rendered}` is not a send"
        );
    }
    // A render that is wrong is refused, and the wrongness is named: the action will not change
    // by itself, so the keys are struck rather than left to wait.
    for (rendered, why) in [
        (
            format!("POST / HTTP/1.1\n\n{}", body(1)),
            "1 records for 0 keys",
        ),
        (
            format!("POST / HTTP/1.1\n\n{}", body(2)),
            "2 records for 0 keys",
        ),
        (
            "POST / HTTP/1.1\n\nnot json".to_string(),
            "the produce body",
        ),
        ("GET / HTTP/1.1\n\n{}".to_string(), "GET / is not POST /"),
    ] {
        let e = send(&c, &rendered, &no_expect(), &pool())
            .await
            .unwrap_err();
        assert!(crate::target::is_rejected(&e), "{}", chain(&e));
        assert!(chain(&e).contains(why), "{} names {why}", chain(&e));
    }
}

/// A broker that cannot be reached says nothing about the records: the call fails as a wait
/// (never a refusal, which would strike every key of the batch), and the message says so.
#[tokio::test]
async fn a_broker_that_never_answers_waits_and_says_why() {
    let c = client("kafka://127.0.0.1:1/orders");
    let e = send_items(
        &c,
        &format!("POST / HTTP/1.1\n\n{}", body(2)),
        &keys(&["1", "2"]),
        &no_expect(),
        &pool(),
    )
    .await
    .unwrap_err();
    assert!(
        !crate::target::is_rejected(&e),
        "an unreachable broker is not a verdict on the records: {}",
        chain(&e)
    );
    let m = chain(&e);
    assert!(m.contains("127.0.0.1:1"), "the endpoint is named: {m}");
}

fn kafka_tls_client(port: u16, tls: TlsSpec) -> Client {
    let endpoint = format!("kafkas://127.0.0.1:{port}/orders");
    let def = TargetDef {
        name: "events".into(),
        kind: crate::model::Kind::Kafka,
        endpoints: vec![endpoint.clone()],
        tls,
        timeout: Duration::from_secs(1),
        expect: None,
        vars: Map::new(),
    };
    Client::new(&def, &endpoint).unwrap().1
}

async fn kafka_tls_handshake(port: u16, tls: TlsSpec, peer: &TlsPeer) {
    let client = kafka_tls_client(port, tls);
    match client.open().await {
        Ok(_) => {}
        Err(e) => assert_no_certificate_cause(&format!("{e:#}")),
    }
    peer.wait_for_handshake().await;
    assert!(peer.handshakes() >= 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn kafka_verify_full_refuses_an_untrusted_ca_with_its_cause() {
    let trusted = new_ca("Kafka trusted root");
    let other = new_ca("Kafka other root");
    let ca = ca_file(&trusted);
    let (cert, key) = leaf(&other, &["127.0.0.1"]);
    let peer = tls_peer(cert, key, Conversation::Hold).await;
    let client = kafka_tls_client(peer.port(), tls_spec("verify-full", Some(&ca)));
    let message = error_message(client.open().await);
    let lower = message.to_ascii_lowercase();
    assert!(
        lower.contains("certificate") || lower.contains("issuer"),
        "the untrusted chain must be named as the cause: {message}"
    );
    peer.finish().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn kafka_verify_full_refuses_a_wrong_host_with_its_cause() {
    let trusted = new_ca("Kafka trusted root");
    let ca = ca_file(&trusted);
    let (cert, key) = leaf(&trusted, &["other.example.test"]);
    let peer = tls_peer(cert, key, Conversation::Hold).await;
    let client = kafka_tls_client(peer.port(), tls_spec("verify-full", Some(&ca)));
    let message = error_message(client.open().await);
    let lower = message.to_ascii_lowercase();
    assert!(
        lower.contains("name") && lower.contains("certificate"),
        "the wrong host name must be named as the cause: {message}"
    );
    peer.finish().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn kafka_verify_ca_accepts_a_trusted_chain_for_another_name() {
    let trusted = new_ca("Kafka trusted root");
    let ca = ca_file(&trusted);
    let (cert, key) = leaf(&trusted, &["other.example.test"]);
    let peer = tls_peer(cert, key, Conversation::Hold).await;
    kafka_tls_handshake(peer.port(), tls_spec("verify-ca", Some(&ca)), &peer).await;
    peer.finish().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn kafka_required_connects_without_certificate_checks() {
    let (cert, key) = self_signed(&["other.example.test"]);
    let peer = tls_peer(cert, key, Conversation::Hold).await;
    kafka_tls_handshake(peer.port(), tls_spec("required", None), &peer).await;
    peer.finish().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn kafka_verify_full_accepts_a_trusted_chain_for_its_name() {
    let trusted = new_ca("Kafka trusted root");
    let ca = ca_file(&trusted);
    let (cert, key) = leaf(&trusted, &["127.0.0.1"]);
    let peer = tls_peer(cert, key, Conversation::Hold).await;
    kafka_tls_handshake(peer.port(), tls_spec("verify-full", Some(&ca)), &peer).await;
    peer.finish().await;
}
