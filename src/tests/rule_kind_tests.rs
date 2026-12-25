use super::*;
use crate::log_capture;
use crate::model::{FirePer, RawRule, ResetStep, TargetDef};

const QUEUE: &str = "aws-sqs://eu-west-1/123456789012/orders";
const FIFO: &str = "aws-sqs://eu-west-1/123456789012/orders.fifo";

fn def() -> RuleDef {
    let mut d = RuleDef::placeholder(&RawRule {
        name: "r".into(),
        enabled: true,
        ..Default::default()
    });
    d.fire_per = FirePer::Batch;
    d.batch_max_keys = Some(10);
    d
}

fn cols(v: &[&str]) -> Vec<docs::Field> {
    v.iter()
        .map(|s| docs::Field::new(*s, None, false))
        .collect()
}

fn stray() -> StepKind {
    StepKind::Stray {
        list_template: "GET /".into(),
        keys: "JSON_EXTRACT(body, '$.ids')".into(),
        next: None,
    }
}

fn step(kind: StepKind, template: Option<&str>) -> ResetStep {
    ResetStep {
        name: "s".into(),
        kind,
        template: template.map(str::to_string),
    }
}

/// The target of a rule of kind `kind` on `endpoint` (its load checks pass; the tests
/// exercise the rule side).
fn target(kind: &str, endpoint: &str, vars: &str) -> TargetDef {
    test_target(kind, endpoint, vars)
}

#[test]
fn lambda_refuses_strays_and_oversized_payloads() {
    const FN: &str = "aws-lambda://eu-west-1/orders";
    const EVENT: &str = "aws-lambda://eu-west-1/orders?invocation=event";
    // a stray listing does not exist for a function
    let mut d = def();
    d.reset_steps = vec![step(stray(), None)];
    let e = kind_errors(&d, &target("lambda", FN, "{}"), &[]);
    assert_eq!(e.len(), 1, "{e:?}");
    assert!(e[0].contains("can list keys; kind lambda cannot"), "{e:?}");
    // the sync payload limit is 6 MB; the event limit is 1 MB
    let mut d = def();
    d.batch_max_bytes = Some(6_291_456);
    assert!(kind_errors(&d, &target("lambda", FN, "{}"), &[]).is_empty());
    d.batch_max_bytes = Some(6_291_457);
    assert_eq!(kind_errors(&d, &target("lambda", FN, "{}"), &[]).len(), 1);
    let mut d = def();
    d.batch_max_bytes = Some(1_048_577);
    assert_eq!(
        kind_errors(&d, &target("lambda", EVENT, "{}"), &[]).len(),
        1
    );
    d.batch_max_bytes = Some(1_048_576);
    assert!(kind_errors(&d, &target("lambda", EVENT, "{}"), &[]).is_empty());
    // no batch_max_keys is needed: a batch is bounded by bytes
    let mut d = def();
    d.batch_max_keys = None;
    assert!(kind_errors(&d, &target("lambda", FN, "{}"), &[]).is_empty());
}

#[test]
fn stray_steps_are_refused_for_append_only_kinds_only() {
    let mut d = def();
    d.reset_steps = vec![step(stray(), None)];
    let e = kind_errors(&d, &target("sqs", QUEUE, "{}"), &cols(&["version"]));
    assert_eq!(e.len(), 1, "{e:?}");
    assert!(e[0].contains("only appends"));
    assert!(kind_errors(&d, &target("http", "https://h", "{}"), &[]).is_empty());
    // kafka appends too (its stray step is refused by the same check).
    let e = kind_errors(
        &d,
        &target("kafka", "kafka://broker:9092/orders", "{}"),
        &[],
    );
    assert_eq!(e.len(), 1, "{e:?}");
    assert!(e[0].contains("only appends"));
}

#[test]
fn amqp_refuses_stray_steps_and_batches() {
    let t = "amqp://broker";
    let v = r#"{"username": "u", "password": "env://P"}"#;
    let mut d = def();
    d.fire_per = FirePer::Key;
    d.reset_steps = vec![step(stray(), None)];
    let e = kind_errors(&d, &target("amqp", t, v), &cols(&["_key"]));
    assert_eq!(e.len(), 1, "{e:?}");
    assert!(e[0].contains("only appends"));
    d.reset_steps = Vec::new();
    d.fire_per = FirePer::Batch;
    let e = kind_errors(&d, &target("amqp", t, v), &[]);
    assert_eq!(e.len(), 1, "{e:?}");
    d.fire_per = FirePer::Key;
    assert!(kind_errors(&d, &target("amqp", t, v), &[]).is_empty());
}

/// A step under a given name (the WARN names the step, so the tests distinguish them).
fn named_step(kind: StepKind, name: &str, template: Option<&str>) -> ResetStep {
    ResetStep {
        name: name.into(),
        kind,
        template: template.map(str::to_string),
    }
}

/// A `MakeWriter` into a shared buffer, for reading back what the load WARN wrote (the pattern
/// of `src/tests/engine.rs`).
#[derive(Clone, Default)]
struct Captured(std::sync::Arc<std::sync::Mutex<Vec<u8>>>);

impl std::io::Write for Captured {
    fn write(&mut self, b: &[u8]) -> std::io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(b);
        Ok(b.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

impl<'a> tracing_subscriber::fmt::MakeWriter<'a> for Captured {
    type Writer = Captured;
    fn make_writer(&'a self) -> Captured {
        self.clone()
    }
}

/// The WARN lines `warns` produce for a rule named `rule`, one line per entry, with the JSON
/// fields the engine logs.
fn warn_lines(rule: &str, warns: &[PurgeWarn]) -> Vec<serde_json::Value> {
    let out = Captured::default();
    let sub = tracing_subscriber::fmt()
        .json()
        .with_writer(out.clone())
        .with_max_level(tracing::Level::WARN)
        .finish();
    log_capture::with_default(sub, || {
        for w in warns {
            w.log(rule);
        }
    });
    let text = String::from_utf8(out.0.lock().unwrap().clone()).unwrap();
    text.lines()
        .map(|l| serde_json::from_str(l).expect("one JSON line"))
        .collect()
}

fn key_mode_warn_line(warn: &KeyModeWarn) -> serde_json::Value {
    let out = Captured::default();
    let sub = tracing_subscriber::fmt()
        .json()
        .with_writer(out.clone())
        .with_max_level(tracing::Level::WARN)
        .finish();
    log_capture::with_default(sub, || warn.log("orders"));
    let text = String::from_utf8(out.0.lock().unwrap().clone()).unwrap();
    let lines: Vec<serde_json::Value> = text
        .lines()
        .map(|l| serde_json::from_str(l).expect("one JSON line"))
        .collect();
    assert_eq!(lines.len(), 1, "the key-mode WARN appears once: {lines:?}");
    lines.into_iter().next().unwrap()
}

/// A purge-like `once` step loads (the owner's ruling of 2026-11-29) and earns exactly one
/// WARN at load, naming the rule, the step, the kind, the action and what it costs.
#[test]
fn purge_once_step_is_allowed_and_warned_once_naming_everything() {
    let mut d = def();
    d.reset_steps = vec![
        named_step(
            StepKind::Once,
            "wipe",
            Some("X-Amz-Target: AmazonSQS.PurgeQueue\n\n{}"),
        ),
        named_step(
            StepKind::Once,
            "announce",
            Some("POST / HTTP/1.1\n\n{\"announce\":true}"),
        ),
    ];
    let t = target("sqs", QUEUE, "{}");
    assert!(kind_errors(&d, &t, &[]).is_empty());
    let w = purge_warnings(&d, &t);
    assert_eq!(w.len(), 1, "one WARN per purge step: {w:?}");
    assert_eq!(w[0].step, "wipe");
    let lines = warn_lines("orders", &w);
    assert_eq!(lines.len(), 1, "the WARN appears once: {lines:?}");
    let v = &lines[0];
    assert_eq!(v["level"], "WARN");
    assert_eq!(v["fields"]["rule"], "orders", "names the rule");
    assert_eq!(v["fields"]["step"], "wipe", "names the step");
    assert_eq!(v["fields"]["kind"], "sqs", "names the kind");
    assert_eq!(v["fields"]["action"], "PurgeQueue", "names the action");
    let msg = v["fields"]["message"].as_str().unwrap();
    for want in [
        "orders",
        "wipe",
        "sqs",
        "PurgeQueue",
        "PurgeQueue drops every record in the queue, not only this rule's",
    ] {
        assert!(msg.contains(want), "the line names {want}: {msg}");
    }
    // The same rule with two purge steps earns one WARN per step.
    d.reset_steps.push(named_step(
        StepKind::Once,
        "wipe2",
        Some("x-amz-target: amazonsqs.purgequeue\n\n{}"),
    ));
    let w = purge_warnings(&d, &t);
    assert_eq!(w.len(), 2, "one WARN per such step: {w:?}");
    assert_eq!(warn_lines("orders", &w).len(), 2);
    // The text is matched case-insensitively (`amazonsqs.purgequeue` above is one of them).
    assert!(w.iter().any(|x| x.step == "wipe2"));
    // Only `once` steps: the same text in a snapshot step (or a stray listing) is not a purge
    // the WARN names (a stray of an append-only kind is refused on its own).
    let mut d = def();
    d.reset_steps = vec![named_step(
        StepKind::Snapshot,
        "walk",
        Some("X-Amz-Target: AmazonSQS.PurgeQueue\n\n{}"),
    )];
    assert!(purge_warnings(&d, &t).is_empty());
    // A target of another kind purges nothing this WARN knows of.
    assert!(
        purge_warnings(&d, &target("http", "https://h", "{}")).is_empty(),
        "not the queue kinds"
    );
}

#[test]
fn purge_once_steps_are_allowed_for_sqs() {
    let mut d = def();
    d.reset_steps = vec![step(
        StepKind::Once,
        Some("X-Amz-Target: AmazonSQS.PurgeQueue\n\n{}"),
    )];
    // The step loads: no refusal stands (it used to be "purging is refused").
    assert!(kind_errors(&d, &target("sqs", QUEUE, "{}"), &[]).is_empty());
    d.reset_steps = vec![step(
        StepKind::Once,
        Some("POST / HTTP/1.1\n\n{\"announce\":true}"),
    )];
    assert!(kind_errors(&d, &target("sqs", QUEUE, "{}"), &[]).is_empty());
}

#[test]
fn sqs_batches_hold_at_most_ten_keys_and_256_kib() {
    let mut d = def();
    d.batch_max_keys = None;
    assert_eq!(kind_errors(&d, &target("sqs", QUEUE, "{}"), &[]).len(), 1);
    d.batch_max_keys = Some(11);
    assert_eq!(kind_errors(&d, &target("sqs", QUEUE, "{}"), &[]).len(), 1);
    d.batch_max_keys = Some(10);
    assert!(kind_errors(&d, &target("sqs", QUEUE, "{}"), &[]).is_empty());
    d.batch_max_bytes = Some(262_145);
    assert_eq!(kind_errors(&d, &target("sqs", QUEUE, "{}"), &[]).len(), 1);
    // One key per action has no batch to size.
    d.fire_per = FirePer::Key;
    d.batch_max_keys = None;
    d.batch_max_bytes = None;
    assert!(kind_errors(&d, &target("sqs", QUEUE, "{}"), &[]).is_empty());
}

#[test]
fn fifo_queues_need_a_version_column() {
    let d = def();
    assert_eq!(
        kind_errors(&d, &target("sqs", FIFO, "{}"), &cols(&["_key"])).len(),
        1
    );
    assert!(kind_errors(&d, &target("sqs", FIFO, "{}"), &cols(&["_key", "version"])).is_empty());
    // A standard queue does not need one.
    assert!(kind_errors(&d, &target("sqs", QUEUE, "{}"), &[]).is_empty());
}

const STREAM: &str = "aws-kinesis://eu-west-1/orders";

#[test]
fn kinesis_batches_hold_at_most_500_records_and_5_mib() {
    let mut d = def();
    d.batch_max_keys = None;
    assert_eq!(
        kind_errors(&d, &target("kinesis", STREAM, "{}"), &[]).len(),
        1
    );
    d.batch_max_keys = Some(501);
    assert_eq!(
        kind_errors(&d, &target("kinesis", STREAM, "{}"), &[]).len(),
        1
    );
    d.batch_max_keys = Some(500);
    assert!(kind_errors(&d, &target("kinesis", STREAM, "{}"), &[]).is_empty());
    d.batch_max_bytes = Some(5_242_881);
    assert_eq!(
        kind_errors(&d, &target("kinesis", STREAM, "{}"), &[]).len(),
        1
    );
    d.batch_max_bytes = Some(5_242_880);
    assert!(kind_errors(&d, &target("kinesis", STREAM, "{}"), &[]).is_empty());
    // One key per action has no batch to size.
    d.fire_per = FirePer::Key;
    d.batch_max_keys = None;
    d.batch_max_bytes = None;
    assert!(kind_errors(&d, &target("kinesis", STREAM, "{}"), &[]).is_empty());
}

#[test]
fn kinesis_refuses_strays_and_warns_stream_deletes() {
    let mut d = def();
    d.reset_steps = vec![step(stray(), None)];
    let e = kind_errors(&d, &target("kinesis", STREAM, "{}"), &[]);
    assert_eq!(e.len(), 1, "{e:?}");
    assert!(e[0].contains("only appends"));

    // A stream delete in a `once` step loads now, and the WARN names it.
    d.reset_steps = vec![step(
        StepKind::Once,
        Some("POST / HTTP/1.1\nX-Amz-Target: Kinesis_20131202.DeleteStream\n\n{}"),
    )];
    let t = target("kinesis", STREAM, "{}");
    assert!(kind_errors(&d, &t, &[]).is_empty());
    let w = purge_warnings(&d, &t);
    assert_eq!(w.len(), 1, "{w:?}");
    assert_eq!(w[0].kind, "kinesis");
    assert_eq!(w[0].action, "DeleteStream");
    assert!(w[0].cost.contains("DeleteStream"), "{:?}", w[0]);
    assert!(
        w[0].cost.contains("not only this rule's"),
        "says what it costs: {:?}",
        w[0]
    );
    // An announce record is a legitimate `once` action.
    d.reset_steps = vec![step(
        StepKind::Once,
        Some("POST / HTTP/1.1\nX-Amz-Target: Kinesis_20131202.PutRecords\n\n{}"),
    )];
    assert!(kind_errors(&d, &target("kinesis", STREAM, "{}"), &[]).is_empty());
    assert!(purge_warnings(&d, &target("kinesis", STREAM, "{}")).is_empty());
}

const KAFKA: &str = "kafka://broker:9092/orders";

#[test]
fn kafka_batches_are_bounded_by_the_broker_limit() {
    let mut d = def();
    // Both fire_per values are fine; a batch is bounded by bytes only…
    d.fire_per = FirePer::Key;
    d.batch_max_keys = None;
    assert!(kind_errors(&d, &target("kafka", KAFKA, "{}"), &[]).is_empty());
    d.fire_per = FirePer::Batch;
    d.batch_max_bytes = Some(1_048_576);
    assert!(kind_errors(&d, &target("kafka", KAFKA, "{}"), &[]).is_empty());
    // …and over the broker's `message.max.bytes` is refused at load.
    d.batch_max_bytes = Some(1_048_577);
    let e = kind_errors(&d, &target("kafka", KAFKA, "{}"), &[]);
    assert_eq!(e.len(), 1, "{e:?}");
    assert!(e[0].contains("batch_max_bytes"), "{e:?}");
    // The target's `vars.message_max_bytes` raises the allowance with it.
    d.batch_max_bytes = Some(2_000_000);
    let raised = r#"{"message_max_bytes": 2097152}"#;
    assert!(kind_errors(&d, &target("kafka", KAFKA, raised), &[]).is_empty());
}

const BUS: &str = "aws-eventbridge://eu-west-1/orders";

#[test]
fn eventbridge_batches_hold_at_most_ten_entries_and_1_mib() {
    let eb = || target("eventbridge", BUS, "{}");
    let mut d = def();
    d.batch_max_keys = None;
    assert_eq!(kind_errors(&d, &eb(), &[]).len(), 1);
    d.batch_max_keys = Some(11);
    let e = kind_errors(&d, &eb(), &[]);
    assert_eq!(e.len(), 1, "{e:?}");
    assert!(e[0].contains("a PutEvents takes"), "{e:?}");
    d.batch_max_keys = Some(10);
    assert!(kind_errors(&d, &eb(), &[]).is_empty());
    d.batch_max_bytes = Some(1_048_577);
    assert_eq!(kind_errors(&d, &eb(), &[]).len(), 1);
    d.batch_max_bytes = Some(1_048_576);
    assert!(kind_errors(&d, &eb(), &[]).is_empty());
    // One key per action has no batch to size.
    d.fire_per = FirePer::Key;
    d.batch_max_keys = None;
    d.batch_max_bytes = None;
    assert!(kind_errors(&d, &eb(), &[]).is_empty());
}

#[test]
fn eventbridge_refuses_strays_and_warns_bus_deletes() {
    let eb = || target("eventbridge", BUS, "{}");
    let mut d = def();
    d.reset_steps = vec![step(stray(), None)];
    let e = kind_errors(&d, &eb(), &[]);
    assert_eq!(e.len(), 1, "{e:?}");
    assert!(e[0].contains("only appends"));

    // An event bus delete in a `once` step loads now, and the WARN names it and its cost.
    d.reset_steps = vec![step(
        StepKind::Once,
        Some("POST / HTTP/1.1\nX-Amz-Target: AWSEvents.DeleteEventBus\n\n{}"),
    )];
    assert!(kind_errors(&d, &eb(), &[]).is_empty());
    let w = purge_warnings(&d, &eb());
    assert_eq!(w.len(), 1, "{w:?}");
    assert_eq!(w[0].kind, "eventbridge");
    assert_eq!(w[0].action, "DeleteEventBus");
    assert!(
        w[0].cost.contains("the event bus and every rule on it"),
        "says what it costs: {:?}",
        w[0]
    );
    // PutEvents is the kind's everyday action, not a purge.
    d.reset_steps = vec![step(
        StepKind::Once,
        Some("POST / HTTP/1.1\nX-Amz-Target: AWSEvents.PutEvents\n\n{}"),
    )];
    assert!(kind_errors(&d, &eb(), &[]).is_empty());
    assert!(purge_warnings(&d, &eb()).is_empty());
}

// ——— `sns`: one PublishBatch, sized by the topic's MaximumMessageSize ——————————

const TOPIC: &str = "aws-sns://eu-west-1/123456789012/orders";
const FIFO_TOPIC: &str = "aws-sns://eu-west-1/123456789012/orders.fifo";

#[test]
fn sns_needs_a_batch_key_count_and_sizes_bytes_by_the_topic_limit() {
    let sns = |vars: &str| target("sns", TOPIC, vars);
    // One action is one PublishBatch: the engine splits by bytes, never by count, so
    // the entry count has to be stated when the rule loads.
    let mut d = def();
    d.batch_max_keys = None;
    let e = kind_errors(&d, &sns("{}"), &[]);
    assert!(
        e.iter()
            .any(|m| m.contains("kind sns needs `batch_max_keys`")),
        "{e:?}"
    );
    d.batch_max_keys = Some(11);
    let e = kind_errors(&d, &sns("{}"), &[]);
    assert_eq!(e.len(), 1, "{e:?}");
    assert!(e[0].contains("over 10"), "{e:?}");
    d.batch_max_keys = Some(10);
    assert!(kind_errors(&d, &sns("{}"), &[]).is_empty());
    // The same number bounds one message and the batch: the topic's MaximumMessageSize,
    // 256 KiB by default and at most 1 MiB, which `vars.maximum_message_size` states.
    d.batch_max_bytes = Some(262_144);
    assert!(kind_errors(&d, &sns("{}"), &[]).is_empty());
    d.batch_max_bytes = Some(262_145);
    let e = kind_errors(&d, &sns("{}"), &[]);
    assert_eq!(e.len(), 1, "{e:?}");
    assert!(e[0].contains("over 262144 bytes"), "{e:?}");
    d.batch_max_bytes = Some(524_288);
    let e = kind_errors(&d, &sns(r#"{"maximum_message_size":262144}"#), &[]);
    assert_eq!(e.len(), 1, "the target still says 256 KiB: {e:?}");
    assert!(
        kind_errors(&d, &sns(r#"{"maximum_message_size":1048576}"#), &[]).is_empty(),
        "a 1 MiB topic takes a 512 KiB batch"
    );
    // One key per action has no batch to size.
    d.fire_per = FirePer::Key;
    d.batch_max_keys = None;
    d.batch_max_bytes = None;
    assert!(kind_errors(&d, &sns("{}"), &[]).is_empty());
}

fn assert_key_mode_batch_bytes(kind: &str, endpoint: &str) {
    let mut d = def();
    d.fire_per = FirePer::Key;
    d.batch_max_keys = None;
    d.batch_max_bytes = Some(usize::MAX);
    let target = target(kind, endpoint, "{}");
    assert!(
        kind_errors(&d, &target, &[]).is_empty(),
        "key mode must not refuse an inert byte limit for {kind}"
    );
    let warns = key_mode_warnings(&d, &target);
    assert_eq!(warns.len(), 1, "one load warning for {kind}: {warns:?}");
    let line = key_mode_warn_line(&warns[0]);
    assert_eq!(line["level"], "WARN");
    assert_eq!(line["fields"]["rule"], "orders");
    assert_eq!(line["fields"]["kind"], kind);
    assert_eq!(
        line["fields"]["message"],
        "batch_max_bytes has no effect with fire_per = key: each key is its own request"
    );

    d.fire_per = FirePer::Batch;
    d.batch_max_keys = Some(10);
    d.batch_max_bytes = Some(1);
    assert!(key_mode_warnings(&d, &target).is_empty());
}

#[test]
fn sqs_key_mode_batch_bytes_loads_with_the_warning() {
    assert_key_mode_batch_bytes("sqs", QUEUE);
}

#[test]
fn eventbridge_key_mode_batch_bytes_loads_with_the_warning() {
    assert_key_mode_batch_bytes("eventbridge", BUS);
}

#[test]
fn sns_key_mode_batch_bytes_loads_with_the_warning() {
    assert_key_mode_batch_bytes("sns", TOPIC);
}

#[test]
fn a_fifo_topic_needs_a_version_column_for_its_deduplication_id() {
    let d = def();
    let e = kind_errors(&d, &target("sns", FIFO_TOPIC, "{}"), &cols(&["id"]));
    assert_eq!(e.len(), 1, "{e:?}");
    assert!(e[0].contains("MessageDeduplicationId"), "{e:?}");
    assert!(kind_errors(
        &d,
        &target("sns", FIFO_TOPIC, "{}"),
        &cols(&["id", "version"])
    )
    .is_empty());
    // A standard topic needs no version.
    assert!(kind_errors(&d, &target("sns", TOPIC, "{}"), &cols(&["id"])).is_empty());
}

#[test]
fn topic_delete_once_step_is_allowed_for_sns_and_warned() {
    // A topic delete in a `once` step loads now (the owner's ruling of 2026-11-29), and the
    // WARN names it and what it costs.
    let mut d = def();
    d.reset_steps = vec![step(
        StepKind::Once,
        Some("POST / HTTP/1.1\n\n<Action>DeleteTopic</Action>"),
    )];
    let t = target("sns", TOPIC, "{}");
    assert!(kind_errors(&d, &t, &[]).is_empty());
    let w = purge_warnings(&d, &t);
    assert_eq!(w.len(), 1, "{w:?}");
    assert_eq!(w[0].kind, "sns");
    assert_eq!(w[0].action, "DeleteTopic");
    assert!(
        w[0].cost.contains("the topic and every subscription on it"),
        "says what it costs: {:?}",
        w[0]
    );
    // PublishBatch is the kind's everyday action, not a purge.
    d.reset_steps = vec![step(
        StepKind::Once,
        Some("POST / HTTP/1.1\n\n<Action>PublishBatch</Action>"),
    )];
    assert!(kind_errors(&d, &t, &[]).is_empty());
    assert!(purge_warnings(&d, &t).is_empty());
}
