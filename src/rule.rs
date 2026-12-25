//! A rule compiled for running: templates, select plans, triggers and its target.
//!
//! Registration errors are kept on the rule rather than dropping it: a rule whose triggers
//! compile keeps marking keys (and holds its position) while its selects, templates or target
//! are broken, so nothing is lost once they are fixed. A rule whose triggers do not compile
//! cannot mark keys; it is frozen and resets once fixed.

use std::collections::HashMap;
use std::sync::Arc;

use anyhow::{bail, Context, Result};
use mysql_async::prelude::*;
use mysql_async::Conn;

use crate::docs::{self, Plan};
use crate::model::{FirePer, ResetStep, RuleDef, StepKind, TriggerDef};
use crate::sql;
use crate::target::Target;
use crate::template::{self, Seg, Templates, ACTION_ROOTS, KEY_ROOTS};

pub const ACTION: &str = "action";

pub fn step_template(i: usize) -> String {
    format!("step{i}")
}

pub fn list_template(i: usize) -> String {
    format!("list{i}")
}

#[derive(Debug, Clone)]
pub enum KeyTemplate {
    /// Literal text and column references per line.
    Simple(Vec<Vec<Seg>>),
    /// One Handlebars template per line of the source (registered under these names), so a
    /// value holding a newline cannot add keys.
    Full(Vec<String>),
}

#[derive(Debug, Clone)]
pub struct KeysSql {
    /// The statement with `?` placeholders.
    pub sql: Arc<str>,
    /// Column of the image bound to each `?`.
    pub columns: Vec<String>,
    /// Whether the statement's `_key` column is the bytes of a `binary`-family column: its
    /// values are named by their hex text (see [`crate::docs::key_is_hex_column`]), the same
    /// text the engine marks a binary key with, so the keys it finds are keys the flush can
    /// fire and bind back through `UNHEX(?)`.
    pub key_hex: bool,
}

#[derive(Debug, Clone)]
pub struct Trigger {
    pub def: TriggerDef,
    pub key: Option<KeyTemplate>,
    pub keys_sql: Option<KeysSql>,
}

#[derive(Debug, Clone)]
pub struct Select {
    pub name: String,
    /// Statement with `:keys` still in it (expanded per batch size).
    pub sql: String,
    /// Whether this select's `_key` column is the bytes of a `binary`-family column
    /// ([`docs::key_is_hex_column`]): a key whose values are those bytes is named by their hex
    /// text, so the `:keys` bound for it go out through `UNHEX(?)` (see [`Rule::keys_hex`]).
    pub key_hex: bool,
}

pub struct Rule {
    pub def: RuleDef,
    pub fingerprint: String,
    pub templates: Templates,
    pub selects: Vec<Select>,
    pub triggers: Vec<Trigger>,
    pub target: Option<Arc<Target>>,
    /// Why the rule cannot fire (selects, templates, target).
    pub error: Option<String>,
    /// Why some trigger cannot mark keys: what [`compile`] found per trigger, extended at
    /// load by the engine when the rule's triggers name both kinds of key (HEX-3, see
    /// `Engine::key_kind_refusal`). A rule carrying it freezes, keeps its position, builds
    /// no routes and reports it on `/status`.
    pub trigger_error: Option<String>,
}

impl Rule {
    pub fn name(&self) -> &str {
        &self.def.name
    }

    /// Whether the rule's own statements say that their `_key` is bytes: any `selects` or
    /// `keys_sql` whose `_key` column is the bytes of a `binary`-family column
    /// ([`docs::key_is_hex_column`]). The key of such a statement is named by its hex text —
    /// the same text the engine marks a binary key with — so a flush of this rule binds every
    /// `:keys` parameter through [`lazyview::catalog::HEX_PARAM`] and the user's
    /// `WHERE code IN (:keys)` matches the column the key came from. The route of the table the
    /// keys were marked from answers the same question (`Watched::key_hexes`); either answer is
    /// enough, and the keys of a `snapshot_keys_sql` — which no route marked — have only this
    /// one. Every `:keys` of a flush is bound the same way, because one statement holds them
    /// all: a rule whose keys are half bytes and half text has no answer, and such a trigger is
    /// refused when its route is built (see `Engine::refuse_binary_keys`).
    pub fn keys_hex(&self) -> bool {
        self.selects.iter().any(|s| s.key_hex)
            || self
                .triggers
                .iter()
                .any(|t| t.keys_sql.as_ref().is_some_and(|k| k.key_hex))
    }

    /// Keys per action group (and per reset batch).
    pub fn group_size(&self) -> usize {
        match self.def.fire_per {
            FirePer::Key => 100,
            FirePer::Batch => self.def.batch_max_keys.unwrap_or(10_000),
        }
    }

    pub fn step(&self, i: usize) -> Option<&ResetStep> {
        self.def.reset_steps.get(i)
    }

    /// Template name an action of reset step `i` renders.
    pub fn step_action(&self, i: usize) -> String {
        match self
            .def
            .reset_steps
            .get(i)
            .and_then(|s| s.template.as_ref())
        {
            Some(_) => step_template(i),
            None => ACTION.to_string(),
        }
    }
}

/// Column names and types a statement returns, from a prepare (nothing runs), with whether its
/// `_key` column is the bytes of a `binary`-family column ([`docs::key_is_hex_column`]): the
/// statement says so itself, and a key whose values are those bytes is named by their hex text
/// (the same text the engine marks and binds back as `UNHEX(?)`).
async fn columns(conn: &mut Conn, sql: &str) -> Result<(Vec<docs::Field>, bool)> {
    let stmt = conn.prep(sql).await?;
    let cols = stmt.columns();
    let key_hex = cols
        .iter()
        .position(|c| c.name_str() == "_key")
        .and_then(|i| cols.get(i))
        .is_some_and(|c| docs::key_is_hex_column(Some(c)));
    let out = cols
        .iter()
        .map(|c| {
            docs::Field::new(
                c.name_str(),
                Some(c.column_type()),
                c.flags()
                    .contains(mysql_async::consts::ColumnFlags::BINARY_FLAG),
            )
        })
        .collect();
    conn.close(stmt).await.ok();
    Ok((out, key_hex))
}

/// `:keys` (the only placeholder selects take) expanded to `n` parameters.
pub fn expand_keys(sql: &str, n: usize) -> String {
    sql::expand(sql, |_| n).0
}

/// The selects, and every payload column they return (for [`kind_errors`]).
async fn compile_selects(
    conn: &mut Conn,
    def: &RuleDef,
) -> Result<(Vec<Select>, Vec<docs::Field>)> {
    let mut plans = Vec::new();
    let mut out = Vec::new();
    let mut all_columns = Vec::new();
    for s in &def.selects {
        for p in sql::placeholders(&s.sql) {
            if p.name != "keys" {
                bail!("{}: `:{}` (selects take only `:keys`)", s.name, p.name);
            }
        }
        let (cols, key_hex) = columns(conn, &expand_keys(&s.sql, 1))
            .await
            .with_context(|| format!("{} does not prepare", s.name))?;
        let plan = Plan::with_fields(&cols).with_context(|| s.name.clone())?;
        // The plan's payload columns, not the raw ones: a target that checks its schema against
        // them wants the document key each column fills (`lines[].sku` fills `lines`, and as an
        // array), and the protocol columns are not part of any document.
        all_columns.extend_from_slice(plan.fields());
        plans.push((s.name.clone(), plan));
        out.push(Select {
            name: s.name.clone(),
            sql: s.sql.clone(),
            key_hex,
        });
    }
    docs::check_owners(&plans)?;
    Ok((out, all_columns))
}

/// A purge-like `once` reset step of one of the four AWS kinds that can purge: what the load
/// WARN names. The step loads (the owner's ruling of 2026-11-29: *"we allow maximum
/// flexibility, users may cause a problem for themselves"*); one line per such step says what
/// the action costs beyond this rule's own records.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PurgeWarn {
    pub step: String,
    pub kind: &'static str,
    pub action: &'static str,
    /// What the action drops, in the WARN's own words.
    pub cost: &'static str,
}

impl PurgeWarn {
    /// The one WARN this step earns when the rule loads: it names the rule, the step, the
    /// kind and the action, and what the action costs. The engine calls it once per step
    /// when the rule is new or its steps changed — not on every config poll.
    pub fn log(&self, rule: &str) {
        tracing::warn!(
            rule = %rule,
            step = %self.step,
            kind = self.kind,
            action = self.action,
            "reset step `{}` of rule `{rule}` on a {} target: {}",
            self.step,
            self.kind,
            self.cost
        );
    }
}

/// The purge-like `once` steps `def` takes on a target of a purging kind: a queue purge
/// (`PurgeQueue`), a stream delete (`DeleteStream`, which drops every record), an event bus
/// delete (`DeleteEventBus`, which takes the bus and every rule on it) or a topic delete
/// (`DeleteTopic`, which takes the topic and every subscription on it). Recognized by text,
/// as the only names of such actions the templates can show us. [`kind_errors`] no longer
/// refuses them; these are what the engine's load WARN names.
pub fn purge_warnings(def: &RuleDef, target: &crate::model::TargetDef) -> Vec<PurgeWarn> {
    use crate::model::Kind;
    // The text that names the action in a template, the action, and what it costs.
    let (word, action, cost) = match target.kind {
        Kind::Sqs => (
            "purgequeue",
            "PurgeQueue",
            "PurgeQueue drops every record in the queue, not only this rule's",
        ),
        Kind::Kinesis => (
            "deletestream",
            "DeleteStream",
            "DeleteStream deletes the stream and drops every record in it, not only this rule's",
        ),
        Kind::EventBridge => (
            "deleteeventbus",
            "DeleteEventBus",
            "DeleteEventBus deletes the event bus and every rule on it",
        ),
        Kind::Sns => (
            "deletetopic",
            "DeleteTopic",
            "DeleteTopic deletes the topic and every subscription on it",
        ),
        _ => return Vec::new(),
    };
    def.reset_steps
        .iter()
        .filter(|s| {
            s.kind == StepKind::Once
                && s.template
                    .as_deref()
                    .is_some_and(|t| t.to_ascii_lowercase().contains(word))
        })
        .map(|s| PurgeWarn {
            step: s.name.clone(),
            kind: target.kind.name(),
            action,
            cost,
        })
        .collect()
}

/// A `batch_max_bytes` setting on a key-mode SQS, EventBridge or SNS rule has no batch to size.
/// It is accepted, but the load WARN says so rather than silently ignoring the setting.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct KeyModeWarn {
    pub kind: &'static str,
}

impl KeyModeWarn {
    /// Log the one warning for this rule when it is loaded or its relevant configuration changes.
    pub fn log(&self, rule: &str) {
        tracing::warn!(
            rule = %rule,
            kind = self.kind,
            "batch_max_bytes has no effect with fire_per = key: each key is its own request"
        );
    }
}

/// The key-mode byte-limit warning for `def` and `target`, if either applies.
pub fn key_mode_warnings(def: &RuleDef, target: &crate::model::TargetDef) -> Vec<KeyModeWarn> {
    if def.fire_per == FirePer::Key
        && def.batch_max_bytes.is_some()
        && matches!(
            target.kind,
            crate::model::Kind::Sqs | crate::model::Kind::EventBridge | crate::model::Kind::Sns
        )
    {
        vec![KeyModeWarn {
            kind: target.kind.name(),
        }]
    } else {
        Vec::new()
    }
}

/// Refusals that depend on the target's kind, checked when the rule loads (`columns`: every
/// column the rule's selects return).
///
/// - Append-only kinds (`sqs`): no `for_each: stray` step (a sent message cannot be recalled).
///   A `once` step that purges the queue (`PurgeQueue`) is allowed — the owner's ruling of
///   2026-11-29 — and named by a load WARN (see [`purge_warnings`]).
/// - `sqs`: a batch holds at most 10 keys (`batch_max_keys`, required) and 256 KiB.
/// - A FIFO queue (the endpoint names a `.fifo` queue) needs a `version` column: it is the
///   `MessageDeduplicationId` (decision D5).
/// - `eventbridge`: a batch holds at most 10 keys (`batch_max_keys`, required: 10 entries per
///   PutEvents) and 1 MB.
/// - `sns`: a batch holds at most 10 keys (`batch_max_keys`, required: 10 entries per
///   PublishBatch) and 256 KiB — or the topic's `MaximumMessageSize`, up to 1 MiB, as the
///   target's `vars.maximum_message_size` states it. A FIFO topic (its name ends in `.fifo`)
///   needs a `version` column: it is the `MessageDeduplicationId`, as for a FIFO queue.
/// - `kafka`: a batch holds at most the target's limit (the broker's `message.max.bytes`,
///   raised by its `vars.message_max_bytes`).
/// - `grpc`: the rule's payload columns are the item message's fields, so they are checked
///   against the target's descriptor set, and a batch is held to the target's
///   `vars.max_message_bytes` (see [`crate::targets::grpc::rule_errors`]).
/// - a plain http kind with `vars.oauth`: the token sets the `Authorization` header, so a
///   template whose own header block carries a literal one is refused (see
///   [`crate::oauth::rule_errors`]).
pub fn kind_errors(
    def: &RuleDef,
    target: &crate::model::TargetDef,
    fields: &[docs::Field],
) -> Vec<String> {
    use crate::model::Kind;
    let kind = target.kind;
    let endpoints = &target.endpoints;
    let mut out = Vec::new();
    if kind.append_only() || kind == Kind::Lambda {
        // A Lambda function cannot list what it was invoked with, so a stray listing has nothing
        // to find (it is not append-only by nature, but the listing does not exist).
        for s in &def.reset_steps {
            if matches!(s.kind, StepKind::Stray { .. }) {
                let why = if kind == Kind::Lambda {
                    "a stray cleanup needs a target that can list keys; kind lambda cannot"
                        .to_string()
                } else {
                    format!(
                        "a stray cleanup needs a target that can delete keys; kind {} only appends",
                        kind.name()
                    )
                };
                out.push(format!("reset step `{}`: {why}", s.name));
            }
        }
    }
    if kind == Kind::Lambda {
        out.extend(crate::targets::lambda::rule_errors(def, endpoints));
    }
    if kind == Kind::Amqp {
        out.extend(crate::targets::amqp::rule_errors(def.fire_per));
    }
    if kind == Kind::Smtp {
        out.extend(crate::targets::smtp::rule_errors(def.fire_per));
    }
    if kind == Kind::PubSub {
        out.extend(crate::targets::pubsub::rule_errors(def));
    }
    if matches!(
        kind,
        Kind::Http | Kind::HttpBasic | Kind::HttpBearer | Kind::HttpHeader
    ) && target.vars.contains_key("oauth")
    {
        // `vars.oauth` sets the `Authorization` header: a template whose own header block
        // carries a literal one is a second source of it (a name produced only by rendering
        // is caught at the bind, in `Target::prepare`).
        out.extend(crate::oauth::rule_errors(def));
    }
    if kind == Kind::Kafka {
        // The batch's byte limit: the target's own (the broker's `message.max.bytes`, raised
        // by its `vars.message_max_bytes` — checked at load, so it cannot fail here).
        let limit = crate::targets::kafka::message_max_bytes(&target.vars)
            .unwrap_or(crate::targets::kafka::MESSAGE_MAX_BYTES);
        out.extend(crate::targets::kafka::rule_errors(def, limit));
    }
    if kind == Kind::ServiceBus {
        // The batch's byte limit: the entity's maximum message size (256 KiB by default,
        // raised by the target's `vars.max_message_size` — checked at load, so the read
        // cannot fail here).
        let limit = crate::targets::servicebus::max_message_bytes(&target.vars)
            .unwrap_or(crate::targets::servicebus::MAX_MESSAGE_BYTES);
        out.extend(crate::targets::servicebus::rule_errors(def, limit));
    }
    if kind == Kind::RabbitMqStream {
        // One publish is one stream frame: 1 MiB, with no var to raise it (the crate sends
        // the batch as a single frame).
        out.extend(crate::targets::rabbitmq_stream::rule_errors(
            def,
            crate::targets::rabbitmq_stream::MESSAGE_MAX_BYTES,
        ));
    }
    if kind == Kind::Kinesis {
        out.extend(crate::targets::kinesis::rule_errors(def));
    }
    if kind == Kind::Sqs {
        out.extend(crate::targets::sqs::rule_errors(def, fields, endpoints));
    }
    if kind == Kind::EventBridge {
        out.extend(crate::targets::eventbridge::rule_errors(def));
    }
    if kind == Kind::Sns {
        out.extend(crate::targets::sns::rule_errors(
            def,
            fields,
            endpoints,
            &target.vars,
        ));
    }
    if kind == Kind::Grpc {
        // The rule's columns are the item message's fields: check them against the target's
        // descriptor set now, so a schema that does not fit is a rule that never started
        // rather than a flush whose documents are all refused (see [`crate::targets::grpc::rule_errors`]).
        out.extend(crate::targets::grpc::rule_errors(def, target, fields));
    }
    out
}

async fn compile_trigger(
    conn: &mut Conn,
    templates: &mut Templates,
    t: &TriggerDef,
) -> Result<Trigger> {
    let key = match &t.key {
        None => None,
        Some(src) => Some(match template::simple_key_template(src) {
            Some(lines) => KeyTemplate::Simple(lines),
            None => {
                let mut names = Vec::new();
                for (n, line) in src
                    .lines()
                    .map(str::trim)
                    .filter(|l| !l.is_empty())
                    .enumerate()
                {
                    let name = format!("key{}_{n}", t.id);
                    templates.add(&name, line, KEY_ROOTS).with_context(|| {
                        format!(
                            "trigger {} `key`, line {} (each line is a template of its own)",
                            t.id,
                            n + 1
                        )
                    })?;
                    names.push(name);
                }
                KeyTemplate::Full(names)
            }
        }),
    };
    let keys_sql = match &t.keys_sql {
        None => None,
        Some(q) => {
            let (sql, names) = sql::expand(q, |_| 1);
            let columns = names
                .iter()
                .map(|n| n.split_once('.').map_or(n.clone(), |(_, c)| c.to_string()))
                .collect();
            let (cols, key_hex) = self::columns(conn, &sql)
                .await
                .with_context(|| format!("trigger {} `keys_sql` does not prepare", t.id))?;
            if !cols.iter().any(|c| c.column == "_key") {
                bail!("trigger {} `keys_sql` returns no `_key` column", t.id);
            }
            Some(KeysSql {
                sql: sql.into(),
                columns,
                key_hex,
            })
        }
    };
    Ok(Trigger {
        def: t.clone(),
        key,
        keys_sql,
    })
}

/// Compiles `def` with its triggers; problems end up in `error` / `trigger_error`.
pub async fn compile(
    conn: &mut Conn,
    def: RuleDef,
    triggers: Vec<TriggerDef>,
    targets: &HashMap<String, std::result::Result<Arc<Target>, String>>,
) -> Rule {
    let dialect = match targets.get(&def.target) {
        Some(Ok(t)) => t.def.kind.dialect(),
        _ => crate::sqlwire::Dialect::MySql,
    };
    let mut templates = Templates::for_dialect(dialect);
    let mut errors: Vec<String> = Vec::new();
    let mut add = |templates: &mut Templates, name: &str, src: &str| {
        if let Err(e) = templates.add(name, src, ACTION_ROOTS) {
            errors.push(format!("{e:#}"));
        }
    };
    add(&mut templates, ACTION, &def.template);
    for (i, s) in def.reset_steps.iter().enumerate() {
        if let Some(t) = &s.template {
            add(&mut templates, &step_template(i), t);
        }
        if let StepKind::Stray {
            list_template: l, ..
        } = &s.kind
        {
            add(&mut templates, &list_template(i), l);
        }
    }
    let (selects, select_columns) = match compile_selects(conn, &def).await {
        Ok(s) => s,
        Err(e) => {
            errors.push(format!("selects: {e:#}"));
            (Vec::new(), Vec::new())
        }
    };
    if let Some(q) = &def.snapshot_keys_sql {
        match columns(conn, q).await {
            // The `_key` flag of the snapshot query itself is not asked: it only PRODUCES keys,
            // and every statement that CONSUMES them — the rule's `selects` and any `keys_sql` —
            // is asked its own (see [`Rule::keys_hex`]).
            Ok((c, _)) if c.iter().any(|c| c.column == "_key") => {}
            Ok(_) => errors.push("`snapshot_keys_sql` returns no `_key` column".into()),
            Err(e) => errors.push(format!("`snapshot_keys_sql` does not prepare: {e:#}")),
        }
    }
    let target = match targets.get(&def.target) {
        Some(Ok(t)) => Some(t.clone()),
        Some(Err(e)) => {
            errors.push(format!("target `{}`: {e}", def.target));
            None
        }
        None => {
            errors.push(format!("target `{}` does not exist", def.target));
            None
        }
    };
    if let Some(t) = &target {
        if t.endpoints.is_empty() {
            errors.push(format!("target `{}` has no endpoints", def.target));
        }
        errors.extend(kind_errors(&def, &t.def, &select_columns));
        if let Err(e) = t.expect.validate(conn).await {
            errors.push(format!("target `{}` `expect`: {e:#}", def.target));
        }
    }
    for (i, s) in def.reset_steps.iter().enumerate() {
        if let StepKind::Stray { keys, next, .. } = &s.kind {
            let mut exprs = vec![keys.as_str()];
            exprs.extend(next.as_deref());
            let checked = match crate::response::Values::new(&exprs) {
                Ok(v) => v.validate(conn).await,
                Err(e) => Err(e),
            };
            if let Err(e) = checked {
                errors.push(format!("`reset_steps[{i}]` `keys` / `next`: {e:#}"));
            }
        }
    }
    let mut compiled = Vec::new();
    let mut trigger_errors = Vec::new();
    for t in &triggers {
        match compile_trigger(conn, &mut templates, t).await {
            Ok(c) => compiled.push(c),
            Err(e) => trigger_errors.push(format!("{e:#}")),
        }
    }
    if triggers.is_empty() {
        tracing::debug!(rule = %def.name, "rule has no triggers");
    }
    Rule {
        // A changed target (endpoints, kind) restarts a running reset like a changed rule.
        fingerprint: format!(
            "{}|{:?}",
            def.fingerprint(),
            target.as_ref().map(|t| &t.def)
        ),
        def,
        templates,
        selects,
        triggers: compiled,
        target,
        error: (!errors.is_empty()).then(|| errors.join("; ")),
        trigger_error: (!trigger_errors.is_empty()).then(|| trigger_errors.join("; ")),
    }
}

/// A rule-load target of `kind` with one endpoint and `vars` (the tests' kind targets load).
#[cfg(test)]
fn test_target(kind: &str, endpoint: &str, vars: &str) -> crate::model::TargetDef {
    crate::model::TargetDef::from_row(&crate::model::RawTarget {
        name: "t".into(),
        kind: Some(kind.into()),
        endpoints: Some(endpoint.into()),
        vars: Some(vars.into()),
        ..Default::default()
    })
    .unwrap()
}

#[cfg(test)]
#[path = "tests/rule_kind_tests.rs"]
mod kind_tests;

#[cfg(test)]
mod pubsub_kind_tests {
    use super::*;
    use crate::model::{FirePer, RawRule, ResetStep};

    const TOPIC: &str = "gc-pubsub://lwf-test/orders";

    fn def() -> RuleDef {
        let mut d = RuleDef::placeholder(&RawRule {
            name: "r".into(),
            enabled: true,
            ..Default::default()
        });
        d.fire_per = FirePer::Batch;
        d.batch_max_keys = Some(1000);
        d
    }

    fn step(kind: StepKind, template: &str) -> ResetStep {
        ResetStep {
            name: "s".into(),
            kind,
            template: Some(template.to_string()),
        }
    }

    #[test]
    fn pubsub_refuses_stray_steps_purges_and_oversized_batches() {
        let d = def();
        assert!(kind_errors(&d, &test_target("pubsub", TOPIC, "{}"), &[]).is_empty());
        // Stray cleanup: the kind only appends (the append-only check).
        let mut s = def();
        s.reset_steps.push(step(
            StepKind::Stray {
                list_template: "GET /".into(),
                keys: "JSON_EXTRACT(body, '$.ids')".into(),
                next: None,
            },
            "POST /",
        ));
        assert_eq!(
            kind_errors(&s, &test_target("pubsub", TOPIC, "{}"), &[]).len(),
            1
        );
        // A seek, a delete or a subscription-level request in a once/snapshot step is refused.
        for bad in [
            "POST /v1/projects/p/topics/t:publish\n\n:seek",
            "DELETE /v1/projects/p/topics/t",
            "POST /v1/projects/p/subscriptions/s:seek",
            "POST /v1/projects/p/topics/t:detach",
            "POST /v1/projects/p/topics/other:publish HTTP/1.1 purge",
        ] {
            let mut r = def();
            r.reset_steps.push(step(StepKind::Once, bad));
            assert!(
                !kind_errors(&r, &test_target("pubsub", TOPIC, "{}"), &[]).is_empty(),
                "accepted {bad}"
            );
        }
        let mut ok = def();
        ok.reset_steps.push(step(
            StepKind::Once,
            "POST /v1/projects/p/topics/t:publish HTTP/1.1",
        ));
        assert!(kind_errors(&ok, &test_target("pubsub", TOPIC, "{}"), &[]).is_empty());
        // Batch limits: 1000 messages and 10 MB per publish.
        let mut none = def();
        none.batch_max_keys = None;
        assert_eq!(
            kind_errors(&none, &test_target("pubsub", TOPIC, "{}"), &[]).len(),
            1
        );
        let mut over = def();
        over.batch_max_keys = Some(1001);
        assert_eq!(
            kind_errors(&over, &test_target("pubsub", TOPIC, "{}"), &[]).len(),
            1
        );
        let mut bytes = def();
        bytes.batch_max_bytes = Some(10_000_001);
        assert_eq!(
            kind_errors(&bytes, &test_target("pubsub", TOPIC, "{}"), &[]).len(),
            1
        );
    }
}
