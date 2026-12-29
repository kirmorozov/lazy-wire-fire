//! A target at runtime: its endpoints, how a rendered action reaches each of them, and whether
//! the answer meets `expect` (a SQL condition the source database evaluates).

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::Mutex;
use std::time::Duration;

use anyhow::{anyhow, bail, Context, Result};
#[cfg(test)]
use base64::Engine as _;
use mysql_async::Pool;
use serde_json::{json, Map, Value};

use crate::allow::HostList;
use crate::aws;
use crate::aws::Sign as AwsSign;
use crate::http::{BaseUrl, Client as HttpClient, RawRequest, Response, SecretUrl};
use crate::model::{Kind, TargetDef};
use crate::response::{Expect, Row, Uses};
use crate::secrets;
use crate::targets::redis::Client as RedisClient;
use crate::tls::TlsSpec;

const USER_AGENT: &str = concat!("lazywf/", env!("CARGO_PKG_VERSION"));
/// The marker written in place of a resolved secret in operator-facing text. It is no longer
/// than the minimum secret below, so scrubbing cannot lengthen a bounded response excerpt.
const REDACTED: &str = "***";
/// Short values are not useful identifiers: replacing strings such as `abc` or `123` would
/// destroy the cause of an error. Four bytes keeps meaningful credentials while avoiding that.
const MIN_SECRET_BYTES: usize = 4;

pub struct Endpoint {
    /// `endpoint` in the template context.
    pub ctx: Value,
    pub(crate) transport: Transport,
}

pub(crate) enum Transport {
    Http {
        client: Arc<HttpClient>,
        /// Prepended to the rendered path (base URL path, or `/<bucket>` for path-style S3).
        prefix: String,
        host_header: String,
    },
    /// An http endpoint whose URL is a secret: `env://NAME` or `file:///absolute/path` (see
    /// [`crate::secrets`]), whose value is a full http(s) URL. It is resolved on every request,
    /// like the other credentials, so a rotated file applies without a reload.
    HttpSecret {
        /// The reference itself, parsed when the target was built: the hot path reads and never
        /// parses. The value it names is never kept: it is resolved, used for one request and
        /// dropped.
        reference: secrets::Reference,
        /// One keep-alive client per origin the reference has named (`scheme://host:port`). The
        /// key is the origin, never the URL: a pool entry cannot carry the secret.
        clients: Mutex<HashMap<String, Arc<HttpClient>>>,
    },
    Redis(RedisClient),
    /// One RabbitMQ endpoint (see `amqp.rs`).
    Amqp(Box<crate::targets::amqp::Client>),
    /// One SMTP endpoint (see `smtp.rs`).
    Smtp(Box<crate::targets::smtp::Client>),
    MySql(crate::sqlwire::MySqlClient),
    Pg(crate::sqlwire::PgClient),
    /// Google Cloud Pub/Sub (`src/pubsub.rs`): one publish per action.
    PubSub(Box<crate::targets::pubsub::Client>),
    /// One Kafka endpoint (`src/kafka.rs`): one produce of a batch of records per action.
    Kafka(Box<crate::targets::kafka::Client>),
    /// One RabbitMQ Stream endpoint (`src/rabbitmq_stream.rs`): one publish batch of records
    /// per action, on the stream protocol.
    RabbitMqStream(Box<crate::targets::rabbitmq_stream::Client>),
    /// One gRPC endpoint (`src/grpc/`): the rule's documents as protobuf messages on one
    /// long-lived bidirectional stream, acknowledged item by item.
    Grpc(Box<crate::targets::grpc::Client>),
    /// One Azure Service Bus endpoint (`src/servicebus.rs`): one batch of messages per
    /// action to a queue or topic, a disposition per message.
    ServiceBus(Box<crate::targets::servicebus::Client>),
}

pub struct Target {
    pub def: TargetDef,
    /// `target` in the template context: `name` and `vars` without credentials.
    pub ctx: Value,
    pub endpoints: Vec<Endpoint>,
    pub expect: Expect,
    /// Optional positional per-item results of a plain HTTP batch response.
    batch: Option<crate::targets::http_batch::Config>,
    /// SigV4 signing for the AWS kinds (`http.s3`, `sqs`, `kinesis`, `lambda`, `eventbridge`,
    /// `sns`).
    aws: Option<AwsSign>,
    /// Webhook signing for the http kinds (`src/sign.rs`); the secret is resolved on every use.
    sign: Option<crate::sign::Spec>,
    /// The OAuth 2.0 access token of a plain http target that asks for one (`vars.oauth`,
    /// `src/oauth.rs`): every action of the target carries it as `Authorization: Bearer`.
    oauth: Option<crate::oauth::Provider>,
    /// The `aws-lambda://` endpoint of a `lambda` target (its function, qualifier, invocation).
    lambda: Option<crate::targets::lambda::LambdaUrl>,
    /// The effective batch limit of a `kafka` target, when `vars.message_max_bytes` raises the
    /// kind's default (the broker's `message.max.bytes`).
    kafka: Option<usize>,
    /// The effective batch limit of a `grpc` target, when `vars.max_message_bytes` raises the
    /// kind's default (the server's own maximum message size).
    grpc: Option<usize>,
    /// The effective batch limit of a `servicebus` target, when `vars.max_message_size`
    /// raises the kind's default (the entity's maximum message size).
    servicebus: Option<usize>,
    /// The `aws-sns://` endpoint of an `sns` target and its batch byte limit.
    sns: Option<crate::targets::sns::Sns>,
    /// `LAZYWF_ALLOWED_HOSTS`, kept for the endpoints that are resolved per request: a rotated
    /// secret file must not be able to move a target to a host the operator did not allow. In
    /// the engine always present: unset is the deny-all list.
    allowed: Option<HostList>,
    /// The source database, which evaluates `expect`.
    pool: Pool,
}

/// The outcome of one item of a batch request (see [`Target::send_items`]).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Item {
    Ok,
    /// Refused on its own (`expect` not met, or the service rejected the entry).
    Rejected(String),
    /// Not sent for a reason that may pass (the service was unwell).
    Transient(String),
}

/// What one `Records[i]` of a `PutRecords` answer says, before `expect` (see
/// [`crate::targets::kinesis::kinesis_verdict`]). Kinesis answers by position: the i-th record of
/// the answer is the i-th record of the request.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RecordVerdict {
    /// No `ErrorCode`: the record was stored. `expect` decides, with the record as `body`.
    Stored(Vec<u8>),
    /// `ProvisionedThroughputExceededException`, `InternalFailure` or `ServiceUnavailable`: try
    /// again later.
    Transient(String),
    /// Any other `ErrorCode`: refused for this record.
    Rejected(String),
    /// The answer has no entry for this record: it is not known to be stored, so it waits.
    Missing,
}

/// The AWS credentials of a target's `vars`, when it gives any, parsed once for the target's
/// lifetime: an access key, its secret and the session token are read on every signature, and
/// the reference is never parsed again.
pub(crate) fn aws_refs(def: &TargetDef) -> Result<Option<aws::Refs>> {
    match (
        def_var(def, "access_key_ref"),
        def_var(def, "secret_key_ref"),
    ) {
        (Some(a), Some(s)) => Ok(Some(aws::Refs::new(
            a,
            s,
            def_var(def, "session_token_ref"),
        )?)),
        _ => Ok(None),
    }
}

/// The target refused an action; sending it again would not help.
#[derive(Debug, thiserror::Error)]
#[error("{0}")]
pub struct Rejected(pub String);

pub(crate) fn rejected(msg: String) -> anyhow::Error {
    anyhow::Error::new(Rejected(msg))
}

pub fn is_rejected(e: &anyhow::Error) -> bool {
    e.chain().any(|c| c.downcast_ref::<Rejected>().is_some())
}

/// What sending one rendered action did.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Sent {
    /// The template rendered nothing to send.
    Skipped,
    Ok,
}

/// The string a target's `vars` holds under `k`: empty is unset. The kind modules read their
/// own `vars` through this one.
pub(crate) fn var<'a>(vars: &'a Map<String, Value>, k: &str) -> Option<&'a str> {
    vars.get(k)
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
}

/// The JSON type name used in a configuration type error.
pub(crate) fn json_type_name(v: &Value) -> &'static str {
    match v {
        Value::Null => "null",
        Value::Bool(_) => "boolean",
        Value::Number(_) => "number",
        Value::String(_) => "string",
        Value::Array(_) => "array",
        Value::Object(_) => "object",
    }
}

/// A present string setting, with missing and null retaining their unset meaning.
///
/// This is deliberately separate from [`var`]: `var` also hides wrong types, while load
/// validation must say which JSON type was found. Empty strings are returned unchanged so each
/// setting can keep its existing empty-string semantics.
pub(crate) fn string_value<'a>(v: Option<&'a Value>, path: &str) -> Result<Option<&'a str>> {
    match v {
        None | Some(Value::Null) => Ok(None),
        Some(Value::String(s)) => Ok(Some(s)),
        Some(other) => bail!("{path} must be a string, found a {}", json_type_name(other)),
    }
}

/// A `vars` string setting with the same missing/null and empty-string rules as above.
pub(crate) fn string_var<'a>(vars: &'a Map<String, Value>, k: &str) -> Result<Option<&'a str>> {
    string_value(vars.get(k), &format!("vars.{k}"))
}

pub(crate) fn def_var<'a>(def: &'a TargetDef, k: &str) -> Option<&'a str> {
    var(&def.vars, k)
}

/// One http request with its endpoint resolved: the client that owns the connection, the
/// request the template rendered, and the two ways a message may name it.
///
/// A secret endpoint's URL is not part of this. Its path and query join the request line only as
/// the bytes are written ([`Client::send_to`]), and both message forms name the endpoint by its
/// origin alone ([`BaseUrl::origin`]), so a log line at any level, `/status` and `last_error`
/// see `POST https://hooks.example.test/…` and nothing more. Every place that names an http
/// request goes through these two fields: that is the one redacting display.
pub(crate) struct HttpRequest {
    client: Arc<HttpClient>,
    req: RawRequest,
    /// The endpoint's own path and query, for an endpoint whose URL is a secret.
    secret: Option<SecretUrl>,
    /// The endpoint as a message may name it: its base URL, or its origin and an ellipsis
    /// (`https://hooks.example.test/…`) when its URL is a secret.
    url: String,
    /// `<METHOD> <url>`: what a connection error names.
    at: String,
    /// `<METHOD> <url><target>`: what a status or an unmet `expect` names. For a secret endpoint
    /// this is `at` — the target is the secret.
    pub(crate) at_target: String,
}

impl HttpRequest {
    pub(crate) async fn send(&self, timeout: Duration) -> Result<Response> {
        match &self.secret {
            // The secret path and query exist for these bytes and for nowhere else.
            Some(url) => {
                self.client
                    .send_to(&self.req, &url.target(&self.req.target), timeout)
                    .await
            }
            None => self.client.send(&self.req, timeout).await,
        }
    }
}

/// Every endpoint's host (the `ctx` host: the name or IP literal lazywf connects to) and port
/// must match the allow-list. The first one that does not names the host and the setting. A
/// `kafka` endpoint's `ctx` lists every broker of its set (the `brokers` array) alongside the
/// first one. A secret endpoint's `ctx` holds the host of the URL its reference held when the
/// target was loaded; every request checks the resolved host again (see [`Target::http_bind`]).
fn check_allowed(list: &HostList, endpoints: &[Endpoint]) -> Result<()> {
    for ep in endpoints {
        let mut hosts = vec![(
            ep.ctx["host"].as_str().unwrap_or_default().to_string(),
            ep.ctx["port"]
                .as_u64()
                .and_then(|p| u16::try_from(p).ok())
                .unwrap_or(0),
        )];
        if let Some(bs) = ep.ctx["brokers"].as_array() {
            for b in bs {
                hosts.push((
                    b["host"].as_str().unwrap_or_default().to_string(),
                    b["port"]
                        .as_u64()
                        .and_then(|p| u16::try_from(p).ok())
                        .unwrap_or(0),
                ));
            }
        }
        for (host, port) in hosts {
            check_host(list, &host, port)?;
        }
    }
    Ok(())
}

/// The operator's allow-list applied to one outbound host (also the token host of an oauth
/// target, see [`crate::oauth`]). One host, with the message every refusal of it uses (at load
/// and on a request): the host and the setting, nothing else — a caller that resolves a secret
/// URL must be able to say this without naming the URL. An unset setting (the deny-all list)
/// says so and names the opt-out, so a refused target tells the operator what to set.
pub(crate) fn check_host(list: &HostList, host: &str, port: u16) -> Result<()> {
    if list.is_deny_all() {
        bail!(
            "endpoint host `{host}` (port {port}): LAZYWF_ALLOWED_HOSTS is not set, so target \
             egress is denied; list the host in LAZYWF_ALLOWED_HOSTS, or set it to `*` to \
             allow any host"
        );
    }
    if !list.allows(host, port) {
        bail!("endpoint host `{host}` (port {port}) is not in LAZYWF_ALLOWED_HOSTS");
    }
    Ok(())
}

/// The URL behind a secret endpoint's reference, resolved and checked. `reference` is what an
/// error names: the value it holds is the secret and never appears in a message.
fn secret_url(reference: &secrets::Reference) -> Result<SecretUrl> {
    let value = reference
        .read()
        .with_context(|| format!("endpoint `{reference}`"))?;
    SecretUrl::parse(&value).with_context(|| format!("endpoint `{reference}`"))
}

/// The keep-alive client of a secret endpoint's origin: one per `scheme://host:port`, never one
/// per URL, so nothing cached here can carry the secret part of it. A reference that keeps
/// naming new origins is bounded by replacing the pool rather than growing without end.
fn secret_client(
    clients: &Mutex<HashMap<String, Arc<HttpClient>>>,
    url: &SecretUrl,
    tls: &TlsSpec,
) -> Result<Arc<HttpClient>> {
    let key = format!(
        "{}://{}",
        if url.base.secure { "https" } else { "http" },
        url.base.host_header()
    );
    // Poisoned or not. The map is read first, and a client that is not in it is built a few lines
    // below, so what a task that died holding this lock can leave is one client rebuilt on the next
    // call (and the cap clears the pool wholesale anyway). Locking it was a second panic on every
    // send to a secret endpoint.
    let mut pool = clients.lock().unwrap_or_else(|e| e.into_inner());
    if let Some(client) = pool.get(&key) {
        return Ok(client.clone());
    }
    if pool.len() >= 16 {
        pool.clear();
    }
    let client = Arc::new(HttpClient::new(url.base.clone(), tls)?);
    pool.insert(key, client.clone());
    Ok(client)
}

impl Target {
    /// Loads a target. Every endpoint's effective host and port must match the allow-list
    /// (`LAZYWF_ALLOWED_HOSTS`), or the target is refused: since 0.3.0 the list is never absent
    /// in the engine (unset means deny all; see [`HostList::deny_all`]). `None` skips the check
    /// and is for tests that carry no operator setting.
    pub fn new(def: TargetDef, pool: Pool, allowed: Option<&HostList>) -> Result<Arc<Target>> {
        let expect = Expect::new(def.expect.as_deref()).context("`expect`")?;
        let batch = crate::targets::http_batch::from_def(&def)?;
        let mut endpoints = Vec::new();
        let mut aws_rt = None;
        let mut lambda_url = None;
        let mut sns = None;
        match def.kind {
            Kind::MySql | Kind::PgSql => {
                for e in &def.endpoints {
                    let (ctx, transport) = crate::targets::sql::new(&def, e)?;
                    endpoints.push(Endpoint { ctx, transport });
                }
            }
            Kind::Amqp => {
                for e in &def.endpoints {
                    let (ctx, client) = crate::targets::amqp::Client::new(&def, e)?;
                    endpoints.push(Endpoint {
                        ctx,
                        transport: Transport::Amqp(Box::new(client)),
                    });
                }
            }
            Kind::Smtp => {
                for e in &def.endpoints {
                    let (ctx, client) = crate::targets::smtp::Client::new(&def, e)?;
                    endpoints.push(Endpoint {
                        ctx,
                        transport: Transport::Smtp(Box::new(client)),
                    });
                }
            }
            Kind::Redis => {
                for e in &def.endpoints {
                    let (ctx, client) = crate::targets::redis::new(&def, e)?;
                    endpoints.push(Endpoint {
                        ctx,
                        transport: Transport::Redis(client),
                    });
                }
            }
            Kind::HttpS3 => {
                let (eps, sign) = crate::targets::s3::build(&def)?;
                for (ctx, transport) in eps {
                    endpoints.push(Endpoint { ctx, transport });
                }
                aws_rt = Some(sign);
            }
            Kind::PubSub => {
                // from_row: exactly one `gc-pubsub://` endpoint (the publish path is built from it).
                let client = crate::targets::pubsub::Client::new(&def)?;
                endpoints.push(Endpoint {
                    ctx: client.ctx(),
                    transport: Transport::PubSub(Box::new(client)),
                });
            }
            Kind::Kinesis => {
                let (ctx, transport, sign) = crate::targets::kinesis::build(&def)?;
                endpoints.push(Endpoint { ctx, transport });
                aws_rt = Some(sign);
            }
            Kind::Sqs => {
                let (ctx, transport, sign) = crate::targets::sqs::build(&def)?;
                endpoints.push(Endpoint { ctx, transport });
                aws_rt = Some(sign);
            }
            Kind::Lambda => {
                let (ctx, transport, sign, url) = crate::targets::lambda::build(&def)?;
                endpoints.push(Endpoint { ctx, transport });
                aws_rt = Some(sign);
                lambda_url = Some(url);
            }
            Kind::EventBridge => {
                let (ctx, transport, sign) = crate::targets::eventbridge::build(&def)?;
                endpoints.push(Endpoint { ctx, transport });
                aws_rt = Some(sign);
            }
            Kind::Sns => {
                let (ctx, transport, sign, topic) = crate::targets::sns::build(&def)?;
                endpoints.push(Endpoint { ctx, transport });
                aws_rt = Some(sign);
                sns = Some(topic);
            }
            Kind::Kafka => {
                // from_row: exactly one endpoint, `kafka(s)://<broker>[:port][,…]/<topic>` —
                // one broker set and the topic the records of an action go to.
                for e in &def.endpoints {
                    let (ctx, client) = crate::targets::kafka::Client::new(&def, e)?;
                    endpoints.push(Endpoint {
                        ctx,
                        transport: Transport::Kafka(Box::new(client)),
                    });
                }
            }
            Kind::RabbitMqStream => {
                // from_row: exactly one endpoint, `rabbitmq-stream(+tls)://<host>[:port]/
                // [vhost/]stream` — one node and the stream (or super stream) the records of
                // an action go to.
                for e in &def.endpoints {
                    let (ctx, client) = crate::targets::rabbitmq_stream::Client::new(&def, e)?;
                    endpoints.push(Endpoint {
                        ctx,
                        transport: Transport::RabbitMqStream(Box::new(client)),
                    });
                }
            }
            Kind::Grpc => {
                // from_row: exactly one endpoint, `grpc(s)://<host>[:port]/<Service>/<Method>`.
                // The descriptor set, the item type and the method's shape are all read here,
                // so a schema that does not fit is a target that never started and says so
                // (see `grpc::Client::new`); the stream itself is opened per flush.
                for e in &def.endpoints {
                    let (ctx, client) = crate::targets::grpc::Client::new(&def, e)?;
                    endpoints.push(Endpoint {
                        ctx,
                        transport: Transport::Grpc(Box::new(client)),
                    });
                }
            }
            Kind::ServiceBus => {
                // from_row: exactly one endpoint, `sb://<namespace>.servicebus.windows.net/
                // <queue-or-topic>` (or a plain host with a port for a local broker).
                for e in &def.endpoints {
                    let (ctx, client) = crate::targets::servicebus::Client::new(&def, e)?;
                    endpoints.push(Endpoint {
                        ctx,
                        transport: Transport::ServiceBus(Box::new(client)),
                    });
                }
            }
            _ => {
                // The plain http kinds. An endpoint is an address, or a reference whose value is
                // the full URL — for an incoming webhook the URL *is* the credential, so it
                // belongs behind `env://` / `file://` like any other secret.
                for e in &def.endpoints {
                    if !secrets::is_reference(e) {
                        let base = BaseUrl::parse(e)?;
                        let ctx = json!({"host": base.host, "port": base.port, "url": base.url()});
                        let host_header = base.host_header();
                        let prefix = base.base.clone();
                        let client = Arc::new(HttpClient::new(base, &def.tls)?);
                        endpoints.push(Endpoint {
                            ctx,
                            transport: Transport::Http {
                                client,
                                prefix,
                                host_header,
                            },
                        });
                        continue;
                    }
                    // Resolved once here to check the form and the allow-list; every request
                    // resolves it again, so a rotated file applies without a reload. The parse is
                    // done now and kept: a send reads the value and does not parse.
                    let reference = secrets::parse(e)?
                        .ok_or_else(|| secrets::not_reference("`endpoints`", e))?;
                    let url = secret_url(&reference)?;
                    let ctx = json!({
                        "host": url.base.host,
                        "port": url.base.port,
                        // The origin alone: a template cannot reach past it (see `BaseUrl::origin`).
                        "url": url.base.origin(),
                    });
                    endpoints.push(Endpoint {
                        ctx,
                        transport: Transport::HttpSecret {
                            reference,
                            clients: Mutex::new(HashMap::new()),
                        },
                    });
                }
            }
        }
        if let Some(list) = allowed {
            check_allowed(list, &endpoints)?;
        }
        let sign = crate::sign::spec(&def.vars)?;
        // The token source of `vars.oauth`: `TargetDef::from_row` has refused the setting on
        // any other kind, and refused an unusable shape on these four.
        let oauth = crate::oauth::Provider::new(&def, allowed)?;
        let ctx = json!({"name": def.name, "vars": def.template_vars()});
        let kafka = (def.kind == Kind::Kafka)
            .then(|| crate::targets::kafka::message_max_bytes(&def.vars))
            .and_then(|r| r.ok());
        let grpc = (def.kind == Kind::Grpc)
            .then(|| crate::targets::grpc::options(&def.vars).map(|o| o.max_message_bytes))
            .and_then(|r| r.ok());
        let servicebus = (def.kind == Kind::ServiceBus)
            .then(|| crate::targets::servicebus::max_message_bytes(&def.vars))
            .and_then(|r| r.ok());
        Ok(Arc::new(Target {
            def,
            ctx,
            endpoints,
            expect,
            batch,
            aws: aws_rt,
            sign,
            oauth,
            lambda: lambda_url,
            kafka,
            grpc,
            servicebus,
            sns,
            allowed: allowed.cloned(),
            pool,
        }))
    }

    /// Whether this kind's answer to a batch says per item what happened (see `send_items`).
    pub fn reports_items(&self) -> bool {
        self.def.kind.reports_items() || self.batch.is_some()
    }

    /// The largest rendered action this target takes, when it has one: the kind's own limit, the
    /// payload limit of the Lambda invocation (6 MB sync, 1 MB event), the `kafka` target's
    /// broker limit raised by `vars.message_max_bytes`, or the `sns` target's topic
    /// `MaximumMessageSize` stated by `vars.maximum_message_size`.
    pub fn batch_bytes_limit(&self) -> Option<usize> {
        if let Some(n) = self.kafka {
            return Some(n);
        }
        if let Some(n) = self.grpc {
            return Some(n);
        }
        if let Some(n) = self.servicebus {
            return Some(n);
        }
        if let Some(s) = &self.sns {
            return Some(s.max_bytes);
        }
        match &self.lambda {
            Some(u) => Some(u.payload_limit()),
            None => self.def.kind.batch_bytes_limit(),
        }
    }

    /// A non-2xx answer of an AWS kind whose error code says "not now" (throttling,
    /// unavailable), whatever the status (AWS JSON errors come as HTTP 400).
    pub(crate) fn aws_throttled(&self, headers: &[(String, String)], body: &[u8]) -> bool {
        self.aws.is_some()
            && aws::error_code(headers, body).is_some_and(|c| aws::transient_code(&c))
    }

    pub fn is_http(&self) -> bool {
        self.def.kind.is_http()
    }

    /// Sends one rendered action to endpoint `ep` and checks `expect`. An error wrapping
    /// [`Rejected`] means the target refused this action (it would refuse it again); any
    /// other error is transient (the target or the way to it is unwell).
    pub async fn send(&self, ep: usize, rendered: &str) -> Result<Sent> {
        self.send_inner(ep, rendered)
            .await
            .map_err(|e| self.scrub_error(e))
    }

    async fn send_inner(&self, ep: usize, rendered: &str) -> Result<Sent> {
        let Some(endpoint) = self.endpoints.get(ep) else {
            bail!("endpoint {ep} of target `{}` is gone", self.def.name);
        };
        if self.def.kind == Kind::Lambda {
            // A lambda answers per item (see `send_items`); one action on its own cannot name
            // the items it lists, so any listed item is a transient failure here.
            return match crate::targets::lambda::lambda_invoke(
                self,
                &self.pool,
                ep,
                self.lambda.as_ref(),
                rendered,
            )
            .await?
            {
                None => Ok(Sent::Skipped),
                Some(failed) if failed.is_empty() => Ok(Sent::Ok),
                Some(failed) => Err(anyhow!(
                    "batchItemFailures lists {failed:?}: the action is not confirmed"
                )),
            };
        }
        match &endpoint.transport {
            Transport::Http { .. } | Transport::HttpSecret { .. } => {
                let req = match RawRequest::parse(rendered) {
                    Ok(Some(r)) => r,
                    Ok(None) => return Ok(Sent::Skipped),
                    Err(e) => return Err(rejected(format!("the rendered request: {e:#}"))),
                };
                let h = self.http_bind(endpoint, req).await?;
                let resp = h
                    .send(self.def.timeout)
                    .await
                    .with_context(|| h.at.clone())?;
                // A 401 while `vars.oauth` is set speaks about the access token, not about this
                // message: whatever `expect` says, no key is refused for it. The cached token is
                // dropped, so the next attempt presents a new one.
                if let Some(o) = &self.oauth {
                    if resp.status == 401 {
                        o.invalidate();
                        return Err(anyhow!(
                            "{}: 401 with the oauth access token: it is dropped and a new one \
                             will be fetched; the endpoint said: {}",
                            h.at_target,
                            self.scrub(&resp.body_snippet())
                        ));
                    }
                }
                let verdict = self
                    .expect
                    .http(&self.pool, resp.status, &resp.headers, &resp.body)
                    .await
                    .with_context(|| h.at_target.clone())?;
                if let Err(e) = verdict {
                    let msg = self.scrub(&format!("{}: {e}: {}", h.at_target, resp.body_snippet()));
                    // 5xx, 408 and 429 say "not now", and so do AWS throttling codes; other
                    // refusals are about this request.
                    let transient = resp.status >= 500
                        || matches!(resp.status, 408 | 429)
                        || self.aws_throttled(&resp.headers, &resp.body);
                    return Err(if transient {
                        anyhow!(msg)
                    } else {
                        rejected(msg)
                    });
                }
                Ok(Sent::Ok)
            }
            Transport::Amqp(client) => {
                crate::targets::amqp::send(client, rendered, &self.expect, &self.pool).await
            }
            Transport::Smtp(client) => {
                crate::targets::smtp::send(client, rendered, &self.expect, &self.pool).await
            }
            Transport::Redis(client) => {
                crate::targets::redis::send(
                    client,
                    rendered,
                    self.def.timeout,
                    &self.expect,
                    &self.pool,
                )
                .await
            }
            Transport::PubSub(client) => {
                crate::targets::pubsub::send(
                    client,
                    rendered,
                    self.def.timeout,
                    &self.expect,
                    &self.pool,
                )
                .await
            }
            Transport::Kafka(client) => {
                // A `once` reset step: no keys, the records take partition 0 (see `kafka.rs`).
                crate::targets::kafka::send(client, rendered, &self.expect, &self.pool).await
            }
            Transport::RabbitMqStream(client) => {
                // A `once` reset step: no keys, no `lazywf_key` property (see
                // `rabbitmq_stream.rs`).
                crate::targets::rabbitmq_stream::send(client, rendered, &self.expect, &self.pool)
                    .await
            }
            Transport::Grpc(client) => {
                crate::targets::grpc::send(client, rendered, &self.expect, &self.pool).await
            }
            Transport::ServiceBus(client) => {
                // A `once` reset step: no keys, the messages carry no key (see `servicebus.rs`).
                crate::targets::servicebus::send(client, rendered, &self.expect, &self.pool).await
            }
            Transport::MySql(_) | Transport::Pg(_) => {
                crate::targets::sql::send(
                    &endpoint.transport,
                    rendered,
                    self.def.timeout,
                    &self.expect,
                    &self.pool,
                )
                .await
            }
        }
    }

    /// Sends a listing request (stray reset steps) and returns the response as the row `r`
    /// with the columns in `uses`: http must answer 2xx (and JSON when `body` is read), redis
    /// any reply but an error, SQL targets give their rows as `body`.
    pub async fn fetch(&self, ep: usize, rendered: &str, uses: Uses) -> Result<Row> {
        self.fetch_inner(ep, rendered, uses)
            .await
            .map_err(|e| self.scrub_error(e))
    }

    async fn fetch_inner(&self, ep: usize, rendered: &str, uses: Uses) -> Result<Row> {
        let Some(endpoint) = self.endpoints.get(ep) else {
            bail!("endpoint {ep} of target `{}` is gone", self.def.name);
        };
        match &endpoint.transport {
            Transport::Http { .. } | Transport::HttpSecret { .. } => {
                let req = RawRequest::parse(rendered)?
                    .ok_or_else(|| anyhow!("the list template rendered nothing"))?;
                let h = self.http_bind(endpoint, req).await?;
                let resp = h.send(self.def.timeout).await?;
                // As in `send`: a 401 is the credential being refused, never the listing.
                if let Some(o) = &self.oauth {
                    if resp.status == 401 {
                        o.invalidate();
                        bail!(
                            "{}: 401 with the oauth access token: it is dropped and a new one \
                             will be fetched; the endpoint said: {}",
                            h.at_target,
                            self.scrub(&resp.body_snippet())
                        );
                    }
                }
                if !(200..300).contains(&resp.status) {
                    bail!(
                        "{}: status {}: {}",
                        h.at_target,
                        resp.status,
                        self.scrub(&resp.body_snippet())
                    );
                }
                if uses.body && serde_json::from_slice::<Value>(&resp.body).is_err() {
                    bail!(
                        "the listing response is not JSON: {}",
                        self.scrub(&resp.body_snippet())
                    );
                }
                Ok(Row::http(uses, resp.status, &resp.headers, &resp.body))
            }
            Transport::Amqp(_) => bail!("kind amqp appends: it cannot list keys"),
            Transport::Smtp(_) => bail!("kind smtp appends: it cannot list keys"),
            Transport::Redis(client) => {
                crate::targets::redis::fetch(client, rendered, self.def.timeout, uses).await
            }
            Transport::PubSub(_) => {
                bail!("pubsub targets only publish: a listing is refused")
            }
            Transport::Kafka(_) => bail!("kind kafka appends: it cannot list keys"),
            Transport::RabbitMqStream(_) => {
                bail!("kind rabbitmq-stream appends: it cannot list keys")
            }
            Transport::Grpc(_) => bail!("kind grpc pushes: it cannot list keys"),
            Transport::ServiceBus(_) => bail!("kind servicebus appends: it cannot list keys"),
            Transport::MySql(_) | Transport::Pg(_) => {
                crate::targets::sql::fetch(&endpoint.transport, rendered, self.def.timeout, uses)
                    .await
            }
        }
    }

    /// Sends one batch request whose answer says per item (`SendMessageBatch`-style: `Successful`
    /// and `Failed` entries with the `Id` of the item, the index of its key; a Lambda's
    /// `batchItemFailures` naming the key). `keys[i]` is item `i`. Returns one [`Item`] per item,
    /// in order. `Err`: the whole request was refused (rejected) or failed (transient), as for
    /// [`Target::send`]; the items then have no outcome of their own.
    pub async fn send_items(
        &self,
        ep: usize,
        rendered: &str,
        keys: &[String],
    ) -> Result<Vec<Item>> {
        self.send_items_inner(ep, rendered, keys)
            .await
            .map(|items| self.scrub_items(items))
            .map_err(|e| self.scrub_error(e))
    }

    async fn send_items_inner(
        &self,
        ep: usize,
        rendered: &str,
        keys: &[String],
    ) -> Result<Vec<Item>> {
        let n = keys.len();
        if self.def.kind == Kind::Lambda {
            return match crate::targets::lambda::lambda_invoke(
                self,
                &self.pool,
                ep,
                self.lambda.as_ref(),
                rendered,
            )
            .await?
            {
                None => Ok(vec![Item::Ok; n]),
                Some(failed) => crate::targets::lambda::lambda_items(&failed, keys),
            };
        }
        if self.def.kind == Kind::Kafka {
            let Some(endpoint) = self.endpoints.get(ep) else {
                bail!("endpoint {ep} of target `{}` is gone", self.def.name);
            };
            let Transport::Kafka(client) = &endpoint.transport else {
                bail!("target `{}` is not a kafka target", self.def.name);
            };
            return crate::targets::kafka::send_items(
                client,
                rendered,
                keys,
                &self.expect,
                &self.pool,
            )
            .await;
        }
        if self.def.kind == Kind::RabbitMqStream {
            let Some(endpoint) = self.endpoints.get(ep) else {
                bail!("endpoint {ep} of target `{}` is gone", self.def.name);
            };
            let Transport::RabbitMqStream(client) = &endpoint.transport else {
                bail!("target `{}` is not a rabbitmq-stream target", self.def.name);
            };
            return crate::targets::rabbitmq_stream::send_items(
                client,
                rendered,
                keys,
                &self.expect,
                &self.pool,
            )
            .await;
        }
        if self.def.kind == Kind::Grpc {
            let Some(endpoint) = self.endpoints.get(ep) else {
                bail!("endpoint {ep} of target `{}` is gone", self.def.name);
            };
            let Transport::Grpc(client) = &endpoint.transport else {
                bail!("target `{}` is not a grpc target", self.def.name);
            };
            return crate::targets::grpc::send_items(
                client,
                rendered,
                keys,
                &self.expect,
                &self.pool,
            )
            .await;
        }
        if self.def.kind == Kind::ServiceBus {
            let Some(endpoint) = self.endpoints.get(ep) else {
                bail!("endpoint {ep} of target `{}` is gone", self.def.name);
            };
            let Transport::ServiceBus(client) = &endpoint.transport else {
                bail!("target `{}` is not a servicebus target", self.def.name);
            };
            return crate::targets::servicebus::send_items(
                client,
                rendered,
                keys,
                &self.expect,
                &self.pool,
            )
            .await;
        }
        self.send_batch_http(ep, rendered, n).await
    }

    /// The HTTP front of [`Target::send_items`], for every kind without its own
    /// [`crate::targets`] module: parses the rendered request, refuses a transport that does not
    /// answer per item, pre-checks the kinds that must be checked before the bytes go out, and
    /// sends the batch. The body is the tail `send_items` used to end with, unchanged; `n` is
    /// `keys.len()`, as the dispatcher computed it before the call.
    async fn send_batch_http(&self, ep: usize, rendered: &str, n: usize) -> Result<Vec<Item>> {
        let Some(endpoint) = self.endpoints.get(ep) else {
            bail!("endpoint {ep} of target `{}` is gone", self.def.name);
        };
        let secret_http =
            self.batch.is_some() && matches!(&endpoint.transport, Transport::HttpSecret { .. });
        if !matches!(&endpoint.transport, Transport::Http { .. }) && !secret_http {
            bail!("target `{}` does not answer per item", self.def.name);
        }
        let req = match RawRequest::parse(rendered) {
            Ok(Some(r)) => r,
            Ok(None) => return Ok(vec![Item::Ok; n]),
            Err(e) => return Err(rejected(format!("the rendered request: {e:#}"))),
        };
        if self.def.kind == Kind::EventBridge {
            // The batch is answered by position: check the rendered entries before the request
            // goes out (see [`crate::targets::eventbridge::eventbridge_entries_ok`]).
            if let Err(why) = crate::targets::eventbridge::eventbridge_entries_ok(&req.body, n) {
                return Err(rejected(format!("the rendered request: {why}")));
            }
        }
        if self.def.kind == Kind::Sns {
            crate::targets::sns::pre_check(&self.sns, &req.body, n)?;
        }
        let h = self.http_bind(endpoint, req).await?;
        let resp = h
            .send(self.def.timeout)
            .await
            .with_context(|| h.at.clone())?;
        if !(200..300).contains(&resp.status) {
            let msg = format!(
                "{}: status {}: {}",
                h.at_target,
                resp.status,
                resp.body_snippet()
            );
            let transient = resp.status >= 500
                || matches!(resp.status, 408 | 429)
                || self.aws_throttled(&resp.headers, &resp.body);
            return Err(if transient {
                anyhow!(msg)
            } else {
                rejected(msg)
            });
        }
        if let Some(config) = &self.batch {
            return crate::targets::http_batch::items(
                &resp.body,
                n,
                config,
                &self.expect,
                &self.pool,
                &resp.headers,
                &h.url,
            )
            .await;
        }
        let answer: Value = if self.def.kind == Kind::Sns {
            // `PublishBatch` is the query protocol, whose answer is XML: read into the same
            // `Successful`/`Failed` shape the mapping below reads (see
            // [`crate::targets::sns::batch_answer`]).
            crate::targets::sns::batch_answer(&resp.body).with_context(|| {
                format!(
                    "{}: the answer is not a PublishBatchResult: {}",
                    h.at,
                    resp.body_snippet()
                )
            })?
        } else {
            serde_json::from_slice(&resp.body).with_context(|| {
                format!("{}: the answer is not JSON: {}", h.at, resp.body_snippet())
            })?
        };
        if self.def.kind == Kind::Kinesis {
            return crate::targets::kinesis::records_items(
                &answer,
                n,
                &self.expect,
                &self.pool,
                resp.status,
                &resp.headers,
                &h.url,
            )
            .await;
        }
        if self.def.kind == Kind::EventBridge {
            return crate::targets::eventbridge::entries_items(
                &answer,
                n,
                &self.expect,
                &self.pool,
                resp.status,
                &resp.headers,
                &h.url,
            )
            .await;
        }
        aws::batch_items(
            &answer,
            n,
            &self.expect,
            &self.pool,
            resp.status,
            &resp.headers,
            &h.url,
        )
        .await
    }

    /// Resolves `endpoint` and prepares `req` for it: the URL, the `Host` header, the kind's
    /// credential, the webhook signature. An endpoint whose URL is a secret is resolved here, on
    /// every request (so a rotated file applies), its host is checked against the allow-list
    /// again, and the answer names it by its origin only: the path and the query join the request
    /// line as [`HttpRequest::send`] writes the bytes, and reach no message.
    /// The one scrubbing boundary for text leaving a target. OAuth and Pub/Sub keep their own
    /// cached-token scrubs (those tokens are private to their providers); every reference-backed
    /// credential and the secret endpoint's path and query are added here. Values are replaced
    /// longest first so an overlapping credential cannot leave a shorter fragment behind.
    fn scrub(&self, s: &str) -> String {
        let mut masked = match &self.oauth {
            Some(o) => o.scrub(s),
            None => s.to_string(),
        };
        for endpoint in &self.endpoints {
            if let Transport::PubSub(client) = &endpoint.transport {
                masked = client.scrub(&masked);
            }
        }
        let mut values = self.secret_values();
        values.sort();
        values.dedup();
        values.sort_by_key(|a| std::cmp::Reverse(a.len()));
        for value in values {
            if value.len() >= MIN_SECRET_BYTES {
                masked = masked.replace(&value, REDACTED);
            }
        }
        masked
    }

    /// The resolved values this target can put into an error. References are read again rather
    /// than cached so a rotated file or environment value is scrubbed too. Sensitive literal
    /// fields are included as well; non-sensitive literals are left alone. A secret endpoint
    /// contributes its path and query, including their individual components when a server
    /// echoes only part of the URL. Read or parse failures are deliberately ignored: scrubbing
    /// must not create a new error that quotes the reference or its value.
    fn secret_values(&self) -> Vec<String> {
        let mut values = Vec::new();
        for (key, value) in &self.def.vars {
            let Some(raw) = value.as_str() else {
                continue;
            };
            let sensitive = self.def.kind.secret_vars().contains(&key.as_str());
            if !sensitive && !secrets::is_reference(raw) {
                continue;
            }
            if let Ok(resolved) = secrets::resolve(raw) {
                values.push(resolved);
            }
        }
        for endpoint in &self.endpoints {
            let Transport::HttpSecret { reference, .. } = &endpoint.transport else {
                continue;
            };
            let Ok(resolved) = reference.read() else {
                continue;
            };
            let Ok(url) = SecretUrl::parse(&resolved) else {
                continue;
            };
            values.push(url.path.clone());
            let path = url.path.trim_start_matches('/');
            values.push(path.to_string());
            values.extend(
                path.split('/')
                    .filter(|part| !part.is_empty())
                    .map(str::to_string),
            );
            values.push(url.query.clone());
            for part in url.query.split('&').filter(|part| !part.is_empty()) {
                values.push(part.to_string());
                if let Some((_, value)) = part.split_once('=') {
                    values.push(value.to_string());
                }
            }
        }
        values
    }

    /// Scrub the complete error chain, not only its outer context. Keep the refusal bit: the
    /// dispatcher uses it to decide whether an item may be retried.
    fn scrub_error(&self, e: anyhow::Error) -> anyhow::Error {
        let refusal = is_rejected(&e);
        let text = self.scrub(&format!("{e:#}"));
        if refusal {
            rejected(text)
        } else {
            anyhow!(text)
        }
    }

    /// Per-item outcomes carry server-provided reasons too, so they cross the same boundary.
    fn scrub_items(&self, items: Vec<Item>) -> Vec<Item> {
        items
            .into_iter()
            .map(|item| match item {
                Item::Ok => Item::Ok,
                Item::Rejected(text) => Item::Rejected(self.scrub(&text)),
                Item::Transient(text) => Item::Transient(self.scrub(&text)),
            })
            .collect()
    }

    pub(crate) async fn http_bind(
        &self,
        endpoint: &Endpoint,
        req: RawRequest,
    ) -> Result<HttpRequest> {
        match &endpoint.transport {
            Transport::Http {
                client,
                prefix,
                host_header,
            } => {
                let req = self.prepare(req, prefix, host_header).await?;
                let url = client.base.url();
                Ok(HttpRequest {
                    at: format!("{} {url}", req.method),
                    at_target: format!("{} {url}{}", req.method, req.target),
                    client: client.clone(),
                    req,
                    secret: None,
                    url,
                })
            }
            Transport::HttpSecret { reference, clients } => {
                let url = secret_url(reference)?;
                if let Some(list) = &self.allowed {
                    // Refused, not waited out: a host the operator did not allow will not start
                    // allowing this target, whatever the file says later.
                    check_host(list, &url.base.host, url.base.port)
                        .map_err(|e| rejected(e.to_string()))?;
                }
                let host_header = url.base.host_header();
                // No prefix: the endpoint's path belongs to the request line, not in front of it.
                let req = self.prepare(req, "", &host_header).await?;
                let client = secret_client(clients, &url, &self.def.tls)?;
                let url_shown = url.base.origin();
                let at = format!("{} {url_shown}", req.method);
                Ok(HttpRequest {
                    // The target is the secret: a message stops at the origin.
                    at_target: at.clone(),
                    client,
                    req,
                    secret: Some(url),
                    url: url_shown,
                    at,
                })
            }
            _ => bail!("target `{}` is not an http target", self.def.name),
        }
    }

    async fn prepare(
        &self,
        mut req: RawRequest,
        prefix: &str,
        host_header: &str,
    ) -> Result<RawRequest> {
        if req.header("user-agent").is_none() {
            req.set_header("User-Agent", USER_AGENT.to_string());
        }
        if let Some(a) = &self.aws {
            let c = a.provider.get().await?;
            aws::sign(
                &mut req,
                host_header,
                prefix,
                &a.region,
                a.service,
                &c,
                crate::time::unix_now(),
            )?;
            return Ok(req);
        }
        if !prefix.is_empty() && req.target.starts_with('/') {
            req.target = format!("{prefix}{}", req.target);
        }
        if req.header("host").is_none() {
            req.set_header("Host", host_header.to_string());
        }
        // Read the raw `vars` entry, not `def_var`: a present-but-empty credential must render as
        // the empty string, exactly as a literal empty password did before 0.3.0, and `def_var`
        // reads empty as unset. Follows `TargetDef::from_row`'s provisional ruling (an empty
        // credential is accepted for now) and is the only other line it touches: a field that is
        // truly absent is still the `vars.{k} is missing` error.
        let get = |k: &str| -> Result<String> {
            match self.def.vars.get(k).and_then(Value::as_str) {
                Some(v) => secrets::resolve(v).with_context(|| format!("vars.{k}")),
                None => Err(anyhow!("vars.{k} is missing")),
            }
        };
        crate::targets::http::authorize(&self.def, &mut req, &get)?;
        // The oauth token, after the kind's own credential so that a target can carry only one
        // claim (`TargetDef::from_row` refuses the two together). A request line that rendered
        // its own `Authorization:` is a second claim: refused, naming the setting and where the
        // other claim came from. The literal form is caught when the rule loads
        // (`crate::oauth::rule_errors`); this catches a header name rendering produced.
        if let Some(o) = &self.oauth {
            if req.header("authorization").is_some() {
                // A configuration mistake of the rule, not a word about the key: transient.
                // The rendered value is never quoted — it may be a resolved secret.
                return Err(anyhow!(
                    "`vars.oauth={}` sets the `Authorization` header, and the rule template \
                     rendered one too: keep one",
                    crate::oauth::grant_name(&self.def.vars)
                ));
            }
            req.set_header("Authorization", o.authorization().await?);
        }
        // The signature goes over the exact body the request will send.
        if let Some(s) = &self.sign {
            crate::sign::apply(&mut req, &self.def.name, s, crate::time::unix_now())?;
        }
        Ok(req)
    }
}

#[cfg(test)]
mod lambda_items_tests {
    use super::*;
    use crate::targets::lambda::lambda_items;

    fn keys(ks: &[&str]) -> Vec<String> {
        ks.iter().map(|k| k.to_string()).collect()
    }

    #[test]
    fn nothing_listed_meets_every_key() {
        assert_eq!(
            lambda_items(&[], &keys(&["a", "b"])).unwrap(),
            vec![Item::Ok, Item::Ok]
        );
    }

    #[test]
    fn only_the_listed_keys_retry() {
        let items = lambda_items(&["b".into(), "d".into()], &keys(&["a", "b", "c", "d"])).unwrap();
        assert_eq!(items[0], Item::Ok);
        assert!(matches!(&items[1], Item::Transient(m) if m.contains("`b`")));
        assert_eq!(items[2], Item::Ok);
        assert!(matches!(&items[3], Item::Transient(m) if m.contains("`d`")));
    }

    #[test]
    fn an_identifier_that_is_not_a_key_is_a_wrong_answer() {
        let e = lambda_items(&["zz".into()], &keys(&["a"])).unwrap_err();
        assert!(e.to_string().contains("`zz`"), "{e}");
    }
}

#[cfg(test)]
mod kinesis_verdict_tests {
    use super::*;
    use crate::targets::kinesis::kinesis_verdict;
    use serde_json::json;

    #[test]
    fn a_record_without_error_code_is_stored_and_checked_by_expect() {
        let e = json!({"SequenceNumber": "49590", "ShardId": "shardId-000000000000"});
        match kinesis_verdict(Some(&e), 0) {
            RecordVerdict::Stored(bytes) => {
                assert_eq!(serde_json::from_slice::<Value>(&bytes).unwrap(), e)
            }
            other => panic!("{other:?}"),
        }
        // an empty or null code is no code
        let e = json!({"ErrorCode": null, "SequenceNumber": "1"});
        assert!(matches!(
            kinesis_verdict(Some(&e), 1),
            RecordVerdict::Stored(_)
        ));
        let e = json!({"ErrorCode": "", "SequenceNumber": "1"});
        assert!(matches!(
            kinesis_verdict(Some(&e), 1),
            RecordVerdict::Stored(_)
        ));
    }

    #[test]
    fn throttling_internal_failure_and_unavailable_are_transient() {
        let e = json!({"ErrorCode": "ProvisionedThroughputExceededException", "ErrorMessage": "Rate exceeded for shard"});
        assert_eq!(
            kinesis_verdict(Some(&e), 3),
            RecordVerdict::Transient(
                "record 3: ProvisionedThroughputExceededException: Rate exceeded for shard".into()
            )
        );
        let e = json!({"ErrorCode": "InternalFailure", "ErrorMessage": "x"});
        assert!(matches!(
            kinesis_verdict(Some(&e), 0),
            RecordVerdict::Transient(_)
        ));
        // the owner's "keep retrying": a record the service could not take now is retried
        let e = json!({"ErrorCode": "ServiceUnavailable", "ErrorMessage": "try later"});
        assert_eq!(
            kinesis_verdict(Some(&e), 1),
            RecordVerdict::Transient("record 1: ServiceUnavailable: try later".into())
        );
    }

    #[test]
    fn any_other_code_is_a_refusal_of_that_record() {
        let e = json!({"ErrorCode": "ValidationException", "ErrorMessage": "too big"});
        assert_eq!(
            kinesis_verdict(Some(&e), 2),
            RecordVerdict::Rejected("record 2: ValidationException: too big".into())
        );
        // a service code that is not "not now" refuses the record
        let e = json!({"ErrorCode": "AccessDeniedException"});
        assert!(matches!(
            kinesis_verdict(Some(&e), 0),
            RecordVerdict::Rejected(_)
        ));
    }

    #[test]
    fn a_missing_entry_waits() {
        assert_eq!(kinesis_verdict(None, 5), RecordVerdict::Missing);
    }

    #[test]
    fn the_data_of_a_record_is_base64_of_the_document() {
        // What the `base64` template helper produces for a document, decoded back.
        let doc = br#"{"id":1}"#;
        let data = base64::engine::general_purpose::STANDARD.encode(doc);
        let decoded = base64::engine::general_purpose::STANDARD
            .decode(data)
            .unwrap();
        assert_eq!(decoded, doc);
    }
}

#[cfg(test)]
#[path = "tests/http_batch_tests.rs"]
mod http_batch_tests;

#[cfg(test)]
#[path = "tests/target_eventbridge_verdict_tests.rs"]
mod eventbridge_verdict_tests;

#[cfg(test)]
#[path = "tests/target_allow_tests.rs"]
mod allow_tests;

#[cfg(test)]
#[path = "tests/target_dispatch_tests.rs"]
mod dispatch_tests;

#[cfg(test)]
#[path = "tests/target_secret_endpoint_tests.rs"]
mod secret_endpoint_tests;

#[cfg(test)]
#[path = "tests/target_scrub_tests.rs"]
mod scrub_tests;

#[cfg(test)]
#[path = "tests/target_outcome_classify_tests.rs"]
mod outcome_classify_tests;

// ---------------------------------------------------------------------------------------------
// oauth: the plain http kinds carry `Authorization: Bearer <token>` (see `src/oauth.rs`).

#[cfg(test)]
#[path = "tests/target_oauth_tests.rs"]
mod oauth_tests;
