//! The `grpc` kind: the rule's documents as protobuf messages, pushed onto one long-lived
//! bidirectional stream per endpoint, acknowledged item by item. The point is size: on the wire
//! a field name becomes a tag and a number a varint, so the same document is several times
//! smaller than the JSON an `http` target sends.
//!
//! # Endpoint and credentials
//!
//! `grpc://<host>[:port]/<package.Service>/<Method>`, or `grpcs://` for TLS (default ports 80 /
//! 443). One endpoint per target: an action's items go to a single endpoint, as for sqs, kinesis
//! and kafka. No credentials in the URL (userinfo is a load error): `vars.token` is a reference
//! (`env://NAME` or `file:///absolute/path`, never a literal) whose value goes out as the
//! `authorization:
//! Bearer <token>` metadata of every call. `tls` holds the TLS modes, as for `http` (see
//! [`crate::tls`]).
//!
//! # The schema: a descriptor set, not codegen
//!
//! A schema is configuration, so nothing is generated at build time and no `protoc` is needed:
//!
//! - `vars.descriptor_set` is a `file:///absolute/path` reference to a protobuf descriptor set
//!   (the
//!   `FileDescriptorSet` of `protoc --descriptor_set_out`, or of any other compiler), read when
//!   the target loads;
//! - `vars.item_type` names the message a document becomes (`catalog.v1.Item`), a message of
//!   that descriptor set.
//!
//! Messages are built and encoded at run time from the descriptors (prost + prost-reflect). A
//! descriptor set replaced in place is read when the target's row changes: touch the row (any
//! column) to make lazywf read new bytes.
//!
//! lazywf's own part of the wire is fixed and ships with the tool:
//! `proto/lazywf/v1/lazywf.proto` and its compiled form beside it (a unit test proves the two
//! agree, so neither needs `protoc` at build time). The method takes `stream lazywf.v1.Envelope`
//! and returns `stream lazywf.v1.Acks`: each item carries its per-stream sequence number, the
//! xxh3-64 hash of its encoded document, its document key, and the encoded document itself; the
//! server acknowledges by sequence number and echoes the hash (see [`contract`] for why a hash,
//! and the module's stream half for the stream). The pool a method is looked up in always holds
//! lazywf's own contract first, so a deployment's descriptor set only has to describe its item.
//!
//! # The rendered action
//!
//! The template renders the rule's documents, which are the items — one per key, in the order
//! the engine passes the keys:
//!
//! ```text
//! POST / HTTP/1.1
//! Content-Type: application/json
//!
//! {{json docs}}
//! ```
//!
//! The body is the `docs` array: `[{"key": …, "doc": {…}, "op": …}, …]`. Item i is `doc` of
//! element i, whose `key` must be `keys[i]`; `op` is not sent separately (an `op` field of the
//! item message is filled by an `_op` column like any other field). The item message is filled
//! by field name from the document, as [`schema`] describes.
//!
//! # Checked when the rule loads
//!
//! A rule's selects are prepared already, and a prepare answers with every column's name and
//! type without running the query. When the rule's target is `grpc`, each column is checked
//! against the item message (see [`schema::column_errors`]):
//!
//! - a column whose document key is not a field of the message is refused, naming the column and
//!   the fields it does have;
//! - a column whose type the field cannot hold is refused, naming both and what to do (a decimal
//!   column for an `int64` field, a scalar for a `repeated` field, a binary column for a `bytes`
//!   field, which wants `TO_BASE64`);
//! - a message field no column provides is a WARN: proto3 sends its default.
//!
//! So a schema that does not fit the rule never surfaces as refused documents at run time. What
//! a prepare cannot show is the *content* of a value: an enum filled from a text column is only
//! known to be wrong when a row is read, and that stays a transient failure, so the key waits
//! and goes again rather than being lost.
//!
//! # Outcomes
//!
//! Per item, from the acknowledgement (the outer contract of every kind, see [`crate::target`]):
//!
//! - `OK`: sent; `expect` then sees `status` 200, `text` `ok` and `body` the acknowledgement as
//!   JSON (`{"seq", "hash", "status", "reason"}`).
//! - `REFUSED`: refused (a strike, as the service has judged this document), with `status` 400,
//!   `text` `refused` and the same row.
//! - `RETRY`: transient: the key waits and is sent again.
//! - a whole call that fails, an acknowledgement that never comes, an acknowledgement lazywf
//!   cannot use (no status, an unknown sequence number, a hash that is not the one it sent):
//!   transient. Only an answer that is positively a verdict on this item may refuse it, so a
//!   key cannot be lost to a server lazywf cannot read.
//! - the gRPC status of a whole call: `INVALID_ARGUMENT`, `FAILED_PRECONDITION`, `OUT_OF_RANGE`,
//!   `NOT_FOUND`, `ALREADY_EXISTS`, `PERMISSION_DENIED`, `UNAUTHENTICATED` refuse the action;
//!   every other code (`UNAVAILABLE`, `DEADLINE_EXCEEDED`, `RESOURCE_EXHAUSTED`, `ABORTED`,
//!   `INTERNAL`, `DATA_LOSS`, `UNIMPLEMENTED`, …) is transient, as is anything unknown.

use anyhow::{bail, ensure, Context as _, Result};
use prost::Message as _;
use serde_json::{Map, Value};

use crate::docs;
use crate::model::{FirePer, RuleDef, TargetDef};
use crate::response::{Expect, Row, Uses};
use crate::secrets;
use crate::target::{rejected, string_var, var, Item, Sent};
use crate::tls::{self, Mode, TlsSpec};

pub mod contract;
pub mod schema;
mod stream;
mod wire;

use stream::{Call, Endpoint0, Outbound, Shared, Verdict};
use wire::Codec;

use schema::{pool, Method};

/// The default ports (plain / TLS).
const DEFAULT_PORT: u16 = 80;
const DEFAULT_SECURE_PORT: u16 = 443;

/// The largest message a server takes by default (the gRPC implementations' own limit;
/// `vars.max_message_bytes` raises it).
pub const MAX_MESSAGE_BYTES: usize = 4_194_304;

/// The size a message has to reach before compressing it pays (`vars.compress_min_bytes`):
/// below it the CPU costs more than the bytes saved.
const COMPRESS_MIN_BYTES: usize = 1_024;

/// An endpoint: `grpc(s)://<host>[:port]/<package.Service>/<Method>`, without credentials.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Addr {
    pub secure: bool,
    pub host: String,
    pub port: u16,
    /// The service to call, as written: `catalog.v1.Catalog`.
    pub service: String,
    pub method: String,
}

impl Addr {
    pub fn parse(s: &str) -> Result<Addr> {
        let shown = crate::secrets::redact_url(s);
        let s = s.trim();
        let (secure, rest) = if let Some(r) = s.strip_prefix("grpcs://") {
            (true, r)
        } else if let Some(r) = s.strip_prefix("grpc://") {
            (false, r)
        } else {
            bail!("endpoint `{shown}`: use grpc://host:port/package.Service/Method or grpcs://…");
        };
        if rest.contains('@') {
            bail!(
                "endpoint `{shown}`: credentials belong in vars.token (a reference), not in the \
                 URL"
            );
        }
        if rest.contains(['?', '#']) {
            bail!("endpoint `{shown}`: no query string or fragment (TLS is the target's `tls`)");
        }
        let (authority, path) = match rest.find('/') {
            Some(i) => (&rest[..i], &rest[i + 1..]),
            None => (rest, ""),
        };
        if authority.starts_with('[') {
            bail!("endpoint `{shown}`: IPv6 addresses are not supported");
        }
        let (host, port) = match authority.rsplit_once(':') {
            Some((h, p)) => (
                h,
                p.parse::<u16>()
                    .with_context(|| format!("endpoint `{shown}`: port `{p}`"))?,
            ),
            None if authority.is_empty() => bail!("endpoint `{shown}`: no host"),
            None => (
                authority,
                if secure {
                    DEFAULT_SECURE_PORT
                } else {
                    DEFAULT_PORT
                },
            ),
        };
        if host.is_empty() || host.bytes().all(|c| matches!(c, b'-' | b'.')) {
            bail!("endpoint `{shown}`: no host");
        }
        let mut parts = path.split('/');
        let (service, method, extra) = (
            parts.next().unwrap_or(""),
            parts.next().unwrap_or(""),
            parts.next(),
        );
        if extra.is_some() || service.is_empty() || method.is_empty() {
            bail!("endpoint `{shown}`: the path is /<package.Service>/<Method>");
        }
        for part in service.split('.') {
            check_identifier(part, "service", &shown)?;
        }
        check_identifier(method, "method", &shown)?;
        Ok(Addr {
            secure,
            host: host.to_string(),
            port,
            service: service.to_string(),
            method: method.to_string(),
        })
    }

    /// The endpoint as it should be written: what `endpoint.url` holds and messages name.
    pub fn url(&self) -> String {
        format!(
            "{}{}{}",
            if self.secure { "grpcs://" } else { "grpc://" },
            self.authority(),
            self.path()
        )
    }

    /// The HTTP/2 `:authority` and the address lazywf connects to.
    pub fn authority(&self) -> String {
        format!("{}:{}", self.host, self.port)
    }

    /// The gRPC path of the call: `/<package.Service>/<Method>`, the HTTP/2 `:path`.
    pub fn path(&self) -> String {
        format!("/{}/{}", self.service, self.method)
    }
}

/// A protobuf identifier: a letter or `_`, then letters, digits or `_`.
fn check_identifier(s: &str, what: &str, shown: &str) -> Result<()> {
    let ok = !s.is_empty()
        && s.starts_with(|c: char| c.is_ascii_alphabetic() || c == '_')
        && s.chars().all(|c| c.is_ascii_alphanumeric() || c == '_');
    ensure!(
        ok,
        "endpoint `{shown}`: {what} `{s}` is not a protobuf name (letters, digits and `_`, \
         starting with a letter or `_`)"
    );
    Ok(())
}

/// What a `grpc` target was configured with, read once when the target loads.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Options {
    /// The bearer token reference of `vars.token`, parsed once here (`None`: no `authorization`
    /// metadata). Never the value: it is read per call, so a rotated file is picked up without a
    /// reload.
    pub token: Option<secrets::Reference>,
    /// What `vars.compression` asks for.
    pub compression: Compression,
    /// The size a message must reach before it is worth compressing.
    pub compress_min_bytes: usize,
    /// The largest message the server takes.
    pub max_message_bytes: usize,
}

/// What lazywf may compress its messages with (`vars.compression`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum Compression {
    /// zstd when the server accepts it, gzip when it does not (neither when it accepts
    /// neither), as `vars.compression` is unset.
    #[default]
    Auto,
    None,
    Gzip,
    Zstd,
}

impl Compression {
    fn parse(v: Option<&str>) -> Result<Compression> {
        match v.unwrap_or("").trim().to_ascii_lowercase().as_str() {
            "" | "auto" => Ok(Compression::Auto),
            "none" | "identity" => Ok(Compression::None),
            "gzip" => Ok(Compression::Gzip),
            "zstd" => Ok(Compression::Zstd),
            other => bail!("`vars.compression` `{other}` (use auto, none, gzip or zstd)"),
        }
    }

    /// The name in `grpc-encoding` / `grpc-accept-encoding`.
    pub fn wire_name(self) -> &'static str {
        match self {
            Compression::Auto | Compression::None => "identity",
            Compression::Gzip => "gzip",
            Compression::Zstd => "zstd",
        }
    }
}

/// A count of bytes from vars: a JSON number or a string of digits, or the default.
fn bytes_var(vars: &Map<String, Value>, k: &str, default: usize) -> Result<usize> {
    match vars.get(k) {
        None | Some(Value::Null) => Ok(default),
        Some(Value::Number(n)) => n
            .as_u64()
            .map(|n| n as usize)
            .with_context(|| format!("`vars.{k}` is not a count of bytes")),
        Some(Value::String(s)) => s
            .trim()
            .parse::<usize>()
            .with_context(|| format!("`vars.{k}`")),
        Some(other) => bail!("`vars.{k}` {other} is not a count of bytes"),
    }
}

/// The target's call options, from its vars.
pub fn options(vars: &Map<String, Value>) -> Result<Options> {
    let compression = string_var(vars, "compression")?.filter(|s| !s.is_empty());
    let opts = Options {
        token: var(vars, "token")
            .map(|t| secrets::parse_reference("vars.token", t))
            .transpose()?,
        compression: Compression::parse(compression)?,
        compress_min_bytes: bytes_var(vars, "compress_min_bytes", COMPRESS_MIN_BYTES)?,
        max_message_bytes: bytes_var(vars, "max_message_bytes", MAX_MESSAGE_BYTES)?,
    };
    ensure!(
        opts.max_message_bytes >= 64,
        "`vars.max_message_bytes` {} is smaller than one item can be",
        opts.max_message_bytes
    );
    Ok(opts)
}

/// An endpoint of this kind (the other kinds' schemes are refused by [`refuse_scheme`]).
pub fn is_grpc_url(endpoint: &str) -> bool {
    let e = endpoint.trim();
    e.starts_with("grpc://") || e.starts_with("grpcs://")
}

/// A `grpc(s)://` endpoint belongs to kind `grpc`, and kind `grpc` takes nothing else: the two
/// mistakes that would leave a target looking configured while calling the wrong thing.
pub fn refuse_scheme(is_grpc: bool, endpoints: &[String]) -> Result<()> {
    match (is_grpc, endpoints.iter().find(|e| is_grpc_url(e))) {
        (false, Some(e)) => bail!("`{e}` is an endpoint of kind grpc, not of kind another"),
        (true, None) => bail!(
            "kind grpc takes grpc://host:port/package.Service/Method or grpcs://… (TLS is the \
             scheme or `tls`)"
        ),
        _ => Ok(()),
    }
}

/// The TLS mode of an endpoint: `None` for `grpc://`, the mode `tls` resolves to for `grpcs://`.
/// A `grpcs://` endpoint with TLS disabled is refused: the scheme is the owner's statement that
/// the port speaks TLS, and sending plaintext there is a bug, not a fallback.
fn tls_mode(spec: &TlsSpec, secure: bool) -> Result<Option<Mode>> {
    if !secure {
        return Ok(None);
    }
    match spec.effective(true) {
        Mode::Disabled => bail!("a grpcs:// endpoint needs TLS, but `tls` says disabled"),
        Mode::Auto => bail!("tls mode `auto` was not resolved"),
        m => Ok(Some(m)),
    }
}

/// One endpoint of a `grpc` target: its address, the method it calls, and how to call it.
pub struct Client {
    /// The endpoint as written: the name in messages.
    pub url: String,
    pub addr: Addr,
    /// The method, with the message an item's document becomes.
    pub method: Method,
    /// The descriptors the method's types live in, kept for the stream to build from.
    pub pool: prost_reflect::DescriptorPool,
    pub opts: Options,
    /// The TLS mode (`None`: `grpc://`).
    pub mode: Option<Mode>,
    pub tls: TlsSpec,
    pub timeout: std::time::Duration,
    /// The one stream of this endpoint, opened by the first flush and kept after that (see
    /// [`stream`]).
    call: Call,
}

impl Client {
    /// Loads the target's descriptor set, checks the method and the item type against it, and
    /// builds the endpoint's context (`endpoint` in templates) and its client.
    ///
    /// Everything the schema needs is read here, at load: a descriptor set that is missing,
    /// unreadable, not a descriptor set, or does not hold the service, the method or the item
    /// type is a target that never started, said so, and says it again on every reload — rather
    /// than a target that connects and then has nothing to say.
    pub fn new(def: &TargetDef, endpoint: &str) -> Result<(Value, Client)> {
        let addr = Addr::parse(endpoint).context("`endpoints`")?;
        let mode = tls_mode(&def.tls, addr.secure)?;
        let item_type = var(&def.vars, "item_type")
            .ok_or_else(|| anyhow::anyhow!("kind grpc needs `vars.item_type` (the message a document becomes, e.g. catalog.v1.Item)"))?;
        let ds = var(&def.vars, "descriptor_set").ok_or_else(|| {
            anyhow::anyhow!(
                "kind grpc needs `vars.descriptor_set` (a `file:///absolute/path` reference to a descriptor \
                set)"
            )
        })?;
        let bytes = secrets::read_bytes("vars.descriptor_set", ds)
            .with_context(|| format!("descriptor set for `vars.item_type` `{item_type}`"))?;
        let pool = pool(Some(&bytes)).with_context(|| format!("`vars.descriptor_set` `{ds}`"))?;
        let method = schema::check_method(&pool, &addr.service, &addr.method, Some(item_type))
            .with_context(|| format!("`{}`", addr.url()))?;
        let ctx = serde_json::json!({
            "host": addr.host,
            "port": addr.port,
            "url": addr.url(),
            "service": addr.service,
            "method": addr.method,
            "item_type": item_type,
        });
        // The connector is built once, at load: a `tls` that names an unreadable CA is the
        // target's load error, not the first flush's. ALPN asks for HTTP/2, which is all gRPC
        // speaks.
        let connector = tls::Connector::new(&addr.host, addr.port, &def.tls, addr.secure, &[b"h2"])
            .with_context(|| format!("`{}`", addr.url()))?;
        let opts = options(&def.vars)?;
        let call = Call::new(std::sync::Arc::new(Shared::new(Endpoint0 {
            url: addr.url(),
            path: addr.path(),
            secure: addr.secure,
            host: addr.host.clone(),
            port: addr.port,
            connector,
            token: opts.token.clone(),
            compression: match opts.compression {
                Compression::Auto => None,
                Compression::None => Some(Codec::Identity),
                Compression::Gzip => Some(Codec::Gzip),
                Compression::Zstd => Some(Codec::Zstd),
            },
            min_bytes: opts.compress_min_bytes,
            max_message_bytes: opts.max_message_bytes,
            timeout: def.timeout,
        })));
        Ok((
            ctx,
            Client {
                url: addr.url(),
                addr,
                method,
                pool,
                opts,
                mode,
                tls: def.tls.clone(),
                timeout: def.timeout,
                call,
            },
        ))
    }
}

/// Load checks for a target of kind `grpc` (from [`crate::model::TargetDef::from_row`]): its
/// endpoint, its TLS mode, its schema vars and its call options.
pub fn check(endpoints: &[String], vars: &Map<String, Value>, tls: Option<&str>) -> Result<()> {
    match endpoints {
        [url] => {
            let addr = Addr::parse(url)?;
            tls_mode(&TlsSpec::parse(tls)?, addr.secure)?;
        }
        _ => bail!(
            "kind grpc takes exactly one endpoint: \
             grpc://host:port/package.Service/Method"
        ),
    }
    for (k, need) in [
        (
            "descriptor_set",
            "a `file:///absolute/path` reference to a protobuf descriptor set",
        ),
        (
            "item_type",
            "the message a document becomes, by its full name, e.g. catalog.v1.Item",
        ),
    ] {
        ensure!(
            var(vars, k).is_some(),
            "kind grpc needs `vars.{k}` ({need})"
        );
    }
    let ds = var(vars, "descriptor_set").unwrap_or_default();
    ensure!(
        matches!(
            secrets::parse(ds),
            Ok(Some(secrets::Reference::File { .. }))
        ),
        "`vars.descriptor_set` `{ds}` is not a `file:///absolute/path` reference to a descriptor \
         set (a schema is a file, never a value in the database)"
    );
    if let Some(t) = var(vars, "token") {
        if !secrets::is_reference(t) {
            return Err(secrets::not_reference("`vars.token`", t));
        }
    }
    // A var lazywf does not read would silently do nothing, and these are the names an owner
    // reaches for when the schema is described elsewhere than here.
    for k in [
        "schema",
        "schema_ref",
        "message",
        "message_type",
        "request_type",
        "response_type",
        "service",
        "method",
    ] {
        ensure!(
            !vars.contains_key(k),
            "`vars.{k}` is not used by kind grpc: the schema is `vars.descriptor_set` (a \
             `file:///absolute/path` reference), the message is `vars.item_type`, and the service and \
             method are the path of the endpoint"
        );
    }
    options(vars)?;
    Ok(())
}

/// Sends a `once` reset action of a `grpc` target (no keys).
///
/// A `once` step has no keys, so what it sends is whatever its template rendered: the same
/// `docs` array as an action's, whose `key` fields are only the server's deduplication label
/// here. Nothing rendered is [`Sent::Skipped`], as every other kind answers a step that rendered
/// nothing.
pub async fn send(
    client: &Client,
    rendered: &str,
    expect: &Expect,
    pool: &mysql_async::Pool,
) -> Result<Sent> {
    let items = items_of(client, rendered, Keys::Once)?;
    if items.is_empty() {
        return Ok(Sent::Skipped);
    }
    let out = client.call.push(&items).await;
    if let Some(why) = out.refused {
        return Err(rejected(format!("`{}`: {why}", client.url)));
    }
    // One answer for the whole step: any item the server would not take fails it, and any item it
    // said nothing about leaves the step to be tried again. A `once` step has no keys to lose.
    let mut ack = None;
    for v in &out.verdicts {
        match v {
            Verdict::Ack {
                seq,
                hash,
                status,
                reason,
            } => match status {
                contract::Status::Ok => {
                    if ack.is_none() {
                        ack = Some((*seq, *hash, *status, reason.clone()));
                    }
                }
                contract::Status::Refused => {
                    return Err(rejected(format!(
                        "`{}`: the server refused item {seq}: {reason}",
                        client.url
                    )))
                }
                contract::Status::Retry => {
                    bail!(
                        "`{}`: the server asked for item {seq} again: {reason}",
                        client.url
                    )
                }
                contract::Status::Unspecified => {
                    // The reader filters an ack with no status before it can become a
                    // verdict (stream.rs `answer`); should one ever be here, it says
                    // nothing about the item, so it is a wait and never a refusal — and
                    // the stream warns about such a server once, however chatty it gets.
                    client.call.warn_no_status(&client.url);
                    bail!("`{}`: the server acknowledged without a status", client.url)
                }
            },
            Verdict::Lost(why) => bail!("`{}`: {why}", client.url),
        }
    }
    // The step's row is the acknowledgement of the first item: what `expect` holds a `once` step
    // to, as for every other kind.
    let (seq, hash, status, reason) = ack.ok_or_else(|| {
        rejected(format!(
            "`{}`: the server acknowledged none of the {} items",
            client.url,
            out.verdicts.len()
        ))
    })?;
    expect
        .row(pool, |u| ack_row(u, seq, hash, status, &reason))
        .await
        .with_context(|| format!("`{}`", client.url))?
        .map_err(|e| rejected(format!("`{}`: {e}", client.url)))?;
    Ok(Sent::Ok)
}

/// Sends one action of a `grpc` target (item i is the document of key i).
///
/// The items go onto the target's stream as one envelope and the server's acknowledgements decide
/// the outcome of each key: see the module's outcomes. A verdict of the whole call (a status that
/// refuses, an HTTP peer that answered a proxy's own no) is the action's error and refuses every
/// key at once; anything the server left unanswered is that key's own transient, so a reconnect
/// costs the keys the server had already taken nothing.
pub async fn send_items(
    client: &Client,
    rendered: &str,
    keys: &[String],
    expect: &Expect,
    pool: &mysql_async::Pool,
) -> Result<Vec<Item>> {
    let items = items_of(client, rendered, Keys::PerKey(keys))?;
    if items.is_empty() {
        return Ok(vec![Item::Ok; keys.len()]);
    }
    let out = client.call.push(&items).await;
    if let Some(why) = out.refused {
        return Err(rejected(format!("`{}`: {why}", client.url)));
    }
    let mut out_items = Vec::with_capacity(out.verdicts.len());
    for (i, v) in out.verdicts.iter().enumerate() {
        // An answer for an item that was never sent says nothing about any key, and only an
        // answer positively about this message may refuse a key: this is at most a wait, and
        // `keys` is never indexed past what the engine gave.
        let Some(key) = keys.get(i) else {
            out_items.push(Item::Transient(format!(
                "item {i}: the server answered more items than were sent"
            )));
            continue;
        };
        let at = format!("item {i} (key `{key}`) of {}", client.url);
        out_items.push(match v {
            Verdict::Ack {
                seq,
                hash,
                status: contract::Status::Ok,
                reason,
            } => match expect
                .row(pool, |u| {
                    ack_row(u, *seq, *hash, contract::Status::Ok, reason)
                })
                .await
                .with_context(|| at.clone())?
            {
                Ok(()) => Item::Ok,
                Err(why) => Item::Rejected(format!("{at}: {why}")),
            },
            other => item_verdict(client, &at, other),
        });
    }
    Ok(out_items)
}

/// What a verdict other than the server's `OK` says about its key: the refusal, the wait,
/// or the nothing the server said. `OK` is the caller's, since the rule's `expect` has the
/// last say on what it means. The ack with no status is the stream reader's filter kept
/// honest in this module as well: it is a wait, never a refusal, and the stream warns
/// about such a server once rather than once per answer.
fn item_verdict(client: &Client, at: &str, v: &Verdict) -> Item {
    match v {
        Verdict::Ack { status, reason, .. } => match status {
            // Not met from `send_items`, which answers `OK` itself: the honest answer for
            // completeness, so no arm of this mapping can panic.
            contract::Status::Ok => Item::Ok,
            contract::Status::Refused => {
                Item::Rejected(format!("{at}: the server refused it: {reason}"))
            }
            contract::Status::Retry => {
                Item::Transient(format!("{at}: the server asked for it again: {reason}"))
            }
            contract::Status::Unspecified => {
                client.call.warn_no_status(&client.url);
                Item::Transient(format!("{at}: the server acknowledged without a status"))
            }
        },
        Verdict::Lost(why) => Item::Transient(format!("{at}: {why}")),
    }
}

/// The row `r` of one acknowledgement: `status` 200 and the acknowledgement as JSON for what the
/// server took, 400 and `refused` for what it would not. The rule's `expect` reads `body`, so the
/// `seq`, the `hash` and the server's `reason` are what a rule can hold the server to.
fn ack_row(uses: Uses, seq: u64, hash: u64, status: contract::Status, reason: &str) -> Row {
    let ok = status == contract::Status::Ok;
    let body = serde_json::json!({
        "seq": seq.to_string(),
        "hash": hash.to_string(),
        "status": status.wire_name(),
        "reason": reason,
    });
    Row::grpc(
        uses,
        if ok { 200 } else { 400 },
        if ok { "ok" } else { "refused" },
        &body,
    )
}

/// The keys the documents are lined up against, for [`items_of`]: spelled as a type rather
/// than as a possibly-empty slice so the `docs`-against-keys check cannot be skipped by a
/// caller passing `&[]` for the wrong reason.
enum Keys<'a> {
    /// An action's items: document i is the item of key i.
    PerKey(&'a [String]),
    /// A `once` step: it has no keys, so the `docs` it rendered are its own business.
    Once,
}

/// The rendered action's items: element i of the `docs` array becomes item i, its `doc` filled
/// onto the target's item message field by field. [`Keys::PerKey`] lines the items up against
/// the engine's keys (their counts must agree, always); [`Keys::Once`] has no keys to line
/// them up against.
///
/// A body that is not the `docs` array, a document that does not fit the schema, and — for a
/// `PerKey` flush — an item count that is not the key count are all refused: the template or
/// the schema is wrong, and sending again would be wrong again.
fn items_of(client: &Client, rendered: &str, keys: Keys<'_>) -> Result<Vec<Outbound>> {
    if rendered.trim().is_empty() {
        return Ok(Vec::new());
    }
    let body: Value = serde_json::from_str(rendered)
        .map_err(|e| rejected(format!("the body of `{}` is not JSON: {e}", client.url)))?;
    let docs = body.as_array().ok_or_else(|| {
        rejected(format!(
            "the body of `{}` must be the `docs` array",
            client.url
        ))
    })?;
    if let Keys::PerKey(keys) = keys {
        if docs.len() != keys.len() {
            return Err(rejected(format!(
                "the body of `{}` lists {} documents for {} keys (document i is the item of key i)",
                client.url,
                docs.len(),
                keys.len()
            )));
        }
    }
    let key_of = |i: usize| match &keys {
        Keys::PerKey(k) => k.get(i),
        Keys::Once => None,
    };
    let body_of = client.method.body.as_ref().ok_or_else(|| {
        rejected(format!(
            "`{}` has no `vars.item_type`, so a document has nothing to become",
            client.url
        ))
    })?;
    let mut out = Vec::with_capacity(docs.len());
    for (i, d) in docs.iter().enumerate() {
        let at = format!(
            "document {} of `{}`",
            i,
            key_of(i).map(String::as_str).unwrap_or("?")
        );
        let doc = d
            .as_object()
            .ok_or_else(|| rejected(format!("{at} is not an object")))?;
        let key = doc
            .get("key")
            .and_then(Value::as_str)
            .ok_or_else(|| rejected(format!("{at} has no `key` string")))?;
        if let Some(want) = key_of(i) {
            if key != want {
                return Err(rejected(format!(
                    "{at}: its `key` is `{key}`, not the key `{want}` the engine gave"
                )));
            }
        }
        let doc = doc
            .get("doc")
            .and_then(Value::as_object)
            .ok_or_else(|| rejected(format!("{at} has no `doc` object")))?;
        let message = schema::build(body_of, doc)
            .with_context(|| format!("{at}, as a `{}`", body_of.full_name()))
            .map_err(|e| rejected(format!("{e:#}")))?;
        out.push(Outbound {
            key: key.to_string(),
            body: message.encode_to_vec(),
        });
    }
    Ok(out)
}

/// Rule-load refusals of a `grpc` rule (called from [`crate::rule::kind_errors`]): the rule's
/// columns against the target's item message, and a batch over the largest message the target
/// takes.
pub fn rule_errors(def: &RuleDef, target: &TargetDef, fields: &[docs::Field]) -> Vec<String> {
    let mut out = Vec::new();
    let limit = options(&target.vars)
        .map(|o| o.max_message_bytes)
        .unwrap_or(MAX_MESSAGE_BYTES);
    if def.fire_per == FirePer::Batch && def.batch_max_bytes.is_some_and(|n| n > limit) {
        // the `is_some_and` above already proved it is `Some`; bind it instead of unwrapping
        if let Some(n) = def.batch_max_bytes {
            out.push(format!(
                "`batch_max_bytes` {n} is over {limit}, the largest message the target takes \
                 (`vars.max_message_bytes`)",
            ));
        }
    }
    let Some(url) = target.endpoints.first() else {
        return out;
    };
    // The schema check needs the descriptor set, which is a file: an unreadable one is the
    // target's own load error (already reported there), so here it is only reported, not
    // repeated as a rule error.
    match schema_of(target, url) {
        Err(e) => out.push(format!("{e:#}")),
        Ok((pool, addr)) => {
            let item = var(&target.vars, "item_type").unwrap_or_default();
            match schema::check_method(&pool, &addr.service, &addr.method, Some(item)) {
                Err(e) => out.push(format!("{e:#}")),
                Ok(m) => {
                    if let Some(body) = &m.body {
                        out.extend(schema::column_errors(body, fields));
                        for w in schema::uncovered(body, fields) {
                            tracing::warn!(
                                rule = %def.name,
                                target = %target.name,
                                item_type = %body.full_name(),
                                "grpc schema: {w}"
                            );
                        }
                    }
                }
            }
        }
    }
    out
}

/// The target's descriptor pool and endpoint address, for a check that does not build a client.
fn schema_of(target: &TargetDef, url: &str) -> Result<(prost_reflect::DescriptorPool, Addr)> {
    let addr = Addr::parse(url)?;
    let ds = var(&target.vars, "descriptor_set")
        .ok_or_else(|| anyhow::anyhow!("kind grpc needs `vars.descriptor_set`"))?;
    let bytes = secrets::read_bytes("vars.descriptor_set", ds)?;
    Ok((pool(Some(&bytes))?, addr))
}

#[cfg(test)]
#[path = "../../tests/targets_grpc.rs"]
mod tests;
