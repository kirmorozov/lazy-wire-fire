//! Opt-in OpenTelemetry: the declarative-config reader, the init + conventions module, and the W3C
//! seam.
//!
//! **Copy set.** `src/otel.rs` and `src/otel/**` are copied verbatim by lazy-wire-fire (its
//! `vendor/lazyview.lock` takes the glob at the re-sync that first carries them), so the rules of
//! the copy set hold here: no `crate::` import of anything outside the copy set, and no
//! lazyview-only state read — what the host knows (the resolved config file, the service name and
//! version, the source's identity, and the instrumentation scope and span-name prefix) arrives as
//! parameters of [`init`], which is how lazywf feeds its own values too (#466: a copy-set file must
//! not name its spans after a host it is not, so the scope and span prefix are the host's, never a
//! `lazyview` constant baked in here). The environment is read in exactly two places, both the
//! specification's rather than lazyview's: the host reads the standard `OTEL_CONFIG_FILE` name
//! itself and passes what
//! [`gate`] makes of it, and [`config`] substitutes `${…}` references inside that file. No
//! `LAZYVIEW_*`, and no flat `OTEL_*` switch, sampler or exporter name is read here (`agreement` §2
//! as amended, `tmp/out/lwf-coordination/otel-agreement.md`).
//!
//! # One switch, and why "off" is provable
//!
//! `OTEL_CONFIG_FILE` — the standard declarative-configuration variable — is the switch *and* the
//! config source: unset is off, a path that is not an existing readable regular file is off with one
//! `WARN`, and the file that is there says everything (lv-super ruling, 2026-11-22, verified in the
//! orchestration store: "why would we need explicit params if OTEL_CONFIG_FILE can have everything we
//! need for otel"). [`config`] is the
//! reader; there is no bespoke telemetry name any more. Off — every one of those three cases — no
//! provider and no exporter exist and the once-cell is unset, so every span helper below returns a
//! disabled handle **before it builds an attribute**, and the instrumented hot paths cost one relaxed
//! atomic load each. That is not a comment: `tests/otel_off_free.rs` counts allocations around those
//! calls with a counting allocator and requires zero, for all three off reasons — the guarantee the
//! agreement asks for (lwf's pending-key budget of ~19 B/key must not grow, so nothing per entry is
//! added anywhere: the parents of a batch live on the reader, one per transaction, and in the
//! engine's capped per-view sidecar).
//!
//! # What is exported, and what never is
//!
//! Span and attribute names are [`span`] and [`attr`]. A span's full name is `{scope}.{suffix}`:
//! the suffixes are [`span`] (the copy set's conformance contract) and the `scope` prefix is the
//! host's, given to [`init`] so each host names its own spans. An attribute key is named the same
//! way, with one exception (#495): where the OTel semantic conventions already name the attribute
//! (`db.system.name`, `error.type`) every host emits the **standard** name verbatim, and every other
//! key is `{scope}.{suffix}` — so a lazy-wire-fire process exports `lazy-wire-fire.*` spans carrying
//! `lazy-wire-fire.*` attributes and the standard names, and nothing named `lazyview`. What the two
//! teams share is the *set* of attributes and their values, not a `lazyview.` string in both
//! processes. Keys are built once by [`init`] into a static table, so a span pays a [`Key`] clone per
//! attribute and never a `format!` or an allocation (see [`Attr`]). Values are names,
//! ids, counts, positions and outcomes — **never customer data**: no key values, no payloads, no
//! SQL, no DSNs. [`Span::fail`] takes a `&'static str` error class rather than an error's text so
//! a statement or a row value cannot reach a span by accident. The resource is the file's
//! (`resource.attributes`, and `attributes_list` for the standard `OTEL_RESOURCE_ATTRIBUTES`, which
//! is how an operator carries `service.name` and `service.instance.id`); `service.version` is the
//! one attribute lazyview still decides from the crate version unless the file sets it, and the
//! source's server identity comes from [`Host::source`]. Nothing here reads an instance id.
//!
//! Telemetry must never break the pipeline: a file that is missing, unreadable, malformed, or that
//! asks for something this build cannot carry leaves tracing off with one `WARN` — never a failed
//! start, never a panic — and an unreachable collector only ever reaches [`Counters`]' rate-limited
//! WARN. The engine runs on either way.
//!
//! The same reason keeps the processor out of the operator's hands: **only the batch processor is
//! installed**. The SDK's simple one exports with `block_on` on the task that ended the span, and
//! the task that ends a transaction span is the binlog reader, so a file choosing `simple` would put
//! a network export on the hot path; such a file gets a batch processor over the same exporter and
//! one `WARN` naming the file (#490).
//!
//! # Signals
//!
//! Traces only, for now: `meter_provider` and `logger_provider` are recognised and reported as
//! ignored by [`config`], and the metrics and logs phases fill those sections in on this module's
//! once-cell and resource rather than re-shaping it.

mod config;
mod prop;
#[cfg(test)]
mod tests;

pub use config::{gate, Gate, CONFIG_FILE_ENV};
pub use prop::{extract, extract_from, inject, TraceParent, TRACEPARENT};

use opentelemetry::trace::{
    Link, Span as _, SpanContext, SpanKind, Status, TraceContextExt, TracerProvider as _,
};
use opentelemetry::{Context, Key, KeyValue};
use opentelemetry_otlp::{WithExportConfig, WithTonicConfig};
use opentelemetry_sdk::resource::TelemetryResourceDetector;
use opentelemetry_sdk::trace::{
    BatchConfigBuilder, BatchSpanProcessor, Sampler as SdkSampler, SdkTracer, SdkTracerProvider,
    ShouldSample, Span as SdkSpan, SpanData, SpanExporter, SpanLimits,
};
use opentelemetry_sdk::Resource;
use opentelemetry_semantic_conventions::attribute::{DB_SYSTEM_NAME, ERROR_TYPE};
use opentelemetry_semantic_conventions::resource::{SERVICE_NAME, SERVICE_VERSION};
use std::borrow::Cow;
use std::path::Path;
use std::sync::atomic::{AtomicU64, AtomicU8, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use self::config::{Exporter, Plan, Processor, Sampler};

/// Span-name suffixes — lazyview's half of the vocabulary and the conformance contract the copy set
/// ships with. A span's full name is `{scope}.{suffix}`: the suffixes below are fixed by the copy
/// set, the `scope` prefix is the host's (a parameter of [`init`], so each host names its own spans
/// and a lazywf process never exports spans named `lazyview.*`, #466). The suffixes are ours — a
/// backend groups on the whole name — and they are stable across the copy set. Attribute keys are
/// named the same way ([`attr`]: `{scope}.{suffix}`), except where the OTel semantic conventions
/// already name the attribute, which every host emits verbatim (#495).
pub mod span {
    /// One batch of events read from the binlog between two flushes.
    pub const BINLOG_READ_BATCH: &str = "binlog.read_batch";
    /// One source transaction read from the binlog: the span the shared-core seam LINKS to, so a
    /// row event and the delivery it caused are in one trace without being parented (agreement §3).
    pub const BINLOG_TRANSACTION: &str = "binlog.transaction";
    /// One engine flush: the fence, the refreshes, the writes and the position save of one batch.
    pub const VIEW_FLUSH: &str = "view.flush";
    /// One view brought up to date with the changes it was marked by.
    pub const VIEW_REFRESH: &str = "view.refresh";
    /// One batch of statements written to one target.
    pub const TARGET_WRITE_BATCH: &str = "target.write_batch";
    /// One save of the replay position to the metadata tables.
    pub const POSITION_PERSIST: &str = "position.persist";
    /// One leadership takeover: the fencing epoch moved to this instance.
    pub const EPOCH_TAKEOVER: &str = "epoch.takeover";
}

/// One attribute of the vocabulary ([`attr`]), as the index of its entry in the table [`init`]
/// builds.
///
/// An `Attr` is what a call site passes to [`SpanInit::str`], [`SpanInit::i64`], [`SpanInit::u64`],
/// [`SpanInit::bool`] and [`Span::set_str`] / [`Span::set_u64`] in place of the `&'static str` key
/// name it passed before #495 — the constants and their names are unchanged, only their type. Being
/// an index rather than a name is what keeps the hot path free: the name of an attribute is
/// `{scope}.{suffix}`, and a name built per span would be a `format!` and an allocation per
/// attribute. So [`init`] runs [`Attr::key_for`] once per attribute for the host it installs, leaks
/// the result, and builds each `Key` with [`Key::from_static_str`] — the only `Key` whose `clone`
/// copies a pointer instead of allocating. A span therefore pays one `Key` clone per attribute and
/// no work for the key itself; with telemetry off the setters never reach the table at all
/// (`tests/otel_off_free.rs`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct Attr(u8);

/// Where one attribute's key comes from (#495).
#[derive(Debug, Clone, Copy)]
struct Spec {
    /// The name as authored by this module: the standard name when `standard` is `true`, otherwise
    /// the suffix that follows the host's `{scope}.` — the attribute's conformance name.
    name: &'static str,
    /// `true` where the OTel semantic conventions already name the attribute, so every host emits
    /// `name` verbatim; `false` where the host names it and [`init`] prefixes `name` with
    /// [`Host::scope`].
    standard: bool,
}

/// The fallback for an index no `attr::*` constant holds: unreachable, since [`Attr`]'s field is
/// private and the constants below index this very table, but telemetry never panics — a nameless
/// attribute is dropped by the setter rather than taking the pipeline down.
const UNNAMED: Spec = Spec {
    name: "",
    standard: false,
};

/// A key the host names itself: `{scope}.{suffix}` (#495).
const fn host_named(suffix: &'static str) -> Spec {
    Spec {
        name: suffix,
        standard: false,
    }
}

/// A key the OTel semantic conventions already use, which every host emits verbatim (#495). The
/// names come from `opentelemetry-semantic-conventions` itself, so a rename of the convention
/// renames us — and `every_attribute_key_is_standard_or_host_named` asserts the literal too, so a
/// silent change of the crate's version cannot move a key without a failing test.
const fn standard_named(name: &'static str) -> Spec {
    Spec {
        name,
        standard: true,
    }
}

/// The vocabulary, in the order [`attr`] indexes it: the conformance contract of #495, asserted
/// entry by entry by `every_attribute_key_is_standard_or_host_named` and on the wire by
/// `both_hosts_emit_their_own_keys_and_the_same_standard_ones`.
const SPECS: &[Spec] = &[
    host_named("view.id"),          // attr::VIEW_ID
    host_named("view.name"),        // attr::VIEW_NAME
    host_named("target.name"),      // attr::TARGET_NAME
    host_named("source.position"),  // attr::SOURCE_POSITION
    host_named("source.gtid"),      // attr::SOURCE_GTID
    host_named("epoch"),            // attr::EPOCH
    standard_named(DB_SYSTEM_NAME), // attr::SOURCE_FLAVOR
    host_named("source.server"),    // attr::SOURCE_SERVER
    host_named("events"),           // attr::EVENTS
    host_named("rows"),             // attr::ROWS
    host_named("bytes"),            // attr::BYTES
    host_named("keys"),             // attr::KEYS
    host_named("views"),            // attr::VIEWS
    host_named("targets"),          // attr::TARGETS
    host_named("mode"),             // attr::MODE
    host_named("outcome"),          // attr::OUTCOME
    host_named("forced"),           // attr::FORCED
    host_named("links"),            // attr::LINKS
    standard_named(ERROR_TYPE),     // attr::ERROR_TYPE
];

impl Attr {
    /// Every attribute of the vocabulary, in [`attr`]'s order — what a host iterates to print or
    /// assert the keys it will emit.
    pub const ALL: &'static [Attr] = &{
        let mut all = [Attr(0); SPECS.len()];
        let mut i = 0;
        while i < all.len() {
            all[i] = Attr(i as u8);
            i += 1;
        }
        all
    };

    /// The attribute's conformance name as authored here: the standard name when
    /// [`Attr::is_standard`] says the conventions name it, otherwise the suffix that follows
    /// `{scope}.`
    pub fn suffix(self) -> &'static str {
        self.spec().name
    }

    /// `true` when the OTel semantic conventions name this attribute, so every host emits
    /// [`Attr::suffix`] verbatim and no host prefixes it.
    pub fn is_standard(self) -> bool {
        self.spec().standard
    }

    /// The key this attribute carries for a host whose scope is `scope` — the whole naming rule of
    /// #495, and the only place the two forms are decided:
    ///
    /// - an attribute the OTel semantic conventions name ([`Attr::is_standard`]) keeps its standard
    ///   name **verbatim in every host**, so one measurement is one key across hosts;
    /// - every other key is the host's own: `{scope}.{suffix}`, so a lazy-wire-fire process never
    ///   emits a key named after lazyview.
    ///
    /// [`init`] calls this once per attribute per host and never again; a span reads the table it
    /// built. Public so a host can say in its own docs what keys a collector will see.
    pub fn key_for(self, scope: &'static str) -> Cow<'static, str> {
        let s = self.spec();
        if s.standard {
            Cow::Borrowed(s.name)
        } else {
            Cow::Owned(format!("{scope}.{}", s.name))
        }
    }

    /// The table entry behind this attribute. Every `Attr` comes from [`attr`] or [`Attr::ALL`], so
    /// the index is in range by construction; a debug build says so if that ever stops being true.
    fn spec(self) -> &'static Spec {
        debug_assert!(
            (self.0 as usize) < SPECS.len(),
            "attribute index {} is not in this build's vocabulary",
            self.0
        );
        SPECS.get(self.0 as usize).unwrap_or(&UNNAMED)
    }
}

/// The attribute keys, the two forms of #495, and the constants a call site names them by.
///
/// A key is either a name the OTel semantic conventions already use, emitted **verbatim by every
/// host**, or the host's own `{scope}.{suffix}` with the scope it gave to [`init`] — so a
/// lazy-wire-fire operator sees `lazy-wire-fire.*` spans carrying `lazy-wire-fire.*` attributes and
/// the standard names, and nothing named `lazyview`. [`Attr::key_for`] is the rule; the table below
/// is what it gives for each attribute, where `{scope}` is the host's own name (`lazyview` here,
/// `lazy-wire-fire` in the embedder):
///
/// | constant | key on the wire | who names it |
/// |---|---|---|
/// | [`Attr::VIEW_ID`] | `{scope}.view.id` | host |
/// | [`Attr::VIEW_NAME`] | `{scope}.view.name` | host |
/// | [`Attr::TARGET_NAME`] | `{scope}.target.name` | host |
/// | [`Attr::SOURCE_POSITION`] | `{scope}.source.position` | host |
/// | [`Attr::SOURCE_GTID`] | `{scope}.source.gtid` | host |
/// | [`Attr::EPOCH`] | `{scope}.epoch` | host |
/// | [`Attr::SOURCE_FLAVOR`] | `db.system.name` | [the conventions][db-registry] |
/// | [`Attr::SOURCE_SERVER`] | `{scope}.source.server` | host |
/// | [`Attr::EVENTS`] | `{scope}.events` | host |
/// | [`Attr::ROWS`] | `{scope}.rows` | host |
/// | [`Attr::BYTES`] | `{scope}.bytes` | host |
/// | [`Attr::KEYS`] | `{scope}.keys` | host |
/// | [`Attr::VIEWS`] | `{scope}.views` | host |
/// | [`Attr::TARGETS`] | `{scope}.targets` | host |
/// | [`Attr::MODE`] | `{scope}.mode` | host |
/// | [`Attr::OUTCOME`] | `{scope}.outcome` | host |
/// | [`Attr::FORCED`] | `{scope}.forced` | host |
/// | [`Attr::LINKS`] | `{scope}.links` | host |
/// | [`Attr::ERROR_TYPE`] | `error.type` | [the conventions][error-registry] |
///
/// [db-registry]: https://opentelemetry.io/docs/specs/semconv/registry/attributes/db/
/// [error-registry]: https://opentelemetry.io/docs/specs/semconv/registry/attributes/error/
///
/// The two standard ones are the whole exception. `SOURCE_FLAVOR` is the DBMS product of the source
/// (`mysql`, `mariadb`, `percona`), which is exactly what `db.system.name` means; `ERROR_TYPE` is the
/// class of a failure [`Span::fail`] records, which is what `error.type` means and is why the class
/// is no longer carried only in the span's status description (the specification discourages that
/// and a backend may drop it). Nothing else in this vocabulary has a standard name: `SOURCE_SERVER`
/// is a server *identity* (`@@server_uuid`, or `server_id:gtid_domain_id`), not the domain or address
/// `server.address` means, and no port or database name reaches telemetry at all — a DSN never does.
///
/// The values are the shared half of the vocabulary (agreement §1): what the two teams keep in
/// common is the attribute's meaning and its bounded value space, so a row event and the delivery
/// built from it still describe the same thing under each host's own name. No attribute of any span
/// here may carry a value that came from a row.
pub mod attr {
    use super::Attr;

    pub const VIEW_ID: Attr = Attr(0);
    pub const VIEW_NAME: Attr = Attr(1);
    pub const TARGET_NAME: Attr = Attr(2);
    pub const SOURCE_POSITION: Attr = Attr(3);
    pub const SOURCE_GTID: Attr = Attr(4);
    /// The fencing epoch this instance holds.
    pub const EPOCH: Attr = Attr(5);
    // lazyview's own, same discipline: a name, a count, or a coordinate — never a row value.
    /// The source's DBMS product (`mysql`, `mariadb`, `percona`): the standard `db.system.name`.
    pub const SOURCE_FLAVOR: Attr = Attr(6);
    /// The source's identity (`server_identity`): a server name or uuid, never a DSN. Not
    /// `server.address`, which names a domain, IP or socket rather than a server's identity.
    pub const SOURCE_SERVER: Attr = Attr(7);
    pub const EVENTS: Attr = Attr(8);
    pub const ROWS: Attr = Attr(9);
    pub const BYTES: Attr = Attr(10);
    pub const KEYS: Attr = Attr(11);
    pub const VIEWS: Attr = Attr(12);
    pub const TARGETS: Attr = Attr(13);
    pub const MODE: Attr = Attr(14);
    pub const OUTCOME: Attr = Attr(15);
    pub const FORCED: Attr = Attr(16);
    /// Source transactions linked from this span (the merge may have folded in more).
    pub const LINKS: Attr = Attr(17);
    /// The class of a failure ([`Span::fail`]): the standard `error.type`, set only on a failure,
    /// as the conventions ask.
    pub const ERROR_TYPE: Attr = Attr(18);
}

/// The `…outcome` values: bounded, so a backend can group on them.
pub mod outcome {
    pub const SUCCESS: &str = "success";
    pub const ERROR: &str = "error";
    pub const TIMEOUT: &str = "timeout";
}

/// Source-transaction spans one flush may link to. A cap keeps a span's size bounded whatever the
/// batch did, and it is why the parents live in a per-view sidecar instead of a pending-key entry
/// (agreement §3: links, and links that cannot grow the hot path).
pub const MAX_LINKS: usize = 16;

/// What the host tells the module: everything this copy-set file may not read for itself. Every
/// field is plain data the host already has, and each side feeds it from its own configuration.
#[derive(Debug, Clone)]
pub struct Host<'a> {
    /// The operator's declarative-config file, as [`gate`] resolves it from the standard
    /// `OTEL_CONFIG_FILE`: `Some` only for an existing, readable, regular file, and `None` is off.
    /// The host reads the variable, this module reads the file — that is the whole of the
    /// host/module boundary for the switch.
    pub config_file: Option<&'a Path>,
    /// `service.name` unless the file says otherwise: `lazyview` here, `lazy-wire-fire` for the
    /// embedder.
    pub service_name: &'static str,
    /// `service.version` — the host's `CARGO_PKG_VERSION`, unless the file sets it. The one
    /// attribute lazyview still decides, and it is not identity.
    pub service_version: &'static str,
    /// The host's own namespace: the instrumentation scope (`otel.library.name`) of every span this
    /// module opens, the prefix of every span name (`{scope}.{suffix}`, the suffixes in [`span`]),
    /// and the prefix of every attribute key that the OTel semantic conventions do not name
    /// (`{scope}.{suffix}`, the suffixes in [`attr`]). Each host names its own — `lazyview` for
    /// lazyview, `lazy-wire-fire` for the embedder — so a copier never exports spans or attributes
    /// named after a host it is not (#466, #495). There is deliberately **no default**: the copy set
    /// must stay generic-and-neutral, so the compiler forces every host to decide its own name
    /// rather than silently inheriting `lazyview`. The attributes the conventions do name
    /// ([`Attr::is_standard`]) keep their standard name in every host.
    pub scope: &'static str,
    /// The source's identity (`server_identity`): a name, never a credential or a DSN.
    pub source: Option<&'a str>,
}

/// The once-cell's states. `UNSET` is what a process that never called [`init`] holds; the hot
/// paths read `UNSET` and `OFF` the same way, which is what makes "off" provable rather than a
/// promise about the environment.
const UNSET: u8 = 0;
const OFF: u8 = 1;
const ON: u8 = 2;

/// What a live exporter needs. Behind the once-cell; built once, by [`init`].
struct Telemetry {
    provider: SdkTracerProvider,
    tracer: SdkTracer,
    /// The host's namespace, the prefix of every span name [`span`] opens (`{prefix}.{suffix}`,
    /// #466). The same value is baked into `tracer` as the instrumentation scope at
    /// [`install_processors`]; it is kept here because [`span`] needs it to build the name.
    prefix: &'static str,
    /// Every attribute key of this host, built once by [`build_keys`] (#495). A `&'static` reference
    /// rather than an `Arc`: a span copies it for free and each attribute is then one `Key` clone
    /// out of a table nobody frees, which is what keeps a key off the hot path.
    keys: &'static Keys,
    counters: Arc<Counters>,
}

/// Every attribute key of one host, indexed by [`Attr`] — the table [`init`] builds once so that a
/// span pays a [`Key`] clone and never a `format!` (#495).
struct Keys {
    items: [Key; SPECS.len()],
}

impl Keys {
    /// The key an attribute carries for this host, `None` when the index is not one this table has
    /// (impossible for an `attr::*` constant, which indexes this table by construction). A setter
    /// that gets `None` records nothing: the key path never panics, in any profile.
    #[inline]
    fn get(&self, a: Attr) -> Option<Key> {
        self.items.get(a.0 as usize).cloned()
    }
}

/// Builds the host's key table: one [`Attr::key_for`] per attribute, once per [`init`], never on a
/// span. The names are leaked on purpose — a `Key` clones without allocating only when it borrows a
/// `&'static str` ([`Key::from_static_str`]), and this is the one place willing to pay for that. The
/// leak is bounded: one table plus one string per host-scoped attribute per install, and a process
/// installs one host.
fn build_keys(scope: &'static str) -> &'static Keys {
    let items: [Key; SPECS.len()] = std::array::from_fn(|i| {
        // `Attr`'s index is the position in `SPECS`, which is what `Attr::ALL` enumerates.
        Key::from_static_str(leaked(Attr(i as u8).key_for(scope)))
    });
    Box::leak(Box::new(Keys { items }))
}

/// A key name that outlives every `Key` built from it: the standard names are already `&'static`,
/// and a `{scope}.{suffix}` is given away once here rather than rebuilt per span.
fn leaked(name: Cow<'static, str>) -> &'static str {
    match name {
        Cow::Borrowed(s) => s,
        Cow::Owned(s) => Box::leak(s.into_boxed_str()),
    }
}

/// `STATE` is the hot path's single relaxed load. The `Mutex` guards what only the on-path and the
/// tests touch: the installed provider (the tests point it at a capturing exporter).
static STATE: AtomicU8 = AtomicU8::new(UNSET);
static TELEMETRY: Mutex<Option<Arc<Telemetry>>> = Mutex::new(None);

/// At most one WARN per this interval about failing exports: a collector that is down must not
/// turn the log into a flood, and must not cost the pipeline anything either.
const RATE_LIMIT: Duration = Duration::from_secs(60);

/// The exporter's own failures, counted and rate-limited: telemetry that cannot get out is
/// reported, never raised.
#[derive(Default, Debug)]
struct Counters {
    errors: AtomicU64,
    /// Unix seconds of the last WARN (0 = none yet).
    last_warn: AtomicU64,
}

impl Counters {
    fn note(&self, err: &str) {
        self.errors.fetch_add(1, Ordering::Relaxed);
        let now = unix_seconds();
        let last = self.last_warn.swap(now, Ordering::Relaxed);
        if last == 0 || now.saturating_sub(last) >= RATE_LIMIT.as_secs() {
            tracing::warn!(
                "OpenTelemetry export failed: {err}; spans are dropped and the pipeline is \
                 unaffected (next such WARN in {}s)",
                RATE_LIMIT.as_secs()
            );
        }
    }
}

fn unix_seconds() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or(Duration::ZERO)
        .as_secs()
}

/// `true` when spans are being collected: one relaxed atomic load, no lock, no allocation. Every
/// instrumented hot path checks this (usually by calling [`span`], which checks it for them).
#[inline]
pub fn enabled() -> bool {
    STATE.load(Ordering::Relaxed) == ON
}

/// `true` once [`init`] has built a provider and an exporter. With no file to read it stays
/// `false`, which is the off test's probe: there is provably no tracer and no exporter in the
/// process, because nothing ever created one.
#[inline]
pub fn initialised() -> bool {
    STATE.load(Ordering::Relaxed) == ON
}

/// Exports that failed since the process started (the rate-limited WARN says nothing per batch;
/// this says whether anything failed at all).
pub fn export_errors() -> u64 {
    telemetry()
        .map(|t| t.counters.errors.load(Ordering::Relaxed))
        .unwrap_or(0)
}

/// The notes [`warn_once`] has said this run, in the order it said them. A module `static` rather
/// than one inside the function, so a test can see what the operator would have seen and can start
/// from an empty slate — the note's promise is one per **run**, and a test's run begins where
/// [`with_plan`] resets.
static SEEN: Mutex<Vec<String>> = Mutex::new(Vec::new());

/// One `WARN` per distinct message per run. Reading a file is a once-per-process thing, but the
/// notes are collected rather than logged as they are found — so a repeated unknown key, or the same
/// problem reached twice from two sections, is said once and cannot become a log loop.
fn warn_once(what: &str) {
    let mut seen = SEEN.lock().unwrap_or_else(|e| e.into_inner());
    if seen.iter().any(|s| s == what) {
        return;
    }
    seen.push(what.to_owned());
    drop(seen);
    tracing::warn!("OpenTelemetry: {what}");
}

/// Test-only: the notes [`warn_once`] has said, in order — what the operator's log carries.
#[cfg(test)]
pub(crate) fn seen_notes() -> Vec<String> {
    SEEN.lock().unwrap_or_else(|e| e.into_inner()).clone()
}

/// Test-only: forgets the notes, which is what makes "said once" a claim about one run: a test's run
/// begins where [`with_plan`] clears this, exactly as it begins with no provider installed.
#[cfg(test)]
pub(crate) fn reset_notes() {
    SEEN.lock().unwrap_or_else(|e| e.into_inner()).clear();
}

/// Builds the provider and the exporters the file names, and installs them in the once-cell.
/// `true` when telemetry is on; every problem — a file that cannot be read, a model version this
/// build does not have, an exporter that cannot be built — is one `WARN` and `false`, never an error
/// the caller has to handle. Idempotent: the first call decides.
pub fn init(host: &Host) -> bool {
    if enabled() {
        return true;
    }
    let Some(path) = host.config_file else {
        // Unset is the documented default: nothing to say, nothing to build.
        STATE.store(OFF, Ordering::Relaxed);
        return false;
    };
    match config::read_file(path) {
        config::Reading::Off { reason, warn } => {
            // Telemetry is a visitor: a refused visit is reported, and the run goes on without it.
            if warn {
                warn_once(&reason);
            }
            STATE.store(OFF, Ordering::Relaxed);
            false
        }
        config::Reading::On(plan) => {
            let plan: Plan = *plan;
            for note in &plan.warnings {
                warn_once(note);
            }
            if let Some(t) = &plan.traces {
                if t.limits.attribute_value_length.is_some() {
                    warn_once(
                        "tracer_provider.limits.attribute_value_length_limit is not supported by \
                         this SDK build and was ignored",
                    );
                }
            }
            match build_exporters(&plan) {
                Ok(ps) if ps.is_empty() => {
                    warn_once("the file names no processor telemetry can use");
                    STATE.store(OFF, Ordering::Relaxed);
                    false
                }
                Ok(ps) => install_processors(host, &plan, ps, Arc::new(Counters::default())),
                Err(reason) => {
                    warn_once(&reason);
                    STATE.store(OFF, Ordering::Relaxed);
                    false
                }
            }
        }
    }
}

/// The exporters the file's processors name, each paired with the processor that asked for it.
fn build_exporters(plan: &Plan) -> Result<Vec<(Built, Processor)>, String> {
    let Some(t) = &plan.traces else {
        return Ok(Vec::new());
    };
    let mut out = Vec::with_capacity(t.processors.len());
    for p in &t.processors {
        let exporter = match p {
            Processor::Batch { exporter, .. } | Processor::Simple { exporter, .. } => exporter,
        };
        out.push((build_exporter(exporter)?, p.clone()));
    }
    Ok(out)
}

/// Builds one exporter. The OTLP/gRPC one has every field the flat `OTEL_EXPORTER_OTLP_*` names
/// would otherwise feed the SDK given here, so the file really is the only config source (the three
/// the SDK still resolves itself are named in `docs/configuration.md`).
fn build_exporter(exporter: &Exporter) -> Result<Built, String> {
    match exporter {
        Exporter::Console => Ok(Built::Console),
        Exporter::OtlpGrpc(g) => {
            // The file's `headers` are *sent*: they become gRPC request metadata here and leave
            // through the exporter's `with_metadata` (lv-super's ruling of 2026-11-30 — an auth
            // header to a hosted collector is a normal production need, so this is not a
            // "fix later"). A pair this transport cannot carry is said once, naming the header
            // and never its value: header values are credentials.
            let (metadata, notes) = grpc_metadata(&g.headers);
            for note in notes {
                warn_once(&format!("{}: {note}", g.endpoint));
            }
            let b = opentelemetry_otlp::SpanExporter::builder()
                .with_tonic()
                .with_endpoint(g.endpoint.clone())
                .with_timeout(g.timeout);
            let b = match g.compression {
                Some(c) => b.with_compression(c),
                None => b,
            };
            let b = if metadata.is_empty() {
                b
            } else {
                b.with_metadata(metadata)
            };
            b.build().map(|e| Built::Otlp(Box::new(e))).map_err(|e| {
                format!(
                    "the OTLP/gRPC exporter for {} cannot be built ({e})",
                    g.endpoint
                )
            })
        }
    }
}

/// The file's `headers` as gRPC request metadata — the place they become bytes on the wire.
///
/// Every pair is validated before insertion because `MetadataMap::insert` **panics** on an invalid
/// name, and telemetry never panics a start: a pair the transport cannot carry is dropped with one
/// note instead. A note names the header and never its value — a header value is a credential, and
/// notes reach `warn_once`'s log line. The config reader applies the same rules at read time, so
/// the normal path is validated twice and stays panic-free even when a host hands `OtlpGrpc` to
/// the builder directly, as the embedder's copy may.
fn grpc_metadata(headers: &[(String, String)]) -> (tonic::metadata::MetadataMap, Vec<String>) {
    use tonic::metadata::{AsciiMetadataKey, AsciiMetadataValue, MetadataMap};
    let mut map = MetadataMap::new();
    let mut notes = Vec::new();
    for (name, value) in headers {
        let Ok(key) = AsciiMetadataKey::from_bytes(name.as_bytes()) else {
            notes.push(format!(
                "the header `{name}` is not a valid gRPC metadata name and was not sent"
            ));
            continue;
        };
        match AsciiMetadataValue::try_from(value.as_str()) {
            Ok(val) => {
                map.insert(key, val);
            }
            Err(_) => notes.push(format!(
                "the header `{name}` has a value this transport cannot carry and was not sent"
            )),
        }
    }
    (map, notes)
}

/// How a `WARN` names the operator's file: the path they put in `OTEL_CONFIG_FILE`, exactly as they
/// wrote it. The fallback is for a plan a test hands [`install_processors`] directly, with no file
/// behind it — the note still has to say what it is about.
fn config_file_label(host: &Host) -> String {
    host.config_file
        .map(|p| p.display().to_string())
        .unwrap_or_else(|| "the telemetry config".to_string())
}

/// Installs a provider with one processor per entry, each holding `exporter`. Split out of [`init`]
/// so the tests can put a capturing exporter here and assert what the product actually does with
/// the values the file carried.
fn install_processors<E: SpanExporter + 'static>(
    host: &Host,
    plan: &Plan,
    processors: Vec<(E, Processor)>,
    counters: Arc<Counters>,
) -> bool {
    // The host's attribute keys, built once for this host (#495) — before the resource, which
    // carries one of them (`{scope}.source.server`) as its own attribute.
    let keys = build_keys(host.scope);
    let mut b = SdkTracerProvider::builder().with_resource(resource(host, plan, keys));
    if let Some(t) = &plan.traces {
        b = b.with_sampler(Box::new(sdk_sampler(&t.sampler)) as Box<dyn ShouldSample>);
        b = b.with_span_limits(span_limits(&t.limits));
    }
    for (exporter, spec) in processors {
        let wrapped = RateLimited {
            inner: exporter,
            counters: counters.clone(),
        };
        // Only the batch processor is installed, whatever the file asked for (#490). The SDK's
        // `SimpleSpanProcessor` exports with `futures_executor::block_on` **on the task that ended
        // the span**, holding the exporter's mutex while it waits on a transport future that needs
        // a runtime driver — and the task that ends a transaction span is the binlog reader. An
        // operator must not be able to put a network export on the hot path by editing a file, so
        // `simple` becomes a batch processor over the same exporter, and the swap is said once,
        // naming the file: a config that is quietly ignored is worse than one that says what it did.
        #[cfg(test)]
        let asked_for_simple = matches!(spec, Processor::Simple { .. });
        let batch = match spec {
            Processor::Batch { batch, .. } => batch,
            Processor::Simple { .. } => {
                warn_once(&format!(
                    "{}: simple exports synchronously on the caller's task; batch is used \
                     (only the batch processor is supported)",
                    config_file_label(host),
                ));
                config::Batch {
                    schedule_delay: config::BATCH_SCHEDULE_DELAY,
                    export_timeout: config::BATCH_EXPORT_TIMEOUT,
                    max_queue_size: config::BATCH_MAX_QUEUE_SIZE,
                    max_export_batch_size: config::BATCH_MAX_EXPORT_BATCH_SIZE,
                }
            }
        };
        // The installer's decision, recorded where a test can read it instead of inferring it from
        // what a collector was later sent (#490).
        #[cfg(test)]
        record_install(asked_for_simple);
        // Every knob of the batch processor is given explicitly, the ones the file left out
        // included, because `BatchConfig`'s own defaults seed themselves from `OTEL_BSP_*`.
        // The SDK's builder has no setter for the export timeout outside its experimental
        // async-runtime feature, so this one knob stays the environment's if the file names
        // a value of its own — said once, like every other gap, and named in the docs.
        if batch.export_timeout != config::BATCH_EXPORT_TIMEOUT {
            warn_once(&format!(
                "the file's `export_timeout` of {:?} cannot be set on the batch processor \
                 by this SDK build (OTEL_BSP_MAX_EXPORT_TIMEOUT is the SDK's own door); \
                 exports use {:?}",
                batch.export_timeout,
                config::BATCH_EXPORT_TIMEOUT
            ));
        }
        b = b.with_span_processor(BatchSpanProcessor::new(
            wrapped,
            BatchConfigBuilder::default()
                .with_max_queue_size(batch.max_queue_size)
                .with_max_export_batch_size(batch.max_export_batch_size)
                .with_scheduled_delay(batch.schedule_delay)
                .build(),
        ));
    }
    let provider = b.build();
    // The instrumentation scope is the host's namespace (#466): a lazywf process reports its spans
    // under `lazy-wire-fire`, not `lazyview`. `prefix` carries the same value to [`span`], which
    // builds each span name as `{prefix}.{suffix}`.
    let tracer = provider.tracer(host.scope);
    *TELEMETRY.lock().unwrap_or_else(|e| e.into_inner()) = Some(Arc::new(Telemetry {
        provider,
        tracer,
        prefix: host.scope,
        keys,
        counters,
    }));
    STATE.store(ON, Ordering::Relaxed);
    true
}

/// The file's sampler, as the SDK's own. `parent_based` maps to the SDK's parent-based sampler with
/// only the branches the file named overridden, so the specification's defaults stay the SDK's.
fn sdk_sampler(s: &Sampler) -> SdkSampler {
    match s {
        Sampler::AlwaysOn => SdkSampler::AlwaysOn,
        Sampler::AlwaysOff => SdkSampler::AlwaysOff,
        Sampler::Ratio(r) => SdkSampler::TraceIdRatioBased(*r),
        Sampler::ParentBased {
            root,
            remote_parent_sampled,
            remote_parent_not_sampled,
            local_parent_sampled,
            local_parent_not_sampled,
        } => {
            let mut p = SdkSampler::parent_based(box_sampler(root));
            if let Some(x) = remote_parent_sampled {
                p = p.with_remote_parent_sampled(box_sampler(x));
            }
            if let Some(x) = remote_parent_not_sampled {
                p = p.with_remote_parent_not_sampled(box_sampler(x));
            }
            if let Some(x) = local_parent_sampled {
                p = p.with_local_parent_sampled(box_sampler(x));
            }
            if let Some(x) = local_parent_not_sampled {
                p = p.with_local_parent_not_sampled(box_sampler(x));
            }
            SdkSampler::ParentBased(Box::new(p))
        }
    }
}

fn box_sampler(s: &Sampler) -> Box<dyn ShouldSample> {
    Box::new(sdk_sampler(s)) as Box<dyn ShouldSample>
}

/// The file's `tracer_provider.limits`, over the SDK's own defaults.
fn span_limits(l: &config::Limits) -> SpanLimits {
    let mut sl = SpanLimits::default();
    if let Some(v) = l.attribute_count {
        sl.max_attributes_per_span = v;
    }
    if let Some(v) = l.event_count {
        sl.max_events_per_span = v;
    }
    if let Some(v) = l.link_count {
        sl.max_links_per_span = v;
    }
    if let Some(v) = l.event_attribute_count {
        sl.max_attributes_per_event = v;
    }
    if let Some(v) = l.link_attribute_count {
        sl.max_attributes_per_link = v;
    }
    sl
}

/// The resource: who produced this telemetry. What the file's `resource` section says wins; the
/// defaults *under* it are the host's service name and the crate version. `telemetry.sdk.*` comes
/// from the SDK's own detector, which reads no environment — the `OTEL_RESOURCE_ATTRIBUTES` and
/// `OTEL_SERVICE_NAME` names reach the resource through the file's `${…}` substitution, which is
/// why the SDK's env detector is deliberately not installed here. The source's identity carries the
/// host's own key too (`{scope}.source.server`, #495), taken from the same table a span reads.
fn resource(host: &Host, plan: &Plan, keys: &Keys) -> Resource {
    let mut ours: Vec<KeyValue> = plan
        .resource
        .iter()
        .map(|(k, v)| KeyValue::new(Key::new(Cow::Owned(k.clone())), Cow::Owned(v.clone())))
        .collect();
    let has = |key: &str| ours.iter().any(|a| a.key.as_str() == key);
    let (want_name, want_version) = (!has(SERVICE_NAME), !has(SERVICE_VERSION));
    if want_name {
        ours.push(KeyValue::new(
            Key::from_static_str(SERVICE_NAME),
            host.service_name,
        ));
    }
    if want_version {
        ours.push(KeyValue::new(
            Key::from_static_str(SERVICE_VERSION),
            host.service_version,
        ));
    }
    if let (Some(s), Some(key)) = (host.source, keys.get(attr::SOURCE_SERVER)) {
        // Owned: `host` is a borrow of the caller's, and a resource attribute outlives this call.
        ours.push(KeyValue::new(key, s.to_owned()));
    }
    Resource::builder_empty()
        .with_attributes(ours)
        .with_detector(Box::new(TelemetryResourceDetector))
        .build()
}

/// How long the exit path waits for the last batch.
const FLUSH_TIMEOUT: Duration = Duration::from_secs(3);

/// Flushes and closes the exporter. On the engine's exit path, bounded by [`FLUSH_TIMEOUT`] so a
/// collector that has gone cannot hold a shutdown open.
pub fn shutdown() {
    let t = TELEMETRY.lock().unwrap_or_else(|e| e.into_inner()).clone();
    if let Some(t) = t {
        let _ = t.provider.shutdown_with_timeout(FLUSH_TIMEOUT);
    }
}

/// The OTLP exporter with its failures turned into a rate-limited WARN: an unreachable collector
/// is never an error the pipeline sees, and never a log line per batch either.
#[derive(Debug)]
struct RateLimited<E> {
    inner: E,
    counters: Arc<Counters>,
}

impl<E: SpanExporter + 'static> SpanExporter for RateLimited<E> {
    async fn export(&self, batch: Vec<SpanData>) -> opentelemetry_sdk::error::OTelSdkResult {
        self.inner
            .export(batch)
            .await
            .inspect_err(|e| self.counters.note(&e.to_string()))
    }

    fn force_flush(&self) -> opentelemetry_sdk::error::OTelSdkResult {
        self.inner.force_flush()
    }

    fn shutdown(&self) -> opentelemetry_sdk::error::OTelSdkResult {
        self.inner.shutdown()
    }

    fn shutdown_with_timeout(&self, timeout: Duration) -> opentelemetry_sdk::error::OTelSdkResult {
        self.inner.shutdown_with_timeout(timeout)
    }

    /// The provider's resource, handed to the exporter underneath. The SDK calls this on every
    /// processor's exporter when the provider is built, and an OTLP exporter attaches a request's
    /// resource from **this call alone** — the trait default is a silent no-op, so a wrapper that
    /// does not forward it exports every span under an empty resource and every service looks
    /// like one anonymous producer (#465). It forwards, and the test
    /// `the_provider_resource_reaches_the_exporter_through_the_wrappers` keeps it true.
    fn set_resource(&mut self, resource: &Resource) {
        self.inner.set_resource(resource)
    }
}

/// The exporter the file names, as one type so that the SDK's own processors can hold whichever
/// combination of exporters the file lists.
#[derive(Debug)]
enum Built {
    // Boxed: the OTLP exporter is hundreds of bytes and the console one is nothing, and this enum
    // is held by every processor the file names.
    Otlp(Box<opentelemetry_otlp::SpanExporter>),
    Console,
    /// Test-only (#465): the slot the module's tests read where the OTLP exporter sits, so the
    /// whole stack a start builds — provider, SDK processors, `RateLimited`, `Built` — can be run
    /// against what `set_resource` really forwards to the exporter that would send.
    #[cfg(test)]
    Probe(Arc<Mutex<ProbeSeen>>),
}

/// Test-only (#465): what [`Built::Probe`] was given — the resource the provider handed down at
/// build time, and the batches that went out through it (proof the same stack still exports).
#[cfg(test)]
#[derive(Default, Debug, Clone)]
pub(crate) struct ProbeSeen {
    pub(crate) resource: Option<Resource>,
    pub(crate) batches: usize,
    pub(crate) spans: usize,
}

impl SpanExporter for Built {
    async fn export(&self, batch: Vec<SpanData>) -> opentelemetry_sdk::error::OTelSdkResult {
        match self {
            Built::Otlp(e) => e.export(batch).await,
            Built::Console => {
                for s in &batch {
                    // The model's `console` exporter: what a span is, on stdout. Only ever
                    // reached when the operator asked for it.
                    println!(
                        "otel span name={} trace_id={} span_id={} kind={:?} attributes={} \
                         links={} status={:?}",
                        s.name,
                        hex(&s.span_context.trace_id().to_bytes()),
                        hex(&s.span_context.span_id().to_bytes()),
                        s.span_kind,
                        s.attributes.len(),
                        s.links.len(),
                        s.status
                    );
                }
                Ok(())
            }
            #[cfg(test)]
            Built::Probe(seen) => {
                let mut seen = seen.lock().unwrap_or_else(|e| e.into_inner());
                seen.batches += 1;
                seen.spans += batch.len();
                Ok(())
            }
        }
    }

    fn force_flush(&self) -> opentelemetry_sdk::error::OTelSdkResult {
        match self {
            Built::Otlp(e) => e.force_flush(),
            Built::Console => Ok(()),
            #[cfg(test)]
            Built::Probe(_) => Ok(()),
        }
    }

    fn shutdown(&self) -> opentelemetry_sdk::error::OTelSdkResult {
        match self {
            Built::Otlp(e) => e.shutdown(),
            Built::Console => Ok(()),
            #[cfg(test)]
            Built::Probe(_) => Ok(()),
        }
    }

    fn shutdown_with_timeout(&self, timeout: Duration) -> opentelemetry_sdk::error::OTelSdkResult {
        match self {
            Built::Otlp(e) => e.shutdown_with_timeout(timeout),
            Built::Console => Ok(()),
            #[cfg(test)]
            Built::Probe(_) => Ok(()),
        }
    }

    /// The resource a request is sent with — see [`RateLimited::set_resource`] for why every
    /// layer of this stack must forward it (#465). The OTLP exporter is the one that carries a
    /// resource (it is the one with a request to carry it on); the console exporter prints
    /// spans, not requests, so it has nothing to receive.
    fn set_resource(&mut self, resource: &Resource) {
        match self {
            Built::Otlp(e) => e.set_resource(resource),
            Built::Console => {}
            #[cfg(test)]
            Built::Probe(seen) => {
                seen.lock().unwrap_or_else(|e| e.into_inner()).resource = Some(resource.clone());
            }
        }
    }
}

fn hex(bytes: &[u8]) -> String {
    let mut out = String::with_capacity(bytes.len() * 2);
    for b in bytes {
        out.push_str(&format!("{b:02x}"));
    }
    out
}

/// The current telemetry, when there is one. Only the on-path reaches the lock.
fn telemetry() -> Option<Arc<Telemetry>> {
    if !enabled() {
        return None;
    }
    TELEMETRY.lock().unwrap_or_else(|e| e.into_inner()).clone()
}

/// The span handle. The `Default` value is a *disabled* handle: no SDK span, no context, every
/// method a no-op — so a call site reads the same whether telemetry is on or off.
#[derive(Default)]
pub struct Span {
    inner: Option<SdkSpan>,
    /// This span's own context, kept for the seam ([`Span::trace_parent`]) and for children.
    me: Option<SpanContext>,
    /// The installed host's key table, from the telemetry that opened this span. `None` on a
    /// disabled handle — which is why every setter below returns before it looks a key up, and why
    /// an attribute used with no table records nothing instead of panicking (#495).
    keys: Option<&'static Keys>,
}

impl Span {
    /// `true` when the sampler took this span, i.e. whether stamping or linking to it says
    /// anything. A disabled handle and a recorded-but-unsampled one both answer `false`.
    pub fn sampled(&self) -> bool {
        self.me.is_some()
    }

    /// The value to stamp for the seam: this span's W3C parent, or `None` when it was not sampled,
    /// which is what keeps an unsampled batch from carrying or allocating anything.
    pub fn trace_parent(&self) -> Option<TraceParent> {
        self.me.as_ref().and_then(TraceParent::from_span_context)
    }

    /// Records a failure. `what` names the *class* of failure (`"timeout"`, `"target"`), and the
    /// signature is `&'static str` on purpose: an error's text can carry a table name or a value,
    /// and nothing of the sort belongs in a span.
    ///
    /// The class goes on the span twice, because that is what the two names are for: as the error
    /// status's description, and as [`error.type`](https://opentelemetry.io/docs/specs/semconv/registry/attributes/error/),
    /// the standard attribute for the class of a failed operation (#495). The conventions set
    /// `error.type` only where the operation failed, which is the only path that reaches this
    /// method; [`Span::ok`] sets the outcome and no error type.
    pub fn fail(&mut self, what: &'static str) {
        let (Some(s), Some(keys)) = (self.inner.as_mut(), self.keys) else {
            return;
        };
        s.set_status(Status::error(what.to_owned()));
        // `filter_map` over the two keys rather than a `Vec`: a failure still allocates nothing for
        // its attributes beyond the SDK's own.
        s.set_attributes(
            [
                keys.get(attr::OUTCOME)
                    .map(|k| KeyValue::new(k, outcome::ERROR)),
                keys.get(attr::ERROR_TYPE).map(|k| KeyValue::new(k, what)),
            ]
            .into_iter()
            .flatten(),
        );
    }

    /// Records an attribute that is only known when the work is done (a count, the boundary a
    /// transaction reached). No-op on a disabled handle.
    pub fn set_str(&mut self, k: Attr, v: impl Into<Cow<'static, str>>) {
        let (Some(s), Some(keys)) = (self.inner.as_mut(), self.keys) else {
            return;
        };
        if let Some(key) = keys.get(k) {
            s.set_attributes([KeyValue::new(key, v.into())]);
        }
    }

    /// [`Span::set_str`] for a count or an id.
    pub fn set_u64(&mut self, k: Attr, v: u64) {
        let (Some(s), Some(keys)) = (self.inner.as_mut(), self.keys) else {
            return;
        };
        if let Some(key) = keys.get(k) {
            s.set_attributes([KeyValue::new(key, v as i64)]);
        }
    }

    /// Records that the work succeeded, so a backend can tell "span with no outcome" (never
    /// finished) from "finished, nothing to do". No `error.type`: the conventions set that one only
    /// where the operation did not succeed.
    pub fn ok(&mut self) {
        let (Some(s), Some(keys)) = (self.inner.as_mut(), self.keys) else {
            return;
        };
        if let Some(key) = keys.get(attr::OUTCOME) {
            s.set_attributes([KeyValue::new(key, outcome::SUCCESS)]);
        }
    }
}

impl Drop for Span {
    fn drop(&mut self) {
        // Ending is what hands a span to the exporter; a disabled handle has nothing to end.
        if let Some(mut s) = self.inner.take() {
            s.end();
        }
    }
}

/// The attributes and links a span is built with. [`span`] runs its closure **only when tracing is
/// on**, so the off path never builds a `Vec`, a `KeyValue`, or touches the SDK at all.
pub struct SpanInit {
    attrs: Vec<KeyValue>,
    links: Vec<Link>,
    parent: Option<SpanContext>,
    kind: SpanKind,
    /// The installed host's key table, copied from the telemetry [`span`] found (#495): building an
    /// attribute is one `Key` clone out of it, never a `format!` or an allocation for the key.
    keys: Option<&'static Keys>,
}

impl SpanInit {
    /// Records one attribute under the key the installed host carries for `k`. With no table — the
    /// state a handle has when telemetry is off, and the only state an `Attr` can meet before
    /// [`init`] — nothing is recorded, and nothing panics.
    fn push(&mut self, k: Attr, v: impl Into<opentelemetry::Value>) {
        if let Some(key) = self.keys.and_then(|keys| keys.get(k)) {
            self.attrs.push(KeyValue::new(key, v.into()));
        }
    }

    /// A string attribute; `Cow` so a `&'static str` costs nothing.
    pub fn str(&mut self, k: Attr, v: impl Into<Cow<'static, str>>) {
        self.push(k, v.into());
    }

    pub fn i64(&mut self, k: Attr, v: i64) {
        self.push(k, v);
    }

    pub fn u64(&mut self, k: Attr, v: u64) {
        // OTel's integer attribute is signed; what goes in here are counts, ids and offsets.
        self.push(k, v as i64);
    }

    pub fn bool(&mut self, k: Attr, v: bool) {
        self.push(k, v);
    }

    /// Links this span to the span `p` names. The merge of N events into one delivery is a set of
    /// LINKS, never a parent-child relation (agreement §3). `false` once [`MAX_LINKS`] is reached:
    /// the batch is still applied in full, only the links are capped.
    pub fn link(&mut self, p: &TraceParent) -> bool {
        if self.links.len() >= MAX_LINKS {
            return false;
        }
        match p.span_context() {
            Some(cx) => {
                self.links.push(Link::with_context(cx));
                true
            }
            None => false,
        }
    }

    /// Links every parent of `batch` that still fits; returns how many were taken.
    pub fn links(&mut self, batch: &[TraceParent]) -> usize {
        let mut n = 0;
        for p in batch {
            if self.links.len() >= MAX_LINKS {
                break;
            }
            if self.link(p) {
                n += 1;
            }
        }
        n
    }

    /// Makes `parent`'s span this span's parent (a no-op when `parent` is disabled, leaving a root).
    pub fn parent(&mut self, parent: &Span) {
        self.parent = parent.me.clone();
    }

    /// Makes the stamped seam value `p` this span's parent — the embedder's side of the seam, where
    /// a delivery span hangs off the binlog span lazyview stamped at read time.
    pub fn parent_from(&mut self, p: &TraceParent) {
        self.parent = p.span_context();
    }

    /// The span kind: `Internal` everywhere except where work crosses a process boundary.
    pub fn kind(&mut self, kind: SpanKind) {
        self.kind = kind;
    }
}

/// Opens a span named `{prefix}.{name}`: `name` is one of the [`span`] suffixes and `prefix` is the
/// host's scope (given to [`init`], #466), so each host's spans carry its own namespace. `build` —
/// the attributes and the links — runs **only when tracing is on**: with `OTEL_CONFIG_FILE` unset
/// this returns a disabled handle after one atomic load, which is the whole off-is-free mechanism,
/// and is what `tests/otel_off_free.rs` measures in allocations. The prefixed name is built on the
/// on path only, where the `Vec` of attributes costs far more than one `String`.
///
/// The span ends when the handle is dropped, so bind it for as long as the work it covers: for an
/// `async` span, across its `.await`s.
#[must_use = "the span ends when the handle is dropped: bind it to the work it covers"]
pub fn span(name: &'static str, build: impl FnOnce(&mut SpanInit)) -> Span {
    let Some(t) = telemetry() else {
        return Span::default();
    };
    let mut si = SpanInit {
        attrs: Vec::with_capacity(8),
        links: Vec::new(),
        parent: None,
        kind: SpanKind::Internal,
        keys: Some(t.keys),
    };
    build(&mut si);
    let parent_cx = match &si.parent {
        Some(p) => Context::new().with_remote_span_context(p.clone()),
        None => Context::new(),
    };
    // The host's scope prefixes the agreed suffix (owned: `name` is a `&'static str` suffix and the
    // joined name is not). On the on path only — the off path returned above before any allocation.
    let b =
        opentelemetry::trace::SpanBuilder::from_name(Cow::Owned(format!("{}.{name}", t.prefix)))
            .with_kind(si.kind)
            .with_attributes(si.attrs)
            .with_links(si.links);
    let s = b.start_with_context(&t.tracer, &parent_cx);
    // The started span's own context is what the seam stamps and what children point at. Taken
    // from the span, not the parent: an unsampled span's context is invalid, and `None` then means
    // "nothing is stamped", which is how the unsampled path stays free.
    let me = s.span_context().clone();
    Span {
        inner: Some(s),
        me: (me.is_valid() && me.is_sampled()).then_some(me),
        // The same table the attributes above were keyed from, kept for the setters that run when
        // the work is done (`set_str`, `ok`, `fail`). A copy of a reference: no refcount, and the
        // off path returned before it could ever need one.
        keys: Some(t.keys),
    }
}

/// The W3C propagator, for a host that wants to read a `traceparent` a caller sent it or write one
/// into an outgoing request (lazywf's delivery glue does exactly this).
pub fn propagator() -> &'static opentelemetry_sdk::propagation::TraceContextPropagator {
    static P: OnceLock<opentelemetry_sdk::propagation::TraceContextPropagator> = OnceLock::new();
    P.get_or_init(opentelemetry_sdk::propagation::TraceContextPropagator::new)
}

/// Test-only: installs the provider [`init`] would have built from `plan`, with each given exporter
/// in the processor the file said, runs `f`, and puts the cell back the way it was. Serialised:
/// exactly one test may hold telemetry at a time, and the same window starts empty in every way a
/// run is measured — no provider, no notes, no installer report ([`reset`], [`last_install`]) —
/// because a note is promised once per run and a report says what *this* window built, so neither
/// may depend on which test ran before it. The `exporter` inside each processor spec only says which
/// *kind* of processor to build — the exporter itself is the one passed in.
#[cfg(test)]
pub(crate) fn with_plan<R, E: SpanExporter + 'static>(
    host: &Host,
    plan: &Plan,
    processors: Vec<(E, Processor)>,
    f: impl FnOnce() -> R,
) -> R {
    let _g = env_lock();
    reset();
    install_processors(host, plan, processors, Arc::new(Counters::default()));
    let out = f();
    shutdown();
    reset();
    out
}

/// Test-only: the ordinary case — one `simple` processor sending to `exporter`, the SDK's default
/// sampler and limits, the file's resource empty. What gets installed is the batch processor
/// [`install_processors`] builds for a `simple` entry (#490), and `with_plan`'s shutdown is what
/// drains it, so a test reads the exporter after this helper returns.
#[cfg(test)]
pub(crate) fn with_telemetry<R>(
    host: &Host,
    exporter: impl SpanExporter + 'static,
    f: impl FnOnce() -> R,
) -> R {
    let plan = Plan {
        traces: Some(self::config::Traces {
            sampler: Sampler::AlwaysOn,
            processors: Vec::new(),
            limits: config::Limits::default(),
        }),
        ..Plan::default()
    };
    with_plan(
        host,
        &plan,
        vec![(
            exporter,
            Processor::Simple {
                exporter: Exporter::Console,
            },
        )],
        f,
    )
}

/// Test-only: gives a batch processor its turn to export (the exit path's flush, without its
/// shutdown), so a test can see what a batch actually left in.
#[cfg(test)]
pub(crate) fn flush() {
    if let Some(t) = telemetry() {
        let _ = t.provider.force_flush();
    }
}

/// Test-only: runs `f` with the cell forced back to unset (the state a process that never called
/// [`init`] holds), so the off-path tests do not depend on test order.
#[cfg(test)]
pub(crate) fn with_off<R>(f: impl FnOnce() -> R) -> R {
    let _g = env_lock();
    reset();
    let out = f();
    reset();
    out
}

/// Test-only: takes the module's one test lock ([`test_lock`]), which every test in this module's
/// tree holds around any access to the **process environment**: a flat `OTEL_*` name a test sets or
/// removes, and the same name a file's `${…}` reference reads while [`config::read_file`]
/// substitutes it.
///
/// libtest runs the tests on parallel threads and the environment is one global the whole process
/// shares, so the test that writes a name and the test that reads one are only safe while they
/// hold the *same* lock. That was #456: `otel::tests` set `OTEL_EXPORTER_OTLP_ENDPOINT` under this
/// lock while `otel::config::tests` removed and read the same name with no lock at all, and so
/// read the other test's endpoint. The audit is
/// `git grep -nE 'set_var|remove_var|env::var' -- src/otel src/otel.rs`: every test that matches
/// holds this guard, so a name is never in the air while another test reads it.
///
/// It is also the lock of the telemetry once-cell — one test holds telemetry at a time — which is
/// why [`with_plan`], [`with_telemetry`] and [`with_off`] take it too. A test that holds it may
/// still call those: the guard is re-entrant on its own thread, because the window in which a
/// test's name is set has to cover the install that must ignore it.
#[cfg(test)]
#[must_use = "the lock is what makes the shared environment safe: hold it for the whole window"]
pub(crate) fn env_lock() -> test_lock::EnvLock {
    test_lock::take()
}

#[cfg(test)]
fn reset() {
    STATE.store(UNSET, Ordering::Relaxed);
    *TELEMETRY.lock().unwrap_or_else(|e| e.into_inner()) = None;
    // The notes belong to the run the test is simulating, so they go back with the provider: a test
    // that asserts a note is said once starts from a run that has said nothing.
    reset_notes();
    // …and so does the installer's report of what it built.
    LAST_INSTALL.with(|c| c.set(None));
}

/// What one [`install_processors`] call put on the provider, recorded for the tests that have to see
/// the installer's *decision* (#490) rather than infer it from what a collector was later sent. A
/// file's `simple` is not what lands on the provider — every entry becomes a batch processor — so
/// the two counts together are the swap: `from_simple` of the `batch` ones are the entries the file
/// had asked for as `simple`.
#[cfg(test)]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct Install {
    /// Batch processors on the provider — which is every processor there is.
    pub(crate) batch: usize,
    /// Of those, the entries the file said `simple` ([#490]).
    pub(crate) from_simple: usize,
}

#[cfg(test)]
thread_local! {
    /// What this thread's last [`install_processors`] built. A thread-local rather than a field of
    /// [`TELEMETRY`] or of [`Counters`], because [`with_plan`]'s trailing [`reset`] takes the
    /// provider away before the test reads it, and because a window must be able to say only what
    /// *its own* window built: these tests run on parallel threads and the provider is process-global.
    static LAST_INSTALL: std::cell::Cell<Option<Install>> = const { std::cell::Cell::new(None) };
}

#[cfg(test)]
fn record_install(asked_for_simple: bool) {
    LAST_INSTALL.with(|c| {
        let mut report = c.get().unwrap_or_default();
        report.batch += 1;
        if asked_for_simple {
            report.from_simple += 1;
        }
        c.set(Some(report));
    });
}

/// Test-only: the report of the last [`install_processors`] on this thread, `None` since [`reset`].
#[cfg(test)]
pub(crate) fn last_install() -> Option<Install> {
    LAST_INSTALL.with(|c| c.get())
}

/// The one lock of this module's test tree (#456): the process environment and the telemetry
/// once-cell are both process-global, and libtest runs these tests on parallel threads. Last in the
/// file because nothing may follow a test module (`clippy::items_after_test_module`).
#[cfg(test)]
mod test_lock {
    use std::cell::Cell;
    use std::sync::{Mutex, MutexGuard};

    static LOCK: Mutex<()> = Mutex::new(());

    thread_local! {
        /// How many guards of [`LOCK`] this thread holds. The outermost one owns the mutex; the
        /// rest are one test nesting inside its own window (through [`super::with_plan`]).
        static HELD: Cell<u32> = const { Cell::new(0) };
    }

    /// The RAII guard of [`super::env_lock`]: the mutex goes back with the outermost guard.
    pub(crate) struct EnvLock {
        /// The mutex itself, held only by the outermost guard of this thread; `None` for a window
        /// nested inside its own test's window.
        guard: Option<MutexGuard<'static, ()>>,
    }

    pub(crate) fn take() -> EnvLock {
        let nested = HELD.with(|h| {
            let held = h.get();
            h.set(held + 1);
            held
        });
        // Only the outermost guard really locks. A poisoned mutex still yields its guard: a test
        // that panicked while holding it is no reason to stop the rest of the run.
        let guard = (nested == 0).then(|| LOCK.lock().unwrap_or_else(|e| e.into_inner()));
        EnvLock { guard }
    }

    impl Drop for EnvLock {
        fn drop(&mut self) {
            HELD.with(|h| h.set(h.get() - 1));
            // Taking the guard out is the release: the mutex goes back with it.
            self.guard.take();
        }
    }
}
