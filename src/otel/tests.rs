//! The module's own tests: the seam's grammar, what the ON path really puts on the wire, that the
//! OFF path builds nothing, and that a collector which is not there changes nothing about a run.
//!
//! The exporter is a capturing one (`Capture`), so these tests assert what a collector would have
//! been sent without needing a collector. The environment of a collector setup is process-wide and
//! libtest runs these tests on parallel threads, so a test that reads, sets or removes an `OTEL_*`
//! name — directly or through a file's `${…}` reference — holds [`env_lock`] for its whole window
//! (#456). This is the one place in the crate that writes it.

use super::*;
use opentelemetry::Value;
use opentelemetry_sdk::error::{OTelSdkError, OTelSdkResult};
use opentelemetry_sdk::trace::SpanData;
use std::sync::{Arc, Condvar, Mutex};

/// Spans as the SDK produced them, and the resource the provider handed this exporter at build
/// time: what an OTLP collector would have received.
#[derive(Clone, Default, Debug)]
struct Capture(Arc<Mutex<Vec<SpanData>>>, Arc<Mutex<Option<Resource>>>);

impl SpanExporter for Capture {
    async fn export(&self, batch: Vec<SpanData>) -> OTelSdkResult {
        let me = self.0.clone();
        me.lock().unwrap_or_else(|e| e.into_inner()).extend(batch);
        Ok(())
    }

    fn set_resource(&mut self, resource: &Resource) {
        *self.1.lock().unwrap_or_else(|e| e.into_inner()) = Some(resource.clone());
    }
}

impl Capture {
    /// Everything the exporter was given, as it stood when this was called. Normally that is
    /// everything: [`super::with_telemetry`]'s `shutdown` flushed the queue. It is not a promise —
    /// the flush waits only for the worker to answer — so a test that expects spans reads them
    /// through [`Capture::taken_at_least`] or [`Capture::one`] instead (#505).
    fn taken(&self) -> Vec<SpanData> {
        self.0.lock().unwrap_or_else(|e| e.into_inner()).clone()
    }

    /// The spans as the exporter received them, once the worker has handed over at least `want` of
    /// them ([`wait_until`]). Reading [`Capture::taken`] straight after a span ended reads a
    /// condition the batch worker may still owe (#505); the caller still asserts the exact number
    /// it expected, so the wait takes the race out and decides nothing.
    fn taken_at_least(&self, want: usize) -> Vec<SpanData> {
        wait_until(|| self.0.lock().unwrap_or_else(|e| e.into_inner()).len() >= want);
        self.taken()
    }

    /// The resource the SDK's provider handed this exporter, if it ever did — the claim #465
    /// broke: a processor wrapper that does not forward `set_resource` leaves this `None` and
    /// every request goes out without a resource.
    fn resource(&self) -> Option<Resource> {
        self.1.lock().unwrap_or_else(|e| e.into_inner()).clone()
    }

    /// The span opened from the `span` suffix `name`, found under its full (`{TEST_SCOPE}.{name}`)
    /// name — the copy set prefixes every span name with the host's scope (#466), so a test names
    /// a span by its suffix and this resolves the name the exporter actually received. Waits for it
    /// to arrive first: the export that carries it is the worker thread's (#505), and the panic
    /// below is what says it never did.
    fn one(&self, name: &str) -> SpanData {
        let full = full_name(name);
        wait_until(|| {
            self.0
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .iter()
                .any(|s| s.name.as_ref() == full)
        });
        let hit = self
            .taken()
            .into_iter()
            .find(|s| s.name.as_ref() == full)
            .unwrap_or_else(|| panic!("no span named {full} was exported"));
        hit
    }
}

/// An exporter whose collector is not there: every export fails, which the module must survive.
#[derive(Default, Debug)]
struct Unreachable;

impl SpanExporter for Unreachable {
    async fn export(&self, _batch: Vec<SpanData>) -> OTelSdkResult {
        Err(OTelSdkError::InternalFailure("connection refused".into()))
    }
}

/// The instrumentation scope / span-name prefix the test host names itself with. Since #466 it is a
/// parameter of `init`, so the tests choose one; the exporter sees spans named
/// `{TEST_SCOPE}.{suffix}` (see [`full_name`], [`Capture::one`]). A distinctly non-`lazyview` name
/// would prove the point too, but this keeps the resource assertions (`service.name`) readable;
/// `each_host_names_its_own_scope_and_spans` proves the mechanism with a foreign host.
const TEST_SCOPE: &str = "lazyview-test";

/// The full span name a span opened from the `span` suffix `name` is exported under: the test
/// host's scope, then the suffix (the copy set joins them at [`span`], #466).
fn full_name(name: &str) -> String {
    format!("{TEST_SCOPE}.{name}")
}

/// How long a held export waits before the test gives up on it: far above [`END_BOUND`], so the
/// shape #490 exists to keep out — an export on the caller's task — fails an assertion instead of
/// hanging the suite.
const GATE_CAP: Duration = Duration::from_secs(10);

/// What ending a span is allowed to cost the caller while a collector is slow. A batch processor's
/// `on_end` is a channel send; anything that waits for the network is orders of magnitude outside
/// this.
const END_BOUND: Duration = Duration::from_secs(1);

/// How long a test waits for the batch worker to have brought a condition about (#505), and how
/// often it looks. The cap is far above what a drain of this module's test-sized queue costs; the
/// poll is how a bounded wait spends that cap without being an observation window.
const CONVERGE_CAP: Duration = Duration::from_secs(5);
const CONVERGE_POLL: Duration = Duration::from_millis(10);

/// A batch `schedule_delay` far beyond any test's lifetime, for the one test whose claim is that the
/// worker has *not* exported yet: on a runner that keeps this test's threads off the CPU for seconds
/// at a time, even the shipped [`config::BATCH_SCHEDULE_DELAY`] can fall due mid-test and export the
/// span the test is still holding (#505). A flush does not wait for it, so the flush half of that
/// test stays real; the shipped delay is the config reader's subject, named in the test itself.
const HOLD_SCHEDULE: Duration = Duration::from_secs(600);

/// Waits up to [`CONVERGE_CAP`], polling every [`CONVERGE_POLL`], for `done` to hold, and says
/// whether it did.
///
/// What a batch processor does with a span — the export, and everything an exporter's `export`
/// writes on its way out — happens on the processor's own thread, so neither [`super::flush`] nor
/// [`super::shutdown`] is a promise that it happened: each waits only for the worker to answer, up
/// to the SDK's force-flush timeout and [`FLUSH_TIMEOUT`] (bounded, so a collector that has gone
/// can never hold a run open), and the module ignores what either returns. A test that reads what
/// an export left behind therefore waits for the condition itself — the owner's rule for comparing
/// at convergence, and the fix for #505, where `export_errors` was read as though the flush that
/// triggered the attempt had also completed it. `false` out of here is the assertion failing, not a
/// run that was cut short.
fn wait_until(mut done: impl FnMut() -> bool) -> bool {
    let deadline = std::time::Instant::now() + CONVERGE_CAP;
    loop {
        if done() {
            return true;
        }
        if std::time::Instant::now() >= deadline {
            return false;
        }
        std::thread::sleep(CONVERGE_POLL); // poll of the bounded wait, not a window
    }
}

/// The words [`install_processors`] must say when a file asks for `simple`. Asserted verbatim: an
/// operator who reads this line has to be able to find it in the docs.
const SIMPLE_NOTE: &str = "simple exports synchronously on the caller's task; batch is used";

/// A collector that is slow to answer (#490): every `export` notes the spans it was given and the
/// **thread** it was called on, then waits at a gate only the test opens. Which thread that is is the
/// whole question — the SDK's simple processor exports on the task that ended the span, the batch
/// processor on its own worker thread — and [`GATE_CAP`] is what keeps a regression a failure rather
/// than a hung run.
#[derive(Clone, Debug, Default)]
struct Held {
    seen: Arc<Mutex<Seen>>,
    /// `false` holds every export at the gate.
    gate: Arc<Mutex<bool>>,
    opened: Arc<Condvar>,
}

#[derive(Debug, Default)]
struct Seen {
    /// The thread of every `export` call that reached the exporter, in call order.
    threads: Vec<std::thread::ThreadId>,
    spans: Vec<SpanData>,
}

impl Held {
    fn threads(&self) -> Vec<std::thread::ThreadId> {
        self.seen
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .threads
            .clone()
    }

    /// The names of the spans the exporter was given.
    fn names(&self) -> Vec<String> {
        self.seen
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .spans
            .iter()
            .map(|s| s.name.as_ref().to_string())
            .collect()
    }

    /// Waits ([`wait_until`]) until the exporter has been reached `want` times: the thread and the
    /// spans are recorded by `export` itself, on the processor's worker thread, so a test that
    /// asserts on them after a flush has to wait for the condition rather than trust the flush
    /// (#505). `true` when they arrived; the assertions that follow say what did not.
    fn wait_until_reached(&self, want: usize) -> bool {
        wait_until(|| {
            self.seen
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .threads
                .len()
                >= want
        })
    }

    /// Lets every held export finish. A test calls this before the provider is shut down, so the
    /// exit path's drain can complete.
    fn open(&self) {
        *self.gate.lock().unwrap_or_else(|e| e.into_inner()) = true;
        self.opened.notify_all();
    }
}

impl SpanExporter for Held {
    async fn export(&self, batch: Vec<SpanData>) -> OTelSdkResult {
        {
            // Recorded before the wait: a test snapshots the threads while an export is still held.
            let mut seen = self.seen.lock().unwrap_or_else(|e| e.into_inner());
            seen.threads.push(std::thread::current().id());
            seen.spans.extend(batch);
        }
        let (open, _wait) = self
            .opened
            .wait_timeout_while(
                self.gate.lock().unwrap_or_else(|e| e.into_inner()),
                GATE_CAP,
                |held| !*held,
            )
            .unwrap_or_else(|e| e.into_inner());
        if !*open {
            return Err(OTelSdkError::InternalFailure(
                "the test never opened the export gate".into(),
            ));
        }
        Ok(())
    }
}

/// The plan a scratch file yields, with the off answer turned into a failure.
fn plan_of(file: &std::path::Path) -> Plan {
    match config::read_file(file) {
        config::Reading::On(p) => *p,
        config::Reading::Off { reason, warn } => {
            panic!("the file must read on, got off ({reason}, warn={warn})")
        }
    }
}

fn host<'a>() -> Host<'a> {
    Host {
        config_file: None,
        service_name: "lazyview-test",
        service_version: "0.0.0-test",
        scope: TEST_SCOPE,
        source: Some("source-1"),
    }
}

/// The same host, naming the declarative-config file the operator would have named.
fn host_with<'a>(config_file: Option<&'a std::path::Path>) -> Host<'a> {
    Host {
        config_file,
        ..host()
    }
}

/// Files a test needs go under the target directory — never `/tmp`, and never next to the sources
/// where a run would leave them behind.
fn scratch_dir() -> std::path::PathBuf {
    let mut p = std::env::temp_dir();
    if let Ok(dir) = std::env::var("CARGO_TARGET_DIR") {
        p = std::path::PathBuf::from(dir);
    }
    p.join("lvs-otel-tests")
}

fn write_scratch(name: &str, contents: &str) -> std::path::PathBuf {
    let dir = scratch_dir();
    std::fs::create_dir_all(&dir).expect("create scratch dir");
    let path = dir.join(name);
    std::fs::write(&path, contents).expect("write config");
    path
}

fn attr(s: &SpanData, key: &str) -> Option<Value> {
    s.attributes
        .iter()
        .find(|kv| kv.key.as_str() == key)
        .map(|kv| kv.value.clone())
}

/// The key an attribute carries for a host whose scope is `scope`: [`Attr::key_for`], the same rule
/// [`init`] applied to build the installed table. A test that asserts a key as a **literal** writes
/// it out instead (see `every_attribute_key_is_standard_or_host_named`), so the rule cannot agree
/// with a mistake of its own.
fn key_at(a: Attr, scope: &'static str) -> String {
    a.key_for(scope).into_owned()
}

/// [`key_at`] at the test host's own scope.
fn key(a: Attr) -> String {
    key_at(a, TEST_SCOPE)
}

fn str_attr(s: &SpanData, a: Attr) -> Option<String> {
    match attr(s, &key(a)) {
        Some(Value::String(v)) => Some(v.as_str().to_string()),
        _ => None,
    }
}

fn int_attr(s: &SpanData, a: Attr) -> Option<i64> {
    match attr(s, &key(a)) {
        Some(Value::I64(v)) => Some(v),
        _ => None,
    }
}

fn bool_attr(s: &SpanData, a: Attr) -> Option<bool> {
    match attr(s, &key(a)) {
        Some(Value::Bool(v)) => Some(v),
        _ => None,
    }
}

/// [`str_attr`] for a span exported by a host other than the test host (#495: the same attribute is
/// keyed differently in each).
fn str_attr_at(s: &SpanData, a: Attr, scope: &'static str) -> Option<String> {
    match attr(s, &key_at(a, scope)) {
        Some(Value::String(v)) => Some(v.as_str().to_string()),
        _ => None,
    }
}

/// [`int_attr`] for a span exported by a host other than the test host.
fn int_attr_at(s: &SpanData, a: Attr, scope: &'static str) -> Option<i64> {
    match attr(s, &key_at(a, scope)) {
        Some(Value::I64(v)) => Some(v),
        _ => None,
    }
}

/// Whether a span carries `a` under the key `scope`'s host gives it.
fn has_attr(s: &SpanData, a: Attr, scope: &'static str) -> bool {
    let want = key_at(a, scope);
    s.attributes.iter().any(|kv| kv.key.as_str() == want)
}

/// The keys a span carries, as the exporter saw them.
fn keys(s: &SpanData) -> Vec<&str> {
    s.attributes.iter().map(|kv| kv.key.as_str()).collect()
}

fn res(r: &Resource, key: &str) -> Option<String> {
    match r.get_ref(&opentelemetry::Key::new(key.to_string())) {
        Some(Value::String(v)) => Some(v.as_str().to_string()),
        _ => None,
    }
}

/// A resource attribute keyed as the host whose scope is `scope` names it (#495). The resource's
/// `service.*` and the file's own attributes are asserted by literal name above, so the two
/// together say exactly what the resource carries.
fn res_attr_at(r: &Resource, a: Attr, scope: &'static str) -> Option<String> {
    res(r, &key_at(a, scope))
}

// ---------------------------------------------------------------- the gate

/// The gate's four answers, and that none of them is ever a failure: `OTEL_CONFIG_FILE` is the
/// whole switch, so a value that is not a readable regular file leaves telemetry off and says so
/// once, naming the variable and the path.
#[test]
fn the_file_named_by_the_environment_is_the_switch() {
    let manifest = std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    let named = manifest.join("src/otel/testdata/otel-config.example.json");

    // Unset, empty and whitespace-only are off, and off quietly: an ambient collector that exports
    // by itself must not make this process say anything about telemetry.
    for v in [None, Some(""), Some("   ")] {
        let g = gate(CONFIG_FILE_ENV, v);
        assert_eq!(g.file, None, "{v:?} names no file");
        assert_eq!(
            g.warning, None,
            "{v:?} is the documented default, not a mistake"
        );
    }

    // A file that is there is the on switch, and the only thing the on switch needs.
    let g = gate(CONFIG_FILE_ENV, named.to_str());
    assert_eq!(
        g.file.as_deref(),
        Some(named.as_path()),
        "the named file is on"
    );
    assert_eq!(g.warning, None, "nothing to complain about");

    // Anything else is off *with* the one sentence that tells the operator why.
    for v in [
        "/definitely/not/mounted/lazyview-otel.json",
        manifest.to_str().unwrap(),
    ] {
        let g = gate(CONFIG_FILE_ENV, Some(v));
        assert_eq!(
            g.file, None,
            "{v} is not a file telemetry can be built from"
        );
        let w = g
            .warning
            .unwrap_or_else(|| panic!("{v} must say why telemetry stayed off"));
        assert!(w.contains(CONFIG_FILE_ENV), "{w} names the variable");
        assert!(w.contains(v), "{w} names the path");
    }
}

/// `init` is the caller's safety net: whatever it is handed — no file, a missing path, a directory,
/// a file full of things this build cannot carry — it answers `false` and installs nothing. It is
/// never an error, never a panic, and never a half-built provider.
#[test]
fn a_start_is_never_failed_by_a_telemetry_setup_it_cannot_carry() {
    let _g = env_lock();
    reset();
    let manifest = std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    let missing = manifest.join("deploy/k8s/base/not-mounted.json");
    let scratch = scratch_dir();

    for path in [None, Some(missing.as_path()), Some(scratch.as_path())] {
        assert!(
            !init(&host_with(path)),
            "{path:?} builds nothing rather than failing the start"
        );
        assert!(!enabled(), "{path:?} leaves no provider installed");
        assert!(!initialised(), "{path:?} leaves no exporter either");
    }

    // A file whose every exporter this build does not carry: off, with the sentence about it.
    let refused = write_scratch(
        "refused-http.json",
        r#"{"file_format":"1.2","tracer_provider":{"processors":[{"batch":{"exporter":{"otlp_http":{"endpoint":"http://127.0.0.1:4318"}}}}]}}"#,
    );
    assert!(!init(&host_with(Some(&refused))), "gRPC only");
    assert!(!enabled());

    // A file that is there and readable but names no processor this build can use: the same answer.
    let mute = write_scratch(
        "mute.json",
        r#"{"file_format":"1.2","tracer_provider":{"enabled":false}}"#,
    );
    assert!(!init(&host_with(Some(&mute))), "an off file builds nothing");
    assert!(!enabled());
    reset();
}

/// The golden fixture beside the reader's code (`src/otel/testdata/`, byte-identical to the chart's
/// `files/otel-config.example.json` operators are pointed at) is accepted by the code that reads it:
/// `init` says yes to it, in the same kind of runtime context the engine starts in. The endpoint
/// points at a closed port — building an exporter never connects, so this proves the read and the
/// build, and the shutdown afterwards proves a collector that never answers cannot wedge a start.
#[test]
fn the_starting_file_the_repository_ships_is_accepted() {
    let _g = env_lock();
    reset();
    let named = std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("src/otel/testdata/otel-config.example.json");
    let g = gate(CONFIG_FILE_ENV, named.to_str());
    assert!(g.file.is_some(), "the shipped file is a gate");
    std::env::set_var("OTEL_EXPORTER_OTLP_ENDPOINT", "http://127.0.0.1:1");
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("a runtime to build the exporter in");
    let on = rt.block_on(async { init(&host_with(g.file.as_deref())) });
    std::env::remove_var("OTEL_EXPORTER_OTLP_ENDPOINT");
    assert!(
        on,
        "the file the documentation points operators at is accepted"
    );
    assert!(enabled());
    // Outside `block_on`: `shutdown` drives the batch flush with its own `block_on`, which refuses
    // to run from inside a runtime's context.
    drop(rt);
    shutdown();
    reset();
}

// ---------------------------------------------------------------- the seam

/// What `tracing` said while `run` ran. The credential rules are about actual log lines, not only
/// the plan's notes, so the module's tests capture them with a thread-local subscriber (libtest
/// runs each test on its own thread, so this cannot swallow another test's logs).
fn captured_logs<R>(run: impl FnOnce() -> R) -> (R, String) {
    #[derive(Clone, Default)]
    struct LogLines(Arc<Mutex<String>>);
    impl std::io::Write for LogLines {
        fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
            self.0
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .push_str(&String::from_utf8_lossy(buf));
            Ok(buf.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }
    let cap = LogLines::default();
    let subscriber = tracing_subscriber::fmt::Subscriber::builder()
        .with_ansi(false)
        .with_writer({
            let cap = cap.clone();
            move || cap.clone()
        })
        .finish();
    let _guard = tracing::subscriber::set_default(subscriber);
    let out = run();
    drop(_guard);
    let log = cap.0.lock().unwrap_or_else(|e| e.into_inner()).clone();
    (out, log)
}

/// lv-super's ruling of 2026-11-30: the file's `headers` are **sent**, not warned about. This is
/// the red-before test — against the head that only `WARN`s ("the file's `headers` are read but
/// not sent") it fails on the captured line; with the ruling implemented the silence is the
/// proof, and the value-never-logged edge is asserted on the same run. The endpoint port is one
/// no other test names, so the once-per-run WARN cache cannot mask a regression.
#[test]
fn the_files_headers_are_sent_and_no_value_reaches_the_log() {
    let _g = env_lock();
    reset();
    let file = write_scratch(
        "headers-sent.json",
        r#"{"file_format":"1.2","tracer_provider":{"processors":[{"batch":{"exporter":{"otlp_grpc":{"endpoint":"http://127.0.0.1:4399","headers":{"authorization":"Bearer s3cret-value","x-otlp-token":"abc123"}}}}}]}}"#,
    );
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("a runtime to build the exporter in");
    let (on, log) = captured_logs(|| rt.block_on(async { init(&host_with(Some(&file))) }));
    drop(rt);
    shutdown();
    reset();
    assert!(on, "the file is accepted");
    assert!(
        !log.contains("not sent"),
        "headers must reach the wire, not a WARN; the log said: {log}"
    );
    assert!(
        !log.contains("read but"),
        "no WARN may claim the headers were only read: {log}"
    );
    // The credential edge, on the real log path: neither value may appear in any line.
    assert!(
        !log.contains("s3cret-value"),
        "a header VALUE reached the log: {log}"
    );
    assert!(
        !log.contains("abc123"),
        "a header VALUE reached the log: {log}"
    );
}

/// The ruling's other half: the metadata the file's `headers` *become*, built through the same
/// reader `init` runs — a real config file with **two headers**, checked by name and by exact
/// value. Not a `contains` on a substring, and not an empty map that could pass.
#[test]
fn the_files_headers_become_grpc_metadata_exactly() {
    let file = write_scratch(
        "headers-metadata.json",
        r#"{"file_format":"1.2","tracer_provider":{"processors":[{"batch":{"exporter":{"otlp_grpc":{"endpoint":"http://127.0.0.1:4398","headers":{"authorization":"Bearer s3cret-value","x-otlp-token":"abc123"}}}}}]}}"#,
    );
    let plan = match crate::otel::config::read_file(&file) {
        crate::otel::config::Reading::On(p) => *p,
        crate::otel::config::Reading::Off { reason, warn } => {
            panic!("the file must read on, got off ({reason}, warn={warn})")
        }
    };
    let traces = plan.traces.expect("traces");
    let e = match &traces.processors[0] {
        Processor::Batch {
            exporter: Exporter::OtlpGrpc(e),
            ..
        } => e,
        other => panic!("expected the batch otlp_grpc processor, got {other:?}"),
    };
    assert_eq!(e.headers.len(), 2, "the file named two headers");
    let (map, notes) = grpc_metadata(&e.headers);
    assert!(notes.is_empty(), "valid headers cost no notes: {notes:?}");
    assert_eq!(map.len(), 2, "both headers reach the metadata");
    assert_eq!(
        map.get("authorization")
            .expect("authorization is in the metadata")
            .to_str()
            .unwrap(),
        "Bearer s3cret-value",
        "the name arrives lower-cased and the value exactly as the file wrote it"
    );
    assert_eq!(
        map.get("x-otlp-token")
            .expect("x-otlp-token is in the metadata")
            .to_str()
            .unwrap(),
        "abc123"
    );
}

/// `init` is not the only caller: the embedder's copy hands `OtlpGrpc` to the builder with headers
/// of its own, bypassing the reader's validation. `MetadataMap::insert` panics on an invalid name,
/// and telemetry never panics — so `grpc_metadata` validates and drops with one note per pair,
/// naming the header and **never** its value.
#[test]
fn an_unsendable_header_is_dropped_with_one_note_that_never_names_the_value() {
    let (map, notes) = grpc_metadata(&[
        ("x-bad name".to_owned(), "the-kept-value".to_owned()),
        (
            "authorization".to_owned(),
            "Bearer B4d-S3cret\nToken".to_owned(),
        ),
        ("x-ok".to_owned(), "fine".to_owned()),
    ]);
    assert_eq!(notes.len(), 2, "one note per unsendable pair: {notes:?}");
    assert!(
        notes.iter().any(|n| n.contains("x-bad name")),
        "the bad name is said: {notes:?}"
    );
    assert!(
        notes.iter().any(|n| n.contains("authorization")),
        "the unsendable value is reported by header name: {notes:?}"
    );
    for n in &notes {
        assert!(
            !n.contains("B4d-S3cret") && !n.contains("the-kept-value"),
            "a note named a value: {n}"
        );
    }
    assert_eq!(map.len(), 1, "only the sendable pair is in the metadata");
    assert_eq!(
        map.get("x-ok").expect("x-ok").to_str().unwrap(),
        "fine",
        "and it is there exactly"
    );
}

#[test]
fn the_seam_round_trips_a_traceparent() {
    let tp = TraceParent::parse("00-0102030405060708090a0b0c0d0e0f10-1122334455667788-01")
        .expect("a valid parent");
    assert_eq!(
        tp.to_header(),
        "00-0102030405060708090a0b0c0d0e0f10-1122334455667788-01"
    );
    assert_eq!(tp.to_string(), tp.to_header(), "Display is the field value");
    assert_eq!(TraceParent::parse(&tp.to_header()), Some(tp), "round trip");
    // The sampled bit is the only flag this side reads; the rest of the field is ignored.
    assert_eq!(
        TraceParent::parse("00-0102030405060708090a0b0c0d0e0f10-1122334455667788-09"),
        Some(tp),
        "the flags other than the sampled bit carry no meaning here"
    );
    assert!(tp
        .span_context()
        .is_some_and(|c| c.is_sampled() && c.is_valid()));
}

#[test]
fn the_seam_carries_nothing_that_is_not_a_sampled_span() {
    // An unsampled parent says nothing, so it is dropped rather than carried (agreement §3).
    for bad in [
        "",
        "00",
        "00-0102030405060708090a0b0c0d0e0f10",
        "00-0102030405060708090a0b0c0d0e0f10-1122334455667788-00", // not sampled
        "00-00000000000000000000000000000000-1122334455667788-01", // all-zero trace id
        "00-0102030405060708090a0b0c0d0e0f10-0000000000000000-01", // all-zero span id
        "zz-0102030405060708090a0b0c0d0e0f10-1122334455667788-01", // not hex
        "00-0102030405060708090a0b0c0d0e0f-1122334455667788-01",   // short trace id
        "00-0102030405060708090a0b0c0d0e0f10-1122334455667788-01-extra", // a later version
    ] {
        assert_eq!(TraceParent::parse(bad), None, "{bad:?} is not a parent");
    }
}

#[test]
fn the_seam_reads_a_carrier_with_the_w3c_propagator() {
    // The same parser on both sides, by construction: the SDK's propagator, not our own reader.
    let got = extract_from(|k| {
        (k == TRACEPARENT).then_some("00-0102030405060708090a0b0c0d0e0f10-1122334455667788-01")
    });
    assert!(got.is_some(), "the carrier's traceparent is read");
    assert!(
        extract_from(|_| None).is_none(),
        "a carrier without the field carries no parent"
    );
    // A parent extracted from a carrier is a parent a span can be opened under.
    let tp = got.unwrap();
    assert!(extract(&tp).is_some_and(|cx| cx.has_active_span()));
}

// ---------------------------------------------------------------- off

/// The other half of the hot-path rule (#495): an attribute's name lives in the table `init` built,
/// and before `init` — or after a test's reset, which is the same state a process that never turned
/// telemetry on holds — there is no table to look in. Every setter takes that quietly: nothing is
/// recorded, and nothing panics, in any profile. (`tests/otel_off_free.rs` is the same claim
/// counted in allocations from outside the crate; the builders here simply never run.)
#[test]
fn an_attribute_without_a_table_records_nothing() {
    with_off(|| {
        let mut s = span(span::VIEW_FLUSH, |a| {
            for k in Attr::ALL {
                a.u64(*k, 1);
                a.i64(*k, -1);
                a.str(*k, "v");
                a.bool(*k, true);
            }
        });
        assert!(!s.sampled(), "the closure ran on a disabled handle");
        for k in Attr::ALL {
            s.set_u64(*k, 1);
            s.set_str(*k, "v");
        }
        s.ok();
        s.fail("target");
        drop(s);
        assert!(!enabled(), "and nothing was built to hold any of it");
        assert_eq!(export_errors(), 0, "and nothing tried to leave");
    });
}

/// The guarantee the agreement asks for, in its unit-test form: with the once-cell unset, the
/// helpers neither reach the SDK nor report anything. (`tests/otel_off_free.rs` is the same claim
/// measured in allocations, through the public API.)
#[test]
fn off_builds_nothing_and_reports_nothing() {
    with_off(|| {
        assert!(!enabled());
        assert!(!initialised());
        assert_eq!(export_errors(), 0);
        let mut s = span(span::VIEW_FLUSH, |a| {
            a.str(attr::VIEW_NAME, "v".to_owned());
            a.u64(attr::KEYS, 7);
            a.bool(attr::FORCED, true);
            a.link(
                &TraceParent::parse("00-0102030405060708090a0b0c0d0e0f10-1122334455667788-01")
                    .unwrap(),
            );
        });
        assert!(!s.sampled(), "a disabled handle records nothing");
        assert!(s.trace_parent().is_none(), "and stamps nothing");
        s.ok();
        s.fail("flush");
        s.set_str(attr::SOURCE_POSITION, "mysql-bin.000003:4");
        s.set_u64(attr::ROWS, 9);
        drop(s);
        assert!(!enabled());
        assert_eq!(
            export_errors(),
            0,
            "nothing was exported, so nothing failed"
        );
        shutdown(); // the exit path of a process that never turned telemetry on
        assert!(!enabled());
    });
}

// ---------------------------------------------------------------- on

/// What a collector is sent: the agreed names, and only values a backend may group on.
#[test]
fn on_spans_carry_the_agreed_names_and_values() {
    let cap = Capture::default();
    let parent = TraceParent::parse("00-0102030405060708090a0b0c0d0e0f10-1122334455667788-01")
        .expect("a valid parent");
    let other = TraceParent::parse("00-ffffffffffffffffffffffffffffffff-0102030405060708-01")
        .expect("a valid parent");
    let stamped = with_telemetry(&host(), cap.clone(), || {
        assert!(enabled() && initialised());
        let mut flush = span(span::VIEW_FLUSH, |a| {
            a.u64(attr::EPOCH, 7);
            a.links(&[parent, other]);
        });
        assert!(
            flush.sampled(),
            "a root span is sampled by the default sampler"
        );
        let stamp = flush
            .trace_parent()
            .expect("a sampled span stamps a parent");
        {
            let mut refresh = span(span::VIEW_REFRESH, |a| {
                a.u64(attr::VIEW_ID, 42);
                a.str(attr::VIEW_NAME, "orders_by_day");
                a.str(attr::MODE, "incremental");
                a.u64(attr::KEYS, 3);
                a.u64(attr::TARGETS, 2);
                a.bool(attr::FORCED, false);
                a.links(&[parent]);
                a.parent(&flush);
            });
            refresh.set_u64(attr::ROWS, 11);
            refresh.ok();
        }
        {
            let mut write = span(span::TARGET_WRITE_BATCH, |a| {
                a.str(attr::TARGET_NAME, "analytics");
                a.parent(&flush);
            });
            write.fail("timeout");
        }
        flush.ok();
        // The read-batch and transaction spans of the copy-set reader, and the position save.
        drop(span(span::BINLOG_READ_BATCH, |a| {
            a.str(attr::SOURCE_POSITION, "mysql-bin.000003:4");
            a.str(attr::SOURCE_FLAVOR, "mysql");
            a.parent_from(&stamp);
        }));
        drop(span(span::POSITION_PERSIST, |a| {
            a.str(attr::SOURCE_POSITION, "mysql-bin.000003:4");
            a.parent_from(&stamp);
        }));
        drop(span(span::EPOCH_TAKEOVER, |_| {}));
        stamp
    });

    let flush = cap.one(span::VIEW_FLUSH);
    assert_eq!(int_attr(&flush, attr::EPOCH), Some(7));
    assert_eq!(
        flush.links.links.len(),
        2,
        "the merge of two transactions is two links"
    );
    assert_eq!(
        flush.links.links[0].span_context.trace_id(),
        parent.span_context().unwrap().trace_id(),
        "a link points at the source transaction's trace, not at its parent"
    );
    assert_eq!(
        flush.status,
        Status::Unset,
        "an outcome is an attribute, not an error"
    );
    assert_eq!(
        str_attr(&flush, attr::OUTCOME).as_deref(),
        Some(outcome::SUCCESS)
    );
    assert!(flush.span_context.is_sampled());

    let refresh = cap.one(span::VIEW_REFRESH);
    assert_eq!(
        refresh.parent_span_id,
        flush.span_context.span_id(),
        "under the flush"
    );
    assert_eq!(int_attr(&refresh, attr::VIEW_ID), Some(42));
    assert_eq!(
        str_attr(&refresh, attr::VIEW_NAME).as_deref(),
        Some("orders_by_day")
    );
    assert_eq!(
        str_attr(&refresh, attr::MODE).as_deref(),
        Some("incremental")
    );
    assert_eq!(int_attr(&refresh, attr::KEYS), Some(3));
    assert_eq!(int_attr(&refresh, attr::ROWS), Some(11));
    assert_eq!(bool_attr(&refresh, attr::FORCED), Some(false));
    assert_eq!(refresh.links.links.len(), 1);
    assert_eq!(
        str_attr(&refresh, attr::OUTCOME).as_deref(),
        Some(outcome::SUCCESS)
    );

    let write = cap.one(span::TARGET_WRITE_BATCH);
    assert_eq!(write.parent_span_id, flush.span_context.span_id());
    assert_eq!(
        str_attr(&write, attr::TARGET_NAME).as_deref(),
        Some("analytics")
    );
    assert_eq!(
        str_attr(&write, attr::OUTCOME).as_deref(),
        Some(outcome::ERROR)
    );
    assert!(
        matches!(write.status, Status::Error { .. }),
        "a failure is an error status"
    );
    // #495: the class `fail` was given is the standard `error.type` as well as the status
    // description — a backend that drops descriptions can still group on it.
    assert_eq!(
        str_attr(&write, attr::ERROR_TYPE).as_deref(),
        Some("timeout"),
        "a failed span says its class under the conventions' own name"
    );
    assert_eq!(
        str_attr(&flush, attr::ERROR_TYPE),
        None,
        "and a span that succeeded says nothing there: the conventions set `error.type` only where \
         the operation failed"
    );

    let read = cap.one(span::BINLOG_READ_BATCH);
    assert_eq!(
        read.parent_span_id,
        stamped.span_context().unwrap().span_id(),
        "the parent the flush stamped"
    );
    assert_eq!(
        str_attr(&read, attr::SOURCE_FLAVOR).as_deref(),
        Some("mysql")
    );
    assert_eq!(
        cap.one(span::POSITION_PERSIST).parent_span_id,
        stamped.span_context().unwrap().span_id()
    );
    assert_eq!(
        int_attr(&cap.one(span::EPOCH_TAKEOVER), attr::EPOCH),
        None,
        "a span with no attributes is still a span"
    );
    // Every span says who produced it (the resource is asserted by `the_resource_names_the_producer`).
    // Six spans were opened above — the flush, its refresh and write, the read batch, the position
    // save and the takeover — so that is the number this loop waits for before it judges them.
    for s in cap.taken_at_least(6) {
        assert_eq!(s.instrumentation_scope.name(), TEST_SCOPE);
        for kv in &s.attributes {
            assert!(
                !kv.value.as_str().to_lowercase().contains("select "),
                "span {} carries what looks like a statement: {}",
                s.name,
                kv.value
            );
        }
    }
}

/// The unsampled path is the one a low `trace_id_ratio_based` ratio puts the hot path on: nothing
/// is stamped, so nothing downstream pays for a parent (agreement §3). The sampler is what the file
/// said — no flat `OTEL_TRACES_SAMPLER` is consulted, which is what the second half checks.
#[test]
fn an_unsampled_span_stamps_nothing() {
    // The whole window is under the lock: the name is set before the install and removed after it,
    // and `with_plan` takes the same lock to put the provider in (#456).
    let _g = env_lock();
    let cap = Capture::default();
    let plan = Plan {
        traces: Some(config::Traces {
            sampler: Sampler::AlwaysOff,
            processors: Vec::new(),
            limits: config::Limits::default(),
        }),
        ..Plan::default()
    };
    // The flat name says the opposite of the file: whatever the plan says is what runs, so the
    // span below must still be unsampled. It is set while the provider is built, which is the
    // moment a flat name could still be picked up.
    std::env::set_var("OTEL_TRACES_SAMPLER", "always_on");
    with_plan(
        &host(),
        &plan,
        vec![(
            cap.clone(),
            Processor::Simple {
                exporter: Exporter::Console,
            },
        )],
        || {
            let mut s = span(span::BINLOG_TRANSACTION, |a| {
                a.str(attr::SOURCE_POSITION, "mysql-bin.000003:4");
            });
            assert!(!s.sampled(), "the sampler the file chose took it out");
            assert!(s.trace_parent().is_none(), "so there is nothing to stamp");
            s.ok();
        },
    );
    std::env::remove_var("OTEL_TRACES_SAMPLER");
    assert!(cap.taken().is_empty(), "an unsampled span is not exported");
}

/// The `batch` the file names is the processor that runs: spans wait for their turn instead of
/// going out one by one, and [`flush`] — the exit path's door — is what empties the queue, so a
/// process that stops normally loses nothing the file asked to be sent.
#[test]
fn a_batch_processor_holds_its_spans_until_the_process_flushes() {
    let cap = Capture::default();
    let plan = Plan {
        traces: Some(config::Traces {
            sampler: Sampler::AlwaysOn,
            processors: Vec::new(),
            limits: config::Limits::default(),
        }),
        ..Plan::default()
    };
    with_plan(
        &host(),
        &plan,
        vec![(
            cap.clone(),
            Processor::Batch {
                exporter: Exporter::Console,
                batch: config::Batch {
                    // The file's other three knobs are the shipped ones; this one is the test's, and
                    // for a reason: the worker arms its first timer when its thread starts, so a
                    // worker the runner keeps off the CPU for the first `schedule_delay` finds that
                    // timer due the moment it runs — an export can land before the `flush` below and
                    // the "nothing has been exported yet" assert goes red, which is how this test
                    // flaked (#505). What is under test here is the *processor*, and "nothing yet,
                    // then the flush sends it" is what proves it. The shipped delay's value is the
                    // reader's subject (its `a_tracer_provider_with_no_processors_…` and
                    // `no_flat_otel_variable_reaches_the_plan` in `config::tests`), and every
                    // `with_telemetry` test above this one runs on the shipped default anyway.
                    schedule_delay: HOLD_SCHEDULE,
                    export_timeout: config::BATCH_EXPORT_TIMEOUT,
                    max_queue_size: config::BATCH_MAX_QUEUE_SIZE,
                    max_export_batch_size: config::BATCH_MAX_EXPORT_BATCH_SIZE,
                },
            },
        )],
        || {
            {
                let mut s = span(span::VIEW_FLUSH, |a| {
                    a.u64(attr::EPOCH, 7);
                });
                s.ok();
            } // `end` is Drop, and an ended span is what the batch has to hold.
            assert!(
                cap.taken().is_empty(),
                "a batch processor is not a simple one: nothing has been exported yet"
            );
            flush();
            // The flush's answer only says the worker replied, and that reply is bounded (#505), so
            // wait for the span to be there before holding the flush to what it promised to send.
            let sent = || {
                cap.taken()
                    .iter()
                    .filter(|s| s.name.as_ref() == full_name(span::VIEW_FLUSH))
                    .count()
            };
            wait_until(|| sent() > 0);
            assert_eq!(
                sent(),
                1,
                "the flush the exit path makes is what sends the batch"
            );
        },
    );
}

/// #490: a file whose processor is `simple` gets the **batch** processor over the same exporter, and
/// the swap is said once, naming the file — never silently, because a config quietly ignored is worse
/// for the operator than one that says what it did. Asserted three ways, because each one alone leaves
/// a way to fake it: what the installer reports building ([`Install`]), what each entry then does with
/// a span and *on which thread*, and what the run's notes say. Two `simple` entries are in the file on
/// purpose: the note is one per problem, not one per processor, while each entry still becomes its own
/// working processor (both captures below receive the span, and neither on the caller's thread).
#[test]
fn a_files_simple_processor_becomes_a_batch_processor_with_one_warn() {
    // The lock, because this `reset` clears the notes and the installer's report the *module* keeps:
    // done while another test's window is open it takes that test's captured WARN away, and which
    // test lost it depends on thread scheduling — the order dependence this test had in CI (#505).
    let _g = env_lock();
    reset();
    let file = write_scratch(
        "simple-becomes-batch.json",
        r#"{"file_format":"1.2","tracer_provider":{"processors":[{"simple":{"exporter":{"console":{}}}},{"simple":{"exporter":{"console":{}}}}]}}"#,
    );
    let plan = plan_of(&file);
    let procs = &plan
        .traces
        .as_ref()
        .expect("the file names a tracer provider")
        .processors;
    assert_eq!(procs.len(), 2, "the file names two simple processors");
    assert!(
        procs.iter().all(|p| matches!(p, Processor::Simple { .. })),
        "the reader still reads `simple` for what the file said — the swap is the installer's: \
         {procs:?}"
    );

    let first = Held::default();
    let second = Held::default();
    let caller = std::thread::current().id();
    let simple = || Processor::Simple {
        exporter: Exporter::Console,
    };
    struct Run {
        notes: Vec<String>,
        install: Option<Install>,
    }
    let run = with_plan(
        &host_with(Some(&file)),
        &plan,
        vec![(first.clone(), simple()), (second.clone(), simple())],
        || {
            {
                let mut s = span(span::VIEW_FLUSH, |a| a.u64(attr::EPOCH, 1));
                s.ok();
            } // `end` is Drop: the moment a simple processor would have exported here.
            first.open();
            second.open();
            flush();
            // Read inside the window: `with_plan`'s trailing reset takes the provider, the notes and
            // the installer's report with it.
            Run {
                notes: seen_notes(),
                install: last_install(),
            }
        },
    );

    for (which, held) in [("first", &first), ("second", &second)] {
        // Both entries' exports are the batch worker's, and the flush above only waited for that
        // worker to answer (#505): take each entry's state once it has been reached.
        held.wait_until_reached(1);
        let names = held.names();
        assert!(
            names.iter().any(|n| *n == full_name(span::VIEW_FLUSH)),
            "the {which} `simple` entry became a working processor over its own exporter: {names:?}"
        );
        let threads = held.threads();
        assert!(
            !threads.is_empty(),
            "the {which} entry never reached its exporter, so nothing was proved about it"
        );
        assert!(
            threads.iter().all(|t| *t != caller),
            "the {which} entry exported on the task that ended the span: that is the simple \
             processor, not the batch one a file's `simple` becomes (#490)"
        );
    }

    // What the installer says it built, which is the half a captured log cannot prove: the note is
    // deduplicated per process by `warn_once`, so "the operator's log has one such line" is partly a
    // claim about which test ran first. The report belongs to this window alone.
    let install = run
        .install
        .expect("the window installed a provider, so it reported what it built");
    assert_eq!(
        install,
        Install {
            batch: 2,
            from_simple: 2
        },
        "the file asked for two `simple` processors, so the provider must carry two batch ones and \
         every one of them must be a downgrade (#490)"
    );

    // The operator's half of the same story, from the run's own notes: one WARN for the file, and it
    // names the file — a config quietly ignored is worse for the operator than one that says what it
    // did.
    let notes: Vec<&String> = run
        .notes
        .iter()
        .filter(|s| s.contains(SIMPLE_NOTE))
        .collect();
    assert_eq!(
        notes.len(),
        1,
        "the swap is one WARN for the whole file, not one per processor; this run said {:?}",
        run.notes
    );
    assert!(
        notes[0].contains(&file.display().to_string()),
        "the WARN must name the config file the operator wrote, and said: {}",
        notes[0]
    );
}

/// The regression that would have blocked, and the reason only the batch processor is installed
/// (#490): ending a span on a current-thread runtime — the shape of the binlog reader's task — must
/// not wait for a collector that is not answering. The batch processor's own worker is left sitting
/// inside `export` for the whole measurement, so the call below is timed against a real export in
/// flight. Against the SDK's simple processor this is the red it was written for: the first `end`
/// parks the caller inside `block_on(export)` and the bound fails.
#[test]
fn ending_a_span_never_waits_for_a_slow_export() {
    // As in the test above: this `reset` clears the module's notes and report, so it belongs to the
    // same lock every other test takes around them (#505).
    let _g = env_lock();
    reset();
    let file = write_scratch(
        "slow-collector.json",
        r#"{"file_format":"1.2","tracer_provider":{"processors":[{"simple":{"exporter":{"console":{}}}}]}}"#,
    );
    let plan = plan_of(&file);
    let held = Held::default();
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("a current-thread runtime: the shape of the reader's task");
    let (caller, elapsed, reached) = with_plan(
        &host_with(Some(&file)),
        &plan,
        vec![(
            held.clone(),
            Processor::Simple {
                exporter: Exporter::Console,
            },
        )],
        || {
            rt.block_on(async {
                let caller = std::thread::current().id();
                // Fill the queue to the batch processor's own export size: that is the one thing
                // that makes it export without a flush, so the held export is genuinely in flight.
                for i in 0..config::BATCH_MAX_EXPORT_BATCH_SIZE {
                    let mut s = span(span::VIEW_REFRESH, |a| a.u64(attr::EPOCH, i as u64));
                    s.ok();
                }
                // Bounded wait for the exporter to be reached (poll of the wait, not a window):
                // until this is true, the timing below would prove nothing.
                let reached = held.wait_until_reached(1);
                // The measurement: one transaction span ended while the collector is stuck.
                let t0 = std::time::Instant::now();
                {
                    let mut s = span(span::BINLOG_TRANSACTION, |a| {
                        a.str(attr::SOURCE_POSITION, "mysql-bin.000003:4");
                        a.u64(attr::ROWS, 2);
                    });
                    s.ok();
                } // `end_read_batch`: the call the issue found waiting on the network.
                let elapsed = t0.elapsed();
                held.open();
                flush();
                (caller, elapsed, reached)
            })
        },
    );
    assert!(
        reached,
        "the exporter was never reached, so no collector was ever slow: a full batch of {} spans \
         did not make the installed processor export on its own",
        config::BATCH_MAX_EXPORT_BATCH_SIZE
    );
    assert!(
        elapsed < END_BOUND,
        "ending a span waited {elapsed:?} for a collector that is not answering: the export ran on \
         the caller's task, which is #490"
    );
    // The export that carries the span ended during the stall is the one `flush` asked for, and a
    // flush's answer is bounded, not a promise (#505): wait for the span to be there, then say what
    // the exporter saw. `threads` is read after the same wait, so it covers every export that came.
    let delivered = wait_until(|| {
        held.names()
            .iter()
            .any(|n| *n == full_name(span::BINLOG_TRANSACTION))
    });
    let threads = held.threads();
    assert!(
        threads.iter().all(|t| t != &caller),
        "an export ran on the task that ended the span (#490)"
    );
    assert!(
        delivered,
        "the span ended during the stall still reached the exporter: {:?}",
        held.names()
    );
}

/// The resource is what a collector groups by: the host's defaults underneath, the file's
/// attributes on top, and nothing else — no `EnvResourceDetector`, no `OTEL_RESOURCE_ATTRIBUTES`,
/// no per-process instance id.
#[test]
fn the_resource_names_the_producer_and_the_file_wins() {
    let plan = Plan {
        resource: vec![
            ("service.name".to_string(), "named-by-the-file".to_string()),
            (
                "deployment.environment.name".to_string(),
                "prod".to_string(),
            ),
        ],
        ..Plan::default()
    };
    // The keys are the host's (#495), so the table this resource is built with is the one `init`
    // would have built for the host named below — `scope: "lazyview"`, not the test host's scope.
    let r = resource(
        &Host {
            config_file: None,
            service_name: "lazyview",
            service_version: "1.2.3",
            scope: "lazyview",
            source: Some("src-1"),
        },
        &plan,
        build_keys("lazyview"),
    );
    assert_eq!(
        res(&r, SERVICE_NAME).as_deref(),
        Some("named-by-the-file"),
        "the file outranks the host's default name"
    );
    assert_eq!(
        res(&r, SERVICE_VERSION).as_deref(),
        Some("1.2.3"),
        "the version the host decided is still ours"
    );
    assert_eq!(
        res(&r, "deployment.environment.name").as_deref(),
        Some("prod")
    );
    assert_eq!(
        res_attr_at(&r, attr::SOURCE_SERVER, "lazyview").as_deref(),
        Some("src-1"),
        "the source identity is keyed with the host's own scope (#495)"
    );
    assert!(
        res(&r, "telemetry.sdk.name").is_some(),
        "the SDK says who produced it"
    );
    assert_eq!(
        r.get(&opentelemetry::Key::from_static_str("service.instance.id")),
        None,
        "no per-process identity: a pod's identity is the file's `resource`, not an ambient name"
    );
    // A host with no source server says nothing about one: the attribute appears when the engine has
    // a source to name, and not before.
    let quiet = resource(
        &Host {
            config_file: None,
            service_name: "lazyview",
            service_version: "1.2.3",
            scope: "lazyview",
            source: None,
        },
        &Plan::default(),
        build_keys("lazyview"),
    );
    assert!(
        res_attr_at(&quiet, attr::SOURCE_SERVER, "lazyview").is_none(),
        "no source, no attribute"
    );

    // And the flat names the SDK used to read for itself change nothing: with the file in charge,
    // it is the only source of a resource attribute.
    let _g = env_lock();
    std::env::set_var("OTEL_SERVICE_NAME", "collector-side-name");
    std::env::set_var(
        "OTEL_RESOURCE_ATTRIBUTES",
        "deployment.environment.name=from-the-environment",
    );
    let r = resource(&host(), &Plan::default(), build_keys(TEST_SCOPE));
    std::env::remove_var("OTEL_SERVICE_NAME");
    std::env::remove_var("OTEL_RESOURCE_ATTRIBUTES");
    assert_eq!(
        res(&r, SERVICE_NAME).as_deref(),
        Some("lazyview-test"),
        "the host's name stands: no flat variable overrides it"
    );
    assert_eq!(
        res(&r, "deployment.environment.name"),
        None,
        "OTEL_RESOURCE_ATTRIBUTES is not consulted"
    );
}

/// What `the_resource_names_the_producer_and_the_file_wins` builds is only worth what *reaches
/// the exporter*: the SDK hands the provider's resource to every processor's exporter at build
/// time, and the OTLP exporter puts it on each request **only** from `set_resource` — the trait
/// default is a silent no-op, so a wrapper that does not forward it exports every span under an
/// empty resource and every service looks like one anonymous producer (#465: the report had no
/// `service.name`, no `service.version`, no `OTEL_RESOURCE_ATTRIBUTES` key and no
/// `telemetry.sdk.*` on the wire). Both layers of the stack a start builds are driven here —
/// `RateLimited` over the test's own exporter, and `RateLimited<Built>` with the probe where the
/// OTLP exporter sits — in both processor shapes a file can name, because the simple processor
/// takes the resource inline at build time while the batch processor takes it on its worker
/// thread. Fails on the head that dropped the forwards; green with them.
#[test]
fn the_provider_resource_reaches_the_exporter_through_the_wrappers() {
    // The whole window is under the one test lock (#456): `OTEL_*` is process-wide, the `${…}`
    // reference below reads it, and the two installs that follow take the same lock to put the
    // provider in — holding it once here keeps a name another test owns out of all of it.
    let _g = env_lock();
    // The operator's key by the operator's route: the flat `OTEL_RESOURCE_ATTRIBUTES` name
    // reaches the file the documented way, through `${…}` substitution into
    // `resource.attributes_list`, so the assertions below chase a real operator value rather
    // than a hand-assembled plan.
    let plan = {
        std::env::set_var(
            "OTEL_RESOURCE_ATTRIBUTES",
            "deployment.environment.name=from-the-attributes-list",
        );
        let file = write_scratch(
            "resource-to-the-exporter.json",
            r#"{"file_format":"1.2","resource":{"attributes_list":"${OTEL_RESOURCE_ATTRIBUTES}"},"tracer_provider":{"processors":[{"batch":{"exporter":{"otlp_grpc":{"endpoint":"http://127.0.0.1:4321"}}}}]}}"#,
        );
        let read = match config::read_file(&file) {
            config::Reading::On(p) => *p,
            config::Reading::Off { reason, warn } => {
                panic!("the file must read on, got off ({reason}, warn={warn})")
            }
        };
        std::env::remove_var("OTEL_RESOURCE_ATTRIBUTES");
        read
    };
    assert_eq!(
        plan.traces
            .as_ref()
            .expect("the file names a tracer provider")
            .processors
            .len(),
        1,
        "one batch processor; the stacks below reproduce it in both shapes"
    );
    let simple = || Processor::Simple {
        exporter: Exporter::Console,
    };
    let batch = || Processor::Batch {
        exporter: Exporter::Console,
        batch: config::Batch {
            schedule_delay: config::BATCH_SCHEDULE_DELAY,
            export_timeout: config::BATCH_EXPORT_TIMEOUT,
            max_queue_size: config::BATCH_MAX_QUEUE_SIZE,
            max_export_batch_size: config::BATCH_MAX_EXPORT_BATCH_SIZE,
        },
    };

    // Layer 1: the rate-limiting wrapper over the capturing exporter — the same `RateLimited`
    // every processor the file names holds.
    let cap = Capture::default();
    with_plan(
        &host(),
        &plan,
        vec![(cap.clone(), simple()), (cap.clone(), batch())],
        || {
            let mut s = span(span::VIEW_FLUSH, |a| a.u64(attr::EPOCH, 1));
            s.ok();
        },
    );

    // Layer 2: the full stack a start builds — `RateLimited<Built>`, the probe where the OTLP
    // exporter sits.
    let seen = Arc::new(Mutex::new(ProbeSeen::default()));
    with_plan(
        &host(),
        &plan,
        vec![
            (Built::Probe(seen.clone()), simple()),
            (Built::Probe(seen.clone()), batch()),
        ],
        || {
            let mut s = span(span::VIEW_FLUSH, |a| a.u64(attr::EPOCH, 2));
            s.ok();
        },
    );
    // The provider's resource reaches an exporter through `set_resource`, the batch processor calls
    // it on its worker thread, and the export that fills the probe's counters is that worker's too
    // (#505). `with_plan`'s shutdown drains the queue — FIFO, and the resource was queued first —
    // but a drain's answer is bounded, so this waits for both conditions themselves rather than
    // trusting the flush. The assertions below are what says so when a wait does not end with one.
    wait_until(|| {
        let probed = seen.lock().unwrap_or_else(|e| e.into_inner()).clone();
        cap.resource().is_some()
            && probed.resource.is_some()
            && probed.batches > 0
            && probed.spans > 0
    });
    let seen = seen.lock().unwrap_or_else(|e| e.into_inner()).clone();

    for (layer, r) in [
        ("RateLimited", cap.resource()),
        ("RateLimited<Built>", seen.resource.clone()),
    ] {
        let r = r.unwrap_or_else(|| {
            panic!(
                "the {layer} stack never received the provider's resource: a processor wrapper \
                 that drops SpanExporter::set_resource exports every span under an empty \
                 resource (#465)"
            )
        });
        assert_eq!(
            res(&r, SERVICE_NAME).as_deref(),
            Some("lazyview-test"),
            "service.name must reach the exporter through {layer}"
        );
        assert_eq!(
            res(&r, SERVICE_VERSION).as_deref(),
            Some("0.0.0-test"),
            "service.version must reach the exporter through {layer}"
        );
        assert_eq!(
            res(&r, "deployment.environment.name").as_deref(),
            Some("from-the-attributes-list"),
            "the operator's OTEL_RESOURCE_ATTRIBUTES key must reach the exporter through {layer}"
        );
        assert_eq!(
            res(&r, "telemetry.sdk.name").as_deref(),
            Some("opentelemetry"),
            "telemetry.sdk.* (the SDK's own detector) must reach the exporter through {layer}"
        );
    }
    // And the stack that forwards is still a pipeline: spans go out through both layers.
    assert!(
        cap.taken_at_least(1)
            .iter()
            .any(|s| s.name.as_ref() == full_name(span::VIEW_FLUSH)),
        "spans still reach the exporter behind RateLimited"
    );
    assert!(
        seen.batches > 0 && seen.spans > 0,
        "spans still go out through the Built stack: {seen:?}"
    );
}

/// A collector that is not there is a rate-limited WARN and a counter — never an error the pipeline
/// sees, and never a log line per batch.
#[test]
fn a_dead_collector_changes_nothing_about_the_run() {
    let dead = Unreachable;
    with_telemetry(&host(), dead, || {
        for i in 0..50 {
            let mut s = span(span::VIEW_FLUSH, |a| a.u64(attr::EPOCH, i));
            s.ok();
        }
        // The run goes on while the failures pile up: a span after them behaves like any other.
        assert!(
            span(span::VIEW_REFRESH, |_| {}).sampled(),
            "a failing exporter never takes the pipeline down"
        );
        // The counter is the worker thread's to write (#496), so ask for the batch's turn, take the
        // exit path, and read the count only once it is there. `flush`'s answer is the SDK saying
        // the worker got through the attempt; `shutdown` is what a run's exit actually does, and it
        // gives up on the worker after `FLUSH_TIMEOUT` and says nothing about it — which is how
        // #505 was read: an attempt still owed by the worker, and a counter of 0 on this thread.
        flush();
        shutdown();
        assert!(
            wait_until(|| export_errors() > 0),
            "the failed exports are counted (the WARN they carry is rate-limited)"
        );
    });
}

/// The exact sequence the copy-set reader performs (`src/binlog/stream.rs`), and what the engine
/// does with what it was handed. Written as the reader writes it — plain `span` calls, the parent
/// carried out as a `traceparent` value — because that is the contract the vendored copy depends
/// on: nobody outside the reader needs to know a span was involved (agreement §2).
#[test]
fn the_reader_stamps_and_the_engine_parents_and_links_what_it_was_handed() {
    let cap = Capture::default();
    let stamped = with_telemetry(&host(), cap.clone(), || {
        // — the batch's first event (`StreamAdapter::otel_read`) —
        let mut batch = span(span::BINLOG_READ_BATCH, |a| {
            a.str(attr::SOURCE_POSITION, "mysql-bin.000003:4");
            a.str(attr::SOURCE_FLAVOR, "mysql");
        });
        // — the transaction inside it, parented on the batch —
        let batch_parent = batch.trace_parent();
        let mut tx = span(span::BINLOG_TRANSACTION, |a| {
            a.str(attr::SOURCE_POSITION, "mysql-bin.000003:4");
            if let Some(p) = &batch_parent {
                a.parent_from(p);
            }
        });
        // — the seam: the stamp taken at read time, handed to the consumer as an opaque value —
        let stamped = tx
            .trace_parent()
            .expect("a sampled transaction stamps a parent");
        assert!(stamped.span_context().is_some_and(|sc| sc.is_sampled()));
        tx.set_u64(attr::ROWS, 2);
        tx.ok();
        drop(tx); // `otel_end_tx`: dropping the handle is what ends the span
        batch.ok();
        drop(batch); // `end_read_batch`
        stamped
    });
    // — what `flush_draining` does with the link the engine kept beside the rows —
    with_telemetry(&host(), cap.clone(), || {
        let mut flush = span(span::VIEW_FLUSH, |a| {
            a.u64(attr::EPOCH, 3);
            a.links(&[stamped]);
        });
        flush.ok();
    });

    let tx = cap.one(span::BINLOG_TRANSACTION);
    assert_eq!(
        str_attr(&tx, attr::SOURCE_POSITION).as_deref(),
        Some("mysql-bin.000003:4")
    );
    assert_eq!(int_attr(&tx, attr::ROWS), Some(2));
    let read = cap.one(span::BINLOG_READ_BATCH);
    assert_eq!(
        tx.parent_span_id,
        read.span_context.span_id(),
        "the transaction sits under the batch that read it"
    );
    let flush = cap.one(span::VIEW_FLUSH);
    assert_eq!(flush.links.links.len(), 1, "the merge is a link");
    assert_eq!(
        flush.links.links[0].span_context.span_id(),
        tx.span_context.span_id(),
        "and it points at the transaction, not at what contained it"
    );
    assert_ne!(
        flush.parent_span_id,
        tx.span_context.span_id(),
        "…and is NOT its parent: the transaction outlives this flush"
    );
}

/// A transaction the engine's core delivered has no reader to stamp it: the engine recorded it
/// under the batch-wide key (`OTEL_CORE`) and the flush still links it.
#[test]
fn a_core_delivered_transaction_links_through_the_bucket() {
    let cap = Capture::default();
    let orphan = with_telemetry(&host(), cap.clone(), || {
        span(span::BINLOG_TRANSACTION, |_| {})
            .trace_parent()
            .expect("sampled")
    });
    with_telemetry(&host(), cap.clone(), || {
        let mut flush = span(span::VIEW_FLUSH, |a| {
            a.links(&[orphan]);
        });
        flush.ok();
    });
    let flush = cap.one(span::VIEW_FLUSH);
    assert_eq!(flush.links.links.len(), 1);
    assert_eq!(
        flush.links.links[0].span_context.trace_id(),
        orphan
            .span_context()
            .expect("the bucket keeps the trace id")
            .trace_id(),
        "the link still points at the source transaction's trace"
    );
}

/// A host that is not lazyview at all: the copy set must name nothing in it after lazyview — not its
/// spans (#466), not its attributes (#495), not its resource.
fn foreign_host() -> Host<'static> {
    Host {
        config_file: None,
        service_name: "lazy-wire-fire",
        service_version: "0.0.0",
        scope: FOREIGN_SCOPE,
        source: Some("src-9"),
    }
}

/// The scope [`foreign_host`] names itself with.
const FOREIGN_SCOPE: &str = "lazy-wire-fire";

/// #466 and #495 together: the instrumentation scope, the span-name prefix and the attribute-key
/// prefix are the host's, all three given to `init`, and nothing a foreign host exports says
/// `lazyview` — not a span name, not an attribute key, not the resource's source identity.
#[test]
fn each_host_names_its_own_scope_spans_and_attributes() {
    let cap = Capture::default();
    with_telemetry(&foreign_host(), cap.clone(), || {
        let mut s = span(span::VIEW_FLUSH, |_| {});
        s.set_str(attr::VIEW_NAME, "v");
        s.set_u64(attr::ROWS, 3);
        s.ok();
    });
    // The one span this host opened arrives on the batch worker (#505), and the checks below read
    // the whole export at once, so take it once the worker has handed something over.
    let taken = cap.taken_at_least(1);
    let flush = taken
        .iter()
        .find(|s| s.name.as_ref() == "lazy-wire-fire.view.flush")
        .expect("the host's own scope prefixes the span name — no `lazyview.` on a foreign host");
    assert_eq!(
        flush.instrumentation_scope.name(),
        FOREIGN_SCOPE,
        "the instrumentation scope is the host's, not the copy set's"
    );
    for s in &taken {
        assert!(
            !s.name.starts_with("lazyview"),
            "a foreign host exported a `lazyview.*` span: {}",
            s.name
        );
        for kv in &s.attributes {
            assert!(
                !kv.key.as_str().starts_with("lazyview"),
                "a foreign host exported a `lazyview.*` attribute key on {}: {}",
                s.name,
                kv.key.as_str()
            );
        }
    }
    // The host-named keys carry the host's own prefix (`Attr::key_for` is the rule `init` applied;
    // `every_attribute_key_is_standard_or_host_named` is what pins the rule itself).
    assert_eq!(
        str_attr_at(flush, attr::VIEW_NAME, FOREIGN_SCOPE).as_deref(),
        Some("v"),
        "a host-named attribute is keyed under its own host: {:?}",
        keys(flush)
    );
    assert_eq!(
        int_attr_at(flush, attr::ROWS, FOREIGN_SCOPE),
        Some(3),
        "…and so is one recorded after the span opened: {:?}",
        keys(flush)
    );
    // The resource is named by the host too: `Host::source` is keyed `{scope}.source.server`.
    let resource = cap
        .resource()
        .expect("the provider handed the exporter its resource");
    assert_eq!(
        res_attr_at(&resource, attr::SOURCE_SERVER, FOREIGN_SCOPE).as_deref(),
        Some("src-9"),
        "the resource's source identity carries the host's own key"
    );
}

/// The table #495 agreed, entry by entry: the attributes the OTel semantic conventions name keep
/// their standard name **in every host**, and every other key is `{scope}.{suffix}` with the host's
/// own scope. This is the list the PR body and the operator docs carry, so renaming a key means
/// changing it here too — and `both_hosts_emit_their_own_keys_and_the_same_standard_ones` proves the
/// same table on the wire, from one init per host.
#[test]
fn every_attribute_key_is_standard_or_host_named() {
    // (the name as authored here, the key under the scope `lazyview`, named by the conventions?)
    const TABLE: &[(&str, &str, bool)] = &[
        ("view.id", "lazyview.view.id", false),
        ("view.name", "lazyview.view.name", false),
        ("target.name", "lazyview.target.name", false),
        ("source.position", "lazyview.source.position", false),
        ("source.gtid", "lazyview.source.gtid", false),
        ("epoch", "lazyview.epoch", false),
        // The DBMS product of the source is what the conventions call `db.system.name`.
        ("db.system.name", "db.system.name", true),
        ("source.server", "lazyview.source.server", false),
        ("events", "lazyview.events", false),
        ("rows", "lazyview.rows", false),
        ("bytes", "lazyview.bytes", false),
        ("keys", "lazyview.keys", false),
        ("views", "lazyview.views", false),
        ("targets", "lazyview.targets", false),
        ("mode", "lazyview.mode", false),
        ("outcome", "lazyview.outcome", false),
        ("forced", "lazyview.forced", false),
        ("links", "lazyview.links", false),
        // The class of a failure is what the conventions call `error.type`.
        ("error.type", "error.type", true),
    ];
    assert_eq!(
        Attr::ALL.len(),
        TABLE.len(),
        "the vocabulary is exactly the keys the issue lists"
    );
    for (i, (suffix, under_ours, standard)) in TABLE.iter().enumerate() {
        let a = Attr(i as u8);
        assert_eq!(a.suffix(), *suffix, "attribute {i}");
        assert_eq!(a.is_standard(), *standard, "attribute {suffix}");
        assert_eq!(
            a.key_for("lazyview").as_ref(),
            *under_ours,
            "attribute {suffix} under lazyview"
        );
        // The same attribute in the embedder's host: the standard name is identical, the host's own
        // key follows *its* scope — the whole point of #495.
        let theirs = a.key_for(FOREIGN_SCOPE);
        if *standard {
            assert_eq!(
                theirs.as_ref(),
                *under_ours,
                "a standard-named attribute cannot be host-prefixed"
            );
        } else {
            assert_eq!(
                theirs.as_ref(),
                &format!("{FOREIGN_SCOPE}.{suffix}"),
                "attribute {suffix} under the embedder"
            );
            assert_ne!(
                theirs.as_ref(),
                a.key_for("lazyview").as_ref(),
                "a host-named attribute cannot be identical across hosts"
            );
        }
    }
}

/// The same table one more time, on the wire: both hosts' keys from one `init` each, read out of
/// what the exporter was actually sent. Every attribute of the vocabulary is put on one span in
/// each host, so a key that disagreed with the table anywhere — a leaked name, a stale index, a
/// prefix applied to a standard name — fails here with the two hosts side by side.
#[test]
fn both_hosts_emit_their_own_keys_and_the_same_standard_ones() {
    let ours = Capture::default();
    with_telemetry(&host(), ours.clone(), || {
        drop(span(span::VIEW_FLUSH, |a| {
            for k in Attr::ALL {
                a.u64(*k, 1);
            }
        }));
    });
    let theirs = Capture::default();
    with_telemetry(&foreign_host(), theirs.clone(), || {
        drop(span(span::VIEW_FLUSH, |a| {
            for k in Attr::ALL {
                a.u64(*k, 1);
            }
        }));
    });
    // One span per host, and each one arrives on that provider's batch worker: `with_telemetry`'s
    // shutdown asks for the export, it does not wait for it (#505), so each list is taken once its
    // worker has handed the span over. The assertions below are the same ones #495 wrote.
    let mine = one_named(
        &ours.taken_at_least(1),
        &format!("{TEST_SCOPE}.{}", span::VIEW_FLUSH),
    );
    let other = one_named(
        &theirs.taken_at_least(1),
        &format!("{FOREIGN_SCOPE}.{}", span::VIEW_FLUSH),
    );
    assert_eq!(
        mine.attributes.len(),
        Attr::ALL.len(),
        "every attribute of the vocabulary reached the collector under its own name: {:?}",
        keys(&mine)
    );
    for k in Attr::ALL {
        let ours_key = k.key_for(TEST_SCOPE);
        let theirs_key = k.key_for(FOREIGN_SCOPE);
        assert!(
            has_attr(&mine, *k, TEST_SCOPE),
            "lazyview did not export {} as {ours_key:?}: {:?}",
            k.suffix(),
            keys(&mine)
        );
        assert!(
            has_attr(&other, *k, FOREIGN_SCOPE),
            "the embedder did not export {} as {theirs_key:?}: {:?}",
            k.suffix(),
            keys(&other)
        );
        if k.is_standard() {
            assert_eq!(
                ours_key.as_ref(),
                theirs_key.as_ref(),
                "the conventions name {}, so one measurement must be one key in both hosts",
                k.suffix()
            );
        } else {
            assert_ne!(
                ours_key.as_ref(),
                theirs_key.as_ref(),
                "{} is the host's to name, so the two hosts cannot share its key",
                k.suffix()
            );
        }
    }
    // …and neither host ever reaches for the other's namespace.
    for kv in &mine.attributes {
        assert!(
            !kv.key.as_str().starts_with(FOREIGN_SCOPE),
            "lazyview exported the embedder's key {}",
            kv.key.as_str()
        );
    }
    for kv in &other.attributes {
        assert!(
            !kv.key.as_str().starts_with("lazyview"),
            "the embedder exported a `lazyview.*` key: {}",
            kv.key.as_str()
        );
    }
}

/// A span by its full exported name, from any host's capture ([`Capture::one`] resolves a suffix
/// against the test host's scope, which is the wrong scope for [`foreign_host`]).
fn one_named(taken: &[SpanData], full: &str) -> SpanData {
    taken
        .iter()
        .find(|s| s.name.as_ref() == full)
        .unwrap_or_else(|| panic!("no span named {full} was exported"))
        .clone()
}

/// #466: a malformed `OTEL_CONFIG_FILE` leaves telemetry off with one `WARN` that names the file's
/// path — "the file is not valid JSON" alone is no help when the variable can name any path. The
/// reason comes from `config::read_file`, which prefixes it with the path; this asserts the emitted
/// `WARN` the operator actually sees.
#[test]
fn a_malformed_config_file_warns_naming_its_path() {
    let _g = env_lock();
    reset();
    // A unique path: `warn_once` says each distinct message once per run, and the message now
    // contains this path, so no other test can have already spent this line.
    let file = write_scratch("malformed-config-466.json", "{ this is not json ");
    let (on, log) = captured_logs(|| init(&host_with(Some(&file))));
    reset();
    assert!(!on, "a malformed file is off, never a failed start");
    assert!(
        log.contains("OpenTelemetry")
            && log.contains(&file.display().to_string())
            && log.contains("not valid JSON"),
        "the malformed-config WARN must name the file's path and the fault; the log said: {log}"
    );
}
