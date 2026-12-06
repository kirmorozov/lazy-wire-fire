//! A minimal OTLP/gRPC collector for the OpenTelemetry e2e (`tests/e2e.rs`'s otel tests): it
//! speaks just enough gRPC over h2c for `opentelemetry-otlp`'s exporter to consider an export
//! delivered, and keeps what it was given.
//!
//! It is deliberately not a protobuf decoder. What a test asserts is that the SDK shipped *this*
//! span name and *this* resource, and an OTLP request carries both as length-prefixed UTF-8 inside
//! `ExportTraceServiceRequest`, so the collector stores the request bytes verbatim and the test
//! reads them back with [`Collector::body_text`] and looks for the strings. A real OTLP message
//! decoder would let a test assert the shape of a span; that is lazyview's `src/otel/tests.rs`
//! (its capturing exporter sees `SpanData` inside the crate), and duplicating it here would only
//! prove the SDK's own encoding.
//!
//! The one structural thing it does read is *which message a string sits in*, because since
//! lazyview #466 that is what a name's meaning is: the host's own namespace reaches the wire twice
//! — as `service.name` in the resource, which the operator's file may override, and as the
//! instrumentation scope of every span, which the file cannot touch. "the host's name is nowhere in
//! these bytes" therefore proves nothing about the resource, and [`Collector::resource_attributes`]
//! and [`Collector::scope_names`] answer it where the strings sit. They walk four message nests
//! (`resource_spans` → `resource` → `attributes`, and `scope_spans` → `scope` → `name`) reading
//! length-delimited fields only: no schema, no span body, no dependency.
//!
//! The answer is the one a working collector gives: HEADERS 200 with `application/grpc+proto`, one
//! DATA frame holding a gRPC-length-prefixed empty `ExportTraceServiceResponse`, and a
//! `grpc-status: 0` trailer. Anything less and the exporter's own failures would be what the test
//! reports instead of the product.

use bytes::Bytes;
use http::HeaderMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::net::TcpListener;
use tokio::task::JoinHandle;

/// The path the OTLP/gRPC exporter exports to (`TraceService/Export`). Recorded, not required: an
/// exporter pointed at the wrong service is a test that sees nothing, and the test says so.
pub const TRACE_EXPORT_PATH: &str = "/opentelemetry.proto.collector.trace.v1.TraceService/Export";

#[derive(Default)]
struct Seen {
    /// The bytes of each export call, **one buffer per call**, appended as its chunks arrive.
    ///
    /// Both halves of that sentence are load-bearing, and CI taught this the hard way
    /// (2026-12-03). One buffer for the whole collector was wrong first: hyper reads each request
    /// of a connection in its own task, so two calls' DATA frames arrive interleaved, and an OTLP
    /// message is bigger than one frame — the pieces of two messages in one buffer make the length
    /// prefixes lie, and the frame walk below loses its place. A second record filled when a stream
    /// ended was wrong second: a test waiting on bytes could not see them until the client closed
    /// the call. So each call gets its own buffer (its pieces can only come from that call, in
    /// order) and every buffer grows as its chunks land.
    bodies: Vec<Vec<u8>>,
    /// The paths it was called on, in order.
    paths: Vec<String>,
    /// The request headers of the most recent call (lower-cased names).
    headers: Vec<(String, String)>,
}

/// The collector: [`start`] gives one that is listening, [`Collector::endpoint`] the URL to put in
/// the declarative-config file, [`Collector::stop`] the way to end it (this harness's own listener
/// and task, so nothing of anyone else's is touched).
pub struct Collector {
    endpoint: String,
    seen: Arc<Mutex<Seen>>,
    calls: Arc<AtomicUsize>,
    accept: JoinHandle<()>,
}

impl Collector {
    pub async fn start() -> Collector {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind a port");
        let endpoint = format!("http://{}", listener.local_addr().expect("its address"));
        let seen = Arc::new(Mutex::new(Seen::default()));
        let calls = Arc::new(AtomicUsize::new(0));
        let accept = tokio::spawn(accept_loop(listener, seen.clone(), calls.clone()));
        Collector {
            endpoint,
            seen,
            calls,
            accept,
        }
    }

    /// `http://127.0.0.1:<port>`: what the config file's `otlp_grpc.endpoint` names.
    pub fn endpoint(&self) -> String {
        self.endpoint.clone()
    }

    /// Export calls it has answered.
    pub fn calls(&self) -> usize {
        self.calls.load(Ordering::Relaxed)
    }

    /// The paths it was called on.
    pub fn paths(&self) -> Vec<String> {
        self.seen
            .lock()
            .expect("the collector's state")
            .paths
            .clone()
    }

    /// The request headers of the most recent call, as `(lower-cased name, value)`.
    pub fn header(&self, name: &str) -> Option<String> {
        self.seen
            .lock()
            .expect("the collector's state")
            .headers
            .iter()
            .find(|(n, _)| n == name)
            .map(|(_, v)| v.clone())
    }

    /// The largest single export call it has been given, in bytes. A test that means to cross h2's
    /// initial flow-control window (65 535 bytes, the point where a receiver must say the bytes are
    /// spent — see [`serve`]'s `release_capacity`) asserts through this, so a fixture that quietly
    /// shrank below one window stops covering the case loudly rather than silently.
    pub fn largest_call_bytes(&self) -> usize {
        let g = self.seen.lock().expect("the collector's state");
        g.bodies.iter().map(Vec::len).max().unwrap_or(0)
    }

    /// Everything it was asked to export, as text. An OTLP message is protobuf, whose strings are
    /// stored verbatim: a span name, a service name and an attribute name read back out of it
    /// readable, which is what the e2e asserts on. Read out of the per-call buffers, which is the
    /// same bytes: a substring does not care which call it came in on or in what order.
    pub fn body_text(&self) -> String {
        let g = self.seen.lock().expect("the collector's state");
        let mut out = String::new();
        for call in &g.bodies {
            out.push_str(&String::from_utf8_lossy(call));
        }
        out
    }

    /// The string-valued **resource** attributes of every whole message it was given, as
    /// `(name, value)`. What `body_text` cannot tell apart is where a name sat: `service.name`
    /// lives in the request's `resource`, and the host's namespace rides every span's
    /// instrumentation scope too (lazyview #466), so a file that renames the service still ships the
    /// host's name somewhere. This reader answers the question the resource test actually asks.
    pub fn resource_attributes(&self) -> Vec<(String, String)> {
        let g = self.seen.lock().expect("the collector's state");
        resource_attributes_in(&g.bodies)
    }

    /// The instrumentation **scope** name of every scope it was given, in arrival order. The copy
    /// stamps it from `otel::Host::scope`, so this is the assertion that a re-synced copy exports
    /// spans under lazywf's namespace and not under the one it was copied from (#466).
    pub fn scope_names(&self) -> Vec<String> {
        let g = self.seen.lock().expect("the collector's state");
        scope_names_in(&g.bodies)
    }

    /// The string-valued **span** attributes of every whole message it was given, as
    /// `(key, value)`, from every span at once. Since lazyview #504 the keys are the whole question a
    /// telemetry run answers: one is either a name the OTel conventions own, emitted verbatim
    /// (`db.system.name`), or the host's own `{scope}.{suffix}`, and `body_text` cannot tell a span's
    /// attribute from a resource attribute or a scope name carrying the same text. This reads them out
    /// of the spans themselves. An attribute that belongs to one span says nothing about another, so
    /// where the question is "does a *transaction* span carry `events`", ask [`Collector::attributes_of`]
    /// — which says which span it came from — rather than flattening them together here.
    pub fn span_attributes(&self) -> Vec<(String, String)> {
        self.spans()
            .into_iter()
            .flat_map(|s| s.attributes)
            .collect()
    }

    /// The attributes of the exported spans whose **name** is `name`, all of them merged — which is
    /// what makes a key's owner an assertion: `{scope}.events` on the batch span would answer nothing
    /// about what the transaction span carries. Spans are exported when they end, so a span of a name
    /// here is one that finished, which is when the copy sets what it knows only at the end.
    pub fn attributes_of(&self, name: &str) -> Vec<(String, String)> {
        self.spans()
            .into_iter()
            .filter(|s| s.name == name)
            .flat_map(|s| s.attributes)
            .collect()
    }

    /// One exported span: its name and the attributes it carries itself.
    pub fn spans(&self) -> Vec<SpanAttrs> {
        let g = self.seen.lock().expect("the collector's state");
        spans_in(&g.bodies)
    }

    /// What it holds, as one line: each call's byte count and whole frames, then what the two
    /// readers make of them. A wait that times out says only what it waited for, and "the resource
    /// was not there" is worth more when it also says what was — bytes that arrived and a frame that
    /// did not close are different faults with different fixes.
    pub fn debug_state(&self) -> String {
        let g = self.seen.lock().expect("the collector's state");
        let mut out = format!("{} export call(s): ", g.bodies.len());
        for (i, call) in g.bodies.iter().enumerate() {
            out.push_str(&format!(
                "[{i}] {} bytes, {} whole frame(s)] ",
                call.len(),
                grpc_messages(call).len()
            ));
        }
        // The span keys, capped and counted once each: a flush of a big run holds hundreds of spans,
        // and this line rides on a panic message. `sort` before `dedup` — `dedup` only collapses
        // *adjacent* duplicates, so without it the line the panic carries is a wall of the same two
        // keys repeated (CI's first dump of this was 30 KB of it).
        let mut keys: Vec<String> = spans_in(&g.bodies)
            .into_iter()
            .flat_map(|s| s.attributes.into_iter().map(|(k, _)| k))
            .collect();
        keys.sort();
        keys.dedup();
        keys.truncate(12);
        out.push_str(&format!(
            "resources {:?} scopes {:?} span keys {keys:?}",
            resource_attributes_in(&g.bodies),
            scope_names_in(&g.bodies)
        ));
        out
    }

    pub fn stop(self) {
        self.accept.abort();
    }
}

/// One span as the collector read it out of an export: the name the reader gave it, and the
/// attributes it carries itself (`Span.name` / `Span.attributes`). Together they are the only way to
/// say *which* work an attribute describes.
#[derive(Debug, Clone)]
pub struct SpanAttrs {
    pub name: String,
    pub attributes: Vec<(String, String)>,
}

/// [`Collector::resource_attributes`] over the per-call buffers, under the caller's lock.
fn resource_attributes_in(calls: &[Vec<u8>]) -> Vec<(String, String)> {
    let mut out = Vec::new();
    for msg in calls.iter().flat_map(|call| grpc_messages(call)) {
        for (num, resource_spans) in fields(msg) {
            if num != 1 {
                continue; // schema_url and anything the exporter adds are not the resource
            }
            for (num, resource) in fields(resource_spans) {
                if num != 1 {
                    continue; // 2 is ScopeSpans, which the scope reader below walks
                }
                for (num, kv) in fields(resource) {
                    if num == 1 {
                        if let Some(pair) = key_value(kv) {
                            out.push(pair);
                        }
                    }
                }
            }
        }
    }
    out
}

/// [`Collector::scope_names`] over the per-call buffers, under the caller's lock.
fn scope_names_in(calls: &[Vec<u8>]) -> Vec<String> {
    let mut out = Vec::new();
    for msg in calls.iter().flat_map(|call| grpc_messages(call)) {
        for (num, resource_spans) in fields(msg) {
            if num != 1 {
                continue;
            }
            for (num, scope_spans) in fields(resource_spans) {
                if num != 2 {
                    continue; // 1 is the Resource
                }
                for (num, scope) in fields(scope_spans) {
                    if num == 1 {
                        for (num, name) in fields(scope) {
                            if num == 1 {
                                if let Some(s) = utf8(name) {
                                    out.push(s.to_string());
                                }
                            }
                        }
                    }
                }
            }
        }
    }
    out
}

/// [`Collector::spans`] over the per-call buffers, under the caller's lock.
fn spans_in(calls: &[Vec<u8>]) -> Vec<SpanAttrs> {
    let mut out = Vec::new();
    for msg in calls.iter().flat_map(|call| grpc_messages(call)) {
        for (num, resource_spans) in fields(msg) {
            if num != 1 {
                continue;
            }
            for (num, scope_spans) in fields(resource_spans) {
                if num != 2 {
                    continue; // 1 is the Resource
                }
                for (num, span) in fields(scope_spans) {
                    if num != 2 {
                        continue; // 1 is the InstrumentationScope, 3 its schema_url
                    }
                    let mut name = String::new();
                    let mut attributes = Vec::new();
                    // `Span.name` is 5 and `Span.attributes` is 9. An Event's attributes (11) and a
                    // Link's (13) are never entered, so only what the span itself carries comes back —
                    // which is exactly what #504 puts the question to.
                    for (num, bytes) in fields(span) {
                        match num {
                            5 => name = utf8(bytes).unwrap_or_default().to_string(),
                            9 => {
                                if let Some(pair) = key_value(bytes) {
                                    attributes.push(pair);
                                }
                            }
                            _ => {}
                        }
                    }
                    out.push(SpanAttrs { name, attributes });
                }
            }
        }
    }
    out
}

/// Waits for `done` the way [`super::wait_for`] does — the host's load scales the allowance, polled
/// every 50 ms — and on timeout panics with [`Collector::debug_state`] in the message. The two
/// structural assertions of the otel e2e wait through this, so a run that fails on a loaded runner
/// says whether the bytes never came or came in a frame that never closed.
pub async fn wait_for_export(
    collector: &Collector,
    timeout: Duration,
    what: &str,
    mut done: impl FnMut(&Collector) -> bool,
) {
    let allowed = super::deadline(timeout);
    let until = Instant::now() + allowed;
    loop {
        if done(collector) {
            return;
        }
        if Instant::now() > until {
            panic!(
                "timed out waiting for {what} after {allowed:?} (an idle box allows {timeout:?}); \
                 the collector holds {}",
                collector.debug_state()
            );
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

async fn accept_loop(listener: TcpListener, seen: Arc<Mutex<Seen>>, calls: Arc<AtomicUsize>) {
    loop {
        let (io, _) = match listener.accept().await {
            Ok(v) => v,
            Err(_) => return,
        };
        io.set_nodelay(true).ok();
        let seen = seen.clone();
        let calls = calls.clone();
        tokio::spawn(async move {
            let mut conn = match h2::server::handshake(io).await {
                Ok(c) => c,
                Err(_) => return,
            };
            while let Some(req) = conn.accept().await {
                let (req, respond) = match req {
                    Ok(v) => v,
                    Err(_) => return,
                };
                let seen = seen.clone();
                let calls = calls.clone();
                tokio::spawn(async move {
                    if let Err(e) = serve(req, respond, seen, calls).await {
                        tracing::debug!("otlp test collector: {e:#}");
                    }
                });
            }
        });
    }
}

/// One export call: keep what it carried, answer the way a collector does.
async fn serve(
    req: http::Request<h2::RecvStream>,
    mut respond: h2::server::SendResponse<Bytes>,
    seen: Arc<Mutex<Seen>>,
    calls: Arc<AtomicUsize>,
) -> anyhow::Result<()> {
    let path = req.uri().path().to_string();
    let headers: Vec<(String, String)> = req
        .headers()
        .iter()
        .map(|(k, v)| {
            (
                k.as_str().to_ascii_lowercase(),
                v.to_str().unwrap_or("").to_string(),
            )
        })
        .collect();
    calls.fetch_add(1, Ordering::Relaxed);
    {
        let mut g = seen.lock().expect("the collector's state");
        g.paths.push(path);
        g.headers = headers;
    }

    let mut head = http::Response::builder()
        .status(200)
        .body(())
        .expect("a 200 answer");
    head.headers_mut().insert(
        "content-type",
        http::HeaderValue::from_static("application/grpc+proto"),
    );
    let mut send = respond.send_response(head, false)?;

    // The body may come in pieces; every byte of it is the OTLP message the test reads back, and
    // this call's own buffer takes them as they land — see [`Seen::bodies`] for why one buffer per
    // call, and why not one filled when the stream ends.
    let mut body = req.into_body();
    let mine = {
        let mut g = seen.lock().expect("the collector's state");
        g.bodies.push(Vec::new());
        g.bodies.len() - 1
    };
    loop {
        let next = tokio::time::timeout(Duration::from_secs(30), body.data()).await;
        match next {
            Err(_) => return Ok(()),
            Ok(None) | Ok(Some(Err(_))) => break,
            Ok(Some(Ok(d))) => {
                let taken = d.len();
                seen.lock().expect("the collector's state").bodies[mine].extend_from_slice(&d);
                // h2 counts flow control per stream and leaves it to the reader to say the bytes are
                // spent, so a server that never releases capacity hears exactly one initial window
                // and nothing after it. An export bigger than 65 535 bytes — the normal size once a
                // run has spans to send, and the size a busy CI runner reaches first — then stops
                // mid-frame forever. CI's own dump said it:
                // `2 export call(s): [0] 65535 bytes, 0 whole frame(s)] [1] 65535 bytes, 0 whole
                // frame(s)`, the two calls being the batch exporter's retries of one message.
                if body.flow_control().release_capacity(taken).is_err() {
                    return Ok(()); // the stream is gone; what arrived is already recorded
                }
            }
        }
    }

    // The answer: an empty `ExportTraceServiceResponse` in one gRPC frame (compressed flag 0, a
    // 4-byte length of 0), then the status trailer the client is waiting for.
    send.send_data(Bytes::from_static(&[0u8; 5]), false)?;
    let mut trailers = HeaderMap::new();
    trailers.insert("grpc-status", http::HeaderValue::from_static("0"));
    send.send_trailers(trailers)?;
    Ok(())
}

// ---------------------------------------------------------------------------------------------
// The nests of the OTLP envelope the readers above walk. Field numbers were read out of the
// `trace.proto` of the `opentelemetry-proto` this build links (`ExportTraceServiceRequest.
// resource_spans` = 1, `ResourceSpans.resource` = 1 / `.scope_spans` = 2, `Resource.attributes` = 1,
// `ScopeSpans.scope` = 1 / `.spans` = 2, `InstrumentationScope.name` = 1, `Span.attributes` = 9 —
// an Event's attributes are 11 and a Link's 13, `KeyValue.key` = 1 / `.value` = 2, and `AnyValue`'s
// `value` oneof: `string_value` = 1, `bool_value` = 2, `int_value` = 3, `double_value` = 4,
// `array_value` = 5, `kvlist_value` = 6, `bytes_value` = 7). Nothing else is read, and nothing that
// cannot be read is guessed.
// ---------------------------------------------------------------------------------------------

/// One protobuf varint at `at`: its value and the offset after it, or `None` off the end.
fn varint(b: &[u8], at: usize) -> Option<(u64, usize)> {
    let mut out: u64 = 0;
    let mut shift = 0;
    let mut i = at;
    loop {
        let byte = *b.get(i)?;
        out |= u64::from(byte & 0x7f) << shift;
        i += 1;
        if byte & 0x80 == 0 {
            return Some((out, i));
        }
        shift += 7;
        if shift > 63 {
            return None; // not a varint anyone would send: stop rather than read on
        }
    }
}

/// The length-delimited fields of one protobuf message, as `(field number, bytes)`. Varint and
/// fixed fields are stepped over — the readers above want strings only — and a message that does
/// not parse stops the walk there, which is what a truncated export should cost: fewer answers,
/// never a wrong one.
fn fields(b: &[u8]) -> Vec<(u64, &[u8])> {
    let mut out = Vec::new();
    let mut at = 0;
    while at < b.len() {
        let Some((tag, next)) = varint(b, at) else {
            return out;
        };
        at = next;
        let (num, wire) = (tag >> 3, tag & 7);
        let len = match wire {
            2 => {
                let Some((len, next)) = varint(b, at) else {
                    return out;
                };
                at = next;
                len as usize
            }
            0 => {
                let Some((_, next)) = varint(b, at) else {
                    return out;
                };
                at = next;
                continue;
            }
            1 => 8,
            5 => 4,
            _ => return out, // groups (3, 4) are not in proto3 OTLP
        };
        let Some(end) = at.checked_add(len) else {
            return out;
        };
        let Some(bytes) = b.get(at..end) else {
            return out;
        };
        at = end;
        out.push((num, bytes));
    }
    out
}

/// A protobuf string, if these bytes are UTF-8.
fn utf8(b: &[u8]) -> Option<&str> {
    std::str::from_utf8(b).ok()
}

/// The messages of a gRPC body: each is a 5-byte prefix — a compressed flag and a 4-byte length —
/// over one protobuf message, and it is the message the readers above walk. One call's bytes are
/// walked at once, which is what the framing allows: a message states its own length, so two
/// messages in a row are two messages, not one, and a frame whose bytes have not all landed yet is
/// left out rather than read as its neighbour's. A compressed frame is left out too: this exporter
/// is never configured to compress, and walking compressed bytes as protobuf would be a wrong
/// answer, not a missing one.
fn grpc_messages(body: &[u8]) -> Vec<&[u8]> {
    let mut out = Vec::new();
    let mut at = 0;
    while at + 5 <= body.len() {
        let compressed = body[at];
        let len =
            u32::from_be_bytes([body[at + 1], body[at + 2], body[at + 3], body[at + 4]]) as usize;
        at += 5;
        let Some(end) = at.checked_add(len) else {
            return out;
        };
        let Some(msg) = body.get(at..end) else {
            return out; // the stream ended mid-message: nothing more to read
        };
        at = end;
        if compressed == 0 {
            out.push(msg);
        }
    }
    out
}

/// A `KeyValue` whose value is a kind with no text (`array_value`, `kvlist_value`, `bytes_value`):
/// the key is still reported, because the key is what #504 puts the question to.
const NO_TEXT: &str = "<no text>";

/// One `KeyValue`, as `(key, value)` — and **every kind of `AnyValue` counts as an answer**. This
/// reader was written for the resource, whose attributes are all strings, and reusing it for spans
/// hid the two keys the transaction span is asked about: `int_value` is a varint field, which
/// [`fields`] steps over, so `{scope}.events` and `{scope}.rows` disappeared from the list entirely
/// instead of coming back with a value the test could not turn into a `&str`. A reader that reports
/// nothing reads as "the key is not there" — #274's trap, one layer down.
fn key_value(kv: &[u8]) -> Option<(String, String)> {
    let mut key: Option<String> = None;
    let mut value: Option<String> = None;
    for (num, bytes) in fields(kv) {
        match num {
            1 => key = utf8(bytes).map(str::to_string),
            2 => value = any_value(bytes),
            _ => {}
        }
    }
    Some((key?, value?))
}

/// The `value` oneof of an `AnyValue`, rendered as text. It walks its own fields rather than going
/// through [`fields`], which keeps only the length-delimited ones: three of the seven kinds are
/// varints or a fixed64 and would be stepped over. `None` only when no kind is set at all — a
/// presence protobuf does not send for a oneof, so that is a `KeyValue` with no value, not a value
/// this reader cannot read.
fn any_value(b: &[u8]) -> Option<String> {
    let mut at = 0;
    while at < b.len() {
        let (tag, next) = varint(b, at)?;
        at = next;
        let (num, wire) = (tag >> 3, tag & 7);
        match (num, wire) {
            // string_value
            (1, 2) => {
                let (len, next) = varint(b, at)?;
                at = next;
                let text = utf8(b.get(at..at.checked_add(len as usize)?)?)?;
                return Some(text.to_string());
            }
            // bool_value, then int_value (`int64`, so read as signed: a count is never negative, and
            // a value the reader sent as u64 is the same bits).
            (2, 0) | (3, 0) => {
                let (v, _) = varint(b, at)?;
                return Some(if num == 2 {
                    if v == 0 {
                        "false".to_string()
                    } else {
                        "true".to_string()
                    }
                } else {
                    (v as i64).to_string()
                });
            }
            // double_value: fixed64, little-endian.
            (4, 1) => {
                let bytes = b.get(at..at + 8)?;
                let mut le = [0u8; 8];
                le.copy_from_slice(bytes);
                return Some(f64::from_le_bytes(le).to_string());
            }
            // array_value / kvlist_value / bytes_value, and any fixed field of a kind above: no text.
            (_, 2) => {
                let (len, next) = varint(b, at)?;
                // the bytes it promises have to be there, or it is not a value
                b.get(next..next.checked_add(len as usize)?)?;
                return Some(NO_TEXT.to_string());
            }
            (_, 0) => {
                let (_, next) = varint(b, at)?;
                at = next;
            }
            (_, 1) => at += 8,
            (_, 5) => at += 4,
            _ => return None, // groups (3, 4) are not in proto3 OTLP
        }
    }
    None
}
