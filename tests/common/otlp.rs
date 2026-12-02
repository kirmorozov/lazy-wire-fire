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
//! The answer is the one a working collector gives: HEADERS 200 with `application/grpc+proto`, one
//! DATA frame holding a gRPC-length-prefixed empty `ExportTraceServiceResponse`, and a
//! `grpc-status: 0` trailer. Anything less and the exporter's own failures would be what the test
//! reports instead of the product.

use bytes::Bytes;
use http::HeaderMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::net::TcpListener;
use tokio::task::JoinHandle;

/// The path the OTLP/gRPC exporter exports to (`TraceService/Export`). Recorded, not required: an
/// exporter pointed at the wrong service is a test that sees nothing, and the test says so.
pub const TRACE_EXPORT_PATH: &str = "/opentelemetry.proto.collector.trace.v1.TraceService/Export";

/// The h2 flow-control windows this collector advertises, per stream and for the connection. h2's own
/// default is 65 535 for both, which is smaller than one full OTLP batch, so a batch that size cannot
/// get through a default server at all (see `accept_loop`).
const WINDOW: u32 = 16 * 1024 * 1024;

#[derive(Default)]
struct Seen {
    /// Every request body, concatenated: the OTLP messages as they arrived.
    bodies: Vec<u8>,
    /// The paths it was called on, in order.
    paths: Vec<String>,
    /// The request headers of the most recent call (lower-cased names).
    headers: Vec<(String, String)>,
    /// One line per call, as it ended: the bytes it took and how. An exporter that is told "stream no
    /// longer needed" DROPS that batch (`spans are dropped and the pipeline is unaffected`, the copies'
    /// own rate-limited WARN), so a test that counts spans has to know whether a call was answered or
    /// abandoned — a missing span is otherwise indistinguishable from a span the product never ended.
    log: Vec<String>,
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

    /// Everything it was asked to export, as text. An OTLP message is protobuf, whose strings are
    /// stored verbatim: a span name, a service name and an attribute name read back out of it
    /// readable, which is what the e2e asserts on.
    pub fn body_text(&self) -> String {
        let g = self.seen.lock().expect("the collector's state");
        String::from_utf8_lossy(&g.bodies).into_owned()
    }

    /// One line per call, as it ended (newest last).
    pub fn log(&self) -> Vec<String> {
        self.seen.lock().expect("the collector's state").log.clone()
    }

    pub fn stop(self) {
        self.accept.abort();
    }
}

/// One line for [`Seen::log`], from the call that just ended.
fn note(seen: &Arc<Mutex<Seen>>, call: usize, path: &str, bytes: usize, how: &str) {
    seen.lock()
        .expect("the collector's state")
        .log
        .push(format!("call {call} {path}: {bytes} byte(s), {how}"));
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
            // The windows matter. h2's defaults are 65 535 bytes for a stream and for the connection,
            // and an exporter that is asked to send a whole batch — `max_export_batch_size` 512 spans is
            // well past 64 KiB of protobuf — fills the window, stops, and is reset by its own timeout:
            // seen as `65535 byte(s), the body stream failed: … BrokenPipe` in this collector's log and
            // `stream error received: stream no longer needed` in the exporter's, and the SDK's answer to
            // either is to DROP the batch it was exporting (`spans are dropped and the pipeline is
            // unaffected`, the copies' rate-limited WARN). A collector that cannot take a full batch is a
            // test that quietly measures nothing, so the windows here are wide.
            let mut builder = h2::server::Builder::new();
            builder
                .initial_window_size(WINDOW)
                .initial_connection_window_size(WINDOW);
            let mut conn = match builder.handshake(io).await {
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

/// One export call: keep what it carried, answer the way a collector does, and say in [`Seen::log`]
/// how it ended.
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
    let call = calls.fetch_add(1, Ordering::Relaxed) + 1;
    {
        let mut g = seen.lock().expect("the collector's state");
        g.paths.push(path.clone());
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
    let mut send = match respond.send_response(head, false) {
        Ok(s) => s,
        Err(e) => {
            note(
                &seen,
                call,
                &path,
                0,
                &format!("the answer's headers were refused: {e:#}"),
            );
            return Ok(());
        }
    };

    // The body may come in pieces; every byte of it is the OTLP message the test reads back.
    let mut body = req.into_body();
    let mut got = 0usize;
    let mut how = "end of stream";
    loop {
        let next = tokio::time::timeout(Duration::from_secs(30), body.data()).await;
        match next {
            Err(_) => {
                how = "no body data for 30 s (the exporter gave up on this call)";
                break;
            }
            Ok(None) => break,
            Ok(Some(Err(e))) => {
                how = "the body stream failed";
                note(&seen, call, &path, got, &format!("{how}: {e:?}"));
                return Ok(());
            }
            Ok(Some(Ok(d))) => {
                got += d.len();
                seen.lock()
                    .expect("the collector's state")
                    .bodies
                    .extend_from_slice(&d);
            }
        }
    }

    // The answer: an empty `ExportTraceServiceResponse` in one gRPC frame (compressed flag 0, a
    // 4-byte length of 0), then the status trailer the client is waiting for. A failure here is the
    // collector's own — the client is gone, so whatever it sent is a batch the SDK is about to drop.
    let answered = async {
        send.send_data(Bytes::from_static(&[0u8; 5]), false)?;
        let mut trailers = HeaderMap::new();
        trailers.insert("grpc-status", http::HeaderValue::from_static("0"));
        send.send_trailers(trailers)?;
        anyhow::Ok(())
    }
    .await;
    let how = match answered {
        Ok(()) => how.to_string(),
        Err(e) => format!("{how}, and the answer failed: {e:#}"),
    };
    note(&seen, call, &path, got, &how);
    Ok(())
}
