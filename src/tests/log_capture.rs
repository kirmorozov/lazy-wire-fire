//! Scoped log capture for unit tests.
//!
//! `tracing-core` 0.1.36 caches each callsite's interest process-wide. With one live dispatcher,
//! registration on another test thread uses that thread's default (`callsite.rs:544-566`), so a
//! first registration without a capture can cache `never` while a capture is active elsewhere.
//! Registering a dispatcher rebuilds registered callsites (`callsite.rs:484-487`), but a rebuild
//! alone cannot close the race: a thread that already read the `JustOne` fast path can still write
//! its own result afterwards.
//!
//! Two independent, process-lifetime sentinel dispatchers keep the registry in its multi-dispatcher
//! path. Each returns `Interest::sometimes()` and `enabled() == false`: the cache cannot settle on
//! `never`, while the sentinels record nothing. A capture remains the current thread's scoped
//! default, and its own level filter decides which events it records.
//!
//! A callsite whose first registration began before the sentinels existed can still cache `never`;
//! that startup window ends with the first capture call in the process.

use std::sync::OnceLock;

/// A shared writer for tests that inspect the actual formatted WARN output.
#[allow(dead_code)] // The binary test target does not include the library's regression tests.
#[derive(Clone, Default)]
pub struct LogBuffer(pub std::sync::Arc<std::sync::Mutex<Vec<u8>>>);

impl std::io::Write for LogBuffer {
    fn write(&mut self, b: &[u8]) -> std::io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(b);
        Ok(b.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

impl<'a> tracing_subscriber::fmt::MakeWriter<'a> for LogBuffer {
    type Writer = LogBuffer;

    fn make_writer(&'a self) -> LogBuffer {
        self.clone()
    }
}

impl LogBuffer {
    #[allow(dead_code)] // See the binary test target note on `LogBuffer`.
    pub fn text(&self) -> String {
        String::from_utf8(self.0.lock().unwrap().clone()).unwrap()
    }
}

struct Sentinel;

impl tracing::Subscriber for Sentinel {
    fn register_callsite(
        &self,
        _: &'static tracing::Metadata<'static>,
    ) -> tracing::subscriber::Interest {
        tracing::subscriber::Interest::sometimes()
    }

    fn enabled(&self, _: &tracing::Metadata<'_>) -> bool {
        false
    }

    fn new_span(&self, _: &tracing::span::Attributes<'_>) -> tracing::Id {
        tracing::Id::from_u64(1)
    }

    fn record(&self, _: &tracing::Id, _: &tracing::span::Record<'_>) {}
    fn record_follows_from(&self, _: &tracing::Id, _: &tracing::Id) {}
    fn event(&self, _: &tracing::Event<'_>) {}
    fn enter(&self, _: &tracing::Id) {}
    fn exit(&self, _: &tracing::Id) {}
}

static SENTINEL_A: OnceLock<tracing::Dispatch> = OnceLock::new();
static SENTINEL_B: OnceLock<tracing::Dispatch> = OnceLock::new();

fn install_sentinels() {
    SENTINEL_A.get_or_init(|| tracing::Dispatch::new(Sentinel));
    SENTINEL_B.get_or_init(|| tracing::Dispatch::new(Sentinel));
}

/// Runs `f` with `subscriber` as this thread's default subscriber.
pub fn with_default<S, T>(subscriber: S, f: impl FnOnce() -> T) -> T
where
    S: tracing::Subscriber + Send + Sync + 'static,
{
    install_sentinels();
    let dispatch = tracing::Dispatch::new(subscriber);
    let _guard = tracing::dispatcher::set_default(&dispatch);
    tracing::callsite::rebuild_interest_cache();
    f()
}

/// The async counterpart keeps the scoped dispatcher installed while the future is polled.
#[allow(dead_code)] // The binary test target does not include the OAuth regression tests.
pub async fn with_default_async<S, T, F>(subscriber: S, f: impl FnOnce() -> F) -> T
where
    S: tracing::Subscriber + Send + Sync + 'static,
    F: std::future::Future<Output = T>,
{
    install_sentinels();
    let dispatch = tracing::Dispatch::new(subscriber);
    let _guard = tracing::dispatcher::set_default(&dispatch);
    tracing::callsite::rebuild_interest_cache();
    f().await
}
