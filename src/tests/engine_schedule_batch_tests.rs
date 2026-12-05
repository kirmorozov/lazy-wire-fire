//! What [`Engine::schedule`] reports, because the read loop ends the vendored reader's
//! `lazy-wire-fire.binlog.read_batch` span on that answer (the prefix is lazywf's `otel::Host::scope`,
//! lazyview #466; the suffix is the copy set's). The copy states the contract at
//! `src/binlog/stream.rs` — the consumer calls `end_read_batch` when it flushes, because the batch
//! is the unit a flush applies — and lazywf starts flushes here, every loop turn. The quiet branch
//! of the read loop cannot be the only caller: its `select!` is biased and polls the reader before
//! the wake timer, so while an event is always ready (a backlog being caught up, steady heavy
//! writes) the loop never goes quiet and one batch span would stay open across the whole catch-up,
//! every transaction of it born under a parent that has not ended. So the report is load-bearing,
//! and these tests drive the real `schedule` on the state `spawn_flush` is called in.

use super::flush_alloc_tests::engine_with_flush_ready;
use super::*;

/// `true` on the turn that starts a flush — the turn the read loop closes the batch on — and
/// `false` on the turn after it, when the lane the flush took is still held, and `false` for a rule
/// with nothing buffered.
#[tokio::test(flavor = "current_thread")]
async fn schedule_reports_the_flush_that_ends_a_read_batch() {
    let Some((mut e, _rx)) = engine_with_flush_ready(3, 1).await else {
        return; // no server for this run
    };
    // The harness stamps the buffer's `first` and `last` with `now`, which is a batch that has
    // only just begun. A backlog is the case that matters here: the keys have been sitting there
    // past the rule's own debounce (the placeholder's 1 s) and are due THIS turn.
    let past = Instant::now() - Duration::from_secs(2);
    let st = e.rules.values_mut().next().expect("the harness's one rule");
    st.buffer.first = Some(past);
    st.buffer.last = Some(past);

    assert!(
        e.schedule(),
        "a rule with keys due and its lane free starts a flush, and schedule has to report it: \
         the read loop ends the reader's `lazy-wire-fire.binlog.read_batch` span on this answer, \
         which is the only thing that closes a batch while the reader keeps producing events"
    );
    assert!(
        matches!(
            e.rules.values().next().expect("its rule").lane,
            Some(Lane::Flush { .. })
        ),
        "and it did not just report a flush it never started: the lane is held"
    );
    assert!(
        !e.schedule(),
        "the turn after starts nothing — the flush holds the lane and the buffer gave its keys \
         to it — so there is no batch for the loop to close"
    );

    // Nothing buffered at all: the turn an idle loop takes, and the one the reader's no-op end is
    // saved from.
    let Some((mut idle, _rx)) = engine_with_flush_ready(0, 0).await else {
        return;
    };
    assert!(
        !idle.schedule(),
        "an empty buffer starts no flush, and an honest `false` is what keeps the read loop from \
         ending a batch every turn for nothing"
    );
}
