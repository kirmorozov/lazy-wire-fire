//! BP-1 backpressure, the allocation half: what one buffered key really costs, measured on
//! the engine's own hot-path types with the test binary's counting allocator
//! ([`crate::alloc_measure`]). The `LAZYWF_PENDING_BUDGET` default (1 000 000 keys) is
//! proposed from these numbers, so they belong in the PR body; the ceilings below are the
//! regression guard that keeps the proposal honest — the same discipline as the keyspace
//! test `keys_cost` this mirrors (there the pair marks+buffer is held, here the one copy a
//! paused reader holds still).

use super::*;
use crate::alloc_measure as measure;

fn pos() -> Position {
    Position {
        file: "mysql-bin.000001".into(),
        pos: 4,
    }
}

/// The real bytes behind one buffered key: the `Buffer` a paused reader holds still (the
/// core's pending sets, the key-space interner), filled the way `apply` fills it at a
/// commit. Run with
/// `cargo test --lib bp1 -- --ignored --exact bp1_alloc_tests::buffered_keys_cost --nocapture`
/// (the ignored filter keeps it alone, so the counting allocator sees only it). Text keys,
/// the worst of the three shapes, must stay well inside a few hundred MB at the default
/// budget of 1 000 000 keys, and inside the owner's 16 GB process budget at any budget an
/// operator raises to.
#[test]
#[ignore]
fn buffered_keys_cost() {
    for shape in ["plain", "prefixed", "text"] {
        let mut buf = Buffer::default();
        let text = |i: u64| match shape {
            "plain" => i.to_string(),
            "prefixed" => format!("item_{i}"),
            _ => format!("k{i}x"),
        };
        let n = 1_000_000u64;
        let p = pos();
        measure::ON.store(true, std::sync::atomic::Ordering::Relaxed);
        let before = measure::live();
        for i in 1..=n {
            let t = text(i);
            let (s, k) = buf.locate(&t);
            buf.mark(s, k, &p);
        }
        let used = measure::live() - before;
        measure::ON.store(false, std::sync::atomic::Ordering::Relaxed);
        let per_key = used as f64 / n as f64;
        eprintln!("{shape}: {per_key:.1} bytes per buffered key");
        // Ceilings for a regression guard, not a contract: the integer sets are roaring
        // bitmaps (nearly free for consecutive ids); a text key pays for the tuple, the
        // set node and its bytes.
        let ceiling = if shape == "text" { 512.0 } else { 64.0 };
        assert!(
            per_key < ceiling,
            "{shape}: {per_key} bytes per key is a regression"
        );
        assert_eq!(buf.core.pending_len(), n as usize);
    }
}
