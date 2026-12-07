//! The per-target buffer of the dedup core: the exact ids per key space, the deferred items, and the
//! generation being worked off (keymap §4, proposal §6). Copy set: std, foldhash, `crate::datum`,
//! `crate::intset` and `super::key` only.
//!
//! [`Buffer::begin`] moves everything pending into a generation in O(1) (the per-space sets are
//! swapped, no id is copied). Jobs take bounded chunks from it ([`Buffer::take`]); ids marked meanwhile
//! go to the new pending sets and fire with the next generation. A generation pins its origin (the
//! replay position of its oldest release) until every chunk completed; retried ids go back to pending
//! with that origin. Exact ids only: no overflow, no saturation, no per-id ledger.
//!
//! Cost per mark: one hash insert (an integer id allocates nothing) and one `Option` test (the
//! origin is cloned once per pending cycle; marks come in binlog order, so the first is the oldest).

use std::collections::HashSet;
use std::hash::Hash;

use crate::datum::{Datum, Key as Tuple};
use crate::intset::{self, IntSet};

use super::key::{Item, Key, Op, SpaceId};

/// A hash set of tuple ids (std `HashSet`, foldhash hasher).
pub type TupleSet = HashSet<Tuple, foldhash::fast::RandomState>;

/// The ids of one space: one-part integer ids in an [`IntSet`], the others in a [`TupleSet`].
#[derive(Default, Debug, Clone, PartialEq)]
pub struct IdSet {
    pub ints: IntSet,
    pub keys: TupleSet,
}

impl IdSet {
    /// `false`: the id was in the set already.
    pub fn insert(&mut self, k: Key) -> bool {
        match k {
            Key::Int(v) => self.insert_int(v),
            Key::Tuple(t) => self.insert_tuple(t),
        }
    }

    pub fn insert_int(&mut self, v: u64) -> bool {
        self.ints.insert(v)
    }

    /// A tuple id; a one-part `Datum::Int` tuple goes to the integers.
    pub fn insert_tuple(&mut self, t: Tuple) -> bool {
        match &*t {
            [Datum::Int(i)] => self.ints.insert(intset::from_i64(*i)),
            _ => self.keys.insert(t),
        }
    }

    pub fn contains(&self, k: &Key) -> bool {
        match k {
            Key::Int(v) => self.ints.contains(*v),
            Key::Tuple(t) => match &**t {
                [Datum::Int(i)] => self.ints.contains(intset::from_i64(*i)),
                _ => self.keys.contains(t),
            },
        }
    }

    pub fn remove(&mut self, k: &Key) -> bool {
        match k {
            Key::Int(v) => self.ints.remove(*v),
            Key::Tuple(t) => match &**t {
                [Datum::Int(i)] => self.ints.remove(intset::from_i64(*i)),
                _ => self.keys.remove(t),
            },
        }
    }

    pub fn len(&self) -> usize {
        self.ints.len() as usize + self.keys.len()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Adds every id of `other`.
    pub fn extend(&mut self, other: IdSet) {
        self.ints.union_with(other.ints);
        self.keys.extend(other.keys);
    }

    /// Removes and returns at most `n` ids: the smallest integers first, then tuples.
    pub fn take(&mut self, n: usize) -> IdSet {
        let mut out = IdSet::default();
        if n >= self.ints.len() as usize {
            // The chunk budget covers every integer of the space (`Buffer::take` hands each space
            // the whole remaining budget, and a generation's space is usually smaller than a
            // chunk): move the set out instead of copying every id through the `pop_smallest`
            // `Vec` and hashing it back in one by one.
            out.ints = std::mem::take(&mut self.ints);
        } else {
            for v in self.ints.pop_smallest(n) {
                out.ints.insert(v);
            }
        }
        let k = (n - out.len()).min(self.keys.len());
        if k == self.keys.len() {
            // Likewise for the tuples: taking all of them is a swap, not a clone per id.
            out.keys = std::mem::take(&mut self.keys);
        } else {
            // A `HashSet` cannot be mutated while it is iterated, so these `k` ids are cloned out
            // first and only then removed one by one. Their payloads, not the `Vec`, are the cost
            // here (measured: the same as before this change).
            let tuples: Vec<Tuple> = self.keys.iter().take(k).cloned().collect();
            for t in tuples {
                self.keys.remove(&t);
                out.keys.insert(t);
            }
        }
        out
    }

    /// Every id: the integers ascending, then the tuples.
    pub fn to_keys(&self) -> Vec<Key> {
        let mut out: Vec<Key> = self
            .ints
            .to_sorted_vec()
            .into_iter()
            .map(Key::Int)
            .collect();
        out.extend(self.keys.iter().cloned().map(Key::Tuple));
        out
    }

    /// Estimated heap bytes: 16 per integer, 32 plus 40 per part per tuple. A walk of every tuple
    /// id, so asked per taken chunk, never per event: the read loop's byte bound reads the sums
    /// [`Buffer`] keeps instead.
    pub fn bytes(&self) -> usize {
        #[cfg(test)]
        work::visit(self.keys.len());
        self.walk_bytes()
    }

    /// [`IdSet::bytes`], uncounted: the debug builds' check of the kept sums walks through this,
    /// so the count of [`work`] is the walking the release code does.
    pub(super) fn walk_bytes(&self) -> usize {
        16 * self.ints.len() as usize + self.keys.iter().map(|t| 32 + 40 * t.len()).sum::<usize>()
    }
}

/// Test-only count of the tuple ids the byte estimate walks ([`IdSet::bytes`]): what pins the
/// byte bound, asked once per read-loop item, at O(1) — counted, never timed.
#[cfg(test)]
pub(crate) mod work {
    use std::cell::Cell;

    thread_local! {
        static VISITED: Cell<u64> = const { Cell::new(0) };
    }

    pub(crate) fn visit(ids: usize) {
        VISITED.with(|v| v.set(v.get() + ids as u64));
    }

    /// The ids walked on this thread since the last call.
    pub(crate) fn take() -> u64 {
        VISITED.with(|v| v.replace(0))
    }
}

/// What one id adds to [`IdSet::bytes`]: the same estimate, for the one id ([`Buffer`] keeps the
/// sum as ids come and go, so its `bytes` is O(1) instead of a walk of every pending tuple).
fn tuple_bytes(t: &Tuple) -> usize {
    match &**t {
        [Datum::Int(_)] => 16,
        parts => 32 + 40 * parts.len(),
    }
}

fn key_bytes(k: &Key) -> usize {
    match k {
        Key::Int(_) => 16,
        Key::Tuple(t) => tuple_bytes(t),
    }
}

/// The merged facts of one id for its window (keymap §4.1): the op its first and last actions give,
/// and whether a cascade reached it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Fact {
    pub op: Op,
    pub cascaded: bool,
}

/// The facts of one space: ids whose first action in the window inserted, ids whose last action
/// deleted, ids a cascade reached.
#[derive(Debug, Default, Clone, PartialEq)]
pub struct Facts {
    first_insert: IdSet,
    last_delete: IdSet,
    cascaded: IdSet,
}

impl Facts {
    /// One action `op` on `k`; `new`: `k` was not pending before it.
    ///
    /// cost: the three sets own their ids, so each insert clones the key (a `Key`, i.e. a boxed
    /// slice for a tuple id). This is the facts path only: `Buffer::note` skips it entirely when
    /// the target's facts flag is off, which is how lazyview runs.
    pub fn note(&mut self, k: &Key, op: Op, cascaded: bool, new: bool) {
        if new && op == Op::Insert {
            self.first_insert.insert(k.clone());
        }
        if op == Op::Delete {
            self.last_delete.insert(k.clone());
        } else {
            self.last_delete.remove(k);
        }
        if cascaded {
            self.cascaded.insert(k.clone());
        }
    }

    /// The merged fact of `k`, removing its entries: last action a delete → `Delete`, else first
    /// action an insert → `Insert`, else `Update`.
    pub fn take(&mut self, k: &Key) -> Fact {
        let deleted = self.last_delete.remove(k);
        let inserted = self.first_insert.remove(k);
        Fact {
            op: if deleted {
                Op::Delete
            } else if inserted {
                Op::Insert
            } else {
                Op::Update
            },
            cascaded: self.cascaded.remove(k),
        }
    }

    /// Retried id `k` back with fact `f`; `pending`: it was marked again meanwhile (its newer last
    /// action stays; the older first action is `f`'s).
    ///
    /// cost: a key clone per set it puts back, as in [`Facts::note`]; the facts path only, so not
    /// lazyview's hot path.
    pub fn retry(&mut self, k: &Key, f: Fact, pending: bool) {
        if !pending {
            self.note(k, f.op, f.cascaded, true);
        } else {
            if f.op == Op::Insert {
                self.first_insert.insert(k.clone());
            }
            if f.cascaded {
                self.cascaded.insert(k.clone());
            }
        }
    }

    pub fn bytes(&self) -> usize {
        self.first_insert.bytes() + self.last_delete.bytes() + self.cascaded.bytes()
    }
}

/// A chunk taken from the generation in flight.
#[derive(Debug)]
pub struct Taken<P, U> {
    /// The spaces with ids in the chunk, in space order.
    pub ids: Vec<(SpaceId, IdSet)>,
    pub items: Vec<Item<U>>,
    /// The merged facts of the taken ids, one per (space, id) of `ids`; `None`: the target's
    /// facts flag is off (decision 3, off for lazyview).
    pub facts: Option<Vec<(SpaceId, Key, Fact)>>,
    /// The replay position of the generation's oldest release (lazyview pins lagging targets there).
    pub origin: P,
    /// The generation's newest release: the caller fences on it.
    pub high: P,
}

#[derive(Debug)]
struct Generation<P, U> {
    sets: Vec<IdSet>,
    facts: Option<Vec<Facts>>,
    items: Vec<Item<U>>,
    origin: P,
    high: P,
    /// Chunks taken and not completed yet.
    out: u32,
    /// [`IdSet::bytes`] of `sets`, kept as chunks are taken.
    bytes: usize,
}

/// One target's buffer.
#[derive(Debug)]
pub struct Buffer<P, U> {
    pending: Vec<IdSet>,
    /// [`IdSet::bytes`] of `pending`, kept as ids come and go: [`Buffer::bytes`] is asked once per
    /// read-loop item (the core's byte bound), so it must not walk every pending tuple.
    pending_bytes: usize,
    facts: Option<Vec<Facts>>,
    items: HashSet<Item<U>, foldhash::fast::RandomState>,
    origin: Option<P>,
    high: Option<P>,
    flight: Option<Generation<P, U>>,
}

impl<P: Ord + Clone, U: Hash + Eq + Clone> Buffer<P, U> {
    /// An empty buffer of `spaces` key spaces; `facts`: keep the merged facts per id (keymap §4.1).
    pub fn new(spaces: usize, facts: bool) -> Self {
        Self {
            pending: vec![IdSet::default(); spaces],
            pending_bytes: 0,
            facts: facts.then(|| vec![Facts::default(); spaces]),
            items: HashSet::default(),
            origin: None,
            high: None,
            flight: None,
        }
    }

    /// Marks integer id `v` of space `s`; `origin`: the replay position of the transaction that
    /// marked it. `true`: the id was not pending.
    ///
    /// cost: the id moves into its set, nothing of it is cloned here; the `P` clone is once per
    /// pending window, not per event, because `origin` is carried only while the buffer has none
    /// (`begin` takes it). The same one clone per window in [`Buffer::mark_tuple`],
    /// [`Buffer::mark`] and [`Buffer::item`].
    pub fn mark_int(&mut self, s: SpaceId, v: u64, origin: &P) -> bool {
        let r = self.pending[s.index()].insert_int(v);
        self.pending_bytes += 16 * usize::from(r);
        if self.origin.is_none() {
            self.origin = Some(origin.clone());
        }
        r
    }

    pub fn mark_tuple(&mut self, s: SpaceId, t: Tuple, origin: &P) -> bool {
        let b = tuple_bytes(&t);
        let r = self.pending[s.index()].insert_tuple(t);
        self.pending_bytes += b * usize::from(r);
        if self.origin.is_none() {
            // cost: one `P` per pending window, as in `mark_int`.
            self.origin = Some(origin.clone());
        }
        r
    }

    pub fn mark(&mut self, s: SpaceId, k: Key, origin: &P) -> bool {
        let b = key_bytes(&k);
        let r = self.pending[s.index()].insert(k);
        self.pending_bytes += b * usize::from(r);
        if self.origin.is_none() {
            // cost: one `P` per pending window, as in `mark_int`.
            self.origin = Some(origin.clone());
        }
        r
    }

    /// One action `op` on id `k` of space `s` in the pending window; `new`: `k` was not pending
    /// before it. No-op when the target's facts flag is off.
    pub fn note(&mut self, s: SpaceId, k: &Key, op: Op, cascaded: bool, new: bool) {
        if let Some(f) = self.facts.as_mut() {
            f[s.index()].note(k, op, cascaded, new);
        }
    }

    /// A deferred item; `true`: it was not pending.
    pub fn item(&mut self, i: Item<U>, origin: &P) -> bool {
        let r = self.items.insert(i);
        if self.origin.is_none() {
            // cost: one `P` per pending window, as in `mark_int`.
            self.origin = Some(origin.clone());
        }
        r
    }

    /// Lowers the pending origin to `origin` (retried ids, released XA transactions).
    pub fn pin(&mut self, origin: &P) {
        if self.origin.as_ref().is_none_or(|e| origin < e) {
            // cost: a `P` per call that really lowers the origin, so once per retried id whose
            // older origin is the new low water, not per event.
            self.origin = Some(origin.clone());
        }
    }

    /// A transaction that marked ids here ended at `end` (the newest release).
    pub fn released(&mut self, end: &P) {
        match &mut self.high {
            // cost: `clone_from`, which reuses the held `P`'s buffers where `P` implements it
            // (lazyview's `binlog::Position` does): a touched target's later boundaries in the same
            // window allocate nothing.
            Some(h) if end > h => h.clone_from(end),
            Some(_) => {}
            // the first release of a window: one `P`
            None => self.high = Some(end.clone()),
        }
    }

    /// Moves everything pending into a new generation (O(1)). `false`: one is in flight, or
    /// nothing is pending.
    pub fn begin(&mut self) -> bool {
        if self.flight.is_some() || self.pending_len() == 0 {
            return false;
        }
        let n = self.pending.len();
        let origin = self.origin.take().expect("pending ids carry their origin");
        // cost: one `P` per generation, and only for a window that never saw a release.
        let high = self.high.take().unwrap_or_else(|| origin.clone());
        self.flight = Some(Generation {
            sets: std::mem::replace(&mut self.pending, vec![IdSet::default(); n]),
            facts: self
                .facts
                .as_mut()
                .map(|f| std::mem::replace(f, vec![Facts::default(); n])),
            items: self.items.drain().collect(),
            origin,
            high,
            out: 0,
            bytes: std::mem::take(&mut self.pending_bytes),
        });
        true
    }

    /// At most `ids` ids (spaces in order, integers ascending first) and `items` items of the
    /// generation. `None`: no generation, or nothing left in it.
    pub fn take(&mut self, ids: usize, items: usize) -> Option<Taken<P, U>> {
        let g = self.flight.as_mut()?;
        let mut out: Vec<(SpaceId, IdSet)> = Vec::new();
        let mut left = ids;
        for s in 0..g.sets.len() {
            if left == 0 {
                break;
            }
            let set = g.sets[s].take(left);
            g.bytes -= set.bytes();
            let k = set.len();
            if !set.is_empty() {
                out.push((SpaceId(s as u16), set));
                left -= k;
            }
        }
        let k = items.min(g.items.len());
        let taken_items: Vec<Item<U>> = g.items.drain(..k).collect();
        if out.is_empty() && taken_items.is_empty() {
            return None;
        }
        let facts = match g.facts.as_mut() {
            Some(gf) => {
                let mut v = Vec::new();
                for (s, set) in out.iter() {
                    for key in set.to_keys() {
                        let f = gf[s.index()].take(&key);
                        v.push((*s, key, f));
                    }
                }
                Some(v)
            }
            None => None,
        };
        g.out += 1;
        Some(Taken {
            ids: out,
            items: taken_items,
            facts,
            origin: g.origin.clone(),
            high: g.high.clone(),
        })
    }

    /// A taken chunk completed: `retry` ids and `items` go back to pending with the generation's
    /// origin. The generation ends once nothing is left in it and every chunk completed.
    pub fn done(&mut self, retry: Vec<(SpaceId, IdSet)>, items: Vec<Item<U>>) {
        let origin = self
            .flight
            .as_ref()
            .expect("done follows a take")
            .origin
            .clone();
        let mut back = false;
        for (s, set) in retry {
            if !set.is_empty() {
                self.pending[s.index()].extend(set);
                back = true;
            }
        }
        if back {
            // A retried id may be pending again already (the union is smaller than the two sets):
            // count the sets afresh. Once per failed chunk, never per event.
            self.pending_bytes = self.pending.iter().map(IdSet::bytes).sum();
        }
        if !items.is_empty() {
            back = true;
        }
        for i in items {
            self.items.insert(i);
        }
        if back {
            self.pin(&origin);
        }
        let ends = {
            let g = self.flight.as_mut().unwrap();
            g.out -= 1;
            g.out == 0 && g.sets.iter().all(|s| s.is_empty()) && g.items.is_empty()
        };
        if ends {
            self.flight = None;
        }
    }

    /// Facts of retried ids going back with them; call this **before** [`Buffer::done`] puts the
    /// same ids back (else every id looks pending). A fact of an id marked again meanwhile keeps
    /// its newer last action; its older first action is the fact's.
    pub fn retry_facts(&mut self, back: Vec<(SpaceId, Key, Fact)>) {
        if let Some(f) = self.facts.as_mut() {
            for (s, k, fact) in back {
                let pending = self.pending[s.index()].contains(&k);
                f[s.index()].retry(&k, fact, pending);
            }
        }
    }

    /// The oldest replay position this buffer pins.
    pub fn pinned(&self) -> Option<&P> {
        match (&self.flight, &self.origin) {
            (Some(g), Some(o)) => {
                if o <= &g.origin {
                    Some(o)
                } else {
                    Some(&g.origin)
                }
            }
            (Some(g), None) => Some(&g.origin),
            (None, o) => o.as_ref(),
        }
    }

    /// Ids and items pending (not in the generation).
    pub fn pending_len(&self) -> usize {
        self.pending.iter().map(|s| s.len()).sum::<usize>() + self.items.len()
    }

    /// Ids and items left in the generation (not taken yet).
    pub fn flight_len(&self) -> usize {
        match &self.flight {
            Some(g) => g.sets.iter().map(|s| s.len()).sum::<usize>() + g.items.len(),
            None => 0,
        }
    }

    pub fn in_flight(&self) -> bool {
        self.flight.is_some()
    }

    /// Estimated heap bytes of every id and item held (64 per item). O(1): the id bytes are kept
    /// as ids come and go (checked against a full count in debug builds).
    pub fn bytes(&self) -> usize {
        debug_assert_eq!(
            self.pending_bytes,
            self.pending.iter().map(IdSet::walk_bytes).sum::<usize>()
        );
        let mut b = self.pending_bytes + self.items.len() * 64;
        if let Some(g) = &self.flight {
            debug_assert_eq!(g.bytes, g.sets.iter().map(IdSet::walk_bytes).sum::<usize>());
            b += g.bytes + g.items.len() * 64;
        }
        b
    }

    /// Everything held (pending and the generation's rest), per space, and the items. For a target
    /// being removed: the buffer is empty afterwards; `done` must not follow.
    pub fn drain(&mut self) -> (Vec<IdSet>, Vec<Item<U>>) {
        let n = self.pending.len();
        let mut items: Vec<Item<U>> = self.items.drain().collect();
        if let Some(g) = self.flight.take() {
            for (s, set) in self.pending.iter_mut().zip(g.sets) {
                s.extend(set);
            }
            items.extend(g.items);
        }
        let sets = std::mem::take(&mut self.pending);
        let facts = self.facts.is_some();
        *self = Self::new(n, facts);
        (sets, items)
    }
}

#[cfg(test)]
mod tests {
    use super::super::{HopId, NoItem};

    use super::*;

    #[test]
    fn marks_dedup_and_pin_the_first_origin() {
        let s = SpaceId::FULL;
        let mut b = Buffer::<u64, NoItem>::new(1, false);
        assert!(b.mark_int(s, 5, &10));
        assert!(!b.mark_int(s, 5, &11));
        assert!(b.mark_int(s, 7, &12));
        assert_eq!(b.pinned(), Some(&10));
    }

    #[test]
    fn begin_swaps_and_new_marks_wait() {
        let s = SpaceId::FULL;
        let mut b = Buffer::<u64, NoItem>::new(1, false);
        for v in 1..=3u64 {
            assert!(b.mark_int(s, v, &10));
        }
        assert!(b.begin());
        assert!(b.mark_int(s, 4, &20));
        assert_eq!(b.flight_len(), 3);
        assert_eq!(b.pending_len(), 1);
        assert!(!b.begin());
    }

    /// `bytes` is kept as ids come and go (O(1) per call, asked once per read-loop item): it equals
    /// a full count after new and repeated marks, a generation, ids marked meanwhile, a taken chunk
    /// retried while one of its ids is pending again (the union is smaller than the two sets), and
    /// a drain.
    #[test]
    fn bytes_is_kept_through_marks_takes_retries_and_drain() {
        fn full(b: &Buffer<u64, NoItem>) -> usize {
            let flight = b
                .flight
                .as_ref()
                .map_or(0, |g| g.sets.iter().map(IdSet::bytes).sum());
            b.pending.iter().map(IdSet::bytes).sum::<usize>() + flight
        }
        let s = SpaceId::FULL;
        let mut b = Buffer::<u64, NoItem>::new(1, false);
        for v in 1..=3u64 {
            assert!(b.mark_int(s, v, &1));
        }
        assert!(!b.mark_int(s, 2, &1));
        assert!(b.mark_tuple(s, Box::new([Datum::Int(-5)]), &1));
        let pair: Tuple = Box::new([Datum::UInt(1), Datum::Int(2)]);
        assert!(b.mark_tuple(s, pair.clone(), &1));
        assert!(!b.mark(s, Key::Tuple(pair), &1));
        assert!(b.mark(s, Key::Tuple(Box::new([Datum::UInt(2), Datum::Int(2)])), &1));
        // four integers at 16, two 2-part tuples at 32 + 40 per part
        assert_eq!(b.bytes(), 4 * 16 + 2 * (32 + 80));
        assert_eq!(b.bytes(), full(&b));
        assert!(b.begin());
        assert!(b.mark_int(s, 9, &2));
        assert_eq!(b.bytes(), full(&b));
        let c = b.take(2, 0).expect("a chunk");
        assert_eq!(b.bytes(), full(&b));
        let again = c.ids[0].1.to_keys()[0].clone();
        assert!(b.mark(s, again, &3));
        b.done(c.ids, vec![]);
        assert_eq!(b.bytes(), full(&b));
        b.drain();
        assert_eq!(b.bytes(), 0);
    }

    #[test]
    fn take_is_bounded_ascending_and_complete() {
        let s = SpaceId::FULL;
        let mut b = Buffer::<u64, NoItem>::new(1, false);
        for v in 0..10_000u64 {
            assert!(b.mark_int(s, v, &1));
        }
        for t in 0..50u64 {
            assert!(b.mark_tuple(s, Box::new([Datum::UInt(t)]), &1));
        }
        assert!(b.begin());
        let mut ints: Vec<u64> = Vec::new();
        let mut tuples = 0;
        let mut prev: Option<u64> = None;
        let mut saw_tuples = false;
        let mut chunks = 0;
        while let Some(taken) = b.take(1000, 0) {
            let keys = taken.ids[0].1.to_keys();
            assert!(keys.len() <= 1000, "a chunk holds at most 1000 ids");
            if keys.first().is_none_or(|k| matches!(k, Key::Tuple(_))) {
                saw_tuples = true;
                tuples += keys.len();
            } else {
                assert!(!saw_tuples, "the tuples come after the integers");
                for k in keys {
                    let v = match k {
                        Key::Int(v) => v,
                        Key::Tuple(_) => panic!("a chunk mixes kinds"),
                    };
                    assert!(prev.is_none_or(|p| p < v), "integers ascend");
                    prev = Some(v);
                    ints.push(v);
                }
            }
            chunks += 1;
        }
        assert_eq!(chunks, 11);
        assert_eq!(tuples, 50);
        assert_eq!(
            ints,
            (0..10_000u64).collect::<Vec<u64>>(),
            "disjoint, complete"
        );
    }

    #[test]
    fn retry_keeps_the_generation_origin() {
        let s = SpaceId::FULL;
        let mut b = Buffer::<u64, NoItem>::new(1, false);
        assert!(b.mark_int(s, 1, &10));
        assert!(b.begin());
        let c1 = b.take(100, 0).unwrap();
        assert!(b.mark_int(s, 2, &30));
        b.done(c1.ids, vec![]);
        assert_eq!(
            b.pinned(),
            Some(&10),
            "the retry keeps the generation origin"
        );
        assert!(b.begin());
        let c2 = b.take(100, 0).unwrap();
        assert_eq!(c2.origin, 10, "the retried ids fire with the older origin");
        b.done(vec![], vec![]);
        assert!(b.mark_int(s, 3, &30));
        assert_eq!(b.pinned(), Some(&30));
        assert!(b.begin());
        let c3 = b.take(100, 0).unwrap();
        assert_eq!(c3.origin, 30);
        b.done(vec![], vec![]);
        assert_eq!(b.pinned(), None, "nothing pins once everything completed");
        assert!(!b.in_flight());
    }

    #[test]
    fn generation_unpins_after_every_chunk() {
        let s = SpaceId::FULL;
        let mut b = Buffer::<u64, NoItem>::new(1, false);
        for v in 1..=4u64 {
            assert!(b.mark_int(s, v, &7));
        }
        assert!(b.begin());
        let c1 = b.take(2, 0).unwrap();
        let c2 = b.take(2, 0).unwrap();
        assert_eq!(c1.origin, 7);
        assert_eq!(c2.origin, 7);
        b.done(vec![], vec![]);
        assert_eq!(
            b.pinned(),
            Some(&7),
            "the origin holds until every chunk completed"
        );
        b.done(vec![], vec![]);
        assert!(!b.in_flight());
        assert_eq!(b.pinned(), None);
    }

    #[test]
    fn items_dedup_and_take_bounded() {
        let mut b = Buffer::<u64, NoItem>::new(1, false);
        let first = Item::<NoItem>::Hop {
            hop: HopId(0),
            link: Box::new([Datum::Int(0)]),
        };
        assert!(b.item(first.clone(), &10));
        assert!(!b.item(first, &10));
        for i in 1..25u32 {
            let hop = Item::<NoItem>::Hop {
                hop: HopId(i),
                link: Box::new([Datum::Int(i as i64)]),
            };
            assert!(b.item(hop, &10));
        }
        assert_eq!(b.pending_len(), 25, "the duplicate hop counted once");
        assert!(b.begin());
        let mut chunks = 0;
        while let Some(taken) = b.take(0, 10) {
            assert!(taken.ids.is_empty());
            assert_eq!(taken.items.len(), 10.min(25 - chunks * 10));
            chunks += 1;
        }
        assert_eq!(chunks, 3, "25 items at 10 at a time give 3 chunks");
    }

    #[test]
    fn int_tuples_go_to_ints() {
        let mut set = IdSet::default();
        assert!(set.insert_tuple(Box::new([Datum::Int(3)])));
        assert!(set.contains(&Key::Int(intset::from_i64(3))));
        assert!(set.contains(&Key::Tuple(Box::new([Datum::Int(3)]))));
        assert!(set.remove(&Key::Int(intset::from_i64(3))));
        assert!(set.is_empty());
    }

    #[test]
    fn drain_returns_everything() {
        let s = SpaceId::FULL;
        let mut b = Buffer::<u64, NoItem>::new(1, false);
        for v in 1..=5u64 {
            assert!(b.mark_int(s, v, &10));
        }
        assert!(b.begin());
        let c = b.take(3, 0).unwrap();
        assert_eq!(c.ids[0].1.len(), 3);
        assert!(b.mark_int(s, 9, &20));
        let (sets, items) = b.drain();
        assert_eq!(sets.len(), 1);
        assert_eq!(
            sets[0].to_keys(),
            vec![Key::Int(4), Key::Int(5), Key::Int(9)]
        );
        assert!(items.is_empty());
        assert_eq!(b.pinned(), None, "the drained buffer pins nothing");
        assert!(!b.in_flight());
        assert_eq!(b.pending_len(), 0);
    }

    /// The merged fact of one id (7): actions in binlog order, `new` = the id was not pending
    /// before the action (the merge table of keymap §4.1).
    fn merge_of(actions: &[(Op, bool)]) -> Fact {
        let s = SpaceId::FULL;
        let mut b = Buffer::<u64, NoItem>::new(1, true);
        for (op, cascaded) in actions {
            let new = b.mark_int(s, 7, &10);
            b.note(s, &Key::Int(7), *op, *cascaded, new);
        }
        assert!(b.begin());
        let t = b.take(100, 0).unwrap();
        t.facts.unwrap()[0].2
    }

    #[test]
    fn facts_insert_then_updates_merge_to_insert() {
        assert_eq!(
            merge_of(&[
                (Op::Insert, false),
                (Op::Update, false),
                (Op::Update, false)
            ]),
            Fact {
                op: Op::Insert,
                cascaded: false,
            }
        );
    }

    #[test]
    fn facts_updates_only_merge_to_update() {
        assert_eq!(
            merge_of(&[(Op::Update, false), (Op::Update, false)]),
            Fact {
                op: Op::Update,
                cascaded: false,
            }
        );
    }

    #[test]
    fn facts_delete_then_insert_merges_to_update() {
        assert_eq!(
            merge_of(&[(Op::Delete, false), (Op::Insert, false)]),
            Fact {
                op: Op::Update,
                cascaded: false,
            }
        );
    }

    #[test]
    fn facts_insert_then_delete_merges_to_delete() {
        assert_eq!(
            merge_of(&[(Op::Insert, false), (Op::Delete, false)]),
            Fact {
                op: Op::Delete,
                cascaded: false,
            }
        );
    }

    #[test]
    fn facts_cascaded_delete_reports_cascaded() {
        assert_eq!(
            merge_of(&[(Op::Delete, true)]),
            Fact {
                op: Op::Delete,
                cascaded: true,
            }
        );
    }

    #[test]
    fn facts_key_move_gives_old_delete_and_new_insert() {
        let s = SpaceId::FULL;
        let mut b = Buffer::<u64, NoItem>::new(1, true);
        let (a, n) = (Key::Int(1), Key::Int(2));
        assert!(b.mark_int(s, 1, &10));
        b.note(s, &a, Op::Delete, false, true);
        assert!(b.mark_int(s, 2, &11));
        b.note(s, &n, Op::Insert, false, true);
        assert!(b.begin());
        let t = b.take(100, 0).unwrap();
        assert_eq!(
            t.facts.unwrap(),
            vec![
                (
                    s,
                    a.clone(),
                    Fact {
                        op: Op::Delete,
                        cascaded: false,
                    }
                ),
                (
                    s,
                    n.clone(),
                    Fact {
                        op: Op::Insert,
                        cascaded: false,
                    }
                ),
            ]
        );
    }

    #[test]
    fn facts_delete_and_reinsert_in_one_window_merge_to_update() {
        assert_eq!(
            merge_of(&[
                (Op::Delete, false),
                (Op::Insert, false),
                (Op::Insert, false)
            ]),
            Fact {
                op: Op::Update,
                cascaded: false,
            }
        );
    }

    #[test]
    fn retry_facts_of_an_insert_keeps_insert_when_marked_again() {
        let s = SpaceId::FULL;
        let mut b = Buffer::<u64, NoItem>::new(1, true);
        assert!(b.mark_int(s, 7, &10));
        b.note(s, &Key::Int(7), Op::Insert, false, true);
        assert!(b.begin());
        let c = b.take(100, 0).unwrap();
        let taken_facts = c.facts.unwrap();
        assert_eq!(
            taken_facts[0].2,
            Fact {
                op: Op::Insert,
                cascaded: false,
            }
        );
        // the id is updated again while the chunk is in flight; its fact goes back before `done`
        assert!(b.mark_int(s, 7, &20));
        b.note(s, &Key::Int(7), Op::Update, false, true);
        b.retry_facts(taken_facts);
        b.done(c.ids, vec![]);
        assert!(b.begin());
        let c2 = b.take(100, 0).unwrap();
        assert_eq!(
            c2.facts.unwrap()[0].2,
            Fact {
                op: Op::Insert,
                cascaded: false,
            },
            "the older first action is the retried fact's"
        );
        b.done(vec![], vec![]);
    }

    #[test]
    fn facts_off_take_carries_no_facts() {
        let s = SpaceId::FULL;
        let mut b = Buffer::<u64, NoItem>::new(1, false);
        assert!(b.mark_int(s, 7, &10));
        b.note(s, &Key::Int(7), Op::Insert, false, true);
        assert!(b.begin());
        let c = b.take(100, 0).unwrap();
        assert!(c.facts.is_none(), "facts off: nothing below the flag runs");
    }
}
