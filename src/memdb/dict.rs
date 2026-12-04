//! A byte-keyed map with dense storage: entries live in pages of a fixed
//! size, and a SwissTable of positions finds them. Dense storage is what
//! Redis needs from a dictionary beyond lookup — a random entry in O(1), for
//! `RANDOMKEY`, `SRANDMEMBER` and eviction sampling — and removing by moving
//! the last entry into the hole keeps it dense.
//!
//! Three choices keep an entry small, since every key of a database is one:
//!
//! - **Pages, not one `Vec`.** Entries fill pages of [`PAGE`]; only the last
//!   one grows, by doubling. A `Vec` of every entry spent up to half its
//!   capacity on room it had doubled into (31% at 100,000 keys), and copied
//!   the whole keyspace each time it grew; the slack is now at most part of
//!   one page, and growth copies at most one.
//! - **No stored hash.** The index re-hashes a key when it needs one — on a
//!   resize and a removal — rather than every entry carrying eight bytes of
//!   it. hashbrown keeps seven bits of each hash in its control bytes, which
//!   is what filters a probe.
//! - **Short keys inline.** A key of up to [`INLINE`] bytes lives in the
//!   entry ([`Key`]); a longer one in an allocation of exactly its length.
#![forbid(unsafe_code)]

use allocator_api2::alloc::Allocator;
use allocator_api2::boxed::Box;
use allocator_api2::vec::Vec;
use hashbrown::HashTable;

/// Entries per page.
pub const PAGE: usize = 1024;

/// The first room a page is given; it doubles from there to [`PAGE`].
const FIRST: usize = 16;

/// The longest key kept inside its entry.
pub const INLINE: usize = 22;

/// The SipHash key every table in one server shares: drawn once per
/// postmaster, so a client cannot aim keys at one bucket, and the same in
/// every worker, so a table built by one is readable by all.
#[derive(Clone, Copy, Debug)]
pub struct Seed(pub u64, pub u64);

impl Seed {
    pub fn hash(self, bytes: &[u8]) -> u64 {
        use std::hash::Hasher;
        let mut h = siphasher::sip::SipHasher::new_with_keys(self.0, self.1);
        h.write(bytes);
        h.finish()
    }
}

/// A byte string a collection owns: up to [`INLINE`] bytes held in place,
/// longer ones in an allocation of exactly their length. 24 bytes either way,
/// the size of the `Vec` header it replaces, which then also needed an
/// allocation for the shortest key.
pub enum Key<A: Allocator> {
    Inline { len: u8, buf: [u8; INLINE] },
    Heap(Box<[u8], A>),
}

impl<A: Allocator> Key<A> {
    pub fn new_in(s: &[u8], alloc: A) -> Self {
        if s.len() <= INLINE {
            let mut buf = [0; INLINE];
            buf[..s.len()].copy_from_slice(s);
            Key::Inline {
                len: s.len() as u8,
                buf,
            }
        } else {
            let mut v = Vec::with_capacity_in(s.len(), alloc);
            v.extend_from_slice(s);
            Key::Heap(v.into_boxed_slice())
        }
    }

    pub fn as_slice(&self) -> &[u8] {
        match self {
            Key::Inline { len, buf } => &buf[..*len as usize],
            Key::Heap(b) => b,
        }
    }
}

impl<A: Allocator> std::ops::Deref for Key<A> {
    type Target = [u8];

    fn deref(&self) -> &[u8] {
        self.as_slice()
    }
}

struct Slot<V, A: Allocator> {
    key: Key<A>,
    value: V,
}

type Page<V, A> = Vec<Slot<V, A>, A>;

pub struct Dict<V, A: Allocator + Clone> {
    index: HashTable<u32, A>,
    /// Every page but the last is full, and the last is not empty: a
    /// position `i` is entry `i % PAGE` of page `i / PAGE`.
    pages: Vec<Page<V, A>, A>,
    seed: Seed,
}

impl<V, A: Allocator + Clone> Dict<V, A> {
    pub fn new_in(seed: Seed, alloc: A) -> Self {
        Dict {
            index: HashTable::new_in(alloc.clone()),
            pages: Vec::new_in(alloc),
            seed,
        }
    }

    pub fn alloc(&self) -> A {
        self.pages.allocator().clone()
    }

    pub fn len(&self) -> usize {
        match self.pages.last() {
            Some(last) => (self.pages.len() - 1) * PAGE + last.len(),
            None => 0,
        }
    }

    pub fn is_empty(&self) -> bool {
        self.pages.is_empty()
    }

    fn slot(&self, i: usize) -> &Slot<V, A> {
        &self.pages[i / PAGE][i % PAGE]
    }

    fn slot_mut(&mut self, i: usize) -> &mut Slot<V, A> {
        &mut self.pages[i / PAGE][i % PAGE]
    }

    /// Before adding an entry: when the last page is at capacity and doubling
    /// it would take more than `room` bytes, grow it by a quarter of the room
    /// instead, at least 16 entries and at most an eighth. Redis likewise
    /// declines to grow a dictionary past `maxmemory` (`dictExpandAllowed`):
    /// a doubling that eviction cannot take back would leave the arena over
    /// the limit with nothing left to evict, and growth that filled the room
    /// would make the next write evict where Redis's would not. A page grows
    /// to [`PAGE`] at most, so this is a page's worth at most.
    pub fn grow_within(&mut self, room: Option<usize>) {
        let Some(last) = self.pages.last_mut() else {
            return;
        };
        let cap = last.capacity();
        if last.len() < cap || cap >= PAGE {
            return;
        }
        let per = std::mem::size_of::<Slot<V, A>>() + std::mem::size_of::<u32>();
        if let Some(room) = room.filter(|&r| cap * per > r) {
            let step = (room / per / 4).clamp(16, (cap / 8).max(16));
            last.reserve_exact(step.min(PAGE - cap));
        }
    }

    pub fn position(&self, key: &[u8]) -> Option<usize> {
        let hash = self.seed.hash(key);
        self.index
            .find(hash, |&i| self.slot(i as usize).key.as_slice() == key)
            .map(|&i| i as usize)
    }

    pub fn get(&self, key: &[u8]) -> Option<&V> {
        self.position(key).map(|i| &self.slot(i).value)
    }

    pub fn get_mut(&mut self, key: &[u8]) -> Option<&mut V> {
        self.position(key).map(|i| &mut self.slot_mut(i).value)
    }

    pub fn contains(&self, key: &[u8]) -> bool {
        self.position(key).is_some()
    }

    /// The value at `key`, inserting `make()` first when there is none; and
    /// whether it was inserted.
    pub fn get_or_insert_with(&mut self, key: &[u8], make: impl FnOnce() -> V) -> (&mut V, bool) {
        if let Some(i) = self.position(key) {
            return (&mut self.slot_mut(i).value, false);
        }
        let i = self.push(key, make());
        (&mut self.slot_mut(i).value, true)
    }

    /// Set `key` to `value`; the value it replaced.
    pub fn insert(&mut self, key: &[u8], value: V) -> Option<V> {
        if let Some(i) = self.position(key) {
            return Some(std::mem::replace(&mut self.slot_mut(i).value, value));
        }
        self.push(key, value);
        None
    }

    /// Append an entry known to be absent; its position.
    fn push(&mut self, key: &[u8], value: V) -> usize {
        let key = Key::new_in(key, self.alloc());
        self.push_slot(Slot { key, value })
    }

    /// Append a slot, starting a page when the last is full; its position.
    fn push_slot(&mut self, slot: Slot<V, A>) -> usize {
        let i = self.len();
        let alloc = self.alloc();
        match self.pages.last_mut() {
            Some(last) if last.len() < PAGE => {
                // Doubling, but never past a page.
                let cap = last.capacity();
                if last.len() == cap {
                    last.reserve_exact(cap.max(FIRST).min(PAGE - cap));
                }
                last.push(slot);
            }
            _ => {
                let mut page = Vec::with_capacity_in(FIRST, alloc);
                page.push(slot);
                self.pages.push(page);
            }
        }
        let hash = self.seed.hash(&self.slot(i).key);
        let (pages, seed) = (&self.pages, self.seed);
        self.index.insert_unique(hash, i as u32, |&j| {
            seed.hash(&pages[j as usize / PAGE][j as usize % PAGE].key)
        });
        i
    }

    /// Take the last slot off its page, dropping the page if that empties it.
    fn pop_slot(&mut self) -> Option<Slot<V, A>> {
        let last = self.pages.last_mut()?;
        let s = last.pop();
        if last.is_empty() {
            self.pages.pop();
        }
        s
    }

    pub fn remove(&mut self, key: &[u8]) -> Option<V> {
        self.remove_entry(key).map(|(_, v)| v)
    }

    pub fn remove_entry(&mut self, key: &[u8]) -> Option<(Key<A>, V)> {
        let i = self.position(key)?;
        Some(self.remove_at(i))
    }

    /// Remove the entry at position `i`, moving the last one into its place.
    pub fn remove_at(&mut self, i: usize) -> (Key<A>, V) {
        let hash = self.seed.hash(&self.slot(i).key);
        if let Ok(e) = self.index.find_entry(hash, |&j| j as usize == i) {
            e.remove();
        }
        let last = self.len() - 1;
        if i != last {
            let moved = self.seed.hash(&self.slot(last).key);
            if let Some(p) = self.index.find_mut(moved, |&j| j as usize == last) {
                *p = i as u32;
            }
        }
        let tail = self
            .pop_slot()
            .expect("a dictionary with entries has a last one");
        let s = if i == last {
            tail
        } else {
            std::mem::replace(self.slot_mut(i), tail)
        };
        self.shrink_if_sparse();
        (s.key, s.value)
    }

    /// Redis's `htNeedsResize`: an index less than a tenth full gives back
    /// what it does not use, as `tryResizeHashTables` shrinks it, and so does
    /// the last page. Entries keep their positions, so a `SCAN` cursor holds
    /// across it.
    fn shrink_if_sparse(&mut self) {
        const MIN: usize = 64;
        let len = self.len();
        if self.index.capacity() > MIN && len * 10 < self.index.capacity() {
            let (pages, seed) = (&self.pages, self.seed);
            self.index.shrink_to((len * 2).max(MIN), |&j| {
                seed.hash(&pages[j as usize / PAGE][j as usize % PAGE].key)
            });
        }
        if let Some(last) = self.pages.last_mut()
            && last.capacity() > MIN
            && last.len() * 4 < last.capacity()
        {
            let want = (last.len() * 2).max(FIRST);
            last.shrink_to(want);
        }
    }

    /// Every slot, in order, the dictionary left empty: for the rare
    /// operations that reorder it, which then put the slots back.
    fn take_all(&mut self) -> std::vec::Vec<Slot<V, A>> {
        let empty = Vec::new_in(self.alloc());
        let pages = std::mem::replace(&mut self.pages, empty);
        self.index.clear();
        pages.into_iter().flatten().collect()
    }

    /// Remove `key` keeping the order of the rest, as a listpack deletes:
    /// every later entry moves down one. O(n); a collection that keeps its
    /// order this way is packed (`pack.rs`) rather than a dictionary at the
    /// sizes Redis keeps a listpack, so this is a rare path. An entry only
    /// moves to a lower position, which is what [`Dict::scan`] relies on.
    pub fn remove_ordered(&mut self, key: &[u8]) -> Option<V> {
        let i = self.position(key)?;
        Some(self.remove_at_ordered(i).1)
    }

    /// [`Dict::remove_ordered`] by position.
    pub fn remove_at_ordered(&mut self, i: usize) -> (Key<A>, V) {
        let mut all = self.take_all();
        let s = all.remove(i);
        for slot in all {
            self.push_slot(slot);
        }
        (s.key, s.value)
    }

    /// Put the entries in the order `key` sorts them, as an intset is when
    /// it becomes a listpack. Entries can move up, so a `SCAN` cursor taken
    /// before can miss some; the collections this reorders are scanned in
    /// one call, which takes no cursor.
    pub fn sort_by_cached_key<K: Ord>(&mut self, mut key: impl FnMut(&[u8], &V) -> K) {
        let mut all = self.take_all();
        all.sort_by_cached_key(|s| key(&s.key, &s.value));
        for slot in all {
            self.push_slot(slot);
        }
    }

    pub fn at(&self, i: usize) -> Option<(&[u8], &V)> {
        (i < self.len()).then(|| {
            let s = self.slot(i);
            (s.key.as_slice(), &s.value)
        })
    }

    pub fn value_at_mut(&mut self, i: usize) -> Option<&mut V> {
        (i < self.len()).then(|| &mut self.slot_mut(i).value)
    }

    pub fn iter(&self) -> impl Iterator<Item = (&[u8], &V)> {
        self.pages
            .iter()
            .flat_map(|p| p.iter())
            .map(|s| (s.key.as_slice(), &s.value))
    }

    pub fn keys(&self) -> impl Iterator<Item = &[u8]> {
        self.iter().map(|(k, _)| k)
    }

    pub fn values(&self) -> impl Iterator<Item = &V> {
        self.iter().map(|(_, v)| v)
    }

    /// Empty, giving the memory back, as Redis's `emptyDb` frees its tables.
    pub fn clear(&mut self) {
        let alloc = self.alloc();
        self.index = HashTable::new_in(alloc.clone());
        self.pages = Vec::new_in(alloc);
    }

    /// One step of a `SCAN`-style cursor: visit up to `count` entries and
    /// return the cursor to continue from, 0 when the iteration is done.
    ///
    /// The cursor is a position, and positions are visited from the top
    /// down. An insert appends at the end and a removal moves the last entry
    /// into the hole, so an entry only ever moves to a lower position. Every
    /// entry not yet visited therefore stays below the cursor however the
    /// dictionary changes between calls, which is Redis's guarantee: an entry
    /// present from the first call to the last is visited at least once. One
    /// that moves down from a position already visited is visited again.
    ///
    /// Cursor 0 starts at the top. A cursor past the end, from before
    /// removals or from another dictionary, is clamped to it. Each call costs
    /// O(`count`), and the cursor shrinks on every call, so the iteration
    /// ends.
    pub fn scan(&self, cursor: u64, count: usize, mut visit: impl FnMut(&[u8], &V)) -> u64 {
        let len = self.len();
        let hi = match cursor {
            0 => len,
            c => usize::try_from(c).unwrap_or(usize::MAX).min(len),
        };
        let lo = hi.saturating_sub(count.max(1));
        for i in (lo..hi).rev() {
            let s = self.slot(i);
            visit(&s.key, &s.value);
        }
        lo as u64
    }

    /// Keep only the entries `keep` accepts.
    #[cfg(test)]
    pub fn retain(&mut self, mut keep: impl FnMut(&[u8], &mut V) -> bool) {
        let mut i = 0;
        while i < self.len() {
            let s = self.slot_mut(i);
            if keep(&s.key, &mut s.value) {
                i += 1;
            } else {
                self.remove_at(i);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use allocator_api2::alloc::Global;

    fn dict() -> Dict<u32, Global> {
        Dict::new_in(Seed(1, 2), Global)
    }

    #[test]
    fn insert_get_remove_keep_positions_consistent() {
        let mut d = dict();
        for i in 0..1000u32 {
            assert!(d.insert(format!("k{i}").as_bytes(), i).is_none());
        }
        assert_eq!(d.insert(b"k5", 55), Some(5));
        for i in (0..1000u32).step_by(3) {
            assert!(d.remove(format!("k{i}").as_bytes()).is_some());
        }
        for i in 0..1000u32 {
            let want = if i % 3 == 0 {
                None
            } else if i == 5 {
                Some(55)
            } else {
                Some(i)
            };
            assert_eq!(d.get(format!("k{i}").as_bytes()).copied(), want, "k{i}");
        }
        assert_eq!(d.len(), 1000 - 334);
    }

    /// Across pages: every entry findable and at its position through
    /// removals that pull the last entry, on the last page, into holes on
    /// every earlier one, down to empty and up again.
    #[test]
    fn entries_stay_findable_across_pages() {
        let mut d = dict();
        let n = (3 * PAGE + 17) as u32;
        for i in 0..n {
            d.insert(&key(i), i);
        }
        assert_eq!(d.pages.len(), 4);
        assert!(d.pages[..3].iter().all(|p| p.len() == PAGE));
        let mut x: u32 = 7;
        let mut gone = std::collections::HashSet::new();
        for _ in 0..2000 {
            x ^= x << 13;
            x ^= x >> 17;
            x ^= x << 5;
            let k = x % n;
            assert_eq!(d.remove(&key(k)).is_some(), gone.insert(k), "k{k}");
        }
        for i in 0..n {
            assert_eq!(d.get(&key(i)).is_none(), gone.contains(&i), "k{i}");
        }
        for (pos, (k, v)) in d.iter().enumerate() {
            assert_eq!(d.position(k), Some(pos));
            assert_eq!(d.at(pos), Some((k, v)));
        }
        let keys: std::vec::Vec<_> = d.keys().map(<[u8]>::to_vec).collect();
        for k in &keys {
            d.remove(k);
        }
        assert!(d.is_empty() && d.pages.is_empty());
        d.insert(b"again", 1);
        assert_eq!(d.get(b"again"), Some(&1));
    }

    #[test]
    fn short_keys_are_held_in_place_and_long_ones_exactly() {
        let short = Key::new_in(&[7u8; INLINE], Global);
        assert!(matches!(short, Key::Inline { .. }));
        assert_eq!(&*short, &[7u8; INLINE][..]);
        let long = Key::new_in(&[9u8; INLINE + 1], Global);
        let Key::Heap(b) = &long else { panic!("heap") };
        assert_eq!(b.len(), INLINE + 1);
        assert_eq!(Key::new_in(b"", Global).as_slice(), b"");
        // As wide as the `Vec` header it replaces.
        assert_eq!(std::mem::size_of::<Key<Global>>(), 24);
        // An entry of a set is its key and nothing else.
        assert_eq!(std::mem::size_of::<Slot<(), Global>>(), 24);
    }

    #[test]
    fn a_page_grows_to_its_size_and_no_further() {
        let mut d = dict();
        for i in 0..PAGE as u32 {
            d.insert(&i.to_be_bytes(), i);
        }
        assert_eq!(d.pages.len(), 1);
        assert_eq!(d.pages[0].capacity(), PAGE);
        d.insert(b"next", 0);
        assert_eq!(d.pages.len(), 2);
        assert_eq!(d.pages[1].capacity(), FIRST, "a new page starts small");
    }

    #[test]
    fn growth_near_the_limit_is_an_eighth_not_a_doubling() {
        let mut d = dict();
        for i in 0..64u32 {
            d.insert(&i.to_be_bytes(), i);
        }
        let cap = d.pages[0].capacity();
        assert_eq!(d.pages[0].len(), cap);
        d.grow_within(Some(1));
        assert_eq!(d.pages[0].capacity(), cap + 16, "no room: the least step");
        // With room to spare, the page doubles as usual on the next push.
        let mut e = dict();
        for i in 0..64u32 {
            e.insert(&i.to_be_bytes(), i);
        }
        let cap = e.pages[0].capacity();
        e.grow_within(None);
        assert_eq!(e.pages[0].capacity(), cap);
    }

    #[test]
    fn retain_and_get_or_insert() {
        let mut d = dict();
        for i in 0..100u32 {
            d.insert(&i.to_be_bytes(), i);
        }
        d.retain(|_, v| *v % 2 == 0);
        assert_eq!(d.len(), 50);
        let (v, new) = d.get_or_insert_with(&3u32.to_be_bytes(), || 3);
        assert!(new);
        *v += 1;
        assert_eq!(d.get(&3u32.to_be_bytes()), Some(&4));
        assert!(!d.get_or_insert_with(&4u32.to_be_bytes(), || 0).1);
    }

    #[test]
    fn an_ordered_removal_keeps_the_rest_in_order_and_findable() {
        let mut d = dict();
        for i in 0..10u32 {
            d.insert(&key(i), i);
        }
        assert_eq!(d.remove_ordered(&key(3)), Some(3));
        assert_eq!(d.remove_ordered(&key(0)), Some(0));
        assert_eq!(d.remove_ordered(&key(42)), None);
        let order: std::vec::Vec<u32> = d.values().copied().collect();
        assert_eq!(order, [1, 2, 4, 5, 6, 7, 8, 9]);
        for i in [1, 2, 4, 9] {
            assert_eq!(d.get(&key(i)), Some(&i), "k{i}");
        }
        // Appending after an ordered removal lands at the end.
        d.insert(&key(3), 3);
        assert_eq!(d.at(d.len() - 1).map(|(_, v)| *v), Some(3));
    }

    #[test]
    fn sorting_reorders_entries_and_keeps_them_findable() {
        let mut d = dict();
        for i in [5u32, 1, 4, 2, 3] {
            d.insert(&key(i), i);
        }
        d.sort_by_cached_key(|_, v| *v);
        let order: std::vec::Vec<u32> = d.values().copied().collect();
        assert_eq!(order, [1, 2, 3, 4, 5]);
        for i in 1..=5 {
            assert_eq!(d.get(&key(i)), Some(&i));
        }
        assert_eq!(d.remove(&key(1)), Some(1));
        assert_eq!(d.get(&key(5)), Some(&5));
    }

    fn key(i: u32) -> std::vec::Vec<u8> {
        format!("k{i}").into_bytes()
    }

    /// Run a whole iteration, calling `between` after each step with the
    /// step number; every key returned, repeats included, and the number of
    /// calls.
    fn iterate(
        d: &mut Dict<u32, Global>,
        count: usize,
        mut between: impl FnMut(&mut Dict<u32, Global>, usize),
    ) -> (std::vec::Vec<std::vec::Vec<u8>>, usize) {
        let mut seen = std::vec::Vec::new();
        let mut cursor = 0;
        let mut calls = 0;
        loop {
            cursor = d.scan(cursor, count, |k, _| seen.push(k.to_vec()));
            calls += 1;
            assert!(calls < 100_000, "the iteration did not end");
            if cursor == 0 {
                return (seen, calls);
            }
            between(d, calls);
        }
    }

    #[test]
    fn a_full_scan_returns_every_entry_once_when_nothing_changes() {
        let mut d = dict();
        for i in 0..1000 {
            d.insert(&key(i), i);
        }
        let (mut seen, calls) = iterate(&mut d, 10, |_, _| {});
        assert_eq!(calls, 100, "1000 entries, 10 a call");
        seen.sort();
        let mut want: std::vec::Vec<_> = (0..1000).map(key).collect();
        want.sort();
        assert_eq!(seen, want);
    }

    #[test]
    fn entries_present_throughout_survive_removals_and_inserts_mid_scan() {
        // Many runs with different churn, so the swap-into-the-hole moves
        // land on both sides of the cursor, across pages too.
        for seed in 1..40u32 {
            let mut d = dict();
            for i in 0..2500 {
                d.insert(&key(i), i);
            }
            let mut removed = std::collections::HashSet::new();
            let mut x = seed.wrapping_mul(2654435761) | 1;
            let mut next_new = 10_000;
            let (seen, _) = iterate(&mut d, 37, |d, _| {
                for _ in 0..5 {
                    x ^= x << 13;
                    x ^= x >> 17;
                    x ^= x << 5;
                    let i = x % 2500;
                    if d.remove(&key(i)).is_some() {
                        removed.insert(i);
                    }
                    d.insert(&key(next_new), next_new);
                    next_new += 1;
                }
            });
            let seen: std::collections::HashSet<_> = seen.into_iter().collect();
            for i in (0..2500).filter(|i| !removed.contains(i)) {
                assert!(seen.contains(&key(i)), "seed {seed}: k{i} was skipped");
            }
        }
    }

    #[test]
    fn a_cursor_past_the_end_is_clamped_and_every_scan_ends() {
        let mut d = dict();
        for i in 0..20 {
            d.insert(&key(i), i);
        }
        // Past the end, and far past anything a usize holds on 32 bits.
        let mut seen = std::vec::Vec::new();
        let next = d.scan(u64::MAX, 5, |k, _| seen.push(k.to_vec()));
        assert_eq!(next, 15);
        assert_eq!(seen.len(), 5);
        // Shrinking under a cursor still ends the iteration.
        let mut cursor = d.scan(0, 3, |_, _| {});
        assert_eq!(cursor, 17);
        for i in 0..18 {
            d.remove(&key(i));
        }
        let mut seen = std::vec::Vec::new();
        cursor = d.scan(cursor, 3, |k, _| seen.push(k.to_vec()));
        assert_eq!(cursor, 0);
        seen.sort();
        assert_eq!(seen, [key(18), key(19)]);
        // An empty dictionary ends at once, and a COUNT of 0 still moves.
        assert_eq!(dict().scan(0, 10, |_, _| {}), 0);
        assert_eq!(d.scan(2, 0, |_, _| {}), 1);
    }
}
