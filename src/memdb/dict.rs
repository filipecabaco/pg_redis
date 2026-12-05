//! A byte-keyed map with dense storage: entries live in pages of a fixed
//! size, and a SwissTable of positions finds them. Dense storage is what
//! Redis needs from a dictionary beyond lookup — a random entry in O(1), for
//! `RANDOMKEY`, `SRANDMEMBER` and eviction sampling — and removing by moving
//! the last entry into the hole keeps it dense.
//!
//! Four choices keep an entry small, since every key of a database is one:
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
//! - **Short strings inline.** A key of up to [`INLINE`] bytes lives in the
//!   entry ([`Str`]).
//! - **Longer ones in their page's bytes.** A key of up to [`SPILL`] bytes is
//!   appended to a byte buffer its page owns, and the entry keeps where. An
//!   allocation of its own would cost the allocator's tag and rounding on
//!   top of it — talc takes the length plus 8 rounded up to 32, so a 40-byte
//!   key took 64 — and those bytes are what a database of `user:<uuid>` keys
//!   is mostly made of. A value that is a string ([`Held`]: a hash's) is kept
//!   the same way. Strings longer than [`SPILL`] keep their own allocation,
//!   where its overhead is a small share.
//!
//! A string removed or replaced leaves its bytes behind; a page gives them
//! back by copying its live strings into a buffer of their size once the dead
//! ones are half of it ([`Page::compact`]). A page holds at most [`PAGE`]
//! entries, so that copy is bounded however large the dictionary is, and no
//! position changes, so a `SCAN` cursor holds across it.
#![forbid(unsafe_code)]

use allocator_api2::alloc::Allocator;
use allocator_api2::boxed::Box;
use allocator_api2::vec::Vec;
use hashbrown::HashTable;

/// Entries per page.
pub const PAGE: usize = 1024;

/// The first room a page is given; it doubles from there to [`PAGE`].
const FIRST: usize = 16;

/// The longest string kept inside its entry.
pub const INLINE: usize = 22;

/// The longest string kept in its page's bytes; a longer one has an
/// allocation of its own, whose overhead (at most 40 bytes) is then under a
/// sixth of it.
pub const SPILL: usize = 256;

/// The least a page's bytes grow by, and the least dead bytes worth copying
/// the live ones away from.
const BYTES_STEP: usize = 64;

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

/// A byte string a collection owns on its own: up to [`INLINE`] bytes held
/// in place, longer ones in an allocation of exactly their length. What a
/// sorted set's ordered blocks keep; a dictionary keeps a [`Str`].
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

/// A byte string an entry of a [`Dict`] holds: in place, in its page's bytes,
/// or in an allocation of its own. 24 bytes in each case. Only its page can
/// read a [`Str::Span`], so the dictionary hands out the bytes, never this.
pub enum Str<A: Allocator> {
    Inline {
        len: u8,
        buf: [u8; INLINE],
    },
    /// `len` bytes at `off` in the page's bytes.
    Span {
        off: u32,
        len: u32,
    },
    Heap(Box<[u8], A>),
}

impl<A: Allocator> Str<A> {
    fn inline(s: &[u8]) -> Self {
        let mut buf = [0; INLINE];
        buf[..s.len()].copy_from_slice(s);
        Str::Inline {
            len: s.len() as u8,
            buf,
        }
    }

    /// Its bytes, a span read out of `bytes`, its page's.
    fn get<'a>(&'a self, bytes: &'a [u8]) -> &'a [u8] {
        match self {
            Str::Inline { len, buf } => &buf[..*len as usize],
            Str::Span { off, len } => &bytes[*off as usize..(*off + *len) as usize],
            Str::Heap(b) => b,
        }
    }

    /// The bytes it keeps in its page.
    fn spilled(&self) -> usize {
        match self {
            Str::Span { len, .. } => *len as usize,
            _ => 0,
        }
    }
}

/// What a dictionary's values say about themselves: a value that is a
/// string ([`Str`]) is kept in its entry's page as the key is, and the page
/// has to find it to move it and to compact. Every other value holds none.
pub trait Held<A: Allocator> {
    fn held(&self) -> Option<&Str<A>> {
        None
    }

    fn held_mut(&mut self) -> Option<&mut Str<A>> {
        None
    }
}

impl<A: Allocator> Held<A> for () {}
impl<A: Allocator> Held<A> for f64 {}
impl<A: Allocator> Held<A> for i64 {}
impl<A: Allocator> Held<A> for u32 {}
impl<A: Allocator> Held<A> for std::vec::Vec<u8> {}

impl<A: Allocator> Held<A> for Str<A> {
    fn held(&self) -> Option<&Str<A>> {
        Some(self)
    }

    fn held_mut(&mut self) -> Option<&mut Str<A>> {
        Some(self)
    }
}

struct Slot<V, A: Allocator> {
    key: Str<A>,
    value: V,
}

impl<V: Held<A>, A: Allocator> Slot<V, A> {
    /// The bytes its strings keep in its page.
    fn spilled(&self) -> usize {
        self.key.spilled() + self.value.held().map_or(0, Str::spilled)
    }

    /// Its strings: the key, and the value when it is one.
    fn strs(&mut self) -> impl Iterator<Item = &mut Str<A>> {
        let Slot { key, value } = self;
        std::iter::once(key).chain(value.held_mut())
    }
}

/// Up to [`PAGE`] entries, and the bytes of their strings of more than
/// [`INLINE`] bytes and up to [`SPILL`].
struct Page<V, A: Allocator> {
    slots: Vec<Slot<V, A>, A>,
    bytes: Vec<u8, A>,
    /// Bytes of `bytes` no string refers to any more.
    dead: usize,
}

impl<V: Held<A>, A: Allocator + Clone> Page<V, A> {
    fn new_in(alloc: A) -> Self {
        Page {
            slots: Vec::with_capacity_in(FIRST, alloc.clone()),
            bytes: Vec::new_in(alloc),
            dead: 0,
        }
    }

    fn alloc(&self) -> A {
        self.bytes.allocator().clone()
    }

    fn str<'a>(&'a self, s: &'a Str<A>) -> &'a [u8] {
        s.get(&self.bytes)
    }

    fn key(&self, k: usize) -> &[u8] {
        self.slots[k].key.get(&self.bytes)
    }

    /// Room in the bytes for `n` more. They grow by a quarter, at least
    /// [`BYTES_STEP`]: geometric, so appending stays amortized O(1), and a
    /// quarter rather than a doubling, so the room spare averages an eighth.
    fn reserve(&mut self, n: usize) {
        let (len, cap) = (self.bytes.len(), self.bytes.capacity());
        if len + n > cap {
            let want = (cap + (cap / 4).max(BYTES_STEP)).max(len + n);
            self.bytes.reserve_exact(want - len);
        }
    }

    /// `s` as a string of this page.
    fn hold(&mut self, s: &[u8]) -> Str<A> {
        match s.len() {
            n if n <= INLINE => Str::inline(s),
            n if n <= SPILL => {
                self.reserve(n);
                let off = self.bytes.len();
                self.bytes.extend_from_slice(s);
                Str::Span {
                    off: off as u32,
                    len: n as u32,
                }
            }
            _ => {
                let mut v = Vec::with_capacity_in(s.len(), self.alloc());
                v.extend_from_slice(s);
                Str::Heap(v.into_boxed_slice())
            }
        }
    }

    /// `s`, a string of this page, is going: its bytes here are dead.
    fn release(&mut self, s: &Str<A>) {
        self.dead += s.spilled();
    }

    /// Make `s` stand on its own, to leave this page: a span becomes an
    /// allocation of its own.
    fn detach(&mut self, s: &mut Str<A>) {
        if let Str::Span { off, len } = *s {
            let mut v = Vec::with_capacity_in(len as usize, self.alloc());
            v.extend_from_slice(&self.bytes[off as usize..(off + len) as usize]);
            *s = Str::Heap(v.into_boxed_slice());
            self.dead += len as usize;
        }
    }

    /// Take `s`, which stands on its own, into this page: into its bytes if
    /// it is short enough to belong there.
    fn attach(&mut self, s: &mut Str<A>) {
        if let Str::Heap(b) = s
            && b.len() <= SPILL
        {
            *s = self.hold(b);
        }
    }

    /// Give the dead bytes back once they are half of them, copying the live
    /// strings, in entry order, into a buffer of their size and an eighth.
    /// Every string's bytes, and none twice, are its entries', so the copy
    /// is at most the page's.
    fn compact(&mut self) {
        let len = self.bytes.len();
        if self.dead == len {
            if len > 0 {
                self.bytes = Vec::new_in(self.alloc());
                self.dead = 0;
            }
            return;
        }
        if self.dead < BYTES_STEP || self.dead * 2 < len {
            return;
        }
        let live = len - self.dead;
        let mut fresh = Vec::with_capacity_in(live + live / 8, self.alloc());
        let Page { slots, bytes, dead } = self;
        for slot in slots.iter_mut() {
            for s in slot.strs() {
                if let Str::Span { off, len } = s {
                    let at = fresh.len();
                    fresh.extend_from_slice(&bytes[*off as usize..(*off + *len) as usize]);
                    *off = at as u32;
                }
            }
        }
        *bytes = fresh;
        *dead = 0;
    }
}

fn key_of<V: Held<A>, A: Allocator + Clone>(pages: &[Page<V, A>], j: u32) -> &[u8] {
    pages[j as usize / PAGE].key(j as usize % PAGE)
}

pub struct Dict<V, A: Allocator + Clone> {
    index: HashTable<u32, A>,
    /// Every page but the last is full, and the last is not empty: a
    /// position `i` is entry `i % PAGE` of page `i / PAGE`.
    pages: Vec<Page<V, A>, A>,
    seed: Seed,
}

impl<V: Held<A>, A: Allocator + Clone> Dict<V, A> {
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
            Some(last) => (self.pages.len() - 1) * PAGE + last.slots.len(),
            None => 0,
        }
    }

    pub fn is_empty(&self) -> bool {
        self.pages.is_empty()
    }

    fn key(&self, i: usize) -> &[u8] {
        self.pages[i / PAGE].key(i % PAGE)
    }

    fn value(&self, i: usize) -> &V {
        &self.pages[i / PAGE].slots[i % PAGE].value
    }

    fn value_mut(&mut self, i: usize) -> &mut V {
        &mut self.pages[i / PAGE].slots[i % PAGE].value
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
        let cap = last.slots.capacity();
        if last.slots.len() < cap || cap >= PAGE {
            return;
        }
        let per = std::mem::size_of::<Slot<V, A>>() + std::mem::size_of::<u32>();
        if let Some(room) = room.filter(|&r| cap * per > r) {
            let step = (room / per / 4).clamp(16, (cap / 8).max(16));
            last.slots.reserve_exact(step.min(PAGE - cap));
        }
    }

    pub fn position(&self, key: &[u8]) -> Option<usize> {
        let hash = self.seed.hash(key);
        self.index
            .find(hash, |&i| self.key(i as usize) == key)
            .map(|&i| i as usize)
    }

    pub fn get(&self, key: &[u8]) -> Option<&V> {
        self.position(key).map(|i| self.value(i))
    }

    pub fn get_mut(&mut self, key: &[u8]) -> Option<&mut V> {
        self.position(key).map(|i| self.value_mut(i))
    }

    pub fn contains(&self, key: &[u8]) -> bool {
        self.position(key).is_some()
    }

    /// The value at `key`, inserting `make()` first when there is none; and
    /// whether it was inserted.
    pub fn get_or_insert_with(&mut self, key: &[u8], make: impl FnOnce() -> V) -> (&mut V, bool) {
        if let Some(i) = self.position(key) {
            return (self.value_mut(i), false);
        }
        let i = self.push(key, |_| make());
        (self.value_mut(i), true)
    }

    /// Set `key` to `value`; the value it replaced.
    pub fn insert(&mut self, key: &[u8], value: V) -> Option<V> {
        if let Some(i) = self.position(key) {
            return Some(std::mem::replace(self.value_mut(i), value));
        }
        self.push(key, |_| value);
        None
    }

    /// Room in the index for one more entry, taken before anything changes:
    /// an allocation that fails unwinds (`crate::shm`), and failing here
    /// leaves the entries and the index agreeing.
    fn reserve_index(&mut self) {
        let (pages, seed) = (&self.pages, self.seed);
        self.index.reserve(1, |&j| seed.hash(key_of(pages, j)));
    }

    /// The page the next entry goes to, with room for it: the last, doubling
    /// but never past [`PAGE`], or a new one.
    fn open_page(&mut self) -> usize {
        match self.pages.last_mut() {
            Some(last) if last.slots.len() < PAGE => {
                let cap = last.slots.capacity();
                if last.slots.len() == cap {
                    last.slots.reserve_exact(cap.max(FIRST).min(PAGE - cap));
                }
            }
            _ => {
                // Doubling, from one: a `Vec` would start at four pages,
                // and most collections never have a second.
                if self.pages.len() == self.pages.capacity() {
                    self.pages.reserve_exact(self.pages.len().max(1));
                }
                let page = Page::new_in(self.alloc());
                self.pages.push(page);
            }
        }
        self.pages.len() - 1
    }

    /// Index the entry at position `i`, the last. Room is reserved.
    fn index_last(&mut self, i: usize) {
        let hash = self.seed.hash(self.key(i));
        let (pages, seed) = (&self.pages, self.seed);
        self.index
            .insert_unique(hash, i as u32, |&j| seed.hash(key_of(pages, j)));
    }

    /// Append an entry known to be absent, its value made by `make` with its
    /// page; its position.
    fn push(&mut self, key: &[u8], make: impl FnOnce(&mut Page<V, A>) -> V) -> usize {
        self.reserve_index();
        let p = self.open_page();
        let page = &mut self.pages[p];
        let key = page.hold(key);
        let value = make(page);
        page.slots.push(Slot { key, value });
        let i = p * PAGE + page.slots.len() - 1;
        self.index_last(i);
        i
    }

    /// Append a slot whose strings stand on their own ([`Page::detach`]);
    /// its position.
    fn push_slot(&mut self, mut slot: Slot<V, A>) -> usize {
        self.reserve_index();
        let p = self.open_page();
        let page = &mut self.pages[p];
        for s in slot.strs() {
            page.attach(s);
        }
        page.slots.push(slot);
        let i = p * PAGE + page.slots.len() - 1;
        self.index_last(i);
        i
    }

    /// Take the entry at position `i` out, moving the last one into its
    /// place, and hand it to `out` with the page its strings are in, which
    /// must release them ([`Page::release`]) or detach them.
    fn unlink<R>(&mut self, i: usize, out: impl FnOnce(&mut Page<V, A>, Slot<V, A>) -> R) -> R {
        let last = self.len() - 1;
        let (pi, pl) = (i / PAGE, last / PAGE);
        // The last entry's strings move into the hole's page: room for them
        // first, the one allocation, before anything changes.
        if pi != pl {
            let need = self.pages[pl].slots[last % PAGE].spilled();
            self.pages[pi].reserve(need);
        }
        let hash = self.seed.hash(self.key(i));
        if let Ok(e) = self.index.find_entry(hash, |&j| j as usize == i) {
            e.remove();
        }
        if i != last {
            let moved = self.seed.hash(self.key(last));
            if let Some(p) = self.index.find_mut(moved, |&j| j as usize == last) {
                *p = i as u32;
            }
        }
        let mut tail = self.pages[pl]
            .slots
            .pop()
            .expect("a dictionary with entries has a last one");
        if pi != pl {
            let (head, rest) = self.pages.split_at_mut(pl);
            let (to, from) = (&mut head[pi], &mut rest[0]);
            for s in tail.strs() {
                if let Str::Span { off, len } = s {
                    let at = to.bytes.len();
                    to.bytes
                        .extend_from_slice(&from.bytes[*off as usize..(*off + *len) as usize]);
                    from.dead += *len as usize;
                    *off = at as u32;
                }
            }
        }
        let removed = if i == last {
            tail
        } else {
            std::mem::replace(&mut self.pages[pi].slots[i % PAGE], tail)
        };
        let r = out(&mut self.pages[pi], removed);
        if self.pages[pl].slots.is_empty() {
            self.pages.pop();
        } else {
            self.pages[pl].compact();
        }
        if pi != pl {
            self.pages[pi].compact();
        }
        self.shrink_if_sparse();
        r
    }

    pub fn remove(&mut self, key: &[u8]) -> Option<V> {
        let i = self.position(key)?;
        Some(self.remove_at(i))
    }

    /// Remove the entry at position `i`, moving the last one into its place;
    /// its value.
    pub fn remove_at(&mut self, i: usize) -> V {
        self.unlink(i, |page, s| {
            page.release(&s.key);
            let mut value = s.value;
            if let Some(h) = value.held_mut() {
                page.detach(h);
            }
            value
        })
    }

    /// [`Dict::remove_at`], with a copy of the key.
    pub fn take_at(&mut self, i: usize) -> (std::vec::Vec<u8>, V) {
        self.unlink(i, |page, s| {
            let key = page.str(&s.key).to_vec();
            page.release(&s.key);
            let mut value = s.value;
            if let Some(h) = value.held_mut() {
                page.detach(h);
            }
            (key, value)
        })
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
            self.index
                .shrink_to((len * 2).max(MIN), |&j| seed.hash(key_of(pages, j)));
        }
        if let Some(last) = self.pages.last_mut()
            && last.slots.capacity() > MIN
            && last.slots.len() * 4 < last.slots.capacity()
        {
            let want = (last.slots.len() * 2).max(FIRST);
            last.slots.shrink_to(want);
        }
    }

    /// Every slot, in order, its strings standing on their own, the
    /// dictionary left empty: for the rare operations that reorder it, which
    /// then put the slots back.
    fn take_all(&mut self) -> std::vec::Vec<Slot<V, A>> {
        let empty = Vec::new_in(self.alloc());
        let pages = std::mem::replace(&mut self.pages, empty);
        self.index.clear();
        let mut all = std::vec::Vec::with_capacity(pages.len() * PAGE);
        for mut page in pages {
            let empty = Vec::new_in(page.alloc());
            let slots = std::mem::replace(&mut page.slots, empty);
            for mut slot in slots {
                for s in slot.strs() {
                    page.detach(s);
                }
                all.push(slot);
            }
        }
        all
    }

    /// Remove `key` keeping the order of the rest, as a listpack deletes:
    /// every later entry moves down one. O(n); a collection that keeps its
    /// order this way is packed (`pack.rs`) rather than a dictionary at the
    /// sizes Redis keeps a listpack, so this is a rare path. An entry only
    /// moves to a lower position, which is what [`Dict::scan`] relies on.
    pub fn remove_ordered(&mut self, key: &[u8]) -> Option<V> {
        let i = self.position(key)?;
        Some(self.remove_at_ordered(i))
    }

    /// [`Dict::remove_ordered`] by position.
    pub fn remove_at_ordered(&mut self, i: usize) -> V {
        let mut all = self.take_all();
        let s = all.remove(i);
        for slot in all {
            self.push_slot(slot);
        }
        s.value
    }

    /// Put the entries in the order `key` sorts them, as an intset is when
    /// it becomes a listpack. Entries can move up, so a `SCAN` cursor taken
    /// before can miss some; the collections this reorders are scanned in
    /// one call, which takes no cursor.
    pub fn sort_by_cached_key<K: Ord>(&mut self, mut key: impl FnMut(&[u8], &V) -> K) {
        let mut all = self.take_all();
        // Detached: every string reads without a page.
        all.sort_by_cached_key(|s| key(s.key.get(&[]), &s.value));
        for slot in all {
            self.push_slot(slot);
        }
    }

    pub fn at(&self, i: usize) -> Option<(&[u8], &V)> {
        (i < self.len()).then(|| (self.key(i), self.value(i)))
    }

    pub fn value_at_mut(&mut self, i: usize) -> Option<&mut V> {
        (i < self.len()).then(|| self.value_mut(i))
    }

    pub fn iter(&self) -> impl Iterator<Item = (&[u8], &V)> {
        self.pages
            .iter()
            .flat_map(|p| p.slots.iter().map(move |s| (p.str(&s.key), &s.value)))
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
        self.scan_slots(cursor, count, |p, s| visit(p.str(&s.key), &s.value))
    }

    fn scan_slots(
        &self,
        cursor: u64,
        count: usize,
        mut visit: impl FnMut(&Page<V, A>, &Slot<V, A>),
    ) -> u64 {
        let len = self.len();
        let hi = match cursor {
            0 => len,
            c => usize::try_from(c).unwrap_or(usize::MAX).min(len),
        };
        let lo = hi.saturating_sub(count.max(1));
        for i in (lo..hi).rev() {
            let p = &self.pages[i / PAGE];
            visit(p, &p.slots[i % PAGE]);
        }
        lo as u64
    }

    /// Keep only the entries `keep` accepts.
    #[cfg(test)]
    pub fn retain(&mut self, mut keep: impl FnMut(&[u8], &mut V) -> bool) {
        let mut i = 0;
        while i < self.len() {
            let Page { slots, bytes, .. } = &mut self.pages[i / PAGE];
            let s = &mut slots[i % PAGE];
            if keep(s.key.get(bytes), &mut s.value) {
                i += 1;
            } else {
                self.remove_at(i);
            }
        }
    }
}

/// A dictionary of strings to strings — a hash's table — whose values are
/// kept in their pages as the keys are, and so read through it.
impl<A: Allocator + Clone> Dict<Str<A>, A> {
    pub fn get_str(&self, key: &[u8]) -> Option<&[u8]> {
        let i = self.position(key)?;
        let p = &self.pages[i / PAGE];
        Some(p.str(&p.slots[i % PAGE].value))
    }

    /// Set `key` to `value`; whether it is new.
    pub fn insert_str(&mut self, key: &[u8], value: &[u8]) -> bool {
        match self.position(key) {
            Some(i) => {
                let p = &mut self.pages[i / PAGE];
                let new = p.hold(value);
                let old = std::mem::replace(&mut p.slots[i % PAGE].value, new);
                p.release(&old);
                p.compact();
                false
            }
            None => {
                self.push(key, |p| p.hold(value));
                true
            }
        }
    }

    /// Remove `key` and its value; whether it was there.
    pub fn delete(&mut self, key: &[u8]) -> bool {
        let Some(i) = self.position(key) else {
            return false;
        };
        self.unlink(i, |page, s| {
            page.release(&s.key);
            page.release(&s.value);
        });
        true
    }

    pub fn iter_str(&self) -> impl Iterator<Item = (&[u8], &[u8])> {
        self.pages.iter().flat_map(|p| {
            p.slots
                .iter()
                .map(move |s| (p.str(&s.key), p.str(&s.value)))
        })
    }

    /// [`Dict::scan`], with each value's bytes.
    pub fn scan_str(&self, cursor: u64, count: usize, mut visit: impl FnMut(&[u8], &[u8])) -> u64 {
        self.scan_slots(cursor, count, |p, s| visit(p.str(&s.key), p.str(&s.value)))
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
        for key in [key as fn(u32) -> std::vec::Vec<u8>, long_key] {
            let mut d = dict();
            let n = (3 * PAGE + 17) as u32;
            for i in 0..n {
                d.insert(&key(i), i);
            }
            assert_eq!(d.pages.len(), 4);
            assert!(d.pages[..3].iter().all(|p| p.slots.len() == PAGE));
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
        assert_eq!(std::mem::size_of::<Str<Global>>(), 24);
        // An entry of a set is its key and nothing else.
        assert_eq!(std::mem::size_of::<Slot<(), Global>>(), 24);
    }

    /// Where a string goes by its length: in the entry, in the page's bytes,
    /// or on its own.
    #[test]
    fn strings_go_inline_into_the_page_or_on_their_own_by_length() {
        let mut d = dict();
        let short = [1u8; INLINE];
        let mid = [2u8; INLINE + 1];
        let top = [3u8; SPILL];
        let big = [4u8; SPILL + 1];
        for (i, k) in [&short[..], &mid, &top, &big].into_iter().enumerate() {
            d.insert(k, i as u32);
        }
        let p = &d.pages[0];
        assert!(matches!(p.slots[0].key, Str::Inline { .. }));
        assert!(matches!(p.slots[1].key, Str::Span { .. }));
        assert!(matches!(p.slots[2].key, Str::Span { .. }));
        assert!(matches!(p.slots[3].key, Str::Heap(_)));
        assert_eq!(p.bytes.len(), INLINE + 1 + SPILL);
        for (i, k) in [&short[..], &mid, &top, &big].into_iter().enumerate() {
            assert_eq!(d.get(k), Some(&(i as u32)));
        }
    }

    /// Removals leave dead bytes, and a page copies its live strings away
    /// from them once they are half: the bytes never grow without bound
    /// under churn, and every key still reads back.
    #[test]
    fn churn_keeps_a_pages_bytes_bounded() {
        let mut d = dict();
        for i in 0..500u32 {
            d.insert(&long_key(i), i);
        }
        let live = |d: &Dict<u32, Global>| d.keys().map(<[u8]>::len).sum::<usize>();
        for round in 0..20u32 {
            for i in 0..500u32 {
                if (i + round) % 2 == 0 {
                    d.remove(&long_key(i));
                } else {
                    d.insert(&long_key(i), i);
                }
            }
            for i in 0..500u32 {
                d.insert(&long_key(i), i);
            }
            let p = &d.pages[0];
            assert!(
                p.bytes.len() <= 2 * live(&d).max(BYTES_STEP),
                "round {round}: {} bytes for {} live",
                p.bytes.len(),
                live(&d)
            );
        }
        for i in 0..500u32 {
            assert_eq!(d.get(&long_key(i)), Some(&i));
        }
        // Empty, a page holds no bytes.
        for i in 0..499u32 {
            d.remove(&long_key(i));
        }
        d.insert(b"short", 1);
        d.remove(&long_key(499));
        assert!(d.pages[0].bytes.capacity() == 0, "no live spans, no bytes");
    }

    /// A removal on an early page pulls the last entry's long key across
    /// pages: its bytes move with it, and the page it left counts them dead.
    #[test]
    fn a_moved_entry_takes_its_bytes_to_its_new_page() {
        let mut d = dict();
        let n = (PAGE + 1) as u32;
        for i in 0..n {
            d.insert(&long_key(i), i);
        }
        assert_eq!(d.pages.len(), 2);
        d.remove(&long_key(3));
        assert_eq!(d.pages.len(), 1, "the last page emptied and went");
        assert_eq!(d.get(&long_key(n - 1)), Some(&(n - 1)));
        assert_eq!(d.position(&long_key(n - 1)), Some(3));
    }

    /// The string values of a hash's table, in their pages: replacing,
    /// removing, scanning, moving across pages and reordering all read back
    /// what was written, against a model.
    #[test]
    fn string_values_match_a_model_through_churn() {
        let mut d: Dict<Str<Global>, Global> = Dict::new_in(Seed(3, 4), Global);
        let mut model = std::collections::HashMap::new();
        let mut x: u32 = 99;
        let mut next = || {
            x ^= x << 13;
            x ^= x >> 17;
            x ^= x << 5;
            x
        };
        for round in 0..30_000u32 {
            let r = next();
            let k = format!("field:{:0>width$}", r % 2500, width = (r % 40) as usize).into_bytes();
            let v = vec![b'v'; (next() % 300) as usize];
            match next() % 10 {
                0..=5 => {
                    assert_eq!(d.insert_str(&k, &v), model.insert(k.clone(), v).is_none());
                }
                6..=8 => assert_eq!(d.delete(&k), model.remove(&k).is_some()),
                _ => {
                    assert_eq!(
                        d.remove_ordered(&k).is_some(),
                        model.remove(&k).is_some(),
                        "round {round}"
                    );
                }
            }
        }
        assert_eq!(d.len(), model.len());
        for (k, v) in &model {
            assert_eq!(d.get_str(k), Some(&v[..]));
        }
        let mut seen = 0;
        let mut cursor = 0;
        loop {
            cursor = d.scan_str(cursor, 100, |k, v| {
                assert_eq!(model.get(k).map(|v| &v[..]), Some(v));
                seen += 1;
            });
            if cursor == 0 {
                break;
            }
        }
        assert_eq!(seen, model.len());
        assert_eq!(d.iter_str().count(), model.len());
        d.sort_by_cached_key(|k, _| k.to_vec());
        let keys: std::vec::Vec<_> = d.iter_str().map(|(k, _)| k.to_vec()).collect();
        assert!(keys.is_sorted());
        for (k, v) in &model {
            assert_eq!(d.get_str(k), Some(&v[..]));
        }
    }

    #[test]
    fn a_page_grows_to_its_size_and_no_further() {
        let mut d = dict();
        for i in 0..PAGE as u32 {
            d.insert(&i.to_be_bytes(), i);
        }
        assert_eq!(d.pages.len(), 1);
        assert_eq!(d.pages[0].slots.capacity(), PAGE);
        d.insert(b"next", 0);
        assert_eq!(d.pages.len(), 2);
        assert_eq!(
            d.pages[1].slots.capacity(),
            FIRST,
            "a new page starts small"
        );
    }

    #[test]
    fn growth_near_the_limit_is_an_eighth_not_a_doubling() {
        let mut d = dict();
        for i in 0..64u32 {
            d.insert(&i.to_be_bytes(), i);
        }
        let cap = d.pages[0].slots.capacity();
        assert_eq!(d.pages[0].slots.len(), cap);
        d.grow_within(Some(1));
        assert_eq!(
            d.pages[0].slots.capacity(),
            cap + 16,
            "no room: the least step"
        );
        // With room to spare, the page doubles as usual on the next push.
        let mut e = dict();
        for i in 0..64u32 {
            e.insert(&i.to_be_bytes(), i);
        }
        let cap = e.pages[0].slots.capacity();
        e.grow_within(None);
        assert_eq!(e.pages[0].slots.capacity(), cap);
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
        for key in [key as fn(u32) -> std::vec::Vec<u8>, long_key] {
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
    }

    #[test]
    fn sorting_reorders_entries_and_keeps_them_findable() {
        for key in [key as fn(u32) -> std::vec::Vec<u8>, long_key] {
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
    }

    #[test]
    fn take_at_returns_the_key() {
        let mut d = dict();
        for i in 0..(PAGE as u32 + 5) {
            d.insert(&long_key(i), i);
        }
        let (k, v) = d.take_at(2);
        assert_eq!((k, v), (long_key(2), 2));
        assert_eq!(d.get(&long_key(2)), None);
        assert_eq!(d.get(&long_key(PAGE as u32 + 4)), Some(&(PAGE as u32 + 4)));
    }

    fn key(i: u32) -> std::vec::Vec<u8> {
        format!("k{i}").into_bytes()
    }

    /// A key too long to be held inline, as `user:<uuid>` keys are.
    fn long_key(i: u32) -> std::vec::Vec<u8> {
        format!("session:7f1c2a90-55e3-4c1b-9d2e-{i:012}").into_bytes()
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
            let key = if seed % 2 == 0 { key } else { long_key };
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
