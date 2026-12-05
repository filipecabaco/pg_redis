//! One database: the keyspace and every command's effect on it, as the
//! [`Store`] the shared command code runs against.
//!
//! Each method is atomic because its caller holds the database's lock for
//! the whole command (`crate::shm`); nothing here waits or locks.
//!
//! A key past its deadline is gone: [`Db::entry`] removes it on the way to
//! any read or write, and the worker's sweep removes the ones nobody asks
//! for. Reads of a key holding another type see nothing — the type check
//! before the command has already refused that, except where Redis answers
//! nil instead (`MGET`).
#![forbid(unsafe_code)]

use allocator_api2::alloc::Allocator;

use super::dict::{Dict, Seed};
use super::encoding::{self, Enc, Limits, SetBuilder, SetView};
use super::keyspace::{Entry, Keyspace};
use super::lru::{self, Tracking};
use super::pack::{Fields, Items, Members, Sorted};
use super::{Bytes, KeyKind, bytes_in, fast_random, parse_stored_int, random_picks, range_bounds};
use crate::commands::{ExpireCond, GetExExpiry, KeyDump, LexBound, Response, ScoreBound};
use crate::longdouble::{LongDouble, increment};
use crate::store::{FieldTtl, Incr, LSet, Num, Out, SetArgs, SetDone, Store, ZaddOpts};

/// `proto-max-bulk-len`: no string grows past this.
const MAX_STRING_LEN: usize = 512 * 1024 * 1024;

/// The deadlines of a hash's fields, for a hash that has any (hash-field
/// expiration, `hfe.rs`). Boxed behind an `Option`, so a hash without one
/// pays a null pointer, which fits in the room a sorted set already takes in
/// [`Value`]: a hash without field TTLs costs what it did before them.
pub struct FieldTtls<A: Allocator + Clone> {
    /// Each field's deadline, milliseconds since the epoch.
    at: Dict<i64, A>,
    /// No later than the soonest deadline in `at`, `i64::MAX` when empty: a
    /// field can be due only once this has passed. A removal leaves it where
    /// it was, a lower bound still; the next reap makes it exact again.
    soonest: i64,
}

impl<A: Allocator + Clone> FieldTtls<A> {
    fn get(&self, field: &[u8]) -> Option<i64> {
        self.at.get(field).copied()
    }

    fn set(&mut self, field: &[u8], at: i64) {
        self.at.insert(field, at);
        self.soonest = self.soonest.min(at);
    }

    fn due(&self, now_ms: i64) -> bool {
        self.soonest < now_ms
    }
}

/// A hash's field deadlines, `None` while it has none.
pub type Ttls<A> = Option<allocator_api2::boxed::Box<FieldTtls<A>, A>>;

/// A field's deadline in ms, 0 for none.
fn ttl_of<A: Allocator + Clone>(ttls: &Ttls<A>, field: &[u8]) -> i64 {
    ttls.as_ref().and_then(|t| t.get(field)).unwrap_or(0)
}

/// Give `field` the deadline `at` (ms), making room for the deadlines first.
fn set_ttl<A: Allocator + Clone>(ttls: &mut Ttls<A>, seed: Seed, field: &[u8], at: i64, alloc: A) {
    ttls.get_or_insert_with(|| {
        allocator_api2::boxed::Box::new_in(
            FieldTtls {
                at: Dict::new_in(seed, alloc.clone()),
                soonest: i64::MAX,
            },
            alloc.clone(),
        )
    })
    .set(field, at);
}

/// Forget `field`'s deadline, if it had one; whether it did. The box goes
/// with the last deadline.
fn clear_ttl<A: Allocator + Clone>(ttls: &mut Ttls<A>, field: &[u8]) -> bool {
    let Some(t) = ttls else { return false };
    let had = t.at.remove(field).is_some();
    if t.at.is_empty() {
        *ttls = None;
    }
    had
}

/// Remove a hash's field, and its deadline with it.
fn hash_remove<A: Allocator + Clone>(
    h: &mut Fields<A>,
    enc: Enc,
    ttls: &mut Ttls<A>,
    field: &[u8],
) -> bool {
    clear_ttl(ttls, field);
    h.remove(field, enc == Enc::Listpack)
}

/// Whether the hash's `field` is past its deadline: still there, but hidden
/// from every read until it is removed (`hfe.rs`).
fn past<A: Allocator + Clone>(ttls: &Ttls<A>, field: &[u8], now_ms: i64) -> bool {
    ttls.is_some() && !crate::hfe::visible(ttl_of(ttls, field), now_ms)
}

/// The milliseconds the hash reads compare deadlines with.
fn now_ms() -> i64 {
    now() / 1000
}

/// Remove every field of the hash whose deadline has passed at `now_ms`;
/// how many went.
fn reap_fields<A: Allocator + Clone>(
    h: &mut Fields<A>,
    enc: Enc,
    ttls: &mut Ttls<A>,
    now_ms: i64,
) -> usize {
    let Some(t) = ttls else { return 0 };
    if !t.due(now_ms) {
        return 0;
    }
    let due: Vec<Vec<u8>> =
        t.at.iter()
            .filter(|(_, at)| !crate::hfe::visible(**at, now_ms))
            .map(|(f, _)| f.to_vec())
            .collect();
    for f in &due {
        t.at.remove(f);
        h.remove(f, enc == Enc::Listpack);
    }
    t.soonest = t.at.values().copied().min().unwrap_or(i64::MAX);
    if t.at.is_empty() {
        *ttls = None;
    }
    due.len()
}

/// A hash as the field-TTL commands reach it: its fields, its encoding and
/// its fields' deadlines.
struct HashRef<'a, A: Allocator + Clone> {
    h: &'a mut Fields<A>,
    enc: &'a mut Enc,
    ttls: &'a mut Ttls<A>,
}

pub enum Value<A: Allocator + Clone> {
    /// A string past [`SHORT`] bytes, or one being written in place.
    Str(Bytes<A>),
    /// A string of up to [`SHORT`] bytes, held in the value itself.
    Short {
        len: u8,
        buf: [u8; SHORT],
    },
    /// A string that is an integer in its canonical spelling, held as the
    /// number: Redis's `int` encoding. `INCR` works on it in place.
    Int(i64),
    /// Packed while small (`pack.rs`), as a listpack is.
    List(Items<A>),
    /// A hash, a set and a sorted set carry the encoding Redis would have
    /// given them (`encoding.rs`), which decides their order and whether
    /// they are packed (`pack.rs`). A hash also carries its fields'
    /// deadlines, when it has any.
    Hash(Fields<A>, Enc, Ttls<A>),
    Set(Members<A>, Enc),
    Zset(Sorted<A>, Enc),
    /// A stream's serialised value — see `stream.rs`.
    Stream(Bytes<A>),
}

/// The longest string a key's value holds in place, as Redis embeds one of
/// up to 44 bytes in its object (`embstr`): what fills the value to its 48
/// bytes, so a short string costs no allocation.
pub const SHORT: usize = 46;

impl<A: Allocator + Clone> Value<A> {
    /// A string value, in the narrowest form that gives back exactly these
    /// bytes: an integer as Redis would store it as one (its canonical
    /// spelling only, so `007` and `+1` stay text), a short string in place,
    /// a longer one in an allocation.
    pub fn string(s: &[u8], alloc: A) -> Self {
        if let Some(n) = parse_stored_int(s) {
            return Value::Int(n);
        }
        if s.len() <= SHORT {
            let mut buf = [0; SHORT];
            buf[..s.len()].copy_from_slice(s);
            return Value::Short {
                len: s.len() as u8,
                buf,
            };
        }
        Value::Str(bytes_in(s, alloc))
    }

    /// A string value's bytes; `None` for any other kind.
    pub fn str_bytes(&self) -> Option<std::borrow::Cow<'_, [u8]>> {
        use std::borrow::Cow;
        match self {
            Value::Str(v) => Some(Cow::Borrowed(v)),
            Value::Short { len, buf } => Some(Cow::Borrowed(&buf[..*len as usize])),
            Value::Int(n) => Some(Cow::Owned(n.to_string().into_bytes())),
            _ => None,
        }
    }

    pub fn kind(&self) -> KeyKind {
        match self {
            Value::Str(_) | Value::Short { .. } | Value::Int(_) => KeyKind::String,
            Value::List(_) => KeyKind::List,
            Value::Hash(..) => KeyKind::Hash,
            Value::Set(..) => KeyKind::Set,
            Value::Zset(..) => KeyKind::Zset,
            Value::Stream(_) => KeyKind::Stream,
        }
    }

    /// The length of this value's `DUMP` payload, which `MEMORY USAGE`
    /// estimates a key's size from, and its element count: a string's
    /// length in bytes, a collection's members or fields (a hash's past
    /// their deadline too, as they are still held), a stream's entries.
    /// Read in place: nothing is copied but a stream, decoded to be measured.
    pub fn measure(&self) -> (usize, u64) {
        use crate::rdb;
        match self {
            Value::Str(v) => (rdb::string_payload_len(v.len()), v.len() as u64),
            Value::Short { len, .. } => (rdb::string_payload_len(*len as usize), *len as u64),
            Value::Int(n) => {
                let len = n.to_string().len();
                (rdb::string_payload_len(len), len as u64)
            }
            Value::List(l) => (rdb::list_payload_len(l.iter()), l.len() as u64),
            Value::Set(s, enc) => (rdb::set_payload_len(s.keys(), *enc), s.len() as u64),
            Value::Hash(h, enc, ttls) => (
                rdb::hash_payload_len(h.iter().map(|(f, v)| (f, v, ttl_of(ttls, f))), *enc),
                h.len() as u64,
            ),
            Value::Zset(z, enc) => (rdb::zset_payload_len(z.iter(), *enc), z.len() as u64),
            Value::Stream(v) => rdb::stream_payload_len(v),
        }
    }

    /// A collection with nothing left in it, which Redis never keeps.
    fn is_empty_collection(&self) -> bool {
        match self {
            Value::List(l) => l.is_empty(),
            Value::Hash(h, ..) => h.is_empty(),
            Value::Set(s, _) => s.is_empty(),
            Value::Zset(z, _) => z.is_empty(),
            Value::Str(_) | Value::Short { .. } | Value::Int(_) | Value::Stream(_) => false,
        }
    }
}

/// A key copied out of shared memory: its type, its deadline (microseconds
/// since the epoch, 0 for none) and its elements in Redis's order.
pub struct Copied {
    pub key: Vec<u8>,
    pub kind: KeyKind,
    pub deadline: i64,
    pub elements: Vec<Element>,
}

/// A key's size, for `redis.memory_top_keys` and `redis.memory_by_prefix`:
/// its name and what `MEMORY USAGE` would answer for it, without its data.
pub struct Measured {
    pub key: Vec<u8>,
    pub kind: KeyKind,
    /// Microseconds since the epoch, 0 for none.
    pub deadline: i64,
    /// `MEMORY USAGE`'s estimate.
    pub bytes: i64,
    /// As [`Value::measure`] counts them.
    pub elements: u64,
}

/// One element: a string's value, a list's or set's member, a hash's field
/// and value, a sorted set's member and score.
pub struct Element {
    pub field: Option<Vec<u8>>,
    pub value: Vec<u8>,
    pub score: Option<f64>,
}

fn held_deadline<A: Allocator + Clone>(e: &Entry<A>) -> Option<i64> {
    (e.deadline() != 0).then_some(e.deadline())
}

fn now() -> i64 {
    crate::server::now_ms().saturating_mul(1000)
}

/// The access field a new key starts with under the policy in force.
fn fresh() -> u32 {
    lru::access().tracking.fresh(crate::server::now_ms())
}

/// A key the eviction sampler drew, with its score: higher goes first.
pub struct Sample {
    pub score: u64,
    pub key: Vec<u8>,
}

/// What the eviction sampler scores a key by.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Score {
    /// Idle time or inverse frequency, from the access field.
    Access(Tracking),
    /// `volatile-ttl`: the sooner the deadline, the higher.
    Deadline,
}

thread_local! {
    /// Keys removed on access for having passed their deadline, since the
    /// last `take_reaped`. Redis reports such an expiry — the `expired`
    /// event, INFO's `expired_keys`, a tracking invalidation — and that is
    /// done outside the database's lock, by whoever ran the command.
    static REAPED: std::cell::RefCell<Vec<Vec<u8>>> = const { std::cell::RefCell::new(Vec::new()) };
    /// Set for a command run during CLIENT PAUSE: a key past its deadline
    /// reads as gone but is not deleted, as Redis pauses expiry with writes.
    static EXPIRY_PAUSED: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

/// A hash some of whose fields expired: its key, how many fields went, and
/// whether that emptied it, so the key went too.
pub type ReapedFields = (Vec<u8>, usize, bool);

/// Whether the commands this thread runs next may delete expired keys.
pub fn pause_expiry(paused: bool) {
    EXPIRY_PAUSED.set(paused);
}

/// The keys expired on access since the last call.
pub fn take_reaped() -> Vec<Vec<u8>> {
    REAPED.take()
}

fn too_large() -> Response {
    Response::Error("ERR string exceeds maximum allowed size (proto-max-bulk-len)".into())
}

fn vecs<'a>(items: impl Iterator<Item = &'a [u8]>) -> Vec<Vec<u8>> {
    items.map(<[u8]>::to_vec).collect()
}

pub struct Db<A: Allocator + Clone> {
    keys: Keyspace<A>,
    seed: Seed,
    /// The keys of the hashes that have field deadlines — Redis's
    /// `hexpires` — which the active expiry cycle walks instead of the whole
    /// keyspace. A key is added when its hash gains a deadline and dropped
    /// by the cycle once it finds the key gone or without any, so an entry
    /// may be stale but none is missing.
    field_ttls: Dict<(), A>,
}

/// Typed access to a key's collection: `$get` for one that is there (or
/// `None`), `$make` creating it when it is not — `WRONGTYPE` if the key holds
/// something else.
macro_rules! typed {
    ($get:ident, $make:ident, $variant:ident, $ty:ty, $new:expr) => {
        fn $get(&mut self, key: &[u8]) -> Option<&mut $ty> {
            match &mut self.entry(key)?.value {
                Value::$variant(v) => Some(v),
                _ => None,
            }
        }

        fn $make(&mut self, key: &[u8]) -> Out<&mut $ty> {
            let (seed, alloc) = (self.seed, self.keys.alloc());
            self.entry(key);
            let (e, _) = self.keys.get_or_insert_with(key, || {
                Entry::new(Value::$variant(($new)(seed, alloc)), 0, fresh())
            });
            match &mut e.value {
                Value::$variant(v) => Ok(v),
                _ => Err(crate::commands::wrong_type()),
            }
        }
    };
}

/// `typed!` for the collections that carry an encoding: `$get` without it,
/// `$get_enc` with it, and `$make` creating the collection in the encoding
/// `enc` gives — and saying whether it did.
macro_rules! typed_enc {
    ($get:ident, $get_enc:ident, $make:ident, $variant:ident, $ty:ty, $new:expr) => {
        fn $get(&mut self, key: &[u8]) -> Option<&mut $ty> {
            self.$get_enc(key).map(|(v, _)| v)
        }

        fn $get_enc(&mut self, key: &[u8]) -> Option<(&mut $ty, &mut Enc)> {
            match &mut self.entry(key)?.value {
                Value::$variant(v, e) => Some((v, e)),
                _ => None,
            }
        }

        fn $make(
            &mut self,
            key: &[u8],
            enc: impl FnOnce() -> Enc,
        ) -> Out<(&mut $ty, &mut Enc, bool)> {
            let (seed, alloc) = (self.seed, self.keys.alloc());
            self.entry(key);
            let (e, created) = self.keys.get_or_insert_with(key, || {
                Entry::new(Value::$variant(($new)(seed, alloc), enc()), 0, fresh())
            });
            match &mut e.value {
                Value::$variant(v, e) => Ok((v, e, created)),
                _ => Err(crate::commands::wrong_type()),
            }
        }
    };
}

/// A set as the set operations read it: its members in its own order — an
/// intset's sorted — and its encoding.
struct MemSet<'a, A: Allocator + Clone> {
    d: &'a Members<A>,
    enc: Enc,
}

impl<A: Allocator + Clone> SetView for MemSet<'_, A> {
    fn size(&self) -> usize {
        self.d.len()
    }

    fn has(&self, m: &[u8]) -> bool {
        self.d.contains(m)
    }

    fn members(&self) -> Vec<&[u8]> {
        set_order(self.d, self.enc)
    }
}

/// A set's members in the order its encoding keeps them.
fn set_order<A: Allocator + Clone>(d: &Members<A>, enc: Enc) -> Vec<&[u8]> {
    let mut out: Vec<&[u8]> = d.keys().collect();
    if enc == Enc::Intset {
        encoding::sort_ints(&mut out, |m| m);
    }
    out
}

/// The longest member of a set, as text: what an intset converting to a
/// listpack measures.
fn widest<A: Allocator + Clone>(d: &Members<A>) -> usize {
    d.keys().map(<[u8]>::len).max().unwrap_or(0)
}

/// Add `m`, known to be absent, to a set, converting it first as Redis
/// would. An intset becoming anything else is put in its sorted order, which
/// a listpack then keeps; one becoming a hash table leaves its packing.
fn set_insert<A: Allocator + Clone>(
    s: &mut Members<A>,
    enc: &mut Enc,
    m: &[u8],
    l: &Limits,
    seed: Seed,
) {
    let next = encoding::set_add(*enc, s.len(), m, || widest(s), l);
    if *enc == Enc::Intset && next != Enc::Intset {
        s.sort_by_cached_key(|k| super::parse_stored_int(k).unwrap_or(0));
    }
    *enc = next;
    s.settle(next, seed);
    s.insert_absent(m);
}

impl<A: Allocator + Clone> Db<A> {
    pub fn new_in(seed: Seed, alloc: A) -> Self {
        Db {
            keys: Keyspace::new_in(seed, alloc.clone()),
            seed,
            field_ttls: Dict::new_in(seed, alloc),
        }
    }

    fn bytes(&self, s: &[u8]) -> Bytes<A> {
        bytes_in(s, self.keys.alloc())
    }

    /// The live entry at `key`, as Redis's `lookupKey` finds it: one past its
    /// deadline is removed on the way, and a live one has its access field
    /// updated unless the command runs without touching (`lru::Access`).
    pub fn entry(&mut self, key: &[u8]) -> Option<&mut Entry<A>> {
        let access = lru::access();
        let e = self.lookup(key)?;
        if access.touch {
            e.lru = access.tracking.touched(e.lru, crate::server::now_ms());
        }
        Some(e)
    }

    /// `entry` with `LOOKUP_NOTOUCH`: expires, never touches. A hash's
    /// fields past their deadline stay: the reads skip them, and only the
    /// expiry cycle or a write over them removes them (`hfe.rs`).
    fn lookup(&mut self, key: &[u8]) -> Option<&mut Entry<A>> {
        if self.keys.get(key)?.expired(now()) {
            if !EXPIRY_PAUSED.get() {
                self.keys.remove(key);
                REAPED.with_borrow_mut(|r| r.push(key.to_vec()));
            }
            return None;
        }
        self.keys.get_mut(key)
    }

    /// Remove the fields of the hash at `key` whose deadline is at or before
    /// `now_ms`, and the key if that empties it: what went, if anything.
    fn reap_hash(&mut self, key: &[u8], now_ms: i64) -> Option<ReapedFields> {
        let Some(Entry {
            value: Value::Hash(h, enc, ttls),
            ..
        }) = self.keys.get_mut(key)
        else {
            return None;
        };
        let n = reap_fields(h, *enc, ttls, now_ms);
        if n == 0 {
            return None;
        }
        let emptied = h.is_empty();
        if emptied {
            self.keys.remove(key);
        }
        Some((key.to_vec(), n, emptied))
    }

    /// The active half of field expiry, Redis's `hashTypeDbActiveExpire`:
    /// every hash with field deadlines has the fields that are due removed,
    /// and goes when that empties it. Only those hashes are looked at.
    /// Returns what went.
    pub fn sweep_field_ttls(&mut self) -> Vec<ReapedFields> {
        let now_us = now();
        let now_ms = now_us / 1000;
        let mut out = Vec::new();
        let mut j = self.field_ttls.len();
        while j > 0 {
            j -= 1;
            let Some((key, _)) = self.field_ttls.at(j) else {
                continue;
            };
            let key = key.to_vec();
            let due = match self.keys.get(&key) {
                // A key past its own deadline is the key sweep's.
                Some(e) if e.expired(now_us) => Some(false),
                Some(Entry {
                    value: Value::Hash(_, _, Some(t)),
                    ..
                }) => Some(t.due(now_ms)),
                _ => None,
            };
            let keep = match due {
                None => false,
                Some(false) => true,
                Some(true) => {
                    let reaped = self.reap_hash(&key, now_ms);
                    let gone = reaped.as_ref().is_some_and(|r| r.2);
                    out.extend(reaped);
                    !gone && self.has_field_ttls(&key)
                }
            };
            if !keep {
                // Every position above `j` has been visited, so the entry
                // moved into `j` has been too.
                self.field_ttls.remove_at(j);
            }
        }
        out
    }

    fn has_field_ttls(&self, key: &[u8]) -> bool {
        matches!(
            self.keys.get(key),
            Some(Entry {
                value: Value::Hash(_, _, Some(_)),
                ..
            })
        )
    }

    /// Record that the hash at `key` has field deadlines, for the active
    /// cycle to find.
    fn note_field_ttls(&mut self, key: &[u8]) {
        if self.has_field_ttls(key) && !self.field_ttls.contains(key) {
            self.field_ttls.insert(key, ());
        }
    }

    /// How many hashes have field deadlines.
    #[cfg(test)]
    fn hashes_with_field_ttls(&self) -> usize {
        self.field_ttls
            .keys()
            .filter(|k| self.has_field_ttls(k))
            .count()
    }

    /// Look the keys up as a command reading them does, for the commands
    /// that then read them without `entry`.
    fn touch_all(&mut self, keys: &[Vec<u8>]) {
        for k in keys {
            self.entry(k);
        }
    }

    /// What a live key holds, without touching it: the type check before a
    /// command, whose own lookup is the one that touches. Touching here too
    /// counted every read twice under an LFU policy.
    pub fn key_kind(&mut self, key: &[u8]) -> Option<KeyKind> {
        self.lookup(key).map(|e| e.value.kind())
    }

    /// The access field of a live key without touching it, and the integer
    /// a string key holds: what `OBJECT` reads.
    pub fn access_of(&mut self, key: &[u8]) -> Option<(u32, Option<i64>)> {
        let e = self.lookup(key)?;
        let int = match &e.value {
            Value::Int(n) => Some(*n),
            v => v.str_bytes().and_then(|b| parse_stored_int(&b)),
        };
        Some((e.lru, int))
    }

    /// Set a live key's access field: `RESTORE ... IDLETIME | FREQ`.
    pub fn set_access(&mut self, key: &[u8], field: u32) {
        if let Some(e) = self.lookup(key) {
            e.lru = field;
        }
    }

    /// Write `value` at `key`. A key that was there keeps its access field,
    /// as Redis's `dbSetValue` keeps the old object's: the lookup before the
    /// write has already updated it. A new key starts fresh.
    fn put(&mut self, key: &[u8], value: Value<A>, deadline: i64) {
        let lru = self.keys.get(key).map_or_else(fresh, |e| e.lru);
        self.keys.insert(key, Entry::new(value, deadline, lru));
    }

    fn put_str(&mut self, key: &[u8], value: &[u8], deadline: i64) {
        let v = Value::string(value, self.keys.alloc());
        self.put(key, v, deadline);
    }

    /// A string key's bytes, copied out; `None` for a key that is not there
    /// or not a string.
    fn string(&mut self, key: &[u8]) -> Option<Vec<u8>> {
        self.entry(key)?
            .value
            .str_bytes()
            .map(std::borrow::Cow::into_owned)
    }

    /// The string at `key` as a buffer to write in place, created empty when
    /// there is none; `WRONGTYPE` for another type. A string held in the
    /// value or as a number is widened into a buffer first, and
    /// [`Db::settle_str`] narrows it again once the write is done.
    fn string_mut(&mut self, key: &[u8]) -> Out<&mut Bytes<A>> {
        let alloc = self.keys.alloc();
        self.entry(key);
        let (e, _) = self.keys.get_or_insert_with(key, || {
            Entry::new(Value::Str(Bytes::new_in(alloc.clone())), 0, fresh())
        });
        let widened = match &e.value {
            Value::Short { .. } | Value::Int(_) => e.value.str_bytes().map(|b| bytes_in(&b, alloc)),
            _ => None,
        };
        if let Some(b) = widened {
            e.value = Value::Str(b);
        }
        match &mut e.value {
            Value::Str(v) => Ok(v),
            _ => Err(crate::commands::wrong_type()),
        }
    }

    /// After a write in place: the string at `key` back in its narrowest
    /// form, a number or held in the value, when it now fits one.
    fn settle_str(&mut self, key: &[u8]) {
        let alloc = self.keys.alloc();
        let Some(e) = self.keys.get_mut(key) else {
            return;
        };
        let narrowed = match &e.value {
            Value::Str(v) if v.len() <= SHORT || parse_stored_int(v).is_some() => {
                Some(Value::string(v, alloc))
            }
            _ => None,
        };
        if let Some(n) = narrowed {
            e.value = n;
        }
    }

    /// Drop `key` if its collection has emptied.
    fn tidy(&mut self, key: &[u8]) {
        if self
            .keys
            .get(key)
            .is_some_and(|e| e.value.is_empty_collection())
        {
            self.keys.remove(key);
        }
    }

    typed!(list, list_mut, List, Items<A>, |_, a| Items::new_in(a));
    fn hash(&mut self, key: &[u8]) -> Option<&mut Fields<A>> {
        self.hash_ref(key).map(|r| r.h)
    }

    fn hash_ref(&mut self, key: &[u8]) -> Option<HashRef<'_, A>> {
        match &mut self.entry(key)?.value {
            Value::Hash(h, enc, ttls) => Some(HashRef { h, enc, ttls }),
            _ => None,
        }
    }

    /// The hash at `key`, created in the encoding `enc` gives when there is
    /// none — and whether it was.
    fn hash_make(&mut self, key: &[u8], enc: impl FnOnce() -> Enc) -> Out<(HashRef<'_, A>, bool)> {
        let alloc = self.keys.alloc();
        self.entry(key);
        let (e, created) = self.keys.get_or_insert_with(key, || {
            Entry::new(Value::Hash(Fields::new_in(alloc), enc(), None), 0, fresh())
        });
        match &mut e.value {
            Value::Hash(h, enc, ttls) => Ok((HashRef { h, enc, ttls }, created)),
            _ => Err(crate::commands::wrong_type()),
        }
    }
    typed_enc!(set, set_enc, set_mut, Set, Members<A>, |_, a| {
        Members::new_in(a)
    });
    typed_enc!(zset, zset_enc, zset_mut, Zset, Sorted<A>, |_, a| {
        Sorted::new_in(a)
    });

    /// The set at `key`, live at `now`, without touching it.
    fn peek_set(&self, key: &[u8], now: i64) -> Option<MemSet<'_, A>> {
        match self.keys.get(key) {
            Some(e) if !e.expired(now) => match &e.value {
                Value::Set(d, enc) => Some(MemSet { d, enc: *enc }),
                _ => None,
            },
            _ => None,
        }
    }

    /// The encoding of the hash, set or sorted set at `key`.
    pub fn encoding_of(&mut self, key: &[u8]) -> Option<Enc> {
        match &self.entry(key)?.value {
            Value::Hash(_, e, _) | Value::Set(_, e) | Value::Zset(_, e) => Some(*e),
            _ => None,
        }
    }

    /// A page of the live keys, copied out with their elements, for SQL to
    /// read a memory database (`redis.memory_entries`). Read-only, as
    /// `OBJECT` reads: a key past its deadline is skipped, not removed, and
    /// no access field moves. The cursor is `scan`'s; without `elements`
    /// only keys, types and deadlines are copied.
    pub fn copy_page(&self, cursor: u64, count: usize, elements: bool) -> (u64, Vec<Copied>) {
        let now = now();
        let mut out = Vec::new();
        let next = self.keys.scan(cursor, count, |k, e| {
            if e.expired(now) {
                return;
            }
            let one = |field: Option<&[u8]>, value: &[u8], score: Option<f64>| Element {
                field: field.map(<[u8]>::to_vec),
                value: value.to_vec(),
                score,
            };
            let elements = match &e.value {
                _ if !elements => Vec::new(),
                Value::Str(_) | Value::Short { .. } | Value::Int(_) => {
                    vec![one(None, &e.value.str_bytes().unwrap_or_default(), None)]
                }
                Value::List(l) => l.iter().map(|v| one(None, v, None)).collect(),
                // A field past its deadline is hidden, as every read hides it.
                Value::Hash(h, _, ttls) => h
                    .iter()
                    .filter(|(f, _)| !past(ttls, f, now / 1000))
                    .map(|(f, v)| one(Some(f), v, None))
                    .collect(),
                Value::Set(s, _) => s.keys().map(|m| one(None, m, None)).collect(),
                Value::Zset(z, _) => z.iter().map(|(m, s)| one(None, m, Some(s))).collect(),
                // A stream's value is its serialised form, not elements.
                Value::Stream(_) => Vec::new(),
            };
            out.push(Copied {
                key: k.to_vec(),
                kind: e.value.kind(),
                deadline: e.deadline(),
                elements,
            });
        });
        (next, out)
    }

    /// A page of the live keys with their sizes, as `copy_page` reads them —
    /// read-only, a key past its deadline skipped — but with no element
    /// copied: only the names leave the lock.
    pub fn measure_page(&self, cursor: u64, count: usize) -> (u64, Vec<Measured>) {
        let now = now();
        let mut out = Vec::new();
        let next = self.keys.scan(cursor, count, |k, e| {
            if e.expired(now) {
                return;
            }
            let (payload, elements) = e.value.measure();
            out.push(Measured {
                key: k.to_vec(),
                kind: e.value.kind(),
                deadline: e.deadline(),
                bytes: crate::commands::memory_usage(k, payload),
                elements,
            });
        });
        (next, out)
    }

    /// `MEMORY USAGE`'s payload length for `key`, measured in place; `None`
    /// for a key that is not there. Reached as any read reaches a key, so one
    /// past its deadline is removed on the way.
    pub fn payload_len(&mut self, key: &[u8]) -> Option<usize> {
        Some(self.entry(key)?.value.measure().0)
    }

    /// Up to `limit` keys, live or past their deadline.
    pub fn keys_upto(&self, limit: usize) -> Vec<Vec<u8>> {
        vecs(self.keys.keys().take(limit))
    }

    /// Remove every key.
    pub fn clear_all(&mut self) {
        self.keys.clear();
        self.field_ttls.clear();
    }

    /// Remove `key` whatever it holds and whether or not it is live.
    pub fn clear(&mut self, key: &[u8]) {
        self.keys.remove(key);
    }

    pub fn set_deadline(&mut self, key: &[u8], deadline_us: i64) {
        if self.lookup(key).is_some() {
            self.keys.set_deadline(key, deadline_us);
        }
    }

    /// The value and its deadline, 0 for none — `DUMP`, `MOVE`, migration and
    /// snapshots.
    pub fn dump(&mut self, key: &[u8]) -> Option<(KeyDump, i64)> {
        let e = self.entry(key)?;
        let dump = match &e.value {
            Value::Str(_) | Value::Short { .. } | Value::Int(_) => {
                KeyDump::String(e.value.str_bytes().unwrap_or_default().into_owned())
            }
            Value::Stream(v) => KeyDump::Stream(v.to_vec()),
            Value::List(l) => KeyDump::List(l.iter().map(|v| v.to_vec()).collect()),
            Value::Set(s, enc) => KeyDump::Set(vecs(set_order(s, *enc).into_iter()), *enc),
            // Every field, those past their deadline too, as Valkey writes them.
            Value::Hash(h, enc, ttls) => KeyDump::Hash(
                h.iter().map(|(f, v)| (f.to_vec(), v.to_vec())).collect(),
                *enc,
                match ttls {
                    Some(_) => h.keys().map(|f| ttl_of(ttls, f)).collect(),
                    None => Vec::new(),
                },
            ),
            Value::Zset(z, enc) => {
                KeyDump::Zset(z.iter().map(|(m, s)| (m.to_vec(), s)).collect(), *enc)
            }
        };
        Some((dump, e.deadline()))
    }

    /// Write `dump` as `key` with a deadline (0 for none), replacing whatever
    /// was there.
    pub fn restore(&mut self, key: &[u8], dump: &KeyDump, deadline_us: i64) {
        let (seed, a) = (self.seed, self.keys.alloc());
        let value = match dump {
            KeyDump::String(v) => Value::string(v, a),
            KeyDump::Stream(v) => Value::Stream(bytes_in(v, a)),
            KeyDump::List(items) => {
                Value::List(Items::build(items.iter().map(Vec::as_slice), a.clone()))
            }
            KeyDump::Set(items, enc) => Value::Set(
                Members::build(items.iter().map(Vec::as_slice), *enc, seed, a),
                *enc,
            ),
            KeyDump::Hash(pairs, enc, at) => {
                let fields = pairs.iter().map(|(f, v)| (f.as_slice(), v.as_slice()));
                let h = Fields::build(fields, *enc, seed, a.clone());
                let mut ttls: Ttls<A> = None;
                for (i, (f, _)) in pairs.iter().enumerate() {
                    match at.get(i) {
                        Some(&t) if t > 0 => set_ttl(&mut ttls, seed, f, t, a.clone()),
                        _ => {}
                    }
                }
                Value::Hash(h, *enc, ttls)
            }
            KeyDump::Zset(pairs, enc) => {
                let entries = pairs.iter().map(|(m, s)| (m.as_slice(), *s));
                Value::Zset(Sorted::build(entries, *enc, seed, a), *enc)
            }
        };
        // A new object, as `rdbLoadObject` makes one: a fresh access field.
        if value.is_empty_collection() {
            self.keys.remove(key);
        } else {
            self.keys
                .insert(key, Entry::new(value, deadline_us, fresh()));
            self.note_field_ttls(key);
        }
    }

    /// Remove every key past its deadline: how many, and — when `names` —
    /// which, for keyspace notifications and tracking. Only the keys with a
    /// deadline are looked at.
    pub fn sweep_expired(&mut self, names: bool) -> (usize, Vec<Vec<u8>>) {
        let now = now();
        let dead: Vec<Vec<u8>> = (0..self.keys.volatile_len())
            .filter_map(|j| self.keys.volatile_at(j))
            .filter_map(|i| self.keys.at(i))
            .filter(|(_, e)| e.expired(now))
            .map(|(k, _)| k.to_vec())
            .collect();
        for k in &dead {
            self.keys.remove(k);
        }
        let count = dead.len();
        (count, if names { dead } else { Vec::new() })
    }

    /// Keys the policy may evict here: all of them, or under a `volatile-*`
    /// policy the ones with a deadline.
    pub fn evictable(&self, volatile: bool) -> usize {
        if volatile {
            self.keys.volatile_len()
        } else {
            self.keys.len()
        }
    }

    /// `evictionPoolPopulate`'s sample: up to `count` keys drawn at random,
    /// from every key or only the volatile ones, each with its score.
    pub fn sample(&self, volatile: bool, count: usize, score: Score, out: &mut Vec<Sample>) {
        let n = self.evictable(volatile);
        if n == 0 {
            return;
        }
        let now_ms = crate::server::now_ms();
        for _ in 0..count.min(n) {
            let j = (fast_random() % n as u64) as usize;
            let i = if volatile {
                match self.keys.volatile_at(j) {
                    Some(i) => i,
                    None => continue,
                }
            } else {
                j
            };
            if let Some((k, e)) = self.keys.at(i) {
                let score = match score {
                    Score::Access(t) => t.score(e.lru, now_ms),
                    Score::Deadline => u64::MAX - e.deadline().max(0) as u64,
                };
                out.push(Sample {
                    score,
                    key: k.to_vec(),
                });
            }
        }
    }

    /// Evict `key` if it is still there and, under a `volatile-*` policy,
    /// still has a deadline; whether it was.
    pub fn evict_key(&mut self, key: &[u8], volatile: bool) -> bool {
        match self.keys.get(key) {
            Some(e) if !volatile || e.deadline() != 0 => {
                self.keys.remove(key);
                true
            }
            _ => false,
        }
    }

    /// `allkeys-random` / `volatile-random`: evict one key at random; which.
    pub fn evict_random(&mut self, volatile: bool) -> Option<Vec<u8>> {
        let n = self.evictable(volatile);
        if n == 0 {
            return None;
        }
        let j = (fast_random() % n as u64) as usize;
        let i = if volatile {
            self.keys.volatile_at(j)?
        } else {
            j
        };
        let (k, _) = self.keys.remove_at(i);
        Some(k.to_vec())
    }

    fn members_of(&self, keys: &[Vec<u8>], now: i64) -> Vec<Option<MemSet<'_, A>>> {
        keys.iter().map(|k| self.peek_set(k, now)).collect()
    }

    /// `SUNION`'s result set, built as Redis builds it.
    fn union(&mut self, keys: &[Vec<u8>]) -> SetBuilder {
        self.touch_all(keys);
        encoding::union(&self.members_of(keys, now()), Limits::current())
    }

    /// `SINTER`: the members and the encoding of the set it walked.
    fn inter(&mut self, keys: &[Vec<u8>]) -> (Vec<Vec<u8>>, Enc) {
        self.touch_all(keys);
        let sets = self.members_of(keys, now());
        let walked = sets
            .iter()
            .map(|s| s.as_ref().map(|s| (s.size(), s.enc)))
            .collect::<Option<Vec<_>>>()
            .and_then(|s| {
                let order = encoding::inter_order(&s.iter().map(|x| x.0).collect::<Vec<_>>());
                order.first().map(|&i| s[i].1)
            })
            .unwrap_or(Enc::Listpack);
        (vecs(encoding::inter(&sets).into_iter()), walked)
    }

    fn diff(&mut self, keys: &[Vec<u8>]) -> SetBuilder {
        self.touch_all(keys);
        let same = keys.len() > 1 && keys[1..].contains(&keys[0]);
        encoding::diff(&self.members_of(keys, now()), same, Limits::current())
    }

    /// Replace `dst` with a set of `members`, in their order and `enc`; its
    /// size.
    fn store_set(&mut self, dst: &[u8], members: Vec<Vec<u8>>, enc: Enc) -> i64 {
        // Looked up for writing, as `setKey` does: a destination that was
        // there keeps its (updated) access field.
        if self.entry(dst).is_some() && members.is_empty() {
            self.keys.remove(dst);
        }
        if members.is_empty() {
            return 0;
        }
        let s = Members::build(
            members.iter().map(Vec::as_slice),
            enc,
            self.seed,
            self.keys.alloc(),
        );
        let n = s.len() as i64;
        self.put(dst, Value::Set(s, enc), 0);
        n
    }

    /// Entries of a sorted set over a rank window, high end first under `rev`,
    /// with `LIMIT offset count` applied.
    fn zwindow(
        z: &Sorted<A>,
        start: usize,
        end: usize,
        rev: bool,
        limit: Option<(i64, i64)>,
    ) -> Vec<(Vec<u8>, f64)> {
        let (offset, count) = limit.unwrap_or((0, -1));
        if end <= start || offset < 0 {
            return Vec::new();
        }
        let take = if count < 0 {
            usize::MAX
        } else {
            count as usize
        };
        let window = end - start;
        let items: Box<dyn Iterator<Item = (&[u8], f64)>> = if rev {
            Box::new(z.iter_rev_from(end).take(window))
        } else {
            Box::new(z.iter_from(start).take(window))
        };
        items
            .skip(offset as usize)
            .take(take)
            .map(|(m, s)| (m.to_vec(), s))
            .collect()
    }

    fn zremove(&mut self, key: &[u8], range: impl FnOnce(&Sorted<A>) -> (usize, usize)) -> i64 {
        let Some(z) = self.zset(key) else { return 0 };
        let (start, end) = range(z);
        let n = if end > start {
            z.remove_range(start, end)
        } else {
            0
        };
        self.tidy(key);
        n as i64
    }

    fn list_index(len: usize, index: i64) -> Option<usize> {
        let i = if index < 0 { index + len as i64 } else { index };
        (0..len as i64).contains(&i).then_some(i as usize)
    }
}

impl<A: Allocator + Clone> Store for Db<A> {
    // ── keys ──

    fn del(&mut self, keys: &[Vec<u8>]) -> Out<i64> {
        let mut n = 0;
        for k in keys {
            if self.entry(k).is_some() {
                self.keys.remove(k);
                n += 1;
            }
        }
        Ok(n)
    }

    // EXISTS, TYPE and the TTL family look up with `LOOKUP_NOTOUCH`.
    fn exists(&mut self, keys: &[Vec<u8>]) -> Out<i64> {
        Ok(keys.iter().filter(|k| self.lookup(k).is_some()).count() as i64)
    }

    fn touch(&mut self, keys: &[Vec<u8>]) -> Out<i64> {
        Ok(keys.iter().filter(|k| self.entry(k).is_some()).count() as i64)
    }

    fn kind(&mut self, key: &[u8]) -> Out<Option<KeyKind>> {
        Ok(self.lookup(key).map(|e| e.value.kind()))
    }

    fn kinds(&mut self, keys: &[Vec<u8>]) -> Out<Vec<Option<KeyKind>>> {
        Ok(keys
            .iter()
            .map(|k| self.lookup(k).map(|e| e.value.kind()))
            .collect())
    }

    fn deadline(&mut self, key: &[u8]) -> Out<Option<Option<i64>>> {
        Ok(self.lookup(key).map(|e| held_deadline(e)))
    }

    fn access(&mut self, key: &[u8]) -> Out<Option<(u32, Option<i64>)>> {
        Ok(self.access_of(key))
    }

    fn expire(&mut self, key: &[u8], deadline_us: i64, cond: ExpireCond) -> Out<bool> {
        let Some(e) = self.entry(key) else {
            return Ok(false);
        };
        if !cond.allows(held_deadline(e), deadline_us) {
            return Ok(false);
        }
        // 0 means no deadline, so the earliest one held is 1.
        self.keys.set_deadline(key, deadline_us.max(1));
        Ok(true)
    }

    fn persist(&mut self, key: &[u8]) -> Out<bool> {
        Ok(match self.entry(key) {
            Some(e) if e.deadline() != 0 => {
                self.keys.set_deadline(key, 0);
                true
            }
            _ => false,
        })
    }

    fn rename(&mut self, key: &[u8], newkey: &[u8]) -> Out<bool> {
        if self.entry(key).is_none() {
            return Ok(false);
        }
        if key != newkey
            && let Some(e) = self.keys.remove(key)
        {
            // A hash's field deadlines move with it.
            self.keys.insert(newkey, e);
            self.note_field_ttls(newkey);
        }
        Ok(true)
    }

    fn keys(&mut self, pattern: Option<&[u8]>) -> Out<Vec<Vec<u8>>> {
        let now = now();
        Ok(self
            .keys
            .iter()
            .filter(|(k, e)| {
                !e.expired(now) && pattern.is_none_or(|p| crate::pubsub::glob_match(p, k))
            })
            .map(|(k, _)| k.to_vec())
            .collect())
    }

    /// A key past its deadline is passed over, not removed: removing it would
    /// move another key, and the sweep or the next access removes it anyway.
    fn scan_keys(&mut self, cursor: u64, count: usize) -> Out<(u64, Vec<Vec<u8>>)> {
        let now = now();
        let (mut out, mut expired) = (Vec::new(), Vec::new());
        let next = self.keys.scan(cursor, count, |k, e| {
            if e.expired(now) {
                expired.push(k.to_vec());
            } else {
                out.push(k.to_vec());
            }
        });
        // `scanCallback` looks each key up, so one past its deadline is
        // reaped, not just skipped. The dictionary's cursor holds across it.
        for k in &expired {
            self.lookup(k);
        }
        Ok((next, out))
    }

    /// Every key held, as Redis's dictionary counts them: one past its
    /// deadline counts until it is reaped.
    fn dbsize(&mut self) -> Out<i64> {
        Ok(self.keys.values().count() as i64)
    }

    fn keyspace(&mut self) -> Out<(i64, i64)> {
        let (keys, volatile) = self
            .keys
            .values()
            .fold((0, 0), |(k, v), e| (k + 1, v + (e.deadline() != 0) as i64));
        Ok((keys, volatile))
    }

    fn random_key(&mut self) -> Out<Option<Vec<u8>>> {
        let now = now();
        // A few draws find a live key unless most have expired unswept; then
        // reap what the draws hit and fall back to looking.
        for _ in 0..16 {
            let n = self.keys.len();
            if n == 0 {
                return Ok(None);
            }
            let i = (fast_random() % n as u64) as usize;
            match self.keys.at(i) {
                Some((k, e)) if !e.expired(now) => return Ok(Some(k.to_vec())),
                _ => {
                    let (k, _) = self.keys.remove_at(i);
                    REAPED.with_borrow_mut(|r| r.push(k.to_vec()));
                }
            }
        }
        Ok(self
            .keys
            .iter()
            .find(|(_, e)| !e.expired(now))
            .map(|(k, _)| k.to_vec()))
    }

    fn flushdb(&mut self) -> Out<()> {
        self.clear_all();
        Ok(())
    }

    // ── strings ──

    fn get(&mut self, key: &[u8]) -> Out<Option<Vec<u8>>> {
        Ok(self.string(key))
    }

    fn set(&mut self, key: &[u8], value: &[u8], a: &SetArgs) -> Out<SetDone> {
        let now = now();
        let (exists, held_deadline, old) = match self.entry(key) {
            None => (false, 0, None),
            Some(e) => {
                let old = match (&e.value, a.get) {
                    (v, true) => v.str_bytes().map(std::borrow::Cow::into_owned),
                    _ => None,
                };
                (true, e.deadline(), old)
            }
        };
        if (a.nx && exists) || (a.xx && !exists) {
            return Ok(SetDone {
                written: false,
                old,
            });
        }
        let deadline = if a.keepttl {
            held_deadline
        } else {
            let base = if a.ex_abs { 0 } else { now };
            a.ex_ms
                .map_or(0, |ms| base.saturating_add(ms.saturating_mul(1000)).max(1))
        };
        self.put_str(key, value, deadline);
        Ok(SetDone { written: true, old })
    }

    fn setex(&mut self, key: &[u8], value: &[u8], ttl_ms: i64) -> Out<()> {
        self.entry(key);
        let deadline = now().saturating_add(ttl_ms.saturating_mul(1000)).max(1);
        self.put_str(key, value, deadline);
        Ok(())
    }

    fn setnx(&mut self, key: &[u8], value: &[u8]) -> Out<bool> {
        if self.entry(key).is_some() {
            return Ok(false);
        }
        self.put_str(key, value, 0);
        Ok(true)
    }

    fn getset(&mut self, key: &[u8], value: &[u8]) -> Out<Option<Vec<u8>>> {
        let old = self.string(key);
        self.put_str(key, value, 0);
        Ok(old)
    }

    fn getdel(&mut self, key: &[u8]) -> Out<Option<Vec<u8>>> {
        let old = self.string(key);
        if old.is_some() {
            self.keys.remove(key);
        }
        Ok(old)
    }

    fn getex(&mut self, key: &[u8], expiry: &GetExExpiry) -> Out<Option<Vec<u8>>> {
        let Some(v) = self.string(key) else {
            return Ok(None);
        };
        match *expiry {
            GetExExpiry::Keep => {}
            GetExExpiry::Clear => self.set_deadline(key, 0),
            // A deadline already past deletes the key, as EXPIRE's does.
            GetExExpiry::At(us) if us <= now() => self.clear(key),
            GetExExpiry::At(us) => self.set_deadline(key, us.max(1)),
        }
        Ok(Some(v))
    }

    fn mget(&mut self, keys: &[Vec<u8>]) -> Out<Vec<Option<Vec<u8>>>> {
        Ok(keys.iter().map(|k| self.string(k)).collect())
    }

    fn mset(&mut self, pairs: &[(Vec<u8>, Vec<u8>)]) -> Out<()> {
        for (k, v) in pairs {
            self.entry(k);
            self.put_str(k, v, 0);
        }
        Ok(())
    }

    fn msetnx(&mut self, pairs: &[(Vec<u8>, Vec<u8>)]) -> Out<bool> {
        if pairs.iter().any(|(k, _)| self.entry(k).is_some()) {
            return Ok(false);
        }
        self.mset(pairs)?;
        Ok(true)
    }

    fn append(&mut self, key: &[u8], value: &[u8]) -> Out<i64> {
        let v = self.string_mut(key)?;
        if v.len() + value.len() > MAX_STRING_LEN {
            return Err(too_large());
        }
        v.extend_from_slice(value);
        let n = v.len() as i64;
        self.settle_str(key);
        Ok(n)
    }

    fn strlen(&mut self, key: &[u8]) -> Out<i64> {
        Ok(self.string(key).map_or(0, |v| v.len() as i64))
    }

    fn setrange(&mut self, key: &[u8], offset: i64, value: &[u8]) -> Out<i64> {
        let off = offset as usize;
        let end = off + value.len();
        let v = self.string_mut(key)?;
        if v.len() < end {
            v.resize(end, 0);
        }
        v[off..end].copy_from_slice(value);
        let n = v.len() as i64;
        self.settle_str(key);
        Ok(n)
    }

    /// On the number itself when the string is held as one: no text is
    /// parsed or written, and nothing is allocated.
    fn incrby(&mut self, key: &[u8], delta: i64) -> Out<Num<i64>> {
        let current = match self.entry(key).map(|e| &e.value) {
            None => Some(0),
            Some(Value::Int(n)) => Some(*n),
            Some(v) => match v.str_bytes() {
                Some(b) => parse_stored_int(&b),
                None => return Err(crate::commands::wrong_type()),
            },
        };
        let Some(current) = current else {
            return Ok(Num::NotNumber);
        };
        let Some(n) = current.checked_add(delta) else {
            return Ok(Num::Overflow);
        };
        match self.keys.get_mut(key) {
            Some(e) => e.value = Value::Int(n),
            None => self.put(key, Value::Int(n), 0),
        }
        Ok(Num::Value(n))
    }

    fn incrbyfloat(&mut self, key: &[u8], delta: LongDouble) -> Out<Num<String>> {
        let existed = self.string(key).is_some();
        let v = self.string_mut(key)?;
        let text = match increment(existed.then_some(&v[..]), delta) {
            Num::Value(text) => text,
            refused => {
                if !existed {
                    self.keys.remove(key);
                }
                return Ok(refused);
            }
        };
        v.clear();
        v.extend_from_slice(text.as_bytes());
        self.settle_str(key);
        Ok(Num::Value(text))
    }

    fn setbit(&mut self, key: &[u8], offset: i64, on: bool) -> Out<(bool, bool)> {
        let v = self.string_mut(key)?;
        let byte = (offset / 8) as usize;
        let grows = v.len() <= byte;
        if grows {
            v.resize(byte + 1, 0);
        }
        let mask = 0x80u8 >> (offset % 8);
        let was = v[byte] & mask != 0;
        if on {
            v[byte] |= mask;
        } else {
            v[byte] &= !mask;
        }
        self.settle_str(key);
        Ok((was, grows || was != on))
    }

    // ── hashes ──
    //
    // A field past its deadline is still in the hash (`hfe.rs`): every read
    // below skips it, `HLEN` counts it, and a write naming it takes it as a
    // new field.

    fn hget(&mut self, key: &[u8], field: &[u8]) -> Out<Option<Vec<u8>>> {
        let now = now_ms();
        Ok(self
            .hash_ref(key)
            .filter(|r| !past(r.ttls, field, now))
            .and_then(|r| r.h.get(field).map(<[u8]>::to_vec)))
    }

    fn hmget(&mut self, key: &[u8], fields: &[Vec<u8>]) -> Out<Vec<Option<Vec<u8>>>> {
        let now = now_ms();
        let r = self.hash_ref(key);
        Ok(fields
            .iter()
            .map(|f| {
                r.as_ref()
                    .filter(|r| !past(r.ttls, f, now))
                    .and_then(|r| r.h.get(f))
                    .map(<[u8]>::to_vec)
            })
            .collect())
    }

    fn hgetall(&mut self, key: &[u8]) -> Out<Vec<(Vec<u8>, Vec<u8>)>> {
        let now = now_ms();
        Ok(self.hash_ref(key).map_or_else(Vec::new, |r| {
            r.h.iter()
                .filter(|(f, _)| !past(r.ttls, f, now))
                .map(|(f, v)| (f.to_vec(), v.to_vec()))
                .collect()
        }))
    }

    /// A listpack comes back whole, cursor 0, as Redis scans one.
    fn hscan(
        &mut self,
        key: &[u8],
        cursor: u64,
        count: usize,
    ) -> Out<crate::cursor::Page<Vec<u8>>> {
        let now = now_ms();
        let mut out = Vec::new();
        let next = match self.hash_ref(key) {
            None => 0,
            Some(r) if r.enc.is_packed() => {
                out.extend(
                    r.h.iter()
                        .filter(|(f, _)| !past(r.ttls, f, now))
                        .map(|(f, v)| (f.to_vec(), v.to_vec())),
                );
                0
            }
            Some(r) => {
                let ttls = &*r.ttls;
                r.h.scan(cursor, count, |f, v| {
                    if !past(ttls, f, now) {
                        out.push((f.to_vec(), v.to_vec()));
                    }
                })
            }
        };
        Ok((next, out))
    }

    fn hkeys(&mut self, key: &[u8]) -> Out<Vec<Vec<u8>>> {
        Ok(self.hgetall(key)?.into_iter().map(|(f, _)| f).collect())
    }

    fn hvals(&mut self, key: &[u8]) -> Out<Vec<Vec<u8>>> {
        Ok(self.hgetall(key)?.into_iter().map(|(_, v)| v).collect())
    }

    /// Every field, those past their deadline too, as Valkey counts them.
    fn hlen(&mut self, key: &[u8]) -> Out<i64> {
        Ok(self.hash(key).map_or(0, |h| h.len() as i64))
    }

    fn hexists(&mut self, key: &[u8], field: &[u8]) -> Out<bool> {
        let now = now_ms();
        Ok(self
            .hash_ref(key)
            .is_some_and(|r| r.h.contains(field) && !past(r.ttls, field, now)))
    }

    /// Writing a field clears its deadline (`hashTypeSet` without
    /// `HASH_SET_KEEP_EXPIRY`); one past it is written over as a new field.
    fn hset(&mut self, key: &[u8], pairs: &[(Vec<u8>, Vec<u8>)], named: usize) -> Out<i64> {
        let l = Limits::current();
        let seed = self.seed;
        let now = now_ms();
        let (r, _) = self.hash_make(key, || Enc::Listpack)?;
        let lens = pairs.iter().flat_map(|(f, v)| [f.len(), v.len()]);
        *r.enc = encoding::hash_presize(*r.enc, named, lens, &l);
        r.h.settle(*r.enc, seed);
        r.h.reserve(pairs.iter().map(|(f, v)| f.len() + v.len() + 2).sum());
        let (mut added, mut over) = (0, 0);
        for (f, v) in pairs {
            let was_past = past(r.ttls, f, now);
            if r.h.insert(f, v) || was_past {
                added += 1;
            }
            over += usize::from(was_past);
            clear_ttl(r.ttls, f);
        }
        *r.enc = encoding::hash_grown(*r.enc, r.h.len(), &l);
        r.h.settle(*r.enc, seed);
        crate::hfe::overwrote(key, over);
        Ok(added)
    }

    fn hsetnx(&mut self, key: &[u8], field: &[u8], value: &[u8]) -> Out<bool> {
        let l = Limits::current();
        let seed = self.seed;
        let now = now_ms();
        let (r, _) = self.hash_make(key, || Enc::Listpack)?;
        let was_past = past(r.ttls, field, now);
        if r.h.contains(field) && !was_past {
            return Ok(false);
        }
        *r.enc = encoding::hash_presize(*r.enc, 1, [field.len(), value.len()], &l);
        r.h.insert(field, value);
        clear_ttl(r.ttls, field);
        *r.enc = encoding::hash_grown(*r.enc, r.h.len(), &l);
        r.h.settle(*r.enc, seed);
        crate::hfe::overwrote(key, usize::from(was_past));
        Ok(true)
    }

    /// A field past its deadline is not there to delete.
    fn hdel(&mut self, key: &[u8], fields: &[Vec<u8>]) -> Out<i64> {
        let now = now_ms();
        let Some(r) = self.hash_ref(key) else {
            return Ok(0);
        };
        let enc = *r.enc;
        let n = fields
            .iter()
            .filter(|f| !past(r.ttls, f, now) && hash_remove(r.h, enc, r.ttls, f))
            .count();
        self.tidy(key);
        Ok(n as i64)
    }

    fn hexpire(
        &mut self,
        key: &[u8],
        fields: &[Vec<u8>],
        at_ms: i64,
        cond: ExpireCond,
        now: i64,
    ) -> Out<Option<Vec<i64>>> {
        let (seed, a) = (self.seed, self.keys.alloc());
        let Some(r) = self.hash_ref(key) else {
            return Ok(None);
        };
        let enc = *r.enc;
        let mut codes = Vec::with_capacity(fields.len());
        let mut set = false;
        for f in fields {
            if !r.h.contains(f) || past(r.ttls, f, now) {
                codes.push(crate::hfe::NO_FIELD);
                continue;
            }
            let held = Some(ttl_of(r.ttls, f)).filter(|&t| t != 0);
            if !cond.allows(held, at_ms) {
                codes.push(crate::hfe::NOT_MET);
                continue;
            }
            // `checkAlreadyExpired`: a deadline already passed deletes.
            if at_ms <= now {
                hash_remove(r.h, enc, r.ttls, f);
                codes.push(crate::hfe::DELETED);
                continue;
            }
            set_ttl(r.ttls, seed, f, at_ms, a.clone());
            codes.push(crate::hfe::SET);
            set = true;
        }
        if set {
            self.note_field_ttls(key);
        }
        self.tidy(key);
        Ok(Some(codes))
    }

    fn httl(&mut self, key: &[u8], fields: &[Vec<u8>]) -> Out<Option<Vec<FieldTtl>>> {
        let now = now_ms();
        let Some(r) = self.hash_ref(key) else {
            return Ok(None);
        };
        Ok(Some(
            fields
                .iter()
                .map(|f| match (r.h.contains(f), ttl_of(r.ttls, f)) {
                    (false, _) => FieldTtl::Missing,
                    (true, 0) => FieldTtl::Persistent,
                    (true, at) if !crate::hfe::visible(at, now) => FieldTtl::Missing,
                    (true, at) => FieldTtl::At(at),
                })
                .collect(),
        ))
    }

    fn hpersist(&mut self, key: &[u8], fields: &[Vec<u8>]) -> Out<Option<Vec<i64>>> {
        let now = now_ms();
        let Some(r) = self.hash_ref(key) else {
            return Ok(None);
        };
        let mut codes = Vec::with_capacity(fields.len());
        for f in fields {
            codes.push(if !r.h.contains(f) || past(r.ttls, f, now) {
                crate::hfe::NO_FIELD
            } else if clear_ttl(r.ttls, f) {
                crate::hfe::PERSISTED
            } else {
                crate::hfe::NO_TTL
            });
        }
        Ok(Some(codes))
    }

    /// `HASH_SET_KEEP_EXPIRY`: the field keeps its deadline. One past it
    /// counts from 0, as a new field, and loses it.
    fn hincrby(&mut self, key: &[u8], field: &[u8], delta: i64) -> Out<Num<i64>> {
        let l = Limits::current();
        let seed = self.seed;
        let now = now_ms();
        let (HashRef { h, enc, ttls }, _) = self.hash_make(key, || Enc::Listpack)?;
        let was_past = past(ttls, field, now);
        // A field that is not there counts from 0, as one past its deadline
        // does.
        let current = match h.get(field) {
            Some(v) if !was_past => parse_stored_int(v),
            _ => Some(0),
        };
        let Some(current) = current else {
            return Ok(Num::NotNumber);
        };
        let Some(n) = current.checked_add(delta) else {
            return Ok(Num::Overflow);
        };
        let text = n.to_string();
        h.insert(field, text.as_bytes());
        if was_past {
            clear_ttl(ttls, field);
        }
        // `hashTypeSet`: the field and the value it now holds are measured.
        *enc = encoding::hash_presize(*enc, 0, [field.len(), text.len()], &l);
        *enc = encoding::hash_grown(*enc, h.len(), &l);
        h.settle(*enc, seed);
        crate::hfe::overwrote(key, usize::from(was_past));
        Ok(Num::Value(n))
    }

    fn hincrbyfloat(&mut self, key: &[u8], field: &[u8], delta: LongDouble) -> Out<Num<String>> {
        let l = Limits::current();
        let seed = self.seed;
        let now = now_ms();
        let (HashRef { h, enc, ttls }, _) = self.hash_make(key, || Enc::Listpack)?;
        let was_past = past(ttls, field, now);
        let current = if was_past { None } else { h.get(field) };
        let text = match increment(current, delta) {
            Num::Value(text) => text,
            refused => {
                self.tidy(key);
                return Ok(refused);
            }
        };
        h.insert(field, text.as_bytes());
        if was_past {
            clear_ttl(ttls, field);
        }
        *enc = encoding::hash_presize(*enc, 0, [field.len(), text.len()], &l);
        *enc = encoding::hash_grown(*enc, h.len(), &l);
        h.settle(*enc, seed);
        crate::hfe::overwrote(key, usize::from(was_past));
        Ok(Num::Value(text))
    }

    fn collection_encoding(&mut self, key: &[u8]) -> Out<Option<Enc>> {
        Ok(self.encoding_of(key))
    }

    fn zset_to_skiplist(&mut self, key: &[u8]) -> Out<()> {
        let seed = self.seed;
        if let Some((z, enc)) = self.zset_enc(key) {
            *enc = Enc::Skiplist;
            z.settle(Enc::Skiplist, seed);
        }
        Ok(())
    }

    // ── sets ──

    fn sadd(&mut self, key: &[u8], members: &[Vec<u8>]) -> Out<i64> {
        let Some(first) = members.first() else {
            return Ok(0);
        };
        let l = Limits::current();
        let seed = self.seed;
        let (s, enc, created) =
            self.set_mut(key, || encoding::set_create(first, members.len(), &l))?;
        if !created {
            *enc = encoding::set_presize(*enc, members.len(), &l);
        }
        s.settle(*enc, seed);
        s.reserve(members.iter().map(|m| m.len() + 1).sum());
        let mut added = 0;
        for m in members {
            if !s.contains(m) {
                set_insert(s, enc, m, &l, seed);
                added += 1;
            }
        }
        Ok(added)
    }

    fn srem(&mut self, key: &[u8], members: &[Vec<u8>]) -> Out<i64> {
        let Some((s, enc)) = self.set_enc(key) else {
            return Ok(0);
        };
        let enc = *enc;
        let n = members
            .iter()
            .filter(|m| s.remove(m, enc == Enc::Listpack))
            .count();
        self.tidy(key);
        Ok(n as i64)
    }

    fn sismember(&mut self, key: &[u8], member: &[u8]) -> Out<bool> {
        Ok(self.set(key).is_some_and(|s| s.contains(member)))
    }

    fn smismember(&mut self, key: &[u8], members: &[Vec<u8>]) -> Out<Vec<bool>> {
        let s = self.set(key);
        Ok(members
            .iter()
            .map(|m| s.as_ref().is_some_and(|s| s.contains(m)))
            .collect())
    }

    fn smembers(&mut self, key: &[u8]) -> Out<Vec<Vec<u8>>> {
        Ok(self
            .set_enc(key)
            .map_or_else(Vec::new, |(s, enc)| vecs(set_order(s, *enc).into_iter())))
    }

    /// An intset or a listpack comes back whole, cursor 0, as Redis scans one.
    fn sscan(&mut self, key: &[u8], cursor: u64, count: usize) -> Out<(u64, Vec<Vec<u8>>)> {
        let mut out = Vec::new();
        let next = match self.set_enc(key) {
            None => 0,
            Some((s, enc)) if enc.is_packed() => {
                out = vecs(set_order(s, *enc).into_iter());
                0
            }
            Some((s, _)) => s.scan(cursor, count, |m| out.push(m.to_vec())),
        };
        Ok((next, out))
    }

    fn scard(&mut self, key: &[u8]) -> Out<i64> {
        Ok(self.set(key).map_or(0, |s| s.len() as i64))
    }

    /// `spopWithCountCommand`'s cases. A count covering the set returns it
    /// as `SUNION` would and deletes the key. Otherwise the members popped
    /// are random: a listpack gives them in its order, and an intset gives a
    /// large share in its sorted order. Popping most of a hash table leaves a
    /// set Redis rebuilds from what remains, which can be a listpack again.
    fn spop(&mut self, key: &[u8], n: i64) -> Out<Vec<Vec<u8>>> {
        let l = Limits::current();
        let seed = self.seed;
        let n = n.max(0) as usize;
        let Some((s, enc)) = self.set_enc(key) else {
            return Ok(Vec::new());
        };
        if n == 0 {
            return Ok(Vec::new());
        }
        let size = s.len();
        if n >= size {
            let whole = MemSet { d: s, enc: *enc };
            let (members, _) = encoding::union(&[Some(whole)], l).finish();
            self.keys.remove(key);
            return Ok(members);
        }
        // CASE 3: the members to keep are the few.
        let most = (size - n) * 5 <= n;
        let mut picks = random_picks(size, n as i64);
        if *enc == Enc::Listpack || (*enc == Enc::Intset && most) {
            picks.sort_unstable();
        }
        let mut out: Vec<Vec<u8>> = picks
            .iter()
            .filter_map(|&i| s.at(i).map(<[u8]>::to_vec))
            .collect();
        if *enc == Enc::Intset && most {
            encoding::sort_ints(&mut out, |m| m);
        }
        if *enc == Enc::Listpack {
            // In place, from the back, so the positions still to go hold.
            for &i in picks.iter().rev() {
                s.remove_at_ordered(i);
            }
        } else {
            for m in &out {
                s.remove(m, false);
            }
        }
        if *enc == Enc::Hashtable && most {
            let mut rebuilt = SetBuilder::new(Enc::Listpack, l);
            for m in s.keys() {
                rebuilt.add(m);
            }
            *enc = rebuilt.enc();
            s.settle(*enc, seed);
        }
        Ok(out)
    }

    /// `srandmemberWithCountCommand`: a count covering the set returns all
    /// of it in its order; a listpack gives a random choice in its order;
    /// otherwise the choice comes in random order. A negative count draws
    /// with repeats.
    fn srandmember(&mut self, key: &[u8], n: i64) -> Out<Vec<Vec<u8>>> {
        let Some((s, enc)) = self.set_enc(key) else {
            return Ok(Vec::new());
        };
        if n > 1 && n as usize >= s.len() {
            return Ok(vecs(set_order(s, *enc).into_iter()));
        }
        let mut picks = random_picks(s.len(), n);
        if n > 1 && *enc == Enc::Listpack {
            picks.sort_unstable();
        }
        Ok(picks
            .into_iter()
            .filter_map(|i| s.at(i).map(<[u8]>::to_vec))
            .collect())
    }

    fn smove(&mut self, src: &[u8], dst: &[u8], member: &[u8]) -> Out<(bool, bool)> {
        let removed = self
            .set_enc(src)
            .is_some_and(|(s, enc)| s.remove(member, *enc == Enc::Listpack));
        if !removed {
            return Ok((false, false));
        }
        self.tidy(src);
        let l = Limits::current();
        let seed = self.seed;
        let (s, enc, _) = self.set_mut(dst, || encoding::set_create(member, 1, &l))?;
        if s.contains(member) {
            return Ok((true, false));
        }
        s.settle(*enc, seed);
        set_insert(s, enc, member, &l, seed);
        Ok((true, true))
    }

    fn sunion(&mut self, keys: &[Vec<u8>]) -> Out<Vec<Vec<u8>>> {
        Ok(self.union(keys).finish().0)
    }

    fn sinter(&mut self, keys: &[Vec<u8>]) -> Out<Vec<Vec<u8>>> {
        Ok(self.inter(keys).0)
    }

    fn sdiff(&mut self, keys: &[Vec<u8>]) -> Out<Vec<Vec<u8>>> {
        Ok(self.diff(keys).finish().0)
    }

    fn sunionstore(&mut self, dst: &[u8], keys: &[Vec<u8>]) -> Out<i64> {
        let (m, enc) = self.union(keys).finish();
        Ok(self.store_set(dst, m, enc))
    }

    fn sinterstore(&mut self, dst: &[u8], keys: &[Vec<u8>]) -> Out<i64> {
        let (m, walked) = self.inter(keys);
        let built = encoding::inter_store(walked, m.iter().map(Vec::as_slice), Limits::current());
        let (m, enc) = built.finish();
        Ok(self.store_set(dst, m, enc))
    }

    fn sdiffstore(&mut self, dst: &[u8], keys: &[Vec<u8>]) -> Out<i64> {
        let (m, enc) = self.diff(keys).finish();
        Ok(self.store_set(dst, m, enc))
    }

    fn sintercard(&mut self, keys: &[Vec<u8>], limit: Option<i64>) -> Out<i64> {
        let limit = limit.filter(|l| *l > 0).map_or(usize::MAX, |l| l as usize);
        Ok(self.inter(keys).0.len().min(limit) as i64)
    }

    // ── sorted sets ──

    fn zadd(&mut self, key: &[u8], pairs: &[(f64, Vec<u8>)], o: ZaddOpts) -> Out<(i64, i64)> {
        if o.xx && self.zset(key).is_none() {
            return Ok((0, 0));
        }
        let l = Limits::current();
        let seed = self.seed;
        let first = pairs.first().map_or(0, |(_, m)| m.len());
        let (z, enc, created) =
            self.zset_mut(key, || encoding::zset_create(pairs.len(), first, &l))?;
        if !created {
            *enc = encoding::zset_presize(*enc, pairs.len(), &l);
        }
        z.settle(*enc, seed);
        let (mut added, mut changed) = (0, 0);
        for (score, member) in pairs {
            match z.score(member) {
                None if o.xx => {}
                None => {
                    *enc = encoding::zset_add(*enc, z.len(), member.len(), &l);
                    z.settle(*enc, seed);
                    z.insert(member, *score);
                    added += 1;
                    changed += 1;
                }
                Some(_) if o.nx => {}
                Some(old) => {
                    let update = if o.gt {
                        *score > old
                    } else if o.lt {
                        *score < old
                    } else {
                        true
                    };
                    if update && old != *score {
                        z.insert(member, *score);
                        changed += 1;
                    }
                }
            }
        }
        self.tidy(key);
        Ok((added, changed))
    }

    fn zadd_incr(&mut self, key: &[u8], member: &[u8], delta: f64, o: ZaddOpts) -> Out<Incr> {
        let old = self.zset(key).and_then(|z| z.score(member));
        let new = match old {
            None if o.xx => return Ok(Incr::Skipped),
            None => delta,
            Some(_) if o.nx => return Ok(Incr::Skipped),
            Some(old) => {
                let new = old + delta;
                if new.is_nan() {
                    return Ok(Incr::NotANumber);
                }
                if (o.gt && new <= old) || (o.lt && new >= old) {
                    return Ok(Incr::Skipped);
                }
                new
            }
        };
        let l = Limits::current();
        let seed = self.seed;
        let (z, enc, _) = self.zset_mut(key, || encoding::zset_create(1, member.len(), &l))?;
        if old.is_none() {
            *enc = encoding::zset_add(*enc, z.len(), member.len(), &l);
        }
        z.settle(*enc, seed);
        z.insert(member, new);
        Ok(Incr::Score(new))
    }
    fn zrem(&mut self, key: &[u8], members: &[Vec<u8>]) -> Out<i64> {
        let Some(z) = self.zset(key) else {
            return Ok(0);
        };
        let n = members.iter().filter(|m| z.remove(m).is_some()).count();
        self.tidy(key);
        Ok(n as i64)
    }

    fn zscore(&mut self, key: &[u8], member: &[u8]) -> Out<Option<f64>> {
        Ok(self.zset(key).and_then(|z| z.score(member)))
    }

    fn zmscore(&mut self, key: &[u8], members: &[Vec<u8>]) -> Out<Vec<Option<f64>>> {
        let z = self.zset(key);
        Ok(members
            .iter()
            .map(|m| z.as_ref().and_then(|z| z.score(m)))
            .collect())
    }

    fn zcard(&mut self, key: &[u8]) -> Out<i64> {
        Ok(self.zset(key).map_or(0, |z| z.len() as i64))
    }

    /// A listpack comes back whole, in score order, cursor 0, as Redis scans
    /// one.
    fn zscan(&mut self, key: &[u8], cursor: u64, count: usize) -> Out<crate::cursor::Page<f64>> {
        let mut out = Vec::new();
        let next = match self.zset_enc(key) {
            None => 0,
            Some((z, enc)) if enc.is_packed() => {
                out.extend(z.iter().map(|(m, s)| (m.to_vec(), s)));
                0
            }
            Some((z, _)) => z.scan(cursor, count, |m, s| out.push((m.to_vec(), s))),
        };
        Ok((next, out))
    }

    fn zcount(&mut self, key: &[u8], min: ScoreBound, max: ScoreBound) -> Out<i64> {
        Ok(self.zset(key).map_or(0, |z| {
            z.score_end(&max).saturating_sub(z.score_start(&min)) as i64
        }))
    }

    fn zlexcount(&mut self, key: &[u8], min: &LexBound, max: &LexBound) -> Out<i64> {
        Ok(self.zset(key).map_or(0, |z| {
            z.lex_end(max).saturating_sub(z.lex_start(min)) as i64
        }))
    }

    fn zrank(&mut self, key: &[u8], member: &[u8], rev: bool) -> Out<Option<(i64, f64)>> {
        let Some(z) = self.zset(key) else {
            return Ok(None);
        };
        let (Some(r), Some(s)) = (z.rank(member), z.score(member)) else {
            return Ok(None);
        };
        let r = if rev { z.len() - 1 - r } else { r };
        Ok(Some((r as i64, s)))
    }

    fn zrange_index(
        &mut self,
        key: &[u8],
        start: i64,
        stop: i64,
        rev: bool,
    ) -> Out<Vec<(Vec<u8>, f64)>> {
        let Some(z) = self.zset(key) else {
            return Ok(Vec::new());
        };
        let Some((s, e)) = range_bounds(start, stop, z.len()) else {
            return Ok(Vec::new());
        };
        // Under REV the indexes count from the high end.
        let (lo, hi) = if rev {
            (z.len() - 1 - e, z.len() - s)
        } else {
            (s, e + 1)
        };
        Ok(Self::zwindow(z, lo, hi, rev, None))
    }

    fn zrange_score(
        &mut self,
        key: &[u8],
        min: ScoreBound,
        max: ScoreBound,
        rev: bool,
        limit: Option<(i64, i64)>,
    ) -> Out<Vec<(Vec<u8>, f64)>> {
        let Some(z) = self.zset(key) else {
            return Ok(Vec::new());
        };
        Ok(Self::zwindow(
            z,
            z.score_start(&min),
            z.score_end(&max),
            rev,
            limit,
        ))
    }

    fn zrange_lex(
        &mut self,
        key: &[u8],
        min: &LexBound,
        max: &LexBound,
        rev: bool,
        limit: Option<(i64, i64)>,
    ) -> Out<Vec<Vec<u8>>> {
        let Some(z) = self.zset(key) else {
            return Ok(Vec::new());
        };
        let items = Self::zwindow(z, z.lex_start(min), z.lex_end(max), rev, limit);
        Ok(items.into_iter().map(|(m, _)| m).collect())
    }

    fn zpop(&mut self, key: &[u8], n: i64, min: bool) -> Out<Vec<(Vec<u8>, f64)>> {
        let Some(z) = self.zset(key) else {
            return Ok(Vec::new());
        };
        let n = (n.max(0) as usize).min(z.len());
        let picked = if min {
            Self::zwindow(z, 0, n, false, None)
        } else {
            Self::zwindow(z, z.len() - n, z.len(), true, None)
        };
        for (m, _) in &picked {
            z.remove(m);
        }
        self.tidy(key);
        Ok(picked)
    }

    /// `zrandmemberWithCountCommand`: a count covering the sorted set
    /// returns all of it from the highest score down, as Redis's iterator
    /// walks it, and a listpack gives a random choice in its order; otherwise
    /// the choice comes in random order.
    fn zrandmember(&mut self, key: &[u8], n: i64) -> Out<Vec<(Vec<u8>, f64)>> {
        let Some((z, enc)) = self.zset_enc(key) else {
            return Ok(Vec::new());
        };
        if n > 1 && n as usize >= z.len() {
            let mut all: Vec<(Vec<u8>, f64)> = z.iter().map(|(m, s)| (m.to_vec(), s)).collect();
            all.reverse();
            return Ok(all);
        }
        if n > 1 && *enc == Enc::Listpack {
            let mut ranks = random_picks(z.len(), n);
            ranks.sort_unstable();
            let mut want = ranks.into_iter().peekable();
            let mut out = Vec::new();
            for (rank, (m, s)) in z.iter().enumerate() {
                if want.peek() == Some(&rank) {
                    want.next();
                    out.push((m.to_vec(), s));
                }
            }
            return Ok(out);
        }
        Ok(random_picks(z.len(), n)
            .into_iter()
            .filter_map(|i| z.nth_unordered(i).map(|(m, s)| (m.to_vec(), s)))
            .collect())
    }

    fn zremrange_rank(&mut self, key: &[u8], start: i64, stop: i64) -> Out<i64> {
        Ok(self.zremove(key, |z| {
            range_bounds(start, stop, z.len()).map_or((0, 0), |(s, e)| (s, e + 1))
        }))
    }

    fn zremrange_score(&mut self, key: &[u8], min: ScoreBound, max: ScoreBound) -> Out<i64> {
        Ok(self.zremove(key, |z| (z.score_start(&min), z.score_end(&max))))
    }

    fn zremrange_lex(&mut self, key: &[u8], min: &LexBound, max: &LexBound) -> Out<i64> {
        Ok(self.zremove(key, |z| (z.lex_start(min), z.lex_end(max))))
    }

    // ── lists ──

    fn lpush(
        &mut self,
        key: &[u8],
        values: &[Vec<u8>],
        left: bool,
        only_existing: bool,
    ) -> Out<i64> {
        if only_existing && self.list(key).is_none() {
            return Ok(0);
        }
        let l = self.list_mut(key)?;
        for v in values {
            if left {
                l.push_front(v)
            } else {
                l.push_back(v)
            }
        }
        Ok(l.len() as i64)
    }

    fn lpop(&mut self, key: &[u8], n: i64, left: bool) -> Out<Vec<Vec<u8>>> {
        let Some(l) = self.list(key) else {
            return Ok(Vec::new());
        };
        let mut out = Vec::new();
        for _ in 0..n.max(0) {
            match if left { l.pop_front() } else { l.pop_back() } {
                Some(v) => out.push(v),
                None => break,
            }
        }
        self.tidy(key);
        Ok(out)
    }

    fn llen(&mut self, key: &[u8]) -> Out<i64> {
        Ok(self.list(key).map_or(0, |l| l.len() as i64))
    }

    fn lrange(&mut self, key: &[u8], start: i64, stop: i64) -> Out<Vec<Vec<u8>>> {
        let Some(l) = self.list(key) else {
            return Ok(Vec::new());
        };
        let Some((s, e)) = range_bounds(start, stop, l.len()) else {
            return Ok(Vec::new());
        };
        Ok(l.iter()
            .skip(s)
            .take(e - s + 1)
            .map(<[u8]>::to_vec)
            .collect())
    }

    fn lindex(&mut self, key: &[u8], index: i64) -> Out<Option<Vec<u8>>> {
        let Some(l) = self.list(key) else {
            return Ok(None);
        };
        Ok(Self::list_index(l.len(), index)
            .and_then(|i| l.get(i))
            .map(<[u8]>::to_vec))
    }

    fn lset(&mut self, key: &[u8], index: i64, value: &[u8]) -> Out<LSet> {
        let Some(l) = self.list(key) else {
            return Ok(LSet::NoKey);
        };
        Ok(match Self::list_index(l.len(), index) {
            Some(i) if l.set(i, value) => LSet::Done,
            _ => LSet::OutOfRange,
        })
    }

    fn linsert(&mut self, key: &[u8], before: bool, pivot: &[u8], value: &[u8]) -> Out<i64> {
        let Some(l) = self.list(key) else {
            return Ok(0);
        };
        let Some(at) = l.iter().position(|v| v == pivot) else {
            return Ok(-1);
        };
        l.insert(if before { at } else { at + 1 }, value);
        Ok(l.len() as i64)
    }

    fn lrem(&mut self, key: &[u8], count: i64, value: &[u8]) -> Out<i64> {
        let Some(l) = self.list(key) else {
            return Ok(0);
        };
        let matches: Vec<usize> = l
            .iter()
            .enumerate()
            .filter(|(_, v)| *v == value)
            .map(|(i, _)| i)
            .collect();
        let limit = if count == 0 {
            matches.len()
        } else {
            (count.unsigned_abs() as usize).min(matches.len())
        };
        let doomed: std::collections::HashSet<usize> = if count < 0 {
            matches.iter().rev().take(limit).copied().collect()
        } else {
            matches.iter().take(limit).copied().collect()
        };
        l.retain_indexed(|i, _| !doomed.contains(&i));
        self.tidy(key);
        Ok(doomed.len() as i64)
    }

    fn ltrim(&mut self, key: &[u8], start: i64, stop: i64) -> Out<()> {
        let Some(l) = self.list(key) else {
            return Ok(());
        };
        match range_bounds(start, stop, l.len()) {
            Some((s, e)) => l.trim(s, e),
            None => {
                self.keys.remove(key);
            }
        }
        Ok(())
    }

    fn lmove(
        &mut self,
        src: &[u8],
        dst: &[u8],
        src_left: bool,
        dst_left: bool,
    ) -> Out<Option<Vec<u8>>> {
        let Some(l) = self.list(src) else {
            return Ok(None);
        };
        let Some(v) = (if src_left {
            l.pop_front()
        } else {
            l.pop_back()
        }) else {
            return Ok(None);
        };
        // Pushed before the source is tidied: onto itself, a one-element list
        // must come back round rather than be dropped and lose its TTL.
        let d = self.list_mut(dst)?;
        if dst_left {
            d.push_front(&v)
        } else {
            d.push_back(&v)
        }
        self.tidy(src);
        Ok(Some(v))
    }

    fn lpos(
        &mut self,
        key: &[u8],
        element: &[u8],
        rank: i64,
        count: Option<i64>,
        maxlen: i64,
    ) -> Out<Vec<i64>> {
        let Some(l) = self.list(key) else {
            return Ok(Vec::new());
        };
        // Read once, then indexed from either end: a packed list has no
        // index, and reading it per position would be quadratic.
        let all: Vec<&[u8]> = l.iter().collect();
        let len = all.len();
        let want = match count {
            None => 1,
            Some(0) => usize::MAX,
            Some(n) => n as usize,
        };
        let scan = if maxlen == 0 {
            len
        } else {
            (maxlen as usize).min(len)
        };
        let order: Box<dyn Iterator<Item = usize>> = if rank > 0 {
            Box::new(0..scan)
        } else {
            Box::new((len - scan..len).rev())
        };
        let mut skip = rank.unsigned_abs().saturating_sub(1);
        let mut out = Vec::new();
        for i in order {
            if all.get(i).is_some_and(|v| *v == element) {
                if skip > 0 {
                    skip -= 1;
                    continue;
                }
                out.push(i as i64);
                if out.len() >= want {
                    break;
                }
            }
        }
        Ok(out)
    }
}

impl<A: Allocator + Clone> crate::stream::StreamStore for Db<A> {
    fn load(&mut self, key: &[u8]) -> Result<Option<crate::stream::Stream>, Response> {
        match self.entry(key).map(|e| &e.value) {
            None => Ok(None),
            Some(Value::Stream(v)) => crate::stream::Stream::decode(v)
                .map(Some)
                .ok_or_else(|| Response::Error("ERR corrupt stream value".into())),
            Some(_) => Err(crate::stream::not_stream()),
        }
    }

    /// Replace the stream's value, keeping the key's deadline.
    fn store(&mut self, key: &[u8], s: &crate::stream::Stream) -> Result<(), Response> {
        let deadline = self.entry(key).map_or(0, |e| e.deadline());
        let v = self.bytes(&s.encode());
        self.put(key, Value::Stream(v), deadline);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::commands::Command;
    use allocator_api2::alloc::Global;

    fn db() -> Db<Global> {
        Db::new_in(Seed(5, 6), Global)
    }

    /// Run a command line through the shared command code against `db`.
    fn run(db: &mut Db<Global>, line: &str) -> Response {
        let parts: Vec<Vec<u8>> = line.split(' ').map(|p| p.as_bytes().to_vec()).collect();
        let cmd = Command::parse(parts).unwrap_or_else(|e| panic!("{line}: {e}"));
        crate::store::run(&cmd, db).unwrap_or_else(|| panic!("{line}: not a store command"))
    }

    fn int(r: Response) -> i64 {
        match r {
            Response::Integer(n) => n,
            other => panic!("not an integer: {other:?}"),
        }
    }

    fn bulks(r: Response) -> Vec<String> {
        match r {
            Response::Array(v) => v
                .into_iter()
                .map(|b| String::from_utf8(b.unwrap_or_default()).unwrap())
                .collect(),
            other => panic!("not an array: {other:?}"),
        }
    }

    /// Measured in place, a key's size is what serialising a copy of it
    /// gives, so `MEMORY USAGE` and `redis.memory_top_keys` agree with what
    /// `MEMORY USAGE` answered when it copied; and a page of sizes carries
    /// each key's element count without copying any element.
    #[test]
    fn a_key_measured_in_place_is_its_dump_measured() {
        let mut d = db();
        let long = "y".repeat(300);
        for line in [
            "SET s:int 12345",
            "SET s:short hello",
            &format!("SET s:long {long}"),
            "RPUSH l a b c 77",
            "SADD si 1 2 70000",
            "SADD sl a b c",
            &format!("SADD sh {long} x"),
            "HSET hl f v g 12",
            &format!("HSET hh f {long}"),
            "HSET ht f v g w",
            "HPEXPIRE ht 100000 FIELDS 1 f",
            "ZADD zl 1 a 2.5 b",
            &format!("ZADD zs 1 {long} 2 c"),
        ] {
            run(&mut d, line);
        }
        let xadd = ["XADD", "x", "1-1", "f", "v"].map(|p| p.as_bytes().to_vec());
        match Command::parse(xadd) {
            Ok(Command::Stream(c)) => c.run(&mut d),
            _ => panic!("XADD is a stream command"),
        };
        let (_, page) = d.measure_page(0, 1000);
        assert_eq!(page.len(), 13);
        for m in &page {
            let (dump, _) = d.dump(&m.key).unwrap();
            let want = crate::rdb::serialize(&dump).len();
            assert_eq!(d.payload_len(&m.key), Some(want), "{:?}", m.key);
            assert_eq!(m.bytes, crate::commands::memory_usage(&m.key, want));
        }
        let elements = |k: &[u8]| page.iter().find(|m| m.key == k).unwrap().elements;
        assert_eq!(elements(b"s:long"), 300);
        assert_eq!(elements(b"s:int"), 5);
        assert_eq!(elements(b"l"), 4);
        assert_eq!(elements(b"hh"), 1);
        assert_eq!(elements(b"x"), 1);
        assert_eq!(d.payload_len(b"none"), None);
    }

    #[test]
    fn strings_count_and_expire() {
        let mut d = db();
        assert_eq!(int(run(&mut d, "INCRBY n 5")), 5);
        assert_eq!(int(run(&mut d, "INCR n")), 6);
        assert!(matches!(run(&mut d, "APPEND n x"), Response::Integer(2)));
        assert!(matches!(run(&mut d, "INCR n"), Response::Error(_)));
        assert!(matches!(run(&mut d, "SET k v EX 100"), Response::Ok));
        assert_eq!(int(run(&mut d, "TTL k")), 100);
        assert!(matches!(run(&mut d, "SET k v2 KEEPTTL"), Response::Ok));
        assert_eq!(int(run(&mut d, "TTL k")), 100);
        assert!(matches!(run(&mut d, "SET k v3 NX"), Response::Null));
        assert_eq!(int(run(&mut d, "PEXPIRE k -1")), 1);
        assert_eq!(int(run(&mut d, "EXISTS k")), 0);
        assert_eq!(int(run(&mut d, "SETRANGE r 3 ab")), 5);
        assert!(matches!(run(&mut d, "GET r"), Response::BulkString(v) if v == b"\0\0\0ab"));
        assert_eq!(int(run(&mut d, "SETBIT b 9 1")), 0);
        assert_eq!(int(run(&mut d, "GETBIT b 9")), 1);
    }

    #[test]
    fn hashes_sets_and_lists() {
        let mut d = db();
        assert_eq!(int(run(&mut d, "HSET h a 1 b 2 a 3")), 2);
        assert!(matches!(run(&mut d, "HGET h a"), Response::BulkString(v) if v == b"3"));
        assert_eq!(int(run(&mut d, "HINCRBY h a 4")), 7);
        assert_eq!(int(run(&mut d, "HDEL h a b")), 2);
        assert_eq!(int(run(&mut d, "EXISTS h")), 0, "an emptied hash is gone");

        assert_eq!(int(run(&mut d, "SADD s a b c")), 3);
        assert_eq!(int(run(&mut d, "SADD t b c d")), 3);
        let mut inter = bulks(run(&mut d, "SINTER s t"));
        inter.sort();
        assert_eq!(inter, ["b", "c"]);
        assert_eq!(int(run(&mut d, "SDIFFSTORE u s t")), 1);
        assert_eq!(bulks(run(&mut d, "SMEMBERS u")), ["a"]);
        assert_eq!(int(run(&mut d, "SMOVE u t a")), 1);
        assert_eq!(int(run(&mut d, "EXISTS u")), 0);

        assert_eq!(int(run(&mut d, "RPUSH l a b c")), 3);
        assert_eq!(int(run(&mut d, "LPUSH l z")), 4);
        assert_eq!(bulks(run(&mut d, "LRANGE l 0 -1")), ["z", "a", "b", "c"]);
        assert_eq!(int(run(&mut d, "LINSERT l BEFORE b x")), 5);
        assert_eq!(int(run(&mut d, "RPUSH l a")), 6);
        assert_eq!(int(run(&mut d, "LREM l -1 a")), 1);
        assert_eq!(
            bulks(run(&mut d, "LRANGE l 0 -1")),
            ["z", "a", "x", "b", "c"]
        );
        assert!(
            matches!(run(&mut d, "LMOVE l l LEFT RIGHT"), Response::BulkString(v) if v == b"z")
        );
        assert_eq!(bulks(run(&mut d, "LRANGE l -2 -1")), ["c", "z"]);
        assert!(matches!(run(&mut d, "LPOS l c"), Response::Integer(3)));
        assert!(matches!(run(&mut d, "LTRIM l 1 2"), Response::Ok));
        assert_eq!(bulks(run(&mut d, "LRANGE l 0 -1")), ["x", "b"]);
    }

    #[test]
    fn sorted_sets_rank_range_and_pop() {
        let mut d = db();
        assert_eq!(int(run(&mut d, "ZADD z 1 a 2 b 3 c 4 d")), 4);
        assert_eq!(int(run(&mut d, "ZADD z GT CH 0 a 5 b")), 1);
        assert_eq!(bulks(run(&mut d, "ZRANGE z 0 -1")), ["a", "c", "d", "b"]);
        assert_eq!(bulks(run(&mut d, "ZRANGE z 0 1 REV")), ["b", "d"]);
        assert_eq!(bulks(run(&mut d, "ZRANGEBYSCORE z (1 4 LIMIT 1 -1")), ["d"]);
        assert_eq!(int(run(&mut d, "ZCOUNT z -inf +inf")), 4);
        assert!(matches!(run(&mut d, "ZRANK z b"), Response::Integer(3)));
        assert!(matches!(run(&mut d, "ZREVRANK z b"), Response::Integer(0)));
        assert_eq!(bulks(run(&mut d, "ZPOPMIN z 2")), ["a", "1", "c", "3"]);
        assert_eq!(int(run(&mut d, "ZREMRANGEBYSCORE z 0 10")), 2);
        assert_eq!(int(run(&mut d, "EXISTS z")), 0);
    }

    fn encoding(d: &mut Db<Global>, key: &str) -> String {
        match run(d, &format!("OBJECT ENCODING {key}")) {
            Response::BulkString(v) => String::from_utf8(v).unwrap(),
            other => panic!("not a bulk string: {other:?}"),
        }
    }

    fn args(prefix: &str, items: impl Iterator<Item = String>) -> String {
        std::iter::once(prefix.to_string())
            .chain(items)
            .collect::<Vec<_>>()
            .join(" ")
    }

    /// What Redis 7.2 answers, observed: a listpack keeps insertion order
    /// through deletes and updates, and once converted stays converted.
    #[test]
    fn hashes_keep_insertion_order_and_their_encoding() {
        let mut d = db();
        run(&mut d, "HSET h c 1 a 2 b 3");
        run(&mut d, "HDEL h a");
        run(&mut d, "HSET h d 4");
        run(&mut d, "HSET h c 9");
        assert_eq!(bulks(run(&mut d, "HKEYS h")), ["c", "b", "d"]);
        assert_eq!(bulks(run(&mut d, "HVALS h")), ["9", "3", "4"]);
        assert_eq!(encoding(&mut d, "h"), "listpack");
        // HSCAN returns a listpack whole, whatever COUNT asks for.
        match run(&mut d, "HSCAN h 0 COUNT 1") {
            Response::ScanResult { cursor, keys } => assert_eq!((cursor, keys.len()), (0, 6)),
            other => panic!("{other:?}"),
        }
        // A field named twice in one HSET stays where it was first named.
        run(&mut d, "HSET n x 1 y 2 x 3");
        assert_eq!(bulks(run(&mut d, "HGETALL n")), ["x", "3", "y", "2"]);

        run(
            &mut d,
            &args("HSET big", (0..513).map(|i| format!("f{i} v"))),
        );
        assert_eq!(encoding(&mut d, "big"), "hashtable");
        run(&mut d, &args("HDEL big", (3..513).map(|i| format!("f{i}"))));
        assert_eq!(encoding(&mut d, "big"), "hashtable");
        run(&mut d, "HSET long a 1");
        run(&mut d, &format!("HSET long b {}", "x".repeat(65)));
        run(&mut d, "HDEL long b");
        assert_eq!(encoding(&mut d, "long"), "hashtable");
        run(&mut d, &format!("HINCRBY inc {} 1", "f".repeat(65)));
        assert_eq!(encoding(&mut d, "inc"), "hashtable");
    }

    #[test]
    fn sets_follow_intset_listpack_and_hashtable_order() {
        let mut d = db();
        run(&mut d, "SADD s 5 -3 100 2");
        assert_eq!(bulks(run(&mut d, "SMEMBERS s")), ["-3", "2", "5", "100"]);
        assert_eq!(encoding(&mut d, "s"), "intset");
        // A string converts it: the integers keep their sorted order.
        run(&mut d, "SADD s x 1");
        assert_eq!(encoding(&mut d, "s"), "listpack");
        assert_eq!(
            bulks(run(&mut d, "SMEMBERS s")),
            ["-3", "2", "5", "100", "x", "1"]
        );
        run(&mut d, "SREM s x 100");
        assert_eq!(bulks(run(&mut d, "SMEMBERS s")), ["-3", "2", "5", "1"]);
        assert_eq!(encoding(&mut d, "s"), "listpack");
        // SUNION builds its own set: integers alone come back sorted.
        assert_eq!(bulks(run(&mut d, "SUNION s")), ["-3", "1", "2", "5"]);
        assert_eq!(int(run(&mut d, "SINTERSTORE t s s")), 4);
        assert_eq!(encoding(&mut d, "t"), "intset");

        run(&mut d, "SADD l c a b d");
        run(&mut d, "SREM l a");
        run(&mut d, "SADD l e");
        assert_eq!(bulks(run(&mut d, "SMEMBERS l")), ["c", "b", "d", "e"]);
        // A whole-set SRANDMEMBER and SPOP come back in order.
        assert_eq!(bulks(run(&mut d, "SRANDMEMBER l 10")), ["c", "b", "d", "e"]);
        let chosen = bulks(run(&mut d, "SRANDMEMBER l 2"));
        let order = ["c", "b", "d", "e"];
        let pos: Vec<usize> = chosen
            .iter()
            .map(|m| order.iter().position(|o| o == m).unwrap())
            .collect();
        assert!(pos[0] < pos[1], "{chosen:?} is not in the set's order");

        for (key, first) in [("i", "1"), ("w", "w")] {
            run(
                &mut d,
                &args(
                    &format!("SADD {key} {first}"),
                    (2..=600).map(|i| i.to_string()),
                ),
            );
            assert_eq!(encoding(&mut d, key), "hashtable");
            run(
                &mut d,
                &args(&format!("SREM {key}"), (4..=600).map(|i| i.to_string())),
            );
            assert_eq!(encoding(&mut d, key), "hashtable");
        }
        // SADD sizes a set by the members named, repeats included.
        run(&mut d, &args("SADD dup", (0..200).map(|_| "a".to_string())));
        assert_eq!(encoding(&mut d, "dup"), "hashtable");
        // Popping most of a hash table leaves a listpack.
        run(&mut d, &args("SADD pop", (0..300).map(|i| format!("m{i}"))));
        assert_eq!(bulks(run(&mut d, "SPOP pop 290")).len(), 290);
        assert_eq!(encoding(&mut d, "pop"), "listpack");
    }

    #[test]
    fn sorted_sets_stay_skiplists_and_scan_whole_as_listpacks() {
        let mut d = db();
        run(&mut d, "ZADD z 2 b 1 a 3 c");
        assert_eq!(encoding(&mut d, "z"), "listpack");
        match run(&mut d, "ZSCAN z 0 COUNT 1") {
            Response::ScanResult { keys, .. } => assert_eq!(
                keys.into_iter()
                    .map(|k| String::from_utf8(k.unwrap()).unwrap())
                    .collect::<Vec<_>>(),
                ["a", "1", "b", "2", "c", "3"]
            ),
            other => panic!("{other:?}"),
        }
        run(
            &mut d,
            &args("ZADD big", (0..129).map(|i| format!("{i} m{i}"))),
        );
        assert_eq!(encoding(&mut d, "big"), "skiplist");
        run(&mut d, "ZREMRANGEBYRANK big 0 100");
        assert_eq!(encoding(&mut d, "big"), "skiplist");
        run(&mut d, &format!("ZADD long 1 a 2 {}", "x".repeat(65)));
        run(&mut d, &format!("ZREM long {}", "x".repeat(65)));
        assert_eq!(encoding(&mut d, "long"), "skiplist");
        // Updating members already there converts nothing.
        run(
            &mut d,
            &args("ZADD up", (0..100).map(|i| format!("{i} m{i}"))),
        );
        run(
            &mut d,
            &args("ZADD up", (0..50).map(|i| format!("{} m{i}", i + 1000))),
        );
        assert_eq!(encoding(&mut d, "up"), "listpack");
    }

    #[test]
    fn a_dump_carries_the_order_and_the_encoding() {
        let mut d = db();
        run(&mut d, "SADD s a 3 1");
        run(&mut d, "SREM s a");
        let (dump, _) = d.dump(b"s").unwrap();
        d.restore(b"t", &dump, 0);
        assert_eq!(bulks(run(&mut d, "SMEMBERS t")), ["3", "1"]);
        assert_eq!(encoding(&mut d, "t"), "listpack");
        run(&mut d, &args("HSET h", (0..600).map(|i| format!("f{i} v"))));
        run(&mut d, &args("HDEL h", (2..600).map(|i| format!("f{i}"))));
        let (dump, _) = d.dump(b"h").unwrap();
        d.restore(b"g", &dump, 0);
        assert_eq!(encoding(&mut d, "g"), "hashtable");
        // RENAME moves the entry, encoding and all.
        run(&mut d, "RENAME g g2");
        assert_eq!(encoding(&mut d, "g2"), "hashtable");
    }

    #[test]
    fn keyspace_rename_and_dump_round_trip() {
        let mut d = db();
        run(&mut d, "RPUSH l a b");
        run(&mut d, "PEXPIRE l 100000");
        assert!(matches!(run(&mut d, "RENAME l m"), Response::Ok));
        assert_eq!(int(run(&mut d, "EXISTS l")), 0);
        assert!(int(run(&mut d, "PTTL m")) > 0);
        let (dump, deadline) = d.dump(b"m").unwrap();
        d.restore(b"n", &dump, deadline);
        assert_eq!(bulks(run(&mut d, "LRANGE n 0 -1")), ["a", "b"]);
        assert_eq!(int(run(&mut d, "DBSIZE")), 2);
        assert_eq!(d.keyspace().unwrap(), (2, 2));
        d.set_deadline(b"n", 1);
        assert_eq!(d.sweep_expired(true), (1, vec![b"n".to_vec()]));
        assert_eq!(d.evict_random(false), Some(b"m".to_vec()));
        assert_eq!(int(run(&mut d, "DBSIZE")), 0);
    }

    const LFU: Tracking = Tracking::Lfu {
        log_factor: 10,
        decay_time: 1,
    };

    fn under(touch: bool, tracking: Tracking) {
        lru::set_access(lru::Access { touch, tracking });
    }

    /// Which form a string key's value is held in.
    fn form(d: &mut Db<Global>, key: &str) -> &'static str {
        match &d.keys.get(key.as_bytes()).expect("the key").value {
            Value::Int(_) => "int",
            Value::Short { .. } => "short",
            Value::Str(_) => "buffer",
            _ => "not a string",
        }
    }

    fn bulk(r: Response) -> Vec<u8> {
        match r {
            Response::BulkString(b) => b,
            other => panic!("not a bulk string: {other:?}"),
        }
    }

    /// A string is held as a number only when its bytes are the number's
    /// canonical spelling, in the value when short, in a buffer otherwise;
    /// every form gives back exactly the bytes written.
    #[test]
    fn a_string_is_held_in_its_narrowest_form_and_reads_back_exactly() {
        let mut d = db();
        let long = "x".repeat(SHORT + 1);
        let edge = "y".repeat(SHORT);
        for (value, want) in [
            ("42", "int"),
            ("-7", "int"),
            ("0", "int"),
            ("9223372036854775807", "int"),
            ("-9223372036854775808", "int"),
            // Not canonical, or not an i64: text, as Redis keeps them.
            ("007", "short"),
            ("+1", "short"),
            ("-0", "short"),
            (" 1", "short"),
            ("9223372036854775808", "short"),
            ("hello", "short"),
            ("", "short"),
            (edge.as_str(), "short"),
            (long.as_str(), "buffer"),
        ] {
            let parts = vec![b"SET".to_vec(), b"k".to_vec(), value.as_bytes().to_vec()];
            crate::store::run(&Command::parse(parts).unwrap(), &mut d);
            assert_eq!(form(&mut d, "k"), want, "{value:?}");
            assert_eq!(bulk(run(&mut d, "GET k")), value.as_bytes(), "{value:?}");
            assert_eq!(
                int(run(&mut d, "STRLEN k")),
                value.len() as i64,
                "{value:?}"
            );
        }
    }

    /// INCR works on a number in place; writes in place widen the value and
    /// narrow it again to what the result fits.
    #[test]
    fn writes_in_place_widen_and_narrow_a_string() {
        let mut d = db();
        run(&mut d, "SET n 10");
        assert_eq!(int(run(&mut d, "INCRBY n 5")), 15);
        assert_eq!(form(&mut d, "n"), "int");
        run(&mut d, "SET n 007");
        assert!(
            matches!(run(&mut d, "INCR n"), Response::Error(e) if e.contains("not an integer"))
        );
        assert_eq!(form(&mut d, "n"), "short");
        run(&mut d, "SET n 9223372036854775807");
        assert!(
            matches!(run(&mut d, "INCR n"), Response::Error(_)),
            "overflow"
        );
        assert_eq!(bulk(run(&mut d, "GET n")), b"9223372036854775807");
        // A missing key counts from 0 and is held as the number.
        assert_eq!(int(run(&mut d, "INCR fresh")), 1);
        assert_eq!(form(&mut d, "fresh"), "int");
        // APPEND turns a number into text, and text into a number.
        run(&mut d, "SET a 12");
        assert_eq!(int(run(&mut d, "APPEND a 3")), 3);
        assert_eq!(form(&mut d, "a"), "int");
        assert_eq!(bulk(run(&mut d, "GET a")), b"123");
        run(&mut d, "APPEND a x");
        assert_eq!(form(&mut d, "a"), "short");
        assert_eq!(bulk(run(&mut d, "GET a")), b"123x");
        // Past SHORT it moves to a buffer, and back below it to the value.
        let grow = "z".repeat(SHORT);
        run(&mut d, &format!("APPEND a {grow}"));
        assert_eq!(form(&mut d, "a"), "buffer");
        run(&mut d, "SET r abc");
        run(&mut d, "SETRANGE r 1 99");
        assert_eq!(bulk(run(&mut d, "GET r")), b"a99");
        assert_eq!(form(&mut d, "r"), "short");
        run(&mut d, "SET r 1000");
        run(&mut d, "SETRANGE r 0 2");
        assert_eq!(bulk(run(&mut d, "GET r")), b"2000");
        assert_eq!(form(&mut d, "r"), "int");
        // INCRBYFLOAT writes text, held as a number when it is one.
        run(&mut d, "SET f 1.5");
        run(&mut d, "INCRBYFLOAT f 0.5");
        assert_eq!(bulk(run(&mut d, "GET f")), b"2");
        assert_eq!(form(&mut d, "f"), "int");
        // A number survives DUMP and RESTORE as the same bytes and form.
        run(&mut d, "SET big 123456");
        let (dump, _) = d.dump(b"big").unwrap();
        d.restore(b"copy", &dump, 0);
        assert_eq!(form(&mut d, "copy"), "int");
        assert_eq!(bulk(run(&mut d, "GET copy")), b"123456");
    }

    #[test]
    fn lookups_touch_and_notouch_lookups_do_not() {
        let mut d = db();
        under(true, LFU);
        run(&mut d, "SET k v");
        let field = |d: &mut Db<Global>| d.access_of(b"k").unwrap().0;
        assert_eq!(field(&mut d) & 255, 5, "a new key starts at LFU_INIT_VAL");
        // At 5 any access increments.
        run(&mut d, "GET k");
        assert_eq!(field(&mut d) & 255, 6);
        // EXISTS, TYPE and TTL look without touching.
        for c in ["EXISTS k", "TYPE k", "TTL k", "PTTL k"] {
            run(&mut d, c);
        }
        assert_eq!(field(&mut d) & 255, 6);
        // An overwrite keeps the field its lookup updated.
        let before = field(&mut d) & 255;
        run(&mut d, "SET k w");
        assert!(field(&mut d) & 255 >= before);
        // No touching at all: GET leaves it.
        under(false, LFU);
        let held = field(&mut d);
        run(&mut d, "GET k");
        assert_eq!(field(&mut d), held);
        // A rename carries the field.
        run(&mut d, "RENAME k k2");
        assert_eq!(d.access_of(b"k2").unwrap().0, held);
        under(false, Tracking::Lru);
    }

    #[test]
    fn volatile_sampling_sees_only_keys_with_a_deadline() {
        let mut d = db();
        under(false, Tracking::Lru);
        for i in 0..200 {
            run(&mut d, &format!("SET p{i} v"));
        }
        for i in 0..5 {
            run(&mut d, &format!("SET t{i} v EX 1000"));
        }
        assert_eq!(d.evictable(true), 5);
        let mut out = Vec::new();
        d.sample(true, 50, Score::Deadline, &mut out);
        assert_eq!(out.len(), 5);
        assert!(out.iter().all(|s| s.key.starts_with(b"t")));
        assert!(
            !d.evict_key(b"p1", true),
            "volatile-* never takes a persistent key"
        );
        assert!(d.evict_key(b"t1", true));
        while d.evict_random(true).is_some() {}
        assert_eq!(int(run(&mut d, "DBSIZE")), 200);
        // PERSIST takes a key out of the volatile set, EXPIRE puts it in.
        run(&mut d, "EXPIRE p3 100");
        run(&mut d, "EXPIRE p4 100");
        run(&mut d, "PERSIST p3");
        assert_eq!(d.evict_random(true), Some(b"p4".to_vec()));
        assert_eq!(d.evict_random(true), None);
    }

    fn ints(r: Response) -> Vec<i64> {
        match r {
            Response::IntegerArray(v) => v,
            other => panic!("not an integer array: {other:?}"),
        }
    }

    /// Every key pays for the widest kind of value, so the wide ones are
    /// boxed (a sorted set, a hash or set past its packing) and field TTLs
    /// live in a box a hash without them leaves empty. A value is a packed
    /// hash's buffer, its encoding and that empty box. It was 104 bytes, and
    /// a key 120, before the boxing (56 and 72 before a large list's `Deque`
    /// was boxed too); a change that widens them shows here.
    #[test]
    fn a_value_is_as_narrow_as_a_packed_hash() {
        assert_eq!(std::mem::size_of::<Fields<Global>>(), 32);
        assert_eq!(std::mem::size_of::<Members<Global>>(), 32);
        assert_eq!(std::mem::size_of::<Value<Global>>(), 48);
        assert_eq!(std::mem::size_of::<Entry<Global>>(), 64);
    }

    #[test]
    fn hexpire_sets_reads_and_clears_field_deadlines() {
        let mut d = db();
        assert_eq!(ints(run(&mut d, "HEXPIRE h 10 FIELDS 2 a b")), [-2, -2]);
        assert_eq!(ints(run(&mut d, "HTTL h FIELDS 1 a")), [-2]);
        run(&mut d, "HSET h c 1 a 2 b 3");
        assert_eq!(ints(run(&mut d, "HTTL h FIELDS 2 a x")), [-1, -2]);
        assert_eq!(ints(run(&mut d, "HPERSIST h FIELDS 1 a")), [-1]);
        // A deadline leaves the listpack a listpack, in its order.
        assert_eq!(ints(run(&mut d, "HEXPIRE h 100 FIELDS 2 b x")), [1, -2]);
        assert_eq!(ints(run(&mut d, "HEXPIRE h 50 FIELDS 1 c")), [1]);
        assert_eq!(encoding(&mut d, "h"), "listpack");
        assert_eq!(bulks(run(&mut d, "HKEYS h")), ["c", "a", "b"]);
        assert_eq!(ints(run(&mut d, "HTTL h FIELDS 3 c b a")), [50, 100, -1]);
        let pttl = ints(run(&mut d, "HPTTL h FIELDS 1 b"))[0];
        assert!((99_000..=100_000).contains(&pttl), "{pttl}");
        let at = ints(run(&mut d, "HPEXPIRETIME h FIELDS 1 b"))[0];
        let now = crate::server::now_ms();
        assert!((now + 99_000..=now + 100_000).contains(&at));
        // Seconds are rounded to the nearest.
        assert_eq!(
            ints(run(&mut d, "HEXPIRETIME h FIELDS 1 b"))[0],
            (at + 500) / 1000
        );
        // NX, XX, GT, LT; no deadline counts as an infinite one.
        assert_eq!(ints(run(&mut d, "HEXPIRE h 10 NX FIELDS 2 b a")), [0, 1]);
        assert_eq!(ints(run(&mut d, "HPERSIST h FIELDS 1 a")), [1]);
        assert_eq!(ints(run(&mut d, "HEXPIRE h 10 XX FIELDS 2 b a")), [1, 0]);
        assert_eq!(ints(run(&mut d, "HEXPIRE h 20 GT FIELDS 2 b a")), [1, 0]);
        assert_eq!(ints(run(&mut d, "HEXPIRE h 30 lt FIELDS 2 b a")), [0, 1]);
        assert_eq!(ints(run(&mut d, "HEXPIRE h 25 XX LT FIELDS 2 b a")), [0, 1]);
        assert_eq!(ints(run(&mut d, "HTTL h FIELDS 2 b a")), [20, 25]);
        // Named twice, a field is taken twice.
        assert_eq!(ints(run(&mut d, "HPERSIST h FIELDS 2 c c")), [1, -1]);
        // A write clears a deadline; an increment keeps it; neither moves
        // the field.
        assert_eq!(int(run(&mut d, "HSET h b 9")), 0);
        assert_eq!(ints(run(&mut d, "HTTL h FIELDS 1 b")), [-1]);
        assert_eq!(int(run(&mut d, "HINCRBY h a 1")), 3);
        assert_eq!(ints(run(&mut d, "HTTL h FIELDS 1 a")), [25]);
        assert_eq!(bulks(run(&mut d, "HKEYS h")), ["c", "a", "b"]);
        // A deadline already past deletes the field; the last one the hash.
        assert_eq!(ints(run(&mut d, "HPEXPIREAT h 1 FIELDS 2 a a")), [2, -2]);
        assert_eq!(int(run(&mut d, "HLEN h")), 2);
        assert_eq!(ints(run(&mut d, "HEXPIRE h 0 FIELDS 2 b c")), [2, 2]);
        assert_eq!(int(run(&mut d, "EXISTS h")), 0);
    }

    #[test]
    fn a_line_at_fault_is_refused_whatever_the_key_holds() {
        let mut d = db();
        run(&mut d, "SET s v");
        let err = |d: &mut Db<Global>, line: &str| match run(d, line) {
            Response::Error(e) => e,
            other => panic!("{line}: {other:?}"),
        };
        assert_eq!(
            err(&mut d, "HEXPIRE s 10 FIELDS 2 a"),
            "ERR numfields should be greater than 0 and match the provided number of fields"
        );
        assert_eq!(
            err(&mut d, "HEXPIRE s -1 FIELDS 1 a"),
            "ERR invalid expire time in 'hexpire' command"
        );
        assert_eq!(err(&mut d, "HTTL s FIELD 1 a"), "ERR syntax error");
    }

    /// A hash with a field past its deadline, set in the past by a payload.
    fn with_past_fields(d: &mut Db<Global>, key: &str, fields: &[(&str, i64)], enc: Enc) {
        let pairs = fields
            .iter()
            .map(|(f, _)| (f.as_bytes().to_vec(), b"v".to_vec()))
            .collect();
        let at = fields.iter().map(|(_, t)| *t).collect();
        d.restore(key.as_bytes(), &KeyDump::Hash(pairs, enc, at), 0);
    }

    #[test]
    fn a_field_past_its_deadline_is_hidden_until_it_is_reaped() {
        let mut d = db();
        let past = crate::server::now_ms() - 1_000;
        let later = crate::server::now_ms() + 100_000;
        with_past_fields(
            &mut d,
            "h",
            &[("a", past), ("b", later), ("c", 0)],
            Enc::Listpack,
        );
        assert!(matches!(run(&mut d, "HGET h a"), Response::Null));
        assert_eq!(int(run(&mut d, "HEXISTS h a")), 0);
        assert_eq!(bulks(run(&mut d, "HKEYS h")), ["b", "c"]);
        assert_eq!(ints(run(&mut d, "HTTL h FIELDS 1 a")), [-2]);
        assert_eq!(ints(run(&mut d, "HPERSIST h FIELDS 1 a")), [-2]);
        assert_eq!(ints(run(&mut d, "HEXPIRE h 10 FIELDS 1 a")), [-2]);
        assert_eq!(int(run(&mut d, "HDEL h a")), 0);
        // Still there: HLEN counts it.
        assert_eq!(int(run(&mut d, "HLEN h")), 3);
        // A write takes it as a new field, in its place.
        crate::hfe::take_overwritten();
        assert_eq!(int(run(&mut d, "HSET h a 9")), 1);
        assert_eq!(crate::hfe::take_overwritten(), [b"h".to_vec()]);
        assert_eq!(bulks(run(&mut d, "HKEYS h")), ["a", "b", "c"]);
        assert_eq!(ints(run(&mut d, "HTTL h FIELDS 1 a")), [-1]);
        // A hash whose every field is past its deadline still exists.
        with_past_fields(&mut d, "g", &[("x", past)], Enc::Hashtable);
        assert_eq!(int(run(&mut d, "EXISTS g")), 1);
        assert_eq!(int(run(&mut d, "HLEN g")), 1);
        assert!(bulks(run(&mut d, "HKEYS g")).is_empty());
        // The active cycle reaps them.
        with_past_fields(&mut d, "k", &[("x", past), ("y", 0)], Enc::Hashtable);
        let mut swept = d.sweep_field_ttls();
        swept.sort();
        assert_eq!(swept, [(b"g".to_vec(), 1, true), (b"k".to_vec(), 1, false)]);
        assert!(d.keys.get(b"g").is_none());
        assert_eq!(int(run(&mut d, "HLEN k")), 1);
        // `k` has no deadline left; `h` still has one.
        assert_eq!(d.hashes_with_field_ttls(), 1);
        assert!(d.sweep_field_ttls().is_empty());
        assert_eq!(d.field_ttls.len(), 1);
    }

    #[test]
    fn field_deadlines_move_with_the_key() {
        let mut d = db();
        run(&mut d, "HSET h a 1 b 2");
        run(&mut d, "HEXPIRE h 100 FIELDS 1 b");
        let (dump, _) = d.dump(b"h").unwrap();
        match &dump {
            KeyDump::Hash(pairs, enc, at) => {
                assert_eq!(pairs[0].0, b"a");
                assert_eq!(*enc, Enc::Listpack);
                assert!(at[0] == 0 && at[1] > 0);
            }
            _ => panic!("not a hash"),
        }
        d.restore(b"copy", &dump, 0);
        assert_eq!(ints(run(&mut d, "HTTL copy FIELDS 2 a b")), [-1, 100]);
        assert_eq!(encoding(&mut d, "copy"), "listpack");
        assert!(matches!(run(&mut d, "RENAME h r"), Response::Ok));
        assert_eq!(ints(run(&mut d, "HTTL r FIELDS 2 a b")), [-1, 100]);
        assert_eq!(d.hashes_with_field_ttls(), 2);
        // A hash table keeps them too.
        for i in 0..600 {
            run(&mut d, &format!("HSET big f{i} v"));
        }
        assert_eq!(ints(run(&mut d, "HEXPIRE big 100 FIELDS 1 f7")), [1]);
        assert_eq!(encoding(&mut d, "big"), "hashtable");
        assert_eq!(ints(run(&mut d, "HTTL big FIELDS 1 f7")), [100]);
        run(&mut d, "FLUSHDB");
        assert_eq!(d.hashes_with_field_ttls(), 0);
    }
}
