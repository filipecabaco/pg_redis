//! Small collections packed into one allocation, as Redis packs them into a
//! listpack or an intset.
//!
//! A [`Dict`] spends, per element, a 64-bit hash, an index slot and one
//! allocation per key and value — well over a hundred bytes before the data.
//! A hash of five short fields cost five times what Redis spends on it. While
//! a collection is small enough that Redis would keep it packed
//! (`encoding.rs` decides that, as Redis does), it lives here instead: one
//! buffer of elements, each its length then its bytes. Past the limits it
//! moves to a [`Dict`], and back if Redis would rebuild it packed (`SPOP`).
//!
//! Lookups in a [`Pack`] are linear, which is Redis's own trade: the limits
//! (128 entries of at most 64 bytes by default) keep the walk short, and a
//! short walk with no hashing is as fast as a hash lookup at that size.
//!
//! The order is the [`Dict`]'s: elements in insertion order, a removal closing
//! the gap. That is the order a listpack keeps, and the order an intset is
//! sorted from when read (`set_order`), so nothing a client sees changes with
//! the representation.
#![forbid(unsafe_code)]

use allocator_api2::alloc::Allocator;
use allocator_api2::boxed::Box;
use allocator_api2::vec::Vec;

use super::dict::{Dict, Key, Seed};
use super::encoding::Enc;
use super::zset::ZSet;
use crate::commands::{LexBound, ScoreBound};

// ─────────────────────────────── the buffer ─────────────────────────────────

/// Elements in one buffer: each a length (LEB128) followed by its bytes.
pub struct Pack<A: Allocator> {
    buf: Vec<u8, A>,
    /// How many elements.
    n: u32,
}

/// The bytes LEB128 takes for `n`.
fn len_size(mut n: usize) -> usize {
    let mut size = 1;
    while n >= 0x80 {
        n >>= 7;
        size += 1;
    }
    size
}

fn write_len(out: &mut [u8], mut n: usize) {
    let mut i = 0;
    loop {
        let byte = (n & 0x7f) as u8;
        n >>= 7;
        if n == 0 {
            out[i] = byte;
            return;
        }
        out[i] = byte | 0x80;
        i += 1;
    }
}

/// The element at byte offset `at`: its bytes, and the offset of the next.
fn read_at(buf: &[u8], at: usize) -> (&[u8], usize) {
    let (mut len, mut shift, mut i) = (0usize, 0, at);
    loop {
        let byte = buf[i];
        len |= ((byte & 0x7f) as usize) << shift;
        i += 1;
        if byte & 0x80 == 0 {
            break;
        }
        shift += 7;
    }
    (&buf[i..i + len], i + len)
}

/// The elements of a [`Pack`], in order.
pub struct Elems<'a> {
    buf: &'a [u8],
    at: usize,
}

impl<'a> Iterator for Elems<'a> {
    type Item = &'a [u8];

    fn next(&mut self) -> Option<&'a [u8]> {
        if self.at >= self.buf.len() {
            return None;
        }
        let (e, next) = read_at(self.buf, self.at);
        self.at = next;
        Some(e)
    }
}

impl<A: Allocator> Pack<A> {
    pub fn new_in(alloc: A) -> Self {
        Pack {
            buf: Vec::new_in(alloc),
            n: 0,
        }
    }

    /// How many elements.
    pub fn len(&self) -> usize {
        self.n as usize
    }

    pub fn iter(&self) -> Elems<'_> {
        Elems {
            buf: &self.buf,
            at: 0,
        }
    }

    /// The byte offset of the first element of the first entry whose first
    /// element is `x`, entries being `stride` elements each.
    fn find(&self, x: &[u8], stride: usize) -> Option<usize> {
        let mut at = 0;
        while at < self.buf.len() {
            let (e, mut next) = read_at(&self.buf, at);
            if e == x {
                return Some(at);
            }
            for _ in 1..stride {
                next = read_at(&self.buf, next).1;
            }
            at = next;
        }
        None
    }

    /// The byte offset of element `i`.
    fn offset_of(&self, i: usize) -> Option<usize> {
        if i >= self.len() {
            return None;
        }
        let mut at = 0;
        for _ in 0..i {
            at = read_at(&self.buf, at).1;
        }
        Some(at)
    }

    /// The byte offset just past `k` elements from `at`.
    fn skip(&self, mut at: usize, k: usize) -> usize {
        for _ in 0..k {
            at = read_at(&self.buf, at).1;
        }
        at
    }

    /// Make room for `extra` more bytes. A quarter over what is needed rather
    /// than the doubling a `Vec` does: a packed collection is small and
    /// there are many, and the slack is memory the limit counts. At least 32
    /// bytes, so a small collection growing an element at a time is not
    /// reallocated for each one.
    fn reserve(&mut self, extra: usize) {
        if self.buf.capacity() - self.buf.len() < extra {
            let want = extra.max(self.buf.len() / 4).max(32);
            self.buf.reserve_exact(want);
        }
    }

    /// Give back slack a removal left, past half the buffer.
    fn shrink(&mut self) {
        let len = self.buf.len();
        if self.buf.capacity() > 2 * len + 64 {
            self.buf.shrink_to(len + len / 4);
        }
    }

    /// Append one element.
    pub fn push(&mut self, e: &[u8]) {
        let head = len_size(e.len());
        self.reserve(head + e.len());
        let at = self.buf.len();
        self.buf.resize(at + head, 0);
        write_len(&mut self.buf[at..], e.len());
        self.buf.extend_from_slice(e);
        self.n += 1;
    }

    /// Remove the bytes `from..to`, `k` elements, closing the gap.
    fn cut(&mut self, from: usize, to: usize, k: usize) {
        self.buf.copy_within(to.., from);
        self.buf.truncate(self.buf.len() - (to - from));
        self.n -= k as u32;
        self.shrink();
    }

    /// Insert `elems` at byte offset `at`, before what is there.
    fn insert_at(&mut self, at: usize, elems: &[&[u8]]) {
        let total: usize = elems.iter().map(|e| len_size(e.len()) + e.len()).sum();
        let len = self.buf.len();
        self.reserve(total);
        self.buf.resize(len + total, 0);
        self.buf.copy_within(at..len, at + total);
        let mut w = at;
        for e in elems {
            write_len(&mut self.buf[w..], e.len());
            w += len_size(e.len());
            self.buf[w..w + e.len()].copy_from_slice(e);
            w += e.len();
        }
        self.n += elems.len() as u32;
    }

    /// Replace the element at byte offset `at` with `new`, in place.
    fn replace_at(&mut self, at: usize, new: &[u8]) {
        let end = read_at(&self.buf, at).1;
        let (old, fresh) = (end - at, len_size(new.len()) + new.len());
        let len = self.buf.len();
        if fresh > old {
            self.reserve(fresh - old);
            self.buf.resize(len + fresh - old, 0);
            self.buf.copy_within(end..len, at + fresh);
        } else if fresh < old {
            self.buf.copy_within(end..len, at + fresh);
            self.buf.truncate(len - (old - fresh));
        }
        let head = len_size(new.len());
        write_len(&mut self.buf[at..], new.len());
        self.buf[at + head..at + fresh].copy_from_slice(new);
    }

    /// The bytes the buffer holds, its slack included.
    #[cfg(test)]
    pub fn allocated(&self) -> usize {
        self.buf.capacity()
    }
}

/// Two iterators as one, for the two representations.
enum Either<L, R> {
    L(L),
    R(R),
}

impl<T, L: Iterator<Item = T>, R: Iterator<Item = T>> Iterator for Either<L, R> {
    type Item = T;

    fn next(&mut self) -> Option<T> {
        match self {
            Either::L(l) => l.next(),
            Either::R(r) => r.next(),
        }
    }
}

// ─────────────────────────────── hashes ─────────────────────────────────────

/// A hash's fields and values: packed while its encoding is a listpack, a
/// [`Dict`] once it is a hash table.
pub enum Fields<A: Allocator + Clone> {
    /// Field, value, field, value...
    Packed(Pack<A>),
    /// Boxed: a hash table is the rare large case, and inline it would make
    /// every key's value as wide as it is (`Value`).
    Table(Box<Dict<Key<A>, A>, A>),
}

impl<A: Allocator + Clone> Fields<A> {
    /// Room for `bytes` more of fields and values, taken once ahead of a
    /// write of several: a packed hash then grows once, not per field.
    pub fn reserve(&mut self, bytes: usize) {
        if let Fields::Packed(p) = self {
            p.reserve(bytes);
        }
    }

    pub fn new_in(alloc: A) -> Self {
        Fields::Packed(Pack::new_in(alloc))
    }

    /// Built from `pairs` in the representation `enc` calls for, chosen
    /// first: a large hash built packed and then converted would cost a
    /// linear lookup per field.
    pub fn build<'a>(
        pairs: impl IntoIterator<Item = (&'a [u8], &'a [u8])>,
        enc: Enc,
        seed: Seed,
        alloc: A,
    ) -> Self {
        let mut f = Fields::new_in(alloc);
        f.settle(enc, seed);
        for (k, v) in pairs {
            f.insert(k, v);
        }
        f
    }

    pub fn len(&self) -> usize {
        match self {
            Fields::Packed(p) => p.len() / 2,
            Fields::Table(d) => d.len(),
        }
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub fn get(&self, field: &[u8]) -> Option<&[u8]> {
        match self {
            Fields::Packed(p) => {
                let at = p.find(field, 2)?;
                let value = read_at(&p.buf, at).1;
                Some(read_at(&p.buf, value).0)
            }
            Fields::Table(d) => d.get(field).map(|v| v.as_slice()),
        }
    }

    pub fn contains(&self, field: &[u8]) -> bool {
        match self {
            Fields::Packed(p) => p.find(field, 2).is_some(),
            Fields::Table(d) => d.contains(field),
        }
    }

    /// Set `field` to `value`, in place if it is there, appended if not;
    /// whether it was new.
    pub fn insert(&mut self, field: &[u8], value: &[u8]) -> bool {
        match self {
            Fields::Packed(p) => match p.find(field, 2) {
                Some(at) => {
                    let value_at = read_at(&p.buf, at).1;
                    p.replace_at(value_at, value);
                    false
                }
                None => {
                    let end = p.buf.len();
                    p.insert_at(end, &[field, value]);
                    true
                }
            },
            Fields::Table(d) => {
                let alloc = d.alloc();
                d.insert(field, Key::new_in(value, alloc)).is_none()
            }
        }
    }

    /// Remove `field`; whether it was there. `ordered` keeps the others in
    /// their order, as a listpack does; a packed hash always does.
    pub fn remove(&mut self, field: &[u8], ordered: bool) -> bool {
        match self {
            Fields::Packed(p) => match p.find(field, 2) {
                Some(at) => {
                    let end = p.skip(at, 2);
                    p.cut(at, end, 2);
                    true
                }
                None => false,
            },
            Fields::Table(d) if ordered => d.remove_ordered(field).is_some(),
            Fields::Table(d) => d.remove(field).is_some(),
        }
    }

    /// Each field and its value, in the hash's order.
    pub fn iter(&self) -> impl Iterator<Item = (&[u8], &[u8])> {
        match self {
            Fields::Packed(p) => {
                let mut e = p.iter();
                Either::L(std::iter::from_fn(move || Some((e.next()?, e.next()?))))
            }
            Fields::Table(d) => Either::R(d.iter().map(|(k, v)| (k, v.as_slice()))),
        }
    }

    pub fn keys(&self) -> impl Iterator<Item = &[u8]> {
        self.iter().map(|(k, _)| k)
    }

    /// One step of a `HSCAN` cursor ([`Dict::scan`]). A packed hash is
    /// visited whole, cursor 0, as Redis scans a listpack.
    pub fn scan(&self, cursor: u64, count: usize, mut visit: impl FnMut(&[u8], &[u8])) -> u64 {
        match self {
            Fields::Packed(_) => {
                for (k, v) in self.iter() {
                    visit(k, v);
                }
                0
            }
            Fields::Table(d) => d.scan(cursor, count, |k, v| visit(k, v.as_slice())),
        }
    }

    /// Move to the representation `enc` calls for, keeping the order.
    pub fn settle(&mut self, enc: Enc, seed: Seed) {
        match (enc.is_packed(), &*self) {
            (true, Fields::Table(d)) => {
                let mut p = Pack::new_in(d.alloc());
                p.reserve(d.iter().map(|(k, v)| k.len() + v.len() + 4).sum());
                for (k, v) in d.iter() {
                    p.push(k);
                    p.push(v);
                }
                *self = Fields::Packed(p);
            }
            (false, Fields::Packed(p)) => {
                let alloc = p.buf.allocator().clone();
                let mut d = Dict::new_in(seed, alloc.clone());
                for (k, v) in self.iter() {
                    d.insert(k, Key::new_in(v, alloc.clone()));
                }
                *self = Fields::Table(Box::new_in(d, alloc));
            }
            _ => {}
        }
    }

    /// Whether it is packed now.
    #[cfg(test)]
    pub fn is_packed(&self) -> bool {
        matches!(self, Fields::Packed(_))
    }
}

// ─────────────────────────────── sets ───────────────────────────────────────

/// A set's members: packed while its encoding is an intset or a listpack, a
/// [`Dict`] once it is a hash table.
pub enum Members<A: Allocator + Clone> {
    Packed(Pack<A>),
    /// Boxed, as [`Fields::Table`].
    Table(Box<Dict<(), A>, A>),
}

impl<A: Allocator + Clone> Members<A> {
    /// Room for `bytes` more of members, as [`Fields::reserve`].
    pub fn reserve(&mut self, bytes: usize) {
        if let Members::Packed(p) = self {
            p.reserve(bytes);
        }
    }

    pub fn new_in(alloc: A) -> Self {
        Members::Packed(Pack::new_in(alloc))
    }

    /// Built from `members`, distinct, in the representation `enc` calls
    /// for, chosen first as [`Fields::build`] does.
    pub fn build<'a>(
        members: impl IntoIterator<Item = &'a [u8]>,
        enc: Enc,
        seed: Seed,
        alloc: A,
    ) -> Self {
        let mut s = Members::new_in(alloc);
        s.settle(enc, seed);
        for m in members {
            s.insert(m);
        }
        s
    }

    pub fn len(&self) -> usize {
        match self {
            Members::Packed(p) => p.len(),
            Members::Table(d) => d.len(),
        }
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub fn contains(&self, m: &[u8]) -> bool {
        match self {
            Members::Packed(p) => p.find(m, 1).is_some(),
            Members::Table(d) => d.contains(m),
        }
    }

    /// Add `m`; whether it was new.
    pub fn insert(&mut self, m: &[u8]) -> bool {
        match self {
            Members::Packed(p) => {
                if p.find(m, 1).is_some() {
                    return false;
                }
                p.push(m);
                true
            }
            Members::Table(d) => d.insert(m, ()).is_none(),
        }
    }

    /// Add `m`, known not to be there: no search for it first.
    pub fn insert_absent(&mut self, m: &[u8]) {
        match self {
            Members::Packed(p) => p.push(m),
            Members::Table(d) => {
                d.insert(m, ());
            }
        }
    }

    /// Remove `m`; whether it was there. `ordered` as [`Fields::remove`].
    pub fn remove(&mut self, m: &[u8], ordered: bool) -> bool {
        match self {
            Members::Packed(p) => match p.find(m, 1) {
                Some(at) => {
                    let end = p.skip(at, 1);
                    p.cut(at, end, 1);
                    true
                }
                None => false,
            },
            Members::Table(d) if ordered => d.remove_ordered(m).is_some(),
            Members::Table(d) => d.remove(m).is_some(),
        }
    }

    /// The member at position `i` in the set's order.
    pub fn at(&self, i: usize) -> Option<&[u8]> {
        match self {
            Members::Packed(p) => p.offset_of(i).map(|at| read_at(&p.buf, at).0),
            Members::Table(d) => d.at(i).map(|(k, _)| k),
        }
    }

    /// Remove the member at position `i`, keeping the rest in order.
    pub fn remove_at_ordered(&mut self, i: usize) {
        match self {
            Members::Packed(p) => {
                if let Some(at) = p.offset_of(i) {
                    let end = p.skip(at, 1);
                    p.cut(at, end, 1);
                }
            }
            Members::Table(d) => {
                d.remove_at_ordered(i);
            }
        }
    }

    pub fn keys(&self) -> impl Iterator<Item = &[u8]> {
        match self {
            Members::Packed(p) => Either::L(p.iter()),
            Members::Table(d) => Either::R(d.keys()),
        }
    }

    /// One step of a `SSCAN` cursor, as [`Fields::scan`].
    pub fn scan(&self, cursor: u64, count: usize, mut visit: impl FnMut(&[u8])) -> u64 {
        match self {
            Members::Packed(p) => {
                p.iter().for_each(visit);
                0
            }
            Members::Table(d) => d.scan(cursor, count, |k, _| visit(k)),
        }
    }

    /// Put the members in the order `key` sorts them, as an intset is put
    /// when it becomes a listpack.
    pub fn sort_by_cached_key<K: Ord>(&mut self, mut key: impl FnMut(&[u8]) -> K) {
        match self {
            Members::Packed(p) => {
                let mut items: std::vec::Vec<std::vec::Vec<u8>> =
                    p.iter().map(<[u8]>::to_vec).collect();
                items.sort_by_cached_key(|m| key(m));
                let mut sorted = Pack::new_in(p.buf.allocator().clone());
                sorted.reserve(p.buf.len());
                for m in &items {
                    sorted.push(m);
                }
                *p = sorted;
            }
            Members::Table(d) => d.sort_by_cached_key(|k, _| key(k)),
        }
    }

    /// Move to the representation `enc` calls for, keeping the order.
    pub fn settle(&mut self, enc: Enc, seed: Seed) {
        match (enc.is_packed(), &*self) {
            (true, Members::Table(d)) => {
                let mut p = Pack::new_in(d.alloc());
                p.reserve(d.keys().map(|k| k.len() + 2).sum());
                for k in d.keys() {
                    p.push(k);
                }
                *self = Members::Packed(p);
            }
            (false, Members::Packed(p)) => {
                let alloc = p.buf.allocator().clone();
                let mut d = Dict::new_in(seed, alloc.clone());
                for k in p.iter() {
                    d.insert(k, ());
                }
                *self = Members::Table(Box::new_in(d, alloc));
            }
            _ => {}
        }
    }

    /// Whether it is packed now.
    #[cfg(test)]
    pub fn is_packed(&self) -> bool {
        matches!(self, Members::Packed(_))
    }
}

// ─────────────────────────────── lists ──────────────────────────────────────

/// The bytes one packed node of a list holds: one quicklist node at Redis's
/// default `list-max-listpack-size` (-2, 8 KB). A list keeps no encoding of
/// its own (`OBJECT ENCODING` works it out from the elements), so this
/// decides the representation only, never a reply.
const LIST_PACK_BYTES: usize = 8192;

/// A list's elements in one buffer: what a small list is, and each node of
/// a large one.
impl<A: Allocator> Pack<A> {
    fn pop_front_elem(&mut self) -> Option<std::vec::Vec<u8>> {
        if self.len() == 0 {
            return None;
        }
        let (v, end) = read_at(&self.buf, 0);
        let v = v.to_vec();
        self.cut(0, end, 1);
        Some(v)
    }

    fn pop_back_elem(&mut self) -> Option<std::vec::Vec<u8>> {
        let at = self.offset_of(self.len().checked_sub(1)?)?;
        let (v, end) = read_at(&self.buf, at);
        let v = v.to_vec();
        self.cut(at, end, 1);
        Some(v)
    }

    fn get_elem(&self, i: usize) -> Option<&[u8]> {
        self.offset_of(i).map(|at| read_at(&self.buf, at).0)
    }

    fn set_elem(&mut self, i: usize, v: &[u8]) -> bool {
        let Some(at) = self.offset_of(i) else {
            return false;
        };
        self.replace_at(at, v);
        true
    }

    /// Insert `v` at index `i` (`i <= len`).
    fn insert_elem(&mut self, i: usize, v: &[u8]) {
        let at = self.offset_of(i).unwrap_or(self.buf.len());
        self.insert_at(at, &[v]);
    }

    /// Keep elements `start..=stop` (in range, `start <= stop`).
    fn trim_elems(&mut self, start: usize, stop: usize) {
        let len = self.len();
        if stop + 1 < len {
            let from = self.offset_of(stop + 1).unwrap_or(self.buf.len());
            let end = self.buf.len();
            self.cut(from, end, len - stop - 1);
        }
        if start > 0 {
            let to = self.offset_of(start).unwrap_or(self.buf.len());
            self.cut(0, to, start);
        }
    }

    /// Whether `v` fits in a list node without taking it past one node's
    /// bytes. An empty node takes anything, so a node is never empty.
    fn fits(&self, v: &[u8]) -> bool {
        self.len() == 0 || self.buf.len() + len_size(v.len()) + v.len() <= LIST_PACK_BYTES
    }
}

/// A list past one node: a chain of packed nodes of up to [`LIST_PACK_BYTES`]
/// each, as Redis's quicklist is. A push or pop at either end touches only
/// the node there; an index walks the nodes' counts, then one node.
pub struct Chain<A: Allocator + Clone> {
    /// Never an empty node.
    nodes: Vec<Pack<A>, A>,
    len: usize,
}

impl<A: Allocator + Clone> Chain<A> {
    /// A packed list's elements, split into nodes.
    fn from_pack(p: &Pack<A>) -> Self {
        let alloc = p.buf.allocator().clone();
        let mut c = Chain {
            nodes: Vec::new_in(alloc),
            len: 0,
        };
        for v in p.iter() {
            c.push_back(v);
        }
        c
    }

    fn alloc(&self) -> A {
        self.nodes.allocator().clone()
    }

    fn fresh(&self, v: &[u8]) -> Pack<A> {
        let mut p = Pack::new_in(self.alloc());
        p.push(v);
        p
    }

    pub fn push_back(&mut self, v: &[u8]) {
        match self.nodes.last_mut() {
            Some(last) if last.fits(v) => last.push(v),
            _ => {
                let p = self.fresh(v);
                self.nodes.push(p);
            }
        }
        self.len += 1;
    }

    pub fn push_front(&mut self, v: &[u8]) {
        match self.nodes.first_mut() {
            Some(first) if first.fits(v) => first.insert_at(0, &[v]),
            _ => {
                let p = self.fresh(v);
                self.nodes.insert(0, p);
            }
        }
        self.len += 1;
    }

    pub fn pop_front(&mut self) -> Option<std::vec::Vec<u8>> {
        let first = self.nodes.first_mut()?;
        let v = first.pop_front_elem()?;
        if first.len() == 0 {
            self.nodes.remove(0);
        }
        self.len -= 1;
        Some(v)
    }

    pub fn pop_back(&mut self) -> Option<std::vec::Vec<u8>> {
        let last = self.nodes.last_mut()?;
        let v = last.pop_back_elem()?;
        if last.len() == 0 {
            self.nodes.pop();
        }
        self.len -= 1;
        Some(v)
    }

    /// The node holding index `i`, and `i` within it.
    fn locate(&self, mut i: usize) -> Option<(usize, usize)> {
        if i >= self.len {
            return None;
        }
        for (ni, n) in self.nodes.iter().enumerate() {
            if i < n.len() {
                return Some((ni, i));
            }
            i -= n.len();
        }
        None
    }

    pub fn get(&self, i: usize) -> Option<&[u8]> {
        let (ni, j) = self.locate(i)?;
        self.nodes[ni].get_elem(j)
    }

    pub fn set(&mut self, i: usize, v: &[u8]) -> bool {
        let Some((ni, j)) = self.locate(i) else {
            return false;
        };
        self.nodes[ni].set_elem(j, v);
        self.split_if_over(ni);
        true
    }

    /// Insert `v` so it ends up at index `i` (`i <= len`).
    pub fn insert(&mut self, i: usize, v: &[u8]) {
        let Some((ni, j)) = self.locate(i) else {
            self.push_back(v);
            return;
        };
        self.nodes[ni].insert_elem(j, v);
        self.len += 1;
        self.split_if_over(ni);
    }

    /// A node a write took past one node's bytes is split in two, by
    /// elements, as quicklist splits one.
    fn split_if_over(&mut self, ni: usize) {
        if self.nodes[ni].buf.len() <= LIST_PACK_BYTES || self.nodes[ni].len() < 2 {
            return;
        }
        let half = self.nodes[ni].len() / 2;
        let mut tail = Pack::new_in(self.alloc());
        for v in self.nodes[ni].iter().skip(half) {
            tail.push(v);
        }
        let n = self.nodes[ni].len();
        self.nodes[ni].trim_elems(0, half - 1);
        debug_assert_eq!(self.nodes[ni].len() + tail.len(), n);
        self.nodes.insert(ni + 1, tail);
    }

    pub fn iter(&self) -> impl Iterator<Item = &[u8]> {
        self.nodes.iter().flat_map(Pack::iter)
    }

    /// Keep only the elements `keep` accepts, given each one's index.
    pub fn retain_indexed(&mut self, mut keep: impl FnMut(usize, &[u8]) -> bool) {
        let mut kept = Chain {
            nodes: Vec::new_in(self.alloc()),
            len: 0,
        };
        for (i, v) in self.iter().enumerate() {
            if keep(i, v) {
                kept.push_back(v);
            }
        }
        *self = kept;
    }

    /// Keep elements `start..=stop` (in range, `start <= stop`): whole nodes
    /// go from either end, and the two left at the ends are cut, so trimming
    /// a capped list (`LPUSH` then `LTRIM 0 999`) costs what it drops.
    pub fn trim(&mut self, start: usize, stop: usize) {
        let mut drop_back = self.len - stop - 1;
        while let Some(last) = self.nodes.last_mut() {
            let n = last.len();
            if drop_back >= n {
                self.nodes.pop();
                drop_back -= n;
            } else {
                if drop_back > 0 {
                    last.trim_elems(0, n - drop_back - 1);
                }
                break;
            }
        }
        let mut drop_front = start;
        let mut gone = 0;
        while drop_front > 0 && gone < self.nodes.len() {
            let n = self.nodes[gone].len();
            if drop_front >= n {
                drop_front -= n;
                gone += 1;
            } else {
                break;
            }
        }
        self.nodes.drain(..gone);
        if drop_front > 0
            && let Some(first) = self.nodes.first_mut()
        {
            let n = first.len();
            first.trim_elems(drop_front, n - 1);
        }
        self.len = stop + 1 - start;
    }
}

/// A list's elements: packed while small, a [`Chain`] of packed nodes once
/// it outgrows one. The move is one way; a list that empties is deleted, and
/// starts packed again when it is next pushed to.
pub enum Items<A: Allocator + Clone> {
    Packed(Pack<A>),
    Table(Chain<A>),
}

impl<A: Allocator + Clone> Items<A> {
    pub fn new_in(alloc: A) -> Self {
        Items::Packed(Pack::new_in(alloc))
    }

    /// Built from `items` in order, as a list of them is.
    pub fn build<'a>(items: impl IntoIterator<Item = &'a [u8]>, alloc: A) -> Self {
        let mut l = Items::new_in(alloc);
        for v in items {
            l.push_back(v);
        }
        l
    }

    pub fn len(&self) -> usize {
        match self {
            Items::Packed(p) => p.len(),
            Items::Table(c) => c.len,
        }
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Past one node's bytes, a packed list becomes a [`Chain`].
    fn outgrow(&mut self) {
        let Items::Packed(p) = self else { return };
        if p.buf.len() <= LIST_PACK_BYTES {
            return;
        }
        *self = Items::Table(Chain::from_pack(p));
    }

    pub fn push_front(&mut self, v: &[u8]) {
        match self {
            Items::Packed(p) => p.insert_at(0, &[v]),
            Items::Table(c) => c.push_front(v),
        }
        self.outgrow();
    }

    pub fn push_back(&mut self, v: &[u8]) {
        match self {
            Items::Packed(p) => p.push(v),
            Items::Table(c) => c.push_back(v),
        }
        self.outgrow();
    }

    pub fn pop_front(&mut self) -> Option<std::vec::Vec<u8>> {
        match self {
            Items::Packed(p) => p.pop_front_elem(),
            Items::Table(c) => c.pop_front(),
        }
    }

    pub fn pop_back(&mut self) -> Option<std::vec::Vec<u8>> {
        match self {
            Items::Packed(p) => p.pop_back_elem(),
            Items::Table(c) => c.pop_back(),
        }
    }

    pub fn get(&self, i: usize) -> Option<&[u8]> {
        match self {
            Items::Packed(p) => p.get_elem(i),
            Items::Table(c) => c.get(i),
        }
    }

    /// Replace element `i`; whether there was one.
    pub fn set(&mut self, i: usize, v: &[u8]) -> bool {
        let done = match self {
            Items::Packed(p) => p.set_elem(i, v),
            Items::Table(c) => c.set(i, v),
        };
        self.outgrow();
        done
    }

    /// Insert `v` so it ends up at index `i` (`i <= len`).
    pub fn insert(&mut self, i: usize, v: &[u8]) {
        match self {
            Items::Packed(p) => p.insert_elem(i, v),
            Items::Table(c) => c.insert(i, v),
        }
        self.outgrow();
    }

    pub fn iter(&self) -> impl Iterator<Item = &[u8]> {
        match self {
            Items::Packed(p) => Either::L(p.iter()),
            Items::Table(c) => Either::R(c.iter()),
        }
    }

    /// Keep only the elements `keep` accepts, given each one's index.
    pub fn retain_indexed(&mut self, mut keep: impl FnMut(usize, &[u8]) -> bool) {
        match self {
            Items::Packed(p) => {
                let mut kept = Pack::new_in(p.buf.allocator().clone());
                kept.reserve(p.buf.len());
                for (i, v) in p.iter().enumerate() {
                    if keep(i, v) {
                        kept.push(v);
                    }
                }
                kept.shrink();
                *p = kept;
            }
            Items::Table(c) => c.retain_indexed(keep),
        }
    }

    /// Keep elements `start..=stop` (in range, `start <= stop`), drop the rest.
    pub fn trim(&mut self, start: usize, stop: usize) {
        match self {
            Items::Packed(p) => p.trim_elems(start, stop),
            Items::Table(c) => c.trim(start, stop),
        }
    }

    /// Whether it is packed now.
    #[cfg(test)]
    pub fn is_packed(&self) -> bool {
        matches!(self, Items::Packed(_))
    }

    /// How many nodes it has: 1 while packed.
    #[cfg(test)]
    pub fn nodes(&self) -> usize {
        match self {
            Items::Packed(_) => 1,
            Items::Table(c) => c.nodes.len(),
        }
    }
}

// ─────────────────────────────── sorted sets ────────────────────────────────

/// A packed score: its eight bytes, little-endian.
fn score_of(b: &[u8]) -> f64 {
    let mut raw = [0u8; 8];
    raw.copy_from_slice(&b[..8]);
    f64::from_le_bytes(raw)
}

/// Redis's order: by score, then by member bytes ([`ZSet`]'s).
fn before(a: (f64, &[u8]), b: (f64, &[u8])) -> bool {
    a.0 < b.0 || (a.0 == b.0 && a.1 < b.1)
}

/// One entry of a packed sorted set: where it starts and ends, and what it is.
struct ZEntry<'a> {
    at: usize,
    end: usize,
    score: f64,
    member: &'a [u8],
}

/// The entries of a packed sorted set, in order.
fn zentries<A: Allocator>(p: &Pack<A>) -> impl Iterator<Item = ZEntry<'_>> {
    let buf: &[u8] = &p.buf;
    let mut at = 0;
    std::iter::from_fn(move || {
        if at >= buf.len() {
            return None;
        }
        let (score, next) = read_at(buf, at);
        let (member, end) = read_at(buf, next);
        let e = ZEntry {
            at,
            end,
            score: score_of(score),
            member,
        };
        at = end;
        Some(e)
    })
}

/// A sorted set: packed while its encoding is a listpack, a [`ZSet`] once it
/// is a skiplist. The packed entries are score (eight bytes) then member, in
/// `(score, member)` order: the order the [`ZSet`] keeps, so a range, a rank
/// or an iteration answers the same from either.
pub enum Sorted<A: Allocator + Clone> {
    Packed(Pack<A>),
    /// Boxed, as [`Fields::Table`].
    Table(Box<ZSet<A>, A>),
}

impl<A: Allocator + Clone> Sorted<A> {
    pub fn new_in(alloc: A) -> Self {
        Sorted::Packed(Pack::new_in(alloc))
    }

    pub fn len(&self) -> usize {
        match self {
            Sorted::Packed(p) => p.len() / 2,
            Sorted::Table(z) => z.len(),
        }
    }

    pub fn is_empty(&self) -> bool {
        match self {
            Sorted::Packed(p) => p.len() == 0,
            Sorted::Table(z) => z.is_empty(),
        }
    }

    fn find<'a>(p: &'a Pack<A>, member: &[u8]) -> Option<ZEntry<'a>> {
        zentries(p).find(|e| e.member == member)
    }

    pub fn score(&self, member: &[u8]) -> Option<f64> {
        match self {
            Sorted::Packed(p) => Self::find(p, member).map(|e| e.score),
            Sorted::Table(z) => z.score(member),
        }
    }

    /// The member at position `i`: for a packed set its rank, for a
    /// [`ZSet`] its dictionary position — an arbitrary pick either way, for
    /// `ZRANDMEMBER`.
    pub fn nth_unordered(&self, i: usize) -> Option<(&[u8], f64)> {
        match self {
            Sorted::Packed(p) => zentries(p).nth(i).map(|e| (e.member, e.score)),
            Sorted::Table(z) => z.nth_unordered(i),
        }
    }

    /// One step of `ZSCAN`; a packed set is visited whole, cursor 0.
    pub fn scan(&self, cursor: u64, count: usize, mut visit: impl FnMut(&[u8], f64)) -> u64 {
        match self {
            Sorted::Packed(p) => {
                zentries(p).for_each(|e| visit(e.member, e.score));
                0
            }
            Sorted::Table(z) => z.scan(cursor, count, visit),
        }
    }

    /// Set `member`'s score, adding it if new; the score it had.
    pub fn insert(&mut self, member: &[u8], score: f64) -> Option<f64> {
        match self {
            Sorted::Packed(p) => {
                let old = Self::find(p, member).map(|e| (e.at, e.end, e.score));
                if let Some((at, end, s)) = old {
                    if s == score {
                        return Some(s);
                    }
                    p.cut(at, end, 2);
                }
                let at = zentries(p)
                    .find(|e| !before((e.score, e.member), (score, member)))
                    .map_or(p.buf.len(), |e| e.at);
                p.insert_at(at, &[&score.to_le_bytes(), member]);
                old.map(|(_, _, s)| s)
            }
            Sorted::Table(z) => z.insert(member, score),
        }
    }

    pub fn remove(&mut self, member: &[u8]) -> Option<f64> {
        match self {
            Sorted::Packed(p) => {
                let (at, end, s) = Self::find(p, member).map(|e| (e.at, e.end, e.score))?;
                p.cut(at, end, 2);
                Some(s)
            }
            Sorted::Table(z) => z.remove(member),
        }
    }

    /// The member's rank from the low end.
    pub fn rank(&self, member: &[u8]) -> Option<usize> {
        match self {
            Sorted::Packed(p) => zentries(p).position(|e| e.member == member),
            Sorted::Table(z) => z.rank(member),
        }
    }

    /// Entries from rank `start` upward.
    pub fn iter_from(&self, start: usize) -> impl Iterator<Item = (&[u8], f64)> {
        match self {
            Sorted::Packed(p) => Either::L(zentries(p).skip(start).map(|e| (e.member, e.score))),
            Sorted::Table(z) => Either::R(z.iter_from(start)),
        }
    }

    /// Entries from rank `end - 1` downward, `end` entries in all.
    pub fn iter_rev_from(&self, end: usize) -> impl Iterator<Item = (&[u8], f64)> {
        match self {
            Sorted::Packed(p) => {
                // The entries cannot be walked backwards; a packed set is
                // small enough to list.
                let head: std::vec::Vec<(&[u8], f64)> =
                    zentries(p).take(end).map(|e| (e.member, e.score)).collect();
                Either::L(head.into_iter().rev())
            }
            Sorted::Table(z) => Either::R(z.iter_rev_from(end)),
        }
    }

    pub fn iter(&self) -> impl Iterator<Item = (&[u8], f64)> {
        self.iter_from(0)
    }

    /// How many entries from the start `pred` holds for, given that it holds
    /// for a prefix of the order.
    fn prefix(p: &Pack<A>, pred: impl Fn(f64, &[u8]) -> bool) -> usize {
        zentries(p).take_while(|e| pred(e.score, e.member)).count()
    }

    /// A search by member, as [`ZSet`] searches a sorted set that fits one
    /// of its blocks (as a packed one does at the default limits): the whole
    /// set if the last member satisfies `pred`, otherwise a binary search.
    /// The lex commands are defined only over equal scores, where this is a
    /// walk's answer; over mixed scores it is still the [`ZSet`]'s.
    fn searched(p: &Pack<A>, pred: impl Fn(&[u8]) -> bool) -> usize {
        let members: std::vec::Vec<&[u8]> = zentries(p).map(|e| e.member).collect();
        match members.last() {
            Some(last) if pred(last) => members.len(),
            _ => members.partition_point(|m| pred(m)),
        }
    }

    /// The first rank whose score satisfies `min`.
    pub fn score_start(&self, min: &ScoreBound) -> usize {
        match self {
            Sorted::Packed(p) => Self::prefix(p, |s, _| min.below_min(s)),
            Sorted::Table(z) => z.score_start(min),
        }
    }

    /// One past the last rank whose score satisfies `max`.
    pub fn score_end(&self, max: &ScoreBound) -> usize {
        match self {
            Sorted::Packed(p) => Self::prefix(p, |s, _| max.within_max(s)),
            Sorted::Table(z) => z.score_end(max),
        }
    }

    pub fn lex_start(&self, min: &LexBound) -> usize {
        match self {
            Sorted::Packed(p) => Self::searched(p, |m| min.below_min(m)),
            Sorted::Table(z) => z.lex_start(min),
        }
    }

    pub fn lex_end(&self, max: &LexBound) -> usize {
        match self {
            Sorted::Packed(p) => Self::searched(p, |m| max.within_max(m)),
            Sorted::Table(z) => z.lex_end(max),
        }
    }

    /// Remove ranks `start..end`; how many went.
    pub fn remove_range(&mut self, start: usize, end: usize) -> usize {
        match self {
            Sorted::Packed(p) => {
                let end = end.min(p.len() / 2);
                if start >= end {
                    return 0;
                }
                let mut bounds = zentries(p)
                    .skip(start)
                    .take(end - start)
                    .map(|e| (e.at, e.end));
                let Some((from, mut to)) = bounds.next() else {
                    return 0;
                };
                if let Some((_, last)) = bounds.last() {
                    to = last;
                }
                p.cut(from, to, 2 * (end - start));
                end - start
            }
            Sorted::Table(z) => z.remove_range(start, end),
        }
    }

    /// Move to the representation `enc` calls for.
    pub fn settle(&mut self, enc: Enc, seed: Seed) {
        match (enc.is_packed(), &*self) {
            (true, Sorted::Table(z)) => {
                let alloc = Box::allocator(z).clone();
                let mut p = Pack::new_in(alloc);
                for (m, s) in z.iter() {
                    p.push(&s.to_le_bytes());
                    p.push(m);
                }
                *self = Sorted::Packed(p);
            }
            (false, Sorted::Packed(p)) => {
                let alloc = p.buf.allocator().clone();
                let mut z = ZSet::new_in(seed, alloc.clone());
                for e in zentries(p) {
                    z.insert(e.member, e.score);
                }
                *self = Sorted::Table(Box::new_in(z, alloc));
            }
            _ => {}
        }
    }

    /// Built from `pairs`, distinct members, in the representation `enc`
    /// calls for, chosen first as [`Fields::build`] does.
    pub fn build<'a>(
        pairs: impl IntoIterator<Item = (&'a [u8], f64)>,
        enc: Enc,
        seed: Seed,
        alloc: A,
    ) -> Self {
        let mut z = Sorted::new_in(alloc);
        z.settle(enc, seed);
        for (m, s) in pairs {
            z.insert(m, s);
        }
        z
    }

    /// Whether it is packed now.
    #[cfg(test)]
    pub fn is_packed(&self) -> bool {
        matches!(self, Sorted::Packed(_))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use allocator_api2::alloc::Global;

    const SEED: Seed = Seed(7, 9);

    #[test]
    fn lengths_round_trip_across_every_width() {
        for n in [
            0usize,
            1,
            127,
            128,
            16_383,
            16_384,
            2_097_151,
            2_097_152,
            1 << 40,
        ] {
            let mut buf = [0u8; 10];
            write_len(&mut buf, n);
            let head = len_size(n);
            assert!(buf[head - 1] & 0x80 == 0, "{n}: last byte ends the length");
            let mut p: Pack<Global> = Pack::new_in(Global);
            if n < 100_000 {
                let e = vec![b'x'; n];
                p.push(&e);
                assert_eq!(p.iter().next().unwrap(), &e[..], "{n}");
                assert_eq!(p.buf.len(), head + n);
            }
        }
    }

    #[test]
    fn a_pack_replaces_in_place_and_cuts_closing_the_gap() {
        let mut p: Pack<Global> = Pack::new_in(Global);
        for e in [&b"a"[..], b"bb", b"", b"dddd"] {
            p.push(e);
        }
        // Grow, shrink and keep the length of an element in the middle.
        let at = p.offset_of(1).unwrap();
        p.replace_at(at, &[b'B'; 200]);
        assert_eq!(
            p.iter().collect::<std::vec::Vec<_>>(),
            [&b"a"[..], &[b'B'; 200], b"", b"dddd"]
        );
        let at = p.offset_of(1).unwrap();
        p.replace_at(at, b"b");
        let at = p.offset_of(3).unwrap();
        p.replace_at(at, b"wxyz");
        assert_eq!(
            p.iter().collect::<std::vec::Vec<_>>(),
            [&b"a"[..], b"b", b"", b"wxyz"]
        );
        let (from, to) = (p.offset_of(1).unwrap(), p.offset_of(3).unwrap());
        p.cut(from, to, 2);
        assert_eq!(p.iter().collect::<std::vec::Vec<_>>(), [&b"a"[..], b"wxyz"]);
        assert_eq!(p.len(), 2);
    }

    /// A packed collection answers exactly as a `Dict` does, through any mix
    /// of writes, and keeps the order a listpack keeps.
    #[test]
    fn fields_match_a_dict_through_random_writes() {
        let mut x: u64 = 0x9e37_79b9_7f4a_7c15;
        let mut rand = move || {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            x
        };
        for round in 0..200 {
            let mut f: Fields<Global> = Fields::new_in(Global);
            let mut model: Dict<std::vec::Vec<u8>, Global> = Dict::new_in(SEED, Global);
            for _ in 0..300 {
                let k = format!("f{}", rand() % 40).into_bytes();
                match rand() % 4 {
                    0 => {
                        let removed = f.remove(&k, true);
                        assert_eq!(removed, model.remove_ordered(&k).is_some(), "round {round}");
                    }
                    _ => {
                        let v = vec![b'v'; (rand() % 70) as usize];
                        let new = f.insert(&k, &v);
                        assert_eq!(new, model.insert(&k, v).is_none(), "round {round}");
                    }
                }
                assert_eq!(f.len(), model.len());
            }
            let got: std::vec::Vec<_> = f.iter().map(|(k, v)| (k.to_vec(), v.to_vec())).collect();
            let want: std::vec::Vec<_> =
                model.iter().map(|(k, v)| (k.to_vec(), v.clone())).collect();
            assert_eq!(got, want, "round {round}: same contents, same order");
            for (k, v) in model.iter() {
                assert_eq!(f.get(k), Some(&v[..]));
            }
            assert_eq!(f.get(b"absent"), None);
        }
    }

    #[test]
    fn fields_settle_both_ways_keeping_the_order() {
        let mut f: Fields<Global> = Fields::new_in(Global);
        for i in 0..10 {
            f.insert(format!("k{i}").as_bytes(), format!("v{i}").as_bytes());
        }
        let before: std::vec::Vec<_> = f.iter().map(|(k, v)| (k.to_vec(), v.to_vec())).collect();
        f.settle(Enc::Hashtable, SEED);
        assert!(!f.is_packed());
        assert_eq!(
            f.iter()
                .map(|(k, v)| (k.to_vec(), v.to_vec()))
                .collect::<std::vec::Vec<_>>(),
            before
        );
        assert_eq!(f.get(b"k7"), Some(&b"v7"[..]));
        f.settle(Enc::Listpack, SEED);
        assert!(f.is_packed());
        assert_eq!(
            f.iter()
                .map(|(k, v)| (k.to_vec(), v.to_vec()))
                .collect::<std::vec::Vec<_>>(),
            before
        );
        // Settling to what it already is changes nothing.
        f.settle(Enc::Listpack, SEED);
        assert_eq!(f.len(), 10);
    }

    #[test]
    fn members_match_a_dict_and_index_by_position() {
        let mut s: Members<Global> = Members::new_in(Global);
        let mut model: Dict<(), Global> = Dict::new_in(SEED, Global);
        for i in [5, 3, 9, 3, 1, 7, 5] {
            let m = i.to_string();
            assert_eq!(
                s.insert(m.as_bytes()),
                model.insert(m.as_bytes(), ()).is_none()
            );
        }
        assert_eq!(
            s.keys().collect::<std::vec::Vec<_>>(),
            model.keys().collect::<std::vec::Vec<_>>()
        );
        assert_eq!(s.at(2), Some(&b"9"[..]));
        assert_eq!(s.at(5), None);
        s.remove_at_ordered(1);
        model.remove_at_ordered(1);
        assert_eq!(
            s.keys().collect::<std::vec::Vec<_>>(),
            model.keys().collect::<std::vec::Vec<_>>()
        );
        s.sort_by_cached_key(super::super::parse_stored_int);
        assert_eq!(
            s.keys().collect::<std::vec::Vec<_>>(),
            [&b"1"[..], b"5", b"7", b"9"]
        );
        assert!(s.remove(b"7", true));
        assert!(!s.remove(b"7", true));
        assert!(s.contains(b"9") && !s.contains(b"7"));
        s.settle(Enc::Hashtable, SEED);
        assert!(!s.is_packed() && s.contains(b"9") && s.len() == 3);
    }

    /// What it is for: a small hash takes a fraction of a `Dict`'s bytes.
    #[test]
    fn a_small_hash_packs_into_a_fraction_of_a_dict() {
        let mut f: Fields<Global> = Fields::new_in(Global);
        for (k, v) in [
            ("name", "user42"),
            ("email", "user42@example.com"),
            ("plan", "pro"),
        ] {
            f.insert(k.as_bytes(), v.as_bytes());
        }
        let Fields::Packed(p) = &f else {
            panic!("packed")
        };
        let data: usize = f.iter().map(|(k, v)| k.len() + v.len()).sum();
        // One length byte per element, and the slack of the last growth: a
        // quarter of the buffer or the 32-byte floor, whichever is larger.
        assert!(
            p.allocated() <= (data + 6) + ((data + 6) / 4).max(32),
            "{} for {data}",
            p.allocated()
        );
    }

    fn zmodel() -> ZSet<Global> {
        ZSet::new_in(SEED, Global)
    }

    fn zorder(
        it: impl Iterator<Item = (impl AsRef<[u8]>, f64)>,
    ) -> std::vec::Vec<(std::vec::Vec<u8>, f64)> {
        it.map(|(m, s)| (m.as_ref().to_vec(), s)).collect()
    }

    /// A packed sorted set answers every question as a `ZSet` does, through
    /// inserts, score changes and removals, ties on score included.
    #[test]
    fn a_packed_sorted_set_matches_a_zset() {
        let mut x: u64 = 0x2545_f491_4f6c_dd1d;
        let mut rand = move || {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            x
        };
        for round in 0..200 {
            let mut z: Sorted<Global> = Sorted::new_in(Global);
            let mut model = zmodel();
            for _ in 0..200 {
                let m = format!("m{}", rand() % 30).into_bytes();
                if rand() % 4 == 0 {
                    assert_eq!(z.remove(&m), model.remove(&m), "round {round}");
                } else {
                    // Few distinct scores, so ties order by member; -0.0 too.
                    let s = match rand() % 6 {
                        0 => -0.0,
                        k => (k as f64) - 3.0,
                    };
                    assert_eq!(z.insert(&m, s), model.insert(&m, s), "round {round}");
                }
                assert_eq!(z.len(), model.len());
            }
            assert!(z.is_packed());
            assert_eq!(zorder(z.iter()), zorder(model.iter()), "round {round}");
            let n = model.len();
            for (r, (m, s)) in zorder(model.iter()).into_iter().enumerate() {
                assert_eq!(z.rank(&m), Some(r));
                assert_eq!(z.score(&m), Some(s));
            }
            for k in [0, 1, n / 2, n] {
                assert_eq!(zorder(z.iter_from(k)), zorder(model.iter_from(k)));
                assert_eq!(zorder(z.iter_rev_from(k)), zorder(model.iter_rev_from(k)));
            }
            for v in [-3.0, -0.0, 0.0, 1.5, 2.0] {
                for exclusive in [false, true] {
                    let b = ScoreBound {
                        value: v,
                        exclusive,
                    };
                    assert_eq!(z.score_start(&b), model.score_start(&b), "{v} {exclusive}");
                    assert_eq!(z.score_end(&b), model.score_end(&b), "{v} {exclusive}");
                }
            }
            for b in [
                LexBound::NegInf,
                LexBound::PosInf,
                LexBound::Inclusive(b"m15".to_vec()),
                LexBound::Exclusive(b"m15".to_vec()),
            ] {
                assert_eq!(z.lex_start(&b), model.lex_start(&b));
                assert_eq!(z.lex_end(&b), model.lex_end(&b));
            }
            let (a, b) = ((rand() as usize) % (n + 1), (rand() as usize) % (n + 2));
            assert_eq!(
                z.remove_range(a, b),
                model.remove_range(a, b),
                "round {round}"
            );
            assert_eq!(zorder(z.iter()), zorder(model.iter()), "round {round}");
        }
    }

    #[test]
    fn a_sorted_set_settles_both_ways_and_builds_in_place() {
        let pairs: std::vec::Vec<(std::vec::Vec<u8>, f64)> = (0..40)
            .map(|i| (format!("m{i}").into_bytes(), (i % 7) as f64))
            .collect();
        let mut z: Sorted<Global> = Sorted::build(
            pairs.iter().map(|(m, s)| (m.as_slice(), *s)),
            Enc::Listpack,
            SEED,
            Global,
        );
        assert!(z.is_packed());
        let before = zorder(z.iter());
        z.settle(Enc::Skiplist, SEED);
        assert!(!z.is_packed());
        assert_eq!(zorder(z.iter()), before);
        z.settle(Enc::Listpack, SEED);
        assert!(z.is_packed());
        assert_eq!(zorder(z.iter()), before);
        let t: Sorted<Global> = Sorted::build(
            pairs.iter().map(|(m, s)| (m.as_slice(), *s)),
            Enc::Skiplist,
            SEED,
            Global,
        );
        assert!(!t.is_packed());
        assert_eq!(zorder(t.iter()), before);
        // Every pick reaches a member.
        assert!((0..40).all(|i| z.nth_unordered(i).is_some()));
        assert!(z.nth_unordered(40).is_none());
    }

    /// A list answers as a `VecDeque` does through pushes and pops at both
    /// ends, sets, inserts, removals and trims, packed and as a chain of
    /// nodes: element sizes vary by round, so many rounds span several nodes,
    /// split them and trim whole ones away.
    #[test]
    fn a_list_matches_a_vecdeque_packed_and_chained() {
        let mut x: u64 = 0x5851_f42d_4c95_7f2d;
        let mut rand = move || {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            x
        };
        let mut chained = 0;
        for round in 0..100 {
            let widest = [40, 300, 1000][round % 3];
            let mut most = 0;
            let mut l: Items<Global> = Items::new_in(Global);
            let mut model: std::collections::VecDeque<std::vec::Vec<u8>> = Default::default();
            for step in 0..1000 {
                let v = vec![b'a' + (rand() % 26) as u8; (rand() % widest) as usize];
                match rand() % 9 {
                    0 | 1 => {
                        l.push_front(&v);
                        model.push_front(v);
                    }
                    2 | 3 => {
                        l.push_back(&v);
                        model.push_back(v);
                    }
                    4 => assert_eq!(
                        l.pop_front(),
                        model.pop_front(),
                        "round {round} step {step}"
                    ),
                    5 => assert_eq!(l.pop_back(), model.pop_back(), "round {round} step {step}"),
                    6 if !model.is_empty() => {
                        let i = (rand() as usize) % model.len();
                        assert!(l.set(i, &v));
                        model[i] = v;
                    }
                    7 => {
                        let i = (rand() as usize) % (model.len() + 1);
                        l.insert(i, &v);
                        model.insert(i, v);
                    }
                    8 if model.len() > 2 => {
                        let len = model.len();
                        let (s, e) = (rand() as usize % len, rand() as usize % len);
                        let (s, e) = (s.min(e), s.max(e));
                        l.trim(s, e);
                        model = model.drain(s..=e).collect();
                    }
                    _ => {
                        let drop = (rand() % 5) as usize;
                        l.retain_indexed(|i, _| i % 5 != drop);
                        let mut i = 0;
                        model.retain(|_| {
                            i += 1;
                            (i - 1) % 5 != drop
                        });
                    }
                }
                assert_eq!(l.len(), model.len(), "round {round} step {step}");
                most = most.max(l.nodes());
            }
            let got: std::vec::Vec<_> = l.iter().map(<[u8]>::to_vec).collect();
            assert_eq!(
                got,
                model.iter().cloned().collect::<std::vec::Vec<_>>(),
                "round {round}"
            );
            for (i, v) in model.iter().enumerate() {
                assert_eq!(l.get(i), Some(&v[..]));
            }
            assert_eq!(l.get(model.len()), None);
            chained += usize::from(most > 2);
        }
        assert!(chained > 20, "only {chained} rounds spanned several nodes");
    }

    /// A capped list, `LPUSH` then `LTRIM 0 999`, keeps a thousand elements
    /// in a few nodes however many go through it.
    #[test]
    fn a_capped_list_trims_whole_nodes() {
        let mut l: Items<Global> = Items::new_in(Global);
        for i in 0..20_000u32 {
            l.push_front(format!("event-{i:08}").as_bytes());
            if l.len() > 1000 {
                l.trim(0, 999);
            }
        }
        assert_eq!(l.len(), 1000);
        assert_eq!(l.get(0), Some(&b"event-00019999"[..]));
        assert_eq!(l.get(999), Some(&b"event-00019000"[..]));
        assert!(l.nodes() <= 3, "{} nodes", l.nodes());
    }

    #[test]
    fn a_list_unpacks_past_one_node_and_keeps_its_order() {
        let mut l: Items<Global> = Items::new_in(Global);
        for i in 0..100 {
            l.push_back(format!("item-{i:04}").as_bytes());
        }
        assert!(l.is_packed(), "1 KB is one node");
        for i in 100..1000 {
            l.push_back(format!("item-{i:04}").as_bytes());
        }
        assert!(!l.is_packed(), "10 KB is past one node");
        assert_eq!(l.len(), 1000);
        assert_eq!(l.get(0), Some(&b"item-0000"[..]));
        assert_eq!(l.get(999), Some(&b"item-0999"[..]));
        let built = Items::build(l.iter(), Global);
        assert_eq!(
            built.iter().collect::<std::vec::Vec<_>>(),
            l.iter().collect::<std::vec::Vec<_>>()
        );
    }
}
