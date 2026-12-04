//! A sorted set: a dictionary from member to score, for lookups, beside the
//! members kept in `(score, member)` order, for ranges. The order is a list of
//! sorted blocks of bounded size — a B-tree one level deep — so an insert
//! moves at most one block's worth of entries. A member or a score bound is
//! found by binary search over the blocks' last entries and then within one
//! block, and a rank through a Fenwick tree of the blocks' lengths, so each
//! costs O(log n) as in Redis's skiplist, not a walk over the blocks.
#![forbid(unsafe_code)]

use std::cmp::Ordering;

use allocator_api2::alloc::Allocator;
use allocator_api2::vec::Vec;

use super::dict::Key;
use super::dict::{Dict, Seed};
use crate::commands::{LexBound, ScoreBound};

/// A block splits past twice this many entries.
const BLOCK: usize = 128;

/// A member is a [`Key`]: one of up to 22 bytes lives in the entry, with no
/// allocation of its own.
type Block<A> = Vec<(f64, Key<A>), A>;

/// A block of the order and its slot in the Fenwick tree over the blocks'
/// lengths. The slot lives beside the block rather than in a `Vec` of its
/// own: a `ZSet` is the largest value a key can hold, so every key's entry
/// in the keyspace is as large as it is, and a third `Vec` header would add
/// 24 bytes to every key, strings included.
struct Node<A: Allocator + Clone> {
    entries: Block<A>,
    /// The Fenwick tree's slot for this block: the lengths of the blocks in
    /// the range of positions it covers, ending with this one.
    tree: usize,
}

pub struct ZSet<A: Allocator + Clone> {
    dict: Dict<f64, A>,
    /// Never holds an empty block. The Fenwick tree in the nodes gives the
    /// sum of the lengths before a block, or the block holding a rank, in
    /// O(log blocks), and is rebuilt in O(blocks) when a block splits or
    /// empties: once per hundred or so inserts or removals into that block,
    /// about as often as the blocks themselves shift.
    blocks: Vec<Node<A>, A>,
}

/// Where an entry about to be linked goes, with what it needs allocated
/// already: linking it then allocates nothing that could fail half-way.
struct Slot<A: Allocator + Clone> {
    entry: (f64, Key<A>),
    bi: usize,
    off: usize,
    /// The first block, for an empty sorted set.
    fresh: Option<Block<A>>,
}

/// The lowest set bit of `i`, which is not 0: the step between a Fenwick
/// tree's slots. (`isolate_lowest_one` once the toolchains building this
/// all have it.)
fn low_bit(i: usize) -> usize {
    1 << i.trailing_zeros()
}

/// Redis's order: by score, then by member bytes. No score is NaN, so the
/// comparison is total.
fn cmp(a: (f64, &[u8]), b: (f64, &[u8])) -> Ordering {
    a.0.partial_cmp(&b.0)
        .unwrap_or(Ordering::Equal)
        .then_with(|| a.1.cmp(b.1))
}

impl ScoreBound {
    /// Whether `s` is at or past this bound taken as a minimum.
    pub fn below_min(&self, s: f64) -> bool {
        if self.exclusive {
            s <= self.value
        } else {
            s < self.value
        }
    }
    /// Whether `s` is within this bound taken as a maximum.
    pub fn within_max(&self, s: f64) -> bool {
        if self.exclusive {
            s < self.value
        } else {
            s <= self.value
        }
    }
}

impl LexBound {
    /// Whether `m` falls short of this bound taken as a minimum.
    pub fn below_min(&self, m: &[u8]) -> bool {
        match self {
            LexBound::NegInf => false,
            LexBound::PosInf => true,
            LexBound::Inclusive(b) => m < b.as_slice(),
            LexBound::Exclusive(b) => m <= b.as_slice(),
        }
    }
    /// Whether `m` is within this bound taken as a maximum.
    pub fn within_max(&self, m: &[u8]) -> bool {
        match self {
            LexBound::NegInf => false,
            LexBound::PosInf => true,
            LexBound::Inclusive(b) => m <= b.as_slice(),
            LexBound::Exclusive(b) => m < b.as_slice(),
        }
    }
}

impl<A: Allocator + Clone> ZSet<A> {
    pub fn new_in(seed: Seed, alloc: A) -> Self {
        ZSet {
            dict: Dict::new_in(seed, alloc.clone()),
            blocks: Vec::new_in(alloc),
        }
    }

    fn alloc(&self) -> A {
        self.blocks.allocator().clone()
    }

    pub fn len(&self) -> usize {
        self.dict.len()
    }

    pub fn is_empty(&self) -> bool {
        self.dict.is_empty()
    }

    pub fn score(&self, member: &[u8]) -> Option<f64> {
        self.dict.get(member).copied()
    }

    /// The member at dictionary position `i` — an arbitrary but O(1) pick,
    /// for `ZRANDMEMBER`.
    pub fn nth_unordered(&self, i: usize) -> Option<(&[u8], f64)> {
        self.dict.at(i).map(|(m, s)| (m, *s))
    }

    /// One step of `ZSCAN`, over the member dictionary rather than the order:
    /// see [`Dict::scan`] for the cursor and its guarantee.
    pub fn scan(&self, cursor: u64, count: usize, mut visit: impl FnMut(&[u8], f64)) -> u64 {
        self.dict.scan(cursor, count, |m, s| visit(m, *s))
    }

    // ── the Fenwick tree over block lengths ──

    /// The tree for the blocks as they are now, in place.
    fn rebuild_tree(&mut self) {
        let m = self.blocks.len();
        for n in self.blocks.iter_mut() {
            n.tree = n.entries.len();
        }
        for i in 1..=m {
            let up = i + low_bit(i);
            if up <= m {
                let t = self.blocks[i - 1].tree;
                self.blocks[up - 1].tree += t;
            }
        }
    }

    /// Block `bi` grew or shrank by one.
    fn resize_block(&mut self, bi: usize, grew: bool) {
        let mut i = bi + 1;
        while i <= self.blocks.len() {
            let t = &mut self.blocks[i - 1].tree;
            if grew {
                *t += 1;
            } else {
                *t -= 1;
            }
            i += low_bit(i);
        }
    }

    /// The number of entries in the blocks before block `bi`.
    fn before_block(&self, bi: usize) -> usize {
        let (mut i, mut sum) = (bi, 0);
        while i > 0 {
            sum += self.blocks[i - 1].tree;
            i -= low_bit(i);
        }
        sum
    }

    /// The block holding rank `r` and the offset within it; for `r == len`,
    /// the end of the last block.
    fn locate(&self, r: usize) -> (usize, usize) {
        let m = self.blocks.len();
        if r >= self.len() {
            let last = m.saturating_sub(1);
            return (last, self.blocks.get(last).map_or(0, |n| n.entries.len()));
        }
        // Descend the tree: the most blocks whose lengths sum to at most `r`.
        let (mut pos, mut rest) = (0, r);
        let mut step = if m == 0 { 0 } else { 1 << m.ilog2() };
        while step > 0 {
            if pos + step <= m && self.blocks[pos + step - 1].tree <= rest {
                pos += step;
                rest -= self.blocks[pos - 1].tree;
            }
            step >>= 1;
        }
        (pos, rest)
    }

    // ── searching the order ──

    /// For `pred` holding for a prefix of the order and for nothing after:
    /// the block where it stops holding and the offset within it, or
    /// `(blocks, 0)` when it holds throughout.
    fn search(&self, pred: impl Fn(f64, &[u8]) -> bool) -> (usize, usize) {
        let bi = self
            .blocks
            .partition_point(|n| n.entries.last().is_some_and(|(s, m)| pred(*s, m)));
        let off = self
            .blocks
            .get(bi)
            .map_or(0, |n| n.entries.partition_point(|(s, m)| pred(*s, m)));
        (bi, off)
    }

    /// The number of entries for which `pred` holds, given that it holds for
    /// a prefix of the order and for nothing after: the rank where it stops.
    fn partition_point(&self, pred: impl Fn(f64, &[u8]) -> bool) -> usize {
        let (bi, off) = self.search(pred);
        if bi == self.blocks.len() {
            return self.len();
        }
        self.before_block(bi) + off
    }

    fn rank_of(&self, score: f64, member: &[u8]) -> usize {
        self.partition_point(|s, m| cmp((s, m), (score, member)) == Ordering::Less)
    }

    /// Set `member`'s score, adding it if new; the score it had.
    ///
    /// Everything that allocates happens before anything changes: the new
    /// entry and room for it in the order, then the dictionary's entry. An
    /// allocation failing (the arena unwinds on one) leaves the dictionary
    /// and the order in agreement. A changed score links the new entry
    /// before unlinking the old, which is told apart by its score.
    pub fn insert(&mut self, member: &[u8], score: f64) -> Option<f64> {
        let old = self.dict.get(member).copied();
        if old == Some(score) {
            return old;
        }
        let slot = self.prepare(score, member);
        self.dict.insert(member, score);
        self.link(slot);
        if let Some(s) = old {
            self.unlink(s, member);
        }
        old
    }

    fn prepare(&mut self, score: f64, member: &[u8]) -> Slot<A> {
        let entry = (score, Key::new_in(member, self.alloc()));
        // A split adds a block.
        self.blocks.reserve(1);
        if self.blocks.is_empty() {
            let mut fresh = Vec::new_in(self.alloc());
            fresh.reserve(1);
            return Slot {
                entry,
                bi: 0,
                off: 0,
                fresh: Some(fresh),
            };
        }
        let (mut bi, mut off) = self.search(|s, m| cmp((s, m), (score, member)) == Ordering::Less);
        if bi == self.blocks.len() {
            bi -= 1;
            off = self.blocks[bi].entries.len();
        }
        self.blocks[bi].entries.reserve(1);
        Slot {
            entry,
            bi,
            off,
            fresh: None,
        }
    }

    fn link(&mut self, slot: Slot<A>) {
        let Slot {
            entry,
            bi,
            off,
            fresh,
        } = slot;
        if let Some(mut entries) = fresh {
            entries.push(entry);
            self.blocks.push(Node { entries, tree: 1 });
            return;
        }
        let block = &mut self.blocks[bi].entries;
        block.insert(off, entry);
        let split = block.len() > 2 * BLOCK;
        // The tree counts the entry first: if the tail's allocation, the
        // only one left, fails, the block stays whole, one entry over size.
        self.resize_block(bi, true);
        if split {
            let tail = self.blocks[bi].entries.split_off(BLOCK);
            self.blocks.insert(
                bi + 1,
                Node {
                    entries: tail,
                    tree: 0,
                },
            );
            self.rebuild_tree();
        }
    }

    fn unlink(&mut self, score: f64, member: &[u8]) {
        let (bi, off) = self.search(|s, m| cmp((s, m), (score, member)) == Ordering::Less);
        let block = &mut self.blocks[bi].entries;
        block.remove(off);
        if block.is_empty() {
            self.blocks.remove(bi);
            self.rebuild_tree();
        } else {
            self.resize_block(bi, false);
        }
    }

    pub fn remove(&mut self, member: &[u8]) -> Option<f64> {
        let s = self.dict.remove(member)?;
        self.unlink(s, member);
        Some(s)
    }

    /// The member's rank from the low end.
    pub fn rank(&self, member: &[u8]) -> Option<usize> {
        let s = self.score(member)?;
        Some(self.rank_of(s, member))
    }

    /// Entries from rank `start` upward.
    pub fn iter_from(&self, start: usize) -> impl Iterator<Item = (&[u8], f64)> {
        let (bi, off) = self.locate(start);
        self.blocks
            .iter()
            .skip(bi)
            .enumerate()
            .flat_map(move |(i, n)| n.entries.iter().skip(if i == 0 { off } else { 0 }))
            .map(|(s, m)| (m.as_slice(), *s))
    }

    /// Entries from rank `end - 1` downward, `end` entries in all.
    pub fn iter_rev_from(&self, end: usize) -> impl Iterator<Item = (&[u8], f64)> {
        let (bi, off) = self.locate(end.min(self.len()));
        let head: &[(f64, Key<A>)] = self.blocks.get(bi).map_or(&[], |n| &n.entries[..off]);
        head.iter()
            .rev()
            .chain(
                self.blocks[..bi.min(self.blocks.len())]
                    .iter()
                    .rev()
                    .flat_map(|n| n.entries.iter().rev()),
            )
            .map(|(s, m)| (m.as_slice(), *s))
    }

    pub fn iter(&self) -> impl Iterator<Item = (&[u8], f64)> {
        self.iter_from(0)
    }

    /// The first rank whose score satisfies `min`.
    pub fn score_start(&self, min: &ScoreBound) -> usize {
        self.partition_point(|s, _| min.below_min(s))
    }

    /// One past the last rank whose score satisfies `max`.
    pub fn score_end(&self, max: &ScoreBound) -> usize {
        self.partition_point(|s, _| max.within_max(s))
    }

    /// As `score_start`, by member: meaningful when every score is equal,
    /// which is what the lex commands require.
    pub fn lex_start(&self, min: &LexBound) -> usize {
        self.partition_point(|_, m| min.below_min(m))
    }

    pub fn lex_end(&self, max: &LexBound) -> usize {
        self.partition_point(|_, m| max.within_max(m))
    }

    /// Remove ranks `start..end`; how many went.
    pub fn remove_range(&mut self, start: usize, end: usize) -> usize {
        let doomed: std::vec::Vec<std::vec::Vec<u8>> = self
            .iter_from(start)
            .take(end.saturating_sub(start))
            .map(|(m, _)| m.to_vec())
            .collect();
        for m in &doomed {
            self.remove(m);
        }
        doomed.len()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use allocator_api2::alloc::Global;

    fn zset() -> ZSet<Global> {
        ZSet::new_in(Seed(3, 4), Global)
    }

    fn order(z: &ZSet<Global>) -> std::vec::Vec<(std::vec::Vec<u8>, f64)> {
        z.iter().map(|(m, s)| (m.to_vec(), s)).collect()
    }

    #[test]
    fn keeps_score_then_member_order_across_block_splits() {
        let mut z = zset();
        let mut model: std::collections::BTreeMap<std::vec::Vec<u8>, f64> = Default::default();
        let mut x: u32 = 11;
        for _ in 0..3000 {
            x ^= x << 13;
            x ^= x >> 17;
            x ^= x << 5;
            let m = format!("m{}", x % 700).into_bytes();
            if x.is_multiple_of(5) {
                assert_eq!(z.remove(&m), model.remove(&m));
            } else {
                let s = (x % 50) as f64;
                assert_eq!(z.insert(&m, s), model.insert(m, s));
            }
        }
        let mut want: std::vec::Vec<_> = model.into_iter().collect();
        want.sort_by(|a, b| cmp((a.1, &a.0), (b.1, &b.0)));
        assert_eq!(order(&z), want);
        for (r, (m, _)) in want.iter().enumerate() {
            assert_eq!(z.rank(m), Some(r));
        }
        let rev: std::vec::Vec<_> = z.iter_rev_from(z.len()).map(|(m, _)| m.to_vec()).collect();
        assert_eq!(
            rev,
            want.iter()
                .rev()
                .map(|(m, _)| m.clone())
                .collect::<std::vec::Vec<_>>()
        );
    }

    /// A sorted set is the largest value, so its size is every key's: the
    /// rank tree must not add a field of its own.
    #[test]
    fn the_rank_tree_adds_nothing_to_a_key() {
        assert_eq!(
            std::mem::size_of::<ZSet<Global>>(),
            std::mem::size_of::<Dict<f64, Global>>() + std::mem::size_of::<Vec<u8, Global>>()
        );
    }

    /// Every rank, window and bound agrees with a sorted model while the set
    /// grows past many blocks and is then popped from both ends and the
    /// middle, which empties blocks and rebuilds the tree.
    #[test]
    fn ranks_and_windows_hold_through_splits_and_pops() {
        let mut z = zset();
        let mut x: u32 = 7;
        let mut next = || {
            x ^= x << 13;
            x ^= x >> 17;
            x ^= x << 5;
            x
        };
        for i in 0..5000u32 {
            z.insert(format!("m{i}").as_bytes(), (next() % 1000) as f64);
        }
        // Rescoring moves members between blocks.
        for i in (0..5000u32).step_by(7) {
            z.insert(format!("m{i}").as_bytes(), (next() % 1000) as f64);
        }
        let check = |z: &ZSet<Global>| {
            let want = order(z);
            assert_eq!(want.len(), z.len());
            for (r, (m, s)) in want.iter().enumerate().step_by(37) {
                assert_eq!(z.rank(m), Some(r));
                assert_eq!(z.iter_from(r).next(), Some((m.as_slice(), *s)));
                assert_eq!(z.iter_rev_from(r + 1).next(), Some((m.as_slice(), *s)));
                let b = ScoreBound {
                    value: *s,
                    exclusive: false,
                };
                assert_eq!(z.score_start(&b), want.partition_point(|e| e.1 < *s));
                assert_eq!(z.score_end(&b), want.partition_point(|e| e.1 <= *s));
            }
            assert_eq!(z.iter_rev_from(0).next(), None);
            assert_eq!(z.iter_from(z.len()).next(), None);
            let mid = z.len() / 3;
            let back: std::vec::Vec<_> =
                z.iter_rev_from(mid).map(|(m, s)| (m.to_vec(), s)).collect();
            let want_back: std::vec::Vec<_> = want[..mid].iter().rev().cloned().collect();
            assert_eq!(back, want_back);
        };
        check(&z);
        while !z.is_empty() {
            let first = z.iter().next().map(|(m, _)| m.to_vec()).unwrap();
            let last = z
                .iter_rev_from(z.len())
                .next()
                .map(|(m, _)| m.to_vec())
                .unwrap();
            z.remove(&first);
            z.remove(&last);
            if z.len() > 2 {
                let mid = z
                    .iter_from(z.len() / 2)
                    .next()
                    .map(|(m, _)| m.to_vec())
                    .unwrap();
                z.remove(&mid);
            }
            if z.len() % 500 < 3 {
                check(&z);
            }
        }
        assert!(z.blocks.is_empty());
        // And it fills again from nothing.
        z.insert(b"a", 1.0);
        assert_eq!(z.rank(b"a"), Some(0));
    }

    #[test]
    fn score_and_lex_bounds_give_ranks() {
        let mut z = zset();
        for (i, m) in ["a", "b", "c", "d", "e"].iter().enumerate() {
            z.insert(m.as_bytes(), i as f64);
        }
        let b = |value, exclusive| ScoreBound { value, exclusive };
        assert_eq!(z.score_start(&b(1.0, false)), 1);
        assert_eq!(z.score_start(&b(1.0, true)), 2);
        assert_eq!(z.score_end(&b(3.0, false)), 4);
        assert_eq!(z.score_end(&b(3.0, true)), 3);
        let mut lex = zset();
        for m in ["a", "b", "c", "d"] {
            lex.insert(m.as_bytes(), 0.0);
        }
        assert_eq!(lex.lex_start(&LexBound::Exclusive(b"a".to_vec())), 1);
        assert_eq!(lex.lex_end(&LexBound::Inclusive(b"c".to_vec())), 3);
        assert_eq!(lex.lex_end(&LexBound::PosInf), 4);
        assert_eq!(lex.lex_start(&LexBound::NegInf), 0);
        assert_eq!(z.remove_range(1, 3), 2);
        assert_eq!(
            order(&z)
                .iter()
                .map(|(m, _)| m.as_slice())
                .collect::<std::vec::Vec<_>>(),
            [b"a", b"d", b"e"]
        );
    }
}
