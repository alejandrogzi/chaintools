// Copyright (c) 2026 Alejandro Gonzales-Irribarren <alejandrxgzi@gmail.com>
// Distributed under the terms of the Apache License, Version 2.0.

//! Makes chains from A to C of chains from A to B and from B to C.

use std::collections::HashMap;
use std::ops::Range;
use std::sync::OnceLock;

use crate::ChainError;
use crate::io::stream::OwnedChain;
use crate::model::block::Block;
use crate::model::chain::Strand;
use crate::model::cut::fills_its_span;

/// Makes chains from A to C of the chains `first` from A to B and `second` from B
/// to C. B is the query of the first and the reference of the second.
///
/// Every chain of `first` gives one chain with each chain of `second` that has an
/// aligned base of B in common with it. So chains that lie over each other on B all
/// count, and a base of A can be in several chains. They come in the order of `first`,
/// and for each of these in that of `second`, with the ids 1, 2, 3, ... The score is
/// 0, since that of the new alignment is not known.
///
/// A chain begins and ends with an aligned base. Blocks that touch on both sides are
/// one, and a gap on both sides stays one gap.
///
/// Fails if a chain has its reference on `-`, if its blocks do not fill its span, or if
/// a sequence of B or C has different sizes.
///
/// # Examples
///
/// ```
/// use chaintools::{StreamingReader, compose_chains};
///
/// // The first aligns 80..120 of b, in the other direction. The second has a gap at 85..90.
/// let first = "chain 9 a 90 + 10 50 b 200 - 80 120 1\n40\n\n";
/// let second = "chain 9 b 200 + 70 130 c 70 + 5 60 1\n15\t5\t0\n40\n\n";
/// let chains = |text: &'static str| {
///     let mut reader = StreamingReader::new(text.as_bytes());
///     std::iter::from_fn(move || reader.next_chain().transpose()).collect::<Result<Vec<_>, _>>()
/// };
/// let composed = compose_chains(chains(first)?, chains(second)?)?;
/// let mut text = Vec::new();
/// chaintools::write_chain_dense(&mut text, &composed[0])?;
/// let expected = "chain 0 a 90 + 10 50 c 70 - 20 55 1\n30\t5\t0\n5\n\n";
/// assert_eq!(String::from_utf8(text).unwrap(), expected);
/// # Ok::<(), chaintools::ChainError>(())
/// ```
pub fn compose_chains(
    first: impl IntoIterator<Item = OwnedChain>,
    second: impl IntoIterator<Item = OwnedChain>,
) -> Result<Vec<OwnedChain>, ChainError> {
    let composer = Composer::new(second)?;
    let (mut all, mut sizes) = (Vec::new(), HashMap::new());
    for chain in first {
        composer.compose(&chain, &mut all)?;
        let size = chain.reference_size;
        let before = *sizes.entry(chain.reference_name.clone()).or_insert(size);
        same_size(&chain.reference_name, size, before)?;
    }
    for (chain, id) in all.iter_mut().zip(1..) {
        chain.id = id;
    }
    Ok(all)
}

/// The chains from B to C, to be put behind chains from A to B that come one by one.
///
/// [`compose_chains`] says what comes out. Of each block 12 bytes are kept, and of each
/// chain about 50.
#[derive(Debug, Default)]
pub struct Composer {
    /// The sequences of B.
    b: HashMap<Vec<u8>, Sequence>,
    /// Names and sizes of the sequences of C.
    c: Vec<(Vec<u8>, u32)>,
    numbers: HashMap<Vec<u8>, u32>,
    chains: Vec<Second>,
    /// Those of all chains, one after the other.
    blocks: Vec<Aligned>,
}

/// The chains on a sequence of B.
#[derive(Debug)]
struct Sequence {
    size: u32,
    spans: Vec<Span>,
    /// The spans, sorted by their starts, made when they are needed.
    sorted: OnceLock<Vec<Span>>,
}

/// What a chain spans on B.
#[derive(Debug, Clone, Copy)]
struct Span {
    start: u32,
    end: u32,
    /// The highest end in the part of the sorted list of which this is the middle.
    highest: u32,
    chain: u32,
}

/// A chain from B to C.
#[derive(Debug)]
struct Second {
    /// The number of its sequence of C.
    c: u32,
    strand: Strand,
    /// Where its blocks end among all.
    end: usize,
}

/// A block and where it begins.
#[derive(Debug, Clone, Copy)]
struct Aligned {
    r: u32,
    q: u32,
    size: u32,
}

impl Composer {
    /// Takes all chains from B to C.
    pub fn new(chains: impl IntoIterator<Item = OwnedChain>) -> Result<Self, ChainError> {
        let mut all = Composer::default();
        for chain in chains {
            all.add(&chain)?;
        }
        Ok(all)
    }

    /// Adds a chain from B to C behind the others.
    pub fn add(&mut self, chain: &OwnedChain) -> Result<(), ChainError> {
        check(chain)?;
        let number = |count: usize| u32::try_from(count).map_err(|_| error("too many chains"));
        let size = chain.query_size;
        let c = match self.numbers.get(&chain.query_name) {
            Some(&c) => c,
            None => {
                let c = number(self.c.len())?;
                self.c.push((chain.query_name.clone(), size));
                self.numbers.insert(chain.query_name.clone(), c);
                c
            }
        };
        same_size(&chain.query_name, size, self.c[c as usize].1)?;
        let size = chain.reference_size;
        let b = match self.b.get_mut(&chain.reference_name) {
            Some(b) => b,
            None => {
                let name = chain.reference_name.clone();
                self.b.entry(name).or_insert(Sequence {
                    size,
                    spans: Vec::new(),
                    sorted: OnceLock::new(),
                })
            }
        };
        same_size(&chain.reference_name, size, b.size)?;
        b.sorted.take();
        b.spans.push(Span {
            start: chain.reference_start,
            end: chain.reference_end,
            highest: 0,
            chain: number(self.chains.len())?,
        });
        self.blocks.extend(aligned(chain));
        self.chains.push(Second {
            c,
            strand: chain.query_strand,
            end: self.blocks.len(),
        });
        Ok(())
    }

    /// Whether a chain from B to C is on this sequence of B.
    pub fn has(&self, name: &[u8]) -> bool {
        self.b.contains_key(name)
    }

    /// Adds the chains from A to C that a chain from A to B gives to `composed`. Their
    /// ids are 0.
    pub fn compose(
        &self,
        first: &OwnedChain,
        composed: &mut Vec<OwnedChain>,
    ) -> Result<(), ChainError> {
        check(first)?;
        let Some(b) = self.b.get(&first.query_name) else {
            return Ok(());
        };
        same_size(&first.query_name, first.query_size, b.size)?;
        let minus = first.query_strand == Strand::Minus;
        let span = match minus {
            false => first.query_start..first.query_end,
            true => b.size - first.query_end..b.size - first.query_start,
        };
        let mut found = Vec::new();
        find(b.sorted(), &span, &mut found);
        if found.is_empty() {
            return Ok(());
        }
        found.sort_unstable();
        let blocks: Vec<Aligned> = aligned(first).collect();
        for number in found {
            let number = number as usize;
            let second = &self.chains[number];
            let (c_name, c_size) = &self.c[second.c as usize];
            let start = number.checked_sub(1).map_or(0, |n| self.chains[n].end);
            let theirs = &self.blocks[start..second.end];
            // If the first goes backwards on B, so does the walk over the second, and
            // C is on its other strand.
            let common = if minus {
                common(&blocks, theirs.len(), |n| {
                    let block = theirs[theirs.len() - 1 - n];
                    Aligned {
                        r: b.size - block.r - block.size,
                        q: c_size - block.q - block.size,
                        ..block
                    }
                })
            } else {
                common(&blocks, theirs.len(), |n| theirs[n])
            };
            let Some(start) = common.start else {
                continue;
            };
            composed.push(OwnedChain {
                score: 0,
                reference_name: first.reference_name.clone(),
                reference_size: first.reference_size,
                reference_strand: Strand::Plus,
                reference_start: start.0,
                reference_end: common.end.0,
                query_name: c_name.clone(),
                query_size: *c_size,
                query_strand: match (minus, second.strand) {
                    (false, strand) => strand,
                    (true, Strand::Plus) => Strand::Minus,
                    (true, Strand::Minus) => Strand::Plus,
                },
                query_start: start.1,
                query_end: common.end.1,
                id: 0,
                blocks: common.blocks,
            });
        }
        Ok(())
    }
}

/// Blocks from A to C, and where the first begins and the last ends.
#[derive(Default)]
struct Common {
    start: Option<(u32, u32)>,
    end: (u32, u32),
    blocks: Vec<Block>,
}

impl Common {
    fn add(&mut self, a: u32, c: u32, size: u32) {
        let end = std::mem::replace(&mut self.end, (a + size, c + size));
        match self.blocks.last_mut() {
            Some(last) if end == (a, c) => {
                last.size += size;
                return;
            }
            Some(last) => (last.gap_reference, last.gap_query) = (a - end.0, c - end.1),
            None => self.start = Some((a, c)),
        }
        self.blocks.push(Block {
            size,
            gap_reference: 0,
            gap_query: 0,
        });
    }
}

/// What the blocks `first` from A to B and the `count` blocks `second` from B to C have
/// in common on B. Both rise on all sides.
fn common(first: &[Aligned], count: usize, second: impl Fn(usize) -> Aligned) -> Common {
    let mut common = Common::default();
    let (mut n, mut m) = (0, 0);
    while n < first.len() && m < count {
        let (x, y) = (first[n], second(m));
        let (start, end) = (x.q.max(y.r), (x.q + x.size).min(y.r + y.size));
        if start < end {
            common.add(x.r + (start - x.q), y.q + (start - y.r), end - start);
        }
        // Many blocks of one can lie in a gap of the other, or before it.
        if x.q + x.size <= y.r {
            n += next(first.len() - n, |k| first[n + k], |x| x.q, y.r);
        } else if y.r + y.size <= x.q {
            m += next(count - m, |k| second(m + k), |y| y.r, x.q);
        } else {
            let (x_ends, y_ends) = (x.q + x.size == end, y.r + y.size == end);
            n += usize::from(x_ends);
            m += usize::from(y_ends);
        }
    }
    common
}

/// The first of `count` blocks that ends behind `position`. It is no more than twice
/// as far as is looked, so near ones cost little.
fn next(
    count: usize,
    block: impl Fn(usize) -> Aligned,
    start: impl Fn(Aligned) -> u32,
    position: u32,
) -> usize {
    let before = |n: usize| {
        let block = block(n);
        start(block) + block.size <= position
    };
    let (mut low, mut step) = (0, 1);
    while low + step < count && before(low + step) {
        low += step;
        step *= 2;
    }
    // `low` ends before the position, and `high` does not or is behind the last.
    let mut high = count.min(low + step);
    while low + 1 < high {
        let middle = low.midpoint(high);
        if before(middle) {
            low = middle;
        } else {
            high = middle;
        }
    }
    high
}

/// The blocks of a chain with their starts.
fn aligned(chain: &OwnedChain) -> impl Iterator<Item = Aligned> {
    let (mut r, mut q) = (chain.reference_start, chain.query_start);
    chain.blocks.iter().map(move |block| {
        let size = block.size;
        let this = Aligned { r, q, size };
        // What stands behind the last block says nothing.
        r = r.wrapping_add(size).wrapping_add(block.gap_reference);
        q = q.wrapping_add(size).wrapping_add(block.gap_query);
        this
    })
}

impl Sequence {
    fn sorted(&self) -> &[Span] {
        self.sorted.get_or_init(|| {
            let mut spans = self.spans.clone();
            spans.sort_unstable_by_key(|span| (span.start, span.chain));
            set_highest(&mut spans);
            spans
        })
    }
}

/// Sets [`Span::highest`] and returns it for the middle of the list.
fn set_highest(spans: &mut [Span]) -> u32 {
    if spans.is_empty() {
        return 0;
    }
    let (left, rest) = spans.split_at_mut(spans.len() / 2);
    let (middle, right) = rest.split_first_mut().expect("it is not empty");
    middle.highest = middle.end.max(set_highest(left)).max(set_highest(right));
    middle.highest
}

/// Finds the chains that span a base of `range`.
fn find(spans: &[Span], range: &Range<u32>, found: &mut Vec<u32>) {
    let half = spans.len() / 2;
    let Some(middle) = spans.get(half).filter(|span| span.highest > range.start) else {
        return;
    };
    find(&spans[..half], range, found);
    if middle.start < range.end {
        if middle.end > range.start {
            found.push(middle.chain);
        }
        find(&spans[half + 1..], range, found);
    }
}

/// Fails if positions of the chain cannot be calculated.
fn check(chain: &OwnedChain) -> Result<(), ChainError> {
    let wrong = |what: &str| Err(error(&format!("chain {}: {what}", chain.id)));
    if chain.reference_strand != Strand::Plus {
        return wrong("its reference is on -");
    }
    if chain.reference_end > chain.reference_size || chain.query_end > chain.query_size {
        return wrong("it ends behind the end of its sequence");
    }
    if !fills_its_span(chain) {
        return wrong("its blocks do not fill its span");
    }
    Ok(())
}

fn same_size(name: &[u8], size: u32, before: u32) -> Result<(), ChainError> {
    if size == before {
        return Ok(());
    }
    let name = String::from_utf8_lossy(name);
    Err(error(&format!(
        "{name} has {size} bases in one chain and {before} in another: they are not of one genome"
    )))
}

fn error(message: &str) -> ChainError {
    ChainError::Unsupported {
        msg: message.to_owned().into(),
    }
}
