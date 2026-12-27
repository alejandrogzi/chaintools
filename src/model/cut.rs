// Copyright (c) 2026 Alejandro Gonzales-Irribarren <alejandrxgzi@gmail.com>
// Distributed under the terms of the Apache License, Version 2.0.

//! Cuts chains to a stretch of the reference.

use std::ops::Range;

use crate::ChainError;
use crate::io::stream::OwnedChain;
use crate::model::block::Block;

/// The part of a chain in `window`, a stretch of the reference.
///
/// Blocks are cut at its ends, and the part begins and ends with an aligned base:
/// the gaps at both ends are left out. Everything else is as before, also the score,
/// which is that of the whole chain. `None` if the chain aligns no base there. A
/// chain that lies in the window as a whole comes back as it is.
///
/// Fails if the blocks do not fill the span of the chain.
///
/// # Examples
///
/// ```
/// use chaintools::{Block, OwnedChain, Strand, cut_chain};
///
/// let block = |size, gap_reference, gap_query| Block { size, gap_reference, gap_query };
/// let chain = OwnedChain {
///     score: 100,
///     reference_name: b"chr1".to_vec(),
///     reference_size: 1000,
///     reference_strand: Strand::Plus,
///     reference_start: 100,
///     reference_end: 145,
///     query_name: b"q".to_vec(),
///     query_size: 500,
///     query_strand: Strand::Minus,
///     query_start: 0,
///     query_end: 37,
///     id: 1,
///     blocks: vec![block(10, 8, 0), block(20, 0, 0), block(7, 0, 0)],
/// };
/// let part = cut_chain(&chain, 109..125)?.unwrap();
/// assert_eq!((part.reference_start, part.reference_end), (109, 125));
/// assert_eq!((part.query_start, part.query_end), (9, 17));
/// assert_eq!(part.blocks, [block(1, 8, 0), block(7, 0, 0)]);
/// assert!(cut_chain(&chain, 110..118)?.is_none());
/// # Ok::<(), chaintools::ChainError>(())
/// ```
pub fn cut_chain(chain: &OwnedChain, window: Range<u32>) -> Result<Option<OwnedChain>, ChainError> {
    if !fills_its_span(chain) {
        return Err(ChainError::Unsupported {
            msg: format!("the blocks of chain {} do not fill its span", chain.id).into(),
        });
    }
    if window.start <= chain.reference_start && chain.reference_end <= window.end {
        return Ok(Some(chain.clone()));
    }
    let mut cut = Cut::new(window);
    let (mut r, mut q) = (chain.reference_start, chain.query_start);
    // The last has no gap behind it, whatever it says.
    for block in &chain.blocks[..chain.blocks.len().saturating_sub(1)] {
        if r >= cut.window.end {
            break;
        }
        cut.block(r, q, block.size, false);
        r += block.size + block.gap_reference;
        q += block.size + block.gap_query;
    }
    if let Some(last) = chain.blocks.last() {
        cut.block(r, q, last.size, false);
    }
    Ok(cut.done(chain))
}

/// Whether the blocks and the gaps between them end where the chain does. If so, no
/// position that is calculated from them is out of range.
pub(crate) fn fills_its_span(chain: &OwnedChain) -> bool {
    let (inner, last) = match chain.blocks.split_last() {
        Some((last, inner)) => (inner, u64::from(last.size)),
        None => (&[][..], 0),
    };
    let ends_at = |start: u32, end: u32, gap: fn(&Block) -> u32| {
        let inner = inner.iter();
        let inner = inner.map(|block| u64::from(block.size) + u64::from(gap(block)));
        u64::from(start) + inner.sum::<u64>() + last == u64::from(end)
    };
    ends_at(chain.reference_start, chain.reference_end, |block| {
        block.gap_reference
    }) && ends_at(chain.query_start, chain.query_end, |block| block.gap_query)
}

/// Collects the blocks of a chain that are in a window.
pub(crate) struct Cut {
    pub(crate) window: Range<u32>,
    blocks: Vec<Block>,
    /// Where the first begins and the last ends.
    reference: Range<u32>,
    query: Range<u32>,
}

impl Cut {
    pub(crate) fn new(window: Range<u32>) -> Self {
        Cut {
            window,
            blocks: Vec::new(),
            reference: 0..0,
            query: 0..0,
        }
    }

    /// Takes the next block, which begins at `r` and `q`. With `goes_on` it is the
    /// rest of the one before.
    #[inline]
    pub(crate) fn block(&mut self, r: u32, q: u32, size: u32, goes_on: bool) {
        let start = r.max(self.window.start);
        let end = r.saturating_add(size).min(self.window.end);
        // Blocks without bases matter between others: the gaps at their sides are
        // not one gap on both sides.
        let empty = size == 0 && !self.blocks.is_empty() && r < self.window.end;
        if start >= end && !empty {
            return;
        }
        let (start, end) = if empty { (r, r) } else { (start, end) };
        let q = q + (start - r);
        let size = end - start;
        match self.blocks.last_mut() {
            Some(last) if goes_on => last.size += size,
            Some(last) => {
                last.gap_reference = start - self.reference.end;
                last.gap_query = q - self.query.end;
                self.blocks.push(Block {
                    size,
                    gap_reference: 0,
                    gap_query: 0,
                });
            }
            None => {
                (self.reference.start, self.query.start) = (start, q);
                self.blocks.push(Block {
                    size,
                    gap_reference: 0,
                    gap_query: 0,
                });
            }
        }
        (self.reference.end, self.query.end) = (end, q + size);
    }

    /// The part of `chain` that the blocks are of.
    pub(crate) fn done(self, chain: &OwnedChain) -> Option<OwnedChain> {
        without_end_gap(OwnedChain {
            reference_name: chain.reference_name.clone(),
            query_name: chain.query_name.clone(),
            reference_start: self.reference.start,
            reference_end: self.reference.end,
            query_start: self.query.start,
            query_end: self.query.end,
            blocks: self.blocks,
            ..*chain
        })
    }
}

/// Ends a chain at its last base: without blocks of 0 bases there, and the gaps before
/// them. `None` if it has no base.
pub(crate) fn without_end_gap(mut chain: OwnedChain) -> Option<OwnedChain> {
    while chain.blocks.last()?.size == 0 {
        chain.blocks.pop();
        let last = chain.blocks.last_mut()?;
        chain.reference_end -= last.gap_reference;
        chain.query_end -= last.gap_query;
        (last.gap_reference, last.gap_query) = (0, 0);
    }
    Some(chain)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Strand;

    fn chain(blocks: &[(u32, u32, u32)]) -> OwnedChain {
        let last = blocks.len() - 1;
        let sum = |gap: fn(&(u32, u32, u32)) -> u32| -> u32 {
            blocks.iter().map(|block| block.0).sum::<u32>()
                + blocks[..last].iter().map(gap).sum::<u32>()
        };
        OwnedChain {
            score: 5,
            reference_name: b"r".to_vec(),
            reference_size: 10_000,
            reference_strand: Strand::Plus,
            reference_start: 100,
            reference_end: 100 + sum(|block| block.1),
            query_name: b"q".to_vec(),
            query_size: 10_000,
            query_strand: Strand::Plus,
            query_start: 7,
            query_end: 7 + sum(|block| block.2),
            id: 3,
            blocks: blocks
                .iter()
                .map(|&(size, gap_reference, gap_query)| Block {
                    size,
                    gap_reference,
                    gap_query,
                })
                .collect(),
        }
    }

    /// Every pair of aligned bases.
    fn pairs(chain: &OwnedChain) -> Vec<(u32, u32)> {
        let (mut r, mut q) = (chain.reference_start, chain.query_start);
        let mut pairs = Vec::new();
        for block in &chain.blocks {
            pairs.extend((0..block.size).map(|n| (r + n, q + n)));
            r += block.size + block.gap_reference;
            q += block.size + block.gap_query;
        }
        assert_eq!((r, q), (chain.reference_end, chain.query_end));
        pairs
    }

    #[test]
    fn every_window_has_the_pairs_of_the_chain() {
        let chain = chain(&[
            (3, 2, 0),
            (0, 0, 4),
            (5, 0, 0),
            (2, 6, 6),
            (0, 3, 0),
            (0, 0, 2),
            (4, 0, 0),
        ]);
        let all = pairs(&chain);
        for start in 98..=chain.reference_end + 2 {
            for end in start..=chain.reference_end + 2 {
                let wanted: Vec<_> = all
                    .iter()
                    .copied()
                    .filter(|&(r, _)| (start..end).contains(&r))
                    .collect();
                match cut_chain(&chain, start..end).unwrap() {
                    None => assert!(wanted.is_empty(), "{start}-{end}"),
                    Some(part) => {
                        assert_eq!(pairs(&part), wanted, "{start}-{end}");
                        assert_eq!(part.reference_start, wanted[0].0);
                        assert_eq!(part.reference_end, wanted[wanted.len() - 1].0 + 1);
                        assert_eq!(part.query_start, wanted[0].1);
                        assert_eq!((part.score, part.id), (5, 3));
                    }
                }
            }
        }
    }

    #[test]
    fn empty_blocks_stay_between_others_only() {
        let blocks = [(3, 2, 0), (0, 0, 4), (5, 9, 0), (0, 0, 0)];
        let chain = chain(&blocks);
        // As a whole it is not touched.
        let whole = cut_chain(&chain, 0..500).unwrap().unwrap();
        assert_eq!(whole.blocks, chain.blocks);
        let sizes = |window: Range<u32>| -> Vec<(u32, u32, u32)> {
            let part = cut_chain(&chain, window).unwrap().unwrap();
            let blocks = part.blocks.iter();
            blocks
                .map(|block| (block.size, block.gap_reference, block.gap_query))
                .collect()
        };
        assert_eq!(sizes(101..500), [(2, 2, 0), (0, 0, 4), (5, 0, 0)]);
        assert_eq!(sizes(0..105), [(3, 0, 0)]);
        assert_eq!(sizes(0..106), [(3, 2, 0), (0, 0, 4), (1, 0, 0)]);
        assert_eq!(sizes(105..500), [(5, 0, 0)]);
    }

    #[test]
    fn blocks_that_do_not_fill_the_span_are_an_error() {
        let good = chain(&[(3, 2, 0), (5, 0, 4), (4, 0, 0)]);
        let changed = |change: fn(&mut OwnedChain)| {
            let mut chain = good.clone();
            change(&mut chain);
            chain
        };
        for (n, bad) in [
            changed(|chain| chain.blocks[0].size = u32::MAX),
            changed(|chain| chain.blocks[1].gap_query = u32::MAX),
            changed(|chain| chain.blocks[2].size = 5),
            changed(|chain| chain.query_end += 1),
            changed(|chain| chain.reference_end = 99),
            changed(|chain| chain.blocks.clear()),
        ]
        .iter()
        .enumerate()
        {
            for window in [0..u32::MAX, 101..105, 0..1] {
                assert!(cut_chain(bad, window.clone()).is_err(), "{n} {window:?}");
            }
        }
        // A gap behind the last block says nothing.
        let ends = changed(|chain| chain.blocks[2].gap_query = u32::MAX);
        assert!(cut_chain(&ends, 101..u32::MAX).unwrap().is_some());
    }
}
