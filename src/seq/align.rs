// Copyright (c) 2026 Alejandro Gonzales-Irribarren <alejandrxgzi@gmail.com>
// Distributed under the terms of the Apache License, Version 2.0.

//! Chains at the level of bases: segments, scores, aligned rows and CIGARs.
//!
//! A chain says which bases are aligned and leaves open what happens where both
//! genomes have a gap at the same place. [`Segments`] cuts it there (and, if
//! asked, at long gaps), so that every [`Segment`] is one ordinary gapped
//! alignment. [`Aligned`] adds the bases and gives the score, the rows of a MAF
//! block, or the operations of a CIGAR; [`write_maf_block`] and [`PafRecord`]
//! write them.
//!
//! Query coordinates are those of the chain: for a query on the reverse strand
//! they count from the end of the sequence, and the bases passed in are its
//! reverse complement.

use std::ops::Range;

use super::genome::Genome;
use super::revcomp::complement_base;
use super::score::chainscore::score_ungapped_slices;
use super::score::scoring::{CompactMatrix, ScoreMatrix};
use crate::io::stream::OwnedChain;
use crate::model::block::Block;
use crate::model::chain::Strand;
use crate::model::error::ChainError;

/// The longest gap `netToAxt`, `chainToAxt` and so the usual `.sing.maf` keep
/// inside one alignment.
pub const KENT_MAX_GAP: u32 = 100;

/// A stretch of a chain without a gap on both sides at once.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Segment {
    pub reference: Range<u32>,
    /// On the strand of the chain.
    pub query: Range<u32>,
    /// Which blocks of the chain it holds. The gaps after the last of them are
    /// not part of the segment.
    pub blocks: Range<usize>,
}

/// Iterates over the [`Segment`]s of a chain.
///
/// # Examples
///
/// ```
/// use chaintools::Block;
/// use chaintools::seq::align::Segments;
///
/// let block = |size, gap_reference, gap_query| Block { size, gap_reference, gap_query };
/// let blocks = [block(10, 3, 0), block(5, 2, 7), block(8, 0, 0)];
/// let segments: Vec<_> = Segments::new(100..128, 40..70, &blocks, None)?.collect();
///
/// // The gap of the reference alone stays inside, the gap of both cuts.
/// assert_eq!(segments[0].reference, 100..118);
/// assert_eq!(segments[1].query, 62..70);
/// assert_eq!(Segments::new(100..128, 40..70, &blocks, Some(2))?.count(), 3);
/// # Ok::<(), chaintools::ChainError>(())
/// ```
#[derive(Debug, Clone)]
pub struct Segments<'a> {
    blocks: &'a [Block],
    max_gap: u32,
    next: usize,
    reference: u32,
    query: u32,
}

impl<'a> Segments<'a> {
    /// Takes the spans and the blocks of a chain. A gap longer than `max_gap`
    /// cuts as well; with `None` no one-sided gap does.
    ///
    /// Fails if the blocks do not add up to the spans.
    pub fn new(
        reference: Range<u32>,
        query: Range<u32>,
        blocks: &'a [Block],
        max_gap: Option<u32>,
    ) -> Result<Self, ChainError> {
        let last = blocks.len().saturating_sub(1);
        let mut ends = [u64::from(reference.start), u64::from(query.start)];
        for (n, block) in blocks.iter().enumerate() {
            let gaps = if n < last {
                [block.gap_reference, block.gap_query]
            } else {
                [0, 0]
            };
            for (end, gap) in ends.iter_mut().zip(gaps) {
                *end += u64::from(block.size) + u64::from(gap);
            }
        }
        if ends != [u64::from(reference.end), u64::from(query.end)] {
            return Err(ChainError::Unsupported {
                msg: format!(
                    "the blocks of a chain end at {} and {}, its header says {} and {}",
                    ends[0], ends[1], reference.end, query.end
                )
                .into(),
            });
        }
        Ok(Self {
            blocks,
            max_gap: max_gap.unwrap_or(u32::MAX),
            next: 0,
            reference: reference.start,
            query: query.start,
        })
    }
}

impl Iterator for Segments<'_> {
    type Item = Segment;

    fn next(&mut self) -> Option<Segment> {
        loop {
            let first = self.next;
            let (reference, query) = (self.reference, self.query);
            // Cannot overflow: `new` added the same numbers up.
            let (mut reference_end, mut query_end) = (reference, query);
            loop {
                let block = self.blocks.get(self.next)?;
                self.next += 1;
                reference_end += block.size;
                query_end += block.size;
                if self.next == self.blocks.len() {
                    break;
                }
                let (gap_reference, gap_query) = (block.gap_reference, block.gap_query);
                if (gap_reference > 0 && gap_query > 0)
                    || gap_reference.max(gap_query) > self.max_gap
                {
                    self.reference = reference_end + gap_reference;
                    self.query = query_end + gap_query;
                    break;
                }
                reference_end += gap_reference;
                query_end += gap_query;
            }
            // Only blocks of size zero can leave nothing to align.
            if reference < reference_end || query < query_end {
                return Some(Segment {
                    reference: reference..reference_end,
                    query: query..query_end,
                    blocks: first..self.next,
                });
            }
        }
    }
}

/// The segments of some chains, to be used in any order and by several threads.
///
/// This holds where they are; the bases are read when [`SegmentSet::bases`] is
/// called.
#[derive(Debug, Default)]
pub struct SegmentSet {
    /// Without their blocks.
    chains: Vec<OwnedChain>,
    blocks: Vec<Block>,
    segments: Vec<(u32, Segment)>,
}

impl SegmentSet {
    /// Cuts a chain into segments, as [`Segments`] does, and adds them.
    pub fn add(&mut self, mut chain: OwnedChain, max_gap: Option<u32>) -> Result<(), ChainError> {
        let number = u32::try_from(self.chains.len()).map_err(|_| ChainError::Unsupported {
            msg: "too many chains at once".into(),
        })?;
        let first = self.blocks.len();
        let segments = Segments::new(
            chain.reference_start..chain.reference_end,
            chain.query_start..chain.query_end,
            &chain.blocks,
            max_gap,
        )?;
        self.segments.extend(segments.map(|mut segment| {
            segment.blocks = segment.blocks.start + first..segment.blocks.end + first;
            (number, segment)
        }));
        self.blocks.append(&mut chain.blocks);
        chain.blocks = Vec::new();
        self.chains.push(chain);
        Ok(())
    }

    /// Sorts the segments by the name of the reference sequence, in the order of its
    /// bytes, and by their start. Of those with the same start the last comes first,
    /// as `axtSort` has it.
    pub fn sort(&mut self) {
        let mut names: Vec<&[u8]> = self
            .chains
            .iter()
            .map(|chain| &*chain.reference_name)
            .collect();
        names.sort_unstable();
        names.dedup();
        let ranks: Vec<usize> = self
            .chains
            .iter()
            .map(|chain| names.partition_point(|name| *name < &*chain.reference_name))
            .collect();
        self.segments.reverse();
        self.segments
            .sort_by_key(|(chain, segment)| (ranks[*chain as usize], segment.reference.start));
    }

    /// The number of segments.
    pub fn len(&self) -> usize {
        self.segments.len()
    }

    /// Whether there are none.
    pub fn is_empty(&self) -> bool {
        self.segments.is_empty()
    }

    /// Segment `n`: the number of its chain, counted from 0 in the order in which
    /// they were added; the chain, without blocks; and where the segment is.
    pub fn get(&self, n: usize) -> (usize, &OwnedChain, &Segment) {
        let (chain, segment) = &self.segments[n];
        (*chain as usize, &self.chains[*chain as usize], segment)
    }

    /// Reads the bases of segment `n` into `bases`, which is used again.
    pub fn bases<'a>(
        &'a self,
        n: usize,
        genomes: Genomes,
        bases: &'a mut Bases,
    ) -> Result<Aligned<'a>, ChainError> {
        let (_, chain, segment) = self.get(n);
        genomes.read(chain, segment, bases)?;
        Ok(Aligned::new(
            segment,
            &self.blocks,
            &bases.reference,
            &bases.query,
        ))
    }
}

/// The two genomes of some chains.
#[derive(Debug, Clone, Copy)]
pub struct Genomes<'g> {
    pub reference: &'g Genome,
    pub query: &'g Genome,
}

/// The bases of a segment on both sides, in the direction of the chain.
#[derive(Debug, Default)]
pub struct Bases {
    pub reference: Vec<u8>,
    pub query: Vec<u8>,
}

impl Genomes<'_> {
    /// Reads the bases of a segment of `chain`. Those of the reference are on its
    /// plus strand, as in every usual chain file.
    ///
    /// Fails if a genome does not have the sequence with the size that the chain
    /// says: these are not the genomes that were aligned.
    pub fn read(
        &self,
        chain: &OwnedChain,
        segment: &Segment,
        bases: &mut Bases,
    ) -> Result<(), ChainError> {
        let sides = [
            (
                self.reference,
                &chain.reference_name,
                chain.reference_size,
                Strand::Plus,
                &segment.reference,
                &mut bases.reference,
            ),
            (
                self.query,
                &chain.query_name,
                chain.query_size,
                chain.query_strand,
                &segment.query,
                &mut bases.query,
            ),
        ];
        for (genome, name, size, strand, range, bases) in sides {
            if let Some(known) = genome.size(name).filter(|known| *known != size) {
                return Err(ChainError::Unsupported {
                    msg: format!(
                        "chain {} says that {} has {size} bases, but the genome has {known}",
                        chain.id,
                        String::from_utf8_lossy(name)
                    )
                    .into(),
                });
            }
            genome.read_stranded(name, range.clone(), strand == Strand::Minus, bases)?;
        }
        Ok(())
    }
}

/// How alignments are scored: a matrix for the bases, and for each gap `open`
/// once plus `extend` for each base of it.
#[derive(Debug, Clone)]
pub struct Scoring {
    pub matrix: CompactMatrix,
    pub open: i64,
    pub extend: i64,
}

impl Scoring {
    /// HOXD70 with 400 to open and 30 to extend, as `netToAxt` and `chainToAxt`
    /// score. A pair with an `N` counts nothing.
    pub fn hoxd70() -> Self {
        Self {
            matrix: ScoreMatrix::default_dna().compact(),
            open: 400,
            extend: 30,
        }
    }
}

/// A segment with its bases.
#[derive(Debug, Clone, Copy)]
pub struct Aligned<'a> {
    blocks: &'a [Block],
    reference: &'a [u8],
    query: &'a [u8],
}

/// One stretch of a segment.
enum Step<'a> {
    Pairs(&'a [u8], &'a [u8]),
    ReferenceOnly(&'a [u8]),
    QueryOnly(&'a [u8]),
}

impl<'a> Aligned<'a> {
    /// Joins a segment of the chain with these `blocks` and its bases, without
    /// gaps, in the direction of the chain.
    ///
    /// # Panics
    ///
    /// If there are not as many bases as the segment has.
    pub fn new(
        segment: &Segment,
        blocks: &'a [Block],
        reference: &'a [u8],
        query: &'a [u8],
    ) -> Self {
        assert_eq!(reference.len(), segment.reference.len());
        assert_eq!(query.len(), segment.query.len());
        Self {
            blocks: &blocks[segment.blocks.clone()],
            reference,
            query,
        }
    }

    fn steps(&self, mut each: impl FnMut(Step<'a>)) {
        let (mut reference, mut query) = (self.reference, self.query);
        let mut take = |sizes: (u32, u32)| {
            let (left, rest) = reference.split_at(sizes.0 as usize);
            reference = rest;
            let (right, rest) = query.split_at(sizes.1 as usize);
            query = rest;
            (left, right)
        };
        for (n, block) in self.blocks.iter().enumerate() {
            if block.size > 0 {
                let (left, right) = take((block.size, block.size));
                each(Step::Pairs(left, right));
            }
            if n + 1 == self.blocks.len() {
                break;
            }
            if block.gap_reference > 0 {
                each(Step::ReferenceOnly(take((block.gap_reference, 0)).0));
            }
            if block.gap_query > 0 {
                each(Step::QueryOnly(take((0, block.gap_query)).1));
            }
        }
    }

    /// The score of the segment.
    pub fn score(&self, scoring: &Scoring) -> i64 {
        let mut score = 0;
        let mut in_gap = false;
        self.steps(|step| match step {
            Step::Pairs(reference, query) => {
                score += score_ungapped_slices(query, reference, &scoring.matrix);
                in_gap = false;
            }
            Step::ReferenceOnly(bases) | Step::QueryOnly(bases) => {
                if !std::mem::replace(&mut in_gap, true) {
                    score -= scoring.open;
                }
                score -= scoring.extend * bases.len() as i64;
            }
        });
        score
    }

    /// Writes the two rows of the alignment, with `-` in the gaps. The buffers
    /// are emptied first.
    pub fn rows(&self, reference_row: &mut Vec<u8>, query_row: &mut Vec<u8>) {
        let pairs: usize = self.blocks.iter().map(|block| block.size as usize).sum();
        let columns = self.reference.len() + self.query.len() - pairs;
        for row in [&mut *reference_row, &mut *query_row] {
            row.clear();
            row.reserve(columns);
        }
        self.steps(|step| {
            let (reference, query) = match step {
                Step::Pairs(reference, query) => (reference, query),
                Step::ReferenceOnly(bases) => (bases, [].as_slice()),
                Step::QueryOnly(bases) => ([].as_slice(), bases),
            };
            let width = reference.len().max(query.len());
            for (row, bases) in [(&mut *reference_row, reference), (&mut *query_row, query)] {
                row.extend_from_slice(bases);
                row.resize(row.len() + width - bases.len(), b'-');
            }
        });
    }

    /// The operations of the CIGAR. With `canonical`, every gap that can move
    /// along a repeat stands where `paffy left_align --canonical` puts it.
    pub fn cigar(&self, canonical: bool) -> Cigar {
        let mut runs = Vec::with_capacity(2 * self.blocks.len());
        self.steps(|step| match step {
            Step::Pairs(bases, _) => push(&mut runs, Run::Pairs, bases.len()),
            Step::ReferenceOnly(bases) => push(&mut runs, Run::ReferenceOnly, bases.len()),
            Step::QueryOnly(bases) => push(&mut runs, Run::QueryOnly, bases.len()),
        });
        if canonical {
            let sides = Sides {
                reference: self.reference,
                query: self.query,
            };
            runs = shift_right(&sides, &shift_left(&sides, &runs));
        }

        let mut cigar = Cigar::default();
        let (mut reference, mut query) = (self.reference, self.query);
        for (run, length) in runs {
            match run {
                Run::Pairs => {
                    let pairs = reference[..length].iter().zip(&query[..length]);
                    for (left, right) in pairs {
                        cigar.push(
                            if left.eq_ignore_ascii_case(right) {
                                Op::Match
                            } else {
                                Op::Mismatch
                            },
                            1,
                        );
                    }
                    reference = &reference[length..];
                    query = &query[length..];
                }
                Run::ReferenceOnly => {
                    cigar.push(Op::Deletion, length as u32);
                    reference = &reference[length..];
                }
                Run::QueryOnly => {
                    cigar.push(Op::Insertion, length as u32);
                    query = &query[length..];
                }
            }
        }
        cigar
    }
}

/// An operation of a CIGAR, as seen from the reference.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Op {
    /// `=`: the same letter on both sides, in either case (so also two `N`).
    Match,
    /// `X`: two different letters.
    Mismatch,
    /// `I`: bases of the query alone.
    Insertion,
    /// `D`: bases of the reference alone.
    Deletion,
}

impl Op {
    pub fn symbol(self) -> u8 {
        match self {
            Op::Match => b'=',
            Op::Mismatch => b'X',
            Op::Insertion => b'I',
            Op::Deletion => b'D',
        }
    }
}

/// The operations of an alignment, with their lengths.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Cigar {
    pub ops: Vec<(Op, u32)>,
    /// Columns with the same letter on both sides.
    pub matches: u64,
    /// All columns.
    pub columns: u64,
}

impl Cigar {
    #[inline]
    fn push(&mut self, op: Op, length: u32) {
        if op == Op::Match {
            self.matches += u64::from(length);
        }
        self.columns += u64::from(length);
        match self.ops.last_mut() {
            Some((last, total)) if *last == op => *total += length,
            _ => self.ops.push((op, length)),
        }
    }
}

// The placement of gaps below is a port of `paf_left_align2`,
// `paf_gap_goes_right` and `paf_canonical_shift_right` of paffy, so that the
// result is the same operation for operation.
//
// https://github.com/ComparativeGenomicsToolkit/paffy, impl/paf.c at commit
// 5e8f038902278542f7f4d1f01bcb8417fd9b7861:
//
// Copyright (C) 2011 by Benedict Paten (benedictpaten@gmail.com)
//
// Permission is hereby granted, free of charge, to any person obtaining a copy
// of this software and associated documentation files (the "Software"), to deal
// in the Software without restriction, including without limitation the rights
// to use, copy, modify, merge, publish, distribute, sublicense, and/or sell
// copies of the Software, and to permit persons to whom the Software is
// furnished to do so, subject to the following conditions:
//
// The above copyright notice and this permission notice shall be included in
// all copies or substantial portions of the Software.
//
// THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
// IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
// FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
// AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
// LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM,
// OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN
// THE SOFTWARE.

/// A run of columns before matches and mismatches are told apart.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Run {
    Pairs,
    ReferenceOnly,
    QueryOnly,
}

fn push(runs: &mut Vec<(Run, usize)>, run: Run, length: usize) {
    match runs.last_mut() {
        Some((last, total)) if *last == run => *total += length,
        _ => runs.push((run, length)),
    }
}

/// The bases of both genomes, to look at the one a gap is made of.
struct Sides<'a> {
    reference: &'a [u8],
    query: &'a [u8],
}

impl<'a> Sides<'a> {
    fn of(&self, gap: Run) -> &'a [u8] {
        match gap {
            Run::ReferenceOnly => self.reference,
            _ => self.query,
        }
    }
}

/// Where the next run begins on both sides.
#[derive(Clone, Copy)]
struct Place {
    reference: usize,
    query: usize,
}

impl Place {
    fn of(&mut self, gap: Run) -> &mut usize {
        match gap {
            Run::ReferenceOnly => &mut self.reference,
            _ => &mut self.query,
        }
    }
}

/// Moves every gap as far left as the bases allow. Moving it by one base takes
/// the column before it to the place after it, which changes no pair of bases if
/// the base before the gap is the last base of the gap.
fn shift_left(sides: &Sides, runs: &[(Run, usize)]) -> Vec<(Run, usize)> {
    let mut out: Vec<(Run, usize)> = Vec::with_capacity(2 * runs.len() + 1);
    let mut place = Place {
        reference: 0,
        query: 0,
    };
    for &(run, mut length) in runs {
        if run == Run::Pairs {
            push(&mut out, run, length);
            place.reference += length;
            place.query += length;
            continue;
        }
        let bases = sides.of(run);
        let mut start = *place.of(run);
        *place.of(run) += length;
        if let Some(&(last, before)) = out.last()
            && last == run
        {
            out.pop();
            length += before;
            start -= before;
        }
        let mut moved = 0;
        while let Some(&(Run::Pairs, pairs)) = out.last() {
            if !bases[start - 1].eq_ignore_ascii_case(&bases[start + length - 1]) {
                break;
            }
            // The run may only vanish if that joins two gaps of one kind.
            // Otherwise the alignment would begin with a gap, or an insertion
            // would stand beside a deletion.
            let joins = out.len() >= 2 && out[out.len() - 2].0 == run;
            if pairs == 1 && !joins {
                break;
            }
            start -= 1;
            moved += 1;
            if pairs == 1 {
                out.pop();
                let (_, before) = out.pop().expect("the gap to join");
                length += before;
                start -= before;
            } else {
                out.last_mut().expect("the pairs").1 -= 1;
            }
        }
        out.push((run, length));
        if moved > 0 {
            out.push((Run::Pairs, moved));
        }
    }
    out
}

/// Whether the stretch `from..to`, along which a gap can stand anywhere, reads
/// larger than its reverse complement: then the gap belongs at its right end.
/// From the other strand the answer is the opposite, so both strands choose the
/// same bases. A stretch that is its own reverse complement is widened by up to
/// 32 bases on both sides.
fn goes_right(bases: &[u8], from: usize, to: usize) -> bool {
    for wider in 0..=32.min(from).min(bases.len() - to) {
        let stretch = &bases[from - wider..to + wider];
        for (left, right) in stretch.iter().zip(stretch.iter().rev()) {
            let left = left.to_ascii_uppercase();
            let right = complement_base(right.to_ascii_uppercase());
            if left != right {
                return left > right;
            }
        }
    }
    false
}

/// Moves the gaps for which [`goes_right`] holds as far right as they go. The
/// last pair before the next gap stays, so no two gaps meet.
fn shift_right(sides: &Sides, runs: &[(Run, usize)]) -> Vec<(Run, usize)> {
    let mut out: Vec<(Run, usize)> = Vec::with_capacity(2 * runs.len() + 1);
    let mut place = Place {
        reference: 0,
        query: 0,
    };
    let mut taken = 0; // pairs of this run that a gap has moved over
    for (n, &(run, length)) in runs.iter().enumerate() {
        if run == Run::Pairs {
            let length = length - std::mem::take(&mut taken);
            push(&mut out, run, length);
            place.reference += length;
            place.query += length;
            continue;
        }
        let bases = sides.of(run);
        let start = *place.of(run);
        let same = |a: usize, b: usize| bases[a].eq_ignore_ascii_case(&bases[b]);
        let (mut from, mut to) = (start, start + length);
        while from > 0 && same(from - 1, from - 1 + length) {
            from -= 1;
        }
        while to < bases.len() && same(to, to - length) {
            to += 1;
        }
        if goes_right(bases, from, to)
            && let Some(&(Run::Pairs, pairs)) = runs.get(n + 1)
        {
            while taken + 1 < pairs && same(start + taken, start + taken + length) {
                taken += 1;
            }
        }
        if taken > 0 {
            push(&mut out, Run::Pairs, taken);
        }
        out.push((run, length));
        place.reference += taken;
        place.query += taken;
        *place.of(run) += length;
    }
    out
}

/// One row of a pairwise MAF block.
#[derive(Debug, Clone, Copy)]
pub struct MafRow<'a> {
    /// Stands before the name, e.g. `hg38.`.
    pub prefix: &'a [u8],
    pub name: &'a [u8],
    pub start: u32,
    pub size: u32,
    pub strand: Strand,
    pub sequence_size: u32,
    pub text: &'a [u8],
}

/// Appends a MAF block laid out as `axtToMaf` does: the score with six digits
/// after the point, and columns as wide as the wider of the two rows.
pub fn write_maf_block(out: &mut Vec<u8>, score: i64, rows: &[MafRow; 2]) {
    out.extend_from_slice(b"a score=");
    push_signed(out, score);
    out.extend_from_slice(b".000000\n");
    let widest = |width: fn(&MafRow) -> usize| rows.iter().map(width).max().unwrap_or(0);
    let name = widest(|row| row.prefix.len() + row.name.len());
    let start = widest(|row| digits(u64::from(row.start)));
    let size = widest(|row| digits(u64::from(row.size)));
    let sequence = widest(|row| digits(u64::from(row.sequence_size)));
    for row in rows {
        let pad = |out: &mut Vec<u8>, width: usize, value: u32| {
            out.push(b' ');
            let value = u64::from(value);
            out.extend(std::iter::repeat_n(b' ', width - digits(value)));
            push_number(out, value);
        };
        out.extend_from_slice(b"s ");
        out.extend_from_slice(row.prefix);
        out.extend_from_slice(row.name);
        let used = row.prefix.len() + row.name.len();
        out.extend(std::iter::repeat_n(b' ', name - used));
        pad(out, start, row.start);
        pad(out, size, row.size);
        out.push(b' ');
        out.push(strand_symbol(row.strand));
        pad(out, sequence, row.sequence_size);
        out.push(b' ');
        out.extend_from_slice(row.text);
        out.push(b'\n');
    }
    out.push(b'\n');
}

/// One line of PAF.
#[derive(Debug, Clone, Copy)]
pub struct PafRecord<'a> {
    pub reference_name: &'a [u8],
    pub reference_size: u32,
    pub query_name: &'a [u8],
    pub query_size: u32,
    pub query_strand: Strand,
    pub segment: &'a Segment,
    /// `AS:i`
    pub score: i64,
    /// `ci:i`, if there is one
    pub chain_id: Option<u64>,
    /// `cg:Z`
    pub cigar: &'a Cigar,
}

impl PafRecord<'_> {
    /// Appends the line: the twelve columns with the query of the chain first
    /// and its reference second, then the tags of `lastz --format=paf:wfmash`
    /// (`AS:i`, `cg:Z`) and `ci:i`. Query coordinates are on the forward strand.
    ///
    /// Fails if the segment lies outside the query.
    pub fn write(&self, out: &mut Vec<u8>) -> Result<(), ChainError> {
        let Range { start, end } = self.segment.query;
        if start > end || end > self.query_size {
            return Err(ChainError::Unsupported {
                msg: format!(
                    "{start}-{end} is outside the query {} of {} bases",
                    String::from_utf8_lossy(self.query_name),
                    self.query_size
                )
                .into(),
            });
        }
        let (start, end) = match self.query_strand {
            Strand::Plus => (start, end),
            Strand::Minus => (self.query_size - end, self.query_size - start),
        };
        let number = |out: &mut Vec<u8>, value: u64| {
            out.push(b'\t');
            push_number(out, value);
        };
        out.extend_from_slice(self.query_name);
        for value in [self.query_size, start, end] {
            number(out, u64::from(value));
        }
        out.extend_from_slice(&[b'\t', strand_symbol(self.query_strand), b'\t']);
        out.extend_from_slice(self.reference_name);
        let reference = &self.segment.reference;
        for value in [self.reference_size, reference.start, reference.end] {
            number(out, u64::from(value));
        }
        for value in [self.cigar.matches, self.cigar.columns, 255] {
            number(out, value);
        }
        out.extend_from_slice(b"\tAS:i:");
        push_signed(out, self.score);
        out.extend_from_slice(b"\tcg:Z:");
        for &(op, length) in &self.cigar.ops {
            push_number(out, u64::from(length));
            out.push(op.symbol());
        }
        if let Some(id) = self.chain_id {
            out.extend_from_slice(b"\tci:i:");
            push_number(out, id);
        }
        out.push(b'\n');
        Ok(())
    }
}

fn strand_symbol(strand: Strand) -> u8 {
    match strand {
        Strand::Plus => b'+',
        Strand::Minus => b'-',
    }
}

fn digits(value: u64) -> usize {
    value.checked_ilog10().map_or(1, |log| log as usize + 1)
}

/// Appends a number in decimal. The writers above spend much of their time here.
fn push_number(out: &mut Vec<u8>, mut value: u64) {
    let mut buffer = [0_u8; 20];
    let mut at = buffer.len();
    loop {
        at -= 1;
        buffer[at] = b'0' + (value % 10) as u8;
        value /= 10;
        if value == 0 {
            break;
        }
    }
    out.extend_from_slice(&buffer[at..]);
}

fn push_signed(out: &mut Vec<u8>, value: i64) {
    if value < 0 {
        out.push(b'-');
    }
    push_number(out, value.unsigned_abs());
}

#[cfg(test)]
mod tests {
    use super::*;

    fn blocks(all: &[(u32, u32, u32)]) -> Vec<Block> {
        all.iter()
            .map(|&(size, gap_reference, gap_query)| Block {
                size,
                gap_reference,
                gap_query,
            })
            .collect()
    }

    fn whole(blocks: &[Block], reference: &str, query: &str, max_gap: Option<u32>) -> Vec<Segment> {
        Segments::new(
            0..reference.len() as u32,
            0..query.len() as u32,
            blocks,
            max_gap,
        )
        .unwrap()
        .collect()
    }

    #[test]
    fn segments_end_at_double_and_at_long_gaps() {
        let blocks = blocks(&[(5, 0, 100), (5, 101, 0), (5, 1, 1), (5, 0, 0)]);
        let cut = |max_gap| {
            Segments::new(1000..1122, 7..128, &blocks, max_gap)
                .unwrap()
                .map(|s| (s.reference, s.query, s.blocks))
                .collect::<Vec<_>>()
        };
        assert_eq!(
            cut(Some(100)),
            [
                (1000..1010, 7..117, 0..2),
                (1111..1116, 117..122, 2..3),
                (1117..1122, 123..128, 3..4)
            ]
        );
        assert_eq!(
            cut(None),
            [(1000..1116, 7..122, 0..3), (1117..1122, 123..128, 3..4)]
        );
        assert_eq!(cut(Some(99)).len(), 4);
    }

    #[test]
    fn blocks_that_do_not_fit_the_header_are_an_error() {
        let blocks = blocks(&[(5, 0, 1), (5, 9, 9)]);
        assert!(Segments::new(0..10, 0..11, &blocks, None).is_ok());
        assert!(Segments::new(0..11, 0..11, &blocks, None).is_err());
        assert!(Segments::new(0..10, 0..10, &blocks, None).is_err());
        let huge = self::blocks(&[(u32::MAX, 1, 0), (1, 0, 0)]);
        assert!(Segments::new(0..1, 0..0, &huge, None).is_err());
    }

    #[test]
    fn blocks_of_size_zero_leave_no_empty_segment() {
        let blocks = blocks(&[(0, 2, 2), (3, 1, 1), (0, 0, 0)]);
        let segments: Vec<_> = Segments::new(0..6, 0..6, &blocks, None).unwrap().collect();
        assert_eq!(segments.len(), 1);
        assert_eq!(segments[0].reference, 2..5);
    }

    /// The scores that `chainToAxt` gives for these alignments.
    #[test]
    fn scores_are_those_of_the_reference_programs() {
        let scoring = Scoring::hoxd70();
        let score = |sizes: &[(u32, u32, u32)], reference: &str, query: &str| {
            let blocks = blocks(sizes);
            let segments = whole(&blocks, reference, query, None);
            assert_eq!(segments.len(), 1);
            Aligned::new(
                &segments[0],
                &blocks,
                reference.as_bytes(),
                query.as_bytes(),
            )
            .score(&scoring)
        };
        assert_eq!(score(&[(4, 0, 0)], "ACGT", "acgt"), 382);
        assert_eq!(score(&[(4, 0, 0)], "TNNA", "TNNA"), 182);
        assert_eq!(score(&[(1, 0, 0)], "N", "A"), 0);
        assert_eq!(
            score(&[(4, 1, 0), (4, 0, 0)], "ACGTACGTA", "ACGTACGT"),
            -524
        );
        assert_eq!(
            score(&[(4, 0, 2), (4, 0, 0)], "ACGTACGT", "ACGTACGTAC"),
            -202
        );
        // Two gaps with nothing between them are opened once.
        assert_eq!(
            score(
                &[(4, 3, 0), (0, 0, 2), (4, 0, 0)],
                "ACGTACGTACG",
                "ACGTACGTAC"
            ),
            -644
        );
    }

    #[test]
    fn rows_keep_the_case_and_fill_the_gaps() {
        let blocks = blocks(&[(2, 1, 0), (1, 0, 2), (1, 0, 0)]);
        let segments = whole(&blocks, "ACgtN", "AcTggn", None);
        let (mut reference, mut query) = (Vec::new(), Vec::new());
        Aligned::new(&segments[0], &blocks, b"ACgtN", b"AcTggn").rows(&mut reference, &mut query);
        assert_eq!(reference, b"ACgt--N");
        assert_eq!(query, b"Ac-Tggn");
    }

    fn text(cigar: &Cigar) -> String {
        cigar
            .ops
            .iter()
            .map(|&(op, length)| format!("{length}{}", op.symbol() as char))
            .collect()
    }

    fn cigar(sizes: &[(u32, u32, u32)], reference: &str, query: &str, canonical: bool) -> String {
        let blocks = blocks(sizes);
        let segments = whole(&blocks, reference, query, None);
        text(
            &Aligned::new(
                &segments[0],
                &blocks,
                reference.as_bytes(),
                query.as_bytes(),
            )
            .cigar(canonical),
        )
    }

    #[test]
    fn a_cigar_tells_matches_from_mismatches() {
        let sizes = [(4, 2, 0), (3, 0, 1), (2, 0, 0)];
        assert_eq!(
            cigar(&sizes, "ACGTGGNaCTT", "ACcTnACATA", false),
            "2=1X1=2D3=1I1=1X"
        );
        let blocks = blocks(&sizes);
        let segments = whole(&blocks, "ACGTGGNaCTT", "ACcTnACATA", None);
        let cigar = Aligned::new(&segments[0], &blocks, b"ACGTGGNaCTT", b"ACcTnACATA").cigar(false);
        assert_eq!((cigar.matches, cigar.columns), (7, 12));
    }

    /// A gap in a repeat stands on the same bases whichever strand is read.
    #[test]
    fn canonical_gaps_do_not_depend_on_the_strand() {
        // A in a run of A: the run reads smaller than TTTT, so the gap goes left.
        assert_eq!(
            cigar(&[(5, 1, 0), (3, 0, 0)], "GCAAAAAGC", "GCAAAAGC", true),
            "2=1D6="
        );
        // The same alignment from the other strand: right.
        assert_eq!(
            cigar(&[(3, 1, 0), (5, 0, 0)], "GCTTTTTGC", "GCTTTTGC", true),
            "6=1D2="
        );
    }

    #[test]
    fn paf_counts_the_query_from_its_start() {
        let blocks = blocks(&[(4, 0, 0)]);
        let segments: Vec<_> = Segments::new(10..14, 1..5, &blocks, None)
            .unwrap()
            .collect();
        let cigar = Aligned::new(&segments[0], &blocks, b"ACGT", b"ACGA").cigar(false);
        let mut record = PafRecord {
            reference_name: b"chr1",
            reference_size: 100,
            query_name: b"q",
            query_size: 20,
            query_strand: Strand::Minus,
            segment: &segments[0],
            score: -7,
            chain_id: Some(12),
            cigar: &cigar,
        };
        let mut out = Vec::new();
        record.write(&mut out).unwrap();
        assert_eq!(
            String::from_utf8(out).unwrap(),
            "q\t20\t15\t19\t-\tchr1\t100\t10\t14\t3\t4\t255\tAS:i:-7\tcg:Z:3=1X\tci:i:12\n"
        );
        record.query_size = 4;
        assert!(record.write(&mut Vec::new()).is_err());
    }

    #[test]
    fn a_maf_block_is_as_wide_as_its_wider_row() {
        let row = MafRow {
            prefix: b"hg.",
            name: b"chr1",
            start: 57,
            size: 13,
            strand: Strand::Plus,
            sequence_size: 20000,
            text: b"GAGAC",
        };
        let query = MafRow {
            prefix: b"",
            name: b"qC",
            start: 9389,
            size: 7,
            strand: Strand::Minus,
            sequence_size: 900,
            text: b"TT-GG",
        };
        let mut out = Vec::new();
        write_maf_block(&mut out, -804, &[row, query]);
        assert_eq!(
            String::from_utf8(out).unwrap(),
            "a score=-804.000000\n\
             s hg.chr1   57 13 + 20000 GAGAC\n\
             s qC      9389  7 -   900 TT-GG\n\n"
        );
    }
}
