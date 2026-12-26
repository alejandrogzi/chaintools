// Copyright (c) 2026 Alejandro Gonzales-Irribarren <alejandrxgzi@gmail.com>
// Distributed under the terms of the Apache License, Version 2.0.

//! Questions about places of the reference.

use std::collections::{BTreeMap, HashMap};
use std::ops::{Bound, Range};

use parquet::data_type::ByteArray;
use rayon::prelude::*;

use super::read::ranges;
use super::{Column, Group, Lists, Store, TILE_BITS, Table, tile_of};
use crate::{ChainError, Strand};

/// A place on the reference, from `start` to `end`, which is not included.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct Place {
    pub name: Vec<u8>,
    pub start: u32,
    pub end: u32,
}

/// The part of a place in one tile.
#[derive(Clone, Copy)]
pub(super) struct Piece {
    tile: u32,
    start: u32,
    end: u32,
    /// The number of the place.
    place: u32,
}

/// Rows as ranges, and the pieces of each.
pub(super) type RowPieces<'p> = (Vec<Range<usize>>, Vec<&'p [Piece]>);

/// Places, sorted to be looked for in tables.
pub struct Places<'a> {
    pieces: BTreeMap<&'a [u8], Vec<Piece>>,
    count: usize,
}

impl<'a> Places<'a> {
    pub fn new(places: impl IntoIterator<Item = &'a Place>) -> Self {
        let mut pieces: BTreeMap<&[u8], Vec<Piece>> = BTreeMap::new();
        let mut count = 0;
        for place in places {
            let these = pieces.entry(place.name.as_slice()).or_default();
            let mut start = place.start;
            while start < place.end {
                let tile = tile_of(start);
                let border = (u64::from(tile) + 1) << TILE_BITS;
                let end = u64::from(place.end).min(border) as u32;
                these.push(Piece {
                    tile,
                    start,
                    end,
                    place: count as u32,
                });
                start = end;
            }
            count += 1;
        }
        for these in pieces.values_mut() {
            these.sort_unstable_by_key(|piece| (piece.tile, piece.start, piece.place));
        }
        Places { pieces, count }
    }

    /// The pieces in a tile.
    fn of_tile(&self, name: &[u8], tile: u32) -> &[Piece] {
        let Some(pieces) = self.pieces.get(name) else {
            return &[];
        };
        let first = pieces.partition_point(|piece| piece.tile < tile);
        let count = pieces[first..].partition_point(|piece| piece.tile == tile);
        &pieces[first..first + count]
    }

    /// Whether a group of rows can have something for any place.
    pub(super) fn may_be_in(&self, group: &Group) -> bool {
        let Some((first, last)) = group.names().filter(|(first, last)| first <= last) else {
            return true;
        };
        let names = (Bound::Included(first), Bound::Included(last));
        let mut between = self.pieces.range::<[u8], _>(names);
        between.any(|(name, pieces)| {
            let (low, high) = group.tiles_of(name);
            let next = pieces.partition_point(|piece| piece.tile < low);
            pieces.get(next).is_some_and(|piece| piece.tile <= high)
        })
    }

    /// The rows of a group that are in tiles with pieces: as ranges, and for each
    /// row in them its pieces.
    pub(super) fn rows(&self, group: &Group) -> Result<RowPieces<'_>, ChainError> {
        let all = group.all();
        let tiles = group.tiles(&all)?;
        let names = match group.names() {
            Some((first, last)) if first == last => vec![ByteArray::from(first.to_vec())],
            _ => group.text(Column::RName, &all)?,
        };
        let name = |row: usize| names[if names.len() == 1 { 0 } else { row }].data();
        let mut of_rows: Vec<&[Piece]> = Vec::with_capacity(tiles.len());
        for row in 0..tiles.len() {
            let same = row > 0 && tiles[row] == tiles[row - 1] && name(row) == name(row - 1);
            of_rows.push(if same {
                of_rows[row - 1]
            } else {
                self.of_tile(name(row), tiles[row] as u32)
            });
        }
        let ranges = ranges(tiles.len(), |row| !of_rows[row].is_empty());
        let pieces = ranges.iter().flat_map(|range| &of_rows[range.clone()]);
        let pieces = pieces.copied().collect();
        Ok((ranges, pieces))
    }
}

/// What one chain has at a place.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Hit {
    /// The number of the place.
    pub place: u32,
    /// The number of the chain in its file.
    pub chain: u32,
    /// The span of the whole chain on the reference.
    pub chain_start: u32,
    pub chain_end: u32,
    pub score: i64,
    pub id: u64,
    /// Aligned bases of the place. If 0, the place is in a gap of the chain.
    pub aligned: u32,
    /// From the first to the last aligned base on the query, or if there is none
    /// what the query has in the gap. On its plus strand.
    pub q_start: u32,
    pub q_end: u32,
    pub q_strand: Strand,
    /// The name of the sequence of the query.
    pub q_name: std::sync::Arc<[u8]>,
}

/// An aligned stretch of a chain within a place.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub struct Stretch {
    /// The number of the place.
    pub place: u32,
    /// The number of the chain in its file.
    pub chain: u32,
    pub r_start: u32,
    /// On the plus strand of the query.
    pub q_start: u32,
    pub size: u32,
}

/// All that a table has at some places.
#[derive(Debug, Default)]
pub struct Hits {
    /// Sorted by place. At each place first the chains that align bases of it, and
    /// of these first the one with the highest score; the first in the file if
    /// several have it.
    pub hits: Vec<Hit>,
    /// How many bases of each place are aligned by any chain.
    pub covered: Vec<u32>,
    /// The aligned stretches, sorted; empty unless asked for.
    pub stretches: Vec<Stretch>,
}

/// Start and end on the plus strand, of a span on `strand` of a sequence.
#[inline]
pub fn on_plus(strand: Strand, size: u32, start: u32, end: u32) -> (u32, u32) {
    match strand {
        Strand::Plus => (start, end),
        Strand::Minus => (size - end, size - start),
    }
}

/// The columns that say where the blocks are.
struct Blocks {
    r_start: Vec<i64>,
    lists: Lists,
}

impl Blocks {
    fn read(group: &Group, ranges: &[Range<usize>]) -> Result<Self, ChainError> {
        Ok(Blocks {
            r_start: group.numbers(Column::RStart, ranges)?,
            lists: group.lists(ranges)?,
        })
    }
}

impl Table {
    /// What the chains have at these places. With `stretches` also each aligned
    /// stretch, which is much where chains are many.
    pub fn hits(&self, places: &Places, stretches: bool) -> Result<Hits, ChainError> {
        let groups: Vec<Group> = self
            .groups()
            .filter(|group| places.may_be_in(group))
            .collect();
        let parts: Vec<Found> = groups
            .par_iter()
            .map(|group| Found::of(group, places, stretches))
            .collect::<Result<_, _>>()?;

        let mut all = Found::default();
        for part in parts {
            all.hits.extend(part.hits);
            all.covers.extend(part.covers);
            all.stretches.extend(part.stretches);
        }
        // The parts of a chain at a place that is in several tiles.
        all.hits.sort_unstable_by_key(|hit| (hit.place, hit.chain));
        all.hits.dedup_by(|next, hit| {
            let same = (next.place, next.chain) == (hit.place, hit.chain);
            if same {
                match (hit.aligned > 0, next.aligned > 0) {
                    (true, false) => {}
                    (false, true) => (hit.q_start, hit.q_end) = (next.q_start, next.q_end),
                    _ => {
                        hit.q_start = hit.q_start.min(next.q_start);
                        hit.q_end = hit.q_end.max(next.q_end);
                    }
                }
                hit.aligned += next.aligned;
            }
            same
        });
        all.hits.sort_unstable_by_key(|hit| {
            let score = std::cmp::Reverse(hit.score);
            (hit.place, hit.aligned == 0, score, hit.chain)
        });
        let mut covered = vec![0; places.count];
        for (place, start, end) in union(all.covers) {
            covered[place as usize] += end - start;
        }
        all.stretches.sort_unstable();
        Ok(Hits {
            hits: all.hits,
            covered,
            stretches: all.stretches,
        })
    }
}

/// What the rows of one group have.
#[derive(Default)]
struct Found {
    hits: Vec<Hit>,
    /// Aligned spans: place, start and end.
    covers: Vec<(u32, u32, u32)>,
    stretches: Vec<Stretch>,
}

impl Found {
    fn of(group: &Group, places: &Places, stretches: bool) -> Result<Self, ChainError> {
        let mut found = Found::default();
        let ahead = group.ahead(Column::RName, Column::QStrand)?;
        let group = &group.with(&ahead);
        let (ranges, pieces) = places.rows(group)?;
        if ranges.is_empty() {
            return Ok(found);
        }
        let number = |column| group.numbers(column, &ranges);
        let blocks = Blocks::read(group, &ranges)?;
        let tile = group.tiles(&ranges)?;
        let (chain, score, id) = (
            number(Column::Chain)?,
            number(Column::Score)?,
            number(Column::Id)?,
        );
        let (chain_start, chain_end) = (number(Column::ChainRStart)?, number(Column::ChainREnd)?);
        let (q_start, q_size) = (number(Column::QStart)?, number(Column::QSize)?);
        let q_gap = number(Column::QGap)?;
        let q_name = group.text(Column::QName, &ranges)?;
        let q_strand = group.text(Column::QStrand, &ranges)?;
        let mut names: HashMap<Vec<u8>, std::sync::Arc<[u8]>> = HashMap::new();

        // Of each block of the row its starts on both sides, then where the next one
        // begins; and its end on the reference.
        let mut starts: Vec<(i64, i64)> = Vec::new();
        let mut ends: Vec<i64> = Vec::new();
        for (row, pieces) in pieces.iter().enumerate() {
            let border = i64::from(tile[row]) << TILE_BITS;
            let from = chain_start[row].max(border);
            let to = chain_end[row].min(border + (1 << TILE_BITS));
            let before = pieces.partition_point(|piece| i64::from(piece.start) < to);
            let mut there = pieces[..before]
                .iter()
                .filter(|piece| i64::from(piece.end) > from)
                .peekable();
            if there.peek().is_none() {
                continue;
            }

            starts.clear();
            ends.clear();
            let (mut r, mut q) = (blocks.r_start[row], q_start[row]);
            for block in blocks.lists.row(row) {
                starts.push((r, q));
                ends.push(r + i64::from(block.size));
                r += i64::from(block.size) + i64::from(block.gap_reference);
                q += i64::from(block.size) + i64::from(block.gap_query);
            }
            starts.push((r, q));

            let strand = match q_strand[row].data() {
                b"-" => Strand::Minus,
                _ => Strand::Plus,
            };
            let size = q_size[row] as u32;
            let name = match names.get(q_name[row].data()) {
                Some(name) => name.clone(),
                None => {
                    let name: std::sync::Arc<[u8]> = q_name[row].data().into();
                    names.insert(q_name[row].data().to_vec(), name.clone());
                    name
                }
            };
            for piece in there {
                let (start, end) = (i64::from(piece.start), i64::from(piece.end));
                // The first block that ends behind the start.
                let first = ends.partition_point(|&end| end <= start);
                let mut aligned = 0;
                let (mut q_first, mut q_last) = (i64::MAX, 0);
                for n in first..ends.len() {
                    let (r, q) = starts[n];
                    if r >= end {
                        break;
                    }
                    let (from, to) = (r.max(start), ends[n].min(end));
                    if from >= to {
                        continue;
                    }
                    aligned += to - from;
                    q_first = q_first.min(q + from - r);
                    q_last = q + to - r;
                    match found.covers.last_mut() {
                        Some(last) if last.0 == piece.place && last.2 == from as u32 => {
                            last.2 = to as u32;
                        }
                        _ => found.covers.push((piece.place, from as u32, to as u32)),
                    }
                    if stretches {
                        let (q, _) =
                            on_plus(strand, size, (q + from - r) as u32, (q + to - r) as u32);
                        found.stretches.push(Stretch {
                            place: piece.place,
                            chain: chain[row] as u32,
                            r_start: from as u32,
                            q_start: q,
                            size: (to - from) as u32,
                        });
                    }
                }
                if aligned == 0 {
                    // From the last block before the place to the first behind it.
                    // There can be blocks of 0 bases between them.
                    let next = starts.partition_point(|&(r, _)| r < end);
                    q_last = starts[next.min(ends.len())].1;
                    q_first = if first > 0 {
                        let (r, q) = starts[first - 1];
                        q + ends[first - 1] - r
                    } else {
                        q_start[row] - q_gap[row]
                    };
                }
                let (q_start, q_end) = on_plus(strand, size, q_first as u32, q_last as u32);
                found.hits.push(Hit {
                    place: piece.place,
                    chain: chain[row] as u32,
                    chain_start: chain_start[row] as u32,
                    chain_end: chain_end[row] as u32,
                    score: score[row],
                    id: id[row] as u64,
                    aligned: aligned as u32,
                    q_start,
                    q_end,
                    q_strand: strand,
                    q_name: name.clone(),
                });
            }
        }
        found.covers = union(found.covers);
        Ok(found)
    }
}

/// Joins spans of the same place that overlap or touch.
fn union(mut spans: Vec<(u32, u32, u32)>) -> Vec<(u32, u32, u32)> {
    spans.sort_unstable();
    spans.dedup_by(|next, span| {
        let joined = next.0 == span.0 && next.1 <= span.2;
        if joined {
            span.2 = span.2.max(next.2);
        }
        joined
    });
    spans
}

impl Place {
    /// Sorts places by the names of their sequences, in the order of their bytes, and
    /// by their start, and joins those that overlap or touch. Empty ones are left out.
    pub fn joined(mut places: Vec<Place>) -> Vec<Place> {
        places.retain(|place| place.start < place.end);
        places.sort_unstable_by(|a, b| (&a.name, a.start).cmp(&(&b.name, b.start)));
        places.dedup_by(|next, place| {
            let joined = next.name == place.name && next.start <= place.end;
            if joined {
                place.end = place.end.max(next.end);
            }
            joined
        });
        places
    }
}

impl Table {
    /// The sequences of the reference on which it has a chain, with their sizes, in
    /// the order of the bytes of their names.
    pub fn sequences(&self) -> Result<Vec<(Vec<u8>, u32)>, ChainError> {
        sequences([self])
    }

    /// The sizes of those of these sequences of the reference on which it has a chain.
    ///
    /// This reads no more than it has to: nothing for large sequences.
    pub fn sizes_of<'n>(
        &self,
        names: impl IntoIterator<Item = &'n [u8]>,
    ) -> Result<BTreeMap<Vec<u8>, u32>, ChainError> {
        sizes_of(&[self], names)
    }
}

/// The sizes of those of these sequences that are in any of the tables.
fn sizes_of<'n>(
    tables: &[&Table],
    names: impl IntoIterator<Item = &'n [u8]>,
) -> Result<BTreeMap<Vec<u8>, u32>, ChainError> {
    let mut sizes: BTreeMap<&[u8], Option<u32>> =
        names.into_iter().map(|name| (name, None)).collect();
    let mut missing = sizes.len();
    let mut found = |sizes: &mut BTreeMap<_, _>, name: &[u8], size: i64| {
        if let Some(unknown @ None) = sizes.get_mut(name) {
            *unknown = Some(size as u32);
            missing -= 1;
        }
        missing
    };
    // Most groups of rows are on one sequence and tell it without being read.
    for (name, size) in tables.iter().flat_map(|table| table.some_sizes()) {
        if found(&mut sizes, name, size) == 0 {
            break;
        }
    }
    // The first table mostly has what is still missing, so the others can wait.
    let (first, others) = tables.split_at(tables.len().min(1));
    for tables in [first, others] {
        let wanted = |group: &Group| {
            let among = |(low, high)| {
                let names = (Bound::Included(low), Bound::Included(high));
                let mut names = sizes.range::<[u8], _>(names);
                names.any(|(_, size)| size.is_none())
            };
            let names = group.names().filter(|(low, high)| low <= high);
            group.only_sequence().is_none() && names.is_none_or(among)
        };
        let groups = tables.iter().flat_map(|table| table.groups());
        let groups: Vec<Group> = groups.filter(wanted).collect();
        let some: Vec<Vec<(Vec<u8>, i64)>> = groups
            .par_iter()
            .map(sequences_of)
            .collect::<Result<_, _>>()?;
        for (name, size) in some.iter().flatten() {
            found(&mut sizes, name, *size);
        }
    }
    let known = sizes.into_iter();
    Ok(known
        .filter_map(|(name, size)| Some((name.to_vec(), size?)))
        .collect())
}

/// The sequences of the reference in a group of rows, with their sizes.
fn sequences_of(group: &Group) -> Result<Vec<(Vec<u8>, i64)>, ChainError> {
    if let Some((name, size)) = group.only_sequence() {
        return Ok(vec![(name.to_vec(), size)]);
    }
    let names = group.text(Column::RName, &group.all())?;
    let sizes = group.numbers(Column::RSize, &group.all())?;
    let mut some: Vec<(Vec<u8>, i64)> = Vec::new();
    for (name, size) in names.iter().zip(sizes) {
        if some.last().is_none_or(|(last, _)| last != name.data()) {
            some.push((name.data().to_vec(), size));
        }
    }
    Ok(some)
}

/// The sequences of the reference in some tables.
fn sequences<'a>(
    tables: impl IntoIterator<Item = &'a Table>,
) -> Result<Vec<(Vec<u8>, u32)>, ChainError> {
    let groups: Vec<Group> = tables.into_iter().flat_map(Table::groups).collect();
    let found: Vec<Vec<(Vec<u8>, i64)>> = groups
        .par_iter()
        .map(sequences_of)
        .collect::<Result<_, ChainError>>()?;
    let mut all: Vec<(Vec<u8>, i64)> = found.into_iter().flatten().collect();
    all.sort_unstable();
    all.dedup();
    if let Some(two) = all.windows(2).find(|two| two[0].0 == two[1].0) {
        let name = String::from_utf8_lossy(&two[0].0);
        return Err(ChainError::Unsupported {
            msg: format!(
                "the species are against different references: {name} has {} and {} bases",
                two[0].1, two[1].1
            )
            .into(),
        });
    }
    let sizes = all.into_iter().map(|(name, size)| (name, size as u32));
    Ok(sizes.collect())
}

impl Store {
    /// How many species align each base of these places, by any of their chains.
    ///
    /// This runs on one thread and takes about a bit for each base and doubling of
    /// the number of species, so many places are best asked for in several calls,
    /// which can be on several threads.
    pub fn depth(&self, places: &[Place]) -> Result<Depth, ChainError> {
        let mut depth = Depth::new(places);
        let sorted = Places::new(places);
        let mut bits = vec![0u64; depth.words];
        for (_, table) in &self.species {
            let mut any = false;
            for group in table.groups().filter(|group| sorted.may_be_in(group)) {
                let ahead = group.ahead(Column::RName, Column::RStart)?;
                let group = group.with(&ahead);
                let (ranges, pieces) = sorted.rows(&group)?;
                if ranges.is_empty() {
                    continue;
                }
                let r_start = group.numbers(Column::RStart, &ranges)?;
                let lists = group.lists_of_reference(&ranges)?;
                for (row, pieces) in pieces.iter().enumerate() {
                    let mut r = r_start[row];
                    for block in lists.row(row) {
                        let end = r + i64::from(block.size);
                        for piece in *pieces {
                            if i64::from(piece.start) >= end {
                                break;
                            }
                            let from = r.max(i64::from(piece.start));
                            let to = end.min(i64::from(piece.end));
                            if from < to {
                                let shift = depth.shift(piece.place as usize);
                                set(&mut bits, (from + shift) as usize, (to + shift) as usize);
                                any = true;
                            }
                        }
                        r = end + i64::from(block.gap_reference);
                    }
                }
            }
            if any {
                depth.add(&mut bits);
            }
        }
        Ok(depth)
    }

    /// The sequences of the reference on which any species has a chain, with their
    /// sizes, in the order of the bytes of their names.
    pub fn sequences(&self) -> Result<Vec<(Vec<u8>, u32)>, ChainError> {
        sequences(self.species.iter().map(|(_, table)| table))
    }

    /// The sizes of those of these sequences of the reference on which any species
    /// has a chain. See [`Table::sizes_of`].
    pub fn sizes_of<'n>(
        &self,
        names: impl IntoIterator<Item = &'n [u8]>,
    ) -> Result<BTreeMap<Vec<u8>, u32>, ChainError> {
        let tables: Vec<&Table> = self.species.iter().map(|(_, table)| table).collect();
        sizes_of(&tables, names)
    }
}

/// Sets the bits from `start` to `end`, which is larger.
#[inline]
fn set(bits: &mut [u64], start: usize, end: usize) {
    let (first, last) = (start / 64, (end - 1) / 64);
    let from = u64::MAX << (start % 64);
    let to = u64::MAX >> (63 - (end - 1) % 64);
    if first == last {
        bits[first] |= from & to;
        return;
    }
    bits[first] |= from;
    bits[first + 1..last].fill(u64::MAX);
    bits[last] |= to;
}

/// The number of species at each base of some places.
///
/// The first bit of the numbers of 64 bases is in one word, the second in another,
/// and so on. To add a species is then a few operations for 64 bases.
pub struct Depth {
    places: Vec<(u32, u32)>,
    /// Each place begins a word.
    firsts: Vec<usize>,
    words: usize,
    planes: Vec<Vec<u64>>,
}

impl Depth {
    fn new(places: &[Place]) -> Self {
        let mut firsts = Vec::with_capacity(places.len());
        let mut words = 0;
        for place in places {
            firsts.push(words);
            words += (place.end.saturating_sub(place.start) as usize).div_ceil(64);
        }
        Depth {
            places: places
                .iter()
                .map(|place| (place.start, place.end))
                .collect(),
            firsts,
            words,
            planes: Vec::new(),
        }
    }

    /// What to add to a position in a place to have the number of its bit.
    #[inline]
    fn shift(&self, place: usize) -> i64 {
        self.firsts[place] as i64 * 64 - i64::from(self.places[place].0)
    }

    /// Adds one at each set bit, and clears the bits.
    fn add(&mut self, bits: &mut [u64]) {
        for plane in &mut self.planes {
            let mut any = 0;
            for (word, carry) in plane.iter_mut().zip(bits.iter_mut()) {
                (*word, *carry) = (*word ^ *carry, *word & *carry);
                any |= *carry;
            }
            if any == 0 {
                return;
            }
        }
        self.planes.push(bits.to_vec());
        bits.fill(0);
    }

    /// The number at a bit.
    #[inline]
    fn at(&self, bit: usize) -> u32 {
        let planes = self.planes.iter().enumerate();
        planes.fold(0, |sum, (n, plane)| {
            sum | ((plane[bit / 64] >> (bit % 64)) as u32 & 1) << n
        })
    }

    /// Calls `each` with the start, the end and the number of every run of bases
    /// with the same number, in the place with this number.
    pub fn runs<E>(
        &self,
        place: usize,
        mut each: impl FnMut(u32, u32, u32) -> Result<(), E>,
    ) -> Result<(), E> {
        let (start, end) = self.places[place];
        if start >= end {
            return Ok(());
        }
        let first = self.firsts[place] * 64;
        let bits = (end - start) as usize;
        let position = |bit: usize| start + (bit - first) as u32;
        let mut from = first;
        for word in first / 64..first / 64 + bits.div_ceil(64) {
            // Where any plane differs from the base before.
            let mut borders = self.planes.iter().fold(0, |borders, plane| {
                let before = if word * 64 == first {
                    plane[word] & 1
                } else {
                    plane[word - 1] >> 63
                };
                borders | (plane[word] ^ (plane[word] << 1 | before))
            });
            while borders != 0 {
                let bit = word * 64 + borders.trailing_zeros() as usize;
                borders &= borders - 1;
                if bit - first >= bits {
                    break;
                }
                each(position(from), position(bit), self.at(from))?;
                from = bit;
            }
        }
        each(position(from), end, self.at(from))
    }

    /// In the bases from `start` to `end` of the place with this number: how many
    /// have any species, and the sum of the numbers of all.
    pub fn sum(&self, place: usize, start: u32, end: u32) -> (u32, u64) {
        let (mut any, mut sum) = (0, 0);
        let shift = self.shift(place);
        let (mut bit, end) = (
            (i64::from(start) + shift) as usize,
            (i64::from(end) + shift) as usize,
        );
        while bit < end {
            let (word, offset) = (bit / 64, bit % 64);
            let next = end.min((word + 1) * 64);
            let mask = u64::MAX >> (64 - (next - bit)) << offset;
            let mut all = 0;
            for (n, plane) in self.planes.iter().enumerate() {
                sum += u64::from((plane[word] & mask).count_ones()) << n;
                all |= plane[word] & mask;
            }
            any += all.count_ones();
            bit = next;
        }
        (any, sum)
    }
}
