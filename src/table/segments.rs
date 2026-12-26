// Copyright (c) 2026 Alejandro Gonzales-Irribarren <alejandrxgzi@gmail.com>
// Distributed under the terms of the Apache License, Version 2.0.

//! Alignments with bases, from tables and two genomes.

use std::ops::Range;

use rayon::prelude::*;

use super::{NetInfo, Place, TILE_BITS, Table};
use crate::seq::align::{Bases, Genomes, Scoring, SegmentSet};
use crate::{ChainError, Strand};

/// Places are taken together until they are of so many bases. A longer one, like
/// a chromosome, is taken alone.
const BASES: u64 = 512 << TILE_BITS;

/// The segments at some places, some places after the other.
///
/// Each item has the segments of the next places. So no more is in memory than the
/// blocks of a chromosome, or of the longest place.
pub struct SegmentSets<'a> {
    table: &'a Table,
    /// Joined, so they are sorted and share no base.
    places: Vec<Place>,
    next: usize,
    max_gap: Option<u32>,
    sort: bool,
    /// `BASES`, but for tests.
    most: u64,
}

impl<'a> SegmentSets<'a> {
    /// The segments at these places, which are sorted and joined where they overlap
    /// or touch. Chains are cut at both ends of a place, and then as
    /// [`Segments`](crate::seq::align::Segments) does with `max_gap`.
    ///
    /// They come in the order of the places. At each place they are in that of the
    /// chains in the file, or with `sort` in that of [`SegmentSet::sort`].
    pub fn new(table: &'a Table, places: Vec<Place>, max_gap: Option<u32>, sort: bool) -> Self {
        SegmentSets {
            table,
            places: Place::joined(places),
            next: 0,
            max_gap,
            sort,
            most: BASES,
        }
    }

    /// The places that are taken together next.
    fn batch(&mut self) -> Range<usize> {
        let first = self.next;
        let mut bases = 0;
        while let Some(place) = self.places.get(self.next) {
            bases += u64::from(place.end - place.start);
            if bases > self.most && self.next > first {
                break;
            }
            self.next += 1;
        }
        first..self.next
    }

    fn read(&self, places: &[Place]) -> Result<PlacedSet, ChainError> {
        let chains = self.table.chains_at(places)?;
        // Which chain is at which place.
        let mut pairs: Vec<(usize, usize)> = Vec::new();
        for n in 0..chains.len() {
            let chain = chains.header(n);
            let first = places.partition_point(|place| {
                (place.name.as_slice(), place.end)
                    <= (chain.reference_name.as_slice(), chain.reference_start)
            });
            let there = places[first..].iter().take_while(|place| {
                place.name == chain.reference_name && place.start < chain.reference_end
            });
            pairs.extend((0..there.count()).map(|more| (first + more, n)));
        }
        pairs.sort_unstable();
        let parts: Vec<_> = pairs
            .par_iter()
            .map(|&(place, n)| chains.cut(n, places[place].start..places[place].end))
            .collect::<Result<_, _>>()?;
        let mut all = PlacedSet::default();
        for ((_, n), part) in pairs.into_iter().zip(parts) {
            if let Some(part) = part {
                all.segments.add(part, self.max_gap)?;
                all.chains.push((chains.number(n), chains.net(n)));
            }
        }
        if self.sort {
            all.segments.sort();
        }
        Ok(all)
    }
}

impl Iterator for SegmentSets<'_> {
    type Item = Result<PlacedSet, ChainError>;

    fn next(&mut self) -> Option<Self::Item> {
        let batch = self.batch();
        if batch.is_empty() {
            return None;
        }
        let read = self.read(&self.places[batch]);
        if read.is_err() {
            self.next = self.places.len();
        }
        Some(read)
    }
}

/// Segments, and what the table says of their chains.
#[derive(Debug, Default)]
pub struct PlacedSet {
    pub segments: SegmentSet,
    /// The number of each chain in its file, and what the net says of it. The first
    /// value of [`SegmentSet::get`] is the place in this list.
    pub chains: Vec<(u32, Option<NetInfo>)>,
}

/// An alignment without a gap on both sides at once: a block of a MAF file.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AlignedSegment {
    /// The number of the chain in its file; in the net layer that of the part.
    pub chain: u32,
    /// The id and the score of the chain.
    pub chain_id: u64,
    pub chain_score: i64,
    /// The score of this alignment: HOXD70, 400 to open a gap and 30 for each base
    /// in it, as `netToAxt` has it.
    pub score: i64,
    pub reference_name: Vec<u8>,
    pub reference_size: u32,
    pub reference: Range<u32>,
    pub query_name: Vec<u8>,
    pub query_size: u32,
    pub query_strand: Strand,
    /// On the strand of the query, as in a MAF file.
    pub query: Range<u32>,
    /// The bases, with `-` in the gaps. Both rows are of the same length.
    pub reference_row: Vec<u8>,
    pub query_row: Vec<u8>,
    /// What the net says, if this is from a net layer.
    pub net: Option<NetInfo>,
}

/// The alignments at some places, one after the other, sorted by the reference as
/// `axtSort` does.
///
/// [`TableReader::segments`](super::TableReader::segments) and
/// [`NetLayerReader::segments`](super::NetLayerReader::segments) make it. The bases
/// of a segment are read when it is its turn. After an error it ends.
pub struct AlignedSegmentIter<'a> {
    genomes: Genomes<'a>,
    sets: SegmentSets<'a>,
    set: PlacedSet,
    next: usize,
    bases: Bases,
    scoring: Scoring,
}

impl<'a> AlignedSegmentIter<'a> {
    pub(super) fn new(
        table: &'a Table,
        places: Vec<Place>,
        genomes: Genomes<'a>,
        max_gap: Option<u32>,
    ) -> Self {
        AlignedSegmentIter {
            genomes,
            sets: SegmentSets::new(table, places, max_gap, true),
            set: PlacedSet::default(),
            next: 0,
            bases: Bases::default(),
            scoring: Scoring::hoxd70(),
        }
    }

    fn read(&mut self, n: usize) -> Result<AlignedSegment, ChainError> {
        let segments = &self.set.segments;
        let aligned = segments.bases(n, self.genomes, &mut self.bases)?;
        let (mut reference_row, mut query_row) = (Vec::new(), Vec::new());
        aligned.rows(&mut reference_row, &mut query_row);
        let (number, chain, segment) = segments.get(n);
        let (number, net) = self.set.chains[number];
        Ok(AlignedSegment {
            chain: number,
            chain_id: chain.id,
            chain_score: chain.score,
            score: aligned.score(&self.scoring),
            reference_name: chain.reference_name.clone(),
            reference_size: chain.reference_size,
            reference: segment.reference.clone(),
            query_name: chain.query_name.clone(),
            query_size: chain.query_size,
            query_strand: chain.query_strand,
            query: segment.query.clone(),
            reference_row,
            query_row,
            net,
        })
    }
}

impl Iterator for AlignedSegmentIter<'_> {
    type Item = Result<AlignedSegment, ChainError>;

    fn next(&mut self) -> Option<Self::Item> {
        while self.next == self.set.segments.len() {
            self.next = 0;
            // The blocks of the last places are not needed any more.
            self.set = PlacedSet::default();
            match self.sets.next()? {
                Ok(set) => self.set = set,
                Err(error) => return Some(Err(error)),
            }
        }
        let read = self.read(self.next);
        self.next += 1;
        if read.is_err() {
            self.set = PlacedSet::default();
            self.next = 0;
            self.sets.next = self.sets.places.len();
        }
        Some(read)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::StreamingReader;
    use crate::seq::align::Segment;
    use crate::table::{Layer, Part, Writer};

    /// Places are only parted into groups for the sake of memory.
    #[test]
    fn groups_of_places_give_what_all_at_once_give() {
        let text = include_bytes!("../../tests/data/net/in.chain");
        let mut reader = StreamingReader::new(&text[..]);
        let (mut writer, mut part) = (Writer::new(Layer::Chains), Part::default());
        while let Some(header) = reader.next_header().unwrap() {
            let blocks = reader.read_blocks(header.offset).unwrap();
            part.chain(&header, &blocks).unwrap();
        }
        writer.add(part);
        let name = format!("chaintools-segments-{}.parquet", std::process::id());
        let path = std::env::temp_dir().join(name);
        writer.finish(&path).unwrap();
        let table = Table::open(&path).unwrap();
        std::fs::remove_file(&path).unwrap();

        // Many small places, with something between any two.
        let sequences = table.sequences().unwrap().into_iter();
        let places: Vec<Place> = sequences
            .flat_map(|(name, size)| {
                (0..size / 50).map(move |n| Place {
                    name: name.clone(),
                    start: 50 * n,
                    end: 50 * n + 49,
                })
            })
            .collect();
        let read = |most: u64, sort: bool| {
            let mut sets = SegmentSets::new(&table, places.clone(), None, sort);
            sets.most = most;
            let (mut number, mut all) = (0, Vec::new());
            for set in sets {
                let set = set.unwrap();
                number += 1;
                for n in 0..set.segments.len() {
                    let (chain, _, segment) = set.segments.get(n);
                    let Segment {
                        reference, query, ..
                    } = segment.clone();
                    all.push((set.chains[chain].0, reference, query));
                }
            }
            (number, all)
        };
        for sort in [false, true] {
            let whole = read(BASES, sort);
            assert!(whole.0 == 1 && whole.1.len() > 100);
            for (most, sets) in [(1, places.len()), (200, places.len().div_ceil(4))] {
                let some = read(most, sort);
                assert!(some.0 >= sets, "{} sets", some.0);
                assert!(some.1 == whole.1, "{most} bases at once");
            }
        }
    }
}
