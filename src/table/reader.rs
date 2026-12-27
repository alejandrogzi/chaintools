// Copyright (c) 2026 Alejandro Gonzales-Irribarren <alejandrxgzi@gmail.com>
// Distributed under the terms of the Apache License, Version 2.0.

//! Chains and alignments at places of the reference, for other programs.

use std::path::Path;

#[cfg(feature = "sequence")]
use super::AlignedSegmentIter;
use super::{Layer, NetInfo, Place, Table, layer_file, table_error};
#[cfg(feature = "sequence")]
use crate::seq::align::Genomes;
use crate::{ChainError, OwnedChain};

/// Reads the chains of one species at places of the reference, from either layer.
///
/// Only the tiles that a place touches are read, and nothing is written to disk.
pub struct TableReader {
    table: Table,
}

impl TableReader {
    /// Opens a table.
    pub fn open(path: &Path) -> Result<Self, ChainError> {
        Ok(TableReader {
            table: Table::open(path)?,
        })
    }

    /// Opens a layer of a species in a store.
    pub fn of_species(store: &Path, species: &str, layer: Layer) -> Result<Self, ChainError> {
        let reader = Self::open(&layer_file(store, species, layer)?)?;
        if reader.table.layer() != layer {
            let reason = format!("it is not of the layer `{layer}`");
            return Err(table_error(reader.table.path(), reason));
        }
        Ok(reader)
    }

    /// The table, for all that is not about places.
    pub fn table(&self) -> &Table {
        &self.table
    }

    /// The sequences of the reference with chains, and their sizes, in the order of
    /// the bytes of their names.
    pub fn sequences(&self) -> Result<Vec<(Vec<u8>, u32)>, ChainError> {
        self.table.sequences()
    }

    /// The parts of the chains at a place, as [`cut_chain`](crate::cut_chain) gives
    /// them, in the order of the file.
    pub fn chains(&self, place: &Place) -> Result<Vec<OwnedChain>, ChainError> {
        let some = self.parts(place)?;
        Ok(some.into_iter().map(|(chain, _)| chain).collect())
    }

    fn parts(&self, place: &Place) -> Result<Vec<(OwnedChain, Option<NetInfo>)>, ChainError> {
        let chains = self.table.chains_at(std::slice::from_ref(place))?;
        let mut parts = Vec::new();
        for n in 0..chains.len() {
            if let Some(part) = chains.cut(n, place.start..place.end)? {
                parts.push((part, chains.net(n)));
            }
        }
        Ok(parts)
    }

    /// The alignments with their bases, one after the other in the order of the
    /// reference. No more is in memory than the blocks of the current place.
    ///
    /// See [`AlignedSegmentIter`].
    #[cfg(feature = "sequence")]
    pub fn segments<'a>(
        &'a self,
        places: Vec<Place>,
        genomes: Genomes<'a>,
        max_gap: Option<u32>,
    ) -> AlignedSegmentIter<'a> {
        AlignedSegmentIter::new(&self.table, places, genomes, max_gap)
    }
}

/// Reads the net layer of one species: for every base of the reference at most one
/// alignment, the one that the net uses, and what the net says of it.
///
/// # Examples
///
/// ```no_run
/// use std::path::Path;
///
/// use chaintools::seq::align::{Genomes, KENT_MAX_GAP};
/// use chaintools::seq::genome::Genome;
/// use chaintools::table::{NetLayerReader, Place};
///
/// let net = NetLayerReader::of_species(Path::new("store"), "mm39")?;
/// let (reference, query) = (Genome::open("hg38.2bit")?, Genome::open("mm39.2bit")?);
/// let genomes = Genomes { reference: &reference, query: &query };
/// let place = Place { name: b"chr17".to_vec(), start: 7_668_420, end: 7_687_490 };
/// for segment in net.segments(vec![place], genomes, Some(KENT_MAX_GAP)) {
///     let segment = segment?;
///     println!("{} {}", segment.reference.start, String::from_utf8_lossy(&segment.query_row));
/// }
/// # Ok::<(), chaintools::ChainError>(())
/// ```
pub struct NetLayerReader {
    reader: TableReader,
}

impl NetLayerReader {
    /// Opens a table, which has to be a net layer.
    pub fn open(path: &Path) -> Result<Self, ChainError> {
        let reader = TableReader::open(path)?;
        if reader.table.layer() != Layer::Net {
            return Err(table_error(path, "it is no net layer"));
        }
        Ok(NetLayerReader { reader })
    }

    /// Opens the net layer of a species in a store.
    pub fn of_species(store: &Path, species: &str) -> Result<Self, ChainError> {
        Ok(NetLayerReader {
            reader: TableReader::of_species(store, species, Layer::Net)?,
        })
    }

    /// The table, for all that is not about places.
    pub fn table(&self) -> &Table {
        self.reader.table()
    }

    /// See [`TableReader::sequences`].
    pub fn sequences(&self) -> Result<Vec<(Vec<u8>, u32)>, ChainError> {
        self.reader.sequences()
    }

    /// The parts of chains that the net uses at a place, cut to it, in the order of
    /// the net. None ends in a gap.
    pub fn pieces(&self, place: &Place) -> Result<Vec<(OwnedChain, NetInfo)>, ChainError> {
        let wrong = || table_error(self.table().path(), "it is no net layer");
        let parts = self.reader.parts(place)?.into_iter();
        parts
            .map(|(chain, info)| Ok((chain, info.ok_or_else(wrong)?)))
            .collect()
    }

    /// See [`TableReader::segments`]. With [`KENT_MAX_GAP`] and whole sequences as
    /// places these are the alignments of `netToAxt | axtSort`, if no chain ends in a gap.
    ///
    /// [`KENT_MAX_GAP`]: crate::seq::align::KENT_MAX_GAP
    #[cfg(feature = "sequence")]
    pub fn segments<'a>(
        &'a self,
        places: Vec<Place>,
        genomes: Genomes<'a>,
        max_gap: Option<u32>,
    ) -> AlignedSegmentIter<'a> {
        self.reader.segments(places, genomes, max_gap)
    }
}
