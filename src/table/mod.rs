// Copyright (c) 2026 Alejandro Gonzales-Irribarren <alejandrxgzi@gmail.com>
// Distributed under the terms of the Apache License, Version 2.0.

//! Chains as a table, for questions about places and about many species.
//!
//! A table is a Parquet file with the chains of one species against a reference.
//! A [`Store`] is a folder with such a file for each species, all against the same
//! reference: `<store>/sp=<species>/chains.parquet`. Every program that reads
//! Parquet can open them.
//!
//! The reference is divided into tiles of 128 kb. **A row is the part of one chain
//! in one tile**, for every tile that the span of the chain touches. A block that
//! crosses the border of a tile is cut there. The rows are sorted by place, so a
//! region is found without reading the rest, and every tile stands alone.
//!
//! | column | what it is |
//! |---|---|
//! | `r_name`, `tile` | sequence of the reference, and number of the tile: position / 131072 |
//! | `chain` | number of the chain in its file, from 0 |
//! | `r_start`, `q_start` | where the first block of the row begins |
//! | `r_gap`, `q_gap` | the gap before that block; 0 at the start of a chain and where a block goes on |
//! | `aligned` | aligned bases in the row |
//! | `continues` | whether the last block goes on in the next row of the chain |
//! | `id`, `score`, `r_size`, `r_strand`, `q_name`, `q_size`, `q_strand` | as in the header of the chain |
//! | `chain_r_start`, `chain_r_end`, `chain_q_start`, `chain_q_end` | the span of the whole chain |
//! | `size`, `dr`, `dq` | the blocks as in a chain file: lists of sizes and of the gaps behind them |
//!
//! A tile that lies in a gap of a chain has a row without blocks. `r_start` is then
//! where the next block begins, in a later tile, and `r_gap` and `q_gap` tell the
//! whole gap. Places are as in chain files: from 0, the end not included, and those
//! of the query on the strand of the chain.
//!
//! Chains come back from the table in their order and with their comments, so the
//! text of a usual chain file is the same again, byte for byte.
//!
//! ## The net layer
//!
//! A species can have a second table, `net_chains.parquet`: the parts of its chains
//! that a net uses, cut out as `netChainSubset -splitOnInsert` does. It is made in
//! the same way, with a "chain" for each part in the order of the net, and four more
//! columns:
//!
//! | column | what it is |
//! |---|---|
//! | `net_level` | 1 at the top of the net, 2 in a gap of that, and so on |
//! | `syn_class` | type of the fill: 1 top, 2 syn, 3 inv, 4 nonSyn; 0 if the net has none |
//! | `is_rbest` | whether all blocks of the part lie in the ranges of fills of the same chain in the reciprocal best net; null if that is not known |
//! | `fill_score` | score of the whole fill, while `score` is that of the part |
//!
//! `id` is that of the chain, so several parts can have the same. No two parts share
//! a base of the reference; the [`Writer`] checks it.

mod ask;
mod footer;
mod net;
#[cfg(feature = "sequence")]
mod project;
mod read;
mod reader;
#[cfg(feature = "sequence")]
mod segments;
mod store;
mod write;

pub use ask::{Depth, Hit, Hits, Place, Places, Stretch, on_plus};
pub use net::{Layer, NetInfo, NetInfos, SynClass, read_net_info};
#[cfg(feature = "sequence")]
pub use project::{ABSENT, DELETION, Layout, ProjectedWindow, Projector, UNALIGNED};
pub use read::{Chains, Column, Group, Lists, Table};
pub use reader::{NetLayerReader, TableReader};
#[cfg(feature = "sequence")]
pub use segments::{AlignedSegment, AlignedSegmentIter, PlacedSet, SegmentBuf, SegmentSets};
pub use store::{Store, layer_file, species_file};
pub use write::{Part, Writer};

use std::path::Path;
use std::sync::Arc;

use parquet::errors::ParquetError;
use parquet::schema::parser::parse_message_type;
use parquet::schema::types::Type;

use crate::ChainError;

/// The length of a tile is two to the power of this.
pub const TILE_BITS: u32 = 17;

/// Key of the file's metadata with the version of the format.
const VERSION_KEY: &str = "chaintools.table";
const VERSION: &str = "1";
/// Key with the comment lines, each after the number of chains before it and a tab.
const COMMENTS_KEY: &str = "chaintools.comments";
/// Key with checksums, CRC-32 as 8 digits each: of the comments, and of the bytes of
/// each column of each group of rows in their order.
const SUMS_KEY: &str = "chaintools.crc32";
/// Key with the [`Layer`], if it is not that of the chains.
const LAYER_KEY: &str = "chaintools.layer";

/// The comment lines of the net, in a net layer.
const NET_COMMENTS_KEY: &str = "chaintools.net_comments";
/// Key with the CRC-32 of the footer of the file, in which these keys are and where
/// everything is, as 8 digits. It is that of the footer with zeros for them.
const FOOTER_KEY: &str = "chaintools.footer";

/// The columns; those of the net layer after them.
const SCHEMA: &str = "message chains {
  required binary r_name (STRING);
  required int32 tile;
  required int64 chain;
  required int64 r_start;
  required int64 q_start;
  required int64 r_gap;
  required int64 q_gap;
  required int32 aligned;
  required boolean continues;
  required int64 id;
  required int64 score;
  required int64 r_size;
  required binary r_strand (STRING);
  required int64 chain_r_start;
  required int64 chain_r_end;
  required binary q_name (STRING);
  required int64 q_size;
  required binary q_strand (STRING);
  required int64 chain_q_start;
  required int64 chain_q_end;
  required group size (LIST) { repeated group list { required int32 element (INTEGER(32,false)); } }
  required group dr (LIST) { repeated group list { required int32 element (INTEGER(32,false)); } }
  required group dq (LIST) { repeated group list { required int32 element (INTEGER(32,false)); } }
";
const NET_SCHEMA: &str = "  required int32 net_level (INTEGER(16,false));
  required int32 syn_class (INTEGER(8,false));
  optional boolean is_rbest;
  required int64 fill_score;
";

/// The columns of a layer.
fn schema(layer: Layer) -> parquet::errors::Result<Arc<Type>> {
    let net = if layer == Layer::Net { NET_SCHEMA } else { "" };
    parse_message_type(&format!("{SCHEMA}{net}}}")).map(Arc::new)
}

/// The checksum in a footer: where it is, and what it has to be there.
fn footer_sum(footer: &[u8]) -> Option<(usize, String)> {
    let key = memchr::memmem::rfind(footer, FOOTER_KEY.as_bytes())?;
    // Between key and value are a byte for the field and one for the length.
    let at = key + FOOTER_KEY.len() + 2;
    let after = footer.get(at + 8..)?;
    let mut sum = crc32fast::Hasher::new();
    sum.update(&footer[..at]);
    sum.update(&[b'0'; 8]);
    sum.update(after);
    Some((at, format!("{:08x}", sum.finalize())))
}

/// The tile of a position.
#[inline]
pub fn tile_of(position: u32) -> u32 {
    position >> TILE_BITS
}

/// An error of the table at `path`.
fn table_error(path: &Path, error: impl std::fmt::Display) -> ChainError {
    std::io::Error::new(
        std::io::ErrorKind::InvalidData,
        format!("chain table {}: {error}", path.display()),
    )
    .into()
}

/// An error of a table whose checksums are not those of what is in it.
fn damaged(path: &Path) -> ChainError {
    table_error(
        path,
        "it is damaged, or was written again by another program",
    )
}

/// Adds the path to an error of the Parquet library.
fn at(path: &Path) -> impl Fn(ParquetError) -> ChainError + '_ {
    move |error| table_error(path, error)
}
