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
//! | `t_name`, `tile` | sequence of the reference, and number of the tile: position / 131072 |
//! | `chain` | number of the chain in its file, from 0 |
//! | `t_start`, `q_start` | where the first block of the row begins |
//! | `t_gap`, `q_gap` | the gap before that block; 0 at the start of a chain and where a block goes on |
//! | `aligned` | aligned bases in the row |
//! | `continues` | whether the last block goes on in the next row of the chain |
//! | `id`, `score`, `t_size`, `t_strand`, `q_name`, `q_size`, `q_strand` | as in the header of the chain |
//! | `chain_t_start`, `chain_t_end`, `chain_q_start`, `chain_q_end` | the span of the whole chain |
//! | `size`, `dt`, `dq` | the blocks as in a chain file: lists of sizes and of the gaps behind them |
//!
//! A tile that lies in a gap of a chain has a row without blocks. `t_start` is then
//! where the next block begins, in a later tile, and `t_gap` and `q_gap` tell the
//! whole gap. Places are as in chain files: from 0, the end not included, and those
//! of the query on the strand of the chain.
//!
//! Chains come back from the table in their order and with their comments, so the
//! text of a usual chain file is the same again, byte for byte.

mod ask;
mod read;
mod store;
mod write;

pub use ask::{Depth, Hit, Hits, Place, Places, Stretch, on_plus};
pub use read::{Chains, Column, Group, Lists, Table};
pub use store::{Store, species_file};
pub use write::{Part, Writer};

use std::path::Path;

use parquet::errors::ParquetError;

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

const SCHEMA: &str = "message chains {
  required binary t_name (STRING);
  required int32 tile;
  required int64 chain;
  required int64 t_start;
  required int64 q_start;
  required int64 t_gap;
  required int64 q_gap;
  required int32 aligned;
  required boolean continues;
  required int64 id;
  required int64 score;
  required int64 t_size;
  required binary t_strand (STRING);
  required int64 chain_t_start;
  required int64 chain_t_end;
  required binary q_name (STRING);
  required int64 q_size;
  required binary q_strand (STRING);
  required int64 chain_q_start;
  required int64 chain_q_end;
  required group size (LIST) { repeated group list { required int32 element (INTEGER(32,false)); } }
  required group dt (LIST) { repeated group list { required int32 element (INTEGER(32,false)); } }
  required group dq (LIST) { repeated group list { required int32 element (INTEGER(32,false)); } }
}";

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
