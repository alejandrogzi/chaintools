// Copyright (c) 2026 Alejandro Gonzales-Irribarren <alejandrxgzi@gmail.com>
// Distributed under the terms of the Apache License, Version 2.0.

//! Reads tables, only the columns and rows that are asked for.

use std::collections::HashMap;
use std::fs::File;
use std::ops::Range;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::SystemTime;

use bytes::{Buf, Bytes};
use parquet::column::reader::ColumnReaderImpl;
use parquet::data_type::{BoolType, ByteArray, ByteArrayType, DataType, Int32Type, Int64Type};
use parquet::file::metadata::{ParquetMetaData, ParquetMetaDataReader, RowGroupMetaData};
use parquet::file::reader::{ChunkReader, Length};
use parquet::file::serialized_reader::SerializedPageReader;
use parquet::file::statistics::Statistics;
use parquet::schema::types::SchemaDescriptor;
use rayon::prelude::*;

use super::{
    COMMENTS_KEY, FOOTER_KEY, LAYER_KEY, Layer, NET_COMMENTS_KEY, NetInfo, Place, Places, SUMS_KEY,
    SynClass, VERSION, VERSION_KEY, at, damaged, footer_sum, schema, table_error, tile_of,
};
use crate::model::cut::Cut;
use crate::{Block, ChainError, OwnedChain, Strand};

/// The columns of a table, in their order. The last four are only in the net layer.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Column {
    RName,
    Tile,
    Chain,
    RStart,
    QStart,
    RGap,
    QGap,
    Aligned,
    Continues,
    Id,
    Score,
    RSize,
    RStrand,
    ChainRStart,
    ChainREnd,
    QName,
    QSize,
    QStrand,
    ChainQStart,
    ChainQEnd,
    Size,
    Dr,
    Dq,
    NetLevel,
    SynClass,
    IsRbest,
    FillScore,
}

/// The chains of one species.
pub struct Table {
    path: PathBuf,
    file: File,
    /// Its length and the time of its last change, before anything was read.
    stamp: Stamp,
    metadata: ParquetMetaData,
    layer: Layer,
    /// The checksums of the comments and of each column of each group.
    sums: Vec<u32>,
}

/// What is different after someone wrote into a file.
type Stamp = (u64, Option<SystemTime>);

fn stamp(file: &File) -> std::io::Result<Stamp> {
    let metadata = file.metadata()?;
    Ok((metadata.len(), metadata.modified().ok()))
}

/// The blocks of some rows.
#[derive(Default)]
pub struct Lists {
    /// Where the blocks of each row end; those of the first begin at 0.
    ends: Vec<u32>,
    size: Vec<i32>,
    dr: Vec<i32>,
    dq: Vec<i32>,
}

impl Lists {
    /// The blocks of a row: size, and the gaps behind it on the reference and the
    /// query.
    #[inline]
    pub fn row(&self, row: usize) -> impl ExactSizeIterator<Item = Block> + '_ {
        let first = if row == 0 { 0 } else { self.ends[row - 1] };
        let blocks = first as usize..self.ends[row] as usize;
        self.size[blocks.clone()]
            .iter()
            .zip(&self.dr[blocks.clone()])
            .zip(&self.dq[blocks])
            .map(|((&size, &dr), &dq)| Block {
                size: size as u32,
                gap_reference: dr as u32,
                gap_query: dq as u32,
            })
    }

    /// The number of rows.
    pub fn len(&self) -> usize {
        self.ends.len()
    }

    /// Whether there are no rows.
    pub fn is_empty(&self) -> bool {
        self.ends.is_empty()
    }
}

impl Table {
    /// Opens a table and reads what is in it, not yet the rows.
    pub fn open(path: &Path) -> Result<Self, ChainError> {
        let error = at(path);
        let file = File::open(path).map_err(|error| table_error(path, error))?;
        let stamp = stamp(&file).map_err(|error| table_error(path, error))?;
        let metadata = ParquetMetaDataReader::new()
            .parse_and_finish(&Whole(&file))
            .map_err(&error)?;
        let mut table = Table {
            path: path.to_owned(),
            file,
            stamp,
            metadata,
            layer: Layer::Chains,
            sums: Vec::new(),
        };
        match table.value(VERSION_KEY) {
            Some(VERSION) => {}
            Some(other) => {
                let reason = format!("version {other} of the format, this program reads {VERSION}");
                return Err(table_error(path, reason));
            }
            None => return Err(table_error(path, "not written by chaintools")),
        }
        if table.value(FOOTER_KEY).is_none() {
            let reason = "its metadata has no checksum: write the table again from its chains";
            return Err(table_error(path, reason));
        }
        table.layer = match table.value(LAYER_KEY) {
            None => Layer::Chains,
            Some("net") => Layer::Net,
            Some(other) => {
                let reason = format!("this program does not know the layer {other:?}");
                return Err(table_error(path, reason));
            }
        };
        // Another program can have written it again, with other types.
        let wanted = SchemaDescriptor::new(schema(table.layer).map_err(&error)?);
        let columns = table.metadata.file_metadata().schema_descr();
        let same = columns.num_columns() == wanted.num_columns()
            && columns
                .columns()
                .iter()
                .zip(wanted.columns())
                .all(|(is, wanted)| {
                    is.path() == wanted.path()
                        && is.physical_type() == wanted.physical_type()
                        && is.max_def_level() == wanted.max_def_level()
                        && is.max_rep_level() == wanted.max_rep_level()
                });
        if !same {
            return Err(table_error(path, "its columns are not those of a table"));
        }
        let sums = table.value(SUMS_KEY).unwrap_or_default().as_bytes();
        let sums = sums.chunks(8).map(|sum| {
            let sum = std::str::from_utf8(sum).ok()?;
            u32::from_str_radix(sum, 16).ok()
        });
        table.sums = sums.collect::<Option<_>>().unwrap_or_default();
        if !table.is_sound() {
            return Err(damaged(path));
        }
        Ok(table)
    }

    /// Whether the numbers of rows and the places of the columns can be right.
    fn is_sound(&self) -> bool {
        let length = Whole(&self.file).len();
        let groups = self.metadata.row_groups();
        let rows = groups.iter().try_fold(0i64, |sum, group| {
            let sound = group.columns().iter().all(|column| {
                let start = column.dictionary_page_offset();
                let start = start.unwrap_or(column.data_page_offset());
                let end = start.checked_add(column.compressed_size());
                start >= 0
                    && end.is_some_and(|end| start <= end && end as u64 <= length)
                    && column.num_values() >= group.num_rows()
            });
            let rows = group.num_rows();
            (sound && rows >= 0).then(|| sum.checked_add(rows))?
        });
        let file = self.metadata.file_metadata();
        let comments = self.value(COMMENTS_KEY).unwrap_or_default();
        rows == Some(file.num_rows())
            && self.sums.len() == 1 + groups.len() * file.schema_descr().num_columns()
            && self.sums[0] == crc32fast::hash(comments.as_bytes())
            && self.footer_is_sound()
    }

    /// Whether the footer is as it was written. The checksums of the columns say
    /// nothing of what it tells about places, by which groups of rows are skipped.
    fn footer_is_sound(&self) -> bool {
        let file = Whole(&self.file);
        let sound = || {
            if file.get_bytes(0, 4).ok()?[..] != b"PAR1"[..] {
                return None;
            }
            let end = file.len().checked_sub(8)?;
            let length = file.get_bytes(end, 4).ok()?;
            let length = u32::from_le_bytes(length[..].try_into().ok()?);
            let start = end.checked_sub(length.into())?;
            let footer = file.get_bytes(start, length as usize).ok()?;
            let (at, sum) = footer_sum(&footer)?;
            Some(footer[at..].starts_with(sum.as_bytes()))
        };
        sound() == Some(true)
    }

    /// Reads the whole file and compares the checksums of all columns. The functions
    /// here do so with every column they read; this is for other programs, which do
    /// not know the checksums.
    pub fn verify(&self) -> Result<(), ChainError> {
        let groups: Vec<Group> = self.groups().collect();
        groups.par_iter().try_for_each(|group| {
            (0..group.metadata.num_columns()).try_for_each(|n| group.bytes(n).map(|_| ()))
        })
    }

    /// The file.
    pub fn path(&self) -> &Path {
        &self.path
    }

    /// The open file, which is the one that all functions here read. By now another
    /// can have its path: a [`Writer`](super::Writer) replaces a table as a whole.
    pub fn file(&self) -> &File {
        &self.file
    }

    /// Whether nobody has written into the file since it was opened. This is also so
    /// if another file has taken its path.
    pub fn is_unchanged(&self) -> bool {
        stamp(&self.file).is_ok_and(|stamp| stamp == self.stamp)
    }

    /// What it has: all chains, or those of a net.
    pub fn layer(&self) -> Layer {
        self.layer
    }

    fn value(&self, key: &str) -> Option<&str> {
        let pairs = self.metadata.file_metadata().key_value_metadata()?;
        pairs.iter().find(|pair| pair.key == key)?.value.as_deref()
    }

    /// The comment lines of the net that a net layer is from.
    pub fn net_comments(&self) -> impl Iterator<Item = &str> {
        self.value(NET_COMMENTS_KEY).unwrap_or_default().lines()
    }

    /// The comment lines of the chain file, with the number of chains before each.
    pub fn comments(&self) -> Vec<(u64, &str)> {
        let lines = self.value(COMMENTS_KEY).unwrap_or_default().lines();
        lines
            .filter_map(|line| line.split_once('\t'))
            .filter_map(|(before, line)| Some((before.parse().ok()?, line)))
            .collect()
    }

    /// The number of rows.
    pub fn rows(&self) -> usize {
        self.metadata.file_metadata().num_rows() as usize
    }

    /// The groups of rows, in the order of the reference.
    pub fn groups(&self) -> impl ExactSizeIterator<Item = Group<'_>> {
        let groups = self.metadata.row_groups();
        groups.iter().enumerate().map(|(number, metadata)| Group {
            table: self,
            number,
            metadata,
        })
    }

    /// Sequences of the reference with their sizes, as far as whole groups of rows
    /// are on one sequence: the large ones, without reading any row.
    pub fn some_sizes(&self) -> Vec<(&[u8], i64)> {
        let mut sizes: Vec<(&[u8], i64)> = Vec::new();
        for (name, size) in self.groups().filter_map(|group| group.only_sequence()) {
            if sizes.last().is_none_or(|(known, _)| *known != name) {
                sizes.push((name, size));
            }
        }
        sizes
    }

    /// All chains, in the order of the file they came from.
    pub fn chains(&self) -> Result<Chains, ChainError> {
        self.collect(self.groups().collect(), false, |group| {
            Ok((group.all().to_vec(), vec![true; group.len()]))
        })
    }

    /// The chains with these numbers, which are sorted, in the order of the file.
    /// `within` are places that together hold all that these chains span.
    pub fn some_chains(&self, numbers: &[u32], within: &[Place]) -> Result<Chains, ChainError> {
        let groups = self.groups();
        let groups = groups.filter(|group| within.iter().any(|place| group.overlaps(place)));
        self.collect(groups.collect(), false, |group| {
            let found = group.small_numbers(Column::Chain, &group.all())?;
            let wanted = |row: usize| numbers.binary_search(&found[row]).is_ok();
            let ranges = ranges(found.len(), wanted);
            let picked = ranges.iter().cloned().flatten().map(wanted).collect();
            Ok((ranges, picked))
        })
    }

    /// The chains at some places, in the order of the file, as far as they are in
    /// the tiles of these places. [`Chains::cut`] gives the part of each at a place.
    pub fn chains_at(&self, places: &[Place]) -> Result<Chains, ChainError> {
        // With the base behind the end: a last block of 0 bases can be there.
        let wider: Vec<Place> = places
            .iter()
            .map(|place| Place {
                end: place.end.saturating_add(1),
                ..place.clone()
            })
            .collect();
        let places = Places::new(&wider);
        let groups = self.groups().filter(|group| places.may_be_in(group));
        self.collect(groups.collect(), true, |group| {
            let (ranges, pieces) = places.rows(group)?;
            Ok((ranges, pieces.iter().map(|some| !some.is_empty()).collect()))
        })
    }

    /// The chains of the rows that `pick` picks from each group: ranges of rows, and
    /// for each row in them whether it is wanted. `starts` if they can be cut.
    fn collect(
        &self,
        groups: Vec<Group>,
        starts: bool,
        pick: impl Fn(&Group) -> Result<(Vec<Range<usize>>, Vec<bool>), ChainError> + Sync,
    ) -> Result<Chains, ChainError> {
        let read: Vec<(Rows, Vec<RowOf>)> = groups
            .par_iter()
            .enumerate()
            .map(|(n, group)| {
                let (ranges, picked) = pick(group)?;
                let numbers = group.small_numbers(Column::Chain, &ranges)?;
                let rows = Rows::read(group, &ranges, starts)?;
                let tiles = group.tiles(&ranges)?;
                let parts = numbers.iter().zip(tiles).zip(picked).enumerate();
                let parts = parts
                    .filter(|(_, (_, picked))| *picked)
                    .map(|(row, ((&chain, tile), _))| RowOf {
                        chain,
                        tile: tile as u32,
                        group: n as u32,
                        row: row as u32,
                    })
                    .collect();
                Ok((rows, parts))
            })
            .collect::<Result<_, ChainError>>()?;
        let mut parts = Vec::with_capacity(read.iter().map(|(_, parts)| parts.len()).sum());
        let mut groups = Vec::with_capacity(read.len());
        for (rows, some) in read {
            groups.push(rows);
            parts.extend(some);
        }
        parts.par_sort_unstable_by_key(|part| (part.chain, part.tile));
        let mut ends = Vec::new();
        for (n, part) in parts.iter().enumerate() {
            if parts.get(n + 1).is_none_or(|next| next.chain != part.chain) {
                ends.push(n + 1);
            }
        }
        Ok(Chains {
            path: self.path.clone(),
            groups,
            parts,
            ends,
        })
    }
}

/// Where a row of a chain is.
struct RowOf {
    chain: u32,
    tile: u32,
    group: u32,
    row: u32,
}

/// Chains as they are in a table. Each is put together when it is asked for, since
/// all of them would take several times the memory.
pub struct Chains {
    path: PathBuf,
    groups: Vec<Rows>,
    /// The rows of all chains, those of each together and in order.
    parts: Vec<RowOf>,
    /// Where the rows of each chain end.
    ends: Vec<usize>,
}

impl Chains {
    /// The number of chains.
    pub fn len(&self) -> usize {
        self.ends.len()
    }

    /// Whether there are none.
    pub fn is_empty(&self) -> bool {
        self.ends.is_empty()
    }

    fn parts(&self, n: usize) -> &[RowOf] {
        let first = if n == 0 { 0 } else { self.ends[n - 1] };
        &self.parts[first..self.ends[n]]
    }

    /// About how many blocks a chain has.
    pub fn blocks(&self, n: usize) -> usize {
        let rows = self.parts(n).iter();
        rows.map(|part| {
            self.groups[part.group as usize]
                .lists
                .row(part.row as usize)
                .len()
        })
        .sum()
    }

    /// The header of the chain at place `n`, counted from 0, without blocks.
    pub fn header(&self, n: usize) -> OwnedChain {
        let first = &self.parts(n)[0];
        self.groups[first.group as usize].header(first.row as usize)
    }

    /// The number of the chain at place `n` in the file it came from.
    pub fn number(&self, n: usize) -> u32 {
        self.parts(n)[0].chain
    }

    /// What the net says of the chain at place `n`, in a net layer.
    pub fn net(&self, n: usize) -> Option<NetInfo> {
        let first = &self.parts(n)[0];
        let net = &self.groups[first.group as usize].net;
        net.get(first.row as usize).copied()
    }

    /// The part of the chain at place `n` in a stretch of the reference, as
    /// [`cut_chain`](crate::cut_chain) gives it. The chains have to be those that
    /// [`Table::chains_at`] found for places with this stretch.
    pub fn cut(&self, n: usize, window: Range<u32>) -> Result<Option<OwnedChain>, ChainError> {
        let chain = self.header(n);
        let (start, end) = (chain.reference_start, chain.reference_end);
        if window.start <= start && end <= window.end {
            return self.get(n).map(Some);
        }
        let from = window.start.max(start);
        let to = window.end.min(end);
        if from >= to {
            return Ok(None);
        }
        let parts = self.parts(n);
        let first = parts.partition_point(|part| part.tile < tile_of(from));
        let tiles = tile_of(from)..=tile_of(to - 1);
        let missing = || {
            let reason = format!("rows of chain {} are missing", parts[0].chain);
            table_error(&self.path, reason)
        };
        let mut cut = Cut::new(window);
        let mut goes_on = false;
        for (n, tile) in tiles.enumerate() {
            let part = parts.get(first + n).filter(|part| part.tile == tile);
            let part = part.ok_or_else(missing)?;
            let rows = &self.groups[part.group as usize];
            let row = part.row as usize;
            let starts = rows.starts.as_ref().ok_or_else(missing)?;
            let (mut r, mut q) = (u64::from(starts.0[row]), u64::from(starts.1[row]));
            for (n, block) in rows.lists.row(row).enumerate() {
                let (Ok(r_start), Ok(q_start)) = (u32::try_from(r), u32::try_from(q)) else {
                    return Err(missing());
                };
                cut.block(r_start, q_start, block.size, n == 0 && goes_on);
                r += u64::from(block.size) + u64::from(block.gap_reference);
                q += u64::from(block.size) + u64::from(block.gap_query);
            }
            goes_on = rows.continues[row];
        }
        Ok(cut.done(&chain))
    }

    /// The chain at place `n`, counted from 0.
    pub fn get(&self, n: usize) -> Result<OwnedChain, ChainError> {
        let parts = self.parts(n);
        let mut chain = self.groups[parts[0].group as usize].header(parts[0].row as usize);
        chain.blocks.reserve_exact(self.blocks(n));
        let mut goes_on = false;
        let (mut r, mut q) = (0, 0);
        for part in parts {
            let rows = &self.groups[part.group as usize];
            for block in rows.lists.row(part.row as usize) {
                r += u64::from(block.size) + u64::from(block.gap_reference);
                q += u64::from(block.size) + u64::from(block.gap_query);
                match chain.blocks.last_mut() {
                    Some(cut) if goes_on => {
                        *cut = Block {
                            size: cut.size.saturating_add(block.size),
                            ..block
                        }
                    }
                    _ => chain.blocks.push(block),
                }
                goes_on = false;
            }
            goes_on = rows.continues[part.row as usize];
        }
        let last = chain.blocks.last();
        if goes_on
            || last.is_none_or(|last| (last.gap_reference, last.gap_query) != (0, 0))
            || u64::from(chain.reference_start) + r != u64::from(chain.reference_end)
            || u64::from(chain.query_start) + q != u64::from(chain.query_end)
        {
            let reason = format!("rows of chain {} are missing", parts[0].chain);
            return Err(table_error(&self.path, reason));
        }
        Ok(chain)
    }
}

/// What is needed to make chains of rows.
struct Rows {
    continues: Vec<bool>,
    id: Vec<i64>,
    score: Vec<i64>,
    r_name: Names,
    r_size: Vec<u32>,
    r_strand: Names,
    r_start: Vec<u32>,
    r_end: Vec<u32>,
    q_name: Names,
    q_size: Vec<u32>,
    q_strand: Names,
    q_start: Vec<u32>,
    q_end: Vec<u32>,
    lists: Lists,
    /// Where the first block of each row begins, if the chains are to be cut.
    starts: Option<(Vec<u32>, Vec<u32>)>,
    /// Of each row, in the net layer.
    net: Vec<NetInfo>,
}

/// Text of which few values are different.
struct Names {
    different: Vec<Vec<u8>>,
    /// Which of them each row has.
    rows: Vec<u32>,
}

impl Names {
    fn read(group: &Group, column: Column, ranges: &[Range<usize>]) -> Result<Self, ChainError> {
        let mut numbers: HashMap<Vec<u8>, u32> = HashMap::new();
        let mut names = Names {
            different: Vec::new(),
            rows: Vec::new(),
        };
        for name in group.text(column, ranges)? {
            let number = numbers.get(name.data()).copied().unwrap_or_else(|| {
                let number = names.different.len() as u32;
                names.different.push(name.data().to_vec());
                numbers.insert(name.data().to_vec(), number);
                number
            });
            names.rows.push(number);
        }
        Ok(names)
    }

    fn row(&self, row: usize) -> &[u8] {
        &self.different[self.rows[row] as usize]
    }
}

impl Rows {
    fn read(group: &Group, ranges: &[Range<usize>], starts: bool) -> Result<Self, ChainError> {
        let number = |column| group.small_numbers(column, ranges);
        let text = |column| Names::read(group, column, ranges);
        Ok(Rows {
            starts: match starts {
                true => Some((number(Column::RStart)?, number(Column::QStart)?)),
                false => None,
            },
            net: match group.table.layer {
                Layer::Net => group.net(ranges)?,
                Layer::Chains => Vec::new(),
            },
            continues: group.continues(ranges)?,
            id: group.numbers(Column::Id, ranges)?,
            score: group.numbers(Column::Score, ranges)?,
            r_name: text(Column::RName)?,
            r_size: number(Column::RSize)?,
            r_strand: text(Column::RStrand)?,
            r_start: number(Column::ChainRStart)?,
            r_end: number(Column::ChainREnd)?,
            q_name: text(Column::QName)?,
            q_size: number(Column::QSize)?,
            q_strand: text(Column::QStrand)?,
            q_start: number(Column::ChainQStart)?,
            q_end: number(Column::ChainQEnd)?,
            lists: group.lists(ranges)?,
        })
    }

    /// The chain of a row, without blocks.
    fn header(&self, row: usize) -> OwnedChain {
        let strand = |text: &[u8]| match text {
            b"-" => Strand::Minus,
            _ => Strand::Plus,
        };
        OwnedChain {
            score: self.score[row],
            reference_name: self.r_name.row(row).to_vec(),
            reference_size: self.r_size[row],
            reference_strand: strand(self.r_strand.row(row)),
            reference_start: self.r_start[row],
            reference_end: self.r_end[row],
            query_name: self.q_name.row(row).to_vec(),
            query_size: self.q_size[row],
            query_strand: strand(self.q_strand.row(row)),
            query_start: self.q_start[row],
            query_end: self.q_end[row],
            id: self.id[row] as u64,
            blocks: Vec::new(),
        }
    }
}

/// The rows from 0 to `rows` that `wanted` picks, as ranges. Few rows between two
/// ranges are taken along, since skipping them costs more than reading them.
pub(super) fn ranges(rows: usize, wanted: impl Fn(usize) -> bool) -> Vec<Range<usize>> {
    const NEAR: usize = 64;
    let mut ranges: Vec<Range<usize>> = Vec::new();
    for row in (0..rows).filter(|&row| wanted(row)) {
        match ranges.last_mut() {
            Some(last) if row - last.end <= NEAR => last.end = row + 1,
            _ => ranges.push(row..row + 1),
        }
    }
    ranges
}

/// Some thousand rows that are next to each other on the reference.
#[derive(Clone, Copy)]
pub struct Group<'a> {
    table: &'a Table,
    number: usize,
    metadata: &'a RowGroupMetaData,
}

impl<'a> Group<'a> {
    /// The number of rows.
    pub fn len(&self) -> usize {
        self.metadata.num_rows() as usize
    }

    /// Whether there are no rows.
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// All rows, for the functions that read a column.
    pub fn all(&self) -> [Range<usize>; 1] {
        #[allow(clippy::single_range_in_vec_init)]
        [0..self.len()]
    }

    /// The first and the last name of the sequences of the reference, in the order
    /// of their bytes.
    pub fn names(&self) -> Option<(&'a [u8], &'a [u8])> {
        match self.metadata.column(Column::RName as usize).statistics() {
            Some(Statistics::ByteArray(names)) => {
                Some((names.min_opt()?.data(), names.max_opt()?.data()))
            }
            _ => None,
        }
    }

    /// Name and size of the sequence, if all rows are on the same.
    pub(super) fn only_sequence(&self) -> Option<(&'a [u8], i64)> {
        let (name, last) = self.names()?;
        let sizes = self.metadata.column(Column::RSize as usize).statistics();
        match sizes {
            Some(Statistics::Int64(sizes)) if name == last => {
                Some((name, *sizes.min_opt()?)).filter(|(_, size)| Some(size) == sizes.max_opt())
            }
            _ => None,
        }
    }

    /// The lowest and the highest tile of any sequence.
    pub fn tile_span(&self) -> Option<(u32, u32)> {
        match self.metadata.column(Column::Tile as usize).statistics() {
            Some(Statistics::Int32(tiles)) => Some((
                u32::try_from(*tiles.min_opt()?).ok()?,
                u32::try_from(*tiles.max_opt()?).ok()?,
            )),
            _ => None,
        }
    }

    /// Whether rows of these tiles of a sequence can be in it.
    pub fn may_have(&self, name: &[u8], tiles: &Range<u32>) -> bool {
        let Some((first, last)) = self.names() else {
            return true;
        };
        if name < first || name > last {
            return false;
        }
        // With several sequences the lowest tile is that of any of them.
        first != last
            || self
                .tile_span()
                .is_none_or(|(low, high)| tiles.start <= high && tiles.end > low)
    }

    /// Whether rows of this place can be in it.
    fn overlaps(&self, place: &Place) -> bool {
        // With the tile of the end: a last block of 0 bases can be there alone.
        let tiles = tile_of(place.start)..tile_of(place.end) + 1;
        self.may_have(&place.name, &tiles)
    }

    /// A column of numbers of 64 bits, for the rows in `ranges`.
    pub fn numbers(&self, column: Column, ranges: &[Range<usize>]) -> Result<Vec<i64>, ChainError> {
        self.column::<Int64Type>(column, ranges)
    }

    /// A column of numbers that fit into 32 bits, as all positions do.
    fn small_numbers(
        &self,
        column: Column,
        ranges: &[Range<usize>],
    ) -> Result<Vec<u32>, ChainError> {
        let numbers = self.numbers(column, ranges)?.into_iter();
        let numbers = numbers.map(|number| u32::try_from(number).ok());
        let small: Option<Vec<u32>> = numbers.collect();
        small.ok_or_else(|| table_error(&self.table.path, "a position is out of range"))
    }

    /// The number of the tile of each row.
    pub fn tiles(&self, ranges: &[Range<usize>]) -> Result<Vec<i32>, ChainError> {
        self.column::<Int32Type>(Column::Tile, ranges)
    }

    /// The number of aligned bases in each row.
    pub fn aligned(&self, ranges: &[Range<usize>]) -> Result<Vec<i32>, ChainError> {
        self.column::<Int32Type>(Column::Aligned, ranges)
    }

    /// Names or strands.
    pub fn text(
        &self,
        column: Column,
        ranges: &[Range<usize>],
    ) -> Result<Vec<ByteArray>, ChainError> {
        self.column::<ByteArrayType>(column, ranges)
    }

    /// Whether the last block of each row goes on in the next.
    pub fn continues(&self, ranges: &[Range<usize>]) -> Result<Vec<bool>, ChainError> {
        self.column::<BoolType>(Column::Continues, ranges)
    }

    /// The blocks of the rows.
    pub fn lists(&self, ranges: &[Range<usize>]) -> Result<Lists, ChainError> {
        self.some_lists(ranges, true)
    }

    /// [`Group::lists`] without the gaps on the query, which are given as 0.
    pub(super) fn lists_of_reference(&self, ranges: &[Range<usize>]) -> Result<Lists, ChainError> {
        self.some_lists(ranges, false)
    }

    fn some_lists(&self, ranges: &[Range<usize>], query: bool) -> Result<Lists, ChainError> {
        let rows = ranges.iter().map(Range::len).sum();
        let mut lists = Lists::default();
        let (mut defined, mut repeated) = (Vec::new(), Vec::new());
        for (column, list) in [
            (Column::Size, &mut lists.size),
            (Column::Dr, &mut lists.dr),
            (Column::Dq, &mut lists.dq),
        ] {
            if column == Column::Dq && !query {
                break;
            }
            defined.clear();
            repeated.clear();
            *list = self.read::<Int32Type>(column, ranges, &mut defined, &mut repeated)?;
            if column == Column::Size {
                lists.ends.reserve(rows);
                let mut end = 0;
                for (n, (defined, repeated)) in defined.iter().zip(&repeated).enumerate() {
                    if *repeated == 0 && n > 0 {
                        lists.ends.push(end);
                    }
                    end += *defined as u32;
                }
                if !defined.is_empty() {
                    lists.ends.push(end);
                }
            }
        }
        if !query {
            lists.dq.resize(lists.size.len(), 0);
        }
        if lists.ends.len() != rows
            || lists.dr.len() != lists.size.len()
            || lists.dq.len() != lists.size.len()
        {
            let reason = "its lists of blocks do not fit to each other";
            return Err(table_error(&self.table.path, reason));
        }
        Ok(lists)
    }

    fn column<T: DataType>(
        &self,
        column: Column,
        ranges: &[Range<usize>],
    ) -> Result<Vec<T::T>, ChainError> {
        self.read::<T>(column, ranges, &mut Vec::new(), &mut Vec::new())
    }

    /// The bytes of a column, if they are as they were written.
    fn bytes(&self, column: usize) -> Result<Bytes, ChainError> {
        let (start, length) = self.metadata.column(column).byte_range();
        let bytes = Whole(&self.table.file)
            .get_bytes(start, length as usize)
            .map_err(at(&self.table.path))?;
        let columns = self.metadata.num_columns();
        if crc32fast::hash(&bytes) != self.table.sums[1 + self.number * columns + column] {
            return Err(damaged(&self.table.path));
        }
        Ok(bytes)
    }

    /// What the net says of the rows. Only for a table of [`Layer::Net`].
    pub fn net(&self, ranges: &[Range<usize>]) -> Result<Vec<NetInfo>, ChainError> {
        let wrong = || table_error(&self.table.path, "its net information is out of range");
        if self.table.layer != Layer::Net {
            return Err(table_error(&self.table.path, "it is no net layer"));
        }
        let level = self.column::<Int32Type>(Column::NetLevel, ranges)?;
        let class = self.column::<Int32Type>(Column::SynClass, ranges)?;
        let score = self.numbers(Column::FillScore, ranges)?;
        let mut known = Vec::new();
        let rbest = self.read::<BoolType>(Column::IsRbest, ranges, &mut known, &mut Vec::new())?;
        let mut rbest = rbest.into_iter();
        let mut all = Vec::with_capacity(level.len());
        for (((level, class), fill_score), known) in level.iter().zip(class).zip(score).zip(known) {
            let is_rbest = match known {
                0 => None,
                _ => Some(rbest.next().ok_or_else(wrong)?),
            };
            let class = u8::try_from(class).ok().and_then(SynClass::from_number);
            all.push(NetInfo {
                net_level: u16::try_from(*level).map_err(|_| wrong())?,
                syn_class: class.ok_or_else(wrong)?,
                is_rbest,
                fill_score,
            });
        }
        if all.len() != level.len() {
            return Err(wrong());
        }
        Ok(all)
    }

    fn read<T: DataType>(
        &self,
        column: Column,
        ranges: &[Range<usize>],
        defined: &mut Vec<i16>,
        repeated: &mut Vec<i16>,
    ) -> Result<Vec<T::T>, ChainError> {
        let error = at(&self.table.path);
        let rows: usize = ranges.iter().map(Range::len).sum();
        let mut values = Vec::with_capacity(rows);
        if rows == 0 {
            return Ok(values);
        }
        let metadata = self.metadata.column(column as usize);
        let (start, _) = metadata.byte_range();
        let bytes = self.bytes(column as usize)?;
        let chunk = Chunk { start, bytes };
        let pages = SerializedPageReader::new(Arc::new(chunk), metadata, self.len(), None)
            .map_err(&error)?;
        let mut reader = ColumnReaderImpl::<T>::new(metadata.column_descr_ptr(), Box::new(pages));
        let mut row = 0;
        let mut read = 0;
        for range in ranges {
            if range.start > row {
                reader.skip_records(range.start - row).map_err(&error)?;
            }
            read += reader
                .read_records(range.len(), Some(defined), Some(repeated), &mut values)
                .map_err(&error)?
                .0;
            row = range.end;
        }
        if read != rows {
            return Err(table_error(
                &self.table.path,
                "it has fewer rows than it says",
            ));
        }
        Ok(values)
    }
}

/// A file that is read at any place, by several threads at once.
struct Whole<'a>(&'a File);

impl Length for Whole<'_> {
    fn len(&self) -> u64 {
        self.0.metadata().map_or(0, |metadata| metadata.len())
    }
}

impl ChunkReader for Whole<'_> {
    type T = bytes::buf::Reader<Bytes>;

    fn get_read(&self, start: u64) -> parquet::errors::Result<Self::T> {
        let length = self.len().saturating_sub(start) as usize;
        Ok(self.get_bytes(start, length)?.reader())
    }

    fn get_bytes(&self, start: u64, length: usize) -> parquet::errors::Result<Bytes> {
        let mut bytes = vec![0; length];
        read_at(self.0, &mut bytes, start)?;
        Ok(bytes.into())
    }
}

#[cfg(unix)]
fn read_at(file: &File, bytes: &mut [u8], start: u64) -> std::io::Result<()> {
    std::os::unix::fs::FileExt::read_exact_at(file, bytes, start)
}

#[cfg(not(unix))]
fn read_at(file: &File, bytes: &mut [u8], start: u64) -> std::io::Result<()> {
    use std::io::{Read, Seek, SeekFrom};
    use std::sync::Mutex;
    // Clones of a file share their place in it.
    static ONE_AT_A_TIME: Mutex<()> = Mutex::new(());
    let _guard = ONE_AT_A_TIME.lock();
    let mut file = file;
    file.seek(SeekFrom::Start(start))?;
    file.read_exact(bytes)
}

/// The bytes of one column of a group.
struct Chunk {
    /// Where they are in the file.
    start: u64,
    bytes: Bytes,
}

impl Length for Chunk {
    fn len(&self) -> u64 {
        self.start + self.bytes.len() as u64
    }
}

impl ChunkReader for Chunk {
    type T = bytes::buf::Reader<Bytes>;

    fn get_read(&self, start: u64) -> parquet::errors::Result<Self::T> {
        self.bytes.get_read(start.saturating_sub(self.start))
    }

    fn get_bytes(&self, start: u64, length: usize) -> parquet::errors::Result<Bytes> {
        self.bytes
            .get_bytes(start.saturating_sub(self.start), length)
    }
}
