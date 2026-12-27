// Copyright (c) 2026 Alejandro Gonzales-Irribarren <alejandrxgzi@gmail.com>
// Distributed under the terms of the Apache License, Version 2.0.

//! Reads tables, only the columns and rows that are asked for.

use std::collections::HashMap;
use std::fs::File;
use std::ops::Range;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::SystemTime;

use bytes::Bytes;
use parquet::column::reader::ColumnReaderImpl;
use parquet::data_type::{BoolType, ByteArray, ByteArrayType, DataType, Int32Type, Int64Type};
use parquet::errors::ParquetError;
use parquet::file::metadata::ParquetMetaDataReader;
use parquet::file::reader::{ChunkReader, Length};
use parquet::file::serialized_reader::SerializedPageReader;
use parquet::schema::types::SchemaDescriptor;
use rayon::prelude::*;

use super::footer::{Footer, GroupOf};
use super::{
    COMMENTS_KEY, FOOTER_KEY, LAYER_KEY, Layer, NET_COMMENTS_KEY, NetInfo, Place, Places, SUMS_KEY,
    SynClass, VERSION, VERSION_KEY, at, damaged, footer_sum, schema, table_error, tile_of,
};
use crate::model::cut::{Cut, without_end_gap};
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
    footer: Footer,
    layer: Layer,
    /// The comment lines of the chains, each after the number of chains before it, and
    /// those of the net.
    comments: String,
    net_comments: String,
    /// The checksums of the comments and of each column of each group.
    sums: Vec<u32>,
}

/// What a footer says, its layer, and the checksums in it. `None` if it is not one that
/// this version of the format has, or is not as it was written: the checksums of the
/// columns say nothing of what it tells about places, by which groups are skipped.
fn known(bytes: &[u8], end: u64) -> Option<(Footer, Layer, Vec<u32>)> {
    let (at, sum) = footer_sum(bytes)?;
    if !bytes[at..].starts_with(sum.as_bytes()) {
        return None;
    }
    let mut footer = Footer::read(bytes, end)?;
    let layer = layer_of(footer.value(LAYER_KEY)).ok()?;
    let columns = last_column(layer) as usize + 1;
    let sums = footer.take(SUMS_KEY)?;
    let sums = sums.as_bytes().chunks(8);
    let sums = sums.map(|sum| u32::from_str_radix(str::from_utf8(sum).ok()?, 16).ok());
    let sums: Vec<u32> = sums.collect::<Option<_>>()?;
    let comments = footer.value(COMMENTS_KEY).unwrap_or_default();
    let is_right = footer.value(VERSION_KEY) == Some(VERSION)
        && (footer.columns == columns || footer.groups.is_empty())
        && sums.len() == 1 + footer.groups.len() * columns
        && sums[0] == crc32fast::hash(comments.as_bytes());
    is_right.then_some((footer, layer, sums))
}

/// The layer with this value of its key.
fn layer_of(value: Option<&str>) -> Result<Layer, &str> {
    match value {
        None => Ok(Layer::Chains),
        Some("net") => Ok(Layer::Net),
        Some(other) => Err(other),
    }
}

fn last_column(layer: Layer) -> Column {
    match layer {
        Layer::Chains => Column::Dq,
        Layer::Net => Column::FillScore,
    }
}

/// The error for a footer that is not [`known`].
fn what_is_wrong(path: &Path, footer: &[u8]) -> ChainError {
    let metadata = match ParquetMetaDataReader::decode_metadata(footer) {
        Ok(metadata) => metadata,
        Err(error) => return table_error(path, error),
    };
    let metadata = metadata.file_metadata();
    let value = |key: &str| {
        let mut pairs = metadata.key_value_metadata()?.iter();
        pairs.find(|pair| pair.key == key)?.value.as_deref()
    };
    match value(VERSION_KEY) {
        Some(VERSION) => {}
        Some(other) => {
            let reason = format!("version {other} of the format, this program reads {VERSION}");
            return table_error(path, reason);
        }
        None => return table_error(path, "not written by chaintools"),
    }
    if value(FOOTER_KEY).is_none() {
        let reason = "its metadata has no checksum: write the table again from its chains";
        return table_error(path, reason);
    }
    let layer = match layer_of(value(LAYER_KEY)) {
        Ok(layer) => layer,
        Err(other) => {
            let reason = format!("this program does not know the layer {other:?}");
            return table_error(path, reason);
        }
    };
    // Another program can have written it again, with other types.
    let is = metadata.schema_descr().columns();
    let same = schema(layer).is_ok_and(|wanted| {
        let wanted = SchemaDescriptor::new(wanted);
        let mut both = is.iter().zip(wanted.columns());
        is.len() == wanted.num_columns()
            && both.all(|(is, wanted)| {
                is.path() == wanted.path()
                    && is.physical_type() == wanted.physical_type()
                    && is.max_def_level() == wanted.max_def_level()
                    && is.max_rep_level() == wanted.max_rep_level()
            })
    });
    if !same {
        return table_error(path, "its columns are not those of a table");
    }
    damaged(path)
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
        let file = File::open(path).map_err(|error| table_error(path, error))?;
        Self::of_file(path, file)
    }

    /// The table in a file that is at `path`.
    pub(super) fn of_file(path: &Path, file: File) -> Result<Self, ChainError> {
        let stamp = stamp(&file).map_err(|error| table_error(path, error))?;
        let (footer, end) = read_footer(&file, stamp.0, AT_ONCE).map_err(at(path))?;
        let Some((mut footer, layer, sums)) = known(&footer, end) else {
            return Err(what_is_wrong(path, &footer));
        };
        let mut text = |key| footer.take(key).unwrap_or_default();
        Ok(Table {
            path: path.to_owned(),
            file,
            stamp,
            layer,
            comments: text(COMMENTS_KEY),
            net_comments: text(NET_COMMENTS_KEY),
            sums,
            footer,
        })
    }

    /// Reads the whole file and compares the checksums of all columns. The functions
    /// here do so with every column they read; this is for other programs, which do
    /// not know the checksums.
    pub fn verify(&self) -> Result<(), ChainError> {
        let mut first = [0; MAGIC.len()];
        read_at(&self.file, &mut first, 0).map_err(|error| table_error(&self.path, error))?;
        if first != *MAGIC {
            return Err(damaged(&self.path));
        }
        let groups: Vec<Group> = self.groups().collect();
        groups.par_iter().try_for_each(|group| {
            let ahead = group.ahead(Column::RName, last_column(self.layer))?;
            let group = group.with(&ahead);
            (0..self.footer.columns).try_for_each(|n| group.bytes(n).map(|_| ()))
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

    /// The comment lines of the net that a net layer is from.
    pub fn net_comments(&self) -> impl Iterator<Item = &str> {
        self.net_comments.lines()
    }

    /// The comment lines of the chain file, with the number of chains before each.
    pub fn comments(&self) -> Vec<(u64, &str)> {
        let lines = self.comments.lines();
        lines
            .filter_map(|line| line.split_once('\t'))
            .filter_map(|(before, line)| Some((before.parse().ok()?, line)))
            .collect()
    }

    /// The number of rows.
    pub fn rows(&self) -> usize {
        self.footer.rows
    }

    /// The groups of rows, in the order of the reference.
    pub fn groups(&self) -> impl ExactSizeIterator<Item = Group<'_>> {
        (0..self.footer.groups.len()).map(|number| Group {
            table: self,
            number,
            ahead: None,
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
                let ahead = group.ahead(Column::RName, Column::ChainQEnd)?;
                let group = &group.with(&ahead);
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
    ///
    /// In a net layer the whole of a part also ends at its last base, as it does if it is
    /// cut: a gap behind that says what the net has there, but it is no alignment.
    /// [`Chains::get`] gives the part with it.
    pub fn cut(&self, n: usize, window: Range<u32>) -> Result<Option<OwnedChain>, ChainError> {
        let chain = self.header(n);
        let (start, end) = (chain.reference_start, chain.reference_end);
        if window.start <= start && end <= window.end {
            let whole = self.get(n)?;
            return Ok(match self.net(n) {
                Some(_) => without_end_gap(whole),
                None => Some(whole),
            });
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
    ahead: Option<&'a Ahead>,
}

/// Columns of a group that were read at once: on a shared disk each time that
/// something is read takes longer than what is read of a small column.
pub(super) struct Ahead {
    start: u64,
    bytes: Bytes,
}

impl<'a> Group<'a> {
    /// Reads all columns from `first` to `last`, for [`Group::with`].
    pub(super) fn ahead(&self, first: Column, last: Column) -> Result<Ahead, ChainError> {
        let (start, _) = self.table.footer.place(self.number, first as usize);
        let (end, length) = self.table.footer.place(self.number, last as usize);
        let bytes = self.stored(start, (end - start) as usize + length)?;
        Ok(Ahead { start, bytes })
    }

    /// The same group, which takes the columns in `ahead` from there.
    pub(super) fn with<'b>(&self, ahead: &'b Ahead) -> Group<'b>
    where
        'a: 'b,
    {
        Group {
            ahead: Some(ahead),
            ..*self
        }
    }

    /// Bytes of the file.
    fn stored(&self, start: u64, length: usize) -> Result<Bytes, ChainError> {
        bytes_at(&self.table.file, start, length)
            .map_err(|error| table_error(&self.table.path, error))
    }

    fn about(&self) -> &'a GroupOf {
        &self.table.footer.groups[self.number]
    }

    /// The number of rows.
    pub fn len(&self) -> usize {
        self.about().rows as usize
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
        self.table.footer.names(self.number)
    }

    /// Name and size of the sequence, if all rows are on the same.
    pub(super) fn only_sequence(&self) -> Option<(&'a [u8], i64)> {
        let (name, last) = self.names()?;
        let (size, largest) = self.about().sizes?;
        (name == last && size == largest).then_some((name, size))
    }

    /// The lowest and the highest tile of any sequence.
    pub fn tile_span(&self) -> Option<(u32, u32)> {
        let (low, high) = self.about().tiles?;
        u32::try_from(low).ok().zip(u32::try_from(high).ok())
    }

    /// Whether rows of these tiles of a sequence can be in it.
    pub fn may_have(&self, name: &[u8], tiles: &Range<u32>) -> bool {
        let among = |(first, last)| first <= name && name <= last;
        let (low, high) = self.tiles_of(name);
        self.names().is_none_or(among) && tiles.start <= high && tiles.end > low
    }

    /// The lowest and the highest tile that rows of this sequence can have in it, if
    /// there are any. Of a group with several sequences this is known from the groups
    /// before and behind it, since the rows are sorted by sequence and tile.
    pub(super) fn tiles_of(&self, name: &[u8]) -> (u32, u32) {
        let (mut low, mut high) = self.tile_span().unwrap_or((0, u32::MAX));
        let groups = &self.table.footer.groups;
        let only_with_it = |number: Option<usize>| {
            let number = number.filter(|&number| number < groups.len())?;
            let group = Group {
                number,
                ahead: None,
                ..*self
            };
            let is_it = group.names() == Some((name, name));
            is_it.then(|| group.tile_span())?
        };
        if let Some((_, before)) = only_with_it(self.number.checked_sub(1)) {
            low = low.max(before);
        }
        if let Some((behind, _)) = only_with_it(self.number.checked_add(1)) {
            high = high.min(behind);
        }
        (low, high)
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
        if rows == 0 {
            return Ok(lists);
        }
        let last = if query { Column::Dq } else { Column::Dr };
        let ahead = self.ahead(Column::Size, last)?;
        let group = self.with(&ahead);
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
            *list = group.read::<Int32Type>(column, ranges, &mut defined, &mut repeated)?;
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
        let (start, length) = self.table.footer.place(self.number, column);
        let ahead = self.ahead.and_then(|ahead| {
            let first = usize::try_from(start.checked_sub(ahead.start)?).ok()?;
            let there = first.checked_add(length)? <= ahead.bytes.len();
            there.then(|| ahead.bytes.slice(first..first + length))
        });
        let bytes = match ahead {
            Some(bytes) => bytes,
            None => self.stored(start, length)?,
        };
        let columns = self.table.footer.columns;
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
        let ahead = self.ahead(Column::NetLevel, Column::FillScore)?;
        let group = self.with(&ahead);
        let level = group.column::<Int32Type>(Column::NetLevel, ranges)?;
        let class = group.column::<Int32Type>(Column::SynClass, ranges)?;
        let score = group.numbers(Column::FillScore, ranges)?;
        let mut known = Vec::new();
        let rbest = group.read::<BoolType>(Column::IsRbest, ranges, &mut known, &mut Vec::new())?;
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
        let metadata = self.table.footer.column(self.number, column as usize);
        let metadata = metadata.map_err(&error)?;
        let chunk = Chunk {
            start: metadata.byte_range().0,
            bytes: self.bytes(column as usize)?,
        };
        let pages = SerializedPageReader::new(Arc::new(chunk), &metadata, self.len(), None)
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

/// What a Parquet file begins and ends with.
const MAGIC: &[u8; 4] = b"PAR1";

/// So much of the end of a file is read at once. Most footers are shorter.
const AT_ONCE: u64 = 1 << 19;

/// The footer of a file of this length, and where it begins. It is read a second time
/// if it is longer than the last `at_once` bytes.
pub(super) fn read_footer(
    file: &File,
    length: u64,
    at_once: u64,
) -> parquet::errors::Result<(Bytes, u64)> {
    let wrong = |reason: &str| ParquetError::General(reason.to_owned());
    let last = length.min(at_once);
    let last = bytes_at(file, length - last, last as usize)?;
    let Some((before, end)) = last.split_last_chunk::<8>() else {
        return Err(wrong("it is too short for a Parquet file"));
    };
    if !end.ends_with(MAGIC) {
        return Err(wrong("it is no Parquet file, or is not complete"));
    }
    let size = u32::from_le_bytes([end[0], end[1], end[2], end[3]]);
    let start = (length - 8).checked_sub(size.into());
    let start = start.ok_or_else(|| wrong("its footer is longer than the file"))?;
    let footer = match before.len().checked_sub(size as usize) {
        Some(first) => last.slice(first..before.len()),
        None => bytes_at(file, start, size as usize)?,
    };
    Ok((footer, start))
}

fn bytes_at(file: &File, start: u64, length: usize) -> std::io::Result<Bytes> {
    let mut bytes = vec![0; length];
    read_at(file, &mut bytes, start)?;
    Ok(bytes.into())
}

/// Reads at any place, by several threads at once.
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
