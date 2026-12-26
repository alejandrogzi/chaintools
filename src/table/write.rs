// Copyright (c) 2026 Alejandro Gonzales-Irribarren <alejandrxgzi@gmail.com>
// Distributed under the terms of the Apache License, Version 2.0.

//! Cuts chains into rows and writes them as a table.

use std::collections::HashMap;
use std::fmt::Write as _;
use std::fs::{File, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write as _};
use std::ops::Range;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering};

use bytes::Bytes;
use parquet::basic::{Compression, Encoding, ZstdLevel};
use parquet::column::writer::{ColumnCloseResult, ColumnWriterImpl};
use parquet::data_type::{BoolType, ByteArray, ByteArrayType, DataType, Int32Type, Int64Type};
use parquet::file::metadata::KeyValue;
use parquet::file::properties::{EnabledStatistics, WriterProperties, WriterPropertiesPtr};
use parquet::file::writer::{SerializedFileWriter, SerializedPageWriter, TrackedWrite};
use parquet::schema::types::{ColumnPath, SchemaDescPtr};
use rayon::prelude::*;

use super::{
    COMMENTS_KEY, FOOTER_KEY, LAYER_KEY, Layer, NET_COMMENTS_KEY, NetInfo, SUMS_KEY, TILE_BITS,
    VERSION, VERSION_KEY, at, footer_sum, schema, table_error, tile_of,
};
use crate::{Block, ChainError, OwnedChainHeader, Strand};

/// A row group ends after this many rows, blocks or tiles, whichever comes first. A
/// question about one place reads one group of each species.
const GROUP_ROWS: usize = 16_384;
const GROUP_BLOCKS: usize = 262_144;
const GROUP_TILES: usize = 128;

/// The header of a chain, with numbers for its names.
struct Head {
    score: i64,
    id: u64,
    r_name: u32,
    r_size: u32,
    r_strand: Strand,
    r_start: u32,
    r_end: u32,
    q_name: u32,
    q_size: u32,
    q_strand: Strand,
    q_start: u32,
    q_end: u32,
}

/// The part of a chain in one tile.
#[derive(Clone, Copy)]
struct Row {
    head: u32,
    tile: u32,
    r_start: u32,
    q_start: u32,
    r_gap: u32,
    q_gap: u32,
    aligned: u32,
    /// Its blocks in the lists of the part.
    first: u32,
    blocks: u32,
    continues: bool,
}

/// Consecutive chains of a file, cut into rows.
///
/// Parts can be made on several threads; a [`Writer`] takes them in the order of
/// the file.
#[derive(Default)]
pub struct Part {
    names: Vec<Vec<u8>>,
    numbers: HashMap<Vec<u8>, u32>,
    heads: Vec<Head>,
    rows: Vec<Row>,
    size: Vec<i32>,
    dr: Vec<i32>,
    dq: Vec<i32>,
    /// Comment lines, with the number of chains of this part before them.
    comments: Vec<(usize, Vec<u8>)>,
    /// Of each chain, for the net layer.
    net: Vec<NetInfo>,
}

impl Part {
    /// Adds the next line of comment, without its newline.
    pub fn comment(&mut self, line: &[u8]) {
        self.comments.push((self.heads.len(), line.to_vec()));
    }

    /// Adds the next chain. Its blocks have to fill its span.
    pub fn chain(&mut self, header: &OwnedChainHeader, blocks: &[Block]) -> Result<(), ChainError> {
        let wrong = |msg: &'static str| ChainError::Format {
            offset: header.offset,
            msg: msg.into(),
        };
        if header.reference_end > header.reference_size || header.query_end > header.query_size {
            return Err(wrong("chain extends past sequence size"));
        }
        if header.id > i64::MAX as u64 {
            return Err(wrong("chain id is too large for a table"));
        }
        let Some(last) = blocks.len().checked_sub(1) else {
            return Err(wrong("chain without any alignment blocks"));
        };
        // Wide enough for the sum of any gap and block with a position.
        let (mut r, mut q) = (
            u64::from(header.reference_start),
            u64::from(header.query_start),
        );
        for (n, block) in blocks.iter().enumerate() {
            r += u64::from(block.size);
            q += u64::from(block.size);
            if n < last {
                r += u64::from(block.gap_reference);
                q += u64::from(block.gap_query);
            }
        }
        if r != u64::from(header.reference_end) || q != u64::from(header.query_end) {
            return Err(wrong("chain blocks do not sum to the span of the header"));
        }
        if self.size.len() + blocks.len() + (header.reference_end >> TILE_BITS) as usize
            > i32::MAX as usize
        {
            return Err(wrong("too many blocks in one part"));
        }

        let head = self.heads.len() as u32;
        let (r_name, q_name) = (
            self.number(&header.reference_name),
            self.number(&header.query_name),
        );
        self.heads.push(Head {
            score: header.score,
            id: header.id,
            r_name,
            r_size: header.reference_size,
            r_strand: header.reference_strand,
            r_start: header.reference_start,
            r_end: header.reference_end,
            q_name,
            q_size: header.query_size,
            q_strand: header.query_strand,
            q_start: header.query_start,
            q_end: header.query_end,
        });
        self.cut(head, header.reference_start, header.query_start, blocks);
        Ok(())
    }

    /// The ids of its chains, in their order.
    pub fn ids(&self) -> impl ExactSizeIterator<Item = u64> + '_ {
        self.heads.iter().map(|head| head.id)
    }

    /// Adds what the net says of the next chain, for a [`Writer`] of the net layer.
    /// This can be done right behind each chain, or for all of them at the end.
    pub fn net(&mut self, info: NetInfo) {
        self.net.push(info);
    }

    /// Cuts the blocks of a chain at the borders of the tiles.
    fn cut(&mut self, head: u32, mut r: u32, mut q: u32, blocks: &[Block]) {
        let mut row = Row {
            head,
            tile: tile_of(r),
            r_start: r,
            q_start: q,
            r_gap: 0,
            q_gap: 0,
            aligned: 0,
            first: self.size.len() as u32,
            blocks: 0,
            continues: false,
        };
        let (mut r_gap, mut q_gap) = (0, 0);
        for (n, block) in blocks.iter().enumerate() {
            let mut left = block.size;
            loop {
                let tile = tile_of(r);
                while row.tile < tile {
                    self.rows.push(row);
                    // Without blocks, unless it is the tile of this one.
                    row = Row {
                        tile: row.tile + 1,
                        r_start: r,
                        q_start: q,
                        r_gap,
                        q_gap,
                        aligned: 0,
                        first: self.size.len() as u32,
                        blocks: 0,
                        continues: false,
                        ..row
                    };
                }
                let piece = left.min((((u64::from(tile) + 1) << TILE_BITS) - u64::from(r)) as u32);
                self.size.push(piece as i32);
                row.blocks += 1;
                row.aligned += piece;
                left -= piece;
                r += piece;
                q += piece;
                if left == 0 {
                    break;
                }
                self.dr.push(0);
                self.dq.push(0);
                row.continues = true;
                (r_gap, q_gap) = (0, 0);
            }
            (r_gap, q_gap) = if n + 1 < blocks.len() {
                (block.gap_reference, block.gap_query)
            } else {
                (0, 0)
            };
            self.dr.push(r_gap as i32);
            self.dq.push(q_gap as i32);
            r += r_gap;
            q += q_gap;
        }
        self.rows.push(row);
    }

    /// The number of a name in this part.
    fn number(&mut self, name: &[u8]) -> u32 {
        // Chains next to each other mostly have the same.
        if let Some(head) = self.heads.last() {
            for number in [head.r_name, head.q_name] {
                if self.names[number as usize] == name {
                    return number;
                }
            }
        }
        if let Some(&number) = self.numbers.get(name) {
            return number;
        }
        let number = self.names.len() as u32;
        self.names.push(name.to_vec());
        self.numbers.insert(name.to_vec(), number);
        number
    }
}

/// Where a row is, in the order of the table.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
struct Key {
    /// Place of the reference name among all names.
    name: u32,
    tile: u32,
    r_start: u32,
    chain: u32,
    part: u32,
    row: u32,
}

/// Collects the chains of one species and writes them as a table.
#[derive(Default)]
pub struct Writer {
    parts: Vec<Part>,
    layer: Layer,
    net_comments: Vec<String>,
}

impl Writer {
    /// For a table of this layer. That of the net takes the parts of chains in the
    /// order of the net, each with its [`NetInfo`].
    pub fn new(layer: Layer) -> Self {
        Writer {
            parts: Vec::new(),
            layer,
            net_comments: Vec::new(),
        }
    }

    /// The comment lines of the net, for a table of the net layer. Each begins with
    /// `#`, and none has a newline.
    pub fn net_comments(&mut self, lines: Vec<String>) {
        self.net_comments = lines;
    }

    /// Adds the next chains of the file.
    pub fn add(&mut self, part: Part) {
        self.parts.push(part);
    }

    /// Writes all chains to `path` and returns the numbers of chains and rows.
    ///
    /// The file gets its name when it is complete, so no reader ever sees a part
    /// of it, and one that was there before stays whole until then.
    pub fn finish(self, path: &Path) -> Result<(u64, u64), ChainError> {
        // Several programs, or threads of one, can write the same table at once.
        static WRITTEN: AtomicU32 = AtomicU32::new(0);
        let number = WRITTEN.fetch_add(1, Ordering::Relaxed);
        let mut part_path = path.as_os_str().to_owned();
        part_path.push(format!(".part-{}-{number}", std::process::id()));
        let part_path = Path::new(&part_path);
        let file = File::create_new(part_path).map_err(|error| table_error(path, error))?;
        let done = self.write(file, path).and_then(|counts| {
            seal(part_path).map_err(|error| table_error(path, error))?;
            std::fs::rename(part_path, path)?;
            Ok(counts)
        });
        if done.is_err() {
            let _ = std::fs::remove_file(part_path);
        }
        done
    }

    fn write(&self, file: File, path: &Path) -> Result<(u64, u64), ChainError> {
        let error = at(path);
        // All names in order, and the place of those of every part among them.
        let mut names: Vec<&[u8]> = self
            .parts
            .iter()
            .flat_map(|part| part.names.iter().map(Vec::as_slice))
            .collect();
        names.par_sort_unstable();
        names.dedup();
        if let Some(name) = names.iter().find(|name| std::str::from_utf8(name).is_err()) {
            let name = String::from_utf8_lossy(name);
            return Err(table_error(path, format!("the name {name:?} is no UTF-8")));
        }
        let places: Vec<Vec<u32>> = self
            .parts
            .par_iter()
            .map(|part| {
                let place = |name: &Vec<u8>| names.binary_search(&name.as_slice());
                let names = part.names.iter();
                names
                    .map(|name| place(name).expect("all are there") as u32)
                    .collect()
            })
            .collect();

        let mut comments = String::new();
        let mut firsts = Vec::with_capacity(self.parts.len());
        let mut chains = 0usize;
        for part in &self.parts {
            for (before, line) in &part.comments {
                let Ok(line) = std::str::from_utf8(line) else {
                    return Err(table_error(path, "a comment line is no UTF-8"));
                };
                let _ = writeln!(comments, "{}\t{line}", chains + before);
            }
            firsts.push(chains as u32);
            chains += part.heads.len();
        }
        if chains > u32::MAX as usize {
            return Err(table_error(path, "too many chains for one table"));
        }

        if self.layer == Layer::Net {
            self.check_net(&names, &places)
                .map_err(|reason| table_error(path, reason))?;
        }

        let mut keys: Vec<Key> = (0..self.parts.len())
            .into_par_iter()
            .flat_map_iter(|n| {
                let (part, places, first) = (&self.parts[n], &places[n], firsts[n]);
                part.rows.iter().enumerate().map(move |(row, at)| Key {
                    name: places[part.heads[at.head as usize].r_name as usize],
                    tile: at.tile,
                    r_start: at.r_start,
                    chain: first + at.head,
                    part: n as u32,
                    row: row as u32,
                })
            })
            .collect();
        keys.par_sort_unstable();

        let schema = schema(self.layer).map_err(&error)?;
        let properties = properties().map_err(&error)?;
        let mut writer =
            SerializedFileWriter::new(file, schema, properties.clone()).map_err(&error)?;
        writer.append_key_value_metadata(KeyValue::new(VERSION_KEY.into(), VERSION.to_owned()));
        if self.layer != Layer::Chains {
            let layer = self.layer.to_string();
            writer.append_key_value_metadata(KeyValue::new(LAYER_KEY.into(), layer));
            if !self.net_comments.is_empty() {
                let lines = self.net_comments.join("\n");
                writer.append_key_value_metadata(KeyValue::new(NET_COMMENTS_KEY.into(), lines));
            }
        }
        let mut sums = format!("{:08x}", crc32fast::hash(comments.as_bytes()));
        if !comments.is_empty() {
            writer.append_key_value_metadata(KeyValue::new(COMMENTS_KEY.into(), comments));
        }
        let columns = writer.schema_descr().clone();
        let columns = SchemaDescPtr::new(columns);
        let groups = self.groups(&keys);
        for some in groups.chunks(2 * rayon::current_num_threads()) {
            let encoded: Result<Vec<_>, ChainError> = some
                .par_iter()
                .map(|group| self.encode(&keys[group.clone()], &names, &columns, &properties, path))
                .collect();
            for group in encoded? {
                let mut out = writer.next_row_group().map_err(&error)?;
                for (bytes, close) in group {
                    let _ = write!(sums, "{:08x}", crc32fast::hash(&bytes));
                    out.append_column(&bytes, close).map_err(&error)?;
                }
                out.close().map_err(&error)?;
            }
        }
        writer.append_key_value_metadata(KeyValue::new(SUMS_KEY.into(), sums));
        writer.append_key_value_metadata(KeyValue::new(FOOTER_KEY.into(), "0".repeat(8)));
        writer.close().map_err(&error)?;
        Ok((chains as u64, keys.len() as u64))
    }

    /// Whether every chain has what the net says of it, and no two of them share a
    /// base of the reference. `places` are those of the names of each part in `names`.
    fn check_net(&self, names: &[&[u8]], places: &[Vec<u32>]) -> Result<(), String> {
        let is_comment = |line: &String| line.starts_with('#') && !line.contains('\n');
        if !self.net_comments.iter().all(is_comment) {
            return Err("a comment of the net is not a line that starts with #".to_owned());
        }
        let mut spans = Vec::new();
        for (part, places) in self.parts.iter().zip(places) {
            if part.net.len() != part.heads.len() {
                return Err(format!(
                    "there is net information for {} chains, not for {}",
                    part.net.len(),
                    part.heads.len()
                ));
            }
            spans.extend(part.heads.iter().map(|head| {
                let name = places[head.r_name as usize];
                (name, head.r_start, head.r_end, head.id)
            }));
        }
        spans.par_sort_unstable();
        let overlap = spans
            .windows(2)
            .find(|two| two[0].0 == two[1].0 && two[1].1 < two[0].2);
        overlap.map_or(Ok(()), |two| {
            let part = |(_, start, end, id): (u32, u32, u32, u64)| {
                format!("{}-{end} of chain {id}", u64::from(start) + 1)
            };
            Err(format!(
                "{}:{} and {} overlap. The net layer takes the parts of chains that a net \
                 uses, and cuts them where another chain fills a gap: \
                 `netools subset --split-on-insert`",
                String::from_utf8_lossy(names[two[0].0 as usize]),
                part(two[0]),
                part(two[1])
            ))
        })
    }

    /// Divides the rows into groups.
    fn groups(&self, keys: &[Key]) -> Vec<Range<usize>> {
        let mut groups = Vec::new();
        let (mut first, mut blocks, mut tiles) = (0, 0, 0);
        for (n, key) in keys.iter().enumerate() {
            let these = self.parts[key.part as usize].rows[key.row as usize].blocks as usize;
            let next = n > 0 && (keys[n - 1].name, keys[n - 1].tile) != (key.name, key.tile);
            tiles += usize::from(next);
            if n - first == GROUP_ROWS
                || n > first && blocks + these > GROUP_BLOCKS
                || tiles == GROUP_TILES
            {
                groups.push(first..n);
                (first, blocks, tiles) = (n, 0, 0);
            }
            blocks += these;
        }
        if first < keys.len() {
            groups.push(first..keys.len());
        }
        groups
    }

    /// The columns of one group of rows, encoded.
    fn encode(
        &self,
        keys: &[Key],
        names: &[&[u8]],
        columns: &SchemaDescPtr,
        properties: &WriterPropertiesPtr,
        path: &Path,
    ) -> Result<Vec<(Bytes, ColumnCloseResult)>, ChainError> {
        let rows: Vec<(&Part, &Row, &Head)> = keys
            .iter()
            .map(|key| {
                let part = &self.parts[key.part as usize];
                let row = &part.rows[key.row as usize];
                (part, row, &part.heads[row.head as usize])
            })
            .collect();
        let mut encoder = Encoder {
            columns,
            properties,
            done: Vec::with_capacity(columns.num_columns()),
        };
        let long = |value: &dyn Fn(&Row, &Head) -> u32| -> Vec<i64> {
            rows.iter()
                .map(|(_, row, head)| i64::from(value(row, head)))
                .collect()
        };
        // Names and strands: a value is one of few, so equal ones share memory.
        let text = |of: &dyn Fn(&Part, &Head) -> ByteArray| -> Vec<ByteArray> {
            rows.iter().map(|(part, _, head)| of(part, head)).collect()
        };
        let strand = |strand| match strand {
            Strand::Plus => ByteArray::from(Bytes::from_static(b"+")),
            Strand::Minus => ByteArray::from(Bytes::from_static(b"-")),
        };
        let mut shared: HashMap<*const u8, ByteArray> = HashMap::new();
        let mut name = |name: &[u8]| {
            let of = || ByteArray::from(name.to_vec());
            shared.entry(name.as_ptr()).or_insert_with(of).clone()
        };
        let q_names: Vec<ByteArray> = rows
            .iter()
            .map(|(part, _, head)| name(&part.names[head.q_name as usize]))
            .collect();
        let r_names: Vec<ByteArray> = keys
            .iter()
            .map(|key| name(names[key.name as usize]))
            .collect();

        let chain: Vec<i64> = keys.iter().map(|key| i64::from(key.chain)).collect();
        let tile: Vec<i32> = keys.iter().map(|key| key.tile as i32).collect();
        let aligned: Vec<i32> = rows.iter().map(|(_, row, _)| row.aligned as i32).collect();
        let continues: Vec<bool> = rows.iter().map(|(_, row, _)| row.continues).collect();
        let id: Vec<i64> = rows.iter().map(|(.., head)| head.id as i64).collect();
        let score: Vec<i64> = rows.iter().map(|(.., head)| head.score).collect();

        let mut encode = || {
            encoder.flat::<ByteArrayType>(&r_names)?;
            encoder.flat::<Int32Type>(&tile)?;
            encoder.flat::<Int64Type>(&chain)?;
            encoder.flat::<Int64Type>(&long(&|row, _| row.r_start))?;
            encoder.flat::<Int64Type>(&long(&|row, _| row.q_start))?;
            encoder.flat::<Int64Type>(&long(&|row, _| row.r_gap))?;
            encoder.flat::<Int64Type>(&long(&|row, _| row.q_gap))?;
            encoder.flat::<Int32Type>(&aligned)?;
            encoder.flat::<BoolType>(&continues)?;
            encoder.flat::<Int64Type>(&id)?;
            encoder.flat::<Int64Type>(&score)?;
            encoder.flat::<Int64Type>(&long(&|_, head| head.r_size))?;
            encoder.flat::<ByteArrayType>(&text(&|_, head| strand(head.r_strand)))?;
            encoder.flat::<Int64Type>(&long(&|_, head| head.r_start))?;
            encoder.flat::<Int64Type>(&long(&|_, head| head.r_end))?;
            encoder.flat::<ByteArrayType>(&q_names)?;
            encoder.flat::<Int64Type>(&long(&|_, head| head.q_size))?;
            encoder.flat::<ByteArrayType>(&text(&|_, head| strand(head.q_strand)))?;
            encoder.flat::<Int64Type>(&long(&|_, head| head.q_start))?;
            encoder.flat::<Int64Type>(&long(&|_, head| head.q_end))?;

            // An empty list is one entry of level 0, without a value.
            let (mut defined, mut repeated) = (Vec::new(), Vec::new());
            for (_, row, _) in &rows {
                defined.push(i16::from(row.blocks > 0));
                repeated.push(0);
                for _ in 1..row.blocks {
                    defined.push(1);
                    repeated.push(1);
                }
            }
            let lists: [fn(&Part) -> &Vec<i32>; 3] =
                [|part| &part.size, |part| &part.dr, |part| &part.dq];
            let mut values = Vec::with_capacity(defined.len());
            for list in lists {
                values.clear();
                for (part, row, _) in &rows {
                    let first = row.first as usize;
                    values.extend_from_slice(&list(part)[first..first + row.blocks as usize]);
                }
                encoder.column::<Int32Type>(&values, Some(&defined), Some(&repeated))?;
            }
            if self.layer == Layer::Net {
                let infos = rows
                    .iter()
                    .map(|(part, row, _)| part.net[row.head as usize]);
                let infos: Vec<NetInfo> = infos.collect();
                let number = |of: fn(&NetInfo) -> i32| infos.iter().map(of).collect::<Vec<_>>();
                encoder.flat::<Int32Type>(&number(|info| i32::from(info.net_level)))?;
                encoder.flat::<Int32Type>(&number(|info| info.syn_class as i32))?;
                let known = infos.iter().map(|info| i16::from(info.is_rbest.is_some()));
                let known: Vec<i16> = known.collect();
                let rbest: Vec<bool> = infos.iter().filter_map(|info| info.is_rbest).collect();
                encoder.column::<BoolType>(&rbest, Some(&known), None)?;
                let scores: Vec<i64> = infos.iter().map(|info| info.fill_score).collect();
                encoder.flat::<Int64Type>(&scores)?;
            }
            Ok(())
        };
        encode().map_err(at(path))?;
        Ok(encoder.done)
    }
}

/// Puts the checksum of the footer into the place that was kept for it.
fn seal(path: &Path) -> std::io::Result<()> {
    let mut file = OpenOptions::new().read(true).write(true).open(path)?;
    // The file ends with the footer, its length and the letters `PAR1`.
    let end = file.seek(SeekFrom::End(-8))?;
    let mut length = [0; 4];
    file.read_exact(&mut length)?;
    let length = u32::from_le_bytes(length);
    let start = file.seek(SeekFrom::Start(end - u64::from(length)))?;
    let mut footer = vec![0; length as usize];
    file.read_exact(&mut footer)?;
    let (at, sum) = footer_sum(&footer)
        .ok_or_else(|| std::io::Error::other("no place for the checksum of the footer"))?;
    file.seek(SeekFrom::Start(start + at as u64))?;
    file.write_all(sum.as_bytes())
}

/// Encodes one column after the other.
struct Encoder<'a> {
    columns: &'a SchemaDescPtr,
    properties: &'a WriterPropertiesPtr,
    done: Vec<(Bytes, ColumnCloseResult)>,
}

impl Encoder<'_> {
    fn flat<T: DataType>(&mut self, values: &[T::T]) -> parquet::errors::Result<()> {
        self.column::<T>(values, None, None)
    }

    fn column<T: DataType>(
        &mut self,
        values: &[T::T],
        defined: Option<&[i16]>,
        repeated: Option<&[i16]>,
    ) -> parquet::errors::Result<()> {
        let mut sink = TrackedWrite::new(Vec::new());
        let mut writer = ColumnWriterImpl::<T>::new(
            self.columns.column(self.done.len()),
            self.properties.clone(),
            Box::new(SerializedPageWriter::new(&mut sink)),
        );
        writer.write_batch(values, defined, repeated)?;
        let close = writer.close()?;
        self.done.push((sink.into_inner()?.into(), close));
        Ok(())
    }
}

/// How the columns are encoded.
///
/// Numbers are split into their first, second, ... bytes before zstd: the high
/// bytes are nearly all zero, and this is smaller than a dictionary and faster.
fn properties() -> parquet::errors::Result<WriterPropertiesPtr> {
    let mut properties = WriterProperties::builder()
        .set_compression(Compression::ZSTD(ZstdLevel::try_new(3)?))
        .set_created_by(format!("chaintools {}", env!("CARGO_PKG_VERSION")))
        .set_statistics_enabled(EnabledStatistics::Chunk)
        .set_statistics_truncate_length(None)
        .set_offset_index_disabled(true)
        .set_max_row_group_row_count(None)
        .set_dictionary_enabled(false)
        .set_encoding(Encoding::BYTE_STREAM_SPLIT)
        .set_column_encoding("continues".into(), Encoding::PLAIN)
        .set_column_encoding("is_rbest".into(), Encoding::PLAIN);
    for name in ["tile", "r_start"] {
        properties = properties.set_column_encoding(name.into(), Encoding::DELTA_BINARY_PACKED);
    }
    for name in [
        "r_name",
        "r_strand",
        "q_name",
        "q_strand",
        "net_level",
        "syn_class",
    ] {
        properties = properties
            .set_column_encoding(name.into(), Encoding::PLAIN)
            .set_column_dictionary_enabled(name.into(), true);
    }
    for name in ["size", "dr", "dq"] {
        let path = [name, "list", "element"].map(str::to_owned).to_vec();
        properties = properties
            .set_column_statistics_enabled(ColumnPath::new(path), EnabledStatistics::None);
    }
    Ok(Arc::new(properties.build()))
}
