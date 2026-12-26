// Copyright (c) 2026 Alejandro Gonzales-Irribarren <alejandrxgzi@gmail.com>
// Distributed under the terms of the Apache License, Version 2.0.

//! What a question needs of the footer of a table.
//!
//! The Parquet library reads all that a footer says of each column of each group of
//! rows. That is five times the size of the footer in memory, 1 GB for the tables of
//! 500 species, and most of the time that a question about one place takes. This reads
//! only where the columns are and which places are in a group, a tenth of the footer.
//!
//! A footer is written in the compact protocol of Thrift:
//! <https://github.com/apache/thrift/blob/master/doc/specs/thrift-compact-protocol.md>.
//! The numbers of the fields are in
//! <https://github.com/apache/parquet-format/blob/master/src/main/thrift/parquet.thrift>.

use std::sync::LazyLock;

use parquet::basic::{Compression, ZstdLevel};
use parquet::file::metadata::ColumnChunkMetaData;
use parquet::schema::types::SchemaDescriptor;

use super::{Column, Layer, schema};

/// The columns of the net layer. The first of them are those of the chains.
static COLUMNS: LazyLock<SchemaDescriptor> = LazyLock::new(|| {
    SchemaDescriptor::new(schema(Layer::Net).expect("the schema of this program can be read"))
});

/// The number of zstd among the ways to compress a column.
const ZSTD: i64 = 6;

/// The places of the columns, and what tells which rows are in a group.
#[derive(Debug, PartialEq)]
pub(super) struct Footer {
    pub rows: usize,
    /// Keys and values of the file.
    keys: Vec<(String, String)>,
    pub groups: Vec<GroupOf>,
    /// The number of columns of each group.
    pub columns: usize,
    /// The length of each column of each group.
    lengths: Vec<u32>,
    /// Names of sequences, each once for all groups in a row that have it.
    names: Vec<Box<[u8]>>,
}

#[derive(Debug, PartialEq)]
pub(super) struct GroupOf {
    pub rows: u32,
    /// Where its first column begins. The others follow one behind the other.
    start: u64,
    /// The first and the last sequence of the reference, as numbers of `names`.
    names: Option<(u32, u32)>,
    /// The lowest and the highest tile.
    pub tiles: Option<(i32, i32)>,
    /// The size of the smallest and of the largest sequence.
    pub sizes: Option<(i64, i64)>,
}

impl Footer {
    /// Reads the footer of a table whose columns end before `end`. `None` if it is not
    /// as [`Writer`](super::Writer) makes it.
    pub fn read(footer: &[u8], end: u64) -> Option<Self> {
        let mut this = Footer {
            rows: 0,
            keys: Vec::new(),
            groups: Vec::new(),
            columns: 0,
            lengths: Vec::new(),
            names: Vec::new(),
        };
        let mut rows = None;
        Thrift(footer).fields(|thrift, id| {
            match id {
                3 => rows = usize::try_from(thrift.number()?).ok(),
                4 => (0..thrift.list()?.0).try_for_each(|_| this.group(thrift, end))?,
                5 => {
                    for _ in 0..thrift.list()?.0 {
                        this.keys.push(key(thrift)?);
                    }
                }
                _ => return Some(false),
            }
            Some(true)
        })?;
        this.rows = rows?;
        this.lengths.shrink_to_fit();
        let sum: usize = this.groups.iter().map(|group| group.rows as usize).sum();
        (sum == this.rows).then_some(this)
    }

    fn group(&mut self, thrift: &mut Thrift, end: u64) -> Option<()> {
        let first = self.lengths.len();
        let mut group = GroupOf {
            rows: 0,
            start: 0,
            names: None,
            tiles: None,
            sizes: None,
        };
        let (mut rows, mut fewest, mut next) = (None, i64::MAX, 0);
        thrift.fields(|thrift, id| {
            match id {
                1 => {
                    for n in 0..thrift.list()?.0 {
                        let column = ColumnOf::read(thrift)?;
                        if n == 0 {
                            (group.start, next) = (column.start, column.start);
                        }
                        let is_known = n < COLUMNS.num_columns()
                            && column.kind == COLUMNS.column(n).physical_type() as i64;
                        if !is_known || column.start != next {
                            return None;
                        }
                        next = next.checked_add(column.length.into())?;
                        fewest = fewest.min(column.values);
                        self.lengths.push(column.length);
                        self.look_at(&mut group, n, &column);
                    }
                }
                3 => rows = Some(thrift.number()?),
                _ => return Some(false),
            }
            Some(true)
        })?;
        group.rows = rows.filter(|rows| *rows <= fewest)?.try_into().ok()?;
        let columns = self.lengths.len() - first;
        if self.groups.is_empty() {
            self.columns = columns;
        }
        self.groups.push(group);
        (next <= end && columns > 0 && columns == self.columns).then_some(())
    }

    /// Keeps the least and the greatest value of the columns that tell where rows are.
    fn look_at(&mut self, group: &mut GroupOf, number: usize, column: &ColumnOf) {
        let (Some(least), Some(most)) = (column.least, column.most) else {
            return;
        };
        if number == Column::RName as usize {
            let mut number = |name: &[u8]| {
                if self.names.last().is_none_or(|last| **last != *name) {
                    self.names.push(name.into());
                }
                self.names.len() as u32 - 1
            };
            group.names = Some((number(least), number(most)));
        } else if number == Column::Tile as usize {
            let number = |bytes: &[u8]| bytes.try_into().ok().map(i32::from_le_bytes);
            group.tiles = number(least).zip(number(most));
        } else if number == Column::RSize as usize {
            let number = |bytes: &[u8]| bytes.try_into().ok().map(i64::from_le_bytes);
            group.sizes = number(least).zip(number(most));
        }
    }

    /// The value of a key of the file.
    pub fn value(&self, key: &str) -> Option<&str> {
        let mut keys = self.keys.iter();
        keys.find(|(this, _)| this == key)
            .map(|(_, value)| value.as_str())
    }

    /// The same, which is not needed here any longer.
    pub fn take(&mut self, key: &str) -> Option<String> {
        let number = self.keys.iter().position(|(this, _)| this == key)?;
        Some(self.keys.swap_remove(number).1)
    }

    /// The first and the last name of the sequences in the group with this number.
    pub fn names(&self, group: usize) -> Option<(&[u8], &[u8])> {
        let (first, last) = self.groups[group].names?;
        Some((&self.names[first as usize], &self.names[last as usize]))
    }

    /// Where a column of a group begins in the file, and its length.
    pub fn place(&self, group: usize, column: usize) -> (u64, usize) {
        let lengths = &self.lengths[group * self.columns..][..=column];
        let before: u64 = lengths[..column].iter().map(|&n| u64::from(n)).sum();
        let start = self.groups[group].start + before;
        (start, lengths[column] as usize)
    }

    /// What the Parquet library needs to read a column of a group.
    pub fn column(
        &self,
        group: usize,
        column: usize,
    ) -> parquet::errors::Result<ColumnChunkMetaData> {
        let (start, length) = self.place(group, column);
        ColumnChunkMetaData::builder(COLUMNS.column(column))
            .set_compression(Compression::ZSTD(ZstdLevel::default()))
            .set_data_page_offset(start as i64)
            .set_total_compressed_size(length as i64)
            .set_num_values(self.groups[group].rows.into())
            .build()
    }
}

/// What a footer says of one column of a group.
struct ColumnOf<'a> {
    /// The number of its type.
    kind: i64,
    start: u64,
    length: u32,
    values: i64,
    least: Option<&'a [u8]>,
    most: Option<&'a [u8]>,
}

impl<'a> ColumnOf<'a> {
    fn read(thrift: &mut Thrift<'a>) -> Option<Self> {
        let (mut kind, mut codec, mut values, mut length) = (None, None, None, None);
        let (mut data, mut dictionary) = (None, None);
        let (mut least, mut most) = (None, None);
        thrift.fields(|thrift, id| {
            if id != 3 {
                return Some(false);
            }
            thrift.fields(|thrift, id| {
                let number = match id {
                    1 => &mut kind,
                    4 => &mut codec,
                    5 => &mut values,
                    7 => &mut length,
                    9 => &mut data,
                    11 => &mut dictionary,
                    12 => {
                        thrift.fields(|thrift, id| {
                            let value = match id {
                                5 => &mut most,
                                6 => &mut least,
                                _ => return Some(false),
                            };
                            *value = Some(thrift.bytes()?);
                            Some(true)
                        })?;
                        return Some(true);
                    }
                    _ => return Some(false),
                };
                *number = Some(thrift.number()?);
                Some(true)
            })?;
            Some(true)
        })?;
        (codec? == ZSTD).then_some(ColumnOf {
            kind: kind?,
            start: dictionary.or(data)?.try_into().ok()?,
            length: length?.try_into().ok()?,
            values: values?,
            least,
            most,
        })
    }
}

/// A key of the file with its value.
fn key(thrift: &mut Thrift) -> Option<(String, String)> {
    let mut pair = (String::new(), String::new());
    thrift.fields(|thrift, id| {
        let text = match id {
            1 => &mut pair.0,
            2 => &mut pair.1,
            _ => return Some(false),
        };
        *text = str::from_utf8(thrift.bytes()?).ok()?.to_owned();
        Some(true)
    })?;
    Some(pair)
}

/// The bytes that are still to be read. All functions give `None` where they end.
struct Thrift<'a>(&'a [u8]);

/// The types of values that are left out. Those of the two truths are a value as well.
const TRUE: u8 = 1;
const FALSE: u8 = 2;
const STRUCT: u8 = 12;

impl<'a> Thrift<'a> {
    fn take(&mut self, count: usize) -> Option<&'a [u8]> {
        let (taken, rest) = self.0.split_at_checked(count)?;
        self.0 = rest;
        Some(taken)
    }

    #[inline]
    fn byte(&mut self) -> Option<u8> {
        let (first, rest) = self.0.split_first()?;
        self.0 = rest;
        Some(*first)
    }

    /// Seven bits in each byte, the lowest first. All but the last have the highest bit.
    #[inline]
    fn unsigned(&mut self) -> Option<u64> {
        let mut number = 0;
        for shift in (0..64).step_by(7) {
            let byte = self.byte()?;
            number |= u64::from(byte & 0x7f) << shift;
            if byte < 0x80 {
                return Some(number);
            }
        }
        None
    }

    /// A number whose sign is in its lowest bit.
    #[inline]
    fn number(&mut self) -> Option<i64> {
        let number = self.unsigned()?;
        Some((number >> 1) as i64 ^ -((number & 1) as i64))
    }

    fn bytes(&mut self) -> Option<&'a [u8]> {
        let length = usize::try_from(self.unsigned()?).ok()?;
        self.take(length)
    }

    /// The number of entries of a list and their type.
    fn list(&mut self) -> Option<(usize, u8)> {
        let head = self.byte()?;
        let count = match head >> 4 {
            15 => usize::try_from(self.unsigned()?).ok()?,
            count => count.into(),
        };
        Some((count, head & 15))
    }

    /// Calls `each` with the number of every field of a structure. It reads the field,
    /// or gives `false` to have it left out.
    #[inline]
    fn fields(&mut self, mut each: impl FnMut(&mut Self, i64) -> Option<bool>) -> Option<()> {
        let mut id = 0i64;
        loop {
            let head = self.byte()?;
            if head == 0 {
                return Some(());
            }
            id = match head >> 4 {
                0 => self.number()?,
                more => id.checked_add(more.into())?,
            };
            if !each(self, id)? {
                self.leave_out(head & 15, 0)?;
            }
        }
    }

    fn leave_out(&mut self, kind: u8, depth: u32) -> Option<()> {
        // There are not so many structures in each other.
        if depth > 16 {
            return None;
        }
        match kind {
            TRUE | FALSE => {}
            3 => drop(self.byte()?),
            4..=6 => drop(self.unsigned()?),
            7 => drop(self.take(8)?),
            8 => drop(self.bytes()?),
            9 | 10 => {
                let (count, kind) = self.list()?;
                for _ in 0..count {
                    match kind {
                        TRUE | FALSE => drop(self.byte()?),
                        kind => self.leave_out(kind, depth + 1)?,
                    }
                }
            }
            STRUCT => loop {
                let head = self.byte()?;
                if head == 0 {
                    break;
                }
                if head >> 4 == 0 {
                    self.unsigned()?;
                }
                self.leave_out(head & 15, depth + 1)?;
            },
            _ => return None,
        }
        Some(())
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashSet;

    use parquet::file::metadata::ParquetMetaDataReader;
    use parquet::file::statistics::Statistics;

    use super::*;
    use crate::StreamingReader;
    use crate::table::read::read_footer;
    use crate::table::{NetInfo, Part, Place, Places, SynClass, TILE_BITS, Table, Writer};

    /// The same as the library reads in the footer, and no group is left out that has
    /// rows of a place.
    #[test]
    fn a_footer_says_what_the_library_reads_in_it() {
        // Of each sequence its first tile, the number of tiles, and of chains in each:
        // so many that sequences are in several groups, that groups have several
        // sequences, and that a tile fills more than a group. One name begins with the
        // last name of the group before it.
        let long = format!("chr3_{}", "random".repeat(40));
        let sequences = [
            ("chr1", 0, 300, 1),
            ("chr1_alt", 7, 2, 1),
            ("chr1_b", 100, 180, 1),
            (long.as_str(), 5, 131, 1),
            ("chr4", 3, 1, 33_000),
            ("chr5", 0, 6, 1),
        ];
        let (mut text, mut id, mut places) = (String::new(), 0, Vec::new());
        for (name, first, tiles, chains) in sequences {
            let size = (first + tiles) << TILE_BITS;
            for tile in first..first + tiles {
                let border = tile << TILE_BITS;
                places.push(Place {
                    name: name.into(),
                    start: border,
                    end: border + 1,
                });
                for start in (0..chains).map(|n| border + 3 * n) {
                    let (end, q) = (start + 3, "q 900 - 7 10");
                    id += 1;
                    text += &format!("chain 9 {name} {size} + {start} {end} {q} {id}\n3\n\n");
                }
            }
        }
        for layer in [Layer::Chains, Layer::Net] {
            let mut part = Part::default();
            part.comment(b"#one");
            let mut reader = StreamingReader::new(text.as_bytes());
            while let Some(header) = reader.next_header().unwrap() {
                let blocks = reader.read_blocks(header.offset).unwrap();
                part.chain(&header, &blocks).unwrap();
                if layer == Layer::Net {
                    part.net(NetInfo {
                        net_level: 1,
                        syn_class: SynClass::from_number(0).unwrap(),
                        is_rbest: None,
                        fill_score: 9,
                    });
                }
            }
            let mut writer = Writer::new(layer);
            writer.add(part);
            let name = format!("chaintools-footer-{}-{layer}.parquet", std::process::id());
            let path = std::env::temp_dir().join(name);
            writer.finish(&path).unwrap();
            let table = Table::open(&path).unwrap();
            std::fs::remove_file(&path).unwrap();
            table.verify().unwrap();

            // The end of the file is read once, or again for a longer footer.
            let length = table.file().metadata().unwrap().len();
            let (bytes, end) = read_footer(table.file(), length, length).unwrap();
            let size = bytes.len() as u64;
            assert_eq!(end + size + 8, length);
            for at_once in [8, 9, size, size + 7, size + 8, size + 9, 2 * length] {
                let again = read_footer(table.file(), length, at_once).unwrap();
                assert!(again == (bytes.clone(), end), "{at_once} bytes at once");
            }

            let footer = Footer::read(&bytes, end).unwrap();
            assert!(Footer::read(&bytes, end - 1).is_none());
            let library = ParquetMetaDataReader::decode_metadata(&bytes).unwrap();
            let file = library.file_metadata();
            assert_eq!((footer.rows as i64, file.num_rows()), (id, id));
            assert_eq!(footer.columns, file.schema_descr().num_columns());
            let groups = library.num_row_groups();
            assert_eq!((footer.groups.len(), groups), (7, 7));
            for pair in file.key_value_metadata().unwrap() {
                assert_eq!(footer.value(&pair.key), pair.value.as_deref());
            }
            assert_eq!(table.comments(), [(0, "#one")]);
            let mut compared = 0;
            for (n, group) in library.row_groups().iter().enumerate() {
                assert_eq!(i64::from(footer.groups[n].rows), group.num_rows());
                for (c, column) in group.columns().iter().enumerate() {
                    let (start, length) = footer.place(n, c);
                    assert_eq!((start, length as u64), column.byte_range());
                    match column.statistics() {
                        Some(Statistics::ByteArray(names)) if c == Column::RName as usize => {
                            let both = (names.min_opt().unwrap(), names.max_opt().unwrap());
                            let both = (both.0.data(), both.1.data());
                            assert_eq!(footer.names(n), Some(both));
                        }
                        Some(Statistics::Int32(tiles)) if c == Column::Tile as usize => {
                            let both = tiles.min_opt().zip(tiles.max_opt());
                            assert_eq!(footer.groups[n].tiles, both.map(|(a, b)| (*a, *b)));
                        }
                        Some(Statistics::Int64(sizes)) if c == Column::RSize as usize => {
                            let both = sizes.min_opt().zip(sizes.max_opt());
                            assert_eq!(footer.groups[n].sizes, both.map(|(a, b)| (*a, *b)));
                        }
                        _ => continue,
                    }
                    compared += 1;
                }
            }
            assert_eq!(compared, 3 * groups);

            // The tiles with rows in each group, and how many are looked for there.
            let (mut there, mut asked) = (0, 0);
            for group in table.groups() {
                let names = group.text(Column::RName, &group.all()).unwrap();
                let tiles = group.tiles(&group.all()).unwrap();
                let rows = names.iter().zip(tiles);
                let rows: HashSet<_> = rows.map(|(name, tile)| (name.data(), tile)).collect();
                for place in &places {
                    let tile = place.start >> TILE_BITS;
                    let may_be = Places::new([place]).may_be_in(&group);
                    assert_eq!(may_be, group.may_have(&place.name, &(tile..tile + 1)));
                    let is_there = rows.contains(&(place.name.as_slice(), tile as i32));
                    assert!(may_be || !is_there, "{place:?}");
                    there += u32::from(is_there);
                    asked += u32::from(may_be);
                }
            }
            // chr4 is in three groups. chr1_b and chr3 are in two each, which have other
            // sequences too, so that nothing tells which of them has a tile. The one more
            // is the last tile of a group with only chr1: the next can begin with it.
            assert_eq!((there, asked), (620 + 2, 622 + 180 + 131 + 1));
        }
    }
}
