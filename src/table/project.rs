// Copyright (c) 2026 Alejandro Gonzales-Irribarren <alejandrxgzi@gmail.com>
// Distributed under the terms of the Apache License, Version 2.0.

//! The net layer as a matrix: what each species has at each base of the reference.

use std::collections::HashMap;
use std::ops::Range;
use std::sync::{Arc, Mutex, OnceLock, PoisonError};

use parquet::data_type::ByteArray;
use rayon::prelude::*;

use super::{Column, Group, Layer, Lists, NetInfo, Place, Store, TILE_BITS, Table};
use super::{table_error, tile_of};
use crate::ChainError;
use crate::seq::genome::Genome;

/// The base lies in a gap of the fill, and the query has no bases in this gap: a
/// deletion in the query, or an insertion in the reference.
pub const DELETION: u8 = b'-';
/// The base lies in a gap of the fill in which the query has bases too. They are not
/// aligned with it, so nothing says that the base is missing in the query.
///
/// If other fills lie in the gap, the net layer has the parts of the upper fill before
/// and behind it, and all bases of the query between them count. They can also come from
/// a gap of the query alone, next to this one behind a block of 0 bases.
pub const UNALIGNED: u8 = b'=';
/// The base is in no fill of the net: the species may not have it, or it was not found.
/// A sequence that the table does not have is all like this, and what lies beyond the
/// end of a sequence; but both are errors if the reference has a row, see
/// [`Projector::with_reference`].
pub const ABSENT: u8 = b'.';

/// Which bytes of a [`ProjectedWindow`] lie next to each other.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum Layout {
    /// All positions of a species: byte `row * columns + column`.
    #[default]
    Rows,
    /// All species at a position: byte `column * rows + row`.
    Columns,
}

/// A matrix with a row for each species and a column for each base of the reference
/// in a window. It is filled by [`Projector::project_window`], and can be used again.
///
/// A byte is a base of the query, in lower case if it is soft-masked, on the strand
/// that is aligned with the plus strand of the reference; or [`DELETION`],
/// [`UNALIGNED`] or [`ABSENT`]. Bases of the query that the reference does not have
/// are not in it.
#[derive(Debug, Clone, Default)]
pub struct ProjectedWindow {
    pub layout: Layout,
    /// The number of species, with the reference if it has a row.
    pub rows: usize,
    /// The number of bases of the window.
    pub columns: usize,
    /// All bytes, without anything between the rows or columns.
    pub bytes: Vec<u8>,
    /// The rows, when the columns are made of them.
    turned: Vec<u8>,
}

impl ProjectedWindow {
    pub fn new(layout: Layout) -> Self {
        ProjectedWindow {
            layout,
            ..Self::default()
        }
    }

    /// The byte of a species at a position in the window.
    ///
    /// # Panics
    ///
    /// If there is no such row or column.
    #[inline]
    pub fn at(&self, row: usize, column: usize) -> u8 {
        assert!(row < self.rows && column < self.columns);
        self.bytes[match self.layout {
            Layout::Rows => row * self.columns + column,
            Layout::Columns => column * self.rows + row,
        }]
    }
}

/// Reads the net layers of some species as matrices, without files in between.
///
/// The rows are in the order in which the species were given. The threads of `rayon`
/// share the work on a window, and other threads can ask for windows at the same time.
/// Of each species the rows of the table that were used last are kept, some MB, so
/// small windows cost least if they are asked for in the order of the reference.
///
/// # Examples
///
/// ```no_run
/// use std::path::Path;
///
/// use chaintools::seq::genome::Genome;
/// use chaintools::table::{DELETION, Layer, Layout, Place, ProjectedWindow, Projector, Store};
///
/// let names = ["panTro6", "mm39", "canFam6"].map(str::to_owned);
/// let store = Store::open_layer(Path::new("store"), Layer::Net, Some(&names))?;
/// let open = |name: &String| Genome::open(format!("{name}.2bit"));
/// let genomes = names.iter().map(open).collect::<Result<Vec<_>, _>>()?;
/// let reference = Genome::open("hg38.2bit")?;
///
/// let tables = store.species.iter().map(|(_, table)| table);
/// let projector = Projector::new(tables.zip(&genomes))?.with_reference(&reference);
/// let mut window = ProjectedWindow::new(Layout::Columns);
/// for start in (0..64_000_000).step_by(1 << 17) {
///     let place = Place { name: b"chr20".to_vec(), start, end: start + (1 << 17) };
///     projector.project_window(&place, &mut window)?;
///     for column in window.bytes.chunks_exact(window.rows) {
///         let deleted = column[1..].iter().filter(|&&byte| byte == DELETION).count();
///         // ...
///     }
/// }
/// # Ok::<(), chaintools::ChainError>(())
/// ```
pub struct Projector<'a> {
    reference: Option<&'a Genome>,
    species: Vec<Species<'a>>,
}

struct Species<'a> {
    table: &'a Table,
    genome: &'a Genome,
    /// The sequences of the reference that were asked for.
    known: Mutex<HashMap<Vec<u8>, Arc<Sequence>>>,
    /// The rows that were used last. The next window is often in the same group.
    last: Mutex<Option<Arc<Rows>>>,
}

/// What is found out once about a sequence of the reference.
#[derive(Default)]
struct Sequence {
    /// Its size, and the chain that says so.
    size: Option<(u32, u64)>,
    /// The groups with rows of it, and the tiles of these rows.
    groups: Vec<(usize, Range<u32>)>,
    /// Sorted, and none overlaps another.
    gaps: Vec<Gap>,
}

/// Bases between two parts of the net layer that are in a gap of a fill. Other fills
/// lie in the same gap, therefore the net layer has no part that goes over it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Gap {
    start: u32,
    end: u32,
    state: u8,
}

/// A window is divided at the multiples of this, to be worked on by several threads.
/// Groups of rows go over as many bases, or fewer.
const PIECE: u32 = 128 << TILE_BITS;

/// Bases of the query between two blocks that are read along, since that costs less
/// than another look into the genome.
const NEAR: u32 = 256;

impl<'a> Projector<'a> {
    /// Takes the net layer and the genome of each species.
    pub fn new(
        species: impl IntoIterator<Item = (&'a Table, &'a Genome)>,
    ) -> Result<Self, ChainError> {
        let species = species.into_iter().map(|(table, genome)| {
            if table.layer() != Layer::Net {
                return Err(table_error(table.path(), "it is no net layer"));
            }
            Ok(Species {
                table,
                genome,
                known: Mutex::default(),
                last: Mutex::default(),
            })
        });
        Ok(Projector {
            reference: None,
            species: species.collect::<Result<_, _>>()?,
        })
    }

    /// Makes the reference itself the first row, before those of the species.
    ///
    /// A window has to lie in it then, and its sequences must have the sizes that they
    /// have in the tables: if not, it is another assembly, and that is an error.
    pub fn with_reference(mut self, genome: &'a Genome) -> Self {
        self.reference = Some(genome);
        self
    }

    /// Fills `window` with what the species have at a place of the reference. After an
    /// error nothing in it is of use.
    pub fn project_window(
        &self,
        place: &Place,
        window: &mut ProjectedWindow,
    ) -> Result<(), ChainError> {
        let first = usize::from(self.reference.is_some());
        window.rows = first + self.species.len();
        window.columns = place.end.saturating_sub(place.start) as usize;
        let rows = match window.layout {
            Layout::Rows => &mut window.bytes,
            Layout::Columns => &mut window.turned,
        };
        rows.resize(window.rows * window.columns, ABSENT);
        if rows.is_empty() {
            window.bytes.clear();
            return Ok(());
        }

        let mut pieces = Vec::new();
        for (row, mut bytes) in rows.chunks_exact_mut(window.columns).enumerate() {
            let mut start = place.start;
            while start < place.end {
                let border = (u64::from(start / PIECE) + 1) * u64::from(PIECE);
                let end = border.min(place.end.into()) as u32;
                let (piece, rest) = bytes.split_at_mut((end - start) as usize);
                pieces.push((row, start, piece));
                (bytes, start) = (rest, end);
            }
        }
        pieces.into_par_iter().try_for_each_init(
            Vec::new,
            |bases, (row, start, piece)| match row.checked_sub(first) {
                Some(species) => {
                    self.species[species].paint(self.reference, &place.name, start, piece, bases)
                }
                None => {
                    let genome = self.reference.expect("it has the first row");
                    genome.read(&place.name, start..start + piece.len() as u32, bases)?;
                    piece.copy_from_slice(bases);
                    Ok(())
                }
            },
        )?;
        if window.layout == Layout::Columns {
            window.bytes.resize(window.turned.len(), ABSENT);
            turn(&window.turned, window.columns, &mut window.bytes);
        }
        Ok(())
    }
}

/// Writes the columns of a matrix one after the other. `width` is the length of a row.
fn turn(rows: &[u8], width: usize, columns: &mut [u8]) {
    /// Columns that are written together, from a few cache lines of each row.
    const TOGETHER: usize = 256;
    let height = rows.len() / width;
    let parts = columns.par_chunks_mut(TOGETHER * height).enumerate();
    parts.for_each(|(n, part)| {
        let first = n * TOGETHER;
        for (row, bytes) in rows.chunks_exact(width).enumerate() {
            let bytes = &bytes[first..width.min(first + TOGETHER)];
            for (column, &byte) in part.chunks_exact_mut(height).zip(bytes) {
                column[row] = byte;
            }
        }
    });
}

impl Species<'_> {
    /// The rows of a group, read or as kept from the last window.
    fn rows(&self, group: usize) -> Result<Arc<Rows>, ChainError> {
        let last = self.last.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(rows) = last.as_ref().filter(|rows| rows.group == group) {
            return Ok(rows.clone());
        }
        drop(last);
        Ok(Arc::new(Rows::read(self.table, group)?))
    }

    /// Writes what the species has at the positions from `start` on into `out`.
    /// `bases` is a buffer.
    fn paint(
        &self,
        reference: Option<&Genome>,
        name: &[u8],
        start: u32,
        out: &mut [u8],
        bases: &mut Vec<u8>,
    ) -> Result<(), ChainError> {
        let end = start + out.len() as u32;
        let window = i64::from(start)..i64::from(end);
        let at = |position: i64| (position.clamp(window.start, window.end) - window.start) as usize;
        let tiles = tile_of(start)..tile_of(end - 1) + 1;
        out.fill(ABSENT);
        let mut spanned = 0;
        // Of the blocks of a row that are in the window: place in it, start on the
        // query, and size.
        let mut there: Vec<(usize, u32, u32)> = Vec::new();
        let sequence = self.sequence(name)?;
        if let (Some(genome), Some((size, id))) = (reference, sequence.size) {
            genome.expect_size(name, size, id)?;
        }
        for (number, of_group) in &sequence.groups {
            if of_group.start >= tiles.end || of_group.end <= tiles.start {
                continue;
            }
            let rows = self.rows(*number)?;
            let lists = rows.lists(self.table)?;
            for row in rows.of(name, &tiles) {
                // No two parts span the same base, and a row tells all of its tile.
                let border = i64::from(rows.tile[row]) << TILE_BITS;
                let from = at(rows.chain_r_start[row].max(border));
                let to = at(rows.chain_r_end[row].min(border + (1 << TILE_BITS)));
                if from >= to {
                    continue;
                }
                spanned += to - from;
                let out = &mut out[..to];
                let (mut r, mut q) = (rows.r_start[row], rows.q_start[row]);
                out[from..at(r).clamp(from, to)].fill(in_gap(rows.q_gap[row]));
                there.clear();
                for block in lists.row(row) {
                    if r >= window.end {
                        break;
                    }
                    let (size, dq) = (i64::from(block.size), i64::from(block.gap_query));
                    let (first, last) = (at(r), at(r + size));
                    if first < last {
                        let cut = (window.start - r).max(0);
                        there.push((first, (q + cut) as u32, (last - first) as u32));
                    }
                    r += size;
                    let next = r + i64::from(block.gap_reference);
                    out[at(r).min(to)..at(next).min(to)].fill(in_gap(dq));
                    (r, q) = (next, q + size + dq);
                }
                if there.is_empty() {
                    continue;
                }
                let name = rows.q_name[row].data();
                let (size, id) = (rows.q_size[row] as u32, rows.id[row] as u64);
                self.genome.expect_size(name, size, id)?;
                let reverse = rows.q_strand[row].data() == b"-";
                for run in there.chunk_by(|a, b| b.1 - (a.1 + a.2) <= NEAR) {
                    let ((_, first, _), (_, last, size)) = (run[0], run[run.len() - 1]);
                    self.genome
                        .read_stranded(name, first..last + size, reverse, bases)?;
                    for &(at, q, size) in run {
                        let from = &bases[(q - first) as usize..][..size as usize];
                        out[at..at + size as usize].copy_from_slice(from);
                    }
                }
            }
            *self.last.lock().unwrap_or_else(PoisonError::into_inner) = Some(rows);
        }
        if spanned < out.len() {
            let gaps = &sequence.gaps;
            let first = gaps.partition_point(|gap| gap.end <= start);
            for gap in gaps[first..].iter().take_while(|gap| gap.start < end) {
                out[at(gap.start.into())..at(gap.end.into())].fill(gap.state);
            }
        }
        Ok(())
    }

    /// Finds out where the rows of a sequence are, and the gaps that hold fills.
    fn sequence(&self, name: &[u8]) -> Result<Arc<Sequence>, ChainError> {
        // Who holds this never waits for another thread that needs it.
        let mut known = self.known.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(sequence) = known.get(name) {
            return Ok(sequence.clone());
        }
        let mut sequence = Sequence::default();
        let mut parts = Vec::new();
        for (number, group) in self.table.groups().enumerate() {
            if !group.may_have(name, &(0..u32::MAX)) {
                continue;
            }
            let rows = self.rows(number)?;
            let these = rows.of(name, &(0..u32::MAX));
            if these.is_empty() {
                continue;
            }
            if sequence.size.is_none() {
                let first = these.start..these.start + 1;
                let size = group.numbers(Column::RSize, std::slice::from_ref(&first))?;
                sequence.size = Some((size[0] as u32, rows.id[first.start] as u64));
            }
            let strands = group.text(Column::RStrand, std::slice::from_ref(&these))?;
            if strands.iter().any(|strand| strand.data() == b"-") {
                let reason = "a chain has its reference on -, which no net has";
                return Err(table_error(self.table.path(), reason));
            }
            let tiles = rows.tile[these.start] as u32..rows.tile[these.end - 1] as u32 + 1;
            sequence.groups.push((number, tiles));
            for row in these {
                // Each part has one row in the tile in which it begins.
                if tile_of(rows.chain_r_start[row] as u32) == rows.tile[row] as u32 {
                    parts.push(Span {
                        reference: (rows.chain_r_start[row] as u32, rows.chain_r_end[row] as u32),
                        query: (rows.chain_q_start[row] as u32, rows.chain_q_end[row] as u32),
                        level: rows.net[row].net_level,
                        fill: (rows.id[row], rows.net[row].fill_score),
                    });
                }
            }
        }
        sequence.gaps = gaps_with_fills(parts);
        let sequence = Arc::new(sequence);
        known.insert(name.to_vec(), sequence.clone());
        Ok(sequence)
    }
}

/// What is said of a base in a gap in which the query has so many bases.
fn in_gap(bases_of_query: i64) -> u8 {
    match bases_of_query {
        0 => DELETION,
        _ => UNALIGNED,
    }
}

fn group(table: &Table, number: usize) -> Group<'_> {
    table.groups().nth(number).expect("the table has it")
}

/// All rows of a group, as columns.
struct Rows {
    group: usize,
    /// One name if all rows have the same.
    r_name: Vec<ByteArray>,
    tile: Vec<i32>,
    r_start: Vec<i64>,
    q_start: Vec<i64>,
    q_gap: Vec<i64>,
    chain_r_start: Vec<i64>,
    chain_r_end: Vec<i64>,
    chain_q_start: Vec<i64>,
    chain_q_end: Vec<i64>,
    id: Vec<i64>,
    q_name: Vec<ByteArray>,
    q_size: Vec<i64>,
    q_strand: Vec<ByteArray>,
    net: Vec<NetInfo>,
    /// The blocks, read when they are needed.
    lists: OnceLock<Lists>,
}

impl Rows {
    fn read(table: &Table, of: usize) -> Result<Self, ChainError> {
        let group = group(table, of);
        let ahead = group.ahead(Column::RName, Column::ChainQEnd)?;
        let group = group.with(&ahead);
        let all = group.all();
        let number = |column| group.numbers(column, &all);
        Ok(Rows {
            group: of,
            r_name: match group.names() {
                Some((first, last)) if first == last => vec![first.to_vec().into()],
                _ => group.text(Column::RName, &all)?,
            },
            tile: group.tiles(&all)?,
            r_start: number(Column::RStart)?,
            q_start: number(Column::QStart)?,
            q_gap: number(Column::QGap)?,
            chain_r_start: number(Column::ChainRStart)?,
            chain_r_end: number(Column::ChainREnd)?,
            chain_q_start: number(Column::ChainQStart)?,
            chain_q_end: number(Column::ChainQEnd)?,
            id: number(Column::Id)?,
            q_name: group.text(Column::QName, &all)?,
            q_size: number(Column::QSize)?,
            q_strand: group.text(Column::QStrand, &all)?,
            net: group.net(&all)?,
            lists: OnceLock::new(),
        })
    }

    /// The blocks of the rows.
    fn lists(&self, table: &Table) -> Result<&Lists, ChainError> {
        if let Some(lists) = self.lists.get() {
            return Ok(lists);
        }
        let group = group(table, self.group);
        let lists = group.lists(&group.all())?;
        Ok(self.lists.get_or_init(|| lists))
    }

    /// The rows of some tiles of a sequence. Rows are sorted by name and tile.
    fn of(&self, name: &[u8], tiles: &Range<u32>) -> Range<usize> {
        let all = match self.r_name.as_slice() {
            [one] if one.data() == name => 0..self.tile.len(),
            [_] => 0..0,
            names => {
                names.partition_point(|other| other.data() < name)
                    ..names.partition_point(|other| other.data() <= name)
            }
        };
        let before = |end: u32| {
            let these = &self.tile[all.clone()];
            all.start + these.partition_point(|&tile| (tile as u32) < end)
        };
        before(tiles.start)..before(tiles.end)
    }
}

/// The span of a part of the net layer.
struct Span {
    reference: (u32, u32),
    query: (u32, u32),
    level: u16,
    /// Id of the chain and score of the fill.
    fill: (i64, i64),
}

/// Finds the gaps in which other fills lie. The net layer has two parts of the upper
/// fill, before the gap and behind it, and says nothing of the bases between them that
/// no inner fill spans.
///
/// Two parts are of the same fill if they are of the same chain, level and score, and
/// all that lies between them is of deeper levels: a chain that fills two places at
/// the same level has something of this or a higher level between them. If nothing at
/// all lies between them, a chain is missing, and it is not known which.
fn gaps_with_fills(mut parts: Vec<Span>) -> Vec<Gap> {
    /// These bases are in the lower fill, and no upper one says what they are.
    const NOT_KNOWN: u8 = 0;
    parts.sort_unstable_by_key(|part| part.reference);
    // Of the bases between each part and the next, what they are in.
    let mut states = vec![ABSENT; parts.len()];
    // The last part of each level behind which there was none of a higher one.
    let mut open: Vec<usize> = Vec::new();
    for (n, part) in parts.iter().enumerate() {
        let keep = open.partition_point(|&other| parts[other].level <= part.level);
        let held = open.len() > keep;
        open.truncate(keep);
        if let Some(before) = open.pop_if(|other| parts[*other].level == part.level) {
            let upper = &parts[before];
            let is_same = upper.fill == part.fill && upper.query.1 <= part.query.0;
            if is_same && !held {
                states[before] = NOT_KNOWN;
            } else if is_same {
                // What is in a gap of an inner fill has its state already.
                let between = states[before..n].iter_mut();
                let not_known = between.filter(|state| **state == ABSENT);
                let bases_of_query = i64::from(part.query.0 - upper.query.1);
                not_known.for_each(|state| *state = in_gap(bases_of_query));
            }
        }
        open.push(n);
    }
    let between = parts.windows(2).zip(states);
    between
        .map(|(two, state)| Gap {
            start: two[0].reference.1,
            end: two[1].reference.0,
            state,
        })
        .filter(|gap| ![ABSENT, NOT_KNOWN].contains(&gap.state) && gap.start < gap.end)
        .collect()
}

impl Store {
    /// What the species of a store of the net layer have at one place, with a genome
    /// for each of them in the same order. For more than one place make a
    /// [`Projector`], which keeps what it finds out about a sequence.
    pub fn project_window(
        &self,
        genomes: &[Genome],
        place: &Place,
        window: &mut ProjectedWindow,
    ) -> Result<(), ChainError> {
        if genomes.len() != self.species.len() {
            return Err(ChainError::Unsupported {
                msg: format!(
                    "{} genomes for {} species",
                    genomes.len(),
                    self.species.len()
                )
                .into(),
            });
        }
        let tables = self.species.iter().map(|(_, table)| table);
        Projector::new(tables.zip(genomes))?.project_window(place, window)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn nothing_is_said_of_a_gap_if_the_fill_in_it_is_missing() {
        let part = |reference, query, level, id| Span {
            reference,
            query,
            level,
            fill: (id, 500),
        };
        let upper = || {
            let before = part((0, 10), (0, 10), 1, 7);
            vec![before, part((90, 100), (40, 50), 1, 7)]
        };
        assert_eq!(gaps_with_fills(upper()), []);

        let mut parts = upper();
        parts.push(part((30, 60), (0, 30), 2, 8));
        let gap = |start, end| Gap {
            start,
            end,
            state: UNALIGNED,
        };
        assert_eq!(gaps_with_fills(parts), [gap(10, 30), gap(60, 90)]);

        // Nor if this gap is of a fill that lies in the gap of another.
        let mut parts = upper();
        parts.push(part((30, 40), (100, 110), 2, 8));
        parts.push(part((50, 60), (130, 140), 2, 8));
        assert_eq!(gaps_with_fills(parts), [gap(10, 30), gap(60, 90)]);
    }
}
