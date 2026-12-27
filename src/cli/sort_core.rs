// Copyright (c) 2026 Alejandro Gonzales-Irribarren <alejandrxgzi@gmail.com>
// Distributed under the terms of the Apache License, Version 2.0.

use std::cmp::Ordering;
use std::collections::{BinaryHeap, HashMap, HashSet};
use std::fs::{self, File, OpenOptions};
use std::io::{self, BufRead, BufWriter, Write};
use std::ops::Range;
use std::path::{Path, PathBuf};
use std::time::{SystemTime, UNIX_EPOCH};

use chaintools::io::writer::LineWriter;
use chaintools::{
    Block, OwnedChain, OwnedChainHeader, StreamItem, StreamingReader, write_chain_dense,
    write_chain_dense_with_id,
};
use rayon::prelude::ParallelSliceMut;

use super::CliError;
use super::batch::{for_chains, write_items};

pub(super) const OUTPUT_BUFFER_CAPACITY: usize = 1024 * 1024;
const MAX_OPEN_RUNS: usize = 128;

/// Sort criteria for chain ordering.
///
/// # Variants
///
/// * `Score` - Sort by chain score (descending), tie-breaks by ID
/// * `Id` - Sort by chain ID
/// * `Reference` - Sort by reference sequence name and coordinates
/// * `Query` - Sort by query sequence name and coordinates
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum SortCriterion {
    Score,
    Id,
    Reference,
    Query,
}

/// Container for sorted chain input data.
///
/// # Variants
///
/// * `InMemory` - All chains fit in memory
/// * `Runs` - Chains spilled to temporary files and need merge
pub(super) enum SortedInput {
    InMemory(Records),
    Runs(Vec<TempRun>),
}

/// Represents a temporary run file for external sorting.
///
/// When memory is insufficient, chains are spilled to temporary files
/// that are later merged. Implements automatic cleanup on drop.
///
/// # Fields
///
/// * `path` - Path to the temporary file
pub(super) struct TempRun {
    path: PathBuf,
}

impl TempRun {
    pub(super) fn create(
        dir: &Path,
        prefix: &str,
        next_temp_id: &mut u64,
    ) -> Result<(Self, File), CliError> {
        for _ in 0..1024 {
            let nonce = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap_or_default()
                .as_nanos();
            let path = dir.join(format!(
                ".chaintools-sort-{prefix}-{}-{nonce}-{}.tmp",
                std::process::id(),
                *next_temp_id
            ));
            *next_temp_id += 1;

            match OpenOptions::new().write(true).create_new(true).open(&path) {
                Ok(file) => return Ok((Self { path }, file)),
                Err(err) if err.kind() == io::ErrorKind::AlreadyExists => continue,
                Err(err) => return Err(CliError::Io(err)),
            }
        }

        Err(CliError::Message(format!(
            "failed to create temporary {prefix} file in {}",
            dir.display()
        )))
    }
}

impl Drop for TempRun {
    fn drop(&mut self) {
        let _ = fs::remove_file(&self.path);
    }
}

/// Chains as the text that will be written, with what they are sorted by.
#[derive(Default)]
pub(super) struct Records {
    /// Dense text of chains, one after the other.
    texts: Vec<Vec<u8>>,
    records: Vec<Record>,
    /// Names, sizes and strands. Keys hold their places here, and from
    /// [`Records::sort`] on their ranks instead.
    sides: Sides,
}

/// One chain. Equal keys are rare; what they leave open is read from the text.
#[derive(Clone, Copy)]
struct Record {
    keys: [u64; 3],
    text: u32,
    start: u32,
    length: u32,
    /// The memory that `--max-gb` counts for the chain.
    cost: u32,
}

#[derive(Default)]
struct Sides {
    places: HashMap<Side, u32>,
    /// The last one found: neighbours are often the same.
    last: Option<(Side, u32)>,
}

/// Name, size and strand of one side of a chain.
type Side = (Vec<u8>, u32, u8);

impl Sides {
    fn place(&mut self, name: &[u8], size: u32, strand: u8) -> u32 {
        if let Some((last, place)) = &self.last
            && last.0 == name
            && last.1 == size
            && last.2 == strand
        {
            return *place;
        }
        let side = (name.to_vec(), size, strand);
        let next = self.places.len() as u32;
        let place = *self.places.entry(side.clone()).or_insert(next);
        self.last = Some((side, place));
        place
    }
}

/// Which keys begin with a side: the primary one by its name alone, the last one by
/// all of it.
const PRIMARY: usize = 0;
const SIDE: usize = 2;

impl Record {
    /// Puts something else in place of the sides in the keys.
    fn change_sides(
        &mut self,
        sort_by: SortCriterion,
        primary: impl Fn(u32) -> u32,
        side: impl Fn(u32) -> u32,
    ) {
        let change = |key: &mut u64, new: &dyn Fn(u32) -> u32| {
            *key = u64::from(new((*key >> 32) as u32)) << 32 | *key & 0xffff_ffff;
        };
        if matches!(sort_by, SortCriterion::Reference | SortCriterion::Query) {
            change(&mut self.keys[PRIMARY], &primary);
        }
        change(&mut self.keys[SIDE], &side);
    }
}

impl Records {
    /// Adds a chain whose text has this place in the first of the texts.
    fn push(
        &mut self,
        chain: &OwnedChainHeader,
        blocks: &[Block],
        text: Range<usize>,
        sort_by: SortCriterion,
    ) -> Result<(), CliError> {
        let reference = self.sides.place(
            &chain.reference_name,
            chain.reference_size,
            strand_to_byte(chain.reference_strand),
        );
        let from = |side: u32, start: u32| u64::from(side) << 32 | u64::from(start);
        let reference = from(reference, chain.reference_start);
        let keys = match sort_by {
            // The highest score comes first.
            SortCriterion::Score => [!(chain.score as u64 ^ 1 << 63), chain.id, reference],
            SortCriterion::Id => [chain.id, 0, reference],
            SortCriterion::Reference => [reference, chain.id, reference],
            SortCriterion::Query => {
                let query = self.sides.place(
                    &chain.query_name,
                    chain.query_size,
                    strand_to_byte(chain.query_strand),
                );
                [from(query, chain.query_start), chain.id, reference]
            }
        };
        let short = |n: usize| {
            u32::try_from(n).map_err(|_| CliError::Message("a chain is too long to sort".into()))
        };
        self.records.push(Record {
            keys,
            text: 0,
            start: short(text.start)?,
            length: short(text.len())?,
            cost: short(
                std::mem::size_of::<OwnedChain>()
                    + chain.reference_name.len()
                    + chain.query_name.len()
                    + std::mem::size_of_val(blocks),
            )?,
        });
        Ok(())
    }

    fn text(&self, record: &Record) -> &[u8] {
        let start = record.start as usize;
        &self.texts[record.text as usize][start..start + record.length as usize]
    }

    fn header(&self, record: &Record) -> Result<OwnedChainHeader, CliError> {
        let header = StreamingReader::new(self.text(record)).next_header()?;
        Ok(header.expect("the text of a chain begins with its header"))
    }

    fn sort(&mut self, sort_by: SortCriterion) {
        // Ranks in place of places: of the names, and of the sides as a whole.
        let mut sides: Vec<(&Side, u32)> = self.sides.places.iter().map(|(s, &p)| (s, p)).collect();
        sides.sort_unstable();
        let mut ranks = vec![(0, 0); sides.len()];
        let mut name = 0;
        for (rank, &(side, place)) in sides.iter().enumerate() {
            if rank > 0 && sides[rank - 1].0.0 != side.0 {
                name += 1;
            }
            ranks[place as usize] = (name, rank as u32);
        }
        for record in &mut self.records {
            record.change_sides(
                sort_by,
                |place| ranks[place as usize].0,
                |place| ranks[place as usize].1,
            );
        }

        let mut records = std::mem::take(&mut self.records);
        let chain = |record: &Record| {
            let chain = StreamingReader::new(self.text(record)).next_chain();
            chain.ok().flatten().expect("the text is a chain")
        };
        records.par_sort_unstable_by(|a, b| {
            a.keys
                .cmp(&b.keys)
                .then_with(|| match self.text(a) == self.text(b) {
                    true => Ordering::Equal,
                    false => compare_chains(&chain(a), &chain(b), sort_by),
                })
        });
        self.records = records;
    }

    /// Writes the chains as they are sorted, with ids from 1 on if `rename` is set.
    fn write<W: Write>(&self, writer: &mut W, rename: bool) -> Result<(), CliError> {
        write_items(
            self.records.len(),
            |n| self.records[n].length as usize,
            |n, out| {
                let text = self.text(&self.records[n]);
                if rename {
                    write_with_id(out, text, n as u64 + 1);
                } else {
                    out.extend_from_slice(text);
                }
            },
            writer,
        )
    }

    /// Calls `before` with the place in the output and the header of every chain that
    /// [`Records::write`] writes.
    pub(super) fn places(
        &self,
        mut place: u64,
        rename: bool,
        mut before: impl FnMut(u64, &OwnedChainHeader) -> Result<(), CliError>,
    ) -> Result<(), CliError> {
        let digits = |id: u64| u64::from(id.checked_ilog10().unwrap_or(0));
        for (n, record) in (1..).zip(&self.records) {
            let header = self.header(record)?;
            before(place, &header)?;
            place += u64::from(record.length);
            if rename {
                place = place + digits(n) - digits(header.id);
            }
        }
        Ok(())
    }
}

/// Copies the text of a chain, with another id at the end of the header.
fn write_with_id(out: &mut Vec<u8>, text: &[u8], id: u64) {
    let line = memchr::memchr(b'\n', text).unwrap_or(text.len());
    let own = memchr::memrchr(b' ', &text[..line]).map_or(line, |space| space + 1);
    out.extend_from_slice(&text[..own]);
    out.extend_from_slice(id.to_string().as_bytes());
    out.extend_from_slice(&text[line..]);
}

/// Accumulates chains and manages sorting with optional spilling.
///
/// Handles in-memory sorting when data fits, and manages temporary file
/// creation when memory budget is exceeded. Supports metadata preservation.
///
/// # Fields
///
/// * `sort_by` - The sort criterion to use
/// * `max_in_memory_bytes` - Maximum bytes to keep in memory before spilling
/// * `temp_dir` - Directory for temporary run files
/// * `next_generated_id` - Counter for generated chain IDs
/// * `metadata` - Preserved metadata lines (comments), in first-seen order
/// * `dedup_metadata` - When `true`, identical metadata lines are emitted once
/// * `seen_metadata` - Byte-level set of metadata lines already collected (used
///   only when `dedup_metadata` is enabled)
/// * `records` - Chains currently in memory
/// * `runs` - Temporary run files for external sorting
/// * `chunk_bytes` - Estimated memory usage of current records
/// * `next_temp_id` - Counter for temporary file names
pub(super) struct SortAccumulator<'a> {
    sort_by: SortCriterion,
    max_in_memory_bytes: u64,
    temp_dir: &'a Path,
    metadata: Vec<Vec<u8>>,
    dedup_metadata: bool,
    seen_metadata: HashSet<Vec<u8>>,
    records: Records,
    runs: Vec<TempRun>,
    chunk_bytes: u64,
    next_temp_id: u64,
    chains_pushed: u64,
    runs_spilled: u64,
}

/// Reads all chains and metadata lines of a reader. Those before an error are
/// collected as well.
fn collect_chains(
    reader: &mut StreamingReader<&[u8]>,
    text: &mut Vec<u8>,
    collected: &mut Collected,
    sort_by: SortCriterion,
) -> Result<(), CliError> {
    let mut line = LineWriter::new(text);
    let done = collect_lines(reader, &mut line, collected, sort_by);
    line.finish()?;
    collected.records.texts.push(std::mem::take(text));
    done
}

fn collect_lines(
    reader: &mut StreamingReader<&[u8]>,
    line: &mut LineWriter<Vec<u8>>,
    collected: &mut Collected,
    sort_by: SortCriterion,
) -> Result<(), CliError> {
    let mut blocks = Vec::new();
    while let Some(item) = reader.next_item()? {
        match item {
            StreamItem::MetaLine(meta) => collected.metadata.push(meta),
            StreamItem::Header(header) => {
                reader.read_blocks_into(header.offset, &mut blocks)?;
                let start = line.written();
                line.header(&header, header.id)?;
                line.blocks(&blocks)?;
                collected
                    .records
                    .push(&header, &blocks, start..line.written(), sort_by)?;
            }
        }
    }
    Ok(())
}

/// What is collected from one piece of the input.
#[derive(Default)]
struct Collected {
    metadata: Vec<Vec<u8>>,
    records: Records,
}

impl<'a> SortAccumulator<'a> {
    /// Creates an accumulator that sorts by `sort_by` and writes sorted runs to
    /// `temp_dir` whenever the chains take `max_in_memory_bytes`.
    ///
    /// With `dedup_metadata`, metadata lines that are the same are kept once.
    pub(super) fn new(
        sort_by: SortCriterion,
        max_in_memory_bytes: u64,
        temp_dir: &'a Path,
        dedup_metadata: bool,
    ) -> Self {
        Self {
            sort_by,
            max_in_memory_bytes,
            temp_dir,
            metadata: Vec::new(),
            dedup_metadata,
            seen_metadata: HashSet::new(),
            records: Records::default(),
            runs: Vec::new(),
            chunk_bytes: 0,
            next_temp_id: 0,
            chains_pushed: 0,
            runs_spilled: 0,
        }
    }

    /// Reads all chains of the inputs, or of `stdin` if there are none.
    pub(super) fn collect<R: BufRead>(
        &mut self,
        inputs: &[PathBuf],
        stdin: &mut R,
    ) -> Result<(), CliError> {
        let sort_by = self.sort_by;
        for_chains(
            inputs,
            stdin,
            &mut io::sink(),
            |input| log::debug!("reading {input}"),
            |reader, text, tally: &mut Collected| collect_chains(reader, text, tally, sort_by),
            |tally| self.add(tally),
        )
    }

    fn add(&mut self, tally: Collected) -> Result<(), CliError> {
        for line in tally.metadata {
            // Drop metadata lines already collected (e.g. identical headers from
            // previously split files). The set is keyed on the raw bytes, so the
            // comparison stays at the byte level.
            if !self.dedup_metadata || self.seen_metadata.insert(line.clone()) {
                self.metadata.push(line);
            }
        }

        let Records {
            texts,
            mut records,
            sides,
        } = tally.records;
        self.chains_pushed += records.len() as u64;
        let mut places = vec![0; sides.places.len()];
        for ((name, size, strand), place) in &sides.places {
            places[*place as usize] = self.records.sides.place(name, *size, *strand);
        }
        let place = |own: u32| places[own as usize];
        for record in &mut records {
            record.change_sides(self.sort_by, place, place);
        }

        // Chains go to a run on disk as soon as they take the memory they may.
        let mut text = Some(texts);
        let mut rest = records.as_mut_slice();
        while !rest.is_empty() {
            let mut fitting = 0;
            while fitting < rest.len() && self.chunk_bytes < self.max_in_memory_bytes {
                self.chunk_bytes = self
                    .chunk_bytes
                    .saturating_add(u64::from(rest[fitting].cost));
                fitting += 1;
            }
            let (now, later) = rest.split_at_mut(fitting);
            if let Some(text) = text.take() {
                self.records.texts.extend(text);
            }
            let number = self.records.texts.len() as u32 - 1;
            now.iter_mut().for_each(|record| record.text = number);
            self.records.records.extend_from_slice(now);
            rest = later;
            if self.chunk_bytes >= self.max_in_memory_bytes {
                self.spill()?;
                log::debug!(
                    "spilled sorted run #{} (memory budget exceeded)",
                    self.runs_spilled
                );
                // What is left of this piece needs its text still.
                let last = self.records.texts.pop();
                self.records.texts.clear();
                self.records.texts.extend(last);
            }
        }
        Ok(())
    }

    /// Writes the chains in memory to a sorted run.
    fn spill(&mut self) -> Result<(), CliError> {
        self.records.sort(self.sort_by);
        let (run, mut file) = TempRun::create(self.temp_dir, "run", &mut self.next_temp_id)?;
        self.records.write(&mut file, false)?;
        self.records.records.clear();
        self.runs.push(run);
        self.runs_spilled += 1;
        self.chunk_bytes = 0;
        Ok(())
    }

    /// Sorts what was collected; returns the metadata lines and the chains.
    pub(super) fn finish(mut self) -> Result<(Vec<Vec<u8>>, SortedInput), CliError> {
        let left = self.records.records.len();
        if self.runs.is_empty() {
            log::debug!("sort path: in-memory ({left} chains)");
            self.records.sort(self.sort_by);
            return Ok((self.metadata, SortedInput::InMemory(self.records)));
        }

        if left > 0 {
            self.spill()?;
            log::debug!(
                "spilled final sorted run #{} ({left} chains)",
                self.runs_spilled
            );
        }

        log::debug!("sort path: external merge of {} runs", self.runs.len());
        let reduced = reduce_runs(
            self.runs,
            self.sort_by,
            self.temp_dir,
            &mut self.next_temp_id,
        )?;
        Ok((self.metadata, SortedInput::Runs(reduced)))
    }

    /// Number of chains read into the accumulator.
    pub(super) fn chains_pushed(&self) -> u64 {
        self.chains_pushed
    }

    /// Number of sorted runs spilled to disk (`0` when the sort stayed fully in
    /// memory).
    pub(super) fn runs_spilled(&self) -> u64 {
        self.runs_spilled
    }
}

/// Emits sorted chains to a writer.
///
/// Writes all chains in sorted order, handling both in-memory and
/// run-based sorted inputs.
///
/// # Arguments
///
/// * `writer` - Output writer
/// * `sorted` - The sorted input (in-memory or runs)
/// * `sort_by` - The sort criterion used
/// * `rename` - When `true`, chain IDs are reassigned sequentially (`1, 2, 3, …`)
///   in emission order; when `false`, each chain keeps its original ID
///
/// # Output
///
/// Returns `Ok(())` on success or `Err(CliError)` on failure
pub(super) fn emit_sorted_chains<W: Write>(
    writer: &mut W,
    sorted: SortedInput,
    sort_by: SortCriterion,
    rename: bool,
) -> Result<(), CliError> {
    let mut next_id: u64 = 1;
    match sorted {
        SortedInput::InMemory(records) => records.write(writer, rename)?,
        SortedInput::Runs(runs) => {
            with_merged_runs(&runs, sort_by, |chain| {
                if rename {
                    write_chain_dense_with_id(writer, chain, next_id).map_err(CliError::from)?;
                    next_id += 1;
                    Ok(())
                } else {
                    write_chain_dense(writer, chain).map_err(CliError::from)
                }
            })?;
        }
    }
    Ok(())
}

/// Merges multiple sorted runs and emits chains in order.
///
/// Uses a binary heap to perform a k-way merge of sorted runs,
/// yielding chains in sorted order without loading all data into memory.
///
/// # Arguments
///
/// * `runs` - Temporary run files to merge
/// * `sort_by` - The sort criterion for merging
/// * `emit` - Callback function to receive each sorted chain
///
/// # Output
///
/// Returns `Ok(())` on success or `Err(CliError)` on failure
pub(super) fn with_merged_runs<F>(
    runs: &[TempRun],
    sort_by: SortCriterion,
    mut emit: F,
) -> Result<(), CliError>
where
    F: FnMut(&OwnedChain) -> Result<(), CliError>,
{
    let mut readers = Vec::with_capacity(runs.len());
    let mut heap = BinaryHeap::with_capacity(runs.len());

    for (run_index, run) in runs.iter().enumerate() {
        let mut reader = StreamingReader::from_path(&run.path)?;
        if let Some(chain) = reader.next_chain()? {
            heap.push(MergeHead {
                sort_by,
                run_index,
                chain,
            });
        }
        readers.push(reader);
    }

    while let Some(head) = heap.pop() {
        emit(&head.chain)?;
        if let Some(chain) = readers[head.run_index].next_chain()? {
            heap.push(MergeHead {
                sort_by,
                run_index: head.run_index,
                chain,
            });
        }
    }

    Ok(())
}

/// Writes metadata lines to a writer.
///
/// Writes each preserved metadata line (comment lines starting with #)
/// to the output, adding newline characters.
///
/// # Arguments
///
/// * `writer` - Output writer
/// * `metadata` - Vector of metadata lines to write
///
/// # Output
///
/// Returns `Ok(())` on success or `Err(CliError)` on failure
pub(super) fn write_metadata_lines<W: Write>(
    writer: &mut W,
    metadata: &[Vec<u8>],
) -> Result<(), CliError> {
    for line in metadata {
        writer.write_all(line)?;
        writer.write_all(b"\n")?;
    }
    Ok(())
}

/// Compares two chains according to the sort criterion.
///
/// Provides a comparison function that sorts chains based on the specified
/// criterion, with consistent tie-breaking behavior.
///
/// # Arguments
///
/// * `a` - First chain to compare
/// * `b` - Second chain to compare
/// * `sort_by` - The sort criterion for comparison
///
/// # Output
///
/// Returns `Ordering` indicating the relative order of the chains
pub(super) fn compare_chains(a: &OwnedChain, b: &OwnedChain, sort_by: SortCriterion) -> Ordering {
    match sort_by {
        SortCriterion::Score => compare_score(a, b),
        SortCriterion::Id => compare_id(a, b),
        SortCriterion::Reference => compare_reference(a, b),
        SortCriterion::Query => compare_query(a, b),
    }
}

/// Reduces runs by merging them in batches.
///
/// Continuously merges runs until the number of runs is at or below MAX_OPEN_RUNS.
/// Each merge reads multiple runs and writes a new merged run to disk.
///
/// # Arguments
///
/// * `runs` - Vector of temporary runs to reduce
/// * `sort_by` - Sort criterion for merging
/// * `temp_dir` - Directory for temporary files
/// * `next_temp_id` - Counter for generating unique temp file names
///
/// # Output
///
/// Returns `Ok(Vec<TempRun>)` with reduced runs
fn reduce_runs(
    mut runs: Vec<TempRun>,
    sort_by: SortCriterion,
    temp_dir: &Path,
    next_temp_id: &mut u64,
) -> Result<Vec<TempRun>, CliError> {
    while runs.len() > MAX_OPEN_RUNS {
        log::debug!(
            "reducing {} sorted runs in groups of {MAX_OPEN_RUNS}",
            runs.len()
        );
        let old_runs = std::mem::take(&mut runs);
        let mut next_runs = Vec::new();
        let mut groups = old_runs.into_iter();

        loop {
            let group: Vec<TempRun> = groups.by_ref().take(MAX_OPEN_RUNS).collect();
            if group.is_empty() {
                break;
            }
            let (merged_run, file) = TempRun::create(temp_dir, "merge", next_temp_id)?;
            let writer = BufWriter::with_capacity(OUTPUT_BUFFER_CAPACITY, file);
            write_merged_runs_to_plain(&group, sort_by, writer)?;
            next_runs.push(merged_run);
        }

        runs = next_runs;
    }

    Ok(runs)
}

/// Writes merged runs to a plain text output file.
///
/// Merges multiple runs using heap-based k-way merge and writes sorted chains.
///
/// # Arguments
///
/// * `runs` - Temporary runs to merge
/// * `sort_by` - Sort criterion for merging
/// * `writer` - Output writer
///
/// # Output
///
/// Returns `Ok(())` on success or `Err(CliError)` on failure
fn write_merged_runs_to_plain<W: Write>(
    runs: &[TempRun],
    sort_by: SortCriterion,
    mut writer: W,
) -> Result<(), CliError> {
    with_merged_runs(runs, sort_by, |chain| {
        write_chain_dense(&mut writer, chain).map_err(CliError::from)
    })?;
    writer.flush()?;
    Ok(())
}

/// Compares chains by score, with tie-breakers.
fn compare_score(a: &OwnedChain, b: &OwnedChain) -> Ordering {
    b.score
        .cmp(&a.score)
        .then_with(|| compare_tie_breakers(a, b))
}

/// Compares chains by ID, with additional tie-breakers.
fn compare_id(a: &OwnedChain, b: &OwnedChain) -> Ordering {
    a.id.cmp(&b.id)
        .then_with(|| compare_non_id_tie_breakers(a, b))
}

/// Compares chains by reference name and position.
fn compare_reference(a: &OwnedChain, b: &OwnedChain) -> Ordering {
    compare_reference_primary(a, b).then_with(|| compare_tie_breakers(a, b))
}

/// Compares chains by query name and position.
fn compare_query(a: &OwnedChain, b: &OwnedChain) -> Ordering {
    compare_query_primary(a, b).then_with(|| compare_tie_breakers(a, b))
}

/// Secondary tie-breaker: compares by ID first, then other non-ID fields.
fn compare_tie_breakers(a: &OwnedChain, b: &OwnedChain) -> Ordering {
    a.id.cmp(&b.id)
        .then_with(|| compare_non_id_tie_breakers(a, b))
}

/// Non-ID tie-breaker: compares reference full, query full, score, then blocks.
fn compare_non_id_tie_breakers(a: &OwnedChain, b: &OwnedChain) -> Ordering {
    compare_reference_full(a, b)
        .then_with(|| compare_query_full(a, b))
        .then_with(|| b.score.cmp(&a.score))
        .then_with(|| compare_blocks(&a.blocks, &b.blocks))
}

/// Primary reference comparison: name then start position.
fn compare_reference_primary(a: &OwnedChain, b: &OwnedChain) -> Ordering {
    a.reference_name
        .cmp(&b.reference_name)
        .then_with(|| a.reference_start.cmp(&b.reference_start))
}

/// Primary query comparison: name then start position.
fn compare_query_primary(a: &OwnedChain, b: &OwnedChain) -> Ordering {
    a.query_name
        .cmp(&b.query_name)
        .then_with(|| a.query_start.cmp(&b.query_start))
}

/// Full reference comparison: name, size, strand, start, then end.
fn compare_reference_full(a: &OwnedChain, b: &OwnedChain) -> Ordering {
    a.reference_name
        .cmp(&b.reference_name)
        .then_with(|| a.reference_size.cmp(&b.reference_size))
        .then_with(|| strand_to_byte(a.reference_strand).cmp(&strand_to_byte(b.reference_strand)))
        .then_with(|| a.reference_start.cmp(&b.reference_start))
        .then_with(|| a.reference_end.cmp(&b.reference_end))
}

/// Full query comparison: name, size, strand, start, then end.
fn compare_query_full(a: &OwnedChain, b: &OwnedChain) -> Ordering {
    a.query_name
        .cmp(&b.query_name)
        .then_with(|| a.query_size.cmp(&b.query_size))
        .then_with(|| strand_to_byte(a.query_strand).cmp(&strand_to_byte(b.query_strand)))
        .then_with(|| a.query_start.cmp(&b.query_start))
        .then_with(|| a.query_end.cmp(&b.query_end))
}

/// Compares block sequences by iterating and comparing size, gaps.
fn compare_blocks(a: &[Block], b: &[Block]) -> Ordering {
    for (lhs, rhs) in a.iter().zip(b.iter()) {
        let cmp = lhs
            .size
            .cmp(&rhs.size)
            .then_with(|| lhs.gap_reference.cmp(&rhs.gap_reference))
            .then_with(|| lhs.gap_query.cmp(&rhs.gap_query));
        if cmp != Ordering::Equal {
            return cmp;
        }
    }
    a.len().cmp(&b.len())
}

/// Merge head for k-way merge algorithm.
///
/// Holds a chain from a run along with metadata for heap-based merging.
///
/// # Fields
///
/// * `sort_by` - Sort criterion for comparison
/// * `run_index` - Index of the run this chain came from
/// * `chain` - The chain data
struct MergeHead {
    sort_by: SortCriterion,
    run_index: usize,
    chain: OwnedChain,
}

impl Ord for MergeHead {
    fn cmp(&self, other: &Self) -> Ordering {
        compare_chains(&other.chain, &self.chain, self.sort_by)
            .then_with(|| other.run_index.cmp(&self.run_index))
    }
}

impl PartialOrd for MergeHead {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl PartialEq for MergeHead {
    fn eq(&self, other: &Self) -> bool {
        self.run_index == other.run_index
            && compare_chains(&self.chain, &other.chain, self.sort_by) == Ordering::Equal
    }
}

impl Eq for MergeHead {}

/// Converts a Strand to a byte representation.
fn strand_to_byte(strand: chaintools::Strand) -> u8 {
    match strand {
        chaintools::Strand::Plus => b'+',
        chaintools::Strand::Minus => b'-',
    }
}
