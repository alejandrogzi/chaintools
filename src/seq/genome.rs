// Copyright (c) 2026 Alejandro Gonzales-Irribarren <alejandrxgzi@gmail.com>
// Distributed under the terms of the Apache License, Version 2.0.

//! Windows of a genome, without loading the genome.
//!
//! [`Genome`] answers "give me bases `start..end` of this sequence" from a
//! `.2bit` file that stays on disk: with the `mmap` feature the file is mapped,
//! and a window costs the packed bytes it covers plus two binary searches in the
//! lists of `N` and lower-case blocks. FASTA has no index, so it is read into
//! memory as a whole. Any number of threads may read at the same time.
//!
//! [`SequenceResolver`](super::sequence::SequenceResolver) is the other way: it
//! decodes whole sequences up front, which is better when most bases are needed
//! many times.

use std::collections::HashMap;
use std::ops::Range;
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};

use super::sequence::{SequenceMap, TWOBIT_QUADS, get_sequences};
use crate::io::storage::SharedBytes;
use crate::model::error::ChainError;

const SIGNATURE: u32 = 0x1A41_2743;

/// The sequences of one genome, read window by window.
///
/// # Examples
///
/// ```no_run
/// use chaintools::seq::genome::Genome;
///
/// let genome = Genome::open("hg38.2bit")?;
/// let mut bases = Vec::new();
/// genome.read(b"chr1", 1_000_000..1_000_100, &mut bases)?;
/// assert_eq!(bases.len(), 100);
/// # Ok::<(), chaintools::ChainError>(())
/// ```
#[derive(Debug)]
pub struct Genome {
    source: Source,
}

#[derive(Debug)]
enum Source {
    TwoBit(TwoBit),
    Loaded(SequenceMap),
}

impl Genome {
    /// Opens a `.2bit` file, or loads a FASTA file (plain or compressed).
    ///
    /// A 2bit file is known by its first bytes, whatever its name.
    pub fn open<P: AsRef<Path>>(path: P) -> Result<Self, ChainError> {
        let path = path.as_ref();
        let mut first = [0_u8; 4];
        let read = std::fs::File::open(path)
            .and_then(|mut file| std::io::Read::read(&mut file, &mut first))
            .map_err(|err| error(format!("cannot open {}: {err}", path.display())))?;
        let first = u32::from_le_bytes(first);
        let source = if read == 4 && (first == SIGNATURE || first.swap_bytes() == SIGNATURE) {
            let (_, bytes) = SharedBytes::from_path(path, 1)?;
            Source::TwoBit(TwoBit::new(bytes).map_err(|message| {
                error(format!("cannot read 2bit {}: {message}", path.display()))
            })?)
        } else {
            Source::Loaded(get_sequences(path)?)
        };
        Ok(Self { source })
    }

    /// Takes sequences that are in memory already.
    pub fn from_sequences(sequences: SequenceMap) -> Self {
        Self {
            source: Source::Loaded(sequences),
        }
    }

    /// The length of a sequence, or `None` if the genome has none of this name.
    pub fn size(&self, name: &[u8]) -> Option<u32> {
        match &self.source {
            Source::TwoBit(file) => file.records.get(name).map(|record| record.size),
            Source::Loaded(sequences) => sequences
                .get(name)
                .and_then(|bases| u32::try_from(bases.len()).ok()),
        }
    }

    /// Fails if it has a sequence of this name with another size than a chain says:
    /// it is not the genome that was aligned.
    pub(crate) fn expect_size(&self, name: &[u8], size: u32, chain: u64) -> Result<(), ChainError> {
        match self.size(name).filter(|known| *known != size) {
            None => Ok(()),
            Some(known) => Err(error(format!(
                "chain {chain} says that {} has {size} bases, but the genome has {known}",
                String::from_utf8_lossy(name)
            ))),
        }
    }

    /// Every sequence with its length, sorted by name.
    pub fn sequences(&self) -> Result<Vec<(&[u8], u32)>, ChainError> {
        let mut all = match &self.source {
            Source::TwoBit(file) => file
                .records
                .iter()
                .map(|(name, record)| (name.as_slice(), record.size))
                .collect::<Vec<_>>(),
            Source::Loaded(sequences) => sequences
                .iter()
                .map(|(name, bases)| {
                    let size = u32::try_from(bases.len())
                        .map_err(|_| error("sequence length exceeds u32 coordinate space"))?;
                    Ok((name.as_slice(), size))
                })
                .collect::<Result<_, ChainError>>()?,
        };
        all.sort_unstable();
        Ok(all)
    }

    /// Puts the bases `range` of a sequence into `bases`, which is emptied first.
    ///
    /// Soft-masked bases are lower case. A window beyond the end of the sequence
    /// is an error, never a shorter answer.
    pub fn read(
        &self,
        name: &[u8],
        range: Range<u32>,
        bases: &mut Vec<u8>,
    ) -> Result<(), ChainError> {
        bases.clear();
        let missing = || ChainError::MissingSequence {
            name: String::from_utf8_lossy(name).into_owned().into(),
        };
        let outside = |size: usize| {
            error(format!(
                "{}:{}-{} is outside the sequence of {size} bases",
                String::from_utf8_lossy(name),
                range.start,
                range.end
            ))
        };
        match &self.source {
            Source::TwoBit(file) => {
                let record = file.records.get(name).ok_or_else(missing)?;
                if range.start > range.end || range.end > record.size {
                    return Err(outside(record.size as usize));
                }
                file.read(record, range, bases).map_err(|message| {
                    error(format!(
                        "damaged 2bit record {}: {message}",
                        String::from_utf8_lossy(name)
                    ))
                })
            }
            Source::Loaded(sequences) => {
                let all = sequences.get(name).ok_or_else(missing)?;
                let window = all
                    .get(range.start as usize..range.end as usize)
                    .ok_or_else(|| outside(all.len()))?;
                bases.extend_from_slice(window);
                Ok(())
            }
        }
    }

    /// The same for a window given on the strand of a chain: with `reverse`,
    /// `range` counts from the end of the sequence, and the bases are the reverse
    /// complement, so that they run in the direction of the chain.
    pub fn read_stranded(
        &self,
        name: &[u8],
        range: Range<u32>,
        reverse: bool,
        bases: &mut Vec<u8>,
    ) -> Result<(), ChainError> {
        if !reverse {
            return self.read(name, range, bases);
        }
        let size = self.size(name).ok_or_else(|| ChainError::MissingSequence {
            name: String::from_utf8_lossy(name).into_owned().into(),
        })?;
        if range.start > range.end || range.end > size {
            return Err(error(format!(
                "{}:{}-{} (reverse strand) is outside the sequence of {size} bases",
                String::from_utf8_lossy(name),
                range.start,
                range.end
            )));
        }
        self.read(name, size - range.end..size - range.start, bases)?;
        super::revcomp::reverse_complement_in_place(bases);
        Ok(())
    }
}

/// A 2bit file: the index is parsed, everything else is read where it lies.
#[derive(Debug)]
struct TwoBit {
    bytes: SharedBytes,
    big_endian: bool,
    records: HashMap<Vec<u8>, Record>,
}

/// Where the parts of one sequence lie in the file.
#[derive(Debug)]
struct Record {
    size: u32,
    hard: Blocks,
    soft: Blocks,
    bases: usize,
    /// The lists of blocks were found to be sorted, so they can be searched.
    checked: AtomicBool,
}

/// A list of blocks: `count` starts, then `count` sizes.
#[derive(Debug, Clone, Copy)]
struct Blocks {
    at: usize,
    count: usize,
}

impl Blocks {
    /// The byte after the list.
    fn end(self) -> usize {
        self.at + 8 * self.count
    }
}

impl TwoBit {
    fn new(bytes: SharedBytes) -> Result<Self, String> {
        let mut file = Self {
            bytes,
            big_endian: false,
            records: HashMap::new(),
        };
        file.big_endian = file.u32(0)? != SIGNATURE;
        if file.u32(0)? != SIGNATURE {
            return Err("no 2bit signature".to_owned());
        }
        let version = file.u32(4)?;
        if version > 1 {
            return Err(format!("unsupported version {version}"));
        }
        let count = file.u32(8)?;
        let mut at = 16;
        for _ in 0..count {
            let length = usize::from(*file.slice(at, 1)?.first().expect("one byte"));
            let name = file.slice(at + 1, length)?.to_vec();
            at += 1 + length;
            // Version 1 (`faToTwoBit -long`) has offsets of 64 bits.
            let offset = if version == 1 {
                let words = (u64::from(file.u32(at)?), u64::from(file.u32(at + 4)?));
                at += 8;
                if file.big_endian {
                    words.0 << 32 | words.1
                } else {
                    words.1 << 32 | words.0
                }
            } else {
                at += 4;
                u64::from(file.u32(at - 4)?)
            };
            let offset = usize::try_from(offset).map_err(|_| "offset too large".to_owned())?;
            let record = file
                .record(offset)
                .map_err(|err| format!("{}: {err}", String::from_utf8_lossy(&name)))?;
            // The first entry of a name counts, as in the other readers.
            file.records.entry(name).or_insert(record);
        }
        Ok(file)
    }

    /// Finds the parts of a record and proves that they lie inside the file.
    fn record(&self, offset: usize) -> Result<Record, String> {
        let size = self.u32(offset)?;
        let blocks = |at: usize| -> Result<Blocks, String> {
            let blocks = Blocks {
                at: at + 4,
                count: self.u32(at)? as usize,
            };
            self.slice(blocks.at, 8 * blocks.count)?;
            Ok(blocks)
        };
        let hard = blocks(offset + 4)?;
        let soft = blocks(hard.end())?;
        let bases = soft.end() + 4;
        self.slice(bases, (size as usize).div_ceil(4))?;
        Ok(Record {
            size,
            hard,
            soft,
            bases,
            checked: AtomicBool::new(false),
        })
    }

    fn slice(&self, at: usize, length: usize) -> Result<&[u8], String> {
        at.checked_add(length)
            .and_then(|end| self.bytes.as_slice().get(at..end))
            .ok_or_else(|| "the file is cut short".to_owned())
    }

    fn u32(&self, at: usize) -> Result<u32, String> {
        let word = self.slice(at, 4)?.try_into().expect("four bytes");
        Ok(if self.big_endian {
            u32::from_be_bytes(word)
        } else {
            u32::from_le_bytes(word)
        })
    }

    /// Start and end of block `n`.
    fn block(&self, blocks: Blocks, n: usize) -> Result<(u64, u64), String> {
        let start = u64::from(self.u32(blocks.at + 4 * n)?);
        let size = u64::from(self.u32(blocks.at + 4 * (blocks.count + n))?);
        Ok((start, start + size))
    }

    fn read(&self, record: &Record, range: Range<u32>, out: &mut Vec<u8>) -> Result<(), String> {
        if range.is_empty() {
            return Ok(());
        }
        if !record.checked.load(Ordering::Relaxed) {
            for blocks in [record.hard, record.soft] {
                let mut last = 0;
                for n in 0..blocks.count {
                    let (start, end) = self.block(blocks, n)?;
                    if start < last {
                        return Err("its blocks are not sorted".to_owned());
                    }
                    last = end;
                }
            }
            record.checked.store(true, Ordering::Relaxed);
        }

        let (start, end) = (range.start as usize, range.end as usize);
        let packed = self.slice(
            record.bases + start / 4,
            end.div_ceil(4) - start / 4, // whole bytes, cut to the window below
        )?;
        out.reserve(4 * packed.len());
        let (first, rest) = packed.split_first().expect("the window is not empty");
        out.extend_from_slice(&TWOBIT_QUADS[usize::from(*first)][start % 4..]);
        let whole = out.len();
        out.resize(whole + 4 * rest.len(), 0);
        for (four, &byte) in out[whole..].as_chunks_mut::<4>().0.iter_mut().zip(rest) {
            *four = TWOBIT_QUADS[usize::from(byte)];
        }
        out.truncate(end - start);

        self.mask(record.hard, &range, out, |bases| bases.fill(b'N'))?;
        self.mask(record.soft, &range, out, <[u8]>::make_ascii_lowercase)
    }

    /// Applies `change` to what the blocks cover of a window.
    fn mask(
        &self,
        blocks: Blocks,
        range: &Range<u32>,
        bases: &mut [u8],
        change: impl Fn(&mut [u8]),
    ) -> Result<(), String> {
        let (from, to) = (u64::from(range.start), u64::from(range.end));
        // The blocks that start after the window does, and the one before them, which
        // can reach into it. Only the list of the starts is searched.
        let (mut low, mut high) = (0, blocks.count);
        while low < high {
            let middle = low.midpoint(high);
            if self.u32(blocks.at + 4 * middle)? <= range.start {
                low = middle + 1;
            } else {
                high = middle;
            }
        }
        for n in low.saturating_sub(1)..blocks.count {
            let (start, end) = self.block(blocks, n)?;
            if start >= to {
                break;
            }
            let (start, end) = (start.max(from), end.min(to));
            if start < end {
                change(&mut bases[(start - from) as usize..(end - from) as usize]);
            }
        }
        Ok(())
    }
}

fn error(message: impl Into<std::borrow::Cow<'static, str>>) -> ChainError {
    ChainError::Unsupported {
        msg: message.into(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Writes a 2bit file as its format says: `N` is stored as T plus a block.
    pub(crate) fn two_bit(sequences: &[(&str, &[u8])], big_endian: bool, version: u32) -> Vec<u8> {
        let word = |value: u32| {
            if big_endian {
                value.to_be_bytes()
            } else {
                value.to_le_bytes()
            }
        };
        let runs = |bases: &[u8], wanted: fn(&u8) -> bool| {
            let mut runs: Vec<(u32, u32)> = Vec::new();
            for (n, base) in bases.iter().enumerate().filter(|(_, base)| wanted(base)) {
                let _ = base;
                match runs.last_mut() {
                    Some((start, size)) if *start + *size == n as u32 => *size += 1,
                    _ => runs.push((n as u32, 1)),
                }
            }
            runs
        };
        let mut records = Vec::new();
        for (_, bases) in sequences {
            let mut record = word(bases.len() as u32).to_vec();
            for blocks in [
                runs(bases, |base| base.eq_ignore_ascii_case(&b'N')),
                runs(bases, u8::is_ascii_lowercase),
            ] {
                record.extend(word(blocks.len() as u32));
                record.extend(blocks.iter().flat_map(|block| word(block.0)));
                record.extend(blocks.iter().flat_map(|block| word(block.1)));
            }
            record.extend(word(0));
            for four in bases.chunks(4) {
                let mut byte = 0;
                for n in 0..4 {
                    let code = match four.get(n).map(u8::to_ascii_uppercase) {
                        Some(b'C') => 1,
                        Some(b'A') => 2,
                        Some(b'G') => 3,
                        _ => 0,
                    };
                    byte = byte << 2 | code;
                }
                record.push(byte);
            }
            records.push(record);
        }
        let mut file: Vec<u8> = [SIGNATURE, version, sequences.len() as u32, 0]
            .into_iter()
            .flat_map(word)
            .collect();
        let wide = if version == 1 { 8 } else { 4 };
        let mut offset = file.len()
            + sequences
                .iter()
                .map(|(name, _)| 1 + name.len() + wide)
                .sum::<usize>();
        for ((name, _), record) in sequences.iter().zip(&records) {
            file.push(name.len() as u8);
            file.extend(name.as_bytes());
            match (version, big_endian) {
                (1, true) => file.extend((offset as u64).to_be_bytes()),
                (1, false) => file.extend((offset as u64).to_le_bytes()),
                _ => file.extend(word(offset as u32)),
            }
            offset += record.len();
        }
        file.extend(records.into_iter().flatten());
        file
    }

    fn open(bytes: Vec<u8>) -> Result<Genome, String> {
        TwoBit::new(SharedBytes::from_owned(bytes)).map(|file| Genome {
            source: Source::TwoBit(file),
        })
    }

    const LONG: &[u8] = b"NNNNacgtnnnnACGTNNtgcaTGCAAAccccGGGGTTTTnACGTACGTnnNNacgtA";

    #[test]
    fn every_window_is_the_part_of_the_sequence() {
        for (big_endian, version) in [(false, 0), (true, 0), (false, 1), (true, 1)] {
            let genome = open(two_bit(
                &[("a", b"ACG"), ("empty", b""), ("long", LONG)],
                big_endian,
                version,
            ))
            .unwrap();
            let mut bases = vec![b'x'; 3];
            for start in 0..=LONG.len() {
                for end in start..=LONG.len() {
                    genome
                        .read(b"long", start as u32..end as u32, &mut bases)
                        .unwrap();
                    assert_eq!(bases, &LONG[start..end], "{start}-{end}");
                }
            }
            assert_eq!(genome.size(b"empty"), Some(0));
            assert_eq!(genome.size(b"b"), None);
            assert_eq!(
                genome.sequences().unwrap(),
                [
                    (b"a".as_slice(), 3),
                    (b"empty", 0),
                    (b"long", LONG.len() as u32)
                ]
            );
        }
    }

    #[test]
    fn the_reverse_strand_counts_from_the_end() {
        let genome = open(two_bit(&[("s", b"AACCGTNg")], false, 0)).unwrap();
        let mut bases = Vec::new();
        genome.read_stranded(b"s", 0..3, true, &mut bases).unwrap();
        assert_eq!(bases, b"cNA");
        genome.read_stranded(b"s", 0..3, false, &mut bases).unwrap();
        assert_eq!(bases, b"AAC");
        assert!(genome.read_stranded(b"s", 5..9, true, &mut bases).is_err());
    }

    #[test]
    fn wrong_windows_and_damaged_files_are_errors() {
        let genome = open(two_bit(&[("s", LONG)], false, 0)).unwrap();
        let mut bases = Vec::new();
        let size = LONG.len() as u32;
        assert!(genome.read(b"s", 0..size + 1, &mut bases).is_err());
        assert!(matches!(
            genome.read(b"x", 0..1, &mut bases),
            Err(ChainError::MissingSequence { .. })
        ));

        let whole = two_bit(&[("s", LONG)], false, 0);
        for cut in 0..whole.len() {
            assert!(open(whole[..cut].to_vec()).is_err(), "cut at {cut}");
        }
        // The start of the second block of N (after header, index, size and count).
        let mut unsorted = whole;
        let second = 16 + 6 + 4 + 4 + 4;
        assert_eq!(unsorted[second], 8);
        unsorted[second] = 1;
        let damaged = open(unsorted).unwrap();
        assert!(damaged.read(b"s", 0..4, &mut bases).is_err());
    }
}
