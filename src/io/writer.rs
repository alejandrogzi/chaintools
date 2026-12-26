// Copyright (c) 2026 Alejandro Gonzales-Irribarren <alejandrxgzi@gmail.com>
// Distributed under the terms of the Apache License, Version 2.0.

use std::io::Write;

use crate::{Block, ChainError, OwnedChain, OwnedChainHeader, Strand};

/// Writes a chain in dense format to a writer.
///
/// Writes the chain header followed by block lines in the dense format:
/// `size [dt dq]` on each line, where dt and dq are only written for non-final blocks.
///
/// # Arguments
///
/// * `writer` - Output writer
/// * `chain` - The owned chain to write
///
/// # Output
///
/// Returns `Ok(())` on success or `Err(ChainError)` on failure
///
/// # Examples
///
/// ```ignore
/// use chaintools::{io::stream::OwnedChain, io::writer::write_chain_dense};
/// use std::io::Cursor;
///
/// let chain = OwnedChain {
///     score: 100,
///     reference_name: b"chr1".to_vec(),
///     reference_size: 100,
///     reference_strand: chaintools::Strand::Plus,
///     reference_start: 0,
///     reference_end: 100,
///     query_name: b"chr2".to_vec(),
///     query_size: 100,
///     query_strand: chaintools::Strand::Plus,
///     query_start: 0,
///     query_end: 100,
///     id: 1,
///     blocks: vec![],
/// };
///
/// let mut buf = Vec::new();
/// write_chain_dense(&mut buf, &chain)?;
/// ```
pub fn write_chain_dense<W: Write>(writer: &mut W, chain: &OwnedChain) -> Result<(), ChainError> {
    write_chain_header(writer, chain)?;
    write_dense_blocks(writer, &chain.blocks)
}

/// Writes a chain in dense format with an overridden chain ID.
///
/// Identical to [`write_chain_dense`], except the header's `id` field is
/// replaced by the provided `id` rather than the chain's own id. This is used
/// by `merge --rename` to reassign sequential IDs without mutating the chain.
///
/// # Arguments
///
/// * `writer` - Output writer
/// * `chain` - The owned chain to write
/// * `id` - The chain ID to emit in the header
///
/// # Output
///
/// Returns `Ok(())` on success or `Err(ChainError)` on failure
pub fn write_chain_dense_with_id<W: Write>(
    writer: &mut W,
    chain: &OwnedChain,
    id: u64,
) -> Result<(), ChainError> {
    write_chain_header_with_id(writer, chain, id)?;
    write_dense_blocks(writer, &chain.blocks)
}

/// Writes a chain header line.
///
/// Writes the "chain" header line with all chain metadata in the standard format:
/// `chain score tName tSize tStrand tStart tEnd qName qSize qStrand qStart qEnd id`
///
/// # Arguments
///
/// * `writer` - Output writer
/// * `chain` - The chain-like object to write (any type implementing ChainLike)
///
/// # Output
///
/// Returns `Ok(())` on success or `Err(ChainError)` on failure
///
/// # Examples
///
/// ```ignore
/// use chaintools::{io::stream::OwnedChainHeader, io::writer::write_chain_header};
/// use std::io::Cursor;
///
/// let header = OwnedChainHeader {
///     offset: 0,
///     score: 100,
///     reference_name: b"chr1".to_vec(),
///     reference_size: 100,
///     reference_strand: chaintools::Strand::Plus,
///     reference_start: 0,
///     reference_end: 100,
///     query_name: b"chr2".to_vec(),
///     query_size: 100,
///     query_strand: chaintools::Strand::Plus,
///     query_start: 0,
///     query_end: 100,
///     id: 1,
/// };
///
/// let mut buf = Vec::new();
/// write_chain_header(&mut buf, &header)?;
/// ```
pub fn write_chain_header<W, C>(writer: &mut W, chain: &C) -> Result<(), ChainError>
where
    W: Write,
    C: ChainLike,
{
    write_chain_header_with_id(writer, chain, chain.id())
}

/// Writes a chain header line with an overridden chain ID.
///
/// Identical to [`write_chain_header`], except the trailing `id` field is set
/// to the provided `id` instead of the chain's own id. The chain's other
/// fields are written unchanged.
///
/// # Arguments
///
/// * `writer` - Output writer
/// * `chain` - The chain-like object to write (any type implementing ChainLike)
/// * `id` - The chain ID to emit in the header
///
/// # Output
///
/// Returns `Ok(())` on success or `Err(ChainError)` on failure
pub fn write_chain_header_with_id<W, C>(
    writer: &mut W,
    chain: &C,
    id: u64,
) -> Result<(), ChainError>
where
    W: Write,
    C: ChainLike,
{
    let mut line = LineWriter::new(writer);
    line.header(chain, id)?;
    line.finish()
}

/// Writes block lines in dense format.
///
/// Writes each block on its own line: `size [dt dq]` where dt (reference gap)
/// and dq (query gap) are only included for non-final blocks. Adds a blank
/// line after the last block.
///
/// # Arguments
///
/// * `writer` - Output writer
/// * `blocks` - Slice of blocks to write
///
/// # Output
///
/// Returns `Ok(())` on success or `Err(ChainError)` on failure
///
/// # Examples
///
/// ```ignore
/// use chaintools::{Block, io::writer::write_dense_blocks};
/// use std::io::Cursor;
///
/// let blocks = vec![
///     Block { size: 100, gap_reference: 10, gap_query: 5 },
///     Block { size: 50, gap_reference: 0, gap_query: 0 },
/// ];
///
/// let mut buf = Vec::new();
/// write_dense_blocks(&mut buf, &blocks)?;
/// ```
pub fn write_dense_blocks<W: Write>(writer: &mut W, blocks: &[Block]) -> Result<(), ChainError> {
    let mut line = LineWriter::new(writer);
    line.blocks(blocks)?;
    line.finish()
}

/// Puts chains, text and numbers together in a small buffer before a writer.
///
/// Chain files are mostly short numbers. This writes them several times faster
/// than `write!`, and hands them on in larger pieces. One for many chains is
/// faster than one for each. [`LineWriter::finish`] should be called at the end:
/// dropping it writes the last piece as well, but hides an error of the writer.
///
/// # Examples
///
/// ```
/// use chaintools::io::writer::LineWriter;
///
/// let mut out = Vec::new();
/// let mut line = LineWriter::new(&mut out);
/// line.text(b"size ")?;
/// line.number(16, b'\t')?;
/// line.signed(-7, b'\n')?;
/// line.finish()?;
/// assert_eq!(out, b"size 16\t-7\n");
/// # Ok::<(), chaintools::ChainError>(())
/// ```
pub struct LineWriter<'a, W: Write> {
    out: &'a mut W,
    buffer: [u8; LINE_BUFFER],
    filled: usize,
    passed_on: usize,
}

const LINE_BUFFER: usize = 4096;
/// The room that a number and the byte behind it need: the longest has 20 digits,
/// and digits are stored eight at a time.
const NUMBER: usize = 3 * 8 + 1;

/// The last eight digits of `n` as the bytes 0 to 9, the first digit lowest.
#[inline]
fn eight_digits(n: u64) -> u64 {
    // Halves of four digits, quarters of two, then single digits, side by side in
    // one word. The factors are 1/100 and 1/10 for numbers as small as these.
    let halves = (n / 10_000) | ((n % 10_000) << 32);
    let upper = ((halves * 10_486) >> 20) & 0x7f_0000_007f;
    let quarters = upper | (halves - 100 * upper) << 16;
    let tens = ((quarters * 103) >> 10) & 0x000f_000f_000f_000f;
    tens | (quarters - 10 * tens) << 8
}

const ZEROS: u64 = u64::from_le_bytes([b'0'; 8]);

impl<'a, W: Write> LineWriter<'a, W> {
    /// Starts with an empty buffer before `out`.
    pub fn new(out: &'a mut W) -> Self {
        LineWriter {
            out,
            buffer: [0; LINE_BUFFER],
            filled: 0,
            passed_on: 0,
        }
    }

    /// The number of bytes that were added so far.
    pub fn written(&self) -> usize {
        self.passed_on + self.filled
    }

    /// Adds text as it is.
    #[inline]
    pub fn text(&mut self, text: &[u8]) -> Result<(), ChainError> {
        if text.len() > LINE_BUFFER - self.filled {
            self.pass_on()?;
            if text.len() > LINE_BUFFER {
                self.passed_on += text.len();
                return Ok(self.out.write_all(text)?);
            }
        }
        self.buffer[self.filled..self.filled + text.len()].copy_from_slice(text);
        self.filled += text.len();
        Ok(())
    }

    /// Adds a number and the byte that ends it.
    #[inline]
    pub fn number(&mut self, n: u64, end: u8) -> Result<(), ChainError> {
        if NUMBER > LINE_BUFFER - self.filled {
            self.pass_on()?;
        }
        const EIGHT: u64 = 100_000_000;
        if n < EIGHT {
            self.first_digits(n);
        } else {
            if n < EIGHT * EIGHT {
                self.first_digits(n / EIGHT);
            } else {
                self.first_digits(n / EIGHT / EIGHT);
                self.eight(eight_digits(n / EIGHT % EIGHT) + ZEROS, 8);
            }
            self.eight(eight_digits(n % EIGHT) + ZEROS, 8);
        }
        self.buffer[self.filled] = end;
        self.filled += 1;
        Ok(())
    }

    /// Adds a number of at most eight digits without zeros before it.
    #[inline]
    fn first_digits(&mut self, n: u64) {
        let digits = eight_digits(n);
        // At least one digit stays, also of a zero.
        let zeros = (digits.trailing_zeros() / 8).min(7);
        self.eight((digits + ZEROS) >> (8 * zeros), 8 - zeros as usize);
    }

    /// Adds the first `length` of eight bytes.
    #[inline]
    fn eight(&mut self, bytes: u64, length: usize) {
        self.buffer[self.filled..self.filled + 8].copy_from_slice(&bytes.to_le_bytes());
        self.filled += length;
    }

    /// Adds a number, with its sign if it is negative, and the byte that ends it.
    #[inline]
    pub fn signed(&mut self, n: i64, end: u8) -> Result<(), ChainError> {
        if n < 0 {
            self.text(b"-")?;
        }
        self.number(n.unsigned_abs(), end)
    }

    /// Adds the header line of a chain, with `id` in place of its own.
    pub fn header<C: ChainLike>(&mut self, chain: &C, id: u64) -> Result<(), ChainError> {
        self.text(b"chain ")?;
        self.signed(chain.score(), b' ')?;
        for (name, size, strand, start, end) in [
            (
                chain.reference_name(),
                chain.reference_size(),
                chain.reference_strand(),
                chain.reference_start(),
                chain.reference_end(),
            ),
            (
                chain.query_name(),
                chain.query_size(),
                chain.query_strand(),
                chain.query_start(),
                chain.query_end(),
            ),
        ] {
            self.text(name)?;
            self.text(b" ")?;
            self.number(u64::from(size), b' ')?;
            self.text(&[strand_to_byte(strand), b' '])?;
            self.number(u64::from(start), b' ')?;
            self.number(u64::from(end), b' ')?;
        }
        self.number(id, b'\n')
    }

    /// Adds dense block lines and the blank line that ends the chain. The gaps of
    /// the last block are left out.
    pub fn blocks(&mut self, blocks: &[Block]) -> Result<(), ChainError> {
        if let Some((last, inner)) = blocks.split_last() {
            for block in inner {
                self.number(u64::from(block.size), b'\t')?;
                self.number(u64::from(block.gap_reference), b'\t')?;
                self.number(u64::from(block.gap_query), b'\n')?;
            }
            self.number(u64::from(last.size), b'\n')?;
        }
        self.text(b"\n")
    }

    /// Hands the rest on to the writer.
    pub fn finish(mut self) -> Result<(), ChainError> {
        self.pass_on()
    }

    fn pass_on(&mut self) -> Result<(), ChainError> {
        let filled = std::mem::take(&mut self.filled);
        self.passed_on += filled;
        Ok(self.out.write_all(&self.buffer[..filled])?)
    }
}

impl<W: Write> Drop for LineWriter<'_, W> {
    fn drop(&mut self) {
        let _ = self.pass_on();
    }
}

/// Writes one metadata/comment line followed by a newline.
///
/// The line is not modified: callers that want comment output should include
/// the leading `#` themselves. Embedded newlines are rejected so one call cannot
/// accidentally produce multiple output records.
pub fn write_metadata_line<W: Write>(writer: &mut W, line: &[u8]) -> Result<(), ChainError> {
    if line.contains(&b'\n') {
        return Err(writer_error("metadata line contains an embedded newline"));
    }
    writer.write_all(line)?;
    writer.write_all(b"\n")?;
    Ok(())
}

/// Writes multiple metadata/comment lines.
pub fn write_metadata_lines<W, I, B>(writer: &mut W, lines: I) -> Result<(), ChainError>
where
    W: Write,
    I: IntoIterator<Item = B>,
    B: AsRef<[u8]>,
{
    for line in lines {
        write_metadata_line(writer, line.as_ref())?;
    }
    Ok(())
}

/// Trait for types that can be written as chain records.
///
/// Provides a generic interface for writing both `OwnedChain` and
/// `OwnedChainHeader` as chain records. Implementors must provide all
/// the metadata fields from the chain header line.
///
/// # Examples
///
/// ```ignore
/// use chaintools::io::writer::ChainLike;
/// use chaintools::{Strand, Block};
///
/// struct MyChain {
///     score: i64,
///     reference_name: Vec<u8>,
///     // ... other fields
/// }
///
/// impl ChainLike for MyChain {
///     fn score(&self) -> i64 { self.score }
///     fn reference_name(&self) -> &[u8] { &self.reference_name }
///     // ... implement other methods
/// }
/// ```
pub trait ChainLike {
    fn score(&self) -> i64;
    fn reference_name(&self) -> &[u8];
    fn reference_size(&self) -> u32;
    fn reference_strand(&self) -> Strand;
    fn reference_start(&self) -> u32;
    fn reference_end(&self) -> u32;
    fn query_name(&self) -> &[u8];
    fn query_size(&self) -> u32;
    fn query_strand(&self) -> Strand;
    fn query_start(&self) -> u32;
    fn query_end(&self) -> u32;
    fn id(&self) -> u64;
}

impl ChainLike for OwnedChain {
    fn score(&self) -> i64 {
        self.score
    }

    fn reference_name(&self) -> &[u8] {
        &self.reference_name
    }

    fn reference_size(&self) -> u32 {
        self.reference_size
    }

    fn reference_strand(&self) -> Strand {
        self.reference_strand
    }

    fn reference_start(&self) -> u32 {
        self.reference_start
    }

    fn reference_end(&self) -> u32 {
        self.reference_end
    }

    fn query_name(&self) -> &[u8] {
        &self.query_name
    }

    fn query_size(&self) -> u32 {
        self.query_size
    }

    fn query_strand(&self) -> Strand {
        self.query_strand
    }

    fn query_start(&self) -> u32 {
        self.query_start
    }

    fn query_end(&self) -> u32 {
        self.query_end
    }

    fn id(&self) -> u64 {
        self.id
    }
}

impl ChainLike for OwnedChainHeader {
    fn score(&self) -> i64 {
        self.score
    }

    fn reference_name(&self) -> &[u8] {
        &self.reference_name
    }

    fn reference_size(&self) -> u32 {
        self.reference_size
    }

    fn reference_strand(&self) -> Strand {
        self.reference_strand
    }

    fn reference_start(&self) -> u32 {
        self.reference_start
    }

    fn reference_end(&self) -> u32 {
        self.reference_end
    }

    fn query_name(&self) -> &[u8] {
        &self.query_name
    }

    fn query_size(&self) -> u32 {
        self.query_size
    }

    fn query_strand(&self) -> Strand {
        self.query_strand
    }

    fn query_start(&self) -> u32 {
        self.query_start
    }

    fn query_end(&self) -> u32 {
        self.query_end
    }

    fn id(&self) -> u64 {
        self.id
    }
}

/// Converts a Strand to a byte representation.
fn strand_to_byte(strand: Strand) -> u8 {
    match strand {
        Strand::Plus => b'+',
        Strand::Minus => b'-',
    }
}

fn writer_error(message: impl Into<String>) -> ChainError {
    ChainError::Format {
        offset: 0,
        msg: message.into().into(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn numbers_are_written_as_the_standard_library_does() {
        let (mut out, mut expected) = (Vec::new(), String::new());
        let mut line = LineWriter::new(&mut out);
        let mut n = 0u64;
        while n < u64::MAX / 3 {
            for n in [n, n.wrapping_mul(10), u64::MAX - n] {
                line.number(n, b' ').unwrap();
                line.signed(n as i64, b'\n').unwrap();
                expected += &format!("{n} {}\n", n as i64);
            }
            n += n / 7 + 1;
        }
        let long = [b'x'; 2 * LINE_BUFFER];
        line.text(&long).unwrap();
        line.finish().unwrap();
        expected += std::str::from_utf8(&long).unwrap();
        assert_eq!(String::from_utf8(out).unwrap(), expected);
    }
}
