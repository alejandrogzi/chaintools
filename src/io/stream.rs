// Copyright (c) 2026 Alejandro Gonzales-Irribarren <alejandrxgzi@gmail.com>
// Distributed under the terms of the Apache License, Version 2.0.

use std::io::{BufRead, BufReader};
use std::path::Path;

use memchr::memchr;

use crate::io::storage::{default_threads, open_text};
use crate::model::block::{AbsoluteBlock, Block, absolute_to_dense_blocks};
use crate::model::chain::Strand;
use crate::model::error::ChainError;
use crate::parser::common::{
    is_blank, parse_block, parse_header_with_default_id, parse_plain_block,
};

/// Capacity of the buffered reader wrapping chain inputs.
///
/// A large buffer cuts the number of read syscalls on big chain files, which
/// matters for multi-hundred-megabyte inputs streamed line by line.
const INPUT_BUFFER_CAPACITY: usize = 1 << 20;

/// Owned chain representation for streaming mode.
///
/// Stores all data as owned `Vec<u8>` bytes instead of zero-copy references.
/// Use this when you need to process chains sequentially without keeping
/// the original file buffer in memory.
///
/// # Fields
///
/// * `score` - Alignment score
/// * `reference_name` - Reference sequence name
/// * `reference_size` - Reference sequence length
/// * `reference_strand` - Reference strand orientation
/// * `reference_start` - Reference start coordinate
/// * `reference_end` - Reference end coordinate
/// * `query_name` - Query sequence name
/// * `query_size` - Query sequence length
/// * `query_strand` - Query strand orientation
/// * `query_start` - Query start coordinate
/// * `query_end` - Query end coordinate
/// * `id` - Chain identifier
/// * `blocks` - Alignment blocks
///
/// # Examples
///
/// ```ignore
/// use chaintools::io::stream::OwnedChain;
///
/// let chain = OwnedChain {
///     score: 100,
///     reference_name: b"chr1".to_vec(),
///     reference_size: 1000,
///     reference_strand: chaintools::Strand::Plus,
///     reference_start: 0,
///     reference_end: 100,
///     query_name: b"chr2".to_vec(),
///     query_size: 1000,
///     query_strand: chaintools::Strand::Plus,
///     query_start: 0,
///     query_end: 100,
///     id: 1,
///     blocks: vec![],
/// };
/// ```
#[derive(Debug, Clone)]
pub struct OwnedChain {
    pub score: i64,
    pub reference_name: Vec<u8>,
    pub reference_size: u32,
    pub reference_strand: Strand,
    pub reference_start: u32,
    pub reference_end: u32,
    pub query_name: Vec<u8>,
    pub query_size: u32,
    pub query_strand: Strand,
    pub query_start: u32,
    pub query_end: u32,
    pub id: u64,
    pub blocks: Vec<Block>,
}

/// Header fields needed to construct an [`OwnedChain`] from absolute blocks.
///
/// The start/end span fields are derived from the first and last
/// [`AbsoluteBlock`], so callers only provide stable chain metadata here.
#[derive(Debug, Clone)]
pub struct OwnedChainParts {
    pub score: i64,
    pub reference_name: Vec<u8>,
    pub reference_size: u32,
    pub reference_strand: Strand,
    pub query_name: Vec<u8>,
    pub query_size: u32,
    pub query_strand: Strand,
    pub id: u64,
}

/// Owned chain header representation for streaming mode.
///
/// This is useful for callers that can decide whether to keep or discard a
/// record from header-level fields before parsing its block lines. Use this when
/// you only need metadata without the full chain blocks yet.
///
/// # Fields
///
/// * `offset` - Byte offset in the input stream
/// * `score` - Alignment score
/// * `reference_name` - Reference sequence name
/// * `reference_size` - Reference sequence length
/// * `reference_strand` - Reference strand orientation
/// * `reference_start` - Reference start coordinate
/// * `reference_end` - Reference end coordinate
/// * `query_name` - Query sequence name
/// * `query_size` - Query sequence length
/// * `query_strand` - Query strand orientation
/// * `query_start` - Query start coordinate
/// * `query_end` - Query end coordinate
/// * `id` - Chain identifier
#[derive(Debug, Clone)]
pub struct OwnedChainHeader {
    pub offset: usize,
    pub score: i64,
    pub reference_name: Vec<u8>,
    pub reference_size: u32,
    pub reference_strand: Strand,
    pub reference_start: u32,
    pub reference_end: u32,
    pub query_name: Vec<u8>,
    pub query_size: u32,
    pub query_strand: Strand,
    pub query_start: u32,
    pub query_end: u32,
    pub id: u64,
}

/// Next item encountered while streaming chain text.
///
/// Metadata lines are returned without their trailing newline characters.
/// Used by StreamingReader to yield either comment lines or chain headers.
///
/// # Variants
///
/// * `MetaLine` - A comment/metadata line (starting with #)
/// * `Header` - A complete chain header with metadata
///
/// # Examples
///
/// ```ignore
/// use chaintools::io::stream::{StreamingReader, StreamItem};
/// use std::io::BufReader;
///
/// let data = b"#comment\nchain 1 chr1 100 + 0 100 chr2 100 + 0 100 1\n10\n\n";
/// let reader = BufReader::new(&data[..]);
/// let mut stream = StreamingReader::new(reader);
///
/// while let Some(item) = stream.next_item()? {
///     match item {
///         StreamItem::MetaLine(line) => println!("Meta: {:?}", line),
///         StreamItem::Header(header) => println!("Chain: {}", header.score),
///     }
/// }
/// ```
#[derive(Debug, Clone)]
pub enum StreamItem {
    MetaLine(Vec<u8>),
    Header(OwnedChainHeader),
}

impl OwnedChain {
    /// Builds an owned chain from absolute alignment blocks.
    ///
    /// The chain span is derived from the first and last absolute block and the
    /// dense block list is produced by [`absolute_to_dense_blocks`].
    pub fn from_absolute_blocks(
        parts: OwnedChainParts,
        blocks: &[AbsoluteBlock],
    ) -> Result<Self, ChainError> {
        let dense_blocks = absolute_to_dense_blocks(blocks)?;
        let first = blocks
            .first()
            .expect("absolute_to_dense_blocks rejects empty block lists");
        let last = blocks
            .last()
            .expect("absolute_to_dense_blocks rejects empty block lists");

        Ok(OwnedChain {
            score: parts.score,
            reference_name: parts.reference_name,
            reference_size: parts.reference_size,
            reference_strand: parts.reference_strand,
            reference_start: first.reference_start,
            reference_end: last.reference_end,
            query_name: parts.query_name,
            query_size: parts.query_size,
            query_strand: parts.query_strand,
            query_start: first.query_start,
            query_end: last.query_end,
            id: parts.id,
            blocks: dense_blocks,
        })
    }
}

impl OwnedChainHeader {
    /// Attach parsed blocks and produce a complete owned chain.
    ///
    /// Combines the header metadata with parsed alignment blocks to create
    /// a full owned chain representation.
    ///
    /// # Arguments
    ///
    /// * `self` - Owned chain header
    /// * `blocks` - Parsed alignment blocks
    ///
    /// # Output
    ///
    /// Returns a complete `OwnedChain`
    ///
    /// # Examples
    ///
    /// ```ignore
    /// use chaintools::io::stream::{OwnedChainHeader, StreamingReader};
    /// use std::io::BufReader;
    ///
    /// let data = b"chain 1 chr1 1000 + 0 100 chr2 1000 + 0 100 1\n10\n10\n";
    /// let reader = BufReader::new(&data[..]);
    /// let mut stream = StreamingReader::new(reader);
    ///
    /// if let Some(header) = stream.next_header()? {
    ///     let blocks = stream.read_blocks(header.offset)?;
    ///     let chain = header.into_chain(blocks);
    /// }
    /// ```
    pub fn into_chain(self, blocks: Vec<Block>) -> OwnedChain {
        OwnedChain {
            score: self.score,
            reference_name: self.reference_name,
            reference_size: self.reference_size,
            reference_strand: self.reference_strand,
            reference_start: self.reference_start,
            reference_end: self.reference_end,
            query_name: self.query_name,
            query_size: self.query_size,
            query_strand: self.query_strand,
            query_start: self.query_start,
            query_end: self.query_end,
            id: self.id,
            blocks,
        }
    }
}

/// Streaming reader over any `BufRead`, suitable for stdin/pipes.
///
/// Provides low-memory sequential parsing of chain files without loading
/// the entire file into memory. Ideal for processing large files
/// via stdin/stdout pipes.
///
/// # Type Parameters
///
/// * `R` - A buffered reader type implementing `BufRead`
///
/// # Fields
///
/// * `reader` - The underlying buffered reader
/// * `buf` - Internal buffer for lines that the reader's buffer does not hold whole
/// * `offset` - Current byte offset in the input
/// * `next_id` - Counter for auto-generated chain IDs
///
/// # Examples
///
/// ```ignore
/// use std::io::BufReader;
/// use chaintools::io::stream::StreamingReader;
///
/// let data = b"chain 1 chr1 1000 + 0 1000 chr2 1000 + 0 1000 1\n10\n10\n";
/// let reader = BufReader::new(&data[..]);
/// let mut stream = StreamingReader::new(reader);
///
/// while let Some(chain) = stream.next_chain()? {
///     println!("Chain score: {}", chain.score);
/// }
/// ```
pub struct StreamingReader<R: BufRead> {
    reader: R,
    buf: Vec<u8>,
    offset: usize,
    next_id: u64,
}

impl<R: BufRead> StreamingReader<R> {
    /// Creates a new streaming reader with the given buffered reader.
    ///
    /// Initializes an internal buffer with 8KB capacity for efficient line reading
    /// and sets the byte offset to zero. Suitable for reading from stdin, pipes,
    /// or any other buffered input source.
    ///
    /// # Arguments
    ///
    /// * `reader` - A buffered reader implementing `BufRead` trait
    ///
    /// # Output
    ///
    /// Returns a new `StreamingReader<R>` instance ready to parse chain records
    ///
    /// # Examples
    ///
    /// ```ignore
    /// use std::io::BufReader;
    /// use chaintools::io::stream::StreamingReader;
    ///
    /// let data = b"chain 1 chr1 1000 + 0 1000 chr2 1000 + 0 1000 1\n10\n10\n";
    /// let reader = BufReader::new(&data[..]);
    /// let mut stream_reader = StreamingReader::new(reader);
    /// ```
    pub fn new(reader: R) -> Self {
        StreamingReader {
            reader,
            buf: Vec::with_capacity(8 * 1024),
            offset: 0,
            next_id: 1,
        }
    }

    /// Sets the next generated id used for chain headers that omit an id.
    ///
    /// Explicit ids in the input do not affect this counter. This mirrors UCSC's
    /// chain reader behavior and lets callers preserve generated-id continuity
    /// across multiple input streams when needed.
    ///
    /// # Arguments
    ///
    /// * `&mut self` - Mutable reference to the streaming reader
    /// * `next_id` - The next id to generate for headers without an explicit id
    ///
    /// # Examples
    ///
    /// ```ignore
    /// use std::io::BufReader;
    /// use chaintools::io::stream::StreamingReader;
    ///
    /// let data = b"chain 1 chr1 1000 + 0 1000 chr2 1000 + 0 1000 1\n10\n10\n";
    /// let reader = BufReader::new(&data[..]);
    /// let mut stream = StreamingReader::new(reader);
    /// stream.set_next_generated_id(100);
    /// ```
    pub fn set_next_generated_id(&mut self, next_id: u64) {
        self.next_id = next_id;
    }

    /// Sets the byte offset that the next byte of the input counts as.
    ///
    /// For readers of a part of a file whose errors and headers should tell
    /// offsets in the whole file.
    ///
    /// # Examples
    ///
    /// ```
    /// use chaintools::io::stream::StreamingReader;
    ///
    /// let file = b"##comment\nchain 1 chr1 100 + 0 10 chr2 100 + 0 10 1\n10\n\n";
    /// let mut stream = StreamingReader::new(&file[10..]);
    /// stream.set_offset(10);
    /// assert_eq!(stream.next_header()?.unwrap().offset, 10);
    /// # Ok::<(), chaintools::ChainError>(())
    /// ```
    pub fn set_offset(&mut self, offset: usize) {
        self.offset = offset;
    }

    /// Returns the next id that will be generated for a header without an id.
    ///
    /// # Arguments
    ///
    /// * `&self` - Reference to the streaming reader
    ///
    /// # Output
    ///
    /// Returns the next chain id that will be auto-generated
    ///
    /// # Examples
    ///
    /// ```ignore
    /// use std::io::BufReader;
    /// use chaintools::io::stream::StreamingReader;
    ///
    /// let data = b"chain 1 chr1 1000 + 0 1000 chr2 1000 + 0 1000 1\n10\n10\n";
    /// let reader = BufReader::new(&data[..]);
    /// let stream = StreamingReader::new(reader);
    ///
    /// assert_eq!(stream.next_generated_id(), 1);
    /// ```
    pub fn next_generated_id(&self) -> u64 {
        self.next_id
    }

    /// Pull the next chain from the stream. Returns `Ok(None)` at EOF.
    ///
    /// Reads and parses the next complete chain record from the input stream.
    /// Skips blank lines, parses the header line followed by
    /// alignment block lines until a blank line or EOF is encountered.
    /// Returns an error if a chain has no alignment blocks.
    ///
    /// # Arguments
    ///
    /// * `&mut self` - Mutable reference to the streaming reader
    ///
    /// # Output
    ///
    /// Returns `Ok(Some(OwnedChain))` when a chain is successfully parsed,
    /// `Ok(None)` when EOF is reached, or `Err(ChainError)` for parsing failures
    ///
    /// # Examples
    ///
    /// ```ignore
    /// use std::io::BufReader;
    /// use chaintools::io::stream::StreamingReader;
    ///
    /// let data = b"chain 1 chr1 1000 + 0 1000 chr2 1000 + 0 1000 1\n10\n10\n\n";
    /// let reader = BufReader::new(&data[..]);
    /// let mut stream_reader = StreamingReader::new(reader);
    ///
    /// match stream_reader.next_chain()? {
    ///     Some(chain) => println!("Found chain with score: {}", chain.score),
    ///     None => println!("No chains found"),
    /// }
    /// ```
    pub fn next_chain(&mut self) -> Result<Option<OwnedChain>, ChainError> {
        let Some(header) = self.next_header()? else {
            return Ok(None);
        };
        let offset = header.offset;
        let blocks = self.read_blocks(offset)?;
        Ok(Some(header.into_chain(blocks)))
    }

    /// Pull the next chain header from the stream. Returns `Ok(None)` at EOF.
    ///
    /// After this returns `Some`, callers must either call `read_blocks` or
    /// `skip_blocks` before requesting another header. This allows
    /// callers to decide whether to keep the record based on header-level
    /// fields before committing to parsing the block lines.
    ///
    /// # Arguments
    ///
    /// * `&mut self` - Mutable reference to the streaming reader
    ///
    /// # Output
    ///
    /// Returns `Ok(Some(OwnedChainHeader))` with header metadata, or `Ok(None)` at EOF
    ///
    /// # Examples
    ///
    /// ```ignore
    /// use std::io::BufReader;
    /// use chaintools::io::stream::StreamingReader;
    ///
    /// let data = b"chain 1 chr1 1000 + 0 100 chr2 1000 + 0 100 1\n10\n10\n";
    /// let reader = BufReader::new(&data[..]);
    /// let mut stream = StreamingReader::new(reader);
    ///
    /// while let Some(header) = stream.next_header()? {
    ///     println!("Chain score: {}", header.score);
    ///     let blocks = stream.read_blocks(header.offset)?;
    /// }
    /// ```
    pub fn next_header(&mut self) -> Result<Option<OwnedChainHeader>, ChainError> {
        while let Some(item) = self.next_item()? {
            if let StreamItem::Header(header) = item {
                return Ok(Some(header));
            }
        }
        Ok(None)
    }

    /// Pull the next metadata line or chain header from the stream.
    ///
    /// Blank lines are skipped. Metadata lines beginning with `#` are surfaced
    /// as `StreamItem::MetaLine`. Header items still require a subsequent call
    /// to `read_blocks` or `skip_blocks`.
    ///
    /// # Arguments
    ///
    /// * `&mut self` - Mutable reference to the streaming reader
    ///
    /// # Output
    ///
    /// Returns `Ok(Some(StreamItem))` with the next item, or `Ok(None)` at EOF
    ///
    /// # Examples
    ///
    /// ```ignore
    /// use std::io::BufReader;
    /// use chaintools::io::stream::{StreamingReader, StreamItem};
    ///
    /// let data = b"#meta\nchain 1 chr1 100 + 0 100 chr2 100 + 0 100 1\n10\n\n";
    /// let reader = BufReader::new(&data[..]);
    /// let mut stream = StreamingReader::new(reader);
    ///
    /// while let Some(item) = stream.next_item()? {
    ///     match item {
    ///         StreamItem::MetaLine(line) => println!("Meta: {:?}", line),
    ///         StreamItem::Header(h) => println!("Chain: {}", h.score),
    ///     }
    /// }
    /// ```
    pub fn next_item(&mut self) -> Result<Option<StreamItem>, ChainError> {
        let next_id = self.next_id;
        loop {
            let item = self.with_line(|line_start, line| {
                if is_blank(line) {
                    return Ok(None);
                }
                if line[0] == b'#' {
                    return Ok(Some((StreamItem::MetaLine(line.to_vec()), true)));
                }
                parse_header_line(line_start, line, next_id)
                    .map(|(header, own_id)| Some((StreamItem::Header(header), own_id)))
            })?;
            match item {
                None => return Ok(None),
                Some(None) => continue,
                Some(Some((item, own_id))) => {
                    if !own_id {
                        self.next_id += 1;
                    }
                    return Ok(Some(item));
                }
            }
        }
    }

    /// Read and parse block lines for the most recently returned header.
    ///
    /// Parses all block lines following the most recently returned header
    /// until a blank line or EOF. Must be called after `next_header`.
    ///
    /// # Arguments
    ///
    /// * `&mut self` - Mutable reference to the streaming reader
    /// * `header_offset` - Byte offset of the header (from the header struct)
    ///
    /// # Output
    ///
    /// Returns `Ok(Vec<Block>)` with all parsed blocks
    ///
    /// # Examples
    ///
    /// ```ignore
    /// use std::io::BufReader;
    /// use chaintools::io::stream::StreamingReader;
    ///
    /// let data = b"chain 1 chr1 1000 + 0 100 chr2 1000 + 0 100 1\n10\n10\n";
    /// let reader = BufReader::new(&data[..]);
    /// let mut stream = StreamingReader::new(reader);
    ///
    /// if let Some(header) = stream.next_header()? {
    ///     let blocks = stream.read_blocks(header.offset)?;
    ///     println!("Parsed {} blocks", blocks.len());
    /// }
    /// ```
    pub fn read_blocks(&mut self, header_offset: usize) -> Result<Vec<Block>, ChainError> {
        let mut blocks = Vec::new();
        self.read_blocks_into(header_offset, &mut blocks)?;
        Ok(blocks)
    }

    /// [`StreamingReader::read_blocks`] into a vector that is used again.
    ///
    /// What `blocks` held before is dropped. After an error it holds the blocks
    /// before the line that is wrong.
    ///
    /// # Examples
    ///
    /// ```
    /// use chaintools::io::stream::StreamingReader;
    ///
    /// let data = b"chain 1 chr1 1000 + 0 25 chr2 1000 + 0 20 1\n10\t5\t0\n10\n\n";
    /// let mut stream = StreamingReader::new(&data[..]);
    /// let mut blocks = Vec::new();
    /// while let Some(header) = stream.next_header()? {
    ///     stream.read_blocks_into(header.offset, &mut blocks)?;
    ///     assert_eq!(blocks.len(), 2);
    /// }
    /// # Ok::<(), chaintools::ChainError>(())
    /// ```
    pub fn read_blocks_into(
        &mut self,
        header_offset: usize,
        blocks: &mut Vec<Block>,
    ) -> Result<(), ChainError> {
        blocks.clear();
        loop {
            // As many usual lines as the buffer holds, then one of any kind.
            let text = filled(&mut self.reader)?;
            let mut read = 0;
            while let Some((block, length)) = parse_plain_block(&text[read..]) {
                blocks.push(block);
                read += length;
            }
            self.reader.consume(read);
            self.offset += read;

            let more = self.with_line(|line_start, line| {
                if is_blank(line) {
                    return Ok(false);
                }
                blocks.push(parse_block(line, line_start)?);
                Ok(true)
            })?;
            if more != Some(true) {
                break;
            }
        }

        if blocks.is_empty() {
            return Err(ChainError::Format {
                offset: header_offset,
                msg: "chain without any alignment blocks".into(),
            });
        }

        Ok(())
    }

    /// Skip block lines for the most recently returned header without parsing.
    ///
    /// Advances past block lines without parsing them. Use this when you
    /// have decided to discard the chain from header-level filtering.
    ///
    /// # Arguments
    ///
    /// * `&mut self` - Mutable reference to the streaming reader
    ///
    /// # Output
    ///
    /// Returns `Ok(())` on success
    ///
    /// # Examples
    ///
    /// ```ignore
    /// use std::io::BufReader;
    /// use chaintools::io::stream::StreamingReader;
    ///
    /// let data = b"chain 1 chr1 1000 + 0 100 chr2 1000 + 0 100 1\n10\n10\n";
    /// let reader = BufReader::new(&data[..]);
    /// let mut stream = StreamingReader::new(reader);
    ///
    /// while let Some(header) = stream.next_header()? {
    ///     if header.score < 100 {
    ///         stream.skip_blocks()?;
    ///         continue;
    ///     }
    ///     let blocks = stream.read_blocks(header.offset)?;
    /// }
    /// ```
    pub fn skip_blocks(&mut self) -> Result<(), ChainError> {
        while self.with_line(|_, line| Ok(!is_blank(line)))? == Some(true) {}
        Ok(())
    }

    /// Calls `f` with the byte offset of the next line and with the line itself,
    /// without its newline or carriage return.
    ///
    /// The line is only copied if it is not in the reader's buffer as a whole.
    /// Returns `None` at the end of the input.
    #[inline]
    fn with_line<T>(
        &mut self,
        f: impl FnOnce(usize, &[u8]) -> Result<T, ChainError>,
    ) -> Result<Option<T>, ChainError> {
        let start = self.offset;
        let buffered = filled(&mut self.reader)?;
        if let Some(end) = memchr(b'\n', buffered) {
            let done = f(start, trim_line(&buffered[..end]));
            self.reader.consume(end + 1);
            self.offset += end + 1;
            return done.map(Some);
        }
        self.buf.clear();
        let n = self.reader.read_until(b'\n', &mut self.buf)?;
        if n == 0 {
            return Ok(None);
        }
        self.offset += n;
        let line = self.buf.strip_suffix(b"\n").unwrap_or(&self.buf);
        f(start, trim_line(line)).map(Some)
    }
}

/// What the reader's buffer holds; more is read if that is nothing. As in
/// [`BufRead::read_until`], a signal in the middle of it is no error.
#[inline]
fn filled<R: BufRead>(reader: &mut R) -> std::io::Result<&[u8]> {
    loop {
        match reader.fill_buf() {
            Ok([]) => return Ok(&[]),
            Ok(_) => break,
            Err(error) if error.kind() == std::io::ErrorKind::Interrupted => {}
            Err(error) => return Err(error),
        }
    }
    // Only the buffer once more: the borrow checker cannot see that it may be returned above.
    reader.fill_buf()
}

/// A line without the carriage return at its end.
#[inline]
fn trim_line(line: &[u8]) -> &[u8] {
    line.strip_suffix(b"\r").unwrap_or(line)
}

/// Parses a header line; tells whether the line has an id or got `default_id`.
fn parse_header_line(
    header_offset: usize,
    header_line: &[u8],
    default_id: u64,
) -> Result<(OwnedChainHeader, bool), ChainError> {
    let (meta, has_explicit_id) =
        parse_header_with_default_id(header_line, header_offset, default_id)?;
    let reference_name = slice_name(header_line, header_offset, meta.reference_name.clone())?;
    let query_name = slice_name(header_line, header_offset, meta.query_name.clone())?;
    if !has_explicit_id && default_id == u64::MAX {
        return Err(ChainError::Format {
            offset: header_offset,
            msg: "generated chain id overflows u64".into(),
        });
    }

    let header = OwnedChainHeader {
        offset: header_offset,
        score: meta.score,
        reference_name,
        reference_size: meta.reference_size,
        reference_strand: meta.reference_strand,
        reference_start: meta.reference_start,
        reference_end: meta.reference_end,
        query_name,
        query_size: meta.query_size,
        query_strand: meta.query_strand,
        query_start: meta.query_start,
        query_end: meta.query_end,
        id: meta.id,
    };
    Ok((header, has_explicit_id))
}

impl StreamingReader<Box<dyn BufRead>> {
    /// Convenience to open a path for streaming, plain or compressed.
    ///
    /// Opens the file at the given path and creates a buffered streaming reader.
    /// Whether the file is compressed follows from its first bytes, not from its
    /// name. Returns an error if the file is compressed and this build lacks the
    /// feature for it (`gzip` or `zstd`).
    ///
    /// # Arguments
    ///
    /// * `path` - Path to the chain file (plain text, gzip, BGZF or zstd)
    ///
    /// # Output
    ///
    /// Returns `Ok(StreamingReader)` ready to parse the file, or `Err(ChainError)`
    /// if the file cannot be opened or decompression is unavailable
    ///
    /// # Examples
    ///
    /// ```ignore
    /// use chaintools::io::stream::StreamingReader;
    ///
    /// // Open a plain text chain file
    /// let mut reader = StreamingReader::from_path("example.chain")?;
    ///
    /// // Open a gzip compressed chain file (requires the gzip feature)
    /// let mut gz_reader = StreamingReader::from_path("example.chain.gz")?;
    ///
    /// while let Some(chain) = reader.next_chain()? {
    ///     println!("Processing chain: {}", chain.score);
    /// }
    /// ```
    pub fn from_path<P: AsRef<Path>>(path: P) -> Result<Self, ChainError> {
        let (_, text) = open_text(path, default_threads())?;
        Ok(StreamingReader::new(Box::new(BufReader::with_capacity(
            INPUT_BUFFER_CAPACITY,
            text,
        ))))
    }
}

/// Extracts a name slice from a line using absolute byte positions.
///
/// Converts absolute byte positions from the parser into relative positions
/// within the current line buffer, validates bounds, and returns the extracted
/// name as a new `Vec<u8>`. Returns an error if the slice would underflow or
/// exceed the line boundaries.
///
/// # Arguments
///
/// * `line` - The line buffer containing the name
/// * `line_start` - Absolute byte offset where this line starts in the input
/// * `range` - Absolute byte range of the name in the original input
///
/// # Output
///
/// Returns `Ok(Vec<u8>)` containing the extracted name bytes, or `Err(ChainError)`
/// if the slice calculation would underflow or exceed line boundaries
///
/// # Examples
///
/// ```ignore
/// use chaintools::io::stream::slice_name;
///
/// let line = b"chain 1 chr1 1000 + 0 1000 chr2 1000 + 0 1000 1";
/// let line_start = 100; // Assume this line starts at byte 100 in input
/// let name_range = 107..111; // chr1 is at bytes 107-111 in original input
///
/// let name = slice_name(line, line_start, name_range)?;
/// assert_eq!(name, b"chr1");
/// ```
fn slice_name(
    line: &[u8],
    line_start: usize,
    range: std::ops::Range<usize>,
) -> Result<Vec<u8>, ChainError> {
    let rel_start = range
        .start
        .checked_sub(line_start)
        .ok_or_else(|| ChainError::Format {
            offset: line_start,
            msg: "name slice underflow".into(),
        })?;
    let rel_end = range
        .end
        .checked_sub(line_start)
        .ok_or_else(|| ChainError::Format {
            offset: line_start,
            msg: "name slice underflow".into(),
        })?;
    if rel_end > line.len() || rel_start > rel_end {
        return Err(ChainError::Format {
            offset: line_start,
            msg: "name slice out of bounds".into(),
        });
    }
    Ok(line[rel_start..rel_end].to_vec())
}
