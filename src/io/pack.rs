// Copyright (c) 2026 Alejandro Gonzales-Irribarren <alejandrxgzi@gmail.com>
// Distributed under the terms of the Apache License, Version 2.0.

//! Compressed files, written and read on many threads.
//!
//! What an output is written as follows from its name ([`Format::of_name`]): `.gz` and `.bgz` are
//! BGZF, which every program that reads gzip reads, `.zst` is zstd, anything else is plain. What an
//! input is follows from its first bytes, never from its name.
//!
//! The text is cut into pieces of [`PIECE`] bytes, and each is compressed for itself: into 16 BGZF
//! blocks, or one zstd frame. So the pieces can be made and read on all threads, and the bytes of
//! the file do not depend on their number. A zstd file ends with the seek table of zstd's
//! "seekable format", which other readers skip. A file is cut off, and that is an error, if it has
//! no table although its first frame is a whole piece, or although a frame to skip with the word
//! `more` says that a table has to come. Other zstd files need none.
//!
//! BGZF and gzip need the `gzip` feature, zstd the `zstd` feature. Without it, writing and reading
//! such data is an error of the kind [`io::ErrorKind::Unsupported`].
//!
//! # Examples
//!
//! ```
//! # #[cfg(feature = "gzip")] {
//! use chaintools::io::pack::{Format, Packer, reader};
//! use std::io::{Cursor, Read, Write};
//! use std::path::Path;
//!
//! let format = Format::of_name(Path::new("out.chain.gz"));
//! let mut packer = Packer::new(Vec::new(), format, format.level(None).unwrap(), 4)?;
//! packer.write_all(b"text")?;
//! let packed = packer.finish()?;
//!
//! let (found, mut unpacked) = reader(Cursor::new(packed), 4)?;
//! let mut text = String::new();
//! unpacked.read_to_string(&mut text)?;
//! assert_eq!((found, text.as_str()), (Format::Bgzf, "text"));
//! # }
//! # Ok::<(), std::io::Error>(())
//! ```

// Without either feature only plain text goes through here.
#![cfg_attr(
    not(any(feature = "gzip", feature = "zstd")),
    allow(dead_code, unused_variables, unused_mut, unreachable_code)
)]

use std::collections::BTreeMap;
use std::io::{self, Read, Write};
use std::path::Path;
use std::sync::mpsc::{Receiver, Sender, SyncSender, channel, sync_channel};
use std::sync::{Arc, Mutex};
use std::thread::JoinHandle;

/// Bytes of text in a BGZF block, as `bgzip` has it.
const BLOCK: usize = 0xff00;
/// Bytes of text that are compressed at once.
pub const PIECE: usize = 16 * BLOCK;
/// The empty block at the end of every BGZF file, by which a reader knows that nothing is missing.
const BGZF_END: [u8; 28] = [
    0x1f, 0x8b, 8, 4, 0, 0, 0, 0, 0, 0xff, 6, 0, b'B', b'C', 2, 0, 0x1b, 0, 3, 0, 0, 0, 0, 0, 0, 0,
    0, 0,
];

/// The first and the last bytes of a seek table of zstd's seekable format.
const TABLE: [u8; 4] = 0x184D_2A5Eu32.to_le_bytes();
const SEEKABLE: [u8; 4] = 0x8F92_EAB1u32.to_le_bytes();
/// A frame that readers skip, with the word `more`. Programs whose frames have any length put it
/// behind the first of them: it says that a seek table has to come, so that a file that is cut
/// off between two frames is known. [`Packer`] needs none, its first frame has [`PIECE`] bytes.
const TABLE_COMES: [u8; 12] = *b"\x5D\x2A\x4D\x18\x04\0\0\0more";

/// How a file is compressed.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Format {
    /// Not at all.
    Plain,
    /// gzip in small blocks, as `bgzip` writes it.
    Bgzf,
    /// zstd in frames.
    Zstd,
}

impl Format {
    /// An error if this build lacks the feature that reads and writes this.
    pub fn supported(self) -> io::Result<()> {
        let there = match self {
            Format::Plain => true,
            Format::Bgzf => cfg!(feature = "gzip"),
            Format::Zstd => cfg!(feature = "zstd"),
        };
        if there { Ok(()) } else { Err(missing(self)) }
    }

    /// What an output of this name is written as.
    pub fn of_name(name: &Path) -> Self {
        let is = |wanted: &[&str]| {
            name.extension()
                .is_some_and(|e| wanted.iter().any(|w| e.eq_ignore_ascii_case(w)))
        };
        if is(&["gz", "bgz", "bgzf"]) {
            Format::Bgzf
        } else if is(&["zst", "zstd"]) {
            Format::Zstd
        } else {
            Format::Plain
        }
    }

    /// What a file is, by its first bytes; eighteen are enough.
    pub fn of_first_bytes(head: &[u8]) -> Self {
        // zstd's frames, or one of those that readers skip, with which `pzstd` begins.
        let skipped = head.len() >= 4 && head[0] & 0xf0 == 0x50 && head[1..4] == [0x2a, 0x4d, 0x18];
        if head.starts_with(&[0x1f, 0x8b]) {
            Format::Bgzf
        } else if skipped || head.starts_with(&[0x28, 0xb5, 0x2f, 0xfd]) {
            Format::Zstd
        } else {
            Format::Plain
        }
    }

    /// The levels that exist, and the one that is taken if none is given.
    pub fn levels(self) -> (std::ops::RangeInclusive<i32>, i32) {
        match self {
            Format::Plain => (0..=0, 0),
            Format::Bgzf => (1..=12, 6),
            Format::Zstd => (1..=19, 1),
        }
    }

    /// `level`, or the usual one; an error names those that exist.
    pub fn level(self, level: Option<i32>) -> Result<i32, String> {
        let (range, usual) = self.levels();
        match level {
            Some(level) if self != Format::Plain && !range.contains(&level) => Err(format!(
                "compression level {level}: {} has {} to {}",
                if self == Format::Bgzf { "gzip" } else { "zstd" },
                range.start(),
                range.end()
            )),
            Some(level) => Ok(level),
            None => Ok(usual),
        }
    }
}

/// The error of a build that lacks the feature for `format`.
fn missing(format: Format) -> io::Error {
    let name = if format == Format::Zstd {
        "zstd"
    } else {
        "gzip"
    };
    io::Error::new(
        io::ErrorKind::Unsupported,
        format!("{name} support disabled; enable the `{name}` feature"),
    )
}

/// Compresses pieces, one after the other.
enum Press {
    #[cfg(feature = "gzip")]
    Bgzf(libdeflater::Compressor),
    #[cfg(feature = "zstd")]
    Zstd(zstd::bulk::Compressor<'static>),
}

impl Press {
    fn new(format: Format, level: i32) -> io::Result<Self> {
        Ok(match format {
            #[cfg(feature = "zstd")]
            Format::Zstd => {
                let mut press = zstd::bulk::Compressor::new(level)?;
                press.include_checksum(true)?;
                Press::Zstd(press)
            }
            #[cfg(feature = "gzip")]
            Format::Bgzf => {
                let level = libdeflater::CompressionLvl::new(level).map_err(|_| {
                    io::Error::other(format!("gzip has no compression level {level}"))
                })?;
                Press::Bgzf(libdeflater::Compressor::new(level))
            }
            #[allow(unreachable_patterns)]
            _ => return Err(missing(format)),
        })
    }

    fn piece(&mut self, text: &[u8], out: &mut Vec<u8>) -> io::Result<()> {
        out.clear();
        match *self {
            #[cfg(feature = "gzip")]
            Press::Bgzf(ref mut press) => text
                .chunks(BLOCK)
                .for_each(|block| push_block(press, block, out)),
            #[cfg(feature = "zstd")]
            Press::Zstd(ref mut press) => {
                out.reserve(zstd::zstd_safe::compress_bound(text.len()));
                press.compress_to_buffer(text, out)?;
            }
        }
        Ok(())
    }
}

/// One BGZF block: a gzip member whose header says how long it is.
#[cfg(feature = "gzip")]
fn push_block(press: &mut libdeflater::Compressor, text: &[u8], out: &mut Vec<u8>) {
    const HEAD: usize = 18;
    const ROOM: usize = (1 << 16) - HEAD - 8;
    let at = out.len();
    out.resize(at + HEAD + ROOM, 0);
    let length = press
        .deflate_compress(text, &mut out[at + HEAD..])
        .unwrap_or_else(|_| {
            // It does not get smaller: stored as it is.
            let n = text.len() as u16;
            let stored = &mut out[at + HEAD..];
            stored[0] = 1;
            stored[1..3].copy_from_slice(&n.to_le_bytes());
            stored[3..5].copy_from_slice(&(!n).to_le_bytes());
            stored[5..5 + text.len()].copy_from_slice(text);
            5 + text.len()
        });
    out[at..at + 16].copy_from_slice(&BGZF_END[..16]);
    out[at + 16..at + HEAD].copy_from_slice(&((HEAD + length + 8 - 1) as u16).to_le_bytes());
    out.truncate(at + HEAD + length);
    out.extend_from_slice(&libdeflater::crc32(text).to_le_bytes());
    out.extend_from_slice(&(text.len() as u32).to_le_bytes());
}

type Pressed = (u64, io::Result<Vec<u8>>, Vec<u8>);

/// The threads that compress, and the pieces that are with them.
struct Crew {
    work: Option<SyncSender<(u64, Vec<u8>)>>,
    done: Receiver<Pressed>,
    threads: Vec<JoinHandle<()>>,
    /// Compressed pieces before which another is missing.
    early: BTreeMap<u64, io::Result<Vec<u8>>>,
    sent: u64,
    written: u64,
    /// Buffers to use again.
    spare: Vec<Vec<u8>>,
}

/// The beginning of a zstd frame.
const ZSTD_START: [u8; 6] = [0x28, 0xb5, 0x2f, 0xfd, 0x04, 0x58];

/// Writes text compressed into `out`. [`Packer::finish`] has to be called: only it writes the end
/// and tells whether all went well. If the text cannot be completed, [`Packer::abort`] is for it.
pub struct Packer<W: Write> {
    out: W,
    format: Format,
    piece: Vec<u8>,
    level: i32,
    threads: usize,
    alone: Option<Press>,
    /// Only there once a piece is full: a small file needs no threads.
    crew: Option<Crew>,
    /// For the seek table: compressed and plain length of every zstd frame.
    frames: Vec<[u32; 2]>,
    /// After an error the file has a hole: nothing more is written, and it cannot be finished.
    failed: bool,
    lengths: std::collections::VecDeque<u32>,
}

impl<W: Write> Packer<W> {
    /// `level` is one of [`Format::levels`]. With one thread the caller's own does the work; the
    /// file is always written by the caller's.
    pub fn new(out: W, format: Format, level: i32, threads: usize) -> io::Result<Self> {
        let mut packer = Packer {
            out,
            format,
            piece: Vec::new(),
            level,
            threads,
            alone: None,
            crew: None,
            frames: Vec::new(),
            failed: false,
            lengths: Default::default(),
        };
        if format != Format::Plain {
            packer.piece.reserve_exact(PIECE);
            packer.alone = Some(Press::new(format, level)?);
        }
        Ok(packer)
    }

    /// Starts the threads, if there are to be any and they are not there yet.
    fn start(&mut self) -> io::Result<()> {
        if self.threads <= 1 || self.crew.is_some() {
            return Ok(());
        }
        let (work, todo) = sync_channel::<(u64, Vec<u8>)>(self.threads);
        let (tell, done) = channel::<Pressed>();
        let todo = Arc::new(Mutex::new(todo));
        let mut threads = Vec::with_capacity(self.threads);
        for _ in 0..self.threads {
            let mut press = self
                .alone
                .take()
                .map_or_else(|| Press::new(self.format, self.level), Ok)?;
            let (todo, tell) = (todo.clone(), tell.clone());
            threads.push(
                std::thread::Builder::new()
                    .name("pack".to_owned())
                    .spawn(move || {
                        loop {
                            let next = todo.lock().map(|todo| todo.recv());
                            let Ok(Ok((n, text))) = next else { return };
                            let mut packed = Vec::new();
                            let made = guarded(|| press.piece(&text, &mut packed)).map(|()| packed);
                            if tell.send((n, made, text)).is_err() {
                                return;
                            }
                        }
                    })?,
            );
        }
        self.crew = Some(Crew {
            work: Some(work),
            done,
            threads,
            early: BTreeMap::new(),
            sent: 0,
            written: 0,
            spare: Vec::new(),
        });
        Ok(())
    }

    /// `result`, remembered if it is an error.
    fn noted<T>(&mut self, result: io::Result<T>) -> io::Result<T> {
        self.failed |= result.is_err();
        result
    }

    /// Writes a compressed piece, and notes it for the seek table.
    fn put(&mut self, packed: &[u8]) -> io::Result<()> {
        if let Some(plain) = self.lengths.pop_front()
            && self.format == Format::Zstd
        {
            self.frames.push([packed.len() as u32, plain]);
        }
        self.out.write_all(packed)
    }

    /// The piece that is full goes to the crew.
    fn send(&mut self) -> io::Result<()> {
        if self.piece.is_empty() {
            return Ok(());
        }
        self.lengths.push_back(self.piece.len() as u32);
        if let Some(mut press) = self.alone.take() {
            let mut packed = Vec::new();
            let made = press.piece(&self.piece, &mut packed);
            self.alone = Some(press);
            self.piece.clear();
            return made.and_then(|()| self.put(&packed));
        }
        // What is ready is written; if too much is under way, the oldest is waited for.
        let limit = self
            .crew
            .as_ref()
            .map_or(0, |crew| 3 * crew.threads.len() as u64);
        self.collect(|crew| crew.sent - crew.written >= limit)?;
        let crew = self.crew.as_mut().expect("a crew");
        let fresh = crew
            .spare
            .pop()
            .unwrap_or_else(|| Vec::with_capacity(PIECE));
        let full = std::mem::replace(&mut self.piece, fresh);
        let work = crew.work.as_ref().ok_or_else(ended)?;
        work.send((crew.sent, full)).map_err(|_| ended())?;
        crew.sent += 1;
        Ok(())
    }

    /// Writes all compressed pieces whose turn it is, and waits for more as long as `wait` says so.
    fn collect(&mut self, wait: impl Fn(&Crew) -> bool) -> io::Result<()> {
        while let Some(crew) = self.crew.as_mut() {
            let next = match crew.early.remove(&crew.written) {
                Some(next) => next,
                None => {
                    let got = if wait(crew) {
                        crew.done.recv().map_err(|_| ended())?
                    } else if let Ok(got) = crew.done.try_recv() {
                        got
                    } else {
                        return Ok(());
                    };
                    let (n, made, mut text) = got;
                    text.clear();
                    crew.spare.push(text);
                    crew.early.insert(n, made);
                    continue;
                }
            };
            crew.written += 1;
            self.put(&next?)?;
        }
        Ok(())
    }

    /// Writes what is left and the file's end, and gives back what was written into.
    pub fn finish(mut self) -> io::Result<W> {
        let ended = self.end();
        match self.noted(ended) {
            Ok(()) => Ok(self.out),
            Err(error) => {
                let _ = self.abort();
                Err(error)
            }
        }
    }

    /// For a text that is not whole, because what makes it has failed: writes all of it that is
    /// there, and then the beginning of a piece that does not go on. Without this the file could
    /// end behind a piece, which most readers take for the end of a sound file. So all of them
    /// give the text and then an error.
    ///
    /// Plain output has no such mark; it is only flushed.
    ///
    /// # Examples
    ///
    /// ```
    /// # #[cfg(feature = "gzip")] {
    /// use chaintools::io::pack::{Format, Packer, reader};
    /// use std::io::{Cursor, Read, Write};
    ///
    /// let mut packer = Packer::new(Vec::new(), Format::Bgzf, 6, 1)?;
    /// packer.write_all(b"half of the te")?;
    /// let packed = packer.abort()?;
    ///
    /// let mut text = Vec::new();
    /// assert!(reader(Cursor::new(packed), 1)?.1.read_to_end(&mut text).is_err());
    /// assert_eq!(text, b"half of the te");
    /// # }
    /// # Ok::<(), std::io::Error>(())
    /// ```
    pub fn abort(mut self) -> io::Result<W> {
        let rest = if self.failed || self.format == Format::Plain {
            Ok(())
        } else {
            self.send()
                .and_then(|()| self.collect(|crew| crew.written < crew.sent))
        };
        // Also if that went wrong: the file may end behind a piece then, too.
        let cut = self.out.write_all(match self.format {
            Format::Plain => &[],
            Format::Bgzf => &BGZF_END[..18],
            Format::Zstd => &ZSTD_START,
        });
        rest.and(cut).and_then(|()| self.out.flush())?;
        Ok(self.out)
    }

    fn end(&mut self) -> io::Result<()> {
        if self.failed {
            return Err(io::Error::other("an earlier part was not written"));
        }
        if self.format != Format::Plain {
            self.send()?;
            self.collect(|crew| crew.written < crew.sent)?;
            match self.format {
                Format::Bgzf => self.out.write_all(&BGZF_END)?,
                #[cfg(feature = "zstd")]
                Format::Zstd => {
                    if self.frames.is_empty() {
                        // An empty file would be no zstd file.
                        let empty = zstd::bulk::compress(&[], 1)?;
                        self.frames.push([empty.len() as u32, 0]);
                        self.out.write_all(&empty)?;
                    }
                    let table = seek_table(&self.frames);
                    self.out.write_all(&table)?;
                }
                _ => {}
            }
            if let Some(mut crew) = self.crew.take() {
                crew.work = None;
                crew.threads
                    .drain(..)
                    .try_for_each(|t| t.join())
                    .map_err(|_| io::Error::other("a compressing thread panicked"))?;
            }
        }
        self.out.flush()
    }
}

/// What `work` gives; a panic in it is an error, so that nobody waits for its piece.
fn guarded<T>(work: impl FnOnce() -> io::Result<T>) -> io::Result<T> {
    std::panic::catch_unwind(std::panic::AssertUnwindSafe(work)).unwrap_or_else(|_| {
        Err(io::Error::other(
            "a thread that compresses or reads panicked",
        ))
    })
}

fn cut_off() -> io::Error {
    io::Error::new(
        io::ErrorKind::UnexpectedEof,
        "cut off: the block or table that ends such a file is missing",
    )
}

fn ended() -> io::Error {
    io::Error::other("the threads that compress or read have ended")
}

#[cfg(feature = "zstd")]
/// The seek table of zstd's seekable format, version 0.1.0, as a frame that readers skip.
fn seek_table(frames: &[[u32; 2]]) -> Vec<u8> {
    let mut table = Vec::with_capacity(8 * frames.len() + 17);
    let mut push = |n: u32| table.extend_from_slice(&n.to_le_bytes());
    push(0x184D_2A5E);
    push(8 * frames.len() as u32 + 9);
    frames.iter().flatten().for_each(|&n| push(n));
    push(frames.len() as u32);
    table.push(0);
    table.extend_from_slice(&SEEKABLE);
    table
}

impl<W: Write> Write for Packer<W> {
    fn write(&mut self, text: &[u8]) -> io::Result<usize> {
        if self.failed {
            return Err(io::Error::other("an earlier part was not written"));
        }
        if self.format == Format::Plain {
            return self.out.write(text);
        }
        let n = text.len().min(PIECE - self.piece.len());
        self.piece.extend_from_slice(&text[..n]);
        if self.piece.len() == PIECE {
            let sent = self.start().and_then(|()| self.send());
            self.noted(sent)?;
        }
        Ok(n)
    }

    /// Does not end a piece: the file has to be the same however often this is called.
    fn flush(&mut self) -> io::Result<()> {
        if self.format == Format::Plain {
            self.out.flush()
        } else {
            Ok(())
        }
    }
}

/// Text, from plain, gzip, BGZF or zstd data, whatever the first bytes say.
///
/// BGZF, and zstd in frames, are read on `threads` threads, other gzip and zstd on one of their own
/// beside the caller's.
pub fn reader(
    mut from: impl Read + Send + 'static,
    threads: usize,
) -> io::Result<(Format, Box<dyn Read + Send>)> {
    let mut head = Vec::with_capacity(18);
    from.by_ref().take(18).read_to_end(&mut head)?;
    let format = Format::of_first_bytes(&head);
    format.supported()?;
    let whole = io::Cursor::new(head).chain(from);
    Ok((
        format,
        match format {
            Format::Plain => Box::new(whole),
            _ => Box::new(Unpacker::new(whole, format, threads.max(1))?),
        },
    ))
}

/// A piece of the text by its number; `None` is the end.
type Unpacked = (u64, io::Result<Option<Vec<u8>>>);

/// Reads compressed data on threads of its own.
struct Unpacker {
    /// `None` after the end or an error.
    pieces: Option<Receiver<Unpacked>>,
    early: BTreeMap<u64, io::Result<Option<Vec<u8>>>>,
    next: u64,
    now: Vec<u8>,
    at: usize,
    /// Given back for what has been read, one for each [`PIECE`] of text: no more is held than
    /// there are.
    tokens: Sender<()>,
    all: usize,
}

/// The tokens, of `all`, that a piece of `text` bytes needs.
fn weight(text: usize, all: usize) -> usize {
    text.div_ceil(PIECE).clamp(1, all)
}

impl Unpacker {
    fn new(from: impl Read + Send + 'static, format: Format, threads: usize) -> io::Result<Self> {
        let (tell, pieces) = channel::<Unpacked>();
        let (tokens, allowed) = channel::<()>();
        let all = 3 * threads + 1;
        (0..all).for_each(|_| _ = tokens.send(()));
        let (work, todo) = sync_channel::<(u64, usize, Vec<u8>)>(threads);
        let todo = Arc::new(Mutex::new(todo));
        for _ in 0..threads {
            let (todo, tell) = (todo.clone(), tell.clone());
            std::thread::Builder::new()
                .name("unpack".to_owned())
                .spawn(move || {
                    #[cfg(feature = "gzip")]
                    let mut inflate = libdeflater::Decompressor::new();
                    #[cfg(feature = "zstd")]
                    let mut unpress = zstd::zstd_safe::DCtx::create();
                    loop {
                        let next = todo.lock().map(|todo| todo.recv());
                        let Ok(Ok((n, size, packed))) = next else {
                            return;
                        };
                        let text = guarded(|| match format {
                            #[cfg(feature = "gzip")]
                            Format::Bgzf => blocks(&mut inflate, &packed, size),
                            #[cfg(feature = "zstd")]
                            Format::Zstd => frames(&mut unpress, &packed, size),
                            #[allow(unreachable_patterns)]
                            _ => Err(missing(format)),
                        });
                        if tell.send((n, text.map(Some))).is_err() {
                            return;
                        }
                    }
                })?;
        }
        std::thread::Builder::new()
            .name("unpack-read".to_owned())
            .spawn(move || {
                let mut feed = Feed {
                    n: 0,
                    allowed,
                    all,
                    work,
                    tell,
                };
                // The end is said, and only then it is one: threads that are gone are an error.
                let end = guarded(|| feed.all(from, format));
                let _ = feed.tell.send((feed.n, end.map(|()| None)));
            })?;
        Ok(Unpacker {
            pieces: Some(pieces),
            early: BTreeMap::new(),
            next: 0,
            now: Vec::new(),
            at: 0,
            tokens,
            all,
        })
    }
}

/// Cuts the compressed data into pieces that can be read alone.
struct Feed {
    n: u64,
    allowed: Receiver<()>,
    all: usize,
    work: SyncSender<(u64, usize, Vec<u8>)>,
    tell: Sender<Unpacked>,
}

impl Feed {
    /// Sends the next piece, of `text` bytes. An error: the reader wants nothing more.
    fn give(&mut self, text: usize, send: impl FnOnce(&Self) -> bool) -> io::Result<()> {
        let more = (0..weight(text, self.all)).all(|_| self.allowed.recv().is_ok()) && send(self);
        self.n += 1;
        if more { Ok(()) } else { Err(ended()) }
    }

    fn all(&mut self, from: impl Read, format: Format) -> io::Result<()> {
        const STEP: usize = 1 << 20;
        /// Text of a zstd frame that is unpacked at once; a longer one, or one that does not say
        /// how long it is, is read as it comes, on one thread.
        const LONGEST: u64 = 1 << 25;
        let mut from = io::BufReader::with_capacity(1 << 17, from);
        // What is held before `cut` was given on.
        let mut held: Vec<u8> = Vec::new();
        let mut cut = 0;
        let mut enough = false;
        let mut ended = false;
        // Whether a file of ours ends here: the empty BGZF block, or the seek table of frames as
        // [`Packer`] makes them or behind [`TABLE_COMES`].
        let mut closed = format == Format::Zstd;
        let mut first = true;
        loop {
            if !ended && !enough {
                held.drain(..std::mem::take(&mut cut));
                ended = from.by_ref().take(STEP as u64).read_to_end(&mut held)? == 0;
            }
            enough = false;
            // As many whole blocks or frames as are there.
            let (mut start, mut text) = (cut, 0);
            let mut other = false;
            while cut < held.len() {
                let rest = &held[cut..];
                let (length, size) = match format {
                    #[cfg(feature = "zstd")]
                    Format::Zstd => match (
                        zstd::zstd_safe::get_frame_content_size(rest),
                        zstd::zstd_safe::find_frame_compressed_size(rest),
                    ) {
                        (Ok(None), _) => {
                            other = true;
                            break;
                        }
                        (Ok(Some(size)), _) if size > LONGEST => {
                            other = true;
                            break;
                        }
                        (Ok(Some(size)), Ok(length)) => (length, size as usize),
                        _ => break,
                    },
                    _ => match block_length(rest) {
                        Block::Whole(length) => (length, word(&rest[length - 4..]) as usize),
                        Block::Cut => break,
                        Block::Other => {
                            other = true;
                            break;
                        }
                    },
                };
                match format {
                    Format::Zstd if size == PIECE && first => closed = false,
                    Format::Zstd if rest[..length] == TABLE_COMES => closed = false,
                    Format::Zstd => closed |= rest[..length].ends_with(&SEEKABLE),
                    _ => closed = rest[..length] == BGZF_END,
                }
                first = false;
                cut += length;
                text += size;
                if text >= PIECE {
                    let piece = held[start..cut].to_vec();
                    self.give(text, |feed| feed.work.send((feed.n, text, piece)).is_ok())?;
                    (start, text) = (cut, 0);
                }
            }
            if cut > start {
                let piece = held[start..cut].to_vec();
                self.give(text, |feed| feed.work.send((feed.n, text, piece)).is_ok())?;
            }
            if cut == held.len() && ended {
                return if closed { Ok(()) } else { Err(cut_off()) };
            }
            let is_long = format == Format::Zstd && held.len() - cut > LONGEST as usize;
            if other || ended || is_long {
                // Not in small blocks or frames, or cut off: the usual readers, which also say what
                // is wrong.
                match format {
                    #[cfg(feature = "gzip")]
                    Format::Bgzf => {
                        held.drain(..cut);
                        let rest = io::Cursor::new(held).chain(from);
                        return self.stream(flate2::read::MultiGzDecoder::new(rest));
                    }
                    #[cfg(feature = "zstd")]
                    Format::Zstd => {
                        // Only this frame: those behind it can be short again, and say whether
                        // the file is whole.
                        let mut rest = io::Cursor::new(&held[cut..]).chain(&mut from);
                        if is_long && held[cut..].starts_with(&TABLE) {
                            // The table of a very large file is long too. Only its end is looked at.
                            let (mut head, mut last) = ([0; 8], [0; 4]);
                            rest.read_exact(&mut head)?;
                            let length = u64::from(word(&head[4..])) - last.len() as u64;
                            io::copy(&mut rest.by_ref().take(length), &mut io::sink())?;
                            rest.read_exact(&mut last).map_err(|_| cut_off())?;
                            closed |= last == SEEKABLE;
                        } else {
                            let frame = zstd::stream::read::Decoder::with_buffer(&mut rest)?;
                            self.stream(frame.single_frame())?;
                        }
                        cut += rest.get_ref().0.position() as usize;
                        (first, enough) = (false, true);
                    }
                    #[allow(unreachable_patterns)]
                    _ => return Err(missing(format)),
                }
            }
        }
    }

    fn stream(&mut self, mut text: impl Read) -> io::Result<()> {
        loop {
            let mut piece = Vec::with_capacity(PIECE);
            let read = text.by_ref().take(PIECE as u64).read_to_end(&mut piece);
            let last = piece.len() < PIECE;
            if !piece.is_empty() {
                self.give(piece.len(), |feed| {
                    feed.tell.send((feed.n, Ok(Some(piece)))).is_ok()
                })?;
            }
            read?;
            if last {
                return Ok(());
            }
        }
    }
}

enum Block {
    Whole(usize),
    /// Its end is not there yet.
    Cut,
    /// A gzip member that is no BGZF block, or no gzip at all.
    Other,
}

fn block_length(data: &[u8]) -> Block {
    let start = data.len().min(16);
    if data[..start.min(4)] != BGZF_END[..start.min(4)]
        || (start == 16 && data[10..16] != BGZF_END[10..16])
    {
        return Block::Other;
    }
    if data.len() < 18 {
        return Block::Cut;
    }
    let length = usize::from(u16::from_le_bytes([data[16], data[17]])) + 1;
    if length < 26 {
        Block::Other
    } else if data.len() < length {
        Block::Cut
    } else {
        Block::Whole(length)
    }
}

fn word(at: &[u8]) -> u32 {
    u32::from_le_bytes([at[0], at[1], at[2], at[3]])
}

/// The text, of `size` bytes, of whole BGZF blocks.
#[cfg(feature = "gzip")]
fn blocks(
    inflate: &mut libdeflater::Decompressor,
    mut data: &[u8],
    size: usize,
) -> io::Result<Vec<u8>> {
    let bad = |what: String| {
        io::Error::new(
            io::ErrorKind::InvalidData,
            format!("damaged BGZF block: {what}"),
        )
    };
    // Each block has 64 KB at most, whatever it says.
    let mut text = Vec::with_capacity(size.min(2 * PIECE));
    while let Block::Whole(length) = block_length(data) {
        let (block, rest) = data.split_at(length);
        let (packed, tail) = block[18..].split_at(length - 26);
        let size = word(&tail[4..]) as usize;
        if size > 1 << 16 {
            return Err(bad(format!("{size} bytes of text")));
        }
        let at = text.len();
        text.resize(at + size, 0);
        let got = inflate
            .deflate_decompress(packed, &mut text[at..])
            .map_err(|e| bad(e.to_string()))?;
        if got != size || libdeflater::crc32(&text[at..]) != word(tail) {
            return Err(bad("its checksum is another".to_owned()));
        }
        data = rest;
    }
    Ok(text)
}

/// The text, of `size` bytes, of whole zstd frames.
#[cfg(feature = "zstd")]
fn frames(
    unpress: &mut zstd::zstd_safe::DCtx<'_>,
    data: &[u8],
    size: usize,
) -> io::Result<Vec<u8>> {
    let mut text = Vec::with_capacity(size);
    unpress
        .decompress(&mut text, data)
        .map_err(|code| io::Error::other(zstd::zstd_safe::get_error_name(code)))?;
    if text.len() == size {
        Ok(text)
    } else {
        Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "a zstd frame is shorter than it says",
        ))
    }
}

impl Read for Unpacker {
    fn read(&mut self, into: &mut [u8]) -> io::Result<usize> {
        while self.at == self.now.len() && !into.is_empty() {
            let Some(pieces) = &self.pieces else {
                return Ok(0);
            };
            match self.early.remove(&self.next) {
                Some(Ok(Some(piece))) => {
                    (0..weight(piece.len(), self.all)).for_each(|_| _ = self.tokens.send(()));
                    self.now = piece;
                    self.at = 0;
                    self.next += 1;
                }
                Some(Ok(None)) => self.pieces = None,
                Some(Err(e)) => {
                    self.pieces = None;
                    return Err(e);
                }
                None => match pieces.recv() {
                    Ok((n, piece)) => _ = self.early.insert(n, piece),
                    Err(_) => {
                        self.pieces = None;
                        return Err(ended());
                    }
                },
            }
        }
        let n = into.len().min(self.now.len() - self.at);
        into[..n].copy_from_slice(&self.now[self.at..self.at + n]);
        self.at += n;
        Ok(n)
    }
}
