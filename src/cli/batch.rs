// Copyright (c) 2026 Alejandro Gonzales-Irribarren <alejandrxgzi@gmail.com>
// Distributed under the terms of the Apache License, Version 2.0.

//! Chain text in pieces, worked on in parallel, with the results in order.
//!
//! The input is cut behind blank lines, so every piece holds whole chains and can
//! be read by a [`StreamingReader`] of its own. What depends on the chains before,
//! which is generated ids and the offsets in error messages, cannot be known ahead:
//! such a piece is worked on once more when it is its turn. A usual file has none.
//! No more than two pieces for each thread are in memory, and fewer if they are long.

use std::collections::VecDeque;
use std::io::{BufRead, Read, Write};
use std::ops::Range;
use std::panic::{AssertUnwindSafe, catch_unwind, resume_unwind};
use std::path::PathBuf;
use std::sync::mpsc::channel;

use chaintools::io::storage::open_text;
use chaintools::{ChainError, StreamingReader};

use super::CliError;
use super::output::threads;

/// The text that is read at once. A longer chain makes a longer piece.
const PIECE: usize = 1 << 20;

/// No further piece is begun while those under way take this much each on average,
/// with the text made of them. That is twice what pieces of [`PIECE`] bytes take, so
/// only chains of a million blocks come that far.
const MOST: usize = 4 * PIECE;

/// Empties a buffer that is used again. One that a long chain has made large is
/// given back: in time all buffers would become as large.
fn empty(buffer: &mut Vec<u8>) {
    buffer.clear();
    buffer.shrink_to(2 * PIECE);
}

/// Text of whole chains.
#[derive(Default)]
struct Piece {
    text: Vec<u8>,
    /// Where the text begins in the input.
    offset: usize,
    /// What was made of it ahead of its turn.
    out: Vec<u8>,
}

/// Cuts an input into pieces.
struct Cutter<R> {
    input: R,
    /// What was read behind the last cut.
    rest: Vec<u8>,
    offset: usize,
    ended: bool,
    /// Damage of the input behind the text read so far.
    error: Option<ChainError>,
}

impl<R: Read> Cutter<R> {
    fn new(input: R) -> Self {
        Cutter {
            input,
            rest: Vec::new(),
            offset: 0,
            ended: false,
            error: None,
        }
    }

    /// Tells of damage, after the last piece.
    fn finish(self) -> Result<(), CliError> {
        self.error.map_or(Ok(()), |error| Err(error.into()))
    }

    /// Fills `piece` with the next text; `false` if there is none.
    fn next(&mut self, piece: &mut Piece) -> bool {
        piece.text.clear();
        if self.error.is_some() {
            return false;
        }
        piece.text.append(&mut self.rest);
        piece.offset = self.offset;
        let mut searched = 0;
        while !self.ended {
            let wanted = PIECE as u64;
            piece.text.reserve(PIECE + 1);
            match self
                .input
                .by_ref()
                .take(wanted)
                .read_to_end(&mut piece.text)
            {
                Ok(read) => self.ended = (read as u64) < wanted,
                Err(error) => {
                    self.ended = true;
                    self.error = Some(error.into());
                }
            }
            // The end of a sound input ends its last chain. Damage does not: as if
            // read line by line, the chain that it cuts is never seen as whole.
            if self.ended && self.error.is_none() {
                break;
            }
            let mut cut = last_blank_line(&piece.text, searched);
            cut += comments(&piece.text[cut..]);
            if cut > 0 {
                self.rest.extend_from_slice(&piece.text[cut..]);
                piece.text.truncate(cut);
                break;
            }
            searched = piece.text.len();
            if self.ended {
                piece.text.clear();
            }
        }
        self.offset += piece.text.len();
        !piece.text.is_empty()
    }
}

/// The end of the last blank line of `text`, or 0. The lines before `searched` are
/// known not to be blank, except for the one that `searched` is in.
fn last_blank_line(text: &[u8], searched: usize) -> usize {
    let Some(mut end) = memchr::memrchr(b'\n', text) else {
        return 0;
    };
    while let Some(start) = memchr::memrchr(b'\n', &text[..end]) {
        if text[start + 1..end]
            .iter()
            .all(|byte| byte.is_ascii_whitespace())
        {
            return end + 1;
        }
        if start < searched {
            return 0;
        }
        end = start;
    }
    0
}

/// The end of the comment lines that `text` begins with. Behind a blank line, and at
/// the start of a file, they are between chains, so the text can be cut behind them.
fn comments(text: &[u8]) -> usize {
    let mut end = 0;
    while text.get(end) == Some(&b'#')
        && let Some(length) = memchr::memchr(b'\n', &text[end..])
    {
        end += length + 1;
    }
    end
}

/// Reads chains from every input, or from `stdin` if there is none, and writes
/// what `work` makes of them to `out`.
///
/// `work` gets a reader of some of the chains, a buffer for its text and a fresh
/// tally. It runs on several threads and in any order, and again where the outcome
/// depends on what was before, so it must have no other effects. The texts and
/// the tallies are handed on in the order of the input; after an error also the
/// text and the tally of the chains before it. `begin` is called before each input.
pub fn for_chains<R, W, T>(
    inputs: &[PathBuf],
    stdin: &mut R,
    out: &mut W,
    begin: impl Fn(&str),
    work: impl Fn(&mut StreamingReader<&[u8]>, &mut Vec<u8>, &mut T) -> Result<(), CliError> + Sync,
    mut add: impl FnMut(T) -> Result<(), CliError>,
) -> Result<(), CliError>
where
    R: BufRead,
    W: Write,
    T: Default + Send,
{
    let mut next_id = 1;
    let ahead = |piece: &mut Piece| {
        let mut reader = StreamingReader::new(piece.text.as_slice());
        let mut tally = T::default();
        // As long as the input, for most commands.
        piece.out.reserve(piece.text.len() + piece.text.len() / 8);
        let done = work(&mut reader, &mut piece.out, &mut tally);
        // An error has to wait for its turn, and so do ids that go on from before.
        (done.is_ok() && reader.next_generated_id() == 1).then_some(tally)
    };
    let size = |piece: &Piece| piece.text.len() + piece.out.len().max(piece.text.len());
    let mut in_turn = |piece: &mut Piece, made: Option<T>| {
        if let Some(tally) = made {
            out.write_all(&piece.out)?;
            empty(&mut piece.text);
            empty(&mut piece.out);
            return add(tally);
        }
        let mut reader = StreamingReader::new(piece.text.as_slice());
        reader.set_offset(piece.offset);
        reader.set_next_generated_id(next_id);
        let mut tally = T::default();
        piece.out.clear();
        let done = work(&mut reader, &mut piece.out, &mut tally);
        next_id = reader.next_generated_id();
        out.write_all(&piece.out)?;
        empty(&mut piece.text);
        empty(&mut piece.out);
        add(tally)?;
        done
    };

    if inputs.is_empty() {
        begin("<stdin>");
        let mut cutter = Cutter::new(stdin);
        in_order(|piece| cutter.next(piece), size, &ahead, &mut in_turn)?;
        return cutter.finish();
    }
    for input in inputs {
        begin(&input.display().to_string());
        let mut cutter = Cutter::new(open_text(input, threads())?.1);
        in_order(|piece| cutter.next(piece), size, &ahead, &mut in_turn)?;
        cutter.finish()?;
    }
    Ok(())
}

/// Works on pieces in parallel and takes them in order.
///
/// `next` fills a piece, or returns `false` if there is no more. `ahead` runs for
/// each on any thread, `in_turn` on this one, in order, with what `ahead` returned.
/// `size` tells the bytes that a piece takes, before and after it was worked on.
/// Pieces are used again. One thread, or a single piece, needs no other threads.
pub fn in_order<P, T>(
    mut next: impl FnMut(&mut P) -> bool,
    size: impl Fn(&P) -> usize,
    ahead: &(impl Fn(&mut P) -> T + Sync),
    mut in_turn: impl FnMut(&mut P, T) -> Result<(), CliError>,
) -> Result<(), CliError>
where
    P: Default + Send,
    T: Send,
{
    let alone = threads() == 1;
    let limit = 2 * threads();
    let mut piece = P::default();
    let mut there = next(&mut piece);
    let (tell, done) = channel::<(usize, P, std::thread::Result<T>)>();
    rayon::in_place_scope_fifo(|scope| {
        // The bytes that each takes, and once it is done the piece.
        type UnderWay<P, T> = (usize, Option<(P, std::thread::Result<T>)>);
        let mut under_way: VecDeque<UnderWay<P, T>> = VecDeque::new();
        let mut bytes = 0;
        let mut first = 0;
        let mut spare = Vec::new();
        loop {
            // First what is done, so that it makes room.
            while let Some((takes, this)) = under_way.pop_front() {
                let Some((mut this, made)) = this else {
                    under_way.push_front((takes, None));
                    break;
                };
                first += 1;
                bytes -= takes;
                let made = made.unwrap_or_else(|panic| resume_unwind(panic));
                in_turn(&mut this, made)?;
                spare.push(this);
            }
            while there && under_way.len() < limit && bytes < limit * MOST {
                let mut this = std::mem::replace(&mut piece, spare.pop().unwrap_or_default());
                there = next(&mut piece);
                if alone || !there && under_way.is_empty() {
                    let made = ahead(&mut this);
                    in_turn(&mut this, made)?;
                    spare.push(this);
                    continue;
                }
                let (n, tell, takes) = (first + under_way.len(), tell.clone(), size(&this));
                scope.spawn_fifo(move |_| {
                    // A panic goes on when the piece has its turn.
                    let made = catch_unwind(AssertUnwindSafe(|| ahead(&mut this)));
                    let _ = tell.send((n, this, made));
                });
                under_way.push_back((takes, None));
                bytes += takes;
            }
            if !under_way.is_empty() {
                let (n, this, made) = done.recv().expect("every piece comes back");
                let takes = size(&this);
                bytes = bytes + takes - under_way[n - first].0;
                under_way[n - first] = (takes, Some((this, made)));
            } else if !there {
                return Ok(());
            }
        }
    })
}

/// Writes `count` items in order, collecting their texts on several threads.
///
/// `fill` appends the text of an item, which is about as long as `length` says.
pub fn write_items<W: Write>(
    count: usize,
    length: impl Fn(usize) -> usize,
    fill: impl Fn(usize, &mut Vec<u8>) + Sync,
    writer: &mut W,
) -> Result<(), CliError> {
    let fill = |n: usize, text: &mut Vec<u8>| {
        fill(n, text);
        Ok(())
    };
    try_write_items(count, length, fill, writer)
}

/// [`write_items`] for items that can fail. What comes before the first that does is
/// written.
pub fn try_write_items<W: Write>(
    count: usize,
    length: impl Fn(usize) -> usize,
    fill: impl Fn(usize, &mut Vec<u8>) -> Result<(), CliError> + Sync,
    writer: &mut W,
) -> Result<(), CliError> {
    /// Some of the items, and the bytes of their text.
    #[derive(Default)]
    struct Items {
        numbers: Range<usize>,
        bytes: usize,
        out: Vec<u8>,
    }
    let mut next = 0;
    in_order(
        |items: &mut Items| {
            let first = next;
            items.bytes = 0;
            while next < count && items.bytes < PIECE {
                items.bytes += length(next);
                next += 1;
            }
            items.numbers = first..next;
            first < next
        },
        |items| items.bytes,
        &|items: &mut Items| {
            items.out.reserve(items.bytes);
            items.numbers.clone().try_for_each(|n| {
                let before = items.out.len();
                let filled = fill(n, &mut items.out);
                if filled.is_err() {
                    items.out.truncate(before);
                }
                filled
            })
        },
        |items, filled| {
            writer.write_all(&items.out)?;
            empty(&mut items.out);
            filled
        },
    )
}
