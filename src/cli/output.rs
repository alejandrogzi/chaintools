// Copyright (c) 2026 Alejandro Gonzales-Irribarren <alejandrxgzi@gmail.com>
// Distributed under the terms of the Apache License, Version 2.0.

//! What the commands write: the compression options and the files behind them.

use std::fs::File;
use std::io::{self, BufRead, BufReader, BufWriter, Read, Write};
use std::panic::{AssertUnwindSafe, catch_unwind, resume_unwind};
use std::path::Path;

use chaintools::io::pack::{self, Format, Packer};
use chaintools::io::storage::{Text, open_text};
use chaintools::{ChainError, StreamingReader};
use clap::{Args, ValueEnum};

use super::CliError;

/// Capacity of the buffers before plain files and behind standard input.
const BUFFER_CAPACITY: usize = 1024 * 1024;

/// The formats of `--compress`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
pub enum Method {
    /// Plain text
    None,
    /// BGZF: gzip in blocks, for every gzip reader, `tabix` and `bgzip`
    Gzip,
    /// zstd: faster, in frames with a seek table
    Zstd,
}

/// Compression options, the same for every command that writes text.
///
/// Without an option the name of the output decides: `.gz` and `.bgz` are
/// written as BGZF, `.zst` as zstd, anything else and standard output as plain
/// text.
#[derive(Debug, Clone, Copy, Default, Args)]
pub struct CompressArgs {
    #[arg(
        short = 'G',
        long = "gzip",
        help = "Compress the output as BGZF, whatever its name. Short for `--compress gzip`"
    )]
    pub gzip: bool,

    #[arg(
        long = "compress",
        value_enum,
        value_name = "FORMAT",
        help = "Compress the output in this format, whatever its name. By default the name decides: .gz and .bgz are BGZF, .zst is zstd, all else is plain text"
    )]
    pub compress: Option<Method>,

    #[arg(
        long = "compress-level",
        value_name = "N",
        help = "Compression level: 1 to 12 for gzip [default: 6], 1 to 19 for zstd [default: 1]"
    )]
    pub compress_level: Option<i32>,
}

/// How one output is written.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Encoding {
    pub format: Format,
    level: i32,
}

impl CompressArgs {
    /// How the output at `path` (`None`: standard output) is to be written.
    ///
    /// Commands call this before they read or write anything, so that options
    /// that contradict each other, or that this build cannot fulfil, leave no
    /// trace.
    pub fn encoding(&self, path: Option<&Path>) -> Result<Encoding, CliError> {
        Ok(self.encodings([path])?[0])
    }

    /// [`CompressArgs::encoding`] for a command with several outputs.
    pub fn encodings<const N: usize>(
        &self,
        paths: [Option<&Path>; N],
    ) -> Result<[Encoding; N], CliError> {
        let chosen = match (self.gzip, self.compress) {
            (true, None | Some(Method::Gzip)) | (false, Some(Method::Gzip)) => Some(Format::Bgzf),
            (true, Some(_)) => {
                return Err(CliError::Message(
                    "--gzip is short for `--compress gzip` and contradicts another --compress"
                        .to_owned(),
                ));
            }
            (false, Some(Method::None)) => Some(Format::Plain),
            (false, Some(Method::Zstd)) => Some(Format::Zstd),
            (false, None) => None,
        };
        let formats =
            paths.map(|path| chosen.unwrap_or_else(|| path.map_or(Format::Plain, Format::of_name)));
        if self.compress_level.is_some() && formats.iter().all(|&format| format == Format::Plain) {
            return Err(CliError::Message(
                "--compress-level is only for compressed output".to_owned(),
            ));
        }

        let mut encodings = formats.map(|format| Encoding { format, level: 0 });
        for (encoding, path) in encodings.iter_mut().zip(paths) {
            if encoding.format.supported().is_err() {
                return Err(self.unsupported(encoding.format, path));
            }
            encoding.level = encoding
                .format
                .level(self.compress_level)
                .map_err(CliError::Message)?;
        }
        Ok(encodings)
    }

    /// The error of a build without the feature that `format` needs.
    fn unsupported(&self, format: Format, path: Option<&Path>) -> CliError {
        let feature = if format == Format::Zstd {
            "zstd"
        } else {
            "gzip"
        };
        let wanted = match path {
            _ if self.gzip => "--gzip".to_owned(),
            Some(path) if self.compress.is_none() => {
                format!("compressed output to {}", path.display())
            }
            _ => format!("--compress {feature}"),
        };
        CliError::Message(format!(
            "{wanted} requires chaintools to be built with the `{feature}` feature"
        ))
    }
}

/// The threads this run may use: those of `--threads`.
pub fn threads() -> usize {
    rayon::current_num_threads()
}

impl Encoding {
    /// Calls `fill` with a writer into the file `path`, or into `stdout`, that
    /// compresses as this says, and completes the output.
    ///
    /// If `fill` fails, what it has written stays, and compressed output is left
    /// cut off, so that no reader takes it for whole.
    pub fn write_to<W: Write, T>(
        self,
        path: Option<&Path>,
        stdout: &mut W,
        fill: impl FnOnce(&mut dyn Write) -> Result<T, CliError>,
    ) -> Result<T, CliError> {
        match path {
            Some(path) => self.write(File::create(path)?, fill),
            None => self.write(stdout, fill),
        }
    }

    /// [`Encoding::write_to`] for something that is already open.
    pub fn write<T>(
        self,
        mut out: impl Write,
        fill: impl FnOnce(&mut dyn Write) -> Result<T, CliError>,
    ) -> Result<T, CliError> {
        self.write_on(&mut out, threads(), fill)
    }

    /// [`Encoding::write`] with a number of threads for the compression.
    pub fn write_on<T>(
        self,
        out: &mut dyn Write,
        threads: usize,
        fill: impl FnOnce(&mut dyn Write) -> Result<T, CliError>,
    ) -> Result<T, CliError> {
        if self.format == Format::Plain {
            let mut out = BufWriter::with_capacity(BUFFER_CAPACITY, out);
            let done = fill(&mut out);
            // Also after an error, which is the one to tell then.
            let flushed = out.flush();
            let done = done?;
            flushed?;
            return Ok(done);
        }
        let mut out = Packer::new(out, self.format, self.level, threads)?;
        let done = catch_unwind(AssertUnwindSafe(|| fill(&mut out)));
        if let Ok(Ok(_)) = done {
            out.finish()?;
        } else {
            let _ = out.abort();
        }
        done.unwrap_or_else(|panic| resume_unwind(panic))
    }
}

/// Opens a chain file, plain or compressed, that the threads of this run unpack.
pub fn open_chains(path: &Path) -> Result<StreamingReader<BufReader<Text>>, ChainError> {
    let (_, text) = open_text(path, threads())?;
    Ok(StreamingReader::new(BufReader::with_capacity(
        BUFFER_CAPACITY,
        text,
    )))
}

/// Standard input as text: unpacked if its first bytes say that it is compressed.
///
/// Nothing is read before a command asks for it, so commands that do not use
/// standard input never wait for it.
#[derive(Default)]
pub struct Input {
    text: Option<BufReader<Text>>,
}

impl Input {
    fn text(&mut self) -> io::Result<&mut BufReader<Text>> {
        if self.text.is_none() {
            let (_, text) = pack::reader(io::stdin(), threads())?;
            self.text = Some(BufReader::with_capacity(BUFFER_CAPACITY, text));
        }
        Ok(self.text.as_mut().expect("it is there now"))
    }
}

impl Read for Input {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        self.text()?.read(buf)
    }
}

impl BufRead for Input {
    fn fill_buf(&mut self) -> io::Result<&[u8]> {
        self.text()?.fill_buf()
    }

    fn consume(&mut self, amount: usize) {
        if let Some(text) = &mut self.text {
            text.consume(amount);
        }
    }
}
