// Copyright (c) 2026 Alejandro Gonzales-Irribarren <alejandrxgzi@gmail.com>
// Distributed under the terms of the Apache License, Version 2.0.

//! What the commands for tables share, and `convert` to a table and back.

use std::io::{BufRead, Read, Write};
use std::ops::Range;
use std::path::{Path, PathBuf};
use std::sync::{Mutex, PoisonError};

use chaintools::io::storage::open_text;
use chaintools::io::writer::LineWriter;
use chaintools::table::{Chains, Part, Place, Store, Writer, species_file};
use chaintools::{StreamItem, StreamingReader};
use clap::Args;

use super::CliError;
use super::batch::{for_chains, write_items};
use super::convert::{ConvertArgs, ConvertTarget};
use super::output::{Encoding, threads};

/// Which places of which species a command is about.
#[derive(Debug, Args)]
pub struct PlaceArgs {
    #[arg(
        short = 's',
        long = "store",
        value_name = "PATH",
        help = "Folder with the tables of one or more species, as written by `convert --to table --species`, or one .parquet file."
    )]
    pub store: PathBuf,

    #[arg(
        long = "species",
        value_name = "NAMES",
        value_delimiter = ',',
        help = "Only these species, separated by commas, in this order. By default all in the store."
    )]
    pub species: Option<Vec<String>>,

    #[arg(
        short = 'r',
        long = "region",
        value_name = "REGION",
        conflicts_with = "bed",
        help = "A sequence of the reference, or a part of it as in genome browsers: chr17:7,668,421-7,687,490 counts from 1 and includes both ends. Can be given several times."
    )]
    pub region: Vec<String>,

    #[arg(
        short = 'b',
        long = "bed",
        value_name = "PATH",
        help = "BED file with places of the reference, plain or compressed."
    )]
    pub bed: Option<PathBuf>,
}

/// Places with their names; `.` for those without.
#[derive(Default)]
pub struct Named {
    pub places: Vec<Place>,
    pub names: Vec<Vec<u8>>,
}

impl PlaceArgs {
    pub fn open(&self) -> Result<Store, CliError> {
        super::ensure_inputs_exist(&[("store", &self.store)], &[("BED", self.bed.as_deref())])?;
        Ok(Store::open(&self.store, self.species.as_deref())?)
    }

    /// The places asked for; none if there is neither a region nor a BED file.
    pub fn places(&self, store: &Store) -> Result<Named, CliError> {
        let mut named = Named::default();
        if let Some(path) = &self.bed {
            let mut text = Vec::new();
            open_text(path, threads())?.1.read_to_end(&mut text)?;
            for (n, line) in text.split(|&byte| byte == b'\n').enumerate() {
                named.bed_line(line).map_err(|reason| {
                    let reason = format!("{}, line {}: {reason}", path.display(), n + 1);
                    CliError::Message(reason)
                })?;
            }
            return Ok(named);
        }
        let mut sequences = None;
        for region in &self.region {
            let place = match span(region)? {
                Some((name, start, end)) => Place { name, start, end },
                None => {
                    if sequences.is_none() {
                        sequences = Some(store.sequences()?);
                    }
                    let name = region.as_bytes();
                    let known = sequences.iter().flatten().find(|(known, _)| known == name);
                    let Some((name, size)) = known.cloned() else {
                        return Err(CliError::Message(format!(
                            "no species has a chain on a sequence {region:?} of the reference"
                        )));
                    };
                    Place {
                        name,
                        start: 0,
                        end: size,
                    }
                }
            };
            named.places.push(place);
            named.names.push(b".".to_vec());
        }
        Ok(named)
    }
}

/// The parts of a region like `chr1:1,001-2,000`, or none if it is only a name.
fn span(region: &str) -> Result<Option<(Vec<u8>, u32, u32)>, CliError> {
    let digits =
        |text: &str| !text.is_empty() && text.bytes().all(|c| c.is_ascii_digit() || c == b',');
    // Names can have colons, as those of the HLA genes do.
    let parts = region.rsplit_once(':').and_then(|(name, span)| {
        let (first, last) = span.split_once('-').unwrap_or((span, span));
        (digits(first) && digits(last)).then_some((name, first, last))
    });
    let Some((name, first, last)) = parts else {
        return Ok(None);
    };
    let number = |text: &str| text.replace(',', "").parse::<u32>().ok();
    match (number(first), number(last)) {
        (Some(first), Some(last)) if 0 < first && first <= last => {
            Ok(Some((name.as_bytes().to_vec(), first - 1, last)))
        }
        _ => Err(CliError::Message(format!(
            "region {region:?}: it has to be like chr1:1001-2000, counted from 1"
        ))),
    }
}

impl Named {
    fn bed_line(&mut self, line: &[u8]) -> Result<(), &'static str> {
        let line = line.strip_suffix(b"\r").unwrap_or(line);
        // Fields are between tabs, or in some files between spaces.
        let tabs = line.contains(&b'\t');
        let mut fields = line
            .split(|&byte| byte == b'\t' || !tabs && byte == b' ')
            .filter(|field| tabs || !field.is_empty());
        let Some(name) = fields.next().filter(|name| !name.is_empty()) else {
            return Ok(());
        };
        if name[0] == b'#' || name == b"track" || name == b"browser" {
            return Ok(());
        }
        let mut number = || {
            std::str::from_utf8(fields.next()?)
                .ok()?
                .parse::<u32>()
                .ok()
        };
        let (Some(start), Some(end)) = (number(), number()) else {
            return Err("it has to begin with a name, a start and an end");
        };
        if start >= end {
            return Err("its end is not behind its start");
        }
        self.places.push(Place {
            name: name.to_vec(),
            start,
            end,
        });
        let name = fields.next().filter(|name| !name.is_empty());
        self.names.push(name.unwrap_or(b".").to_vec());
        Ok(())
    }
}

/// `convert --to table` and `--to chain`.
pub fn run<R: BufRead, W: Write>(
    args: &ConvertArgs,
    encoding: Encoding,
    stdin: &mut R,
    stdout: &mut W,
) -> Result<(), CliError> {
    super::ensure_inputs_exist(&[], &[("input", args.chain.as_deref())])?;
    if args.to == ConvertTarget::Table {
        to_table(args, stdin)
    } else {
        to_chain(args, encoding, stdout)
    }
}

fn to_table<R: BufRead>(args: &ConvertArgs, stdin: &mut R) -> Result<(), CliError> {
    let is_table = |path: &Path| path.extension().is_some_and(|name| name == "parquet");
    let output = match (&args.output, &args.species) {
        (Some(store), Some(_)) if is_table(store) => {
            return Err(CliError::Message(format!(
                "with --species the output is the folder of a store, not a file like {}",
                store.display()
            )));
        }
        (Some(store), Some(species)) => {
            let path = species_file(store, species)?;
            std::fs::create_dir_all(path.parent().expect("it is in a folder"))?;
            path
        }
        (Some(path), None) if is_table(path) => path.clone(),
        _ => {
            return Err(CliError::Message(
                "--to table needs an --output that ends in .parquet, or --species with the folder of a store"
                    .to_owned(),
            ));
        }
    };
    super::validate_distinct_paths("--output", &output, args.chain.as_deref())?;

    let mut writer = Writer::default();
    for_chains(
        args.chain.as_slice(),
        stdin,
        &mut std::io::sink(),
        |input| {
            log::info!(
                "convert: to=table, input={input}, output={}",
                output.display()
            )
        },
        read_part,
        |part| {
            writer.add(part);
            Ok(())
        },
    )?;
    let (chains, rows) = writer.finish(&output)?;
    super::log_summary("convert", &[("chains", chains), ("rows", rows)]);
    Ok(())
}

fn read_part(
    reader: &mut StreamingReader<&[u8]>,
    _: &mut Vec<u8>,
    part: &mut Part,
) -> Result<(), CliError> {
    while let Some(item) = reader.next_item()? {
        match item {
            StreamItem::MetaLine(line) => part.comment(&line),
            StreamItem::Header(header) => {
                let blocks = reader.read_blocks(header.offset)?;
                part.chain(&header, &blocks)?;
            }
        }
    }
    Ok(())
}

fn to_chain<W: Write>(
    args: &ConvertArgs,
    encoding: Encoding,
    stdout: &mut W,
) -> Result<(), CliError> {
    let Some(input) = &args.chain else {
        return Err(CliError::Message(
            "--to chain needs a table or a store as --chain: they cannot be read from standard input"
                .to_owned(),
        ));
    };
    let store = Store::open(input, args.species.as_ref().map(std::slice::from_ref))?;
    let [(_, table)] = store.species.as_slice() else {
        let names: Vec<&str> = store
            .species
            .iter()
            .map(|(name, _)| name.as_str())
            .collect();
        return Err(CliError::Message(format!(
            "{} has several species, choose one with --species: {}",
            input.display(),
            names.join(", ")
        )));
    };
    if let Some(output) = &args.output {
        super::validate_distinct_paths("--output", output, Some(table.path()))?;
    }
    log::info!("convert: to=chain, input={}", table.path().display());

    let chains = table.chains()?;
    encoding.write_to(args.output.as_deref(), stdout, |mut out| {
        // Comments are mostly all before the first chain.
        let mut done = 0;
        for (before, line) in table.comments() {
            let next = (before as usize).clamp(done, chains.len());
            write_chains(&chains, done..next, &mut out)?;
            writeln!(out, "{line}")?;
            done = next;
        }
        write_chains(&chains, done..chains.len(), &mut out)
    })?;
    super::log_summary("convert", &[("chains", chains.len() as u64)]);
    Ok(())
}

/// Writes some of the chains as text, on several threads.
pub fn write_chains<W: Write>(
    chains: &Chains,
    some: Range<usize>,
    out: &mut W,
) -> Result<(), CliError> {
    let failed = Mutex::new(None);
    write_items(
        some.len(),
        |n| 100 + 12 * chains.blocks(some.start + n),
        |n, text| {
            let mut out = LineWriter::new(text);
            let written = chains.get(some.start + n).and_then(|chain| {
                out.header(&chain, chain.id)?;
                out.blocks(&chain.blocks)?;
                out.finish()
            });
            if let Err(error) = written {
                let mut failed = failed.lock().unwrap_or_else(PoisonError::into_inner);
                failed.get_or_insert(error);
            }
        },
        out,
    )?;
    let failed = failed.into_inner().unwrap_or_else(PoisonError::into_inner);
    failed.map_or(Ok(()), |error| Err(error.into()))
}
