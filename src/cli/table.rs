// Copyright (c) 2026 Alejandro Gonzales-Irribarren <alejandrxgzi@gmail.com>
// Distributed under the terms of the Apache License, Version 2.0.

//! What the commands for tables share, and `convert` to a table and back.

use std::io::{BufRead, Read, Write};
use std::ops::Range;
use std::path::{Path, PathBuf};
use std::sync::{Mutex, PoisonError};

use chaintools::io::storage::open_text;
use chaintools::io::writer::LineWriter;
use chaintools::seq::align::SegmentSet;
use chaintools::table::{
    Chains, Layer, NetInfo, NetInfos, Part, Place, SegmentSets, Store, Table, Writer, layer_file,
    read_net_info,
};
use chaintools::{ChainError, OwnedChain, StreamItem, StreamingReader, cut_chain};
use clap::Args;

use super::CliError;
use super::align::{LayerName, Output};
use super::batch::{for_chains, write_items};
use super::convert::{ConvertArgs, ConvertTarget, for_each_chain};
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
        long = "layer",
        value_name = "LAYER",
        value_enum,
        default_value_t = LayerName::Chains,
        help = "Which table of each species: all its chains, or the net layer, the parts of them that a net uses."
    )]
    pub layer: LayerName,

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

impl From<LayerName> for Layer {
    fn from(name: LayerName) -> Self {
        match name {
            LayerName::Chains => Layer::Chains,
            LayerName::Net => Layer::Net,
        }
    }
}

/// Opens a layer of a store, and tells of species that have only the other one.
pub fn open_store(
    path: &Path,
    layer: LayerName,
    only: Option<&[String]>,
) -> Result<Store, CliError> {
    let store = Store::open_layer(path, layer.into(), only)?;
    if only.is_none() && path.is_dir() {
        let other = match layer {
            LayerName::Chains => Layer::Net,
            LayerName::Net => Layer::Chains,
        };
        let others = Store::layer_files(path, other, None).unwrap_or_default();
        let known = |name: &str| store.species.iter().any(|(species, _)| species == name);
        let missing: Vec<&str> = others
            .iter()
            .map(|(name, _)| name.as_str())
            .filter(|name| !known(name))
            .collect();
        if !missing.is_empty() {
            log::warn!(
                "species with a table of the layer `{other}` only are left out: {}",
                missing.join(", ")
            );
        }
    }
    Ok(store)
}

impl PlaceArgs {
    pub fn open(&self) -> Result<Store, CliError> {
        super::ensure_inputs_exist(&[("store", &self.store)], &[("BED", self.bed.as_deref())])?;
        open_store(&self.store, self.layer, self.species.as_deref())
    }

    /// Fails if the output is a table of the store or the BED file.
    pub fn check_output(&self, store: &Store, output: Option<&Path>) -> Result<(), CliError> {
        let Some(output) = output else { return Ok(()) };
        let tables = store.species.iter();
        let tables = tables.map(|(_, table)| ("table", Some(table.path())));
        let inputs: Vec<_> = tables.chain([("BED", self.bed.as_deref())]).collect();
        super::validate_distinct_paths("--output", output, &inputs)
    }

    /// Whether only some places are asked for.
    pub fn is_somewhere(&self) -> bool {
        !self.region.is_empty() || self.bed.is_some()
    }

    /// The places asked for; none if there is neither a region nor a BED file.
    pub fn places(&self, store: &Store) -> Result<Named, CliError> {
        Named::read(&self.region, self.bed.as_deref(), || store.sequences())
    }
}

impl Named {
    /// Places as regions or in a BED file. `find` gives the sequences of the
    /// reference with their sizes, for regions that are only a name.
    pub fn read(
        regions: &[String],
        bed: Option<&Path>,
        find: impl Fn() -> Result<Vec<(Vec<u8>, u32)>, ChainError>,
    ) -> Result<Self, CliError> {
        let mut named = Named::default();
        if let Some(path) = bed {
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
        for region in regions {
            let place = match span(region)? {
                Some((name, start, end)) => Place { name, start, end },
                None => {
                    if sequences.is_none() {
                        sequences = Some(find()?);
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
    // Names can have colons and numbers behind them, like HLA-A*01:01:01:01.
    let parts = region.rsplit_once(':').and_then(|(name, span)| {
        let (first, last) = span.split_once('-')?;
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
    let layer = Layer::from(args.align.layer);
    let info = match (&args.align.net_info, layer) {
        (Some(path), Layer::Net) => {
            super::ensure_inputs_exist(&[("net information", path)], &[])?;
            let mut text = Vec::new();
            open_text(path, threads())?.1.read_to_end(&mut text)?;
            read_net_info(&text)
                .map_err(|error| CliError::Message(format!("{}: {error}", path.display())))?
        }
        (None, Layer::Net) => {
            return Err(CliError::Message(
                "--layer net needs --net-info, what the net says of each chain: \
                 `netools subset --split-on-insert --net-info` writes both files"
                    .to_owned(),
            ));
        }
        (Some(_), Layer::Chains) => {
            return Err(CliError::Message(
                "--net-info is only for --layer net".to_owned(),
            ));
        }
        (None, Layer::Chains) => NetInfos::default(),
    };
    let is_table = |path: &Path| path.extension().is_some_and(|name| name == "parquet");
    let output = match (&args.output, &args.species) {
        (Some(store), Some(_)) if is_table(store) => {
            return Err(CliError::Message(format!(
                "with --species the output is the folder of a store, not a file like {}",
                store.display()
            )));
        }
        (Some(store), Some(species)) => {
            let path = layer_file(store, species, layer)?;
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
    let inputs = [
        ("chain", args.chain.as_deref()),
        ("net", args.align.net_info.as_deref()),
    ];
    super::validate_distinct_paths("--output", &output, &inputs)?;

    let mut writer = Writer::new(layer);
    let mut infos = info.chains.iter();
    writer.net_comments(info.comments.clone());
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
        |mut part: Part| {
            if layer == Layer::Net {
                describe(&mut part, &mut infos)?;
            }
            writer.add(part);
            Ok(())
        },
    )?;
    let more = infos.len();
    if more > 0 {
        return Err(CliError::Message(format!(
            "the net information is of {} chains, but the input has {}",
            info.chains.len(),
            info.chains.len() - more
        )));
    }
    let (chains, rows) = writer.finish(&output)?;
    super::log_summary("convert", &[("chains", chains), ("rows", rows)]);
    Ok(())
}

/// Adds what the net says of the chains of a part, which are the next in `infos`.
fn describe<'a>(
    part: &mut Part,
    infos: &mut impl Iterator<Item = &'a (u64, NetInfo)>,
) -> Result<(), CliError> {
    let ids: Vec<u64> = part.ids().collect();
    for id in ids {
        match infos.next() {
            Some((known, info)) if *known == id => part.net(*info),
            Some((known, _)) => {
                return Err(CliError::Message(format!(
                    "the net information is not of these chains: it has id {known} where the input has chain {id}"
                )));
            }
            None => {
                return Err(CliError::Message(
                    "the input has more chains than the net information".to_owned(),
                ));
            }
        }
    }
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
    let table = one_table(args, input)?;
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

/// The table of the one species that `convert` reads.
pub(super) fn one_table(args: &ConvertArgs, input: &Path) -> Result<Table, CliError> {
    let only = args.species.as_ref().map(std::slice::from_ref);
    let store = Store::open_layer(input, args.align.layer.into(), only)?;
    let names: Vec<&str> = store
        .species
        .iter()
        .map(|(name, _)| name.as_str())
        .collect();
    if names.len() != 1 {
        return Err(CliError::Message(format!(
            "{} has several species, choose one with --species: {}",
            input.display(),
            names.join(", ")
        )));
    }
    let (_, table) = store.species.into_iter().next().expect("it has one");
    if let Some(output) = &args.output {
        let input = [("table", Some(table.path()))];
        super::validate_distinct_paths("--output", output, &input)?;
    }
    Ok(table)
}

/// `convert --to maf` and `--to paf` from a table, or at some places.
///
/// A whole table gives the same as the chain file that it was made of. With places
/// the alignments are in the order of these.
pub fn convert_places<R: BufRead>(
    args: &ConvertArgs,
    output: &mut Output,
    stdin: &mut R,
    out: &mut dyn Write,
) -> Result<(), CliError> {
    let align = &args.align;
    let (max_gap, sorts) = (align.max_gap(), align.sorts());
    let places = |find: &dyn Fn() -> Result<Vec<(Vec<u8>, u32)>, ChainError>| {
        let named = Named::read(&align.region, align.bed.as_deref(), find)?;
        Ok::<_, CliError>(Place::joined(named.places))
    };
    if !args.is_from_table() {
        // The names in the file are not known yet, nor are their sizes.
        let whole = |region: &String| match span(region) {
            Ok(None) => format!("{region}:1-{}", u32::MAX),
            _ => region.clone(),
        };
        let regions: Vec<String> = align.region.iter().map(whole).collect();
        let named = Named::read(&regions, align.bed.as_deref(), || Ok(Vec::new()))?;
        return cut_file(args, &Place::joined(named.places), output, stdin, out);
    }
    let table = one_table(args, args.chain.as_deref().expect("it is a table"))?;
    if align.kent_compat {
        // `netToAxt` passes them on, and so do the programs after it.
        for line in table.net_comments() {
            writeln!(out, "{line}")?;
        }
    }
    if !align.has_places() && !sorts {
        let chains = table.chains()?;
        return output.stream(out, |add| {
            (0..chains.len()).try_for_each(|n| add(chains.get(n)?))
        });
    }
    let places = if align.has_places() {
        places(&|| table.sequences())?
    } else {
        let whole = table.sequences()?.into_iter();
        let whole = whole.map(|(name, end)| Place {
            name,
            start: 0,
            end,
        });
        whole.collect()
    };
    for set in SegmentSets::new(&table, places, max_gap, sorts) {
        let set = set?;
        output.chains += set.chains.len() as u64;
        output.write(&set.segments, out)?;
    }
    if output.records == 0 {
        log::warn!("convert: no alignment at any of the places");
    }
    Ok(())
}

/// The chains of a file at some places, which are sorted and share no base. The
/// file is read as a whole.
fn cut_file<R: BufRead>(
    args: &ConvertArgs,
    places: &[Place],
    output: &mut Output,
    stdin: &mut R,
    out: &mut dyn Write,
) -> Result<(), CliError> {
    let mut parts: Vec<(usize, OwnedChain)> = Vec::new();
    for_each_chain(args, stdin, |chain, offset| {
        super::validate_block_spans(&chain, offset)?;
        let first = places.partition_point(|place| {
            (place.name.as_slice(), place.end)
                <= (chain.reference_name.as_slice(), chain.reference_start)
        });
        for (n, place) in places.iter().enumerate().skip(first) {
            if place.name != chain.reference_name || place.start >= chain.reference_end {
                break;
            }
            if let Some(part) = cut_chain(&chain, place.start..place.end)? {
                parts.push((n, part));
            }
        }
        Ok(())
    })?;
    // Within a place they stay in the order of the file.
    parts.sort_by_key(|(place, _)| *place);
    output.chains = parts.len() as u64;
    let mut set = SegmentSet::default();
    for (_, part) in parts {
        set.add(part, args.align.max_gap())?;
    }
    if args.align.sorts() {
        set.sort();
    }
    output.write(&set, out)?;
    if output.records == 0 {
        log::warn!("convert: no alignment at any of the places");
    }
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
