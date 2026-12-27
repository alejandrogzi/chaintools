// Copyright (c) 2026 Alejandro Gonzales-Irribarren <alejandrxgzi@gmail.com>
// Distributed under the terms of the Apache License, Version 2.0.

//! What the commands for tables share, and `convert` to a table and back.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::io::{BufRead, BufReader, Read, Write};
use std::ops::Range;
use std::path::{Path, PathBuf};
use std::sync::{Mutex, PoisonError};

use chaintools::io::storage::open_text;
use chaintools::io::writer::LineWriter;
use chaintools::seq::align::SegmentSet;
use chaintools::seq::genome::Genome;
use chaintools::table::{
    Chains, Layer, NetInfo, NetInfos, Part, Place, SegmentSets, Store, Table, Writer, layer_file,
    read_net_info,
};
use chaintools::{ChainError, OwnedChain, StreamItem, StreamingReader, cut_chain};
use clap::Args;

use super::CliError;
use super::align::{AlignArgs, LayerName, Output};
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

    #[arg(
        long = "reference-sizes",
        value_name = "PATH",
        help = "The sequences of the reference: its .2bit or FASTA file, or text with a name and a size in each line, like hg38.chrom.sizes. A place on a sequence that is not in it is an error."
    )]
    pub reference_sizes: Option<PathBuf>,

    #[arg(
        long = "strict-regions",
        help = "Fail if a place is on a sequence of the reference on which none of the species has a chain. By default nothing is there, which is no error."
    )]
    pub strict_regions: bool,
}

/// Places with their names; `.` for those without.
#[derive(Default)]
pub struct Named {
    pub places: Vec<Place>,
    pub names: Vec<Vec<u8>>,
    /// The sizes of their sequences, as far as they are known.
    sizes: BTreeMap<Vec<u8>, u32>,
    /// Whether it was told that some are on no known sequence.
    pub told: bool,
}

/// All sequences of the reference: the file with them, and what gives the size of one.
type Reference<'a> = (&'a Path, &'a dyn Fn(&[u8]) -> Option<u32>);

/// The file of `--reference-sizes`.
enum Sizes {
    Genome(Genome),
    List(HashMap<Vec<u8>, u32>),
}

impl Sizes {
    fn open(path: &Path) -> Result<Self, CliError> {
        let wrong = |reason: String| CliError::Message(format!("{}{reason}", path.display()));
        let mut text = BufReader::new(open_text(path, threads())?.1);
        // A 2bit file begins with this number, in the order of bytes of its computer.
        let first = text.fill_buf()?;
        let is_two_bit = [0x1A41_2743_u32.to_le_bytes(), 0x1A41_2743_u32.to_be_bytes()];
        if first.starts_with(b">") || is_two_bit.iter().any(|begin| first.starts_with(begin)) {
            return Ok(Sizes::Genome(Genome::open(path)?));
        }
        let mut sizes = HashMap::new();
        for (n, line) in text.split(b'\n').enumerate() {
            let line = line?;
            if line.starts_with(b"#") || line.trim_ascii().is_empty() {
                continue;
            }
            let mut fields = line.split(u8::is_ascii_whitespace);
            let name = fields.next().filter(|name| !name.is_empty());
            let size = fields.find(|field| !field.is_empty());
            let size = size.and_then(|size| str::from_utf8(size).ok()?.parse::<u64>().ok());
            let (Some(name), Some(size)) = (name, size) else {
                let reason = "it has to begin with the name of a sequence and its size";
                return Err(wrong(format!(", line {}: {reason}", n + 1)));
            };
            // No chain can be on what is behind the largest position.
            let size = u32::try_from(size).unwrap_or(u32::MAX);
            if sizes
                .insert(name.to_vec(), size)
                .is_some_and(|old| old != size)
            {
                let name = String::from_utf8_lossy(name);
                return Err(wrong(format!(", line {}: another size for {name}", n + 1)));
            }
        }
        if sizes.is_empty() {
            return Err(wrong(" has no sequences".to_owned()));
        }
        Ok(Sizes::List(sizes))
    }

    fn size(&self, name: &[u8]) -> Option<u32> {
        match self {
            Sizes::Genome(genome) => genome.size(name),
            Sizes::List(sizes) => sizes.get(name).copied(),
        }
    }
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
    // Nothing more has to be looked for if each has it.
    let all = |path: &Path| Store::names(path).map_or(0, |names| names.len());
    if only.is_none() && path.is_dir() && all(path) > store.species.len() {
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
        let others = [
            ("BED", self.bed.as_deref()),
            ("reference sizes", self.reference_sizes.as_deref()),
        ];
        super::ensure_inputs_exist(&[("store", &self.store)], &others)?;
        open_store(&self.store, self.layer, self.species.as_deref())
    }

    /// Fails if the output is a table of the store or another input.
    pub fn check_output(&self, store: &Store, output: Option<&Path>) -> Result<(), CliError> {
        let Some(output) = output else { return Ok(()) };
        let tables = store.species.iter();
        let tables = tables.map(|(_, table)| ("table", Some(table.path())));
        let others = [
            ("BED", self.bed.as_deref()),
            ("reference sizes", self.reference_sizes.as_deref()),
        ];
        let inputs: Vec<_> = tables.chain(others).collect();
        super::validate_distinct_paths("--output", output, &inputs)
    }

    /// Whether only some places are asked for.
    pub fn is_somewhere(&self) -> bool {
        !self.region.is_empty() || self.bed.is_some()
    }

    /// The places asked for; none if there is neither a region nor a BED file.
    pub fn places(&self, store: &Store) -> Result<Named, CliError> {
        let sizes = self.reference_sizes.as_deref();
        let sizes = sizes.map(|path| Ok::<_, CliError>((path, Sizes::open(path)?)));
        let sizes = sizes.transpose()?;
        let size = |name: &[u8]| sizes.as_ref().and_then(|(_, sizes)| sizes.size(name));
        let reference = sizes.as_ref().map(|(path, _)| (*path, &size as _));
        let find = |names: &BTreeSet<&[u8]>| store.sizes_of(names.iter().copied());
        let bed = self.bed.as_deref();
        Named::read(&self.region, bed, reference, self.strict_regions, find)
    }
}

impl Named {
    /// Places as regions or in a BED file.
    ///
    /// A name that is not one of the `reference` is an error. If that is not known, a
    /// name that `find` does not know is told, and nothing is there; with `strict`
    /// that is an error in any case.
    pub fn read(
        regions: &[String],
        bed: Option<&Path>,
        reference: Option<Reference>,
        strict: bool,
        find: impl Fn(&BTreeSet<&[u8]>) -> Result<BTreeMap<Vec<u8>, u32>, ChainError>,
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
        }
        // Those that are only a name reach to the end of the sequence. Their numbers.
        let mut whole = Vec::new();
        for region in regions {
            let (name, start, end) = span(region)?.unwrap_or_else(|| {
                whole.push(named.places.len());
                (region.as_bytes().to_vec(), 0, u32::MAX)
            });
            named.places.push(Place { name, start, end });
            named.names.push(b".".to_vec());
        }

        let names: BTreeSet<&[u8]> = named.places.iter().map(|place| &place.name[..]).collect();
        let with_chains = find(&names)?;
        let sizes = match reference {
            Some((_, size)) => {
                let known = names.iter().map(|name| (name.to_vec(), size(name)));
                known
                    .filter_map(|(name, size)| Some((name, size?)))
                    .collect()
            }
            None => with_chains.clone(),
        };
        let shown = |name: &[u8]| format!("{:?}", String::from_utf8_lossy(name));
        let unknown: Vec<&[u8]> = names
            .iter()
            .copied()
            .filter(|name| !sizes.contains_key(*name))
            .collect();
        // A name can have a colon, but then it has to be known.
        let is_wrong = |name: &&&[u8]| name.is_empty() || name.contains(&b':');
        let is_whole = |name: &&&[u8]| whole.iter().any(|&n| named.places[n].name == **name);
        if let Some(name) = unknown.iter().filter(is_wrong).find(is_whole) {
            let known = match reference {
                Some(_) => "",
                None => {
                    ". With --reference-sizes a sequence can have a colon in its name and no chain"
                }
            };
            return Err(wrong_region(&String::from_utf8_lossy(name), known));
        }
        if let (Some(name), Some((path, _))) = (unknown.first(), reference) {
            return Err(CliError::Message(format!(
                "the reference has no sequence {}: it is not in {}",
                shown(name),
                path.display()
            )));
        }
        for name in &names {
            match with_chains.get(*name) {
                None if strict => return Err(no_chain_on(name)),
                Some(there) if sizes[*name] != *there => {
                    let path = reference.map_or(Path::new(""), |(path, _)| path);
                    return Err(CliError::Message(format!(
                        "the chains are of another reference than {}: {} has {there} bases for \
                         them and {} there",
                        path.display(),
                        String::from_utf8_lossy(name),
                        sizes[*name]
                    )));
                }
                _ => {}
            }
        }
        if let [first, others @ ..] = &unknown[..] {
            log::warn!(
                "no species has a chain on a sequence {}{}, so nothing is there. Is this a name \
                 of the reference? With --reference-sizes a wrong one is an error",
                shown(first),
                and_more(others.len())
            );
        }
        named.told = !unknown.is_empty();
        named.sizes = sizes;
        named.end(&whole);
        Ok(named)
    }

    /// Lets the places with the numbers `whole` end with their sequence, and leaves them
    /// out if its size is not known. Tells of places beyond the end.
    fn end(&mut self, whole: &[usize]) {
        let mut beyond = Vec::new();
        let all = std::mem::take(&mut self.places).into_iter();
        let all = all.zip(std::mem::take(&mut self.names));
        for (n, (mut place, name)) in all.enumerate() {
            let size = self.sizes.get(&place.name).copied();
            if whole.binary_search(&n).is_ok() {
                let Some(size) = size else { continue };
                place.end = size;
            } else if let Some(size) = size.filter(|size| *size < place.end) {
                beyond.push((self.places.len(), size));
            }
            self.places.push(place);
            self.names.push(name);
        }
        if let [(first, size), others @ ..] = &beyond[..] {
            let Place { name, start, end } = &self.places[*first];
            log::warn!(
                "{}:{}-{end} goes beyond the end of the sequence, which has {size} bases{}",
                String::from_utf8_lossy(name),
                start + 1,
                and_more(others.len())
            );
        }
    }

    /// The parts of the places that are on their sequences, in the same order.
    pub fn within(self) -> Vec<Place> {
        let mut places = self.places;
        for place in &mut places {
            let size = self.sizes.get(&place.name).copied();
            place.end = place.end.min(size.unwrap_or(u32::MAX));
        }
        places.retain(|place| place.start < place.end);
        places
    }
}

fn and_more(others: usize) -> String {
    match others {
        0 => String::new(),
        more => format!(" (and {more} more)"),
    }
}

fn no_chain_on(name: &[u8]) -> CliError {
    let name = String::from_utf8_lossy(name);
    CliError::Message(format!(
        "no chain is on a sequence {name:?} of the reference, which --strict-regions does not allow"
    ))
}

fn wrong_region(region: &str, more: &str) -> CliError {
    CliError::Message(format!(
        "region {region:?}: it has to be like chr1:1001-2000, counted from 1, or the name of a \
         sequence{more}"
    ))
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
        (Some(first), Some(last)) if !name.is_empty() && 0 < first && first <= last => {
            Ok(Some((name.as_bytes().to_vec(), first - 1, last)))
        }
        _ => Err(wrong_region(region, "")),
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

/// What `convert --to maf` and `--to paf` write that is not a whole chain file.
pub enum Source {
    /// The alignments of a table; with places those of them, in their order.
    Table(Table, Option<Vec<Place>>),
    /// What a chain file has at some places, and the number of chains there.
    Cut(SegmentSet, u64),
}

/// Opens a table, or reads a chain file as far as it is at the places asked for.
///
/// Nothing is written before, so that a wrong region leaves no output behind.
pub fn open_source<R: BufRead>(
    args: &ConvertArgs,
    genome: &Genome,
    stdin: &mut R,
) -> Result<Source, CliError> {
    let align = &args.align;
    let table = match &args.chain {
        Some(input) if args.is_from_table() => Some(one_table(args, input)?),
        _ => None,
    };
    if !align.has_places() {
        let table = table.expect("without places it is a table");
        return Ok(Source::Table(table, None));
    }
    let size = |name: &[u8]| genome.size(name);
    let path = args.reference.as_deref().unwrap_or(Path::new("the genome"));
    // Which names a chain file has shows only when it is read.
    let strict = align.strict_regions && table.is_some();
    let find = |names: &BTreeSet<&[u8]>| match &table {
        Some(table) => table.sizes_of(names.iter().copied()),
        None => Ok(BTreeMap::new()),
    };
    let bed = align.bed.as_deref();
    let named = Named::read(&align.region, bed, Some((path, &size)), strict, find)?;
    let places = Place::joined(named.places);
    match table {
        Some(table) => Ok(Source::Table(table, Some(places))),
        None => cut_file(args, &places, stdin),
    }
}

/// Writes the alignments of a table, or those of a chain file at some places.
///
/// A whole table gives the same as the chain file that it was made of.
pub fn convert_source(
    source: Source,
    align: &AlignArgs,
    output: &mut Output,
    out: &mut dyn Write,
) -> Result<(), CliError> {
    let sorts = align.sorts();
    match source {
        Source::Cut(set, chains) => {
            output.chains = chains;
            output.write(&set, out)?;
        }
        Source::Table(table, places) => {
            if align.kent_compat {
                // `netToAxt` passes them on, and so do the programs after it.
                for line in table.net_comments() {
                    writeln!(out, "{line}")?;
                }
            }
            if places.is_none() && !sorts {
                let chains = table.chains()?;
                return output.stream(out, |add| {
                    let whole = 0..u32::MAX;
                    (0..chains.len())
                        .try_for_each(|n| chains.cut(n, whole.clone())?.map_or(Ok(()), &mut *add))
                });
            }
            let places = match places {
                Some(places) => places,
                None => {
                    let whole = table.sequences()?.into_iter();
                    let whole = whole.map(|(name, end)| Place {
                        name,
                        start: 0,
                        end,
                    });
                    whole.collect()
                }
            };
            for set in SegmentSets::new(&table, places, align.max_gap(), sorts) {
                let set = set?;
                output.chains += set.chains.len() as u64;
                output.write(&set.segments, out)?;
            }
        }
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
    stdin: &mut R,
) -> Result<Source, CliError> {
    let mut parts: Vec<(usize, OwnedChain)> = Vec::new();
    let mut missing: BTreeSet<&[u8]> = places.iter().map(|place| &place.name[..]).collect();
    for_each_chain(args, stdin, |chain, offset| {
        super::validate_block_spans(&chain, offset)?;
        missing.remove(&chain.reference_name[..]);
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
    if let Some(name) = missing.first().filter(|_| args.align.strict_regions) {
        return Err(no_chain_on(name));
    }
    // Within a place they stay in the order of the file.
    parts.sort_by_key(|(place, _)| *place);
    let chains = parts.len() as u64;
    let mut set = SegmentSet::default();
    for (_, part) in parts {
        set.add(part, args.align.max_gap())?;
    }
    if args.align.sorts() {
        set.sort();
    }
    Ok(Source::Cut(set, chains))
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
