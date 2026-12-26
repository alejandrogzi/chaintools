// Copyright (c) 2026 Alejandro Gonzales-Irribarren <alejandrxgzi@gmail.com>
// Distributed under the terms of the Apache License, Version 2.0.

//! `convert --to maf` and `--to paf`: alignments with bases.

use std::io::{BufRead, Write};
use std::path::PathBuf;

use chaintools::OwnedChain;
use chaintools::Strand;
use chaintools::seq::align::{
    Bases, Genomes, KENT_MAX_GAP, MafRow, PafRecord, Scoring, SegmentSet, write_maf_block,
};
use chaintools::seq::genome::Genome;
use clap::{Args, ValueEnum};

use super::CliError;
use super::batch::try_write_items;
use super::convert::{ConvertArgs, ConvertTarget, for_each_chain};

/// Chains are collected until they have so many blocks and segments; then their
/// alignments are written on all threads.
const AT_ONCE: usize = if cfg!(test) { 16 } else { 1 << 21 };

/// Options for the formats with aligned bases, and for the layers of a store.
#[derive(Debug, Default, Args)]
pub struct AlignArgs {
    #[arg(
        long = "layer",
        value_name = "LAYER",
        value_enum,
        default_value_t = LayerName::Chains,
        help = "Which table of a species to write or read: all its chains, or the net layer, the parts of them that a net uses."
    )]
    pub(super) layer: LayerName,

    #[arg(
        long = "net-info",
        value_name = "PATH",
        help = "For `--to table --layer net`: what the net says of each chain of the input, as written by `netools subset --net-info`."
    )]
    pub(super) net_info: Option<PathBuf>,

    #[arg(
        long = "region",
        value_name = "REGION",
        conflicts_with = "bed",
        help = "For maf and paf: only this sequence of the reference, or a part of it like chr17:7,668,421-7,687,490. Chains are cut at its ends. Can be given several times."
    )]
    pub(super) region: Vec<String>,

    #[arg(
        long = "bed",
        value_name = "PATH",
        help = "For maf and paf: only the places in this BED file. Those that overlap or touch are joined."
    )]
    pub(super) bed: Option<PathBuf>,

    #[arg(
        long = "strict-regions",
        help = "With --region or --bed: fail if a place is on a sequence of the reference without any chain. By default nothing is there, which is no error. A sequence that the reference does not have is always an error."
    )]
    pub(super) strict_regions: bool,

    #[arg(
        long = "reference-prefix",
        value_name = "TEXT",
        help = "For maf and paf: put this before the names of the reference sequences, like `hg38.`."
    )]
    reference_prefix: Option<String>,

    #[arg(
        long = "query-prefix",
        value_name = "TEXT",
        help = "For maf and paf: put this before the names of the query sequences, like `mm39.`."
    )]
    query_prefix: Option<String>,

    #[arg(
        long = "max-gap",
        value_name = "BASES",
        help = "For maf and paf: also end an alignment at a gap of more bases than this. By default only a gap on both sides at once ends it."
    )]
    max_gap: Option<u32>,

    #[arg(
        long = "sort-reference",
        help = "For maf and paf: sort the alignments by the reference, as axtSort does. The chains of a file are all kept in memory for this; those of a table are not."
    )]
    sort_reference: bool,

    #[arg(
        long = "score-blocks",
        help = "For maf: give each block the score of its own bases (HOXD70, 400 to open a gap, 30 to extend it), not that of the chain."
    )]
    score_blocks: bool,

    #[arg(
        long = "kent-compat",
        help = "For maf: write what `netToAxt | axtSort | axtToMaf` write. Stands for --max-gap 100 --score-blocks --sort-reference and their layout. The chains have to be those of the net layer or of `netools subset --split-on-insert`; from such a chain file the lines of the net that start with `#` are missing."
    )]
    pub(super) kent_compat: bool,

    #[arg(
        long = "left-align",
        value_name = "HOW",
        value_enum,
        help = "For paf: put each gap that can stand at several places at the same one for both strands, as `paffy left_align --canonical` does."
    )]
    left_align: Option<LeftAlign>,
}

/// The tables that a species can have.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, ValueEnum)]
pub enum LayerName {
    /// All chains, whole
    #[default]
    Chains,
    /// The parts of chains that a net uses
    Net,
}

/// Where the gaps of an alignment are put.
#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
pub enum LeftAlign {
    Canonical,
}

impl AlignArgs {
    /// The first option that is given but is not for this format.
    pub(super) fn unfit(&self, to: ConvertTarget) -> Option<&'static str> {
        use ConvertTarget::{Chain, Maf, Paf, Table};
        let rows: [(&str, bool, &[ConvertTarget]); 12] = [
            (
                "--layer",
                self.layer != LayerName::Chains,
                &[Maf, Paf, Table, Chain],
            ),
            ("--net-info", self.net_info.is_some(), &[Table]),
            ("--region", !self.region.is_empty(), &[Maf, Paf]),
            ("--bed", self.bed.is_some(), &[Maf, Paf]),
            ("--strict-regions", self.strict_regions, &[Maf, Paf]),
            (
                "--reference-prefix",
                self.reference_prefix.is_some(),
                &[Maf, Paf],
            ),
            ("--query-prefix", self.query_prefix.is_some(), &[Maf, Paf]),
            ("--max-gap", self.max_gap.is_some(), &[Maf, Paf]),
            ("--sort-reference", self.sort_reference, &[Maf, Paf]),
            ("--score-blocks", self.score_blocks, &[Maf]),
            ("--kent-compat", self.kent_compat, &[Maf]),
            ("--left-align", self.left_align.is_some(), &[Paf]),
        ];
        let unfit = rows
            .iter()
            .find(|(_, given, fits)| *given && !fits.contains(&to));
        unfit.map(|(name, ..)| *name)
    }

    /// Whether only some places are wanted.
    pub(super) fn has_places(&self) -> bool {
        !self.region.is_empty() || self.bed.is_some()
    }

    /// Whether the alignments are to be sorted by the reference.
    pub(super) fn sorts(&self) -> bool {
        self.sort_reference || self.kent_compat
    }

    /// The gap at which an alignment ends.
    pub(super) fn max_gap(&self) -> Option<u32> {
        self.max_gap.or(self.kent_compat.then_some(KENT_MAX_GAP))
    }
}

/// How an alignment is written.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Layout {
    /// MAF with the score of the chain and its id.
    Chain,
    /// The same with the score of the block.
    Block,
    /// MAF as `axtToMaf` writes it.
    Kent,
    Paf,
}

/// Writes alignments as the options say, and counts.
pub(super) struct Output<'a> {
    args: &'a AlignArgs,
    genomes: Genomes<'a>,
    layout: Layout,
    scoring: Scoring,
    pub(super) chains: u64,
    pub(super) records: u64,
}

impl Output<'_> {
    /// Writes all segments of a set, in their order.
    pub(super) fn write(&mut self, set: &SegmentSet, out: &mut dyn Write) -> Result<(), CliError> {
        let this = &*self;
        try_write_items(
            set.len(),
            |n| {
                let (_, _, segment) = set.get(n);
                128 + 2 * segment.reference.len().max(segment.query.len())
            },
            |n, text| this.segment(set, n, text),
            &mut &mut *out,
        )?;
        self.records += set.len() as u64;
        Ok(())
    }

    fn segment(&self, set: &SegmentSet, n: usize, out: &mut Vec<u8>) -> Result<(), CliError> {
        let mut bases = Bases::default();
        let aligned = set.bases(n, self.genomes, &mut bases)?;
        let (_, chain, segment) = set.get(n);
        if chain.reference_strand == Strand::Minus && self.layout != Layout::Chain {
            return Err(CliError::Message(format!(
                "chain {} is on the reverse strand of the reference, which chain files do not have",
                chain.id
            )));
        }
        let prefix = self.args.reference_prefix.as_deref().unwrap_or_default();
        let reference_prefix = prefix.as_bytes();
        let prefix = self.args.query_prefix.as_deref().unwrap_or_default();
        let query_prefix = prefix.as_bytes();
        if self.layout == Layout::Paf {
            PafRecord {
                reference_name: &[reference_prefix, &chain.reference_name].concat(),
                reference_size: chain.reference_size,
                query_name: &[query_prefix, &chain.query_name].concat(),
                query_size: chain.query_size,
                query_strand: chain.query_strand,
                segment,
                score: aligned.score(&self.scoring),
                chain_id: Some(chain.id),
                cigar: &aligned.cigar(self.args.left_align.is_some()),
            }
            .write(out)?;
            return Ok(());
        }
        let (mut reference, mut query) = (Vec::new(), Vec::new());
        aligned.rows(&mut reference, &mut query);
        let rows = [
            MafRow {
                prefix: reference_prefix,
                name: &chain.reference_name,
                start: segment.reference.start,
                size: segment.reference.len() as u32,
                strand: chain.reference_strand,
                sequence_size: chain.reference_size,
                text: &reference,
            },
            MafRow {
                prefix: query_prefix,
                name: &chain.query_name,
                start: segment.query.start,
                size: segment.query.len() as u32,
                strand: chain.query_strand,
                sequence_size: chain.query_size,
                text: &query,
            },
        ];
        if self.layout == Layout::Kent {
            write_maf_block(out, aligned.score(&self.scoring), &rows);
            return Ok(());
        }
        let score = match self.layout {
            Layout::Chain => chain.score,
            _ => aligned.score(&self.scoring),
        };
        writeln!(out, "a score={score} chain_id={}", chain.id)?;
        for row in &rows {
            out.extend_from_slice(b"s ");
            out.extend_from_slice(row.prefix);
            out.extend_from_slice(row.name);
            let strand = match row.strand {
                Strand::Plus => '+',
                Strand::Minus => '-',
            };
            write!(
                out,
                " {} {} {strand} {} ",
                row.start, row.size, row.sequence_size
            )?;
            out.extend_from_slice(row.text);
            out.push(b'\n');
        }
        out.push(b'\n');
        Ok(())
    }

    /// Writes chains as they come, some at a time.
    pub(super) fn stream(
        &mut self,
        out: &mut dyn Write,
        read: impl FnOnce(&mut dyn FnMut(OwnedChain) -> Result<(), CliError>) -> Result<(), CliError>,
    ) -> Result<(), CliError> {
        let mut set = SegmentSet::default();
        let mut blocks = 0;
        let done = read(&mut |chain| {
            blocks += chain.blocks.len();
            set.add(chain, self.args.max_gap())?;
            self.chains += 1;
            if blocks + set.len() >= AT_ONCE {
                self.write(&set, out)?;
                (set, blocks) = (SegmentSet::default(), 0);
            }
            Ok(())
        });
        // Also after an error: the chains before it.
        self.write(&set, out)?;
        done
    }
}

/// `convert --to maf` and `--to paf`.
pub(super) fn convert<R: BufRead>(
    args: &ConvertArgs,
    (reference, query): (&Genome, &Genome),
    stdin: &mut R,
    out: &mut dyn Write,
) -> Result<(), CliError> {
    let align = &args.align;
    let source = match args.is_from_table() || align.has_places() {
        true => Some(open_source(args, reference, stdin)?),
        false => None,
    };
    let layout = match args.to {
        ConvertTarget::Paf => Layout::Paf,
        _ if align.kent_compat => Layout::Kent,
        _ if align.score_blocks => Layout::Block,
        _ => Layout::Chain,
    };
    let version = env!("CARGO_PKG_VERSION");
    match layout {
        Layout::Chain => writeln!(
            out,
            "##maf version=1 scoring=chain\n# chaintools {version}\n"
        )?,
        Layout::Block => writeln!(
            out,
            "##maf version=1 scoring=blastz\n# chaintools {version}\n"
        )?,
        Layout::Kent => writeln!(out, "##maf version=1 scoring=blastz")?,
        Layout::Paf => {}
    }
    let mut output = Output {
        args: align,
        genomes: Genomes { reference, query },
        layout,
        scoring: Scoring::hoxd70(),
        chains: 0,
        records: 0,
    };

    if let Some(source) = source {
        convert_source(source, align, &mut output, out)?;
    } else if align.sorts() {
        let mut set = SegmentSet::default();
        output.chains = for_each_chain(args, stdin, |chain, offset| {
            super::validate_block_spans(&chain, offset)?;
            Ok(set.add(chain, align.max_gap())?)
        })?;
        set.sort();
        output.write(&set, out)?;
    } else {
        output.stream(out, |add| {
            let add = |chain, offset| {
                super::validate_block_spans(&chain, offset)?;
                add(chain)
            };
            for_each_chain(args, stdin, add).map(|_| ())
        })?;
    }
    super::log_summary(
        "convert",
        &[("chains", output.chains), ("records", output.records)],
    );
    Ok(())
}

#[cfg(feature = "table")]
use super::table::{convert_source, open_source};

#[cfg(not(feature = "table"))]
fn open_source<R>(
    _: &ConvertArgs,
    _: &Genome,
    _: &mut R,
) -> Result<std::convert::Infallible, CliError> {
    Err(CliError::Message(
        "tables, --region and --bed require chaintools to be built with the `table` feature"
            .to_owned(),
    ))
}

#[cfg(not(feature = "table"))]
fn convert_source(
    source: std::convert::Infallible,
    _: &AlignArgs,
    _: &mut Output,
    _: &mut dyn Write,
) -> Result<(), CliError> {
    match source {}
}

#[cfg(test)]
mod tests {
    use clap::Parser;

    use super::*;

    #[derive(Parser)]
    struct Command {
        #[command(flatten)]
        args: ConvertArgs,
    }

    /// Chains are written in rounds, which are small in this test. PAF has nothing but
    /// the lines of each chain, so all chains give what each gives alone.
    #[test]
    fn rounds_give_what_the_chains_give_one_by_one() {
        let data = concat!(env!("CARGO_MANIFEST_DIR"), "/tests/data/net");
        let (r, q) = (format!("{data}/r.2bit"), format!("{data}/q.2bit"));
        let words = ["convert", "--to", "paf", "-r", &r, "-q", &q];
        let run = |mut text: &[u8]| {
            let args = Command::try_parse_from(words).unwrap().args;
            let mut out = Vec::new();
            super::super::convert::run(args, &mut text, &mut out, &mut Vec::new()).unwrap();
            out
        };
        let text = std::fs::read_to_string(format!("{data}/in.chain")).unwrap();
        let chains: Vec<&str> = text.split_inclusive("\n\n").collect();
        let blocks = text
            .lines()
            .filter(|line| line.starts_with(|c: char| c.is_ascii_digit()));
        assert!(chains.len() > 20 && blocks.count() > 4 * AT_ONCE);
        let one_by_one: Vec<u8> = chains
            .iter()
            .flat_map(|chain| run(chain.as_bytes()))
            .collect();
        assert!(one_by_one.len() > 1000 && run(text.as_bytes()) == one_by_one);
    }
}
