// Copyright (c) 2026 Alejandro Gonzales-Irribarren <alejandrxgzi@gmail.com>
// Distributed under the terms of the Apache License, Version 2.0.

use std::io::Write;
use std::path::PathBuf;

use chaintools::Strand;
use chaintools::io::writer::LineWriter;
use chaintools::table::{Hit, Hits, Place, Places};
use clap::{Args, ValueEnum};
use rayon::prelude::*;

use super::CliError;
use super::batch::write_items;
use super::output::CompressArgs;
use super::table::{PlaceArgs, write_chains};

/// Answers of places times species that are in memory at once.
const AT_ONCE: usize = 1 << 24;

/// Command-line arguments for the query subcommand.
///
/// Looks up places of the reference in the chains of many species at once.
///
/// # Examples
///
/// ```bash
/// chaintools query --store store --region chr17:7,668,421-7,687,490
/// chaintools query --store store --bed exons.bed --format matrix -o exons.tsv
/// ```
#[derive(Debug, Args)]
pub struct QueryArgs {
    #[command(flatten)]
    places: PlaceArgs,

    #[arg(
        short = 'f',
        long = "format",
        value_enum,
        value_name = "FORMAT",
        default_value_t = Format::Table,
        help = "What to write"
    )]
    format: Format,

    #[arg(
        long = "all",
        help = "All chains at a place, not only the best: the one with the highest score of those that align bases of it"
    )]
    all: bool,

    #[arg(
        short = 'o',
        long = "output",
        value_name = "PATH",
        help = "Path for the answers. If not provided, they are written to standard output."
    )]
    output: Option<PathBuf>,

    #[command(flatten)]
    compression: CompressArgs,
}

/// The outputs of `chaintools query`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
pub enum Format {
    /// A line for each place and species: aligned, in a gap or without a chain, and where in the query
    Table,
    /// A line for each place with a column for each species: how many bases are aligned, or `.` without a chain
    Matrix,
    /// The aligned blocks, cut to the place, with their places on both sides
    Blocks,
    /// The whole chains as a chain file, from one species
    Chain,
}

/// Runs the query subcommand.
pub fn run<W: Write>(args: QueryArgs, stdout: &mut W) -> Result<(), CliError> {
    let encoding = args.compression.encoding(args.output.as_deref())?;
    if args.places.region.is_empty() && args.places.bed.is_none() {
        return Err(CliError::Message(
            "query needs places: --region or --bed".to_owned(),
        ));
    }
    if args.all && args.format == Format::Matrix {
        return Err(CliError::Message(
            "--all changes nothing in a matrix, which counts the bases of all chains".to_owned(),
        ));
    }
    let store = args.places.open()?;
    let named = args.places.places(&store)?;
    if args.format == Format::Chain && store.species.len() != 1 {
        return Err(CliError::Message(
            "a chain file is of one species: choose it with --species".to_owned(),
        ));
    }
    log::info!(
        "query: store={}, species={}, places={}",
        args.places.store.display(),
        store.species.len(),
        named.places.len()
    );
    if let Some(output) = &args.output {
        for (_, table) in &store.species {
            super::validate_distinct_paths("--output", output, Some(table.path()))?;
        }
    }

    let species: Vec<&str> = store
        .species
        .iter()
        .map(|(name, _)| name.as_str())
        .collect();
    let mut found = 0;
    encoding.write_to(args.output.as_deref(), stdout, |mut out| {
        if let Some(header) = args.format.header(&species) {
            writeln!(out, "{header}")?;
        }
        let mut wanted: Vec<(u32, Place)> = Vec::new();
        let batch = (AT_ONCE / species.len()).max(1);
        for (places, names) in named.places.chunks(batch).zip(named.names.chunks(batch)) {
            let sorted = Places::new(places);
            let stretches = args.format == Format::Blocks;
            let answers: Vec<Answers> = store
                .species
                .par_iter()
                .map(|(_, table)| {
                    let hits = table.hits(&sorted, stretches)?;
                    Ok(Answers::new(hits, places.len(), args.all))
                })
                .collect::<Result<_, CliError>>()?;
            found += answers.iter().map(|some| some.hits.len()).sum::<usize>();
            if args.format == Format::Chain {
                wanted.extend(answers[0].hits.iter().map(|hit| {
                    let place = Place {
                        name: places[hit.place as usize].name.clone(),
                        start: hit.chain_start,
                        end: hit.chain_end,
                    };
                    (hit.chain, place)
                }));
                wanted.sort_unstable_by_key(|(chain, _)| *chain);
                wanted.dedup_by_key(|(chain, _)| *chain);
                continue;
            }
            write_items(
                places.len(),
                |_| 64 * species.len(),
                |n, text| {
                    let mut out = LineWriter::new(text);
                    let place = (&places[n], names[n].as_slice());
                    args.format
                        .write(&mut out, n, place, &species, &answers)
                        .and_then(|()| out.finish())
                        .expect("writing to memory cannot fail");
                },
                &mut out,
            )?;
        }
        if args.format == Format::Chain {
            let (chains, within): (Vec<u32>, Vec<Place>) = wanted.into_iter().unzip();
            let chains = store.species[0].1.some_chains(&chains, &within)?;
            write_chains(&chains, 0..chains.len(), &mut out)?;
        }
        Ok(())
    })?;
    if found == 0 {
        log::warn!("query: no chain at any of the places. Are the names those of the reference?");
    }
    super::log_summary(
        "query",
        &[
            ("places", named.places.len() as u64),
            ("species", species.len() as u64),
            ("chains at them", found as u64),
        ],
    );
    Ok(())
}

/// What one species has at the places of a batch.
struct Answers {
    /// Sorted by place, the best first; only that one unless all are wanted.
    hits: Vec<Hit>,
    /// Where the hits of each place begin, and at the end those of none.
    firsts: Vec<u32>,
    /// The number of chains that align bases of each place.
    chains: Vec<u32>,
    covered: Vec<u32>,
    stretches: Vec<chaintools::table::Stretch>,
}

impl Answers {
    fn new(found: Hits, places: usize, all: bool) -> Self {
        let Hits {
            mut hits,
            covered,
            stretches,
        } = found;
        let mut chains = vec![0; places];
        for hit in &hits {
            chains[hit.place as usize] += u32::from(hit.aligned > 0);
        }
        if !all {
            hits.dedup_by_key(|hit| hit.place);
        }
        hits.shrink_to_fit();
        let mut firsts = vec![0; places + 1];
        for hit in &hits {
            firsts[hit.place as usize + 1] += 1;
        }
        for n in 0..places {
            firsts[n + 1] += firsts[n];
        }
        Answers {
            hits,
            firsts,
            chains,
            covered,
            stretches,
        }
    }

    fn at(&self, place: usize) -> &[Hit] {
        &self.hits[self.firsts[place] as usize..self.firsts[place + 1] as usize]
    }
}

fn strand(strand: Strand) -> &'static [u8] {
    match strand {
        Strand::Plus => b"+",
        Strand::Minus => b"-",
    }
}

impl Format {
    fn header(self, species: &[&str]) -> Option<String> {
        const PLACE: &str = "#t_name\tt_start\tt_end\tname";
        match self {
            Format::Table => Some(format!(
                "{PLACE}\tspecies\tstate\taligned\tcovered\tchains\tid\tscore\tq_name\tq_start\tq_end\tq_strand"
            )),
            Format::Matrix => Some(format!("{PLACE}\t{}", species.join("\t"))),
            Format::Blocks => Some(format!(
                "{PLACE}\tspecies\tq_name\tq_start\tq_end\tq_strand\tid\tscore"
            )),
            Format::Chain => None,
        }
    }

    /// Writes the lines of place `n` of the batch.
    fn write<W: Write>(
        self,
        out: &mut LineWriter<'_, W>,
        n: usize,
        (place, name): (&Place, &[u8]),
        species: &[&str],
        answers: &[Answers],
    ) -> Result<(), chaintools::ChainError> {
        let begin = |out: &mut LineWriter<'_, W>, start: u32, end: u32| {
            out.text(&place.name)?;
            out.text(b"\t")?;
            out.number(start.into(), b'\t')?;
            out.number(end.into(), b'\t')?;
            out.text(name)
        };
        if self == Format::Matrix {
            begin(out, place.start, place.end)?;
            for some in answers {
                out.text(b"\t")?;
                match some.at(n) {
                    [] => out.text(b".")?,
                    _ => out.text(some.covered[n].to_string().as_bytes())?,
                }
            }
            return out.text(b"\n");
        }
        for (species, some) in species.iter().zip(answers) {
            if self == Format::Blocks {
                for hit in some.at(n) {
                    let key = (hit.place, hit.chain);
                    let stretches = &some.stretches;
                    let first = stretches.partition_point(|s| (s.place, s.chain) < key);
                    for stretch in stretches[first..]
                        .iter()
                        .take_while(|s| (s.place, s.chain) == key)
                    {
                        begin(out, stretch.t_start, stretch.t_start + stretch.size)?;
                        out.text(b"\t")?;
                        out.text(species.as_bytes())?;
                        out.text(b"\t")?;
                        out.text(&hit.q_name)?;
                        out.text(b"\t")?;
                        out.number(stretch.q_start.into(), b'\t')?;
                        out.number((stretch.q_start + stretch.size).into(), b'\t')?;
                        out.text(strand(hit.q_strand))?;
                        out.text(b"\t")?;
                        out.number(hit.id, b'\t')?;
                        out.signed(hit.score, b'\n')?;
                    }
                }
                continue;
            }
            if some.at(n).is_empty() {
                begin(out, place.start, place.end)?;
                out.text(b"\t")?;
                out.text(species.as_bytes())?;
                out.text(b"\tnone\t0\t0\t0\t.\t.\t.\t.\t.\t.\n")?;
            }
            for hit in some.at(n) {
                begin(out, place.start, place.end)?;
                out.text(b"\t")?;
                out.text(species.as_bytes())?;
                out.text(if hit.aligned > 0 {
                    b"\taligned\t"
                } else {
                    b"\tgap\t"
                })?;
                out.number(hit.aligned.into(), b'\t')?;
                out.number(some.covered[n].into(), b'\t')?;
                out.number(some.chains[n].into(), b'\t')?;
                out.number(hit.id, b'\t')?;
                out.signed(hit.score, b'\t')?;
                out.text(&hit.q_name)?;
                out.text(b"\t")?;
                out.number(hit.q_start.into(), b'\t')?;
                out.number(hit.q_end.into(), b'\t')?;
                out.text(strand(hit.q_strand))?;
                out.text(b"\n")?;
            }
        }
        Ok(())
    }
}
