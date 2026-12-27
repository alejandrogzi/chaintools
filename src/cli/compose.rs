// Copyright (c) 2026 Alejandro Gonzales-Irribarren <alejandrxgzi@gmail.com>
// Distributed under the terms of the Apache License, Version 2.0.

use std::collections::{HashMap, HashSet};
use std::io::{BufRead, Write};
use std::path::{Path, PathBuf};
use std::slice::from_ref;
use std::sync::atomic::{AtomicBool, Ordering};

use chaintools::io::writer::LineWriter;
use chaintools::seq::sequence::SequenceCache;
use chaintools::{ChainScorer, Composer, GapCalc, OwnedChain, ScoreMatrix, StreamingReader};
use clap::Args;

use super::CliError;
use super::anti_repeat::collect_referenced_names;
use super::batch::for_chains;
use super::output::CompressArgs;

/// Command-line arguments for the compose subcommand.
///
/// Makes chains from A to C of chains from A to B and from B to C. Every chain of the
/// first file gives one chain with each chain of the second that has an aligned base
/// of B in common with it.
///
/// # Examples
///
/// ```bash
/// chaintools compose hg38.panTro6.chain panTro6.mm39.chain -o hg38.mm39.chain
/// ```
#[derive(Debug, Args)]
pub struct ComposeArgs {
    #[arg(
        value_name = "A_TO_B",
        help = "Chains with A as the reference and B as the query. They are read one after the other"
    )]
    first: PathBuf,

    #[arg(
        value_name = "B_TO_C",
        help = "Chains with B as the reference and C as the query. They are kept in memory"
    )]
    second: PathBuf,

    #[arg(
        short = 'o',
        long = "out-chain",
        value_name = "PATH",
        help = "Path for the chains from A to C. If not provided, output is written to standard output."
    )]
    out_chain: Option<PathBuf>,

    #[command(flatten)]
    compression: CompressArgs,

    #[arg(
        long,
        requires_all = ["reference", "query"],
        help = "Calculate the scores from the sequences, as `chaintools score` does by default. Without it all scores are 0"
    )]
    score: bool,

    #[arg(
        short = 'r',
        long,
        value_name = "PATH",
        requires = "score",
        help = "The genome of A for --score (.2bit or FASTA)"
    )]
    reference: Option<PathBuf>,

    #[arg(
        short = 'q',
        long,
        value_name = "PATH",
        requires = "score",
        help = "The genome of C for --score (.2bit or FASTA)"
    )]
    query: Option<PathBuf>,
}

/// Runs the compose subcommand.
pub fn run<R: BufRead, W: Write>(
    args: ComposeArgs,
    stdin: &mut R,
    stdout: &mut W,
) -> Result<(), CliError> {
    let encoding = args.compression.encoding(args.out_chain.as_deref())?;
    let (reference, query) = (args.reference.as_deref(), args.query.as_deref());
    let genomes = [("reference", reference), ("query", query)];
    let chains = [
        ("first chain", &*args.first),
        ("second chain", &args.second),
    ];
    super::ensure_inputs_exist(&chains, &genomes)?;
    if let Some(output) = &args.out_chain {
        let chains = chains.map(|(what, path)| (what, Some(path)));
        super::validate_distinct_paths("--out-chain", output, &chains)?;
        super::validate_distinct_paths("--out-chain", output, &genomes)?;
    }
    log::info!(
        "compose: chains from A to B in {}, from B to C in {}",
        args.first.display(),
        args.second.display()
    );

    let mut composer = Composer::default();
    let mut names = HashSet::new();
    let mut count = 0;
    for_chains(
        from_ref(&args.second),
        stdin,
        &mut std::io::sink(),
        |_| (),
        |reader, _, chains: &mut Vec<OwnedChain>| {
            while let Some(chain) = reader.next_chain()? {
                chains.push(chain);
            }
            Ok(())
        },
        |chains| {
            count += chains.len();
            for chain in chains {
                composer.add(&chain)?;
                if args.score && !names.contains(&chain.query_name) {
                    names.insert(chain.query_name);
                }
            }
            Ok(())
        },
    )?;
    log::info!("read {count} chains from B to C");
    let scorer = match (reference, query) {
        (Some(reference), Some(query)) => Some(scorer(&args.first, reference, query, &names)?),
        _ => None,
    };

    encoding.write_to(args.out_chain.as_deref(), stdout, |mut out| {
        process(&args.first, stdin, &composer, scorer.as_ref(), &mut out)
    })
}

/// Loads the sequences of A and C that the chains are on. If the first file can be read
/// once only, all of A.
fn scorer(
    first: &Path,
    reference: &Path,
    query: &Path,
    names: &HashSet<Vec<u8>>,
) -> Result<ChainScorer, CliError> {
    let of_first = match first.is_file() {
        true => Some(collect_referenced_names(first)?.0),
        false => None,
    };
    Ok(ChainScorer::new_filtered(
        reference,
        query,
        ScoreMatrix::default_dna(),
        GapCalc::default_costs(),
        of_first.as_ref(),
        Some(names),
    )?)
}

/// What some chains of the first file gave.
#[derive(Default)]
struct Composed {
    read: u64,
    /// The new chains, with the id 0.
    text: Vec<u8>,
    /// Where the text of each header ends, behind this id.
    headers: Vec<usize>,
    /// The sequences of A, with their sizes.
    sizes: HashMap<Vec<u8>, u32>,
}

/// Adds a sequence of A. It has to have the size that it had before.
fn add_size(sizes: &mut HashMap<Vec<u8>, u32>, name: &[u8], size: u32) -> Result<(), CliError> {
    match sizes.get(name) {
        None => {
            sizes.insert(name.to_vec(), size);
        }
        Some(&before) if before != size => {
            let name = String::from_utf8_lossy(name);
            return Err(CliError::Message(format!(
                "{name} has {size} bases in one chain and {before} in another"
            )));
        }
        Some(_) => {}
    }
    Ok(())
}

/// Puts the chains of `first` together with those of `composer`. Many are worked on at
/// the same time, and get their ids when they are written.
fn process<R: BufRead, W: Write>(
    first: &PathBuf,
    stdin: &mut R,
    composer: &Composer,
    scorer: Option<&ChainScorer>,
    out: &mut W,
) -> Result<(), CliError> {
    let shared = AtomicBool::new(false);
    let (mut read, mut written) = (0, 0);
    let mut sizes = HashMap::new();
    for_chains(
        from_ref(first),
        stdin,
        &mut std::io::sink(),
        |_| (),
        |reader, _, composed| compose(reader, composer, scorer, &shared, composed),
        |composed: Composed| {
            read += composed.read;
            for (name, size) in &composed.sizes {
                add_size(&mut sizes, name, *size)?;
            }
            let mut done = 0;
            for end in composed.headers {
                written += 1;
                out.write_all(&composed.text[done..end - 1])?;
                write!(out, "{written}")?;
                done = end;
            }
            Ok(out.write_all(&composed.text[done..])?)
        },
    )?;
    if read > 0 && !shared.into_inner() {
        log::warn!("no query sequence of the first file is a reference sequence of the second");
    }
    super::log_summary("compose", &[("chains", read), ("written", written)]);
    Ok(())
}

fn compose(
    reader: &mut StreamingReader<&[u8]>,
    composer: &Composer,
    scorer: Option<&ChainScorer>,
    shared: &AtomicBool,
    composed: &mut Composed,
) -> Result<(), CliError> {
    let mut cache = SequenceCache::default();
    let mut chains = Vec::new();
    let mut line = LineWriter::new(&mut composed.text);
    while let Some(first) = reader.next_chain()? {
        composed.read += 1;
        let (name, size) = (&first.reference_name, first.reference_size);
        add_size(&mut composed.sizes, name, size)?;
        composer.compose(&first, &mut chains)?;
        if composer.has(&first.query_name) {
            shared.store(true, Ordering::Relaxed);
        }
        for mut chain in chains.drain(..) {
            if let Some(scorer) = scorer {
                chain.score = scorer.score_chain(&mut cache, &chain)?;
            }
            line.header(&chain, 0)?;
            // Before the end of the line.
            composed.headers.push(line.written() - 1);
            line.blocks(&chain.blocks)?;
        }
    }
    Ok(line.finish()?)
}
