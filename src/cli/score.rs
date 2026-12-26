// Copyright (c) 2026 Alejandro Gonzales-Irribarren <alejandrxgzi@gmail.com>
// Distributed under the terms of the Apache License, Version 2.0.

use std::cmp::Reverse;
use std::io::{BufRead, Write};
use std::ops::Range;
use std::path::PathBuf;

use chaintools::io::writer::{LineWriter, write_chain_header};
use chaintools::seq::score::chainscore::ChainScorer;
use chaintools::seq::score::gapcalc::GapCalc;
use chaintools::seq::score::scoring::ScoreMatrix;
use chaintools::seq::sequence::SequenceCache;
use chaintools::{ChainError, OwnedChain, StreamItem, StreamingReader};
use clap::Args;
use rayon::prelude::ParallelSliceMut;

use super::CliError;
use super::anti_repeat::collect_referenced_names;
use super::batch::{for_chains, write_items};
use super::output::CompressArgs;

/// Command-line arguments for the score subcommand.
///
/// Recomputes each chain's score from sequence, equivalent to UCSC
/// `chainScore`: the input header score is ignored, every chain is rescored
/// from the reference/query sequences, and chains scoring below `--min-score`
/// are dropped. Output preserves input order by default (a streaming, parallel
/// path); `--sort-by-score` opts into kent's score-descending order.
///
/// # Examples
///
/// ```bash
/// chaintools score --reference reference.2bit --query query.2bit --chain input.chain --out-chain scored.chain
/// ```
#[derive(Debug, Args)]
pub struct ScoreArgs {
    #[arg(
        short = 'r',
        long = "reference",
        value_name = "PATH",
        help = "Path to the reference sequence file (.2bit, .fa, .fasta, .fna, and gzip variants)."
    )]
    reference: PathBuf,

    #[arg(
        short = 'q',
        long = "query",
        value_name = "PATH",
        help = "Path to the query sequence file (.2bit, .fa, .fasta, .fna, and gzip variants)."
    )]
    query: PathBuf,

    #[arg(
        short = 'c',
        long = "chain",
        value_name = "PATH",
        help = "Path to the input .chain file. If not provided, chain data is read from standard input."
    )]
    chain: Option<PathBuf>,

    #[arg(
        short = 'o',
        long = "out-chain",
        value_name = "PATH",
        help = "Path for the rescored chain output. If not provided, output is written to standard output."
    )]
    out_chain: Option<PathBuf>,

    #[command(flatten)]
    compression: CompressArgs,

    #[arg(
        short = 'm',
        long = "min-score",
        default_value_t = 1_000,
        value_name = "SCORE",
        help = "Minimum recomputed chain score required to keep a chain"
    )]
    min_score: i64,

    #[arg(
        short = 's',
        long = "score-scheme",
        value_name = "PATH",
        help = "Path to a blastz/lastz score-matrix file. Defaults to the UCSC default DNA matrix."
    )]
    score_scheme: Option<PathBuf>,

    #[arg(
        short = 'g',
        long = "linear-gap",
        value_name = "SPEC",
        help = "Gap cost model: a file path, or one of `loose` (default), `medium`/`original`, `cheap`, `rnaDna`."
    )]
    linear_gap: Option<String>,

    #[arg(
        long = "sort-by-score",
        help = "Buffer all kept chains and emit them in score-descending order (mimics UCSC ordering). Disables streaming."
    )]
    sort_by_score: bool,

    #[arg(
        short = 'M',
        long = "skip-missing-chains",
        help = "Skip (instead of erroring on) chains whose reference/query sequence is absent from the input. Dropped chains are reported as warnings on stderr."
    )]
    skip_missing_chains: bool,
}

/// Runs the score subcommand.
///
/// Recomputes chain scores from reference/query sequence and filters by
/// `--min-score`, in a manner output-equivalent to UCSC `chainScore`.
///
/// # Arguments
///
/// * `args` - Score arguments with reference/query sequences and options
/// * `stdin` - Input stream (used if no --chain provided)
/// * `stdout` - Output stream (used if no --out-chain provided)
/// * `_stderr` - Error/logging output
///
/// # Output
///
/// Returns `Ok(())` on success or `Err(CliError)` on failure
pub fn run<R, W, E>(
    args: ScoreArgs,
    stdin: &mut R,
    stdout: &mut W,
    stderr: &mut E,
) -> Result<(), CliError>
where
    R: BufRead,
    W: Write,
    E: Write,
{
    let encoding = args.compression.encoding(args.out_chain.as_deref())?;
    super::ensure_inputs_exist(
        &[("reference", &args.reference), ("query", &args.query)],
        &[
            ("input chain", args.chain.as_deref()),
            ("score scheme", args.score_scheme.as_deref()),
        ],
    )?;
    if let Some(output) = &args.out_chain {
        let inputs = [
            ("chain", args.chain.as_deref()),
            ("reference", Some(&*args.reference)),
            ("query", Some(&*args.query)),
            ("score scheme", args.score_scheme.as_deref()),
            (
                "linear gap",
                args.linear_gap.as_deref().map(std::path::Path::new),
            ),
        ];
        super::validate_distinct_paths("--out-chain", output, &inputs)?;
    }

    log::info!(
        "score: reference={}, query={}, min_score={}, mode={}, scheme={}, gap={}",
        args.reference.display(),
        args.query.display(),
        args.min_score,
        if args.sort_by_score {
            "sort-by-score"
        } else {
            "streaming"
        },
        args.score_scheme.as_deref().map_or("default", |_| "file"),
        args.linear_gap.as_deref().unwrap_or("loose"),
    );
    let input_desc = args
        .chain
        .as_deref()
        .map_or_else(|| "<stdin>".to_owned(), |path| path.display().to_string());
    let output_desc = args
        .out_chain
        .as_deref()
        .map_or_else(|| "<stdout>".to_owned(), |path| path.display().to_string());
    log::info!("reading chains from {input_desc}, writing to {output_desc}");

    let matrix = match &args.score_scheme {
        Some(path) => ScoreMatrix::from_blastz_file(path)?,
        None => ScoreMatrix::default_dna(),
    };
    let gap = match &args.linear_gap {
        Some(spec) => GapCalc::from_linear_gap(spec)?,
        None => GapCalc::default_costs(),
    };
    // Only sequences that chains are on have to be loaded. A file with an error in it
    // is told of below, when its chains are read.
    let names = args
        .chain
        .as_deref()
        .filter(|chain| chain.is_file())
        .and_then(|chain| collect_referenced_names(chain).ok())
        .unzip();
    let scorer = ChainScorer::new_filtered(
        &args.reference,
        &args.query,
        matrix,
        gap,
        names.0.as_ref(),
        names.1.as_ref(),
    )?;

    // Chains skipped because of a missing sequence (only when
    // --skip-missing-chains is set); reported as warnings after processing.
    let mut skipped: Vec<SkippedChain> = Vec::new();

    encoding.write_to(args.out_chain.as_deref(), stdout, |mut out| {
        process(&args, stdin, &scorer, &mut out, &mut skipped)
    })?;
    warn_skipped(stderr, &skipped)?;
    Ok(())
}

/// Rescores all chains of the input and writes those that are kept.
///
/// They stay in the order of the input, with the metadata lines between them, and are
/// written as they come. With `--sort-by-score` all are held in memory: the metadata
/// lines come first, then the chains by descending score, equal ones as in the input.
fn process<R: BufRead, W: Write>(
    args: &ScoreArgs,
    stdin: &mut R,
    scorer: &ChainScorer,
    writer: &mut W,
    skipped: &mut Vec<SkippedChain>,
) -> Result<(), CliError> {
    let mut stats = ScoreStats::default();
    let mut batches = 0;
    let mut comments = Vec::new();
    let mut texts = Vec::new();
    let mut kept = Vec::new();
    for_chains(
        args.chain.as_slice(),
        stdin,
        writer,
        |input| log::debug!("scoring {input}"),
        |reader, out, tally| score_chains(args, reader, scorer, out, tally),
        |tally: Scored| {
            let new = tally.stats;
            log::debug!(
                "scored batch: {} read, {} scored, {} kept, {} below min, {} missing",
                new.read,
                new.scored,
                new.kept,
                new.scored - new.kept,
                new.read - new.scored
            );
            stats.read += new.read;
            stats.scored += new.scored;
            stats.kept += new.kept;
            batches += 1;
            skipped.extend(tally.skipped);
            comments.extend(tally.comments);
            kept.extend(
                (tally.places.into_iter())
                    .map(|(score, place)| (Reverse(score), texts.len(), place.start, place.end)),
            );
            texts.push(tally.text);
            Ok(())
        },
    )?;

    for line in &comments {
        writer.write_all(line)?;
        writer.write_all(b"\n")?;
    }
    kept.par_sort_unstable();
    write_items(
        kept.len(),
        |n| kept[n].3 - kept[n].2,
        |n, out| {
            let (_, text, start, end) = kept[n];
            out.extend_from_slice(&texts[text][start..end]);
        },
        writer,
    )?;

    super::log_summary(
        "score",
        &[
            ("read", stats.read),
            ("scored", stats.scored),
            ("kept", stats.kept),
            ("below_min", stats.scored - stats.kept),
            ("missing", skipped.len() as u64),
            ("batches", batches),
        ],
    );
    Ok(())
}

/// Running counts accumulated while rescoring chains.
#[derive(Default)]
struct ScoreStats {
    read: u64,
    scored: u64,
    kept: u64,
}

/// What is collected from a part of the input.
#[derive(Default)]
struct Scored {
    stats: ScoreStats,
    skipped: Vec<SkippedChain>,
    // For `--sort-by-score`: metadata lines, the text of the kept chains, and the
    // score and the place of each in it.
    comments: Vec<Vec<u8>>,
    text: Vec<u8>,
    places: Vec<(i64, Range<usize>)>,
}

/// A chain dropped because its reference/query sequence is absent.
struct SkippedChain {
    /// Reconstructed chain header line (the "specific line" that was dropped).
    header: String,
    /// Name of the sequence that was missing.
    missing: String,
}

/// Rescores the chains of a reader.
fn score_chains(
    args: &ScoreArgs,
    reader: &mut StreamingReader<&[u8]>,
    scorer: &ChainScorer,
    out: &mut Vec<u8>,
    tally: &mut Scored,
) -> Result<(), CliError> {
    let mut cache = SequenceCache::default();
    let mut blocks = Vec::new();
    let mut out = LineWriter::new(if args.sort_by_score {
        &mut tally.text
    } else {
        out
    });
    while let Some(item) = reader.next_item()? {
        let header = match item {
            StreamItem::MetaLine(line) if args.sort_by_score => {
                tally.comments.push(line);
                continue;
            }
            StreamItem::MetaLine(line) => {
                out.text(&line)?;
                out.text(b"\n")?;
                continue;
            }
            StreamItem::Header(header) => header,
        };
        reader.read_blocks_into(header.offset, &mut blocks)?;
        let mut chain = header.into_chain(blocks);
        tally.stats.read += 1;
        match scorer.score_chain(&mut cache, &chain) {
            Ok(score) => {
                chain.score = score;
                tally.stats.scored += 1;
                if score >= args.min_score {
                    tally.stats.kept += 1;
                    let start = out.written();
                    out.header(&chain, chain.id)?;
                    out.blocks(&chain.blocks)?;
                    if args.sort_by_score {
                        tally.places.push((score, start..out.written()));
                    }
                }
            }
            Err(ChainError::MissingSequence { name }) if args.skip_missing_chains => {
                tally.skipped.push(SkippedChain {
                    header: format_header_line(&chain),
                    missing: name.into_owned(),
                });
            }
            Err(error) => return Err(error.into()),
        }
        blocks = chain.blocks;
    }
    Ok(out.finish()?)
}

/// Reconstructs a chain's header line (without trailing newline) for reporting.
fn format_header_line(chain: &OwnedChain) -> String {
    let mut buf = Vec::new();
    // write_chain_header only fails on I/O; writing to a Vec cannot fail.
    let _ = write_chain_header(&mut buf, chain);
    String::from_utf8_lossy(&buf).trim_end().to_string()
}

/// Emits a consolidated warning to stderr listing every dropped chain.
///
/// Prints one summary line with the count, then one `WARN:` line per dropped
/// chain naming the missing sequence and echoing the chain header. Independent
/// of the logging subsystem, so it appears even when chains are written to
/// stdout (where logging is disabled).
fn warn_skipped<E: Write>(stderr: &mut E, skipped: &[SkippedChain]) -> Result<(), CliError> {
    if skipped.is_empty() {
        return Ok(());
    }
    writeln!(
        stderr,
        "WARN: skipped {} chain(s) referencing sequences missing from the reference/query",
        skipped.len()
    )?;
    for entry in skipped {
        writeln!(
            stderr,
            "WARN:   dropped (missing sequence '{}'): {}",
            entry.missing, entry.header
        )?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use clap::Parser;
    #[cfg(feature = "gzip")]
    use flate2::read::MultiGzDecoder;
    use std::fs::{self, File};
    #[cfg(feature = "gzip")]
    use std::io::Read;
    use std::io::{BufWriter, Cursor};
    use std::path::{Path, PathBuf};
    use std::sync::atomic::{AtomicUsize, Ordering};
    use twobit::convert::fasta::FastaReader;
    use twobit::convert::to_2bit;

    #[derive(Debug, Parser)]
    struct Harness {
        #[command(flatten)]
        args: ScoreArgs,
    }

    static NEXT_TEMP_ID: AtomicUsize = AtomicUsize::new(0);

    struct TempDir {
        path: PathBuf,
    }

    impl TempDir {
        fn new() -> Self {
            let id = NEXT_TEMP_ID.fetch_add(1, Ordering::Relaxed);
            let path = std::env::temp_dir()
                .join(format!("chaintools-score-test-{}-{id}", std::process::id()));
            fs::create_dir_all(&path).expect("create temp dir");
            Self { path }
        }

        fn path(&self) -> &Path {
            &self.path
        }
    }

    impl Drop for TempDir {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.path);
        }
    }

    fn write_twobit(path: &Path, fasta: &str) {
        let reader = FastaReader::mem_open(fasta.as_bytes().to_vec()).expect("open FASTA");
        let mut writer = BufWriter::new(File::create(path).expect("create 2bit"));
        to_2bit(&mut writer, &reader).expect("write 2bit");
        writer.flush().expect("flush 2bit");
    }

    fn base_args(reference: PathBuf, query: PathBuf) -> ScoreArgs {
        ScoreArgs {
            reference,
            query,
            chain: None,
            out_chain: None,
            compression: CompressArgs::default(),
            min_score: 1_000,
            score_scheme: None,
            linear_gap: None,
            sort_by_score: false,
            skip_missing_chains: false,
        }
    }

    fn run_command(args: ScoreArgs, stdin_data: &str) -> Vec<u8> {
        run_command_io(args, stdin_data).0
    }

    fn run_command_io(args: ScoreArgs, stdin_data: &str) -> (Vec<u8>, Vec<u8>) {
        let mut stdin = Cursor::new(stdin_data.as_bytes());
        let mut stdout = Vec::new();
        let mut stderr = Vec::new();
        run(args, &mut stdin, &mut stdout, &mut stderr).expect("score run");
        (stdout, stderr)
    }

    #[test]
    fn missing_reference_is_rejected_up_front() {
        let temp = TempDir::new();
        let query = temp.path().join("q.2bit");
        write_twobit(&query, ">chr1\nACGT\n");

        let mut args = base_args(temp.path().join("missing.2bit"), query);
        args.min_score = 1;
        let mut stdin = Cursor::new(Vec::<u8>::new());
        let mut stdout = Vec::new();
        let mut stderr = Vec::new();
        let err = run(args, &mut stdin, &mut stdout, &mut stderr)
            .expect_err("missing reference should be rejected up front");

        assert!(err.to_string().contains("reference file does not exist"));
        assert!(stdout.is_empty(), "no output before the pre-check fails");
    }

    #[test]
    fn missing_score_scheme_is_rejected_up_front() {
        let temp = TempDir::new();
        let reference = temp.path().join("t.2bit");
        let query = temp.path().join("q.2bit");
        write_twobit(&reference, ">chr1\nACGT\n");
        write_twobit(&query, ">chr1\nACGT\n");

        let mut args = base_args(reference, query);
        args.score_scheme = Some(temp.path().join("missing_matrix.txt"));
        let mut stdin = Cursor::new(Vec::<u8>::new());
        let mut stdout = Vec::new();
        let mut stderr = Vec::new();
        let err = run(args, &mut stdin, &mut stdout, &mut stderr)
            .expect_err("missing score scheme should be rejected up front");

        assert!(err.to_string().contains("score scheme file does not exist"));
    }

    #[test]
    fn parses_minimal_args_with_defaults() {
        let cli =
            Harness::try_parse_from(["chaintools", "--reference", "t.2bit", "--query", "q.2bit"])
                .expect("score arguments should parse");

        assert_eq!(cli.args.reference, PathBuf::from("t.2bit"));
        assert_eq!(cli.args.query, PathBuf::from("q.2bit"));
        assert!(cli.args.chain.is_none());
        assert!(cli.args.out_chain.is_none());
        assert_eq!(cli.args.min_score, 1_000);
        assert!(cli.args.score_scheme.is_none());
        assert!(cli.args.linear_gap.is_none());
        assert!(!cli.args.sort_by_score);
    }

    #[test]
    fn parses_score_scheme_and_linear_gap() {
        let cli = Harness::try_parse_from([
            "chaintools",
            "--reference",
            "t.2bit",
            "--query",
            "q.2bit",
            "--score-scheme",
            "matrix.txt",
            "--linear-gap",
            "medium",
            "--min-score",
            "2000",
            "--sort-by-score",
        ])
        .expect("score arguments should parse");

        assert_eq!(cli.args.score_scheme, Some(PathBuf::from("matrix.txt")));
        assert_eq!(cli.args.linear_gap.as_deref(), Some("medium"));
        assert_eq!(cli.args.min_score, 2_000);
        assert!(cli.args.sort_by_score);
    }

    #[test]
    fn rescores_overwrites_header_score() {
        let temp = TempDir::new();
        let reference = temp.path().join("t.2bit");
        let query = temp.path().join("q.2bit");
        write_twobit(&reference, ">chr1\nACGTACGT\n");
        write_twobit(&query, ">chr1\nACGTACGT\n");

        // Input score is a lie (5); recomputed score is 764. Lower the
        // threshold so the rescored chain is kept (764 < default min 1000).
        let input = "chain 5 chr1 8 + 0 8 chr1 8 + 0 8 1\n8\n\n";
        let mut args = base_args(reference, query);
        args.min_score = 100;
        let stdout = run_command(args, input);
        let expected = "chain 764 chr1 8 + 0 8 chr1 8 + 0 8 1\n8\n\n";
        assert_eq!(String::from_utf8(stdout).unwrap(), expected);
    }

    #[test]
    fn drops_chains_below_min_score() {
        let temp = TempDir::new();
        let reference = temp.path().join("t.2bit");
        let query = temp.path().join("q.2bit");
        write_twobit(&reference, ">chr1\nACGT\n");
        write_twobit(&query, ">chr1\nACGT\n");

        // Recomputed score is 382 < default min 1000 -> dropped.
        let input = "chain 999999 chr1 4 + 0 4 chr1 4 + 0 4 1\n4\n\n";
        let mut args = base_args(reference.clone(), query.clone());
        let stdout = run_command(args, input);
        assert!(stdout.is_empty(), "below-min chain should be dropped");

        // Lower the threshold and it is kept with the recomputed score.
        args = base_args(reference, query);
        args.min_score = 100;
        let stdout = run_command(args, input);
        assert_eq!(
            String::from_utf8(stdout).unwrap(),
            "chain 382 chr1 4 + 0 4 chr1 4 + 0 4 1\n4\n\n"
        );
    }

    #[test]
    fn preserves_comments_inline_in_input_order() {
        let temp = TempDir::new();
        let reference = temp.path().join("t.2bit");
        let query = temp.path().join("q.2bit");
        write_twobit(&reference, ">chr1\nACGTACGT\n");
        write_twobit(&query, ">chr1\nACGTACGT\n");

        let input = concat!(
            "#meta-one\n",
            "chain 0 chr1 8 + 0 8 chr1 8 + 0 8 7\n",
            "8\n\n",
            "#meta-two\n",
            "chain 0 chr1 4 + 0 4 chr1 4 + 0 4 8\n",
            "4\n\n"
        );
        let mut args = base_args(reference, query);
        args.min_score = 100;
        let stdout = run_command(args, input);
        let expected = concat!(
            "#meta-one\n",
            "chain 764 chr1 8 + 0 8 chr1 8 + 0 8 7\n",
            "8\n\n",
            "#meta-two\n",
            "chain 382 chr1 4 + 0 4 chr1 4 + 0 4 8\n",
            "4\n\n"
        );
        assert_eq!(String::from_utf8(stdout).unwrap(), expected);
    }

    #[test]
    fn sort_by_score_emits_comments_then_descending() {
        let temp = TempDir::new();
        let reference = temp.path().join("t.2bit");
        let query = temp.path().join("q.2bit");
        write_twobit(&reference, ">chr1\nACGTACGT\n");
        write_twobit(&query, ">chr1\nACGTACGT\n");

        // First chain rescores to 382, second to 764. Sorted desc => 764 first.
        let input = concat!(
            "#header\n",
            "chain 0 chr1 4 + 0 4 chr1 4 + 0 4 1\n",
            "4\n\n",
            "chain 0 chr1 8 + 0 8 chr1 8 + 0 8 2\n",
            "8\n\n"
        );
        let mut args = base_args(reference, query);
        args.min_score = 100;
        args.sort_by_score = true;
        let stdout = run_command(args, input);
        let expected = concat!(
            "#header\n",
            "chain 764 chr1 8 + 0 8 chr1 8 + 0 8 2\n",
            "8\n\n",
            "chain 382 chr1 4 + 0 4 chr1 4 + 0 4 1\n",
            "4\n\n"
        );
        assert_eq!(String::from_utf8(stdout).unwrap(), expected);
    }

    #[test]
    fn rejects_unsupported_reference_path() {
        // The files exist (so the existence pre-check passes) but the reference
        // has an unsupported extension, exercising format detection.
        let temp = TempDir::new();
        let reference = temp.path().join("reference.txt");
        let query = temp.path().join("query.2bit");
        fs::write(&reference, "not a sequence\n").expect("write reference");
        write_twobit(&query, ">chr1\nACGT\n");

        let mut stdin = Cursor::new(Vec::<u8>::new());
        let mut stdout = Vec::new();
        let mut stderr = Vec::new();

        let err = run(
            ScoreArgs {
                reference,
                query,
                chain: None,
                out_chain: None,
                compression: CompressArgs::default(),
                min_score: 1_000,
                score_scheme: None,
                linear_gap: None,
                sort_by_score: false,
                skip_missing_chains: false,
            },
            &mut stdin,
            &mut stdout,
            &mut stderr,
        )
        .expect_err("unsupported reference should be rejected");

        assert!(err.to_string().contains("unsupported sequence format"));
    }

    #[test]
    fn minus_strand_query_is_reverse_complemented() {
        let temp = TempDir::new();
        let reference = temp.path().join("t.2bit");
        let query = temp.path().join("q.2bit");
        write_twobit(&reference, ">chr1\nAGTC\n");
        write_twobit(&query, ">chr1\nTTGACTAA\n");

        // RC of query[2..6] = "GACT" -> "AGTC" == reference. Score 382.
        let input = "chain 0 chr1 4 + 0 4 chr1 8 - 2 6 1\n4\n\n";
        let mut args = base_args(reference, query);
        args.min_score = 100;
        let stdout = run_command(args, input);
        assert_eq!(
            String::from_utf8(stdout).unwrap(),
            "chain 382 chr1 4 + 0 4 chr1 8 - 2 6 1\n4\n\n"
        );
    }

    #[cfg(feature = "gzip")]
    #[test]
    fn gzip_output_writes_compressed_kept_chain() {
        let temp = TempDir::new();
        let reference = temp.path().join("t.2bit");
        let query = temp.path().join("q.2bit");
        let output = temp.path().join("output.chain.gz");
        write_twobit(&reference, ">chr1\nACGTACGT\n");
        write_twobit(&query, ">chr1\nACGTACGT\n");

        let input = "chain 0 chr1 8 + 0 8 chr1 8 + 0 8 1\n8\n\n";
        let mut stdin = Cursor::new(input.as_bytes());
        let mut stdout = Vec::new();
        let mut stderr = Vec::new();
        let mut args = base_args(reference, query);
        args.out_chain = Some(output.clone());
        args.compression.gzip = true;
        args.min_score = 100;
        run(args, &mut stdin, &mut stdout, &mut stderr).expect("score run");

        let mut decoded = String::new();
        MultiGzDecoder::new(Cursor::new(fs::read(output).expect("read gzip output")))
            .read_to_string(&mut decoded)
            .expect("decode gzip output");
        assert_eq!(decoded, "chain 764 chr1 8 + 0 8 chr1 8 + 0 8 1\n8\n\n");
    }

    #[test]
    fn score_scheme_file_is_applied() {
        let temp = TempDir::new();
        let reference = temp.path().join("t.2bit");
        let query = temp.path().join("q.2bit");
        let scheme = temp.path().join("matrix.txt");
        write_twobit(&reference, ">chr1\nACGT\n");
        write_twobit(&query, ">chr1\nACGT\n");
        // All-tens matrix: every ACGT pair scores 10. ACGT vs ACGT = 40.
        fs::write(
            &scheme,
            "A C G T\n10 10 10 10\n10 10 10 10\n10 10 10 10\n10 10 10 10\n",
        )
        .expect("write scheme");

        let input = "chain 0 chr1 4 + 0 4 chr1 4 + 0 4 1\n4\n\n";
        let mut args = base_args(reference, query);
        args.score_scheme = Some(scheme);
        args.min_score = 1;
        let stdout = run_command(args, input);
        assert_eq!(
            String::from_utf8(stdout).unwrap(),
            "chain 40 chr1 4 + 0 4 chr1 4 + 0 4 1\n4\n\n"
        );
    }

    #[test]
    fn linear_gap_alias_changes_gap_cost() {
        let temp = TempDir::new();
        let reference = temp.path().join("t.2bit");
        let query = temp.path().join("q.2bit");
        write_twobit(&reference, ">chr1\nACGTACGT\n");
        write_twobit(&query, ">chr1\nACGTNNACGT\n");

        // Two ACGT blocks (382 each) with a query gap of 2.
        let input = "chain 0 chr1 8 + 0 8 chr1 10 + 0 10 1\n4\t0\t2\n4\n\n";

        // Default (loose): cost(2,0) = 360 -> 382 + 382 - 360 = 404.
        let mut args = base_args(reference.clone(), query.clone());
        args.min_score = 1;
        let stdout = run_command(args, input);
        assert_eq!(
            String::from_utf8(stdout).unwrap(),
            "chain 404 chr1 8 + 0 8 chr1 10 + 0 10 1\n4\t0\t2\n4\n\n"
        );

        // Medium: cost(2,0) = 425 -> 382 + 382 - 425 = 339.
        let mut args = base_args(reference, query);
        args.min_score = 1;
        args.linear_gap = Some("medium".to_owned());
        let stdout = run_command(args, input);
        assert_eq!(
            String::from_utf8(stdout).unwrap(),
            "chain 339 chr1 8 + 0 8 chr1 10 + 0 10 1\n4\t0\t2\n4\n\n"
        );
    }

    #[test]
    fn missing_sequence_errors_without_flag() {
        let temp = TempDir::new();
        let reference = temp.path().join("t.2bit");
        let query = temp.path().join("q.2bit");
        write_twobit(&reference, ">chr1\nACGTACGT\n");
        write_twobit(&query, ">chr1\nACGTACGT\n");

        // References chrZ, which is absent from the 2bit.
        let input = "chain 0 chrZ 8 + 0 8 chrZ 8 + 0 8 1\n8\n\n";
        let mut stdin = Cursor::new(input.as_bytes());
        let mut stdout = Vec::new();
        let mut stderr = Vec::new();
        let mut args = base_args(reference, query);
        args.min_score = 1;
        let err = run(args, &mut stdin, &mut stdout, &mut stderr)
            .expect_err("missing sequence should error without --skip-missing-chains");
        assert!(err.to_string().contains("missing sequence"));
    }

    #[test]
    fn skip_missing_chains_drops_and_warns() {
        let temp = TempDir::new();
        let reference = temp.path().join("t.2bit");
        let query = temp.path().join("q.2bit");
        write_twobit(&reference, ">chr1\nACGTACGT\n");
        write_twobit(&query, ">chr1\nACGTACGT\n");

        // First chain references absent chrZ; second is valid on chr1 (-> 764).
        let input = concat!(
            "chain 0 chrZ 8 + 0 8 chrZ 8 + 0 8 1\n8\n\n",
            "chain 0 chr1 8 + 0 8 chr1 8 + 0 8 2\n8\n\n"
        );
        let mut args = base_args(reference, query);
        args.min_score = 1;
        args.skip_missing_chains = true;
        let (stdout, stderr) = run_command_io(args, input);

        // Only the valid chain survives, with its recomputed score.
        assert_eq!(
            String::from_utf8(stdout).unwrap(),
            "chain 764 chr1 8 + 0 8 chr1 8 + 0 8 2\n8\n\n"
        );

        // The warning reports the count and the specific dropped chain line.
        let warn = String::from_utf8(stderr).unwrap();
        assert!(
            warn.contains("WARN: skipped 1 chain(s) referencing sequences missing"),
            "missing count warning: {warn}"
        );
        assert!(
            warn.contains("missing sequence 'chrZ'"),
            "missing name in warning: {warn}"
        );
        assert!(
            warn.contains("chain 0 chrZ 8 + 0 8 chrZ 8 + 0 8 1"),
            "dropped chain header in warning: {warn}"
        );
    }
}
