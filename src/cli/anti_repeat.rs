// Copyright (c) 2026 Alejandro Gonzales-Irribarren <alejandrxgzi@gmail.com>
// Distributed under the terms of the Apache License, Version 2.0.

use std::collections::HashSet;
use std::io::{self, BufRead, Write};
use std::path::{Path, PathBuf};

use chaintools::StreamItem;
use chaintools::io::writer::LineWriter;
use chaintools::seq::antirepeat::{AntiRepeatConfig, AntiRepeatEngine};
use clap::Args;

use super::CliError;
use super::batch::for_chains;
use super::output::CompressArgs;

/// Command-line arguments for the anti-repeat subcommand.
///
/// Filters chain files by removing alignments dominated by repeats or
/// degenerate DNA. Requires reference and query sequence files for analysis.
///
/// # Examples
///
/// ```bash
/// chaintools anti-repeat --reference reference.2bit --query query.2bit --chain input.chain --out-chain filtered.chain
/// ```
#[derive(Debug, Args)]
pub struct AntiRepeatArgs {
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
        help = "Path for the filtered chain output. If not provided, output is written to standard output."
    )]
    out_chain: Option<PathBuf>,

    #[command(flatten)]
    compression: CompressArgs,

    #[arg(
        short = 'm',
        long = "min-score",
        default_value_t = 5_000,
        value_name = "SCORE",
        help = "Minimum adjusted chain score required to keep a chain"
    )]
    min_score: i64,

    #[arg(
        short = 'M',
        long = "no-check-score",
        default_value_t = 200_000,
        value_name = "SCORE",
        help = "Chains scoring at least this value bypass sequence-based checks"
    )]
    no_check_score: i64,
}

/// Runs the anti-repeat subcommand.
///
/// Filters chain alignments dominated by repeats or degenerate DNA
/// using reference and query sequence data.
///
/// # Arguments
///
/// * `args` - Anti-repeat arguments with reference/query sequences
/// * `stdin` - Input stream (used if no --chain provided)
/// * `stdout` - Output stream (used if no --out-chain provided)
/// * `_stderr` - Error/logging output
///
/// # Output
///
/// Returns `Ok(())` on success or `Err(CliError)` on failure
///
/// # Examples
///
/// ```bash
/// # Filter repeats using 2bit files
/// chaintools anti-repeat --reference reference.2bit --query query.2bit --chain input.chain --out-chain filtered.chain
///
/// # Filter from stdin with gzip output
/// chaintools anti-repeat --reference ref.2bit --query qry.2bit --gzip > output.chain.gz
/// ```
pub fn run<R, W, E>(
    args: AntiRepeatArgs,
    stdin: &mut R,
    stdout: &mut W,
    _stderr: &mut E,
) -> Result<(), CliError>
where
    R: BufRead,
    W: Write,
    E: Write,
{
    let encoding = args.compression.encoding(args.out_chain.as_deref())?;
    super::ensure_inputs_exist(
        &[("reference", &args.reference), ("query", &args.query)],
        &[("input chain", args.chain.as_deref())],
    )?;
    if let Some(output) = &args.out_chain {
        let inputs = [
            ("chain", args.chain.as_deref()),
            ("reference", Some(&*args.reference)),
            ("query", Some(&*args.query)),
        ];
        super::validate_distinct_paths("--out-chain", output, &inputs)?;
    }

    log::info!(
        "anti-repeat: reference={}, query={}, min_score={}, no_check_score={}",
        args.reference.display(),
        args.query.display(),
        args.min_score,
        args.no_check_score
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

    let config = AntiRepeatConfig {
        min_score: args.min_score,
        no_check_score: args.no_check_score,
    };
    // When the input is a real file we can cheaply pre-scan its headers to learn
    // which reference/query sequences are actually referenced, and preload only
    // those. A stdin pipe cannot be rewound, so fall back to loading everything.
    let engine = match args.chain.as_deref() {
        Some(path) => {
            let (reference_names, query_names) = collect_referenced_names(path)?;
            log::info!(
                "pre-scan: {} reference and {} query sequences referenced",
                reference_names.len(),
                query_names.len()
            );
            AntiRepeatEngine::new_filtered(
                &args.reference,
                &args.query,
                config,
                Some(&reference_names),
                Some(&query_names),
            )?
        }
        None => AntiRepeatEngine::new(&args.reference, &args.query, config)?,
    };

    encoding.write_to(args.out_chain.as_deref(), stdout, |mut out| {
        process(&args, stdin, &engine, &mut out)
    })
}

/// Distinct reference and query sequence names referenced by a chain file.
pub(super) type ReferencedNames = (HashSet<Vec<u8>>, HashSet<Vec<u8>>);

/// Collects the reference and query sequence names referenced by a chain file.
///
/// Performs a cheap header-only pass over the chain file (block lines are
/// skipped, not parsed), returning the distinct reference and query names so the
/// engine can preload only the sequences that are actually used. This reads the
/// file once in addition to the main processing pass; for gzip inputs the file
/// is decompressed twice. The returned names never influence which bytes reach
/// the filters — they only bound how much sequence is loaded into memory.
///
/// # Arguments
///
/// * `path` - Path to the input chain file (plain or gzip)
///
/// # Output
///
/// Returns `Ok((reference_names, query_names))` or `Err(CliError)` on failure
pub(super) fn collect_referenced_names(path: &Path) -> Result<ReferencedNames, CliError> {
    let mut names = ReferencedNames::default();
    for_chains(
        std::slice::from_ref(&path.to_path_buf()),
        &mut io::empty(),
        &mut io::sink(),
        |_| {},
        |reader, _, (reference_names, query_names): &mut ReferencedNames| {
            while let Some(header) = reader.next_header()? {
                if !reference_names.contains(header.reference_name.as_slice()) {
                    reference_names.insert(header.reference_name);
                }
                if !query_names.contains(header.query_name.as_slice()) {
                    query_names.insert(header.query_name);
                }
                reader.skip_blocks()?;
            }
            Ok(())
        },
        |(reference_names, query_names)| {
            names.0.extend(reference_names);
            names.1.extend(query_names);
            Ok(())
        },
    )?;
    Ok(names)
}

/// Writes the chains of the input that pass the anti-repeat engine, in their order,
/// with the metadata lines between them.
fn process<R: BufRead, W: Write>(
    args: &AntiRepeatArgs,
    stdin: &mut R,
    engine: &AntiRepeatEngine,
    writer: &mut W,
) -> Result<(), CliError> {
    let mut read = 0;
    let mut kept = 0;
    let mut batches = 0;
    for_chains(
        args.chain.as_slice(),
        stdin,
        writer,
        |input| log::debug!("checking {input}"),
        |reader, out, (read, kept): &mut (u64, u64)| {
            let mut blocks = Vec::new();
            let mut out = LineWriter::new(out);
            while let Some(item) = reader.next_item()? {
                match item {
                    StreamItem::MetaLine(line) => {
                        out.text(&line)?;
                        out.text(b"\n")?;
                    }
                    StreamItem::Header(header) => {
                        reader.read_blocks_into(header.offset, &mut blocks)?;
                        let chain = header.into_chain(blocks);
                        *read += 1;
                        if engine.chain_passes(&chain)? {
                            *kept += 1;
                            out.header(&chain, chain.id)?;
                            out.blocks(&chain.blocks)?;
                        }
                        blocks = chain.blocks;
                    }
                }
            }
            Ok(out.finish()?)
        },
        |new| {
            log::debug!(
                "flushed batch: {} read, {} kept, {} dropped",
                new.0,
                new.1,
                new.0 - new.1
            );
            read += new.0;
            kept += new.1;
            batches += 1;
            Ok(())
        },
    )?;

    super::log_summary(
        "anti-repeat",
        &[
            ("read", read),
            ("kept", kept),
            ("dropped", read - kept),
            ("batches", batches),
        ],
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use clap::Parser;
    #[cfg(feature = "gzip")]
    use flate2::{Compression, read::MultiGzDecoder, write::GzEncoder};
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
        args: AntiRepeatArgs,
    }

    static NEXT_TEMP_ID: AtomicUsize = AtomicUsize::new(0);

    struct TempDir {
        path: PathBuf,
    }

    impl TempDir {
        fn new() -> Self {
            let id = NEXT_TEMP_ID.fetch_add(1, Ordering::Relaxed);
            let path = std::env::temp_dir().join(format!(
                "chaintools-antirepeat-test-{}-{id}",
                std::process::id()
            ));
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

    fn write_text(path: &Path, contents: &str) {
        fs::write(path, contents).expect("write text file");
    }

    #[cfg(feature = "gzip")]
    fn write_gzip_text(path: &Path, contents: &str) {
        let file = File::create(path).expect("create gzip file");
        let mut encoder = GzEncoder::new(file, Compression::default());
        encoder
            .write_all(contents.as_bytes())
            .expect("write gzip contents");
        encoder.finish().expect("finish gzip file");
    }

    fn run_command(args: AntiRepeatArgs, stdin_data: &str) -> (Vec<u8>, Vec<u8>) {
        let mut stdin = Cursor::new(stdin_data.as_bytes());
        let mut stdout = Vec::new();
        let mut stderr = Vec::new();
        run(args, &mut stdin, &mut stdout, &mut stderr).expect("anti-repeat run");
        (stdout, stderr)
    }

    #[test]
    fn parses_minimal_args() {
        let cli = Harness::try_parse_from([
            "chaintools",
            "--reference",
            "reference.2bit",
            "--query",
            "query.2bit",
        ])
        .expect("anti-repeat arguments should parse");

        assert_eq!(cli.args.reference, PathBuf::from("reference.2bit"));
        assert_eq!(cli.args.query, PathBuf::from("query.2bit"));
        assert!(cli.args.chain.is_none());
        assert!(cli.args.out_chain.is_none());
        assert_eq!(cli.args.min_score, 5_000);
        assert_eq!(cli.args.no_check_score, 200_000);
    }

    #[test]
    fn rejects_unsupported_reference_or_query_paths() {
        // The files exist (so the existence pre-check passes) but the reference
        // has an unsupported extension, exercising format detection.
        let temp = TempDir::new();
        let reference = temp.path().join("reference.txt");
        let query = temp.path().join("query.2bit");
        write_text(&reference, "not a sequence\n");
        write_twobit(&query, ">chr1\nACGT\n");

        let mut stdin = Cursor::new(Vec::<u8>::new());
        let mut stdout = Vec::new();
        let mut stderr = Vec::new();

        let err = run(
            AntiRepeatArgs {
                reference,
                query,
                chain: None,
                out_chain: None,
                compression: CompressArgs::default(),
                min_score: 5_000,
                no_check_score: 200_000,
            },
            &mut stdin,
            &mut stdout,
            &mut stderr,
        )
        .expect_err("unsupported reference should be rejected");

        assert!(err.to_string().contains("unsupported sequence format"));
    }

    #[test]
    fn missing_reference_is_rejected_up_front() {
        let temp = TempDir::new();
        let query = temp.path().join("query.2bit");
        write_twobit(&query, ">chr1\nACGT\n");

        let mut stdin = Cursor::new(Vec::<u8>::new());
        let mut stdout = Vec::new();
        let mut stderr = Vec::new();
        let err = run(
            AntiRepeatArgs {
                reference: temp.path().join("missing.2bit"),
                query,
                chain: None,
                out_chain: None,
                compression: CompressArgs::default(),
                min_score: 5_000,
                no_check_score: 200_000,
            },
            &mut stdin,
            &mut stdout,
            &mut stderr,
        )
        .expect_err("missing reference should be rejected up front");

        assert!(err.to_string().contains("reference file does not exist"));
        assert!(stdout.is_empty(), "no output before the pre-check fails");
    }

    #[test]
    fn missing_query_is_rejected_up_front() {
        let temp = TempDir::new();
        let reference = temp.path().join("reference.2bit");
        write_twobit(&reference, ">chr1\nACGT\n");

        let mut stdin = Cursor::new(Vec::<u8>::new());
        let mut stdout = Vec::new();
        let mut stderr = Vec::new();
        let err = run(
            AntiRepeatArgs {
                reference,
                query: temp.path().join("missing.2bit"),
                chain: None,
                out_chain: None,
                compression: CompressArgs::default(),
                min_score: 5_000,
                no_check_score: 200_000,
            },
            &mut stdin,
            &mut stdout,
            &mut stderr,
        )
        .expect_err("missing query should be rejected up front");

        assert!(err.to_string().contains("query file does not exist"));
    }

    #[test]
    fn missing_input_chain_is_rejected_up_front() {
        let temp = TempDir::new();
        let reference = temp.path().join("reference.2bit");
        let query = temp.path().join("query.2bit");
        write_twobit(&reference, ">chr1\nACGT\n");
        write_twobit(&query, ">chr1\nACGT\n");

        let mut stdin = Cursor::new(Vec::<u8>::new());
        let mut stdout = Vec::new();
        let mut stderr = Vec::new();
        let err = run(
            AntiRepeatArgs {
                reference,
                query,
                chain: Some(temp.path().join("missing.chain")),
                out_chain: None,
                compression: CompressArgs::default(),
                min_score: 5_000,
                no_check_score: 200_000,
            },
            &mut stdin,
            &mut stdout,
            &mut stderr,
        )
        .expect_err("missing input chain should be rejected up front");

        assert!(err.to_string().contains("input chain file does not exist"));
    }

    #[test]
    fn preserves_metadata_and_kept_chain_format_on_stdin() {
        let temp = TempDir::new();
        let reference = temp.path().join("reference.2bit");
        let query = temp.path().join("query.2bit");
        write_twobit(&reference, ">chr1\nAAAA\n");
        write_twobit(&query, ">chr1\naaaa\n");

        let input = concat!(
            "#meta-one\n",
            "chain 250000 chr1 4 + 0 4 chr1 4 + 0 4 7\n",
            "4\n\n",
            "#meta-two\n",
            "chain 10000 chr1 4 + 0 4 chr1 4 + 0 4 8\n",
            "4\n\n"
        );

        let (stdout, _) = run_command(
            AntiRepeatArgs {
                reference,
                query,
                chain: None,
                out_chain: None,
                compression: CompressArgs::default(),
                min_score: 5_000,
                no_check_score: 200_000,
            },
            input,
        );

        let expected = concat!(
            "#meta-one\n",
            "chain 250000 chr1 4 + 0 4 chr1 4 + 0 4 7\n",
            "4\n\n",
            "#meta-two\n"
        );
        assert_eq!(String::from_utf8(stdout).unwrap(), expected);
    }

    #[test]
    fn minus_strand_query_fetch_is_reverse_complemented() {
        let temp = TempDir::new();
        let reference = temp.path().join("reference.2bit");
        let query = temp.path().join("query.2bit");
        write_twobit(&reference, ">chr1\nAGTC\n");
        write_twobit(&query, ">chr1\nTTGACTAA\n");

        let chain = "chain 10000 chr1 4 + 0 4 chr1 8 - 2 6 1\n4\n\n";
        let (stdout, _) = run_command(
            AntiRepeatArgs {
                reference,
                query,
                chain: None,
                out_chain: None,
                compression: CompressArgs::default(),
                min_score: 5_000,
                no_check_score: 200_000,
            },
            chain,
        );

        assert_eq!(String::from_utf8(stdout).unwrap(), chain);
    }

    #[test]
    fn all_n_matches_are_rejected_like_ucsc() {
        let temp = TempDir::new();
        let reference = temp.path().join("reference.2bit");
        let query = temp.path().join("query.2bit");
        write_twobit(&reference, ">chr1\nNNNN\n");
        write_twobit(&query, ">chr1\nNNNN\n");

        let chain = "chain 10000 chr1 4 + 0 4 chr1 4 + 0 4 1\n4\n\n";
        let (stdout, _) = run_command(
            AntiRepeatArgs {
                reference,
                query,
                chain: None,
                out_chain: None,
                compression: CompressArgs::default(),
                min_score: 5_000,
                no_check_score: 200_000,
            },
            chain,
        );

        assert!(stdout.is_empty(), "all-N chain should be discarded");
    }

    #[test]
    fn plain_fasta_inputs_are_supported() {
        let temp = TempDir::new();
        let reference = temp.path().join("reference.fasta");
        let query = temp.path().join("query.fa");
        write_text(&reference, ">chr1 reference\nACGT\n");
        write_text(&query, ">chr1 query\nACGT\n");

        let chain = "chain 10000 chr1 4 + 0 4 chr1 4 + 0 4 1\n4\n\n";
        let (stdout, _) = run_command(
            AntiRepeatArgs {
                reference,
                query,
                chain: None,
                out_chain: None,
                compression: CompressArgs::default(),
                min_score: 5_000,
                no_check_score: 200_000,
            },
            chain,
        );

        assert_eq!(String::from_utf8(stdout).unwrap(), chain);
    }

    #[test]
    fn file_input_prescans_and_loads_only_referenced_sequences() {
        // Exercises the --chain file path: a header pre-scan collects referenced
        // names and only those sequences are preloaded. chr2 exists in both 2bit
        // files but is never referenced; the kept chain must still be emitted in
        // canonical dense format, identical to the load-everything path.
        let temp = TempDir::new();
        let reference = temp.path().join("reference.2bit");
        let query = temp.path().join("query.2bit");
        write_twobit(&reference, ">chr1\nACGTACGTAC\n>chr2\nNNNNNNNNNN\n");
        write_twobit(&query, ">chr1\nACGTACGTAC\n>chr2\nNNNNNNNNNN\n");

        let chain_path = temp.path().join("in.chain");
        let chain = "chain 10000 chr1 10 + 0 10 chr1 10 + 0 10 1\n10\n\n";
        write_text(&chain_path, chain);

        let mut stdin = Cursor::new(Vec::<u8>::new());
        let mut stdout = Vec::new();
        let mut stderr = Vec::new();
        run(
            AntiRepeatArgs {
                reference,
                query,
                chain: Some(chain_path),
                out_chain: None,
                compression: CompressArgs::default(),
                min_score: 5_000,
                no_check_score: 200_000,
            },
            &mut stdin,
            &mut stdout,
            &mut stderr,
        )
        .expect("anti-repeat run");

        assert_eq!(String::from_utf8(stdout).unwrap(), chain);
    }

    #[cfg(feature = "gzip")]
    #[test]
    fn gzipped_fasta_inputs_are_supported() {
        let temp = TempDir::new();
        let reference = temp.path().join("reference.fasta.gz");
        let query = temp.path().join("query.fa.gz");
        write_gzip_text(&reference, ">chr1 reference\nACGT\n");
        write_gzip_text(&query, ">chr1 query\nACGT\n");

        let chain = "chain 10000 chr1 4 + 0 4 chr1 4 + 0 4 1\n4\n\n";
        let (stdout, _) = run_command(
            AntiRepeatArgs {
                reference,
                query,
                chain: None,
                out_chain: None,
                compression: CompressArgs::default(),
                min_score: 5_000,
                no_check_score: 200_000,
            },
            chain,
        );

        assert_eq!(String::from_utf8(stdout).unwrap(), chain);
    }

    #[cfg(feature = "gzip")]
    #[test]
    fn gzip_output_writes_compressed_kept_chain() {
        let temp = TempDir::new();
        let reference = temp.path().join("reference.2bit");
        let query = temp.path().join("query.2bit");
        let output = temp.path().join("output.chain.gz");
        write_twobit(&reference, ">chr1\nACGT\n");
        write_twobit(&query, ">chr1\nACGT\n");

        let chain = "chain 10000 chr1 4 + 0 4 chr1 4 + 0 4 1\n4\n\n";
        let mut stdin = Cursor::new(chain.as_bytes());
        let mut stdout = Vec::new();
        let mut stderr = Vec::new();
        run(
            AntiRepeatArgs {
                reference,
                query,
                chain: None,
                out_chain: Some(output.clone()),
                compression: CompressArgs {
                    gzip: true,
                    ..CompressArgs::default()
                },
                min_score: 5_000,
                no_check_score: 200_000,
            },
            &mut stdin,
            &mut stdout,
            &mut stderr,
        )
        .expect("anti-repeat run");

        let mut decoded = String::new();
        MultiGzDecoder::new(Cursor::new(fs::read(output).expect("read gzip output")))
            .read_to_string(&mut decoded)
            .expect("decode gzip output");
        assert_eq!(decoded, chain);
    }
}
