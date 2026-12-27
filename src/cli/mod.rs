// Copyright (c) 2026 Alejandro Gonzales-Irribarren <alejandrxgzi@gmail.com>
// Distributed under the terms of the Apache License, Version 2.0.

mod align;
pub mod anti_repeat;
mod batch;
pub mod bed;
pub mod compare;
pub mod compose;
pub mod convert;
pub mod coverage;
#[cfg(feature = "table")]
pub mod depth;
pub mod filter;
pub mod liftover;
pub mod merge;
pub mod output;
#[cfg(feature = "table")]
pub mod query;
pub mod score;
pub mod sort;
mod sort_core;
pub mod split;
#[cfg(feature = "sql")]
pub mod sql;
pub mod stats;
pub mod swap;
#[cfg(feature = "table")]
mod table;

use std::fmt;
use std::io::{self, BufRead, Write};
use std::path::{Path, PathBuf};

use chaintools::ChainError;
use clap::{Parser, Subcommand};
use log::LevelFilter;

/// Command-line interface for chaintools.
///
/// Provides the main CLI entry point with global options for
/// thread count and logging level, plus subcommands.
#[derive(Debug, Parser)]
#[command(name = "chaintools")]
#[command(about = "work with .chain files in rust")]
#[command(version = env!("CARGO_PKG_VERSION"))]
#[command(author = env!("CARGO_PKG_AUTHORS"))]
pub struct Cli {
    #[arg(
        short = 't',
        long,
        global = true,
        value_name = "N",
        help_heading = "Global Options",
        default_value_t = num_cpus::get()
    )]
    threads: usize,

    #[arg(
        long,
        global = true,
        value_name = "LEVEL",
        help = "Set CLI logging level: off, error, warn, info, debug, trace",
        help_heading = "Global Options"
    )]
    level: Option<LevelFilter>,

    #[command(subcommand)]
    command: Command,
}

/// Subcommands available in the chaintools CLI.
#[derive(Debug, Subcommand)]
#[allow(clippy::large_enum_variant)]
enum Command {
    #[command(
        name = "antirepeat",
        alias = "anti-repeat",
        about = "Filter chains dominated by repeats or degenerate DNA"
    )]
    AntiRepeat(anti_repeat::AntiRepeatArgs),
    #[command(about = "Convert chain files to BED")]
    Bed(bed::BedArgs),
    #[command(about = "Compare exact mappings, coverage, ambiguity, and continuity")]
    Compare(compare::CompareArgs),
    #[command(about = "Make chains from A to C of chains from A to B and from B to C")]
    Compose(compose::ComposeArgs),
    #[command(about = "Convert chain files to VCF, MAF, PAF, BAM, or a table, and back")]
    Convert(convert::ConvertArgs),
    #[command(about = "Measure annotation feature coverage by aligned chain blocks")]
    Coverage(coverage::CoverageArgs),
    #[cfg(feature = "table")]
    #[command(about = "Count the species aligned to each base of the reference (from tables)")]
    Depth(depth::DepthArgs),
    #[command(about = "Filter chain files")]
    Filter(filter::FilterArgs),
    #[command(about = "Map BED coordinates through a chain (reference -> query)")]
    Liftover(liftover::LiftoverArgs),
    #[command(about = "Merge chain files")]
    Merge(merge::MergeArgs),
    #[cfg(feature = "table")]
    #[command(about = "Look up regions in the chains of one or many species (from tables)")]
    Query(query::QueryArgs),
    #[command(about = "Recompute chain scores from sequence (UCSC chainScore-compatible)")]
    Score(score::ScoreArgs),
    #[command(about = "Split chain files")]
    Split(split::SplitArgs),
    #[command(about = "Sort chain files")]
    Sort(sort::SortArgs),
    #[cfg(feature = "sql")]
    #[command(about = "Ask the tables of one or many species in SQL (DuckDB)")]
    Sql(sql::SqlArgs),
    #[command(about = "Summarize alignment, gap, and continuity statistics")]
    Stats(stats::StatsArgs),
    #[command(about = "Swap the reference and query sides of chains (UCSC chainSwap)")]
    Swap(swap::SwapArgs),
}

impl std::fmt::Display for Command {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Command::AntiRepeat(_) => f.write_str("antirepeat"),
            Command::Bed(_) => f.write_str("bed"),
            Command::Compare(_) => f.write_str("compare"),
            Command::Compose(_) => f.write_str("compose"),
            Command::Convert(_) => f.write_str("convert"),
            Command::Coverage(_) => f.write_str("coverage"),
            #[cfg(feature = "table")]
            Command::Depth(_) => f.write_str("depth"),
            Command::Filter(_) => f.write_str("filter"),
            Command::Liftover(_) => f.write_str("liftover"),
            Command::Merge(_) => f.write_str("merge"),
            #[cfg(feature = "table")]
            Command::Query(_) => f.write_str("query"),
            Command::Score(_) => f.write_str("score"),
            Command::Split(_) => f.write_str("split"),
            Command::Sort(_) => f.write_str("sort"),
            #[cfg(feature = "sql")]
            Command::Sql(_) => f.write_str("sql"),
            Command::Stats(_) => f.write_str("stats"),
            Command::Swap(_) => f.write_str("swap"),
        }
    }
}

/// Errors that can occur during CLI execution.
///
/// # Variants
///
/// * `Message` - String message error
/// * `Io` - I/O error
/// * `Chain` - Chain parsing error
///
/// # Examples
///
/// ```ignore
/// use chaintools::cli::CliError;
///
/// // Create a message error
/// let msg_err = CliError::Message("invalid configuration".to_string());
///
/// // Handle different error types
/// match msg_err {
///     CliError::Message(msg) => eprintln!("Error: {}", msg),
///     CliError::Io(err) => eprintln!("I/O error: {}", err),
///     CliError::Chain(err) => eprintln!("Chain error: {}", err),
/// }
/// ```
#[derive(Debug)]
pub enum CliError {
    Message(String),
    Io(io::Error),
    Chain(ChainError),
}

impl fmt::Display for CliError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            CliError::Message(message) => f.write_str(message),
            CliError::Io(err) => write!(f, "I/O error: {err}"),
            CliError::Chain(err) => err.fmt(f),
        }
    }
}

impl std::error::Error for CliError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            CliError::Io(err) => Some(err),
            CliError::Chain(err) => Some(err),
            CliError::Message(_) => None,
        }
    }
}

impl From<io::Error> for CliError {
    fn from(value: io::Error) -> Self {
        CliError::Io(value)
    }
}

impl From<ChainError> for CliError {
    fn from(value: ChainError) -> Self {
        CliError::Chain(value)
    }
}

/// Main CLI entry point.
///
/// Executes the appropriate subcommand with given I/O streams.
///
/// # Arguments
///
/// * `cli` - Parsed CLI arguments
/// * `stdin` - Input stream
/// * `stdout` - Output stream
/// * `stderr` - Error output stream
///
/// # Output
///
/// Returns `Ok(())` on success or `Err(CliError)` on failure
pub fn run<R, W, E>(cli: Cli, stdin: &mut R, stdout: &mut W, stderr: &mut E) -> Result<(), CliError>
where
    R: BufRead,
    W: Write,
    E: Write,
{
    configure_threads(cli.threads)?;
    let level = resolve_log_level(cli.level);
    configure_logging(level)?;

    log::info!(
        "chaintools [{}] v{}",
        cli.command,
        env!("CARGO_PKG_VERSION")
    );
    let start = std::time::Instant::now();

    let result = match cli.command {
        Command::AntiRepeat(args) => anti_repeat::run(args, stdin, stdout, stderr),
        Command::Bed(args) => bed::run(args, stdin, stdout, stderr),
        Command::Compare(args) => compare::run(args, stdin, stdout, stderr),
        Command::Compose(args) => compose::run(args, stdin, stdout),
        Command::Convert(args) => convert::run(args, stdin, stdout, stderr),
        Command::Coverage(args) => coverage::run(args, stdin, stdout, stderr),
        #[cfg(feature = "table")]
        Command::Depth(args) => depth::run(args, stdout),
        Command::Filter(args) => filter::run(args, stdin, stdout, stderr),
        Command::Liftover(args) => liftover::run(args, stdin, stdout, stderr),
        Command::Merge(args) => merge::run(args, stdin, stdout, stderr),
        #[cfg(feature = "table")]
        Command::Query(args) => query::run(args, stdout),
        Command::Score(args) => score::run(args, stdin, stdout, stderr),
        Command::Split(args) => split::run(args, stdin, stdout, stderr),
        Command::Sort(args) => sort::run(args, stdin, stdout, stderr),
        #[cfg(feature = "sql")]
        Command::Sql(args) => sql::run(args, stdin, stdout),
        Command::Stats(args) => stats::run(args, stdin, stdout, stderr),
        Command::Swap(args) => swap::run(args, stdin, stdout, stderr),
    };

    log::info!("Execution time: {:?}", start.elapsed());
    result
}

/// Resolves the effective log level for a run.
///
/// Logging is verbose by default: every tool defaults to `Info`, regardless of
/// whether chains are written to a file or to standard output. Logs are emitted
/// on stderr (via `simple_logger`), so they never corrupt the stdout chain
/// stream. An explicit `--level` is always honored; `--level off` silences all
/// logging.
///
/// # Arguments
///
/// * `requested` - The `--level` value, if the user supplied one
///
/// # Output
///
/// Returns the `LevelFilter` to install
fn resolve_log_level(requested: Option<LevelFilter>) -> LevelFilter {
    requested.unwrap_or(LevelFilter::Info)
}

/// Emits a uniform end-of-run summary line at the `Info` level.
///
/// Produces `"{tool} complete: k1=v1, k2=v2, ..."` so every subcommand reports
/// its final counts in a consistent shape.
///
/// # Arguments
///
/// * `tool` - Subcommand name (e.g. `"score"`)
/// * `fields` - Ordered `(label, value)` pairs to render
///
/// # Examples
///
/// ```ignore
/// log_summary("score", &[("read", 1200), ("kept", 980), ("dropped", 220)]);
/// // INFO  score complete: read=1200, kept=980, dropped=220
/// ```
pub(crate) fn log_summary(tool: &str, fields: &[(&str, u64)]) {
    if !log::log_enabled!(log::Level::Info) {
        return;
    }
    let rendered = fields
        .iter()
        .map(|(label, value)| format!("{label}={value}"))
        .collect::<Vec<_>>()
        .join(", ");
    log::info!("{tool} complete: {rendered}");
}

/// Verifies that required and optionally-provided input files exist.
///
/// Runs as an upfront pre-flight check so a missing input fails immediately
/// with a clear message, before any engine is built, any standard input is
/// read, or any output is written. Uses [`Path::try_exists`] so a permission
/// or I/O error while checking is reported distinctly from a genuine absence.
///
/// # Arguments
///
/// * `required` - `(label, path)` pairs that must exist
/// * `optional` - `(label, maybe_path)` pairs; `None` means "use a default such
///   as standard input" and is skipped
///
/// # Output
///
/// Returns `Ok(())` if every present path exists, or `Err(CliError::Message)`
/// naming the first offending file.
///
/// # Examples
///
/// ```ignore
/// ensure_inputs_exist(
///     &[("reference", &args.reference), ("query", &args.query)],
///     &[("input chain", args.chain.as_deref())],
/// )?;
/// ```
pub(crate) fn ensure_inputs_exist(
    required: &[(&str, &Path)],
    optional: &[(&str, Option<&Path>)],
) -> Result<(), CliError> {
    for (label, path) in required {
        check_input_exists(label, path)?;
    }
    for (label, path) in optional {
        if let Some(path) = path {
            check_input_exists(label, path)?;
        }
    }
    Ok(())
}

/// Whether a block has no base that has to have one. The last one can have none: then the
/// chain ends in a gap, as a part does that `netools subset --split-on-rbest` cut in one.
/// So can the first, which `swap` makes of it on the other strand.
pub(crate) fn has_empty_block(blocks: &[chaintools::Block]) -> bool {
    let is_empty = |block: &chaintools::Block| block.size == 0;
    let inner = blocks.get(1..blocks.len().saturating_sub(1));
    inner.is_some_and(|inner| inner.iter().any(is_empty)) || blocks.iter().all(is_empty)
}

/// Checks that a chain's block list accounts for exactly both header spans.
///
/// `sum(sizes) + sum(inner reference gaps)` must equal the reference span, and the
/// same must hold on the query side. Widened to `u64` so a malformed chain is
/// reported instead of overflowing. Shared by `swap` and `liftover`, which both
/// have to trust these spans before transforming coordinates.
///
/// # Arguments
///
/// * `chain` - The chain to check
/// * `offset` - Byte offset of the chain header, for error reporting
///
/// # Output
///
/// Returns `Ok(())` when both sums match, or `Err(ChainError::Format)`
pub(crate) fn validate_block_spans(
    chain: &chaintools::OwnedChain,
    offset: usize,
) -> Result<(), ChainError> {
    let mut reference = 0u64;
    let mut query = 0u64;
    let last = chain.blocks.len().saturating_sub(1);
    for (index, block) in chain.blocks.iter().enumerate() {
        reference += u64::from(block.size);
        query += u64::from(block.size);
        if index < last {
            reference += u64::from(block.gap_reference);
            query += u64::from(block.gap_query);
        }
    }

    let reference_span = span_len(
        chain.reference_start,
        chain.reference_end,
        offset,
        "reference",
    )?;
    let query_span = span_len(chain.query_start, chain.query_end, offset, "query")?;
    if reference != u64::from(reference_span) {
        return Err(span_error(
            offset,
            "chain blocks do not sum to the reference span",
        ));
    }
    if query != u64::from(query_span) {
        return Err(span_error(
            offset,
            "chain blocks do not sum to the query span",
        ));
    }
    Ok(())
}

fn span_len(start: u32, end: u32, offset: usize, label: &str) -> Result<u32, ChainError> {
    end.checked_sub(start)
        .ok_or_else(|| span_error(offset, format!("{label} span is inverted")))
}

fn span_error(offset: usize, message: impl Into<String>) -> ChainError {
    ChainError::Format {
        offset,
        msg: message.into().into(),
    }
}

/// Rejects an output that is the file of an input.
///
/// Writing the output would truncate the input before it is read, so this is a
/// pre-flight check rather than a recoverable error.
///
/// # Arguments
///
/// * `label` - Name of the output flag, used in the error message
/// * `output` - The requested output path
/// * `inputs` - What each input is and its path, or `None` if it is not a file
///
/// # Output
///
/// Returns `Ok(())` when the paths differ, or `Err(CliError::Message)`
pub(crate) fn validate_distinct_paths(
    label: &str,
    output: &Path,
    inputs: &[(&str, Option<&Path>)],
) -> Result<(), CliError> {
    for (what, input) in inputs {
        let Some(input) = input else { continue };
        if is_same_file(output, input) {
            return Err(CliError::Message(format!(
                "{label} must not be the same path as input {what} {}",
                input.display()
            )));
        }
    }
    Ok(())
}

/// Whether two paths lead to one file, also through links or as two names of it.
/// The first need not be there yet. Pipes and devices are no files.
pub(crate) fn is_same_file(output: &Path, other: &Path) -> bool {
    if let Ok(output) = std::fs::metadata(output) {
        if !output.is_file() {
            return false;
        }
        #[cfg(unix)]
        if let Ok(other) = std::fs::metadata(other) {
            use std::os::unix::fs::MetadataExt;
            return (output.dev(), output.ino()) == (other.dev(), other.ino());
        }
    }
    match (resolve_path(output), resolve_path(other)) {
        (Ok(output), Ok(other)) => output == other,
        // One is in a folder that is not there; the command will say so.
        _ => output == other,
    }
}

/// Resolves a path for comparison, tolerating a not-yet-created output file.
fn resolve_path(path: &Path) -> Result<PathBuf, CliError> {
    if path.exists() {
        return Ok(std::fs::canonicalize(path)?);
    }

    let parent = path.parent().unwrap_or_else(|| Path::new(""));
    let parent = if parent.as_os_str().is_empty() {
        std::env::current_dir()?
    } else {
        std::fs::canonicalize(parent)?
    };
    let file_name = path
        .file_name()
        .ok_or_else(|| CliError::Message(format!("invalid path {}", path.display())))?;
    Ok(parent.join(file_name))
}

/// Checks that a single input file exists, mapping the outcome to a `CliError`.
fn check_input_exists(label: &str, path: &Path) -> Result<(), CliError> {
    match path.try_exists() {
        Ok(true) => Ok(()),
        Ok(false) => Err(CliError::Message(format!(
            "{label} file does not exist: {}",
            path.display()
        ))),
        Err(err) => Err(CliError::Message(format!(
            "cannot access {label} file {}: {err}",
            path.display()
        ))),
    }
}

/// Configures the logging subsystem with the given level.
fn configure_logging(level: LevelFilter) -> Result<(), CliError> {
    log::set_max_level(level);
    if level == LevelFilter::Off {
        return Ok(());
    }

    simple_logger::SimpleLogger::new()
        .with_level(level)
        .init()
        .map_err(|err| CliError::Message(format!("failed to initialize logger: {err}")))?;
    log::set_max_level(level);
    Ok(())
}

#[cfg(feature = "parallel")]
/// Configures the global rayon thread pool.
fn configure_threads(threads: usize) -> Result<(), CliError> {
    rayon::ThreadPoolBuilder::new()
        .num_threads(threads)
        .build_global()
        .map_err(|err| CliError::Message(format!("failed to configure global thread pool: {err}")))
}

#[cfg(test)]
mod tests {
    use super::*;
    use clap::Parser;

    #[test]
    fn parses_reserved_globals_before_subcommand() {
        let cli = Cli::try_parse_from([
            "chaintools",
            "--threads",
            "4",
            "--level",
            "debug",
            "filter",
            "--chain",
            "input.chain",
        ])
        .expect("global options should parse");

        assert_eq!(cli.threads, 4);
        assert_eq!(cli.level, Some(LevelFilter::Debug));
        assert!(matches!(cli.command, Command::Filter(_)));
    }

    #[test]
    fn parses_reserved_globals_after_subcommand() {
        let cli = Cli::try_parse_from([
            "chaintools",
            "filter",
            "--threads",
            "2",
            "--level",
            "trace",
            "--chain",
            "input.chain",
        ])
        .expect("global options should parse after subcommand");

        assert_eq!(cli.threads, 2);
        assert_eq!(cli.level, Some(LevelFilter::Trace));
        assert!(matches!(cli.command, Command::Filter(_)));
    }

    #[test]
    fn bed_long_short_parses_as_subcommand_flag() {
        let cli = Cli::try_parse_from(["chaintools", "bed", "-L", "--side", "reference"])
            .expect("bed long-format short flag should parse after subcommand");

        assert_eq!(cli.level, None);
        assert!(matches!(cli.command, Command::Bed(_)));
    }

    #[test]
    fn rejects_unknown_log_level() {
        let err = Cli::try_parse_from(["chaintools", "--level", "chatty", "filter"])
            .expect_err("unknown log level should be rejected");

        assert_eq!(err.kind(), clap::error::ErrorKind::ValueValidation);
    }

    #[test]
    fn defaults_to_info_when_unspecified() {
        let cli = Cli::try_parse_from(["chaintools", "filter"]).expect("args parse");
        assert_eq!(resolve_log_level(cli.level), LevelFilter::Info);
    }

    #[test]
    fn honors_requested_level() {
        let cli =
            Cli::try_parse_from(["chaintools", "--level", "debug", "filter"]).expect("args parse");
        assert_eq!(resolve_log_level(cli.level), LevelFilter::Debug);
    }

    #[test]
    fn explicit_off_silences_logging() {
        let cli =
            Cli::try_parse_from(["chaintools", "--level", "off", "filter"]).expect("args parse");
        assert_eq!(resolve_log_level(cli.level), LevelFilter::Off);
    }

    #[test]
    fn stdout_output_still_defaults_to_info() {
        // Verbose-by-default: a tool writing chains to stdout (no --out-chain)
        // still logs at Info on stderr; previously this was forced Off.
        let cli = Cli::try_parse_from([
            "chaintools",
            "anti-repeat",
            "--reference",
            "reference.2bit",
            "--query",
            "query.2bit",
        ])
        .expect("args parse");
        assert_eq!(resolve_log_level(cli.level), LevelFilter::Info);
    }

    #[test]
    fn stdout_output_honors_requested_level() {
        // This combination (stdout output + explicit --level) used to be
        // rejected; verbose-by-default now allows it.
        let cli =
            Cli::try_parse_from(["chaintools", "--level", "info", "sort"]).expect("args parse");
        assert_eq!(resolve_log_level(cli.level), LevelFilter::Info);
    }

    #[test]
    fn out_chain_output_defaults_to_info() {
        let cli = Cli::try_parse_from(["chaintools", "filter", "--out-chain", "out.chain"])
            .expect("args parse");
        assert_eq!(resolve_log_level(cli.level), LevelFilter::Info);
    }
}

#[cfg(not(feature = "parallel"))]
/// Returns an error if threads is requested without parallel feature.
fn configure_threads(threads: usize) -> Result<(), CliError> {
    if threads == 1 {
        return Ok(());
    } else {
        return Err(CliError::Message(
            "--threads requires chaintools to be built with the `parallel` feature".to_owned(),
        ));
    }
}
