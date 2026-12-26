// Copyright (c) 2026 Alejandro Gonzales-Irribarren <alejandrxgzi@gmail.com>
// Distributed under the terms of the Apache License, Version 2.0.

use std::io::{BufRead, Write};
use std::path::PathBuf;

use chaintools::io::writer::LineWriter;
use chaintools::{ChainError, OwnedChain, Strand, StreamItem, StreamingReader};
use clap::Args;

use super::CliError;
use super::batch::for_chains;
use super::output::CompressArgs;

/// Command-line arguments for the swap subcommand.
///
/// Swaps the reference and query sides of every chain, equivalent to UCSC
/// `chainSwap`. The swapped chain describes the same alignment in the opposite
/// direction; scores and chain IDs are preserved and output order matches input
/// order (pipe into `chaintools sort` if sorted output is needed).
///
/// # Examples
///
/// ```bash
/// chaintools swap --chain input.chain --out-chain swapped.chain
/// cat input.chain | chaintools swap > swapped.chain
/// ```
#[derive(Debug, Args)]
pub struct SwapArgs {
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
        help = "Path for the swapped chain output. If not provided, output is written to standard output."
    )]
    out_chain: Option<PathBuf>,

    #[command(flatten)]
    compression: CompressArgs,
}

/// Runs the swap subcommand.
///
/// Streams chains, swaps each chain's reference and query sides, and writes the
/// result. Metadata/comment lines are passed through unchanged.
///
/// # Arguments
///
/// * `args` - Swap arguments
/// * `stdin` - Input stream (used if no --chain provided)
/// * `stdout` - Output stream (used if no --out-chain provided)
/// * `_stderr` - Error/logging output
///
/// # Output
///
/// Returns `Ok(())` on success or `Err(CliError)` on failure
pub fn run<R, W, E>(
    args: SwapArgs,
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
    super::ensure_inputs_exist(&[], &[("input chain", args.chain.as_deref())])?;
    if let Some(out_chain) = &args.out_chain {
        let input = [("chain", args.chain.as_deref())];
        super::validate_distinct_paths("--out-chain", out_chain, &input)?;
    }

    let input_desc = args
        .chain
        .as_deref()
        .map_or_else(|| "<stdin>".to_owned(), |path| path.display().to_string());
    let output_desc = args
        .out_chain
        .as_deref()
        .map_or_else(|| "<stdout>".to_owned(), |path| path.display().to_string());
    log::info!("swap: reading chains from {input_desc}, writing to {output_desc}");

    encoding.write_to(args.out_chain.as_deref(), stdout, |mut out| {
        run_to_writer(&args, stdin, &mut out)
    })
}

fn run_to_writer<R, W>(args: &SwapArgs, stdin: &mut R, writer: &mut W) -> Result<(), CliError>
where
    R: BufRead,
    W: Write,
{
    let mut written = 0;
    for_chains(
        args.chain.as_slice(),
        stdin,
        writer,
        |_| (),
        process_stream,
        |swapped: u64| {
            written += swapped;
            Ok(())
        },
    )?;

    super::log_summary("swap", &[("chains", written), ("written", written)]);
    Ok(())
}

/// Streams chains through the swap transform, returning the number written.
fn process_stream(
    reader: &mut StreamingReader<&[u8]>,
    out: &mut Vec<u8>,
    written: &mut u64,
) -> Result<(), CliError> {
    let mut line = LineWriter::new(out);
    while let Some(item) = reader.next_item()? {
        match item {
            StreamItem::MetaLine(meta) => {
                line.text(&meta)?;
                line.text(b"\n")?;
            }
            StreamItem::Header(header) => {
                let offset = header.offset;
                let blocks = reader.read_blocks(offset)?;
                let mut chain = header.into_chain(blocks);
                swap_chain(&mut chain, offset)?;
                line.header(&chain, chain.id)?;
                line.blocks(&chain.blocks)?;
                *written += 1;
            }
        }
    }
    Ok(line.finish()?)
}

/// Swaps a chain's reference and query sides in place (UCSC `chainSwap`).
///
/// The swapped chain describes the same alignment in the opposite direction:
/// the old query becomes the new reference (always on `+`) and the old reference
/// becomes the new query, keeping the original query strand. Score and chain ID
/// are untouched.
///
/// For a `+` query both sides walk forward, so block order is preserved and each
/// block's `dr`/`dq` are exchanged. For a `-` query the new coordinates run
/// opposite to the original traversal, so block order reverses; because gaps sit
/// *between* blocks, the gap following a reversed block is the one recorded on
/// its successor in the reversed list, not the one it carried itself.
///
/// # Arguments
///
/// * `chain` - Chain to swap, mutated in place
/// * `offset` - Byte offset of the chain header, for error reporting
///
/// # Output
///
/// Returns `Ok(())` on success or `Err(ChainError)` for a malformed chain
fn swap_chain(chain: &mut OwnedChain, offset: usize) -> Result<(), ChainError> {
    if chain.reference_strand != Strand::Plus {
        return Err(format_error(
            offset,
            "cannot swap a chain whose reference strand is not +",
        ));
    }
    super::validate_block_spans(chain, offset)?;

    // Derive both new header intervals from the chromosome sizes before any
    // field is moved, so no step depends on a half-swapped chain.
    let (reference_start, reference_end, query_start, query_end) = match chain.query_strand {
        Strand::Plus => (
            chain.query_start,
            chain.query_end,
            chain.reference_start,
            chain.reference_end,
        ),
        Strand::Minus => (
            flip(chain.query_size, chain.query_end, offset)?,
            flip(chain.query_size, chain.query_start, offset)?,
            flip(chain.reference_size, chain.reference_end, offset)?,
            flip(chain.reference_size, chain.reference_start, offset)?,
        ),
    };

    std::mem::swap(&mut chain.reference_name, &mut chain.query_name);
    std::mem::swap(&mut chain.reference_size, &mut chain.query_size);
    chain.reference_start = reference_start;
    chain.reference_end = reference_end;
    chain.query_start = query_start;
    chain.query_end = query_end;
    // The new reference is the old query read on `+`, and the new query is the old
    // reference read in the old query's direction: the strand letter carries over.

    match chain.query_strand {
        Strand::Plus => {
            for block in &mut chain.blocks {
                std::mem::swap(&mut block.gap_reference, &mut block.gap_query);
            }
        }
        Strand::Minus => {
            chain.blocks.reverse();
            for index in 0..chain.blocks.len().saturating_sub(1) {
                // `index + 1` still holds its original gaps here: this loop only
                // ever reads ahead of what it has already written.
                let successor = chain.blocks[index + 1];
                chain.blocks[index].gap_reference = successor.gap_query;
                chain.blocks[index].gap_query = successor.gap_reference;
            }
            if let Some(last) = chain.blocks.last_mut() {
                last.gap_reference = 0;
                last.gap_query = 0;
            }
        }
    }

    Ok(())
}

/// Converts a coordinate to the opposite strand of a sequence of `size` bases.
fn flip(size: u32, coord: u32, offset: usize) -> Result<u32, ChainError> {
    size.checked_sub(coord)
        .ok_or_else(|| format_error(offset, "chain coordinate exceeds its sequence size"))
}

fn format_error(offset: usize, message: impl Into<String>) -> ChainError {
    ChainError::Format {
        offset,
        msg: message.into().into(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use clap::Parser;
    use std::io::Cursor;

    #[derive(Debug, Parser)]
    struct SwapHarness {
        #[command(flatten)]
        args: SwapArgs,
    }

    /// One `+/+` block.
    const PLUS_ONE_BLOCK: &str = "chain 100 chr1 1000 + 10 30 qry1 500 + 40 60 7\n20\n\n";
    /// Several `+/+` blocks with unequal reference/query gaps.
    const PLUS_MANY_BLOCKS: &str =
        "chain 4200 chr1 1000 + 10 63 qry1 500 + 40 93 9\n20\t3\t1\n10\t5\t7\n15\n\n";
    /// One `+/-` block.
    const MINUS_ONE_BLOCK: &str = "chain 250 chr2 100 + 0 4 qry2 20 - 3 7 11\n4\n\n";
    /// Several `+/-` blocks with unequal gaps on the `-` query.
    const MINUS_MANY_BLOCKS: &str =
        "chain 777 chr2 100 + 0 15 qry2 60 - 5 19 13\n4\t1\t2\n3\t2\t0\n5\n\n";

    fn swap_text(input: &str) -> String {
        let mut stdin = Cursor::new(input.as_bytes());
        let mut stdout = Vec::new();
        let mut stderr = Vec::new();
        run(
            SwapArgs {
                chain: None,
                out_chain: None,
                compression: CompressArgs::default(),
            },
            &mut stdin,
            &mut stdout,
            &mut stderr,
        )
        .expect("swap run");
        String::from_utf8(stdout).expect("utf8 output")
    }

    #[test]
    fn parses_minimal_args() {
        let cli = SwapHarness::try_parse_from(["chaintools", "--chain", "in.chain"])
            .expect("swap arguments should parse");
        assert_eq!(cli.args.chain, Some(PathBuf::from("in.chain")));
        assert!(cli.args.out_chain.is_none());
        assert!(!cli.args.compression.gzip);
    }

    #[test]
    fn swaps_single_plus_block() {
        assert_eq!(
            swap_text(PLUS_ONE_BLOCK),
            "chain 100 qry1 500 + 40 60 chr1 1000 + 10 30 7\n20\n\n"
        );
    }

    #[test]
    fn swaps_many_plus_blocks_exchanging_gaps() {
        // Block order is preserved; each block's dr/dq are exchanged.
        assert_eq!(
            swap_text(PLUS_MANY_BLOCKS),
            "chain 4200 qry1 500 + 40 93 chr1 1000 + 10 63 9\n20\t1\t3\n10\t7\t5\n15\n\n"
        );
    }

    #[test]
    fn swaps_single_minus_block_from_sizes() {
        // New reference = query on +: 20 - 7 = 13 .. 20 - 3 = 17.
        // New query = reference on -: 100 - 4 = 96 .. 100 - 0 = 100.
        assert_eq!(
            swap_text(MINUS_ONE_BLOCK),
            "chain 250 qry2 20 + 13 17 chr2 100 - 96 100 11\n4\n\n"
        );
    }

    #[test]
    fn swaps_many_minus_blocks_reversing_block_order_and_gaps() {
        // Blocks reverse to 5, 3, 4; the gap after a reversed block is the one
        // recorded on its successor in the reversed list, with dr/dq exchanged.
        assert_eq!(
            swap_text(MINUS_MANY_BLOCKS),
            "chain 777 qry2 60 + 41 55 chr2 100 - 85 100 13\n5\t0\t2\n3\t2\t1\n4\n\n"
        );
    }

    #[test]
    fn double_swap_is_the_identity() {
        for fixture in [
            PLUS_ONE_BLOCK,
            PLUS_MANY_BLOCKS,
            MINUS_ONE_BLOCK,
            MINUS_MANY_BLOCKS,
        ] {
            assert_eq!(swap_text(&swap_text(fixture)), fixture);
        }
    }

    #[test]
    fn preserves_metadata_lines_and_chain_order() {
        let input = format!("#meta\n{PLUS_ONE_BLOCK}{MINUS_ONE_BLOCK}");
        let swapped = swap_text(&input);
        assert!(swapped.starts_with("#meta\n"));
        assert_eq!(swap_text(&swapped), input);
    }

    #[test]
    fn rejects_blocks_that_do_not_sum_to_the_span() {
        let mut stdin = Cursor::new(b"chain 1 chr1 100 + 0 10 qry1 100 + 0 10 1\n4\n\n".to_vec());
        let mut stdout = Vec::new();
        let mut stderr = Vec::new();
        let err = run(
            SwapArgs {
                chain: None,
                out_chain: None,
                compression: CompressArgs::default(),
            },
            &mut stdin,
            &mut stdout,
            &mut stderr,
        )
        .expect_err("short block list should be rejected");
        assert!(err.to_string().contains("do not sum to the reference span"));
    }

    #[test]
    fn rejects_minus_reference_strand() {
        let mut stdin = Cursor::new(b"chain 1 chr1 100 - 0 4 qry1 100 + 0 4 1\n4\n\n".to_vec());
        let mut stdout = Vec::new();
        let mut stderr = Vec::new();
        let err = run(
            SwapArgs {
                chain: None,
                out_chain: None,
                compression: CompressArgs::default(),
            },
            &mut stdin,
            &mut stdout,
            &mut stderr,
        )
        .expect_err("minus reference strand should be rejected");
        assert!(err.to_string().contains("reference strand is not +"));
    }
}
