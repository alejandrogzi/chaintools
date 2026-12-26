<p align="center">
  <p align="center">
    <img width=200 align="center" src="../logo.png" >
  </p>

  <span>
    <h1 align="center">
        chaintools
    </h1>
  </span>

  <p align="center">
    <a href="https://img.shields.io/badge/version-0.0.9-green" target="_blank">
      <img alt="Version Badge" src="https://img.shields.io/badge/version-0.0.9-green">
    </a>
    <a href="https://crates.io/crates/chaintools" target="_blank">
      <img alt="Crates.io Version" src="https://img.shields.io/crates/v/chaintools">
    </a>
    <a href="https://github.com/alejandrogzi/chaintools" target="_blank">
      <img alt="GitHub License" src="https://img.shields.io/github/license/alejandrogzi/chaintools?color=blue">
    </a>
    <a href="https://crates.io/crates/chaintools" target="_blank">
      <img alt="Crates.io Total Downloads" src="https://img.shields.io/crates/d/chaintools">
    </a>
  </p>
</p>


# chaintools convert

Converts chain alignments to VCF, MAF, or BAM, or to a [table](#table) and back.

A chain records alignment geometry but no bases, so both genomes are required for VCF, MAF and BAM.

## Usage

```bash
chaintools convert \
  --to vcf|maf|bam \
  --reference reference.2bit-or-fasta \
  --query query.2bit-or-fasta \
  [--chain input.chain] \
  [--output out.vcf] \
  [--gzip | --compress none|gzip|zstd] \
  [--compress-level N]

chaintools convert --to table --species NAME [--chain input.chain] --output store
chaintools convert --to chain --species NAME --chain store [--output out.chain.gz]
```

If `--chain` is omitted, input is read from standard input. If `--output` is omitted, output is written to standard output. The output type is decided by `--to`, so there is one generic `--output` rather than a per-format flag.

For VCF and MAF the name of the output decides about compression: `.gz` and `.bgz` are written as BGZF, `.zst` as zstd. `--compress` overrides it; see [compressed files](../usage/usage.md#compressed-files).

`--reference` and `--query` accept `.2bit`, `.fa`, `.fasta`, `.fna`, and compressed FASTA variants (`.gz`, `.bgz`, `.zst`).

`--to bam` requires a build with the `bam` feature, and rejects the compression options because BAM output is already block-compressed.

## VCF

The chain reference is the REF genome and the chain query is the ALT genome.

- Each mismatching aligned base becomes one record. Soft-masking is ignored (case-insensitive comparison) and a difference involving a non-`ACGT` base is not called.
- `dt > 0, dq == 0` becomes a deletion, `dt == 0, dq > 0` an insertion, both anchored on the preceding reference base — or on the following one when the event sits at the start of the chain's reference span, so no coordinate underflows.
- `dt > 0 && dq > 0` becomes one replacement record carrying the whole reference gap against the whole query gap: a chain defines no base-level alignment inside a dual-sided gap and none is invented.
- Redundant shared suffix then prefix bases are trimmed while keeping both alleles non-empty. Repeat-aware left alignment is *not* performed; run `bcftools norm` if you need it.
- `INFO` carries `CHAIN_ID`, `QUERY_CHROM`, `QUERY_POS`, and `STRAND`. `QUAL` is `.` and `FILTER` is `PASS`. There are no sample or genotype columns.
- Records follow chain traversal order; nothing is buffered to coordinate-sort.

## MAF

Pairwise MAF, one stanza per continuously aligned segment.

- Aligned blocks and one-sided gaps extend the current stanza; a one-sided gap is emitted as sequence against `-` on the other row.
- A dual-sided gap ends the stanza and the next aligned block starts a new one, for the same reason as above.
- Sequence text is verbatim, so soft-masking is preserved and stripping `-` reproduces the declared source interval exactly.
- The reference row is `+`; the query row keeps the chain's strand, and its `start`/`size` are in that orientation, as MAF requires.

## BAM

Each emitted record is an assembly-alignment segment, not a sequencing read.

- `@SQ` entries come from the reference genome, sorted by name: a BAM header must be complete before the first record, and the chain stream may be an unrewindable pipe. Every chain's declared reference size is checked against that header, so contradictory sizes are rejected rather than silently accepted.
- `QNAME` is `query.chain_id`, suffixed `query.chain_id.1`, `.2`, … when a chain is split at a dual-sided gap. Distinct names mean no supplementary-alignment bookkeeping is needed.
- `CIGAR` uses `=`/`X` (the exact bases are known) plus `I`/`D` for one-sided chain gaps.
- `FLAG` carries the reverse bit for a `-` query and `SEQ` is the oriented query sequence. `MAPQ` is 0 and `QUAL` is absent. No `@RG`, sample names, read groups, or platform metadata are fabricated.

## Table

A chain file has to be read from its start to find anything in it. `--to table` writes the same chains as a Parquet file, sorted by place, in which [`query`](query.md) and [`depth`](depth.md) find a region without reading the rest. The tables of many species against the same reference make a store:

```bash
chaintools convert --to table --species mm39 -c hg38.mm39.all.chain.gz -o store
chaintools convert --to table --species rn7 -c hg38.rn7.all.chain.gz -o store
```

This writes `store/sp=mm39/chains.parquet` and `store/sp=rn7/chains.parquet`. Without `--species` the output is a single file, whose name has to end in `.parquet`. A species that is there already is replaced, once the new table is complete.

`--to chain` gives the chain file back, in the order it had, with its comments. For a file as `chaintools`, `axtChain` or UCSC write it that is the same text byte for byte. What a chain file can have beyond that is made usual: carriage returns, chains without an id, or a last chain without the empty line behind it.

The whole file is in memory while a table is written or turned back into chains. In between, only what a question needs is read.

**Format.** The reference is divided into tiles of 131,072 bases, and a row is the part of a chain in one tile. A block that crosses the border of a tile is cut there.

| Column | Meaning |
|:---|:---|
| `r_name`, `tile` | Sequence of the reference and number of the tile: position / 131072. The rows are in this order |
| `chain` | Number of the chain in its file, from 0 |
| `r_start`, `q_start` | Where the first block of the row begins |
| `r_gap`, `q_gap` | The gap before that block; 0 at the start of a chain and where a block goes on |
| `aligned` | Aligned bases in the row |
| `continues` | Whether the last block goes on in the next row of the chain |
| `id`, `score`, `r_size`, `r_strand`, `q_name`, `q_size`, `q_strand` | As in the header of the chain |
| `chain_r_start`, `chain_r_end`, `chain_q_start`, `chain_q_end` | The span of the whole chain |
| `size`, `dr`, `dq` | The blocks as in a chain file: lists of their sizes and of the gaps behind them |

Positions are as in chain files, those of the query on the strand of the chain. A tile inside a gap has a row without blocks; its `r_start` is where the next block begins, in a later tile. Comment lines, the version of the format and checksums of all columns are in the metadata of the file. `chaintools` reads only tables that it wrote itself: one that is damaged, or that another program has written again, is an error.

A table is a little smaller than the chain file with gzip: 1.83 GB for 38 sets of human that take 1.99 GB as `.chain.gz` and 6.48 GB as text. A set with 218 MB of `.chain.gz` is converted in 2.3 seconds on 16 threads.

## Errors

Conversion fails clearly, rather than emitting partial or wrong records, on a missing reference or query sequence, chain coordinates outside a sequence, blocks that do not sum to the header span, an output path equal to the input chain, a table of another version or that is damaged, and — for BAM — an unavailable `bam` feature or a chromosome length that contradicts the reference.

## Non-goals

No liftover, PAF, SAM, AXT, PSL, BCF, tabix indexes, genotypes, full variant normalization, or local realignment inside chain gaps.
