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

Converts chain alignments to VCF, MAF, PAF, or BAM, or to a [table](#table) and back.

A chain records alignment geometry but no bases, so both genomes are required for VCF, MAF, PAF and BAM.

## Usage

```bash
chaintools convert \
  --to vcf|maf|paf|bam \
  --reference reference.2bit-or-fasta \
  --query query.2bit-or-fasta \
  [--chain input.chain] \
  [--output out.vcf] \
  [--gzip | --compress none|gzip|zstd] \
  [--compress-level N]

chaintools convert --to table --species NAME [--chain input.chain] --output store
chaintools convert --to chain --species NAME --chain store [--output out.chain.gz]
chaintools convert --to maf|paf --species NAME --chain store [--layer net] [--region chr17] \
  --reference reference.2bit --query query.2bit [--output out.maf]
```

If `--chain` is omitted, input is read from standard input. If `--output` is omitted, output is written to standard output. The output type is decided by `--to`, so there is one generic `--output` rather than a per-format flag.

For VCF, MAF and PAF the name of the output decides about compression: `.gz` and `.bgz` are written as BGZF, `.zst` as zstd. `--compress` overrides it; see [compressed files](../usage/usage.md#compressed-files).

`--reference` and `--query` accept `.2bit`, `.fa`, `.fasta`, `.fna`, and compressed FASTA variants (`.gz`, `.bgz`, `.zst`).

`--to bam` requires a build with the `bam` feature, and rejects the compression options because BAM output is already block-compressed.

## VCF

The chain reference is the REF genome and the chain query is the ALT genome.

- Each mismatching aligned base becomes one record. Soft-masking is ignored (case-insensitive comparison) and a difference involving a non-`ACGT` base is not called.
- `dr > 0, dq == 0` becomes a deletion, `dr == 0, dq > 0` an insertion, both anchored on the preceding reference base — or on the following one when the event sits at the start of the chain's reference span, so no coordinate underflows.
- `dr > 0 && dq > 0` becomes one replacement record carrying the whole reference gap against the whole query gap: a chain defines no base-level alignment inside a dual-sided gap and none is invented.
- Redundant shared suffix then prefix bases are trimmed while keeping both alleles non-empty. Repeat-aware left alignment is *not* performed; run `bcftools norm` if you need it.
- `INFO` carries `CHAIN_ID`, `QUERY_CHROM`, `QUERY_POS`, and `STRAND`. `QUAL` is `.` and `FILTER` is `PASS`. There are no sample or genotype columns.
- Records follow chain traversal order; nothing is buffered to coordinate-sort.

## MAF

Pairwise MAF, one stanza per continuously aligned segment.

- Aligned blocks and one-sided gaps extend the current stanza; a one-sided gap is emitted as sequence against `-` on the other row.
- A dual-sided gap ends the stanza and the next aligned block starts a new one, for the same reason as above.
- Sequence text is verbatim, so soft-masking is preserved and stripping `-` reproduces the declared source interval exactly.
- The reference row is `+`; the query row keeps the chain's strand, and its `start`/`size` are in that orientation, as MAF requires.

These options change it:

| Option | Meaning |
|:---|:---|
| `--reference-prefix`, `--query-prefix` | Text before the names, like `hg38.` |
| `--max-gap <BASES>` | Also end a block at a longer gap |
| `--score-blocks` | Each block has the score of its own bases, not that of its chain: HOXD70, 400 to open a gap and 30 for each base in it. A pair with `N` counts 0 |
| `--sort-reference` | Sort the blocks as `axtSort` does. The chains of a file are all in memory for this, those of a table are not |
| `--kent-compat` | `--max-gap 100`, `--score-blocks` and `--sort-reference`, in the layout of `axtToMaf`. Another `--max-gap` counts |
| `--region`, `--bed` | Only these places of the reference. Chains are cut at their ends. On a sequence without chains there is nothing, and one that the reference does not have is an error, as in [query](query.md#sequences-without-chains) |
| `--strict-regions` | Fail if no chain is on the sequence of a place |

With `--kent-compat` the output is that of `netToAxt | axtSort | axtToMaf`, byte for byte, if the chains are those that `netools subset --split-on-insert` (or `netChainSubset -splitOnInsert`) cut to a net. From the [net layer](#the-net-layer) this is so if no chain ends in a gap, see below. This is the input of `multiz` and `roast`:

```bash
chaintools convert --to maf --kent-compat -c net.chain -r hg38.2bit -q mm39.2bit \
  --reference-prefix hg38. --query-prefix mm39. -o hg38.mm39.sing.maf
```

`netToAxt` passes on the lines of the net that start with `#`. The [net layer](#the-net-layer) has them, so they are in the MAF file too. A chain file does not have them: then only the blocks are the same, and the whole file if the net has no such lines.

A chain can end in a gap, with a last block of 0 bases behind it: `netools subset --split-on-rbest` leaves the gap in which it cuts at the end of the part before. What is written of it depends on the source, for MAF and PAF and in all modes:

| Source | The gap at the end |
|:---|:---|
| The [net layer](#the-net-layer) of a table | Is left out: every alignment ends with a base |
| A chain file, or the table of all chains | Is written if only one side has it, as by `chainToAxt` and `netToAxt`, in a row that ends in `-`; not if `--region` or `--bed` cuts the chain |

So make the MAF for `multiz` from the net layer, or from chains without `--split-on-rbest`.

## PAF

A line for each segment, as `lastz --format=paf:wfmash` writes them: 12 columns, then `AS:i:` (score, HOXD70), `cg:Z:` (with `=`, `X`, `I`, `D`) and `ci:i:` (id of the chain).

- The query of the chain is in the first columns, the query of the PAF, and the reference in those after the strand. Positions of the query are on its plus strand.
- A segment ends at a gap on both sides, and with `--max-gap` at a longer one.
- `=` stands for the same letter, so also for two `N`. The mapping quality is 255, not known.
- `--left-align canonical` puts each gap that can stand at several places where `paffy left_align --canonical` puts it, which is the same place for both strands. `AS:i:` stays the score before that.
- The prefixes, `--sort-reference`, `--region`, `--bed` and `--strict-regions` work as for MAF.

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

Positions are as in chain files, those of the query on the strand of the chain. A tile inside a gap has a row without blocks; its `r_start` is where the next block begins, in a later tile. Comment lines, the version of the format and checksums of all columns and of the metadata itself are in the metadata of the file. `chaintools` reads only tables that it wrote itself: one that is damaged, or that another program has written again, is an error.

A table is a little smaller than the chain file with gzip: 1.83 GB for 38 sets of human that take 1.99 GB as `.chain.gz` and 6.48 GB as text. A set with 218 MB of `.chain.gz` is converted in 2.3 seconds on 16 threads.

### The net layer

A net uses each base of the reference at most once, and most chains not at all. The parts of chains that it uses can be a second table of a species, `store/sp=mm39/net_chains.parquet`. [netools](https://github.com/alejandrogzi/netools) cuts them out and tells what the net says of each (`--rbest-chains` from 0.0.5 on):

```bash
netools subset hg38.mm39.net hg38.mm39.all.chain.gz --split-on-insert \
  --rbest-chains hg38.mm39.rbest.chain --net-info net.tsv -o net.chain
chaintools convert --to table --layer net --species mm39 -c net.chain --net-info net.tsv -o store
```

The table has the columns above, with a "chain" for each part, and four more:

| Column | Meaning |
|:---|:---|
| `net_level` | 1 at the top of the net, 2 in a gap of that, and so on |
| `syn_class` | Type of the fill: 1 `top`, 2 `syn`, 3 `inv`, 4 `nonSyn`; 0 if the net has none |
| `is_rbest` | Whether the reciprocal best chains align all pairs of bases of the part; NULL if that is not known |
| `fill_score` | Score of the whole fill, while `score` is that of the part |

`id` is that of the chain, so parts of one chain share it. Two parts with the same base of the reference are an error, and so is a file whose lines are not those of the chains.

A part has the flag `is_rbest` as a whole: for hg38 and mm39 all flagged bases are in the reciprocal best chains, and 0.5 % of the bases of these are in parts without the flag. With `--split-on-rbest` netools also cuts where that changes, so that the flag says it of every base. A gap at such a cut belongs to the part before it, so that `query` and the projection know of it; the alignments in MAF and PAF [end before it](#maf). For the reciprocal best alignments themselves, make a net layer from their own net and chains, in another store:

```bash
netools subset hg38.mm39.rbest.net hg38.mm39.rbest.chain --split-on-insert \
  --net-info rbest.tsv -o rbest.chain
chaintools convert --to table --layer net --species mm39 -c rbest.chain --net-info rbest.tsv -o rbest
```

`--layer net` asks this table instead of that of all chains, in `query`, `depth`, `sql` and in `convert --to maf|paf|chain`:

```bash
chaintools convert --to maf --kent-compat --layer net --species mm39 -c store \
  -r hg38.2bit -q mm39.2bit --reference-prefix hg38. --query-prefix mm39. -o hg38.mm39.sing.maf
```

Each layer is written to a file beside it, which then takes its place. So two programs can write different species or layers at the same time, and one that reads sees the old table or the new one, `sql` too. A table that a copy program writes over in place has no such protection: copy it to another name in the same folder first and then rename it.

`--net-info` is a text with tabs. After the names of the columns come the lines of the net that start with `#`, and then each line has the number of the chain in the input from 0, its id, `net_level`, `syn_class` as a word or `.`, `is_rbest` as `1`, `0` or `.`, and `fill_score`.

## Errors

Conversion ends with an error on a missing reference or query sequence, chain coordinates outside a sequence, blocks that do not sum to the header span, an output that is one of the inputs, a table of another version or that is damaged, and — for BAM — an unavailable `bam` feature or a chromosome length that contradicts the reference. What was written before the error stays in the output, so look at the exit code. A table is only there when it is whole.

## Non-goals

No liftover, SAM, AXT, PSL, BCF, tabix indexes, genotypes, full variant normalization, or local realignment inside chain gaps.
