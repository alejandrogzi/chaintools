# Changelog

All notable changes to **chaintools** are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [0.0.15] - 2026-12-26

### Added

- **Chains as a table** — `convert --to table` writes a chain file as a Parquet
  file that is sorted by place, and `convert --to chain` gives the same text back.
  With `--species` the tables of many species make a store. For 38 sets of human
  chains (6.5 GB of text) a store takes 1.83 GB, and as `.chain.gz` they take
  1.99 GB. The format is described in the
  [convert guide](../tools/convert.md#table).
- **`query`** looks up regions or the places of a BED file in all species of a
  store at once: aligned, in a gap or without a chain, and where in the query. As
  a table, as a matrix of places and species, as blocks, or as whole chains.
  203,064 exons in 38 sets take 5 seconds, one takes 0.04 seconds.
- **`depth`** counts the species that are aligned to each base of the reference,
  or their mean in windows, as a bedGraph. 8 seconds for all of human and 38 sets,
  with less than 1 GB of memory.
- **`sql`** asks a store in SQL, with DuckDB built in. Only with the feature `sql`,
  which takes several minutes to build. A table can be replaced while it is asked:
  the answer is that of the files whose checksums were compared.
- `table` feature, with `chaintools::table` for library users: `Writer`, `Table`,
  `Store`, `Table::hits` and `Store::depth`. `Table::file` is the open file, for
  programs that read it with another library. An open table takes a tenth of the
  memory of its footer, and a question about one place reads three times from it,
  so that a store can have hundreds of species.
- `table::{TableReader, NetLayerReader, AlignedSegmentIter}` for library users,
  which give chains and alignments with bases at places of the reference without
  files in between, `cut_chain`, and with the feature `sequence` the modules
  `seq::genome` and `seq::align`. `AlignedSegmentIter::next_into` fills the same
  buffers again and `with_scoring(false)` leaves the scores out.
- `table::Projector` for library users, with the features `table` and `sequence`: the
  net layers of many species as a matrix of species and bases of the reference, by rows
  or by columns, in a buffer that is used again. It tells a deletion from a gap in which
  the query has other bases, and both from places without a fill.
- **`convert --to paf`** — chains as PAF lines with `AS:i:`, `cg:Z:` and `ci:i:`.
  `--left-align canonical` puts gaps where `paffy left_align --canonical` does.
- **Options for `convert --to maf`** — `--reference-prefix`, `--query-prefix`,
  `--max-gap`, `--score-blocks`, `--sort-reference`, and `--kent-compat`, which
  gives the bytes of `netToAxt | axtSort | axtToMaf` for chains that are cut to a
  net. Without them the output is the same as before.
- **`--region` and `--bed`** for `convert --to maf` and `--to paf`, from a chain
  file or a table.
- **`compose`** — makes chains from A to C of chains from A to B and from B to C, one
  for each two chains that share an aligned base of B. `--score` calculates their
  scores. For library users `compose_chains` and `Composer`.
- **The net layer** — a second table for each species, `net_chains.parquet`, with
  the parts of its chains that a net uses, their level, type and score in the net
  and whether they are reciprocal best. `convert --to table --layer net` writes it
  from what `netools subset` writes, and `--layer net` asks it in `query`, `depth`,
  `sql` and `convert`.
- **`--region` and `--bed` for `sql`**, and the table `places`.
- **A sequence without chains is no error** for `--region` and `--bed`: nothing is
  there, in all commands alike. `--reference-sizes` tells `query`, `depth` and
  `sql` the sequences of the reference, so that a wrong name is an error;
  `convert` has them from its genome. With `--strict-regions` a sequence without
  chains is an error too. For library users `Store::sizes_of` and
  `Table::sizes_of`.
- **BGZF and zstd output, chosen by the name** — every command that writes text
  compresses an output called `.gz` or `.bgz` as BGZF and one called `.zst` as
  zstd. `--compress none|gzip|zstd` overrides the name and compresses standard
  output and the files of `split`; `--compress-level <N>` sets the level.
  `liftover` has these options now too, for `--output` and `--unmapped`. BGZF is
  read by every gzip reader, and by `bgzip` and `tabix`. The files are the same
  for any number of threads.
- **Compressed input is recognised by its content** — gzip, BGZF and zstd chains,
  BED files, annotations and FASTA files are read whatever their names are, also
  from standard input, and BGZF and zstd on several threads. A damaged or cut-off
  file is an error. That includes a BGZF file without the empty block that ends
  such files, which 0.0.14 read as far as it went, and a zstd file without the
  seek table that its first frames say has to come.
- `zstd` feature, and for library users `io::pack` (compressing writer and
  reader), `io::storage::open_text`,
  `SharedBytes::from_path`, `io::writer::LineWriter`,
  `StreamingReader::read_blocks_into`, `StreamingReader::set_offset` and
  `ChainScorer::new_filtered`.

### Changed

- The package names Apache-2.0 as its licence, as the `LICENSE` file and the source files already did. `Cargo.toml` said MIT.
- **An output called `x.gz` is compressed without `--gzip`.** Up to 0.0.14 it was
  plain text under that name; `--compress none` still writes that.
- `--gzip` is short for `--compress gzip` and writes BGZF at level 6 instead of
  one gzip stream at the weakest level: files 40 % smaller, for most commands in
  a fraction of the time.
- **Chains are parsed, worked on and written on all threads** by `filter`,
  `sort`, `merge --sort-by`, `swap`, `bed`, `score` and `antirepeat`, in the
  order of the input. The uncompressed text of every command is byte-identical to
  0.0.14, except for the two repairs of `filter` and the names in `stats` and
  `compare`, both below. Streaming commands still hold a limited amount of text: at
  most two pieces of the file for each thread, of about 1 MB or one chain, and fewer
  if the chains are very long.
- `score` loads only the 2bit sequences that its chains are on, as `antirepeat`
  does, and both genomes are loaded on several threads.
- `liftover` finds an interval in a long chain without walking through all of its
  blocks, and `compare` sorts on all threads.
- **An output of a command that failed no longer looks complete.** Compressed, it
  holds all text that a plain output holds, and is then cut off: `gzip -t`,
  `bgzip -t`, `pigz -t` and `zstd -t` refuse it. 0.0.14 ended the gzip stream as
  if nothing had happened.
- After an error in the middle of a file, `score` and `antirepeat` have written
  all chains before it, not only whole batches of them.
- **The `gzip` feature needs a C compiler now**, for libdeflate, and so do `zstd`
  and `table`, for zstd. Without these features everything is still built from Rust
  alone.
- **`--all-features` now also builds DuckDB**, for `sql`. The guides, the Docker
  image and the tests name the features they need instead:
  `cli,gzip,zstd,bam,table`.
- `convert` needs `--reference` and `--query` only for VCF, MAF, PAF and BAM.
- `convert --to maf` works on all threads and reads from a `.2bit` file only what
  it needs. Its output is the same.
- **The two sides of a chain are called reference and query everywhere**, never
  target. In `filter` the options are now `--reference-names`,
  `--min-reference-start` and so on, and `sort` has `--sort-by reference`. The old
  names still work.
- **`stats` and `compare` print `reference` instead of `target`** in the names of
  rows, columns and sections, like `reference_span_bp` and `BY REFERENCE`.
  Programs that read these names have to be adapted. The values are the same.
- `stats`, `coverage` and `compare` take chains that begin or end in a gap, next to a
  block of 0 bases, as `netools subset --split-on-rbest` writes them. `bed` without
  `--spanned` begins and ends such a chain with its bases; its BED12 was not valid.
- Package and documentation versions bumped to `0.0.15`.

### Fixed

- **`bed` writes a side on `-` where it is on the forward strand**, as BED asks for and
  as `coverage` counts it. It wrote the coordinates of the chain header, which count
  from the end of the sequence. This concerns `--side query` for every chain with its
  query on `-`, and `--side reference` for the rare chains with their reference on `-`.
  The strand column stays `-`, and sides on `+` are as before. Programs that turned
  these coordinates themselves must not do so any more.
- `--threads` had no effect; it now sets the number of threads.
- **An output that is one of the inputs is an error for every command.** Up to
  0.0.14 `convert` emptied a genome that was named as output too, `antirepeat` and
  `score` a chain file, and the commands that compared the paths did not know hard
  links; some of them left an empty file without an error. Only `sort` may write to
  its own input, which it has read by then.
- `filter` keeps comment lines (`#`, `##`) in their places, as `sort`, `swap` and
  `antirepeat` do; it dropped them.
- `filter` writes the reference strand of the input; it wrote `+` for every chain.
- `coverage --intervals` with an annotation from a pipe, as in `<(cat x.bed)`,
  reported 0 bases or did not end, since the annotation is opened more than once.

### Performance

Medians of five runs on a desktop with 8 cores and 16 threads, which was busy with
other work, for a chain file of 237 MB (2.0 M chains, hg38 chr1 against mm39).
0.0.15 ran with `--threads 8`; 0.0.14 takes all 16 where it is parallel:

| command | text, 0.0.14 | text | `--gzip`, 0.0.14 | gzip (BGZF) | zstd |
|---|---|---|---|---|---|
| `filter` | 1.67 s | 0.27 s | 5.22 s, 95 MB | 0.43 s, 58 MB | 0.23 s, 64 MB |
| `sort` | 2.30 s | 0.38 s | 5.52 s, 95 MB | 0.53 s, 58 MB | 0.36 s, 64 MB |
| `merge --sort-by score` (391 MB) | 3.57 s | 0.66 s | 9.70 s, 158 MB | 0.92 s, 96 MB | 0.59 s, 106 MB |
| `merge` (391 MB) | 0.30 s | 0.31 s | 1.39 s, 163 MB | 0.78 s, 96 MB | 0.24 s, 105 MB |
| `swap` | 1.74 s | 0.26 s | 5.46 s, 97 MB | 0.43 s, 58 MB | 0.23 s, 64 MB |
| `score` | 8.55 s | 1.43 s | 13.09 s, 95 MB | 1.40 s, 58 MB | 1.23 s, 64 MB |
| `antirepeat` | 4.92 s | 1.22 s | 6.21 s, 32 MB | 1.25 s, 19 MB | 1.25 s, 20 MB |
| `split --files 16` | 0.17 s | 0.17 s | 0.34 s, 99 MB | 0.64 s, 58 MB | 0.26 s, 64 MB |
| `bed` | 1.55 s | 0.26 s | 4.90 s, 88 MB | 0.45 s, 54 MB | 0.26 s, 55 MB |
| `bed --sort-by coordinate` | 3.78 s | 0.55 s | 7.11 s, 82 MB | 0.80 s, 50 MB | 0.55 s, 52 MB |

The peak memory of `sort` fell from 555 to 355 MB and that of `score`, with chains
of one reference chromosome, from 5.7 to 2.9 GB. With 8 threads that of `filter`
and `swap` rose from 14 to 85 MB and that of `bed` from 36 to 155 MB. It does not
grow with the number of chains: on an input 64 times as long, `filter` and `swap`
took up to 210 MB and `bed` 280 MB. Very long chains take more, as a chain is held
whole. Peak memory with 8 threads, and of 0.0.14 in brackets:

| input | `filter`, `swap` | `bed` | `sort` | `sort --max-gb 0.5` |
|---|---|---|---|---|
| 60 chains of 2 million blocks | 168 MB (28) | 394 MB (89) | 982 MB (1,378) | 574 MB (485) |
| 12 chains of 10 million blocks | 323 MB (119) | 677 MB (425) | 989 MB (1,378) | 656 MB (577) |

`filter` reads the same chains from a gzip file in 0.66 s instead of 2.33 s, and
from BGZF or zstd in 0.57 s. BGZF at level 6 is more work than the old gzip
stream: `split --gzip`, and `merge --gzip` on a single thread, take longer than
before, for files that are 41 % smaller. With `--compress-level 1` they take about
as long as before for files that are 32 % smaller.

### Documentation

- "Compressed Files" in the usage guide; the tool pages tell how each command
  chooses its output format.

## [0.0.14] - 2026-11-08

### Fixed

- **2bit loading is linear in the sequence count** — `score`, `antirepeat`
  and `convert` preload their 2bit inputs, and the preload asked the `twobit`
  crate for each sequence by name. `twobit` 0.2.2 finds a name by scanning its
  whole index, so a load was quadratic in the sequence count: on a
  2.07 M-scaffold assembly `score` spent about 7 h on one core loading, and
  its 4 h job timed out. The loader now reads the index once and decodes the
  records in file order through one buffered pass. Measured on real genomes
  (0.0.13 → 0.0.14):

  | input | 0.0.13 | 0.0.14 |
  |---|---|---|
  | load, 25 sequences (hs1) | 4.9 s | 1.5 s |
  | load, 85,609 sequences | 29.8 s | 2.6 s |
  | load, 216,685 sequences | 109.5 s | 2.4 s |
  | load, 310,302 sequences | 266.9 s | 2.0 s |
  | `antirepeat`, bundle with 177,075 query scaffolds | 1,789 s | 7.1 s |
  | `score`, 6.5 M chains, 183-sequence query | 81 s | 39 s |
  | `score`, 21.5 M chains, 2.07 M-scaffold query | > 4 h (timeout) | 98 s |

  Loaded sequences and the `score` and `antirepeat` outputs compared are
  byte-identical to 0.0.13.

### Added

- 2bit version 1 files (64-bit offsets, `faToTwoBit -long`) are read; the
  `twobit` crate rejected them.

### Changed

- Package and documentation versions bumped to `0.0.14`.

## [0.0.13] - 2026-08-25

### Added

- **`coverage` subcommand** — measures how much of a merged annotation feature
  universe (`cds`, `exon`, `intron`, or `utr`) is covered by aligned chain
  blocks on either the reference or forward-genomic query side. BED, GTF, and
  GFF annotations are supported; output contains deterministic per-chromosome
  rows plus a required total fraction.
- **Compact parallel coverage engine** — stores one atomic bit per unique
  annotation base, skips genomic gaps, parses chains in parallel, and marks
  ranges word-wise without materializing or sorting chain-derived intervals.

### Changed

- The existing `gzip` feature now also enables gzip annotation input in
  `genepred`; builds without `gzip` remain compression-free.
- Package and documentation versions bumped to `0.0.13`.

### Documentation

- Added `assets/tools/coverage.md` and a coverage example to the usage guide.

## [0.0.12] - 2026-08-10

### Added

- **`compare --memory-ceiling <GIB>` / `-M`** — the in-memory ceiling for
  canonical mappings is now configurable per run instead of a fixed
  constant; the ceiling value is reported in the error when exceeded.

### Changed

- **`compare` default memory ceiling raised from 8 to 16 GiB** — the
  canonical-mapping estimate is checked against the configurable ceiling
  (default 16 GiB) before canonicalization, so larger inputs pass by
  default while oversized ones still fail cleanly instead of OOMing.
  Per-key external sorting remains the planned upgrade path for inputs
  beyond the ceiling.

## [0.0.11] - 2026-08-09

### Added

- **`stats` subcommand** — summarizes alignment amount, within-chain gaps,
  query-strand counts, and chain fragmentation in one streaming pass.
  Includes chain aligned-bp N50/L50, per-target top-1/top-3 chain
  concentration and chains→50/90/95% counts, plus `--by-sequence` per-target
  tables and top scored chains. Reads standard input when `--chain` is
  omitted.

- **`compare` subcommand** — compares two chain files by their canonical
  base-pair mappings (invariant to chain IDs, order, and harmless splitting),
  reported separately from unique coverage, multi-mapped bp, continuity, and
  gaps. Per-target agreement is available with `--by-sequence`. Sequence names
  are interned and a fixed memory budget is checked before canonicalization,
  so oversized inputs fail cleanly instead of OOMing.

### Documentation

- Tool docs for the two new subcommands in `assets/tools/`
  (`stats.md`, `compare.md`).
- README "Statistics and comparison" section with both commands.

## [0.0.10] - 2026-08-08

### Added

- **`swap` subcommand** (UCSC `chainSwap`-compatible) — swaps the target and
  query sides of every chain. Metadata/comment lines pass through unchanged,
  gzip output is supported (`-G`), and chains can be read from standard input
  with output to standard output. Output verified byte-identical to UCSC
  `chainSwap` on a 344 MB hg38 vs HLrhiRex1 input.

- **`liftover` subcommand** (UCSC `liftOver`-compatible) — maps BED3/BED6/BED12
  intervals through a chain file, handling both query strands, gaps, and
  multiple chains. Options include `--min-match` (default 0.95), `--multiple`
  (emit every qualifying mapping instead of rejecting multi-chain records),
  and `--unmapped` (unlifted records with a reason comment). Lookup uses the
  new `rust-lapper` dependency over preloaded blocks. Output verified
  byte-identical to UCSC `liftOver` on `.over.chain.gz` inputs.

- **`convert` subcommand** — converts chains plus reference/query sequence
  (`.2bit`, `.fa`, gzip variants) into VCF, MAF, or BAM (`--to vcf|maf|bam`).
  BAM output is gated behind a new optional `bam` cargo feature
  (`noodles-bam`/`noodles-core`/`noodles-sam`), so library and non-BAM CLI
  builds do not pull the BAM writer.

- **`SequenceResolver::sequences()`** — returns every preloaded sequence name
  with its length, sorted by name, so formats that must declare sequences up
  front (a BAM `@SQ` header) can while chains are still streamed.

- **Shared CLI helpers** — `validate_block_spans` (a chain's blocks must sum
  exactly to both header spans, before any coordinate transformation) and
  `validate_distinct_paths` (output must not resolve to the input chain path),
  shared by `swap` and `liftover`.

### Changed

- **Benchmark suite** — adds `swap` and `liftover` benchmarks against their
  UCSC baselines (1.69x and 3.78x faster respectively), a `--only <NAME,...>`
  flag to run a subset, and a once-built BED workload for `liftover` sampled
  from the chain's own aligned blocks (with a `.source` stamp so it is not
  reused against a different chain).

### Documentation

- Tool docs for the three new subcommands in `assets/tools/`
  (`convert.md`, `liftover.md`, `swap.md`).
- README bumped to 0.0.10 with benchmark tables and methodology notes.

## [0.0.9] - 2026-07-26

### Added

- **`MetadataIter` zero-copy metadata line iterator** — a new iterator type in
  `io::reader` that scans the reader's shared mmap/owned buffer without
  allocating and yields comment lines (those beginning with `#`) in input
  order. Each yielded item is a `&[u8]` slice that borrows the reader's
  underlying buffer directly, stripping only trailing newline and optional `\r`
  bytes. This makes metadata extraction both allocation-free and safe to call on
  any chain input.

- **`Reader::metadata_lines()` method** — returns a `MetadataIter` over the
  original chain input. The iterator starts at byte 0 and scans forward,
  yielding every `#`-prefixed line encountered. It is exposed as part of the
  public API (`MetadataIter` is re-exported from the crate root).

- **Comment-line resilience in the parser** — `parse_chains_sequential` and
  `locate_chain_ranges` now skip `#`-prefixed lines alongside blank lines,
  so chain files that embed metadata comments (for example, output from other
  UCSC tools) are parsed correctly instead of causing errors.

### Tests

- Two new tests validate the metadata iterator: one confirms zero-copy
  semantics by comparing raw pointer offsets against known input positions,
  and one verifies that a comment-free input yields an empty iterator.

## [0.0.8] - 2025-06-13

### Added

- **`--rename`/`-r` flag for `merge`** — `chaintools merge --rename` reassigns chain
  IDs sequentially in sorted output order, so the first emitted chain receives
  `id 1`, the next `2`, and so on. The flag implies sorting: it defaults to
  `--sort-by score` when no key is given, and respects an explicit `--sort-by <KEY>`
  when one is provided. Renaming is applied at final emission for both the in-memory
  and external (spill-to-disk) merge paths, with no extra pass over the data. Backed
  by new `write_chain_dense_with_id` / `write_chain_header_with_id` writer helpers.

- **`--rename`/`-r` flag for `sort`** — `chaintools sort --rename` reassigns chain
  IDs sequentially in sorted output order, following the selected `--sort-by` key
  (default `score`). When combined with `--out-index`, the recorded offsets are
  computed against the renamed output so they remain consistent with the written
  bytes.

### Changed

- **`merge` deduplicates metadata** — when merging with `--sort-by`/`--rename`,
  identical metadata (`#`) lines that appear in more than one input (for example,
  files produced by a previous `split`) are now emitted once, in first-seen order.
  Deduplication is performed at the byte level and does not affect `sort`, which
  continues to preserve a single input's metadata verbatim.

## [0.0.7] - 2026-06-11

### Added

- **New `bed` subcommand** — `chaintools bed` converts chain files to BED format,
  supporting BED3, BED6, and BED12 output. Chains can be read from standard input,
  explicit file arguments (`-c`/`--chains`), or path-list files (`-f`/`--file`).
  Options include `--spanned` (emit the full chain span as a single block),
  `--sort-by` (coordinate or score ordering), `--side` (reference or query
  coordinates), `--type` (BED variant selection), `--out-bed` (write to file),
  and `--gzip` (compress output). Input/output path conflict detection prevents
  accidental overwrites.

- **Chain construction from absolute blocks** — `OwnedChain::from_absolute_blocks`
  builds complete owned chains from absolute alignment coordinates, converting
  them to UCSC dense chain blocks via `absolute_to_dense_blocks`. This enables
  callers to accumulate aligned intervals first and derive block gaps later, which
  is the foundation for axtChain-compatible workflows.

- **`AbsoluteBlock` model type** — A new coordinate representation for alignment
  blocks using absolute reference/query start and end positions, with validation,
  interval-length helpers, and overlap detection. The `absolute_to_dense_blocks`
  function converts a sorted, non-overlapping list into the UCSC dense block
  format (computing gap sizes from neighboring absolute coordinates).

- **Metadata writer API** — `write_metadata_line` and `write_metadata_lines` in
  the `io::writer` module allow writing comment and metadata lines to chain
  output streams. These are now unconditionally exported (previously gated behind
  the `sequence` feature).

- **Public scoring functions** — `score_ungapped_slices`, `score_absolute_block`,
  and `score_absolute_blocks` are now exported from the `seq::score::chainscore`
  module, enabling UCSC chainScore computation directly from absolute alignment
  coordinates and ungapped slices.

- **`SequenceResolver` convenience methods** — `preload` (alias for
  `new_filtered`), `sequence` (borrow a full sequence slice), and `sequence_len`
  (query decoded sequence length) make the resolver easier to use without
  allocating copied ranges.

- **Standalone `revcomp` module** — Reverse-complement logic extracted from
  `antirepeat` into `seq::revcomp`, with `complement_base`,
  `reverse_complement_in_place`, and `reverse_complement`. Full IUPAC ambiguity
  code support and case preservation, with dedicated unit tests.

### Changed

- `write_chain_dense`, `write_chain_header`, and `write_dense_blocks` are no
  longer behind the `sequence` feature gate; they are always available.
- Import ordering and minor formatting alignment across `merge`, `sort`, and
  `split` modules.
- The `--level` short flag `-L` was removed from the global CLI to avoid
  conflicts with subcommand flags; `--level` (long form) remains.

### Documentation

- `bed` subcommand is integrated into the CLI help and dispatch.

### Notes

- 94 binary tests + 83 lib/integration tests pass, including 18 new ones
  spanning BED output correctness, chain-from-absolute-blocks construction,
  absolute block validation and gap computation, metadata writer safety,
  revcomplement IUPAC handling, sequence resolver preloading, and scoring of
  absolute blocks with gap cost. gzip-feature tests pass too.
- End-to-end: confirmed `chaintools bed` produces valid BED12 records on
  real chain files, with correct coordinate ordering and block structure.

## [0.0.6] - 2026-06-10

### Added

- **`--randomize/-R` (with optional `--seed <u64>`)** for `chaintools split`. When
  enabled, chains are distributed across output files in random order instead of input
  order, so when the input is sorted by id/score the largest chains spread evenly across
  files instead of all landing in the first one.
- **Hand-rolled RNG, no new dependency** — `SplitMix64` PRNG + Lemire-bounded
  `next_bounded` + Fisher–Yates `shuffle_indices`, plus a time-based `default_seed()`
  (reusing the already-imported `SystemTime`). Seed is logged at `info` level so every
  run is reproducible.
- **`OutputPlan.byte_range: Range → byte_ranges: Vec<Range>`**. The non-randomized path
  is untouched and just as fast: it still produces a single contiguous zero-copy range.
  The randomized path shuffles a chain-index permutation, partitions it with the existing
  `--files`/`--chunks` math, then `merge_chain_ranges` maps each file's chains to a
  minimal set of byte ranges (sorted + contiguous-coalesced to minimize writes).
- **Robustness fix** — `merge_chain_ranges` makes chain 0 own byte 0, so the per-chain
  ranges form a gap-free partition of the input. This preserves any preamble before the
  first chain header (which the naive per-chain mapping would have dropped) and guarantees
  no bytes are lost or duplicated.
- **Writer** — `write_output_slice` now concatenates multiple ranges into the same
  `BufWriter`/`GzEncoder`, preserving zero-copy slicing and gzip support.

### Changed

- CLI flags in `src/cli/split.rs` — added `-R`/`--randomize` (bool) and `--seed` (optional
  `u64`, with clap `requires = "randomize"` so `--seed` alone is an error).

### Documentation

- Both flags documented in `assets/tools/split.md`.

### Notes

- 82 binary tests + 67 lib/integration tests pass, including 7 new ones (permutation
  validity, determinism, range merging, preamble preservation, chain preservation,
  reproducibility, and seed-without-randomize rejection). gzip-feature tests pass too.
- End-to-end: confirmed reproducibility (`--seed 42` byte-identical across runs),
  fresh-seed logging, all chains present exactly once, and visible redistribution of
  chains across files.

## [0.0.5] - 2026-06-08

Full refactor of the **`antirepeat`** tool. On a ~200 MB soft-masked chain file with
`.2bit` reference/query it previously took ~12 h; it now completes in minutes, with
**byte-identical output**.

### Root cause

`antirepeat` used a lazy `.2bit` access path: for every chain below `--no-check-score`
it re-read the sequence from disk and, per fetch, the `twobit` reader scanned the
chromosome's soft-mask/N block list **from the start** (a linear `skip_while`, no binary
search). On repeat-masked genomes — hundreds of thousands of mask blocks per chromosome —
each of the ~millions of per-chain fetches re-scanned a large prefix, and a cost that
grows with chromosome length dominated the run. Parallelism was also off by default.

### Performance

- **Preload sequences into memory once.** `.2bit` reference/query are now fully decoded
  into memory at startup (the soft-mask/N scan is paid once per chromosome instead of once
  per chain), so every per-chain access is an in-memory lookup. This is the single biggest
  win and turns the ~12 h run into minutes.
- **Load only referenced chromosomes.** A cheap header-only pre-scan of the chain file
  loads just the sequences it references, bounding peak memory on fragmented assemblies
  (stdin input falls back to loading everything).
- **Parallel by default.** The `parallel` feature is now part of the `cli` build, so chains
  are filtered across all cores out of the box; the previous `--threads` startup error
  (when built without the feature) is gone.
- **Zero per-chain allocation.** The filter now borrows chromosome slices directly instead
  of copying each chain's span; minus-strand queries are reverse-complemented **on the fly**
  during the walk rather than copied and reversed. On large-span, repeat-driven chains this
  is a further ~9.6× faster and ~2× lower peak memory in benchmarking.
- **Fused filters.** The degeneracy and repeat-mask filters now share a single pass over a
  chain's aligned blocks.
- **I/O tuning.** Larger input read buffer (1 MB) and larger parallel batches.

### Changed

- `AntiRepeatEngine::chain_passes` no longer takes a `SequenceCache`; sequence access is now
  through the new `SequenceResolver::chromosome()` borrowing accessor.
- The `score` tool also benefits from the in-memory `.2bit` preload, as it shares the
  sequence resolver.

### Notes

- Output is verified byte-identical to v0.0.4 across plus/minus strands, soft-mask and N
  content, gzip input/output, and any thread count, via a randomized differential test and
  full old-vs-new output diffing.

## [0.0.4] - 2026-06-07

### Added

- Verbose, consistent logging system across **all** CLI tools (`-L/--level`,
  defaulting to `info` on stderr) with a uniform end-of-run summary line per subcommand,
  so logs never corrupt the stdout chain stream.

## [0.0.3] - 2026-05-31

### Added

- **`score`** subcommand: recompute chain scores from sequence
  (UCSC `chainScore`-compatible), including gap and substitution scoring.

### Changed

- Refactored the codebase into submodules (`io`, `model`, `parser`, `seq`, `cli`) for a
  clearer separation between the library and the CLI.

## [0.0.2] - 2026-04-13

First stable release.

### Added

- Command-line interface with the `filter`, `merge`, `sort`, and `split` subcommands.
- Reimplemented common chain parser with a streaming reader and an optional parallel reader.
- Zero-copy chain/block model backed by memory-mapped or owned buffers (`mmap` feature).
- Automatic gzip (`.chain.gz`) detection and decompression (`gzip` feature).
- Test suite, benchmark binary, CI workflows, Docker image, and rustdoc documentation.

[0.0.15]: https://github.com/alejandrogzi/chaintools/releases/tag/v0.0.15
[0.0.13]: https://github.com/alejandrogzi/chaintools/releases/tag/v0.0.13
[0.0.12]: https://github.com/alejandrogzi/chaintools/releases/tag/v0.0.12
[0.0.11]: https://github.com/alejandrogzi/chaintools/releases/tag/v0.0.11
[0.0.10]: https://github.com/alejandrogzi/chaintools/releases/tag/v0.0.10
[0.0.9]: https://github.com/alejandrogzi/chaintools/releases/tag/v0.0.9
[0.0.8]: https://github.com/alejandrogzi/chaintools/releases/tag/v0.0.8
[0.0.7]: https://github.com/alejandrogzi/chaintools/releases/tag/v0.0.7
[0.0.6]: https://github.com/alejandrogzi/chaintools/releases/tag/v0.0.6
[0.0.5]: https://github.com/alejandrogzi/chaintools/releases/tag/v0.0.5
[0.0.4]: https://github.com/alejandrogzi/chaintools/releases/tag/v0.0.4
[0.0.3]: https://github.com/alejandrogzi/chaintools/releases/tag/v0.0.3
[0.0.2]: https://github.com/alejandrogzi/chaintools/releases/tag/v0.0.2
