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
    <a href="https://img.shields.io/badge/version-0.0.2-green" target="_blank">
      <img alt="Version Badge" src="https://img.shields.io/badge/version-0.0.2-green">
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


# chaintools filter

Filter chain records from one or more chain files, or from standard input when
no `--chain` argument is provided.

## Input

- `--chain <PATH>`: read a chain file. May be repeated.
- No `--chain`: read chain data from standard input.
- Gzip, BGZF and zstd input is recognised by its content, whatever its name.

## Output

Matching chains are written to standard output in UCSC chain format.

- `--out-chain <PATH>`: write matching chains to this path instead of standard
  output.
- Compression follows the output name: `.gz` and `.bgz` are written as BGZF,
  `.zst` as zstd, anything else as plain text. `--compress none|gzip|zstd`
  overrides the name, `--gzip` is short for `--compress gzip`, and
  `--compress-level <N>` sets the level. See
  [compressed files](../usage/usage.md#compressed-files).
- `--output-format dense`: default chain format.
- `--output-format long`: UCSC long chain format.
- `--merge-zero-gaps`: merge zero-length gaps before filtering and report the
  merge count to standard error.

## Filters

Before 0.0.16 the options for the reference said `target`, like `--target-names`.
These names still work.

- `--query-names <NAMES>`
- `--exclude-query-names <NAMES>`
- `--reference-names <NAMES>`
- `--exclude-reference-names <NAMES>`
- `--chain-id <ID>`
- `--min-score <SCORE>`
- `--max-score <SCORE>`
- `--min-query-start <POSITION>`
- `--max-query-start <POSITION>`
- `--min-query-end <POSITION>`
- `--max-query-end <POSITION>`
- `--min-reference-start <POSITION>`
- `--max-reference-start <POSITION>`
- `--min-reference-end <POSITION>`
- `--max-reference-end <POSITION>`
- `--query-overlap-start <POSITION>`
- `--query-overlap-end <POSITION>`
- `--reference-overlap-start <POSITION>`
- `--reference-overlap-end <POSITION>`
- `--query-strand <STRAND>`
- `--min-gapless-block <BASES>`
- `--min-query-gap <BASES>`
- `--min-reference-gap <BASES>`
- `--max-query-gap <BASES>`
- `--max-reference-gap <BASES>`
- `--min-query-span <BASES>`
- `--max-query-span <BASES>`
- `--min-reference-span <BASES>`
- `--max-reference-span <BASES>`
- `--exclude-random`
- `--exclude-haplotype`

## Differences from UCSC chainFilter

- Input is provided with repeated `--chain <PATH>` arguments. If no `--chain`
  is provided, input is read from standard input.
- Output can be redirected with `--out-chain <PATH>` instead of shell
  redirection.
- `--out-chain` is rejected when it exactly matches an input `--chain` path.
- Output is compressed when its name ends in `.gz`, `.bgz` or `.zst`, or with
  `--compress`.
- Arguments use descriptive chaintools names rather than UCSC flag names.
- Disabled filters are represented by omitted options, not sentinel defaults
  such as `-2147483647`.
- Comment lines (`#`, `##`) are kept, also those next to dropped chains.
  `chainFilter` drops them.
- The reference strand is written as in the input. `chainFilter` always writes `+`.
- `--chain-id` accepts only positive identifiers.
- Score filter thresholds are non-negative, but parsed chain scores may be
  negative. Negative scores pass `--max-score` thresholds and fail positive
  `--min-score` thresholds.
- When writing chain output to standard output, logging is disabled and non-off
  `--level` values require `--out-chain`.
- When `--out-chain` is used, logging defaults to `info`. Use `--level` to set
  `off`, `error`, `warn`, `info`, `debug`, or `trace`.
- Negative chain scores are accepted. A warning is emitted when the effective
  logging level includes warnings.
- `--max-score` has no visible CLI default; when omitted it behaves as
  `u64::MAX`.
- Global `--threads/-t` and `--level/-L` are reserved at the top-level CLI.
