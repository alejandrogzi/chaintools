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


# chaintools sort

Sort chain records from a chain file or standard input.

## Input

- `--chain <PATH>`: read a chain file.
- No `--chain`: read chain data from standard input.
- Gzip, BGZF and zstd input is recognised by its content, whatever its name.

## Output

- `--out-chain <PATH>`: write sorted chains to this path.
- No `--out-chain`: write sorted chains to standard output.
- Compression follows the output name: `.gz` and `.bgz` are written as BGZF,
  `.zst` as zstd, anything else as plain text. `--compress none|gzip|zstd`
  overrides the name, `--gzip` is short for `--compress gzip`, and
  `--compress-level <N>` sets the level. See
  [compressed files](../usage/usage.md#compressed-files).
- `--out-index <PATH>`: write an index of output offsets for the selected
  primary sort key.

## Sorting

- `--sort-by score`: sort by score descending.
- `--sort-by reference`: sort by reference name, then reference start. The old name `target` still works.
- `--sort-by query`: sort by query name, then query start.
- `--max-gb <GB>`: spill sorted runs to temporary files when the in-memory
  working set grows past this limit. The default is `16`.

## Renaming

- `--rename`/`-r`: reassign chain IDs sequentially in sorted output order, so
  the first emitted chain gets `id 1`, the next `2`, and so on. The IDs follow
  the selected `--sort-by` key (default `score`).
- When combined with `--out-index`, the index offsets are computed against the
  renamed output, so they stay consistent with the written bytes.

## Differences from UCSC chainSort / chainMergeSort

- `sort` is the only user-facing sorting command. Large inputs are handled by
  internal spill-and-merge sorting instead of a separate `merge-sort` tool.
- Input can come from `--chain <PATH>` or standard input.
- Output can go to `--out-chain <PATH>` or standard output.
- Output is compressed when its name ends in `.gz`, `.bgz` or `.zst`, or with
  `--compress`.
- Sorting mode is selected with `--sort-by score|reference|query` instead of
  separate UCSC boolean flags.
- Equal primary keys are normalized to a deterministic order. Ties are broken by
  chain id, then reference fields, then query fields, then remaining chain content.
- The implementation preserves existing chain ids by default. Pass `--rename`
  to renumber them sequentially in sorted order, similar to UCSC
  `chainMergeSort`.
- `--out-index` is not allowed together with compressed output because index offsets are
  defined on uncompressed output bytes.
- Metadata lines beginning with `#` are copied to the beginning of the output in
  input encounter order before sorted chains are written.
