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
    <a href="https://img.shields.io/badge/version-0.0.15-green" target="_blank">
      <img alt="Version Badge" src="https://img.shields.io/badge/version-0.0.15-green">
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


# chaintools score

Computes the score of each chain again from the sequences of both genomes, and drops chains below a minimum.

## Usage

```bash
chaintools score \
  --reference reference.2bit-or-fasta \
  --query query.2bit-or-fasta \
  [--chain input.chain] \
  [--out-chain output.chain] \
  [--min-score 1000]
```

| Option | Meaning |
|:---|:---|
| `-r, --reference <PATH>`, `-q, --query <PATH>` | The genomes: `.2bit`, or `.fa`, `.fasta`, `.fna`, also compressed |
| `-c, --chain <PATH>` | The chain file. Without it, standard input |
| `-o, --out-chain <PATH>` | The output, or standard output. Compressed if the name ends in `.gz`, `.bgz` or `.zst`, see [compressed files](../usage/usage.md#compressed-files) |
| `-m, --min-score <SCORE>` | Chains with a lower new score are dropped. Default: `1000` |
| `-s, --score-scheme <PATH>` | A score matrix in the format of `blastz` and `lastz`. Default: the one of UCSC |
| `-g, --linear-gap <SPEC>` | Costs of gaps: `loose` (default), `medium` or `original`, `cheap`, `rnaDna`, or a file |
| `--sort-by-score` | The highest score first, as `chainScore` writes them. All chains are then held in memory |
| `-M, --skip-missing-chains` | Leaves out chains on sequences that a genome does not have, with a warning. Without it they are an error |

## Behavior

- The score in the input does not matter.
- The output has the order of the input, unless `--sort-by-score` is given.
- `#` lines are kept.
- [`compose`](compose.md) gives its chains a score of 0; `score` gives them their true one, and so does `compose --score`.
