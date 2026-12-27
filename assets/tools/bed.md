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


# chaintools bed

Writes a line of BED for each chain, for the reference or for the query.

## Usage

```bash
chaintools bed --side reference -c hg38.mm39.chain.gz -o hg38.bed.gz
chaintools bed --side query --type 6 --sort-by coordinate -c hg38.mm39.chain.gz -o mm39.bed
```

| Option | Meaning |
|:---|:---|
| `--side <SIDE>` | `reference` or `query`: the genome that the lines are on. Has to be given |
| `-c, --chains <PATH>...` | One or more chain files, plain or compressed. Without it, standard input |
| `-f, --file <PATH>` | A file with the path of a chain file in each line |
| `-o, --out-bed <PATH>` | The output, or standard output. Compressed if the name ends in `.gz`, `.bgz` or `.zst`, see [compressed files](../usage/usage.md#compressed-files) |
| `--type <N>` | Columns: `3`, `6` or `12` (default) |
| `--spanned` | One block from the start to the end of the chain, instead of its aligned blocks |
| `-L, --long` | Names that say where the other side is: its sequence, the ID of the chain and the length there |
| `--sort-by <KEY>` | `none` (default): the order of the input. `coordinate`: by place |

## Example

```text
chain 100 chr1 1000 + 100 160 qry1 500 - 10 65 7
20 10 5
30
```

| Options | Output |
|:---|:---|
| `--side reference` | `chr1 100 160 chain_7 0 + 100 160 0,0,0 2 20,30, 0,30,` |
| `--side query` | `qry1 435 490 chain_7 0 - 435 490 0,0,0 2 30,20, 0,35,` |
| `--side query --type 6 --long` | `qry1 435 490 chr1_7_60 0 -` |

## Coordinates

- Positions count from 0 on the forward strand and exclude the end, as BED asks for. A chain counts a side on `-` from the end of its sequence, so the query above, `10` to `65` of `500`, is at `435` to `490`. Up to 0.0.14 `bed` wrote `10` and `65`.
- The strand is that of the chosen side.
- The score column is always `0`, as the scores of chains do not fit into the 0 to 1000 of BED.
- A chain that begins or ends in a gap starts and ends with its first and last aligned base. With `--spanned` the gap is included.
