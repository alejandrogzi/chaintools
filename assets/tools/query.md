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


# chaintools query

Looks up places of the reference in the chains of one or many species at once: which species align them, and where that is in each genome.

It asks tables, which [`convert --to table`](convert.md#table) makes of chain files.

## Usage

```bash
chaintools convert --to table --species mm39 -c hg38.mm39.all.chain.gz -o store
chaintools convert --to table --species galGal6 -c hg38.galGal6.all.chain.gz -o store

chaintools query --store store --region chr17:7,673,535-7,673,608
chaintools query --store store --bed exons.bed --format matrix -o exons.tsv.gz
```

| Option | Meaning |
|:---|:---|
| `-s, --store <PATH>` | Folder with the tables, or a single `.parquet` file |
| `--species <A,B,...>` | Only these species, in this order. By default all in the store |
| `--layer <LAYER>` | `chains` (default): all chains of a species. `net`: the [parts that a net uses](convert.md#the-net-layer) |
| `-r, --region <REGION>` | `chr17`, or `chr17:7,673,535-7,673,608` as in genome browsers: counted from 1, both ends included. Can be given several times. A name can have colons, like `HLA-A*01:01:01:01`. A name alone is an error if no chain is on that sequence, because the tables know its size from the chains |
| `-b, --bed <PATH>` | Places from a BED file, plain or compressed, of one base or more. The fourth column is their name |
| `-f, --format <FORMAT>` | `table` (default), `matrix`, `blocks` or `chain` |
| `--all` | All chains at a place, not only the best |
| `-o, --output <PATH>` | Compressed if the name ends in `.gz`, `.bgz` or `.zst`, see [compressed files](../usage/usage.md#compressed-files) |

## Formats

All positions in the output count from 0 and exclude the end, as in BED. The first four columns are the place and its name.

**`table`**: a line for each place and species.

| Column | Meaning |
|:---|:---|
| `species` | Name in the store |
| `state` | `aligned`: a chain aligns bases of the place. `gap`: a chain passes it without aligning any, so the query has something else or nothing there. `none`: no chain |
| `aligned` | Bases aligned by the chain of this line |
| `covered` | Bases aligned by any chain |
| `chains` | How many chains align bases of it. The line is about the best of them; `--all` gives each a line of its own |
| `id`, `score` | Of the chain |
| `q_name`, `q_start`, `q_end`, `q_strand` | From the first to the last aligned base in the query, on its plus strand. For `gap` what the query has in the gap |

The best chain is the one with the highest score of those that align bases of the place, and the first in the file if several have it.

**`matrix`**: a line for each place and a column for each species, with the bases that any chain aligns. `0` is a place in a gap, `.` one without a chain.

**`blocks`**: the aligned blocks, cut to the place, with their positions on both sides. A block that crosses a multiple of 131,072 on the reference is given in two parts.

**`chain`**: the whole chains as a chain file, from one species.

## Speed

For 203,064 exons of human in 38 sets of chains (6.5 GB of text) it takes 5 seconds on 16 threads, and 0.04 seconds for one exon.
