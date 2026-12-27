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


# chaintools depth

Counts for each base of the reference how many species have a chain that aligns it, and writes a bedGraph.

It asks tables, which [`convert --to table`](convert.md#table) makes of chain files.

## Usage

```bash
chaintools depth --store store -o depth.bedGraph.gz
chaintools depth --store store --window 100 --region chr17 -o chr17.bedGraph
```

| Option | Meaning |
|:---|:---|
| `-s, --store <PATH>` | Folder with the tables, or a single `.parquet` file |
| `--species <A,B,...>` | Only these species. By default all in the store |
| `--layer <LAYER>` | `chains` (default): all chains of a species. `net`: the [parts that a net uses](convert.md#the-net-layer) |
| `-r, --region <REGION>` | Only this sequence or region, as in [query](query.md). Can be given several times |
| `-b, --bed <PATH>` | Only the places of a BED file, in its order |
| `--reference-sizes <PATH>` | The sequences of the reference: its 2bit or FASTA file, `hg38.chrom.sizes`, or a `.fai` file. A wrong name is then an error, see [query](query.md#sequences-without-chains) |
| `--strict-regions` | Fail if no chain is on the sequence of a place |
| `-w, --window <BASES>` | The mean of every window of so many bases, counted from the start of the sequence or place |
| `-o, --output <PATH>` | Compressed if the name ends in `.gz`, `.bgz` or `.zst` |

A species counts once for a base, however many of its chains align it. Stretches without any species are left out. Sequences are in the order of the bytes of their names, as `sort -k1,1 -k2,2n` gives them.

This is the number of species that are aligned, not whether they have the same base there: chains have no bases.

## Speed and memory

The reference is worked on in parts of 4 million bases, so memory does not grow with the genome. The whole of human with 38 sets of chains takes 7 to 8 seconds on 16 threads, with 0.2 GB for windows and 0.8 GB for every base. Many places of a BED file are found faster if the file is sorted.
