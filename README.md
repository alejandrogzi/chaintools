<p align="center">
  <p align="center">
    <img width=200 align="center" src="./assets/logo.png" >
  </p>

  <span>
    <h1 align="center">
        <code>chaintools</code>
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

  <p align="center">
    <samp>
        <span>work with .chain files in Rust</span>
        <br>
        <br>
        <a href="https://docs.rs/chaintools/0.0.15/chaintools/">docs</a> .
        <a href="https://github.com/alejandrogzi/chaintools/tree/master/assets/usage/usage.md">usage</a> .
        <a href="https://github.com/alejandrogzi/chaintools/tree/master/assets/tools">tools</a> .
        <a href="https://genome.ucsc.edu/goldenpath/help/chain.html">chains</a> 
    </samp>
  </p>

</p>


## Installation
### Binary
```bash
cargo install chaintools --features cli,gzip,zstd,bam,table
```

To ask [tables of chains](#chains-as-a-table) in SQL, add the feature `sql`:

```bash
cargo install chaintools --features cli,gzip,zstd,bam,table,sql
```

This builds [DuckDB](https://duckdb.org), which takes several minutes and a C++ compiler, so `--all-features` does too.

### Docker
```bash
docker pull ghcr.io/alejandrogzi/chaintools:latest
```

### Conda
```bash
conda install -c bioconda chaintools
```

### Library
Add this to your `Cargo.toml`:

```toml
[dependencies]
chaintools = { version = "0.0.15", features = ["mmap", "gzip", "zstd", "parallel"] }
```

The features `gzip`, `zstd` and `table` build C libraries (libdeflate, zstd) and need a C compiler.

## Chains as a table

A chain file has to be read from its start to find anything in it. `chaintools` also writes chains as [Parquet](https://parquet.apache.org) tables. There it finds any place in milliseconds, in many species at once, and answers questions in SQL.

### 1. Make the tables

One folder holds a table for each species, all against the same reference. Here human (hg38) against mouse and chicken, with files of UCSC:

```bash
curl -O https://hgdownload.soe.ucsc.edu/goldenPath/hg38/liftOver/hg38ToMm39.over.chain.gz
curl -O https://hgdownload.soe.ucsc.edu/goldenPath/hg38/liftOver/hg38ToGalGal6.over.chain.gz

chaintools convert --to table --species mm39 -c hg38ToMm39.over.chain.gz -o store
chaintools convert --to table --species galGal6 -c hg38ToGalGal6.over.chain.gz -o store
```

Nothing is lost: `chaintools convert --to chain --species mm39 --chain store` gives the chain file back.

### 2. Look up a place, without SQL

Where is exon 9 of human TP53 in each genome?

```bash
chaintools query --store store --region chr17:7,673,535-7,673,608
```
```text
#r_name  r_start  r_end    name  species  state    aligned  covered  chains  id     score      q_name  q_start   q_end     q_strand
chr17    7673534  7673608  .     galGal6  aligned  74       74       1       47030  32017      chr21   952466    952588    +
chr17    7673534  7673608  .     mm39     aligned  74       74       1       52     119233748  chr11   69480614  69480688  -
```

A BED file with many places works too (`--bed exons.bed`), and `chaintools depth` counts the species at each base.

### 3. Ask in SQL

`chaintools sql` has three views on the tables. The two that you need most:

| View | A row is | Columns |
|:---|:---|:---|
| `chains` | a chain | `species`, `chain`, `id`, `score`, `r_name`, `r_size`, `r_strand`, `r_start`, `r_end`, `q_name`, `q_size`, `q_strand`, `q_start`, `q_end` |
| `blocks` | an aligned block without gaps | `species`, `chain`, `id`, `score`, `r_name`, `tile`, `r_start`, `r_end`, `q_name`, `q_strand`, `q_start`, `q_end` |

`r_` is the reference (human here) and `q_` the query. Positions count from 0 and exclude the end, as in BED.

**How many chains does each species have?**

```bash
chaintools sql --store store "SELECT species, count(*) AS chains, max(score) AS best FROM chains GROUP BY species ORDER BY species"
```
```text
species  chains  best
galGal6  63058   58750437
mm39     80845   619353053
```

**Which are the best chains of mouse?**

```bash
chaintools sql --store store "SELECT id, score, r_name, r_start, r_end, q_name, q_start, q_end
                              FROM chains WHERE species = 'mm39' ORDER BY score DESC LIMIT 3"
```
```text
id  score      r_name  r_start    r_end      q_name  q_start    q_end
1   619353053  chr14   24687985   105865965  chr12   44683557   113394468
2   500480981  chr2    139694026  187530602  chr2    39942065   84298628
3   478785038  chr1    930892     58547094   chr4    103170678  156344255
```

**How much of human chr21 does each species align?**

```bash
chaintools sql --store store "SELECT species, sum(r_end - r_start) AS aligned_bases
                              FROM blocks WHERE r_name = 'chr21' GROUP BY species ORDER BY aligned_bases DESC"
```
```text
species  aligned_bases
mm39     9920150
galGal6  1786563
```

**Which blocks lie at a place?** `blocks_at(name, start, end)` finds them without reading the rest:

```bash
chaintools sql --store store "SELECT species, r_start, r_end, q_name, q_strand, q_start, q_end
                              FROM blocks_at('chr17', 7673534, 7673608) WHERE species = 'mm39'"
```
```text
species  r_start  r_end    q_name  q_strand  q_start   q_end
mm39     7673519  7673630  chr11   -         69480592  69480703
```

The output has tabs between the columns; `-o result.tsv.gz` writes it to a file. The [guide to `sql`](https://github.com/alejandrogzi/chaintools/blob/master/assets/tools/sql.md) shows how a chain becomes rows, with more questions to copy.

`sql` is an extra feature, because it builds [DuckDB](https://duckdb.org) into the program: see the installation above. All else here works with the usual build.

### 4. Get the alignments with their bases

A chain has no bases. With both genomes, `convert` writes the alignments of a place as PAF or MAF:

```bash
chaintools convert --to paf --species mm39 --chain store --region chr17:7,673,535-7,673,608 \
  --reference hg38.2bit --query mm39.2bit
```
```text
chr11  121973369  69480614  69480688  -  chr17  83257441  7673534  7673608  61  74  255  AS:i:4772  cg:Z:2=2X11=1X8=1X8=1X6=1X2=1X9=1X3=1X3=2X1=1X7=1X1=  ci:i:52
```

`--to maf --kent-compat` writes MAF as `netToAxt | axtSort | axtToMaf` do, the input of `multiz` and `roast`. For that the store also takes the parts of the chains that a net uses, as a second table of a species, which `--layer net` asks in `query`, `depth`, `sql` and `convert`: see [the net layer](https://github.com/alejandrogzi/chaintools/blob/master/assets/tools/convert.md#the-net-layer).

## Chains by way of a third genome

With the chains from A to B and from B to C, `compose` makes those from A to C, without another alignment:

```bash
chaintools compose mm10.mm39.chain mm39.hg38.chain -o mm10.hg38.chain
```

See [its page](https://github.com/alejandrogzi/chaintools/blob/master/assets/tools/compose.md) for the rules, and for `--score`.

## Benchmarks

<div align="center">

| Command | Mean [s] | Min [s] | Max [s] | Relative |
|:---|---:|---:|---:|---:|
| `chaintools filter` | 7.205 ± 0.102 | 7.087 | 7.266 | 1.00 |
| `UCSC chainFilter` | 11.778 ± 0.043 | 11.729 | 11.812 | 1.63 ± 0.02 |
||
| `chaintools sort` | 12.434 ± 0.165 | 12.298 | 12.617 | 1.00 |
| `UCSC chainSort` | 18.279 ± 0.025 | 18.254 | 18.303 | 1.47 ± 0.02 |
||
| `chaintools merge` | 11.995 ± 0.045 | 11.943 | 12.024 | 1.00 |
| `UCSC chainMergeSort` | 17.616 ± 0.071 | 17.557 | 17.696 | 1.47 ± 0.01 |
||
| `chaintools swap` | 8.371 ± 0.163 | 8.183 | 8.475 | 1.00 |
| `UCSC chainSwap` | 14.152 ± 0.119 | 14.021 | 14.254 | 1.69 ± 0.04 |
||
| `chaintools liftover` | 4.380 ± 0.009 | 4.372 | 4.390 | 1.00 |
| `UCSC liftOver` | 16.540 ± 0.121 | 16.424 | 16.666 | 3.78 ± 0.03 |

</div>

*ran using hyperfine 1.18.0 on an AMD Ryzen 7 5700X with 128 GB of RAM and 16 cores with a 262 MB chain.gz file as input

**`swap` and `liftover` were measured on the same machine with the same methodology, on their own inputs: `swap` on a 344 MB chain.gz (hg38 vs HLrhiRex1, 3,049,608 chains) and `liftover` on a 6.5 MB `.over.chain.gz` (16,278 chains) lifting 244,296 BED3 intervals sampled from its aligned blocks. Both commands produced byte-identical output to their UCSC counterpart on every input tested. `bed`, `split` and `convert` have no equivalent UCSC tool to compare against, and `score`/`antirepeat`/`convert` require genome sequence, so they are not listed.
