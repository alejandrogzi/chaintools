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


# Chains as a table

A chain file has to be read from its start to find anything in it. `chaintools` also writes chains as [Parquet](https://parquet.apache.org) tables. There it finds any place in milliseconds, in many species at once, and answers questions in SQL.

This page shows the way from a chain file to answers. Each command has a page with all its options: [`convert`](convert.md#table), [`query`](query.md), [`depth`](depth.md) and [`sql`](sql.md).

## 1. Make the tables

One folder holds a table for each species, all against the same reference. Here human (hg38) against mouse and chicken, with files of UCSC:

```bash
curl -O https://hgdownload.soe.ucsc.edu/goldenPath/hg38/liftOver/hg38ToMm39.over.chain.gz
curl -O https://hgdownload.soe.ucsc.edu/goldenPath/hg38/liftOver/hg38ToGalGal6.over.chain.gz

chaintools convert --to table --species mm39 -c hg38ToMm39.over.chain.gz -o store
chaintools convert --to table --species galGal6 -c hg38ToGalGal6.over.chain.gz -o store
```

Nothing is lost: `chaintools convert --to chain --species mm39 --chain store` gives the chain file back.

## 2. Look up a place, without SQL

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

## 3. Ask in SQL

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

The output has tabs between the columns; `-o result.tsv.gz` writes it to a file. The [guide to `sql`](sql.md) shows how a chain becomes rows, with more questions to copy.

`sql` is an extra feature, because it builds [DuckDB](https://duckdb.org) into the program: see [how to install it](../../README.md#binary). All else here works with the usual build.

## 4. Get the alignments with their bases

A chain has no bases. With both genomes, `convert` writes the alignments of a place as PAF or MAF:

```bash
chaintools convert --to paf --species mm39 --chain store --region chr17:7,673,535-7,673,608 \
  --reference hg38.2bit --query mm39.2bit
```
```text
chr11  121973369  69480614  69480688  -  chr17  83257441  7673534  7673608  61  74  255  AS:i:4772  cg:Z:2=2X11=1X8=1X8=1X6=1X2=1X9=1X3=1X3=2X1=1X7=1X1=  ci:i:52
```

`--to maf --kent-compat` writes MAF as `netToAxt | axtSort | axtToMaf` do, the input of `multiz` and `roast`. For that the store also takes the parts of the chains that a net uses, as a second table of a species, which `--layer net` asks in `query`, `depth`, `sql` and `convert`: see [the net layer](convert.md#the-net-layer).
