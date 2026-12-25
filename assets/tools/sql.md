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


# chaintools sql

Asks the tables of one or many species in SQL. [DuckDB](https://duckdb.org) is built into this command, so nothing else has to be installed.

It is not part of the usual build, because DuckDB needs a C++ compiler, builds for several minutes and makes the program ten times as large:

```bash
cargo install chaintools --features cli,gzip,zstd,bam,table,sql
```

## Usage

```bash
chaintools sql --store store "SELECT species, count(*) AS chains, max(score) FROM chains GROUP BY ALL"
chaintools sql --store store -o result.tsv.gz < question.sql
```

| Option | Meaning |
|:---|:---|
| `-s, --store <PATH>` | Folder with the tables, or a single `.parquet` file |
| `--species <A,B,...>` | Only these species. By default all in the store |
| `--memory <SIZE>` | Memory that DuckDB may use, like `8GB`. What does not fit goes to the folder for temporary files, which `TMPDIR` can name |
| `-o, --output <PATH>` | Text with tabs, compressed if the name ends in `.gz`, `.bgz` or `.zst` |

The result of the last statement is written, with the names of the columns in the first line and `.` for NULL. `COPY (...) TO 'result.parquet'` writes other formats.

## Views

| Name | A row is |
|:---|:---|
| `chains` | A chain: `species`, `chain` (its number in the file), `id`, `score`, `t_name`, `t_size`, `t_strand`, `t_start`, `t_end`, `q_name`, `q_size`, `q_strand`, `q_start`, `q_end` |
| `blocks` | An aligned block with its positions on both sides: `species`, `chain`, `id`, `score`, `t_name`, `tile`, `t_start`, `t_end`, `q_name`, `q_strand`, `q_start`, `q_end` |
| `blocks_at(name, start, end)` | Those blocks that overlap a place, found without reading the rest |
| `tiles` | The [table](convert.md#table) itself |

Positions count from 0 and exclude the end, and those of the query are on its plus strand, also in `chains`. `id` need not be unique in a file, `chain` is. A block that crosses a multiple of 131,072 on the reference is two rows of `blocks`; blocks of 0 bases are left out.

A condition on `t_name`, or on `tile` (position / 131072), skips the other parts of the files.

## Examples

```sql
-- The bases of each species that chains with a score over a million align
SELECT species, sum(t_end - t_start) AS bases FROM blocks WHERE score > 1000000 GROUP BY species;

-- Where an exon of human is in every genome
SELECT species, q_name, min(q_start), max(q_end), q_strand, score
FROM blocks_at('chr17', 7673534, 7673608) GROUP BY ALL ORDER BY species, score DESC;

-- How many species have anything in each kb of chr21
SELECT kb, count(DISTINCT species) AS species
FROM (SELECT species, unnest(range(t_start // 1000, (t_end - 1) // 1000 + 1)) AS kb
      FROM blocks WHERE t_name = 'chr21')
GROUP BY kb ORDER BY kb;
```

## Other programs

The tables are usual Parquet files, so `duckdb`, Polars, pandas or Spark open them too. The files hold the size of each block and the gap behind it, and a position is the sum of all before it. In SQL alone that is a window function over all blocks, which DuckDB holds in memory as a whole: for whole genomes ask one sequence after the other, or use `blocks` here, which adds up one row at a time.
