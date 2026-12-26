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
| `--layer <LAYER>` | `chains` (default): all chains of a species. `net`: the [parts that a net uses](convert.md#the-net-layer) |
| `-r, --region <REGION>` | Only what touches this sequence or region, as in [query](query.md). Can be given several times |
| `-b, --bed <PATH>` | Only what touches a place of a BED file |
| `--reference-sizes <PATH>` | The sequences of the reference: its 2bit or FASTA file, `hg38.chrom.sizes`, or a `.fai` file. A wrong name is then an error, see [query](query.md#sequences-without-chains) |
| `--strict-regions` | Fail if no chain is on the sequence of a place |
| `--memory <SIZE>` | Memory that DuckDB may use, like `8GB`. What does not fit goes to the folder for temporary files, which `TMPDIR` can name |
| `--no-verify` | Do not compare the checksums of the tables first |
| `-o, --output <PATH>` | Text with tabs, compressed if the name ends in `.gz`, `.bgz` or `.zst` |

The result of the last statement is written, with the names of the columns in the first line and `.` for NULL. `COPY (...) TO 'result.parquet'` writes other formats.

## How the tables look

Take a file with two small chains, `small.chain`:

```text
chain 900 chr1 1000 + 100 220 chrA 800 + 50 165 1
50	10	5
60

chain 400 chr1 1000 + 300 340 chrB 500 - 20 60 2
40

```

The first has two blocks, of 50 and 60 bases, with a gap of 10 bases in the reference and 5 in the query between them. The second is one block, on the minus strand of the query:

```text
reference chr1   100         150    160           220          300       340
                  |== 50 ====|       |=== 60 =====|             |== 40 ==|
query chrA +     50          100    105           165   chrB -  440       480
                  \_______________ chain 0 _______/              \ chain 1 /
```

```bash
chaintools convert --to table --species demo -c small.chain -o small
```

Three views show it. **`chains`** has a row for each chain, which is its header:

```bash
chaintools sql --store small "SELECT * FROM chains"
```
```text
species  chain  id  score  r_name  r_size  r_strand  r_start  r_end  q_name  q_size  q_strand  q_start  q_end
demo     0      1   900    chr1    1000    +         100      220    chrA    800     +         50       165
demo     1      2   400    chr1    1000    +         300      340    chrB    500     -         440      480
```

**`blocks`** has a row for each aligned block, with its positions on both sides already worked out:

```bash
chaintools sql --store small "SELECT * FROM blocks"
```
```text
species  chain  id  score  r_name  tile  r_start  r_end  q_name  q_strand  q_start  q_end
demo     0      1   900    chr1    0     100      150    chrA    +         50       100
demo     0      1   900    chr1    0     160      220    chrA    +         105      165
demo     1      2   400    chr1    0     300      340    chrB    -         440      480
```

**`tiles`** is the [table](convert.md#table) as it is stored, where a row holds many blocks in lists. It is seldom needed:

```bash
chaintools sql --store small "SELECT chain, r_name, tile, r_start, q_start, aligned, size, dr, dq FROM tiles"
```
```text
chain  r_name  tile  r_start  q_start  aligned  size      dr       dq
0      chr1    0     100      50       110      [50, 60]  [10, 0]  [5, 0]
1      chr1    0     300      20       40       [40]      [0]      [0]
```

| Column | Meaning |
|:---|:---|
| `species` | The name given with `--species` |
| `chain` | Number of the chain in its file, from 0. No two chains of a species have the same |
| `id`, `score` | As in the chain file. `id` need not be unique there |
| `r_name`, `r_size`, `r_strand`, `r_start`, `r_end` | The side of the reference |
| `q_name`, `q_size`, `q_strand`, `q_start`, `q_end` | The side of the query |
| `tile` | Part of the reference: position / 131072. Only `blocks` and `tiles` have it |

Three things to know:

- **Positions count from 0 and exclude the end**, as in BED. `r_end - r_start` is a length.
- **Positions of the query are on its plus strand**, whatever `q_strand` says. The chain file counts them from the other end for `-`: 20 to 60 of 500 there is 440 to 480 here. Only `tiles` keeps them as in the file.
- **A block that crosses a multiple of 131,072** on the reference is two rows of `blocks`. Sums of bases are right, counts of blocks a little too high. Blocks of 0 bases are left out.

## Places and the net layer

With `--region` or `--bed` the views have only the chains and blocks that touch a place, whole, and the table `places` has these places: `r_name`, `r_start`, `r_end`, `name`.

With `--layer net` the views show the [parts of chains that a net uses](convert.md#the-net-layer) instead of all chains, so a "chain" is such a part. `chains` and `blocks` have five columns more:

| Column | Meaning |
|:---|:---|
| `net_level` | 1 at the top of the net, 2 in a gap of that, and so on |
| `syn_class`, `net_type` | Type of the fill in the net, as a number and as a word: `top`, `syn`, `inv`, `nonSyn` |
| `is_rbest` | Whether all blocks of the part lie in the ranges of fills of the same chain in the reciprocal best net; NULL if that is not known. This is [almost, not exactly](convert.md#the-net-layer), what the reciprocal best chains hold |
| `fill_score` | Score of the whole fill |

DuckDB does not know the checksums of a table, so `sql` reads all tables that it asks once and compares them first. A damaged table is an error. For many questions to large tables on a slow disk, `--no-verify` leaves this out.

The answer is that of the tables as they were when `sql` opened them, also if `chaintools convert` or another program puts a new table in the place of one meanwhile. On Linux DuckDB reads the very files that were compared. Elsewhere it can only open them by their names: then `sql` looks after the question whether the files are still the same, asks again if not, and gives up with an error after five times. A table that is written over in place while it is asked is an error. Look at the exit code: compressed output is then cut off, but plain text can look whole.

## First steps

| To | Ask |
|:---|:---|
| see some rows | `SELECT * FROM chains LIMIT 5` |
| see the columns and their types | `DESCRIBE blocks` |
| list the species | `SELECT DISTINCT species FROM chains ORDER BY species` |
| get the best chains | `SELECT * FROM chains ORDER BY score DESC LIMIT 10` |
| keep one sequence | `SELECT * FROM chains WHERE r_name = 'chr21'` |
| keep long chains | `SELECT * FROM chains WHERE r_end - r_start > 1000000` |
| count for each species | `SELECT species, count(*) FROM chains GROUP BY species` |
| get the blocks of a place | `SELECT * FROM blocks_at('chr17', 7673534, 7673608)` |
| write another format | `COPY (SELECT * FROM chains WHERE score > 1000000) TO 'best.parquet'` |

In SQL text stands in single quotes (`'chr21'`), and `--` begins a comment. A long question is easier to keep in a file: `chaintools sql --store store < question.sql`.

## Examples

The store of these examples has three species against human. It is made of files of UCSC:

```bash
for s in Mm39:mm39 CanFam6:canFam6 GalGal6:galGal6; do
  curl -O https://hgdownload.soe.ucsc.edu/goldenPath/hg38/liftOver/hg38To${s%:*}.over.chain.gz
  chaintools convert --to table --species ${s#*:} -c hg38To${s%:*}.over.chain.gz -o store
done
```

**The bases of chr21 that each species aligns**, with chains of a score over a million only:

```sql
SELECT species, sum(r_end - r_start) AS bases
FROM blocks
WHERE r_name = 'chr21' AND score > 1000000
GROUP BY species ORDER BY bases DESC;
```
```text
species  bases
canFam6  17137277
mm39     8794531
galGal6  796322
```

**Where exon 9 of TP53 is in every genome.** `blocks_at` gives the blocks that touch the place, as a whole; `least` and `greatest` cut them to it, so that `aligned` counts the bases of the exon alone:

```sql
SELECT species, q_name, q_strand, min(q_start) AS q_start, max(q_end) AS q_end,
       sum(least(r_end, 7673608) - greatest(r_start, 7673534)) AS aligned
FROM blocks_at('chr17', 7673534, 7673608)
GROUP BY species, chain, q_name, q_strand ORDER BY species;
```
```text
species  q_name  q_strand  q_start   q_end     aligned
canFam6  chr5    +         32701538  32701651  74
galGal6  chr21   +         952455    952607    74
mm39     chr11   -         69480592  69480703  74
```

**The sequences of mouse that chr21 has its counterparts on:**

```sql
SELECT q_name, count(*) AS chains, max(score) AS best
FROM chains
WHERE species = 'mm39' AND r_name = 'chr21'
GROUP BY q_name ORDER BY best DESC LIMIT 4;
```
```text
q_name  chains  best
chr16   205     153607710
chr10   78      7418133
chr17   44      3836090
chr8    42      1996178
```

**The types of the net of mouse.** This needs the [net layer](convert.md#the-net-layer) of mouse in the store:

```bash
chaintools sql --store store --layer net "SELECT net_type, count(*) AS parts, sum(aligned) AS bases
  FROM (SELECT chain, net_type, sum(r_end - r_start) AS aligned FROM blocks WHERE species = 'mm39' GROUP BY ALL)
  GROUP BY net_type ORDER BY bases DESC"
```
```text
net_type  parts  bases
top       56514  880326381
inv       12332  38423115
nonSyn    46023  35524965
syn       12865  7298940
```

**The blocks of mouse at the places of a BED file**, with `--bed`:

```bash
printf 'chr17\t7673534\t7673608\tTP53_exon9\n' > exon.bed
chaintools sql --store store --species mm39 --bed exon.bed "SELECT r_name, r_start, r_end, q_name, q_start, q_end FROM blocks"
```
```text
r_name  r_start  r_end    q_name  q_start   q_end
chr17   7673519  7673630  chr11   69480592  69480703
```

**The largest gaps in the best chain of mouse on chr21**, where human has sequence that this chain does not align. `lag` is the block before:

```sql
SELECT gap_start, gap_end, gap_end - gap_start AS bases
FROM (SELECT lag(r_end) OVER (ORDER BY r_start) AS gap_start, r_start AS gap_end
      FROM blocks
      WHERE species = 'mm39' AND r_name = 'chr21'
        AND chain = (SELECT chain FROM chains WHERE species = 'mm39' AND r_name = 'chr21'
                     ORDER BY score DESC LIMIT 1))
WHERE gap_start IS NOT NULL
ORDER BY bases DESC LIMIT 3;
```
```text
gap_start  gap_end   bases
41283774   41432428  148654
28833632   28927903  94271
24304084   24394149  90065
```

**The places of a BED file.** DuckDB reads text files too. The condition on `tile` lets it skip what is elsewhere:

```bash
printf 'chr17\t7673534\t7673608\tTP53_exon9\nchr17\t7674180\t7674290\tTP53_exon7\n' > places.bed
```
```sql
SELECT p.name, b.species,
       sum(least(b.r_end, p.stop) - greatest(b.r_start, p.start)) AS aligned
FROM read_csv('places.bed', names = ['chrom', 'start', 'stop', 'name']) p
JOIN blocks b ON b.r_name = p.chrom
             AND b.tile BETWEEN p.start // 131072 AND p.stop // 131072
             AND b.r_start < p.stop AND b.r_end > p.start
GROUP BY p.name, b.species ORDER BY p.name, b.species;
```
```text
name        species  aligned
TP53_exon7  canFam6  100
TP53_exon7  galGal6  102
TP53_exon7  mm39     110
TP53_exon9  canFam6  74
TP53_exon9  galGal6  74
TP53_exon9  mm39     74
```

For many places [`chaintools query --bed`](query.md) is faster, and it also tells a gap from a missing chain.

**How many species have anything in each kb of chr21**, as a bedGraph of 1000 bases:

```sql
SELECT 'chr21' AS name, kb * 1000 AS start, (kb + 1) * 1000 AS stop, count(DISTINCT species) AS species
FROM (SELECT species, unnest(range(r_start // 1000, (r_end - 1) // 1000 + 1)) AS kb
      FROM blocks WHERE r_name = 'chr21')
GROUP BY kb ORDER BY kb LIMIT 3;
```
```text
name   start    stop     species
chr21  5011000  5012000  3
chr21  5012000  5013000  3
chr21  5013000  5014000  2
```

## Faster questions

- A condition on `r_name`, or on `tile`, skips the other parts of the files. For one place use `blocks_at`.
- `chains` is quick, because it reads only the headers. Ask `blocks` only for what needs the blocks.
- `--species mm39,rn7` opens only those tables.
- If memory is short, `--memory 8GB` sets a limit, and the rest goes to temporary files.

## Other programs

The tables are usual Parquet files, so `duckdb`, Polars, pandas or Spark open them too. They see the columns of `tiles`; the header of a chain is on each of its rows. In Python with Polars, the chains of each species:

```python
import polars as pl

tiles = pl.scan_parquet("store/*/chains.parquet", hive_partitioning=True)
print(tiles.group_by("sp").agg(pl.col("chain").n_unique(), pl.col("score").max()).sort("sp").collect())
```

The files hold the size of each block and the gap behind it, and a position is the sum of all before it. In SQL alone that is a window function over all blocks, which DuckDB holds in memory as a whole: for whole genomes ask one sequence after the other, or use `blocks` here, which adds up one row at a time.
