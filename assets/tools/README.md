<p align="center">
  <p align="center">
    <img width=200 align="center" src="../logo.png" >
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
        <span>the tools of chaintools, one page for each</span>
        <br>
        <br>
        <a href="https://docs.rs/chaintools/0.0.15/chaintools/">docs</a> .
        <a href="https://github.com/alejandrogzi/chaintools/tree/master/assets/usage/usage.md">usage</a> .
        <a href="https://github.com/alejandrogzi/chaintools#readme">home</a> .
        <a href="https://genome.ucsc.edu/goldenpath/help/chain.html">chains</a> 
    </samp>
  </p>

</p>


# Tools

`chaintools <COMMAND> --help` prints the options of a command. The pages here say more about what each one does.

### Select and order chains

| Command | What it does | Like UCSC's |
|:---|:---|:---|
| [`filter`](filter.md) | Keeps chains by score, name, place, strand, span or gaps | `chainFilter` |
| [`antirepeat`](anti-repeat.md) | Drops chains made mostly of repeats or degenerate DNA | `chainAntiRepeat` |
| [`sort`](sort.md) | Sorts chains by score, reference or query | `chainSort` |
| [`merge`](merge.md) | Puts chain files together, sorted if asked | `chainMergeSort` |
| [`split`](split.md) | Divides a chain file into several | |

### Change chains

| Command | What it does | Like UCSC's |
|:---|:---|:---|
| [`swap`](swap.md) | Exchanges reference and query | `chainSwap` |
| [`compose`](compose.md) | Makes chains from A to C out of those from A to B and from B to C | |
| [`score`](score.md) | Computes the scores again from the sequences | `chainScore` |

### Convert

| Command | What it does | Like UCSC's |
|:---|:---|:---|
| [`convert`](convert.md) | Writes chains as PAF, MAF, VCF, BAM or a table, and tables as chains | |
| [`bed`](bed.md) | Writes a line of BED for each chain | |
| [`liftover`](liftover.md) | Takes places in BED from the reference to the query | `liftOver` |

### Measure

| Command | What it does |
|:---|:---|
| [`stats`](stats.md) | Sums up alignment, gaps and continuity |
| [`coverage`](coverage.md) | Tells how much of each feature of an annotation is aligned |
| [`compare`](compare.md) | Compares two sets of chains, base by base |

### Ask tables of chains

Start with [chains as a table](tables.md), which leads from a chain file to the first answers.

| Command | What it does |
|:---|:---|
| [`query`](query.md) | Finds places in the chains of one or many species |
| [`depth`](depth.md) | Counts the species aligned to each base of the reference |
| [`sql`](sql.md) | Answers questions in SQL; an extra feature |

The [usage guide](../usage/usage.md) has examples for several commands together, [compressed files](../usage/usage.md#compressed-files), and the library.
