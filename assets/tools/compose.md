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


# chaintools compose

Makes chains by way of a third genome: from A to C, out of those from A to B and from B to C, without another alignment. For example, mm10 to hg38 by way of mm39:

```bash
chaintools compose mm10.mm39.chain mm39.hg38.chain -o mm10.hg38.chain
```

## Usage

```bash
chaintools compose A.B.chain B.C.chain -o A.C.chain.gz
```

B has to be the query of the first file and the reference of the second. [`swap`](swap.md) turns chains around:

```bash
chaintools compose <(chaintools swap -c hg38.rn7.chain) hg38.mm39.chain -o rn7.mm39.chain
```

| option | |
|:---|:---|
| `-o`, `--out-chain` | The output, instead of standard output. Its name decides about compression, see [compressed files](../usage/usage.md#compressed-files) |
| `--score` | Calculates the scores from the sequences, as [`score`](#scores) does |
| `-r`, `--reference`; `-q`, `--query` | The genomes of A and C for `--score`, as 2bit or FASTA |

## What comes out

Two bases of A and C are aligned if there is a base of B that the first file aligns with the one and the second file with the other.

- **One chain for each two chains that meet.** Every chain of the first file gives one chain with each chain of the second that has an aligned base of B in common with it.
- **Chains that lie over each other on B all count.** Nothing is chosen, joined or left out: if three chains of the second file are on the same bases of B, the bases of A that are aligned there come in three chains. For one alignment for each base of A, make a net of the result, or give chains that were cut to a net.
- **Blocks** are what the blocks of the two chains have in common on B. Blocks that touch on both A and C become one: B has bases there that neither of the two has.
- **A gap on both sides stays one gap**, a line with both `dr` and `dq`, whatever gaps of the two chains it was made of. Blocks of 0 bases are not passed on.
- **Ends**: a chain begins and ends with an aligned base. What reaches beyond the other chain is cut.
- **Strands**: A is on `+`. C is on `-` if one of the two chains is, and on `+` if none or both are.
- **Order and ids**: the chains come in the order of the first file, and for each of its chains in that of the second. Their ids are 1, 2, 3 and so on. The output is the same for any number of threads.
- **Comments** (`#` lines) are not passed on. They tell of the old alignments.

## Scores

Without `--score` all scores are 0, which stands for "not known": the scores in the two files are those of other alignments. With `--score` they are calculated from the bases of A and C with the matrix and gap costs that `chaintools score` has by default. No chain is dropped for its score, and it can be below 0. For other matrices or gap costs, and to drop chains, use `score` on the output:

```bash
chaintools compose A.B.chain B.C.chain |
  chaintools score -r A.2bit -q C.2bit --linear-gap medium --min-score 3000 -o A.C.chain
```

## Memory

The first file is read in parts, the second is kept in memory: 12 bytes for each block and about 50 for each chain. So if the order of the output does not matter to you, let the larger file be the first: compose the swapped files the other way round, and swap the result. `--score` also loads the sequences of A and C that the chains are on, or all of A if the first file comes through a pipe.

## Errors

- A chain has its reference on `-`, its blocks do not fill its span, or it goes beyond the end of its sequence.
- A sequence of A, B or C has different sizes in the chains: they are of different assemblies.

If no sequence of B is in both files, the output is empty and a warning says so.

## In a program

```rust
use chaintools::{ChainError, StreamingReader, compose_chains};

let chains = |path| {
    let mut reader = StreamingReader::from_path(path)?;
    std::iter::from_fn(|| reader.next_chain().transpose()).collect::<Result<Vec<_>, ChainError>>()
};
let composed = compose_chains(chains("A.B.chain")?, chains("B.C.chain")?)?;
```

`Composer` keeps the second file, for chains of the first that come one by one.
