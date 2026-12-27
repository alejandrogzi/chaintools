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


## Overview

'chaintools' is a high-performance library designed for parsing chain files, which describe pairwise alignments between sequences commonly used in genomics. The library provides zero-copy parsing to minimize memory allocations and maximize performance when working with large alignment datasets.

## Installation

Add this to your `Cargo.toml`:

```toml
[dependencies]
chaintools = { version = "0.0.15", features = ["mmap", "gzip", "zstd", "parallel"] }
```

### Features

- **Zero-copy parsing**: All string data is referenced without allocation for maximum performance
- **Memory mapping**: Optional `mmap` support for efficient handling of large files  
- **Parallel processing**: Multi-threaded parsing with the `rayon` feature
- **Streaming**: Low-memory streaming parser suitable for stdin and pipes
- **Indexing**: Random access to individual chains with the `index` feature
- **Compression**: BGZF and gzip with the `gzip` feature, zstd with the `zstd` feature, both on several threads; each builds a C library (libdeflate, zstd) and needs a C compiler
- **Feature-gated dependencies**: Minimal footprint by enabling only needed features

## Usage

### Annotation Coverage

Measure the fraction of unique annotation feature bases covered by aligned
chain blocks:

```bash
chaintools coverage \
  --chains hg38ToMm39.over.chain.gz \
  --side reference \
  --intervals gencode.v50.annotation.gtf.gz \
  --feature cds \
  > coverage.tsv
```

Available features are `cds`, `exon`, `intron`, and `utr`. Use the global
`--threads` option to control parallel work. See the
[coverage tool guide](../tools/coverage.md) for input semantics and output.

### Chains of Many Species

A store holds the chains of many species against one reference as tables, in which
a region is found without reading the rest:

```bash
chaintools convert --to table --species mm39 -c hg38.mm39.all.chain.gz -o store
chaintools convert --to table --species galGal6 -c hg38.galGal6.all.chain.gz -o store

chaintools query --store store --region chr17:7,673,535-7,673,608
chaintools query --store store --bed exons.bed --format matrix -o exons.tsv.gz
chaintools depth --store store --window 100 -o depth.bedGraph.gz

chaintools convert --to chain --species mm39 -c store -o mm39.chain.gz
```

The last command gives the chain file back. See the guides to
[tables](../tools/convert.md#table), [query](../tools/query.md),
[depth](../tools/depth.md) and [sql](../tools/sql.md).

In the library, with the feature `table`:

```rust,no_run
use chaintools::table::{Place, Places, Store};

let store = Store::open("store".as_ref(), None)?;
let exon = Place { name: b"chr17".to_vec(), start: 7_673_534, end: 7_673_608 };
for (species, table) in &store.species {
    let found = table.hits(&Places::new([&exon]), false)?;
    if let Some(best) = found.hits.first() {
        println!("{species}: {} bases, chain {}", best.aligned, best.id);
    }
}
# Ok::<(), Box<dyn std::error::Error>>(())
```

With a net, the parts of the chains that it uses can be a second table, the
[net layer](../tools/convert.md#the-net-layer), which `--layer net` asks instead of
all chains. From it the alignments come one after the other, sorted and with their
bases, without files in between (features `table` and `sequence`):

```rust,no_run
use chaintools::seq::align::{Genomes, KENT_MAX_GAP};
use chaintools::seq::genome::Genome;
use chaintools::table::{NetLayerReader, Place};

let net = NetLayerReader::of_species("store".as_ref(), "mm39")?;
let (reference, query) = (Genome::open("hg38.2bit")?, Genome::open("mm39.2bit")?);
let genomes = Genomes { reference: &reference, query: &query };
let place = Place { name: b"chr17".to_vec(), start: 7_668_420, end: 7_687_490 };
for segment in net.segments(vec![place], genomes, Some(KENT_MAX_GAP)) {
    let segment = segment?;
    // The two rows are of the same length, with `-` in gaps.
    println!("{} {}", segment.reference.start, segment.reference_row.len());
}
# Ok::<(), Box<dyn std::error::Error>>(())
```

For millions of alignments, `with_scoring(false)` leaves out their scores and
`next_into` fills one `SegmentBuf` again and again instead of making new buffers.
`TableReader` does the same for all chains, `NetLayerReader::pieces` gives the parts
of chains with what the net says of them, and `table::Writer::new(Layer::Net)` makes
such a table in a program.

For programs that go over all bases of the reference in many species,
`table::Projector` gives the net layers of the species as one matrix, a row for each
species in the order asked for and a column for each base, in a buffer that is used
again:

```rust,no_run
use chaintools::seq::genome::Genome;
use chaintools::table::{Layer, Layout, Place, ProjectedWindow, Projector, Store};

let names = ["panTro6", "mm39", "canFam6"].map(str::to_owned);
let store = Store::open_layer("store".as_ref(), Layer::Net, Some(&names))?;
let open = |name: &String| Genome::open(format!("{name}.2bit"));
let genomes = names.iter().map(open).collect::<Result<Vec<_>, _>>()?;
let tables = store.species.iter().map(|(_, table)| table);
let projector = Projector::new(tables.zip(&genomes))?;

// `Layout::Rows` has the bases of a species next to each other instead.
let mut window = ProjectedWindow::new(Layout::Columns);
for start in (0..64_000_000).step_by(1 << 17) {
    let place = Place { name: b"chr20".to_vec(), start, end: start + (1 << 17) };
    projector.project_window(&place, &mut window)?;
    for of_all_species in window.bytes.chunks_exact(window.rows) {
        // ...
    }
}
# Ok::<(), Box<dyn std::error::Error>>(())
```

| byte | what the species has at this base of the reference |
|:---|:---|
| `A` `C` `G` `T` `N`, `a` `c` `g` `t` `n` | an aligned base, on the strand of the alignment; soft-masked bases are in lower case |
| `-` (`DELETION`) | nothing: the base is in a gap of the net's fill in which the query has no bases |
| `=` (`UNALIGNED`) | not known: the query has other bases in this gap, which are not aligned |
| `.` (`ABSENT`) | no fill of the net is there |

A base in the gap of a fill has the state of the innermost fill that spans it, also
where the gap holds other fills beside the base. Two things the net layer cannot tell.
If a chain has a block of 0 bases next to a gap that holds other fills, the gaps at both
sides of the block are taken as one. And if the chain of a fill is missing in the layer,
the rest of the gap that the fill lay in can be `.`. Bases of the query that the
reference does not have are not in the matrix; `NetLayerReader` gives them.

### Compressed Files

Every command that writes text compresses it as the name of the output says:

| output name | format |
|:---|:---|
| `.gz`, `.bgz` | BGZF, which every gzip reader understands, and `bgzip` and `tabix` too |
| `.zst` | zstd with a seek table: faster to write and to read |
| anything else, standard output | plain text |

```bash
chaintools sort --chain in.chain.gz --out-chain sorted.chain.zst
chaintools filter --chain in.chain --min-score 5000 --compress gzip > out.chain.gz
```

- `--compress none|gzip|zstd` overrides the name; standard output and `split`
  need it to compress at all. `--gzip` is short for `--compress gzip`.
- `--compress-level <N>`: 1 to 12 for gzip (default 6), 1 to 19 for zstd
  (default 1).
- `--threads <N>` sets how many threads work on the chains and how many
  compress. The output does not depend on it.
- Inputs are recognised by their first bytes, not by their names, also on
  standard input. A damaged or cut-off file is an error, also a zstd file that
  is cut off between two frames, if its first frames say that a seek table has
  to come.
- If a command fails, the compressed output holds the text written so far and is
  then cut off, so that `gzip -t` and `zstd -t` refuse it.

The library offers the same: every reader opens compressed files, and
`chaintools::io::pack` has the writer.

```rust
use chaintools::io::pack::{Format, Packer};
use std::io::Write;

let format = Format::of_name("out.chain.zst".as_ref());
let mut out = Packer::new(std::fs::File::create("out.chain.zst")?, format, 1, 8)?;
out.write_all(b"chain 1 chr1 10 + 0 5 chr2 10 + 0 5 1\n5\n\n")?;
out.finish()?; // without this the file has no end, and reading it is an error
# Ok::<(), Box<dyn std::error::Error>>(())
```

### Basic File Reading

```rust
use chaintools::Reader;

// Load a chain file (automatically uses mmap when available)
let reader = Reader::<chaintools::Chain>::from_path("example.chain")?;

// Iterate over all chains
for chain in reader.chains() {
    println!("Chain {}: score={}", chain.id, chain.score);
    println!("  Reference: {}:{}-{} ({})", 
             chain.reference_name.as_str().unwrap_or("invalid"),
             chain.reference_start, chain.reference_end,
             if chain.reference_strand == chaintools::Strand::Plus { "+" } else { "-" });
    println!("  Query: {}:{}-{} ({})", 
             chain.query_name.as_str().unwrap_or("invalid"),
             chain.query_start, chain.query_end,
             if chain.query_strand == chaintools::Strand::Plus { "+" } else { "-" });
    println!("  Blocks: {}", chain.blocks.as_slice().len());
}

println!("Total chains: {}", reader.len());
# Ok::<(), Box<dyn std::error::Error>>(())
```

### Streaming Large Files

```rust
use chaintools::stream::StreamingReader;

// Stream from a file (low memory usage)
let mut reader = StreamingReader::from_path("large.chain")?;

while let Some(chain) = reader.next_chain()? {
    println!("Processing chain with score: {}", chain.score);
    // Process chain without loading entire file into memory
}
# Ok::<(), Box<dyn std::error::Error>>(())
```

### Parallel Processing

```rust
use chaintools::Reader;

// Parse large files faster using multiple threads
let reader = Reader::<chaintools::Chain>::from_path_parallel("huge.chain")?;

println!("Parsed {} chains in parallel", reader.len());
# Ok::<(), Box<dyn std::error::Error>>(())
```

### Random Access with Indexing

```rust
use chaintools::ChainIndex;

// Build an index for fast random access
let index = ChainIndex::from_path("example.chain")?;

// Access specific chains without parsing the entire file
if let Some(chain_bytes) = index.chain_bytes(0) {
    println!("First chain is {} bytes", chain_bytes.len());
}

println!("Index contains {} chains", index.len());
# Ok::<(), Box<dyn std::error::Error>>(())
```

## Format

Chain files use the following format:

```
chain score rName rSize rStrand rStart rEnd qName qSize qStrand qStart qEnd id
size
[dr dq]
size
[dr dq]
...
(blank line)
```

Where:
- `score`: Alignment score (signed 64-bit integer)
- `rName`, `qName`: Reference and query sequence names
- `rSize`, `qSize`: Reference and query sequence lengths
- `rStrand`, `qStrand`: Strand orientation (+ or -)
- `rStart`, `rEnd`, `qStart`, `qEnd`: Alignment coordinates
- `id`: Chain identifier
- `size`: Length of aligned region in bases
- `dr`, `dq`: Optional gap sizes on the reference and query sequences

These names are those of chaintools. The files are the same as UCSC's, whose
description says target for the reference: `tName`, `tStart`, `dt`.

In the Rust API, block gap fields are exposed as `gap_reference` and
`gap_query`.

In the Rust API, the `t*` header fields are exposed as `reference_*` and the
`q*` fields are exposed as `query_*`.

### Example Chain Record

```
chain 4900 chrY 58368225 + 25985403 25985638 chr5 151006098 - 43257292 43257528 1
9 1 0
10 0 5
61 4 0
16 0 4
42 3 0
16 0 8
14 1 0
3 7 0
48

```

## Data Structures

### Chain

The main data structure representing a parsed chain alignment:

```rust
use chaintools::{Chain, Strand, ByteSlice};

// Chain contains zero-copy references to sequence names
let chain = Chain {
    score: 100,
    reference_name: ByteSlice::from(b"chr1"),  // Zero-copy reference
    reference_size: 1000,
    reference_strand: Strand::Plus,
    reference_start: 0,
    reference_end: 100,
    query_name: ByteSlice::from(b"chr2"),  // Zero-copy reference
    query_size: 1000,
    query_strand: Strand::Plus,
    query_start: 0,
    query_end: 100,
    id: 1,
    blocks: BlockSlice::empty(),
};
```

### Block

Represents an aligned region with optional gaps:

```rust
use chaintools::Block;

let block = Block {
    size: 100,          // 100 bases aligned
    gap_reference: 50,  // 50 bases gap on the reference
    gap_query: 30,      // 30 bases gap on the query
};
```

## Performance Considerations

- **Memory mapping** (`mmap` feature) provides the best performance for large files
- **Parallel parsing** (`parallel` feature) speeds up processing of files with many chains
- **Streaming** mode uses minimal memory but is slower than batch parsing
- **Zero-copy** design minimizes allocations and improves cache efficiency

## API Reference

### Reader

Main interface for parsing complete chain files:

- `Reader::from_path(path)` - Load from file path
- `Reader::from_mmap(path)` - Load with memory mapping
- `Reader::from_path_parallel(path)` - Load with parallel parsing
- `Reader::from_owned_bytes(data)` - Parse from in-memory data
- `reader.chains()` - Iterator over all chains
- `reader.len()` - Number of chains
- `reader.is_empty()` - Check if empty

### StreamingReader

Low-memory streaming interface:

- `StreamingReader::from_path(path)` - Create from file
- `StreamingReader::new(reader)` - Create from any BufRead
- `reader.next_chain()` - Get next chain (returns None at EOF)

### ChainIndex

Random access indexing:

- `ChainIndex::from_path(path)` - Build index from file
- `index.len()` - Number of chains
- `index.spans()` - Get all chain spans
- `index.chain_bytes(idx)` - Get raw bytes of specific chain

## License

This project is licensed under the Apache License, Version 2.0.

## Contributing

Contributions are welcome! Please ensure all tests pass and follow the existing code style.

Run tests with:

```bash
cargo test
```

Run tests with all features:

```bash
cargo test --features cli,gzip,zstd,bam,table,index,write
```
