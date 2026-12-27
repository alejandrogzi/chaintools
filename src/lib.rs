// Copyright (c) 2026 Alejandro Gonzales-Irribarren <alejandrxgzi@gmail.com>
// Distributed under the terms of the Apache License, Version 2.0.

//! # chaintools
//!
//! A high-performance library for parsing chain files, which describe pairwise alignments
//! between sequences commonly used in genomics. The library provides zero-copy parsing
//! to minimize memory allocations and maximize performance when working with large
//! alignment datasets.
//!
//! ## Features
//!
//! - **Zero-copy parsing**: All string data is referenced without allocation for maximum performance
//! - **Memory mapping**: Optional `mmap` support for efficient handling of large files  
//! - **Parallel processing**: Multi-threaded parsing with the `rayon` feature
//! - **Streaming**: Low-memory streaming parser suitable for stdin and pipes
//! - **Indexing**: Random access to individual chains with the `index` feature
//! - **Compression**: BGZF and gzip with the `gzip` feature, zstd with the `zstd` feature,
//!   read and written on several threads by [`io::pack`]
//! - **Writing**: Chain and metadata writers available without sequence support
//! - **Feature-gated dependencies**: Minimal footprint by enabling only needed features
//!
//! ## Quick Start
//!
//! ```no_run
//! use chaintools::Reader;
//!
//! // Load a chain file (automatically uses mmap when available)
//! let reader = Reader::<chaintools::Chain>::from_path("example.chain")?;
//!
//! // Iterate over all chains
//! for chain in reader.chains() {
//!     println!("Chain {}: score={}", chain.id, chain.score);
//! }
//! # Ok::<(), Box<dyn std::error::Error>>(())
//! ```
//!
//! ## Examples
//!
//! ### Streaming large files
//!
//! ```no_run
//! use chaintools::io::stream::StreamingReader;
//!
//! // Stream from a file (low memory usage)
//! let mut reader = StreamingReader::from_path("large.chain")?;
//!
//! while let Some(chain) = reader.next_chain()? {
//!     println!("Processing chain with score: {}", chain.score);
//!     // Process chain without loading entire file into memory
//! }
//! # Ok::<(), Box<dyn std::error::Error>>(())
//! ```
//!
//! ### Parallel processing (`parallel` feature)
//!
//! ```no_run
//! # #[cfg(feature = "parallel")] {
//! use chaintools::Reader;
//!
//! // Parse large files faster using multiple threads
//! let reader = Reader::<chaintools::Chain>::from_path_parallel("huge.chain")?;
//!
//! println!("Parsed {} chains in parallel", reader.len());
//! # }
//! # Ok::<(), Box<dyn std::error::Error>>(())
//! ```
//!
//! ### Random access with indexing (`index` feature)
//!
//! ```no_run
//! # #[cfg(feature = "index")] {
//! use chaintools::ChainIndex;
//!
//! // Build an index for fast random access
//! let index = ChainIndex::from_path("example.chain")?;
//!
//! // Access specific chains without parsing the entire file
//! if let Some(chain_bytes) = index.chain_bytes(0) {
//!     println!("First chain is {} bytes", chain_bytes.len());
//! }
//!
//! println!("Index contains {} chains", index.len());
//! # }
//! # Ok::<(), Box<dyn std::error::Error>>(())
//! ```
//!
//! ## Feature flags
//!
//! - `mmap`: Memory mapping support for efficient handling of large files
//! - `gzip`: BGZF output, and BGZF and gzip input; needs a C compiler, for libdeflate
//! - `zstd`: zstd output and input; needs a C compiler, for zstd
//! - `index`: Random access indexing for chains
//! - `parallel`: Multi-threaded parsing with rayon
//! - `write`: Marker feature for writer-only dependents; writers are exported unconditionally
//! - `table`: Chains as a table in Parquet files; needs a C compiler, for zstd
//! - `sequence`: Sequence loading and scoring support
//! - `default`: Enables `mmap`
//!
//! ## Installation
//!
//! Add this to your `Cargo.toml`:
//!
//! ```toml
//! [dependencies]
//! chaintools = { version = "0.0.2", features = ["mmap", "gzip"] }
//! ```

pub mod io;
pub mod model;
pub mod parser;
#[cfg(feature = "sequence")]
pub mod seq;
#[cfg(feature = "table")]
pub mod table;

pub use model::block::{AbsoluteBlock, Block, BlockSlice, absolute_to_dense_blocks};
pub use model::chain::{Chain, Strand};
pub use model::compose::{Composer, compose_chains};
pub use model::cut::cut_chain;
pub use model::error::ChainError;

#[cfg(feature = "index")]
pub use io::index::{ChainIndex, ChainSpan};
pub use io::reader::{MetadataIter, Reader};
pub use io::storage::ByteSlice;
pub use io::stream::{OwnedChain, OwnedChainHeader, OwnedChainParts, StreamItem, StreamingReader};
pub use io::writer::{
    write_chain_dense, write_chain_dense_with_id, write_chain_header, write_chain_header_with_id,
    write_dense_blocks, write_metadata_line, write_metadata_lines,
};

#[cfg(feature = "sequence")]
pub use seq::score::chainscore::{
    ChainScorer, ScoreConfig, score_absolute_block, score_absolute_blocks, score_ungapped_slices,
};
#[cfg(feature = "sequence")]
pub use seq::score::gapcalc::GapCalc;
#[cfg(feature = "sequence")]
pub use seq::score::scoring::{CompactMatrix, ScoreMatrix};
