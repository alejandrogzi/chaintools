// Copyright (c) 2026 Alejandro Gonzales-Irribarren <alejandrxgzi@gmail.com>
// Distributed under the terms of the Apache License, Version 2.0.

//! `AlignedSegmentIter::next_into` against `next`, and the memory that it asks for.
#![cfg(all(feature = "table", feature = "sequence"))]

use std::alloc::{GlobalAlloc, Layout, System};
use std::cell::Cell;
use std::fmt::Write as _;

use chaintools::StreamingReader;
use chaintools::seq::align::{Genomes, KENT_MAX_GAP};
use chaintools::seq::genome::Genome;
use chaintools::table::{AlignedSegment, Layer, Part, Place, SegmentBuf, TableReader, Writer};

/// Counts the calls that ask for memory on this thread.
struct Counting;

thread_local!(static CALLS: Cell<usize> = const { Cell::new(0) });

unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        let _ = CALLS.try_with(|calls| calls.set(calls.get() + 1));
        unsafe { System.alloc(layout) }
    }

    unsafe fn dealloc(&self, at: *mut u8, layout: Layout) {
        unsafe { System.dealloc(at, layout) }
    }

    unsafe fn realloc(&self, at: *mut u8, layout: Layout, size: usize) -> *mut u8 {
        let _ = CALLS.try_with(|calls| calls.set(calls.get() + 1));
        unsafe { System.realloc(at, layout, size) }
    }
}

#[global_allocator]
static COUNTING: Counting = Counting;

fn calls<T>(work: impl FnOnce() -> T) -> (usize, T) {
    let before = CALLS.get();
    let made = work();
    (CALLS.get() - before, made)
}

#[test]
fn a_used_buffer_gives_what_a_new_one_gives_without_new_memory() {
    // The first segment is the longest and has the longest names. The others are on
    // both strands, with gaps on one side, on both sides and longer than 100.
    let mut text =
        "chain 9 reference 90000 + 0 5000 a_long_name 9000 - 0 5000 1\n5000\n\n".to_owned();
    for n in 0..300 {
        let (start, strand) = (5000 + 270 * n, ["+", "-"][n % 2]);
        let (end, id) = (start + 263, n + 2);
        writeln!(
            text,
            "chain {id} reference 90000 + {start} {end} q{} 900 {strand} {n} {} {id}\n\
             20 3 0\n30 0 {}\n40 4 5\n1 101 0\n64\n",
            n % 3,
            n + 160 + n % 7,
            n % 7
        )
        .unwrap();
    }
    text += "chain 1 z 50 + 0 9 q0 900 + 0 9 400\n9\n\n";
    let mut dice = 7_u64;
    let mut bases = |size: usize| -> Vec<u8> {
        let mut next = || {
            dice = dice.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1);
            b"ACGTacgtNn"[(dice >> 33) as usize % 10]
        };
        (0..size).map(|_| next()).collect()
    };
    let reference = [
        (b"reference".to_vec(), bases(90_000)),
        (b"z".to_vec(), bases(50)),
    ];
    let query = [("a_long_name", 9000), ("q0", 900), ("q1", 900), ("q2", 900)];
    let query = query.map(|(name, size)| (name.as_bytes().to_vec(), bases(size)));
    let reference = Genome::from_sequences(reference.into_iter().collect());
    let query = Genome::from_sequences(query.into_iter().collect());
    let genomes = Genomes {
        reference: &reference,
        query: &query,
    };

    let mut reader = StreamingReader::new(text.as_bytes());
    let (mut writer, mut part) = (Writer::new(Layer::Chains), Part::default());
    while let Some(header) = reader.next_header().unwrap() {
        let blocks = reader.read_blocks(header.offset).unwrap();
        part.chain(&header, &blocks).unwrap();
    }
    writer.add(part);
    let path = std::env::temp_dir().join(format!("chaintools-buf-{}.parquet", std::process::id()));
    writer.finish(&path).unwrap();
    let table = TableReader::open(&path).unwrap();
    std::fs::remove_file(&path).unwrap();
    // The first place is so long that it is taken alone.
    let places = || {
        [(&b"reference"[..], u32::MAX), (b"z", 50)].map(|(name, end)| Place {
            name: name.to_vec(),
            start: 0,
            end,
        })
    };

    let max_gap = Some(KENT_MAX_GAP);
    let segments = || table.segments(places().into(), genomes, max_gap);
    let (usual, wanted) = calls(|| segments().collect::<Result<Vec<_>, _>>().unwrap());
    let on_first = 1 + 300 * 3;
    assert_eq!(wanted.len(), on_first + 1);
    assert!(usual > 4 * wanted.len(), "{usual} calls are counted");
    let mut buffer = SegmentBuf::default();
    for scoring in [true, false] {
        let mut segments = segments().with_scoring(scoring);
        for (n, wanted) in wanted.iter().enumerate() {
            let (calls, read) = calls(|| segments.next_into(&mut buffer));
            read.unwrap().unwrap();
            let first = n == 0 || n == on_first;
            assert!(calls == 0 || first, "segment {n} asks {calls} times");
            let score = if scoring { wanted.score } else { 0 };
            let wanted = AlignedSegment {
                score,
                ..wanted.clone()
            };
            assert_eq!(buffer, wanted);
        }
        assert!(segments.next_into(&mut buffer).is_none());
        assert!(segments.next_into(&mut buffer).is_none());
    }
    assert!(wanted.iter().any(|segment| segment.score != 0));

    // A genome without a sequence: an error at its first segment, and then the end.
    let some = Genome::from_sequences([(b"a_long_name".to_vec(), bases(9000))].into());
    let genomes = Genomes {
        query: &some,
        ..genomes
    };
    let mut segments = table.segments(places().into(), genomes, max_gap);
    assert!(segments.next_into(&mut buffer).unwrap().is_ok());
    assert!(segments.next_into(&mut buffer).unwrap().is_err());
    assert!(segments.next_into(&mut buffer).is_none());
}
