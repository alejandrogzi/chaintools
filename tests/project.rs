// Copyright (c) 2026 Alejandro Gonzales-Irribarren <alejandrxgzi@gmail.com>
// Distributed under the terms of the Apache License, Version 2.0.

//! The matrix of a window, against the text of the nets of the UCSC programs and the
//! bases of their MAF.
#![cfg(all(feature = "cli", feature = "table"))]

mod common;

use std::collections::BTreeMap;
use std::fs;

use chaintools::StreamingReader;
use chaintools::seq::genome::Genome;
use chaintools::table::{
    ABSENT, DELETION, Layer, Layout, Place, ProjectedWindow, Projector, Store, UNALIGNED,
};
use common::Dir;

type Rows = BTreeMap<String, Vec<u8>>;

/// The net painted on the reference in the order of its text: a fill, over it its gaps,
/// over these the fills that lie in them, and so on. Aligned bases are `X`.
fn painted(net: &str) -> Rows {
    let mut rows = Rows::new();
    let mut row = String::new();
    for line in net.lines().filter(|line| !line.starts_with('#')) {
        let words: Vec<&str> = line.split_whitespace().collect();
        let number = |n: usize| words[n].parse::<usize>().unwrap();
        if words[0] == "net" {
            row = words[1].to_owned();
            rows.insert(row.clone(), vec![b'.'; number(2)]);
            continue;
        }
        let state = match (words[0], words[6]) {
            ("fill", _) => b'X',
            ("gap", "0") => b'-',
            ("gap", _) => b'=',
            _ => panic!("{line}"),
        };
        rows.get_mut(&row).unwrap()[number(1)..number(1) + number(2)].fill(state);
    }
    rows
}

/// A store with one species, and its genome.
fn store(name: &str, chains: &str, info: &str) -> (Dir, Store) {
    let dir = Dir::new(name);
    for file in [chains, info] {
        fs::copy(format!("tests/data/net/{file}"), dir.0.join(file)).unwrap();
    }
    let args = format!("convert --to table --layer net --net-info {info} --species a -c {chains}");
    dir.done(&format!("{args} -o store"), None);
    let store = Store::open_layer(&dir.0.join("store"), Layer::Net, None).unwrap();
    (dir, store)
}

/// Compares windows at and around every place where something changes, at the borders of
/// tiles, and of many sizes, with the parts of the expected rows.
fn compare(projector: &Projector, name: &str, expected: &[&[u8]]) -> usize {
    let size = expected[0].len();
    let changes = expected
        .iter()
        .flat_map(|row| (1..size).filter(|&n| row[n] != row[n - 1] && !is_base(row, n)));
    let mut starts: Vec<usize> = changes.chain((0..size).step_by(1 << 17)).collect();
    starts.sort_unstable();
    starts.dedup();
    let lengths = [1, 2, 63, 300, 5000, (1 << 17) + 1];
    let mut windows = Vec::new();
    for (n, &start) in starts.iter().enumerate() {
        windows.push((start.saturating_sub(1), lengths[n % 6]));
        windows.push((start, lengths[(n + 1) % 6]));
        // Some tiles before it, and not much behind it.
        let before = start.min(3 << 17);
        windows.push((start - before, before + 50));
    }
    let mut window = ProjectedWindow::default();
    for (n, &(start, length)) in windows.iter().enumerate() {
        let end = (start + length).min(size);
        window.layout = [Layout::Rows, Layout::Columns][(n / 3 + n % 3) % 2];
        projector
            .project_window(&place(name, start, end), &mut window)
            .unwrap();
        assert_eq!((window.rows, window.columns), (expected.len(), end - start));
        assert_eq!(window.bytes.len(), expected.len() * (end - start));
        for (row, all) in expected.iter().enumerate() {
            let all = &all[start..end];
            let same = match window.layout {
                Layout::Rows => &window.bytes[row * all.len()..][..all.len()] == all,
                Layout::Columns => (0..all.len()).all(|n| window.at(row, n) == all[n]),
            };
            assert!(same, "row {row} of {name}:{start}-{end}");
        }
    }
    windows.len()
}

/// Whether the base before is one too, so that nothing changes but the letter.
fn is_base(row: &[u8], n: usize) -> bool {
    row[n].is_ascii_alphabetic() && row[n - 1].is_ascii_alphabetic()
}

fn place(name: &str, start: usize, end: usize) -> Place {
    Place {
        name: name.as_bytes().to_vec(),
        start: start as u32,
        end: end as u32,
    }
}

#[test]
fn every_base_is_that_of_the_net_and_the_maf_of_the_ucsc_programs() {
    let (_dir, store) = store("project-maf", "net.chain", "net.tsv");
    let table = &store.species[0].1;
    let mut rows = painted(include_str!("data/net/syntenic.net"));
    let mut bases = 0;
    let mut lines = include_str!("data/net/net.maf").lines();
    while let Some(line) = lines.next() {
        let Some(line) = line.strip_prefix("s ref.") else {
            continue;
        };
        let of_reference: Vec<&str> = line.split_whitespace().collect();
        let of_query = lines
            .next()
            .unwrap()
            .split_whitespace()
            .next_back()
            .unwrap();
        let row = rows.get_mut(of_reference[0]).unwrap();
        let mut at: usize = of_reference[1].parse().unwrap();
        for (r, q) in of_reference[5].bytes().zip(of_query.bytes()) {
            if r == b'-' {
                continue;
            }
            // A base of the net has one of the MAF, a gap of 0 bases a line in it.
            assert_eq!(row[at], if q == b'-' { b'-' } else { b'X' }, "{line}");
            if q != b'-' {
                row[at] = q;
                bases += 1;
            }
            at += 1;
        }
    }
    assert!(rows.values().flatten().all(|&byte| byte != b'X'));

    // The second species has the same chains, and a genome of which all is in capitals.
    let reference = Genome::open("tests/data/net/r.2bit").unwrap();
    let query = Genome::open("tests/data/net/q.2bit").unwrap();
    let mut capitals = Vec::new();
    for (name, size) in query.sequences().unwrap() {
        let mut bases = Vec::new();
        query.read(name, 0..size, &mut bases).unwrap();
        bases.make_ascii_uppercase();
        capitals.push((name.to_vec(), bases));
    }
    let capitals = Genome::from_sequences(capitals.into_iter().collect());
    let both = Projector::new([(table, &query), (table, &capitals)]).unwrap();
    let projector = both.with_reference(&reference);
    let mut windows = 0;
    for (name, row) in &rows {
        let mut first = Vec::new();
        let all = 0..row.len() as u32;
        reference.read(name.as_bytes(), all, &mut first).unwrap();
        windows += compare(&projector, name, &[&first, row, &row.to_ascii_uppercase()]);
    }
    let count = |state| {
        rows.values()
            .flatten()
            .filter(|&&byte| byte == state)
            .count()
    };
    let lower = rows
        .values()
        .flatten()
        .filter(|byte| byte.is_ascii_lowercase());
    println!(
        "{windows} windows, {bases} bases, {} in lower case",
        lower.count()
    );
    assert!(windows > 200 && bases > 3000);
    assert!(count(DELETION) > 100 && count(UNALIGNED) > 100 && count(ABSENT) > 1000);
}

#[test]
fn every_kind_of_gap_has_its_state() {
    let (_dir, store) = store("project-gaps", "gaps.parts.chain", "gaps.tsv");
    let mut rows = painted(include_str!("data/net/gaps.net"));
    let mut random = 1_u64;
    let mut genome = BTreeMap::new();
    for (name, size) in [("qA", 900_000), ("qB", 50_000)] {
        let bases = (0..size).map(|_| {
            random = random.wrapping_mul(6_364_136_223_846_793_005) + 1;
            b"ACGTacgtNn"[(random >> 40) as usize % 10]
        });
        genome.insert(name.as_bytes().to_vec(), bases.collect::<Vec<u8>>());
    }
    let row = rows.get_mut("rA").unwrap();
    let mut reader = StreamingReader::new(&include_bytes!("data/net/gaps.parts.chain")[..]);
    while let Some(header) = reader.next_header().unwrap() {
        let blocks = reader.read_blocks(header.offset).unwrap();
        let chain = header.into_chain(blocks);
        let sequence = &genome[&chain.query_name];
        let (mut r, mut q) = (chain.reference_start as usize, chain.query_start as usize);
        for block in &chain.blocks {
            for n in 0..block.size as usize {
                assert_eq!(row[r + n], b'X');
                row[r + n] = match chain.query_strand {
                    chaintools::Strand::Plus => sequence[q + n],
                    chaintools::Strand::Minus => {
                        let base = sequence[sequence.len() - 1 - q - n];
                        let other = b"ACGTNacgtn".iter().position(|&b| b == base).unwrap();
                        b"TGCANtgcan"[other]
                    }
                };
            }
            r += (block.size + block.gap_reference) as usize;
            q += (block.size + block.gap_query) as usize;
        }
    }
    assert!(!row.contains(&b'X'));
    // This gap has no bases of the query, and holds two fills. A block of 0 bases is at
    // its end, and then 25 bases of the query alone. The net layer has only what lies
    // before all this and behind it: 3000 bases against 25.
    let not_known = &mut row[17_041_137..17_044_137];
    let deleted = not_known.iter_mut().filter(|byte| **byte == DELETION);
    assert_eq!(deleted.map(|byte| *byte = UNALIGNED).count(), 2800);

    let genome = Genome::from_sequences(genome.into_iter().collect());
    let table = &store.species[0].1;
    assert_eq!(table.groups().len(), 2);
    // The reference has another base in each piece and in each column around it.
    let first: Vec<u8> = (0..row.len())
        .map(|n| b"ACGTN"[(n % 5 + (n >> 24)) % 5])
        .collect();
    let of_reference = |bases: &[u8]| {
        let sequences = [(b"rA".to_vec(), bases.to_vec())];
        Genome::from_sequences(sequences.into_iter().collect())
    };
    let reference = of_reference(&first);
    let both = Projector::new([(table, &genome)]).unwrap();
    let both = both.with_reference(&reference);
    let projector = Projector::new([(table, &genome)]).unwrap();
    // The first window has all, so that it is made in pieces; the others come from
    // several threads, that need rows of different groups.
    let mut window = ProjectedWindow::new(Layout::Rows);
    let whole = place("rA", 0, row.len());
    both.project_window(&whole, &mut window).unwrap();
    assert!(window.bytes[..row.len()] == first && window.bytes[row.len()..] == *row);
    std::thread::scope(|scope| {
        for _ in 0..3 {
            scope.spawn(|| assert!(compare(&both, "rA", &[&first, row]) > 300));
        }
    });

    // Nothing is there beyond the end, and on a sequence that no chain is on.
    for other in [place("rA", 17_500_000, 17_500_009), place("rB", 0, 9)] {
        projector.project_window(&other, &mut window).unwrap();
        assert_eq!(window.bytes, [ABSENT; 9]);
    }
    for other in [place("rA", 17_500_000, 17_500_009), place("rB", 0, 9)] {
        both.project_window(&other, &mut window).unwrap_err();
    }
    // Another assembly.
    let longer = of_reference(&[&first[..], b"A"].concat());
    let other = Projector::new([(table, &genome)]).unwrap();
    let other = other.with_reference(&longer);
    let near = place("rA", 0, 9);
    let error = other.project_window(&near, &mut window).unwrap_err();
    let wanted = format!(
        "rA has {} bases, but the genome has {}",
        row.len(),
        longer.size(b"rA").unwrap()
    );
    assert!(error.to_string().contains(&wanted), "{error}");
    for empty in [place("rA", 5, 5), place("rA", 5, 4)] {
        projector.project_window(&empty, &mut window).unwrap();
        assert!(window.bytes.is_empty() && window.columns == 0);
    }

    // The same in one step, and what is refused.
    let genomes = [genome];
    let part = place("rA", 16_770_000, 16_790_000);
    store.project_window(&genomes, &part, &mut window).unwrap();
    assert!(window.bytes == row[16_770_000..16_790_000]);
    let error = |genomes: &[Genome], window: &mut ProjectedWindow| {
        let error = store.project_window(genomes, &part, window).unwrap_err();
        error.to_string()
    };
    assert!(error(&[], &mut window).contains("0 genomes for 1 species"));
    let short = |size| {
        let sequences = [(b"qA".to_vec(), vec![b'A'; size])];
        [Genome::from_sequences(sequences.into_iter().collect())]
    };
    let message = error(&short(899_999), &mut window);
    assert!(message.contains("qA has 900000 bases, but the genome has 899999"));
    // It has `qA`, but not the `qB` of a chain further on.
    let far = place("rA", 16_900_000, 16_920_000);
    assert!(
        store
            .project_window(&short(900_000), &far, &mut window)
            .is_err()
    );
}

#[test]
fn only_the_net_layer_can_be_projected() {
    let dir = Dir::new("project-layer");
    fs::copy("tests/data/net/in.chain", dir.0.join("in.chain")).unwrap();
    dir.done("convert --to table --species a -c in.chain -o store", None);
    let store = Store::open(&dir.0.join("store"), None).unwrap();
    let genome = Genome::open("tests/data/net/q.2bit").unwrap();
    let error = Projector::new([(&store.species[0].1, &genome)]).err();
    assert!(error.unwrap().to_string().contains("it is no net layer"));

    // Nor chains with the reference on `-`, whose places are counted from the other end.
    fs::write(
        dir.0.join("minus.chain"),
        "chain 9 rA 50 + 0 4 q 90 + 20 24 1\n4\n\nchain 9 rA 50 - 5 15 q 90 + 3 13 2\n10\n\n",
    )
    .unwrap();
    fs::write(
        dir.0.join("minus.tsv"),
        "#chain\tid\tnet_level\tsyn_class\tis_rbest\tfill_score\n0\t1\t1\ttop\t.\t9\n1\t2\t1\ttop\t.\t9\n",
    )
    .unwrap();
    let args = "convert --to table --layer net --net-info minus.tsv --species a -c minus.chain";
    dir.done(&format!("{args} -o net"), None);
    let store = Store::open_layer(&dir.0.join("net"), Layer::Net, None).unwrap();
    let projector = Projector::new([(&store.species[0].1, &genome)]).unwrap();
    let mut window = ProjectedWindow::default();
    let error = projector.project_window(&place("rA", 0, 50), &mut window);
    assert!(
        error
            .unwrap_err()
            .to_string()
            .contains("its reference on -")
    );
}
