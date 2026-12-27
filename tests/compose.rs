// Copyright (c) 2026 Alejandro Gonzales-Irribarren <alejandrxgzi@gmail.com>
// Distributed under the terms of the Apache License, Version 2.0.

//! Chains from A to C against the pairs of bases that random genomes really have in
//! common.
//!
//! A, B and C are made of the same labelled bases by deleting, inserting, turning,
//! moving and doubling stretches. Bases with the same label are aligned: this gives the
//! chains A to B and B to C, and without any chain also the pairs of A and C.
#![cfg(feature = "cli")]

mod common;

use std::collections::HashMap;
use std::fmt::Write as _;
use std::fs;

use chaintools::{Block, Composer, OwnedChain, Strand, StreamingReader, compose_chains, cut_chain};
use common::Dir;

/// A small generator of random numbers (SplitMix64).
struct Random(u64);

impl Random {
    fn below(&mut self, n: usize) -> usize {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut x = self.0;
        x = (x ^ (x >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        x = (x ^ (x >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        ((x ^ (x >> 31)) % n as u64) as usize
    }
}

/// A base: its label, and whether it is read on the other strand.
type Base = (u32, bool);
type Genome = Vec<Vec<Base>>;

/// Changes some places of a genome. `new` is the first label that is not used.
fn evolve(genome: &Genome, new: &mut u32, random: &mut Random) -> Genome {
    let mut genome = genome.clone();
    for _ in 0..6 + random.below(20) {
        let n = random.below(genome.len());
        let start = random.below(genome[n].len() + 1);
        let most = [3, 12, 60][random.below(3)];
        let end = (start + 1 + random.below(most)).min(genome[n].len());
        let mut piece = match random.below(8) {
            0..3 => {
                genome[n].drain(start..end);
                continue;
            }
            3..5 => {
                let labels = *new..*new + (end - start) as u32;
                *new = labels.end;
                labels.map(|label| (label, false)).collect()
            }
            5 | 6 => genome[n].drain(start..end).collect(),
            _ => genome[n][start..end].to_vec(),
        };
        if random.below(2) == 0 {
            piece.reverse();
            piece.iter_mut().for_each(|base| base.1 = !base.1);
        }
        // Back to the same place, or to any.
        let (to, at) = if random.below(2) == 0 {
            (n, start)
        } else {
            let to = random.below(genome.len());
            (to, random.below(genome[to].len() + 1))
        };
        genome[to].splice(at..at, piece);
    }
    genome
}

/// Two aligned bases: sequence and position on the reference, sequence, strand and
/// position on this strand of the query.
type Pair = (usize, u32, usize, bool, u32);

/// All pairs of bases with the same label, sorted.
fn pairs(reference: &Genome, query: &Genome) -> Vec<Pair> {
    let mut of_label: HashMap<u32, Vec<(usize, usize, bool)>> = HashMap::new();
    for (n, sequence) in query.iter().enumerate() {
        for (at, &(label, turned)) in sequence.iter().enumerate() {
            of_label.entry(label).or_default().push((n, at, turned));
        }
    }
    let mut pairs = Vec::new();
    for (r, sequence) in reference.iter().enumerate() {
        for (r_at, (label, r_turned)) in sequence.iter().enumerate() {
            for &(q, q_at, q_turned) in of_label.get(label).into_iter().flatten() {
                let minus = *r_turned != q_turned;
                let q_at = if minus {
                    query[q].len() - 1 - q_at
                } else {
                    q_at
                };
                pairs.push((r, r_at as u32, q, minus, q_at as u32));
            }
        }
    }
    pairs.sort_unstable();
    pairs
}

/// Puts each pair into one chain. Any chain that it can go on is as good, so chains lie
/// in the gaps of others and over each other.
fn chains(names: [&str; 2], genomes: [&Genome; 2], random: &mut Random) -> Vec<OwnedChain> {
    let mut chains: Vec<Vec<Pair>> = Vec::new();
    for pair in pairs(genomes[0], genomes[1]) {
        let fits: Vec<usize> = (0..chains.len())
            .filter(|&n| {
                let last = chains[n].last().unwrap();
                (last.0, last.2, last.3) == (pair.0, pair.2, pair.3)
                    && last.1 < pair.1
                    && last.4 < pair.4
            })
            .collect();
        // Mostly that which ends next to it, to have blocks at all.
        let next = |&n: &usize| {
            let last = chains[n].last().unwrap();
            pair.1 - last.1 + pair.4 - last.4
        };
        let near = fits.iter().copied().min_by_key(next);
        match near {
            Some(near) if next(&near) == 2 || random.below(3) > 0 => chains[near].push(pair),
            Some(_) if random.below(2) == 0 => {
                chains[fits[random.below(fits.len())]].push(pair);
            }
            _ => chains.push(vec![pair]),
        }
    }
    let mut chains: Vec<OwnedChain> = chains
        .iter()
        .map(|pairs| {
            let (first, last) = (pairs[0], pairs[pairs.len() - 1]);
            let mut blocks = Vec::new();
            let mut size = 1;
            for two in pairs.windows(2) {
                let gap = (two[1].1 - two[0].1 - 1, two[1].4 - two[0].4 - 1);
                // Now and then a block ends where there is no gap.
                if gap == (0, 0) && random.below(40) > 0 {
                    size += 1;
                    continue;
                }
                let block = |size, gap_reference, gap_query| Block {
                    size,
                    gap_reference,
                    gap_query,
                };
                if random.below(10) == 0 {
                    // One gap on both sides as two, with a block of 0 bases between.
                    blocks.push(block(size, gap.0, 0));
                    blocks.push(block(0, 0, gap.1));
                } else {
                    blocks.push(block(size, gap.0, gap.1));
                }
                size = 1;
            }
            blocks.push(Block {
                size,
                gap_reference: 0,
                gap_query: 0,
            });
            OwnedChain {
                score: random.below(100_000) as i64,
                reference_name: format!("{}{}", names[0], first.0).into_bytes(),
                reference_size: genomes[0][first.0].len() as u32,
                reference_strand: Strand::Plus,
                reference_start: first.1,
                reference_end: last.1 + 1,
                query_name: format!("{}{}", names[1], first.2).into_bytes(),
                query_size: genomes[1][first.2].len() as u32,
                query_strand: if first.3 { Strand::Minus } else { Strand::Plus },
                query_start: first.4,
                query_end: last.4 + 1,
                id: random.below(1000) as u64,
                blocks,
            }
        })
        .collect();
    for n in (1..chains.len()).rev() {
        chains.swap(n, random.below(n + 1));
    }
    chains
}

/// The aligned pairs of a chain. Its names end with the number of the sequence.
fn pairs_of(chain: &OwnedChain) -> Vec<Pair> {
    let number = |name: &[u8]| -> usize {
        let name = std::str::from_utf8(name).unwrap();
        name[name.rfind(char::is_alphabetic).unwrap() + 1..]
            .parse()
            .unwrap()
    };
    let (r_name, q_name) = (number(&chain.reference_name), number(&chain.query_name));
    let minus = chain.query_strand == Strand::Minus;
    let (mut r, mut q) = (chain.reference_start, chain.query_start);
    let mut pairs = Vec::new();
    for block in &chain.blocks {
        pairs.extend((0..block.size).map(|n| (r_name, r + n, q_name, minus, q + n)));
        r += block.size + block.gap_reference;
        q += block.size + block.gap_query;
    }
    assert_eq!((r, q), (chain.reference_end, chain.query_end));
    pairs
}

struct Triple {
    genomes: [Genome; 3],
    first: Vec<OwnedChain>,
    second: Vec<OwnedChain>,
}

fn triple(n: usize, random: &mut Random) -> Triple {
    let mut new = 0;
    let old: Genome = (0..1 + random.below(3))
        .map(|_| {
            let labels = new..new + 40 + random.below(260) as u32;
            new = labels.end;
            labels.map(|label| (label, false)).collect()
        })
        .collect();
    let genomes = [(); 3].map(|()| evolve(&old, &mut new, random));
    let names = ["a", "b", "c"].map(|name| format!("{name}{n}x"));
    let [a, b, c] = &genomes;
    Triple {
        first: chains([&names[0], &names[1]], [a, b], random),
        second: chains([&names[1], &names[2]], [b, c], random),
        genomes,
    }
}

/// The pairs of A and C with the same label, once for each base of B that has it too.
fn expected(genomes: &[Genome; 3]) -> Vec<Pair> {
    let mut in_b: HashMap<u32, usize> = HashMap::new();
    for (label, _) in genomes[1].iter().flatten() {
        *in_b.entry(*label).or_default() += 1;
    }
    let pairs = pairs(&genomes[0], &genomes[2]);
    let times = pairs.into_iter().flat_map(|pair| {
        let (label, _) = genomes[0][pair.0][pair.1 as usize];
        std::iter::repeat_n(pair, in_b.get(&label).copied().unwrap_or(0))
    });
    times.collect()
}

fn text(chains: &[OwnedChain]) -> String {
    let mut text = Vec::new();
    for chain in chains {
        chaintools::write_chain_dense(&mut text, chain).unwrap();
    }
    String::from_utf8(text).unwrap()
}

#[test]
fn composed_chains_have_the_pairs_of_the_genomes() {
    let mut random = Random(7);
    // Each combination of strands, and the bases of A that are in more than one pair.
    let mut strands = [0; 4];
    let minus = |chain: &OwnedChain| usize::from(chain.query_strand == Strand::Minus);
    let (mut all, mut several, mut both_sides, mut joined) = (0, 0, 0, 0);
    for n in 0..600 {
        let Triple {
            genomes,
            first,
            second,
        } = triple(n, &mut random);
        let composed = compose_chains(first.clone(), second.clone()).unwrap();
        let mut found: Vec<Pair> = composed.iter().flat_map(pairs_of).collect();
        found.sort_unstable();
        let expected = expected(&genomes);
        assert!(found == expected, "triple {n}");
        all += found.len();
        several += found.windows(2).filter(|two| two[0].1 == two[1].1).count();

        // One chain for each two that share a base, in the order of the two files.
        let on_b = |chain: &OwnedChain, reference: bool| -> Vec<(usize, u32)> {
            let pairs = pairs_of(chain).into_iter();
            let on_b = pairs.map(|pair| match (reference, pair.3) {
                (true, _) => (pair.0, pair.1),
                (false, false) => (pair.2, pair.4),
                (false, true) => (pair.2, chain.query_size - 1 - pair.4),
            });
            on_b.collect()
        };
        let seconds: Vec<_> = second.iter().map(|chain| on_b(chain, true)).collect();
        let mut composed = composed.iter();
        let mut id = 0;
        for x in &first {
            let on_b = on_b(x, false);
            for (y, second) in second.iter().zip(&seconds) {
                let shared = on_b
                    .iter()
                    .filter(|base| second.binary_search(base).is_ok());
                let shared = shared.count();
                if shared == 0 {
                    continue;
                }
                id += 1;
                let chain = composed.next().unwrap();
                strands[2 * minus(x) + minus(y)] += 1;
                assert_eq!((chain.id, chain.score), (id, 0));
                assert_eq!(pairs_of(chain).len(), shared);
                assert_eq!(chain.reference_name, x.reference_name);
                assert_eq!(chain.reference_size, x.reference_size);
                assert_eq!(
                    (&chain.query_name, chain.query_size),
                    (&y.query_name, y.query_size)
                );
                assert!(cut_chain(chain, 0..u32::MAX).unwrap().is_some());
                let (last, inner) = chain.blocks.split_last().unwrap();
                assert!(last.size > 0 && (last.gap_reference, last.gap_query) == (0, 0));
                for block in inner {
                    assert!(block.size > 0 && block.gap_reference + block.gap_query > 0);
                    both_sides += usize::from(block.gap_reference > 0 && block.gap_query > 0);
                }
                joined += usize::from(inner.len() < x.blocks.len().min(y.blocks.len()) - 1);
            }
        }
        assert!(composed.next().is_none());
    }
    println!(
        "{all} pairs, {several} bases of A again, {both_sides} gaps on both sides, {joined} chains \
         with fewer blocks, strands {strands:?}"
    );
    assert!(all > 100_000 && several > 5_000 && both_sides > 1_000 && joined > 1_000);
    assert!(strands.iter().all(|&chains| chains > 1_000));
}

/// Bases by their labels, soft-masked now and then, as FASTA.
fn fasta(name: &str, genome: &Genome) -> String {
    let mut text = String::new();
    for (n, sequence) in genome.iter().enumerate() {
        let bases = sequence.iter().map(|&(label, turned)| {
            let label = label as usize;
            let base = [b"ACGT", b"TGCA"][usize::from(turned)][label * 7 % 11 % 4] as char;
            if label % 50 < 9 {
                base.to_ascii_lowercase()
            } else {
                base
            }
        });
        writeln!(text, ">{name}{n}\n{}", bases.collect::<String>()).unwrap();
    }
    text
}

#[test]
fn the_command_writes_the_same_for_any_number_of_threads() {
    let mut random = Random(11);
    let (mut first, mut second) = (Vec::new(), Vec::new());
    let mut fastas = [String::new(), String::new()];
    let mut n = 0;
    let mut length = 0;
    // Enough text for some pieces, which are worked on at the same time.
    while length < 5 << 19 {
        let triple = triple(n, &mut random);
        fastas[0] += &fasta(&format!("a{n}x"), &triple.genomes[0]);
        fastas[1] += &fasta(&format!("c{n}x"), &triple.genomes[2]);
        length += text(&triple.first).len();
        first.extend(triple.first);
        second.extend(triple.second);
        n += 1;
    }
    let expected = text(&compose_chains(first.clone(), second.clone()).unwrap());
    let dir = Dir::new("compose");
    let comment = "# comments are about the old chains\n";
    fs::write(dir.0.join("ab.chain"), comment.to_owned() + &text(&first)).unwrap();
    fs::write(dir.0.join("bc.chain"), comment.to_owned() + &text(&second)).unwrap();
    fs::write(dir.0.join("a.fa"), &fastas[0]).unwrap();
    fs::write(dir.0.join("c.fa"), &fastas[1]).unwrap();
    for threads in [1, 4] {
        let args = format!("compose ab.chain bc.chain -t {threads}");
        assert!(
            dir.done(&args, None) == expected.as_bytes(),
            "{threads} threads"
        );
        dir.done(&format!("{args} -o ac.chain.gz"), None);
        assert!(dir.text("ac.chain.gz").1 == expected.as_bytes());
        // The scores are those that `score` calculates.
        dir.done(
            &format!("{args} --score -r a.fa -q c.fa -o scored.chain"),
            None,
        );
        let score = "score -r a.fa -q c.fa --min-score=-99999999999 -c ac.chain.gz";
        let scored = dir.text("scored.chain").1;
        assert!(scored == dir.done(score, None));
        assert!(scored != expected.as_bytes());
    }
    // The first and the last piece have to agree on the size of a sequence of A.
    let mut wrong = first[0].clone();
    wrong.reference_size += 1;
    fs::write(dir.0.join("wrong.chain"), text(&first) + &text(&[wrong])).unwrap();
    let error = dir.error("compose wrong.chain bc.chain -o wrong.ac.chain", None);
    assert!(error.contains("bases in one chain and"), "{error}");
    println!("{n} triples, {} bytes", expected.len());
}

#[test]
fn what_does_not_fit_is_an_error() {
    let dir = Dir::new("compose-errors");
    let good = "chain 5 a 100 + 0 20 b 50 - 10 30 1\n20\n\n";
    let other = "chain 5 x 100 + 0 20 y 50 + 10 30 1\n20\n\n";
    let files = [
        ("ab", good),
        ("bc", "chain 5 b 50 + 20 45 c 90 + 5 30 1\n25\n\n"),
        ("size", "chain 5 b 51 + 20 45 c 90 + 5 30 1\n25\n\n"),
        (
            "sizes",
            "chain 5 b 50 + 0 4 c 9 + 5 9 1\n4\n\nchain 5 b 51 + 0 4 c 9 + 5 9 1\n4\n\n",
        ),
        (
            "sizes-c",
            "chain 5 b 50 + 0 4 c 9 + 5 9 1\n4\n\nchain 5 b 50 + 0 4 c 8 + 0 4 1\n4\n\n",
        ),
        (
            "sizes-a",
            "chain 5 a 100 + 0 20 b 50 - 10 30 1\n20\n\nchain 5 a 101 + 0 9 q 9 + 0 9 1\n9\n\n",
        ),
        ("minus", "chain 5 b 50 - 20 45 c 90 + 5 30 1\n25\n\n"),
        (
            "short",
            "chain 5 b 50 + 20 45 c 90 + 5 30 1\n5\t2\t2\n17\n\n",
        ),
        ("behind", "chain 5 b 50 + 20 45 c 29 + 5 30 1\n25\n\n"),
        ("other", other),
        ("empty", ""),
    ];
    for (name, text) in files {
        fs::write(dir.0.join(name), text).unwrap();
    }
    let made = "chain 0 a 100 + 0 20 c 90 - 65 85 1\n20\n\n";
    assert_eq!(dir.done("compose ab bc", None), made.as_bytes());
    for (args, message) in [
        (
            "compose ab size",
            "b has 50 bases in one chain and 51 in another",
        ),
        (
            "compose ab sizes-c",
            "c has 8 bases in one chain and 9 in another",
        ),
        (
            "compose ab sizes",
            "b has 51 bases in one chain and 50 in another",
        ),
        (
            "compose sizes-a bc",
            "a has 101 bases in one chain and 100 in another",
        ),
        ("compose ab minus", "its reference is on -"),
        ("compose ab short", "its blocks do not fill its span"),
        (
            "compose ab behind",
            "it ends behind the end of its sequence",
        ),
        (
            "compose ab bc -o ab",
            "must not be the same path as input first chain",
        ),
        (
            "compose ab bc -o bc",
            "must not be the same path as input second chain",
        ),
        ("compose ab bc --score -r ab", "--query"),
        ("compose ab none", "second chain file does not exist"),
    ] {
        let error = dir.error(args, None);
        assert!(error.contains(message), "{args}: {error}");
    }
    assert_eq!(fs::read(dir.0.join("ab")).unwrap(), good.as_bytes());

    // Nothing in common is no error, but it is said.
    let output = dir.run("compose ab other", None);
    assert!(output.status.success() && output.stdout.is_empty());
    let error = String::from_utf8_lossy(&output.stderr).into_owned();
    assert!(
        error.contains("no query sequence of the first file"),
        "{error}"
    );
    assert!(dir.done("compose empty bc", None).is_empty());

    // The library says the same of the first chains as of the second.
    let chain = |text: &str| {
        let mut reader = StreamingReader::new(text.as_bytes());
        reader.next_chain().unwrap().unwrap()
    };
    let mut composer = Composer::new([chain(files[1].1)]).unwrap();
    assert!(composer.has(b"b") && !composer.has(b"c"));
    for wrong in [
        OwnedChain {
            reference_strand: Strand::Minus,
            ..chain(good)
        },
        OwnedChain {
            query_end: 31,
            ..chain(good)
        },
        OwnedChain {
            query_size: 29,
            ..chain(good)
        },
    ] {
        assert!(composer.compose(&wrong, &mut Vec::new()).is_err());
    }
    let two = [chain(good), chain(&good.replace("100", "101"))];
    assert!(compose_chains(two, [chain(files[1].1)]).is_err());
    // More chains can come after a question.
    for chains in 1..4 {
        let mut composed = Vec::new();
        composer.compose(&chain(good), &mut composed).unwrap();
        assert_eq!(composed.len(), chains);
        composer.add(&chain(files[1].1)).unwrap();
    }
}
