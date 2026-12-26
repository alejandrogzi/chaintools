// Copyright (c) 2026 Alejandro Gonzales-Irribarren <alejandrxgzi@gmail.com>
// Distributed under the terms of the Apache License, Version 2.0.

//! Tables against their chain files: the text comes back, and every answer is what
//! a simple program finds in the text.
#![cfg(all(feature = "cli", feature = "table", feature = "gzip", feature = "zstd"))]

mod common;

use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::fs;
use std::path::Path;

use chaintools::table::{Column, Store, Table};
use common::Dir;

const TILE: u32 = 1 << 17;

/// Numbers that look random and are always the same.
struct Dice(u64);

impl Dice {
    fn below(&mut self, n: u32) -> u32 {
        self.0 = self
            .0
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1_442_695_040_888_963_407);
        ((self.0 >> 33) % u64::from(n)) as u32
    }
}

/// The reference: long sequences, one of more bases than `depth` counts at once, and
/// many short ones, most of which end where a word of 64 bases does.
fn sequences() -> Vec<(String, u32)> {
    let mut all = vec![
        ("chr1".to_owned(), 9 * TILE + 5),
        ("chr10".to_owned(), 3 * TILE),
        ("chr2".to_owned(), 40 * TILE),
    ];
    all.extend((0..300).map(|n| {
        (
            format!("scaffold_{n}"),
            64 * (1 + n % 7) + u32::from(n % 5 == 0),
        )
    }));
    all
}

/// Chains with all that can be difficult: blocks over several tiles, gaps over
/// several tiles, gaps of 0 on both sides, blocks of 0 bases, comments anywhere,
/// ids that repeat, scores below 0 and names of the query with odd characters.
fn chains(seed: u64) -> String {
    let mut dice = Dice(seed);
    let mut text = String::from("##matrix=16 91\n# made up\n");
    // Over the end of the first 4 million bases of a sequence.
    text.push_str("chain 7 chr2 5242880 + 4194000 4199000 q|0.1 9000 - 100 5100 3\n5000\n\n");
    // A block of 0 bases between two gaps.
    text.push_str("chain 8 chr1 1179653 + 500000 500120 q|0.1 9000 - 0 120 4\n");
    text.push_str("10\t50\t70\n0\t50\t30\n10\n\n");
    for n in 0..240 {
        let all = sequences();
        let (name, size) = &all[match dice.below(4) {
            0 | 1 => 0,
            2 => 1,
            _ => dice.below(all.len() as u32) as usize,
        }];
        let start = match dice.below(6) {
            0 => dice.below(size.div_ceil(TILE)) * TILE,
            1 => 0,
            _ => dice.below(*size - 1),
        };
        let (mut r, mut q, mut blocks) = (start, 0, Vec::new());
        loop {
            let left = size - r;
            let bases = match dice.below(40) {
                0 => dice.below(3 * TILE),
                1 if !blocks.is_empty() => 0,
                2 => left,
                _ => 1 + dice.below(200),
            };
            let bases = bases.min(left).max(u32::from(blocks.is_empty()));
            let (dr, dq) = match dice.below(30) {
                0 => (dice.below(4 * TILE), dice.below(5000)),
                1 => (0, 0),
                2..=9 => (0, 1 + dice.below(90)),
                _ => (1 + dice.below(400), dice.below(3) * dice.below(300)),
            };
            r += bases;
            q += bases;
            if dr >= size - r || dice.below(25) == 0 {
                blocks.push(format!("{}", bases.max(1).min(bases + (size - r))));
                let more = bases.max(1).min(bases + (size - r)) - bases;
                (r, q) = (r + more, q + more);
                if more == 0 && bases == 0 {
                    // A chain never ends with an empty block at the very end.
                    blocks.pop();
                    let last = blocks.pop().unwrap();
                    let numbers: Vec<u32> = last.split('\t').map(|n| n.parse().unwrap()).collect();
                    (r, q) = (r - numbers[1], q - numbers[2]);
                    blocks.push(numbers[0].to_string());
                }
                break;
            }
            blocks.push(format!("{bases}\t{dr}\t{dq}"));
            (r, q) = (r + dr, q + dq);
        }
        let (strand, q_first, q_size) = (["+", "-"][n % 2], dice.below(999), q + 2000);
        let score = i64::from(dice.below(1000)) * 5_000_000_000 - 9;
        writeln!(
            text,
            "chain {score} {name} {size} + {start} {r} q|{}.1 {q_size} {strand} {q_first} {} {}",
            n % 3,
            q_first + q,
            n % 200 + 1
        )
        .unwrap();
        text.push_str(&blocks.join("\n"));
        text.push_str("\n\n");
        if n % 50 == 7 {
            text.push_str("# between chains\n#\n");
        }
    }
    text
}

/// An aligned stretch: start and end, and the start on the plus strand of the query.
struct Block {
    r: (u32, u32),
    q: u32,
}

struct Chain<'a> {
    header: Vec<&'a str>,
    blocks: Vec<Block>,
}

impl Chain<'_> {
    fn number(&self, field: usize) -> u32 {
        self.header[field].parse().unwrap()
    }
}

/// The chains of a text, block by block.
fn read(text: &str) -> Vec<Chain<'_>> {
    let mut chains: Vec<Chain> = Vec::new();
    let (mut r, mut q) = (0, 0);
    for line in text
        .lines()
        .filter(|line| !line.starts_with('#') && !line.is_empty())
    {
        if line.starts_with("chain") {
            let chain = Chain {
                header: line.split(' ').collect(),
                blocks: Vec::new(),
            };
            (r, q) = (chain.number(5), chain.number(10));
            chains.push(chain);
            continue;
        }
        let n = chains.len() - 1;
        let chain = &mut chains[n];
        let numbers: Vec<u32> = line.split('\t').map(|n| n.parse().unwrap()).collect();
        let plus = if chain.header[9] == "-" {
            chain.number(8) - q - numbers[0]
        } else {
            q
        };
        chain.blocks.push(Block {
            r: (r, r + numbers[0]),
            q: plus,
        });
        r += numbers.iter().take(2).sum::<u32>();
        q += numbers[0] + numbers.get(2).unwrap_or(&0);
    }
    chains
}

/// The lines of `query --all` for a place, and those of `--format blocks`, where
/// blocks that a tile cuts are one.
fn answer(
    chains: &[Chain],
    species: &str,
    place: &(String, u32, u32, String),
) -> (Vec<String>, Vec<String>) {
    let (name, start, end, label) = place;
    let mut covered = vec![false; (end - start) as usize];
    let mut found = Vec::new();
    for (n, chain) in chains.iter().enumerate() {
        let (from, to) = (chain.number(5), chain.number(6));
        if chain.header[2] != name || from >= *end || to <= *start {
            continue;
        }
        let mut cut: Vec<(u32, u32, u32)> = Vec::new();
        for block in &chain.blocks {
            let (a, b) = (block.r.0.max(*start), block.r.1.min(*end));
            if a < b {
                let q = if chain.header[9] == "-" {
                    block.q + block.r.1 - b
                } else {
                    block.q + a - block.r.0
                };
                covered[(a - start) as usize..(b - start) as usize].fill(true);
                cut.push((a, b, q));
            }
        }
        let aligned: u32 = cut.iter().map(|(a, b, _)| b - a).sum();
        let (q_start, q_end) = if aligned > 0 {
            (
                cut.iter().map(|c| c.2).min().unwrap(),
                cut.iter().map(|c| c.2 + c.1 - c.0).max().unwrap(),
            )
        } else {
            // Between the last block that ends before the place and the next behind it.
            let before = chain.blocks.iter().rfind(|b| b.r.1 <= *start).unwrap();
            let behind = chain.blocks.iter().find(|b| b.r.0 >= *end).unwrap();
            let size = |b: &Block| b.r.1 - b.r.0;
            if chain.header[9] == "-" {
                (behind.q + size(behind), before.q)
            } else {
                (before.q + size(before), behind.q)
            }
        };
        let score: i64 = chain.header[1].parse().unwrap();
        found.push((aligned == 0, -score, n, aligned, q_start, q_end, cut));
    }
    found.sort_by_key(|hit| (hit.0, hit.1, hit.2));
    let covered = covered.iter().filter(|&&base| base).count();
    let aligning = found.iter().filter(|hit| !hit.0).count();
    let (mut lines, mut blocks) = (Vec::new(), Vec::new());
    for (gap, _, n, aligned, q_start, q_end, cut) in &found {
        let h = &chains[*n].header;
        let state = if *gap { "gap" } else { "aligned" };
        lines.push(format!(
            "{name}\t{start}\t{end}\t{label}\t{species}\t{state}\t{aligned}\t{covered}\t{aligning}\t{}\t{}\t{}\t{q_start}\t{q_end}\t{}",
            h[12], h[1], h[7], h[9]
        ));
        for (a, b, q) in cut {
            blocks.push(format!(
                "{name}\t{a}\t{b}\t{label}\t{species}\t{}\t{q}\t{}\t{}\t{}\t{}",
                h[7],
                q + b - a,
                h[9],
                h[12],
                h[1]
            ));
        }
    }
    if found.is_empty() {
        lines.push(format!(
            "{name}\t{start}\t{end}\t{label}\t{species}\tnone\t0\t0\t0\t.\t.\t.\t.\t.\t."
        ));
    }
    (lines, blocks)
}

/// The rows of a table for other programs: together they are the chains, and each
/// tells where it is and which gap is before it.
fn rows_are_as_documented(path: &Path, chains: &[Chain]) {
    type Row = (i64, i32, [i64; 4], i32, bool, Vec<(u32, u32, u32)>);
    let table = Table::open(path).unwrap();
    let mut rows: Vec<Row> = Vec::new();
    for group in table.groups() {
        let all = group.all();
        let number = |column| group.numbers(column, &all).unwrap();
        let places = [Column::RStart, Column::QStart, Column::RGap, Column::QGap].map(number);
        let (chain, tile, goes_on) = (
            number(Column::Chain),
            group.tiles(&all).unwrap(),
            group.continues(&all).unwrap(),
        );
        let (aligned, lists) = (group.aligned(&all).unwrap(), group.lists(&all).unwrap());
        for n in 0..group.len() {
            let blocks = lists
                .row(n)
                .map(|b| (b.size, b.gap_reference, b.gap_query))
                .collect();
            rows.push((
                chain[n],
                tile[n],
                places.each_ref().map(|p| p[n]),
                aligned[n],
                goes_on[n],
                blocks,
            ));
        }
    }
    rows.sort_by_key(|row| (row.0, row.1));
    assert!(rows.chunk_by(|a, b| a.0 == b.0).count() == chains.len());
    for (rows, chain) in rows.chunk_by(|a, b| a.0 == b.0).zip(chains) {
        // The end of the last block, and the gap that follows it.
        let (mut r, mut q) = (i64::from(chain.number(5)), i64::from(chain.number(10)));
        let mut gap = (0, 0);
        for (n, (_, tile, [r_start, q_start, r_gap, q_gap], aligned, goes_on, blocks)) in
            rows.iter().enumerate()
        {
            assert!(*tile == rows[0].1 + n as i32);
            assert!((*r_start, *q_start, *r_gap, *q_gap) == (r + gap.0, q + gap.1, gap.0, gap.1));
            assert!(blocks.iter().map(|b| b.0 as i32).sum::<i32>() == *aligned);
            for (size, dr, dq) in blocks {
                (r, q) = (r + gap.0 + i64::from(*size), q + gap.1 + i64::from(*size));
                gap = (i64::from(*dr), i64::from(*dq));
            }
            assert!(!goes_on || gap == (0, 0) && r == (i64::from(*tile) + 1) * i64::from(TILE));
        }
        assert!((r, gap) == (i64::from(chain.number(6)), (0, 0)));
    }
}

fn lines(bytes: Vec<u8>) -> Vec<String> {
    String::from_utf8(bytes)
        .unwrap()
        .lines()
        .map(str::to_owned)
        .collect()
}

/// Joins lines of blocks that a tile has cut in two.
fn joined(lines: Vec<String>) -> Vec<String> {
    let mut all: Vec<Vec<String>> = Vec::new();
    for line in lines {
        let next: Vec<String> = line.split('\t').map(str::to_owned).collect();
        if let Some(last) = all.last_mut()
            && last[2] == next[1]
            && next[1].parse::<u32>().unwrap() % TILE == 0
            && (last[0] == next[0] && last[3..6] == next[3..6] && last[8..] == next[8..])
            && (last[7] == next[6] || last[6] == next[7])
        {
            last[2] = next[2].clone();
            if last[7] == next[6] {
                last[7] = next[7].clone()
            } else {
                last[6] = next[6].clone()
            }
            continue;
        }
        all.push(next);
    }
    all.iter().map(|line| line.join("\t")).collect()
}

#[test]
fn tables_give_the_text_back_and_answer_like_it() {
    let dir = Dir::new("table");
    let texts = [("ab-1", chains(1)), ("c.2", chains(2)), ("z_3", chains(3))];
    for (n, (species, text)) in texts.iter().enumerate() {
        fs::write(dir.0.join("in.chain"), text).unwrap();
        dir.done(
            &format!(
                "-t {} convert --to table --species {species} -c in.chain -o store",
                1 + 3 * n
            ),
            None,
        );
        dir.done(
            &format!("convert --to chain --species {species} -c store -o back.zst"),
            None,
        );
        assert!(
            dir.text("back.zst").1 == text.as_bytes(),
            "{species} comes back"
        );
    }
    let said = dir.error("convert --to chain -c store", None);
    assert!(said.contains("choose one with --species: ab-1, c.2, z_3"));
    // The same file for any number of threads, and as a file alone.
    fs::write(dir.0.join("in.chain"), &texts[0].1).unwrap();
    dir.done("-t 7 convert --to table -o alone.parquet", Some("in.chain"));
    let table = fs::read(dir.0.join("store/sp=ab-1/chains.parquet")).unwrap();
    assert!(fs::read(dir.0.join("alone.parquet")).unwrap() == table);
    assert!(dir.done("convert --to chain -c alone.parquet", None) == texts[0].1.as_bytes());

    rows_are_as_documented(&dir.0.join("alone.parquet"), &read(&texts[0].1));

    // A file beside the species is none of them.
    fs::write(dir.0.join("store/sp=notes.txt"), "mm39 is from UCSC").unwrap();

    // The sizes of some sequences are those that all together have, also if only one
    // species has a chain there or a group of rows is on many of them.
    let store = Store::open(&dir.0.join("store"), None).unwrap();
    let known: BTreeMap<Vec<u8>, u32> = store.sequences().unwrap().into_iter().collect();
    let names: Vec<Vec<u8>> = sequences()
        .into_iter()
        .map(|(name, _)| name.into_bytes())
        .collect();
    assert!(known.len() < names.len() && known.len() > 100);
    let all = names.iter().map(Vec::as_slice).chain([&b"none"[..], b""]);
    assert!(store.sizes_of(all).unwrap() == known);
    for name in &names {
        let found = store.sizes_of([name.as_slice()]).unwrap();
        assert!(found.get(name) == known.get(name) && found.len() < 2);
    }
    drop(store);

    // Places at the borders of tiles, of every length, and some that are whole
    // sequences or not on the reference.
    let mut dice = Dice(9);
    let mut places: Vec<(String, u32, u32)> = vec![
        ("chr1".to_owned(), 0, 9 * TILE + 5),
        ("none".to_owned(), 3, 70),
        ("chr1".to_owned(), 500_020, 500_109),
    ];
    for _ in 0..400 {
        let border = (1 + dice.below(8)) * TILE;
        let length = [1, 2, 60, 3000, 2 * TILE][dice.below(5) as usize];
        places.push((
            "chr1".to_owned(),
            border - dice.below(3),
            border + dice.below(3) + 1,
        ));
        let start = dice.below(9 * TILE);
        places.push(("chr1".to_owned(), start, (start + length).min(9 * TILE + 5)));
    }
    places.extend(
        sequences()
            .into_iter()
            .skip(1)
            .map(|(name, size)| (name, 0, size)),
    );
    let places: Vec<(String, u32, u32, String)> = places
        .into_iter()
        .enumerate()
        .map(|(n, (name, a, b))| (name, a, b, format!("p{n}")))
        .collect();
    let bed: String = places
        .iter()
        .map(|(name, a, b, n)| format!("{name}\t{a}\t{b}\t{n}\t0\t+\n"))
        .collect();
    fs::write(dir.0.join("places.bed"), format!("track name=x\n#\n{bed}")).unwrap();

    let read: Vec<(&str, Vec<Chain>)> = texts
        .iter()
        .map(|(species, text)| (*species, read(text)))
        .collect();
    let (mut all, mut best, mut blocks, mut matrix) =
        (Vec::new(), Vec::new(), Vec::new(), Vec::new());
    for place in &places {
        let mut line = format!("{}\t{}\t{}\t{}", place.0, place.1, place.2, place.3);
        for (species, chains) in &read {
            let (some, cut) = answer(chains, species, place);
            let fields: Vec<&str> = some[0].split('\t').collect();
            write!(
                line,
                "\t{}",
                if fields[5] == "none" { "." } else { fields[7] }
            )
            .unwrap();
            best.push(some[0].clone());
            all.extend(some);
            blocks.extend(cut);
        }
        matrix.push(line);
    }
    let query = |options: &str| {
        let mut found = lines(dir.done(&format!("query -s store -b places.bed{options}"), None));
        assert!(
            found
                .remove(0)
                .starts_with("#r_name\tr_start\tr_end\tname\t")
        );
        found
    };
    for state in ["aligned", "gap", "none"] {
        assert!(
            all.iter()
                .filter(|line| line.contains(&format!("\t{state}\t")))
                .count()
                > 50,
            "{state}"
        );
    }
    assert!(query(" --all") == all);
    assert!(query("") == best);
    assert!(query(" -f matrix") == matrix);
    let found = query(" -f blocks --all");
    assert!(found.len() > blocks.len(), "some blocks are cut by tiles");
    let mut found = joined(found);
    found.sort();
    blocks.sort();
    assert!(found == blocks);

    // A last block of 0 bases, alone in its tile and its group of rows.
    let text =
        "chain 5 chr1 26214400 + 0 16777216 q 26214400 + 0 16777216 1\n16777206\t10\t10\n0\n\n";
    fs::write(dir.0.join("empty.chain"), text).unwrap();
    dir.done("convert --to table -c empty.chain -o empty.parquet", None);
    let found = dir.done("query -s empty.parquet -r chr1:1-100 -f chain", None);
    assert!(found == text.as_bytes());

    // Whole chains, and a region as browsers write it.
    let found = dir.done(
        "query -s store --species c.2 -r chr1:131,073-131,073 --all -f chain",
        None,
    );
    let wanted: Vec<&str> = texts[1]
        .1
        .split_inclusive("\n\n")
        .filter(|chain| {
            let header = chain
                .lines()
                .find(|line| line.starts_with("chain"))
                .unwrap();
            let fields: Vec<&str> = header.split(' ').collect();
            fields[2] == "chr1"
                && fields[5].parse::<u32>().unwrap() <= TILE
                && fields[6].parse::<u32>().unwrap() > TILE
        })
        .map(|chain| &chain[chain.find("chain ").unwrap()..])
        .collect();
    assert!(wanted.len() > 3 && String::from_utf8(found).unwrap() == wanted.concat());

    // Depth: every base of every sequence.
    let mut depth: BTreeMap<String, Vec<u32>> = BTreeMap::new();
    for (name, size) in sequences() {
        let mut sum = vec![0; size as usize];
        for (_, chains) in &read {
            let mut covered = vec![false; size as usize];
            for block in chains
                .iter()
                .filter(|c| c.header[2] == name)
                .flat_map(|c| &c.blocks)
            {
                covered[block.r.0 as usize..block.r.1 as usize].fill(true);
            }
            sum.iter_mut()
                .zip(covered)
                .for_each(|(sum, is)| *sum += u32::from(is));
        }
        depth.insert(name, sum);
    }
    let (mut runs, mut windows) = (Vec::new(), Vec::new());
    for (name, depth) in &depth {
        let mut start = 0;
        for run in depth.chunk_by(|a, b| a == b) {
            let end = start + run.len();
            if run[0] > 0 {
                runs.push(format!("{name}\t{start}\t{end}\t{}", run[0]));
            }
            start = end;
        }
        for (n, window) in depth.chunks(1000).enumerate() {
            let sum: u32 = window.iter().sum();
            if sum > 0 {
                let mean = f64::from(sum) / window.len() as f64;
                windows.push(format!(
                    "{name}\t{}\t{}\t{mean:.4}",
                    n * 1000,
                    n * 1000 + window.len()
                ));
            }
        }
    }
    assert!(runs.iter().any(|run| run.ends_with("\t3")));
    assert!(lines(dir.done("depth -s store", None)) == runs);
    assert!(lines(dir.done("-t 1 depth -s store -w 1000", None)) == windows);
    dir.done("depth -s store -r chr10 -o x.bedGraph.gz", None);
    let some: Vec<String> = runs
        .iter()
        .filter(|run| run.starts_with("chr10\t"))
        .cloned()
        .collect();
    assert!(lines(dir.text("x.bedGraph.gz").1) == some);

    #[cfg(feature = "sql")]
    {
        let sql = "SELECT r_name, r_start, r_end, 'p0', species, q_name, q_start, q_end, q_strand, id, score \
                   FROM blocks_at('chr1', 0, 1179653) ORDER BY species, chain, r_start";
        fs::write(dir.0.join("question.sql"), sql).unwrap();
        let mut found = lines(dir.done("sql -s store --memory 2GB", Some("question.sql")));
        assert!(found.remove(0).starts_with("r_name\tr_start\tr_end\t"));
        let mut found = joined(found);
        found.sort();
        let whole: Vec<String> = blocks
            .iter()
            .filter(|line| line.contains("\tp0\t"))
            .cloned()
            .collect();
        assert!(whole.len() > 500 && found == whole);
        fs::write(
            dir.0.join("question.sql"),
            "SELECT 1; SELECT species, count(*)::INT n, NULL x FROM chains GROUP BY 1 ORDER BY 1",
        )
        .unwrap();
        let found = lines(dir.done("sql -s store", Some("question.sql")));
        assert_eq!(
            found,
            [
                "species\tn\tx",
                "ab-1\t242\t.",
                "c.2\t242\t.",
                "z_3\t242\t."
            ]
        );
        assert!(
            dir.error("sql -s store --\nnonsense", None)
                .contains("syntax error")
        );
    }
}

#[test]
fn wrong_input_is_an_error_and_leaves_no_table() {
    let dir = Dir::new("table-errors");
    let good = "chain 5 chr1 300000 + 10 40 q 500 + 0 30 1\n10\t5\t5\n15\n\n";
    let tell = |text: &str, wanted: &str| {
        fs::write(dir.0.join("in.chain"), text).unwrap();
        let said = dir.error("convert --to table --species a -c in.chain -o bad", None);
        assert!(said.contains(wanted), "{said}");
        let left = fs::read_dir(dir.0.join("bad/sp=a")).unwrap().count();
        assert!(left == 0, "{wanted}: a file is left");
    };
    tell(&good.replace("15\n", "16\n"), "span");
    tell(&good.replace("300000", "39"), "size");
    tell(&good.replace(" 1\n", " 9999999999999999999\n"), "id");
    tell(
        &good.replace("chr1", "chr\u{e9}").replace('\u{e9}', "1\n"),
        "",
    );

    fs::write(dir.0.join("in.chain"), good).unwrap();
    dir.done("convert --to table --species a -c in.chain -o store", None);
    fs::write(dir.0.join("in.chain"), good.replace("300000", "300001")).unwrap();
    dir.done("convert --to table --species b -c in.chain -o store", None);
    fs::write(dir.0.join("same.bed"), "chr1\t5\t6\nchr1\t5\t5\n").unwrap();
    for (args, wanted) in [
        ("depth -s store", "different references"),
        (
            "query -s store --species a --bed same.bed",
            "same.bed, line 2: its end is not behind its start",
        ),
        (
            "query -s store --species a --strict-regions -r chr2",
            "chr2",
        ),
        ("query -s store --species a -r chr1:0-5", "counted from 1"),
        ("query -s store --species a -r chr1:01:5", "\"chr1:01:5\""),
        (
            "query -s store --species a,x -r chr1:1-5",
            "no species \"x\"",
        ),
        (
            "query -s store --species a/../sp=b -r chr1:1-5",
            "no species \"a/../sp=b\"",
        ),
        ("query -s store --species a,a -r chr1:1-5", "twice"),
        ("query -s store --species a", "--region or --bed"),
        ("query -s in.chain -r chr1:1-5", "chain table in.chain"),
        ("convert --to chain -c store", "different references"),
        (
            "convert --to table --species a/b -c in.chain -o store",
            "species name",
        ),
        ("convert --to table -c in.chain -o x.chain", ".parquet"),
        (
            "convert --to table --species a -c in.chain -o store --gzip",
            "--gzip",
        ),
        (
            "convert --to table -r in.chain -c in.chain -o x.parquet",
            "--reference",
        ),
        ("convert --to vcf -c in.chain", "--reference"),
        (
            "convert --to vcf -c in.chain -r in.chain -q in.chain --species a",
            "--species",
        ),
    ] {
        let said = dir.error(args, None);
        assert!(said.contains(wanted), "{args}: {said}");
    }
    // A table that cannot be opened is not the same as none.
    #[cfg(unix)]
    {
        let folder = dir.0.join("store/sp=loop");
        fs::create_dir(&folder).unwrap();
        std::os::unix::fs::symlink("chains.parquet", folder.join("chains.parquet")).unwrap();
        let said = dir.error("query -s store --species a,loop -r chr1:1-5", None);
        assert!(said.contains("sp=loop"), "{said}");
        assert!(!said.contains("no species"), "{said}");
    }
    // A table that is cut off, and one with another byte in it.
    let table = fs::read(dir.0.join("store/sp=a/chains.parquet")).unwrap();
    fs::write(dir.0.join("cut.parquet"), &table[..table.len() - 9]).unwrap();
    dir.error("convert --to chain -c cut.parquet", None);
    let mut other = table;
    other[9] ^= 1;
    fs::write(dir.0.join("other.parquet"), other).unwrap();
    let said = dir.error("convert --to chain -c other.parquet", None);
    assert!(said.contains("damaged"), "{said}");
}
