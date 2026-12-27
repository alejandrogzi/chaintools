// Copyright (c) 2026 Alejandro Gonzales-Irribarren <alejandrxgzi@gmail.com>
// Distributed under the terms of the Apache License, Version 2.0.

//! The net layer and the alignments made of it, against the files that the UCSC
//! programs made of the same net, and against what simple code finds in the text.
#![cfg(all(feature = "cli", feature = "table", feature = "gzip", feature = "zstd"))]

mod common;

use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Write as _;
use std::fs;
use std::path::Path;

use chaintools::seq::align::{Genomes, KENT_MAX_GAP, MafRow, write_maf_block};
use chaintools::seq::genome::Genome;
use chaintools::table::{
    Layer, NetInfo, NetLayerReader, Part, Place, Places, SegmentBuf, Store, Table, TableReader,
    Writer, layer_file, read_net_info,
};
use chaintools::{Block, ChainError, OwnedChain, Strand, StreamItem, StreamingReader, cut_chain};
use common::Dir;
use parquet::column::writer::ColumnCloseResult;
use parquet::file::properties::WriterProperties;
use parquet::file::reader::FileReader;
use parquet::file::serialized_reader::SerializedFileReader;
use parquet::file::writer::SerializedFileWriter;

const GENOMES: &str = "-r r.2bit -q q.2bit";
const PREFIXES: &str = "--reference-prefix ref. --query-prefix qry.";

/// A folder with the files of `tests/data/net`, and a store with both layers.
fn data(name: &str) -> Dir {
    let dir = Dir::new(name);
    for entry in fs::read_dir("tests/data/net").unwrap() {
        let entry = entry.unwrap();
        fs::copy(entry.path(), dir.0.join(entry.file_name())).unwrap();
    }
    dir.done("convert --to table --species a -c in.chain -o store", None);
    dir.done(
        "convert --to table --layer net --net-info net.tsv --species a -c net.chain -o store",
        None,
    );
    dir
}

fn chains(text: &[u8]) -> Vec<OwnedChain> {
    let mut reader = StreamingReader::new(text);
    let mut all = Vec::new();
    while let Some(header) = reader.next_header().unwrap() {
        let blocks = reader.read_blocks(header.offset).unwrap();
        all.push(header.into_chain(blocks));
    }
    all
}

fn place(name: &str, start: u32, end: u32) -> Place {
    Place {
        name: name.as_bytes().to_vec(),
        start,
        end,
    }
}

/// Every pair of aligned bases, on the strand of the chain.
fn pairs(chain: &OwnedChain) -> impl Iterator<Item = (u32, u32)> + '_ {
    let mut next = (chain.reference_start, chain.query_start);
    chain.blocks.iter().flat_map(move |block| {
        let (r, q) = next;
        next = (
            r + block.size + block.gap_reference,
            q + block.size + block.gap_query,
        );
        (0..block.size).map(move |n| (r + n, q + n))
    })
}

#[test]
fn the_maf_is_that_of_the_ucsc_programs() {
    let dir = data("net-maf");
    let wanted = fs::read(dir.0.join("net.maf")).unwrap();
    let blocks = wanted.split(|&byte| byte == b'\n');
    assert!(blocks.filter(|line| line.starts_with(b"a score=")).count() == 98);
    // The comments of the net are in the net layer, but not in the chain file.
    let is_comment = |line: &&[u8]| line.starts_with(b"#") && !line.starts_with(b"##maf");
    let lines = wanted.split_inclusive(|&byte| byte == b'\n');
    let (comments, bare): (Vec<&[u8]>, Vec<&[u8]>) = lines.partition(is_comment);
    let (comments, bare) = (comments.concat(), bare.concat());
    assert!(comments.len() > 100);
    for threads in [1, 4] {
        for (input, wanted) in [("-c net.chain", &bare), ("--layer net -c store", &wanted)] {
            let found = dir.done(
                &format!(
                    "-t {threads} convert --to maf --kent-compat {PREFIXES} {GENOMES} {input}"
                ),
                None,
            );
            assert!(found == *wanted, "{input}, {threads} threads");
        }
    }
    let found = dir.done(
        &format!("convert --to maf --kent-compat {PREFIXES} {GENOMES}"),
        Some("net.chain"),
    );
    assert!(found == bare, "from standard input");

    // The same from the library, sequence by sequence.
    let genomes = ["r.2bit", "q.2bit"].map(|name| Genome::open(dir.0.join(name)).unwrap());
    let genomes = Genomes {
        reference: &genomes[0],
        query: &genomes[1],
    };
    let net = NetLayerReader::of_species(&dir.0.join("store"), "a").unwrap();
    let mut text = b"##maf version=1 scoring=blastz\n".to_vec();
    for line in net.table().net_comments() {
        text.extend_from_slice(format!("{line}\n").as_bytes());
    }
    let mut levels = BTreeSet::new();
    for (name, size) in net.sequences().unwrap() {
        let whole = Place {
            name,
            start: 0,
            end: size,
        };
        for segment in net.segments(vec![whole], genomes, Some(KENT_MAX_GAP)) {
            let segment = segment.unwrap();
            levels.insert(segment.net.unwrap().net_level);
            let rows = [
                MafRow {
                    prefix: b"ref.",
                    name: &segment.reference_name,
                    start: segment.reference.start,
                    size: segment.reference.len() as u32,
                    strand: Strand::Plus,
                    sequence_size: segment.reference_size,
                    text: &segment.reference_row,
                },
                MafRow {
                    prefix: b"qry.",
                    name: &segment.query_name,
                    start: segment.query.start,
                    size: segment.query.len() as u32,
                    strand: segment.query_strand,
                    sequence_size: segment.query_size,
                    text: &segment.query_row,
                },
            ];
            write_maf_block(&mut text, segment.score, &rows);
        }
    }
    assert!(text == wanted, "from the library");
    assert_eq!(levels, BTreeSet::from([1, 2]));
}

/// `netools subset --split-on-rbest` keeps a gap in which it cuts at the end of a part,
/// before a block of 0 bases. The net layer has it, but no alignment made of it does.
/// Other chains that end like this are written as `chainToAxt` writes them.
#[test]
fn no_alignment_of_the_net_layer_ends_in_a_gap() {
    let dir = data("net-end-gap");
    // Where each begins, its strand, its blocks, and these without the end.
    let parts = [
        (10, '+', "40\t10\t0\n0", "40"),
        (60, '-', "20\t0\t2\n18\t2\t2\n0", "20\t0\t2\n18"),
        (100, '-', "30\t0\t7\n0", "30"),
        (130, '+', "10\t3\t0\n0\t0\t2\n0\t5\t0\n0", "10"),
        (200, '-', "25\t150\t0\n0", "25"),
        (400, '+', "0\t4\t0\n20", "0\t4\t0\n20"),
        (500, '+', "0\t4\t0\n0", ""),
    ];
    let mut info = "#chain\tid\tnet_level\tsyn_class\tis_rbest\tfill_score\n".to_owned();
    let (mut whole, mut ended) = (String::new(), String::new());
    for (n, (start, strand, blocks, bases)) in parts.into_iter().enumerate() {
        for (text, blocks) in [(&mut whole, blocks), (&mut ended, bases)] {
            let sum = |gap: usize| -> u32 {
                let numbers = blocks.lines().map(|line| line.split('\t'));
                let mut both = numbers.map(|mut all| (all.next(), all.nth(gap)));
                both.try_fold(0, |sum, (size, gap)| {
                    let gap = gap.map_or(0, |gap| gap.parse().unwrap());
                    Some(sum + size?.parse::<u32>().unwrap() + gap)
                })
                .unwrap()
            };
            let (r, q) = (start + sum(0), start + sum(1));
            if !blocks.is_empty() {
                writeln!(
                    text,
                    "chain 90 chrUn_x 3000 + {start} {r} chr1 3000 {strand} {start} {q} {n}\n{blocks}\n"
                )
                .unwrap();
            }
        }
        writeln!(info, "{n}\t{n}\t1\ttop\t1\t90").unwrap();
    }
    let write = |name: &str, text: &str| fs::write(dir.0.join(name), text).unwrap();
    write("whole.chain", &whole);
    write("ended.chain", &ended);
    write("whole.tsv", &info);
    write("all.bed", "chrUn_x\t0\t3000\n");
    dir.done(
        "convert --to table --layer net --net-info whole.tsv --species b -c whole.chain -o store",
        None,
    );
    dir.done(
        "convert --to table --species b -c whole.chain -o store",
        None,
    );

    let ends_in_gap = |text: &[u8]| {
        let text = String::from_utf8(text.to_vec()).unwrap();
        let rows = text.lines().filter(|line| line.starts_with("s "));
        let cigars = text.lines().filter(|line| line.contains("\tcg:Z:"));
        let cigars = cigars.map(|line| line.split('\t').find(|field| field.starts_with("cg")));
        rows.filter(|row| row.ends_with('-')).count()
            + cigars
                .filter(|cigar| cigar.unwrap().ends_with(['I', 'D']))
                .count()
    };
    for (format, in_file) in [
        // The part without a base has a row of the reference alone.
        ("maf", 5),
        ("maf --sort-reference --score-blocks", 5),
        ("maf --kent-compat", 4),
        ("paf", 5),
    ] {
        for places in ["", " --region chrUn_x", " --bed all.bed"] {
            let made = |from: &str| {
                dir.done(
                    &format!("convert --to {format}{places} {GENOMES} {from}"),
                    None,
                )
            };
            let layer = made("--layer net --species b -c store");
            assert_eq!(ends_in_gap(&layer), 0, "{format}{places}");
            assert!(layer == made("-c ended.chain"), "{format}{places}");
            let file = made("-c whole.chain");
            assert_eq!(ends_in_gap(&file), in_file, "{format}{places}");
            assert!(file == made("--species b -c store"), "{format}{places}");
        }
    }
    let back = dir.done("convert --to chain --layer net --species b -c store", None);
    assert_eq!(String::from_utf8(back).unwrap(), whole);

    // The same from the library, in new buffers and in the same one again.
    let genomes = ["r.2bit", "q.2bit"].map(|name| Genome::open(dir.0.join(name)).unwrap());
    let genomes = Genomes {
        reference: &genomes[0],
        query: &genomes[1],
    };
    let at = place("chrUn_x", 0, 3000);
    let net = NetLayerReader::of_species(&dir.0.join("store"), "b").unwrap();
    for max_gap in [None, Some(KENT_MAX_GAP)] {
        let segments = || net.segments(vec![at.clone()], genomes, max_gap);
        let all: Vec<_> = segments().map(Result::unwrap).collect();
        assert_eq!(all.len(), 6);
        assert!(all.iter().all(|segment| {
            !segment.reference_row.ends_with(b"-") && !segment.query_row.ends_with(b"-")
        }));
        let (mut again, mut buffer) = (segments(), SegmentBuf::default());
        for segment in &all {
            again.next_into(&mut buffer).unwrap().unwrap();
            assert_eq!(buffer, *segment);
        }
        assert!(again.next_into(&mut buffer).is_none());
    }
    let pieces = net.pieces(&at).unwrap();
    let pieces: Vec<_> = pieces.into_iter().map(|(chain, _)| chain.blocks).collect();
    let wanted = chains(ended.as_bytes()).into_iter();
    assert_eq!(pieces, wanted.map(|chain| chain.blocks).collect::<Vec<_>>());
}

/// No two chains of a net begin at one place, but those of other files can.
#[test]
fn alignments_with_the_same_start_are_in_the_order_of_axtsort() {
    let dir = data("net-ties");
    let wanted = fs::read(dir.0.join("ties.maf")).unwrap();
    let rows = wanted.split(|&byte| byte == b'\n');
    let starts = rows.filter(|line| line.starts_with(b"s ref."));
    let starts: Vec<(&[u8], &[u8])> = starts
        .map(|line| {
            let mut fields = line
                .split(|&byte| byte == b' ')
                .filter(|field| !field.is_empty());
            (fields.nth(1).unwrap(), fields.next().unwrap())
        })
        .collect();
    assert_eq!(starts.len(), 55);
    // Between two cuts there can be bases of one side alone.
    let sizes = [
        " 712 4 + 1000 AAGA\n",
        " 48 0 - 3000 ----\n",
        " 725 0 + 1000 ---\n",
    ];
    let text = String::from_utf8_lossy(&wanted);
    assert!(sizes.iter().all(|row| text.contains(row)));
    assert!(starts.windows(2).filter(|two| two[0] == two[1]).count() >= 10);
    dir.done("convert --to table -c ties.chain -o ties.parquet", None);
    for input in ["ties.chain", "ties.parquet"] {
        let options = "convert --to maf --kent-compat";
        let found = dir.done(&format!("{options} {PREFIXES} {GENOMES} -c {input}"), None);
        assert!(found == wanted, "{input}");
    }
}

#[test]
fn the_layer_keeps_the_chains_and_what_the_net_says() {
    let dir = data("net-layer");
    let text = fs::read(dir.0.join("net.chain")).unwrap();
    let back = dir.done("convert --to chain --layer net -c store", None);
    assert!(back == text);
    let raw = dir.done("convert --to chain -c store", None);
    assert!(raw == fs::read(dir.0.join("in.chain")).unwrap());

    let info = read_net_info(&fs::read(dir.0.join("net.tsv")).unwrap()).unwrap();
    let net = NetLayerReader::of_species(&dir.0.join("store"), "a").unwrap();
    let table = net.table().chains().unwrap();
    let wanted = chains(&text);
    assert!(table.len() == wanted.len() && info.chains.len() == wanted.len());
    assert!(info.comments.len() == 9 && net.table().net_comments().eq(info.comments.iter()));
    let info = info.chains;
    for (n, chain) in wanted.iter().enumerate() {
        assert!(table.get(n).unwrap().blocks == chain.blocks);
        assert_eq!((table.header(n).id, table.net(n).unwrap()), info[n]);
        assert_eq!(table.number(n), n as u32);
    }

    // A place has the parts of these, cut to it, and their information.
    let sequences = net.sequences().unwrap();
    let (name, size) = sequences.last().unwrap();
    assert_eq!((name.as_slice(), *size), (&b"chrUn_x"[..], 3000));
    let (start, end) = (size / 4, size / 4 * 3);
    let at = Place {
        name: name.clone(),
        start,
        end,
    };
    let mut parts: Vec<(Vec<(u32, u32)>, NetInfo)> = Vec::new();
    for (chain, (_, info)) in wanted.iter().zip(&info) {
        let there = pairs(chain).filter(|(r, _)| (start..end).contains(r));
        let there: Vec<_> = there.collect();
        if chain.reference_name == *name && !there.is_empty() {
            parts.push((there, *info));
        }
    }
    let found = net.pieces(&at).unwrap();
    let found: Vec<_> = found
        .iter()
        .map(|(c, i)| (pairs(c).collect(), *i))
        .collect();
    assert!(parts.len() > 1 && found == parts);

    // Every base has one at most, and the commands see them like those of chains.
    let mut depth: BTreeMap<String, BTreeSet<u32>> = BTreeMap::new();
    for chain in &wanted {
        let name = String::from_utf8(chain.reference_name.clone()).unwrap();
        let bases = depth.entry(name).or_default();
        for (r, _) in pairs(chain) {
            assert!(bases.insert(r), "two parts share a base");
        }
    }
    let covered: usize = depth.values().map(BTreeSet::len).sum();
    let count = |args: &str| -> u32 {
        let text = String::from_utf8(dir.done(args, None)).unwrap();
        let runs = text
            .lines()
            .map(|line| line.split('\t').collect::<Vec<_>>());
        runs.map(|run| {
            assert_eq!(run[3], "1");
            run[2].parse::<u32>().unwrap() - run[1].parse::<u32>().unwrap()
        })
        .sum()
    };
    assert_eq!(count("depth -s store --layer net") as usize, covered);
    assert_eq!(count("depth -s store"), {
        let raw = chains(&raw);
        let bases = raw
            .iter()
            .flat_map(|chain| pairs(chain).map(|(r, _)| (chain.reference_name.as_slice(), r)));
        bases.collect::<BTreeSet<_>>().len() as u32
    });
    let name = String::from_utf8(name.clone()).unwrap();
    let region = format!("{name}:{}-{end}", start + 1);
    let found = dir.done(
        &format!("query -s store --layer net -r {region} --all"),
        None,
    );
    let found = String::from_utf8(found).unwrap();
    let aligned = found
        .lines()
        .skip(1)
        .filter(|line| line.contains("\taligned\t"));
    assert_eq!(aligned.count(), parts.len());

    #[cfg(feature = "sql")]
    {
        let ask = |options: &str, question: &str| {
            fs::write(dir.0.join("question.sql"), question).unwrap();
            let text = dir.done(&format!("sql -s store{options}"), Some("question.sql"));
            let text = String::from_utf8(text).unwrap();
            text.lines().skip(1).map(str::to_owned).collect::<Vec<_>>()
        };
        let all = "SELECT chain, id, net_level, coalesce(net_type, '.'), is_rbest::INT, fill_score \
                   FROM chains ORDER BY chain";
        let lines = fs::read_to_string(dir.0.join("net.tsv")).unwrap();
        let lines: Vec<&str> = lines
            .lines()
            .filter(|line| !line.starts_with('#'))
            .collect();
        assert_eq!(ask(" --layer net", all), lines);
        let bases = "SELECT sum(r_end - r_start)::BIGINT FROM blocks";
        assert_eq!(ask(" --layer net", bases), [covered.to_string()]);
        // With places only what touches them.
        let numbers = "SELECT DISTINCT chain FROM blocks ORDER BY chain";
        let touching = |layer: &[OwnedChain], blocks: bool| -> Vec<String> {
            let some = layer.iter().enumerate().filter(|(_, chain)| {
                chain.reference_name == name.as_bytes()
                    && if blocks {
                        pairs(chain).any(|(r, _)| (start..end).contains(&r))
                    } else {
                        chain.reference_start < end && chain.reference_end > start
                    }
            });
            some.map(|(n, _)| n.to_string()).collect()
        };
        let raw = chains(&raw);
        for (options, layer) in [(" --layer net", &wanted), ("", &raw)] {
            let options = format!("{options} -r {region}");
            assert_eq!(ask(&options, numbers), touching(layer, true));
            let spans = "SELECT chain FROM chains ORDER BY chain";
            let found = touching(layer, false);
            assert!(found.len() < layer.len() && !found.is_empty());
            assert_eq!(ask(&options, spans), found);
        }
        assert_eq!(
            ask(&format!(" -r {region}"), "FROM places"),
            [format!("{name}\t{start}\t{end}\t.")]
        );
    }
}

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

/// Chains over several tiles, with their genomes: `r.fa` and `q.fa`.
fn long_chains(dir: &Dir) -> Vec<OwnedChain> {
    let mut dice = Dice(5);
    let mut genome = |file: &str, sizes: &[(&str, u32)]| {
        let mut text = String::new();
        for (name, size) in sizes {
            let bases = (0..*size).map(|_| char::from(b"ACGTacgtN"[dice.below(9) as usize]));
            writeln!(text, ">{name}\n{}", bases.collect::<String>()).unwrap();
        }
        fs::write(dir.0.join(file), text).unwrap();
    };
    genome("r.fa", &[("chr1", 600_000), ("chr2", 270_000)]);
    genome("q.fa", &[("x", 700_000), ("y", 500_000)]);
    let mut text = String::new();
    for n in 0..60 {
        let (r_name, r_size) = [("chr1", 600_000), ("chr2", 270_000)][n % 2];
        let (q_name, q_size) = [("x", 700_000), ("y", 500_000)][n / 2 % 2];
        let r_start = [131_072, 0, dice.below(r_size - 200)][n % 3];
        let q_start = dice.below(q_size / 2);
        let (mut r, mut q, mut blocks) = (r_start, q_start, String::new());
        loop {
            let size = [dice.below(90), dice.below(9000), 0][dice.below(9) as usize % 3];
            let size = size.max(u32::from(r == r_start));
            let gaps = [
                (0, 1),
                (3, 0),
                (0, 0),
                (150_000, 5),
                (0, 140),
                (120, 0),
                (9, 70),
            ];
            let (dr, dq) = gaps[dice.below(30) as usize % 7];
            if r + size + dr + 9001 > r_size || q + size + dq + 9001 > q_size || dice.below(80) == 0
            {
                let size = size.max(1);
                (r, q) = (r + size, q + size);
                writeln!(blocks, "{size}\n").unwrap();
                break;
            }
            writeln!(blocks, "{size}\t{dr}\t{dq}").unwrap();
            (r, q) = (r + size + dr, q + size + dq);
        }
        let strand = ["+", "-"][n / 4 % 2];
        writeln!(
            text,
            "chain {} {r_name} {r_size} + {r_start} {r} {q_name} {q_size} {strand} {q_start} {q} {}\n{blocks}",
            900 - n,
            n % 50 + 1
        )
        .unwrap();
    }
    // It ends at the end of a tile with a block of 0 bases, which is in the next.
    text += "chain 5 chr1 600000 + 262000 262144 x 700000 + 0 144 60\n144 0 0\n0\n\n";
    let text = text.replace("\n\n\n", "\n\n");
    fs::write(dir.0.join("in.chain"), &text).unwrap();
    chains(text.as_bytes())
}

#[test]
fn places_cut_chains_over_tiles_the_same_in_files_and_tables() {
    let dir = Dir::new("net-places");
    let all = long_chains(&dir);
    dir.done("convert --to table -c in.chain -o in.parquet", None);
    let genomes = ["r.fa", "q.fa"].map(|name| Genome::open(dir.0.join(name)).unwrap());

    // A whole table gives what its file gives, in every format.
    for options in [
        "maf",
        "maf --score-blocks --max-gap 20",
        "maf --kent-compat",
        "maf --sort-reference",
        "paf",
        "paf --left-align canonical --sort-reference",
    ] {
        let run = |input| {
            let text = dir.done(
                &format!("convert --to {options} -r r.fa -q q.fa -c {input}"),
                None,
            );
            assert!(text.len() > 500_000, "{} bytes", text.len());
            text
        };
        assert!(run("in.chain") == run("in.parquet"), "{options}");
    }

    let mut dice = Dice(3);
    let mut places = vec![
        place("chr1", 0, 600_000),
        place("chr1", 131_071, 131_073),
        place("chr1", 131_072, 262_144),
        place("chr2", 262_143, 270_000),
    ];
    for _ in 0..30 {
        let start = dice.below(269_000);
        let length = 1 + [dice.below(20), dice.below(3000), dice.below(200_000)][places.len() % 3];
        let name = ["chr1", "chr2"][places.len() / 3 % 2];
        places.push(place(name, start, (start + length).min(270_000)));
    }
    let reader = TableReader::open(&dir.0.join("in.parquet")).unwrap();
    for at in &places {
        let name = str::from_utf8(&at.name).unwrap();
        let region = format!("--region {name}:{}-{}", at.start + 1, at.end);
        let run = |options: &str, input: &str| {
            let text = dir.done(
                &format!("convert --to {options} {region} -r r.fa -q q.fa -c {input}"),
                None,
            );
            String::from_utf8(text).unwrap()
        };
        let maf = run("maf", "in.parquet");
        assert!(maf == run("maf", "in.chain"), "{region}");
        assert!(run("paf --max-gap 50", "in.parquet") == run("paf --max-gap 50", "in.chain"));

        // The pairs in the MAF are those of the chains, base for base.
        let mut wanted = Vec::new();
        for chain in all.iter().filter(|chain| chain.reference_name == at.name) {
            let there = pairs(chain).filter(|(r, _)| (at.start..at.end).contains(r));
            wanted.extend(there.map(|(r, q)| (chain.id, r, q)));
        }
        let mut found = Vec::new();
        let mut id = 0;
        let mut rows: Vec<Vec<&str>> = Vec::new();
        for line in maf.lines() {
            if let Some(header) = line.strip_prefix("a score=") {
                id = header.split("chain_id=").nth(1).unwrap().parse().unwrap();
                rows.clear();
            } else if line.starts_with("s ") {
                rows.push(line.split(' ').collect());
                if let [r_row, q_row] = &rows[..] {
                    let number = |text: &str| text.parse::<u32>().unwrap();
                    let (mut r, mut q) = (number(r_row[2]), number(q_row[2]));
                    let ends = (r + number(r_row[3]), q + number(q_row[3]));
                    for (row, start, genome) in [(r_row, r, &genomes[0]), (q_row, q, &genomes[1])] {
                        let mut bases = Vec::new();
                        let end = start + number(row[3]);
                        let (name, minus) = (row[1].as_bytes(), row[4] == "-");
                        genome
                            .read_stranded(name, start..end, minus, &mut bases)
                            .unwrap();
                        assert!(row[6].replace('-', "").as_bytes() == bases);
                        assert_eq!(genome.size(name), Some(number(row[5])));
                    }
                    for (a, b) in r_row[6].bytes().zip(q_row[6].bytes()) {
                        if a != b'-' && b != b'-' {
                            found.push((id, r, q));
                        }
                        r += u32::from(a != b'-');
                        q += u32::from(b != b'-');
                    }
                    assert_eq!((r, q), ends);
                }
            }
        }
        assert!(found == wanted, "{region}");
        // From the library, block for block: one that lies in two tiles is one again,
        // and one without bases at the end of the place is not lost.
        let parts = reader.chains(at).unwrap();
        let there = parts.iter();
        let there = there.flat_map(|part| pairs(part).map(|(r, q)| (part.id, r, q)));
        assert!(there.eq(wanted), "{region}");
        let some = all.iter().filter(|chain| chain.reference_name == at.name);
        let cut = some.filter_map(|chain| cut_chain(chain, at.start..at.end).unwrap());
        let cut: Vec<OwnedChain> = cut.collect();
        assert_eq!(format!("{parts:?}"), format!("{cut:?}"), "{region}");
    }

    // Places that touch are one place, so nothing is cut between them.
    let run = |bed: &str| {
        fs::write(dir.0.join("places.bed"), bed).unwrap();
        let args = "convert --to maf --bed places.bed -r r.fa -q q.fa -c";
        let text = dir.done(&format!("{args} in.parquet"), None);
        assert!(text == dir.done(&format!("{args} in.chain"), None));
        text
    };
    // In the middle of a block, so that every wrong cut shows.
    let long = all.iter().find(|chain| chain.blocks[0].size > 100).unwrap();
    let name = str::from_utf8(&long.reference_name).unwrap();
    let start = long.reference_start;
    let (middle, end) = (start + 50, start + 100);
    let whole = run(&format!("{name}\t{start}\t{end}\n"));
    let two = |from: u32| {
        run(&format!(
            "{name}\t{from}\t{end}\n{name}\t{start}\t{middle}\n"
        ))
    };
    assert!(whole == two(middle));
    assert!(whole != two(middle + 1));

    // Many places at once are joined, and come in the order of the reference.
    let bed: String = places
        .iter()
        .skip(4)
        .map(|at| {
            let name = str::from_utf8(&at.name).unwrap();
            format!("{name}\t{}\t{}\n", at.start, at.end)
        })
        .collect();
    fs::write(dir.0.join("places.bed"), bed).unwrap();
    let run = |options: &str| {
        let args = format!("convert --to {options} --bed places.bed -r r.fa -q q.fa");
        let text = dir.done(&format!("{args} -c in.parquet"), None);
        assert!(text == dir.done(&format!("{args} -c in.chain"), None));
        String::from_utf8(text).unwrap()
    };
    let mut one_by_one = Vec::new();
    for at in Place::joined(places.split_off(4)) {
        let name = str::from_utf8(&at.name).unwrap();
        let region = format!("--region {name}:{}-{}", at.start + 1, at.end);
        let args = format!("convert --to paf {region} -r r.fa -q q.fa -c in.parquet");
        one_by_one.extend(dir.done(&args, None));
    }
    assert!(run("paf").into_bytes() == one_by_one);
    let sorted = run("maf --kent-compat");
    let starts: Vec<(&str, u32)> = sorted
        .lines()
        .filter(|line| line.starts_with("s chr"))
        .map(|line| {
            let mut fields = line.split_whitespace().skip(1);
            (
                fields.next().unwrap(),
                fields.next().unwrap().parse().unwrap(),
            )
        })
        .collect();
    assert!(starts.len() > 100 && starts.is_sorted());
}

/// Places that end where a block or a chain begins, begin where one ends, or have
/// just its first or last base; also at the borders of tiles.
#[cfg(feature = "sql")]
#[test]
fn sql_has_what_touches_a_place_and_nothing_else() {
    let dir = Dir::new("net-sql-places");
    let all = long_chains(&dir);
    dir.done("convert --to table -c in.chain -o in.parquet", None);
    // Kind, chain, start and end; a block over the border of a tile is two.
    let mut rows: Vec<(&[u8], char, usize, u32, u32)> = Vec::new();
    for (n, chain) in all.iter().enumerate() {
        let name = chain.reference_name.as_slice();
        rows.push((name, 'c', n, chain.reference_start, chain.reference_end));
        let mut start = chain.reference_start;
        for block in &chain.blocks {
            let end = start + block.size;
            while start < end {
                let to = end.min((start / 131_072 + 1) * 131_072);
                rows.push((name, 'b', n, start, to));
                start = to;
            }
            start += block.gap_reference;
        }
    }
    let question = "SELECT 'b', chain, r_start, r_end FROM blocks UNION ALL \
                    SELECT 'c', chain, r_start, r_end FROM chains ORDER BY ALL";
    fs::write(dir.0.join("question.sql"), question).unwrap();
    let ask = |places: &[(&[u8], u32, u32)]| {
        let bed = places.iter().map(|(name, start, end)| {
            let name = std::str::from_utf8(name).unwrap();
            format!("{name}\t{start}\t{end}\n")
        });
        fs::write(dir.0.join("places.bed"), bed.collect::<String>()).unwrap();
        let found = dir.done("sql -s in.parquet --bed places.bed", Some("question.sql"));
        let touches = |row: &&(&[u8], char, usize, u32, u32)| {
            let mut places = places.iter();
            places.any(|(name, start, end)| *name == row.0 && row.3 < *end && row.4 > *start)
        };
        let mut wanted: Vec<_> = rows.iter().filter(touches).collect();
        wanted.sort_by_key(|(_, kind, n, start, end)| (kind, n, start, end));
        let lines = wanted
            .iter()
            .map(|(_, kind, n, start, end)| format!("{kind}\t{n}\t{start}\t{end}\n"));
        let found = String::from_utf8(found).unwrap();
        let (_, found) = found.split_once('\n').unwrap();
        assert_eq!(found, lines.collect::<String>(), "{places:?}");
        wanted.len()
    };
    let mut places = vec![
        (b"chr1".as_slice(), 131_071, 131_073),
        (b"chr2", 131_071, 131_072),
    ];
    let some = rows.iter().filter(|row| row.3 > 0).step_by(rows.len() / 5);
    for &(name, _, _, start, end) in some {
        let edges = [
            (start - 1, start),
            (start, start + 1),
            (end - 1, end),
            (end, end + 1),
        ];
        places.extend(edges.map(|(start, end)| (name, start, end)));
    }
    assert!(places.len() > 20);
    let found: usize = places.iter().map(|&place| ask(&[place])).sum();
    assert!(found > places.len());
    // What touches several places is there once.
    ask(&places);
}

#[test]
fn paf_lines_tell_what_the_maf_blocks_show() {
    let dir = data("net-paf");
    let run = |options: &str| {
        let args = format!("convert --to {options} {PREFIXES} {GENOMES} --layer net -c store");
        String::from_utf8(dir.done(&args, None)).unwrap()
    };
    let maf = run("maf --score-blocks --max-gap 30");
    assert!(maf.starts_with("##maf version=1 scoring=blastz\n"));
    // The other gap counts with `--kent-compat` too: more blocks, and only the ids and
    // the line of the version are not there.
    let kent = run("maf --kent-compat --max-gap 30");
    let rest = |maf: &str| -> Vec<String> {
        let lines = maf.lines().filter(|line| line.starts_with("s "));
        let words = lines.map(|line| line.split_whitespace().collect::<Vec<_>>().join(" "));
        words.collect()
    };
    let sorted = run("maf --score-blocks --max-gap 30 --sort-reference");
    assert!(rest(&kent) == rest(&sorted) && rest(&kent) != rest(&run("maf --kent-compat")));
    let paf = run("paf --max-gap 30");
    let blocks: Vec<&str> = maf.split("a score=").skip(1).collect();
    assert!(blocks.len() > 100 && blocks.len() == paf.lines().count());
    let mut minus = 0;
    for (block, line) in blocks.iter().zip(paf.lines()) {
        let lines: Vec<Vec<&str>> = block.lines().map(|l| l.split(' ').collect()).collect();
        let (score, id) = (lines[0][0], lines[0][1].strip_prefix("chain_id=").unwrap());
        let (r, q) = (&lines[1], &lines[2]);
        let number = |text: &str| text.parse::<u32>().unwrap();
        let (mut q_start, mut q_end) = (number(q[2]), number(q[2]) + number(q[3]));
        if q[4] == "-" {
            (q_start, q_end) = (number(q[5]) - q_end, number(q[5]) - q_start);
            minus += 1;
        }
        let columns: Vec<(u8, u8)> = r[6].bytes().zip(q[6].bytes()).collect();
        let ops = columns.iter().map(|(a, b)| match (a, b) {
            (b'-', _) => 'I',
            (_, b'-') => 'D',
            (a, b) if a.eq_ignore_ascii_case(b) => '=',
            _ => 'X',
        });
        let ops: Vec<char> = ops.collect();
        let matches = ops.iter().filter(|op| **op == '=').count();
        let runs = ops.chunk_by(|a, b| a == b);
        let cigar: String = runs.map(|run| format!("{}{}", run.len(), run[0])).collect();
        let wanted = format!(
            "{}\t{}\t{q_start}\t{q_end}\t{}\t{}\t{}\t{}\t{}\t{matches}\t{}\t255\tAS:i:{score}\tcg:Z:{cigar}\tci:i:{id}",
            q[1],
            q[5],
            q[4],
            r[1],
            r[5],
            r[2],
            number(r[2]) + number(r[3]),
            columns.len()
        );
        assert_eq!(line, wanted);
    }
    assert!(minus > 20);
    let moved = run("paf --max-gap 30 --left-align canonical");
    let differ = moved.lines().zip(paf.lines()).filter(|(a, b)| a != b);
    assert!(moved.lines().count() == blocks.len() && differ.count() > 0);
}

/// All that programs read from a table, as text.
fn all_of(path: &Path) -> Result<String, ChainError> {
    let reader = TableReader::open(path)?;
    let table = reader.table();
    let mut text = format!("{:?} {:?}\n", table.layer(), table.comments());
    let chains = table.chains()?;
    for n in 0..chains.len() {
        writeln!(text, "{:?} {:?}", chains.get(n)?, chains.net(n)).unwrap();
    }
    let sequences = reader.sequences()?;
    writeln!(text, "{sequences:?} {:?}", table.some_sizes()).unwrap();
    let places: Vec<Place> = sequences
        .into_iter()
        .map(|(name, size)| Place {
            name,
            start: size / 4,
            end: size / 2 + 1,
        })
        .collect();
    let hits = table.hits(&Places::new(&places), true)?;
    writeln!(
        text,
        "{:?} {:?} {:?}",
        hits.hits, hits.covered, hits.stretches
    )
    .unwrap();
    for place in &places {
        writeln!(text, "{:?}", reader.chains(place)?).unwrap();
    }
    Ok(text)
}

#[test]
fn a_changed_byte_is_an_error_or_changes_nothing() {
    let dir = Dir::new("net-damage");
    // Small, but with two groups of rows: a group ends after 128 tiles.
    let block = |size, gap_reference, gap_query| Block {
        size,
        gap_reference,
        gap_query,
    };
    for layer in [Layer::Chains, Layer::Net] {
        let mut writer = Writer::new(layer);
        writer.net_comments(vec!["# of the net".to_owned()]);
        let mut part = Part::default();
        part.comment(b"# chaintools.footer00000000");
        let mut infos = Vec::new();
        for n in 0..12_u32 {
            let (r_start, q_start) = (n * 9 * (1 << 17) + n, 40 * n);
            let gap = if n == 11 { 17_000_000 } else { 150_000 };
            let text = format!(
                "chain {n} c{} 40000000 + {r_start} {} q{n} 9000 - {q_start} {} {}\n",
                n / 9,
                r_start + gap + 35,
                q_start + 41,
                n + 5
            );
            let mut reader = StreamingReader::new(text.as_bytes());
            let Some(StreamItem::Header(header)) = reader.next_item().unwrap() else {
                panic!("a header");
            };
            let blocks = [block(20, gap, 0), block(10, 0, 6), block(5, 0, 0)];
            part.chain(&header, &blocks).unwrap();
            if layer == Layer::Net {
                infos.push(NetInfo {
                    net_level: [1, 2, 3, 4, u16::MAX][n as usize % 5],
                    syn_class: chaintools::table::SynClass::from_number(n as u8 % 5).unwrap(),
                    is_rbest: [None, Some(true), Some(false)][n as usize % 3],
                    fill_score: 7 * i64::from(n),
                });
                part.net(infos[n as usize]);
            }
        }
        writer.add(part);
        let path = dir.0.join("good.parquet");
        writer.finish(&path).unwrap();
        let good = fs::read(&path).unwrap();
        let wanted = all_of(&path).unwrap();
        assert!(wanted.contains("chaintools.footer00000000"));
        let found = Table::open(&path).unwrap().chains().unwrap();
        let found: Vec<NetInfo> = (0..found.len()).filter_map(|n| found.net(n)).collect();
        assert_eq!(found, infos);
        assert_eq!(Table::open(&path).unwrap().groups().len(), 2);
        assert!(good.len() < 20_000, "{} bytes", good.len());

        let bad = dir.0.join("bad.parquet");
        let (mut errors, mut same, mut not_seen) = (0, 0, Vec::new());
        let mut other = good.clone();
        for at in 0..good.len() {
            // A bit of every byte, and in the last part, the footer, also all bits.
            let all = (at > good.len() / 2).then_some(0xff);
            for change in std::iter::once(1_u8 << (at % 8)).chain(all) {
                other[at] ^= change;
                fs::write(&bad, &other).unwrap();
                other[at] = good[at];
                match std::panic::catch_unwind(|| all_of(&bad)) {
                    Ok(Ok(found)) => {
                        assert!(found == wanted, "{layer}: byte {at} ^ {change} is not seen");
                        same += 1;
                    }
                    Ok(Err(_)) => errors += 1,
                    Err(_) => panic!("{layer}: byte {at} ^ {change} is a panic"),
                }
                let verified = Table::open(&bad).and_then(|table| table.verify());
                if verified.is_ok() {
                    not_seen.push((at, change));
                }
            }
        }
        // What changes nothing is in columns that nobody asked for.
        assert!(same > 100 && errors > 10 * same, "{errors} {same}");
        assert!(not_seen.is_empty(), "{not_seen:?} of {}", good.len());
        for end in 0..good.len() {
            fs::write(&bad, &good[..end]).unwrap();
            assert!(all_of(&bad).is_err(), "{layer}: cut at {end}");
        }
        // DuckDB knows no checksums, so `sql` has to look at them before it asks.
        #[cfg(feature = "sql")]
        {
            let ask = format!("sql --layer {layer} -s");
            fs::write(dir.0.join("question.sql"), "SELECT count(*) FROM chains").unwrap();
            let question = Some("question.sql");
            let answer = dir.done(&format!("{ask} good.parquet"), question);
            let mut not_seen = 0;
            for at in (4..good.len()).step_by(good.len() / 20) {
                other[at] ^= 1;
                fs::write(&bad, &other).unwrap();
                other[at] = good[at];
                let output = dir.run(&format!("{ask} bad.parquet"), question);
                assert!(
                    !output.status.success() && output.stdout.is_empty(),
                    "{layer} {at}"
                );
                // Without the check the same damage gives an answer.
                let args = format!("{ask} bad.parquet --no-verify");
                not_seen += usize::from(dir.run(&args, question).stdout == answer);
            }
            assert!(not_seen > 5, "{layer}: {not_seen}");
        }
    }
}

/// Writes a table again with the same bytes of its columns, only without one of the
/// keys in its metadata.
fn write_without(key: &str, from: &Path, to: &Path) {
    let file = fs::File::open(from).unwrap();
    let reader = SerializedFileReader::new(file.try_clone().unwrap()).unwrap();
    let metadata = reader.metadata().file_metadata();
    let mut keys = metadata.key_value_metadata().unwrap().clone();
    let before = keys.len();
    keys.retain(|pair| pair.key != key);
    assert_eq!(keys.len() + 1, before);
    let properties = WriterProperties::builder().set_key_value_metadata(Some(keys));
    let schema = metadata.schema_descr().root_schema_ptr();
    let out = fs::File::create(to).unwrap();
    let mut out = SerializedFileWriter::new(out, schema, properties.build().into()).unwrap();
    for group in reader.metadata().row_groups() {
        let mut next = out.next_row_group().unwrap();
        for column in group.columns() {
            let column = ColumnCloseResult {
                bytes_written: column.compressed_size() as u64,
                rows_written: group.num_rows() as u64,
                metadata: column.clone(),
                bloom_filter: None,
                column_index: None,
                offset_index: None,
            };
            next.append_column(&file, column).unwrap();
        }
        next.close().unwrap();
    }
    out.close().unwrap();
}

#[test]
fn a_table_without_the_checksum_of_its_metadata_is_refused() {
    let dir = data("net-no-checksum");
    for (layer, name) in [("chains", "chains"), ("net", "net_chains")] {
        let path = dir.0.join(format!("store/sp=a/{name}.parquet"));
        let bad = dir.0.join("bad.parquet");
        write_without("chaintools.footer", &path, &bad);
        // Only the metadata is different: the columns are the same bytes.
        let (good, other) = (fs::read(&path).unwrap(), fs::read(&bad).unwrap());
        let columns = |bytes: &[u8]| {
            let length = bytes[bytes.len() - 8..bytes.len() - 4].try_into().unwrap();
            bytes.len() - 8 - u32::from_le_bytes(length) as usize
        };
        assert!(good[..columns(&good)] == other[..columns(&other)]);

        let error = all_of(&bad).unwrap_err().to_string();
        assert!(
            error.contains("its metadata has no checksum"),
            "{layer}: {error}"
        );
        let error = dir.error("query -s bad.parquet -r chr1", None);
        assert!(
            error.contains("its metadata has no checksum"),
            "{layer}: {error}"
        );
    }
}

#[test]
fn writers_at_the_same_time_leave_a_whole_table() {
    let dir = data("net-writers");
    let store = dir.0.join("store");
    let path = layer_file(&store, "a", Layer::Net).unwrap();
    let text = fs::read(dir.0.join("net.chain")).unwrap();
    let info = read_net_info(&fs::read(dir.0.join("net.tsv")).unwrap()).unwrap();
    let write = || {
        let mut writer = Writer::new(Layer::Net);
        let mut part = Part::default();
        let mut reader = StreamingReader::new(text.as_slice());
        while let Some(header) = reader.next_header().unwrap() {
            let blocks = reader.read_blocks(header.offset).unwrap();
            part.chain(&header, &blocks).unwrap();
        }
        info.chains.iter().for_each(|(_, info)| part.net(*info));
        writer.net_comments(info.comments.clone());
        writer.add(part);
        writer.finish(&path).unwrap();
    };
    write();
    let wanted = all_of(&path).unwrap();
    std::thread::scope(|scope| {
        for _ in 0..6 {
            scope.spawn(|| (0..10).for_each(|_| write()));
        }
        for _ in 0..60 {
            assert!(all_of(&path).unwrap() == wanted);
        }
    });
    let left = fs::read_dir(path.parent().unwrap()).unwrap();
    let mut left: Vec<_> = left.map(|entry| entry.unwrap().file_name()).collect();
    left.sort();
    assert_eq!(left, ["chains.parquet", "net_chains.parquet"]);
}

/// The same rule for every command: nothing is on a sequence without chains, and a
/// name that the reference does not have is an error, if the reference is known.
#[test]
fn a_sequence_without_chains_is_no_error_and_a_wrong_name_is() {
    let dir = data("net-regions");
    let genome = Genome::open(dir.0.join("r.2bit")).unwrap();
    let mut sizes = String::from("# name\tsize\n\n");
    let mut fasta = String::new();
    for (name, size) in genome.sequences().unwrap() {
        let name = str::from_utf8(name).unwrap();
        let mut bases = Vec::new();
        genome.read(name.as_bytes(), 0..size, &mut bases).unwrap();
        writeln!(fasta, ">{name}\n{}", str::from_utf8(&bases).unwrap()).unwrap();
        writeln!(sizes, "{name}\t{size}\t77\t60\t61").unwrap();
    }
    for (name, size) in [("empty", 500), ("HLA:01:01", 70)] {
        writeln!(fasta, ">{name}\n{}", "A".repeat(size)).unwrap();
        writeln!(sizes, "{name} {size}\r").unwrap();
    }
    // Longer than any that can have chains.
    writeln!(sizes, "long\t5000000000").unwrap();
    let write = |name: &str, text: &str| fs::write(dir.0.join(name), text).unwrap();
    write("r.fa", &fasta);
    write("r.sizes", &sizes);
    write("empty.bed", "empty\t20\t70\tx\n");
    write("wrong.bed", "chr1\t20\t70\tx\nwrong\t20\t70\ty\n");

    let sql = "SELECT(count(*))FROM(FROM\tblocks)";
    let mut commands = vec![
        // The command, its output without any chain, and whether it asks a store.
        ("query -s store", Some(1), true),
        ("query -s store --layer net -f matrix", Some(1), true),
        ("query -s store -f blocks", None, true),
        ("query -s store -f chain", None, true),
        ("depth -s store", None, true),
        ("depth -s store -w 7", None, true),
        ("convert --to paf -r r.fa -q q.2bit -c store", None, false),
        (
            "convert --to paf -r r.fa -q q.2bit -c in.chain",
            None,
            false,
        ),
        (
            "convert --to maf -r r.fa -q q.2bit --layer net -c store",
            None,
            false,
        ),
        (
            "convert --to maf --kent-compat -r r.fa -q q.2bit -c in.chain",
            None,
            false,
        ),
    ];
    if cfg!(feature = "sql") {
        commands.push(("sql -s store", None, true));
    }
    for (command, rows, asks) in commands {
        let end = if command.starts_with("sql") {
            format!(" {sql}")
        } else {
            String::new()
        };
        let run = |options: &str| {
            let output = dir.run(&format!("{command} {options}{end}"), None);
            let said = String::from_utf8(output.stderr).unwrap();
            let text = String::from_utf8(output.stdout).unwrap();
            (output.status.code().unwrap(), text, said)
        };
        let places = |place: &str| match (place.strip_suffix(".bed"), asks) {
            (Some(_), _) => format!("--bed {place}"),
            (None, _) => format!("--region {place}"),
        };
        // What is written if nothing is there, besides the line of a place.
        let nothing = |text: &str, place: Option<(&str, u32, u32, &str)>| {
            let mut lines: Vec<&str> = text.lines().collect();
            if let (Some((name, start, end, label)), Some(_)) = (place, rows) {
                let line = lines.pop().unwrap();
                assert!(
                    line.starts_with(&format!("{name}\t{start}\t{end}\t{label}\t")),
                    "{line}"
                );
                assert!(
                    line.contains("\tnone\t0\t0\t0\t.") || line.ends_with("\t."),
                    "{line}"
                );
            }
            let head = lines
                .iter()
                .all(|line| line.starts_with('#') || line.is_empty());
            assert!(
                head && lines.len() <= 3 || lines == ["count_star()", "0"],
                "{command}: {text}"
            );
        };

        // Sequences of the reference without any chain.
        for sizes in ["r.fa", "r.sizes"] {
            let known = if asks {
                format!(" --reference-sizes {sizes}")
            } else {
                String::new()
            };
            for (place, at) in [
                ("empty", ("empty", 0, 500, ".")),
                ("empty:21-70", ("empty", 20, 70, ".")),
                ("empty.bed", ("empty", 20, 70, "x")),
                ("HLA:01:01", ("HLA:01:01", 0, 70, ".")),
            ] {
                let options = format!("{}{known}", places(place));
                let (code, text, said) = run(&options);
                assert_eq!(code, 0, "{command} {options}: {said}");
                assert!(!said.contains("a sequence"), "{said}");
                nothing(&text, Some(at));
                let (code, text, said) = run(&format!("{options} --strict-regions"));
                assert_eq!((code, text.as_str()), (1, ""), "{command} {options}");
                assert!(
                    said.contains(&format!("on a sequence {:?}", at.0)),
                    "{said}"
                );
            }
            for place in ["wrong", "wrong:1-9", "wrong.bed"] {
                let options = format!("{}{known}", places(place));
                let (code, text, said) = run(&options);
                assert_eq!((code, text.as_str()), (1, ""), "{command} {options}");
                assert!(said.contains("no sequence \"wrong\""), "{said}");
            }
        }
        if asks {
            // Without the sizes it could be a place that is mistyped.
            let (code, text, said) = run("--region HLA:01:01");
            assert_eq!((code, text.as_str()), (1, ""), "{command}");
            assert!(said.contains("With --reference-sizes"), "{said}");
        }
        for wrong in [
            "chr1:abc-def",
            "chr1:9-2",
            "chr1:0-9",
            "chr1:7",
            "chr1:",
            ":1-5",
            "",
        ] {
            let (code, text, said) = run(&format!("--region={wrong}"));
            assert_eq!((code, text.as_str()), (1, ""), "{command} {wrong}");
            assert!(
                said.contains(&format!("{wrong:?}")),
                "{command} {wrong}: {said}"
            );
        }

        // One name with chains that is not hidden by one without.
        let whole = |options: &str| {
            let (code, text, said) = run(&format!("--region chr1{options}"));
            assert_eq!(code, 0, "{said}");
            (text, said.lines().count())
        };
        let (alone, silent) = whole(" --strict-regions");
        let known = if asks { " --reference-sizes r.fa" } else { "" };
        let (_, none, _) = run(&format!("--region empty{known}"));
        assert!(
            !alone.is_empty() && alone != none && silent == 0,
            "{command}: {alone}"
        );
        if !asks {
            assert_eq!(whole(" --region empty"), (alone, 0));
            continue;
        }
        assert_eq!(
            whole(" --region empty --region wrong"),
            (alone, 1),
            "{command}"
        );
        // The reference is not known: one word of warning.
        for (place, at) in [
            ("wrong", None),
            ("wrong:21-70", Some(("wrong", 20, 70, "."))),
        ] {
            let (code, text, said) = run(&places(place));
            assert_eq!((code, said.lines().count()), (0, 1), "{command}: {said}");
            assert!(said.contains("WARN") && said.contains("on a sequence \"wrong\""));
            nothing(&text, at);
            let (code, text, _) = run(&format!("{} --strict-regions", places(place)));
            assert_eq!((code, text.as_str()), (1, ""));
        }
    }

    // Nothing is counted behind the end of a sequence.
    let depth = |options: &str| {
        let output = dir.run(&format!("depth -s store -w 900 {options}"), None);
        let said = String::from_utf8(output.stderr).unwrap();
        (String::from_utf8(output.stdout).unwrap(), said)
    };
    let (whole, _) = depth("-r chrUn_x");
    assert!(whole.contains("\t2700\t3000\t"), "{whole}");
    let (longer, said) = depth("-r chrUn_x:1-9000");
    assert!(longer == whole && said.contains("beyond the end of the sequence, which has 3000"));
    // Also with the highest number that there is, which does not stand for the end.
    let last = dir.run("query -s store -r chrUn_x:4294967295-4294967295", None);
    let (text, said) = (String::from_utf8(last.stdout).unwrap(), last.stderr);
    assert!(text.contains("chrUn_x\t4294967294\t4294967295\t"), "{text}");
    assert!(String::from_utf8(said).unwrap().contains("beyond the end"));

    // The list of the sequences has to be one, and of this reference.
    for (text, wanted) in [
        ("chr1\t1000\nchr2\n", "x.sizes, line 2: "),
        ("chr1\t1000\nchr2\t-5\n", "x.sizes, line 2: "),
        ("chr1\t1000\nchr1\t1001\n", "line 2: another size for chr1"),
        ("# nothing\n", "x.sizes has no sequences"),
        (
            "chr10\t2999\n",
            "another reference than x.sizes: chr10 has 3000 bases for them and 2999",
        ),
    ] {
        write("x.sizes", text);
        let said = dir.error("query -s store -r chr10 --reference-sizes x.sizes", None);
        assert!(said.contains(wanted), "{said}");
    }
}

#[test]
fn wrong_input_is_an_error() {
    let dir = data("net-errors");
    let info = fs::read_to_string(dir.0.join("net.tsv")).unwrap();
    let write = |name: &str, text: &str| fs::write(dir.0.join(name), text).unwrap();
    let last = info.trim_end().rfind('\n').unwrap() + 1;
    write("short.tsv", &info[..last]);
    write("long.tsv", &format!("{info}82\t1\t1\ttop\t1\t5\n"));
    write("other.tsv", &info.replacen("\n0\t", "\n0\t1", 1));
    // Two chains over each other: nothing has cut them.
    let two = "chain 9 c 900 + 10 30 q 900 + 0 20 1\n20\n\n";
    write(
        "two.chain",
        &(two.to_owned() + &two.replace("10 30", "29 49")),
    );
    write(
        "two.tsv",
        "#chain\tid\tnet_level\tsyn_class\tis_rbest\tfill_score\n0\t1\t1\ttop\t1\t9\n1\t1\t1\ttop\t1\t9\n",
    );
    let some = fs::read_to_string(dir.0.join("in.chain")).unwrap();
    let some: Vec<&str> = some
        .lines()
        .find(|line| line.starts_with("chain "))
        .unwrap()
        .split(' ')
        .collect();
    let with = |strand: &str, r_size: u32| {
        let ends = format!("{r_size} {strand} 0 5 {} {} + 0 5 1", some[7], some[8]);
        format!("chain 9 {} {ends}\n5\n\n", some[2])
    };
    let r_size: u32 = some[3].parse().unwrap();
    write("minus.chain", &with("-", r_size));
    write("shorter.chain", &with("+", r_size - 1));
    fs::create_dir_all(dir.0.join("odd/sp=w")).unwrap();
    let from = dir.0.join("store/sp=a/net_chains.parquet");
    fs::copy(from, dir.0.join("odd/sp=w/chains.parquet")).unwrap();
    let table = "convert --to table --layer net --species b -o store";
    for (args, wanted) in [
        (
            "depth -s odd --species w".to_owned(),
            "it is of the layer `net`",
        ),
        (format!("{table} -c net.chain"), "--net-info"),
        (
            format!("{table} -c net.chain --net-info short.tsv"),
            "more chains",
        ),
        (
            format!("{table} -c net.chain --net-info long.tsv"),
            "83 chains, but the input has 82",
        ),
        (
            format!("{table} -c net.chain --net-info other.tsv"),
            "not of these chains",
        ),
        (
            format!("{table} -c two.chain --net-info two.tsv"),
            "c:11-30 of chain 1 and 30-49 of chain 1 overlap",
        ),
        (
            "convert --to table --net-info net.tsv --species b -c net.chain -o store".to_owned(),
            "--layer net",
        ),
        (
            format!("convert --to maf {GENOMES} --layer net -c net.chain"),
            "--layer",
        ),
        (
            format!("convert --to maf {GENOMES} -c store/sp=a/net_chains.parquet"),
            "--layer",
        ),
        (
            "depth -s store/sp=a/chains.parquet --layer net".to_owned(),
            "--layer",
        ),
        (
            "depth -s store --layer net --species z".to_owned(),
            "no species \"z\" with a net layer",
        ),
        (
            format!("convert --to paf {GENOMES} --kent-compat -c net.chain"),
            "--kent-compat is not for --to paf",
        ),
        (
            format!("convert --to maf {GENOMES} --left-align canonical -c net.chain"),
            "--left-align is not for --to maf",
        ),
        (
            format!("convert --to vcf {GENOMES} --bed net.tsv -c net.chain"),
            "--bed is not for --to vcf",
        ),
        (
            format!("convert --to vcf {GENOMES} -c store"),
            "reads chain files",
        ),
        (
            format!("convert --to maf {GENOMES} --region none -c store"),
            "none",
        ),
        // PAF has no reverse strand of the reference.
        (
            format!("convert --to paf {GENOMES} -c minus.chain"),
            "reverse strand",
        ),
        // The genome is longer than the chain says.
        (
            format!("convert --to maf {GENOMES} -c shorter.chain"),
            "but the genome has",
        ),
        // The genomes the other way round: neither names nor sizes fit.
        (
            "convert --to paf -r q.2bit -q r.2bit -c net.chain".to_owned(),
            "",
        ),
    ] {
        let said = dir.error(&args, None);
        assert!(said.contains(wanted), "{args}: {said}");
    }
    assert!(!dir.0.join("store/sp=b/net_chains.parquet").exists());
    assert_eq!(fs::read_dir(dir.0.join("store/sp=b")).unwrap().count(), 0);

    // The library looks at the layer of the file, not at its name.
    let store = dir.0.join("store");
    fs::create_dir_all(store.join("sp=d")).unwrap();
    for (from, to) in [("chains", "net_chains"), ("net_chains", "chains")] {
        let from = store.join(format!("sp=a/{from}.parquet"));
        fs::copy(from, store.join(format!("sp=d/{to}.parquet"))).unwrap();
    }
    assert!(NetLayerReader::of_species(&store, "d").is_err());
    for layer in [Layer::Chains, Layer::Net] {
        assert!(TableReader::of_species(&store, "a", layer).is_ok());
        assert!(TableReader::of_species(&store, "d", layer).is_err());
    }
    fs::remove_dir_all(store.join("sp=d")).unwrap();

    // A layer that only some species have is told.
    dir.done("convert --to table --species c -c in.chain -o store", None);
    let said = dir.run("depth -s store --layer net", None);
    assert!(said.status.success());
    assert!(String::from_utf8_lossy(&said.stderr).contains("left out: c"));
    let store = Store::open_layer(&dir.0.join("store"), Layer::Net, None).unwrap();
    assert_eq!(store.species.len(), 1);
}

/// Every command that writes a file, with an output that is one of its inputs.
#[test]
fn an_output_is_never_an_input() {
    let dir = data("same-file");
    let write = |name: &str, text: &str| fs::write(dir.0.join(name), text).unwrap();
    write("p.bed", "chr1\t0\t900\n");
    write("list.txt", "in.chain\nnet.chain\n");
    dir.done("convert --to table -c in.chain -o t.parquet", None);
    fs::hard_link(dir.0.join("in.chain"), dir.0.join("hard.chain")).unwrap();
    #[cfg(unix)]
    std::os::unix::fs::symlink("in.chain", dir.0.join("link.chain")).unwrap();
    let files = || -> BTreeMap<_, _> {
        let paths = fs::read_dir(&dir.0)
            .unwrap()
            .map(|entry| entry.unwrap().path());
        let more = fs::read_dir(dir.0.join("store/sp=a")).unwrap();
        let paths = paths.chain(more.map(|entry| entry.unwrap().path()));
        paths
            .map(|path| (path.clone(), fs::read(path).unwrap_or_default()))
            .collect()
    };
    let before = files();
    let mut refused = vec![
        "swap -c in.chain -o ./in.chain",
        "swap -c in.chain -o hard.chain",
        "filter -c net.chain in.chain -o in.chain",
        "filter -c in.chain -o hard.chain",
        "merge -c net.chain in.chain -o hard.chain",
        "merge -f list.txt -o list.txt",
        "bed --side query -c in.chain -o hard.chain",
        "bed --side query -f list.txt -o list.txt",
        "liftover --type 3 -c in.chain -b p.bed -o p.bed",
        "liftover --type 3 -c in.chain -b p.bed -o a -u hard.chain",
        "sort -c in.chain -o a --out-index hard.chain",
        "convert --to maf -r r.2bit -q q.2bit -c in.chain -o hard.chain",
        "convert --to maf -r r.2bit -q q.2bit -c in.chain -o r.2bit",
        "convert --to paf -r r.2bit -q q.2bit -c in.chain -o q.2bit",
        "convert --to vcf -r r.2bit -q q.2bit -c in.chain -o r.2bit",
        "convert --to bam -r r.2bit -q q.2bit -c in.chain -o r.2bit",
        "convert --to maf -r r.2bit -q q.2bit -c in.chain --bed p.bed -o p.bed",
        "convert --to maf -r r.2bit -q q.2bit -c store --layer net -o store/sp=a/net_chains.parquet",
        "convert --to chain -c t.parquet -o t.parquet",
        "query -s t.parquet -b p.bed -o p.bed",
        "query -s store -r chr1 -o store/sp=a/chains.parquet",
        "depth -s t.parquet -b p.bed -o p.bed",
        "antirepeat -r r.2bit -q q.2bit -c in.chain -o hard.chain",
        "antirepeat -r r.2bit -q q.2bit -c in.chain -o r.2bit",
        "score -r r.2bit -q q.2bit -c in.chain -o in.chain",
        "score -r r.2bit -q q.2bit -c in.chain -o q.2bit",
    ];
    if cfg!(unix) {
        refused.push("filter -c in.chain -o link.chain");
        refused.push("swap -c link.chain -o hard.chain");
    }
    if cfg!(feature = "sql") {
        refused.push("sql -s t.parquet -b p.bed -o p.bed SELECT(1)");
        refused.push("sql -s t.parquet -o t.parquet SELECT(1)");
    }
    for args in refused {
        let said = dir.error(args, None);
        assert!(
            said.contains(" must not be the same path as "),
            "{args}: {said}"
        );
        assert!(files() == before, "{args} changed a file");
    }

    // `sort` has read all before it writes, and a device is no file.
    let sorted = dir.done("sort -S query -c in.chain", None);
    dir.done("sort -S query -c in.chain -o in.chain", None);
    assert!(sorted.len() > 1000 && fs::read(dir.0.join("in.chain")).unwrap() == sorted);
    if cfg!(unix) {
        dir.done("filter -c /dev/null -o /dev/null", None);
        assert!(dir.done("filter -c in.chain -o /dev/stdout", None) == sorted);
    }
}
