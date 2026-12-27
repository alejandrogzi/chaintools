// Copyright (c) 2026 Alejandro Gonzales-Irribarren <alejandrxgzi@gmail.com>
// Distributed under the terms of the Apache License, Version 2.0.

//! The commands with compressed files, and with more text than is worked on at once.
#![cfg(all(feature = "cli", feature = "gzip", feature = "zstd"))]

mod common;

use std::fmt::Write as _;
use std::fs::{self, File};
use std::io::Read;
use std::path::Path;

use chaintools::io::pack::Format;
use common::Dir;

/// About 4 MB of chains; every seventh has no id, so that its id depends on all before.
fn chains() -> String {
    let mut text = String::from("##matrix=16 91\n");
    for n in 1..=70_000u32 {
        let (score, start, id) = (n * 7_919 % 100_003, n * 31 % 900_000, n + 500_000);
        let id = if n % 7 == 0 {
            String::new()
        } else {
            format!(" {id}")
        };
        let (t, q, end) = (n % 5, n % 3, start + 47);
        writeln!(
            text,
            "chain {score} chr{t} 1000000 + {start} {end} q{q} 2000000 - {start} {}{id}",
            end + 3
        )
        .unwrap();
        text.push_str("30\t2\t5\n15\n\n");
    }
    text
}

#[test]
fn outputs_are_what_their_names_say_and_inputs_what_they_are() {
    let dir = Dir::new("names");
    fs::write(dir.0.join("in.chain"), chains()).unwrap();
    for command in ["filter -c", "sort -c", "swap -c", "bed --side query -c"] {
        let name = command.split(' ').next().unwrap();
        let plain = dir.done(&format!("-t 1 {command} in.chain"), None);
        assert!(plain.len() > 2_000_000);
        for (file, format) in [
            ("x", Format::Plain),
            ("x.gz", Format::Bgzf),
            ("x.bgz", Format::Bgzf),
            ("x.zst", Format::Zstd),
        ] {
            let out = if name == "bed" { "-o" } else { "--out-chain" };
            dir.done(&format!("-t 4 {command} in.chain {out} {file}"), None);
            assert!(
                dir.text(file) == (format, plain.clone()),
                "{name} to {file}"
            );
        }
        let stdout = dir.done(&format!("-t 4 {command} in.chain --gzip"), None);
        assert!(
            stdout == fs::read(dir.0.join("x.gz")).unwrap(),
            "{name} --gzip"
        );
        dir.done(
            &format!("{command} in.chain --compress none -o x.zst"),
            None,
        );
        assert!(
            dir.text("x.zst") == (Format::Plain, plain),
            "{name} --compress none"
        );
    }

    fs::write(dir.0.join("empty.gz"), "").unwrap();
    dir.error("stats -c empty.gz", None);

    // Compressed under a name that does not say so, and on standard input.
    for method in ["gzip", "zstd"] {
        dir.done(
            &format!("merge -c in.chain -o hidden --compress {method}"),
            None,
        );
        assert!(dir.text("hidden").0 != Format::Plain);
        let sorted = dir.done("sort -c in.chain", None);
        assert!(
            dir.done("sort -c hidden", None) == sorted
                && dir.done("sort", Some("hidden")) == sorted
        );
        // Cut off, it is an error and no shorter result.
        let whole = fs::read(dir.0.join("hidden")).unwrap();
        for length in [whole.len() / 2, whole.len() - 20] {
            fs::write(dir.0.join("cut"), &whole[..length]).unwrap();
            for command in ["filter", "sort", "stats", "split -o parts"] {
                dir.error(&format!("{command} -c cut"), None);
                dir.error(command, Some("cut"));
            }
        }
    }
}

/// `netools subset --split-on-rbest` ends a part in the gap in which it cut, with a last
/// block of 0 bases. The gap counts there, the block does not.
#[test]
fn a_chain_can_begin_or_end_in_a_gap() {
    let dir = Dir::new("end-gap");
    let write = |name: &str, first: &str| {
        let second = "chain 50 r 200 + 60 110 q 200 - 50 100 2\n50\n\n";
        fs::write(dir.0.join(name), format!("{first}\n\n{second}")).unwrap();
    };
    write(
        "gap",
        "chain 40 r 200 + 10 60 q 200 - 10 50 1\n40\t10\t0\n0",
    );
    write("base", "chain 40 r 200 + 10 50 q 200 - 10 50 1\n40");
    let exon = |name, start, size| {
        let end = start + size;
        format!("{name}\t{start}\t{end}\tx\t0\t+\t{start}\t{end}\t0,0,0\t1\t{size},\t0,\n")
    };
    let bed = exon("r", 45, 20) + &exon("q", 145, 10);
    fs::write(dir.0.join("in.bed"), bed).unwrap();
    let text = |args: &str| String::from_utf8(dir.done(args, None)).unwrap();

    let gaps = |name: &str| {
        let stats = text(&format!("stats -c {name}"));
        let value = |key: &str| {
            let mut lines = stats.lines().filter_map(|line| line.split_once('\t'));
            lines.find(|line| line.0 == key).unwrap().1.to_owned()
        };
        [
            "blocks",
            "aligned_pair_bp",
            "reference_gap_bp",
            "query_gap_bp",
        ]
        .map(value)
    };
    assert_eq!(gaps("gap"), ["2", "90", "10", "0"]);
    assert_eq!(gaps("base"), ["2", "90", "0", "0"]);
    let chains = text("stats -c gap --by-sequence");
    assert!(
        chains.contains("\t1\t40\t40\t50\t40\t1\t80.00%\t10\t0\t10\n"),
        "{chains}"
    );
    let coverage = "coverage --intervals in.bed --feature exon --chains";
    for side in ["reference", "query"] {
        let of = |name: &str| text(&format!("{coverage} {name} --side {side}"));
        assert_eq!(of("gap"), of("base"));
    }
    // All but the gaps are the same.
    let compare = |pair: &str| text(&format!("compare {pair}"));
    let (found, wanted) = (compare("-a gap -b base"), compare("-a base -b base"));
    let no_gaps = |text: &str| text.split("\nGAPS").next().unwrap().to_owned();
    assert!(wanted.contains("\nshared_pair_bp\t90\n"), "{wanted}");
    assert_eq!(no_gaps(&found), no_gaps(&wanted));

    // The other way round it can begin in one.
    dir.done("swap -c gap -o swapped", None);
    let swapped = String::from_utf8(dir.text("swapped").1).unwrap();
    assert!(swapped.contains("\n0\t0\t10\n40\n"), "{swapped}");
    assert_eq!(gaps("swapped"), ["2", "90", "0", "10"]);
    dir.done("swap -c base -o straight", None);
    let found = compare("-a swapped -b straight");
    let wanted = compare("-a straight -b straight");
    assert_eq!(no_gaps(&found), no_gaps(&wanted));

    // BED has the blocks at the ends of a line.
    for side in ["reference", "query"] {
        for (gap, base) in [("gap", "base"), ("swapped", "straight")] {
            let bed = |name: &str| text(&format!("bed --side {side} -c {name}"));
            assert_eq!(bed(gap), bed(base), "{side} of {gap}");
        }
    }
    assert!(text("bed --side reference --spanned -c gap").starts_with("r\t10\t60\t"));

    // An empty block at another place is an error still, and a chain without a base.
    for blocks in [
        "0\t50\t40\n0",
        "20\t10\t0\n0\t0\t0\n20",
        "20\t10\t0\n0\t0\t0\n20\t0\t0\n0",
    ] {
        write(
            "bad",
            &format!("chain 40 r 200 + 10 60 q 200 - 10 50 1\n{blocks}"),
        );
        let coverage = format!("{coverage} bad --side query");
        for args in ["stats -c bad", &coverage, "compare -a bad -b bad"] {
            let error = dir.error(args, None);
            assert!(error.contains("empty alignment block"), "{args}: {error}");
        }
    }
}

#[test]
fn several_outputs_errors_and_contradictions() {
    let dir = Dir::new("several");
    let mut text = chains();
    fs::write(dir.0.join("in.chain"), &text).unwrap();
    dir.done("split -c in.chain --files 3 -o parts --compress zstd", None);
    let parts = (1..=3).map(|n| {
        let (format, part) = dir.text(&format!("parts/chains/part.0000{n}.in.chain.zst"));
        assert_eq!(format, Format::Zstd);
        part
    });
    assert!(parts.collect::<Vec<_>>().concat() == text.as_bytes());

    fs::write(dir.0.join("in.bed"), "chr1\t31\t61\nchr9\t1\t2\n").unwrap();
    dir.done(
        "liftover -c in.chain -b in.bed --type 3 --multiple -o yes.bgz -u no.zst",
        None,
    );
    assert!(dir.text("yes.bgz").0 == Format::Bgzf);
    assert!(dir.text("no.zst") == (Format::Zstd, b"# Deleted in new\nchr9\t1\t2\n".to_vec()));

    // A chain longer than what is worked on at once, behind as many comments.
    let (blocks, n) = ("10\t3\t1\n".repeat(400_000), 400_000);
    let (t, q) = (n * 13 + 10, n * 11 + 10);
    let long = format!("chain 9 chr1 9000000 + 0 {t} q1 9000000 + 0 {q} 1\n{blocks}10\n\n");
    let long = "# a comment\n".repeat(120_000) + &long;
    fs::write(dir.0.join("long.chain"), &long).unwrap();
    dir.done("-t 4 swap -c long.chain -o back.chain", None);
    assert!(dir.done("-t 4 swap -c back.chain", None) == long.as_bytes());
    fs::write(dir.0.join("long.bed"), "chr1\t1950\t1960\n").unwrap();
    let lifted = dir.done("liftover -c long.chain -b long.bed --type 3", None);
    assert_eq!(lifted, b"q1\t1650\t1660\n");

    // Every chain gets the score that it gets alone, however many there are.
    for (name, bases) in [("chr1", "ACGGT"), ("q1", "ACGCT")] {
        let text = format!(">{name}\n{}\n", bases.repeat(1800));
        fs::write(dir.0.join(format!("{name}.fa")), text).unwrap();
    }
    let [low, high] = [200, 300].map(|n| {
        let chain = format!("chain 9 chr1 9000 + 0 {n} q1 9000 + 0 {n} 1\n{n}\n\n");
        fs::write(dir.0.join("one.chain"), &chain).unwrap();
        let scored = dir.done("score -r chr1.fa -q q1.fa -c one.chain", None);
        assert!(scored.starts_with(b"chain 1") && scored.len() > chain.len());
        (chain.repeat(30_000), scored.repeat(30_000))
    });
    fs::write(dir.0.join("many.chain"), low.0 + &high.0).unwrap();
    let score = "-t 4 score -r chr1.fa -q q1.fa -c many.chain";
    let sorted = dir.done(&format!("{score} --sort-by-score"), None);
    assert!(dir.done(score, None) == [&low.1[..], &high.1].concat());
    assert!(sorted == [high.1, low.1].concat());

    for (args, told) in [
        ("filter -c in.chain --gzip --compress zstd", "contradicts"),
        (
            "filter -c in.chain --compress-level 3",
            "only for compressed output",
        ),
        ("filter -c in.chain -o x.gz --compress-level 13", "1 to 12"),
    ] {
        let error = dir.error(args, None);
        assert!(error.contains(told), "{args}: {error}");
    }
    assert!(!Path::exists(&dir.0.join("x.gz")));

    // An error far behind is told with its place, after all chains before it and their
    // warnings.
    text.push_str("chain -5 chr1 1000000 + 0 15 q1 2000000 + 0 15 7\n15\n\n");
    text.push_str("chain 1 chr1 ");
    let place = format!("at byte {}:", text.len());
    text.push_str("oops\n1\n\n");
    fs::write(dir.0.join("in.chain"), &text).unwrap();
    let output = dir.run("-t 4 filter -c in.chain", None);
    assert!(!output.status.success() && output.stdout.ends_with(b" 7\n15\n\n"));
    let error = String::from_utf8_lossy(&output.stderr);
    assert!(error.contains(&place) && error.contains("chain id 7 has negative score -5"));

    // Compressed, there is as much text, and then an error for every reader.
    for file in ["cut.gz", "cut.zst"] {
        dir.error(&format!("-t 4 filter -c in.chain -o {file}"), None);
        let cut = File::open(dir.0.join(file)).unwrap();
        let mut reader: Box<dyn Read> = if file.ends_with("gz") {
            Box::new(flate2::read::MultiGzDecoder::new(cut))
        } else {
            Box::new(zstd::stream::read::Decoder::new(cut).unwrap())
        };
        let mut text = Vec::new();
        assert!(reader.read_to_end(&mut text).is_err(), "{file}");
        assert!(text == output.stdout, "{file}");
    }
}
