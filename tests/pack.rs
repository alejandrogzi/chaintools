//! What is written is read again, by this crate and by plain gzip and zstd readers.
#![cfg(all(feature = "gzip", feature = "zstd"))]

use chaintools::io::pack::{Format, PIECE, Packer, reader};
use std::io::{Cursor, Read, Write};

fn text(n: usize) -> Vec<u8> {
    let mut x = 1u32;
    let mut out = Vec::with_capacity(n + 32);
    while out.len() < n {
        x = x.wrapping_mul(1_664_525).wrapping_add(1_013_904_223);
        // Every third stretch cannot be compressed.
        if out.len() / 200_000 % 3 == 2 {
            out.extend_from_slice(&x.to_le_bytes())
        } else {
            out.extend_from_slice(format!("{}\t{}\t0\n", x >> 24, x >> 29).as_bytes())
        }
    }
    out.truncate(n);
    out
}

fn pack(text: &[u8], format: Format, level: i32, threads: usize, step: usize) -> Vec<u8> {
    let mut packer = Packer::new(Vec::new(), format, level, threads).unwrap();
    for part in text.chunks(step.max(1)) {
        packer.write_all(part).unwrap();
        packer.flush().unwrap();
    }
    packer.finish().unwrap()
}

fn unpack(data: Vec<u8>, threads: usize) -> std::io::Result<Vec<u8>> {
    let mut out = Vec::new();
    reader(Cursor::new(data), threads)?
        .1
        .read_to_end(&mut out)
        .map(|_| out)
}

#[test]
fn the_same_text_and_the_same_file_on_any_threads() {
    for n in [
        0,
        1,
        0xff00,
        0xff01,
        PIECE - 1,
        PIECE,
        PIECE + 1,
        7 * PIECE + 12_345,
    ] {
        let text = text(n);
        for format in [Format::Plain, Format::Bgzf, Format::Zstd] {
            let one = pack(&text, format, 1, 1, 100_000);
            assert!(
                one == pack(&text, format, 1, 5, 3_333_333),
                "{format:?} {n}: the file depends on the threads"
            );
            let mut other = Vec::new();
            match format {
                Format::Plain => other = one.clone(),
                Format::Bgzf => {
                    _ = flate2::read::MultiGzDecoder::new(&one[..])
                        .read_to_end(&mut other)
                        .unwrap()
                }
                Format::Zstd => {
                    _ = zstd::stream::read::Decoder::new(&one[..])
                        .unwrap()
                        .read_to_end(&mut other)
                        .unwrap()
                }
            }
            assert!(other == text, "{format:?} {n}: another reader");
            assert!(
                unpack(one.clone(), 1).unwrap() == text && unpack(one, 4).unwrap() == text,
                "{format:?} {n}: this reader"
            );
        }
    }
}

#[test]
fn files_of_other_programs_and_damaged_ones() {
    let text = text(3 * PIECE + 77);
    let mut gzip = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::fast());
    gzip.write_all(&text).unwrap();
    let gzip = gzip.finish().unwrap();
    let bgzf = pack(&text, Format::Bgzf, 6, 2, 1 << 20);
    let zstd = zstd::stream::encode_all(&text[..], 3).unwrap();
    let twice = [&text[..], &text[..]].concat();
    assert!(unpack(gzip.clone(), 4).unwrap() == text && unpack(zstd.clone(), 4).unwrap() == text);
    assert!(
        unpack([&bgzf[..], &gzip[..]].concat(), 4).unwrap() == twice,
        "gzip after BGZF"
    );
    assert!(
        unpack([&gzip[..], &bgzf[..]].concat(), 4).unwrap() == twice,
        "BGZF after gzip"
    );
    assert!(
        unpack(
            [&[0x50, 0x2a, 0x4d, 0x18, 1, 0, 0, 0, 7], &zstd[..]].concat(),
            4
        )
        .unwrap()
            == text,
        "a frame to skip first, as pzstd writes it"
    );
    assert!(
        unpack(bgzf[..bgzf.len() - 28].to_vec(), 3).is_err(),
        "cut off between two blocks"
    );
    let ours = pack(&text, Format::Zstd, 1, 2, 1 << 20);
    let frame = zstd::zstd_safe::find_frame_compressed_size(&ours).unwrap();
    assert!(
        unpack(ours[..frame].to_vec(), 3).is_err(),
        "cut off between two frames"
    );
    // A thread that panics is an error and no end.
    struct Panics(Cursor<Vec<u8>>);
    impl Read for Panics {
        fn read(&mut self, to: &mut [u8]) -> std::io::Result<usize> {
            Some(self.0.read(to)?)
                .filter(|&n| n > 0)
                .map(Ok)
                .expect("the source panics")
        }
    }
    let source = Panics(Cursor::new(ours[..frame].to_vec()));
    assert!(
        reader(source, 2)
            .unwrap()
            .1
            .read_to_end(&mut Vec::new())
            .is_err()
    );
    // The last one has no checksum, so a changed byte need not be noticed.
    for (mut file, checked) in [
        (gzip, true),
        (bgzf, true),
        (pack(&text, Format::Zstd, 3, 2, 1 << 20), true),
        (zstd, false),
    ] {
        let half = file.len() / 2;
        assert!(unpack(file[..half].to_vec(), 3).is_err(), "cut off");
        file[half] ^= 0x55;
        assert!(!checked || unpack(file, 3).is_err(), "one byte is another");
    }
    // Not read to its end: the threads end and nothing waits.
    let mut some = [0; 10];
    reader(Cursor::new(pack(&text, Format::Zstd, 1, 2, 1 << 20)), 4)
        .unwrap()
        .1
        .read_exact(&mut some)
        .unwrap();
    assert_eq!(some, text[..10]);
}

#[test]
fn an_error_of_the_file_is_told() {
    struct Full(usize);
    impl Write for Full {
        fn write(&mut self, data: &[u8]) -> std::io::Result<usize> {
            self.0 = self
                .0
                .checked_sub(data.len())
                .ok_or_else(|| std::io::Error::other("full"))?;
            Ok(data.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }
    for threads in [1, 4] {
        let mut packer = Packer::new(Full(1 << 20), Format::Bgzf, 1, threads).unwrap();
        let errors: Vec<_> = text(40 * PIECE)
            .chunks(PIECE)
            .filter_map(|part| packer.write_all(part).err())
            .collect();
        assert_eq!(errors[0].to_string(), "full");
        // Smaller parts would fit again, but there is a hole.
        assert!(packer.finish().is_err());
    }
}
