// Copyright (c) 2026 Alejandro Gonzales-Irribarren <alejandrxgzi@gmail.com>
// Distributed under the terms of the Apache License, Version 2.0.

use std::io::Write;
use std::path::PathBuf;

use chaintools::ChainError;
use chaintools::io::writer::LineWriter;
use chaintools::table::{Depth, Place};
use clap::Args;

use super::CliError;
use super::batch::in_order;
use super::output::CompressArgs;
use super::table::PlaceArgs;

/// The bases that are counted at once on a thread, and the sequences.
const BASES: u32 = 1 << 22;
const SEQUENCES: usize = 1 << 12;

/// Command-line arguments for the depth subcommand.
///
/// Counts for each base of the reference the species with a chain that aligns it,
/// as a bedGraph. This takes little memory, since every tile stands alone.
///
/// # Examples
///
/// ```bash
/// chaintools depth --store store -o depth.bedGraph.gz
/// chaintools depth --store store --window 100 --region chr17 -o chr17.bedGraph
/// ```
#[derive(Debug, Args)]
pub struct DepthArgs {
    #[command(flatten)]
    places: PlaceArgs,

    #[arg(
        short = 'w',
        long = "window",
        value_name = "BASES",
        value_parser = clap::value_parser!(u32).range(1..),
        help = "Write the mean of every window of so many bases, not every base. Windows are counted from the start of each sequence or place."
    )]
    window: Option<u32>,

    #[arg(
        short = 'o',
        long = "output",
        value_name = "PATH",
        help = "Path for the bedGraph. If not provided, it is written to standard output."
    )]
    output: Option<PathBuf>,

    #[command(flatten)]
    compression: CompressArgs,
}

/// Stretches of the reference that are counted together, and the text of them.
#[derive(Default)]
struct Unit {
    places: Vec<Place>,
    /// Whether each goes on where the one before it, maybe in the last unit, ends.
    goes_on: Vec<bool>,
    text: Vec<u8>,
}

/// Bases next to each other with the same depth, on the sequence `name`.
struct Run<N> {
    name: N,
    start: u32,
    end: u32,
    depth: u32,
}

impl<N: AsRef<[u8]>> Run<N> {
    fn write<W: Write>(&self, out: &mut LineWriter<'_, W>) -> Result<(), ChainError> {
        if self.depth == 0 {
            return Ok(());
        }
        out.text(self.name.as_ref())?;
        out.text(b"\t")?;
        out.number(self.start.into(), b'\t')?;
        out.number(self.end.into(), b'\t')?;
        out.number(self.depth.into(), b'\n')
    }

    fn keep(&self) -> Run<Vec<u8>> {
        Run {
            name: self.name.as_ref().to_vec(),
            start: self.start,
            end: self.end,
            depth: self.depth,
        }
    }
}

/// What was made of a unit besides its text: the runs at its two ends, which can go
/// on beyond, and counts of bases and of species on them.
struct Made {
    /// Before the text, unless it belongs to the run before.
    first: Option<Run<Vec<u8>>>,
    first_goes_on: bool,
    /// Behind the text.
    last: Option<Run<Vec<u8>>>,
    aligned: u64,
    sum: u64,
}

/// Runs the depth subcommand.
pub fn run<W: Write>(args: DepthArgs, stdout: &mut W) -> Result<(), CliError> {
    let encoding = args.compression.encoding(args.output.as_deref())?;
    let store = args.places.open()?;
    let mut places = args.places.places(&store)?.places;
    if args.places.region.is_empty() && args.places.bed.is_none() {
        let whole = store.sequences()?.into_iter();
        places = whole
            .map(|(name, end)| Place {
                name,
                start: 0,
                end,
            })
            .collect();
    }
    log::info!(
        "depth: store={}, species={}",
        args.places.store.display(),
        store.species.len()
    );
    if let Some(output) = &args.output {
        for (_, table) in &store.species {
            super::validate_distinct_paths("--output", output, Some(table.path()))?;
        }
    }

    // Whole windows, so that none is in two units.
    let most = match args.window {
        Some(window) => BASES.next_multiple_of(window).max(window),
        None => BASES,
    };
    let (mut n, mut start) = (0, None);
    let next = |unit: &mut Unit| {
        unit.places.clear();
        unit.goes_on.clear();
        let mut left = most;
        while n < places.len() && left > 0 && unit.places.len() < SEQUENCES {
            let place = &places[n];
            let from = start.unwrap_or(place.start);
            // A place that does not fit begins the next unit, or is cut at windows.
            let bases = place.end - from;
            if bases > left && !unit.places.is_empty() {
                break;
            }
            let end = from + bases.min(left);
            unit.goes_on.push(start.is_some());
            unit.places.push(Place {
                name: place.name.clone(),
                start: from,
                end,
            });
            left -= end - from;
            (n, start) = if end == place.end {
                (n + 1, None)
            } else {
                (n, Some(end))
            };
        }
        !unit.places.is_empty()
    };

    let (mut aligned, mut sum) = (0, 0);
    encoding.write_to(args.output.as_deref(), stdout, |mut out| {
        let mut before: Option<Run<Vec<u8>>> = None;
        in_order(
            next,
            |_| most as usize,
            &|unit: &mut Unit| -> Result<Made, CliError> {
                let depth = store.depth(&unit.places)?;
                unit.text.clear();
                Ok(match args.window {
                    Some(window) => windows(unit, &depth, window)?,
                    None => runs(unit, &depth)?,
                })
            },
            |unit, made| {
                let made = made?;
                let mut line = LineWriter::new(&mut out);
                if let Some(mut first) = made.first {
                    if let Some(run) = before.take() {
                        if made.first_goes_on && run.depth == first.depth {
                            first.start = run.start;
                        } else {
                            run.write(&mut line)?;
                        }
                    }
                    if made.last.is_some() {
                        first.write(&mut line)?;
                        before = made.last;
                    } else {
                        before = Some(first);
                    }
                }
                line.finish()?;
                out.write_all(&unit.text)?;
                aligned += made.aligned;
                sum += made.sum;
                Ok(())
            },
        )?;
        let mut line = LineWriter::new(&mut out);
        if let Some(run) = before {
            run.write(&mut line)?;
        }
        Ok(line.finish()?)
    })?;
    if sum == 0 {
        log::warn!("depth: no chain at any of the places. Are the names those of the reference?");
    }
    super::log_summary(
        "depth",
        &[
            ("species", store.species.len() as u64),
            ("bases with any", aligned),
            ("aligned bases of all species", sum),
        ],
    );
    Ok(())
}

/// The runs of a unit: the first and the last apart, those between as text.
fn runs(unit: &mut Unit, depth: &Depth) -> Result<Made, ChainError> {
    let mut out = LineWriter::new(&mut unit.text);
    let (mut first, mut last) = (None, None::<Run<&[u8]>>);
    let (mut aligned, mut sum) = (0, 0);
    for (n, place) in unit.places.iter().enumerate() {
        depth.runs(n, |start, end, depth| {
            let run = Run {
                name: place.name.as_slice(),
                start,
                end,
                depth,
            };
            let bases = u64::from(end - start);
            aligned += bases * u64::from(depth > 0);
            sum += bases * u64::from(depth);
            if first.is_none() {
                first = Some(run);
            } else if let Some(last) = last.replace(run) {
                last.write(&mut out)?;
            }
            Ok::<_, ChainError>(())
        })?;
    }
    out.finish()?;
    Ok(Made {
        first: first.map(|run| run.keep()),
        first_goes_on: unit.goes_on.first() == Some(&true),
        last: last.map(|run| run.keep()),
        aligned,
        sum,
    })
}

/// The means of the windows as text.
fn windows(unit: &mut Unit, depth: &Depth, window: u32) -> Result<Made, ChainError> {
    let mut out = LineWriter::new(&mut unit.text);
    let (mut aligned, mut sum) = (0, 0);
    for (n, place) in unit.places.iter().enumerate() {
        let mut start = place.start;
        while start < place.end {
            let end = start.saturating_add(window).min(place.end);
            let (any, all) = depth.sum(n, start, end);
            aligned += u64::from(any);
            sum += all;
            if all > 0 {
                out.text(&place.name)?;
                out.text(b"\t")?;
                out.number(start.into(), b'\t')?;
                out.number(end.into(), b'\t')?;
                let mean = all as f64 / f64::from(end - start);
                out.text(format!("{mean:.4}\n").as_bytes())?;
            }
            start = end;
        }
    }
    out.finish()?;
    Ok(Made {
        first: None,
        first_goes_on: false,
        last: None,
        aligned,
        sum,
    })
}
