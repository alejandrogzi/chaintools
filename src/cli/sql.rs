// Copyright (c) 2026 Alejandro Gonzales-Irribarren <alejandrxgzi@gmail.com>
// Distributed under the terms of the Apache License, Version 2.0.

use std::error::Error;
use std::io::{BufRead, Write};
use std::path::{Path, PathBuf};

use chaintools::table::{Layer, Store};
use clap::Args;
use duckdb::arrow::util::display::{ArrayFormatter, FormatOptions};
use duckdb::core::{DataChunkHandle, LogicalTypeHandle, LogicalTypeId};
use duckdb::vscalar::{ScalarFunctionSignature, VScalar};
use duckdb::vtab::arrow::WritableVector;
use duckdb::{Config, Connection};

use super::CliError;
use super::output::{CompressArgs, threads};
use super::table::{Named, PlaceArgs};

/// Command-line arguments for the sql subcommand.
///
/// Asks the tables of a store in SQL, with DuckDB. There are three views, `chains`,
/// `blocks` and `tiles`, and `blocks_at(name, start, end)` for the blocks of a place.
/// With --region or --bed the views have only the chains, blocks and tiles that touch
/// these places, which are in the table `places`.
///
/// # Examples
///
/// ```bash
/// chaintools sql --store store "SELECT species, count(*) FROM chains GROUP BY ALL"
/// chaintools sql --store store --layer net "SELECT net_type, count(*) FROM chains GROUP BY ALL"
/// ```
#[derive(Debug, Args)]
pub struct SqlArgs {
    #[command(flatten)]
    places: PlaceArgs,

    #[arg(
        long = "memory",
        value_name = "SIZE",
        help = "Memory that DuckDB may use, like 8GB. By default most of what the computer has."
    )]
    memory: Option<String>,

    #[arg(
        long = "no-verify",
        help = "Do not read the tables as a whole first to compare their checksums. A damaged table can then give a wrong answer."
    )]
    no_verify: bool,

    #[arg(
        short = 'o',
        long = "output",
        value_name = "PATH",
        help = "Path for the result, as text with tabs. If not provided, it is written to standard output."
    )]
    output: Option<PathBuf>,

    #[command(flatten)]
    compression: CompressArgs,

    #[arg(
        value_name = "SQL",
        // It can begin with a comment, which looks like an option.
        allow_hyphen_values = true,
        help = "The question. If not provided, it is read from standard input. The result of the last statement is written."
    )]
    question: Option<String>,
}

/// Runs the sql subcommand.
pub fn run<R: BufRead, W: Write>(
    args: SqlArgs,
    stdin: &mut R,
    stdout: &mut W,
) -> Result<(), CliError> {
    let encoding = args.compression.encoding(args.output.as_deref())?;
    // This also sees that they are tables and against the same reference.
    let store = args.places.open()?;
    let named = args.places.places(&store)?;
    args.places.check_output(&store, args.output.as_deref())?;
    if !args.no_verify {
        // DuckDB does not know the checksums, and a changed byte can give it another
        // answer without an error.
        let mut tables = store.species.iter();
        tables.try_for_each(|(_, table)| table.verify())?;
    }
    let question = match args.question {
        Some(question) => question,
        None => {
            let mut question = String::new();
            stdin.read_to_string(&mut question)?;
            question
        }
    };
    log::info!(
        "sql: store={}, species={}",
        args.places.store.display(),
        store.species.len()
    );

    let named = args.places.is_somewhere().then_some(&named);
    let database = open(&store, args.memory.as_deref(), named).map_err(error)?;
    let mut statement = database
        .prepare(&question)
        .map_err(|problem| match problem {
            duckdb::Error::DuckDBFailure(_, None) => {
                CliError::Message("there is no statement in the question".to_owned())
            }
            problem => error(problem),
        })?;
    let batches = statement.stream_arrow([]).map_err(error)?;
    let rows = encoding.write_to(args.output.as_deref(), stdout, |out| {
        let schema = batches.get_schema();
        let names: Vec<&str> = schema
            .fields()
            .iter()
            .map(|field| field.name().as_str())
            .collect();
        writeln!(out, "{}", names.join("\t"))?;
        let options = FormatOptions::new().with_null(".");
        let mut rows = 0;
        for batch in batches {
            let batch = batch.map_err(error)?;
            let columns = batch
                .columns()
                .iter()
                .map(|column| ArrayFormatter::try_new(column, &options))
                .collect::<Result<Vec<_>, _>>()
                .map_err(|problem| CliError::Message(problem.to_string()))?;
            for row in 0..batch.num_rows() {
                for (n, column) in columns.iter().enumerate() {
                    let tab = if n > 0 { "\t" } else { "" };
                    write!(out, "{tab}{}", column.value(row))?;
                }
                writeln!(out)?;
            }
            rows += batch.num_rows() as u64;
        }
        Ok(rows)
    })?;
    super::log_summary("sql", &[("rows", rows)]);
    Ok(())
}

fn error(error: duckdb::Error) -> CliError {
    CliError::Message(error.to_string())
}

/// A database in memory with the views of the store, or of what it has at `places`.
fn open(store: &Store, memory: Option<&str>, places: Option<&Named>) -> duckdb::Result<Connection> {
    // What does not fit into the memory allowed goes there. DuckDB removes it.
    let spill = std::env::temp_dir().join(format!("chaintools-sql-{}", std::process::id()));
    let config = Config::default().with("temp_directory", spill.to_string_lossy())?;
    let database = Connection::open_in_memory_with_flags(config)?;
    database.register_scalar_function::<BlockStarts>("block_starts")?;
    let quoted = |text: &str| format!("'{}'", text.replace('\'', "''"));
    if let Some(memory) = memory {
        database.execute_batch(&format!("SET memory_limit = {}", quoted(memory)))?;
    }
    // One SELECT for each species: a file need not be in a folder with its name.
    let tables: Vec<String> = store
        .species
        .iter()
        .map(|(name, table)| {
            format!(
                "SELECT {} AS species, * FROM read_parquet({}, hive_partitioning = false)",
                quoted(name),
                quoted(&plain(table.path()))
            )
        })
        .collect();
    let net = match store.species.first() {
        Some((_, table)) if table.layer() == Layer::Net => {
            ", net_level, syn_class, ['top', 'syn', 'inv', 'nonSyn'][syn_class] AS net_type,
               is_rbest, fill_score"
        }
        _ => "",
    };
    if let Some(named) = places {
        database.execute_batch(
            "CREATE TABLE places(r_name VARCHAR, r_start BIGINT, r_end BIGINT, name VARCHAR)",
        )?;
        let mut rows = database.appender("places")?;
        for (place, name) in named.places.iter().zip(&named.names) {
            let text = String::from_utf8_lossy;
            rows.append_row(duckdb::params![
                text(&place.name),
                place.start,
                place.end,
                text(name)
            ])?;
        }
        rows.flush()?;
        drop(rows);
        // The part of each place in each tile, to compare only what is in the same.
        database.execute_batch(
            "CREATE TABLE place_tiles AS
               SELECT DISTINCT r_name, tile::INTEGER AS tile, greatest(r_start, tile << 17) AS p_start,
                 least(r_end, (tile + 1) << 17) AS p_end
               FROM (SELECT *, unnest(range(r_start >> 17, ((r_end - 1) >> 17) + 1)) AS tile
                 FROM places)",
        )?;
    }
    let at_places = places.is_some();
    // A row of `tiles` is there if any place touches its tile, a chain if one touches
    // its span, and a block if one touches the block.
    let touching = |from: &str, start: &str, end: &str| match at_places {
        true => format!(
            "{from} AS x SEMI JOIN place_tiles AS p ON x.r_name = p.r_name AND x.tile = p.tile
               AND x.{start} < p.p_end AND x.{end} > p.p_start"
        ),
        false => from.to_owned(),
    };
    let tiles = match at_places {
        true => format!(
            "SELECT x.* FROM ({}) AS x SEMI JOIN place_tiles AS p
               ON x.r_name = p.r_name AND x.tile = p.tile",
            tables.join(" UNION ALL ")
        ),
        false => tables.join(" UNION ALL "),
    };
    let net_columns = match net {
        "" => "",
        _ => ", net_level, syn_class, is_rbest, fill_score",
    };
    let blocks = format!(
        "(SELECT species, chain, id, score, r_name, tile, r AS r_start, r + bases AS r_end,
            q_name, q_strand,
            if(q_strand = '-', q_size - q - bases, q) AS q_start,
            if(q_strand = '-', q_size - q, q + bases) AS q_end{net}
          FROM (
            SELECT species, chain, id, score, r_name, tile, q_name, q_size, q_strand,
              unnest(block_starts(r_start, size, dr)) AS r,
              unnest(block_starts(q_start, size, dq)) AS q,
              unnest(size)::BIGINT AS bases{net_columns}
            FROM tiles WHERE aligned > 0)
          WHERE bases > 0)"
    );
    // Every chain has one row in the tile where it begins, but that is not at a place
    // for all that touch one.
    let (distinct, first) = match at_places {
        true => ("DISTINCT", ""),
        false => ("", "WHERE tile = chain_r_start >> 17"),
    };
    database.execute_batch(&format!(
        "SET threads = {};
         SET preserve_insertion_order = false;
         -- Nothing is to be loaded from the network unless the question says so.
         SET autoinstall_known_extensions = false;
         CREATE VIEW tiles AS {tiles};
         CREATE VIEW chains AS
           SELECT {distinct} species, chain, id, score, r_name, r_size, r_strand,
             chain_r_start AS r_start, chain_r_end AS r_end, q_name, q_size, q_strand,
             if(q_strand = '-', q_size - chain_q_end, chain_q_start) AS q_start,
             if(q_strand = '-', q_size - chain_q_start, chain_q_end) AS q_end{net}
           FROM {} {first};
         CREATE VIEW blocks AS SELECT * FROM {};
         CREATE MACRO blocks_at(name, first, last) AS TABLE
           SELECT * FROM blocks WHERE r_name = name
             AND tile BETWEEN first >> 17 AND (last - 1) >> 17
             AND r_start < last AND r_end > first;",
        threads(),
        touching("tiles", "chain_r_start", "chain_r_end"),
        touching(&blocks, "r_start", "r_end"),
    ))?;
    Ok(database)
}

/// A path as DuckDB has to see it: characters that would stand for others are put
/// in brackets.
fn plain(path: &Path) -> String {
    let mut text = String::new();
    for c in path.to_string_lossy().chars() {
        match c {
            '*' | '?' | '[' => text.extend(['[', c, ']']),
            _ => text.push(c),
        }
    }
    text
}

/// `block_starts(first, sizes, gaps)`: where each block of a row begins.
///
/// SQL alone would need a window over all blocks of all rows for these sums, which
/// DuckDB holds in memory as a whole. This sees one row at a time.
struct BlockStarts;

impl VScalar for BlockStarts {
    type State = ();

    fn invoke(
        _: &(),
        input: &mut DataChunkHandle,
        output: &mut dyn WritableVector,
    ) -> Result<(), Box<dyn Error>> {
        let rows = input.len();
        let first = input.flat_vector(0);
        let (sizes, gaps) = (input.list_vector(1), input.list_vector(2));
        let (all_sizes, all_gaps) = (sizes.child(sizes.len()), gaps.child(gaps.len()));
        // SAFETY: the types are those of the signature, and the lengths those that
        // DuckDB gives for these vectors.
        let (first, all_sizes, all_gaps) = unsafe {
            (
                first.as_slice_with_len::<i64>(rows),
                all_sizes.as_slice_with_len::<u32>(sizes.len()),
                all_gaps.as_slice_with_len::<u32>(gaps.len()),
            )
        };
        let total = (0..rows).map(|row| sizes.get_entry(row).1).sum();
        let mut starts = output.list_vector();
        let mut all_starts = starts.child(total);
        // SAFETY: the child was just made for `total` values of this type.
        let all_starts = unsafe { all_starts.as_mut_slice_with_len::<i64>(total) };
        let mut done = 0;
        for (row, &first) in first.iter().enumerate() {
            let ((size, count), (gap, gap_count)) = (sizes.get_entry(row), gaps.get_entry(row));
            if count != gap_count {
                return Err("block_starts: the lists have different lengths".into());
            }
            let mut start = first;
            let blocks = all_sizes[size..size + count]
                .iter()
                .zip(&all_gaps[gap..gap + count]);
            for (out, (size, gap)) in all_starts[done..done + count].iter_mut().zip(blocks) {
                *out = start;
                start += i64::from(*size) + i64::from(*gap);
            }
            starts.set_entry(row, done, count);
            done += count;
        }
        starts.set_len(total);
        Ok(())
    }

    fn signatures() -> Vec<ScalarFunctionSignature> {
        let number = || LogicalTypeHandle::from(LogicalTypeId::Bigint);
        let list = || LogicalTypeHandle::list(&LogicalTypeHandle::from(LogicalTypeId::UInteger));
        vec![ScalarFunctionSignature::exact(
            vec![number(), list(), list()],
            LogicalTypeHandle::list(&number()),
        )]
    }
}
