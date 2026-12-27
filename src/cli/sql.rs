// Copyright (c) 2026 Alejandro Gonzales-Irribarren <alejandrxgzi@gmail.com>
// Distributed under the terms of the Apache License, Version 2.0.

use std::error::Error;
use std::fs::{File, Metadata};
use std::io::{self, BufRead, BufWriter, Seek, Write};
use std::path::{Path, PathBuf};

use chaintools::io::pack::Format;
use chaintools::table::{Layer, Store, Table};
use clap::Args;
use duckdb::arrow::util::display::{ArrayFormatter, FormatOptions};
use duckdb::core::{DataChunkHandle, LogicalTypeHandle, LogicalTypeId};
use duckdb::vscalar::{ScalarFunctionSignature, VScalar};
use duckdb::vtab::arrow::WritableVector;
use duckdb::{ArrowStream, Config, Connection};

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

/// How often tables are asked at most where DuckDB can only open them by their names
/// and another program replaces one meanwhile.
const TRIES: usize = 5;

/// Runs the sql subcommand.
pub fn run<R: BufRead, W: Write>(
    args: SqlArgs,
    stdin: &mut R,
    stdout: &mut W,
) -> Result<(), CliError> {
    ask(args, stdin, stdout, descriptor, || ())
}

/// `chaintools sql`. `way` gives the path by which DuckDB comes to the open file of a
/// table, if there is one. `between` is called after the tables were checked and
/// before DuckDB opens them, and when it is done, so that a test can replace them.
fn ask<R: BufRead, W: Write>(
    args: SqlArgs,
    stdin: &mut R,
    stdout: &mut W,
    way: impl Fn(&Table) -> Option<PathBuf>,
    mut between: impl FnMut(),
) -> Result<(), CliError> {
    let output = args.output.as_deref();
    let encoding = args.compression.encoding(output)?;
    let mut question = args.question.clone();
    for _ in 0..TRIES {
        // This also sees that they are tables and against the same reference.
        let store = args.places.open()?;
        let named = args.places.places(&store)?;
        args.places.check_output(&store, output)?;
        if !args.no_verify {
            // DuckDB does not know the checksums, and a changed byte can give it
            // another answer without an error.
            let mut tables = store.species.iter();
            tables.try_for_each(|(_, table)| table.verify())?;
        }
        if question.is_none() {
            let mut text = String::new();
            stdin.read_to_string(&mut text)?;
            question = Some(text);
        }
        let question = question.as_deref().unwrap_or_default();
        log::info!(
            "sql: store={}, species={}",
            args.places.store.display(),
            store.species.len()
        );
        between();

        // DuckDB opens the tables again, more than once, and another program can put
        // a new one at the path at any time. The answer has to be that of the files
        // that were checked, which `store` holds open until the last row is written.
        let tables = || store.species.iter().map(|(_, table)| table);
        let ways: Option<Vec<PathBuf>> = tables().map(&way).collect();
        let by_name = ways.is_none();
        let paths = ways.unwrap_or_else(|| tables().map(|table| table.path().into()).collect());
        let asked = Asked {
            store: &store,
            paths: &paths,
            places: args.places.is_somewhere().then_some(&named),
            memory: args.memory.as_deref(),
        };
        let rows = if by_name {
            let mut answer = BufWriter::new(scratch_file()?);
            let rows = asked.answer(question, |rows| write_rows(rows, &mut answer));
            between();
            if !tables().all(is_at_its_path) {
                log::info!("sql: a table was replaced meanwhile, so all are asked again");
                continue;
            }
            let rows = rows?;
            // This also writes what is in the buffer.
            answer.rewind()?;
            let answer = answer.get_mut();
            encoding.write_to(output, stdout, |out| {
                io::copy(answer, out).map(|_| ()).map_err(Into::into)
            })?;
            rows
        } else {
            let unchanged = || match tables().find(|table| !table.is_unchanged()) {
                None => Ok(()),
                Some(table) => Err(CliError::Message(format!(
                    "{} was written to while it was asked, so the answer can be wrong. A table \
                     has to be replaced as a whole, as `chaintools convert` does",
                    table.path().display()
                ))),
            };
            let rows = asked.answer(question, |rows| {
                encoding.write_to(output, stdout, |out| {
                    let rows = write_rows(rows, out)?;
                    // Before the end of a compressed file, which then does not look whole.
                    unchanged().map(|()| rows)
                })
            });
            between();
            if let Err(error) = unchanged() {
                if encoding.format == Format::Plain {
                    clear(output)?;
                }
                return Err(error);
            }
            rows?
        };
        super::log_summary("sql", &[("rows", rows)]);
        return Ok(());
    }
    Err(CliError::Message(format!(
        "{}: a table was replaced each of the {TRIES} times that they were asked",
        args.places.store.display()
    )))
}

/// Empties an output file with a wrong answer. Unlike compressed output, which is cut
/// off after an error, plain text would look whole.
fn clear(output: Option<&Path>) -> io::Result<()> {
    match output.filter(|path| path.is_file()) {
        Some(path) => File::options().write(true).open(path)?.set_len(0),
        None => Ok(()),
    }
}

/// The path of the open file of a table, whichever file has its name by now.
#[cfg(target_os = "linux")]
fn descriptor(table: &Table) -> Option<PathBuf> {
    use std::os::fd::AsRawFd;
    let path = PathBuf::from(format!("/proc/self/fd/{}", table.file().as_raw_fd()));
    // `/proc` need not be there in a container.
    is_at(table, &path).then_some(path)
}

#[cfg(not(target_os = "linux"))]
fn descriptor(_: &Table) -> Option<PathBuf> {
    None
}

/// Whether the file with the name of the table is still the open one, as it was then.
fn is_at_its_path(table: &Table) -> bool {
    table.is_unchanged() && is_at(table, table.path())
}

/// Whether `path` leads to the open file of a table.
fn is_at(table: &Table, path: &Path) -> bool {
    // While it is open no other file can have its number.
    #[cfg(unix)]
    let identity = |file: &Metadata| {
        use std::os::unix::fs::MetadataExt;
        (file.dev(), file.ino())
    };
    #[cfg(not(unix))]
    let identity = |file: &Metadata| (file.len(), file.modified().ok());
    match (table.file().metadata(), std::fs::metadata(path)) {
        (Ok(open), Ok(there)) => identity(&open) == identity(&there),
        _ => false,
    }
}

/// A file that is gone as soon as it is closed.
fn scratch_file() -> Result<File, CliError> {
    let path = std::env::temp_dir().join(format!("chaintools-sql-{}.tsv", std::process::id()));
    let mut options = File::options();
    let file = options
        .read(true)
        .write(true)
        .create_new(true)
        .open(&path)?;
    std::fs::remove_file(&path)?;
    Ok(file)
}

/// What DuckDB is asked about.
struct Asked<'a> {
    store: &'a Store,
    /// Where DuckDB finds each table of the store.
    paths: &'a [PathBuf],
    places: Option<&'a Named>,
    memory: Option<&'a str>,
}

impl Asked<'_> {
    /// Gives the rows of the answer to `take`.
    fn answer<T>(
        &self,
        question: &str,
        take: impl FnOnce(ArrowStream<'_>) -> Result<T, CliError>,
    ) -> Result<T, CliError> {
        let answer = || {
            let database = open(self).map_err(error)?;
            let mut statement = database
                .prepare(question)
                .map_err(|problem| match problem {
                    duckdb::Error::DuckDBFailure(_, None) => {
                        CliError::Message("there is no statement in the question".to_owned())
                    }
                    problem => error(problem),
                })?;
            take(statement.stream_arrow([]).map_err(error)?)
        };
        answer().map_err(|error| match error {
            CliError::Message(text) => CliError::Message(self.with_names(text)),
            error => error,
        })
    }

    /// A message of DuckDB with the names of the tables that it did not know.
    fn with_names(&self, mut text: String) -> String {
        let tables = self.store.species.iter().map(|(_, table)| table.path());
        let mut paths: Vec<_> = self.paths.iter().zip(tables).collect();
        // `/proc/self/fd/12` begins with the path of another.
        paths.sort_by_key(|(path, _)| std::cmp::Reverse(path.as_os_str().len()));
        for (path, table) in paths {
            text = text.replace(&*path.to_string_lossy(), &table.to_string_lossy());
        }
        text
    }
}

/// Writes the rows of an answer as text with tabs, and counts them.
fn write_rows(batches: ArrowStream<'_>, out: &mut dyn Write) -> Result<u64, CliError> {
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
}

fn error(error: duckdb::Error) -> CliError {
    CliError::Message(error.to_string())
}

/// A database in memory with the views of the store, or of what it has at the places.
fn open(asked: &Asked) -> duckdb::Result<Connection> {
    let &Asked {
        store,
        paths,
        places,
        memory,
    } = asked;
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
        .zip(paths)
        .map(|((name, _), path)| {
            format!(
                "SELECT {} AS species, * FROM read_parquet({}, hive_partitioning = false)",
                quoted(name),
                quoted(&plain(path))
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

#[cfg(test)]
mod tests {
    use std::fs;
    use std::time::Duration;

    use chaintools::StreamingReader;
    use chaintools::table::{Part, Writer};
    use clap::Parser;

    use super::*;

    #[derive(Parser)]
    struct Command {
        #[command(flatten)]
        args: SqlArgs,
    }

    /// Replaces the table at `path` as `convert` does, by one with so many chains.
    fn put(path: &Path, chains: u32) {
        let mut part = Part::default();
        let text = "chain 5 chr1 300000 + 10 40 q 500 + 0 30 1\n10\t5\t5\n15\n\n";
        for _ in 0..chains {
            let mut reader = StreamingReader::new(text.as_bytes());
            let header = reader.next_header().unwrap().unwrap();
            let blocks = reader.read_blocks(header.offset).unwrap();
            part.chain(&header, &blocks).unwrap();
        }
        let mut writer = Writer::new(Layer::Chains);
        writer.add(part);
        writer.finish(path).unwrap();
    }

    /// Whatever happens to the table after it was checked, there is the answer of a
    /// checked table or an error.
    #[test]
    fn the_answer_is_that_of_a_checked_table() {
        let dir = std::env::temp_dir().join(format!("chaintools-sql-test-{}", std::process::id()));
        fs::create_dir_all(&dir).unwrap();
        let (path, other) = (dir.join("a.parquet"), dir.join("b.parquet"));
        put(&other, 700);
        let other_bytes = fs::read(&other).unwrap();
        type Way = fn(&Table) -> Option<PathBuf>;
        let by_name: Way = |_| None;
        // Asks a table of 3 chains. `change` is called behind each check (1, 3, ...)
        // and behind each answer (2, 4, ...).
        let ask = |way: Way, change: &dyn Fn(u32)| {
            put(&path, 3);
            let store = path.to_string_lossy();
            let question = "SELECT count(*)::INT AS n, sum(r_end)::INT AS ends FROM chains";
            // From standard input, which can be read only once.
            let args = Command::try_parse_from(["sql", "-s", &store]).unwrap().args;
            let (mut out, mut times) = (Vec::new(), 0);
            let between = || {
                times += 1;
                change(times);
            };
            let done = super::ask(args, &mut question.as_bytes(), &mut out, way, between);
            let out = String::from_utf8(out).unwrap();
            (done.map(|()| out).map_err(|error| error.to_string()), times)
        };
        let answer = |chains: u32| Ok(format!("n\tends\n{chains}\t{}\n", chains * 40));
        let replace = |time| put(&path, 1000 + time);
        // Written over in place: the same file, but not what was checked.
        let write = |_| fs::write(&path, &other_bytes).unwrap();
        // The same length, and perhaps other bytes.
        let touch = |_| {
            let file = fs::File::options().write(true).open(&path).unwrap();
            let time = file.metadata().unwrap().modified().unwrap();
            file.set_modified(time + Duration::from_secs(1)).unwrap();
        };

        assert_eq!(ask(by_name, &|_| ()), (answer(3), 2));
        // Changed once: the table that is there now was checked too.
        for (first, change, chains) in [
            (1, &replace as &dyn Fn(u32), 1001),
            (2, &replace, 1002),
            (1, &write, 700),
            (2, &write, 700),
            (2, &touch, 3),
        ] {
            let once = |time| {
                if time == first {
                    change(time)
                }
            };
            assert_eq!(ask(by_name, &once), (answer(chains), 4), "{first}");
        }
        // Not even an error is the last word while a table is replaced.
        let broken = |time| match time {
            1 => fs::write(&path, b"no table").unwrap(),
            2 => replace(2),
            _ => {}
        };
        assert_eq!(ask(by_name, &broken), (answer(1002), 4));
        let (always, times) = ask(by_name, &replace);
        assert!(always.unwrap_err().contains("was replaced each of the 5"));
        assert_eq!(times, 10);
        let scratch = format!("chaintools-sql-{}.tsv", std::process::id());
        assert!(!std::env::temp_dir().join(scratch).exists());
        if cfg!(target_os = "linux") {
            assert_eq!(ask(descriptor, &|_| ()), (answer(3), 2));
            assert_eq!(ask(descriptor, &replace), (answer(3), 2));
            assert_eq!(Table::open(&path).unwrap().rows(), 1002);
            let remove = |time| {
                if time == 1 {
                    fs::remove_file(&path).unwrap()
                }
            };
            assert_eq!(ask(descriptor, &remove), (answer(3), 2));
            for change in [&write as &dyn Fn(u32), &touch] {
                let (written, times) = ask(descriptor, change);
                assert!(written.unwrap_err().contains("a.parquet was written to"));
                assert_eq!(times, 2);
            }

            // And what is written by then does not look like a whole file.
            let whole = |name: &str, change: &dyn Fn(u32)| {
                put(&path, 3);
                let output = dir.join(name);
                let (store, output) = (path.to_string_lossy(), output.to_string_lossy());
                let args = ["sql", "-s", &store, "-o", &output, "FROM chains"];
                let args = Command::try_parse_from(args).unwrap().args;
                let mut change = Some(change);
                let between = || change.take().into_iter().for_each(|change| change(1));
                let done = super::ask(args, &mut io::empty(), &mut io::sink(), descriptor, between);
                let text = chaintools::io::storage::open_text(dir.join(name), 1);
                let read = text.and_then(|(_, mut text)| Ok(io::copy(&mut text, &mut io::sink())?));
                (done.is_ok(), read.is_ok_and(|bytes| bytes > 0))
            };
            for name in ["answer.tsv.gz", "answer.tsv"] {
                assert_eq!(whole(name, &|_| ()), (true, true), "{name}");
                assert_eq!(whole(name, &write), (false, false), "{name}");
            }
        }

        // Messages have the names of the tables, not the numbers of open files.
        let tables = [&path, &other].map(|path| (String::new(), Table::open(path).unwrap()));
        let asked = Asked {
            store: &Store {
                species: tables.into(),
            },
            paths: &["/proc/self/fd/1".into(), "/proc/self/fd/12".into()],
            places: None,
            memory: None,
        };
        let text = asked.with_names("/proc/self/fd/12, /proc/self/fd/1".to_owned());
        assert_eq!(text, format!("{}, {}", other.display(), path.display()));
        fs::remove_dir_all(&dir).unwrap();
    }
}
