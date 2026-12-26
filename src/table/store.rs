// Copyright (c) 2026 Alejandro Gonzales-Irribarren <alejandrxgzi@gmail.com>
// Distributed under the terms of the Apache License, Version 2.0.

//! A folder with a table for each species.

use std::fs::File;
use std::io::ErrorKind;
use std::path::{Path, PathBuf};

use rayon::prelude::*;

use super::{Layer, Table, table_error};
use crate::ChainError;

/// What the names of the folders begin with. DuckDB, Spark, Polars and others make
/// a column `sp` of it.
const PREFIX: &str = "sp=";

/// The tables of some species against the same reference.
pub struct Store {
    /// Names and tables, in the order of the names, or as they were asked for.
    pub species: Vec<(String, Table)>,
}

/// The file for the chains of a species in the store `store`.
///
/// The name can have letters, digits, `.`, `-` and `_`.
pub fn species_file(store: &Path, species: &str) -> Result<PathBuf, ChainError> {
    layer_file(store, species, Layer::Chains)
}

/// The file for a layer of a species in the store `store`.
pub fn layer_file(store: &Path, species: &str, layer: Layer) -> Result<PathBuf, ChainError> {
    let usual = |c: char| c.is_ascii_alphanumeric() || "._-".contains(c);
    if species.is_empty() || !species.chars().all(usual) {
        return Err(ChainError::Unsupported {
            msg: format!(
                "species name {species:?}: only letters, digits, '.', '-' and '_' can be used"
            )
            .into(),
        });
    }
    Ok(store.join(format!("{PREFIX}{species}")).join(layer.file()))
}

/// Whether there is no such file: also if what should be its folder is a file.
fn is_not_there(error: &std::io::Error) -> bool {
    matches!(error.kind(), ErrorKind::NotFound | ErrorKind::NotADirectory)
}

fn no_species(path: &Path, layer: Layer, name: &str) -> ChainError {
    let with = match layer {
        Layer::Chains => "",
        Layer::Net => " with a net layer",
    };
    table_error(path, format!("it has no species {name:?}{with}"))
}

impl Store {
    /// Opens the store at `path`, or the table of one species if it is a file.
    ///
    /// With `only`, just the species of these names, in this order.
    pub fn open(path: &Path, only: Option<&[String]>) -> Result<Self, ChainError> {
        Self::open_layer(path, Layer::Chains, only)
    }

    /// The same for a layer. Species without it are left out.
    pub fn open_layer(
        path: &Path,
        layer: Layer,
        only: Option<&[String]>,
    ) -> Result<Self, ChainError> {
        // To look first whether a file is there would take as long as to open it.
        let files = Self::places(path, layer, only)?;
        let species: Vec<Option<(String, Table)>> = files
            .into_par_iter()
            .map(|(name, file)| {
                let table = match File::open(&file) {
                    Ok(open) => Table::of_file(&file, open)?,
                    Err(error) if is_not_there(&error) => return Ok(None),
                    Err(error) => return Err(table_error(&file, error)),
                };
                if table.layer() != layer {
                    let reason = format!(
                        "it is of the layer `{}`, not `{layer}`: choose it with --layer",
                        table.layer()
                    );
                    return Err(table_error(&file, reason));
                }
                Ok(Some((name, table)))
            })
            .collect::<Result<_, ChainError>>()?;
        let found: Vec<bool> = species.iter().map(Option::is_some).collect();
        Self::is_complete(path, layer, only, &found)?;
        let store = Store {
            species: species.into_iter().flatten().collect(),
        };
        store.same_reference(path)?;
        Ok(store)
    }

    /// The names of the species in it and their files.
    pub fn files(
        path: &Path,
        only: Option<&[String]>,
    ) -> Result<Vec<(String, PathBuf)>, ChainError> {
        Self::layer_files(path, Layer::Chains, only)
    }

    /// The names of the species that have a layer, and the files of it.
    pub fn layer_files(
        path: &Path,
        layer: Layer,
        only: Option<&[String]>,
    ) -> Result<Vec<(String, PathBuf)>, ChainError> {
        let mut files = Self::places(path, layer, only)?;
        let found: Vec<bool> = files.par_iter().map(|(_, file)| file.is_file()).collect();
        Self::is_complete(path, layer, only, &found)?;
        let mut found = found.into_iter();
        files.retain(|_| found.next() == Some(true));
        Ok(files)
    }

    /// The names of all species that have a folder in the store at `path`, in their
    /// order. Not each has to have every layer.
    pub fn names(path: &Path) -> Result<Vec<String>, ChainError> {
        let mut names = Vec::new();
        for entry in std::fs::read_dir(path).map_err(|error| table_error(path, error))? {
            let name = entry?.file_name();
            let name = name.to_str().and_then(|name| name.strip_prefix(PREFIX));
            names.extend(name.map(str::to_owned));
        }
        names.sort_unstable();
        Ok(names)
    }

    /// Species and where the files of a layer have to be, if they have it.
    fn places(
        path: &Path,
        layer: Layer,
        only: Option<&[String]>,
    ) -> Result<Vec<(String, PathBuf)>, ChainError> {
        // `sp=mm39/chains.parquet` or `mm39.parquet`
        let alone = path.is_file().then(|| {
            let folder = path.parent().and_then(Path::file_name);
            let folder = folder.and_then(|name| name.to_str()?.strip_prefix(PREFIX));
            let stem = path.file_stem().unwrap_or_default().to_string_lossy();
            folder.map_or_else(|| stem.into_owned(), str::to_owned)
        });
        let names = match (only, &alone) {
            (Some(only), _) => only.to_vec(),
            (None, Some(name)) => vec![name.clone()],
            (None, None) => Self::names(path)?,
        };
        let mut files = Vec::with_capacity(names.len());
        for (n, name) in names.iter().enumerate() {
            let is_other = alone.as_ref().is_some_and(|alone| alone != name);
            if is_other || name.contains(std::path::is_separator) {
                return Err(no_species(path, layer, name));
            }
            if only.is_some() && names[..n].contains(name) {
                return Err(table_error(path, format!("{name:?} is asked for twice")));
            }
            let file = match alone {
                Some(_) => path.to_owned(),
                None => path.join(format!("{PREFIX}{name}")).join(layer.file()),
            };
            files.push((name.clone(), file));
        }
        Ok(files)
    }

    /// Fails if a species that was asked for was not found, or none at all.
    fn is_complete(
        path: &Path,
        layer: Layer,
        only: Option<&[String]>,
        found: &[bool],
    ) -> Result<(), ChainError> {
        if let Some(missing) = found.iter().position(|found| !found)
            && let Some(only) = only
        {
            // An error if there is no store.
            Self::names(path)?;
            return Err(no_species(path, layer, &only[missing]));
        }
        if found.contains(&true) {
            return Ok(());
        }
        let reason = match layer {
            Layer::Chains => "it has no species. `chaintools convert --to table` adds them",
            Layer::Net => {
                "it has no species with a net layer. \
                 `chaintools convert --to table --layer net` adds it"
            }
        };
        Err(table_error(path, reason))
    }

    /// Tables against different references give no common answers. This compares
    /// what is known of the sizes of their sequences.
    fn same_reference(&self, path: &Path) -> Result<(), ChainError> {
        let mut known = std::collections::HashMap::new();
        for (species, table) in &self.species {
            for (name, size) in table.some_sizes() {
                let (first, of) = *known.entry(name).or_insert((size, species));
                if first != size {
                    let name = String::from_utf8_lossy(name);
                    return Err(table_error(
                        path,
                        format!(
                            "its species are against different references: \
                             {name} has {first} bases for {of} and {size} for {species}"
                        ),
                    ));
                }
            }
        }
        Ok(())
    }
}
