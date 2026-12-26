// Copyright (c) 2026 Alejandro Gonzales-Irribarren <alejandrxgzi@gmail.com>
// Distributed under the terms of the Apache License, Version 2.0.

//! A folder with a table for each species.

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
        let files = Self::layer_files(path, layer, only)?;
        let species: Vec<(String, Table)> = files
            .into_par_iter()
            .map(|(name, file)| {
                let table = Table::open(&file)?;
                if table.layer() != layer {
                    let reason = format!(
                        "it is of the layer `{}`, not `{layer}`: choose it with --layer",
                        table.layer()
                    );
                    return Err(table_error(&file, reason));
                }
                Ok((name, table))
            })
            .collect::<Result<_, ChainError>>()?;
        let store = Store { species };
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
        let mut files = Vec::new();
        if path.is_file() {
            // `sp=mm39/chains.parquet` or `mm39.parquet`
            let folder = path.parent().and_then(Path::file_name);
            let folder = folder.and_then(|name| name.to_str()?.strip_prefix(PREFIX));
            let stem = path.file_stem().unwrap_or_default().to_string_lossy();
            let name = folder.map_or_else(|| stem.into_owned(), str::to_owned);
            files.push((name, path.to_owned()));
        } else {
            let entries = std::fs::read_dir(path).map_err(|error| table_error(path, error))?;
            for entry in entries {
                let name = entry?.file_name();
                if let Some(name) = name.to_str().and_then(|name| name.strip_prefix(PREFIX)) {
                    let file = path.join(format!("{PREFIX}{name}")).join(layer.file());
                    if file.is_file() {
                        files.push((name.to_owned(), file));
                    }
                }
            }
            files.sort();
        }
        if let Some(only) = only {
            let mut some = Vec::with_capacity(only.len());
            for wanted in only {
                let Some(found) = files.iter().find(|(name, _)| name == wanted) else {
                    let mut reason = format!("it has no species {wanted:?}");
                    if layer == Layer::Net {
                        reason.push_str(" with a net layer");
                    }
                    return Err(table_error(path, reason));
                };
                if some.contains(found) {
                    return Err(table_error(path, format!("{wanted:?} is asked for twice")));
                }
                some.push(found.clone());
            }
            files = some;
        }
        if files.is_empty() {
            let reason = match layer {
                Layer::Chains => "it has no species. `chaintools convert --to table` adds them",
                Layer::Net => {
                    "it has no species with a net layer. \
                     `chaintools convert --to table --layer net` adds it"
                }
            };
            return Err(table_error(path, reason));
        }
        Ok(files)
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
