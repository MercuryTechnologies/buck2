/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is dual-licensed under either the MIT license found in the
 * LICENSE-MIT file in the root directory of this source tree or the Apache
 * License, Version 2.0 found in the LICENSE-APACHE file in the root directory
 * of this source tree. You may select, at your option, one of the
 * above-listed licenses.
 */

use std::fmt::Display;
use std::fmt::Formatter;

use allocative::Allocative;
use buck2_fs::paths::file_name::FileName;
use pagable::Pagable;
use strong_hash::StrongHash;

use crate::cells::cell_path::CellPath;
use crate::cells::name::CellName;
use crate::cells::paths::CellRelativePath;

#[derive(Debug, buck2_error::Error)]
#[buck2(input)]
enum ImportPathError {
    #[error("Invalid import path `{0}`")]
    Invalid(CellPath),
    #[error("Import path must have suffix `.bzl`, `.json`, or `.toml`: `{0}`")]
    Suffix(CellPath),
}

/// The format a loadable file should be parsed as, when it can't be inferred
/// from the file extension. Set via an `?as=` hint in a `load()` string, e.g.
/// `load(":uv.lock?as=toml", "value")`.
#[derive(
    Clone, Copy, Hash, StrongHash, Eq, PartialEq, Ord, PartialOrd, Debug, Allocative, Pagable
)]
pub enum ImportFormat {
    Json,
    Toml,
}

impl ImportFormat {
    /// The name as it appears in an `?as=` load hint (`json`, `toml`).
    pub fn as_str(self) -> &'static str {
        match self {
            ImportFormat::Json => "json",
            ImportFormat::Toml => "toml",
        }
    }
}

/// Path of a `.bzl` file.
#[derive(
    Clone, Hash, StrongHash, Eq, PartialEq, Ord, PartialOrd, Debug, Allocative, Pagable
)]
pub struct ImportPath {
    /// The path to the import as a 'CellPath', which contains the cell
    /// information and the cell relative path to the bzl file itself, including the bzl suffix
    path: CellPath,
    /// If set, the file is parsed as this format regardless of its extension,
    /// as requested by an `?as=` load hint. `None` means infer from the
    /// extension. This is part of the path's identity: it rides along wherever
    /// the `ImportPath` goes (including across the `buck2_node` boundary), so
    /// the module type never has to be re-guessed from the extension.
    format: Option<ImportFormat>,
}

impl ImportPath {
    pub fn new(path: CellPath) -> buck2_error::Result<Self> {
        if path.parent().is_none() {
            return Err(ImportPathError::Invalid(path).into());
        }

        if path.path().as_str().contains('?') {
            return Err(ImportPathError::Invalid(path).into());
        }

        if !matches!(path.path().extension(), Some("bzl" | "json" | "toml")) {
            return Err(ImportPathError::Suffix(path).into());
        }

        Ok(Self { path, format: None })
    }

    /// Create an ImportPath for a file with an explicit format override (e.g. `?as=toml`).
    /// Skips the file extension validation since the format is determined by the hint,
    /// not the extension.
    ///
    /// Do not include the ?as=toml hint as part of the path.
    pub fn new_with_explicit_format(
        path: CellPath,
        format: ImportFormat,
    ) -> buck2_error::Result<Self> {
        if path.parent().is_none() {
            return Err(ImportPathError::Invalid(path).into());
        }

        if path.path().as_str().contains('?') {
            return Err(ImportPathError::Invalid(path).into());
        }

        Ok(Self {
            path,
            format: Some(format),
        })
    }

    /// LSP creates imports for non-bzl files.
    pub fn new_hack_for_lsp(path: CellPath) -> buck2_error::Result<Self> {
        if path.parent().is_none() {
            return Err(ImportPathError::Invalid(path).into());
        }

        if path.path().as_str().contains('?') {
            return Err(ImportPathError::Invalid(path).into());
        }

        Ok(Self { path, format: None })
    }

    pub fn testing_new(path: &str) -> Self {
        let (cell, rem) = path.split_once("//").unwrap();
        let (cell_relative_path, filename) = rem.rsplit_once(':').unwrap();
        let path = CellRelativePath::unchecked_new(cell_relative_path)
            .join(FileName::unchecked_new(filename));
        Self::new(CellPath::new(CellName::testing_new(cell), &path)).unwrap()
    }

    pub fn cell(&self) -> CellName {
        self.path.cell()
    }

    pub fn path(&self) -> &CellPath {
        &self.path
    }

    /// The explicit format this file should be parsed as, if set via an `?as=`
    /// load hint. `None` means the module type should be inferred from the
    /// extension.
    pub fn format_override(&self) -> Option<ImportFormat> {
        self.format
    }

    /// Parent directory of the import path.
    pub fn path_parent(&self) -> CellPath {
        self.path
            .parent()
            .expect("constructor verified path has parent")
    }
}

impl Display for ImportPath {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.path)
    }
}
