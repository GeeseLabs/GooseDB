// Copyright 2026 GooseDB Developers
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use std::path::Path;
use std::path::PathBuf;

use crate::IoError;

/// Recursively discovers all `.parquet` files under `path` (or returns `[path]` if it is a
/// single `.parquet` file), skipping hidden/staging directories (`.goose-tmp-*`, etc.),
/// in deterministic sorted order.
pub fn discover_parquet_files(path: &Path) -> exn::Result<Vec<PathBuf>, IoError> {
    if !path.exists() {
        return Err(exn::Exn::new(IoError::internal(format!(
            "Path does not exist: {}",
            path.display()
        ))));
    }
    if path.is_file() {
        if path
            .extension()
            .and_then(|e| e.to_str())
            .is_some_and(|e| e.eq_ignore_ascii_case("parquet"))
        {
            return Ok(vec![path.to_path_buf()]);
        }
        return Err(exn::Exn::new(IoError::data_corruption(format!(
            "File is not a .parquet file: {}",
            path.display()
        ))));
    }
    let mut files = Vec::new();
    collect_parquet_recursive(path, &mut files)?;
    files.sort();
    Ok(files)
}

fn collect_parquet_recursive(dir: &Path, out: &mut Vec<PathBuf>) -> exn::Result<(), IoError> {
    let entries = crate::local_io::read_dir(dir).map_err(|e| {
        IoError::internal(format!("Failed to read directory {}: {e}", dir.display()))
    })?;
    for entry in entries {
        let entry = entry.map_err(|e| {
            IoError::internal(format!("Directory entry error in {}: {e}", dir.display()))
        })?;
        let path = entry.path();
        let name = entry.file_name();
        let name_str = name.to_string_lossy();
        if crate::glob_hive::hidden_entry(&name_str) {
            continue;
        }
        let file_type = entry.file_type().map_err(|e| {
            IoError::internal(format!("Failed to read type of {}: {e}", path.display()))
        })?;
        if file_type.is_dir() {
            collect_parquet_recursive(&path, out)?;
        } else if file_type.is_file()
            && path
                .extension()
                .and_then(|e| e.to_str())
                .is_some_and(|e| e.eq_ignore_ascii_case("parquet"))
        {
            out.push(path);
        }
    }
    Ok(())
}
