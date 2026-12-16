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

//! Publish complete query results without including connection configuration or plans.
use std::fs;
use std::io;
use std::io::Write;
use std::path::Component;
use std::path::Path;
use std::path::PathBuf;

use goose_ir::GlobalContext;
use serde_json::Value;

use crate::output::QueryOutput;

fn check_text(value: &str) -> io::Result<()> {
    let upper = value.to_ascii_uppercase();
    if !crate::repl::safe_to_echo_sql(value)
        || [
            "TOKEN",
            "SECRET",
            "CREDENTIAL",
            "API-KEY",
            "APIKEY",
            "PASSWORD",
            "PASSWD",
            "PRIVATE KEY",
            "ACCESS KEY",
            "ACCESSKEY",
            "AUTHORIZATION",
            "SIGNATURE=",
        ]
        .iter()
        .any(|key| upper.contains(key))
    {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "Refusing to export possible credentials",
        ));
    }
    Ok(())
}

fn check_value(value: &Value) -> io::Result<()> {
    match value {
        Value::String(s) => check_text(s),
        Value::Array(values) => values.iter().try_for_each(check_value),
        Value::Object(fields) => fields.iter().try_for_each(|(key, value)| {
            check_text(key)?;
            check_value(value)
        }),
        _ => Ok(()),
    }
}

pub(crate) fn validate(path: &Path, sql: &str) -> io::Result<PathBuf> {
    check_text(sql)?;
    if path.file_name().is_none()
        || path.components().any(|c| c == Component::ParentDir)
        || path.to_string_lossy().contains("://")
    {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "Expected a new local evidence directory without parent traversal",
        ));
    }
    let host = GlobalContext::current();
    let dest = host.absolute_path(path)?;
    let parent = dest.parent().ok_or(io::ErrorKind::InvalidInput)?;
    // Consult the host before creating even a temporary directory.
    if host.host_file_regular_status(parent)? || !parent.is_dir() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "Expected a directory as evidence parent",
        ));
    }
    for ancestor in parent.ancestors() {
        if fs::symlink_metadata(ancestor)?.is_symlink() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "Symlink in evidence path",
            ));
        }
    }
    match fs::symlink_metadata(&dest) {
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(dest),
        Err(e) => Err(e),
        Ok(_) => Err(io::Error::new(
            io::ErrorKind::AlreadyExists,
            "Evidence destination already exists",
        )),
    }
}

pub(crate) fn save(path: &Path, sql: &str, result: &QueryOutput) -> io::Result<()> {
    let dest = validate(path, sql)?;
    let parent = dest.parent().ok_or(io::ErrorKind::InvalidInput)?;
    let mut builder = tempfile::Builder::new();
    builder.prefix(".goose-evidence-");
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        builder.permissions(fs::Permissions::from_mode(0o700));
    }
    let stage = builder.tempdir_in(parent)?;
    let host = GlobalContext::current();
    let write = |name: &str, bytes: &[u8]| -> io::Result<()> {
        let file = stage.path().join(name);
        host.create_host_file(&file, bytes)?;
        fs::OpenOptions::new().write(true).open(file)?.sync_all()
    };
    let count = result
        .batches
        .iter()
        .map(goose_vector::RowVector::active_rows)
        .sum();
    let metadata = result.metadata(count, count, false);
    check_value(&metadata)?;
    write("metadata.json", &serde_json::to_vec_pretty(&metadata)?)?;
    write("query.sql", sql.as_bytes())?;
    let file = stage.path().join("rows.jsonl");
    host.create_host_file(&file, &[])?;
    let mut rows = io::BufWriter::new(fs::OpenOptions::new().write(true).open(file)?);
    for batch in &result.batches {
        let batch = batch.compact();
        for index in 0..batch.num_rows {
            let row: Vec<_> = batch
                .get_row(index)
                .iter()
                .map(goose_control::scalar_to_json)
                .collect();
            row.iter().try_for_each(check_value)?;
            serde_json::to_writer(&mut rows, &row)?;
            rows.write_all(b"\n")?;
        }
    }
    rows.flush()?;
    rows.get_ref().sync_all()?;
    drop(rows);
    #[cfg(unix)]
    fs::File::open(stage.path())?.sync_all()?;
    publish(stage.path(), &dest)?;
    #[cfg(unix)]
    fs::File::open(parent)?.sync_all()?;
    Ok(())
}

#[cfg(any(target_os = "linux", target_os = "macos"))]
fn publish(stage: &Path, dest: &Path) -> io::Result<()> {
    use std::ffi::CString;
    use std::os::unix::ffi::OsStrExt;
    let from = CString::new(stage.as_os_str().as_bytes())?;
    let to = CString::new(dest.as_os_str().as_bytes())?;
    // SAFETY: Both paths are NUL-terminated and live through the call. Exclusive
    // rename fails if another writer created the destination after validation.
    let rc = unsafe {
        #[cfg(target_os = "linux")]
        {
            libc::renameat2(
                libc::AT_FDCWD,
                from.as_ptr(),
                libc::AT_FDCWD,
                to.as_ptr(),
                libc::RENAME_NOREPLACE,
            )
        }
        #[cfg(target_os = "macos")]
        {
            libc::renamex_np(from.as_ptr(), to.as_ptr(), libc::RENAME_EXCL)
        }
    };
    if rc == 0 {
        Ok(())
    } else {
        Err(io::Error::last_os_error())
    }
}

#[cfg(not(any(target_os = "linux", target_os = "macos")))]
fn publish(stage: &Path, dest: &Path) -> io::Result<()> {
    fs::rename(stage, dest)
}
