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

//! Append-only single-file storage with checksummed catalog generations and column blocks.

#[cfg(any(test, feature = "test-utils"))]
mod reseal;
mod root;
mod scan;
mod write;

#[cfg(test)]
use std::collections::BTreeMap;
use std::collections::HashMap;
use std::io;
#[cfg(test)]
use std::io::Cursor;
#[cfg(test)]
use std::io::Seek;
#[cfg(test)]
use std::io::Write;
use std::path::Path;
#[cfg(test)]
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::OnceLock;

#[cfg(test)]
use catalog::CATALOG_CODEC_LZ4;
#[cfg(test)]
use catalog::CATALOG_CODEC_NONE;
use catalog::CatalogChain;
use catalog::CatalogView;
use exn::Result;
use goose_format::DATA_START;
use goose_format::MAX_CATALOG_BYTES;
use goose_format::ROOT_BYTES;
use goose_format::ROOT_SLOTS;
pub(super) use goose_format::SUPPORTED_INCOMPAT_FEATURES;
pub(super) use goose_format::SUPPORTED_RO_COMPAT_FEATURES;
pub(super) use goose_format::VERSION;
pub(super) use goose_format::catalog;
#[cfg(test)]
pub(super) use goose_format::codec;
#[cfg(test)]
pub(super) use goose_format::encoding;
pub(super) use goose_format::fsst;
pub(super) use goose_format::paged;
pub(super) use goose_format::schema;
pub(super) use goose_format::skip_index;
pub(super) use goose_format::stripe;
#[cfg(test)]
use goose_ir::ErrorCode;
use goose_ir::Schema;
use goose_vector::RowVector;
#[cfg(test)]
use goose_vector::TableSource;
#[cfg(test)]
use paged::PageCodec;
#[cfg(test)]
use paged::PageEncoding;
#[cfg(test)]
use paged::PageIndex;
#[cfg(any(test, feature = "test-utils"))]
#[doc(hidden)]
pub use reseal::reseal_checksums;
use root::CatalogCache;
#[cfg(test)]
use root::FOOTER;
#[cfg(test)]
use root::HEADER;
use root::LocationReader;
use root::ParsedCatalog;
use root::Root;
#[cfg(test)]
use root::RootDecode;
use scan::GooseScanCounters;
pub use scan::GooseScanMetrics;
pub(crate) use scan::GooseStageScan;
pub use scan::GooseTableSource;
pub(crate) use scan::open_goose_morsel_cursor_with_driver;
pub(crate) use scan::prefetch_goose_morsel;
pub(crate) use scan::read_goose_morsel_streaming_with_driver;
#[cfg(test)]
use stripe::BlockSpan;
#[cfg(test)]
use stripe::ColumnChunkMeta;
#[cfg(test)]
use stripe::READ_BATCH_ROWS;
use stripe::StripeWriter;
pub use write::GooseAutoCompactPolicy;
pub use write::GooseColumnWriteOptions;
pub use write::GooseCompactionReport;
pub use write::GooseCompactionTarget;
pub(crate) use write::GooseDestination;
pub use write::GooseFileWriter;
pub(crate) use write::GooseFragment;
pub use write::GooseSortKey;
pub use write::GooseStorageStats;
pub use write::GooseTableWriter;
pub use write::GooseWriteOptions;
pub use write::GooseWriteSummary;
pub(crate) use write::commit_goose_local;
pub(crate) use write::commit_goose_remote;
pub use write::compact_goose_db;
pub use write::compact_goose_db_for_target;
pub use write::compact_goose_db_if_needed;
use write::create_empty_local_locked;
use write::drop_table_local_locked;
use write::publish_remote_drop;
use write::write_table_local_locked;

use crate::IoError;
use crate::OpenDalObjectStore;
use crate::credentials::StorageCredentials;
use crate::is_remote_uri;
use crate::local_path_from_location;
use crate::object_store::ObjectStore;
use crate::prefetch::ObjectStoreScanOptions;
use crate::sink::SinkWriteMode;
use crate::sink::lock_sink_target;
const REMOTE_TAIL_BYTES: u64 = 512 << 10;
/// Opens of a local file that grows while it is read. Each retry follows a commit that landed
/// between taking the file length and reading the root slots.
const LOCAL_OPEN_ATTEMPTS: usize = 4;
const FRAGMENT_TABLE: &str = "data";

fn io_error(e: io::Error) -> IoError {
    if let Some(cause) = e.get_ref().and_then(|e| e.downcast_ref::<IoError>()) {
        return cause.clone();
    }
    match e.kind() {
        io::ErrorKind::NotFound => IoError::table_not_found(format!("Goose file: {e}")),
        io::ErrorKind::PermissionDenied => IoError::auth_required(format!("Goose file: {e}")),
        _ => IoError::transport(format!("Goose file: {e}")),
    }
}

/// Whether a path or object URI names a Goose database.
pub fn is_goose_location(location: &str) -> bool {
    let clean = location.split(['?', '#']).next().unwrap_or(location);
    has_native_extension(clean)
}

pub(crate) fn has_native_extension(path: &str) -> bool {
    path.rsplit_once('.')
        .is_some_and(|(_, ext)| ext.eq_ignore_ascii_case("goose"))
}

/// Most local catalogs a process keeps parsed.
const CACHED_LOCAL_CATALOGS: usize = 1024;
/// Fallback uncompressed catalog bytes kept parsed across local files when host memory capacity
/// is unavailable.
const CACHED_LOCAL_CATALOG_BYTES: u64 = 64 << 20;
/// Largest uncompressed catalog a process keeps parsed.
const CACHED_LOCAL_CATALOG_MAX_BYTES: u64 = 1 << 20;

fn cached_local_catalog_bytes() -> u64 {
    goose_ir::GlobalContext::current()
        .memory_capacity_bytes()
        .map_or(CACHED_LOCAL_CATALOG_BYTES, |mem| {
            (mem as u64 / 64).clamp(4 << 20, 256 << 20)
        })
}

/// What identifies the committed state of an open local file: its length, timestamps and
/// identity ([`crate::caching::file_handle_version`]) and both root slots. A commit appends and
/// republishes a slot, so it changes the length or the slots; a replacement changes the
/// identity. A slot rewrite of equal length can share both timestamps with the prior write
/// on a coarse filesystem, which the slot bytes still distinguish.
#[derive(Clone, PartialEq, Eq)]
struct LocalFileState {
    version: (u64, u64),
    slots: [u8; ROOT_SLOTS * ROOT_BYTES],
}

impl LocalFileState {
    fn read(reader: &LocationReader, len: u64) -> Option<Self> {
        let file = reader.as_local()?;
        let version = file.version().ok()?;
        if version.0 != len || len < DATA_START {
            return None;
        }
        let mut slots = [0; ROOT_SLOTS * ROOT_BYTES];
        file.read_exact_at(0, &mut slots).ok()?;
        Some(Self { version, slots })
    }
}

struct LocalCatalog {
    resolved: String,
    state: LocalFileState,
    parsed: ParsedCatalog,
    last_use: u64,
}

#[derive(Default)]
struct LocalCatalogEntries {
    by_location: HashMap<String, LocalCatalog>,
    bytes: u64,
    clock: u64,
}

/// Parsed catalogs and resolved paths of recently opened local files, keyed by the location
/// the caller named, bounded to [`CACHED_LOCAL_CATALOGS`] entries and
/// [`CACHED_LOCAL_CATALOG_BYTES`]. An entry serves a reopen only while the opened file is in
/// the state it was parsed from, so any commit, append or replacement reads the file again.
#[derive(Default)]
struct LocalCatalogs(parking_lot::Mutex<LocalCatalogEntries>);

impl LocalCatalogs {
    /// The resolved path and catalog of `location` when the opened file is in `state` and the
    /// resolved path still names it.
    fn get(&self, location: &str, state: &LocalFileState) -> Option<(String, ParsedCatalog)> {
        let (resolved, parsed) = {
            let mut guard = self.0.lock();
            let entries = &mut *guard;
            entries.clock += 1;
            let entry = entries
                .by_location
                .get_mut(location)
                .filter(|entry| entry.state == *state)?;
            entry.last_use = entries.clock;
            (entry.resolved.clone(), entry.parsed.clone())
        };
        (crate::caching::file_version(Path::new(&resolved)).ok()? == state.version)
            .then_some((resolved, parsed))
    }

    /// Records `db`, parsed after reading `state`, if the file still has that state.
    fn insert(&self, location: &str, state: LocalFileState, db: &GooseDb) {
        let bytes = db.chain.uncompressed_bytes;
        if bytes > CACHED_LOCAL_CATALOG_MAX_BYTES
            || db.file_len != state.version.0
            || goose_vector::ContainerMemory::current().is_some()
            || LocalFileState::read(&db.reader, db.file_len).as_ref() != Some(&state)
        {
            return;
        }
        let mut guard = self.0.lock();
        let entries = &mut *guard;
        entries.clock += 1;
        let entry = LocalCatalog {
            resolved: db.location.clone(),
            state,
            parsed: db.parsed(),
            last_use: entries.clock,
        };
        if let Some(prior) = entries.by_location.insert(location.to_owned(), entry) {
            entries.bytes -= prior.parsed.chain.uncompressed_bytes;
        }
        entries.bytes += bytes;
        let max_bytes = cached_local_catalog_bytes();
        while entries.by_location.len() > CACHED_LOCAL_CATALOGS || entries.bytes > max_bytes {
            let Some(oldest) = entries
                .by_location
                .iter()
                .min_by_key(|(_, entry)| entry.last_use)
                .map(|(key, _)| key.clone())
            else {
                break;
            };
            if let Some(evicted) = entries.by_location.remove(&oldest) {
                entries.bytes -= evicted.parsed.chain.uncompressed_bytes;
            }
        }
    }
}

/// A snapshot of a native Goose database. Local snapshots pin the open file across compaction.
pub struct GooseDb {
    location: String,
    reader: LocationReader,
    credentials: StorageCredentials,
    root: Root,
    catalog: Arc<CatalogView>,
    chain: CatalogChain,
    file_len: u64,
}

impl GooseDb {
    /// Opens an existing database and reads its committed table catalog.
    ///
    /// Reopening a local file that no commit, append or replacement changed reuses the
    /// catalog and resolved path this process parsed from it.
    pub fn inspect_location(
        location: &str,
        credentials: StorageCredentials,
    ) -> Result<Self, IoError> {
        let (reader, len) = LocationReader::open(location, credentials.clone())?;
        let Some(len) = len else {
            return Self::inspect_reader(location.to_owned(), reader, None, credentials);
        };
        let state = LocalFileState::read(&reader, len);
        let catalogs =
            goose_ir::GlobalContext::current().extension_or_init(|_| LocalCatalogs::default());
        if let Some((resolved, parsed)) = state.as_ref().and_then(|s| catalogs.get(location, s)) {
            return Ok(Self::from_parsed(resolved, reader, credentials, parsed));
        }
        let path = std::fs::canonicalize(local_path_from_location(location)?).map_err(io_error)?;
        let db = Self::inspect_local(&path, reader, len, credentials)?;
        if let Some(state) = state {
            catalogs.insert(location, state, &db);
        }
        Ok(db)
    }

    /// Reads the committed catalog of a local file that a concurrent writer may extend. A writer
    /// syncs its data and footer before it publishes the root slot, so a root pointing past the
    /// length this reader observed belongs to a newer commit, and reopening the file reads it.
    /// A file whose length is unchanged fails immediately.
    fn inspect_local(
        path: &Path,
        mut reader: LocationReader,
        mut len: u64,
        credentials: StorageCredentials,
    ) -> Result<Self, IoError> {
        let location = path.to_string_lossy().into_owned();
        let mut attempts = 1;
        loop {
            match Self::inspect_reader(location.clone(), reader, Some(len), credentials.clone()) {
                Err(_)
                    if attempts < LOCAL_OPEN_ATTEMPTS
                        && std::fs::metadata(path).is_ok_and(|m| m.len() != len) =>
                {
                    attempts += 1;
                    let (next, next_len) = LocationReader::open_local(path)?;
                    reader = next;
                    len = next_len.ok_or_else(|| IoError::internal("Missing Goose file size"))?;
                }
                result => return result,
            }
        }
    }

    /// Opens an existing database backed by an explicit [`ObjectStore`] and reads its committed
    /// table catalog.
    pub fn inspect_with_store(
        location: &str,
        store: Arc<dyn ObjectStore>,
    ) -> Result<Self, IoError> {
        Self::inspect_reader(
            location.to_owned(),
            LocationReader::Remote(store),
            None,
            StorageCredentials::default(),
        )
    }

    fn inspect_reader(
        location: String,
        reader: LocationReader,
        len: Option<u64>,
        credentials: StorageCredentials,
    ) -> Result<Self, IoError> {
        let parsed = CatalogCache::inspect(&location, &reader, len)?;
        Ok(Self::from_parsed(location, reader, credentials, parsed))
    }

    fn from_parsed(
        location: String,
        reader: LocationReader,
        credentials: StorageCredentials,
        parsed: ParsedCatalog,
    ) -> Self {
        let ParsedCatalog {
            root,
            catalog,
            chain,
            file_len,
        } = parsed;
        Self {
            location,
            reader,
            credentials,
            root,
            catalog,
            chain,
            file_len,
        }
    }

    fn parsed(&self) -> ParsedCatalog {
        ParsedCatalog {
            root: self.root,
            catalog: Arc::clone(&self.catalog),
            chain: self.chain,
            file_len: self.file_len,
        }
    }

    /// Opens a local database, creating and publishing an empty catalog if needed.
    pub fn open_or_create_local(path: impl AsRef<Path>) -> Result<Self, IoError> {
        let path = path.as_ref();
        if !path.try_exists().map_err(io_error)? {
            let _lock = lock_sink_target(path)?;
            if !path.try_exists().map_err(io_error)? {
                create_empty_local_locked(path)?;
            }
        }
        Self::inspect_location(&path.to_string_lossy(), StorageCredentials::default())
    }

    /// Format version recorded in this database's committed superblock (`2`).
    pub fn format_version(&self) -> u16 {
        self.root.version
    }

    /// Uncompressed rkyv catalog bytes across the active catalog segment chain.
    pub fn catalog_uncompressed_bytes(&self) -> u64 {
        self.chain.uncompressed_bytes
    }

    /// On-disk (compressed or inline) catalog bytes across the active catalog segment chain.
    pub fn catalog_compressed_bytes(&self) -> u64 {
        self.chain.compressed_bytes
    }

    /// Total on-disk bytes occupied by `PGI1` per-page zone-map indexes across all live tables.
    pub fn page_index_bytes(&self) -> u64 {
        let mut total = 0u64;
        for name in self.catalog.tables.keys() {
            if let Some(tv) = self.catalog.table(name) {
                for s_idx in 0..tv.num_stripes() {
                    if let Ok(sv) = tv.stripe(s_idx) {
                        for c_idx in 0..sv.num_columns() {
                            if let Ok(cv) = sv.column(c_idx) {
                                total = total.saturating_add(cv.page_index_bytes());
                            }
                        }
                    }
                }
            }
        }
        total
    }

    /// Estimates how much of this snapshot the next rewrite could reclaim.
    pub fn storage_stats(&self) -> GooseStorageStats {
        let mut live_data_bytes = 0_u64;
        let mut stripes = 0_usize;
        for table in self.catalog.tables.values() {
            stripes += table.total_stripes;
            live_data_bytes = live_data_bytes.saturating_add(table.total_storage_bytes);
        }
        let catalog_bytes =
            self.chain.compressed_bytes + (self.chain.depth as u64 + 1) * ROOT_BYTES as u64;
        let retained = DATA_START
            .saturating_add(live_data_bytes)
            .saturating_add(catalog_bytes);
        GooseStorageStats {
            generation: self.root.generation,
            file_bytes: self.file_len,
            committed_bytes: self.root.committed_len,
            live_data_bytes,
            catalog_bytes,
            reclaimable_bytes: self.file_len.saturating_sub(retained),
            catalog_delta_depth: self.chain.depth,
            tables: self.catalog.tables.len(),
            stripes,
        }
    }

    /// Lists the live tables and their schemas, ordered by table name.
    pub fn tables(&self) -> Result<Vec<(String, Schema)>, IoError> {
        Ok(self
            .catalog
            .tables
            .values()
            .map(|entry| (entry.name.clone(), entry.ir_schema.as_ref().clone()))
            .collect())
    }

    /// Returns the declared sort keys for `table`, resolved to column names.
    pub fn table_sort_keys(&self, table: &str) -> Option<Vec<GooseSortKey>> {
        let entry = self.catalog.tables.get(table)?;
        Some(
            entry
                .sort_keys
                .iter()
                .filter_map(|sk| {
                    let field = entry.schema.fields.iter().find(|f| f.id == sk.field_id)?;
                    Some(GooseSortKey {
                        column: field.name.clone(),
                        descending: sk.descending,
                        nulls_first: sk.nulls_first,
                    })
                })
                .collect(),
        )
    }

    /// Opens a named table or infers its name when the database contains one table.
    pub fn open_table(
        &self,
        name: impl Into<String>,
        table: Option<&str>,
    ) -> Result<GooseTableSource, IoError> {
        let entry = match table {
            Some(table) => self.catalog.tables.get(table).ok_or_else(|| {
                IoError::table_not_found(format!("Goose table '{table}' does not exist"))
            })?,
            None if self.catalog.tables.len() == 1 => self.catalog.tables.values().next().unwrap(),
            None => {
                let names = self
                    .catalog
                    .tables
                    .keys()
                    .map(String::as_str)
                    .collect::<Vec<_>>()
                    .join(", ");
                exn::bail!(IoError::invalid_sql(if names.is_empty() {
                    "Goose database has no tables".into()
                } else {
                    format!(
                        "Shared Goose file. Mount it as a Goose database and select a table explicitly. Available tables: {names}"
                    )
                }));
            }
        };
        let col_count = entry.ir_schema.len();
        Ok(GooseTableSource {
            name: name.into(),
            table_name: entry.name.clone(),
            location: self.location.clone(),
            data_end: self.root.catalog_offset,
            pre_pruned: 0,
            schema: entry.ir_schema.as_ref().clone(),
            catalog: self.catalog.clone(),
            write_options: entry.options.clone().into(),
            scan_options: ObjectStoreScanOptions::default(),
            reader: self.reader.clone(),
            credentials: self.credentials.clone(),
            scan_metrics: Arc::new(GooseScanCounters::default()),
            stats_cache: (0..col_count).map(|_| OnceLock::new()).collect(),
            ndv_cache: (0..col_count).map(|_| OnceLock::new()).collect(),
            sorted_bounds_cache: (0..col_count).map(|_| OnceLock::new()).collect(),
        })
    }

    /// Creates an empty table in a local database.
    pub fn create_table(
        path: impl AsRef<Path>,
        name: &str,
        schema: &Schema,
    ) -> Result<(), IoError> {
        Self::write_batches(path, name, schema, &[], SinkWriteMode::ErrorIfExists)
    }

    /// Drops a local table by publishing a new catalog.
    pub fn drop_table(path: impl AsRef<Path>, name: &str) -> Result<(), IoError> {
        let path = path.as_ref();
        let _lock = lock_sink_target(path)?;
        drop_table_local_locked(path, name)
    }

    /// Recheck exclusive table ownership under the same lock used by local writers.
    pub fn purge_table_file(
        location: &str,
        table: &str,
        credentials: StorageCredentials,
    ) -> Result<(), IoError> {
        credentials.location_policy().check_write_path(location)?;
        if is_remote_uri(location) {
            exn::bail!(IoError::invalid_sql(
                "Cannot safely purge a remote Goose file. Mount it as a Goose database and drop the named table"
            ));
        }
        let path = local_path_from_location(location)?;
        let _lock = lock_sink_target(&path)?;
        crate::validate_dataset_ancestors(location, &credentials)?;
        let db = Self::inspect_location(location, credentials)?;
        if db.catalog.tables.len() != 1 || !db.catalog.tables.contains_key(table) {
            exn::bail!(IoError::invalid_sql(
                "Cannot purge a shared or changed Goose file. Mount it as a Goose database and drop the named table"
            ));
        }
        drop(db);
        std::fs::remove_file(&path).map_err(|err| crate::local_access_error(&path, err))?;
        Ok(())
    }

    /// Creates or replaces an empty table with persistent write settings.
    pub fn create_table_at_with_options(
        location: &str,
        name: &str,
        schema: &Schema,
        replace: bool,
        credentials: StorageCredentials,
        options: GooseWriteOptions,
    ) -> Result<(), IoError> {
        options.validate_for_schema(schema)?;
        credentials.location_policy().check_write_path(location)?;
        let mut config = crate::sink::SinkConfig::new(location).with_credentials(credentials);
        config.goose_options = Some(options);
        config.format = crate::sink::SinkFormat::Goose;
        config.table_name = Some(name.to_owned());
        config.write_mode = if replace {
            SinkWriteMode::Overwrite
        } else {
            SinkWriteMode::ErrorIfExists
        };
        crate::sink::commit_sink(&config, schema, Vec::new())?;
        Ok(())
    }

    /// Drops a table while preserving all other tables in the same database.
    pub fn drop_table_at(
        location: &str,
        name: &str,
        credentials: StorageCredentials,
    ) -> Result<(), IoError> {
        credentials.location_policy().check_write_path(location)?;
        crate::validate_dataset_ancestors(location, &credentials)?;
        if is_remote_uri(location) {
            let store = OpenDalObjectStore::from_uri(location, credentials)?;
            publish_remote_drop(&store, location, name)
        } else {
            Self::drop_table(local_path_from_location(location)?, name)
        }
    }

    /// Appends batches to a local table, creating it if absent.
    pub fn append_batches(
        path: impl AsRef<Path>,
        name: &str,
        schema: &Schema,
        batches: &[RowVector],
    ) -> Result<(), IoError> {
        Self::write_batches(path, name, schema, batches, SinkWriteMode::Append)
    }

    fn write_batches(
        path: impl AsRef<Path>,
        name: &str,
        schema: &Schema,
        batches: &[RowVector],
        mode: SinkWriteMode,
    ) -> Result<(), IoError> {
        let path = path.as_ref();
        let _lock = lock_sink_target(path)?;
        write_table_local_locked(path, name, schema, mode, None, |file, target| {
            let mut writer = StripeWriter::new(schema, target.prepare_options(schema)?);
            for batch in batches {
                target.push_batch(file, &mut writer, batch)?;
            }
            target.flush_writer(file, &mut writer)
        })
    }
}

pub(super) fn to_format_predicate(
    value: crate::parquet_decoder::EarlyPredicate,
) -> goose_format::predicate::EarlyPredicate {
    use goose_format::predicate::EarlyPredicate as Output;

    use crate::parquet_decoder::EarlyPredicate as Input;
    match value {
        Input::IsNull => Output::IsNull,
        Input::IsNotNull => Output::IsNotNull,
        Input::Runtime(filter) => Output::Runtime(filter),
        Input::Cmp { op, lit } => Output::Cmp { op, lit },
        Input::Between { low, high } => Output::Between { low, high },
        Input::InSet(values) => Output::InSet(values),
        Input::Like(pattern) => Output::Like(pattern),
        Input::NotLike(pattern) => Output::NotLike(pattern),
    }
}

pub(super) fn to_io_column_stats(stats: goose_format::ColumnStats) -> crate::stats::ColumnStats {
    crate::stats::ColumnStats {
        min: stats.min,
        max: stats.max,
        null_count: stats.null_count,
        nan_count: None,
    }
}

pub(crate) type ColumnSummaries = Vec<(u32, u64, crate::stats::ColumnStats)>;

pub(super) fn to_io_column_summaries(
    summaries: goose_format::catalog::ColumnSummaries,
) -> ColumnSummaries {
    summaries
        .into_iter()
        .map(|(id, bytes, stats)| (id, bytes, to_io_column_stats(stats)))
        .collect()
}

impl GooseTableSource {
    fn table_location(&self) -> Result<&catalog::TableLocation, IoError> {
        self.catalog.tables.get(&self.table_name).ok_or_else(|| {
            IoError::table_not_found(format!("Goose table '{}' does not exist", self.table_name))
                .into()
        })
    }

    /// Field IDs stored for the table's columns, in schema order.
    pub(crate) fn field_ids(&self) -> Result<Vec<u32>, IoError> {
        Ok(self
            .table_location()?
            .schema
            .fields
            .iter()
            .map(|f| f.id)
            .collect())
    }

    /// Whether the writer assigned the field IDs from an external schema; see
    /// [`catalog::ASSIGNED_FIELD_IDS_KEY`]. Positional IDs alone do not identify a column across
    /// schemas.
    pub(crate) fn has_assigned_field_ids(&self) -> Result<bool, IoError> {
        Ok(self
            .table_location()?
            .metadata
            .get(catalog::ASSIGNED_FIELD_IDS_KEY)
            .is_some_and(|v| v == "true"))
    }

    /// Committed row count of the table.
    pub(crate) fn total_rows(&self) -> Result<u64, IoError> {
        Ok(self.table_location()?.total_rows)
    }

    /// Table-level column statistics; see [`catalog::summarize_columns`].
    pub(crate) fn column_summaries(&self) -> Result<ColumnSummaries, IoError> {
        let loc = self.table_location()?;
        Ok(to_io_column_summaries(catalog::summarize_columns(
            &loc.schema,
            &loc.column_summaries,
        )))
    }

    /// `(stripe_id, num_rows)` of each stripe in row order. A row's ordinal position in the
    /// table is the sum of the rows of the stripes before its own plus its offset in it.
    pub(crate) fn stripe_rows(&self) -> Result<Vec<(u64, u64)>, IoError> {
        let tv = catalog::TableView {
            catalog: self.catalog.as_ref(),
            loc: self.table_location()?,
        };
        (0..tv.num_stripes())
            .map(|i| {
                let sv = tv.stripe(i)?;
                Ok((sv.stripe_id(), sv.num_rows()))
            })
            .collect()
    }

    /// Zone-map statistics of each column in stripe `stripe_idx`, when recorded.
    pub(crate) fn stripe_column_stats(
        &self,
        stripe_idx: usize,
    ) -> Result<Vec<Option<crate::stats::ColumnStats>>, IoError> {
        let tv = catalog::TableView {
            catalog: self.catalog.as_ref(),
            loc: self.table_location()?,
        };
        let sv = tv.stripe(stripe_idx)?;
        Ok(self
            .schema
            .fields
            .iter()
            .enumerate()
            .map(|(c, field)| {
                (c < sv.num_columns())
                    .then(|| {
                        sv.column(c)
                            .ok()?
                            .stats(&field.data_type)
                            .ok()
                            .map(to_io_column_stats)
                    })
                    .flatten()
            })
            .collect())
    }
}

#[cfg(test)]
mod compat_corpus;
#[cfg(test)]
mod tests;

#[cfg(test)]
mod local_catalog_tests {
    use goose_ir::DataType;
    use goose_ir::Field;
    use goose_ir::ScalarValue;
    use goose_vector::Vector;

    use super::*;

    fn ints(values: &[i64]) -> RowVector {
        let schema = Schema::new(vec![Field::new("id", DataType::Int64, false)]);
        let scalars: Vec<ScalarValue> = values.iter().copied().map(ScalarValue::Int64).collect();
        let column = Arc::new(Vector::from_scalars(&DataType::Int64, &scalars).unwrap());
        RowVector::new(Arc::new(schema), vec![column]).unwrap()
    }

    fn append(path: &Path, values: &[i64]) {
        let batch = ints(values);
        GooseDb::append_batches(path, "data", &batch.schema, std::slice::from_ref(&batch)).unwrap();
    }

    fn open(path: &Path) -> GooseDb {
        GooseDb::inspect_location(&path.to_string_lossy(), StorageCredentials::default()).unwrap()
    }

    fn ids(db: &GooseDb) -> Vec<i64> {
        let source = db.open_table("data", None).unwrap();
        let (morsels, _) = source.plan_morsels(None, &[], 1024).unwrap();
        let mut ids = Vec::new();
        for morsel in &morsels {
            for batch in source.read_morsel(morsel, 1024).unwrap() {
                let batch = batch.compact();
                ids.extend((0..batch.num_rows).map(|row| match batch.get_row(row)[0] {
                    ScalarValue::Int64(id) => id,
                    ref other => panic!("unexpected {other:?}"),
                }));
            }
        }
        ids
    }

    /// Reopening any of several unchanged files reuses its parsed catalog; an append, a
    /// replacement or a retargeted link reads the file again.
    #[test]
    fn reopened_local_files_reuse_catalogs_until_they_change() {
        // The catalog cache is disabled when the host reports a container limit.
        let context = goose_ir::GlobalContext::builder_from_host()
            .cgroup_memory_limit_bytes(None)
            .build();
        let _guard = context.enter();
        let dir = tempfile::tempdir().unwrap();
        let dir_path = std::fs::canonicalize(dir.path()).unwrap();
        let (a, b) = (dir_path.join("a.goose"), dir_path.join("b.goose"));
        append(&a, &[1, 2]);
        append(&b, &[3]);
        let first = open(&a);
        let other = open(&b);
        assert!(Arc::ptr_eq(&open(&a).catalog, &first.catalog));
        assert!(Arc::ptr_eq(&open(&b).catalog, &other.catalog));
        let cached = context.extension_or_init(|_| LocalCatalogs::default());
        assert_eq!(cached.0.lock().by_location.len(), 2);

        let first_catalog = Arc::clone(&first.catalog);
        drop(first);
        append(&a, &[4]);
        let appended = open(&a);
        assert!(!Arc::ptr_eq(&appended.catalog, &first_catalog));
        assert_eq!(ids(&appended), [1, 2, 4]);
        assert!(Arc::ptr_eq(&open(&a).catalog, &appended.catalog));

        let appended_catalog = Arc::clone(&appended.catalog);
        drop(appended);
        std::fs::remove_file(&a).unwrap();
        append(&a, &[9]);
        let replaced = open(&a);
        assert!(!Arc::ptr_eq(&replaced.catalog, &appended_catalog));
        assert_eq!(ids(&replaced), [9]);

        #[cfg(unix)]
        {
            let link = dir_path.join("link.goose");
            std::os::unix::fs::symlink(&a, &link).unwrap();
            let linked = open(&link);
            assert_eq!(linked.location, a.to_string_lossy());
            let again = open(&link);
            assert_eq!(again.location, a.to_string_lossy());
            assert!(Arc::ptr_eq(&again.catalog, &linked.catalog));
            std::fs::remove_file(&link).unwrap();
            std::os::unix::fs::symlink(&b, &link).unwrap();
            let retargeted = open(&link);
            assert_eq!(retargeted.location, b.to_string_lossy());
            assert_eq!(ids(&retargeted), [3]);
        }
    }

    /// A rewrite of a root slot that keeps the length and timestamps still reads the file
    /// again, since the cached slot bytes differ.
    #[test]
    fn rewritten_root_slot_of_equal_length_invalidates_the_cached_catalog() {
        use std::io::Seek;
        use std::io::SeekFrom;
        use std::io::Write;

        let context = goose_ir::GlobalContext::builder_from_host().build();
        let _guard = context.enter();
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("slots.goose");
        append(&path, &[1]);
        let before = open(&path).root;
        append(&path, &[2]);
        let latest = open(&path);
        assert_eq!(ids(&latest), [1, 2]);
        let mut file = std::fs::OpenOptions::new().write(true).open(&path).unwrap();
        file.seek(SeekFrom::Start(latest.root.slot())).unwrap();
        file.write_all(&[0; ROOT_BYTES]).unwrap();
        // Model a filesystem where the slot write landed in the same timestamp tick.
        let version = crate::caching::file_handle_version(&file).unwrap();
        let catalogs = context.extension_or_init(|_| LocalCatalogs::default());
        for entry in catalogs.0.lock().by_location.values_mut() {
            entry.state.version = version;
        }
        let root_cache = context.extension_or_init(|_| CatalogCache::default());
        if let Some(entry) = root_cache.0.lock().as_mut() {
            entry.version = version;
        }
        let fallback = open(&path);
        assert_eq!(fallback.root, before);
        assert_eq!(ids(&fallback), [1]);
    }
}
