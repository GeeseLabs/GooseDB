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

use std::io::Seek;
use std::io::SeekFrom;
use std::io::Write;
use std::path::Path;
use std::sync::Arc;

use bytes::Bytes;
use exn::Result;
pub(super) use goose_format::catalog::FOOTER;
pub(super) use goose_format::catalog::HEADER;
pub(super) use goose_format::catalog::Root;
pub(super) use goose_format::catalog::RootDecode;

use super::MAX_CATALOG_BYTES;
use super::REMOTE_TAIL_BYTES;
use super::ROOT_BYTES;
use super::ROOT_SLOTS;
use super::SUPPORTED_INCOMPAT_FEATURES;
use super::SUPPORTED_RO_COMPAT_FEATURES;
use super::VERSION;
use super::catalog::CatalogChain;
use super::catalog::CatalogRead;
use super::catalog::CatalogView;
use super::catalog::compress_catalog_payload;
use super::catalog::read_catalog;
use super::io_error;
use crate::IoError;
use crate::PreadFile;
use crate::credentials::StorageCredentials;
use crate::is_remote_uri;
use crate::local_path_from_location;
use crate::object_store::ByteRange;
use crate::object_store::CoalesceOptions;
use crate::object_store::ObjectStore;
use crate::object_store::admitted_file_len;
use crate::object_store::admitted_metadata_range;
use crate::object_store::admitted_try_read_suffix;
use crate::object_store::run_io;

// CatalogSnapshot and GooseTableEntry have been replaced by zero-copy rkyv
// `catalog::CatalogView` (read path) and `catalog::OwnedCatalog` (write path).

pub(super) fn read_local_root(file: &PreadFile, len: u64) -> Result<CatalogRead, IoError> {
    read_local_catalog(file, len, &[])
}

fn read_local_catalog(file: &PreadFile, len: u64, slots: &[u8]) -> Result<CatalogRead, IoError> {
    read_committed_catalog(len, RootDecode::Invalid, |offset, len| {
        if offset < slots.len() as u64
            && let Some(bytes) = slots.get(offset as usize..offset as usize + len)
        {
            return Ok(Bytes::copy_from_slice(bytes));
        }
        let mut bytes = vec![0; len];
        file.read_exact_at(offset, &mut bytes)?;
        Ok(Bytes::from(bytes))
    })
}

/// Opens a remote root with one suffix GET that returns both the object length and its tail.
/// Stores without suffix reads take a length request and a tail range GET instead.
fn read_remote_root(store: &Arc<dyn ObjectStore>, key: &str) -> Result<CatalogRead, IoError> {
    let (len, tail) = match admitted_try_read_suffix(store, key, REMOTE_TAIL_BYTES as usize)? {
        Some(suffix) => suffix,
        None => {
            let len = admitted_file_len(store, key)?;
            let start = len.saturating_sub(REMOTE_TAIL_BYTES);
            let tail = admitted_metadata_range(store, key, start, (len - start) as usize)?;
            (len, tail)
        }
    };
    remote_root_from_tail(store, key, len, tail)
}

/// Opens a remote root of known length with one tail range GET and no length request.
fn read_remote_root_with_len(
    store: &Arc<dyn ObjectStore>,
    key: &str,
    len: u64,
) -> Result<CatalogRead, IoError> {
    let start = len.saturating_sub(REMOTE_TAIL_BYTES);
    let tail = admitted_metadata_range(store, key, start, (len - start) as usize)?;
    remote_root_from_tail(store, key, len, tail)
}

/// The byte range `[start, start + size)` holding the tail that a remote open of an object of
/// `len` bytes reads first. A catalog outside it costs one more range read.
pub(super) fn remote_tail_range(len: u64) -> (u64, usize) {
    let start = len.saturating_sub(REMOTE_TAIL_BYTES);
    (start, (len - start) as usize)
}

/// Reads the committed catalog from a prefetched tail; see [`remote_tail_range`].
pub(super) fn remote_root_from_tail(
    store: &Arc<dyn ObjectStore>,
    key: &str,
    len: u64,
    tail: Bytes,
) -> Result<CatalogRead, IoError> {
    let start = len.saturating_sub(REMOTE_TAIL_BYTES);
    if tail.len() as u64 != len - start {
        exn::bail!(IoError::data_corruption("Short Goose object tail"));
    }
    read_committed_catalog(len, root_from_tail(&tail, len), |offset, size| {
        if let Some(relative) = offset.checked_sub(start)
            && let Ok(relative) = usize::try_from(relative)
            && relative
                .checked_add(size)
                .is_some_and(|end| end <= tail.len())
        {
            return Ok(tail.slice(relative..relative + size));
        }
        admitted_metadata_range(store, key, offset, size)
    })
}

pub(super) fn root_from_tail(tail: &[u8], len: u64) -> RootDecode {
    let Some(footer_start) = tail.len().checked_sub(ROOT_BYTES) else {
        return RootDecode::Invalid;
    };
    let Ok(footer) = tail[footer_start..].try_into() else {
        return RootDecode::Invalid;
    };
    match Root::decode_checked(footer, FOOTER, len) {
        RootDecode::Valid(root) if root.committed_len == len => RootDecode::Valid(root),
        RootDecode::Valid(_) => RootDecode::Unsupported(
            "Goose tail footer committed_len does not match file length".into(),
        ),
        other => other,
    }
}

pub(super) fn read_committed_catalog(
    len: u64,
    latest_decode: RootDecode,
    mut read: impl FnMut(u64, usize) -> Result<Bytes, IoError>,
) -> Result<CatalogRead, IoError> {
    fn read_checked(
        root: Root,
        len: u64,
        read: &mut impl FnMut(u64, usize) -> Result<Bytes, IoError>,
    ) -> Result<CatalogRead, IoError> {
        let footer = read(root.committed_len - ROOT_BYTES as u64, ROOT_BYTES)?;
        let decoded = footer
            .as_ref()
            .try_into()
            .ok()
            .map_or(RootDecode::Invalid, |bytes| {
                Root::decode_checked(bytes, FOOTER, len)
            });
        match decoded {
            RootDecode::Valid(r) if r == root => {}
            RootDecode::Unsupported(msg) => {
                exn::bail!(IoError::data_corruption(msg));
            }
            _ => {
                exn::bail!(IoError::data_corruption("Invalid Goose committed footer"));
            }
        }
        read_catalog(root, len, |segment| {
            read(segment.offset, segment.compressed_len as usize)
        })
    }

    if let RootDecode::Unsupported(msg) = latest_decode {
        exn::bail!(IoError::data_corruption(msg));
    }
    // Only an invalid root-slot CRC may fall back to another root slot. Once a root slot's own
    // CRC passes, `publish_local` has already `sync_data`'d its catalog & footer; any subsequent
    // footer/catalog CRC, bounds, decompression, or verification error is fatal and MUST NOT
    // silently roll back to an older generation (which would risk truncating newer data on append).
    if let RootDecode::Valid(root) = latest_decode {
        return read_checked(root, len, &mut read);
    }

    let mut candidates = Vec::new();
    for offset in [0, ROOT_BYTES as u64] {
        if offset + ROOT_BYTES as u64 > len {
            continue;
        }
        let bytes = read(offset, ROOT_BYTES)?;
        let decoded = bytes
            .as_ref()
            .try_into()
            .ok()
            .map_or(RootDecode::Invalid, |raw| {
                Root::decode_checked(raw, HEADER, len)
            });
        match decoded {
            RootDecode::Valid(root) if root.slot() == offset => {
                candidates.push(root);
            }
            RootDecode::Valid(_) => {
                exn::bail!(IoError::data_corruption(
                    "Goose root placed in wrong header slot"
                ));
            }
            RootDecode::Unsupported(msg) => {
                exn::bail!(IoError::data_corruption(msg));
            }
            RootDecode::Invalid => {}
        }
    }
    candidates.sort_by_key(|root| std::cmp::Reverse(root.generation));
    if let Some(root) = candidates.into_iter().next() {
        return read_checked(root, len, &mut read);
    }
    exn::bail!(IoError::data_corruption(
        "No valid committed Goose superblock"
    ))
}

pub(super) fn check_ro_compat_writable(root: Root) -> Result<(), IoError> {
    let unknown = root.ro_compat_features & !SUPPORTED_RO_COMPAT_FEATURES;
    if unknown != 0 {
        exn::bail!(IoError::invalid_sql(format!(
            "Cannot modify Goose file: unsupported read-only-compatible feature flags 0x{unknown:016x}"
        )));
    }
    Ok(())
}

pub(super) fn write_footer(
    out: &mut (impl Seek + Write),
    generation: u64,
    fb_bytes: &[u8],
) -> Result<Root, IoError> {
    let catalog_offset = out.stream_position().map_err(io_error)?;
    if fb_bytes.len() > MAX_CATALOG_BYTES {
        exn::bail!(IoError::overflow("Goose catalog exceeds 64 MiB"));
    }
    let (payload, catalog_codec) = compress_catalog_payload(fb_bytes);
    let committed_len = catalog_offset
        .checked_add(payload.len() as u64 + ROOT_BYTES as u64)
        .ok_or_else(|| IoError::overflow("Goose file length overflow"))?;
    let root = Root {
        version: VERSION,
        catalog_codec,
        incompat_features: SUPPORTED_INCOMPAT_FEATURES,
        ro_compat_features: SUPPORTED_RO_COMPAT_FEATURES,
        generation,
        committed_len,
        catalog_offset,
        compressed_len: payload.len() as u64,
        uncompressed_len: fb_bytes.len() as u64,
        catalog_crc32: crc32fast::hash(&payload),
    };
    out.write_all(&payload).map_err(io_error)?;
    out.write_all(&root.encode(FOOTER)).map_err(io_error)?;
    Ok(root)
}

pub(super) fn write_slot(out: &mut (impl Seek + Write), root: Root) -> Result<(), IoError> {
    out.seek(SeekFrom::Start(root.slot())).map_err(io_error)?;
    out.write_all(&root.encode(HEADER)).map_err(io_error)?;
    Ok(())
}

#[derive(Clone)]
pub(super) enum LocationReader {
    Local(Arc<PreadFile>),
    Remote(Arc<dyn ObjectStore>),
}

impl LocationReader {
    pub(super) fn open(
        location: &str,
        credentials: StorageCredentials,
    ) -> Result<(Self, Option<u64>), IoError> {
        if crate::is_stdin_location(location) || crate::contains_glob(location) {
            exn::bail!(IoError::invalid_sql(
                "Expected a single Goose database file"
            ));
        }
        credentials.location_policy().check_read_path(location)?;
        if is_remote_uri(location) {
            let store = crate::open_store_for_location(location, credentials)?;
            Ok((Self::Remote(store), None))
        } else {
            let path = local_path_from_location(location)?;
            Self::open_local(&path)
        }
    }

    pub(super) fn open_local(path: &Path) -> Result<(Self, Option<u64>), IoError> {
        let meta = std::fs::metadata(path).map_err(io_error)?;
        if !meta.is_file() {
            exn::bail!(IoError::invalid_sql(
                "Goose database must be a regular file"
            ));
        }
        let pread = PreadFile::open(path)?;
        let len = parquet::file::reader::Length::len(&pread);
        Ok((Self::Local(Arc::new(pread)), Some(len)))
    }

    pub(super) fn as_local(&self) -> Option<&Arc<PreadFile>> {
        match self {
            Self::Local(file) => Some(file),
            Self::Remote(_) => None,
        }
    }

    pub(super) fn root(&self, key: &str, len: Option<u64>) -> Result<CatalogRead, IoError> {
        match self {
            Self::Local(file) => read_local_root(
                file,
                len.ok_or_else(|| IoError::internal("Missing Goose file size"))?,
            ),
            Self::Remote(store) => match len {
                Some(len) => read_remote_root_with_len(store, key, len),
                None => read_remote_root(store, key),
            },
        }
    }

    pub(super) fn read_range(&self, key: &str, offset: u64, len: usize) -> Result<Bytes, IoError> {
        if len == 0 {
            return Ok(Bytes::new());
        }
        match self {
            Self::Local(file) => Ok(file.read_column_chunk(offset, len)?.data().clone()),
            Self::Remote(store) => {
                let store = Arc::clone(store);
                let key = key.to_owned();
                let ranges = [ByteRange::new(offset, len)];
                let opts = CoalesceOptions {
                    max_gap_bytes: 0,
                    ..Default::default()
                };
                let mut res =
                    run_io(async move { store.get_ranges_coalesced(&key, &ranges, opts).await })?;
                res.pop()
                    .ok_or_else(|| IoError::data_corruption("Missing Goose range read").into())
            }
        }
    }

    /// Reads multiple byte ranges, coalescing ranges separated by <= `max_gap_bytes` into single
    /// I/O calls.
    pub(super) fn read_ranges_coalesced_with_gap(
        &self,
        key: &str,
        ranges: &[(u64, usize)],
        max_gap_bytes: u64,
    ) -> Result<(Vec<Bytes>, u64), IoError> {
        const COALESCE_MAX_RUN_BYTES: u64 = 16 << 20;
        if ranges.is_empty() {
            return Ok((Vec::new(), 0));
        }
        match self {
            Self::Local(file) => {
                // Sort range indices by file offset and coalesce gaps <= `max_gap_bytes` (up to
                // 16 MiB) into a single `pread`, minimizing syscalls without over-reading across
                // sub-stripe morsels when `max_gap_bytes == 0`.
                let mut order: Vec<usize> = (0..ranges.len()).collect();
                order.sort_by_key(|&idx| (ranges[idx].0, ranges[idx].1));
                let mut out = vec![Bytes::new(); ranges.len()];
                let mut total_bytes = 0u64;
                let mut i = 0usize;
                while i < order.len() {
                    let first = ranges[order[i]];
                    let run_start = first.0;
                    let mut run_end = run_start.saturating_add(first.1 as u64);
                    let mut j = i + 1;
                    while j < order.len() {
                        let (off, len) = ranges[order[j]];
                        let next_end = run_end.max(off.saturating_add(len as u64));
                        if off <= run_end.saturating_add(max_gap_bytes)
                            && next_end.saturating_sub(run_start) <= COALESCE_MAX_RUN_BYTES
                        {
                            run_end = next_end;
                            j += 1;
                        } else {
                            break;
                        }
                    }
                    let run_len = (run_end - run_start) as usize;
                    let chunk = if run_len == 0 {
                        Bytes::new()
                    } else {
                        total_bytes += run_len as u64;
                        file.read_column_chunk(run_start, run_len)?.data().clone()
                    };
                    for &orig_idx in &order[i..j] {
                        let (off, len) = ranges[orig_idx];
                        let rel = (off - run_start) as usize;
                        out[orig_idx] = chunk.slice(rel..rel + len);
                    }
                    i = j;
                }
                Ok((out, total_bytes))
            }
            Self::Remote(store) => {
                let store = Arc::clone(store);
                let key = key.to_owned();
                let byte_ranges: Vec<_> = ranges
                    .iter()
                    .map(|&(off, len)| ByteRange::new(off, len))
                    .collect();
                let opts = CoalesceOptions {
                    max_gap_bytes: max_gap_bytes as usize,
                    ..Default::default()
                };
                let res =
                    run_io(
                        async move { store.get_ranges_coalesced(&key, &byte_ranges, opts).await },
                    )?;
                let total_bytes: u64 = res.iter().map(|b| b.len() as u64).sum();
                Ok((res, total_bytes))
            }
        }
    }
}

#[derive(Clone)]
pub(super) struct ParsedCatalog {
    pub(super) root: Root,
    pub(super) catalog: Arc<CatalogView>,
    pub(super) chain: CatalogChain,
    pub(super) file_len: u64,
}

impl From<CatalogRead> for ParsedCatalog {
    fn from(read: CatalogRead) -> Self {
        Self {
            root: read.root,
            catalog: read.catalog,
            chain: read.chain,
            file_len: read.file_len,
        }
    }
}

pub(super) struct CachedCatalog {
    path: String,
    pub(super) version: (u64, u64),
    slots: [u8; ROOT_SLOTS * ROOT_BYTES],
    parsed: ParsedCatalog,
}

#[derive(Default)]
pub(super) struct CatalogCache(pub(super) parking_lot::Mutex<Option<CachedCatalog>>);

impl CatalogCache {
    pub(super) fn inspect(
        location: &str,
        reader: &LocationReader,
        len: Option<u64>,
    ) -> Result<ParsedCatalog, IoError> {
        let (LocationReader::Local(file), Some(len)) = (reader, len) else {
            return reader.root(location, len).map(Into::into);
        };
        let version = || {
            file.metadata()
                .ok()
                .and_then(|m| crate::caching::metadata_version(&m).ok())
        };
        let Some(key) = version().filter(|k| k.0 == len && len >= (ROOT_SLOTS * ROOT_BYTES) as u64)
        else {
            return read_local_root(file, len).map(Into::into);
        };
        // An equal-length slot rewrite can share both filesystem timestamps with the prior write.
        let mut slots = [0; ROOT_SLOTS * ROOT_BYTES];
        file.read_exact_at(0, &mut slots)?;
        let cache = goose_ir::GlobalContext::current().extension_or_init(|_| Self::default());
        if let Some(entry) =
            cache.0.lock().as_ref().filter(|entry| {
                entry.path == location && entry.version == key && entry.slots == slots
            })
        {
            return Ok(entry.parsed.clone());
        }
        let parsed = ParsedCatalog::from(read_local_catalog(file, len, &slots)?);
        if parsed.chain.uncompressed_bytes <= 1024 * 1024
            && version() == Some(key)
            && goose_vector::ContainerMemory::current().is_none()
        {
            *cache.0.lock() = Some(CachedCatalog {
                path: location.into(),
                version: key,
                slots,
                parsed: parsed.clone(),
            });
        }
        Ok(parsed)
    }
}

impl super::GooseDb {
    /// Opens a remote database whose length is known, such as an Apache Iceberg data file
    /// whose manifest records its size. A prefetched tail from [`Self::remote_tail_range`]
    /// replaces the first read; without one, a single range GET reads it. No length request
    /// is issued either way.
    pub(crate) fn inspect_remote_with_len(
        location: &str,
        store: Arc<dyn ObjectStore>,
        len: u64,
        tail: Option<Bytes>,
    ) -> Result<Self, IoError> {
        let read = match tail {
            Some(tail) => remote_root_from_tail(&store, location, len, tail)?,
            None => read_remote_root_with_len(&store, location, len)?,
        };
        let ParsedCatalog {
            root,
            catalog,
            chain,
            file_len,
        } = read.into();
        Ok(Self {
            location: location.to_owned(),
            reader: LocationReader::Remote(store),
            credentials: StorageCredentials::default(),
            root,
            catalog,
            chain,
            file_len,
        })
    }

    /// The tail range a remote open of a `len`-byte database reads first.
    pub(crate) fn remote_tail_range(len: u64) -> (u64, usize) {
        remote_tail_range(len)
    }
}
