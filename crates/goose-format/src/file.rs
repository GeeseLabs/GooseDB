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

//! Pure self-describing single-table `.goose` v3 columnar file format.
//!
//! A v3 `.goose` file is strictly immutable once written and identical across local single-file
//! scans, directory workspaces, S3 part datasets, and Iceberg DataFiles:
//!
//! ```text
//! [0 .. 12)                     12-byte FileHeader (magic + version=3 + flags=0, never rewritten)
//! [12 .. footer_offset)         Sequential immutable Stripes (paged column chunks + PGI1 + skip indexes)
//! [footer_offset .. EOF - 56)   rkyv GooseFileFooter (optional LZ4 when > 64 KiB)
//! [EOF - 56 .. EOF)             56-byte FileTrailer (offsets, lengths, CRCs, feature bits, magic)
//! ```

use std::collections::BTreeMap;
use std::io::Seek;
use std::io::Write;
use std::sync::Arc;

use bytes::Bytes;
use exn::Result;
use goose_ir::Schema;
use goose_vector::RowVector;
use rkyv::rancor::Error;
use rkyv::util::AlignedVec;

use crate::IoError;
use crate::MAGIC;
use crate::catalog::ASSIGNED_FIELD_IDS_KEY;
use crate::catalog::Extensions;
use crate::catalog::MAX_FIELDS;
use crate::catalog::MAX_STRIPES;
use crate::catalog::MergedColumnSummary;
use crate::catalog::OwnedTableEntry;
use crate::catalog::SortKey;
use crate::catalog::StripeView;
use crate::catalog::TableColumnSummary;
use crate::catalog::WriteOptions;
use crate::catalog::batch_skip_indexes_sorted;
use crate::catalog::decode_summaries;
use crate::catalog::encode_stripes;
use crate::catalog::invalid_archive;
use crate::catalog::validate_stripe_batch;
use crate::io_error;
use crate::schema::GooseSchema;
use crate::stripe::StripeBatch;
use crate::stripe::StripeWriter;

/// Format version for pure self-describing single-table `.goose` files.
pub const FILE_VERSION: u16 = 3;
/// Fixed front header size in bytes (`magic[8] + version[2] + flags[2]`).
pub const FILE_HEADER_BYTES: usize = 12;
/// Fixed tail trailer size in bytes.
pub const FILE_TRAILER_BYTES: usize = 56;
/// Minimum valid v3 file length (`FILE_HEADER_BYTES + FILE_TRAILER_BYTES`).
pub const MIN_FILE_BYTES: u64 = (FILE_HEADER_BYTES + FILE_TRAILER_BYTES) as u64;
/// Byte offset where stripe payloads begin in a v3 file.
pub const DATA_START_V3: u64 = FILE_HEADER_BYTES as u64;
/// Maximum uncompressed footer payload size (64 MiB anti-zip-bomb limit).
pub const MAX_FOOTER_BYTES: usize = 64 << 20;
/// Default tail read window for 1-GET remote and local open.
pub const DEFAULT_TAIL_READ_BYTES: u64 = 64 * 1024;
/// Footer codec tag: uncompressed `rkyv` archive.
pub const FOOTER_CODEC_NONE: u8 = 0;
/// Footer codec tag: raw LZ4 block of the `rkyv` archive.
pub const FOOTER_CODEC_LZ4: u8 = 1;
const FOOTER_INLINE_UNCOMPRESSED_MAX: usize = 64 * 1024;

/// Incompatible feature bits understood by this v3 reader.
pub const SUPPORTED_FILE_INCOMPAT_FEATURES: u64 = 0;
/// Read-only-compatible feature bits understood by this v3 writer.
pub const SUPPORTED_FILE_RO_COMPAT_FEATURES: u64 = 0;

/// Fixed 12-byte front header written once at offset 0 and never rewritten.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct FileHeader {
    pub version: u16,
    pub flags: u16,
}

impl FileHeader {
    pub const fn v3() -> Self {
        Self {
            version: FILE_VERSION,
            flags: 0,
        }
    }

    pub fn encode(self) -> [u8; FILE_HEADER_BYTES] {
        let mut out = [0u8; FILE_HEADER_BYTES];
        out[0..8].copy_from_slice(MAGIC);
        out[8..10].copy_from_slice(&self.version.to_le_bytes());
        out[10..12].copy_from_slice(&self.flags.to_le_bytes());
        out
    }

    pub fn decode(bytes: &[u8]) -> Result<Self, IoError> {
        let Some((header, _)) = bytes.split_first_chunk::<FILE_HEADER_BYTES>() else {
            exn::bail!(IoError::data_corruption("Truncated Goose file header"));
        };
        if &header[0..8] != MAGIC {
            exn::bail!(IoError::data_corruption("Invalid Goose file magic"));
        }
        let version = u16::from_le_bytes(header[8..10].try_into().unwrap());
        if version != FILE_VERSION {
            exn::bail!(IoError::data_corruption(format!(
                "Unsupported Goose file version {version} (expected {FILE_VERSION})"
            )));
        }
        let flags = u16::from_le_bytes(header[10..12].try_into().unwrap());
        if flags != 0 {
            exn::bail!(IoError::data_corruption(format!(
                "Unsupported Goose file header flags 0x{flags:04x}"
            )));
        }
        Ok(Self { version, flags })
    }
}

/// Fixed 56-byte tail trailer at `[file_len - 56 .. file_len]`.
///
/// Byte layout (all integers little-endian):
/// - `[0..8]`   `footer_offset: u64`
/// - `[8..12]`  `footer_comp_len: u32`
/// - `[12..16]` `footer_uncomp_len: u32`
/// - `[16..20]` `footer_crc32: u32`
/// - `[20]`     `footer_codec: u8` (`0` = None, `1` = LZ4)
/// - `[21]`     `reserved: u8` (`0`)
/// - `[22..24]` `version: u16` (`3`)
/// - `[24..32]` `incompat_features: u64`
/// - `[32..40]` `ro_compat_features: u64`
/// - `[40..44]` `reserved2: u32` (`0`)
/// - `[44..48]` `trailer_crc32: u32` (CRC32 over `[0..44]`)
/// - `[48..56]` `magic: [u8; 8]` (`b"GOOSEDB1"`)
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct FileTrailer {
    pub footer_offset: u64,
    pub footer_comp_len: u32,
    pub footer_uncomp_len: u32,
    pub footer_crc32: u32,
    pub footer_codec: u8,
    pub version: u16,
    pub incompat_features: u64,
    pub ro_compat_features: u64,
}

impl FileTrailer {
    pub fn encode(self) -> [u8; FILE_TRAILER_BYTES] {
        let mut out = [0u8; FILE_TRAILER_BYTES];
        out[0..8].copy_from_slice(&self.footer_offset.to_le_bytes());
        out[8..12].copy_from_slice(&self.footer_comp_len.to_le_bytes());
        out[12..16].copy_from_slice(&self.footer_uncomp_len.to_le_bytes());
        out[16..20].copy_from_slice(&self.footer_crc32.to_le_bytes());
        out[20] = self.footer_codec;
        out[21] = 0;
        out[22..24].copy_from_slice(&self.version.to_le_bytes());
        out[24..32].copy_from_slice(&self.incompat_features.to_le_bytes());
        out[32..40].copy_from_slice(&self.ro_compat_features.to_le_bytes());
        out[40..44].copy_from_slice(&0u32.to_le_bytes());
        let crc = crc32fast::hash(&out[0..44]);
        out[44..48].copy_from_slice(&crc.to_le_bytes());
        out[48..56].copy_from_slice(MAGIC);
        out
    }

    /// Parses and validates the trailing 56 bytes of `tail` against `file_len` in strict
    /// fail-closed order:
    /// `file_len >= 68` -> `magic` -> `trailer_crc32` -> `version == 3` -> `reserved == 0` ->
    /// `incompat_features == 0` -> `footer_codec` -> `footer_offset` + `footer_comp_len` ->
    /// `footer_uncomp_len` cap.
    pub fn decode(tail: &[u8], file_len: u64) -> Result<Self, IoError> {
        if file_len < MIN_FILE_BYTES || tail.len() < FILE_TRAILER_BYTES {
            exn::bail!(IoError::data_corruption(
                "Goose file is too small to contain header and trailer"
            ));
        }
        let trailer = &tail[tail.len() - FILE_TRAILER_BYTES..];
        if &trailer[48..56] != MAGIC {
            exn::bail!(IoError::data_corruption("Invalid Goose trailer magic"));
        }
        let stored_crc = u32::from_le_bytes(trailer[44..48].try_into().unwrap());
        let computed_crc = crc32fast::hash(&trailer[0..44]);
        if stored_crc != computed_crc {
            exn::bail!(IoError::data_corruption("Goose trailer checksum mismatch"));
        }
        let version = u16::from_le_bytes(trailer[22..24].try_into().unwrap());
        if version != FILE_VERSION {
            exn::bail!(IoError::data_corruption(format!(
                "Unsupported Goose file version {version} (expected {FILE_VERSION})"
            )));
        }
        let reserved = trailer[21];
        let reserved2 = u32::from_le_bytes(trailer[40..44].try_into().unwrap());
        if reserved != 0 || reserved2 != 0 {
            exn::bail!(IoError::data_corruption(
                "Non-zero reserved bytes in Goose trailer"
            ));
        }
        let incompat_features = u64::from_le_bytes(trailer[24..32].try_into().unwrap());
        if incompat_features & !SUPPORTED_FILE_INCOMPAT_FEATURES != 0 {
            exn::bail!(IoError::data_corruption(format!(
                "Unsupported Goose file incompatible feature flags 0x{incompat_features:016x}"
            )));
        }
        let ro_compat_features = u64::from_le_bytes(trailer[32..40].try_into().unwrap());
        let footer_codec = trailer[20];
        if !matches!(footer_codec, FOOTER_CODEC_NONE | FOOTER_CODEC_LZ4) {
            exn::bail!(IoError::data_corruption(format!(
                "Unsupported Goose footer codec {footer_codec}"
            )));
        }
        let footer_offset = u64::from_le_bytes(trailer[0..8].try_into().unwrap());
        let footer_comp_len = u32::from_le_bytes(trailer[8..12].try_into().unwrap());
        let footer_uncomp_len = u32::from_le_bytes(trailer[12..16].try_into().unwrap());
        let footer_crc32 = u32::from_le_bytes(trailer[16..20].try_into().unwrap());

        let expected_footer_end = file_len - FILE_TRAILER_BYTES as u64;
        if footer_comp_len == 0
            || footer_offset < DATA_START_V3
            || footer_offset.checked_add(u64::from(footer_comp_len)) != Some(expected_footer_end)
        {
            exn::bail!(IoError::data_corruption("Invalid Goose footer bounds"));
        }
        if footer_uncomp_len == 0 || (footer_uncomp_len as usize) > MAX_FOOTER_BYTES {
            exn::bail!(IoError::data_corruption(
                "Invalid Goose footer uncompressed length"
            ));
        }
        if footer_codec == FOOTER_CODEC_NONE && footer_comp_len != footer_uncomp_len {
            exn::bail!(IoError::data_corruption(
                "Uncompressed Goose footer length mismatch"
            ));
        }
        if footer_codec == FOOTER_CODEC_LZ4
            && (footer_comp_len as usize)
                > lz4_flex::block::get_maximum_output_size(footer_uncomp_len as usize)
        {
            exn::bail!(IoError::data_corruption(
                "Compressed Goose footer length exceeds LZ4 bound"
            ));
        }
        Ok(Self {
            footer_offset,
            footer_comp_len,
            footer_uncomp_len,
            footer_crc32,
            footer_codec,
            version,
            incompat_features,
            ro_compat_features,
        })
    }
}

/// Self-contained single-table metadata serialized at `[footer_offset .. EOF - 56)`.
#[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize)]
#[rkyv(derive(Debug))]
pub struct GooseFileFooter {
    pub schema: GooseSchema,
    pub total_rows: u64,
    pub total_storage_bytes: u64,
    pub stripes: StripeBatch,
    pub column_summaries: Vec<TableColumnSummary>,
    pub options: WriteOptions,
    #[rkyv(with = rkyv::with::AsVec)]
    pub metadata: BTreeMap<String, String>,
    pub sort_keys: Vec<SortKey>,
    pub extensions: Extensions,
}

impl GooseFileFooter {
    /// Serializes and optionally LZ4-compresses the footer payload.
    /// Returns `(encoded_bytes, codec, uncompressed_len, crc32)`.
    pub fn encode_payload(&self) -> Result<(Vec<u8>, u8, u32, u32), IoError> {
        if self.stripes.stripe_ids.len() > MAX_STRIPES || self.schema.fields.len() > MAX_FIELDS {
            exn::bail!(IoError::overflow("Goose footer count exceeds limit"));
        }
        let raw = rkyv::to_bytes::<Error>(self)
            .map_err(|e| IoError::internal(format!("Cannot encode Goose footer: {e}")))?;
        if raw.is_empty() || raw.len() > MAX_FOOTER_BYTES {
            exn::bail!(IoError::overflow("Goose footer exceeds 64 MiB"));
        }
        let uncomp_len = u32::try_from(raw.len())
            .map_err(|_| IoError::overflow("Goose footer length exceeds u32"))?;
        let (bytes, codec) = if raw.len() > FOOTER_INLINE_UNCOMPRESSED_MAX {
            let compressed = lz4_flex::block::compress(&raw);
            if compressed.len() < raw.len() {
                (compressed, FOOTER_CODEC_LZ4)
            } else {
                (raw.into_vec(), FOOTER_CODEC_NONE)
            }
        } else {
            (raw.into_vec(), FOOTER_CODEC_NONE)
        };
        let crc = crc32fast::hash(&bytes);
        Ok((bytes, codec, uncomp_len, crc))
    }
}

/// Validated zero-copy view over a single-table `.goose` v3 file footer.
#[derive(Clone, Debug)]
pub struct GooseFileView {
    bytes: Arc<AlignedVec<16>>,
    pub trailer: FileTrailer,
    pub file_len: u64,
    pub schema: GooseSchema,
    pub ir_schema: Arc<Schema>,
    pub total_rows: u64,
    pub total_storage_bytes: u64,
    pub total_stripes: usize,
    pub options: WriteOptions,
    pub metadata: BTreeMap<String, String>,
    pub sort_keys: Vec<SortKey>,
    pub column_summaries: Vec<MergedColumnSummary>,
    pub extensions: Extensions,
    ordered_skip_indexes: bool,
}

impl GooseFileView {
    /// Opens and validates a v3 `.goose` file from an in-memory byte slice, checking both the
    /// front header and the tail trailer + footer.
    pub fn open_bytes(bytes: &[u8]) -> Result<Self, IoError> {
        FileHeader::decode(bytes)?;
        let len = bytes.len() as u64;
        Self::open_from_tail(len, bytes, |offset, size| {
            let start = usize::try_from(offset)
                .map_err(|_| IoError::data_corruption("Goose footer offset overflow"))?;
            let end = start
                .checked_add(size)
                .filter(|&e| e <= bytes.len())
                .ok_or_else(|| IoError::data_corruption("Truncated Goose footer payload"))?;
            Ok(Bytes::copy_from_slice(&bytes[start..end]))
        })
    }

    /// Opens and validates a v3 `.goose` file from its trailing bytes (`tail`, ending at
    /// `file_len`). When the footer lies entirely inside `tail`, `read_range` is never invoked
    /// (enabling 1-GET remote open).
    pub fn open_from_tail(
        file_len: u64,
        tail: &[u8],
        mut read_range: impl FnMut(u64, usize) -> Result<Bytes, IoError>,
    ) -> Result<Self, IoError> {
        let trailer = FileTrailer::decode(tail, file_len)?;
        let comp_len = trailer.footer_comp_len as usize;
        let uncomp_len = trailer.footer_uncomp_len as usize;
        let tail_start = file_len
            .checked_sub(tail.len() as u64)
            .ok_or_else(|| IoError::data_corruption("Goose tail exceeds file length"))?;
        if tail_start == 0 {
            FileHeader::decode(tail)?;
        }

        let fetched: Bytes;
        let payload: &[u8] = if trailer.footer_offset >= tail_start {
            let rel = (trailer.footer_offset - tail_start) as usize;
            let end = rel
                .checked_add(comp_len)
                .filter(|&e| e <= tail.len())
                .ok_or_else(|| IoError::data_corruption("Truncated Goose footer in tail"))?;
            &tail[rel..end]
        } else {
            fetched = read_range(trailer.footer_offset, comp_len)?;
            if fetched.len() != comp_len {
                exn::bail!(IoError::data_corruption("Short Goose footer read"));
            }
            &fetched
        };

        if crc32fast::hash(payload) != trailer.footer_crc32 {
            exn::bail!(IoError::data_corruption("Goose footer checksum mismatch"));
        }

        let mut aligned = AlignedVec::<16>::with_capacity(uncomp_len);
        match trailer.footer_codec {
            FOOTER_CODEC_NONE => {
                aligned.extend_from_slice(payload);
            }
            FOOTER_CODEC_LZ4 => {
                aligned.resize(uncomp_len, 0);
                let n = lz4_flex::block::decompress_into(payload, &mut aligned).map_err(|e| {
                    IoError::data_corruption(format!("Invalid LZ4 Goose footer: {e}"))
                })?;
                if n != uncomp_len {
                    exn::bail!(IoError::data_corruption(
                        "LZ4 Goose footer uncompressed length mismatch"
                    ));
                }
            }
            other => {
                exn::bail!(IoError::data_corruption(format!(
                    "Unsupported Goose footer codec {other}"
                )));
            }
        }

        let archived =
            rkyv::access::<ArchivedGooseFileFooter, Error>(&aligned).map_err(invalid_archive)?;
        if archived.stripes.stripe_ids.len() > MAX_STRIPES
            || archived.schema.fields.len() > MAX_FIELDS
        {
            exn::bail!(IoError::data_corruption("Goose footer count exceeds limit"));
        }

        let schema =
            rkyv::deserialize::<GooseSchema, Error>(&archived.schema).map_err(invalid_archive)?;
        let ir_schema = Arc::new(schema.to_ir()?);
        let options =
            rkyv::deserialize::<WriteOptions, Error>(&archived.options).map_err(invalid_archive)?;
        let metadata: BTreeMap<String, String> = archived
            .metadata
            .iter()
            .map(|v| (v.key.to_string(), v.value.to_string()))
            .collect();
        let sort_keys = rkyv::deserialize::<Vec<SortKey>, Error>(&archived.sort_keys)
            .map_err(invalid_archive)?;
        let (total_stripes, stripe_rows) =
            validate_stripe_batch(&archived.stripes, ir_schema.len())?;
        let total_rows = archived.total_rows.to_native();
        if stripe_rows != total_rows {
            exn::bail!(IoError::data_corruption(format!(
                "Goose file claims {total_rows} rows but its stripes hold {stripe_rows}"
            )));
        }
        let column_summaries =
            decode_summaries(&archived.column_summaries, &ir_schema, total_rows)?;
        let extensions = rkyv::deserialize::<Extensions, Error>(&archived.extensions)
            .map_err(invalid_archive)?;
        let ordered_skip_indexes = batch_skip_indexes_sorted(&archived.stripes);
        let total_storage_bytes = archived.total_storage_bytes.to_native();

        Ok(Self {
            bytes: Arc::new(aligned),
            trailer,
            file_len,
            schema,
            ir_schema,
            total_rows,
            total_storage_bytes,
            total_stripes,
            options,
            metadata,
            sort_keys,
            column_summaries,
            extensions,
            ordered_skip_indexes,
        })
    }

    fn archived(&self) -> &ArchivedGooseFileFooter {
        // SAFETY: `open_from_tail` validated this exact 16-byte-aligned buffer via `rkyv::access`
        // and stores it immutably inside `Arc<AlignedVec<16>>`.
        unsafe { rkyv::access_unchecked(&self.bytes) }
    }

    #[inline]
    pub fn num_stripes(&self) -> usize {
        self.total_stripes
    }

    pub fn stripe(&self, idx: usize) -> Result<StripeView<'_>, IoError> {
        StripeView::new(
            &self.archived().stripes,
            idx,
            DATA_START_V3,
            self.trailer.footer_offset,
            self.ordered_skip_indexes,
        )
    }

    /// Validates every stripe's column dimensions, bounds (`[12 .. footer_offset)`),
    /// zone-map types, and physical-type compatibility against `ir_schema`.
    pub fn validate_all_stripes(&self) -> Result<(), IoError> {
        for idx in 0..self.total_stripes {
            self.stripe(idx)?.validate_for_schema(&self.ir_schema)?;
        }
        Ok(())
    }

    /// Parses optional Iceberg assigned field IDs stored in `metadata`.
    pub fn assigned_field_ids(&self) -> Result<Option<Vec<i32>>, IoError> {
        let Some(raw) = self.metadata.get(ASSIGNED_FIELD_IDS_KEY) else {
            return Ok(None);
        };
        if raw.is_empty() {
            if self.ir_schema.is_empty() {
                return Ok(Some(Vec::new()));
            }
            exn::bail!(IoError::data_corruption(
                "Goose assigned field IDs count mismatch"
            ));
        }
        let ids: Vec<i32> = raw
            .split(',')
            .map(|part| {
                part.parse::<i32>().map_err(|_| {
                    exn::Exn::new(IoError::data_corruption("Invalid Goose assigned field ID"))
                })
            })
            .collect::<Result<_, _>>()?;
        if ids.len() != self.ir_schema.len() {
            exn::bail!(IoError::data_corruption(
                "Goose assigned field IDs count mismatch"
            ));
        }
        Ok(Some(ids))
    }
}

/// Receipt returned when [`GooseV3Writer::finish`] completes a single-table `.goose` v3 file.
#[derive(Clone, Debug)]
pub struct GooseFileWriteReceipt {
    pub rows: u64,
    pub file_bytes: u64,
    pub footer_uncompressed_bytes: u64,
    pub column_summaries: Vec<MergedColumnSummary>,
}

/// Pure sequential streaming writer for an immutable single-table `.goose` v3 file.
///
/// Writes the 12-byte [`FileHeader`] at offset 0 on creation, streams immutable stripes without
/// ever seeking back to offset 0, and terminates with a single [`GooseFileFooter`] + 56-byte
/// [`FileTrailer`].
pub struct GooseV3Writer<W: Seek + Write> {
    out: W,
    table: OwnedTableEntry,
    stripes: StripeWriter,
    bytes_written: u64,
}

impl<W: Seek + Write> GooseV3Writer<W> {
    pub fn new(
        mut out: W,
        schema: &Schema,
        options: WriteOptions,
        sort_keys: Vec<SortKey>,
        metadata: BTreeMap<String, String>,
    ) -> Result<Self, IoError> {
        if out.stream_position().map_err(io_error)? != 0 {
            exn::bail!(IoError::internal(
                "GooseV3Writer requires output positioned at offset 0"
            ));
        }
        let stripe_opts = options.prepare(schema)?;
        let header = FileHeader::v3().encode();
        out.write_all(&header).map_err(io_error)?;
        let mut table = OwnedTableEntry::new("", schema, options);
        table.sort_keys = sort_keys;
        table.metadata = metadata;
        Ok(Self {
            out,
            table,
            stripes: StripeWriter::new(schema, stripe_opts),
            bytes_written: FILE_HEADER_BYTES as u64,
        })
    }

    pub fn with_assigned_field_ids(mut self, field_ids: &[i32]) -> Result<Self, IoError> {
        if field_ids.len() != self.table.schema.fields.len() {
            exn::bail!(IoError::invalid_sql(
                "Goose assigned field IDs count does not match schema"
            ));
        }
        let encoded = field_ids
            .iter()
            .map(i32::to_string)
            .collect::<Vec<_>>()
            .join(",");
        self.table
            .metadata
            .insert(ASSIGNED_FIELD_IDS_KEY.to_owned(), encoded);
        Ok(self)
    }

    pub fn write_batch(&mut self, batch: &RowVector) -> Result<(), IoError> {
        self.stripes
            .push_to_table(&mut self.out, &mut self.table, batch)?;
        self.bytes_written = self.out.stream_position().map_err(io_error)?;
        Ok(())
    }

    pub fn pending_bytes(&self) -> usize {
        self.stripes.pending_bytes()
    }

    pub fn estimated_bytes_written(&self) -> u64 {
        self.bytes_written
            .saturating_add(self.stripes.pending_bytes() as u64)
    }

    pub fn output(&self) -> &W {
        &self.out
    }

    pub fn finish(mut self) -> Result<(W, GooseFileWriteReceipt), IoError> {
        self.stripes
            .flush_to_table(&mut self.out, &mut self.table)?;
        let footer_offset = self.out.stream_position().map_err(io_error)?;
        let column_summaries = self.table.column_summaries;
        let encoded_summaries = column_summaries
            .iter()
            .map(MergedColumnSummary::encode)
            .collect::<Result<Vec<_>, _>>()?;
        let stripes = encode_stripes(self.table.schema.fields.len(), &self.table.stripes)?;
        let footer = GooseFileFooter {
            schema: self.table.schema,
            total_rows: self.table.total_rows,
            total_storage_bytes: self.table.total_storage_bytes,
            stripes,
            column_summaries: encoded_summaries,
            options: self.table.options,
            metadata: self.table.metadata,
            sort_keys: self.table.sort_keys,
            extensions: Vec::new(),
        };
        let (payload, codec, uncomp_len, footer_crc32) = footer.encode_payload()?;
        let comp_len = u32::try_from(payload.len())
            .map_err(|_| IoError::overflow("Goose footer compressed length exceeds u32"))?;
        self.out.write_all(&payload).map_err(io_error)?;
        let trailer = FileTrailer {
            footer_offset,
            footer_comp_len: comp_len,
            footer_uncomp_len: uncomp_len,
            footer_crc32,
            footer_codec: codec,
            version: FILE_VERSION,
            incompat_features: SUPPORTED_FILE_INCOMPAT_FEATURES,
            ro_compat_features: SUPPORTED_FILE_RO_COMPAT_FEATURES,
        };
        self.out.write_all(&trailer.encode()).map_err(io_error)?;
        self.out.flush().map_err(io_error)?;
        let file_bytes = self.out.stream_position().map_err(io_error)?;
        Ok((
            self.out,
            GooseFileWriteReceipt {
                rows: self.table.total_rows,
                file_bytes,
                footer_uncompressed_bytes: u64::from(uncomp_len),
                column_summaries,
            },
        ))
    }
}
