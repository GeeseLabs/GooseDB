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

//! The 80-byte publication records frame an immutable, validated v2 archive.
use std::collections::BTreeMap;
use std::sync::Arc;

use bytes::Bytes;
use exn::Result;
use goose_ir::DataType;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_vector::DataRange;
use rkyv::rancor::Error;
use rkyv::util::AlignedVec;

use crate::DATA_START;
use crate::IoError;
use crate::MAGIC;
use crate::MAX_CATALOG_BYTES;
use crate::ROOT_BYTES;
use crate::ROOT_SLOTS;
use crate::SUPPORTED_INCOMPAT_FEATURES;
use crate::VERSION;
use crate::codec::CodecChoice;
use crate::encoding::EncodingChoice;
use crate::encoding::fixed_bytes;
use crate::paged;
use crate::paged::PagedColumnMeta;
use crate::schema::GooseSchema;
use crate::schema::MAX_SCALAR_BYTES_LEN;
use crate::schema::PhysicalType;
use crate::schema::TableHll;
use crate::schema::decode_scalar_bound;
use crate::schema::encode_scalar_bound;
use crate::schema::physical_type_compatible_with_ir;
use crate::skip_index::MAX_BLOOM_FILTER_BYTES;
use crate::skip_index::MAX_PAGE_DICT_MASK_BYTES;
use crate::stripe;
use crate::stripe::ArchivedDistinctKind;
use crate::stripe::ArchivedIndexedBlockSpan;
use crate::stripe::ArchivedScalarPool;
use crate::stripe::ArchivedStripeBatch;
use crate::stripe::BlockSpan;
use crate::stripe::ColumnChunkMeta;
use crate::stripe::DistinctCount;
use crate::stripe::DistinctKind;
use crate::stripe::IndexedBlockSpan;
use crate::stripe::MAX_STRIPE_ROWS;
use crate::stripe::ScalarPool;
use crate::stripe::StripeBatch;
use crate::stripe::StripeMeta;
use crate::stripe::StripeOptions;
use crate::stripe::StripeSizing;

pub const MAX_CATALOG_DELTA_CHAIN: usize = 16;
pub const CATALOG_CODEC_NONE: u8 = 0;
pub const CATALOG_CODEC_LZ4: u8 = 1;
const CATALOG_INLINE_UNCOMPRESSED_MAX: usize = 64 * 1024;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Root {
    pub version: u16,
    pub catalog_codec: u8,
    pub incompat_features: u64,
    pub ro_compat_features: u64,
    pub generation: u64,
    pub committed_len: u64,
    pub catalog_offset: u64,
    pub compressed_len: u64,
    pub uncompressed_len: u64,
    pub catalog_crc32: u32,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum RootDecode {
    Valid(Root),
    Unsupported(String),
    Invalid,
}

/// Byte offsets in an 80-byte v2 root. The little-endian CRC covers all bytes preceding it.
/// The header starts with the magic so readers can identify the format from the front;
/// the footer ends with it so a tail read can identify a complete commit.
///
/// Layout:
/// - HEADER (80 B): `magic[0..8]`, `version[8..10]`, `catalog_codec[10]`, `reserved[11..16]`,
///   `incompat_features[16..24]`, `ro_compat_features[24..32]`, `fields[32..76]`, `crc[76..80]`
/// - FOOTER (80 B): `fields[0..44]`, `incompat_features[44..52]`, `ro_compat_features[52..60]`,
///   `version[60..62]`, `catalog_codec[62]`, `reserved[63..68]`, `crc[68..72]`, `magic[72..80]`
#[derive(Clone, Copy)]
pub struct RootLayout {
    magic: usize,
    pub version: usize,
    features: usize,
    fields: usize,
    pub crc: usize,
}

pub const HEADER: RootLayout = RootLayout {
    magic: 0,
    version: 8,
    features: 16,
    fields: 32,
    crc: 76,
};
pub const FOOTER: RootLayout = RootLayout {
    magic: 72,
    version: 60,
    features: 44,
    fields: 0,
    crc: 68,
};
// Five consecutive u64 fields are followed by the catalog checksum.
// Each version slot stores `version: u16`, `catalog_codec: u8`, and 5 reserved zero bytes.
const ROOT_FIELD_BYTES: usize = 5 * size_of::<u64>();
const VERSION_SLOT_BYTES: usize = 8;

impl Root {
    pub fn decode_checked(
        bytes: &[u8; ROOT_BYTES],
        layout: RootLayout,
        actual_len: u64,
    ) -> RootDecode {
        let field = layout.fields;
        let u64_at = |i| u64::from_le_bytes(bytes[i..i + size_of::<u64>()].try_into().unwrap());
        let u32_at = |i| u32::from_le_bytes(bytes[i..i + size_of::<u32>()].try_into().unwrap());
        // Verify magic and CRC first: a torn or unwritten slot fails here and may fall back.
        if &bytes[layout.magic..layout.magic + MAGIC.len()] != MAGIC
            || crc32fast::hash(&bytes[..layout.crc]) != u32_at(layout.crc)
        {
            return RootDecode::Invalid;
        }
        // CRC is valid: any unknown version, non-zero reserved byte, unknown catalog codec, or
        // unknown incompatible feature flag must fail explicitly and NEVER roll back.
        let version = u16::from_le_bytes(
            bytes[layout.version..layout.version + 2]
                .try_into()
                .unwrap(),
        );
        if version != VERSION {
            return RootDecode::Unsupported(format!(
                "Unsupported Goose format version {version} (supported: {VERSION})"
            ));
        }
        let catalog_codec = bytes[layout.version + 2];
        if !matches!(catalog_codec, CATALOG_CODEC_NONE | CATALOG_CODEC_LZ4) {
            return RootDecode::Unsupported(format!(
                "Unsupported Goose catalog codec {catalog_codec}"
            ));
        }
        if bytes[layout.version + 3..layout.version + VERSION_SLOT_BYTES]
            .iter()
            .any(|&b| b != 0)
        {
            return RootDecode::Unsupported(
                "Unsupported Goose root header: non-zero reserved bytes".to_owned(),
            );
        }
        let incompat_features = u64_at(layout.features);
        let ro_compat_features = u64_at(layout.features + size_of::<u64>());
        let unknown_incompat = incompat_features & !SUPPORTED_INCOMPAT_FEATURES;
        if unknown_incompat != 0 {
            return RootDecode::Unsupported(format!(
                "Unsupported Goose incompatible feature flags 0x{unknown_incompat:016x}"
            ));
        }
        let [
            generation,
            committed_len,
            catalog_offset,
            compressed_len,
            uncompressed_len,
        ] = std::array::from_fn(|i| u64_at(field + i * size_of::<u64>()));
        let root = Self {
            version,
            catalog_codec,
            incompat_features,
            ro_compat_features,
            generation,
            committed_len,
            catalog_offset,
            compressed_len,
            uncompressed_len,
            catalog_crc32: u32_at(field + ROOT_FIELD_BYTES),
        };
        let uncomp_ok =
            root.uncompressed_len > 0 && root.uncompressed_len <= MAX_CATALOG_BYTES as u64;
        let max_compressed = if uncomp_ok {
            match root.catalog_codec {
                CATALOG_CODEC_NONE => root.uncompressed_len,
                CATALOG_CODEC_LZ4 => {
                    lz4_flex::block::get_maximum_output_size(root.uncompressed_len as usize) as u64
                }
                _ => 0,
            }
        } else {
            0
        };
        let valid = root.generation > 0
            && root.committed_len >= DATA_START + ROOT_BYTES as u64
            && root.committed_len <= actual_len
            && root.catalog_offset >= DATA_START
            && uncomp_ok
            && root.compressed_len > 0
            && root.compressed_len <= max_compressed
            && root
                .catalog_offset
                .checked_add(root.compressed_len)
                .and_then(|v| v.checked_add(ROOT_BYTES as u64))
                == Some(root.committed_len);
        if valid {
            RootDecode::Valid(root)
        } else {
            // Magic and root CRC32 both passed, so this root was genuinely written rather than
            // torn/uninitialized; bounds mismatch (e.g. truncated file) MUST be fatal, never fall
            // back.
            RootDecode::Unsupported("Corrupted or truncated Goose root bounds".into())
        }
    }

    pub fn encode(self, layout: RootLayout) -> [u8; ROOT_BYTES] {
        let mut bytes = [0; ROOT_BYTES];
        let field = layout.fields;
        for (i, value) in [
            self.generation,
            self.committed_len,
            self.catalog_offset,
            self.compressed_len,
            self.uncompressed_len,
        ]
        .into_iter()
        .enumerate()
        {
            let start = field + i * size_of::<u64>();
            bytes[start..start + size_of::<u64>()].copy_from_slice(&value.to_le_bytes());
        }
        let catalog_crc = field + ROOT_FIELD_BYTES;
        bytes[catalog_crc..catalog_crc + size_of::<u32>()]
            .copy_from_slice(&self.catalog_crc32.to_le_bytes());
        bytes[layout.features..layout.features + 8]
            .copy_from_slice(&self.incompat_features.to_le_bytes());
        bytes[layout.features + 8..layout.features + 16]
            .copy_from_slice(&self.ro_compat_features.to_le_bytes());
        bytes[layout.magic..layout.magic + MAGIC.len()].copy_from_slice(MAGIC);
        bytes[layout.version..layout.version + 2].copy_from_slice(&self.version.to_le_bytes());
        bytes[layout.version + 2] = self.catalog_codec;
        let crc = crc32fast::hash(&bytes[..layout.crc]);
        bytes[layout.crc..layout.crc + size_of::<u32>()].copy_from_slice(&crc.to_le_bytes());
        bytes
    }

    pub fn slot(self) -> u64 {
        (self.generation - 1) % ROOT_SLOTS as u64 * ROOT_BYTES as u64
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct ColumnStats {
    pub min: Option<ScalarValue>,
    pub max: Option<ScalarValue>,
    pub null_count: Option<u64>,
}

impl ColumnStats {
    pub fn exact(val: ScalarValue) -> Self {
        Self {
            min: Some(val.clone()),
            max: Some(val),
            null_count: Some(0),
        }
    }

    pub fn merge(&self, other: &Self) -> Self {
        let min = match (&self.min, &other.min) {
            (Some(a), Some(b)) => Some(if a <= b { a.clone() } else { b.clone() }),
            (Some(a), None) | (None, Some(a)) => Some(a.clone()),
            (None, None) => None,
        };
        let max = match (&self.max, &other.max) {
            (Some(a), Some(b)) => Some(if a >= b { a.clone() } else { b.clone() }),
            (Some(a), None) | (None, Some(a)) => Some(a.clone()),
            (None, None) => None,
        };
        let null_count = match (self.null_count, other.null_count) {
            (Some(a), Some(b)) => Some(a + b),
            _ => None,
        };
        Self {
            min,
            max,
            null_count,
        }
    }

    /// Converts column min/max/null statistics into a [`DataRange`] for unified `eval_range`
    /// pruning through `goose-function`.
    pub fn to_data_range(&self, data_type: &DataType) -> Option<DataRange> {
        let contains_null = self.null_count.is_none_or(|c| c > 0);
        if self.min.is_none() && self.max.is_none() {
            return None;
        }
        // Physical upper bounds may omit NaNs. SQL orders
        // NaN last, so a finite maximum alone cannot exclude it during pruning.
        let max = match (data_type, self.max.as_ref()) {
            (DataType::Float32, Some(_)) => Some(&ScalarValue::Float32(f32::NAN)),
            (DataType::Float64, Some(_)) => Some(&ScalarValue::Float64(f64::NAN)),
            (_, max) => max,
        };
        DataRange::from_min_max(data_type, self.min.as_ref(), max, contains_null)
    }
}

#[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize)]
#[rkyv(derive(Debug))]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum EncoderProfile {
    FastQuery,
    #[default]
    Balanced,
    CompactArchive,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum WriteMode {
    Overwrite,
    Append,
    ErrorIfExists,
}

#[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize)]
#[rkyv(derive(Debug))]
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ColumnWriteOptions {
    pub encoding: Option<String>,
    pub compression: Option<String>,
}

#[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize)]
#[rkyv(derive(Debug))]
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct WriteOptions {
    pub profile: EncoderProfile,
    #[rkyv(with = rkyv::with::AsVec)]
    pub column_options: BTreeMap<String, ColumnWriteOptions>,
    pub compression: Option<String>,
    pub target_stripe_bytes: Option<u64>,
    pub target_column_chunk_bytes: Option<u64>,
    pub stripe_rows: Option<usize>,
    pub page_rows: Option<usize>,
}

impl WriteOptions {
    pub fn prepare(&self, schema: &Schema) -> Result<StripeOptions, IoError> {
        fn dimension(value: u64, key: &str) -> Result<usize, IoError> {
            usize::try_from(value)
                .ok()
                .filter(|&n| n > 0)
                .ok_or_else(|| {
                    IoError::invalid_sql(format!("Goose {key} must be a positive addressable size"))
                        .into()
                })
        }
        let mut sizing = StripeSizing::default().with_exact_rows(self.stripe_rows)?;
        if let Some(value) = self.target_stripe_bytes {
            sizing.target_stripe_bytes = dimension(value, "target_stripe_bytes")?;
        }
        if let Some(value) = self.target_column_chunk_bytes {
            sizing.target_column_chunk_bytes = dimension(value, "target_column_chunk_bytes")?;
        }
        let codec = CodecChoice::parse(self.compression.as_deref())?;
        let mut column_options = BTreeMap::new();
        for (name, opts) in &self.column_options {
            if opts.encoding.is_none() && opts.compression.is_none() {
                exn::bail!(IoError::invalid_sql(format!(
                    "Goose column '{name}' requires an encoding or compression option"
                )));
            }
            let field = schema
                .fields
                .iter()
                .find(|field| &field.name == name)
                .ok_or_else(|| IoError::invalid_sql(format!("Unknown Goose column '{name}'")))?;
            let encoding = EncodingChoice::parse(opts.encoding.as_deref())?;
            if !encoding.compatible(&field.data_type) {
                exn::bail!(IoError::invalid_sql(format!(
                    "Goose encoding {encoding:?} is incompatible with column '{name}' ({})",
                    field.data_type
                )));
            }
            let compression = match &opts.compression {
                Some(value) => CodecChoice::parse(Some(value))?,
                None => codec,
            };
            column_options.insert(name.clone(), (encoding, compression));
        }
        let page_rows = match self.page_rows {
            Some(n) if (1..=stripe::MAX_STRIPE_ROWS).contains(&n) => n,
            Some(_) => exn::bail!(IoError::invalid_sql(
                "Goose page_rows must be between 1 and 1048576"
            )),
            None => paged::V2_PAGE_ROWS,
        };
        Ok(StripeOptions {
            profile: self.profile,
            codec,
            column_options,
            sizing,
            page_rows,
        })
    }
}

pub type Extensions = Vec<(String, Vec<u8>)>;

#[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize)]
#[rkyv(derive(Debug))]
pub struct CatalogSegment {
    pub version: u16,
    pub base: Option<CatalogSegmentRef>,
    #[rkyv(with = rkyv::with::AsVec)]
    pub metadata: BTreeMap<String, String>,
    pub payload: CatalogPayload,
    pub extensions: Extensions,
}

// A delta publishes exactly one change. Sibling payloads are unrepresentable.
#[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize)]
#[rkyv(derive(Debug))]
pub enum CatalogPayload {
    Snapshot(Vec<TableEntry>),
    Put(Box<TableEntry>),
    Drop(String),
    Append(Box<AppendStripes>),
}

#[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize)]
#[rkyv(derive(Debug))]
pub struct AppendStripes {
    pub name: String,
    pub stripes: StripeBatch,
    pub column_summaries: Vec<TableColumnSummary>,
    pub added_rows: u64,
    pub added_storage_bytes: u64,
}

#[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize)]
#[rkyv(derive(Debug))]
pub struct TableEntry {
    pub name: String,
    pub schema: GooseSchema,
    pub next_stripe_id: u64,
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

#[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize)]
#[rkyv(derive(Debug))]
pub struct TableColumnSummary {
    pub null_count: u64,
    pub storage_bytes: u64,
    pub logical_bytes: u64,
    pub min_scalar: Vec<u8>,
    pub max_scalar: Vec<u8>,
    pub hll_registers: Vec<u8>,
    pub exact_distinct: Option<u64>,
}

#[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize)]
#[rkyv(derive(Debug))]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CatalogSegmentRef {
    pub offset: u64,
    pub compressed_len: u64,
    pub uncompressed_len: u64,
    pub crc32: u32,
    pub codec: u8,
}

impl From<Root> for CatalogSegmentRef {
    fn from(root: Root) -> Self {
        Self {
            offset: root.catalog_offset,
            compressed_len: root.compressed_len,
            uncompressed_len: root.uncompressed_len,
            crc32: root.catalog_crc32,
            codec: root.catalog_codec,
        }
    }
}

impl CatalogSegmentRef {
    fn validate(self, before: u64) -> Result<(), IoError> {
        if self.offset < DATA_START
            || self.uncompressed_len == 0
            || self.uncompressed_len > MAX_CATALOG_BYTES as u64
            || self.compressed_len == 0
        {
            exn::bail!(IoError::data_corruption(
                "Invalid Goose catalog segment bounds"
            ));
        }
        let max_comp = match self.codec {
            CATALOG_CODEC_NONE => self.uncompressed_len,
            CATALOG_CODEC_LZ4 => {
                lz4_flex::block::get_maximum_output_size(self.uncompressed_len as usize) as u64
            }
            other => {
                exn::bail!(IoError::data_corruption(format!(
                    "Unsupported Goose catalog codec {other}"
                )));
            }
        };
        if self.compressed_len > max_comp
            || self
                .offset
                .checked_add(self.compressed_len)
                .is_none_or(|end| end > before)
        {
            exn::bail!(IoError::data_corruption(
                "Invalid Goose catalog segment bounds"
            ));
        }
        Ok(())
    }

    fn decode(self, raw: Bytes, chain: &mut CatalogChain) -> Result<VerifiedSegment, IoError> {
        if raw.len() as u64 != self.compressed_len || crc32fast::hash(&raw) != self.crc32 {
            exn::bail!(IoError::data_corruption("Invalid Goose catalog checksum"));
        }

        let mut dst = AlignedVec::<16>::with_capacity(self.uncompressed_len as usize);
        match self.codec {
            CATALOG_CODEC_NONE => {
                if raw.len() as u64 != self.uncompressed_len {
                    exn::bail!(IoError::data_corruption(
                        "Invalid uncompressed Goose catalog length"
                    ));
                }
                dst.extend_from_slice(&raw);
            }
            CATALOG_CODEC_LZ4 => {
                dst.resize(self.uncompressed_len as usize, 0);
                let n = lz4_flex::block::decompress_into(&raw, &mut dst).map_err(|e| {
                    IoError::data_corruption(format!("Invalid Goose LZ4 catalog: {e}"))
                })?;
                if n != dst.len() {
                    exn::bail!(IoError::data_corruption(
                        "Goose decoded catalog length mismatch"
                    ));
                }
            }
            other => {
                exn::bail!(IoError::data_corruption(format!(
                    "Unsupported Goose catalog codec {other}"
                )));
            }
        };

        VerifiedSegment::verify(dst, chain)
    }
}

// The fixed prefix bounds work before bytecheck traversal. All wire types have
// fixed nesting (including maps stored as vectors), with no recursive fields.
// Counts are checked again against the validated vectors before materialization.
const PREFIX: usize = 16;
const MAX_TABLES: usize = 65_536;
pub(crate) const MAX_STRIPES: usize = 1_048_576;
pub(crate) const MAX_FIELDS: usize = 131_072;

#[derive(Clone, Debug)]
pub struct VerifiedSegment {
    bytes: Arc<AlignedVec<16>>,
    ordered_skip_indexes: bool,
}

impl VerifiedSegment {
    /// Copies unaligned input into immutable aligned storage before validating it.
    pub fn new(raw: Bytes) -> Result<Self, IoError> {
        if raw.len() > MAX_CATALOG_BYTES {
            exn::bail!(IoError::data_corruption("Goose catalog exceeds 64 MiB"));
        }
        let mut bytes = AlignedVec::<16>::with_capacity(raw.len());
        bytes.extend_from_slice(&raw);
        Self::verify(bytes, &mut CatalogChain::default())
    }

    fn verify(bytes: AlignedVec<16>, chain: &mut CatalogChain) -> Result<Self, IoError> {
        if bytes.len() < PREFIX + size_of::<ArchivedCatalogSegment>() || &bytes[..4] != b"GSDB" {
            exn::bail!(IoError::data_corruption("Invalid Goose catalog header"));
        }
        let counts = chain.charge_counts(&bytes)?;
        let seg = rkyv::access::<ArchivedCatalogSegment, Error>(&bytes[PREFIX..])
            .map_err(invalid_archive)?;
        if seg.version.to_native() != VERSION {
            exn::bail!(IoError::data_corruption(format!(
                "Unsupported Goose catalog version {} (supported: {VERSION})",
                seg.version
            )));
        }
        let actual = match &seg.payload {
            ArchivedCatalogPayload::Snapshot(tables) => [
                tables.len(),
                tables.iter().map(|t| t.stripes.stripe_ids.len()).sum(),
                tables.iter().map(|t| t.schema.fields.len()).sum(),
            ],
            ArchivedCatalogPayload::Put(t) => {
                [1, t.stripes.stripe_ids.len(), t.schema.fields.len()]
            }
            ArchivedCatalogPayload::Drop(_) => [0; 3],
            ArchivedCatalogPayload::Append(a) => [0, a.stripes.stripe_ids.len(), 0],
        };
        if actual != counts {
            exn::bail!(IoError::data_corruption(
                "Goose catalog counts disagree with archive"
            ));
        }
        // Check once per segment so probing many stripes keeps logarithmic sparse lookups.
        let ordered_skip_indexes = match &seg.payload {
            ArchivedCatalogPayload::Snapshot(tables) => {
                tables.iter().all(|t| batch_skip_indexes_sorted(&t.stripes))
            }
            ArchivedCatalogPayload::Put(t) => batch_skip_indexes_sorted(&t.stripes),
            ArchivedCatalogPayload::Drop(_) => true,
            ArchivedCatalogPayload::Append(a) => batch_skip_indexes_sorted(&a.stripes),
        };
        Ok(Self {
            bytes: Arc::new(bytes),
            ordered_skip_indexes,
        })
    }

    pub fn root(&self) -> &ArchivedCatalogSegment {
        // SAFETY: verify validated this exact aligned slice, which stays immutable.
        unsafe { rkyv::access_unchecked(&self.bytes[PREFIX..]) }
    }

    pub fn bytes(&self) -> &[u8] {
        &self.bytes
    }
}

pub(crate) fn invalid_archive(e: Error) -> IoError {
    IoError::data_corruption(format!("Invalid Goose catalog archive: {e}"))
}

fn check_counts([tables, stripes, fields]: [usize; 3]) -> Result<(), IoError> {
    if tables > MAX_TABLES || stripes > MAX_STRIPES || fields > MAX_FIELDS {
        exn::bail!(IoError::data_corruption(
            "Goose catalog count exceeds limit"
        ));
    }
    Ok(())
}

#[derive(Clone, Copy, Debug, Default)]
pub struct CatalogChain {
    counts: [usize; 3],
    pub depth: usize,
    pub compressed_bytes: u64,
    pub uncompressed_bytes: u64,
}

impl CatalogChain {
    fn permits_delta(mut self, bytes: &[u8]) -> bool {
        let uncompressed = bytes.len() as u64;
        self.charge_counts(bytes).is_ok()
            && self.depth < MAX_CATALOG_DELTA_CHAIN
            && self.uncompressed_bytes.saturating_add(uncompressed) <= MAX_CATALOG_BYTES as u64
            && self
                .compressed_bytes
                .saturating_add(
                    lz4_flex::block::get_maximum_output_size(uncompressed as usize) as u64,
                )
                <= lz4_flex::block::get_maximum_output_size(MAX_CATALOG_BYTES) as u64
    }

    fn charge_counts(&mut self, bytes: &[u8]) -> Result<[usize; 3], IoError> {
        // Both callers supply a complete prefix. Validate before adding so
        // even a u32::MAX count cannot overflow on a 32-bit host.
        let counts = std::array::from_fn(|i| {
            let start = 4 + 4 * i;
            u32::from_le_bytes(bytes[start..start + 4].try_into().unwrap()) as usize
        });
        check_counts(counts)?;
        for (total, count) in self.counts.iter_mut().zip(counts) {
            *total += count;
        }
        check_counts(self.counts)?;
        Ok(counts)
    }

    fn charge(&mut self, segment: CatalogSegmentRef) -> Result<(), IoError> {
        self.compressed_bytes += segment.compressed_len;
        self.uncompressed_bytes += segment.uncompressed_len;
        let compressed_cap = lz4_flex::block::get_maximum_output_size(MAX_CATALOG_BYTES) as u64;
        if self.compressed_bytes > compressed_cap
            || self.uncompressed_bytes > MAX_CATALOG_BYTES as u64
        {
            exn::bail!(IoError::data_corruption(
                "Goose catalog chain exceeds its byte budget"
            ));
        }
        Ok(())
    }
}

fn scalar_exceeds_bound_len(v: &ScalarValue) -> bool {
    match v {
        ScalarValue::Utf8(s) => s.len() > MAX_SCALAR_BYTES_LEN,
        ScalarValue::Binary(b) => b.len() > MAX_SCALAR_BYTES_LEN,
        _ => false,
    }
}

/// Pre-aggregated table-level column summary, merged across snapshot + delta appends.
#[derive(Clone, Debug, Default)]
pub struct MergedColumnSummary {
    pub null_count: u64,
    pub storage_bytes: u64,
    pub logical_bytes: u64,
    pub min: Option<ScalarValue>,
    pub max: Option<ScalarValue>,
    /// True if any non-all-null stripe lacked a valid lower bound (e.g. NaN float / Variant).
    pub min_incomplete: bool,
    /// True if any non-all-null stripe lacked a valid upper bound (e.g. NaN / Variant / >64B
    /// string).
    pub max_incomplete: bool,
    /// True if at least one non-null value exists across merged stripes.
    pub has_non_null: bool,
    pub hll: Option<TableHll>,
    pub exact_distinct: Option<u64>,
    pub all_stripes_exact_const: bool,
    pub recorded_stripes: u32,
}

impl MergedColumnSummary {
    fn recompute_exact_distinct(&mut self) {
        self.exact_distinct = if !self.has_non_null {
            Some(0)
        } else if !self.min_incomplete && !self.max_incomplete {
            match (&self.min, &self.max) {
                (Some(lo), Some(hi))
                    if !matches!(lo, ScalarValue::Float32(_) | ScalarValue::Float64(_))
                        && !scalar_exceeds_bound_len(lo)
                        && lo == hi =>
                {
                    Some(1)
                }
                _ => None,
            }
        } else {
            None
        };
        self.all_stripes_exact_const = self.exact_distinct.is_some();
    }

    fn from_archive(
        s: &ArchivedTableColumnSummary,
        data_type: &DataType,
        total_rows: u64,
    ) -> Result<Self, IoError> {
        let null_count = s.null_count.to_native();
        if null_count > total_rows {
            exn::bail!(IoError::data_corruption(
                "Goose table column summary null_count exceeds total_rows"
            ));
        }
        let has_non_null = total_rows > null_count;
        let min = decode_bound(&s.min_scalar, false)?;
        let max = decode_bound(&s.max_scalar, true)?;
        validate_minmax_bounds(min.as_ref(), max.as_ref(), data_type)?;
        let min_incomplete = has_non_null && min.is_none();
        let max_incomplete = has_non_null && max.is_none();
        let hll = TableHll::from_registers(&s.hll_registers);
        let exact_distinct = s
            .exact_distinct
            .as_ref()
            .map(|v| v.to_native())
            .filter(|&v| v != 0 || !has_non_null);
        Ok(Self {
            null_count,
            storage_bytes: s.storage_bytes.to_native(),
            logical_bytes: s.logical_bytes.to_native(),
            min,
            max,
            min_incomplete,
            max_incomplete,
            has_non_null,
            hll,
            exact_distinct,
            all_stripes_exact_const: exact_distinct.is_some_and(|v| v <= 1),
            recorded_stripes: if total_rows > 0 { 1 } else { 0 },
        })
    }

    pub fn merge_from(&mut self, other: &Self) {
        let self_was_empty =
            !self.has_non_null && self.null_count == 0 && self.recorded_stripes == 0;
        let other_was_empty =
            !other.has_non_null && other.null_count == 0 && other.recorded_stripes == 0;
        self.null_count = self.null_count.saturating_add(other.null_count);
        self.storage_bytes = self.storage_bytes.saturating_add(other.storage_bytes);
        self.logical_bytes = self.logical_bytes.saturating_add(other.logical_bytes);
        self.has_non_null |= other.has_non_null;
        self.min_incomplete |= other.min_incomplete;
        self.max_incomplete |= other.max_incomplete;
        self.recorded_stripes = self.recorded_stripes.saturating_add(other.recorded_stripes);
        if self.min_incomplete {
            self.min = None;
        } else {
            match (&self.min, &other.min) {
                (Some(a), Some(b)) => {
                    if b.partial_cmp(a).is_some_and(|o| o.is_lt()) {
                        self.min = Some(b.clone());
                    }
                }
                (None, Some(b)) => self.min = Some(b.clone()),
                _ => {}
            }
        }
        if self.max_incomplete {
            self.max = None;
        } else {
            match (&self.max, &other.max) {
                (Some(a), Some(b)) => {
                    if b.partial_cmp(a).is_some_and(|o| o.is_gt()) {
                        self.max = Some(b.clone());
                    }
                }
                (None, Some(b)) => self.max = Some(b.clone()),
                _ => {}
            }
        }
        if let Some(other_hll) = &other.hll {
            match &mut self.hll {
                Some(h) => h.merge_slice(&other_hll.regs),
                None => self.hll = Some(other_hll.clone()),
            }
        }
        if self_was_empty {
            self.exact_distinct = other.exact_distinct;
            self.all_stripes_exact_const = other.all_stripes_exact_const;
        } else if !other_was_empty {
            self.recompute_exact_distinct();
        }
    }

    pub fn record_stripe_col(
        &mut self,
        col: &ColumnChunkMeta,
        stripe_rows: u64,
        hll_regs: Option<&[u8]>,
    ) {
        let first_stripe = self.recorded_stripes == 0;
        self.recorded_stripes = self.recorded_stripes.saturating_add(1);
        self.null_count = self.null_count.saturating_add(col.null_count);
        self.storage_bytes = self.storage_bytes.saturating_add(col.storage_bytes());
        self.logical_bytes = self.logical_bytes.saturating_add(col.logical_bytes);
        let stripe_has_non_null = stripe_rows > col.null_count;
        self.has_non_null |= stripe_has_non_null;
        if stripe_has_non_null {
            match &col.min {
                None => {
                    self.min_incomplete = true;
                    self.min = None;
                }
                Some(b) if !self.min_incomplete => {
                    if self
                        .min
                        .as_ref()
                        .is_none_or(|a| b.partial_cmp(a).is_some_and(|o| o.is_lt()))
                    {
                        self.min = Some(b.clone());
                    }
                }
                Some(_) => {}
            }
            match &col.max {
                None => {
                    self.max_incomplete = true;
                    self.max = None;
                }
                Some(b) if !self.max_incomplete => {
                    if self
                        .max
                        .as_ref()
                        .is_none_or(|a| b.partial_cmp(a).is_some_and(|o| o.is_gt()))
                    {
                        self.max = Some(b.clone());
                    }
                }
                Some(_) => {}
            }
        }
        if let Some(regs) = hll_regs {
            match &mut self.hll {
                Some(h) => h.merge_slice(regs),
                None => self.hll = TableHll::from_registers(regs),
            }
        }
        if first_stripe
            && let Some(DistinctCount::Exact(v)) = col.distinct_count
            && (v > 0 || !stripe_has_non_null)
        {
            self.exact_distinct = Some(v);
            self.all_stripes_exact_const = v <= 1;
            return;
        }
        self.recompute_exact_distinct();
    }

    pub(crate) fn encode(&self) -> Result<TableColumnSummary, IoError> {
        Ok(TableColumnSummary {
            null_count: self.null_count,
            storage_bytes: self.storage_bytes,
            logical_bytes: self.logical_bytes,
            min_scalar: self
                .min
                .as_ref()
                .filter(|_| !self.min_incomplete)
                .map(|v| encode_scalar_bound(v, false))
                .transpose()?
                .unwrap_or_default(),
            max_scalar: self
                .max
                .as_ref()
                .filter(|_| !self.max_incomplete)
                .map(|v| encode_scalar_bound(v, true))
                .transpose()?
                .unwrap_or_default(),
            hll_registers: self
                .hll
                .as_ref()
                .filter(|h| !h.is_empty())
                .map(|h| h.regs.to_vec())
                .unwrap_or_default(),
            exact_distinct: self.exact_distinct,
        })
    }
}

fn decode_bound(bytes: &[u8], upper: bool) -> Result<Option<ScalarValue>, IoError> {
    if bytes.len() > MAX_SCALAR_BYTES_LEN + 1 {
        exn::bail!(IoError::data_corruption("Oversized Goose scalar bound"));
    }
    decode_scalar_bound(bytes, upper)
}

#[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize)]
#[rkyv(derive(Debug))]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SortKey {
    pub field_id: u32,
    pub descending: bool,
    pub nulls_first: bool,
}

#[derive(Clone, Copy, Debug)]
pub struct StripeRun {
    pub seg_idx: usize,
    pub container_idx: usize,
    pub count: usize,
    /// File byte offset bound (`current.offset` of the segment that published these stripes).
    pub committed_end: u64,
}

#[derive(Clone, Debug)]
pub struct TableLocation {
    pub name: String,
    pub schema: GooseSchema,
    pub ir_schema: Arc<Schema>,
    pub options: WriteOptions,
    pub metadata: BTreeMap<String, String>,
    pub sort_keys: Vec<SortKey>,
    pub next_stripe_id: u64,
    pub total_rows: u64,
    pub total_storage_bytes: u64,
    pub column_summaries: Vec<MergedColumnSummary>,
    pub stripe_runs: Vec<StripeRun>,
    pub total_stripes: usize,
}

/// Zero-copy catalog view backed by verified aligned segments.
#[derive(Clone, Debug)]
pub struct CatalogView {
    segments: Vec<VerifiedSegment>,
    pub file_metadata: BTreeMap<String, String>,
    pub tables: BTreeMap<String, TableLocation>,
}

impl CatalogView {
    /// Opens a self-contained snapshot with no delta references, for example
    /// the projected catalog sent to a scan worker.
    pub fn from_snapshot(bytes: Bytes, data_end: u64) -> Result<Self, IoError> {
        Self::from_segments(vec![VerifiedSegment::new(bytes)?], &[data_end])
    }

    /// Segments arrive newest first. Each table keeps the data boundary of
    /// the segment that committed its stripes, even after later appends.
    fn from_segments(segments: Vec<VerifiedSegment>, ends: &[u64]) -> Result<Self, IoError> {
        let depth = segments.len() - 1;
        let base = &segments[depth];
        let file_metadata = base
            .root()
            .metadata
            .iter()
            .map(|v| (v.key.to_string(), v.value.to_string()))
            .collect();
        let mut tables = BTreeMap::new();
        for (i, entry) in base.snapshot_tables()?.iter().enumerate() {
            let loc = parse_table_location(entry, depth, i, ends[depth])?;
            if tables.insert(loc.name.clone(), loc).is_some() {
                exn::bail!(IoError::data_corruption("Duplicate Goose table in catalog"));
            }
        }
        for idx in (0..depth).rev() {
            match &segments[idx].root().payload {
                ArchivedCatalogPayload::Snapshot(_) => {
                    exn::bail!(IoError::data_corruption("Goose snapshot has a base"))
                }
                ArchivedCatalogPayload::Put(entry) => {
                    let loc = parse_table_location(entry, idx, 0, ends[idx])?;
                    tables.insert(loc.name.clone(), loc);
                }
                ArchivedCatalogPayload::Drop(name) => {
                    if tables.remove(name.as_str()).is_none() {
                        exn::bail!(IoError::data_corruption(
                            "Goose delta drops an unknown table"
                        ));
                    }
                }
                ArchivedCatalogPayload::Append(delta) => {
                    let table = tables.get_mut(delta.name.as_str()).ok_or_else(|| {
                        IoError::data_corruption("Goose delta appends stripes to an unknown table")
                    })?;
                    apply_append(table, delta, idx, ends[idx])?;
                }
            }
        }

        Ok(Self {
            segments,
            file_metadata,
            tables,
        })
    }

    pub fn table(&self, name: &str) -> Option<TableView<'_>> {
        self.tables
            .get(name)
            .map(|loc| TableView { catalog: self, loc })
    }

    pub fn stripe_by_loc(
        &self,
        run: StripeRun,
        local_idx: usize,
    ) -> Result<StripeView<'_>, IoError> {
        let seg = self
            .segments
            .get(run.seg_idx)
            .ok_or_else(|| IoError::data_corruption("Invalid Goose catalog segment index"))?;

        let batch = match &seg.root().payload {
            ArchivedCatalogPayload::Snapshot(tables) => {
                tables.get(run.container_idx).map(|t| &t.stripes)
            }
            ArchivedCatalogPayload::Put(table) => Some(&table.stripes),
            ArchivedCatalogPayload::Append(delta) => Some(&delta.stripes),
            ArchivedCatalogPayload::Drop(_) => None,
        }
        .ok_or_else(|| IoError::data_corruption("Missing Goose stripe batch in catalog"))?;
        let num_stripes = batch.stripe_ids.len();
        if local_idx >= num_stripes {
            exn::bail!(IoError::data_corruption(
                "Goose stripe index out of catalog bounds"
            ));
        }
        Ok(StripeView {
            batch,
            num_stripes,
            stripe_idx: local_idx,
            num_columns: batch.num_columns.to_native() as usize,
            data_start: DATA_START,
            committed_end: run.committed_end,
            ordered_skip_indexes: seg.ordered_skip_indexes,
        })
    }

    /// Materializes an owned catalog for full-snapshot rewrites or compaction.
    /// Never called on the read/query path.
    pub fn materialize_owned(&self) -> Result<OwnedCatalog, IoError> {
        let mut tables = BTreeMap::new();
        for (name, loc) in &self.tables {
            let tv = TableView { catalog: self, loc };
            let mut stripes = Vec::with_capacity(tv.num_stripes());
            for i in 0..tv.num_stripes() {
                let sv = tv.stripe(i)?;
                stripes.push(sv.to_owned_meta(&loc.ir_schema)?);
            }
            tables.insert(
                name.clone(),
                OwnedTableEntry {
                    name: loc.name.clone(),
                    schema: loc.schema.clone(),
                    next_stripe_id: loc.next_stripe_id,
                    total_rows: loc.total_rows,
                    total_storage_bytes: loc.total_storage_bytes,
                    stripes,
                    column_summaries: loc.column_summaries.clone(),
                    options: loc.options.clone(),
                    metadata: loc.metadata.clone(),
                    sort_keys: loc.sort_keys.clone(),
                },
            );
        }
        Ok(OwnedCatalog {
            metadata: self.file_metadata.clone(),
            tables,
        })
    }
}

#[derive(Clone, Copy)]
pub struct TableView<'a> {
    pub catalog: &'a CatalogView,
    pub loc: &'a TableLocation,
}

impl<'a> TableView<'a> {
    #[inline]
    pub fn num_stripes(&self) -> usize {
        self.loc.total_stripes
    }

    pub fn locate_stripe(&self, idx: usize) -> Result<(StripeRun, usize), IoError> {
        let mut rem = idx;
        for &run in &self.loc.stripe_runs {
            if rem < run.count {
                return Ok((run, rem));
            }
            rem -= run.count;
        }
        exn::bail!(IoError::data_corruption("Goose stripe index out of range"))
    }

    pub fn stripe(&self, idx: usize) -> Result<StripeView<'a>, IoError> {
        let (run, local_idx) = self.locate_stripe(idx)?;
        self.catalog.stripe_by_loc(run, local_idx)
    }
}

#[derive(Clone, Copy)]
pub struct StripeView<'a> {
    batch: &'a ArchivedStripeBatch,
    num_stripes: usize,
    stripe_idx: usize,
    num_columns: usize,
    pub data_start: u64,
    pub committed_end: u64,
    ordered_skip_indexes: bool,
}

impl<'a> StripeView<'a> {
    pub(crate) fn new(
        batch: &'a ArchivedStripeBatch,
        stripe_idx: usize,
        data_start: u64,
        committed_end: u64,
        ordered_skip_indexes: bool,
    ) -> Result<Self, IoError> {
        let num_stripes = batch.stripe_ids.len();
        if stripe_idx >= num_stripes {
            exn::bail!(IoError::data_corruption("Goose stripe index out of bounds"));
        }
        Ok(Self {
            batch,
            num_stripes,
            stripe_idx,
            num_columns: batch.num_columns.to_native() as usize,
            data_start,
            committed_end,
            ordered_skip_indexes,
        })
    }

    #[inline]
    pub fn stripe_id(&self) -> u64 {
        self.batch.stripe_ids[self.stripe_idx].to_native()
    }

    pub fn num_rows(&self) -> u64 {
        self.batch.stripe_rows[self.stripe_idx].to_native()
    }
    #[inline]
    pub fn num_columns(&self) -> usize {
        self.num_columns
    }

    pub fn column(&self, col_idx: usize) -> Result<ColumnChunkView<'a>, IoError> {
        if col_idx >= self.num_columns {
            exn::bail!(IoError::data_corruption(
                "Goose column index out of stripe bounds"
            ));
        }
        let chunk_idx = col_idx
            .checked_mul(self.num_stripes)
            .and_then(|v| v.checked_add(self.stripe_idx))
            .ok_or_else(|| IoError::data_corruption("Goose chunk index overflow"))?;
        Ok(ColumnChunkView {
            batch: self.batch,
            chunk_idx,
            stripe_rows: self.num_rows(),
            data_start: self.data_start,
            committed_end: self.committed_end,
            ordered_skip_indexes: self.ordered_skip_indexes,
        })
    }

    pub fn validate_for_schema(&self, schema: &Schema) -> Result<(), IoError> {
        let num_rows = self.num_rows();
        if num_rows == 0 || num_rows > MAX_STRIPE_ROWS as u64 || self.num_columns() != schema.len()
        {
            exn::bail!(IoError::data_corruption("Invalid Goose stripe dimensions"));
        }
        for (idx, field) in schema.fields.iter().enumerate() {
            let col = self.column(idx)?;
            col.validate_for_field(field)?;
        }
        Ok(())
    }

    pub fn to_owned_meta(self, schema: &Schema) -> Result<StripeMeta, IoError> {
        let num_rows = self.num_rows();
        if num_rows == 0 || num_rows > MAX_STRIPE_ROWS as u64 || self.num_columns() != schema.len()
        {
            exn::bail!(IoError::data_corruption("Invalid Goose stripe dimensions"));
        }
        let mut columns = Vec::with_capacity(schema.len());
        for (idx, field) in schema.fields.iter().enumerate() {
            let cv = self.column(idx)?;
            cv.validate_for_field(field)?;
            columns.push(cv.to_owned_meta()?);
        }
        Ok(StripeMeta {
            stripe_id: self.stripe_id(),
            num_rows,
            columns,
        })
    }
}

fn sorted_spans(spans: &[ArchivedIndexedBlockSpan], chunks: usize) -> bool {
    let mut prev = None;
    spans.iter().all(|span| {
        let idx = span.chunk_idx.to_native();
        (idx as usize) < chunks && prev.replace(idx).is_none_or(|p| p < idx)
    })
}

pub(crate) fn batch_skip_indexes_sorted(batch: &ArchivedStripeBatch) -> bool {
    let chunks = batch
        .stripe_ids
        .len()
        .saturating_mul(batch.num_columns.to_native() as usize);
    sorted_spans(&batch.bloom_spans, chunks) && sorted_spans(&batch.page_dict_mask_spans, chunks)
}

fn find_indexed_span(spans: &[ArchivedIndexedBlockSpan], chunk_idx: u32) -> Option<BlockSpan> {
    let idx = spans
        .binary_search_by_key(&chunk_idx, |s| s.chunk_idx.to_native())
        .ok()?;
    Some(spans[idx].span.to_native())
}

fn pool_slice(pool: &ArchivedScalarPool, idx: usize) -> Result<&[u8], IoError> {
    let start = pool.offsets[idx].to_native() as usize;
    let end = pool.offsets[idx + 1].to_native() as usize;
    pool.data.get(start..end).ok_or_else(|| {
        IoError::data_corruption("Goose scalar pool byte range out of bounds").into()
    })
}

/// Looks up the advisory skip-index span of `chunk_idx` in `spans`. A span that is not stored
/// uncompressed, whose length is outside `1..=max_len`, or that leaves the committed data reads
/// as absent, so a malformed index never fails a scan.
fn advisory_span(
    spans: &[ArchivedIndexedBlockSpan],
    chunk_idx: u32,
    max_len: usize,
    data_start: u64,
    committed_end: u64,
) -> Option<BlockSpan> {
    let span = find_indexed_span(spans, chunk_idx)?;
    let len = span.compressed_len;
    (span.offset >= data_start
        && len == span.uncompressed_len
        && (1..=max_len).contains(&(len as usize))
        && span
            .offset
            .checked_add(u64::from(len))
            .is_some_and(|end| end <= committed_end))
    .then_some(span)
}

#[derive(Clone, Copy)]
pub struct ColumnChunkView<'a> {
    batch: &'a ArchivedStripeBatch,
    chunk_idx: usize,
    stripe_rows: u64,
    data_start: u64,
    committed_end: u64,
    ordered_skip_indexes: bool,
}

impl<'a> ColumnChunkView<'a> {
    #[inline]
    fn chunk_idx_u32(&self) -> u32 {
        self.chunk_idx as u32
    }

    #[inline]
    pub fn uncompressed_len(&self) -> u64 {
        self.batch.uncompressed_len[self.chunk_idx].to_native()
    }
    pub fn logical_bytes(&self) -> u64 {
        self.batch.logical_bytes[self.chunk_idx].to_native()
    }
    pub fn null_count(&self) -> u64 {
        self.batch.null_count[self.chunk_idx].to_native()
    }
    pub fn distinct_count(&self) -> Option<DistinctCount> {
        let value = self.batch.distinct_value[self.chunk_idx].to_native();
        match self.batch.distinct_kind[self.chunk_idx] {
            ArchivedDistinctKind::Exact => Some(DistinctCount::Exact(value)),
            ArchivedDistinctKind::Approximate => Some(DistinctCount::Approximate(value)),
            ArchivedDistinctKind::Unknown => None,
        }
    }

    /// Zone-map bounds for a column of `data_type`. Bounds of another type, NaN bounds and
    /// `min > max` are rejected so pruning never compares a literal with a misread bound.
    pub fn stats(&self, data_type: &DataType) -> Result<ColumnStats, IoError> {
        let stats = self.decode_stats()?;
        validate_minmax_bounds(stats.min.as_ref(), stats.max.as_ref(), data_type)?;
        Ok(stats)
    }

    fn decode_stats(&self) -> Result<ColumnStats, IoError> {
        let min = decode_bound(pool_slice(&self.batch.min_scalars, self.chunk_idx)?, false)?;
        let max = decode_bound(pool_slice(&self.batch.max_scalars, self.chunk_idx)?, true)?;
        Ok(ColumnStats {
            min,
            max,
            null_count: Some(self.null_count()),
        })
    }

    pub fn storage_bytes(&self) -> u64 {
        let idx = self.chunk_idx_u32();
        let mut total = self.batch.paged_data_len[self.chunk_idx]
            .to_native()
            .saturating_add(self.page_index_bytes());
        if let Some(s) = find_indexed_span(&self.batch.dict_spans, idx) {
            total = total.saturating_add(u64::from(s.compressed_len));
        }
        if let Some(s) = find_indexed_span(&self.batch.fsst_spans, idx) {
            total = total.saturating_add(u64::from(s.compressed_len));
        }
        if let Some(s) = find_indexed_span(&self.batch.zstd_dict_spans, idx) {
            total = total.saturating_add(u64::from(s.compressed_len));
        }
        if let Some(s) = self.bloom_span() {
            total = total.saturating_add(u64::from(s.compressed_len));
        }
        if let Some(s) = self.page_dict_mask_span() {
            total = total.saturating_add(u64::from(s.compressed_len));
        }
        total
    }

    /// Data-area span of this chunk's optional page-level dictionary inverted bitmap. A span with
    /// a length no bitmap can have, or one outside the committed data, reads as absent.
    pub fn page_dict_mask_span(&self) -> Option<BlockSpan> {
        if !self.ordered_skip_indexes {
            return None;
        }
        advisory_span(
            &self.batch.page_dict_mask_spans,
            self.chunk_idx_u32(),
            MAX_PAGE_DICT_MASK_BYTES,
            self.data_start,
            self.committed_end,
        )
    }

    /// Data-area span of this chunk's optional stripe Bloom filter. A span with a length no
    /// filter can have, or one outside the committed data, reads as absent.
    pub fn bloom_span(&self) -> Option<BlockSpan> {
        if !self.ordered_skip_indexes {
            return None;
        }
        advisory_span(
            &self.batch.bloom_spans,
            self.chunk_idx_u32(),
            MAX_BLOOM_FILTER_BYTES,
            self.data_start,
            self.committed_end,
        )
    }

    pub fn page_index_bytes(&self) -> u64 {
        u64::from(
            self.batch.paged_page_index[self.chunk_idx]
                .compressed_len
                .to_native(),
        )
    }

    pub fn paged_meta(&self) -> Result<PagedColumnMeta, IoError> {
        let idx = self.chunk_idx_u32();
        let b = self.batch;
        let i = self.chunk_idx;
        let meta = PagedColumnMeta {
            data_offset: b.paged_data_offset[i].to_native(),
            data_len: b.paged_data_len[i].to_native(),
            page_index: b.paged_page_index[i].to_native(),
            dict: find_indexed_span(&b.dict_spans, idx),
            fsst: find_indexed_span(&b.fsst_spans, idx),
            zstd_dict: find_indexed_span(&b.zstd_dict_spans, idx),
            page_count: b.paged_page_count[i].to_native(),
            physical_type: rkyv::deserialize::<PhysicalType, Error>(&b.paged_physical_type[i])
                .map_err(invalid_archive)?,
            page_dict_masks: None,
            bloom_filter: None,
        };
        meta.validate_range(self.data_start, self.committed_end)?;
        Ok(meta)
    }
    pub fn validate_for_field(&self, field: &goose_ir::Field) -> Result<(), IoError> {
        let null_count = self.null_count();
        if self.stripe_rows == 0
            || self.stripe_rows > MAX_STRIPE_ROWS as u64
            || self.uncompressed_len() == 0
            || null_count > self.stripe_rows
            || (!field.nullable && null_count > 0)
        {
            exn::bail!(IoError::data_corruption(
                "Invalid Goose column size or nullability"
            ));
        }
        let stripe_rows_usize = self.stripe_rows as usize;
        let null_bytes = if null_count > 0 {
            stripe_rows_usize.div_ceil(8)
        } else {
            0
        };
        let minimum = fixed_bytes(&field.data_type, stripe_rows_usize).saturating_add(null_bytes);
        if self.logical_bytes() < minimum as u64 {
            exn::bail!(IoError::data_corruption(
                "Invalid Goose logical column length"
            ));
        }
        self.stats(&field.data_type)?;
        let p = self.paged_meta()?;
        if !physical_type_compatible_with_ir(p.physical_type, &field.data_type) {
            exn::bail!(IoError::data_corruption(format!(
                "Incompatible Goose physical type {:?} for column '{}'",
                p.physical_type, field.name
            )));
        }
        Ok(())
    }

    pub fn to_owned_meta(self) -> Result<ColumnChunkMeta, IoError> {
        let st = self.decode_stats()?;
        let idx = self.chunk_idx_u32();
        let kvs = &self.batch.chunk_metadata;
        let start = kvs.partition_point(|kv| kv.0.to_native() < idx);
        Ok(ColumnChunkMeta {
            uncompressed_len: self.uncompressed_len(),
            logical_bytes: self.logical_bytes(),
            null_count: self.null_count(),
            distinct_count: self.distinct_count(),
            min: st.min,
            max: st.max,
            paged: self.paged_meta()?,
            bloom: self.bloom_span(),
            page_dict_mask: self.page_dict_mask_span(),
            metadata: kvs[start..]
                .iter()
                .take_while(|kv| kv.0.to_native() == idx)
                .map(|kv| (kv.1.to_string(), kv.2.to_string()))
                .collect(),
        })
    }
}

pub fn validate_minmax_bounds(
    min: Option<&ScalarValue>,
    max: Option<&ScalarValue>,
    data_type: &DataType,
) -> Result<(), IoError> {
    let is_nan = |v: &ScalarValue| match v {
        ScalarValue::Float32(x) => x.is_nan(),
        ScalarValue::Float64(x) => x.is_nan(),
        _ => false,
    };
    if let Some(lo) = min
        && (lo.data_type() != *data_type || is_nan(lo))
    {
        exn::bail!(IoError::data_corruption("Invalid Goose zone-map min bound"));
    }
    if let Some(hi) = max
        && (hi.data_type() != *data_type || is_nan(hi))
    {
        exn::bail!(IoError::data_corruption("Invalid Goose zone-map max bound"));
    }
    if let (Some(lo), Some(hi)) = (min, max)
        && !lo.partial_cmp(hi).is_some_and(|o| o.is_le())
    {
        exn::bail!(IoError::data_corruption("Invalid Goose zone-map bounds"));
    }
    Ok(())
}

pub(crate) fn validate_stripe_batch(
    b: &ArchivedStripeBatch,
    cols: usize,
) -> Result<(usize, u64), IoError> {
    let s = b.stripe_ids.len();
    if b.stripe_rows.len() != s || b.num_columns.to_native() as usize != cols {
        exn::bail!(IoError::data_corruption(
            "Invalid Goose stripe batch dimensions"
        ));
    }
    let n = s
        .checked_mul(cols)
        .ok_or_else(|| IoError::data_corruption("Goose stripe chunk count overflow"))?;
    let mut rows = 0;
    for r in b.stripe_rows.iter() {
        let r = r.to_native();
        if !(1..=MAX_STRIPE_ROWS as u64).contains(&r) {
            exn::bail!(IoError::data_corruption(
                "Invalid Goose stripe row count in StripeBatch"
            ));
        }
        rows += r;
    }
    for len in [
        b.uncompressed_len.len(),
        b.logical_bytes.len(),
        b.null_count.len(),
        b.distinct_kind.len(),
        b.distinct_value.len(),
        b.paged_data_offset.len(),
        b.paged_data_len.len(),
        b.paged_page_index.len(),
        b.paged_page_count.len(),
        b.paged_physical_type.len(),
    ] {
        if len != n {
            exn::bail!(IoError::data_corruption(
                "Goose chunk array length mismatch"
            ));
        }
    }
    for pool in [&b.min_scalars, &b.max_scalars] {
        if pool.offsets.len() != n + 1
            || pool.offsets[0] != 0
            || pool.offsets[n].to_native() as usize != pool.data.len()
            || !pool.offsets.is_sorted()
        {
            exn::bail!(IoError::data_corruption(
                "Invalid Goose scalar pool offsets"
            ));
        }
    }
    for spans in [&b.dict_spans, &b.fsst_spans, &b.zstd_dict_spans] {
        if !spans.is_sorted_by(|a, b| a.chunk_idx < b.chunk_idx)
            || spans
                .last()
                .is_some_and(|i| i.chunk_idx.to_native() as usize >= n)
        {
            exn::bail!(IoError::data_corruption(
                "Goose sparse span indices out of order or range"
            ));
        }
    }
    if !b.chunk_metadata.is_sorted_by_key(|v| v.0)
        || b.chunk_metadata
            .last()
            .is_some_and(|v| v.0.to_native() as usize >= n)
    {
        exn::bail!(IoError::data_corruption(
            "Invalid Goose chunk metadata index"
        ));
    }
    Ok((s, rows))
}

pub struct CatalogRead {
    pub root: Root,
    pub catalog: Arc<CatalogView>,
    pub chain: CatalogChain,
    pub file_len: u64,
}

impl VerifiedSegment {
    pub fn snapshot_tables(&self) -> Result<&[ArchivedTableEntry], IoError> {
        if let ArchivedCatalogPayload::Snapshot(tables) = &self.root().payload
            && self.root().base.is_none()
        {
            return Ok(tables);
        }
        exn::bail!(IoError::data_corruption(
            "Expected Goose snapshot without a base"
        ));
    }
}

fn parse_table_location(
    entry: &ArchivedTableEntry,
    seg_idx: usize,
    container_idx: usize,
    committed_end: u64,
) -> Result<TableLocation, IoError> {
    let name = entry.name.to_string();
    if name.is_empty() {
        exn::bail!(IoError::data_corruption("Invalid empty Goose table name"));
    }
    let schema = rkyv::deserialize::<GooseSchema, Error>(&entry.schema).map_err(invalid_archive)?;
    let ir_schema = Arc::new(schema.to_ir()?);
    let options =
        rkyv::deserialize::<WriteOptions, Error>(&entry.options).map_err(invalid_archive)?;
    let metadata = entry
        .metadata
        .iter()
        .map(|v| (v.key.to_string(), v.value.to_string()))
        .collect();
    let sort_keys =
        rkyv::deserialize::<Vec<SortKey>, Error>(&entry.sort_keys).map_err(invalid_archive)?;
    let (stripe_count, stripe_rows) = validate_stripe_batch(&entry.stripes, ir_schema.len())?;
    let total_rows = entry.total_rows.to_native();
    if stripe_rows != total_rows {
        exn::bail!(IoError::data_corruption(format!(
            "Goose table '{name}' claims {total_rows} rows but its stripes hold {stripe_rows}"
        )));
    }
    let column_summaries = decode_summaries(&entry.column_summaries, &ir_schema, total_rows)?;
    let mut stripe_runs = Vec::new();
    if stripe_count != 0 {
        stripe_runs.push(StripeRun {
            seg_idx,
            container_idx,
            count: stripe_count,
            committed_end,
        });
    }
    Ok(TableLocation {
        name,
        schema,
        ir_schema,
        options,
        metadata,
        sort_keys,
        next_stripe_id: entry.next_stripe_id.to_native(),
        total_rows,
        total_storage_bytes: entry.total_storage_bytes.to_native(),
        column_summaries,
        stripe_runs,
        total_stripes: stripe_count,
    })
}

pub(crate) fn decode_summaries(
    summaries: &[ArchivedTableColumnSummary],
    schema: &Schema,
    rows: u64,
) -> Result<Vec<MergedColumnSummary>, IoError> {
    if summaries.len() != schema.len() {
        exn::bail!(IoError::data_corruption(
            "Goose table column summaries length mismatch"
        ));
    }
    summaries
        .iter()
        .zip(&schema.fields)
        .map(|(s, f)| MergedColumnSummary::from_archive(s, &f.data_type, rows))
        .collect()
}

fn apply_append(
    table: &mut TableLocation,
    delta: &ArchivedAppendStripes,
    seg_idx: usize,
    committed_end: u64,
) -> Result<(), IoError> {
    let (count, rows) = validate_stripe_batch(&delta.stripes, table.ir_schema.len())?;
    if rows != delta.added_rows.to_native() {
        exn::bail!(IoError::data_corruption(format!(
            "Goose delta claims {} added rows but its stripes hold {rows}",
            delta.added_rows
        )));
    }
    for id in delta.stripes.stripe_ids.iter() {
        if id.to_native() != table.next_stripe_id {
            exn::bail!(IoError::data_corruption("Unexpected Goose delta stripe ID"));
        }
        table.next_stripe_id = table
            .next_stripe_id
            .checked_add(1)
            .ok_or_else(|| IoError::overflow("Goose stripe ID overflow"))?;
    }
    if count != 0 {
        table.stripe_runs.push(StripeRun {
            seg_idx,
            container_idx: 0,
            count,
            committed_end,
        });
        table.total_stripes += count;
    }
    table.total_rows = table
        .total_rows
        .checked_add(rows)
        .ok_or_else(|| IoError::data_corruption("Goose table row count overflow"))?;
    table.total_storage_bytes = table
        .total_storage_bytes
        .saturating_add(delta.added_storage_bytes.to_native());
    for (sum, added) in table.column_summaries.iter_mut().zip(decode_summaries(
        &delta.column_summaries,
        &table.ir_schema,
        rows,
    )?) {
        sum.merge_from(&added);
    }
    Ok(())
}

pub fn read_catalog(
    root: Root,
    file_len: u64,
    mut read: impl FnMut(CatalogSegmentRef) -> Result<Bytes, IoError>,
) -> Result<CatalogRead, IoError> {
    if root.version != VERSION {
        exn::bail!(IoError::data_corruption(format!(
            "Unsupported Goose format version {} (supported: {VERSION})",
            root.version
        )));
    }
    if root.generation == 0 || root.committed_len > file_len {
        exn::bail!(IoError::data_corruption("Invalid Goose root bounds"));
    }
    let mut current = CatalogSegmentRef::from(root);
    let mut before = root
        .committed_len
        .checked_sub(ROOT_BYTES as u64)
        .ok_or_else(|| IoError::data_corruption("Invalid Goose committed length"))?;
    let mut chain = CatalogChain::default();
    let mut segments = Vec::new();
    let mut ends = Vec::new();
    loop {
        current.validate(before)?;
        chain.charge(current)?;
        let segment = current.decode(read(current)?, &mut chain)?;
        let base = segment
            .root()
            .base
            .as_ref()
            .map(rkyv::deserialize::<CatalogSegmentRef, Error>)
            .transpose()
            .map_err(invalid_archive)?;
        ends.push(current.offset);
        segments.push(segment);
        let Some(base) = base else {
            break;
        };
        chain.depth += 1;
        if chain.depth > MAX_CATALOG_DELTA_CHAIN || chain.depth as u64 >= root.generation {
            exn::bail!(IoError::data_corruption(
                "Invalid Goose catalog delta chain"
            ));
        }
        before = current
            .offset
            .checked_sub(ROOT_BYTES as u64)
            .ok_or_else(|| IoError::data_corruption("Invalid Goose catalog base offset"))?;
        current = base;
    }

    Ok(CatalogRead {
        root,
        catalog: Arc::new(CatalogView::from_segments(segments, &ends)?),
        chain,
        file_len,
    })
}

#[derive(Clone, Debug, Default)]
pub struct OwnedCatalog {
    pub metadata: BTreeMap<String, String>,
    pub tables: BTreeMap<String, OwnedTableEntry>,
}

#[derive(Clone, Debug)]
pub struct OwnedTableEntry {
    pub name: String,
    pub schema: GooseSchema,
    pub next_stripe_id: u64,
    pub total_rows: u64,
    pub total_storage_bytes: u64,
    pub stripes: Vec<StripeMeta>,
    pub column_summaries: Vec<MergedColumnSummary>,
    pub options: WriteOptions,
    pub metadata: BTreeMap<String, String>,
    pub sort_keys: Vec<SortKey>,
}

impl OwnedTableEntry {
    pub fn new(name: &str, schema: &Schema, options: WriteOptions) -> Self {
        Self {
            name: name.to_owned(),
            schema: GooseSchema::from_ir(schema),
            next_stripe_id: 0,
            total_rows: 0,
            total_storage_bytes: 0,
            stripes: Vec::new(),
            column_summaries: vec![MergedColumnSummary::default(); schema.len()],
            options,
            metadata: BTreeMap::new(),
            sort_keys: Vec::new(),
        }
    }

    pub fn push_stripe(
        &mut self,
        mut stripe: StripeMeta,
        hlls: &[Option<TableHll>],
    ) -> Result<(), IoError> {
        stripe.stripe_id = self.next_stripe_id;
        self.next_stripe_id = self
            .next_stripe_id
            .checked_add(1)
            .ok_or_else(|| IoError::overflow("Goose stripe ID overflow"))?;
        self.total_rows = self.total_rows.saturating_add(stripe.num_rows);
        for (idx, col) in stripe.columns.iter().enumerate() {
            self.total_storage_bytes = self.total_storage_bytes.saturating_add(col.storage_bytes());
            if let Some(summary) = self.column_summaries.get_mut(idx) {
                let regs = hlls
                    .get(idx)
                    .and_then(|o| o.as_ref())
                    .map(|h| h.regs.as_slice());
                summary.record_stripe_col(col, stripe.num_rows, regs);
            }
        }
        self.stripes.push(stripe);
        Ok(())
    }
}

impl OwnedCatalog {
    pub fn table_mut(
        &mut self,
        name: &str,
        schema: &Schema,
        mode: WriteMode,
        options: Option<&WriteOptions>,
    ) -> Result<&mut OwnedTableEntry, IoError> {
        if name.is_empty() {
            exn::bail!(IoError::invalid_sql("Goose table name cannot be empty"));
        }
        use std::collections::btree_map::Entry;

        match self.tables.entry(name.to_owned()) {
            Entry::Vacant(entry) => Ok(entry.insert(OwnedTableEntry::new(
                name,
                schema,
                options.cloned().unwrap_or_default(),
            ))),
            Entry::Occupied(mut entry) => {
                match mode {
                    WriteMode::ErrorIfExists => exn::bail!(IoError::cas_conflict(format!(
                        "Goose table '{name}' already exists"
                    ))),
                    WriteMode::Overwrite => {
                        let options = options.unwrap_or(&entry.get().options).clone();
                        *entry.get_mut() = OwnedTableEntry::new(name, schema, options);
                    }
                    WriteMode::Append => {
                        if !entry.get().schema.to_ir()?.same_layout(schema) {
                            exn::bail!(IoError::type_mismatch(format!(
                                "Schema of append does not match Goose table '{name}'"
                            )));
                        }
                    }
                }
                Ok(entry.into_mut())
            }
        }
    }
}

pub(crate) fn encode_stripes(
    num_columns: usize,
    stripes: &[StripeMeta],
) -> Result<StripeBatch, IoError> {
    let s = stripes.len();
    let n = s
        .checked_mul(num_columns)
        .ok_or_else(|| IoError::overflow("Goose stripe chunk count overflow"))?;
    if n > MAX_CATALOG_BYTES / size_of::<BlockSpan>() {
        exn::bail!(IoError::overflow(
            "Goose stripe chunk count exceeds catalog budget"
        ));
    }
    let stripe_ids: Vec<u64> = stripes.iter().map(|st| st.stripe_id).collect();
    let stripe_rows: Vec<u64> = stripes.iter().map(|st| st.num_rows).collect();

    let mut uncompressed_len = Vec::with_capacity(n);
    let mut logical_bytes = Vec::with_capacity(n);
    let mut null_count = Vec::with_capacity(n);
    let mut distinct_kind = Vec::with_capacity(n);
    let mut distinct_value = Vec::with_capacity(n);
    let mut paged_data_offset = Vec::with_capacity(n);
    let mut paged_data_len = Vec::with_capacity(n);
    let mut paged_page_index = Vec::with_capacity(n);
    let mut paged_page_count = Vec::with_capacity(n);
    let mut paged_physical_type = Vec::with_capacity(n);

    let mut min_offsets = Vec::with_capacity(n + 1);
    let mut min_data = Vec::new();
    let mut max_offsets = Vec::with_capacity(n + 1);
    let mut max_data = Vec::new();
    min_offsets.push(0u32);
    max_offsets.push(0u32);

    let mut dict_spans: Vec<IndexedBlockSpan> = Vec::new();
    let mut fsst_spans: Vec<IndexedBlockSpan> = Vec::new();
    let mut zstd_dict_spans: Vec<IndexedBlockSpan> = Vec::new();
    // Skip indexes live in the data area, so the catalog carries only their spans and its size
    // scales with the schema and stripe count alone.
    let mut bloom_spans: Vec<IndexedBlockSpan> = Vec::new();
    let mut page_dict_mask_spans: Vec<IndexedBlockSpan> = Vec::new();
    let mut chunk_metadata = Vec::new();

    // Column-major order: `chunk_idx = col_idx * s + stripe_idx`.
    for col_idx in 0..num_columns {
        for (stripe_idx, stripe) in stripes.iter().enumerate() {
            let chunk_idx = (col_idx * s + stripe_idx) as u32;
            let col = stripe
                .columns
                .get(col_idx)
                .ok_or_else(|| IoError::data_corruption("Goose stripe missing column chunk"))?;
            uncompressed_len.push(col.uncompressed_len);
            logical_bytes.push(col.logical_bytes);
            null_count.push(col.null_count);
            let (dk, dv) = match col.distinct_count {
                Some(DistinctCount::Exact(v)) => (DistinctKind::Exact, v),
                Some(DistinctCount::Approximate(v)) => (DistinctKind::Approximate, v),
                None => (DistinctKind::Unknown, 0),
            };
            distinct_kind.push(dk);
            distinct_value.push(dv);

            if let Some(v) = &col.min {
                let b = encode_scalar_bound(v, false)?;
                min_data.extend_from_slice(&b);
            }
            let min_off = u32::try_from(min_data.len())
                .map_err(|_| IoError::overflow("Goose min_scalars pool exceeds 4 GiB"))?;
            min_offsets.push(min_off);

            if let Some(v) = &col.max {
                let b = encode_scalar_bound(v, true)?;
                max_data.extend_from_slice(&b);
            }
            let max_off = u32::try_from(max_data.len())
                .map_err(|_| IoError::overflow("Goose max_scalars pool exceeds 4 GiB"))?;
            max_offsets.push(max_off);

            let p = &col.paged;
            if let Some(b) = col.bloom {
                bloom_spans.push(IndexedBlockSpan { chunk_idx, span: b });
            }
            if let Some(m) = col.page_dict_mask {
                page_dict_mask_spans.push(IndexedBlockSpan { chunk_idx, span: m });
            }
            paged_data_offset.push(p.data_offset);
            paged_data_len.push(p.data_len);
            paged_page_index.push(p.page_index);
            paged_page_count.push(p.page_count);
            paged_physical_type.push(p.physical_type);
            if let Some(d) = p.dict {
                dict_spans.push(IndexedBlockSpan { chunk_idx, span: d });
            }
            if let Some(f) = p.fsst {
                fsst_spans.push(IndexedBlockSpan { chunk_idx, span: f });
            }
            if let Some(z) = p.zstd_dict {
                zstd_dict_spans.push(IndexedBlockSpan { chunk_idx, span: z });
            }

            for (key, value) in &col.metadata {
                chunk_metadata.push((chunk_idx, key.clone(), value.clone()));
            }
        }
    }
    Ok(StripeBatch {
        num_columns: num_columns as u32,
        stripe_ids,
        stripe_rows,
        uncompressed_len,
        logical_bytes,
        null_count,
        distinct_kind,
        distinct_value,
        paged_data_offset,
        paged_data_len,
        paged_page_index,
        paged_page_count,
        paged_physical_type,
        min_scalars: ScalarPool {
            offsets: min_offsets,
            data: min_data,
        },
        max_scalars: ScalarPool {
            offsets: max_offsets,
            data: max_data,
        },
        dict_spans,
        fsst_spans,
        zstd_dict_spans,
        bloom_spans,
        page_dict_mask_spans,
        chunk_metadata,
        extensions: Vec::new(),
    })
}

fn encode_table(table: &OwnedTableEntry) -> Result<TableEntry, IoError> {
    Ok(TableEntry {
        name: table.name.clone(),
        schema: table.schema.clone(),
        next_stripe_id: table.next_stripe_id,
        total_rows: table.total_rows,
        total_storage_bytes: table.total_storage_bytes,
        stripes: encode_stripes(table.schema.fields.len(), &table.stripes)?,
        column_summaries: table
            .column_summaries
            .iter()
            .map(MergedColumnSummary::encode)
            .collect::<Result<_, _>>()?,
        options: table.options.clone(),
        metadata: table.metadata.clone(),
        sort_keys: table.sort_keys.clone(),
        extensions: Vec::new(),
    })
}

impl CatalogSegment {
    pub fn snapshot(catalog: &OwnedCatalog) -> Result<Self, IoError> {
        Ok(Self {
            version: VERSION,
            base: None,
            metadata: catalog.metadata.clone(),
            payload: CatalogPayload::Snapshot(
                catalog
                    .tables
                    .values()
                    .map(encode_table)
                    .collect::<Result<_, _>>()?,
            ),
            extensions: Vec::new(),
        })
    }

    pub fn encode(&self) -> Result<Vec<u8>, IoError> {
        let counts = match &self.payload {
            CatalogPayload::Snapshot(tables) => [
                tables.len(),
                tables.iter().map(|t| t.stripes.stripe_ids.len()).sum(),
                tables.iter().map(|t| t.schema.fields.len()).sum(),
            ],
            CatalogPayload::Put(t) => [1, t.stripes.stripe_ids.len(), t.schema.fields.len()],
            CatalogPayload::Drop(_) => [0; 3],
            CatalogPayload::Append(a) => [0, a.stripes.stripe_ids.len(), 0],
        };
        check_counts(counts)?;
        let bytes = rkyv::to_bytes::<Error>(self)
            .map_err(|e| IoError::internal(format!("Cannot encode Goose catalog: {e}")))?;
        if bytes.len() > MAX_CATALOG_BYTES - PREFIX {
            exn::bail!(IoError::overflow("Goose catalog exceeds 64 MiB"));
        }
        let mut out = Vec::with_capacity(PREFIX + bytes.len());
        out.extend_from_slice(b"GSDB");
        for n in counts {
            out.extend_from_slice(&(n as u32).to_le_bytes());
        }
        out.extend_from_slice(&bytes);
        Ok(out)
    }
}

pub fn encode_snapshot(catalog: &OwnedCatalog) -> Result<Vec<u8>, IoError> {
    CatalogSegment::snapshot(catalog)?.encode()
}

pub enum DeltaMutation<'a> {
    PutTable(&'a OwnedTableEntry),
    DropTable(&'a str),
    AppendStripes {
        table_name: &'a str,
        stripes: &'a [StripeMeta],
        delta_summaries: &'a [MergedColumnSummary],
        added_rows: u64,
        added_storage_bytes: u64,
    },
}

pub fn encode_delta(
    base: (Root, CatalogChain),
    mutation: DeltaMutation<'_>,
) -> Result<Option<Vec<u8>>, IoError> {
    let (base_root, chain) = base;
    if chain.depth >= MAX_CATALOG_DELTA_CHAIN {
        return Ok(None);
    }

    let payload = match mutation {
        DeltaMutation::DropTable(name) => CatalogPayload::Drop(name.to_owned()),
        DeltaMutation::PutTable(table) => CatalogPayload::Put(Box::new(encode_table(table)?)),
        DeltaMutation::AppendStripes {
            table_name,
            stripes,
            delta_summaries,
            added_rows,
            added_storage_bytes,
        } => CatalogPayload::Append(Box::new(AppendStripes {
            name: table_name.to_owned(),
            stripes: encode_stripes(delta_summaries.len(), stripes)?,
            column_summaries: delta_summaries
                .iter()
                .map(MergedColumnSummary::encode)
                .collect::<Result<_, _>>()?,
            added_rows,
            added_storage_bytes,
        })),
    };
    let bytes = CatalogSegment {
        version: VERSION,
        base: Some(base_root.into()),
        metadata: BTreeMap::new(),
        payload,
        extensions: Vec::new(),
    }
    .encode()?;
    Ok(chain.permits_delta(&bytes).then_some(bytes))
}

/// Store small catalogs (up to 64 KiB) uncompressed and use LZ4
/// when a large rkyv catalog shrinks meaningfully.
pub fn compress_catalog_payload(bytes: &[u8]) -> (Vec<u8>, u8) {
    if bytes.len() <= CATALOG_INLINE_UNCOMPRESSED_MAX {
        return (bytes.to_vec(), CATALOG_CODEC_NONE);
    }
    let compressed = lz4_flex::block::compress(bytes);
    if compressed.len() * 100 < bytes.len() * 85 {
        (compressed, CATALOG_CODEC_LZ4)
    } else {
        (bytes.to_vec(), CATALOG_CODEC_NONE)
    }
}

/// Table metadata key marking field IDs a writer assigned from an external schema (such as an
/// Apache Iceberg table's) rather than by column position.
pub const ASSIGNED_FIELD_IDS_KEY: &str = "goose.assigned-field-ids";

/// `(field_id, storage_bytes, bounds and null count)` of each column of a table.
pub type ColumnSummaries = Vec<(u32, u64, ColumnStats)>;

/// File-level statistics of each column, keyed by the field ID the writer stored:
/// `(field_id, storage_bytes, bounds and null count)`. A bound some stripe could not
/// record is omitted, so the remaining bounds always cover every stored value.
fn normalize_summary_bound(bound: &ScalarValue, is_upper: bool) -> Option<ScalarValue> {
    match bound {
        ScalarValue::Utf8(s) if s.len() > MAX_SCALAR_BYTES_LEN => {
            if is_upper {
                super::schema::utf8_prefix_upper(s).map(ScalarValue::Utf8)
            } else {
                Some(ScalarValue::Utf8(
                    super::schema::truncate_utf8_prefix(s, MAX_SCALAR_BYTES_LEN).to_owned(),
                ))
            }
        }
        ScalarValue::Binary(b) if b.len() > MAX_SCALAR_BYTES_LEN => {
            if is_upper {
                super::schema::binary_prefix_upper(b).map(ScalarValue::Binary)
            } else {
                Some(ScalarValue::Binary(b[..MAX_SCALAR_BYTES_LEN].to_vec()))
            }
        }
        _ => Some(bound.clone()),
    }
}

pub fn summarize_columns(
    schema: &GooseSchema,
    summaries: &[MergedColumnSummary],
) -> ColumnSummaries {
    schema
        .fields
        .iter()
        .zip(summaries)
        .map(|(field, summary)| {
            let stats = ColumnStats {
                min: summary
                    .min
                    .as_ref()
                    .filter(|_| !summary.min_incomplete)
                    .and_then(|v| normalize_summary_bound(v, false)),
                max: summary
                    .max
                    .as_ref()
                    .filter(|_| !summary.max_incomplete)
                    .and_then(|v| normalize_summary_bound(v, true)),
                null_count: Some(summary.null_count),
            };
            (field.id, summary.storage_bytes, stats)
        })
        .collect()
}
