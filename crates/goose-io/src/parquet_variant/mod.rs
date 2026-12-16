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

//! Storage adapters and Iceberg schema evolution for nested Parquet scans.
pub(crate) mod iceberg_evolution;

use std::sync::Arc;

use goose_ir::Schema;
use goose_parquet::variant;
use goose_vector::RowVector;
use parquet::file::metadata::ParquetMetaData;
pub use variant::arrow_array_to_variant_vector;
pub(crate) use variant::has_nested_parquet_fields;
pub(crate) use variant::ipc_array_to_vector;
pub(crate) use variant::root_leaf_ranges;
pub use variant::serde_json_to_variant_value;
pub(crate) use variant::top_level_parquet_schema_lenient;

use crate::IoError;
use crate::table_source::ParquetMorsel;

pub(crate) mod test_internal {
    use super::*;

    #[derive(Debug, Default, Clone)]
    pub struct ArrowScanCache {
        pub inner: variant::ArrowScanCache,
        pub(super) iceberg_fields: std::collections::HashMap<usize, Arc<EvolvedField>>,
    }
}
pub(crate) use test_internal::ArrowScanCache;

#[derive(Debug)]
struct EvolvedField {
    logical: crate::iceberg::metadata::IcebergField,
    names: Option<Arc<std::collections::HashMap<String, i32>>>,
    leaf_start: usize,
}

impl ArrowScanCache {
    pub fn select_iceberg_children(
        &mut self,
        metadata: &ParquetMetaData,
        root: usize,
        leaf_start: usize,
        selected: &crate::iceberg::metadata::IcebergField,
        names: Option<&Arc<std::collections::HashMap<String, i32>>>,
    ) -> exn::Result<Vec<usize>, IoError> {
        let schema = self.inner.schema(metadata)?;
        let field = EvolvedField {
            logical: selected.clone(),
            names: names.map(Arc::clone),
            leaf_start,
        };
        let (layout, leaves) = field.plan(&schema, root)?;
        self.inner.set_projection(root, layout, leaves.clone());
        self.iceberg_fields.insert(root, Arc::new(field));
        Ok(leaves)
    }

    pub fn projected_iceberg(
        &self,
        meta: &ParquetMetaData,
        paths: &[(usize, Arc<[Vec<String>]>)],
    ) -> Option<Self> {
        let mut cache = self.clone();
        for (root, paths) in paths {
            let source = self.iceberg_fields.get(root)?;
            let mut field = source.logical.clone();
            let paths = paths.iter().map(Vec::as_slice).collect::<Vec<_>>();
            iceberg_evolution::project_struct(&mut field.field_type, &paths);
            cache
                .select_iceberg_children(
                    meta,
                    *root,
                    source.leaf_start,
                    &field,
                    source.names.as_ref(),
                )
                .ok()?;
        }
        Some(cache)
    }
}

/// The native decoder addresses physical leaf columns. Convert scalar roots to leaf indices
/// when nested columns exist elsewhere in the file.
pub(crate) fn native_scalar_layout(
    meta: &ParquetMetaData,
    morsel: &ParquetMorsel,
    projection: &[usize],
) -> Option<(ParquetMorsel, Vec<usize>)> {
    let (schema, native_projection) = variant::native_scalar_layout(
        meta,
        &morsel.full_schema,
        &morsel.runtime_filters,
        &morsel.scan_filters,
        projection,
    )?;
    let mut native = morsel.clone();
    native.full_schema = Arc::new(schema);
    if let Some(context) = native.object_store.as_mut() {
        // Prefetch was planned in the original top-level column index space.
        if let Some(ticket) = context.prefetch_ticket.take() {
            ticket.release();
        }
    }
    Some((native, native_projection))
}

/// Decodes a Parquet morsel containing nested (`STRUCT`/`LIST`/`MAP`) columns via
/// `ParquetRecordBatchReaderBuilder`, converting nested Arrow arrays into `FlatVector::Variant`.
pub(crate) fn read_nested_parquet_morsel(
    morsel: &ParquetMorsel,
    metadata: &ParquetMetaData,
    cache: Option<&ArrowScanCache>,
    proj_indices: &[usize],
    proj_schema: &Arc<Schema>,
    batch_size: usize,
) -> exn::Result<Vec<RowVector>, IoError> {
    read_arrow_rows(
        morsel,
        metadata,
        cache,
        proj_indices,
        proj_schema,
        batch_size,
        None,
    )
}

pub(crate) fn read_arrow_rows(
    morsel: &ParquetMorsel,
    metadata: &ParquetMetaData,
    cache: Option<&ArrowScanCache>,
    proj_indices: &[usize],
    proj_schema: &Arc<Schema>,
    batch_size: usize,
    selected: Option<&[u32]>,
) -> exn::Result<Vec<RowVector>, IoError> {
    let deleted = |row| {
        morsel
            .delete_positions
            .as_ref()
            .is_some_and(|positions| positions.contains(row))
    };
    let rows = variant::ArrowRows {
        row_group_idx: morsel.row_group_idx,
        start_row_in_rg: morsel.start_row_in_rg,
        num_rows: morsel.num_rows,
        rg_file_row_offset: morsel.rg_file_row_offset,
        full_schema: &morsel.full_schema,
        runtime_filters: &morsel.runtime_filters,
        scan_filters: &morsel.scan_filters,
        struct_leaf_paths: morsel.struct_leaf_paths.as_deref(),
        delete_positions: morsel
            .delete_positions
            .as_ref()
            .map(|_| &deleted as &dyn Fn(u64) -> bool),
    };
    let cache = cache.map(|cache| &cache.inner);
    if let Some(os_ctx) = morsel.object_store.as_deref() {
        if let Some(t) = os_ctx.prefetch_ticket.as_ref() {
            t.release();
        }
        let chunk_reader = crate::CachedChunkReader::new(
            crate::CachedObjectReader::new(Arc::clone(&os_ctx.store), &*morsel.file_key)
                .without_scan_byte_budget(),
            os_ctx.file_len,
        )
        .with_small_chunks(
            metadata
                .row_group(morsel.row_group_idx)
                .columns()
                .iter()
                .filter_map(|col| {
                    let start = u64::try_from(
                        col.dictionary_page_offset()
                            .unwrap_or(col.data_page_offset()),
                    )
                    .ok()?;
                    let len = usize::try_from(col.compressed_size()).ok()?;
                    Some(crate::ByteRange::new(start, len))
                }),
        );
        return variant::read_arrow_rows(
            chunk_reader,
            &rows,
            metadata,
            cache,
            proj_indices,
            proj_schema,
            batch_size,
            selected,
        );
    }

    let pread = match &morsel.pread_file {
        Some(pread) => pread.clone(),
        None => crate::pread::PreadFile::open(&crate::local_path_from_location(&morsel.file_key)?)?,
    };
    variant::read_arrow_rows(
        pread,
        &rows,
        metadata,
        cache,
        proj_indices,
        proj_schema,
        batch_size,
        selected,
    )
}
