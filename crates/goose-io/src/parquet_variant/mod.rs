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
mod iceberg_evolution;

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

#[derive(Debug, Default, Clone)]
pub(crate) struct ArrowScanCache {
    inner: variant::ArrowScanCache,
    iceberg_fields: std::collections::HashMap<usize, Arc<EvolvedField>>,
}

#[derive(Debug)]
struct EvolvedField {
    logical: crate::iceberg::metadata::IcebergField,
    names: Option<Arc<std::collections::HashMap<String, i32>>>,
    leaf_start: usize,
}

impl ArrowScanCache {
    pub(crate) fn select_iceberg_children(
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

    pub(crate) fn projected_iceberg(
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

#[cfg(test)]
mod tests {
    use std::fs::File;

    use arrow_array::ArrayRef;
    use arrow_array::RecordBatch;
    use arrow_array::StructArray;
    use arrow_schema::DataType as ArrowDataType;
    use goose_ir::DataType;
    use parquet::file::reader::FileReader;
    use parquet::file::reader::SerializedFileReader;

    use super::*;
    use crate::TableSource;
    /// Writes a nested Parquet fixture containing `STRUCT`, `LIST`, and `MAP` columns for
    /// end-to-end integration tests.
    fn write_nested_parquet_fixture(path: &std::path::Path) -> exn::Result<(), IoError> {
        use arrow_array::BooleanArray;
        use arrow_array::Int64Array;
        use arrow_array::StringArray;
        use arrow_array::builder::Int64Builder;
        use arrow_array::builder::ListBuilder;
        use arrow_array::builder::MapBuilder;
        use arrow_array::builder::StringBuilder;
        use arrow_schema::Field as ArrowField;
        use arrow_schema::Fields as ArrowFields;
        use arrow_schema::Schema as ArrowSchema;
        use parquet::arrow::ArrowWriter;

        let id_col: ArrayRef = Arc::new(Int64Array::from(vec![1, 2, 3]));

        // profile: STRUCT<id: INT64, name: UTF8, active: BOOLEAN>
        let prof_fields = ArrowFields::from(vec![
            ArrowField::new("id", ArrowDataType::Int64, false),
            ArrowField::new("name", ArrowDataType::Utf8, true),
            ArrowField::new("active", ArrowDataType::Boolean, false),
        ]);
        let prof_struct = StructArray::try_new(
            prof_fields.clone(),
            vec![
                Arc::new(Int64Array::from(vec![101, 102, 103])) as ArrayRef,
                Arc::new(StringArray::from(vec![Some("alice"), Some("bob"), None])) as ArrayRef,
                Arc::new(BooleanArray::from(vec![true, false, true])) as ArrayRef,
            ],
            None,
        )
        .map_err(|e| IoError::internal(format!("StructArray build error: {e}")))?;

        // tags: LIST<UTF8>
        let mut list_builder = ListBuilder::new(StringBuilder::new());
        list_builder.values().append_value("rust");
        list_builder.values().append_value("olap");
        list_builder.append(true);
        list_builder.values().append_value("sql");
        list_builder.append(true);
        list_builder.append(false); // SQL NULL row
        let tags_col: ArrayRef = Arc::new(list_builder.finish());

        // attrs: MAP<UTF8, INT64>
        let mut map_builder = MapBuilder::new(None, StringBuilder::new(), Int64Builder::new());
        map_builder.keys().append_value("tier");
        map_builder.values().append_value(1);
        map_builder.keys().append_value("score");
        map_builder.values().append_value(95);
        map_builder
            .append(true)
            .map_err(|e| IoError::internal(e.to_string()))?;

        map_builder.keys().append_value("tier");
        map_builder.values().append_value(2);
        map_builder
            .append(true)
            .map_err(|e| IoError::internal(e.to_string()))?;

        map_builder.keys().append_value("tier");
        map_builder.values().append_value(3);
        map_builder
            .append(true)
            .map_err(|e| IoError::internal(e.to_string()))?;
        let attrs_col: ArrayRef = Arc::new(map_builder.finish());

        let schema = Arc::new(ArrowSchema::new(vec![
            ArrowField::new("id", ArrowDataType::Int64, false),
            ArrowField::new("profile", ArrowDataType::Struct(prof_fields), true),
            ArrowField::new("tags", tags_col.data_type().clone(), true),
            ArrowField::new("attrs", attrs_col.data_type().clone(), true),
        ]));

        let rb = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![id_col, Arc::new(prof_struct), tags_col, attrs_col],
        )
        .map_err(|e| IoError::internal(format!("RecordBatch build error: {e}")))?;

        let file = File::create(path).map_err(|e| {
            IoError::internal(format!(
                "Failed to create nested parquet fixture {}: {e}",
                path.display()
            ))
        })?;
        let mut writer = ArrowWriter::try_new(file, schema, None)
            .map_err(|e| IoError::internal(format!("ArrowWriter error: {e}")))?;
        writer
            .write(&rb)
            .map_err(|e| IoError::internal(format!("ArrowWriter write error: {e}")))?;
        writer
            .close()
            .map_err(|e| IoError::internal(format!("ArrowWriter close error: {e}")))?;
        Ok(())
    }

    #[test]
    fn iceberg_path_projection_rebinds_renames_defaults_and_physical_ordinals() {
        let path = std::env::temp_dir().join(format!("{}.parquet", crate::new_run_id()));
        write_nested_parquet_fixture(&path).unwrap();
        let reader = SerializedFileReader::new(File::open(&path).unwrap()).unwrap();
        let meta = reader.metadata();
        let field = serde_json::from_value(serde_json::json!({
            "id":10, "name":"profile","required":false,"type":{"type":"struct","fields":[
                {"id":11,"name":"renamed_id","type":"long","required":true},
                {"id":12,"name":"label","type":"string","required":false},
                {"id":13,"name":"new_flag","type":"boolean","required":false,"initial-default":true}
            ]}
        }))
        .unwrap();
        let names = [("id", 11), ("name", 12)]
            .into_iter()
            .map(|(name, id)| (crate::iceberg::metadata::child_mapping_key(10, name), id))
            .collect();
        let mut cache = ArrowScanCache::default();
        let full = cache
            .select_iceberg_children(meta, 1, 1, &field, Some(&Arc::new(names)))
            .unwrap();
        assert_eq!(full, [1, 2]);
        let projected = cache
            .projected_iceberg(
                meta,
                &[(
                    1,
                    vec![vec!["label".into()], vec!["new_flag".into()]].into(),
                )],
            )
            .unwrap();
        let (layout, leaves) = projected.inner.projection(1).unwrap();
        assert_eq!(leaves, &[2]);
        let iceberg_evolution::Layout::Struct(children) = layout else {
            panic!("expected struct")
        };
        assert!(
            matches!(&children[0],(key,iceberg_evolution::Child::Present(0,_)) if key=="label")
        );
        assert!(
            matches!(&children[1],(key,iceberg_evolution::Child::Missing(v)) if key=="new_flag" && v.as_ref() == goose_ir::variant::VariantRef::Boolean(true))
        );
        std::fs::remove_file(path).unwrap();
    }

    #[test]
    fn nested_parquet_fixture_contains_variant_columns() {
        let path = std::env::temp_dir().join(format!("{}.parquet", crate::new_run_id()));
        write_nested_parquet_fixture(&path).unwrap();
        let source = crate::ParquetTableSource::open("nested", vec![path.clone()]).unwrap();
        assert_eq!(source.schema().len(), 4);
        assert!(
            source.schema().fields()[1..]
                .iter()
                .all(|field| field.data_type == goose_ir::DataType::Variant)
        );
        std::fs::remove_file(path).unwrap();
    }

    #[test]
    fn nested_parquet_distinguishes_fixed_binary_from_uuid_annotations() {
        use goose_ir::variant::VariantRef;
        use parquet::data_type::FixedLenByteArray;
        use parquet::data_type::FixedLenByteArrayType;
        use parquet::file::properties::WriterProperties;
        use parquet::file::writer::SerializedFileWriter;
        use parquet::schema::parser::parse_message_type;

        let path = std::env::temp_dir().join(format!("{}.parquet", crate::new_run_id()));
        let schema = Arc::new(
            parse_message_type(
                "message root {
                    REQUIRED GROUP nested {
                        REQUIRED FIXED_LEN_BYTE_ARRAY(16) plain;
                        REQUIRED FIXED_LEN_BYTE_ARRAY(16) uuid (UUID);
                        REQUIRED GROUP items (LIST) {
                            REPEATED GROUP list {
                                REQUIRED GROUP element {
                                    REQUIRED FIXED_LEN_BYTE_ARRAY(16) plain;
                                    REQUIRED FIXED_LEN_BYTE_ARRAY(16) uuid (UUID);
                                }
                            }
                        }
                        REQUIRED GROUP lookup (MAP) {
                            REPEATED GROUP key_value {
                                REQUIRED FIXED_LEN_BYTE_ARRAY(16) key (UUID);
                                REQUIRED GROUP value {
                                    REQUIRED FIXED_LEN_BYTE_ARRAY(16) plain;
                                    REQUIRED FIXED_LEN_BYTE_ARRAY(16) uuid (UUID);
                                }
                            }
                        }
                    }
                }",
            )
            .unwrap(),
        );
        let mut writer = SerializedFileWriter::new(
            File::create(&path).unwrap(),
            schema,
            Arc::new(WriterProperties::builder().build()),
        )
        .unwrap();
        let bytes: Vec<u8> = (0..16).collect();
        let value = FixedLenByteArray::from(bytes.clone());
        let mut group = writer.next_row_group().unwrap();
        for index in 0..7 {
            let mut column = group.next_column().unwrap().unwrap();
            let (def_levels, rep_levels) = if index < 2 {
                (None, None)
            } else {
                (Some(&[1][..]), Some(&[0][..]))
            };
            column
                .typed::<FixedLenByteArrayType>()
                .write_batch(std::slice::from_ref(&value), def_levels, rep_levels)
                .unwrap();
            column.close().unwrap();
        }
        group.close().unwrap();
        writer.close().unwrap();

        let source = crate::ParquetTableSource::open("nested", vec![path.clone()]).unwrap();
        let (morsels, _) = source.plan_morsels(None, &[], 1).unwrap();
        let first = source.read_morsel(&morsels[0], 1).unwrap()[0].get_row(0);
        let goose_ir::ScalarValue::Variant(nested) = &first[0] else {
            panic!("missing struct")
        };
        let nested = nested.as_ref();
        let uuid = "00010203-0405-0607-0809-0a0b0c0d0e0f";
        let list_item = nested.get_field("items").unwrap().get_index(0).unwrap();
        let map_value = nested.get_field("lookup").unwrap().get_field(uuid).unwrap();
        for object in [nested, list_item, map_value] {
            assert!(matches!(object.get_field("plain"), Some(VariantRef::Binary(v)) if v == bytes));
            assert!(matches!(object.get_field("uuid"), Some(VariantRef::String(s)) if s == uuid));
        }
        std::fs::remove_file(path).unwrap();
    }

    #[test]
    fn scan_field_hints_respect_output_order_predicates_and_duplicate_roots() {
        let path = std::env::temp_dir().join(format!("{}.parquet", crate::new_run_id()));
        write_nested_parquet_fixture(&path).unwrap();
        let source = crate::ParquetTableSource::open("nested", vec![path.clone()]).unwrap();
        let predicate = goose_ir::Expr::ScalarFunction {
            func: goose_ir::ScalarFunc::VariantGetFieldStr,
            args: vec![goose_ir::col("profile"), goose_ir::lit("name")],
            data_type: DataType::Utf8,
        }
        .eq(goose_ir::lit("bob"));

        for (projection, profile_output, reset, whole_root) in [
            (Some(&[1, 0][..]), 0, false, false),
            (Some(&[1, 0, 1][..]), 0, false, true),
            (None, 1, false, false),
            (None, 1, true, true),
        ] {
            let (mut splits, _) = source
                .plan_morsels(projection, std::slice::from_ref(&predicate), 8)
                .unwrap();
            let mut rows = Vec::new();
            for split in &mut splits {
                let crate::IoMorsel::Custom(inner) = split else {
                    panic!("expected a Parquet split");
                };
                let hint = Arc::get_mut(inner).unwrap();
                hint.project_variant_fields(&[(profile_output, Arc::from(["id".to_owned()]))]);
                if reset {
                    hint.project_variant_fields(&[]);
                }
                for batch in source.read_morsel(split, 8).unwrap() {
                    let batch = batch.compact();
                    rows.extend((0..batch.num_rows).map(|row| batch.get_row(row)));
                }
            }
            assert_eq!(rows.len(), 1);
            let goose_ir::ScalarValue::Variant(profile) = &rows[0][profile_output] else {
                panic!("expected the projected profile");
            };
            let profile = profile.as_ref();
            assert!(matches!(
                profile.get_field("id"),
                Some(goose_ir::variant::VariantRef::Int(102))
            ));
            assert!(profile.get_field("name").is_some());
            assert_eq!(profile.get_field("active").is_some(), whole_root);
        }
        std::fs::remove_file(path).unwrap();
    }

    #[test]
    fn sparse_struct_filter_does_not_drop_fields_from_projected_variant() {
        let path = std::env::temp_dir().join(format!("{}.parquet", crate::new_run_id()));
        write_nested_parquet_fixture(&path).unwrap();
        let source = crate::ParquetTableSource::open("nested", vec![path.clone()]).unwrap();
        let predicate = goose_ir::Expr::ScalarFunction {
            func: goose_ir::ScalarFunc::VariantGetFieldStr,
            args: vec![goose_ir::col("profile"), goose_ir::lit("name")],
            data_type: DataType::Utf8,
        }
        .eq(goose_ir::lit("bob"));
        let read = |projection: &[usize]| {
            let (morsels, _) = source
                .plan_morsels(Some(projection), std::slice::from_ref(&predicate), 1)
                .unwrap();
            morsels
                .iter()
                .flat_map(|morsel| source.read_morsel(morsel, 1).unwrap())
                .map(|batch| batch.compact().get_row(0))
                .collect::<Vec<_>>()
        };
        assert_eq!(read(&[0]), [vec![goose_ir::ScalarValue::Int64(2)]]);
        let projected = read(&[1]);
        assert_eq!(projected.len(), 1);
        let goose_ir::ScalarValue::Variant(profile) = &projected[0][0] else {
            panic!("missing profile")
        };
        assert!(matches!(
            profile.as_ref().get_field("id"),
            Some(goose_ir::variant::VariantRef::Int(102))
        ));
        assert!(matches!(
            profile.as_ref().get_field("active"),
            Some(goose_ir::variant::VariantRef::Boolean(false))
        ));
        std::fs::remove_file(path).unwrap();
    }

    #[test]
    fn nested_legacy_timestamps_reject_arrow_nanosecond_overflow() {
        use parquet::column::writer::ColumnWriter;
        use parquet::data_type::Int96;
        use parquet::file::properties::WriterProperties;
        use parquet::file::writer::SerializedFileWriter;
        use parquet::schema::parser::parse_message_type;

        let path = std::env::temp_dir().join(format!("{}.parquet", crate::new_run_id()));
        let schema = Arc::new(
            parse_message_type("message root { REQUIRED GROUP nested { REQUIRED INT96 legacy; } }")
                .unwrap(),
        );
        let mut writer = SerializedFileWriter::new(
            File::create(&path).unwrap(),
            schema,
            Arc::new(WriterProperties::builder().build()),
        )
        .unwrap();
        let mut rg = writer.next_row_group().unwrap();
        let mut column = rg.next_column().unwrap().unwrap();
        let ColumnWriter::Int96ColumnWriter(values) = column.untyped() else {
            unreachable!()
        };
        let mut valid = Int96::new();
        valid.set_data(10_500, 0, 2_440_588);
        let mut overflow = Int96::new();
        overflow.set_data(0, 0, 2_600_000);
        values.write_batch(&[valid, overflow], None, None).unwrap();
        column.close().unwrap();
        rg.close().unwrap();
        writer.close().unwrap();

        let source = crate::ParquetTableSource::open("nested", vec![path.clone()]).unwrap();
        let (morsels, _) = source.plan_morsels(None, &[], 1).unwrap();
        let (ok, bad) = (&morsels[0], &morsels[1]);
        let first = source.read_morsel(ok, 1).unwrap()[0].get_row(0);
        let goose_ir::ScalarValue::Variant(value) = &first[0] else {
            panic!("missing struct")
        };
        assert!(matches!(
            value.as_ref().get_field("legacy"),
            Some(goose_ir::variant::VariantRef::TimestampMicros(10))
        ));
        let error = source.read_morsel(bad, 1).unwrap_err();
        assert_eq!(error.code, goose_ir::ErrorCode::Overflow);
        std::fs::remove_file(path).unwrap();
    }
}
