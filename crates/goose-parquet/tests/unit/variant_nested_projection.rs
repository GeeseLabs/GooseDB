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

use std::sync::Arc;

use goose_ir::DataType;
use goose_ir::Schema;
use goose_parquet::variant::test_utils::StructFilters;
use goose_parquet::variant::test_utils::project_leaves;
use goose_parquet::variant::test_utils::static_filters;
use parquet::basic::ConvertedType;
use parquet::basic::LogicalType;
use parquet::basic::Repetition;
use parquet::basic::VariantType;
use parquet::file::metadata::ColumnChunkMetaData;
use parquet::file::metadata::FileMetaData;
use parquet::file::metadata::ParquetMetaData;
use parquet::file::metadata::RowGroupMetaData;
use parquet::schema::parser::parse_message_type;
use parquet::schema::types::SchemaDescriptor;
use parquet::schema::types::Type;

fn metadata(schema: Type) -> ParquetMetaData {
    let schema = Arc::new(SchemaDescriptor::new(Arc::new(schema)));
    let columns = schema
        .columns()
        .iter()
        .enumerate()
        .map(|(index, desc)| {
            ColumnChunkMetaData::builder(Arc::clone(desc))
                .set_total_compressed_size(32 + index as i64)
                .build()
                .unwrap()
        })
        .collect();
    let group = RowGroupMetaData::builder(Arc::clone(&schema))
        .set_column_metadata(columns)
        .build()
        .unwrap();
    ParquetMetaData::new(
        FileMetaData::new(2, 0, None, None, schema, None),
        vec![group],
    )
}

fn projected_paths(
    metadata: &ParquetMetaData,
    root: usize,
    path: &[&str],
    filters: &StructFilters,
) -> Vec<String> {
    let parquet = metadata.file_metadata().schema_descr();
    let paths = [(
        root,
        vec![path.iter().map(|part| (*part).to_owned()).collect()],
    )]
    .into();
    let mask = project_leaves(
        parquet,
        metadata.row_group(0),
        &[root],
        &[root],
        &[],
        filters,
        Some(&paths),
    );
    parquet
        .columns()
        .iter()
        .enumerate()
        .filter(|(leaf, _)| mask.leaf_included(*leaf))
        .map(|(_, column)| column.path().string())
        .collect()
}

#[test]
fn projecting_one_struct_child_omits_its_siblings() {
    let meta=metadata(parse_message_type("message root { REQUIRED GROUP profile { REQUIRED INT64 id; OPTIONAL BINARY name (UTF8); REQUIRED BOOLEAN active; } }").unwrap());
    assert_eq!(
        projected_paths(&meta, 0, &["name"], &StructFilters::default()),
        ["profile.name"]
    );
}

#[test]
fn typed_filter_adds_only_the_required_sibling() {
    use goose_ir::Field;
    use goose_ir::ScalarFunc;
    use goose_ir::cast;
    use goose_ir::col;
    use goose_ir::lit;
    use goose_ir::scalar_fn;

    let meta = metadata(parse_message_type("message root { OPTIONAL GROUP payload { OPTIONAL INT32 n; OPTIONAL BOOLEAN flag; OPTIONAL DOUBLE ratio; } }").unwrap());
    let schema = Schema::new(vec![Field::new("payload", DataType::Variant, true)]);
    let path = scalar_fn(ScalarFunc::VariantGetField, vec![col("payload"), lit("n")]);
    let expr = cast(path, DataType::Int32).gt(lit(100i32));
    let filters = static_filters(&meta, &schema, &[expr]);
    assert_eq!(
        projected_paths(&meta, 0, &["flag"], &filters),
        ["payload.n", "payload.flag"]
    );
}

#[test]
fn nested_paths_preserve_map_subtrees_and_terminal_json_leaves() {
    let metadata = metadata(
        parse_message_type(
            "message root {
                REQUIRED GROUP row {
                    REQUIRED INT32 id;
                    OPTIONAL BINARY doc (JSON);
                    OPTIONAL GROUP tags (MAP) {
                        REPEATED GROUP key_value {
                            REQUIRED BINARY key (UTF8);
                            OPTIONAL GROUP value {
                                REQUIRED INT32 priority;
                                OPTIONAL BINARY note (UTF8);
                            }
                        }
                    }
                }
            }",
        )
        .unwrap(),
    );
    let filters = StructFilters::default();
    assert_eq!(
        projected_paths(&metadata, 0, &["doc", "customer"], &filters),
        ["row.doc"]
    );
    assert_eq!(
        projected_paths(&metadata, 0, &["tags", "region", "priority"], &filters),
        [
            "row.tags.key_value.key",
            "row.tags.key_value.value.priority",
            "row.tags.key_value.value.note",
        ]
    );
}

#[test]
fn opaque_struct_filters_keep_all_leaves_of_referenced_root() {
    let metadata = metadata(
        parse_message_type(
            "message root {
                REQUIRED GROUP row {
                    REQUIRED INT32 id;
                    OPTIONAL BINARY doc (JSON);
                }
                REQUIRED GROUP other {
                    REQUIRED INT32 id;
                    OPTIONAL BINARY doc (JSON);
                }
            }",
        )
        .unwrap(),
    );
    let schema = Schema::new(vec![
        goose_ir::Field::new("row", goose_ir::DataType::Variant, false),
        goose_ir::Field::new("other", goose_ir::DataType::Variant, false),
    ]);
    let opaque = goose_ir::col("row").eq(goose_ir::col("other"));
    let filters = static_filters(&metadata, &schema, &[opaque]);
    assert_eq!(
        projected_paths(&metadata, 0, &["id"], &filters),
        ["row.id", "row.doc"]
    );
    assert_eq!(
        projected_paths(&metadata, 1, &["doc"], &filters),
        ["other.id", "other.doc"]
    );
}

#[test]
fn logical_variant_and_legacy_collection_roots_keep_their_full_layout() {
    let children = parse_message_type(
        "message variant_children {
            REQUIRED BINARY metadata;
            OPTIONAL BINARY value;
            OPTIONAL GROUP typed_value {
                OPTIONAL INT32 price;
            }
        }",
    )
    .unwrap();
    let variant = Type::group_type_builder("doc")
        .with_repetition(Repetition::OPTIONAL)
        .with_logical_type(Some(LogicalType::Variant(VariantType {
            specification_version: Some(1),
        })))
        .with_fields(children.get_fields().to_vec())
        .build()
        .unwrap();
    let list = parse_message_type(
        "message root {
            OPTIONAL GROUP items (LIST) {
                REPEATED GROUP list {
                    OPTIONAL GROUP element {
                        REQUIRED INT32 id;
                        OPTIONAL BINARY label (UTF8);
                    }
                }
            }
        }",
    )
    .unwrap()
    .get_fields()[0]
        .clone();
    assert_eq!(list.get_basic_info().converted_type(), ConvertedType::LIST);
    let variant = Arc::new(variant);
    let row = Type::group_type_builder("row")
        .with_repetition(Repetition::OPTIONAL)
        .with_fields(vec![Arc::clone(&variant), Arc::clone(&list)])
        .build()
        .unwrap();
    let schema = Type::group_type_builder("root")
        .with_fields(vec![variant, list, Arc::new(row)])
        .build()
        .unwrap();
    let metadata = metadata(schema);
    let filters = StructFilters::default();
    assert_eq!(
        projected_paths(&metadata, 0, &["typed_value", "price"], &filters),
        ["doc.metadata", "doc.value", "doc.typed_value.price"]
    );
    assert_eq!(
        projected_paths(&metadata, 1, &["list", "element", "id"], &filters),
        ["items.list.element.id", "items.list.element.label"]
    );
    assert_eq!(
        projected_paths(&metadata, 2, &["doc", "typed_value", "price"], &filters),
        [
            "row.doc.metadata",
            "row.doc.value",
            "row.doc.typed_value.price"
        ]
    );
    assert_eq!(
        projected_paths(&metadata, 2, &["items", "id"], &filters),
        ["row.items.list.element.id", "row.items.list.element.label"]
    );
}
