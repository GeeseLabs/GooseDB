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

use goose_types::DataType;
use goose_types::Field;
use goose_types::Schema;

#[test]
fn qualified_column_lookup_never_binds_to_unrelated_table() {
    let schema = Schema::new(vec![
        Field::new("id", DataType::Int64, false).with_qualifier("a"),
        Field::new("x", DataType::Int64, false).with_qualifier("a"),
        Field::new("y", DataType::Int64, false).with_qualifier("b"),
    ]);
    assert_eq!(schema.index_of_column(Some("a"), "id"), Some(0));
    assert_eq!(schema.index_of_column(Some("b"), "id"), None);
    assert_eq!(schema.index_of_column(None, "id"), Some(0));

    let bare = Schema::new(vec![Field::new("id", DataType::Int64, false)]);
    assert_eq!(bare.index_of_column(Some("b"), "id"), None);
    assert_eq!(bare.index_of_column(None, "id"), Some(0));
}
