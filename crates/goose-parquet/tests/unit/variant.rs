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

use arrow_array::Array;
use goose_parquet::variant::test_utils::arrow_map_key_to_string;

#[test]
fn numeric_map_keys_preserve_their_display_value() {
    let decimal = arrow_array::Decimal128Array::from(vec![12345])
        .with_precision_and_scale(6, 2)
        .unwrap();
    for (array, expected) in [
        (&decimal as &dyn Array, "123.45"),
        (&arrow_array::Date32Array::from(vec![0]), "1970-01-01"),
        (&arrow_array::StringViewArray::from(vec!["abc"]), "abc"),
        (&arrow_array::UInt16Array::from(vec![65535]), "65535"),
        (&arrow_array::Float64Array::from(vec![-1.5]), "-1.5"),
    ] {
        assert_eq!(arrow_map_key_to_string(array, 0).unwrap(), expected);
    }
}
