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

use goose_function::string::LiteralLikeMatcher;
use goose_ir::DataType;
use goose_parquet::decoder::EarlyPredicate;
use goose_parquet::decoder::test_utils::dictionary_bytes::*;

#[test]
fn page_like_keeps_matches_inside_values_and_validates_misses() {
    let inputs = ["a", "xy", "xyab", "abxy", "λxy--ab", ""].repeat(16);
    let encode = |strings: &[&str]| {
        let mut bytes = Vec::new();
        for text in strings {
            bytes.extend_from_slice(&(text.len() as u32).to_le_bytes());
            bytes.extend_from_slice(text.as_bytes());
        }
        bytes
    };
    let mut page = encode(&inputs);
    for (pattern, negated) in [("%xy%ab%", false), ("%a\u{2}%", false), ("%xy%", true)] {
        let pred = if negated {
            EarlyPredicate::NotLike(pattern.into())
        } else {
            EarlyPredicate::Like(pattern.into())
        };
        let mut offsets = Vec::new();
        let selected = eval_plain_bytes(
            &DataType::Utf8,
            &[pred],
            &page,
            inputs.len(),
            Some(&mut offsets),
        )
        .unwrap()
        .unwrap();
        let mut scalar = LiteralLikeMatcher::new(pattern, 1);
        for (i, text) in inputs.iter().enumerate() {
            assert_eq!(
                selected.is_selected(i),
                scalar.matches(text).unwrap() != negated
            );
        }
        assert_eq!(offsets.last(), Some(&(page.len() as u32)));
    }
    page[4] = 0xff;
    assert!(
        eval_plain_bytes(
            &DataType::Utf8,
            &[EarlyPredicate::Like("%never%".into())],
            &page,
            inputs.len(),
            None
        )
        .is_err()
    );
}

#[test]
fn sparse_payload_offsets_bound_copies_of_long_repeated_values() {
    let mut data = Vec::new();
    for bytes in [b"x".as_slice(), &[b'x'; 132], b"", b"yz"] {
        data.extend_from_slice(&(bytes.len() as u32).to_le_bytes());
        data.extend_from_slice(bytes);
    }
    assert_eq!(
        payload_offsets(&data, 4, true, 1).unwrap(),
        Some(vec![5, 141, 145, 151])
    );
    assert_eq!(payload_offsets(&data, 4, true, 2).unwrap(), None);
    assert!(payload_offsets(&data, usize::MAX, true, 1).is_err());
    assert!(payload_offsets(&data[..149], 4, true, 1).is_err());
}
