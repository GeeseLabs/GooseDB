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

use goose_parquet::endpoints::*;

const BOOL_TRUE: u8 = 1;
const BOOL_FALSE: u8 = 2;
const LIST: u8 = 9;
const STRUCT: u8 = 12;
const ROW_GROUPS: i16 = 4;
const COLUMNS: i16 = 1;
const META_DATA: i16 = 3;
const STATISTICS: i16 = 12;

/// A `FileMetaData` of `groups` row groups, each holding one chunk per entry of
/// `chunks`, given as the serialized fields of its `Statistics`.
fn footer(groups: u8, chunks: &[&[u8]]) -> Vec<u8> {
    let header = |id: i16, kind: u8| ((id as u8) << 4) | kind;
    let list = |len: usize| ((len as u8) << 4) | STRUCT;
    let mut out = vec![header(ROW_GROUPS, LIST), list(usize::from(groups))];
    for _ in 0..groups {
        out.extend([header(COLUMNS, LIST), list(chunks.len())]);
        for stats in chunks {
            // `ColumnChunk.meta_data`, then `ColumnMetaData.statistics`.
            out.extend([header(META_DATA, STRUCT), header(STATISTICS, STRUCT)]);
            out.extend(*stats);
            // Ends `Statistics`, `ColumnMetaData` and `ColumnChunk`.
            out.extend([0, 0, 0]);
        }
        out.push(0);
    }
    out.push(0);
    out
}

/// `is_max_value_exact`, then `is_min_value_exact` one field later.
const EXACT: &[u8] = &[(7 << 4) | BOOL_TRUE, (1 << 4) | BOOL_TRUE];
const MIN_ONLY: &[u8] = &[(7 << 4) | BOOL_FALSE, (1 << 4) | BOOL_TRUE];
const ABSENT: &[u8] = &[];

fn flags(min: bool, max: bool) -> Option<ExactFlags> {
    Some(ExactFlags { min, max })
}

#[test]
fn footer_exactness_reads_the_flags_of_every_chunk() {
    let exactness = FooterExactness::decode(&footer(2, &[EXACT, MIN_ONLY, ABSENT])).unwrap();
    assert_eq!(exactness.row_groups(), 2);
    for group in 0..2 {
        assert_eq!(exactness.get(group, 0), flags(true, true));
        assert_eq!(exactness.get(group, 1), flags(true, false));
        // Writers that predate the flags leave them absent, which proves nothing.
        assert_eq!(exactness.get(group, 2), flags(false, false));
    }
    assert_eq!(exactness.get(2, 0), None);
    assert_eq!(exactness.get(0, 3), None);
}

#[test]
fn footer_exactness_rejects_malformed_flags() {
    // `is_max_value_exact` as an i32 instead of a boolean.
    let wrong_type: &[u8] = &[(7 << 4) | 5, 2];
    assert_eq!(FooterExactness::decode(&footer(1, &[wrong_type])), None);
    // `is_min_value_exact` as a struct.
    let nested: &[u8] = &[(8 << 4) | STRUCT, 0];
    assert_eq!(FooterExactness::decode(&footer(1, &[nested])), None);
    // A truncated footer.
    let whole = footer(1, &[EXACT]);
    assert_eq!(FooterExactness::decode(&whole[..whole.len() - 2]), None);
    // Row groups that disagree on their column count.
    let mut uneven = footer(1, &[EXACT]);
    uneven.pop();
    uneven[1] = (2 << 4) | STRUCT;
    uneven.extend(&footer(1, &[EXACT, EXACT])[2..]);
    assert_eq!(FooterExactness::decode(&uneven), None);
    // A flag that repeats, first true and then false; field 7 follows field 8 in the
    // long form, a zigzag field id.
    let twice: &[u8] = &[(7 << 4) | BOOL_TRUE, (1 << 4) | BOOL_TRUE, BOOL_FALSE, 14];
    assert_eq!(FooterExactness::decode(&footer(1, &[twice])), None);
}

#[test]
fn footer_exactness_decoding_stops_at_an_interrupt() {
    let bytes = footer(3, &[EXACT, MIN_ONLY]);
    let counter = std::cell::Cell::new(0);
    let calls = &counter;
    let interrupt = |stop_at: usize| {
        move || {
            calls.set(calls.get() + 1);
            if calls.get() == stop_at {
                return Err("cancelled");
            }
            Ok(())
        }
    };
    // Every row group is preceded by a check.
    let decoded = FooterExactness::decode_interruptible(&bytes, &interrupt(0)).unwrap();
    assert_eq!(decoded, FooterExactness::decode(&bytes));
    assert_eq!(calls.get(), 3);
    // An interrupt in the middle of the footer ends decoding with its error.
    calls.set(0);
    let stopped = FooterExactness::decode_interruptible(&bytes, &interrupt(2));
    assert_eq!(stopped, Err("cancelled"));
    assert_eq!(calls.get(), 2);
    // A malformed footer is not an error.
    let malformed = FooterExactness::decode_interruptible(&bytes[..9], &interrupt(0));
    assert_eq!(malformed, Ok(None));
}
