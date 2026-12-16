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

use goose_io::percent::*;

#[test]
fn decodes_valid_escapes_in_either_case() {
    assert_eq!(decode_lossy("a%20b%2fc%2Fd"), "a b/c/d");
    assert_eq!(decode_lossy("%E4%B8%AD%e6%96%87"), "中文");
    assert_eq!(decode_strict("%E4%B8%AD%e6%96%87", &[]).unwrap(), "中文");
    assert_eq!(
        decode_strict("year=2024/m%3D1", &[]).unwrap(),
        "year=2024/m=1"
    );
    assert_eq!(decode_lossy(""), "");
    assert_eq!(decode_strict("", &[]).unwrap(), "");
}

#[test]
fn lossy_decoding_keeps_malformed_escapes() {
    for (raw, decoded) in [
        ("%", "%"),
        ("%4", "%4"),
        ("a%", "a%"),
        ("%zz", "%zz"),
        ("%4g", "%4g"),
        ("%g4", "%g4"),
        ("100%", "100%"),
        ("%%41", "%A"),
        ("%中", "%中"),
        ("%41", "A"),
    ] {
        assert_eq!(decode_lossy(raw), decoded, "{raw}");
        assert_eq!(decode_query_lossy(raw), decoded, "{raw}");
    }
    // A sign is not a hexadecimal digit; in a query component the `+` still means a space.
    assert_eq!(decode_lossy("%+5"), "%+5");
    assert_eq!(decode_query_lossy("%+5"), "% 5");
}

#[test]
fn strict_decoding_rejects_malformed_escapes() {
    for raw in [
        "%", "%4", "a%", "%zz", "%4g", "%g4", "100%", "%%41", "%+5", "%中",
    ] {
        assert_eq!(
            decode_strict(raw, &[]),
            Err(PercentDecodeError::InvalidEscape),
            "{raw}"
        );
    }
}

#[test]
fn invalid_utf8_is_replaced_or_rejected() {
    for raw in ["%FF", "%C3", "a%C3%28", "%E4%B8"] {
        assert!(decode_lossy(raw).contains('\u{FFFD}'), "{raw}");
        assert_eq!(
            decode_strict(raw, &[]),
            Err(PercentDecodeError::InvalidUtf8),
            "{raw}"
        );
    }
    assert_eq!(decode_lossy("a%C3%28"), "a\u{FFFD}(");
}

#[test]
fn plus_is_a_space_only_in_query_components() {
    assert_eq!(decode_lossy("a+b%2B"), "a+b+");
    assert_eq!(decode_query_lossy("a+b%2B"), "a b+");
    assert_eq!(decode_query_lossy("%2B+%20"), "+  ");
    assert_eq!(decode_strict("a+b%2B", &[]).unwrap(), "a+b+");
}

#[test]
fn strict_decoding_rejects_chosen_bytes_in_input_order() {
    let separators = [0, b'/', b'\\'];
    assert_eq!(
        decode_strict("a%00b", &separators),
        Err(PercentDecodeError::RejectedByte(0))
    );
    assert_eq!(
        decode_strict("a%2Fb", &separators),
        Err(PercentDecodeError::RejectedByte(b'/'))
    );
    assert_eq!(
        decode_strict("a%5cb%zz", &separators),
        Err(PercentDecodeError::RejectedByte(b'\\'))
    );
    assert_eq!(
        decode_strict("%zz%00", &separators),
        Err(PercentDecodeError::InvalidEscape)
    );
    assert_eq!(
        decode_strict("%00%FF", &[0]),
        Err(PercentDecodeError::RejectedByte(0))
    );
    // Only escapes are checked; literal characters pass through.
    assert_eq!(decode_strict("a/b\\c", &separators).unwrap(), "a/b\\c");
    assert_eq!(decode_strict("a%00b", &[]).unwrap(), "a\0b");
    assert_eq!(decode_lossy("a%00b"), "a\0b");
}
