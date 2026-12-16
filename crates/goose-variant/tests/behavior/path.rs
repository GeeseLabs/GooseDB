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

use goose_variant::PathSegment;
use goose_variant::VariantPath;

#[test]
fn strict_paths_accept_double_quoted_and_mixed_literal_keys() {
    let path = VariantPath::parse_strict_json_path(
        r#"$["a.b"]["a\"b"][0]['single']["it's"]["\uD83D\uDE80"]"#,
    )
    .unwrap();
    assert_eq!(
        path.segments(),
        &[
            PathSegment::Field("a.b".into()),
            PathSegment::Field("a\"b".into()),
            PathSegment::Index(0),
            PathSegment::Field("single".into()),
            PathSegment::Field("it's".into()),
            PathSegment::Field("🚀".into()),
        ],
    );
    for invalid in [
        r#"$["x']"#,
        r#"$["bad\q"]"#,
        r#"$["bad\uD800"]"#,
        r#"$["x" ]"#,
    ] {
        assert!(
            VariantPath::parse_strict_json_path(invalid).is_err(),
            "{invalid}"
        );
    }
}

#[test]
fn strict_path_rejects_ambiguous_segments_and_decodes_quoted_keys() {
    let parsed =
        VariantPath::parse_strict_json_path(r"$['a.b']['it\'s \\'][12].緑['\uD83D\uDE80']")
            .unwrap();
    assert_eq!(
        parsed.segments(),
        &[
            PathSegment::Field("a.b".into()),
            PathSegment::Field("it's \\".into()),
            PathSegment::Index(12),
            PathSegment::Field("緑".into()),
            PathSegment::Field("🚀".into()),
        ]
    );
    for invalid in [
        "a.b",
        "$a",
        "$.",
        "$..x",
        "$.[0]",
        "$.*",
        "$[ * ]",
        "$[-1]",
        "$[+1]",
        "$[0]at",
        "$[9223372036854775808]",
        "$['bad\\q']",
        "$['bad\\uD800']",
        "$.a-b",
        "$.has space",
        " $",
    ] {
        assert!(
            VariantPath::parse_strict_json_path(invalid).is_err(),
            "{invalid}"
        );
    }
}

#[test]
fn lenient_quoted_keys_decode_json_escapes() {
    let field = |text: &str| PathSegment::Field(text.into());
    for (input, key) in [
        (r#"$["\u00e9"]"#, "\u{e9}"),
        (r#"$['a\nb']"#, "a\nb"),
        (r#"$["\b\f\r\t"]"#, "\x08\x0c\r\t"),
        (r#"$["\uD83E\uDD80"]"#, "\u{1f980}"),
        (r#"$["a\"b"]"#, "a\"b"),
        (r#"$['it\'s']"#, "it's"),
        (r#"$["\\\/"]"#, "\\/"),
        (r#"$['a\.b']"#, "a.b"),
    ] {
        assert_eq!(
            VariantPath::parse(input).unwrap().segments(),
            &[field(key)],
            "{input}"
        );
    }
    for invalid in [
        r#"$["\uD800"]"#,
        r#"$["\uDC00"]"#,
        r#"$["\u12"]"#,
        r#"$["\uZZZZ"]"#,
    ] {
        assert!(VariantPath::parse(invalid).is_err(), "{invalid}");
    }
}

#[test]
fn lenient_paths_require_a_separator_after_a_bracket() {
    for invalid in ["$['a']b", "$[0]a", "a[0]b", r#"$["a"]x.y"#] {
        assert!(VariantPath::parse(invalid).is_err(), "{invalid}");
    }
    assert_eq!(
        VariantPath::parse("a[0]['b'].c").unwrap().segments(),
        &[
            PathSegment::Field("a".into()),
            PathSegment::Index(0),
            PathSegment::Field("b".into()),
            PathSegment::Field("c".into()),
        ]
    );
}
