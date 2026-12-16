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

mod sink_format_tests {
    use goose_ir::*;

    #[test]
    fn sink_format_parses_builtins_and_canonical_custom_names() {
        for (input, builtin) in [
            (" Parquet ", SinkFormat::Parquet),
            ("ICEBERG", SinkFormat::Iceberg),
            ("CSV", SinkFormat::Csv),
            ("jsonl", SinkFormat::Jsonl),
            ("ndjson", SinkFormat::Jsonl),
            ("JSON", SinkFormat::Jsonl),
            ("goose", SinkFormat::Goose),
            ("memory", SinkFormat::Memory),
        ] {
            assert_eq!(SinkFormat::from_str_or_custom(input).unwrap(), builtin);
            assert_eq!(builtin.custom_driver(), None);
        }
        for (input, canonical) in [(" Ab_1-c ", "ab_1-c"), ("7", "7")] {
            let custom = SinkFormat::from_str_or_custom(input).unwrap();
            assert_eq!(custom.custom_driver(), Some(canonical));
            assert_eq!(custom.as_str(), canonical);
            assert!(SinkFormat::from_str_name(input).is_err());
        }
        let boundary = "x".repeat(64);
        assert_eq!(
            SinkFormat::from_str_or_custom(&boundary).unwrap().as_str(),
            boundary
        );
        for invalid in [
            "",
            "a b",
            "a/b",
            "a.b",
            "á",
            "tsv",
            "RANGE",
            "generate_series",
            &"x".repeat(65),
        ] {
            assert!(
                SinkFormat::from_str_or_custom(invalid).is_err(),
                "{invalid:?}"
            );
        }
    }
}
