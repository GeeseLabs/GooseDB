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
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;

use goose_function::CompiledRegexMatcher;
use goose_function::FuncRegistry;
use goose_ir::DataType;
use goose_ir::ScalarFunc;
use goose_ir::ScalarValue;
use goose_vector::AlignedBuffer;
use goose_vector::Bitmap;
use goose_vector::DictionaryVector;
use goose_vector::SelectivityVector;
use goose_vector::Vector;
use goose_vector::eval_memory::EvalMemoryScope;
use goose_vector::eval_memory::EvalMemoryTracker;

#[test]
fn literal_shortcuts_agree_with_regex_syntax_and_anchors() {
    let reg = FuncRegistry::get();
    let texts = [
        "", "a_b", "a_%", "a_%\n", "a-ab", "x\ny", "🦀雪", "雪\n", "a-b",
    ];
    let text_vec = Vector::from_scalars(
        &DataType::Utf8,
        &texts.map(|s| ScalarValue::Utf8(s.to_owned())),
    )
    .unwrap();
    for pattern in [
        "", "^", "$", "^$", "%", "^a_b", "雪$", "^a_%$", "x\ny", "a-b", "🦀", r"\.", "a.b", "a|b",
        "^^b", "b$$", "(?i)a", "a{2}", "a+", "a?", ".*",
    ] {
        let oracle = regex::Regex::new(pattern).unwrap();
        let pat_vec = Vector::new_constant(ScalarValue::Utf8(pattern.to_owned()), texts.len());
        let got = reg
            .eval_scalar(
                ScalarFunc::RegexpMatches,
                &[&text_vec, &pat_vec],
                None,
                &DataType::Boolean,
                texts.len(),
            )
            .unwrap();
        let compiled = CompiledRegexMatcher::try_new(ScalarFunc::RegexpMatches, pattern, "", None);
        let compiled_out = compiled.as_ref().map(|m| m.eval(&text_vec, None).unwrap());
        for (row, text) in texts.iter().enumerate() {
            let expected = ScalarValue::Boolean(oracle.is_match(text));
            assert_eq!(got.get_scalar(row), expected, "{pattern:?} {text:?}");
            if let Some(ref cout) = compiled_out {
                assert_eq!(
                    cout.get_scalar(row),
                    expected,
                    "compiled {pattern:?} {text:?}"
                );
            }
        }
    }
    let oversized = "x".repeat(4097);
    let oversized_vec = Vector::new_constant(ScalarValue::Utf8(oversized), texts.len());
    assert!(
        reg.eval_scalar(
            ScalarFunc::RegexpMatches,
            &[&text_vec, &oversized_vec],
            None,
            &DataType::Boolean,
            texts.len(),
        )
        .is_err()
    );
    for (flag, valid) in [("i", true), ("g", false), ("z", false)] {
        let pat = Vector::new_constant(ScalarValue::Utf8("abc".to_owned()), 1);
        let fl = Vector::new_constant(ScalarValue::Utf8(flag.to_owned()), 1);
        let one = Vector::new_constant(ScalarValue::Utf8("ABC".to_owned()), 1);
        let res = reg.eval_scalar(
            ScalarFunc::RegexpMatches,
            &[&one, &pat, &fl],
            None,
            &DataType::Boolean,
            1,
        );
        assert_eq!(res.is_ok(), valid, "flag {flag:?}");
    }
}

#[test]
fn global_capture_replacement_agrees_with_capture_iteration() {
    let reg = FuncRegistry::get();
    let replacement = r"<$0:$1:\2>";
    for pattern in [
        "", "(a*)", "(a|)", "(a)?(b)", r"(\b)", "(?m)^", "$", "(雪|.)", "(.*?)",
    ] {
        let oracle = regex::Regex::new(pattern).unwrap();
        for text in ["", "a", "aaab", "bba", "雪a🦀", "é\n雪\n", "a b", "🦀🦀"] {
            let mut expected = String::new();
            let mut copied = 0;
            for captures in oracle.captures_iter(text) {
                let matched = captures.get(0).unwrap();
                expected.push_str(&text[copied..matched.start()]);
                let mut piece = String::new();
                piece.push('<');
                if let Some(m) = captures.get(0) {
                    piece.push_str(m.as_str());
                }
                piece.push(':');
                if let Some(m) = captures.get(1) {
                    piece.push_str(m.as_str());
                }
                piece.push(':');
                if let Some(m) = captures.get(2) {
                    piece.push_str(m.as_str());
                }
                piece.push('>');
                expected.push_str(&piece);
                copied = matched.end();
            }
            expected.push_str(&text[copied..]);
            let got = reg
                .eval_scalar_func(
                    ScalarFunc::RegexpReplace,
                    &[
                        ScalarValue::Utf8(text.to_owned()),
                        ScalarValue::Utf8(pattern.to_owned()),
                        ScalarValue::Utf8(replacement.to_owned()),
                        ScalarValue::Utf8("g".to_owned()),
                    ],
                    &DataType::Utf8,
                )
                .unwrap();
            assert_eq!(got, ScalarValue::Utf8(expected), "{pattern:?} {text:?}");
        }
    }
}

#[test]
fn bounded_cache_compiles_alternating_patterns_only_twice_and_evicts_with_flags() {
    #[derive(Default)]
    struct Counts(AtomicUsize, AtomicUsize);
    impl EvalMemoryTracker for Counts {
        fn try_reserve(&self, bytes: usize) -> exn::Result<(), goose_vector::VectorError> {
            self.0.fetch_add(1, Ordering::Relaxed);
            self.1.fetch_add(bytes, Ordering::Relaxed);
            Ok(())
        }
        fn release(&self, bytes: usize) {
            self.1.fetch_sub(bytes, Ordering::Relaxed);
        }
    }

    let reg = FuncRegistry::get();
    let counts = Arc::new(Counts::default());
    let rows = 512;
    let texts: Vec<_> = (0..rows)
        .map(|i| {
            ScalarValue::Utf8(if i % 2 == 0 {
                "abc".into()
            } else {
                "123".into()
            })
        })
        .collect();
    let pats: Vec<_> = (0..rows)
        .map(|i| ScalarValue::Utf8(["[a-z]+", "[0-9]+"][i % 2].into()))
        .collect();
    let text_vec = Vector::from_scalars(&DataType::Utf8, &texts).unwrap();
    let pat_vec = Vector::from_scalars(&DataType::Utf8, &pats).unwrap();
    {
        let _scope = EvalMemoryScope::enter(counts.clone());
        let out = reg
            .eval_scalar(
                ScalarFunc::RegexpMatches,
                &[&text_vec, &pat_vec],
                None,
                &DataType::Boolean,
                rows,
            )
            .unwrap();
        for i in 0..rows {
            assert_eq!(out.get_scalar(i), ScalarValue::Boolean(true));
        }
        // Only the two distinct patterns should be compiled and reserved (not 512 times).
        assert_eq!(counts.0.load(Ordering::Relaxed), 2);
    }
    assert_eq!(counts.1.load(Ordering::Relaxed), 0);

    // Exercise dynamic cache with distinct flags and >4 patterns (forcing LRU eviction).
    let texts = Vector::from_scalars(
        &DataType::Utf8,
        &["A", "A", "a", "b", "c", "d", "e", "A"].map(|s| ScalarValue::Utf8(s.to_owned())),
    )
    .unwrap();
    let pats = Vector::from_scalars(
        &DataType::Utf8,
        &["(a)", "(a)", "a+", "b+", "c+", "d+", "e+", "(a)"]
            .map(|s| ScalarValue::Utf8(s.to_owned())),
    )
    .unwrap();
    let flags = Vector::from_scalars(
        &DataType::Utf8,
        &["i", "c", "", "", "", "", "", "i"].map(|s| ScalarValue::Utf8(s.to_owned())),
    )
    .unwrap();
    let group = Vector::new_constant(ScalarValue::Int64(1), 8);
    let out = reg
        .eval_scalar(
            ScalarFunc::RegexpExtract,
            &[&texts, &pats, &group, &flags],
            None,
            &DataType::Utf8,
            8,
        )
        .unwrap();
    assert_eq!(out.get_scalar(0), ScalarValue::Utf8("A".into()));
    assert_eq!(out.get_scalar(1), ScalarValue::Utf8(String::new()));
    assert_eq!(out.get_scalar(7), ScalarValue::Utf8("A".into()));
}

#[test]
fn fixed_regex_respects_dictionary_and_selection_nulls() {
    let reg = FuncRegistry::get();
    let string = |s: &str| ScalarValue::Utf8(s.to_owned());
    let values = Vector::from_scalars(
        &DataType::Utf8,
        &[
            string("中17"),
            ScalarValue::Null(DataType::Utf8),
            string("none"),
        ],
    )
    .unwrap();
    let text = Vector::Dictionary(DictionaryVector {
        values: Arc::new(values.to_flat()),
        indices: AlignedBuffer::from_slice(&[0, 1, 0, 2, 0, 2, 0]),
        nulls: Some(Bitmap::from_bools(&[
            true, true, true, true, false, true, true,
        ])),
    });
    let mask = SelectivityVector::from_bitmap(Bitmap::from_bools(&[
        true, true, false, true, true, false, true,
    ]));
    let pattern = Vector::new_constant(string(r"(\d+)"), text.len());
    for (func, arg, expected, unmatched) in [
        (ScalarFunc::RegexpExtract, ScalarValue::Int64(1), "17", ""),
        (ScalarFunc::RegexpExtract, ScalarValue::Int64(-1), "", ""),
        (ScalarFunc::RegexpReplace, string("<$1>"), "中<17>", "none"),
    ] {
        let arg = Vector::new_constant(arg, text.len());
        let got = reg
            .eval_scalar(
                func,
                &[&text, &pattern, &arg],
                Some(&mask),
                &DataType::Utf8,
                text.len(),
            )
            .unwrap();
        assert!(matches!(got, Vector::Dictionary(_)));
        assert_eq!(got.get_scalar(0), string(expected));
        assert_eq!(got.get_scalar(6), string(expected));
        assert_eq!(got.get_scalar(3), string(unmatched));
        assert!([1, 2, 4, 5].into_iter().all(|row| got.is_null(row)));
    }

    let invalid = Vector::new_constant(string("["), text.len());
    let null_only = SelectivityVector::from_bitmap(Bitmap::from_bools(&[
        false, true, false, false, true, false, false,
    ]));
    let args = [&text, &invalid];
    let eval = |sel| {
        reg.eval_scalar(
            ScalarFunc::RegexpExtract,
            &args,
            Some(sel),
            &DataType::Utf8,
            text.len(),
        )
    };
    let output = eval(&null_only).unwrap();
    assert!((0..output.len()).all(|i| output.is_null(i)));
    assert!(eval(&mask).is_err());
}

#[test]
fn compiled_regex_matcher_and_dynamic_matrix_snapshot() {
    use goose_ir::ErrorCode;

    let reg = FuncRegistry::get();
    let mut report = String::new();

    // 1. CompiledRegexMatcher::compile_budget & approx_memory_bytes & try_new edge cases
    assert_eq!(
        CompiledRegexMatcher::compile_budget(ScalarFunc::RegexpMatches, "abc", "z"),
        0
    );
    assert_eq!(
        CompiledRegexMatcher::compile_budget(ScalarFunc::RegexpMatches, "abc", ""),
        3
    );
    assert_eq!(
        CompiledRegexMatcher::compile_budget(ScalarFunc::RegexpMatches, "a+b", ""),
        CompiledRegexMatcher::PROGRAM_BUDGET
    );
    assert!(CompiledRegexMatcher::try_new(ScalarFunc::Lower, "abc", "", None).is_none());
    assert!(
        CompiledRegexMatcher::try_new(
            ScalarFunc::RegexpMatches,
            "abc",
            "",
            Some(&ScalarValue::Int64(1))
        )
        .is_none()
    );
    assert!(CompiledRegexMatcher::try_new(ScalarFunc::RegexpReplace, "abc", "", None).is_none());
    assert!(CompiledRegexMatcher::try_new(ScalarFunc::RegexpMatches, "[", "", None).is_none());

    let lit_matcher =
        CompiledRegexMatcher::try_new(ScalarFunc::RegexpMatches, "^foo", "", None).unwrap();
    assert!(lit_matcher.approx_memory_bytes() > 0);
    let rep_matcher = CompiledRegexMatcher::try_new(
        ScalarFunc::RegexpReplace,
        r"(\w+)=(\d+)",
        "gi",
        Some(&ScalarValue::Utf8("[$1:$2]".into())),
    )
    .unwrap();
    assert!(rep_matcher.approx_memory_bytes() > CompiledRegexMatcher::PROGRAM_BUDGET);
    let ext_matcher = CompiledRegexMatcher::try_new(
        ScalarFunc::RegexpExtract,
        r"([a-z]+)(\d+)",
        "i",
        Some(&ScalarValue::Int64(2)),
    )
    .unwrap();
    let re_matcher =
        CompiledRegexMatcher::try_new(ScalarFunc::RegexpMatches, r"^[a-z]+\d+$", "i", None)
            .unwrap();

    // Selection length mismatch and non-Utf8 input errors
    let sample = Vector::from_scalars(
        &DataType::Utf8,
        &["Foo12", "bar", "FOO99"].map(|s| ScalarValue::Utf8(s.to_owned())),
    )
    .unwrap();
    let bad_mask = SelectivityVector::all(2);
    assert_eq!(
        re_matcher.eval(&sample, Some(&bad_mask)).unwrap_err().code,
        ErrorCode::InvalidSql
    );
    let ints = Vector::from_scalars(&DataType::Int64, &[ScalarValue::Int64(1)]).unwrap();
    assert_eq!(
        re_matcher.eval(&ints, None).unwrap_err().code,
        ErrorCode::TypeMismatch
    );

    // Empty input, empty selection, Null-typed, Constant(Null), Constant(Utf8), Dictionary
    let empty_vec = Vector::from_scalars(&DataType::Utf8, &[]).unwrap();
    assert_eq!(re_matcher.eval(&empty_vec, None).unwrap().len(), 0);
    assert!(
        re_matcher
            .eval(&sample, Some(&SelectivityVector::empty(3)))
            .unwrap()
            .is_null(0)
    );
    assert!(
        rep_matcher
            .eval(&Vector::new_null(DataType::Null, 2), None)
            .unwrap()
            .is_null(0)
    );
    let const_in = Vector::new_constant(ScalarValue::Utf8("abc42".into()), 3);
    let mask = SelectivityVector::from_bitmap(Bitmap::from_bools(&[true, false, true]));
    let const_out = re_matcher.eval(&const_in, Some(&mask)).unwrap();
    assert_eq!(const_out.get_scalar(0), ScalarValue::Boolean(true));
    assert!(const_out.is_null(1));
    assert_eq!(const_out.get_scalar(2), ScalarValue::Boolean(true));

    let dict_vals = Vector::from_scalars(
        &DataType::Utf8,
        &[
            ScalarValue::Utf8("a1".into()),
            ScalarValue::Utf8("no".into()),
        ],
    )
    .unwrap();
    let dict = Vector::Dictionary(DictionaryVector {
        values: Arc::new(dict_vals.to_flat()),
        indices: AlignedBuffer::from_slice(&[0, 1, 0, 1, 0]),
        nulls: Some(Bitmap::from_bools(&[true, true, false, true, true])),
    });
    let dict_out = re_matcher.eval(&dict, None).unwrap();
    assert_eq!(dict_out.get_scalar(0), ScalarValue::Boolean(true));
    assert_eq!(dict_out.get_scalar(1), ScalarValue::Boolean(false));
    assert!(dict_out.is_null(2));

    // Compiled extract & replace snapshots
    let rep_in = Vector::from_scalars(
        &DataType::Utf8,
        &[
            ScalarValue::Utf8("A=1, B=22".into()),
            ScalarValue::Null(DataType::Utf8),
            ScalarValue::Utf8("none".into()),
        ],
    )
    .unwrap();
    let rep_out = rep_matcher.eval(&rep_in, None).unwrap();
    let ext_out = ext_matcher.eval(&sample, None).unwrap();
    let lit_out = lit_matcher.eval(&sample, None).unwrap();
    for i in 0..3 {
        report.push_str(&format!(
            "compiled[{i}]: rep={:?} ext={:?} lit={:?}\n",
            rep_out.get_scalar(i),
            ext_out.get_scalar(i),
            lit_out.get_scalar(i),
        ));
    }

    // 2. Dynamic eval_regex for RegexpReplace (backrefs, $$, \\, single vs global, null lanes,
    //    invalid flags)
    let dyn_cases = [
        ("hello 123 456", r"(\d+)", r"<$1|\1|$$|\\>", ""),
        ("hello 123 456", r"(\d+)", r"<$0:$1:$9>", "g"),
        ("AbC", "abc", "X", "i"),
        ("a\nb", ".", "X", "s"),
        ("a\nb", "^b", "X", "m"),
        ("abc", "abc", "X", "x"),                 // invalid flag
        ("abc", "abc", "X", "iiiiiiiiiiiiiiiii"), // >16 byte flags
        ("abc", "[", "X", ""),                    // invalid regex
    ];
    for (text, pat, rep, fl) in dyn_cases {
        let res = reg.eval_scalar_func(
            ScalarFunc::RegexpReplace,
            &[
                ScalarValue::Utf8(text.into()),
                ScalarValue::Utf8(pat.into()),
                ScalarValue::Utf8(rep.into()),
                ScalarValue::Utf8(fl.into()),
            ],
            &DataType::Utf8,
        );
        let formatted = match res {
            Ok(v) => format!("Ok({v})"),
            Err(e) => format!("Err({:?})", e.code),
        };
        report.push_str(&format!(
            "REGEXP_REPLACE({text:?}, {pat:?}, {rep:?}, {fl:?}) => {formatted}\n"
        ));
    }

    // Dynamic vector RegexpReplace & RegexpExtract (non-constant patterns + dynamic group + nulls)
    let dyn_texts = Vector::from_scalars(
        &DataType::Utf8,
        &[
            ScalarValue::Utf8("cat12".into()),
            ScalarValue::Utf8("dog34".into()),
            ScalarValue::Null(DataType::Utf8),
            ScalarValue::Utf8("bird56".into()),
        ],
    )
    .unwrap();
    let dyn_pats = Vector::from_scalars(
        &DataType::Utf8,
        &[
            ScalarValue::Utf8(r"([a-z]+)(\d+)".into()),
            ScalarValue::Utf8(r"([a-z]+)(\d+)".into()),
            ScalarValue::Utf8(r"(\d+)".into()),
            ScalarValue::Utf8(r"([a-z]+)(\d+)".into()),
        ],
    )
    .unwrap();
    let dyn_reps = Vector::from_scalars(
        &DataType::Utf8,
        &[
            ScalarValue::Utf8("$2-$1".into()),
            ScalarValue::Null(DataType::Utf8),
            ScalarValue::Utf8("x".into()),
            ScalarValue::Utf8("$1!".into()),
        ],
    )
    .unwrap();
    let dyn_groups = Vector::from_scalars(
        &DataType::Int64,
        &[
            ScalarValue::Int64(0),
            ScalarValue::Int64(2),
            ScalarValue::Int64(1),
            ScalarValue::Null(DataType::Int64),
        ],
    )
    .unwrap();
    let dyn_rep_out = reg
        .eval_scalar(
            ScalarFunc::RegexpReplace,
            &[&dyn_texts, &dyn_pats, &dyn_reps],
            None,
            &DataType::Utf8,
            4,
        )
        .unwrap();
    let dyn_ext_out = reg
        .eval_scalar(
            ScalarFunc::RegexpExtract,
            &[&dyn_texts, &dyn_pats, &dyn_groups],
            None,
            &DataType::Utf8,
            4,
        )
        .unwrap();
    let dyn_ext0_out = reg
        .eval_scalar(
            ScalarFunc::RegexpExtract,
            &[&dyn_texts, &dyn_pats],
            None,
            &DataType::Utf8,
            4,
        )
        .unwrap();
    for i in 0..4 {
        report.push_str(&format!(
            "dyn[{i}]: rep={:?} ext={:?} ext0={:?}\n",
            dyn_rep_out.get_scalar(i),
            dyn_ext_out.get_scalar(i),
            dyn_ext0_out.get_scalar(i),
        ));
    }

    insta::assert_snapshot!("regex_matcher_and_dynamic_matrix", report);
}
