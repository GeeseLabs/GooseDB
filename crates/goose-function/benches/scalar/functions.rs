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

use goose_ir::ScalarFunc;
use goose_types::DataType;
use goose_value::ScalarValue;
use goose_vector::Vector;

use super::Case;
use super::Cases;
use super::ROWS;
use super::column;
use super::literal;

pub(super) fn cases() -> Vec<Case> {
    use ScalarFunc::*;

    let mut cases = Cases::default();

    let integer = |n| Vector::new_constant(ScalarValue::Int64(n), ROWS);
    let values = |dt, f: fn(i64) -> ScalarValue| {
        Vector::from_scalars(&dt, &(0..ROWS as i64).map(f).collect::<Vec<_>>()).unwrap()
    };
    let ints = values(DataType::Int64, |i| ScalarValue::Int64(i - 2048));
    let floats = values(DataType::Float64, |i| ScalarValue::Float64(i as f64 + 0.25));
    let decimal = values(DataType::Decimal(12, 2), |i| {
        ScalarValue::Decimal128(i128::from(i) - 2048, 12, 2)
    });
    let nullable = values(DataType::Int64, |i| {
        if i % 7 == 0 {
            ScalarValue::Null(DataType::Int64)
        } else {
            ScalarValue::Int64(256 - i)
        }
    });
    let timestamps = values(DataType::TimestampMicros, |i| {
        ScalarValue::TimestampMicros((i - 2048) * 12345678901)
    });
    let text = column(|i| {
        format!(
            "{}:{i:04}:status=ok",
            ["event", "请求", "error", "log"][i % 4]
        )
    });
    let code = column(|i| format!("{i:04}"));
    for (func, name) in [
        (Floor, "floor"),
        (Ceil, "ceil"),
        (Trunc, "trunc"),
        (Sqrt, "sqrt"),
        (Ln, "ln"),
        (Exp, "exp"),
        (Log10, "log10"),
        (Log2, "log2"),
    ] {
        cases.add(name, func, &[&floats], DataType::Float64);
    }
    cases.add("floor_i64", Floor, &[&ints], DataType::Int64);
    cases.add(
        "floor_decimal",
        Floor,
        &[&decimal],
        DataType::Decimal(12, 0),
    );
    cases.add("sign", Sign, &[&ints], DataType::Int32);
    cases.add(
        "power",
        Power,
        &[
            &floats,
            &Vector::new_constant(ScalarValue::Float64(1.5), ROWS),
        ],
        DataType::Float64,
    );
    cases.add(
        "greatest",
        Greatest,
        &[&ints, &nullable, &integer(1)],
        DataType::Int64,
    );
    cases.add(
        "least_text",
        Least,
        &[&text, &literal("log")],
        DataType::Utf8,
    );
    cases.add("nullif", NullIf, &[&ints, &integer(0)], DataType::Int64);
    cases.add(
        "nullif_text",
        NullIf,
        &[&text, &literal("")],
        DataType::Utf8,
    );
    let kinds = column(|i| ["event", "请求", "error", "log"][i % 4].to_owned());
    cases.add(
        "nullif_text_hits",
        NullIf,
        &[&kinds, &literal("event")],
        DataType::Utf8,
    );
    cases.add("coalesce", Coalesce, &[&nullable, &ints], DataType::Int64);
    for (func, name, needle) in [
        (Contains, "contains", "error"),
        (StartsWith, "starts_with", "eve"),
        (EndsWith, "ends_with", "ok"),
    ] {
        cases.add(name, func, &[&text, &literal(needle)], DataType::Boolean);
    }
    cases.add(
        "strpos",
        Strpos,
        &[&text, &literal("status")],
        DataType::Int64,
    );
    let lengths = values(DataType::Int64, |i| ScalarValue::Int64(i % 8 + 1));
    for (func, name) in [(Left, "left"), (Right, "right")] {
        cases.string(name, func, &[&text, &integer(4)]);
        cases.string(&format!("{name}_varying"), func, &[&code, &lengths]);
        cases.string(&format!("{name}_nullable"), func, &[&text, &nullable]);
    }
    cases.string("substring", Substring, &[&text, &integer(2), &integer(10)]);
    cases.string(
        "split_part",
        SplitPart,
        &[&text, &literal(":"), &integer(-1)],
    );
    cases.string(
        "replace",
        Replace,
        &[&text, &literal("ok"), &literal("good")],
    );
    let dense = column(|i| format!("{}:{i}", "a".repeat(256)));
    let unicode = column(|i| format!("東京から上海へ出発予定です第{i}便"));
    let mixed = column(|i| format!("a界b語c字d文{i}"));
    cases.add(
        "strpos_unicode",
        Strpos,
        &[&unicode, &literal("上海")],
        DataType::Int64,
    );
    cases.add(
        "strpos_near_miss",
        Strpos,
        &[&dense, &literal("aaab")],
        DataType::Int64,
    );
    cases.string(
        "replace_dense",
        Replace,
        &[&dense, &literal("aa"), &literal("b")],
    );
    cases.string(
        "replace_missing",
        Replace,
        &[&text, &literal("missing"), &literal("!")],
    );
    cases.string("upper_unicode", Upper, &[&unicode]);
    cases.string("upper_alternating", Upper, &[&mixed]);
    cases.string("upper_ascii", Upper, &[&code]);
    cases.string("reverse", Reverse, &[&text]);
    cases.string("lpad", Lpad, &[&code, &integer(16), &literal("0")]);
    cases.string("rpad", Rpad, &[&code, &integer(16)]);
    cases.string("repeat", Repeat, &[&code, &integer(5)]);
    cases.string("concat_ws", ConcatWs, &[&literal("-"), &text, &code]);
    cases.string("concat", Concat, &[&text, &code]);
    cases.string("lower", Lower, &[&text]);
    cases.string("trim", Trim, &[&text]);
    cases.add(
        "string_split",
        StringSplit,
        &[&text, &literal(":")],
        DataType::Variant,
    );
    let json = column(|i| format!(r#"{{"id":{i},"kind":"event"}}"#));
    let parsed = goose_function::FuncRegistry::get()
        .eval_scalar(ParseJson, &[&json], None, &DataType::Variant, ROWS)
        .unwrap();
    cases.add("parse_json", ParseJson, &[&json], DataType::Variant);
    cases.string("to_json", ToJson, &[&parsed]);
    let wide = column(|i| {
        format!(
            r#"{{"a":1,"b":true,"c":"雪","d":4,"e":[],"f":"t","g":7,"h":null,"id":{i},"kind":"event"}}"#
        )
    });
    let nested = column(|i| {
        format!(r#"{{"tags":["α","line\nbreak"],"id":{i},"event":{{"z":true,"a":1,"z":false}}}}"#)
    });
    for (label, input, path) in [("wide", &wide, "$.kind"), ("nested", &nested, "$.event.z")] {
        let value = goose_function::FuncRegistry::get()
            .eval_scalar(ParseJson, &[input], None, &DataType::Variant, ROWS)
            .unwrap();
        cases.variant(&format!("parse_json_{label}"), ParseJson, &[input]);
        cases.string(&format!("to_json_{label}"), ToJson, &[&value]);
        cases.string(
            &format!("json_scalar_{label}"),
            JsonExtractScalar,
            &[&value, &literal(path)],
        );
        cases.string(
            &format!("json_missing_{label}"),
            JsonExtractScalar,
            &[&value, &literal("$.missing")],
        );
    }
    cases.string(
        "json_scalar",
        JsonExtractScalar,
        &[&parsed, &literal("$.kind")],
    );
    cases.string("hex", Hex, &[&text]);
    cases.add("unhex", Unhex, &[&code], DataType::Binary);
    let hex_text = column(|i| format!("{i:08x}AAff1234deADbEEf0011aAbB"));
    cases.add("unhex_32", Unhex, &[&hex_text], DataType::Binary);
    cases.add("length", Length, &[&text], DataType::Int32);
    cases.add("round", Round, &[&floats, &integer(1)], DataType::Float64);
    let hour = literal("hour");
    let ts = DataType::TimestampMicros;
    cases.add(
        "date_part",
        DatePart,
        &[&hour, &timestamps],
        DataType::Int64,
    );
    cases.string(
        "strftime",
        Strftime,
        &[&timestamps, &literal("%Y-%m-%d %H:%M:%S")],
    );
    cases.add(
        "date_diff",
        DateDiff,
        &[
            &hour,
            &timestamps,
            &Vector::new_constant(ScalarValue::TimestampMicros(0), ROWS),
        ],
        DataType::Int64,
    );
    cases.add("date_trunc", DateTrunc, &[&hour, &timestamps], ts.clone());
    cases.add(
        "date_add",
        DateAdd,
        &[&hour, &integer(7), &timestamps],
        ts.clone(),
    );
    cases.add(
        "time_bucket",
        TimeBucket,
        &[&hour, &integer(3), &timestamps],
        ts.clone(),
    );
    cases.add(
        "month_bucket",
        TimeBucket,
        &[&literal("month"), &integer(2), &timestamps],
        ts.clone(),
    );
    cases.add(
        "date_bin",
        DateBin,
        &[
            &hour,
            &integer(3),
            &timestamps,
            &Vector::new_constant(ScalarValue::TimestampMicros(0), ROWS),
        ],
        ts,
    );

    for (func, name) in [
        (Upper, "upper"),
        (Ltrim, "ltrim"),
        (Rtrim, "rtrim"),
        (TypeOf, "typeof"),
    ] {
        cases.string(name, func, &[&text]);
    }
    cases.string("concat_strict", ConcatStrict, &[&text, &code]);
    cases.add("octet_length", OctetLength, &[&text], DataType::Int32);
    cases.add("abs", Abs, &[&ints], DataType::Int64);
    cases.add(
        "sample_priority",
        SamplePriority,
        &[&ints, &integer(32), &integer(42)],
        DataType::Int64,
    );
    let dates = values(DataType::Date32, |i| ScalarValue::Date32(18000 + i as i32));
    for (func, name) in [
        (ExtractYear, "year"),
        (ExtractMonth, "month"),
        (ExtractDay, "day"),
    ] {
        cases.add(name, func, &[&dates], DataType::Int32);
    }
    cases.add("epoch", ExtractEpoch, &[&timestamps], DataType::Float64);
    cases.add(
        "from_unixtime",
        FromUnixtime,
        &[&ints],
        DataType::TimestampMicros,
    );
    let date_text = column(|i| format!("2024-{:02}-{:02}", 1 + i % 12, 1 + i % 28));
    for (func, name) in [
        (Strptime, "strptime"),
        (TryStrptime, "try_strptime"),
        (DateParse, "date_parse"),
    ] {
        cases.add(
            name,
            func,
            &[&date_text, &literal("%Y-%m-%d")],
            DataType::TimestampMicros,
        );
    }
    cases.variant("try_parse_json", TryParseJson, &[&json]);
    cases.variant("object_keys", ObjectKeys, &[&parsed]);
    cases.string("variant_typeof", VariantTypeof, &[&parsed]);
    cases.add("is_null_value", IsNullValue, &[&parsed], DataType::Boolean);
    for (func, name, key) in [
        (VariantGet, "variant_get", "kind"),
        (VariantGetField, "variant_get_field", "kind"),
        (JsonExtract, "json_extract", "$.kind"),
    ] {
        cases.variant(name, func, &[&parsed, &literal(key)]);
    }
    for (func, name, key) in [
        (VariantGetStr, "variant_get_str", "kind"),
        (VariantGetFieldStr, "variant_field_str", "kind"),
        (JsonExtractString, "json_extract_string", "$.kind"),
    ] {
        cases.string(name, func, &[&parsed, &literal(key)]);
    }
    let arrays = goose_function::FuncRegistry::get()
        .eval_scalar(MakeArray, &[&text, &ints], None, &DataType::Variant, ROWS)
        .unwrap();
    let keys = goose_function::FuncRegistry::get()
        .eval_scalar(
            ParseJson,
            &[&literal(r#"["text","id"]"#)],
            None,
            &DataType::Variant,
            ROWS,
        )
        .unwrap();
    cases.variant("make_array", MakeArray, &[&text, &ints]);
    cases.variant("make_map", MakeMap, &[&keys, &arrays]);
    cases.variant("array_element", ArrayElement, &[&arrays, &integer(1)]);
    cases.variant(
        "array_slice",
        ArraySlice,
        &[&arrays, &integer(1), &integer(2)],
    );
    cases.add("array_length", ArrayLength, &[&arrays], DataType::Int64);
    let ends = values(DataType::Int64, |i| ScalarValue::Int64(i - 2044));
    cases.variant("generate_series", GenerateSeries, &[&ints, &ends]);
    cases.variant("range", Range, &[&ints, &ends]);
    cases.0
}
