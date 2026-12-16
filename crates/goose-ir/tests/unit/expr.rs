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

#[path = "decimal.rs"]
mod decimal;

mod totality_tests {
    use goose_ir::*;

    fn column(ty: DataType) -> Expr {
        col_typed(None, "v", ty)
    }

    #[test]
    fn primitive_casts_and_numeric_membership_are_total() {
        use DataType::*;
        for (src, dst) in [
            (Int32, Date32),
            (Date32, Int32),
            (TimestampMicros, Date32),
            (Int64, TimestampMicros),
            (TimestampMicros, Int64),
        ] {
            assert!(cast(column(src), dst).is_infallible());
        }
        for dst in [
            Int8, Int16, Int32, Int64, UInt8, UInt16, UInt32, UInt64, Float32, Float64, Utf8,
        ] {
            assert!(cast(column(Boolean), dst.clone()).is_infallible());
            assert!(cast(column(dst), Utf8).is_infallible());
        }
        for src in [Date32, TimestampMicros, Decimal(38, 5)] {
            assert!(cast(column(src), Utf8).is_infallible());
        }
        assert!(!cast(column(Binary), Utf8).is_infallible());
        assert!(!cast(column(Date32), TimestampMicros).is_infallible());
        assert!(!cast(col("unknown"), Int32).is_infallible());
        let null = Schema::new(vec![Field::new("v", Null, true)]);
        assert!(cast(col("v"), Date32).is_infallible_with(Some(&null), false, &|_| false, None));
        let membership = |v| Expr::InList {
            expr: Box::new(column(Int32)),
            list: vec![lit(1_i64), lit(ScalarValue::Null(Null)), v],
            negated: true,
        };
        assert!(membership(lit(2_i64)).is_infallible());
        assert!(!membership(cast(column(Utf8), Int32)).is_infallible());
    }

    #[test]
    fn units_and_paths_must_be_valid_for_the_entire_input_range() {
        use DataType::*;
        let temporal = |func, unit: &str, date| {
            scalar_fn(func, vec![lit(unit.to_owned()), date]).is_infallible()
        };
        assert!(temporal(ScalarFunc::DatePart, " ISOdow ", column(Date32)));
        assert!(temporal(ScalarFunc::DatePart, "months", column(Date32)));
        assert!(!temporal(ScalarFunc::DatePart, "invalid", column(Date32)));
        assert!(temporal(ScalarFunc::DateTrunc, "day", column(Date32)));
        assert!(!temporal(ScalarFunc::DateTrunc, "year", column(Date32)));
        assert!(temporal(
            ScalarFunc::DateTrunc,
            "year",
            cast(column(TimestampMicros), Date32)
        ));
        let extract = |ty, path| {
            scalar_fn(ScalarFunc::JsonExtractScalar, vec![column(ty), path]).is_infallible()
        };
        assert!(extract(Variant, lit("$.x")));
        assert!(!extract(Variant, lit("bad")));
        assert!(!extract(Variant, column(Utf8)));
        assert!(!extract(Utf8, lit("$.x")));
    }
}
